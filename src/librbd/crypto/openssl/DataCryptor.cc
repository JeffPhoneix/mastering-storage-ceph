// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/crypto/openssl/DataCryptor.h"
#include <openssl/err.h>
#include <string.h>
#include "include/ceph_assert.h"
#include "include/compat.h"

namespace librbd {
namespace crypto {
namespace openssl {

// build_crypto 按密钥长度选好 XTS 算法后，在这里核对 EVP 参数并保存密钥。
int DataCryptor::init(const char* cipher_name, const unsigned char* key,
                      uint16_t key_length) {
  // 先撤销旧密钥，后续参数校验失败时也无法回退到原配置。
  if (m_key != nullptr) {
    // 在交还堆内存前按旧副本的实际长度擦除密钥。
    ceph_memzero_s(m_key, m_key_size, m_key_size);
    delete [] m_key;
    // 同时清空指针和长度，避免析构时再次清理旧副本。
    m_key = nullptr;
    m_key_size = 0;
  }
  // 缺少算法名时无法查找 EVP 描述，直接报告参数错误。
  if (cipher_name == nullptr) {
    lderr(m_cct) << "missing cipher name" << dendl;
    return -EINVAL;
  }
  // 即使长度符合要求，也必须有可供复制的密钥数据。
  if (key == nullptr) {
    lderr(m_cct) << "missing key" << dendl;
    return -EINVAL;
  }

  // 后续长度检查和上下文创建都使用同一个算法描述。
  m_cipher = EVP_get_cipherbyname(cipher_name);
  // 名称无法解析时记录 OpenSSL 错误，向构造方返回无效参数。
  if (m_cipher == nullptr) {
    lderr(m_cct) << "EVP_get_cipherbyname failed. Cipher name: " << cipher_name
                 << dendl;
    log_errors();
    return -EINVAL;
  }

  // EVP 给出的是完整密钥的字节数，AES-128-XTS 和 AES-256-XTS 分别需要 32 和 64 字节。
  auto expected_key_length = EVP_CIPHER_key_length(m_cipher);
  // 长度必须完全匹配，避免截取或补齐调用方提供的密钥。
  if (expected_key_length != key_length) {
    lderr(m_cct) << "cipher " << cipher_name << " expects key of "
                 << expected_key_length << " bytes. got: " << key_length
                 << dendl;
    return -EINVAL;
  }

  // 保存独立副本，后续请求创建上下文时无需再访问调用方的缓冲区。
  m_key_size = key_length;
  m_key = new unsigned char[key_length];
  memcpy(m_key, key, key_length);
  // BlockCrypto 按该长度准备 IV，逐块装入时还会再次核对长度。
  m_iv_size = static_cast<uint32_t>(EVP_CIPHER_iv_length(m_cipher));
  return 0;
}

// 正常销毁和 build_crypto 初始化失败后的清理共用此路径。
DataCryptor::~DataCryptor() {
  // 参数校验失败时可能尚未分配副本，只擦除实际持有的密钥。
  if (m_key != nullptr) {
    ceph_memzero_s(m_key, m_key_size, m_key_size);
    delete [] m_key;
    m_key = nullptr;
  }
}

// BlockCrypto 要求每个镜像加密块容纳整数个 EVP 算法块。
uint32_t DataCryptor::get_block_size() const {
  return EVP_CIPHER_block_size(m_cipher);
}

// 供 BlockCrypto 在构造时取得每次生成 IV 所需的缓冲区大小。
uint32_t DataCryptor::get_iv_size() const {
  return m_iv_size;
}

// 直接借出初始化时保存的副本，密钥所有权仍归本对象。
const unsigned char* DataCryptor::get_key() const {
  return m_key;
}

// 从算法描述读取要求的字节数，成功初始化时已核对它与副本长度相等。
int DataCryptor::get_key_length() const {
  return EVP_CIPHER_key_length(m_cipher);
}

// 为一次 crypt 调用固定算法、密钥和方向，块间只需更换 IV。
EVP_CIPHER_CTX* DataCryptor::get_context(CipherMode mode) {
  int enc;
  // 将上层的读写方向映射为 EVP 的加密标志。
  switch(mode) {
    // 写入前将明文加密。
    case CIPHER_MODE_ENC:
      enc = 1;
      break;
    // 读回后将密文解密。
    case CIPHER_MODE_DEC:
      enc = 0;
      break;
    // 未知方向在分配前拒绝，BlockCrypto 将空指针转为 -EIO。
    default:
      lderr(m_cct) << "Invalid CipherMode:" << mode << dendl;
      return nullptr;
  }

  // 并发调用各自分配上下文，避免逐块更新时互相覆盖 IV 和运算状态。
  auto ctx = EVP_CIPHER_CTX_new();
  // 分配失败时没有可交给调用方归还的上下文。
  if (ctx == nullptr) {
    lderr(m_cct) << "EVP_CIPHER_CTX_new failed" << dendl;
    log_errors();
    return nullptr;
  }

  // 此时尚未指定块位置，先装入密钥并把 IV 留给 init_context 设置。
  if (1 != EVP_CipherInit_ex(ctx, m_cipher, nullptr, m_key, nullptr, enc)) {
    lderr(m_cct) << "EVP_CipherInit_ex failed" << dendl;
    log_errors();
    // 此处未释放已分配的 ctx，调用方收到空指针也无法归还它。
    return nullptr;
  }

  // 只有成功返回后，BlockCrypto 才会注册退出时归还上下文的清理动作。
  return ctx;
}

// 加密和解密上下文使用同一释放接口，无需按 mode 分流。
void DataCryptor::return_context(EVP_CIPHER_CTX* ctx, CipherMode mode) {
  // 正常完成或中途出错时都可释放已取得的上下文，空指针则跳过。
  if (ctx != nullptr) {
    EVP_CIPHER_CTX_free(ctx);
  }
}

// BlockCrypto 用块起始位置的 512 字节扇区号生成 IV，每个新块设置一次。
int DataCryptor::init_context(EVP_CIPHER_CTX* ctx, const unsigned char* iv,
                              uint32_t iv_length) const {
  // EVP 初始化接口不接收 IV 长度，传入前先按字节核对，不匹配则保留原上下文状态。
  if (iv_length != m_iv_size) {
    lderr(m_cct) << "cipher expects IV of " << m_iv_size << " bytes. got: "
                 << iv_length << dendl;
    return -EINVAL;
  }
  // 沿用已有算法和密钥，末参 -1 保持原加解密方向。
  if (1 != EVP_CipherInit_ex(ctx, nullptr, nullptr, nullptr, iv, -1)) {
    lderr(m_cct) << "EVP_CipherInit_ex failed" << dendl;
    log_errors();
    // 更换 IV 失败时上层终止本次转换，避免继续处理当前块。
    return -EIO;
  }
  return 0;
}

// BlockCrypto 将连续或跨缓冲区拼齐的整块数据交给当前上下文同步转换。
int DataCryptor::update_context(EVP_CIPHER_CTX* ctx, const unsigned char* in,
                                unsigned char* out, uint32_t len) const {
  int out_length;
  // len 是输入字节数，EVP 另行写回输出长度，返回值 1 仅表示调用成功。
  if (1 != EVP_CipherUpdate(ctx, out, &out_length, in, len)) {
    lderr(m_cct) << "EVP_CipherUpdate failed. len=" << len << dendl;
    log_errors();
    // 失败时不使用输出长度，上层收到负值后停止遍历后续块。
    return -EIO;
  }
  // 上层按实际产出推进输出指针，整次 crypt 成功时才返回零。
  return out_length;
}

void DataCryptor::log_errors() const {
  while (true) {
    auto error = ERR_get_error();
    if (error == 0) {
      break;
    }
    lderr(m_cct) << "OpenSSL error: " << ERR_error_string(error, nullptr)
                 << dendl;
  }
}

} // namespace openssl
} // namespace crypto
} // namespace librbd
