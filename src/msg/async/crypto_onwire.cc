// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crypto_onwire.h"
#include "auth/Auth.h"
#include "common/debug.h"
#include "common/ceph_crypto.h"
#include "include/buffer.h"
#include "include/types.h"

#include <openssl/evp.h>

#include <array>
#include <numeric> // for std::accumulate()

#define dout_subsys ceph_subsys_ms

namespace ceph::crypto::onwire {

// 以下长度均以字节计，密钥对应一百二十八位。
static constexpr const std::size_t AESGCM_KEY_LEN{16};
// 每个方向的初始向量占十二字节。
static constexpr const std::size_t AESGCM_IV_LEN{12};
// 每个独立认证单元末尾附加十六字节标签。
static constexpr const std::size_t AESGCM_TAG_LEN{16};
// 最终调用预留一个块的输出空间。
static constexpr const std::size_t AESGCM_BLOCK_LEN{16};

// 按连接密料中的紧凑小端布局保存一次性值。
struct nonce_t {
  // 新格式固定此前四字节，旧格式用它计数。
  ceph_le32 fixed;
  // 新格式递增后八字节，旧格式保持该字段不变。
  ceph_le64 counter;

  // 比较完整字节序列，供发送方检查是否回到起点。
  bool operator==(const nonce_t& rhs) const {
    return !memcmp(this, &rhs, sizeof(*this));
  }
} __attribute__((packed));
// 要求紧凑结构与密码接口需要的向量长度一致。
static_assert(sizeof(nonce_t) == AESGCM_IV_LEN);

// 用定长字节数组承接连接密料的密钥部分。
using key_t = std::array<std::uint8_t, AESGCM_KEY_LEN>;

// http://www.mindspring.com/~dmcgrew/gcm-nist-6.pdf
// https://www.openssl.org/docs/man1.0.2/crypto/EVP_aes_128_gcm.html#GCM-mode
// https://wiki.openssl.org/index.php/EVP_Authenticated_Encryption_and_Decryption
// https://nvlpubs.nist.gov/nistpubs/Legacy/SP/nistspecialpublication800-38d.pdf
// 一个发送处理器跨多个认证单元复用算法和密钥。
class AES128GCM_OnWireTxHandler : public ceph::crypto::onwire::TxHandler {
  // 借用会话上下文记录发送进度。
  CephContext* const cct;
  // 独占发送上下文，构造途中抛出异常也由删除器释放。
  std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)> ectx;
  // 累积本轮密文，结束后连同标签一起移交。
  ceph::bufferlist buffer;
  // 分别保留下一轮使用的值和检测回绕的初值。
  nonce_t nonce, initial_nonce;
  // 区分首次使用初值与计数回绕后再次到达初值。
  bool used_initial_nonce;
  // 按协议修订版选择递增字段。
  bool new_nonce_format;  // 64-bit counter?
  static_assert(sizeof(nonce) == AESGCM_IV_LEN);

public:
  // 创建发送上下文并装入会话密钥，每轮的向量留到重置时设置。
  AES128GCM_OnWireTxHandler(CephContext* const cct,
			    const key_t& key,
			    const nonce_t& nonce,
			    bool new_nonce_format)
    : cct(cct),
      ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce), initial_nonce(nonce), used_initial_nonce(false),
      new_nonce_format(new_nonce_format) {
    // 先确认上下文可用且密钥位数与算法一致。
    ceph_assert_always(ectx);
    ceph_assert_always(key.size() * CHAR_BIT == 128);

    // 选择认证加密算法，初始化失败直接中止构造。
    if (1 != EVP_EncryptInit_ex(ectx.get(), EVP_aes_128_gcm(),
			        nullptr, nullptr, nullptr)) {
      throw std::runtime_error("EVP_EncryptInit_ex failed");
    }

    // 单独装入密钥，后续各轮可只更新向量。
    if(1 != EVP_EncryptInit_ex(ectx.get(), nullptr, nullptr,
			       key.data(), nullptr)) {
      throw std::runtime_error("EVP_EncryptInit_ex failed");
    }
  }

  // 销毁时清除当前值和保留的初值。
  ~AES128GCM_OnWireTxHandler() override {
    ::TOPNSPC::crypto::zeroize_for_security(&nonce, sizeof(nonce));
    ::TOPNSPC::crypto::zeroize_for_security(&initial_nonce, sizeof(initial_nonce));
  }

  // 开始一个认证单元并为全部输入及标签预留空间。
  void reset_tx_handler(const uint32_t* first, const uint32_t* last) override;

  // 追加一批明文对应的密文。
  void authenticated_encrypt_update(const ceph::bufferlist& plaintext) override;
  // 生成本轮标签并移交结果。
  ceph::bufferlist authenticated_encrypt_final() override;

  // 返回与初始化时选择的算法一致的名称。
  std::string_view cipher_name() const override {
    return "AES-128-GCM";
  };
};

// 为一次认证加密设置向量和输出容量，一帧可能调用多次。
void AES128GCM_OnWireTxHandler::reset_tx_handler(const uint32_t* first,
                                                 const uint32_t* last)
{
  // 初次进入和计数回绕时都会与初值相等。
  if (nonce == initial_nonce) {
    // 已经用过初值时拒绝再次开始，协议层可捕获发送异常。
    if (used_initial_nonce) {
      throw ceph::crypto::onwire::TxHandlerError("out of nonces");
    }
    // 首轮登记使用状态，之后不随单元结束而清空。
    used_initial_nonce = true;
  }

  // 只更新当前向量，失败则抛出异常而不继续写入。
  if(1 != EVP_EncryptInit_ex(ectx.get(), nullptr, nullptr, nullptr,
      reinterpret_cast<const unsigned char*>(&nonce))) {
    throw std::runtime_error("EVP_EncryptInit_ex failed");
  }

  // 前一轮的结果应已移走，不能沿用未消费的预留尾部。
  ceph_assert(buffer.get_append_buffer_unused_tail_length() == 0);
  // 各次输入长度之和再加一次标签长度，即本轮所需容量。
  buffer.reserve(std::accumulate(first, last, AESGCM_TAG_LEN));

  // 当前向量已交给密码库，按协商格式预备下一轮的值。
  if (!new_nonce_format) {
    // msgr2.0: 32-bit counter followed by 64-bit fixed field,
    // susceptible to overflow!
    nonce.fixed = nonce.fixed + 1;
  } else {
    // 新格式递增后部的六十四位计数，与接收端同步。
    nonce.counter = nonce.counter + 1;
  }
}

// 按缓冲链顺序将本批明文写成等长密文。
void AES128GCM_OnWireTxHandler::authenticated_encrypt_update(
  const ceph::bufferlist& plaintext)
{
  // 本次输入不得超出重置时预告的容量。
  ceph_assert(buffer.get_append_buffer_unused_tail_length() >=
              plaintext.length());
  // 在输出尾部一次划出本批所需的连续空间。
  auto filler = buffer.append_hole(plaintext.length());

  // 遍历底层片段，保持同一轮加密状态和输出游标。
  for (const auto& plainbuf : plaintext.buffers()) {
    int update_len = 0;

    // 每片直接写到当前空位，算法报错时停止组帧。
    if(1 != EVP_EncryptUpdate(ectx.get(),
	reinterpret_cast<unsigned char*>(filler.c_str()),
	&update_len,
	reinterpret_cast<const unsigned char*>(plainbuf.c_str()),
	plainbuf.length())) {
      throw std::runtime_error("EVP_EncryptUpdate failed");
    }
    // 确认本片完整输出后再推进游标，避免覆盖前一片。
    ceph_assert_always(update_len >= 0);
    ceph_assert(static_cast<unsigned>(update_len) == plainbuf.length());
    filler.advance(update_len);
  }

  ldout(cct, 15) << __func__
		 << " plaintext.length()=" << plaintext.length()
		 << " buffer.length()=" << buffer.length()
		 << dendl;
}

// 收尾并将标签写入密文之后，返回整个认证单元。
ceph::bufferlist AES128GCM_OnWireTxHandler::authenticated_encrypt_final()
{
  int final_len = 0;
  // 所有预告的明文都应已输入，只留下一个块的空间。
  ceph_assert(buffer.get_append_buffer_unused_tail_length() ==
              AESGCM_BLOCK_LEN);
  // 预留最终调用的写入位置，随后用于存放标签。
  auto filler = buffer.append_hole(AESGCM_BLOCK_LEN);
  // 最终调用失败时不能取回有效认证结果。
  if(1 != EVP_EncryptFinal_ex(ectx.get(),
	reinterpret_cast<unsigned char*>(filler.c_str()),
	&final_len)) {
    throw std::runtime_error("EVP_EncryptFinal_ex failed");
  }
  // 此模式不应在收尾时再产生密文字节。
  ceph_assert_always(final_len == 0);

  // 复用预留块前先确认其大小正好等于标签长度。
  static_assert(AESGCM_BLOCK_LEN == AESGCM_TAG_LEN);
  // 从当前上下文取得覆盖本轮所有输入的标签，失败则抛出异常。
  if(1 != EVP_CIPHER_CTX_ctrl(ectx.get(),
	EVP_CTRL_GCM_GET_TAG, AESGCM_TAG_LEN,
	filler.c_str())) {
    throw std::runtime_error("EVP_CIPHER_CTX_ctrl failed");
  }

  ldout(cct, 15) << __func__
		 << " buffer.length()=" << buffer.length()
		 << " final_len=" << final_len
		 << dendl;
  // 移交缓冲链，下一轮将重新按输入长度分配。
  return std::move(buffer);
}

// RX PART
// 接收处理器在连接上独立维护对端发送方向的解密状态。
class AES128GCM_OnWireRxHandler : public ceph::crypto::onwire::RxHandler {
  // 解密上下文随接收处理器销毁而释放。
  std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)> ectx;
  // 保存下次重置要装入的向量。
  nonce_t nonce;
  // 与对端发送处理器采用相同的计数格式。
  bool new_nonce_format;  // 64-bit counter?
  static_assert(sizeof(nonce) == AESGCM_IV_LEN);

public:
  // 安装接收方向的初值和密钥，等待拆帧方开始首轮。
  AES128GCM_OnWireRxHandler(CephContext* const cct,
			    const key_t& key,
			    const nonce_t& nonce,
			    bool new_nonce_format)
    : ectx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free),
      nonce(nonce), new_nonce_format(new_nonce_format) {
    // 上下文和密钥长度必须满足所选算法的要求。
    ceph_assert_always(ectx);
    ceph_assert_always(key.size() * CHAR_BIT == 128);

    // 先绑定解密算法，失败时不继续装入密钥。
    if (1 != EVP_DecryptInit_ex(ectx.get(), EVP_aes_128_gcm(),
			        nullptr, nullptr, nullptr)) {
      throw std::runtime_error("EVP_DecryptInit_ex failed");
    }

    // 密钥在会话中复用，每轮另行设置向量。
    if(1 != EVP_DecryptInit_ex(ectx.get(), nullptr, nullptr,
			       key.data(), nullptr)) {
      throw std::runtime_error("EVP_DecryptInit_ex failed");
    }
  }

  // 析构时清除接收方向保留的向量。
  ~AES128GCM_OnWireRxHandler() override {
    ::TOPNSPC::crypto::zeroize_for_security(&nonce, sizeof(nonce));
  }

  // 读入末块时须额外预留标签长度。
  std::uint32_t get_extra_size_at_final() override {
    return AESGCM_TAG_LEN;
  }
  // 为下一个独立认证单元装入向量。
  void reset_rx_handler() override;
  // 在原缓冲链内解密中间片段。
  void authenticated_decrypt_update(ceph::bufferlist& bl) override;
  // 从最后一块取出标签并验证本轮数据。
  void authenticated_decrypt_update_final(ceph::bufferlist& bl) override;

  // 报告与实际解密上下文对应的算法名。
  std::string_view cipher_name() const override {
    return "AES-128-GCM";
  };
};

// 与发送方每次重置一一对应，不能按底层缓冲片段重复推进。
void AES128GCM_OnWireRxHandler::reset_rx_handler()
{
  // 装入本轮向量，初始化失败则不能处理后续密文。
  if(1 != EVP_DecryptInit_ex(ectx.get(), nullptr, nullptr, nullptr,
	reinterpret_cast<const unsigned char*>(&nonce))) {
    throw std::runtime_error("EVP_DecryptInit_ex failed");
  }

  // 旧格式递增前四字节，保持与旧版发送方一致。
  if (!new_nonce_format) {
    // msgr2.0: 32-bit counter followed by 64-bit fixed field,
    // susceptible to overflow!
    nonce.fixed = nonce.fixed + 1;
  } else {
    // 新格式改为推进后八字节计数。
    nonce.counter = nonce.counter + 1;
  }
}

// 就地还原本批字节，完整性仍须在最终调用中确认。
void AES128GCM_OnWireRxHandler::authenticated_decrypt_update(
  ceph::bufferlist& bl)
{
  // discard cached crcs as we will be writing through c_str()
  // 直接改写底层内存前使密文的缓存校验值失效。
  bl.invalidate_crc();
  // 各片共用本轮上下文，在原地址写回明文。
  for (auto& buf : bl.buffers()) {
    auto p = reinterpret_cast<unsigned char*>(const_cast<char*>(buf.c_str()));
    int update_len = 0;

    // 更新失败立即抛出异常，调用者不能使用部分明文。
    if (1 != EVP_DecryptUpdate(ectx.get(), p, &update_len, p, buf.length())) {
      throw std::runtime_error("EVP_DecryptUpdate failed");
    }
    // 原地写回要求每片输出长度与输入一致。
    ceph_assert_always(update_len >= 0);
    ceph_assert(static_cast<unsigned>(update_len) == buf.length());
  }
}

// 分离末尾标签，处理可选的最后一段密文并验证整个单元。
void AES128GCM_OnWireRxHandler::authenticated_decrypt_update_final(
  ceph::bufferlist& bl)
{
  unsigned orig_len = bl.length();
  // 即便没有剩余密文也必须带齐标签。
  ceph_assert(orig_len >= AESGCM_TAG_LEN);

  // decrypt optional data. Caller is obliged to provide only signature but it
  // may supply ciphertext as well. Combining the update + final is reflected
  // combined together.
  ceph::bufferlist auth_tag;
  // 从尾部移走固定长度的标签，避免将其当作密文解密。
  bl.splice(orig_len - AESGCM_TAG_LEN, AESGCM_TAG_LEN, &auth_tag);
  // 只有标签之前还有数据时才追加一次解密。
  if (bl.length() > 0) {
    authenticated_decrypt_update(bl);
  }

  // we need to ensure the tag is stored in continuous memory.
  // 向密码库提供连续存放的预期标签，设置失败属于接口错误。
  if (1 != EVP_CIPHER_CTX_ctrl(ectx.get(), EVP_CTRL_GCM_SET_TAG,
	AESGCM_TAG_LEN, auth_tag.c_str())) {
    throw std::runtime_error("EVP_CIPHER_CTX_ctrl failed");
  }

  // I expect that 0 bytes will be appended. The call is supposed solely to
  // authenticate the message.
  {
    int final_len = 0;
    // 认证失败抛出专门异常，先前原地写回的数据也不得分发。
    if (0 >= EVP_DecryptFinal_ex(ectx.get(), nullptr, &final_len)) {
      throw MsgAuthError();
    }
    // 成功时没有额外明文，输入链只应比原来少一个标签。
    ceph_assert_always(final_len == 0);
    ceph_assert(bl.length() + AESGCM_TAG_LEN == orig_len);
  }
}

// 依据协商模式和连接角色为双方配对收发处理器。
ceph::crypto::onwire::rxtx_t ceph::crypto::onwire::rxtx_t::create_handler_pair(
  CephContext* cct,
  const AuthConnectionMeta& auth_meta,
  bool new_nonce_format,
  bool crossed)
{
  // 仅安全模式需要从认证结果中读取连接密料。
  if (auth_meta.is_mode_secure()) {
    // 读取前要求长度至少覆盖一份密钥和两个方向的初值。
    ceph_assert_always(auth_meta.connection_secret.length() >= \
      sizeof(key_t) + 2 * sizeof(nonce_t));
    const char* secbuf = auth_meta.connection_secret.c_str();

    key_t key;
    {
      // 先复制共用密钥，再将游标移至第一个方向的初值。
      ::memcpy(key.data(), secbuf, sizeof(key));
      secbuf += sizeof(key);
    }

    nonce_t rx_nonce;
    {
      // 按发起端视角读取接收初值并越过该字段。
      ::memcpy(&rx_nonce, secbuf, sizeof(rx_nonce));
      secbuf += sizeof(rx_nonce);
    }

    nonce_t tx_nonce;
    {
      // 余下的第二个初值对应发起端发送方向。
      ::memcpy(&tx_nonce, secbuf, sizeof(tx_nonce));
      secbuf += sizeof(tx_nonce);
    }

    // 接入端交换两个初值，让本端接收序列对应对端发送序列。
    return {
      std::make_unique<AES128GCM_OnWireRxHandler>(
	cct, key, crossed ? tx_nonce : rx_nonce, new_nonce_format),
      std::make_unique<AES128GCM_OnWireTxHandler>(
	cct, key, crossed ? rx_nonce : tx_nonce, new_nonce_format)
    };
  } else {
    // 非安全模式返回空指针对，帧装配器据此走校验和格式。
    return { nullptr, nullptr };
  }
}

} // namespace ceph::crypto::onwire
