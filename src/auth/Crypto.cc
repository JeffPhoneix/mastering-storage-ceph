// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#include "Crypto.h"

#include "include/ceph_assert.h"
#include "include/ceph_fs.h"
#include "include/compat.h"

#include "common/Clock.h"
#include "common/Formatter.h"
#include "common/armor.h"
#include "common/ceph_context.h"
#include "common/ceph_crypto.h"
#include "common/ceph_mutex.h"
#include "common/debug.h"
#include "common/hex.h"
#include "common/safe_io.h"
#include "include/ceph_fs.h"
#include "include/compat.h"
#include "include/intarith.h" // for p2align()
#include "common/Formatter.h"
#include "common/debug.h"
#include <errno.h>

#include <boost/endian/conversion.hpp>
#include <openssl/aes.h>
#include <openssl/core_names.h>

#include <array>
#include <errno.h>
#include <fcntl.h>
#include <limits>
#include <sstream>

#define dout_subsys ceph_subsys_auth

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"

using std::ostringstream;
using std::string;

using namespace std::literals::string_view_literals;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::Formatter;

using boost::endian::native_to_big;


// 支持 getentropy 时先试读一个字节，仅在系统未实现或权限受限时改用随机设备。
// use getentropy() if available. it uses the same source of randomness
// as /dev/urandom without the filesystem overhead
// Windows 使用系统首选随机源，其余设备路径复用描述符并在析构时关闭。
#ifdef HAVE_GETENTROPY

#include <unistd.h>
#ifdef HAVE_SYS_RANDOM_H
#include <sys/random.h> // for getentropy() on Darwin
#endif

static bool getentropy_works()
{
  char buf;
  auto ret = TEMP_FAILURE_RETRY(::getentropy(&buf, sizeof(buf)));
  if (ret == 0) {
    return true;
  } else if (errno == ENOSYS || errno == EPERM) {
    return false;
  } else {
    throw std::system_error(errno, std::system_category());
  }
}

namespace TOPNSPC::auth {

CryptoRandom::CryptoRandom() : fd(getentropy_works() ? -1 : open_urandom())
{}

CryptoRandom::~CryptoRandom()
{
  if (fd >= 0) {
    VOID_TEMP_FAILURE_RETRY(::close(fd));
  }
}

void CryptoRandom::get_bytes(char *buf, int len)
{
  ssize_t ret = 0;
  if (unlikely(fd >= 0)) {
    ret = safe_read_exact(fd, buf, len);
  } else {
    // getentropy() reads up to 256 bytes
    assert(len <= 256);
    ret = TEMP_FAILURE_RETRY(::getentropy(buf, len));
  }
  if (ret < 0) {
    throw std::system_error(errno, std::system_category());
  }
}

#elif defined(_WIN32) // !HAVE_GETENTROPY

#include <bcrypt.h>

namespace TOPNSPC::auth {

CryptoRandom::CryptoRandom() : fd(0) {}
CryptoRandom::~CryptoRandom() = default;

void CryptoRandom::get_bytes(char *buf, int len)
{
  auto ret = BCryptGenRandom (
    NULL,
    (unsigned char*)buf,
    len,
    BCRYPT_USE_SYSTEM_PREFERRED_RNG);
  if (ret != 0) {
    throw std::system_error(ret, std::system_category());
  }
}

#else // !HAVE_GETENTROPY && !_WIN32
// open /dev/urandom once on construction and reuse the fd for all reads
CryptoRandom::CryptoRandom()
  : fd{open_urandom()}
{
  if (fd < 0) {
    throw std::system_error(errno, std::system_category());
  }
}

CryptoRandom::~CryptoRandom()
{
  VOID_TEMP_FAILURE_RETRY(::close(fd));
}

void CryptoRandom::get_bytes(char *buf, int len)
{
  auto ret = safe_read_exact(fd, buf, len);
  if (ret < 0) {
    throw std::system_error(-ret, std::system_category());
  }
}

#endif

// 为需要设备读取的随机源取得可复用的文件描述符。
int CryptoRandom::open_urandom()
{
  // 只读打开并设置执行时关闭，调用被信号中断时重试。
  int fd = TEMP_FAILURE_RETRY(::open("/dev/urandom", O_CLOEXEC|O_RDONLY));
  // 打开失败直接抛出系统异常，构造方无法继续使用该设备。
  if (fd < 0) {
    throw std::system_error(errno, std::system_category());
  }
  return fd;
}

// ---------------------------------------------------
// fallback implementation of the bufferlist-free
// interface.

// 将连续输入适配到算法的缓冲链加密接口。
std::size_t CryptoKeyHandler::encrypt_ext(
  CephContext *cct,
  uint32_t usage,
  const CryptoKeyHandler::in_slice_t& in,
  const CryptoKeyHandler::in_slice_t *confounder,
  const CryptoKeyHandler::out_slice_t& out) const
{
  // 空输出指针只查询长度，不执行加密。
  if (out.buf == nullptr) {
    return enc_size(in, confounder);
  }

  // 复制指定长度的明文，交给临时缓冲链持有。
  ceph::bufferptr inptr(reinterpret_cast<const char*>(in.buf), in.length);
  ceph::bufferlist plaintext;
  plaintext.append(std::move(inptr));

  ceph::bufferlist confounder_bl;
  // 只有显式传入前缀才复制，保留空指针让后端自行生成的语义。
  if (confounder) {
    ceph::bufferptr cfp(reinterpret_cast<const char*>(confounder->buf), confounder->length);
    confounder_bl.append(std::move(cfp));
  }
  ceph::bufferlist ciphertext;
  std::string error;
  // 透传用途编号，并把后端结果先收在临时密文链中。
  const int ret = encrypt_ext(cct, usage, plaintext, (confounder ? &confounder_bl : nullptr), ciphertext, &error);
  // 状态码异常或提供了错误文本时抛出异常，不复制结果。
  if (ret != 0 || !error.empty()) {
    throw std::runtime_error(std::move(error));
  }

  // we need to specify the template parameter explicitly as ::length()
  // returns unsigned int, not size_t.
  // 复制量受调用方容量限制，返回值可能小于完整密文长度。
  const auto todo_len = \
    std::min<std::size_t>(ciphertext.length(), out.max_length);
  // 从连续化后的密文开头复制约定的字节数。
  memcpy(out.buf, ciphertext.c_str(), todo_len);

  return todo_len;
}

// 将切片密文交给缓冲链后端，再返回实际复制的明文字节数。
std::size_t CryptoKeyHandler::decrypt_ext(
  CephContext *cct,
  uint32_t usage,
  const CryptoKeyHandler::in_slice_t& in,
  const CryptoKeyHandler::out_slice_t& out) const
{
  // 先复制输入，让解密阶段使用独立的密文链。
  ceph::bufferptr inptr(reinterpret_cast<const char*>(in.buf), in.length);
  ceph::bufferlist ciphertext;
  ciphertext.append(std::move(inptr));

  ceph::bufferlist plaintext;
  std::string error;
  // 由具体后端按用途执行解密和该格式要求的检查。
  const int ret = decrypt_ext(cct, usage, ciphertext, plaintext, &error);
  // 后端报告失败时抛出异常，不向输出区交付明文。
  if (ret != 0 || !error.empty()) {
    throw std::runtime_error(std::move(error));
  }

  // we need to specify the template parameter explicitly as ::length()
  // returns unsigned int, not size_t.
  // 只复制输出区容得下的部分，剩余明文随临时对象释放。
  const auto todo_len = \
    std::min<std::size_t>(plaintext.length(), out.max_length);
  memcpy(out.buf, plaintext.c_str(), todo_len);

  return todo_len;
}

// 为分段保存的握手内容计算一份消息认证码。
sha256_digest_t CryptoKeyHandler::hmac_sha256(
  const ceph::bufferlist& in) const
{
  // 使用当前处理器持有的原始密钥初始化本次计算。
  TOPNSPC::crypto::HMACSHA256 hmac((const unsigned char*)secret.c_str(), secret.length());

  // 依次纳入每段的有效字节，分段边界不额外编码。
  for (const auto& bptr : in.buffers()) {
    hmac.Update((const unsigned char *)bptr.c_str(), bptr.length());
  }
  sha256_digest_t ret;
  // 所有分段处理完毕后才取出最终摘要。
  hmac.Final(ret.v);

  return ret;
}

// 对连续输入计算与缓冲链入口相同格式的认证码。
sha256_digest_t CryptoKeyHandler::hmac_sha256(
  const in_slice_t& in) const
{
  // 每次计算独立初始化，避免沿用上一条消息的状态。
  TOPNSPC::crypto::HMACSHA256 hmac((const unsigned char*)secret.c_str(), secret.length());

  // 仅处理切片指定范围，输入可包含零字节。
  hmac.Update(in.buf, in.length);

  sha256_digest_t ret;
  // 将最终结果写入固定长度的返回对象。
  hmac.Final(ret.v);

  return ret;
}

// ---------------------------------------------------

// 无加密后端通过同一接口原样传递数据。
class CryptoNoneKeyHandler : public CryptoKeyHandler {
public:
  // 零分组长度表明直通操作不需要补齐。
  CryptoNoneKeyHandler()
    : CryptoKeyHandler(CryptoKeyHandler::BLOCK_SIZE_0B()) {
  }

  using CryptoKeyHandler::encrypt_ext;
  using CryptoKeyHandler::decrypt_ext;

  // 加密方向直接用输入替换输出，不附加前缀。
  int encrypt_ext(CephContext *cct, uint32_t usage,
                  const bufferlist& in, const bufferlist *confounder,
                  bufferlist& out, std::string *error) const override {
    out = in;
    return 0;
  }
  // 解密方向同样直接交回输入，不解析任何封装。
  int decrypt_ext(CephContext *cct, uint32_t usage, const bufferlist& in,
                  bufferlist& out, std::string *error) const override {
    out = in;
    return 0;
  }
};

// 为无加密类型提供无需生成密钥材料的驱动。
class CryptoNone : public CryptoHandler {
public:
  CryptoNone() { }
  ~CryptoNone() override {}
  // 报告直通类型，供上层区分实际加密算法。
  int get_type() const override {
    return CEPH_CRYPTO_NONE;
  }
  // 不消耗随机字节，也不改写传入的材料。
  int create(CryptoRandom *random, bufferptr& secret) override {
    return 0;
  }
  // 直通实现没有最低密钥长度要求。
  int validate_secret(const bufferptr& secret) override {
    return 0;
  }
  // 创建不依赖密钥内容或用途编号的处理器。
  CryptoKeyHandler *get_key_handler_ext(const bufferptr& secret, const std::vector<uint32_t>& usages, string& error) override {
    return new CryptoNoneKeyHandler;
  }
};


// ---------------------------------------------------


// 常规 AES 驱动负责生成密钥及初始化两个方向的运算状态。
class CryptoAES : public CryptoHandler {
public:
  CryptoAES() { }
  ~CryptoAES() override {}
  // 返回常规 AES 对应的算法编号。
  int get_type() const override {
    return CEPH_CRYPTO_AES;
  }
  // 生成一份固定长度的随机密钥。
  int create(CryptoRandom *random, bufferptr& secret) override;
  // 检查材料是否至少包含所需密钥字节。
  int validate_secret(const bufferptr& secret) override;
  // 此实现共用一套密钥状态，不按用途区分。
  CryptoKeyHandler *get_key_handler_ext(const bufferptr& secret, const std::vector<uint32_t>& usages /* unused */, string& error) override;
};

// when we say AES, we mean AES-128
// 常规 AES 密钥取十六字节，传给底层时换算为位。
static constexpr const std::size_t AES_KEY_LEN{16};
// 分组长度决定填充和初始向量所占字节数。
static constexpr const std::size_t AES_BLOCK_LEN{16};

// 同一密钥的加解密预处理结果由各次调用共享。
class CryptoAESKeyHandler : public CryptoKeyHandler {
  // 发送方向使用的加密轮密钥。
  AES_KEY enc_key;
  // 接收方向单独准备的解密轮密钥。
  AES_KEY dec_key;

public:
  // 声明本后端要求的分组长度。
  CryptoAESKeyHandler()
    : CryptoKeyHandler(CryptoKeyHandler::BLOCK_SIZE_16B()) {
  }

  using CryptoKeyHandler::encrypt;
  using CryptoKeyHandler::encrypt_ext;
  using CryptoKeyHandler::decrypt_ext;

  // 预先建立两个方向的密钥状态，任一失败都不能交付处理器。
  int init(const bufferptr& s, ostringstream& err) {
    // 保留原始材料，后续编码仍需取回这些字节。
    secret = s;

    // 按位传入密钥长度，初始化加密方向的状态。
    const int enc_key_ret = \
      AES_set_encrypt_key((const unsigned char*)secret.c_str(),
			  AES_KEY_LEN * CHAR_BIT, &enc_key);
    // 记录底层错误并停止，避免继续构造不完整的处理器。
    if (enc_key_ret != 0) {
      err << "cannot set OpenSSL encrypt key for AES: " << enc_key_ret;
      return -1;
    }

    // 解密方向使用相同材料单独初始化。
    const int dec_key_ret = \
      AES_set_decrypt_key((const unsigned char*)secret.c_str(),
			  AES_KEY_LEN * CHAR_BIT, &dec_key);
    // 即使加密方向已就绪，解密初始化失败也由工厂回收整个对象。
    if (dec_key_ret != 0) {
      err << "cannot set OpenSSL decrypt key for AES: " << dec_key_ret;
      return -1;
    }

    return 0;
  }

  // 给缓冲链明文补齐最后一组，再把加密结果追加到输出链。
  int encrypt_ext(CephContext *cct, uint32_t usage,
                  const ceph::bufferlist& in,
                  const bufferlist *confounder /* ignored */,
	      ceph::bufferlist& out,
              std::string* /* unused */) const override {
    ldout(cct, 20) << "CryptoAESKeyHandler::encrypt()" << dendl;
    // we need to take into account the PKCS#7 padding. There *always* will
    // be at least one byte of padding. This stays even to input aligned to
    // AES_BLOCK_LEN. Otherwise we would face ambiguities during decryption.
    // To exemplify:
    //   16 + p2align(10, 16) -> 16
    //   16 + p2align(16, 16) -> 32 including 16 bytes for padding.
    // 向下对齐后多分配一组，输入恰好对齐时仍需完整填充组。
    ceph::bufferptr out_tmp{static_cast<unsigned>(
      AES_BLOCK_LEN + p2align<std::size_t>(in.length(), AES_BLOCK_LEN))};

    // let's pad the data
    // 填充长度是输出容量与明文字节数之差，取值为一至十六。
    std::uint8_t pad_len = out_tmp.length() - in.length();
    ceph::bufferptr pad_buf{pad_len};
    // FIPS zeroization audit 20191115: this memset is not intended to
    // wipe out a secret after use.
    // 每个填充字节都写入本次填充长度。
    memset(pad_buf.c_str(), pad_len, pad_len);

    // form contiguous buffer for block cipher. The ctor copies shallowly.
    // 在浅拷贝上追加填充，保留调用方原有的输入链。
    ceph::bufferlist incopy(in);
    incopy.append(std::move(pad_buf));
    // 底层接口要求连续输入，合并后再取得首地址。
    const auto in_buf = reinterpret_cast<unsigned char*>(incopy.c_str());

    // reinitialize IV each time. It might be unnecessary depending on
    // actual implementation but at the interface layer we are obliged
    // to deliver IV as non-const.
    // 检查约定的初始向量长度并为本次运算制作可修改副本。
    static_assert(strlen_ct(CEPH_AES_IV) == AES_BLOCK_LEN);
    unsigned char iv[AES_BLOCK_LEN];
    memcpy(iv, CEPH_AES_IV, AES_BLOCK_LEN);

    // we aren't using EVP because of performance concerns. Profiling
    // shows the cost is quite high. Endianness might be an issue.
    // However, as they would affect Cephx, any fallout should pop up
    // rather early, hopefully.
    // 一次处理所有已填充的分组，结果写入独立缓冲区。
    AES_cbc_encrypt(in_buf, reinterpret_cast<unsigned char*>(out_tmp.c_str()),
		    out_tmp.length(), &enc_key, iv, AES_ENCRYPT);

    // 追加密文并保留输出链中已有的数据。
    out.append(out_tmp);
    return 0;
  }

  // 解密整条缓冲链并按末尾记录的长度裁去填充。
  int decrypt_ext(CephContext *cct, uint32_t usage,
                  const ceph::bufferlist& in,
                  ceph::bufferlist& out,
                  std::string* /* unused */) const override {
    ldout(cct, 20) << "CryptoAESKeyHandler::decrypt()" << dendl;
    // PKCS#7 padding enlarges even empty plain-text to take 16 bytes.
    // 连空明文也应有一个填充组，缺组或长度未对齐时返回失败。
    if (in.length() < AES_BLOCK_LEN || in.length() % AES_BLOCK_LEN) {
      return -1;
    }

    // needed because of .c_str() on const. It's a shallow copy.
    // 浅拷贝后取得连续密文，避免改变调用方的链结构。
    ceph::bufferlist incopy(in);
    const auto in_buf = reinterpret_cast<unsigned char*>(incopy.c_str());

    // make a local, modifiable copy of IV.
    // 从约定值重建本次解密独用的初始向量。
    static_assert(strlen_ct(CEPH_AES_IV) == AES_BLOCK_LEN);
    unsigned char iv[AES_BLOCK_LEN];
    memcpy(iv, CEPH_AES_IV, AES_BLOCK_LEN);

    // 先按密文总长容纳包含填充的解密结果。
    ceph::bufferptr out_tmp{in.length()};
    AES_cbc_encrypt(in_buf, reinterpret_cast<unsigned char*>(out_tmp.c_str()),
		    in.length(), &dec_key, iv, AES_DECRYPT);

    // BE CAREFUL: we cannot expose any single bit of information about
    // the cause of failure. Otherwise we'll face padding oracle attack.
    // See: https://en.wikipedia.org/wiki/Padding_oracle_attack.
    // 末字节给出的裁剪量最多取一组，此处不逐字节验证填充。
    const auto pad_len = \
      std::min<std::uint8_t>(out_tmp[in.length() - 1], AES_BLOCK_LEN);
    // 调整可见长度后再把结果移交输出链。
    out_tmp.set_length(in.length() - pad_len);
    out.append(std::move(out_tmp));

    return 0;
  }

  // 估算切片加密需要的字节数，计入必有的尾部填充。
  std::size_t enc_size(const in_slice_t& in,
                       const in_slice_t *confounder) const override {
    // 16 + p2align(10, 16) -> 16
    // 16 + p2align(16, 16) -> 32
    return AES_BLOCK_LEN + p2align<std::size_t>(in.length, AES_BLOCK_LEN);
  }

  // 连续明文分主体和末组两次处理，避免复制整个输入。
  std::size_t encrypt_ext(CephContext *cct, uint32_t usage, const in_slice_t& in,
                      const in_slice_t *confounder,
		      const out_slice_t& out) const override {
    // 没有输出地址时只返回含填充的长度。
    if (out.buf == nullptr) {
      return enc_size(in, nullptr);
    }

    // how many bytes of in.buf hang outside the alignment boundary and how
    // much padding we need.
    //   length = 23 -> tail_len = 7, pad_len = 9
    //   length = 32 -> tail_len = 0, pad_len = 16
    // 余数决定末组需复制的字节数，其余位置用填充补足。
    const std::uint8_t tail_len = in.length % AES_BLOCK_LEN;
    const std::uint8_t pad_len = AES_BLOCK_LEN - tail_len;
    static_assert(std::numeric_limits<std::uint8_t>::max() > AES_BLOCK_LEN);

    // 只在局部数组内拼出最后一组，主体仍从原地址读取。
    std::array<unsigned char, AES_BLOCK_LEN> last_block;
    memcpy(last_block.data(), in.buf + in.length - tail_len, tail_len);
    // FIPS zeroization audit 20191115: this memset is not intended to
    // wipe out a secret after use.
    // 对齐输入没有尾部数据，整组均写填充值。
    memset(last_block.data() + tail_len, pad_len, pad_len);

    // need a local copy because AES_cbc_encrypt takes `iv` as non-const.
    // Useful because it allows us to encrypt in two steps: main + tail.
    // 两次调用共用这份可变向量，使末组接续主体的状态。
    static_assert(strlen_ct(CEPH_AES_IV) == AES_BLOCK_LEN);
    std::array<unsigned char, AES_BLOCK_LEN> iv;
    memcpy(iv.data(), CEPH_AES_IV, AES_BLOCK_LEN);

    // 主体长度取完整分组部分与输出容量的较小值。
    const std::size_t main_encrypt_size = \
      std::min(in.length - tail_len, out.max_length);
    // 先写主体，底层调用同时推进向量状态。
    AES_cbc_encrypt(in.buf, out.buf, main_encrypt_size, &enc_key, iv.data(),
		    AES_ENCRYPT);

    // 末组从主体末端继续写入，传入长度受剩余容量限制。
    const std::size_t tail_encrypt_size = \
      std::min(AES_BLOCK_LEN, out.max_length - main_encrypt_size);
    AES_cbc_encrypt(last_block.data(), out.buf + main_encrypt_size,
		    tail_encrypt_size, &enc_key, iv.data(), AES_ENCRYPT);

    // 返回两次传给后端的长度之和。
    return main_encrypt_size + tail_encrypt_size;
  }

  // 直接在调用方缓冲区解密完整分组，返回去除填充后的长度。
  std::size_t decrypt_ext(CephContext *cct, uint32_t usage,
                          const in_slice_t& in,
                          const out_slice_t& out) const override {
    // 长度必须至少一组且对齐，否则在写入前抛出异常。
    if (in.length % AES_BLOCK_LEN != 0 || in.length < AES_BLOCK_LEN) {
      throw std::runtime_error("input not aligned to AES_BLOCK_LEN");
    // 查询所需空间时包含填充，实际明文长度要等解密后才能确定。
    } else if (out.buf == nullptr) {
      // essentially it would be possible to decrypt into a buffer that
      // doesn't include space for any PKCS#7 padding. We don't do that
      // for the sake of performance and simplicity.
      return in.length;
    // 容量必须容纳完整解密结果，不接受局部解密。
    } else if (out.max_length < in.length) {
      throw std::runtime_error("output buffer too small");
    }

    // 为本次操作准备独立的初始向量副本。
    static_assert(strlen_ct(CEPH_AES_IV) == AES_BLOCK_LEN);
    std::array<unsigned char, AES_BLOCK_LEN> iv;
    memcpy(iv.data(), CEPH_AES_IV, AES_BLOCK_LEN);

    // 用解密方向的状态一次处理全部输入。
    AES_cbc_encrypt(in.buf, out.buf, in.length, &dec_key, iv.data(),
		    AES_DECRYPT);

    // NOTE: we aren't handling partial decrypt. PKCS#7 padding must be
    // at the end. If it's malformed, don't say a word to avoid risk of
    // having an oracle. All we need to ensure is valid buffer boundary.
    // 根据末字节扣除至多一组，只缩短返回长度。
    const auto pad_len = \
      std::min<std::uint8_t>(out.buf[in.length - 1], AES_BLOCK_LEN);
    return in.length - pad_len;
  }
};


// ------------------------------------------------------------

// 生成常规 AES 所需的十六字节随机材料。
int CryptoAES::create(CryptoRandom *random, bufferptr& secret)
{
  bufferptr buf(AES_KEY_LEN);
  // 先填满临时缓冲区，再移交给调用方。
  random->get_bytes(buf.c_str(), buf.length());
  secret = std::move(buf);
  return 0;
}

// 校验材料能否满足常规 AES 的最低长度。
int CryptoAES::validate_secret(const bufferptr& secret)
{
  // 只拒绝短于十六字节的输入，长度更大也能通过此检查。
  if (secret.length() < AES_KEY_LEN) {
    return -EINVAL;
  }

  return 0;
}

// 为一把已校验的密钥创建可复用的 AES 处理器。
CryptoKeyHandler *CryptoAES::get_key_handler_ext(const bufferptr& secret,
                                                 const std::vector<uint32_t>& usages,
                                                 string& error)
{
  CryptoAESKeyHandler *ckh = new CryptoAESKeyHandler;
  ostringstream oss;
  // 初始化任一方向失败都先保留错误说明，再销毁半成品。
  if (ckh->init(secret, oss) < 0) {
    error = oss.str();
    delete ckh;
    return NULL;
  }
  // 成功时由调用方接管处理器。
  return ckh;
}


// ---------------------------------------------------

/*
 * AES256CTS-HMAC384-192
 */
// 为按用途区分密钥的 AES256KRB5 格式提供驱动。
class CryptoAES256KRB5 : public CryptoHandler {
public:
  CryptoAES256KRB5() { }
  ~CryptoAES256KRB5() override {}
  // 返回与常规 AES 分开的算法编号。
  int get_type() const override {
    return CEPH_CRYPTO_AES256KRB5;
  }
  // 生成该格式要求的随机主密钥。
  int create(CryptoRandom *random, bufferptr& secret) override;
  // 检查材料是否达到主密钥所需长度。
  int validate_secret(const bufferptr& secret) override;
  // 为指定用途集合预先建立运算状态。
  CryptoKeyHandler *get_key_handler_ext(const bufferptr& secret, const std::vector<uint32_t>& usages, string& error) override;
};

// 将获取到的 OpenSSL 算法对象交给智能指针管理。
struct EVPCipherDeleter {
  // 释放算法引用时使用与获取接口配套的释放函数。
  void operator()(EVP_CIPHER* ptr) const noexcept {
    if (ptr) {
      EVP_CIPHER_free(ptr);
    }
  }
};

// 为单次运算的上下文提供独立的释放方式。
struct EVPCipherCtxDeleter {
  // 正常结束和错误早退都由智能指针回收非空上下文。
  void operator()(EVP_CIPHER_CTX* ptr) const noexcept {
    if (ptr) {
      EVP_CIPHER_CTX_free(ptr);
    }
  }
};


// 主密钥长度以字节计，对应 256 位。
static constexpr const std::size_t AES256KRB5_KEY_LEN{32};
// 随机前缀占用一个十六字节分组。
static constexpr const std::size_t AES256KRB5_BLOCK_LEN{16};
// 随密文携带的认证码只占二十四字节。
static constexpr const std::size_t AES256KRB5_HASH_LEN{24};
// 完整摘要需要四十八字节的临时空间。
static constexpr const std::size_t SHA384_LEN{48};

// 按用途缓存密钥材料，每次运算另建独立上下文。
class CryptoAES256KRB5KeyHandler : public CryptoKeyHandler {
  // 持有可供多次初始化运算上下文的算法对象。
  std::unique_ptr<EVP_CIPHER, EVPCipherDeleter> cipher;

  // 每个用途编号对应一组完整性和加解密材料。
  struct usage_keys {
    // 完整性密钥的实际存储由缓冲链持有。
    ceph::bufferlist ki;
    // 指向上方连续化后的字节，供只读操作直接使用。
    const unsigned char *ki_raw = nullptr;
    // 加密和解密共同使用的密钥存储。
    ceph::bufferlist ke;
    // 借用加解密材料的连续地址，不单独释放。
    const unsigned char *ke_raw = nullptr;
  };

  // 保护运行期按用途查找和补建缓存的整个过程。
  mutable ceph::mutex lock = ceph::make_mutex("CryptoAES256KRB5KeyHandler");
  // 按用途编号索引，已成功初始化的节点随处理器保留。
  mutable std::map<uint32_t, usage_keys> keys;

  // 为同一用途分别准备完整性密钥和加解密密钥。
  int do_init_usage_keys(uint32_t usage, usage_keys *uk, ostringstream& err) const {
    // 先生成完整性材料，长度与该格式的认证码一致。
    int r = calc_kx(secret, usage,
                    0x55 /* Ki type */,
                    AES256KRB5_HASH_LEN /* 192 bit */,
                    uk->ki,
                    err);
    // 第一步失败立即返回，调用方负责丢弃不完整的条目。
    if (r < 0) {
      return r;
    }
    // 固定连续存储地址，后续只读路径不再重排缓冲链。
    uk->ki_raw = reinterpret_cast<const unsigned char *>(uk->ki.c_str()); /* needed so that we can use ki in const methods */

    // 用另一类型标识准备加解密材料，仍绑定同一用途。
    r = calc_kx(secret, usage,
                0xAA /* Ke type */,
                32 /* 256 bit */,
                uk->ke,
                err);
    // 只有两种材料均生成成功，该用途才能交给调用方。
    if (r < 0) {
      return r;
    }
    // 缓存由缓冲链持有的连续地址，生命周期随该条目。
    uk->ke_raw = reinterpret_cast<const unsigned char *>(uk->ke.c_str()); /* same reason as with ki */

    return 0;
  }

  // 查询或延迟初始化指定用途的密钥对。
  const usage_keys *get_usage_keys(uint32_t usage) const {
    // 查找、插入和初始化共用一把锁，其他线程不会看到半成品。
    std::unique_lock l(lock);
    // 原地尝试插入，已有编号直接复用原节点。
    auto [it, inserted] = keys.emplace(std::piecewise_construct, std::forward_as_tuple(usage), std::forward_as_tuple());
    // 只有本次新建的条目才需要派生材料。
    if (inserted) {
      std::ostringstream ss;
      // 在释放锁之前完成两种材料及其只读地址的初始化。
      int r = do_init_usage_keys(usage, &it->second, ss);
      // 失败时删除占位节点，下次查询同一用途仍可重试。
      if (r < 0) {
        keys.erase(it);
        return nullptr;
      }
    }
    // 返回后自动解锁，其他用途的插入不会使已有映射节点失效。
    return &it->second;
  }

static void dump_buf(CephContext *cct, string title, const unsigned char *buf, int len)
{
  std::stringstream ss;
  ss << std::endl << title << std::endl;
  for (int i = 0; i < len; ++i) {
    if (i != 0 && i % 16 == 0) {
      ss << std::endl;
    }
    ss << fmt::format("{:02x} ", buf[i]);
  }
  ss << std::endl;
  ldout(cct, 0) << ss.str() << dendl;
}
    
  // 对可选初始向量和输入数据计算认证码，按调用方要求截取前部字节。
  static int calc_hmac_sha384(const unsigned char *data, 
                       int data_len,
                       const unsigned char* hmac_key,
                       int key_size,
                       const unsigned char *iv,
                       int iv_size,
                       char *out,
                       int out_size,
                       ostringstream& err) {
    unsigned int len = 0;
    char _out[SHA384_LEN];
    char *pout;
    // 输出区不足以容纳完整摘要时先使用局部数组。
    bool need_trim = (out_size < (int)sizeof(_out));
    if (need_trim) {
      pout = _out;
    } else {
      // 容量足够时可以直接写入调用方的输出区。
      pout = out;
    }

    /* IV is prepended to the plaintext */
    // 将初始向量放在数据之前，派生密钥时此段长度为零。
    ceph::bufferptr iv_buf(reinterpret_cast<const char *>(iv), iv_size);
    ceph::bufferlist source;
    source.push_back(iv_buf);
    // 追加本次参与计算的字节，认证密文时传入的是加密后的数据。
    source.append((const char *)data, data_len);

    // 以完整输入计算摘要，实际输出长度由底层写回。
    HMAC(EVP_sha384(), hmac_key, key_size,
         reinterpret_cast<const unsigned char *>(source.c_str()), source.length(),
         (unsigned char *)pout, &len);

    // 完整长度不符合预期时报告运算失败，不再截取结果。
    if (len != SHA384_LEN) {
      err << "Unexpected calculated SHA384 length";
      return -EIO;
    }

    // 仅在需要缩短时复制前缀并把返回长度调整为实际字节数。
    if (need_trim) {
      memcpy(out, pout, out_size);
      len = out_size;
    }

    return len;
  }

  // 按协议布局编码用途、材料类别和目标长度，生成指定的密钥材料。
  static int calc_kx(const ceph::bufferptr& secret,
              uint32_t usage,
              uint8_t type,
              int k,
              ceph::bufferlist& out,
              ostringstream& err) {

    // 固定字段紧密排列，避免把编译器对齐填充计入输入。
    struct plain_data {
      // 四字节前缀表示本次派生使用的计数值。
      unsigned char prefix[4] = { 0, 0, 0, 1 };
      // 用途编号让不同协议用途使用各自的材料。
      uint32_t usage;
      // 类型字节区分完整性与加解密用途。
      uint8_t type;
      // 固定零字节将类型和目标长度隔开。
      uint8_t c = 0;
      // 输入结构中的目标长度以位计。
      uint32_t k;

      // 将用途和位数转为大端序，调用方提供的长度单位是字节。
      plain_data(uint32_t _usage, uint8_t _type, uint32_t _k) :
        usage(native_to_big<uint32_t>(_usage)),
        type(_type),
        k(native_to_big<uint32_t>(_k * 8)) {}
    } __attribute__((packed)) data(usage, type, k);

    // 复制紧凑布局的全部字节作为摘要输入。
    ceph::bufferptr bp(reinterpret_cast<char *>(&data), sizeof(data));

    ceph::bufferptr sha384(SHA384_LEN);
    // 用原始密钥计算完整摘要，派生路径不附加初始向量。
    int r = calc_hmac_sha384((const unsigned char *)bp.c_str(), bp.length(),
                             reinterpret_cast<const unsigned char *>(secret.c_str()),
                             secret.length(),
                             nullptr, 0, /* no IV */
                             sha384.c_str(),
                             SHA384_LEN,
                             err);

    bufferlist bl;
    // 取摘要前 k 个字节交给输出链，调用方仍须检查返回状态。
    bl.append(sha384);
    bl.splice(0, k, &out);

    return r;
  }

  // 用指定用途的密钥加密带随机前缀的连续明文。
  int encrypt_AES256_CTS(CephContext *cct,
                         ceph::bufferlist& plaintext,
                         const unsigned char* iv, int iv_size,
                         uint32_t usage,
                         unsigned char *ciphertext,
                         int ciphertext_len) const {
    // 初始化未取得算法对象时不能开始运算。
    if (!cipher) {
      return -EINVAL; /* initialization error */
    }

    // 密文区至少要容纳与明文等长的结果。
    if ((size_t)ciphertext_len < plaintext.length()) {
      return -EINVAL;
    }

    // 指定双方共同使用的 CS3 密文窃取模式。
    OSSL_PARAM params[2] = { OSSL_PARAM_construct_utf8_string(OSSL_CIPHER_PARAM_CTS_MODE, (char *)"CS3", 0),
      OSSL_PARAM_construct_end()};

    // 为本次操作独立分配上下文，函数退出时自动回收。
    std::unique_ptr<EVP_CIPHER_CTX, EVPCipherCtxDeleter> ctx{EVP_CIPHER_CTX_new()};
    // 分配失败以输入输出错误上报。
    if (!ctx) {
      ldout(cct, 20) << "EVP_CIPHER_CTX_new() returned null" << dendl;
      return -EIO;
    }

    // 按用途取得配套材料，缓存未命中时在锁内补建。
    auto *uk = get_usage_keys(usage);
    // 未取得材料时终止，不能改用默认用途。
    if (!uk) {
      ldout(cct, 0) << "ERROR: usage keys is null, cannot encrypt" << dendl;
      return -EIO;
    }

    // 把用途对应的加密密钥、初始向量和模式绑定到本次上下文。
    if (!EVP_EncryptInit_ex2(ctx.get(), cipher.get(), uk->ke_raw, iv, params)) {
      ldout(cct, 20) << "EVP_EncryptInit() failed" << dendl;
      return -EIO;
    }

    int encrypted_len = 0;
    int len;

    // 一次提交合并后的完整输入，由后端写回本次输出长度。
    auto ret = EVP_EncryptUpdate(ctx.get(), ciphertext + encrypted_len, &len, (const unsigned char *)plaintext.c_str(), plaintext.length());
    // 更新失败时不把局部密文长度作为成功结果。
    if (ret != 1) {
      ldout(cct, 20) << "EVP_EncryptUpdate(len=" << plaintext.length() << ") returned " << ret << dendl;
      return -EIO;
    }
    // 下次写入从已生成的密文末尾开始。
    encrypted_len += len;

    // 收尾阶段继续写入剩余输出，失败统一返回负错误码。
    ret = EVP_EncryptFinal_ex(ctx.get(), ciphertext + encrypted_len, &len);
    if (ret != 1) {
      ldout(cct, 20) << "EVP_EncryptFinal_ex() returned " << ret << dendl;
      return -EIO;
    }
    // 合并两阶段写入量，供后续认证码计算使用。
    encrypted_len += len;

    return encrypted_len;
  }

  // 按与发送端一致的模式解密已核对认证码的密文。
  int decrypt_AES256_CTS(ceph::bufferlist& ciphertext, 
                         const unsigned char* key, const unsigned char* iv, 
                         int iv_size,
                         ceph::bufferptr& plaintext) const {
    // 缺少已初始化的算法对象时报告参数错误。
    if (!cipher) {
      return -EINVAL; /* initialization error really */
    }

    // 恢复发送端采用的 CS3 模式。
    OSSL_PARAM params[2] = { OSSL_PARAM_construct_utf8_string(OSSL_CIPHER_PARAM_CTS_MODE, (char *)"CS3", 0),
      OSSL_PARAM_construct_end()};

    // 独立上下文由局部智能指针持有，错误返回时同样释放。
    std::unique_ptr<EVP_CIPHER_CTX, EVPCipherCtxDeleter> ctx{EVP_CIPHER_CTX_new()};
    // 分配失败后不能继续初始化解密状态。
    if (!ctx) {
      return -EIO;
    }

    // 使用调用方已选好的用途密钥和初始向量启动解密。
    if (!EVP_DecryptInit_ex2(ctx.get(), cipher.get(), key, iv, params)) {
      return -EIO;
    }

    int len;
    // 从临时明文缓冲区起点开始累计实际写入字节数。
    auto dest = reinterpret_cast<unsigned char *>(plaintext.c_str());
    int plaintext_len = 0;

    int max = ciphertext.length();
    auto iter = ciphertext.cbegin();
    // 按链中各段的顺序消耗密文，直到迭代器抵达末尾。
    while (!iter.end()) {
      const char *p;
      // 借用下一段连续内存并同步推进输入位置。
      int chunk_len = iter.get_ptr_and_advance(max, &p);

      // 将该段输出接在已解密字节之后，任一段失败即停止。
      if (EVP_DecryptUpdate(ctx.get(), dest + plaintext_len, &len, (const unsigned char *)p, chunk_len) != 1) {
        return -EIO;
      }
      // 输出位置按后端实际写入量推进。
      plaintext_len += len;
    }

    // 最后提交收尾结果，只有成功后外层才会采用明文。
    if (EVP_DecryptFinal_ex(ctx.get(), dest + plaintext_len, &len) != 1) {
      return -EIO;
    }
    plaintext_len += len;

    return 0;
  }

public:
  // 声明固定分组大小，实际算法和密钥由初始化入口安装。
  CryptoAES256KRB5KeyHandler() : CryptoKeyHandler(CryptoKeyHandler::BLOCK_SIZE_16B()) {}
  // 销毁缓存节点并通过专用释放器归还算法引用。
  ~CryptoAES256KRB5KeyHandler() = default;

  using CryptoKeyHandler::encrypt_ext;
  using CryptoKeyHandler::decrypt_ext;
  using CryptoKeyHandler::encrypt;

  // 在处理器交给调用方之前获取算法并预置指定用途。
  int init(const ceph::bufferptr& s, const std::vector<uint32_t>& usages, ostringstream& err) {
    // 通过 OpenSSL 获取支持密文窃取的算法实现。
    cipher.reset(EVP_CIPHER_fetch(NULL, "AES-256-CBC-CTS", NULL));
    // 无法获取算法时说明初始化失败原因，交由工厂回收对象。
    if (!cipher) {
      err << "Failed to fetch OpenSSL cipher AES-256-CBC-CTS";
      return -EINVAL;
    }
    // 保留主密钥，运行期遇到新用途时还需要它。
    secret = s;
    // 未指定用途时沿用基类默认值，否则首项作为默认用途。
    if (usages.size() > 0) {
      default_usage = usages[0];
    }

    // 发布前逐项建立缓存，运行期还可按需增加其他编号。
    for (auto usage : usages) {
      auto& uk = keys[usage];
      // 同时准备两类密钥和对应的连续地址。
      int r = do_init_usage_keys(usage, &uk, err);
      // 任一预置用途失败都放弃整个处理器。
      if (r < 0) {
        return -EIO;
      }
    }

    return 0;
  }

  // 先加密随机前缀和业务数据，再把认证码附在密文之后。
  int encrypt_ext(CephContext *cct, uint32_t usage,
                  const ceph::bufferlist& in,
                  const ceph::bufferlist *confounder,
                  ceph::bufferlist& out,
                  std::string* /* unused */) const override {
    ldout(cct, 20) << "CryptoAES256KRB5KeyHandler::encrypt()" << dendl;
    // encrypted (confounder | data) | hash
    // 临时输出同时容纳一个前缀分组、等长业务数据和固定认证码。
    ceph::bufferptr out_tmp{static_cast<unsigned>(
      AES256KRB5_BLOCK_LEN + in.length() + AES256KRB5_HASH_LEN)};

    /* encrypted (confounder data) */
    char *aes_enc = out_tmp.c_str();
    // 此长度只覆盖待加密区域，尾部认证码另行生成。
    int aes_enc_len = AES256KRB5_BLOCK_LEN + in.length();

    ceph::bufferlist incopy;
    bufferptr confounder_buf(AES256KRB5_BLOCK_LEN);

    // 通常由本地随机源生成一个分组的前缀。
    if (!confounder) {
      cct->random()->get_bytes(confounder_buf.c_str(), confounder_buf.length());
      incopy.append(confounder_buf);
    } else {
      // 显式提供的前缀必须恰好占一组，长度不合时不写入输出。
      if (confounder->length() != AES256KRB5_BLOCK_LEN) {
        ldout(cct, 0) << "ERROR: confounder length is expected to be equal to block size (" << AES256KRB5_BLOCK_LEN << ")" << dendl;
        return -EINVAL;
      }
      // 合法的外部前缀直接放在业务数据之前。
      incopy.append(*confounder);
    }

    // combine confounder with input data
    // 将业务数据接到前缀后，形成一次加密的输入。
    incopy.append(in);

    // reinitialize IV each time. It might be unnecessary depending on
    // actual implementation but at the interface layer we are obliged
    // to deliver IV as non-const.
    static_assert(strlen_ct(CEPH_AES_IV) == AES256KRB5_BLOCK_LEN);
    unsigned char iv[AES_BLOCK_LEN];
    // 每次从全零初始向量开始，接收方采用相同约定。
    memset(iv, 0, sizeof(iv));

    // 按用途选择加密材料并写入临时缓冲区的前部。
    int r = encrypt_AES256_CTS(cct, incopy, iv, sizeof(iv), usage, (unsigned char *)aes_enc, aes_enc_len);
    // 加密失败直接传播错误，输出链尚未改变。
    if (r < 0) {
      return r;
    }
    // 后续认证计算采用实际生成的密文字节数。
    aes_enc_len = r;

    // 将认证码的写入位置设在等长密文区域之后。
    char *hmac = out_tmp.c_str() + AES256KRB5_BLOCK_LEN + in.length();

    // 再取同一用途的完整性材料，和前面的加密密钥配套。
    auto *uk = get_usage_keys(usage);
    // 未取得密钥对时不交付缺少认证码的密文。
    if (!uk) {
      ldout(cct, 0) << "ERROR: usage keys is null, cannot encrypt" << dendl;
      return -EIO;
    }

    ostringstream err;
    // 对初始向量及密文计算截短的认证码。
    r = calc_hmac_sha384((const unsigned char *)aes_enc, aes_enc_len, 
                         uk->ki_raw, uk->ki.length(),
                         iv, sizeof(iv),
                         hmac, AES256KRB5_HASH_LEN, err);
    // 计算失败时丢弃整份临时结果。
    if (r < 0) {
      return r;
    }

    // 两步均成功后才将完整封装追加到输出链。
    out.append(out_tmp);
    return 0;
  }

  // 先验证收到的认证码，再解密并剥离随机前缀。
  int decrypt_ext(CephContext *cct, uint32_t usage,
                  const ceph::bufferlist& in,
                  ceph::bufferlist& out,
                  std::string* /* unused */) const override {

    ldout(cct, 20) << "CryptoAES256KRB5KeyHandler::decrypt()" << dendl;
    // 即使业务数据为空，输入也须容纳一个前缀分组和完整标签。
    if (in.length() < AES256KRB5_BLOCK_LEN + AES256KRB5_HASH_LEN) { /* minimum size: confounder + hmac */
      return -EINVAL;
    }

    // needed because of .c_str() on const. It's a shallow copy.
    // 在副本上拆分输入，保留调用方原有缓冲链。
    bufferlist incopy(in);

    ceph::bufferlist indata;

    /* after this:
     * indata holds: encrypted (confounder | plaintext)
     * incopy holds: hmac hash of indata
     */
    // 取出标签之前的全部密文，副本中只留下尾部认证码。
    incopy.splice(0, in.length() - AES256KRB5_HASH_LEN, &indata);

    auto& inhash = incopy;

    // make a local, modifiable copy of IV.
    static_assert(strlen_ct(CEPH_AES_IV) == AES_BLOCK_LEN);
    unsigned char iv[AES_BLOCK_LEN];
    // 使用与发送端相同的全零初始向量。
    memset(iv, 0, sizeof(iv));

    // 一次取得该用途的完整性密钥和解密密钥。
    auto *uk = get_usage_keys(usage);
    // 缺少配套材料时无法核对输入，返回运算错误。
    if (!uk) {
      ldout(cct, 0) << "ERROR: usage keys is null, cannot encrypt" << dendl;
      return -EIO;
    }

    /* first need to compare hmac to calculated hmac */
    char hmac[AES256KRB5_HASH_LEN];
    ostringstream err;
    // 按发送时相同的字节顺序重新计算认证码。
    int r = calc_hmac_sha384((const unsigned char *)indata.c_str(), indata.length(),
                             uk->ki_raw, uk->ki.length(),
                             iv, sizeof(iv),
                             hmac, sizeof(hmac), err);
    // 运算本身失败时透传错误，不继续比较。
    if (r < 0) {
      return r;
    }

    int len = r;

    // 返回长度与随包标签不一致时拒绝该输入。
    if ((size_t)len != inhash.length()) {
      return -EPERM;
    }

    // 标签内容不匹配同样返回权限错误，不进入解密阶段。
    if (memcmp(hmac, inhash.c_str(), sizeof(hmac)) != 0) {
      return -EPERM;
    }

    /* will consist of confounder | plaintext */
    // 临时明文区还要容纳开头的随机分组。
    bufferptr tmp_out(indata.length());

    // 使用同一用途的加解密材料恢复前缀和业务数据。
    r = decrypt_AES256_CTS(indata, 
                           uk->ke_raw, iv, sizeof(iv),
                           tmp_out);
    // 后端失败时不把临时明文追加到调用方输出。
    if (r < 0) {
      return r;
    }

    auto confounder_len = AES256KRB5_BLOCK_LEN;

    // 先检查能否完整扣除前缀，再计算业务数据长度。
    if (tmp_out.length() < confounder_len) {
      /* should at least consist of the confounder */
      return -EPERM;
    }

    // 减去一个分组后剩余部分才是调用方需要的明文。
    int data_len = tmp_out.length() - AES256KRB5_BLOCK_LEN;

    // 跳过随机前缀，只向输出链追加业务字节。
    out.append(tmp_out.c_str() + AES256KRB5_BLOCK_LEN, data_len);

    return 0;
  }

  // 此处估算只计入显式传入的前缀，空指针时未计入后端生成的随机分组。
  std::size_t enc_size(const in_slice_t& in,
                       const in_slice_t *confounder) const override {
    return 24 + (confounder ? confounder->length : 0 ) + in.length;
  }
};


// ------------------------------------------------------------

// 为 AES256KRB5 生成三十二字节主密钥。
int CryptoAES256KRB5::create(CryptoRandom *random, bufferptr& secret)
{
  bufferptr buf(AES256KRB5_KEY_LEN);
  // 随机源填充成功后才把临时缓冲区转交调用方。
  random->get_bytes(buf.c_str(), buf.length());
  secret = std::move(buf);
  return 0;
}

// 校验输入是否至少具备主密钥所需的字节数。
int CryptoAES256KRB5::validate_secret(const bufferptr& secret)
{
  // 长度不足返回参数错误，较长输入不在此处截取。
  if (secret.length() < AES256KRB5_KEY_LEN) {
    return -EINVAL;
  }

  return 0;
}

// 为给定主密钥和预置用途建立一份独立的算法处理器。
CryptoKeyHandler *CryptoAES256KRB5::get_key_handler_ext(const bufferptr& secret,
                                                        const std::vector<uint32_t>& usages,
                                                        string& error)
{
  CryptoAES256KRB5KeyHandler *ckh = new CryptoAES256KRB5KeyHandler;
  ostringstream oss;
  // 获取算法或预置用途失败时保存原因并释放部分初始化的对象。
  if (ckh->init(secret, usages, oss) < 0) {
    error = oss.str();
    delete ckh;
    return NULL;
  }
  // 初始化成功后由调用方管理处理器的生命周期。
  return ckh;
}




// --


// ---------------------------------------------------

// 按兼容的密钥记录布局编码，运行期缓存不会随记录传递。
void CryptoKey::encode(bufferlist& bl) const
{
  using ceph::encode;
  // 没有处理器时取得空缓冲区，仍可写出记录头。
  const bufferptr &secret = get_secret();
  // 类型决定接收端选择的算法，创建时间随原记录保留。
  encode(type, bl);
  encode(created, bl);
  // 长度字段为十六位，编码方使用的材料须能以此表示字节数。
  __u16 len = secret.length();
  encode(len, bl);
  // 直接追加密钥内容，不再嵌套一层缓冲区长度。
  bl.append(secret);
}

// 从密钥记录重建运算上下文，沿用记录内的创建时间。
void CryptoKey::decode(bufferlist::const_iterator& bl)
{
  using ceph::decode;
  // 先读类型和时间，后续安装失败时这里不会回滚已读字段。
  decode(type, bl);
  decode(created, bl);
  __u16 len;
  // 按记录内的字节数界定密钥材料。
  decode(len, bl);
  bufferptr tmp;
  // 深复制使密钥存储与输入消息的缓冲区分离。
  bl.copy_deep(len, tmp);
  // 将不支持的类型或材料安装错误转为解码异常。
  if (_set_secret(type, tmp) < 0)
    throw ceph::buffer::malformed_input("malformed secret");
}

void CryptoKey::dump(Formatter *f) const
{
  f->dump_int("type", type);
  f->dump_string("type_str", CryptoManager::get_key_type_name(type));
  f->dump_stream("created") << created;
}

std::list<CryptoKey> CryptoKey::generate_test_instances()
{
  std::list<CryptoKey> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().type = CEPH_CRYPTO_AES;
  ls.back().set_secret(
    CEPH_CRYPTO_AES, bufferptr("1234567890123456", 16), utime_t(123, 456));
  ls.back().created = utime_t(123, 456);
  return ls;
}

// 安装调用方提供的密钥和时间，向上层保留具体错误码。
int CryptoKey::set_secret(int type, const bufferptr& s, utime_t c)
{
  // 复用与解码相同的材料检查和处理器构造过程。
  int r = _set_secret(type, s);
  // 安装失败时不改写创建时间。
  if (r < 0)
    return r;
  this->created = c;
  return 0;
}

// 按材料是否为空和算法类型决定如何替换当前处理器。
int CryptoKey::_set_secret(int t, const bufferptr& s)
{
  // 零长度只释放当前引用并提前成功返回，不执行末尾的类型赋值。
  if (s.length() == 0) {
    ckh.reset();
    return 0;
  }

  // 有材料时创建临时算法驱动，具体处理器由密钥对象长期持有。
  CryptoHandler *ch = CryptoHandler::create(t);
  if (ch) {
    // 先检查材料，避免把不满足长度要求的输入交给后端。
    int ret = ch->validate_secret(s);
    // 校验失败只回收临时驱动，此时尚未替换旧处理器。
    if (ret < 0) {
      delete ch;
      return ret;
    }
    string error;
    // 直接用构造结果替换共享引用，失败返回空指针时旧引用也已释放。
    ckh.reset(ch->get_key_handler(s, error));
    // 处理器创建完毕后不再需要临时驱动。
    delete ch;
    // 后端给出错误说明时返回输入输出错误，不执行末尾赋值。
    if (error.length()) {
      return -EIO;
    }
  } else {
      // 未识别的算法编号不能建立处理器。
      return -EOPNOTSUPP;
  }
  // 非空材料沿正常路径安装完成后记录算法编号。
  type = t;
  return 0;
}

// 生成新材料并安装对应处理器，两步成功后才记录当前时间。
int CryptoKey::create(CephContext *cct, int t)
{
  // 按请求类型选择生成材料所需的临时驱动。
  CryptoHandler *ch = CryptoHandler::create(t);
  // 不支持的类型直接返回错误，日志仅在上下文存在时输出。
  if (!ch) {
    if (cct)
      lderr(cct) << "ERROR: cct->get_crypto_handler(type=" << t << ") returned NULL" << dendl;
    return -EOPNOTSUPP;
  }
  bufferptr s;
  // 正常生成路径需要有效的进程上下文提供随机源。
  int r = ch->create(cct->random(), s);
  // 生成调用返回后先释放驱动，再判断是否继续安装。
  delete ch;
  // 生成失败时保留原错误码，不采用临时材料。
  if (r < 0)
    return r;

  // 走统一安装路径，建立可供后续运算复用的处理器。
  r = _set_secret(t, s);
  // 安装失败不更新时间，调用方仍须检查返回值。
  if (r < 0)
    return r;
  // 取本地时钟作为这把新密钥的创建时刻。
  created = ceph_clock_now();
  return r;
}

void CryptoKey::print(std::ostream &out) const
{
  out << encode_base64();
}

void CryptoKey::to_str(std::string& s) const
{
  const bufferptr &secret = get_secret();
  int len = secret.length() * 4;
  char buf[len];
  hex2str(secret.c_str(), secret.length(), buf, len);
  s = buf;
}

void CryptoKey::encode_formatted(string label, Formatter *f, bufferlist &bl)
{
  f->open_object_section(label.c_str());
  f->dump_string("key", encode_base64());
  f->close_section();
  f->flush(bl);
}

void CryptoKey::encode_plaintext(bufferlist &bl)
{
  bl.append(encode_base64());
}

// 统一为编码路径提供可借用的密钥缓冲区引用。
const bufferptr& CryptoKey::get_secret() const
{
  // 无处理器时返回静态空对象，避免返回临时对象的引用。
  static bufferptr const z;
  const bufferptr &secret = ckh ? ckh->secret : z;
  return secret;
}


// ------------------

// 根据密钥记录中的类型创建由调用方管理的算法驱动。
CryptoHandler *CryptoHandler::create(int type)
{
  switch (type) {
  // 直通、常规 AES 和按用途派生的实现分别拥有独立驱动。
  case CEPH_CRYPTO_NONE:
    return new CryptoNone;
  case CEPH_CRYPTO_AES:
    return new CryptoAES;
  case CEPH_CRYPTO_AES256KRB5:
    return new CryptoAES256KRB5;
  // 未知类型不回退到直通实现。
  default:
    return NULL;
  }
}

// 预先创建各类型共享驱动，并登记管理器可识别的编号。
CryptoManager::CryptoManager(CephContext *_cct) : cct(_cct) {
  // 每个驱动交给独立共享指针，查询时无需重新分配。
  crypto_none.reset(CryptoHandler::create(CEPH_CRYPTO_NONE));
  crypto_aes.reset(CryptoHandler::create(CEPH_CRYPTO_AES));
  crypto_aes256krb5.reset(CryptoHandler::create(CEPH_CRYPTO_AES256KRB5));

  // 支持集合包括无加密类型，不能据此推断安全分类。
  supported_crypto_types = { CEPH_CRYPTO_NONE, CEPH_CRYPTO_AES, CEPH_CRYPTO_AES256KRB5 };
}

// 按编号返回管理器已持有的驱动引用。
std::shared_ptr<CryptoHandler> CryptoManager::get_handler(int type)
{
  // 各已知编号分别映射到构造时创建的实例。
  switch (type) {
    case CEPH_CRYPTO_NONE:
      return crypto_none;
    case CEPH_CRYPTO_AES:
      return crypto_aes;
    case CEPH_CRYPTO_AES256KRB5:
      return crypto_aes256krb5;
    // 未识别的编号统一返回空指针。
    default:
      break;
  };
  return nullptr;
}

// 把不区分大小写的算法短名称解析为密钥类型。
int CryptoManager::get_key_type(const std::string& s)
{
  auto l = s;
  // 在副本上转小写，保留调用方原始字符串。
  std::transform(l.begin(), l.end(), l.begin(), ::tolower);
  // 普通 AES 和带用途的 AES256KRB5 使用不同名称。
  if (l == "aes") {
    return CEPH_CRYPTO_AES;
  }
  if (l == "aes256k") {
    return CEPH_CRYPTO_AES256KRB5;
  }
  // 只有显式指定无加密的名称才映射为直通类型。
  if (l == "none") {
    return CEPH_CRYPTO_NONE;
  }
  // 无法解析时返回未找到错误，区别于合法的零号类型。
  return -ENOENT;
}

// 将已知类型转回配置使用的短名称。
std::string_view CryptoManager::get_key_type_name(int type)
{
  switch (type) {
    case CEPH_CRYPTO_NONE:
      return "none"sv;
    case CEPH_CRYPTO_AES256KRB5:
      return "aes256k"sv;
    case CEPH_CRYPTO_AES:
      return "aes"sv;
    // 未知编号返回占位字符串，不能作为有效类型名重新解析。
    default:
      return "???"sv;
  }
}

// 返回密钥策略认定的安全类型集合，当前只包含 AES256KRB5。
const std::set<int>& CryptoManager::get_secure_key_types()
{
  static const std::set<int> secure_keys{CEPH_CRYPTO_AES256KRB5};
  return secure_keys;
}

// 判断管理器是否支持给定编号，范围比安全类型集合更广。
bool CryptoManager::crypto_type_supported(int type) const
{
  return supported_crypto_types.find(type) != supported_crypto_types.end();
}

} // namespace TOPNSPC::auth

#pragma clang diagnostic pop
#pragma GCC diagnostic pop
