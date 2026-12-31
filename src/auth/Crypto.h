// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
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

#ifndef CEPH_AUTH_CRYPTO_H
#define CEPH_AUTH_CRYPTO_H

#include "include/common_fwd.h"
#include "include/sha_digest.h"
#include "include/types.h"
#include "include/utime.h"
#include "include/buffer.h"

#include <memory>
#include <set>
#include <string>
#include <vector>

class CryptoKeyContext;
namespace ceph { class Formatter; }

namespace TOPNSPC::auth {

/*
 * Random byte stream generator suitable for cryptographic use
 */
// 为密钥生成和协议随机前缀提供系统随机字节。
class CryptoRandom {
public:
  // 选择平台随机源，需要设备时在构造阶段打开。
  CryptoRandom(); // throws on failure
  // 仅设备读取路径持有需要关闭的文件描述符。
  ~CryptoRandom();
  /// copy up to 256 random bytes into the given buffer. throws on failure
  // 调用方提供可写区，长度以字节计，读取失败以异常上报。
  void get_bytes(char *buf, int len);
private:
  // 以只读方式打开随机设备，失败时不返回无效描述符。
  static int open_urandom();
  // 在支持 getentropy 的实现中，负值表示直接使用系统调用。
  const int fd;
};

/*
 * some per-key context that is specific to a particular crypto backend
 */
// 把算法相关的预处理结果绑定到一份密钥，供后续操作复用。
class CryptoKeyHandler {
public:
  // The maximum size of a single block for all descendants of the class.
  // 限定派生实现声明的最大分组字节数，不含额外认证标签。
  static constexpr std::size_t MAX_BLOCK_SIZE {16};

  // A descendant pick-ups one from these and passes it to the ctor template.
  // 直通实现没有分组要求。
  typedef std::integral_constant<std::size_t,  0> BLOCK_SIZE_0B;
  // 两种 AES 实现均声明十六字节分组。
  typedef std::integral_constant<std::size_t, 16> BLOCK_SIZE_16B;

  // 输入切片只借用调用方提供的连续内存。
  struct in_slice_t {
    // 可读取的字节数，不依赖字符串结束符。
    const std::size_t length;
    // 在运算完成前由调用方保持有效。
    const unsigned char* const buf;
  };

  // 输出切片描述可写范围，实际写入量由操作返回。
  struct out_slice_t {
    // 调用方提供的容量，以字节计。
    const std::size_t max_length;
    // 加密接口可用空指针查询后端估算的输出长度。
    unsigned char* const buf;
  };

  // 保存原始密钥缓冲区，供编码和计算消息认证码使用。
  ceph::bufferptr secret;

  // 在编译期检查具体后端的分组大小是否超出公共上限。
  template <class BlockSizeT>
  CryptoKeyHandler(BlockSizeT) {
    static_assert(BlockSizeT::value <= MAX_BLOCK_SIZE);
  }

  // 未显式指定用途时使用此编号，支持按用途派生的实现可在初始化时改写。
  uint32_t default_usage{0};

  // 允许共享指针经基类析构释放具体算法资源。
  virtual ~CryptoKeyHandler() {}

  // 处理器是否含有非空密钥字节，与处理器指针是否存在分开判断。
  operator bool()const {
    return secret.length() > 0;
  }

  // 相等判断只比较密钥内容，不比较默认用途。
  bool operator==(const CryptoKeyHandler &rhs) const {
    return 0 == secret.cmp(rhs.secret);
  }

  // 普通缓冲链加密沿用默认用途，随机前缀交由后端决定。
  virtual int encrypt(CephContext *cct,
                      const ceph::buffer::list& in,
		      ceph::buffer::list& out, std::string *error) const {
    return encrypt_ext(cct, default_usage, in, nullptr, out, error);
  }

  // 显式指定用途时仍由后端准备所需的随机前缀。
  virtual int encrypt_ext(CephContext *cct,
                          uint32_t usage,
                          const ceph::buffer::list& in,
                          ceph::buffer::list& out, std::string *error) const {
    return encrypt_ext(cct, usage, in, nullptr, out, error);
  }

  /* should either used internally, or for unitests. Confounder should be nullptr otherwise */
  // 内部调用可传入已有前缀并沿用默认用途。
  virtual int encrypt_ext(CephContext *cct,
                          const ceph::buffer::list& in,
                          const ceph::buffer::list *confounder,
                          ceph::buffer::list& out, std::string *error) const {
    return encrypt_ext(cct, default_usage, in, confounder, out, error);
  }

  // 具体后端接收用途和可选前缀，缓冲链接口用整数报告状态。
  virtual int encrypt_ext(CephContext *cct,
                          uint32_t usage,
                          const ceph::buffer::list& in,
                          const ceph::buffer::list *confounder,
                          ceph::buffer::list& out, std::string *error) const = 0;

  // 默认解密必须与发送端使用相同的密钥用途。
  virtual int decrypt(CephContext *cct,
                      const ceph::buffer::list& in,
		      ceph::buffer::list& out, std::string *error) const {
    return decrypt_ext(cct, default_usage, in, out, error);
  }

  // 由算法实现按指定用途恢复明文并报告失败。
  virtual int decrypt_ext(CephContext *cct,
                          uint32_t usage,
                          const ceph::buffer::list& in,
                          ceph::buffer::list& out, std::string *error) const = 0;

  // 未提供长度估算的后端默认返回零。
  virtual std::size_t enc_size(const in_slice_t& in,
                       const in_slice_t *confounder) const {
    return 0;
  }

  // 连续输入按默认用途加密，返回字节数而非缓冲链接口的状态码。
  std::size_t encrypt(CephContext *cct,
                              const in_slice_t& in,
			      const out_slice_t& out) const {
    return encrypt_ext(cct, default_usage, in, nullptr, out);
  }
  // 使用指定用途，保留由后端生成前缀的约定。
  std::size_t encrypt_ext(CephContext *cct,
                              uint32_t usage,
                              const in_slice_t& in,
			      const out_slice_t& out) const {
    return encrypt_ext(cct, usage,
                       in, nullptr, out);
  }
  // 已提供前缀的切片仍可沿用默认用途编号。
  std::size_t encrypt_ext(CephContext *cct,
                              const in_slice_t& in,
                              const in_slice_t *confounder,
			      const out_slice_t& out) const {
    return encrypt_ext(cct, default_usage,
                       in, confounder, out);
  }
  // 未覆盖切片入口的后端通过缓冲链适配，失败时抛出异常。
  virtual std::size_t encrypt_ext(CephContext *cct,
                              uint32_t usage,
                              const in_slice_t& in,
                              const in_slice_t *confounder,
			      const out_slice_t& out) const;

  // 用默认用途把连续密文解到调用方的输出区。
  std::size_t decrypt(CephContext *cct,
                              const in_slice_t& in,
			      const out_slice_t& out) const {
    return decrypt_ext(cct, default_usage, in, out);
  }
  // 接收显式用途，通用实现将缓冲链错误转成异常。
  virtual std::size_t decrypt_ext(CephContext *cct,
                              uint32_t usage,
                              const in_slice_t& in,
			      const out_slice_t& out) const;

  // 对连续字节计算带密钥的消息认证码。
  sha256_digest_t hmac_sha256(const in_slice_t& in) const;
  // 按缓冲链顺序计算同一份认证码，无需先拼接所有分段。
  sha256_digest_t hmac_sha256(const ceph::bufferlist& in) const;
};

/*
 * match encoding of struct ceph_secret
 */
// 将可序列化的密钥描述和可复用的运算上下文封装在一起。
class CryptoKey {
protected:
  // 线上算法编号占两字节，默认值为零。
  __u16 type = 0;
  // 保存密钥创建时刻，区别于票据到期时间。
  utime_t created;

  // cache a pointer to the implementation-specific key handler, so we
  // don't have to create it for every crypto operation.
  // 密钥对象的副本共享已初始化的后端，替换时只更新本对象的引用。
  mutable std::shared_ptr<CryptoKeyHandler> ckh;

  // 校验材料并建立算法上下文，创建时间由外层维护。
  int _set_secret(int type, const ceph::buffer::ptr& s);

public:
  // 默认对象尚无可供运算的处理器。
  CryptoKey() = default;
  // 从给定时间和材料构造，构造函数不向调用方返回安装状态码。
  CryptoKey(int t, utime_t c, ceph::buffer::ptr const& s)
    : created(c) {
    _set_secret(t, s);
  }
  // 析构只释放本对象持有的共享引用。
  ~CryptoKey() = default;

  // 同时要求处理器存在且持有非空密钥字节。
  operator bool()const {
    return ckh && *ckh;
  }
  // 两个无处理器对象相等，否则由处理器比较密钥内容。
  bool operator==(const CryptoKey &rhs) const {
    return !ckh ? !rhs.ckh
                : rhs.ckh && *ckh == *rhs.ckh;
  }
  // 按类型、创建时间、长度和密钥字节的次序编码。
  void encode(ceph::buffer::list& bl) const;
  // 从输入复制材料并恢复算法上下文，安装失败抛出格式异常。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<CryptoKey> generate_test_instances();

  // 恢复默认状态，其他副本仍可保留原共享处理器。
  void clear() {
    *this = CryptoKey();
  }

  // 返回算法编号，消息会话工厂用它判断是否安装签名处理器。
  unsigned get_type() const { return type; }
  // 返回密钥自身的创建时刻。
  utime_t get_created() const { return created; }
  void print(std::ostream& out) const;

  // 安装成功才采用调用方提供的创建时间。
  int set_secret(int type, const ceph::buffer::ptr& s, utime_t created);

  // 仅判断是否缺少处理器，与按密钥长度判断的布尔转换不同。
  bool empty() const { return ckh.get() == nullptr; }

  // 将完整二进制密钥记录转成可保存到密钥环的 Base64 文本。
  void encode_base64(std::string& s) const {
    ceph::buffer::list bl;
    // 先编码元数据和密钥字节，确保反向转换时能恢复算法。
    encode(bl);
    ceph::bufferlist e;
    // 对整条记录编码，再补结束符供字符串赋值。
    bl.encode_base64(e);
    e.append('\0');
    s = e.c_str();
  }
  // 返回独立字符串，沿用相同的记录格式。
  std::string encode_base64() const {
    std::string s;
    encode_base64(s);
    return s;
  }
  // 先还原二进制记录，再走统一的密钥解码路径。
  void decode_base64(const std::string& s) {
    ceph::buffer::list e;
    e.append(s);
    ceph::buffer::list bl;
    // 解开文本包装后从记录起点读入密钥。
    bl.decode_base64(e);
    auto p = std::cbegin(bl);
    // 二进制解码同时重建处理器。
    decode(p);
  }

  void encode_formatted(std::string label, ceph::Formatter *f,
			ceph::buffer::list &bl);
  void encode_plaintext(ceph::buffer::list &bl);

  // --
  // 通过进程随机源生成指定类型的密钥，成功后记录创建时间。
  int create(CephContext *cct, int type);
  // 用默认用途加密缓冲链，调用方须先安装处理器。
  int encrypt(CephContext *cct, const ceph::buffer::list& in,
	      ceph::buffer::list& out,
	      std::string *error) const {
    // 缺少处理器违反调用前提，不能作为普通加密错误返回。
    ceph_assert(!empty()); // Bad key?
    return ckh->encrypt(cct, in, out, error);
  }
  // 用默认用途解密缓冲链，负值由协议层处理。
  int decrypt(CephContext *cct, const ceph::buffer::list& in,
	      ceph::buffer::list& out,
	      std::string *error) const {
    // 确认处理器存在后才转交密文和错误输出。
    ceph_assert(!empty()); // Bad key?
    return ckh->decrypt(cct, in, out, error);
  }
  // 按协议指定的用途编号选择加密材料。
  int encrypt_ext(CephContext *cct, uint32_t usage,
              const ceph::buffer::list& in,
	      ceph::buffer::list& out,
	      std::string *error) const {
    // 复用已安装的处理器，将用途原样传给算法后端。
    ceph_assert(!empty()); // Bad key?
    return ckh->encrypt_ext(cct, usage, in, out, error);
  }
  // 用与发送方一致的用途编号解密。
  int decrypt_ext(CephContext *cct, uint32_t usage,
              const ceph::buffer::list& in,
	      ceph::buffer::list& out,
	      std::string *error) const {
    // 调用前要求处理器存在，后端状态直接返回上层。
    ceph_assert(!empty()); // Bad key?
    return ckh->decrypt_ext(cct, usage, in, out, error);
  }

  // 沿用后端的只读输入切片布局。
  using in_slice_t = CryptoKeyHandler::in_slice_t;
  // 输出切片携带容量，内存仍归调用方。
  using out_slice_t = CryptoKeyHandler::out_slice_t;

  // 消息签名路径可直接提交连续的签名数据块。
  std::size_t encrypt(CephContext *cct, const in_slice_t& in,
		      const out_slice_t& out) {
    // 由已安装的处理器把结果写入调用方缓冲区。
    ceph_assert(!empty()); // Bad key?
    return ckh->encrypt(cct, in, out);
  }
  // 此切片重载当前转发到加密入口，和缓冲链解密的调用目标不同。
  std::size_t decrypt(CephContext *cct, const in_slice_t& in,
		      const out_slice_t& out) {
    ceph_assert(!empty()); // Bad key?
    return ckh->encrypt(cct, in, out);
  }

  // 消息协议可直接对分段保存的握手内容计算认证码。
  sha256_digest_t hmac_sha256(CephContext*, const ceph::buffer::list& in) const {
    ceph_assert(!empty()); // Bad key?
    // 后端按分段次序更新同一份摘要状态。
    return ckh->hmac_sha256(in);
  }

  // 对连续输入使用同一密钥计算认证码。
  sha256_digest_t hmac_sha256(CephContext *cct, const in_slice_t& in) const {
    ceph_assert(ckh);
    // 切片长度界定参与计算的字节范围。
    return ckh->hmac_sha256(in);
  }

  // 在输入长度之外多留一个最大分组，供旧版消息签名路径分配缓冲区。
  static constexpr std::size_t get_max_outbuf_size(std::size_t want_size) {
    return want_size + CryptoKeyHandler::MAX_BLOCK_SIZE;
  }

  void to_str(std::string& s) const;
private:
  // 借用处理器持有的密钥字节，无处理器时返回静态空缓冲区。
  const ceph::bufferptr& get_secret() const;
};
WRITE_CLASS_ENCODER(CryptoKey)


/*
 * Driver for a particular algorithm
 *
 * To use these functions, you need to call ceph::crypto::init(), see
 * common/ceph_crypto.h. common_init_finish does this for you.
 */

// 算法驱动负责生成和校验密钥，具体运算交给每把密钥的处理器。
class CryptoHandler {
public:
  // 调用方可经基类指针释放临时驱动。
  virtual ~CryptoHandler() {}
  // 返回该驱动对应的线上算法编号。
  virtual int get_type() const = 0;
  // 通过指定随机源生成算法需要的密钥材料。
  virtual int create(CryptoRandom *random, ceph::buffer::ptr& secret) = 0;
  // 在建立运算上下文前检查给定材料是否可接受。
  virtual int validate_secret(const ceph::buffer::ptr& secret) = 0;
  // 为给定密钥及用途集合建立处理器，调用方接管返回对象。
  virtual CryptoKeyHandler *get_key_handler_ext(const ceph::buffer::ptr& secret,
                                                const std::vector<uint32_t>& usages,
                                                std::string& error) = 0;

  // 未指定用途集合时只预置编号零。
  virtual CryptoKeyHandler *get_key_handler(const ceph::buffer::ptr& secret,
                                            std::string& error) {
    return get_key_handler_ext(secret, {0}, error);
  }

  // 按类型新建驱动，未知编号返回空指针。
  static CryptoHandler *create(int type);
};



// 集中保存可复用的算法驱动及其支持的类型集合。
class CryptoManager {
  // 借用创建管理器的进程上下文。
  CephContext *cct;
  // 直通驱动不改变输入字节。
  std::shared_ptr<CryptoHandler> crypto_none;
  // 常规 AES 驱动使用十六字节密钥。
  std::shared_ptr<CryptoHandler> crypto_aes;
  // AES256KRB5 驱动为不同用途准备独立材料。
  std::shared_ptr<CryptoHandler> crypto_aes256krb5;

  // 记录所有已支持编号，包括直通类型。
  std::set<int> supported_crypto_types;
public:
  // 初始化共享驱动及对应的类型集合。
  CryptoManager(CephContext *_cct);

  // 返回管理器持有的只读集合，不转移所有权。
  const std::set<int>& get_supported_crypto_types() const {
    return supported_crypto_types;
  }

  // 将配置名称转为编号，未识别时返回负错误码。
  static int get_key_type(const std::string& s);
  // 查询编号对应的标准短名称。
  static std::string_view get_key_type_name(int type);
  // 取得策略归为安全密钥的类型子集。
  static const std::set<int>& get_secure_key_types();
  // 按实现支持范围判断编号，和安全分类分别查询。
  bool crypto_type_supported(int type) const;

  // 按编号取得共享驱动，未知类型返回空指针。
  std::shared_ptr<CryptoHandler> get_handler(int type);
};
} // namespace TOPNSPC::auth

#endif
