// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#ifndef CEPH_CRYPTO_H
#define CEPH_CRYPTO_H

#include "acconfig.h"
#include <stdexcept>

#include "include/common_fwd.h"
#include "include/buffer.h"
#include "include/sha_digest.h"
#include "include/types.h"

// 这些常量按二进制字节计，转成十六进制文本后字符数翻倍。
#define CEPH_CRYPTO_MD5_DIGESTSIZE 16
#define CEPH_CRYPTO_HMACSHA1_DIGESTSIZE 20
#define CEPH_CRYPTO_SHA1_DIGESTSIZE 20
#define CEPH_CRYPTO_HMACSHA256_DIGESTSIZE 32
#define CEPH_CRYPTO_SHA256_DIGESTSIZE 32
#define CEPH_CRYPTO_HMACSHA512_DIGESTSIZE 64
#define CEPH_CRYPTO_SHA512_DIGESTSIZE 64
#define CEPH_CRYPTO_HMACSHA512_DIGESTSIZE 64

#include <openssl/evp.h>
#include <openssl/ossl_typ.h>
#include <openssl/hmac.h>

#include "include/ceph_assert.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"

// 各算法入口返回借用的描述符，供摘要和带密钥的计算选择算法。
extern "C" {
  const EVP_MD *EVP_md5(void);
  const EVP_MD *EVP_sha1(void);
  const EVP_MD *EVP_sha256(void);
  const EVP_MD *EVP_sha512(void);
}

namespace TOPNSPC::crypto {
  // 这里只声明初始化检查入口，下面的摘要构造不调用它。
  void assert_init();
  // 供公共启动路径调用，当前后端自行初始化。
  void init();
  // 保留共享使用场景的参数，当前实现不主动关闭全局库。
  void shutdown(bool shared=true);

  // 在原地址覆盖指定字节数，调用方仍负责释放存储。
  void zeroize_for_security(void *s, size_t n);

  // 带密钥的摘要操作用该异常向上层报告后端失败。
  class DigestException : public std::runtime_error
  {
    public:
      // 保留失败的 OpenSSL 操作名，供捕获方通过 what() 读取。
      DigestException(const char* what_arg) : runtime_error(what_arg)
	{}
  };

  namespace ssl {
    // 每个实例累计一条消息，公共接口不为同一实例的并发更新加锁。
    class OpenSSLDigest {
      private:
	// 实例持有的计算状态，移动时随已输入的字节一起转移。
	EVP_MD_CTX *mpContext;
	// 构造时借用的默认算法，析构时不释放。
	const EVP_MD *mpType;
        // 按属性动态取得的 MD5 引用，空值表示重启时使用默认算法。
        EVP_MD *mpType_FIPS = nullptr;
      public:
	// 用指定算法创建并初始化首轮计算。
	OpenSSLDigest (const EVP_MD *_type);
	// 释放上下文和持有的动态算法引用。
	~OpenSSLDigest ();
	// 接管源对象状态并清空源指针。
	OpenSSLDigest(OpenSSLDigest&& o) noexcept;
	// 与源对象交换状态，原有上下文随源对象管理。
	OpenSSLDigest& operator=(OpenSSLDigest&& o) noexcept;
	// 清空已累计的消息，保留算法选择。
	void Restart();
	// 设置标记会触发重启，应在输入消息前完成。
	void SetFlags(int flags);
	// 按调用顺序追加 length 字节，空片段可跳过。
	void Update (const unsigned char *input, size_t length);
	// 调用方按算法长度预留输出区，完成时写入原始字节。
	void Final (unsigned char *digest);
    };

    // RGW 可用此类型计算对象的 MD5 实体标签。
    class MD5 : public OpenSSLDigest {
      public:
	// 输出区容纳 16 字节，文本编码由上层完成。
	static constexpr size_t digest_size = CEPH_CRYPTO_MD5_DIGESTSIZE;
	// 构造时先选默认 MD5，特殊属性由调用方另行设置。
	MD5 () : OpenSSLDigest(EVP_md5()) { }
    };

    // 为通用摘要模板提供固定长度的 SHA1 实例。
    class SHA1 : public OpenSSLDigest {
      public:
        // 每次完成写入 20 字节。
        static constexpr size_t digest_size = CEPH_CRYPTO_SHA1_DIGESTSIZE;
        // 将 SHA1 描述符交给基类初始化。
        SHA1 () : OpenSSLDigest(EVP_sha1()) { }
    };

    // 将 SHA256 算法与其输出长度绑定。
    class SHA256 : public OpenSSLDigest {
      public:
        // 模板据此分配 32 字节的结果区。
        static constexpr size_t digest_size = CEPH_CRYPTO_SHA256_DIGESTSIZE;
        // 创建独立的 SHA256 计算状态。
        SHA256 () : OpenSSLDigest(EVP_sha256()) { }
    };

    // 提供按片段输入的 SHA512 摘要。
    class SHA512 : public OpenSSLDigest {
      public:
        // 完整输出占 64 字节。
        static constexpr size_t digest_size = CEPH_CRYPTO_SHA512_DIGESTSIZE;
        // 基类以 SHA512 描述符初始化首轮计算。
        SHA512 () : OpenSSLDigest(EVP_sha512()) { }
    };

// 两个版本分支提供相同的 HMAC 接口，构造时按字节长度装入密钥。
// 旧版先擦除内嵌上下文并保存算法供重启使用，析构时清理其内部资源。
// 新版持有动态上下文，重启时从中取回算法，正常析构时释放上下文。
// 新版若初始化失败并在构造中抛出异常，本类析构函数不会运行。
// 重启时传空密钥以复用原密钥，更新时跳过空片段，完成时将原始结果写入调用方缓冲区。
// 两条路径都要求初始化、更新和完成返回 1，否则抛出对应操作的异常。
# if OPENSSL_VERSION_NUMBER < 0x10100000L
  class HMAC {
  private:
    HMAC_CTX mContext;
    const EVP_MD *mpType;

  public:
    HMAC (const EVP_MD *type, const unsigned char *key, size_t length)
      : mpType(type) {
      // the strict FIPS zeroization doesn't seem to be necessary here.
      // just in the case.
      ::TOPNSPC::crypto::zeroize_for_security(&mContext, sizeof(mContext));
      const auto r = HMAC_Init_ex(&mContext, key, length, mpType, nullptr);
      if (r != 1) {
	  throw DigestException("HMAC_Init_ex() failed");
      }
    }
    ~HMAC () {
      HMAC_CTX_cleanup(&mContext);
    }

    void Restart () {
      const auto r = HMAC_Init_ex(&mContext, nullptr, 0, mpType, nullptr);
      if (r != 1) {
	throw DigestException("HMAC_Init_ex() failed");
      }
    }
    void Update (const unsigned char *input, size_t length) {
      if (length) {
        const auto r = HMAC_Update(&mContext, input, length);
	if (r != 1) {
	  throw DigestException("HMAC_Update() failed");
	}
      }
    }
    void Final (unsigned char *digest) {
      unsigned int s;
      const auto r = HMAC_Final(&mContext, digest, &s);
      if (r != 1) {
	throw DigestException("HMAC_Final() failed");
      }
    }
  };
# else
  class HMAC {
  private:
    HMAC_CTX *mpContext;

  public:
    HMAC (const EVP_MD *type, const unsigned char *key, size_t length)
      : mpContext(HMAC_CTX_new()) {
      const auto r = HMAC_Init_ex(mpContext, key, length, type, nullptr);
      if (r != 1) {
	throw DigestException("HMAC_Init_ex() failed");
      }
    }
    ~HMAC () {
      HMAC_CTX_free(mpContext);
    }

    void Restart () {
      const EVP_MD * const type = HMAC_CTX_get_md(mpContext);
      const auto r = HMAC_Init_ex(mpContext, nullptr, 0, type, nullptr);
      if (r != 1) {
	throw DigestException("HMAC_Init_ex() failed");
      }
    }
    void Update (const unsigned char *input, size_t length) {
      if (length) {
        const auto r = HMAC_Update(mpContext, input, length);
	if (r != 1) {
	  throw DigestException("HMAC_Update() failed");
	}
      }
    }
    void Final (unsigned char *digest) {
      unsigned int s;
      const auto r = HMAC_Final(mpContext, digest, &s);
      if (r != 1) {
	throw DigestException("HMAC_Final() failed");
      }
    }
  };
# endif // OPENSSL_VERSION_NUMBER < 0x10100000L

  // 用 SHA1 计算带密钥的 20 字节认证码。
  struct HMACSHA1 : public HMAC {
    // 密钥可包含零字节，按显式长度交给基类。
    HMACSHA1 (const unsigned char *key, size_t length)
      : HMAC(EVP_sha1(), key, length) {
    }
  };

  // 认证层可逐段输入缓冲链并取得 32 字节认证码。
  struct HMACSHA256 : public HMAC {
    // 以 SHA256 和调用方提供的密钥初始化上下文。
    HMACSHA256 (const unsigned char *key, size_t length)
      : HMAC(EVP_sha256(), key, length) {
    }
  };

  // 选择 SHA512 生成 64 字节认证码。
  struct HMACSHA512 : public HMAC {
    // 密钥长度独立于认证码的固定输出长度。
    HMACSHA512 (const unsigned char *key, size_t length)
      : HMAC(EVP_sha512(), key, length) {
    }
  };
}


  // 在公共命名空间暴露摘要类型，调用方无需指定后端。
  using ssl::SHA256;
  using ssl::MD5;
  using ssl::SHA1;
  using ssl::SHA512;

  // 带密钥的类型也通过公共命名空间供认证层使用。
  using ssl::HMACSHA512;
  using ssl::HMACSHA256;
  using ssl::HMACSHA1;
  using ssl::HMACSHA512;

// 按缓冲链的逻辑顺序计算摘要，分段边界不参与编码。
template<class Digest>
auto digest(const ceph::buffer::list& bl)
{
  // 按模板指定的摘要长度在栈上预留结果区。
  unsigned char fingerprint[Digest::digest_size];
  // 局部实例只服务本次调用，离开作用域时释放后端状态。
  Digest gen;
  // 逐段借用有效字节，避免为整条链分配连续副本。
  for (auto& p : bl.buffers()) {
    // 显式传入段长，数据中的零字节也计入摘要。
    gen.Update((const unsigned char *)p.c_str(), p.length());
  }
  // 空链同样结束首轮计算，得到空消息的摘要。
  gen.Final(fingerprint);
  // 结果对象复制固定长度的字节，返回后不依赖栈上数组。
  return sha_digest_t<Digest::digest_size>{fingerprint};
}
}

#pragma clang diagnostic pop
#pragma GCC diagnostic pop

#endif
