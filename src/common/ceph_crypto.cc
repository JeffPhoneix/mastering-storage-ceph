// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2010-2011 Dreamhost
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <utility>

#include "common/ceph_context.h"
#include "common/config.h"
#include "ceph_crypto.h"

#include <openssl/evp.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"

namespace TOPNSPC::crypto::ssl {

// 用 OpenSSL 的清除接口覆盖指定的 n 字节，内存仍由调用方持有。
void zeroize_for_security(void* const s, const size_t n) {
  OPENSSL_cleanse(s, n);
}

} // namespace TOPNSPC::crypto::openssl


namespace TOPNSPC::crypto {
// 保留公共初始化入口，当前后端由 OpenSSL 自行管理全局初始化。
void init() {
  // OpenSSL >= 1.1.0 self-initializes (OPENSSL_init_crypto) and
  // registers its own atexit cleanup; nothing to do.
}

// 共享标记在此后端不参与清理，退出时由库自身收尾。
void shutdown([[maybe_unused]] const bool shared) {
}

// 把调用方指定的内存区间交给后端擦除，长度以字节计。
void zeroize_for_security(void* const s, const size_t n) {
  ssl::zeroize_for_security(s, n);
}

// 为每个摘要实例创建独立的可变上下文，算法描述符由外部提供。
ssl::OpenSSLDigest::OpenSSLDigest(const EVP_MD * _type)
  : mpContext(EVP_MD_CTX_create())
  , mpType(_type) {
  // 立即初始化首轮摘要，使后续分段输入落入同一轮计算。
  this->Restart();
}

// 先销毁计算上下文，再归还本对象额外取得的算法引用。
ssl::OpenSSLDigest::~OpenSSLDigest() {
  EVP_MD_CTX_destroy(mpContext);
  // 仅动态获取的算法需要在支持该接口的版本中释放。
  if (mpType_FIPS) {
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
    EVP_MD_free(mpType_FIPS);
#endif  // OPENSSL_VERSION_NUMBER >= 0x30000000L
  }
}

// 移动构造接管进行中的计算，并将源对象的三个指针一起置空。
ssl::OpenSSLDigest::OpenSSLDigest(OpenSSLDigest&& o) noexcept
  : mpContext(std::exchange(o.mpContext, nullptr)),
    mpType(std::exchange(o.mpType, nullptr)),
    mpType_FIPS(std::exchange(o.mpType_FIPS, nullptr))
{
}

// 移动赋值交换整套状态，目标原有的资源交由源对象继续持有。
ssl::OpenSSLDigest& ssl::OpenSSLDigest::operator=(OpenSSLDigest&& o) noexcept
{
  // 上下文、默认算法与可选算法必须一起交换，后续重启才能沿用对应选择。
  std::swap(mpContext, o.mpContext);
  std::swap(mpType, o.mpType);
  std::swap(mpType_FIPS, o.mpType_FIPS);
  return *this;
}

// 复用上下文开始新一轮计算，之前累计的输入随之失效。
void ssl::OpenSSLDigest::Restart() {
  // 优先使用已取得的替代实现，获取失败留下空指针时仍走默认算法。
  if (mpType_FIPS) {
    EVP_DigestInit_ex(mpContext, mpType_FIPS, NULL);
  } else {
    EVP_DigestInit_ex(mpContext, mpType, NULL);
  }
}

// 在首段输入前设置摘要选项，所有路径都会重新初始化计算。
void ssl::OpenSSLDigest::SetFlags(int flags) {
  // 仅当标记完全匹配、运行库至少为 3.0 且尚未为 MD5 取过替代实现时进入专门分支。
  // 编译时支持获取接口才按 fips=no 查询 MD5，返回的引用留给后续重启复用。
  if (flags == EVP_MD_CTX_FLAG_NON_FIPS_ALLOW && OpenSSL_version_num() >= 0x30000000L && mpType == EVP_md5() && !mpType_FIPS) {
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
    mpType_FIPS = EVP_MD_fetch(NULL, "MD5", "fips=no");
#endif  // OPENSSL_VERSION_NUMBER >= 0x30000000L
  } else {
    // 其他标记组合或已缓存实现时，直接向当前上下文设置标志。
    EVP_MD_CTX_set_flags(mpContext, flags);
  }
  // 重新选择算法并丢弃旧输入，此处不向调用方报告初始化结果。
  this->Restart();
}

// 同步把一段原始字节计入当前摘要，调用结束后无需保留输入指针。
void ssl::OpenSSLDigest::Update(const unsigned char *input, size_t length) {
  // 零长度片段不调用后端，也不会结束本轮计算。
  if (length) {
    EVP_DigestUpdate(mpContext, const_cast<void *>(reinterpret_cast<const void *>(input)), length);
  }
}

// 把二进制摘要写入调用方预留的空间，复用对象前需另行重启。
void ssl::OpenSSLDigest::Final(unsigned char *digest) {
  unsigned int s;
  // 实际输出字节数仅写入局部变量，接口不返回长度或后端状态。
  EVP_DigestFinal_ex(mpContext, digest, &s);
}

}

#pragma clang diagnostic pop
#pragma GCC diagnostic pop
