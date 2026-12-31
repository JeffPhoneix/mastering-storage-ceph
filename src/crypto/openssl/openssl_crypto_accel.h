/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef OPENSSL_CRYPTO_ACCEL_H
#define OPENSSL_CRYPTO_ACCEL_H

#include "crypto/crypto_accel.h"
#include "common/async/yield_context.h"

// 共享实例同步执行单次变换，接口中的 y 不触发协程挂起或异步回调。
class OpenSSLCryptoAccel : public CryptoAccel {
 public:
  // 构造时无需密钥，调用者在每次变换时传入密钥和初始向量。
  OpenSSLCryptoAccel() {}
  // 各次调用自行释放 EVP 上下文，实例析构时无需再结束密码运算。
  virtual ~OpenSSLCryptoAccel() {}

  // 用一个初始向量加密整段数据，输入长度须为 16 字节的整数倍，输出等长。
  bool cbc_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override;
  // 解密完整的 CBC 分组，不剥离填充，也不校验认证标签。
  bool cbc_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override;
  // 不支持按多个初始向量批量加密，返回 false 时未写入密文。
  bool cbc_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override { return false; }
  // 批量解密直接返回 false，调用者需自行逐段调用单次接口。
  bool cbc_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override { return false; }

  // 成功时 out 接收等长密文，tag 单独接收覆盖密文和附加数据的 16 字节标签。
  bool gcm_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* aad, size_t aad_len,
                   unsigned char* tag,
                   optional_yield y) override;

  // size 只计密文字节，调用者须另传标签和原附加数据，仅在返回 true 后使用明文。
  bool gcm_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* aad, size_t aad_len,
                   const unsigned char* tag,
                   optional_yield y) override;

  // 此后端不批量生成 GCM 密文和标签，返回 false 且两个输出区均未写入。
  bool gcm_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* const aad[], const size_t aad_len[],
                   unsigned char tag[][AES_GCM_TAGSIZE],
                   optional_yield y) override { return false; }

  // 批量接口未执行任何块的标签校验，返回 false 不能据此判定标签不匹配。
  bool gcm_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* const aad[], const size_t aad_len[],
                   const unsigned char tag[][AES_GCM_TAGSIZE],
                   optional_yield y) override { return false; }
};
#endif
