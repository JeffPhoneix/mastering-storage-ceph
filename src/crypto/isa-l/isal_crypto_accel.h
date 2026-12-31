/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Mirantis, Inc.
 *
 * Author: Adam Kupczyk <akupczyk@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef ISAL_CRYPTO_ACCEL_H
#define ISAL_CRYPTO_ACCEL_H
#include "crypto/crypto_accel.h"
#include "common/async/yield_context.h"

// 为 RGW 的对象分块提供同步 AES 运算，各单块接口均不通过 y 挂起协程。
class ISALCryptoAccel : public CryptoAccel {
 public:
  // 实例不绑定对象密钥，每次调用由上层传入本块的密钥和初始向量。
  ISALCryptoAccel() {}
  // 线程持有的 GCM 密钥缓存独立于加速器实例的生命周期。
  virtual ~ISALCryptoAccel() {}

  // 用 32 字节密钥和 16 字节初始向量加密整组数据，调用方另行处理不足一组的尾部。
  bool cbc_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override;
  // 解密 size 字节的完整 CBC 分组，成功只表示运算完成，不校验认证标签。
  bool cbc_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override;
  // 不支持按初始向量数组批量加密，RGW 仅为 QAT 选择 CBC 批处理。
  bool cbc_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override { return false; }
  // 批量解密直接返回失败，不向 out 写入任何分组。
  bool cbc_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) override { return false; }

  // 使用 12 字节初始向量，另将覆盖密文和附加数据的 16 字节标签写入 tag。
  bool gcm_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* aad, size_t aad_len,
                   unsigned char* tag,
                   optional_yield y) override;

  // 调用方须提供独立的预期标签，只有返回真时才能使用 out 中的明文。
  bool gcm_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* aad, size_t aad_len,
                   const unsigned char* tag,
                   optional_yield y) override;

  // 不支持批量生成标签，RGW 逐块传入各自的初始向量和附加数据。
  bool gcm_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* const aad[], const size_t aad_len[],
                   unsigned char tag[][AES_GCM_TAGSIZE],
                   optional_yield y) override { return false; }

  // 批量接口直接返回失败，RGW 逐块调用 gcm_decrypt 解密并校验标签。
  bool gcm_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* const aad[], const size_t aad_len[],
                   const unsigned char tag[][AES_GCM_TAGSIZE],
                   optional_yield y) override { return false; }
};
#endif
