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

#ifndef CRYPTO_ACCEL_H
#define CRYPTO_ACCEL_H
#include <cstddef>
#include "include/Context.h"

// QAT 等待实例或运算完成时可借 y 让出协程，调用方仍以返回值判断结果。
class optional_yield;

// 先声明加速器接口，供插件和调用方约定共享引用类型。
class CryptoAccel;
// 工厂把引用副本交给 RGW，单次调用结束后插件仍可保留实例。
typedef std::shared_ptr<CryptoAccel> CryptoAccelRef;

// RGW 为每次对象数据变换提供密钥和初始向量，GCM 校验的是分块数据而非客户端身份。
class CryptoAccel {
 public:
  // 无需预设分块大小和请求容量的后端可直接构造。
  CryptoAccel() {}
  // 基类不保存这两个参数，QAT 在派生类中按分块字节数和请求数配置资源。
  CryptoAccel(const size_t chunk_size, const size_t max_requests) {}
  // 最后一个共享引用释放时，允许通过基类指针清理具体后端的资源。
  virtual ~CryptoAccel() {}

  // CBC 每个分块使用一个与 AES 分组等长的 16 字节初始向量。
  static const int AES_256_IVSIZE = 128/8;
  // CBC 和 GCM 的密钥数组都须容纳 32 字节的 AES-256 密钥。
  static const int AES_256_KEYSIZE = 256/8;

  /**
   * GCM constants (IV size is 12 bytes; distinct from CBC's 16-byte IV).
   * NIST SP 800-38D recommends 96-bit (12-byte) IVs for GCM.
   */
  // RGW 为每个 GCM 分块生成 12 字节初始向量。
  static const int AES_GCM_IV_SIZE = 96/8;  // 12 bytes
  // 每个分块另存 16 字节认证标签，调用时不计入载荷长度 size。
  static const int AES_GCM_TAGSIZE = 16;       // 128-bit auth tag

  // 用当前分块的初始向量加密 in 中按 16 字节对齐的 size 字节，未对齐的尾部由 RGW 另行处理。
  virtual bool cbc_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) = 0;
  // RGW 按原流偏移重建初始向量，单块解密返回 false 时停止处理后续分块。
  virtual bool cbc_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) = 0;
  // 批量加密共用一把密钥，size 是整批字节数，iv 按分块顺序排列并覆盖不足一整块的末段。
  virtual bool cbc_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) = 0;
  // QAT 按各块对应的初始向量批量解密，返回 false 时 RGW 从批首改用软件逐块解密。
  virtual bool cbc_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_256_IVSIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   optional_yield y) = 0;

  // 将 size 字节密文写入 out 并单独输出 tag，RGW 用编码后的 8 字节块序号作为附加认证数据。
  virtual bool gcm_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* aad, size_t aad_len,
                   unsigned char* tag,
                   optional_yield y) = 0;
  // 用相同的初始向量和 aad_len 字节附加数据核验传入的 tag，只有返回 true 才可使用 out 中的明文。
  virtual bool gcm_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* aad, size_t aad_len,
                   const unsigned char* tag,
                   optional_yield y) = 0;
  // 批量接口按同一下标对应各块的初始向量、附加数据及其字节数和输出标签，现有三个后端均返回 false。
  virtual bool gcm_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* const aad[], const size_t aad_len[],
                   unsigned char tag[][AES_GCM_TAGSIZE],
                   optional_yield y) = 0;
  // 批量解密把每块的标签作为输入，当前 RGW 逐块调用 gcm_decrypt 校验。
  virtual bool gcm_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char iv[][AES_GCM_IV_SIZE],
                   const unsigned char (&key)[AES_256_KEYSIZE],
                   const unsigned char* const aad[], const size_t aad_len[],
                   const unsigned char tag[][AES_GCM_TAGSIZE],
                   optional_yield y) = 0;
};
#endif
