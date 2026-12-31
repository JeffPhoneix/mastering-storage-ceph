/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 * Author: Ganesh Mahalingam <ganesh.mahalingam@intel.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include "crypto/qat/qat_crypto_accel.h"




// 将 RGW 按流偏移生成的各块 IV 和共用密钥交给同一次加密请求。
bool QccCryptoAccel::cbc_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char iv[][AES_256_IVSIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        optional_yield y) {
  // 总字节数须为 16 的倍数，未满一个 AES 分组的尾部由上层另行处理。
  if (unlikely((size % AES_256_IVSIZE) != 0)) {
    return false;
  }

  // 从首个 IV 起连续取值，底层按块复制 IV，并用密钥配置加密方向的会话。
  return qcccrypto.perform_op_batch(out, in, size,
      const_cast<unsigned char *>(&iv[0][0]),
      const_cast<unsigned char *>(&key[0]),
      CPA_CY_SYM_CIPHER_DIRECTION_ENCRYPT, y);
}

// 解密沿用加密时的分块边界和 IV 顺序，结果写入调用方的输出区。
bool QccCryptoAccel::cbc_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char iv[][AES_256_IVSIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        optional_yield y) {
  // 密文含残缺分组时直接报失败，避免申请设备实例。
  if (unlikely((size % AES_256_IVSIZE) != 0)) {
    return false;
  }

  // 透传等待上下文和批处理结果，返回假时 RGW 会从首块重新解密。
  return qcccrypto.perform_op_batch(out, in, size,
      const_cast<unsigned char *>(&iv[0][0]),
      const_cast<unsigned char *>(&key[0]),
      CPA_CY_SYM_CIPHER_DIRECTION_DECRYPT, y);
}
