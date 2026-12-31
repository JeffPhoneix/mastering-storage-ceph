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

#ifndef QAT_CRYPTO_ACCEL_H
#define QAT_CRYPTO_ACCEL_H

#include "crypto/crypto_accel.h"
#include "crypto/qat/qcccrypto.h"
#include "common/async/yield_context.h"

// 将通用加速接口接到 QAT，仅批量 CBC 路径实际提交设备操作。
class QccCryptoAccel : public CryptoAccel {
  public:
    // 同一加速器上的请求共用实例池，各自借用一个实例完成整次调用。
    QccCrypto qcccrypto;
    // 首次构造即按分块字节数和请求预算初始化，构造函数未传出初始化结果。
    QccCryptoAccel(const size_t chunk_size, const size_t max_requests):qcccrypto() { qcccrypto.init(chunk_size, max_requests); };
    // 最后一个共享引用释放时主动收尾，成员析构再次调用时会检查初始化标志。
    ~QccCryptoAccel() { qcccrypto.destroy(); };

    // 单个 IV 的加密入口固定返回假，调用方需另选实现。
    bool cbc_encrypt(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char (&iv)[AES_256_IVSIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        optional_yield y) override { return false; }
    // 单块解密也不提交设备操作，输出区保持原样。
    bool cbc_decrypt(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char (&iv)[AES_256_IVSIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        optional_yield y) override { return false; }
    // 每个分块提供一个 16 字节 IV，全批共用一把 32 字节密钥。
    bool cbc_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char iv[][AES_256_IVSIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        optional_yield y) override;
    // 批量解密返回假时不能把输出中已写回的部分当成完整结果。
    bool cbc_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char iv[][AES_256_IVSIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        optional_yield y) override;

    // 该实现不支持 GCM 加密，不生成密文和认证标签。
    bool gcm_encrypt(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char (&iv)[AES_GCM_IV_SIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        const unsigned char* aad, size_t aad_len,
        unsigned char* tag,
        optional_yield y) override { return false; }
    // 该入口不校验 GCM 标签，返回假不能据此判定标签有误。
    bool gcm_decrypt(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char (&iv)[AES_GCM_IV_SIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        const unsigned char* aad, size_t aad_len,
        const unsigned char* tag,
        optional_yield y) override { return false; }
    // 批量 GCM 加密也直接返回假，不消费各块附加数据。
    bool gcm_encrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char iv[][AES_GCM_IV_SIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        const unsigned char* const aad[], const size_t aad_len[],
        unsigned char tag[][AES_GCM_TAGSIZE],
        optional_yield y) override { return false; }
    // 批量 GCM 解密不检查各块标签，也不输出明文。
    bool gcm_decrypt_batch(unsigned char* out, const unsigned char* in, size_t size,
        const unsigned char iv[][AES_GCM_IV_SIZE],
        const unsigned char (&key)[AES_256_KEYSIZE],
        const unsigned char* const aad[], const size_t aad_len[],
        const unsigned char tag[][AES_GCM_TAGSIZE],
        optional_yield y) override { return false; }
};
#endif
