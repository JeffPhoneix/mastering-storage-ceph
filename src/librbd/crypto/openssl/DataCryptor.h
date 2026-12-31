// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_OPENSSL_DATA_CRYPTOR_H
#define CEPH_LIBRBD_CRYPTO_OPENSSL_DATA_CRYPTOR_H

#include "librbd/crypto/DataCryptor.h"
#include "include/Context.h"
#include <openssl/evp.h>

namespace librbd {
namespace crypto {
namespace openssl {

// 为 BlockCrypto 提供同步加解密，每次 crypt 调用独占一个可变的 EVP 上下文。
class DataCryptor : public crypto::DataCryptor<EVP_CIPHER_CTX> {

public:
    // 构造时只借用日志环境，调用算法相关接口前须先成功执行 init。
    DataCryptor(CephContext* cct) : m_cct(cct) {};
    // 销毁时擦除并释放本对象保存的密钥副本。
    ~DataCryptor();

    // 按算法名校验密钥字节数并复制密钥，重新初始化失败也不会保留旧密钥。
    int init(const char* cipher_name, const unsigned char* key,
             uint16_t key_length);
    // 返回 EVP 算法块的字节数，供上层校验镜像加密块大小。
    uint32_t get_block_size() const override;
    // 返回每个加密块所需的初始化向量（IV）字节数。
    uint32_t get_iv_size() const override;
    // 返回只读借用指针，重新初始化或销毁对象后失效。
    const unsigned char* get_key() const override;
    // 返回所选算法要求的完整密钥字节数。
    int get_key_length() const override;

    // 按方向创建已装入密钥的上下文，失败返回空指针。
    EVP_CIPHER_CTX* get_context(CipherMode mode) override;
    // 调用方用完后归还上下文，本实现直接释放它。
    void return_context(EVP_CIPHER_CTX* ctx, CipherMode mode) override;
    // 每个新块开始前装入其 IV，成功返回零，失败返回负错误码。
    int init_context(EVP_CIPHER_CTX* ctx, const unsigned char* iv,
                     uint32_t iv_length) const override;
    // 将输入转换到调用方提供的输出区，返回实际写入字节数或负错误码。
    int update_context(EVP_CIPHER_CTX* ctx, const unsigned char* in,
                       unsigned char* out, uint32_t len) const override;

private:
    // 借用调用方的 Ceph 环境记录参数和 EVP 错误。
    CephContext* m_cct;
    // 本对象持有的密钥副本，空指针表示当前没有可用密钥。
    unsigned char* m_key = nullptr;
    // 记录副本实际占用的字节数，清除旧密钥时以此为界。
    uint16_t m_key_size = 0;
    // 借用 OpenSSL 按名称查到的算法描述，供各次请求创建上下文。
    const EVP_CIPHER* m_cipher;
    // 初始化成功后缓存算法规定的 IV 字节数，供逐块校验。
    uint32_t m_iv_size;

    // 取出并记录当前线程错误队列中的所有 OpenSSL 错误。
    void log_errors() const;
};

} // namespace openssl
} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_OPENSSL_DATA_CRYPTOR_H
