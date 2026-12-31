// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_BLOCK_CRYPTO_H
#define CEPH_LIBRBD_CRYPTO_BLOCK_CRYPTO_H

#include "include/Context.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/openssl/DataCryptor.h"

namespace librbd {
namespace crypto {

// 把分段的镜像数据按加密块交给后端，T 是后端单次调用所用的密码上下文类型。
template <typename T>
class BlockCrypto : public CryptoInterface {

public:
    // 接管已初始化的后端，调用方负责通过 CryptoInterface 销毁返回的实例。
    static BlockCrypto* create(CephContext* cct, DataCryptor<T>* data_cryptor,
                               uint32_t block_size, uint64_t data_offset) {
      return new BlockCrypto(cct, data_cryptor, block_size, data_offset);
    }
    // 块大小和数据区起点均以字节计，块大小必须符合后端和扇区的对齐要求。
    BlockCrypto(CephContext* cct, DataCryptor<T>* data_cryptor,
                uint64_t block_size, uint64_t data_offset);
    // 所有同步变换结束后才能销毁实例并释放后端。
    ~BlockCrypto();

    // 从数据区内的块边界开始加密整块明文，返回零后才能把替换后的密文交给下层。
    int encrypt(ceph::bufferlist* data, uint64_t image_offset) override;
    // 用写入时相同的数据区字节偏移解密整块密文，失败时不能使用列表中的结果。
    int decrypt(ceph::bufferlist* data, uint64_t image_offset) override;

    // 读写分派据此判断是否需要向两端扩展请求以覆盖完整加密块。
    uint64_t get_block_size() const override {
      return m_block_size;
    }

    // 分派层根据数据区起点跳过存放加密头的对象。
    uint64_t get_data_offset() const override {
      return m_data_offset;
    }

    // 借用后端持有的密钥，后端销毁后指针失效。
    const unsigned char* get_key() const override {
      return m_data_cryptor->get_key();
    }

    // 返回完整密钥的字节数，包含 XTS 使用的两部分密钥。
    int get_key_length() const override {
      return m_data_cryptor->get_key_length();
    }

private:
    // 借用 Ceph 上下文记录对齐和密码运算错误。
    CephContext* m_cct;
    // 实例独占此后端，每次变换另取上下文，避免并发请求共用可变的密码状态。
    DataCryptor<T>* m_data_cryptor;
    // 每次设置初始向量后处理的字节数，一块可跨多个 512 字节扇区。
    uint64_t m_block_size;
    // 从原始镜像开头到数据区的字节数，传入 crypt 的偏移已扣除此值。
    uint64_t m_data_offset;
    // 后端所需的初始向量字节数，前八字节用于写入扇区号。
    uint32_t m_iv_size;

    // 两个方向共用分块逻辑，对齐检查通过后即使返回负错误码也不恢复原列表。
    int crypt(ceph::bufferlist* data, uint64_t image_offset, CipherMode mode);
};

} // namespace crypto
} // namespace librbd

// 使用实现文件中为 OpenSSL 上下文生成的实例。
extern template class librbd::crypto::BlockCrypto<EVP_CIPHER_CTX>;

#endif //CEPH_LIBRBD_CRYPTO_BLOCK_CRYPTO_H
