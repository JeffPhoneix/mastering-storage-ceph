// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_CRYPTO_CONTEXT_POOL_H
#define CEPH_LIBRBD_CRYPTO_CRYPTO_CONTEXT_POOL_H

#include "librbd/crypto/DataCryptor.h"
#include "include/ceph_assert.h"
#include <boost/lockfree/queue.hpp>

namespace librbd {
namespace crypto {

// 在后端接口外按方向复用空闲上下文，池中不保存镜像读写数据。
template <typename T>
class CryptoContextPool : public DataCryptor<T>  {

public:
    // 借用后端，分别为两条队列预分配节点。
    CryptoContextPool(DataCryptor<T>* data_cryptor, uint32_t pool_size);
    // 析构只回收已归还的上下文，调用方须先结束借用。
    ~CryptoContextPool();

    // 优先取同方向的空闲项，未命中时允许后端分配失败。
    T* get_context(CipherMode mode) override;
    // 归还后调用方不得继续使用该指针。
    void return_context(T* ctx, CipherMode mode) override;

    // 透传算法块字节数，池容量不参与对齐计算。
    inline uint32_t get_block_size() const override {
      return m_data_cryptor->get_block_size();
    }
    // 复用上下文时仍按后端要求准备向量空间。
    inline uint32_t get_iv_size() const override {
      return m_data_cryptor->get_iv_size();
    }
    // 密钥长度沿用后端给出的字节数。
    inline int get_key_length() const override {
      return m_data_cryptor->get_key_length();
    }
    // 直接借用后端的密钥存储，池不另存副本。
    inline const unsigned char* get_key() const override {
      return m_data_cryptor->get_key();
    }
    // 每个新块都由后端重新设置向量，避免沿用前一块的位置。
    inline int init_context(T* ctx, const unsigned char* iv,
                            uint32_t iv_length) const override {
      return m_data_cryptor->init_context(ctx, iv, iv_length);
    }
    // 保留后端返回的输出字节数或负错误码。
    inline int update_context(T* ctx, const unsigned char* in,
                              unsigned char* out,
                              uint32_t len) const override {
      return m_data_cryptor->update_context(ctx, in, out, len);
    }

    // 队列只传递指针，弹出成功后该项由一个借用者使用。
    using ContextQueue = boost::lockfree::queue<T*>;

private:
    // 清空两条队列时仍需调用此后端，池不负责删除它。
    DataCryptor<T>* m_data_cryptor;
    // 只收纳按加密方向初始化的空闲项。
    ContextQueue m_encrypt_contexts;
    // 解密项单独排队，避免复用时取错方向。
    ContextQueue m_decrypt_contexts;

    // 借出与归还共用相同的方向映射。
    inline ContextQueue& get_contexts(CipherMode mode) {
      switch(mode) {
        // 加密请求只访问加密队列。
        case CIPHER_MODE_ENC:
          return m_encrypt_contexts;
        // 解密请求只访问解密队列。
        case CIPHER_MODE_DEC:
          return m_decrypt_contexts;
        // 无法为非法模式选择可安全复用的队列。
        default:
          ceph_abort();
      }
    }
};

} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_CRYPTO_CONTEXT_POOL_H
