// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/crypto/CryptoContextPool.h"

namespace librbd {
namespace crypto {

// 两个方向各用给定数量预分配队列节点，实际上下文在借用时取得。
template <typename T>
CryptoContextPool<T>::CryptoContextPool(DataCryptor<T>* data_cryptor,
                                        uint32_t pool_size)
     : m_data_cryptor(data_cryptor), m_encrypt_contexts(pool_size),
       m_decrypt_contexts(pool_size) {
}

// 销毁前须停止并发借还，队列无法枚举仍在外部使用的指针。
template <typename T>
CryptoContextPool<T>::~CryptoContextPool() {
  T* ctx;
  // 逐个取出空闲加密项，直到队列为空。
  while (m_encrypt_contexts.pop(ctx)) {
    // 直接交还底层实现，避免经本池再次入队。
    m_data_cryptor->return_context(ctx, CipherMode::CIPHER_MODE_ENC);
  }
  // 加密队列耗尽后还要独立清空解密队列。
  while (m_decrypt_contexts.pop(ctx)) {
    // 保留解密方向，让后端按原模式回收。
    m_data_cryptor->return_context(ctx, CipherMode::CIPHER_MODE_DEC);
  }
}

// 先尝试复用，队列为空时无需等待其他调用者归还。
template <typename T>
T* CryptoContextPool<T>::get_context(CipherMode mode) {
  T* ctx;
  // 弹出成功即取得该项，其他线程不能再从队列取到它。
  if (!get_contexts(mode).pop(ctx)) {
    // 未命中时调用后端，新建失败的空指针原样返回。
    ctx = m_data_cryptor->get_context(mode);
  }
  return ctx;
}

// 运算结束后尝试保留上下文供同方向的下一次调用使用。
template <typename T>
void CryptoContextPool<T>::return_context(T* ctx, CipherMode mode) {
  // 以入队结果判断是否接收，预分配数量并非固定容量上限。
  if (!get_contexts(mode).push(ctx)) {
    // 入队失败时由后端接回，避免遗失该指针。
    m_data_cryptor->return_context(ctx, mode);
  }
}

} // namespace crypto
} // namespace librbd
