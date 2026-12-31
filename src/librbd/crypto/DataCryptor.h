// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_DATA_CRYPTOR_H
#define CEPH_LIBRBD_CRYPTO_DATA_CRYPTOR_H

#include "include/int_types.h"
#include "librbd/crypto/Types.h"

namespace librbd {
namespace crypto {

// 为块加密提供后端接口，模板参数指定一次运算使用的上下文类型。
template <typename T>
class DataCryptor {

public:

  // 允许块加密对象通过基类指针释放具体后端。
  virtual ~DataCryptor() = default;

  // 返回算法块的字节数，镜像加密块须为其整数倍。
  virtual uint32_t get_block_size() const = 0;
  // 调用方按此字节数分配每块的初始化向量。
  virtual uint32_t get_iv_size() const = 0;
  // 返回后端持有的密钥，调用方不接管其存储。
  virtual const unsigned char* get_key() const = 0;
  // 给出上述密钥的完整字节数。
  virtual int get_key_length() const = 0;

  // 按方向取得独占使用的上下文，空指针表示获取失败。
  virtual T* get_context(CipherMode mode) = 0;
  // 一次运算结束后按原方向归还，包括初始化或更新失败的路径。
  virtual void return_context(T* ctx, CipherMode mode) = 0;

  // 为新块装入指定字节数的初始化向量，成功返回零。
  virtual int init_context(T* ctx, const unsigned char* iv,
                           uint32_t iv_length) const = 0;
  // 将输入的指定字节数转换到输出区，返回产出字节数或负错误码。
  virtual int update_context(T* ctx, const unsigned char* in,
                             unsigned char* out, uint32_t len) const = 0;
};

} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_DATA_CRYPTOR_H
