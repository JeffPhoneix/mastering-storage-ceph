// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_ENCRYPTION_FORMAT_H
#define CEPH_LIBRBD_CRYPTO_ENCRYPTION_FORMAT_H

#include <memory>

struct Context;

namespace librbd {
namespace crypto {

struct CryptoInterface;

// 将镜像格式头的管理与数据区的块变换分开，异步操作经回调报告结果。
template <typename ImageCtxT>
struct EncryptionFormat {
  // 允许镜像释放具体格式及其持有的加密实现。
  virtual ~EncryptionFormat() {
  }

  // 为另一层镜像复制格式配置，使其能独立加载自己的头部。
  virtual std::unique_ptr<EncryptionFormat<ImageCtxT>> clone() const = 0;
  // 在目标镜像创建格式头，完成后由上层决定何时安装分派层。
  virtual void format(ImageCtxT* ictx, Context* on_finish) = 0;
  // 探测并加载已有格式，失败时探测名称也参与明文祖先判断。
  virtual void load(ImageCtxT* ictx, std::string* detected_format_name,
                    Context* on_finish) = 0;
  // 扁平化时交由具体格式更新与父镜像关系有关的头部。
  virtual void flatten(ImageCtxT* ictx, Context* on_finish) = 0;

  // 返回供对象分派层借用的块加密接口。
  virtual CryptoInterface* get_crypto() = 0;
};

} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_ENCRYPTION_FORMAT_H
