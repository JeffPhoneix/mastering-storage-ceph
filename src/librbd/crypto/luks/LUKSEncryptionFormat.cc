// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "LUKSEncryptionFormat.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/compat.h"
#include "librbd/crypto/luks/FlattenRequest.h"
#include "librbd/crypto/luks/FormatRequest.h"
#include "librbd/crypto/luks/LoadRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::luks::LUKSEncryptionFormat:: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace crypto {
namespace luks {

// 两个版本都通过镜像上已安装的格式定位头区。
template <typename I>
void EncryptionFormat<I>::flatten(I* image_ctx, Context* on_finish) {
  // 将外层解除父子关系前的完成通知交给头区重写请求。
  auto req = luks::FlattenRequest<I>::create(image_ctx, on_finish);
  // 从读头开始，最终由请求在出错或刷新完成时自行释放。
  req->send();
}

// 自动识别依赖已有头，不能据此选择新建版本。
template <typename I>
void LUKSEncryptionFormat<I>::format(I* image_ctx, Context* on_finish) {
  lderr(image_ctx->cct) << "explicit LUKS version required for format" << dendl;
  // 直接回调参数错误，不发起镜像写入。
  on_finish->complete(-EINVAL);
}

// 允许库从已有头中识别第一版或第二版。
template <typename I>
void LUKSEncryptionFormat<I>::load(I* image_ctx,
                                   std::string* detected_format_name,
                                   Context* on_finish) {
  // 分开传出探测名称与加密接口，外层可据名称判断祖先是否可能为明文。
  auto req = luks::LoadRequest<I>::create(image_ctx, RBD_ENCRYPTION_FORMAT_LUKS,
                                          m_passphrase, &this->m_crypto,
                                          detected_format_name, on_finish);
  // 启动前缀读取，格式对象保留接口的所有权。
  req->send();
}

// 将第一版创建选项交给共用格式化流程。
template <typename I>
void LUKS1EncryptionFormat<I>::format(I* image_ctx, Context* on_finish) {
  // 指定第一版和调用方算法，末参数关闭快速模式。
  auto req = luks::FormatRequest<I>::create(
      image_ctx, RBD_ENCRYPTION_FORMAT_LUKS1, m_alg, m_passphrase,
      &this->m_crypto, on_finish, false);
  // 请求可在参数检查时同步失败，也可在写头完成后回调。
  req->send();
}

// 加载时限制头版本，算法和密钥长度取自实际解锁结果。
template <typename I>
void LUKS1EncryptionFormat<I>::load(I* image_ctx,
                                    std::string* detected_format_name,
                                    Context* on_finish) {
  // 将本对象的接口存储位置交给第一版加载请求。
  auto req = luks::LoadRequest<I>::create(
      image_ctx, RBD_ENCRYPTION_FORMAT_LUKS1, m_passphrase, &this->m_crypto,
      detected_format_name, on_finish);
  // 异步读取后由请求回传解析与解锁结果。
  req->send();
}

// 为第二版创建独立的头和卷密钥。
template <typename I>
void LUKS2EncryptionFormat<I>::format(I* image_ctx, Context* on_finish) {
  // 固定第二版并关闭快速模式，由共用请求选择扇区大小。
  auto req = luks::FormatRequest<I>::create(
      image_ctx, RBD_ENCRYPTION_FORMAT_LUKS2, m_alg, m_passphrase,
      &this->m_crypto, on_finish, false);
  // 交由请求生成头，写成功后外层再负责刷新。
  req->send();
}

// 按第二版约束解析现有头，不把创建时的算法选项当作校验条件。
template <typename I>
void LUKS2EncryptionFormat<I>::load(I* image_ctx,
                                    std::string* detected_format_name,
                                    Context* on_finish) {
  // 将探测名称写给外层，把解锁得到的接口写回本对象。
  auto req = luks::LoadRequest<I>::create(
      image_ctx, RBD_ENCRYPTION_FORMAT_LUKS2, m_passphrase, &this->m_crypto,
      detected_format_name, on_finish);
  // 启动读取，必要时由同一请求继续补读密钥槽。
  req->send();
}

} // namespace luks
} // namespace crypto
} // namespace librbd

template class librbd::crypto::luks::LUKSEncryptionFormat<librbd::ImageCtx>;
template class librbd::crypto::luks::LUKS1EncryptionFormat<librbd::ImageCtx>;
template class librbd::crypto::luks::LUKS2EncryptionFormat<librbd::ImageCtx>;
