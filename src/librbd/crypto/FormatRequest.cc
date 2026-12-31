// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "FormatRequest.h"

#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/crypto/ShutDownCryptoRequest.h"
#include "librbd/crypto/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/Types.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::FormatRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace crypto {

using librbd::util::create_context_callback;

// 接管新格式，使异步卸载旧层期间配置仍然有效。
template <typename I>
FormatRequest<I>::FormatRequest(
        I* image_ctx, EncryptionFormat format,
        Context* on_finish) : m_image_ctx(image_ctx),
                              m_format(std::move(format)),
                              m_on_finish(on_finish) {
}

// 在写入任何新头部前判断当前镜像能否直接格式化。
template <typename I>
void FormatRequest<I>::send() {
  // 开启日志的镜像不支持此加密路径，直接报告功能不支持。
  if (m_image_ctx->test_features(RBD_FEATURE_JOURNALING)) {
    lderr(m_image_ctx->cct) << "cannot use encryption with journal" << dendl;
    finish(-ENOTSUP);
    return;
  }
  
  // 尚未加载加密时可直接创建格式头，包括仍有父镜像的情况。
  if (m_image_ctx->encryption_format.get() == nullptr) {
    format();
    return;
  // 已加载加密且存在父镜像时拒绝重格式化，保留原有层次。
  } else if (m_image_ctx->parent != nullptr) {
    lderr(m_image_ctx->cct) << "cannot format a cloned image "
                               "while encryption is loaded"
                            << dendl;
    finish(-EINVAL);
    return;
  }

  // 为已加载加密的独立镜像安排卸载后的继续点。
  auto ctx = create_context_callback<
          FormatRequest<I>, &FormatRequest<I>::handle_shutdown_crypto>(this);
  // 先移除旧加密层，避免新头部写入经过旧实现。
  auto *req = ShutDownCryptoRequest<I>::create(m_image_ctx, ctx);
  // 后续步骤由卸载回调推进。
  req->send();
}

// 接收卸载结果，此时尚未调用新格式实现。
template <typename I>
void FormatRequest<I>::handle_shutdown_crypto(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 卸载失败就停止，不能在旧层状态不明时写入新格式。
  if (r != 0) {
    lderr(m_image_ctx->cct) << "unable to unload existing crypto: "
                            << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 旧格式已清空，可以开始创建新格式。
  format();
}

// 发起具体格式的异步操作。
template <typename I>
void FormatRequest<I>::format() {
  // 让格式头操作的结果决定后续刷新。
  auto ctx = create_context_callback<
          FormatRequest<I>, &FormatRequest<I>::handle_format>(this);
  // 请求仍持有格式，供成功后安装到镜像。
  m_format->format(m_image_ctx, ctx);
}

// 区分格式头写入结果与后续刷新结果。
template <typename I>
void FormatRequest<I>::handle_format(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 写入失败时不安装新层，也不在此恢复先前卸载的格式。
  if (r != 0) {
    lderr(m_image_ctx->cct) << "unable to format image: " << cpp_strerror(r)
                            << dendl;
    finish(r);
    return;
  }

  // 新格式写入成功后还须等待镜像刷新。
  flush();
}

// 通过内部镜像请求刷新本次格式化产生的写入。
template <typename I>
void FormatRequest<I>::flush() {
  // 将刷新完成通知接回格式化请求。
  auto ctx = create_context_callback<
          FormatRequest<I>, &FormatRequest<I>::handle_flush>(this);
  // 建立跟踪此次刷新操作的异步完成对象。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_FLUSH);
  // 从内部起始层提交，标明刷新来自内部操作。
  auto req = io::ImageDispatchSpec::create_flush(
    *m_image_ctx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, aio_comp,
    io::FLUSH_SOURCE_INTERNAL, {});
  // 发送后由完成对象传回结果。
  req->send();
}

// 以刷新返回值决定新格式是否可见。
template <typename I>
void FormatRequest<I>::handle_flush(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 刷新失败仍将原错误交给收尾路径，不撤销已发出的写入。
  if (r != 0) {
    lderr(m_image_ctx->cct) << "unable to flush image: " << cpp_strerror(r)
                            << dendl;
  }

  // 统一进入安装判断并通知等待者。
  finish(r);
}

// 仅自动启用无需同步加载祖先的格式。
template <typename I>
void FormatRequest<I>::finish(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 有父镜像时即便格式化成功，也留待按链加载。
  if (r == 0 && m_image_ctx->parent == nullptr) {
    // only load on flat images, to avoid a case where encryption
    // is wrongfully loaded only on the child image
    // 在通知成功前将新格式所有权交给镜像。
    util::set_crypto(m_image_ctx, std::move(m_format));
  }
  // 把最终状态交还接口层的等待者。
  m_on_finish->complete(r);
  // 释放请求及未移交的新格式。
  delete this;
}

} // namespace crypto
} // namespace librbd

template class librbd::crypto::FormatRequest<librbd::ImageCtx>;
