// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CloseImageRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::CloseImageRequest: " \
                           << this << " " << __func__

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_context_callback;

// 保留调用方的指针槽，便于异步关闭完成时原地清空。
template <typename I>
CloseImageRequest<I>::CloseImageRequest(I **image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish) {
}

// 调用前由持有者确认镜像上下文非空。
template <typename I>
void CloseImageRequest<I>::send() {
  close_image();
}

// 通过镜像自身的状态机发起关闭。
template <typename I>
void CloseImageRequest<I>::close_image() {
  dout(20) << dendl;

  // 把撤回句柄和通知上层都推迟到关闭回调。
  Context *ctx = create_context_callback<
    CloseImageRequest<I>, &CloseImageRequest<I>::handle_close_image>(this);
  // 此处仅提交关闭，不能把提交时刻当成清理完成。
  (*m_image_ctx)->state->close(ctx);
}

// 将底层关闭错误限制在日志中，统一报告清理结束。
template <typename I>
void CloseImageRequest<I>::handle_close_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 关闭报错也不会把原句柄留给调用者重试。
  if (r < 0) {
    derr << ": error encountered while closing image: " << cpp_strerror(r)
         << dendl;
  }

  // 先清空外部槽，防止完成回调再次使用已关闭的镜像。
  *m_image_ctx = nullptr;

  // 固定回传成功，触发关闭的原始错误由上层另行保留。
  m_on_finish->complete(0);
  // 回调已返回，只释放一次性请求自身。
  delete this;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::CloseImageRequest<librbd::ImageCtx>;

