// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "OpenImageRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"
#include <type_traits>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::OpenImageRequest: " \
                           << this << " " << __func__ << " "

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_context_callback;

// 固定本次打开使用的池内标识、只读选择和结果槽。
template <typename I>
OpenImageRequest<I>::OpenImageRequest(librados::IoCtx &io_ctx, I **image_ctx,
                                      const std::string &image_id,
                                      bool read_only, Context *on_finish)
  : m_io_ctx(io_ctx), m_image_ctx(image_ctx), m_image_id(image_id),
    m_read_only(read_only), m_on_finish(on_finish) {
}

// 从上下文创建开始一次异步打开。
template <typename I>
void OpenImageRequest<I>::send() {
  send_open_image();
}

// 在状态机读取镜像元数据前配置只读掩码。
template <typename I>
void OpenImageRequest<I>::send_open_image() {
  dout(20) << dendl;

  // 使用标识定位镜像，不指定名称或快照。
  *m_image_ctx = I::create("", m_image_id, nullptr, m_io_ctx, m_read_only);

  // 请求可写时只屏蔽非主角色造成的只读限制，其他限制仍有效。
  if (!m_read_only) {
    // ensure non-primary images can be modified
    (*m_image_ctx)->read_only_mask = ~librbd::IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
  }

  // 由回调判定句柄能否交给后续请求使用。
  Context *ctx = create_context_callback<
    OpenImageRequest<I>, &OpenImageRequest<I>::handle_open_image>(
      this);
  // 使用默认打开标志，等待状态机完成初始化。
  (*m_image_ctx)->state->open(0, ctx);
}

// 只有成功时保留创建阶段写入的镜像指针。
template <typename I>
void OpenImageRequest<I>::handle_open_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 状态机打开失败后撤回输出，调用者无需另发关闭。
  if (r < 0) {
    derr << ": failed to open image '" << m_image_id << "': "
         << cpp_strerror(r) << dendl;
    *m_image_ctx = nullptr;
  }

  // 透传打开结果，便于上层识别源镜像消失等情况。
  finish(r);
}

// 回调后释放请求，成功打开的句柄留给调用方。
template <typename I>
void OpenImageRequest<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::OpenImageRequest<librbd::ImageCtx>;
