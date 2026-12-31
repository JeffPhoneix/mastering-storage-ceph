// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/ImageRemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::ImageRemoveRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using util::create_rados_callback;

// 保存本地编号和全局标识，以便登记删除后仍能发送通知。
template <typename I>
ImageRemoveRequest<I>::ImageRemoveRequest(
    librados::IoCtx& io_ctx, const std::string& global_image_id,
    const std::string& image_id, Context* on_finish)
  : m_io_ctx(io_ctx), m_global_image_id(global_image_id), m_image_id(image_id),
    m_on_finish(on_finish), m_cct(static_cast<CephContext*>(m_io_ctx.cct())) {
}

// 从移除池内镜像登记开始禁用收尾。
template <typename I>
void ImageRemoveRequest<I>::send() {
  remove_mirror_image();
}

// 只提交镜像登记删除操作，不删除映像数据对象。
template <typename I>
void ImageRemoveRequest<I>::remove_mirror_image() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 对象类按本地映像编号定位记录。
  cls_client::mirror_image_remove(&op, m_image_id);

  auto comp = create_rados_callback<
    ImageRemoveRequest<I>,
    &ImageRemoveRequest<I>::handle_remove_mirror_image>(this);
  // 提交成功即可释放本地完成对象引用，回调接收删除结果。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 判断登记是否已经不存在，再决定是否发布禁用通知。
template <typename I>
void ImageRemoveRequest<I>::handle_remove_mirror_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 记录原本就不存在也满足删除目标，其他错误直接返回。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to remove mirroring image: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 重复删除时仍通知监听者该映像已禁用。
  notify_mirroring_watcher();
}

// 使用删除前保存的标识发布禁用状态。
template <typename I>
void ImageRemoveRequest<I>::notify_mirroring_watcher() {
  ldout(m_cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    ImageRemoveRequest<I>,
    &ImageRemoveRequest<I>::handle_notify_mirroring_watcher>(this);
  // 通知携带两个编号，监听者无需再读取已删除的记录。
  MirroringWatcher<I>::notify_image_updated(
    m_io_ctx, cls::rbd::MIRROR_IMAGE_STATE_DISABLED,
    m_image_id, m_global_image_id, ctx);
}

// 将通知失败与登记删除失败区分开。
template <typename I>
void ImageRemoveRequest<I>::handle_notify_mirroring_watcher(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 通知错误只作记录，已经移除的登记不会恢复。
  if (r < 0) {
    lderr(m_cct) << "failed to notify mirror image update: " << cpp_strerror(r)
                 << dendl;
  }

  // 删除目标已满足，即使通知失败也向调用方返回成功。
  finish(0);
}

// 在删除和必要的通知结束后完成回调并销毁请求。
template <typename I>
void ImageRemoveRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::ImageRemoveRequest<librbd::ImageCtx>;
