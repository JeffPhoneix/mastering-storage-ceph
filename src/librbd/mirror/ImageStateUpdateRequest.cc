// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/ImageStateUpdateRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::ImageStateUpdateRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using util::create_rados_callback;

// 复制原登记和目标状态，使异步更新不依赖调用方的临时记录。
template <typename I>
ImageStateUpdateRequest<I>::ImageStateUpdateRequest(
    librados::IoCtx& io_ctx,
    const std::string& image_id,
    cls::rbd::MirrorImageState mirror_image_state,
    const cls::rbd::MirrorImage& mirror_image,
    Context* on_finish)
  : m_io_ctx(io_ctx), m_image_id(image_id),
    m_mirror_image_state(mirror_image_state), m_mirror_image(mirror_image),
    m_on_finish(on_finish), m_cct(static_cast<CephContext*>(m_io_ctx.cct())) {
  // 最终禁用通过删除登记实现，禁止把禁用完成作为写入目标。
  ceph_assert(m_mirror_image_state != cls::rbd::MIRROR_IMAGE_STATE_DISABLED);
}

// 先确定本次更新所需的完整镜像记录。
template <typename I>
void ImageStateUpdateRequest<I>::send() {
  get_mirror_image();
}

// 按全局标识是否已提供决定能否省去读取。
template <typename I>
void ImageStateUpdateRequest<I>::get_mirror_image() {
  // 调用者已提供带标识的记录时直接使用副本，不重新读取当前状态。
  if (!m_mirror_image.global_image_id.empty()) {
    set_mirror_image();
    return;
  }

  ldout(m_cct, 10) << dendl;
  librados::ObjectReadOperation op;
  // 缺少全局标识时按本地编号补读已有登记。
  cls_client::mirror_image_get_start(&op, m_image_id);

  auto comp = create_rados_callback<
    ImageStateUpdateRequest<I>,
    &ImageStateUpdateRequest<I>::handle_get_mirror_image>(this);
  // 读结果留给回调解析，提交成功即可释放本地完成对象引用。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

// 处理补读期间登记已经消失的情况。
template <typename I>
void ImageStateUpdateRequest<I>::handle_get_mirror_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 成功读取后解码完整记录以保留模式和全局标识。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_image_get_finish(&iter, &m_mirror_image);
  }

  // 记录不存在时按成功结束，避免仅凭本地编号重建登记。
  if (r == -ENOENT) {
    ldout(m_cct, 20) << "mirroring is disabled" << dendl;
    finish(0);
    return;
  // 其他读取或解码错误阻止后续写入。
  } else if (r < 0) {
    lderr(m_cct) << "failed to retrieve mirroring state: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 用补读得到的记录判断是否需要变更。
  set_mirror_image();
}

// 比较请求持有的状态副本，仅在不一致时写回。
template <typename I>
void ImageStateUpdateRequest<I>::set_mirror_image() {
  // 已是目标状态就跳过写入和通知，此判断没有重新核验远端记录。
  if (m_mirror_image.state == m_mirror_image_state) {
    finish(0);
    return;
  }

  ldout(m_cct, 10) << dendl;
  // 只改副本中的状态字段，保留现有映像身份和模式。
  m_mirror_image.state = m_mirror_image_state;

  librados::ObjectWriteOperation op;
  // 按本地编号编码整条镜像记录。
  cls_client::mirror_image_set(&op, m_image_id, m_mirror_image);

  auto comp = create_rados_callback<
    ImageStateUpdateRequest<I>,
    &ImageStateUpdateRequest<I>::handle_set_mirror_image>(this);
  // 提交写请求后等待对象操作完成，再决定是否通知。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 以登记写入结果决定能否发布变更。
template <typename I>
void ImageStateUpdateRequest<I>::handle_set_mirror_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 写入失败直接上报，不能通知监听者状态已变。
  if (r < 0) {
    lderr(m_cct) << "failed to disable mirroring image: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 写入成功后才进入通知阶段。
  notify_mirroring_watcher();
}

// 向镜像监听者发布新的登记状态。
template <typename I>
void ImageStateUpdateRequest<I>::notify_mirroring_watcher() {
  ldout(m_cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    ImageStateUpdateRequest<I>,
    &ImageStateUpdateRequest<I>::handle_notify_mirroring_watcher>(this);
  // 同时传递本地编号和全局标识，供监听者关联两端映像。
  MirroringWatcher<I>::notify_image_updated(
    m_io_ctx, m_mirror_image_state, m_image_id, m_mirror_image.global_image_id,
    ctx);
}

// 等待通知返回，但不以通知结果改写登记成功的事实。
template <typename I>
void ImageStateUpdateRequest<I>::handle_notify_mirroring_watcher(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 通知失败只记日志，不回滚已经写入的记录。
  if (r < 0) {
    lderr(m_cct) << "failed to notify mirror image update: " << cpp_strerror(r)
                 << dendl;
  }

  // 对调用方报告登记已经更新。
  finish(0);
}

// 将更新结果交给调用者后释放本次请求。
template <typename I>
void ImageStateUpdateRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::ImageStateUpdateRequest<librbd::ImageCtx>;
