// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/DetachParentRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::DetachParentRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace image {

using util::create_context_callback;
using util::create_rados_callback;

// 从默认的新接口开始解除父关系。
template <typename I>
void DetachParentRequest<I>::send() {
  detach_parent();
}

// 按当前兼容状态构造一次子镜像头更新。
template <typename I>
void DetachParentRequest<I>::detach_parent() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectWriteOperation op;
  // 首次请求使用新版解除方法。
  if (!m_legacy_parent) {
    librbd::cls_client::parent_detach(&op);
  } else {
    // 仅在新版方法不受支持后改发旧操作。
    librbd::cls_client::remove_parent(&op);
  }

  // 两次尝试复用同一回调，由兼容标志限制重试次数。
  auto aio_comp = create_rados_callback<
    DetachParentRequest<I>,
    &DetachParentRequest<I>::handle_detach_parent>(this);
  // 提交到子镜像元数据池，受理成功后仍须等待应答。
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 本地释放完成句柄，不影响异步回调。
  aio_comp->release();
}

// 将解除操作收敛到父关系已不存在的目标状态。
template <typename I>
void DetachParentRequest<I>::handle_detach_parent(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

   // 只有首次收到不支持错误才允许降级。
   if (!m_legacy_parent && r == -EOPNOTSUPP) {
    ldout(cct, 10) << "retrying using legacy parent method" << dendl;
    // 先切换协议，防止旧方法也不支持时循环重发。
    m_legacy_parent = true;
    // 将完成责任交给重试回调，当前回调立即返回。
    detach_parent();
    return;
  }

  // 缺失表示无需再删，其他负值保留给调用方。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "detach parent encountered an error: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  finish(0);
}

// 返回解除结果并销毁请求，镜像仍由上层持有。
template <typename I>
void DetachParentRequest<I>::finish(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::DetachParentRequest<librbd::ImageCtx>;
