// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SnapshotLimitRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotLimitRequest: "

namespace librbd {
namespace operation {

// 固定调用者给出的快照数量上限，供日志和头部操作共用。
template <typename I>
SnapshotLimitRequest<I>::SnapshotLimitRequest(I &image_ctx,
					      Context *on_finish,
					      uint64_t limit)
  : Request<I>(image_ctx, on_finish), m_snap_limit(limit) {
}

// 启动唯一的元数据修改阶段。
template <typename I>
void SnapshotLimitRequest<I>::send_op() {
  // 基类已处理开始事件，此处直接提交限制。
  send_limit_snaps();
}

// 将对象类的结果原样交给通用收尾流程。
template <typename I>
bool SnapshotLimitRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << " r=" << r << dendl;

  // 低于现有数量等错误不在客户端重试。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  // 头部操作已返回，交由基类决定是否等待日志结束事件。
  return true;
}

// 在镜像头部设置或撤销快照数量限制。
template <typename I>
void SnapshotLimitRequest<I>::send_limit_snaps() {
  I &image_ctx = this->m_image_ctx;
  // 延续发送入口对本地所有权锁的要求。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  {
    // 在镜像读锁内构造并提交头部请求，回调期间不持有此锁。
    std::shared_lock image_locker{image_ctx.image_lock};

    librados::ObjectWriteOperation op;
    // 对象类按格式统计快照，普通上限过低返回范围错误，最大值移除限制。
    cls_client::snapshot_set_limit(&op, m_snap_limit);

    // 将服务端结果送回异步请求的完成入口。
    librados::AioCompletion *rados_completion =
      this->create_callback_completion();
    // 限制保存在镜像头对象中，本地不删减已有快照。
    int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, rados_completion,
					 &op);
    // 提交成功只允许释放本地句柄引用，仍需等待实际结果。
    ceph_assert(r == 0);
    rados_completion->release();
  }
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotLimitRequest<librbd::ImageCtx>;
