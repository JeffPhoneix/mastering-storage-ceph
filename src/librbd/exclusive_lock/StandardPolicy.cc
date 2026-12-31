// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/StandardPolicy.h"
#include "librbd/ImageCtx.h"
#include "librbd/ExclusiveLock.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ExclusiveLock::StandardPolicy "

namespace librbd {
namespace exclusive_lock {

// 向请求方明确报告拒绝，使其结束这轮取锁。
template <typename I>
int StandardPolicy<I>::lock_requested(bool force) {
  // 通知路径持有所有权锁，关闭路径此时不能清空独占锁指针。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->owner_lock));
  // 本策略只参与已安装独占锁的镜像的让锁应答。
  ceph_assert(m_image_ctx->exclusive_lock != nullptr);

  ldout(m_image_ctx->cct, 20) << this << " " << __func__ << ": force=" << force
			      << dendl;

  // refuse to release the lock (ignore forced requests) -- the peer
  // will error out immediately
  // 强制标志也不改变结果，对端收到只读错误后停止本次申请。
  return -EROFS;
}

} // namespace exclusive_lock
} // namespace librbd

template class librbd::exclusive_lock::StandardPolicy<librbd::ImageCtx>;
