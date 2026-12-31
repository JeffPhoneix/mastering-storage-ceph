// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/TransientPolicy.h"
#include "librbd/ImageCtx.h"
#include "librbd/ExclusiveLock.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ExclusiveLock::TransientPolicy "

namespace librbd {
namespace exclusive_lock {

// 对端可继续等待短期独占锁，不在通知回调中抢先结束持锁操作。
template <typename I>
int TransientPolicy<I>::lock_requested(bool force) {
  // 调用方持有所有权锁，检查期间独占锁指针不会被摘除。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->owner_lock));
  // 到达此处时通知方已检查镜像上存在独占锁。
  ceph_assert(m_image_ctx->exclusive_lock != nullptr);

  ldout(m_image_ctx->cct, 20) << this << " " << __func__ << ": force=" << force
			      << dendl;

  // it's expected that the lock will be released shortly -- the peer
  // will block waiting for that to happen
  // 即使带强制标志也只返回零，此处没有提交释放动作。
  return 0;
}

} // namespace exclusive_lock
} // namespace librbd

template class librbd::exclusive_lock::TransientPolicy<librbd::ImageCtx>;
