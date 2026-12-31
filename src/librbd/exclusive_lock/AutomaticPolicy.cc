// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/AutomaticPolicy.h"
#include "librbd/ImageCtx.h"
#include "librbd/ExclusiveLock.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ExclusiveLock::AutomaticPolicy "

namespace librbd {
namespace exclusive_lock {

// 本端接受让锁请求后，把释放动作交给独占锁状态机。
int AutomaticPolicy::lock_requested(bool force) {
  // 通知处理方持有所有权锁，防止关闭路径并发摘除锁实例。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->owner_lock));
  // 只有已确认本端持锁的通知才应进入策略。
  ceph_assert(m_image_ctx->exclusive_lock != nullptr);

  ldout(m_image_ctx->cct, 20) << this << " " << __func__ << ": force=" << force
			      << dendl;

  // release the lock upon request (ignore forced requests)
  // 无论对端是否要求强制交接，都提交释放且不注册完成回调。
  m_image_ctx->exclusive_lock->release_lock(nullptr);
  // 立即应答请求，实际释放成功后另由锁管理器通知观察者。
  return 0;
}

} // namespace exclusive_lock
} // namespace librbd

