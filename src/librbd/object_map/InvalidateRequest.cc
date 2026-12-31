// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/InvalidateRequest.h"
#include "common/dout.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::InvalidateRequest: "

namespace librbd {
namespace object_map {

// 构造由异步基类负责最终释放的单版本请求。
template <typename I>
InvalidateRequest<I>* InvalidateRequest<I>::create(I &image_ctx,
                                                   uint64_t snap_id, bool force,
                                                   Context *on_finish) {
  return new InvalidateRequest<I>(image_ctx, snap_id, force, on_finish);
}

// 在本地先停用映射，避免等待元数据写入时继续按旧状态跳过对象。
template <typename I>
void InvalidateRequest<I>::send() {
  I &image_ctx = this->m_image_ctx;
  // 所有权锁稳定独占锁上下文，镜像写锁覆盖标志的检查和修改。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_wlocked(image_ctx.image_lock));

  uint64_t snap_flags;
  // 在同一锁域内复查目标，先前的检查之后快照可能已经删除。
  int r = image_ctx.get_flags(m_snap_id, &snap_flags);
  // 快照缺失时返回查询错误，已失效时沿用零值且不重写镜像头。
  if (r < 0 || ((snap_flags & RBD_FLAG_OBJECT_MAP_INVALID) != 0)) {
    // 投递到操作队列，避免在调用者的锁域内同步执行完成链。
    this->async_complete(r);
    return;
  }

  CephContext *cct = image_ctx.cct;
  lderr(cct) << this << " invalidating object map in-memory" << dendl;

  // update in-memory flags
  // 无论是否开启快速差异，都要禁用对象存在性判断。
  uint64_t flags = RBD_FLAG_OBJECT_MAP_INVALID;
  // 快速差异依赖映射中的清洁状态，启用时一并标为不可用。
  if ((image_ctx.features & RBD_FEATURE_FAST_DIFF) != 0) {
    flags |= RBD_FLAG_FAST_DIFF_INVALID;
  }

  // 传入真值只置位指定掩码，保留同版本的其他标志。
  r = image_ctx.update_flags(m_snap_id, flags, true);
  // 本地更新失败就排队报错，不继续构造持久化操作。
  if (r < 0) {
    this->async_complete(r);
    return;
  }

  // do not update on-disk flags if not image owner
  // 缺少监听器一律拒写，非强制 HEAD 在有独占锁管理器时还须是持有者。
  if (image_ctx.image_watcher == nullptr ||
      (!m_force && m_snap_id == CEPH_NOSNAP &&
       image_ctx.exclusive_lock != nullptr &&
       !image_ctx.exclusive_lock->is_lock_owner())) {
    // 本地失效位仍然保留，向调用方报告无法持久化。
    this->async_complete(-EROFS);
    return;
  }

  lderr(cct) << this << " invalidating object map on-disk" << dendl;
  librados::ObjectWriteOperation op;
  // 值与掩码相同，只在镜像头中置位本次选中的失效标志。
  cls_client::set_flags(&op, m_snap_id, flags, flags);

  // 把头对象写入结果接回异步基类，目标版本已编码在操作内。
  librados::AioCompletion *rados_completion =
    this->create_callback_completion();
  r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, rados_completion,
                                   &op);
  // 断言只检查提交状态，释放本地引用后由完成回调报告写入结果。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 直接结束并保留返回码，持久化失败也不撤销内存中的失效位。
template <typename I>
bool InvalidateRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  lderr(cct) << this << " " << __func__ << ": r=" << r << dendl;
  return true;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::InvalidateRequest<librbd::ImageCtx>;
