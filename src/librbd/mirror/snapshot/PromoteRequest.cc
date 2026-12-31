// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/PromoteRequest.h"
#include "common/Timer.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/image/ListWatchersRequest.h"
#include "librbd/mirror/snapshot/CreateNonPrimaryRequest.h"
#include "librbd/mirror/snapshot/CreatePrimaryRequest.h"
#include "librbd/mirror/snapshot/Utils.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::PromoteRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 按强制创建普通主快照的条件预检，取回隔离要求和回滚目标。
template <typename I>
void PromoteRequest<I>::send() {
  CephContext *cct = m_image_ctx->cct;
  bool requires_orphan = false;
  // 检查函数在快照表读锁下向前查找，跳过尚未完成的普通非主快照来选回滚点。
  if (!util::can_create_primary_snapshot(m_image_ctx, false, true,
                                         &requires_orphan,
                                         &m_rollback_snap_id)) {
    lderr(cct) << "cannot promote" << dendl;
    // 需要恢复却找不到可用目标时拒绝提升。
    finish(-EINVAL);
    return;
  } else if (m_rollback_snap_id == CEPH_NOSNAP && !requires_orphan) {
    // 无须回滚且无须切断旧来源时直接建立主快照。
    create_promote_snapshot();
    return;
  }

  ldout(cct, 15) << "requires_orphan=" << requires_orphan << ", "
                 << "rollback_snap_id=" << m_rollback_snap_id << dendl;
  // 需要隔离时先留下孤立标记，再等待其他复制实例退出。
  create_orphan_snapshot();
}

// 用无来源的非主快照标记原复制关系已中断。
template <typename I>
void PromoteRequest<I>::create_orphan_snapshot() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    PromoteRequest<I>,
    &PromoteRequest<I>::handle_create_orphan_snapshot>(this);

  // 空来源标识使快照直接标为完成，无须远端编号映射或状态内容。
  auto req = CreateNonPrimaryRequest<I>::create(
    m_image_ctx, false, "", CEPH_NOSNAP, {}, {}, nullptr, ctx);
  // 创建结果交给回调，尚未开始数据回滚。
  req->send();
}

// 只有隔离成功才开始检查旧复制实例。
template <typename I>
void PromoteRequest<I>::handle_create_orphan_snapshot(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 标记创建失败时不再申请独占锁。
  if (r < 0) {
    lderr(cct) << "failed to create orphan snapshot: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 重新查询镜像上的观察者，确认复制实例是否仍存在。
  list_watchers();
}

// 每轮都重新列举，不能凭一次更新通知推断实例已退出。
template <typename I>
void PromoteRequest<I>::list_watchers() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    PromoteRequest<I>,
    &PromoteRequest<I>::handle_list_watchers>(this);

  // 丢弃上一轮结果，避免把已退出的实例继续算入。
  m_watchers.clear();
  // 同时排除自身和非镜像复制实例。
  auto flags = librbd::image::LIST_WATCHERS_FILTER_OUT_MY_INSTANCE |
               librbd::image::LIST_WATCHERS_MIRROR_INSTANCES_ONLY;
  // 将匹配结果写入请求成员，供异步回调判断。
  auto req = librbd::image::ListWatchersRequest<I>::create(
    *m_image_ctx, flags, &m_watchers, ctx);
  req->send();
}

// 用本轮列举结果决定是否可以进入恢复阶段。
template <typename I>
void PromoteRequest<I>::handle_list_watchers(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 列举失败不能按空列表处理。
  if (r < 0) {
    lderr(cct) << "failed to list watchers: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 已无匹配的观察者时才尝试取得独占锁。
  if (m_watchers.empty()) {
    acquire_exclusive_lock();
    return;
  }

  // 仍有实例时等待更新或定时复查。
  wait_update_notify();
}

// 注册短期更新观察者，让通知可以缩短本轮等待。
template <typename I>
void PromoteRequest<I>::wait_update_notify() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 取得成对使用的共享定时器和互斥锁。
  ImageCtx::get_timer_instance(cct, &m_timer, &m_timer_lock);

  // 在同一把锁下初始化倒计时并启动调度，防止通知清零后被覆盖。
  std::lock_guard timer_lock{*m_timer_lock};

  // 每轮最多安排五次一秒延时，重新列举后可能再等一轮。
  m_scheduler_ticks = 5;

  // 注册内嵌观察者并保存本轮注销所需的句柄。
  int r = m_image_ctx->state->register_update_watcher(&m_update_watch_ctx,
                                                      &m_update_watcher_handle);
  // 未注册成功就结束，不安排后续定时事件。
  if (r < 0) {
    lderr(cct) << "failed to register update watcher: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 首次调度也在定时器锁内执行。
  scheduler_unregister_update_watcher();
}

// 收到更新只缩短等待，不在通知栈内注销自身。
template <typename I>
void PromoteRequest<I>::handle_update_notify() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 与定时回调互斥，清零后由已安排的下一次检查推进。
  std::lock_guard timer_lock{*m_timer_lock};
  m_scheduler_ticks = 0;
}

// 按秒倒计时，到期后转交操作队列执行注销。
template <typename I>
void PromoteRequest<I>::scheduler_unregister_update_watcher() {
  // 初次调用和定时回调都必须持有同一把锁。
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "scheduler_ticks=" << m_scheduler_ticks << dendl;

  // 还有剩余轮次时先扣掉本次将要等待的一秒。
  if (m_scheduler_ticks > 0) {
    m_scheduler_ticks--;
    // 每次仅安排一个后续事件，通知到来无需取消定时器。
    m_timer->add_event_after(1, new LambdaContext([this](int) {
        scheduler_unregister_update_watcher();
      }));
    return;
  }

  // 将注销移出定时器回调，避免在此锁内直接执行注销流程。
  m_image_ctx->op_work_queue->queue(new LambdaContext([this](int) {
      unregister_update_watcher();
    }), 0);
}

// 使用注册时返回的句柄结束本轮监听。
template <typename I>
void PromoteRequest<I>::unregister_update_watcher() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    PromoteRequest<I>,
    &PromoteRequest<I>::handle_unregister_update_watcher>(this);

  // 等注销回调后才能安全复用内嵌观察者。
  m_image_ctx->state->unregister_update_watcher(m_update_watcher_handle, ctx);
}

// 注销完成后回到列举阶段重新判断。
template <typename I>
void PromoteRequest<I>::handle_unregister_update_watcher(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 注销报错直接结束，避免重复注册。
  if (r < 0) {
    lderr(cct) << "failed to unregister update watcher: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 通知和超时都必须重新核实实例列表。
  list_watchers();
}

// 在本地所有权锁下决定是否需要申请镜像独占锁。
template <typename I>
void PromoteRequest<I>::acquire_exclusive_lock() {
  {
    // 写锁稳定独占锁对象及其状态，提交申请后即随作用域释放。
    std::unique_lock locker{m_image_ctx->owner_lock};
    // 没有独占锁对象或已经持锁时不增加请求阻塞计数。
    if (m_image_ctx->exclusive_lock != nullptr &&
        !m_image_ctx->exclusive_lock->is_lock_owner()) {
      CephContext *cct = m_image_ctx->cct;
      ldout(cct, 15) << dendl;

      // 先记录进入取锁路径，真正所有权稍后还要复查。
      m_lock_acquired = true;
      // 增加独占锁的请求阻塞计数，正常释放前再减回。
      m_image_ctx->exclusive_lock->block_requests(0);

      auto ctx = create_context_callback<
        PromoteRequest<I>,
        &PromoteRequest<I>::handle_acquire_exclusive_lock>(this);

      // 发起异步取锁，当前作用域不等待结果。
      m_image_ctx->exclusive_lock->acquire_lock(ctx);
      return;
    }
  }

  // 无需重新取锁时直接检查回滚目标。
  rollback();
}

// 异步取锁结束后再次验证镜像当前的锁状态。
template <typename I>
void PromoteRequest<I>::handle_acquire_exclusive_lock(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 失败直接结束，本分支没有调用解除请求阻塞的路径。
  if (r < 0) {
    lderr(cct) << "failed to acquire exclusive lock: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  } else {
    // 等待期间锁对象可能变化，重新持有所有权写锁再检查。
    std::unique_lock locker{m_image_ctx->owner_lock};
    // 锁对象仍存在但本地已不持锁时不能继续恢复。
    if (m_image_ctx->exclusive_lock != nullptr &&
        !m_image_ctx->exclusive_lock->is_lock_owner()) {
      lderr(cct) << "failed to acquire exclusive lock" << dendl;
      // 获取未持锁时的操作错误，释放本地锁后再通知上层。
      r = m_image_ctx->exclusive_lock->get_unlocked_op_error();
      locker.unlock();
      finish(r);
      return;
    }
  }

  // 离开所有权写锁范围后再按回滚路径的顺序取读锁。
  rollback();
}

// 将未完成复制留下的镜像内容恢复到预检选定的快照。
template <typename I>
void PromoteRequest<I>::rollback() {
  // 没有回滚目标说明只需建立新的主端起点。
  if (m_rollback_snap_id == CEPH_NOSNAP) {
    create_promote_snapshot();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 先稳定所有权，再读锁保护快照表，按编号取回名称和命名空间。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  std::shared_lock image_locker{m_image_ctx->image_lock};

  // 预检选中的目标在这里必须仍存在，否则触发断言。
  auto info = m_image_ctx->get_snap_info(m_rollback_snap_id);
  ceph_assert(info != nullptr);
  // 复制执行回滚所需的值，避免解锁后继续使用表内指针。
  auto snap_namespace = info->snap_namespace;
  auto snap_name = info->name;

  // 提交回滚时只保留所有权读锁，允许快照表更新。
  image_locker.unlock();

  // 包装为异步回调，让后续提升步骤脱离当前调用栈。
  auto ctx = create_async_context_callback(
    *m_image_ctx, create_context_callback<
      PromoteRequest<I>, &PromoteRequest<I>::handle_rollback>(this));

  // 回滚改变本地镜像内容，不负责从远端续传对象。
  m_image_ctx->operations->execute_snap_rollback(snap_namespace, snap_name,
                                                 m_progress_ctx, ctx);
}

// 根据本地恢复结果决定能否发布新主快照。
template <typename I>
void PromoteRequest<I>::handle_rollback(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 恢复失败即终止，不能将未恢复的内容作为主端起点。
  if (r < 0) {
    lderr(cct) << "failed to rollback: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 内容已回到指定快照，再记录本次提升。
  create_promote_snapshot();
}

// 创建主端起点，此时还没有清除非主特性。
template <typename I>
void PromoteRequest<I>::create_promote_snapshot() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    PromoteRequest<I>,
    &PromoteRequest<I>::handle_create_promote_snapshot>(this);

  // 强制创建且允许无对端，跳过静默通知，不承诺此前数据未变。
  auto req = CreatePrimaryRequest<I>::create(
    m_image_ctx, m_global_image_id, CEPH_NOSNAP,
    SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE,
    (snapshot::CREATE_PRIMARY_FLAG_IGNORE_EMPTY_PEERS |
     snapshot::CREATE_PRIMARY_FLAG_FORCE), nullptr, ctx);
  // 等待创建及刷新结束后再改变普通客户端写权限。
  req->send();
}

// 主快照创建结果决定是否开始解除写入限制。
template <typename I>
void PromoteRequest<I>::handle_create_promote_snapshot(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 失败时直接返回，不进入清除非主位的流程。
  if (r < 0) {
    lderr(cct) << "failed to create promote snapshot: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 主快照已建立，下一步更新镜像头。
  disable_non_primary_feature();
}

// 通过特性掩码单独清除非主位。
template <typename I>
void PromoteRequest<I>::disable_non_primary_feature() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // remove the non-primary feature flag so that the image can be
  // R/W by standard RBD clients
  librados::ObjectWriteOperation op;
  // 掩码内写零，其他特性保持不变。
  cls_client::set_features(&op, 0U, RBD_FEATURE_NON_PRIMARY);

  auto aio_comp = create_rados_callback<
    PromoteRequest<I>,
    &PromoteRequest<I>::handle_disable_non_primary_feature>(this);
  // 提交到镜像头，实际写入结果由异步回调接收。
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, aio_comp,
                                          &op);
  // 提交成功后释放本地完成句柄引用。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 头对象更新完成后才走正常的放锁流程。
template <typename I>
void PromoteRequest<I>::handle_disable_non_primary_feature(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 清位失败不会撤销已建主快照，也不会转入下方放锁步骤。
  if (r < 0) {
    lderr(cct) << "failed to disable non-primary feature: "
               << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 写入成功后检查本请求是否需要归还独占锁。
  release_exclusive_lock();
}

// 只归还本次提升主动申请的锁，保留进入前已有的所有权。
template <typename I>
void PromoteRequest<I>::release_exclusive_lock() {
  // 未进入取锁路径就无需配对解除阻塞。
  if (m_lock_acquired) {
    // 在所有权写锁下重新读取独占锁对象，避免与对象更换交错。
    std::unique_lock locker{m_image_ctx->owner_lock};
    // 对象已经消失时跳过异步释放。
    if (m_image_ctx->exclusive_lock != nullptr) {
      CephContext *cct = m_image_ctx->cct;
      ldout(cct, 15) << dendl;

      // 撤销取锁前增加的那一次请求阻塞。
      m_image_ctx->exclusive_lock->unblock_requests();

      auto ctx = create_context_callback<
        PromoteRequest<I>,
        &PromoteRequest<I>::handle_release_exclusive_lock>(this);

      // 提交释放后退出本地锁作用域，由回调给出最终结果。
      m_image_ctx->exclusive_lock->release_lock(ctx);
      return;
    }
  }

  // 无需放锁或已无锁对象，直接报告成功。
  finish(0);
}

// 将最后一次放锁的结果纳入提升返回值。
template <typename I>
void PromoteRequest<I>::handle_release_exclusive_lock(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 放锁失败仍向上报错，先前的特性更新不会回退。
  if (r < 0) {
    lderr(cct) << "failed to release exclusive lock: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 至此正常路径上的独占锁已归还。
  finish(0);
}

// 统一完成外层回调，此函数本身没有回滚或解锁逻辑。
template <typename I>
void PromoteRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 通知外层后销毁包含观察者和等待状态的请求。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::PromoteRequest<librbd::ImageCtx>;
