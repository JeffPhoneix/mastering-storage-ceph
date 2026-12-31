// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/Request.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/ContextWQ.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Request: "

namespace librbd {
namespace operation {

// 由异步基类登记在途请求，并保留调用者提供的重放事务号。
template <typename I>
Request<I>::Request(I &image_ctx, Context *on_finish, uint64_t journal_op_tid)
  : AsyncRequest<I>(image_ctx, on_finish), m_op_tid(journal_op_tid) {
}

// 在调用者持有所有权锁时决定谁负责安排开始事件。
template <typename I>
void Request<I>::send() {
  [[maybe_unused]] I &image_ctx = this->m_image_ctx;
  // 此处只断言本地所有权锁已持有，不能据此推断本端持有分布式独占锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  // automatically create the event if we don't need to worry
  // about affecting concurrent IO ops
  // 影响读写的操作自行选择记日志的时点，普通操作只有在未排入日志时才直接启动。
  if (can_affect_io() || !append_op_event()) {
    send_op();
  }
}

// 为状态回调选择立即完成或等待结束事件两条收尾路径。
template <typename I>
Context *Request<I>::create_context_finisher(int r) {
  // automatically commit the event if required (delete after commit)
  // 仅已记录且尚未处理提交的操作可把销毁权移交日志。
  if (m_appended_op_event && !m_committed_op_event &&
      commit_op_event(r)) {
    // 返回空值可阻止状态回调适配器提前删除请求。
    return nullptr;
  }

  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;
  // 适配器使用当前回调的结果调用此上下文，传入本函数的结果不会被捕获。
  return util::create_context_callback<Request<I>, &Request<I>::finish>(this);
}

// 为通用异步完成入口补上与状态回调相同的日志收尾。
template <typename I>
void Request<I>::finish_and_destroy(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // automatically commit the event if required (delete after commit)
  // 提交已排队时由提交回调独自负责通知和删除。
  if (m_appended_op_event && !m_committed_op_event &&
      commit_op_event(r)) {
    return;
  }

  // 无需再等日志，交回基类按完成后删除的顺序收尾。
  AsyncRequest<I>::finish_and_destroy(r);
}

// 在最终通知前检查开始事件是否已有对应的收尾处理。
template <typename I>
void Request<I>::finish(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 提交标志记录提交路径已走过，不能据此判断日志写入成功。
  ceph_assert(!m_appended_op_event || m_committed_op_event);
  // 先撤销在途登记，再完成调用者提供的回调。
  AsyncRequest<I>::finish(r);
}

// 为不影响并发读写的操作尝试预先记录开始事件。
template <typename I>
bool Request<I>::append_op_event() {
  I &image_ctx = this->m_image_ctx;

  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  // 在所有权锁内共享读取日志指针及其追加状态。
  std::shared_lock image_locker{image_ctx.image_lock};
  // 没有日志或日志不接受新事件时不安装等待回调。
  if (image_ctx.journal != nullptr &&
      image_ctx.journal->is_journal_appending()) {
    // 追加结果决定是否允许首次进入派生状态机。
    append_op_event(util::create_context_callback<
      Request<I>, &Request<I>::handle_op_event_safe>(this));
    return true;
  }
  return false;
}

// 尝试配对开始和结束事件，返回值只说明是否转交了收尾责任。
template <typename I>
bool Request<I>::commit_op_event(int r) {
  I &image_ctx = this->m_image_ctx;
  // 在镜像读锁内检查日志是否仍可接收结束事件。
  std::shared_lock image_locker{image_ctx.image_lock};

  // 没有开始事件就无需提交操作结果。
  if (!m_appended_op_event) {
    return false;
  }

  // 用非零事务号找到先前的开始事件，禁止重复提交。
  ceph_assert(m_op_tid != 0);
  ceph_assert(!m_committed_op_event);
  // 先标记已处理，即使下方无法追加也允许本地完成。
  m_committed_op_event = true;

  // 只有日志仍处于追加模式才异步写入结果。
  if (image_ctx.journal != nullptr &&
      image_ctx.journal->is_journal_appending()) {
    CephContext *cct = image_ctx.cct;
    ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

    // ops will be canceled / completed before closing journal
    // 请求应在日志关闭前完成或取消，此处要求日志已就绪。
    ceph_assert(image_ctx.journal->is_journal_ready());
    // 将业务结果写入结束事件并另存一份供完成回调裁决。
    image_ctx.journal->commit_op_event(m_op_tid, r,
                                       new C_CommitOpEvent(this, r));
    return true;
  }
  // 未安排异步提交，释放责任留给调用方。
  return false;
}

// 合并业务和日志结果，防止清理阶段掩盖业务失败。
template <typename I>
void Request<I>::handle_commit_op_event(int r, int original_ret_val) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 日志失败先记录，若业务本身也失败则以下方业务错误为准。
  if (r < 0) {
    lderr(cct) << "failed to commit op event to journal: " << cpp_strerror(r)
               << dendl;
  }
  // 业务成功才由提交结果决定最终返回码。
  if (original_ret_val < 0) {
    r = original_ret_val;
  }
  // 通知上层后由持有请求的提交回调执行删除。
  finish(r);
}

// 将已有事务接回重放流程，等待重放器允许继续。
template <typename I>
void Request<I>::replay_op_ready(Context *on_safe) {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));
  // 重放只能引用原操作的事务号。
  ceph_assert(m_op_tid != 0);

  // 已有开始事件也需经过统一的提交判断。
  m_appended_op_event = true;
  // 经镜像工作队列恢复请求，避免在重放器锁内直接推进。
  image_ctx.journal->replay_op_ready(
    m_op_tid, util::create_async_context_callback(image_ctx, on_safe));
}

// 在两把本地锁保护下为新操作登记日志开始事件。
template <typename I>
void Request<I>::append_op_event(Context *on_safe) {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 先取事务号，使事件载荷和后续提交引用同一操作。
  m_op_tid = image_ctx.journal->allocate_op_tid();
  // 日志层刷新开始事件及提交位置后才通知等待方。
  image_ctx.journal->append_op_event(
    m_op_tid, journal::EventEntry{create_event(m_op_tid)},
    new C_AppendOpEvent(this, on_safe));
}

// 普通操作在日志回调中首次启动，失败则直接结束。
template <typename I>
void Request<I>::handle_op_event_safe(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 开始事件失败时业务尚未执行，也没有待配对的结束事件。
  if (r < 0) {
    lderr(cct) << "failed to commit op event to journal: " << cpp_strerror(r)
               << dendl;
    // 先通知调用方，此处的普通回调不会自动删除请求。
    this->finish(r);
    delete this;
  } else {
    // 自行协调读写的派生类使用各自的日志回调。
    ceph_assert(!can_affect_io());

    // haven't started the request state machine yet
    // 异步等待已跨出原锁作用域，重新取得所有权读锁再启动。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    send_op();
  }
}

} // namespace operation
} // namespace librbd

#ifndef TEST_F
template class librbd::operation::Request<librbd::ImageCtx>;
#endif
