// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Request.h"
#include "librbd/BlockGuard.h"
#include "librbd/cache/pwl/LogEntry.h"
#include "librbd/cache/pwl/AbstractWriteLog.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::Request: " << this << " " \
                           <<  __func__ << ": "

using namespace std;

namespace librbd {
namespace cache {
namespace pwl {

// 移入范围和载荷，再从已接管的范围计算保护边界与传输量。
template <typename T>
C_BlockIORequest<T>::C_BlockIORequest(T &pwl, const utime_t arrived, io::Extents &&extents,
                                      bufferlist&& bl, const int fadvise_flags, Context *user_req)
  : pwl(pwl), image_extents(std::move(extents)),
    bl(std::move(bl)), fadvise_flags(fadvise_flags),
    user_req(user_req), image_extents_summary(image_extents), m_arrived_time(arrived) {
  ldout(pwl.get_context(), 99) << this << dendl;
}

// 在请求对象销毁前检查是否遗留区间占用。
template <typename T>
C_BlockIORequest<T>::~C_BlockIORequest() {
  ldout(pwl.get_context(), 99) << this << dendl;
  // 未接管凭据的刷新也允许结束，其余请求须已交还凭据。
  ceph_assert(m_cell_released || !m_cell);
}

template <typename T>
std::ostream &operator<<(std::ostream &os,
                         const C_BlockIORequest<T> &req) {
   os << "image_extents=" << req.image_extents
      << ", image_extents_summary=[" << req.image_extents_summary
      << "], bl=" << req.bl
      << ", user_req=" << req.user_req
      << ", m_user_req_completed=" << req.m_user_req_completed
      << ", m_deferred=" << req.m_deferred
      << ", detained=" << req.detained;
   return os;
}

// 获得区间后登记凭据，留给入队或收尾路径释放。
template <typename T>
void C_BlockIORequest<T>::set_cell(BlockGuardCell *cell) {
  ldout(pwl.get_context(), 20) << this << " cell=" << cell << dendl;
  // 必须有真实授权，且原凭据不能被第二次授权覆盖。
  ceph_assert(cell);
  ceph_assert(!m_cell);
  m_cell = cell;
}

// 返回保存的区间指针，释放后该字段不会自动清空。
template <typename T>
BlockGuardCell *C_BlockIORequest<T>::get_cell(void) {
  ldout(pwl.get_context(), 20) << this << " cell=" << m_cell << dendl;
  return m_cell;
}

// 让早释放和最终收尾共用同一个归还入口。
template <typename T>
void C_BlockIORequest<T>::release_cell() {
  ldout(pwl.get_context(), 20) << this << " cell=" << m_cell << dendl;
  // 没有取得过凭据的请求不能走此路径。
  ceph_assert(m_cell);
  bool initial = false;
  // 只有首次将释放位从假改为真的线程可操作保护器。
  if (m_cell_released.compare_exchange_strong(initial, true)) {
    // 交还范围后，写日志会重新检查被挡住的重叠请求与屏障。
    pwl.release_guarded_request(m_cell);
  } else {
    ldout(pwl.get_context(), 5) << "cell " << m_cell << " already released for " << this << dendl;
  }
}

// 竞争首次用户应答，保留提前完成或比较失败时已报出的结果。
template <typename T>
void C_BlockIORequest<T>::complete_user_request(int r) {
  bool initial = false;
  // 内部完成再次到达时不能重复把用户回调交给后端。
  if (m_user_req_completed.compare_exchange_strong(initial, true)) {
    ldout(pwl.get_context(), 15) << this << " completing user req" << dendl;
    // 记录发起通知的时间，实际回调可能仍在工作队列等待。
    m_user_req_completed_time = ceph_clock_now();
    // 由具体后端按原返回码安排用户回调。
    pwl.complete_user_request(user_req, r);
  } else {
    ldout(pwl.get_context(), 20) << this << " user req already completed" << dendl;
  }
}

// 日志请求内部结束时先尝试应答，再执行子类清理。
template <typename T>
void C_BlockIORequest<T>::finish(int r) {
  ldout(pwl.get_context(), 20) << this << dendl;

  // 尚未提前通知时才将本次结果交给调用者。
  complete_user_request(r);
  bool initial = false;
  // 与允许重复尝试的用户通知不同，内部收尾只能进入一次。
  if (m_finish_called.compare_exchange_strong(initial, true)) {
    ldout(pwl.get_context(), 15) << this << " finishing" << dendl;
    // 这里只传零执行类型专属收尾，原错误已交给用户通知路径。
    finish_req(0);
  } else {
    ldout(pwl.get_context(), 20) << this << " already finished" << dendl;
    // 重复内部完成可能再次操作已释放资源，视为逻辑错误。
    ceph_assert(0);
  }
}

// 记录因自身空间不足或前方已有等待者造成的延迟。
template <typename T>
void C_BlockIORequest<T>::deferred() {
  bool initial = false;
  // 重试分配仍可能失败，只对首次延迟执行附加处理。
  if (m_deferred.compare_exchange_strong(initial, true)) {
    // 具体类型可在这里累计一次等待事件，入队由外层负责。
    deferred_handler();
  }
}

// 普通写把载荷交给基类保管，并共用写日志的锁与计数器。
template <typename T>
C_WriteRequest<T>::C_WriteRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                                  bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
                                  PerfCounters *perfcounter, Context *user_req)
  : C_BlockIORequest<T>(pwl, arrived, std::move(image_extents), std::move(bl), fadvise_flags, user_req),
    m_perfcounter(perfcounter), m_lock(lock) {
  ldout(pwl.get_context(), 99) << this << dendl;
}

// 比较写把期望内容与待写内容分开保存，供先读后比使用。
template <typename T>
C_WriteRequest<T>::C_WriteRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                                  bufferlist&& cmp_bl, bufferlist&& bl, uint64_t *mismatch_offset,
                                  int fadvise_flags, ceph::mutex &lock, PerfCounters *perfcounter,
                                  Context *user_req)
  : C_BlockIORequest<T>(pwl, arrived, std::move(image_extents), std::move(bl), fadvise_flags, user_req),
  mismatch_offset(mismatch_offset), cmp_bl(std::move(cmp_bl)),
  m_perfcounter(perfcounter), m_lock(lock) {
  // 匹配失败没有分配写资源，收尾靠此标记识别该路径。
  is_comp_and_write = true;
  ldout(pwl.get_context(), 20) << dendl;
}

template <typename T>
C_WriteRequest<T>::~C_WriteRequest() {
  ldout(pwl.get_context(), 99) << this << dendl;
}

template <typename T>
std::ostream &operator<<(std::ostream &os,
                         const C_WriteRequest<T> &req) {
  os << (C_BlockIORequest<T>&)req
     << " m_resources.allocated=" << req.m_resources.allocated;
  if (req.op_set) {
     os << " op_set=[" << *req.op_set << "]";
  }
  return os;
}

// 区间获准后先记下此前阻塞原因，再把释放责任转给请求。
template <typename T>
void C_WriteRequest<T>::blockguard_acquired(GuardedRequestFunctionContext &guard_ctx) {
  ldout(pwl.get_context(), 20) << __func__ << " write_req=" << this << " cell=" << guard_ctx.cell << dendl;

  // 只有成功获得区间才允许后续分配资源。
  ceph_assert(guard_ctx.cell);
  // 区间冲突与排在屏障之后可能分别发生，两者都影响提前刷新选择。
  this->detained = guard_ctx.state.detained; /* overlapped */
  this->m_queued = guard_ctx.state.queued; /* queued behind at least one barrier */
  // 保存凭据以便操作入队后放行重叠请求。
  this->set_cell(guard_ctx.cell);
}

// 按是否实际进入写阶段区分清理责任。
template <typename T>
void C_WriteRequest<T>::finish_req(int r) {
  ldout(pwl.get_context(), 15) << "write_req=" << this << " cell=" << this->get_cell() << dendl;

  /* Completed to caller by here (in finish(), which calls this) */
  utime_t now = ceph_clock_now();
  // 比较不匹配时外层已报错并释放区间，也没有写资源需要核销。
  if(is_comp_and_write && !compare_succeeded) {
    // 仍计入比较请求耗时及失败次数。
    update_req_stats(now);
    return;
  }
  // 尝试推进等待资源的请求，是否可派发由分配器重新判断。
  pwl.dispatch_deferred_writes();
  // 到达正常写收尾意味着此前已成功分配。
  ceph_assert(m_resources.allocated);
  // 清掉请求的分配标记，日志空间仍由条目回收路径管理。
  m_resources.allocated = false;
  // 固态盘后端可能在入队时已释放，原子标志阻止重复归还。
  this->release_cell(); /* TODO: Consider doing this in appending state */
  // 按实际请求类型结束计时。
  update_req_stats(now);
}

// 为当前镜像段创建一条归属于本代的普通写。
template <typename T>
std::shared_ptr<WriteLogOperation> C_WriteRequest<T>::create_operation(
    uint64_t offset, uint64_t len) {
  // 后端构造的条目交给操作组，构造操作时登记分段回调。
  return pwl.m_builder->create_write_log_operation(
      *op_set, offset, len, pwl.get_context(),
      pwl.m_builder->create_write_log_entry(op_set->sync_point->log_entry, offset, len));
}

// 在同一代内拆分整笔写，完成所有切片后才对读者发布。
template <typename T>
void C_WriteRequest<T>::setup_log_operations(DeferredContexts &on_exit) {
  GenericWriteLogEntries log_entries;
  {
    // 持缓存锁贯穿换代、分配序号和登记全部分段，防止刷新在段间切代。
    std::lock_guard locker(m_lock);
    // 先检查当前代已经接纳的工作量。
    std::shared_ptr<SyncPoint> current_sync_point = pwl.get_current_sync_point();
    // 逐写持久化遇到本代已有完成写，或任一模式下已有负载超过阈值，就换代。
    if ((!pwl.get_persist_on_flush() && current_sync_point->log_entry->writes_completed) ||
        (current_sync_point->log_entry->writes > MAX_WRITES_PER_SYNC_POINT) ||
        (current_sync_point->log_entry->bytes > MAX_BYTES_PER_SYNC_POINT)) {
      /* Create new sync point and persist the previous one. This sequenced
       * write will bear a sync gen number shared with no already completed
       * writes. A group of sequenced writes may be safely flushed concurrently
       * if they all arrived before any of them completed. We'll insert one on
       * an aio_flush() from the application. Here we're inserting one to cap
       * the number of bytes and writes per sync point. When the application is
       * not issuing flushes, we insert sync points to record some observed
       * write concurrency information that enables us to safely issue >1 flush
       * write (for writes observed here to have been in flight simultaneously)
       * at a time in persist-on-write mode.
       */
      // 空刷新请求让缓存创建内部刷新，激活回调留到解锁后。
      pwl.flush_new_sync_point(nullptr, on_exit);
      // 换代后重新取得新同步点，不能继续向已封闭的旧代加子任务。
      current_sync_point = pwl.get_current_sync_point();
    }
    // 在同一锁内取得与选定同步点对应的代号。
    uint64_t current_sync_gen = pwl.get_current_sync_gen();
    // 整笔请求共用一次顺序汇合和一次最终汇合，最后通知本请求。
    op_set =
      make_unique<WriteLogOperationSet>(this->m_dispatched_time,
                                        m_perfcounter,
                                        current_sync_point,
                                        pwl.get_persist_on_flush(),
                                        pwl.get_context(), this);
    ldout(pwl.get_context(), 20) << "write_req=[" << *this
                                 << "], op_set=" << op_set.get() << dendl;
    // 只有资源已落实时才允许为各段建立条目。
    ceph_assert(m_resources.allocated);
    /* op_set->operations initialized differently for plain write or write same */
    // 输入缓冲从零顺序消费，不按镜像起点寻址。
    uint64_t buffer_offset = 0;
    // 每个镜像范围各建一个操作，范围之间的空洞不消耗输入。
    for (auto &extent : this->image_extents) {
      /* operation->on_write_persist connected to m_prior_log_entries_persisted Gather */
      // 虚调用让重复写按单个模式创建条目。
      auto operation = this->create_operation(extent.first, extent.second);
      // 按原顺序保留操作，稍后整组交给追加队列。
      this->op_set->operations.emplace_back(operation);

      /* A WS is also a write */
      ldout(pwl.get_context(), 20) << "write_req=[" << *this
                                   << "], op_set=" << op_set.get()
                                   << ", operation=" << operation << dendl;
      // 同时收集同一批条目，供映射表一次发布。
      log_entries.emplace_back(operation->log_entry);
      // 只有逐写持久化需要为每个分段单独编号。
      if (!op_set->persist_on_flush) {
        // 持锁递增后再取值，避免并发写复用同一序号。
        pwl.inc_last_op_sequence_num();
      }
      // 这些操作都携带数据，按当前输入位置初始化条目与缓存视图。
      operation->init(true, current_sync_gen,
                      pwl.get_last_op_sequence_num(), this->bl, buffer_offset, op_set->persist_on_flush);
      // 普通写前进整段长度，重复写只消耗模式字节。
      buffer_offset += operation->log_entry->write_bytes();
      ldout(pwl.get_context(), 20) << "operation=[" << *operation << "]" << dendl;
    }
  }
    /* All extent ops subs created */
  // 在全部子任务登记后于锁外激活，最后一个通知才可触发汇合。
  op_set->extent_ops_appending->activate();
  // 最终汇合还会等待顺序回调结束，避免过早释放操作组。
  op_set->extent_ops_persist->activate();

  // 在安排追加之前建立可读映射，此时还不能据此断言持久化完成。
  pwl.add_into_log_map(log_entries, this);
}

// 尝试把逐写请求的调度责任交给前代同步点。
template <typename T>
bool C_WriteRequest<T>::append_write_request(std::shared_ptr<SyncPoint> sync_point) {
  // 与前代断链和交换等待队列共用缓存锁，避免登记到已离开的前代。
  std::lock_guard locker(m_lock);
  auto write_req_sp = this;
  // 只要链接尚在就登记，即使前代已经发过一次追加通知。
  if (sync_point->earlier_sync_point) {
    // 保存请求指针，等前代通知后再提交整组操作。
    Context *schedule_append_ctx = new LambdaContext([write_req_sp](int r) {
        // 此回调只负责恢复调度，不接管本笔写的完成结果。
        write_req_sp->schedule_append();
      });
    // 前代完成时会再次取走迟到的等待者。
    sync_point->earlier_sync_point->on_sync_point_appending.push_back(schedule_append_ctx);
    // 告知派发方不再直接提交。
    return true;
  }
  // 没有前代依赖，调度责任仍在当前线程。
  return false;
}

// 立即派发和等待前代后的恢复共用一个提交入口。
template <typename T>
void C_WriteRequest<T>::schedule_append() {
  // 两条调度路径必须互斥，重复提交会生成重复日志。
  ceph_assert(++m_appended == 1);
  // 后端接管操作并可能在入队后立即释放请求占用的区间。
  pwl.setup_schedule_append(this->op_set->operations, m_do_early_flush, this);
}

/**
 * Attempts to allocate log resources for a write. Returns true if successful.
 *
 * Resources include 1 log entry per extent, and the payload data space for
 * each extent.
 */
// 尝试预留本次写所需的条目和数据空间。
template <typename T>
bool C_WriteRequest<T>::alloc_resources() {
  // 每次尝试都更新分配起点。
  this->allocated_time = ceph_clock_now();
  // 失败交由外层排队重试，此处不直接完成用户请求。
  return pwl.alloc_resources(this);
}

/**
 * Takes custody of write_req. Resources must already be allocated.
 *
 * Locking:
 * Acquires lock
 */
// 对已获得资源的写先建立读映射，再决定由谁启动追加。
template <typename T>
void C_WriteRequest<T>::dispatch()
{
  CephContext *cct = pwl.get_context();
  // 换代可能触发重入，待本次派发退出且缓存锁已释放后再激活。
  DeferredContexts on_exit;
  utime_t now = ceph_clock_now();
  // 各段共用本次派发时间。
  this->m_dispatched_time = now;

  ldout(cct, 15) << "write_req=" << this << " cell=" << this->get_cell() << dendl;
  // 创建分段操作、登记回调并发布数据视图。
  this->setup_log_operations(on_exit);

  bool append_deferred = false;
  // 仅逐写持久化检查前代，短路时不会安装延迟回调。
  if (!op_set->persist_on_flush &&
      append_write_request(op_set->sync_point)) {
    /* In persist-on-write mode, we defer the append of this write until the
     * previous sync point is appending (meaning all the writes before it are
     * persisted and that previous sync point can now appear in the
     * log). Since we insert sync points in persist-on-write mode when writes
     * have already completed to the current sync point, this limits us to
     * one inserted sync point in flight at a time, and gives the next
     * inserted sync point some time to accumulate a few writes if they
     * arrive soon. Without this we can insert an absurd number of sync
     * points, each with one or two writes. That uses a lot of log entries,
     * and limits flushing to very few writes at a time. */
    // 经前代唤醒时已离开初始派发路径，关闭提前刷新提示。
    m_do_early_flush = false;
    // 前代持有调度回调，当前线程不能再提交一次。
    append_deferred = true;
  } else {
    /* The prior sync point is done, so we'll schedule append here. If this is
     * persist-on-write, and probably still the caller's thread, we'll use this
     * caller's thread to perform the persist of the payload
     * buffer. */
    // 仅未经历冲突、屏障或资源等待的逐写请求给出提前刷新提示。
    m_do_early_flush =
      !(this->detained || this->m_queued || this->m_deferred || op_set->persist_on_flush);
  }
  // 未移交前代的请求在此直接提交。
  if (!append_deferred) {
    // 固态盘后端统一走追加队列，是否立即应答取决于持久化策略。
    this->schedule_append();
  }
}

// 刷新复用请求完成机制，保存后续同步点操作所需的缓存锁。
template <typename T>
C_FlushRequest<T>::C_FlushRequest(T &pwl, const utime_t arrived,
                                  io::Extents &&image_extents,
                                  bufferlist&& bl, const int fadvise_flags,
                                  ceph::mutex &lock, PerfCounters *perfcounter,
                                  Context *user_req)
  : C_BlockIORequest<T>(pwl, arrived, std::move(image_extents), std::move(bl),
                        fadvise_flags, user_req),
    m_lock(lock), m_perfcounter(perfcounter) {
  ldout(pwl.get_context(), 20) << this << dendl;
}

// 刷新收尾时已无需继续阻塞后续镜像写。
template <typename T>
void C_FlushRequest<T>::finish_req(int r) {
  ldout(pwl.get_context(), 20) << "flush_req=" << this
                               << " cell=" << this->get_cell() << dendl;
  /* Block guard already released */
  // 屏障凭据由创建或复用同步点的外层回调直接归还。
  ceph_assert(!this->get_cell());

  /* Completed to caller by here */
  utime_t now = ceph_clock_now();
  m_perfcounter->tinc(l_librbd_pwl_aio_flush_latency, now - this->m_arrived_time);
}

// 同步点虽无数据载荷，仍需为日志记录预留空间。
template <typename T>
bool C_FlushRequest<T>::alloc_resources() {
  ldout(pwl.get_context(), 20) << "req type=" << get_name()
                               << " req=[" << *this << "]" << dendl;
  // 空间不足时交回上层延迟队列等待重试。
  return pwl.alloc_resources(this);
}

// 前置汇合满足且资源已分配后，追加被封闭的旧同步点。
template <typename T>
void C_FlushRequest<T>::dispatch() {
  utime_t now = ceph_clock_now();
  ldout(pwl.get_context(), 20) << "req type=" << get_name()
                               << " req=[" << *this << "]" << dendl;
  // 同步点也必须先通过日志空间检查。
  ceph_assert(this->m_resources.allocated);
  // 以实际派发时间作为该边界操作的计时起点。
  this->m_dispatched_time = now;

  // 使用换代时保存的旧代，不能改为接收后续写的新代。
  op = std::make_shared<SyncPointLogOperation>(m_lock,
                                               to_append,
                                               now,
                                               m_perfcounter,
                                               pwl.get_context());

  m_perfcounter->inc(l_librbd_pwl_log_ops, 1);
  // 只提交边界操作，刷新请求已登记在该代的持久化等待队列。
  pwl.schedule_append(op);
}

// 仅报告一条边界记录，数据相关的零初值由分配者提供。
template <typename T>
void C_FlushRequest<T>::setup_buffer_resources(
    uint64_t *bytes_cached, uint64_t *bytes_dirtied, uint64_t *bytes_allocated,
    uint64_t *number_log_entries) {
  *number_log_entries = 1;
}

template <typename T>
std::ostream &operator<<(std::ostream &os,
                         const C_FlushRequest<T> &req) {
  os << (C_BlockIORequest<T>&)req
     << " m_resources.allocated=" << req.m_resources.allocated;
  return os;
}

// 丢弃接管单段镜像范围，使用空载荷并保留下层丢弃粒度。
template <typename T>
C_DiscardRequest<T>::C_DiscardRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                                      uint32_t discard_granularity_bytes, ceph::mutex &lock,
                                      PerfCounters *perfcounter, Context *user_req)
  : C_BlockIORequest<T>(pwl, arrived, std::move(image_extents), bufferlist(), 0, user_req),
  m_discard_granularity_bytes(discard_granularity_bytes),
  m_lock(lock),
  m_perfcounter(perfcounter) {
  ldout(pwl.get_context(), 20) << this << dendl;
}

template <typename T>
C_DiscardRequest<T>::~C_DiscardRequest() {
  ldout(pwl.get_context(), 20) << this << dendl;
}

// 丢弃请求完成后解除对应范围的写冲突。
template <typename T>
void C_DiscardRequest<T>::finish_req(int r) {
  ldout(pwl.get_context(), 20) << "discard_req=" << this
                               << " cell=" << this->get_cell() << dendl;
  // 与刷新不同，丢弃请求自己保管区间凭据。
  ceph_assert(this->get_cell());
  // 放行后续操作，按刷新持久化时这里可能早于介质追加完成。
  this->release_cell();
}

// 申请丢弃条目及其逻辑脏量所需的额度。
template <typename T>
bool C_DiscardRequest<T>::alloc_resources() {
  ldout(pwl.get_context(), 20) << "req type=" << get_name()
                               << " req=[" << *this << "]" << dendl;
  // 分配失败由公共派发路径排队，不在此丢失请求。
  return pwl.alloc_resources(this);
}

// 在同一同步代内建立丢弃记录并发布零读语义。
template <typename T>
void C_DiscardRequest<T>::setup_log_operations() {
  // 持缓存锁直到登记追加依赖并发布映射，期间刷新不能切换当前代。
  std::lock_guard locker(m_lock);
  GenericWriteLogEntries log_entries;
  // 镜像分派层已按范围拆开丢弃，每个请求只消费首段。
  for (auto &extent : this->image_extents) {
    // 让后端保存本代、原始范围和下层丢弃粒度。
    op = pwl.m_builder->create_discard_log_operation(
        pwl.get_current_sync_point(), extent.first, extent.second,
        m_discard_granularity_bytes, this->m_dispatched_time, m_perfcounter,
        pwl.get_context());
    // 将无载荷条目放入与普通写相同的覆盖索引。
    log_entries.emplace_back(op->log_entry);
    // 此处依赖上层单段输入约定，后续只调度一个操作。
    break;
  }
  // 锁内取得与刚构造条目一致的代号及持久化策略。
  uint64_t current_sync_gen = pwl.get_current_sync_gen();
  bool persist_on_flush = pwl.get_persist_on_flush();
  // 逐写模式下丢弃也占用一个独立序号。
  if (!persist_on_flush) {
    pwl.inc_last_op_sequence_num();
  }
  auto discard_req = this;
  // 让本代同步点等到这条丢弃的追加位置确定。
  Context *on_write_append = pwl.get_current_sync_point()->prior_persisted_gather_new_sub();

  // 请求完成由后端按策略接到追加或持久化事件。
  Context *on_write_persist = new LambdaContext(
    [discard_req](int r) {
      // 将结果交给公共收尾入口，负责应答并释放区间。
      discard_req->complete(r);
    });
  // 固态盘按刷新持久化时合并两个通知，逐写模式则分开通知。
  op->init_op(current_sync_gen, persist_on_flush, pwl.get_last_op_sequence_num(),
              on_write_persist, on_write_append);
  // 读请求从此可命中丢弃范围并直接补零。
  pwl.add_into_log_map(log_entries, this);
}

// 为已获资源的丢弃建立并提交单条日志操作。
template <typename T>
void C_DiscardRequest<T>::dispatch() {
  utime_t now = ceph_clock_now();
  ldout(pwl.get_context(), 20) << "req type=" << get_name()
                               << " req=[" << *this << "]" << dendl;
  // 先核实已预留元数据空间，避免无额度的操作进入日志。
  ceph_assert(this->m_resources.allocated);
  this->m_dispatched_time = now;
  // 建立回调和映射后才能向后端交出操作。
  setup_log_operations();
  m_perfcounter->inc(l_librbd_pwl_log_ops, 1);
  // 此处只传操作，区间由绑定的请求完成路径释放。
  pwl.schedule_append(op);
}

// 丢弃只需要元数据空间，脏量仍覆盖整个目标区间。
template <typename T>
void C_DiscardRequest<T>::setup_buffer_resources(
    uint64_t *bytes_cached, uint64_t *bytes_dirtied, uint64_t *bytes_allocated,
    uint64_t *number_log_entries) {
  // 一笔单段丢弃占一个日志记录名额。
  *number_log_entries = 1;
  /* No bytes are allocated for a discard, but we count the discarded bytes
   * as dirty.  This means it's possible to have more bytes dirty than
   * there are bytes cached or allocated. */
  // 与操作创建保持一致，仅使用上层拆出的首段。
  for (auto &extent : this->image_extents) {
    // 计入镜像逻辑字节，不增加载荷和数据分配量。
    *bytes_dirtied = extent.second;
    break;
  }
}

// 在资源调度之前接管丢弃范围的保护凭据。
template <typename T>
void C_DiscardRequest<T>::blockguard_acquired(GuardedRequestFunctionContext &guard_ctx) {
  ldout(pwl.get_context(), 20) << " cell=" << guard_ctx.cell << dendl;

  // 获准回调必须带有有效区间。
  ceph_assert(guard_ctx.cell);
  // 保存是否因冲突等待过，再登记用于收尾的凭据。
  this->detained = guard_ctx.state.detained; /* overlapped */
  this->set_cell(guard_ctx.cell);
}

template <typename T>
std::ostream &operator<<(std::ostream &os,
                         const C_DiscardRequest<T> &req) {
  os << (C_BlockIORequest<T>&)req;
  if (req.op) {
    os << " op=[" << *req.op << "]";
  } else {
    os << " op=nullptr";
  }
  return os;
}

// 重复写把单次模式作为输入，后续沿用普通写的调度与汇合。
template <typename T>
C_WriteSameRequest<T>::C_WriteSameRequest(
    T &pwl, const utime_t arrived, io::Extents &&image_extents,
    bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
    PerfCounters *perfcounter, Context *user_req)
  : C_WriteRequest<T>(pwl, arrived, std::move(image_extents), std::move(bl),
      fadvise_flags, lock, perfcounter, user_req) {
  ldout(pwl.get_context(), 20) << this << dendl;
}

template <typename T>
C_WriteSameRequest<T>::~C_WriteSameRequest() {
   ldout(pwl.get_context(), 20) << this << dendl;
}

template <typename T>
void C_WriteSameRequest<T>::update_req_stats(utime_t &now) {
  /* Write same stats excluded from most write stats
   * because the read phase will make them look like slow writes in
   * those histograms. */
  ldout(pwl.get_context(), 20) << this << dendl;
  utime_t comp_latency = now - this->m_arrived_time;
  this->m_perfcounter->tinc(l_librbd_pwl_ws_latency, comp_latency);
}

// 为单个重复范围构造同时含逻辑长度和模式长度的条目。
template <typename T>
std::shared_ptr<WriteLogOperation> C_WriteSameRequest<T>::create_operation(
    uint64_t offset, uint64_t len) {
  // 上层已逐段派发，当前请求的模式只对应一个镜像区间。
  ceph_assert(this->image_extents.size() == 1);
  // 沿用本次派发选定的同步代。
  WriteLogOperationSet &set = *this->op_set.get();
  // 给操作传入展开总长度用于本代记账，条目另存输入模式长度。
  return pwl.m_builder->create_write_log_operation(
      *this->op_set.get(), offset, len, this->bl.length(), pwl.get_context(),
      // 让后端创建能够按重复写语义回写的具体条目。
      pwl.m_builder->create_writesame_log_entry(set.sync_point->log_entry, offset,
                                                len, this->bl.length()));
}

template <typename T>
std::ostream &operator<<(std::ostream &os,
                         const C_WriteSameRequest<T> &req) {
  os << (C_WriteRequest<T>&)req;
  return os;
}

template <typename T>
void C_WriteRequest<T>::update_req_stats(utime_t &now) {
  /* Compare-and-write stats. Compare-and-write excluded from most write
   * stats because the read phase will make them look like slow writes in
   * those histograms. */
  if(is_comp_and_write) {
    if (!compare_succeeded) {
      this->m_perfcounter->inc(l_librbd_pwl_cmp_fails, 1);
    }
    utime_t comp_latency = now - this->m_arrived_time;
    this->m_perfcounter->tinc(l_librbd_pwl_cmp_latency, comp_latency);
  }
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::C_BlockIORequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
template class librbd::cache::pwl::C_WriteRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
template class librbd::cache::pwl::C_FlushRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
template class librbd::cache::pwl::C_DiscardRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
template class librbd::cache::pwl::C_WriteSameRequest<librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx> >;
