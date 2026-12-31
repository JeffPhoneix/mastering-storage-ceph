// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <iostream>
#include "LogOperation.h"
#include "librbd/cache/pwl/Types.h"
#include "common/debug.h"
#include "common/perf_counters.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::LogOperation: " << this \
                           << " " <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

// 沿用请求派发时间，让同组分段从相同起点计算时延。
GenericLogOperation::GenericLogOperation(utime_t dispatch_time,
                                         PerfCounters *perfcounter)
  : m_perfcounter(perfcounter), dispatch_time(dispatch_time) {
}

std::ostream& GenericLogOperation::format(std::ostream &os) const {
  os << "dispatch_time=[" << dispatch_time
     << "], buf_persist_start_time=[" << buf_persist_start_time
     << "], buf_persist_comp_time=[" << buf_persist_comp_time
     << "], log_append_start_time=[" << log_append_start_time
     << "], log_append_comp_time=[" << log_append_comp_time << "]";
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const GenericLogOperation &op) {
  return op.format(os);
}

// 绑定封闭的同步代及其所属缓存的锁，后续与换代路径共用。
SyncPointLogOperation::SyncPointLogOperation(ceph::mutex &lock,
                                             std::shared_ptr<SyncPoint> sync_point,
                                             utime_t dispatch_time,
                                             PerfCounters *perfcounter,
                                             CephContext *cct)
  : GenericLogOperation(dispatch_time, perfcounter), m_cct(cct), m_lock(lock),
    sync_point(sync_point) {
}

SyncPointLogOperation::~SyncPointLogOperation() { }

std::ostream &SyncPointLogOperation::format(std::ostream &os) const {
  os << "(Sync Point) ";
  GenericLogOperation::format(os);
  os << ", sync_point=[" << *sync_point << "]";
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const SyncPointLogOperation &op) {
  return op.format(os);
}

// 以一次锁内交换领取当前所有等待追加顺序的回调。
std::vector<Context*> SyncPointLogOperation::append_sync_point() {
  std::vector<Context*> appending_contexts;
  // 与写请求登记前代依赖互斥，避免标志已更新却漏取旧等待者。
  std::lock_guard locker(m_lock);
  // 完成路径可能再次调用此函数，只需首次改变状态。
  if (!sync_point->appending) {
    sync_point->appending = true;
  }
  // 每次都取走现有队列，兼顾首次通知后才登记的写。
  appending_contexts.swap(sync_point->on_sync_point_appending);
  return appending_contexts;
}

// 当前代完成后，后续写无需再挂到它的等待队列。
void SyncPointLogOperation::clear_earlier_sync_point() {
  // 持缓存锁同时修改两个方向的链接，阻止新写再登记到已完成的前代。
  std::lock_guard locker(m_lock);
  // 被追加的同步点应已封闭并建立后继。
  ceph_assert(sync_point->later_sync_point);
  // 确认后继仍指回当前代，避免断开其他代的依赖。
  ceph_assert(sync_point->later_sync_point->earlier_sync_point == sync_point);
  // 先消除后继的等待条件，再解除本代对后继的持有。
  sync_point->later_sync_point->earlier_sync_point = nullptr;
  sync_point->later_sync_point = nullptr;
}

// 单独取走等待持久化的回调，顺序通知不能替代这一步。
std::vector<Context*> SyncPointLogOperation::swap_on_sync_point_persisted() {
  // 与刷新请求加入等待队列的路径共用缓存锁。
  std::lock_guard locker(m_lock);
  std::vector<Context*> persisted_contexts;
  // 交换后原队列为空，锁外逐个执行取出的回调。
  persisted_contexts.swap(sync_point->on_sync_point_persisted);
  return persisted_contexts;
}

// 追加顺序已确定，可以放行依赖本代顺序的工作。
void SyncPointLogOperation::appending() {
  ceph_assert(sync_point);
  ldout(m_cct, 20) << "Sync point op=[" << *this
                   << "] appending" << dendl;
  // 先在锁内领取回调，返回时已经解除缓存锁。
  auto appending_contexts = append_sync_point();
  // 逐个唤醒后继依赖，回调可能再次进入追加调度。
  for (auto &ctx : appending_contexts) {
    // 零仅表示顺序条件满足，持久化结果由另一队列传递。
    ctx->complete(0);
  }
}

// 在同步点完成时处理乱序到达的通知并结束刷新等待。
void SyncPointLogOperation::complete(int result) {
  ceph_assert(sync_point);
  ldout(m_cct, 20) << "Sync point op =[" << *this
                   << "] completed" << dendl;
  // 先关闭前代登记入口，后续写不再加入本次待唤醒列表。
  clear_earlier_sync_point();

  /* Do append now in case completion occurred before the
   * normal append callback executed, and to handle
   * on_append work that was queued after the sync point
   * entered the appending state. */
  // 即使常规追加通知尚未执行，也要处理已有的顺序等待者。
  appending();
  // 取走等待实际追加结果的刷新请求。
  auto persisted_contexts = swap_on_sync_point_persisted();
  // 同一代可以有多个刷新等待者，全部接收同一个结果。
  for (auto &ctx : persisted_contexts) {
    // 保留负返回码，不用顺序通知的成功值覆盖。
    ctx->complete(result);
  }
}

// 为每个写操作单独建锁，允许不同段独立领取回调。
GenericWriteLogOperation::GenericWriteLogOperation(std::shared_ptr<SyncPoint> sync_point,
                                                   utime_t dispatch_time,
                                                   PerfCounters *perfcounter,
                                                   CephContext *cct)
  : GenericLogOperation(dispatch_time, perfcounter),
  m_lock(ceph::make_mutex(pwl::unique_lock_name(
    "librbd::cache::pwl::GenericWriteLogOperation::m_lock", this))),
  m_cct(cct),
  sync_point(sync_point) {
}

GenericWriteLogOperation::~GenericWriteLogOperation() { }

std::ostream &GenericWriteLogOperation::format(std::ostream &os) const {
  GenericLogOperation::format(os);
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const GenericWriteLogOperation &op) {
  return op.format(os);
}

/* Called when the write log operation is appending and its log position is guaranteed */
// 从常规追加通知或完成补发中选出唯一的顺序回调执行者。
void GenericWriteLogOperation::appending() {
  Context *on_append = nullptr;
  ldout(m_cct, 20) << __func__ << " " << this << dendl;
  {
    // 让读取和清空指针不可分割，避免两个线程都取得同一回调。
    std::lock_guard locker(m_lock);
    on_append = on_write_append;
    // 在解锁前标记为已领取，后到的通知将读到空指针。
    on_write_append = nullptr;
  }
  // 未登记或已被另一条路径取走时不重复调用。
  if (on_append) {
    ldout(m_cct, 20) << __func__ << " " << this << " on_append=" << on_append << dendl;
    // 锁外通知顺序已确定，最后一段可能由此触发整组汇合。
    on_append->complete(0);
  }
}

/* Called when the write log operation is completed */
// 无论是否已收到追加事件，都要尝试交付本段最终结果。
void GenericWriteLogOperation::complete(int result) {
  // 先尝试兑现顺序依赖，另一线程可能已经取走并正在执行。
  appending();
  Context *on_persist = nullptr;
  ldout(m_cct, 20) << __func__ << " " << this << dendl;
  {
    // 在操作锁内独占领取完成回调，不在锁内执行请求收尾。
    std::lock_guard locker(m_lock);
    on_persist = on_write_persist;
    // 清空后即便再次进入也不能重复完成子任务。
    on_write_persist = nullptr;
  }
  // 按刷新持久化的丢弃可在追加通知中结束，此处没有独立回调。
  if (on_persist) {
    ldout(m_cct, 20) << __func__ << " " << this << " on_persist=" << on_persist
                     << dendl;
    // 把真实结果交给操作组或直接等待本段的请求。
    on_persist->complete(result);
  }
}

// 为一个写分段建立两个独立的完成条件，并累计本代工作量。
WriteLogOperation::WriteLogOperation(
    WriteLogOperationSet &set, uint64_t image_offset_bytes,
    uint64_t write_bytes, CephContext *cct,
    std::shared_ptr<WriteLogEntry> write_log_entry)
  : GenericWriteLogOperation(set.sync_point, set.dispatch_time,
                             set.perfcounter, cct),
    log_entry(write_log_entry) {
  // 本段入队确定顺序后，解除整组追加汇合的一项等待。
  on_write_append = set.extent_ops_appending->new_sub();
  // 单独保留持久化子回调，使请求能汇总每段结果。
  on_write_persist = set.extent_ops_persist->new_sub();
  // 同步点按段统计写数，多段请求会多次增加。
  log_entry->sync_point_entry->writes++;
  // 按镜像覆盖长度累计，重复写也使用展开长度。
  log_entry->sync_point_entry->bytes += write_bytes;
}

// 重复写复用普通写的回调登记，模式长度来自已构造的条目。
WriteLogOperation::WriteLogOperation(WriteLogOperationSet &set,
                                     uint64_t image_offset_bytes,
                                     uint64_t write_bytes,
                                     uint32_t data_len,
                                     CephContext *cct,
                                     std::shared_ptr<WriteLogEntry> writesame_log_entry)
  : WriteLogOperation(set, image_offset_bytes, write_bytes, cct,
                      writesame_log_entry) {
  // 标记操作类型，无需再次增加同步点计数。
  is_writesame = true;
}

WriteLogOperation::~WriteLogOperation() { }

// 将请求缓冲中的一段同时提供给日志操作和缓存读路径。
void WriteLogOperation::init(bool has_data,
                             uint64_t current_sync_gen,
                             uint64_t last_op_sequence_num,
                             bufferlist &write_req_bl, uint64_t buffer_offset,
                             bool persist_on_flush) {
  // 用请求已经选定的代号及策略初始化排序信息。
  log_entry->init(has_data, current_sync_gen, last_op_sequence_num,
                  persist_on_flush);
  // 按实际载荷计数，重复写只计一次模式。
  m_perfcounter->inc(l_librbd_pwl_log_op_bytes, log_entry->write_bytes());
  // 缓冲偏移相对请求输入链，镜像偏移可能与之完全不同。
  bl.substr_of(write_req_bl, buffer_offset, log_entry->write_bytes());
  // 让条目保留同一段数据，映射发布后读者即可取用。
  log_entry->init_cache_bl(write_req_bl, buffer_offset,
                           log_entry->write_bytes());
}

std::ostream &WriteLogOperation::format(std::ostream &os) const {
  std::string op_name = is_writesame ? "(Write Same) " : "(Write) ";
  os << op_name;
  GenericWriteLogOperation::format(os);
  if (log_entry) {
    os << ", log_entry=[" << *log_entry << "]";
  } else {
    os << ", log_entry=nullptr";
  }
  os << ", bl=[" << bl << "]";
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const WriteLogOperation &op) {
  return op.format(os);
}


// 先推进请求汇合，再利用操作仍持有的条目记录时延。
void WriteLogOperation::complete(int result) {
  // 最后一个子任务可能结束请求，此后只访问操作自身的数据。
  GenericWriteLogOperation::complete(result);
  m_perfcounter->tinc(l_librbd_pwl_log_op_dis_to_buf_t,
                      buf_persist_start_time - dispatch_time);
  utime_t buf_persist_lat = buf_persist_comp_time - buf_persist_start_time;
  m_perfcounter->tinc(l_librbd_pwl_log_op_buf_to_bufc_t, buf_persist_lat);
  m_perfcounter->hinc(l_librbd_pwl_log_op_buf_to_bufc_t_hist,
                      buf_persist_lat.to_nsec(),
                      log_entry->ram_entry.write_bytes);
  m_perfcounter->tinc(l_librbd_pwl_log_op_buf_to_app_t,
                      log_append_start_time - buf_persist_start_time);
}

// 把各段顺序汇合接到同步点，并将它作为请求最终完成的额外条件。
WriteLogOperationSet::WriteLogOperationSet(utime_t dispatched, PerfCounters *perfcounter, std::shared_ptr<SyncPoint> sync_point,
                                           bool persist_on_flush, CephContext *cct, Context *on_finish)
  : m_cct(cct), m_on_finish(on_finish),
    persist_on_flush(persist_on_flush),
    dispatch_time(dispatched),
    perfcounter(perfcounter),
    sync_point(sync_point) {
  // 本代只为整笔请求登记一个顺序子任务。
  on_ops_appending = sync_point->prior_persisted_gather_new_sub();
  // 默认由请求自身接收最终结果，不另设持久化订阅者。
  on_ops_persist = nullptr;
  // 所有段完成且追加汇合已返回，才允许通知请求。
  extent_ops_persist =
    new C_Gather(m_cct,
                 new LambdaContext( [this](int r) {
                     ldout(this->m_cct,20) << __func__ << " " << this << " m_extent_ops_persist completed" << dendl;
                     // 如另有订阅者，须在请求收尾可能销毁操作组之前通知。
                     if (on_ops_persist) {
                       on_ops_persist->complete(r);
                     }
                     // 把汇合结果交还请求，此后不能再访问操作组。
                     m_on_finish->complete(r);
                   }));
  // 额外登记一个子任务，防止各段完成先于顺序回调返回而销毁本组。
  auto appending_persist_sub = extent_ops_persist->new_sub();
  // 全部段的日志位置确定后才执行这一组通知。
  extent_ops_appending =
    new C_Gather(m_cct,
                 new LambdaContext( [this, appending_persist_sub](int r) {
                     ldout(this->m_cct, 20) << __func__ << " " << this << " m_extent_ops_appending completed" << dendl;
                     // 先让同步点知道整笔写的顺序已确定。
                     on_ops_appending->complete(r);
                     // 最后解除请求的额外等待，此时可能立即完成整笔写。
                     appending_persist_sub->complete(r);
                   }));
}

WriteLogOperationSet::~WriteLogOperationSet() { }

std::ostream &operator<<(std::ostream &os,
                         const WriteLogOperationSet &s) {
  os << "extent_ops_appending=" << s.extent_ops_appending
     << ", extent_ops_persist=" << s.extent_ops_persist;
  return os;
}

// 创建丢弃条目并登记本代工作量，具体回调稍后由后端绑定。
DiscardLogOperation::DiscardLogOperation(std::shared_ptr<SyncPoint> sync_point,
                                         uint64_t image_offset_bytes,
                                         uint64_t write_bytes,
                                         uint32_t discard_granularity_bytes,
                                         utime_t dispatch_time,
                                         PerfCounters *perfcounter,
                                         CephContext *cct)
  : GenericWriteLogOperation(sync_point, dispatch_time, perfcounter, cct),
    // 同时保留原镜像范围和回写时需要的丢弃粒度。
    log_entry(std::make_shared<DiscardLogEntry>(sync_point->log_entry,
                                                image_offset_bytes,
                                                write_bytes,
                                                discard_granularity_bytes)) {
  // 尚未选择持久化策略，暂不绑定独立完成回调。
  on_write_persist = nullptr;
  // 无载荷的丢弃同样占用本代的一次写操作。
  log_entry->sync_point_entry->writes++;
  // 按需要清理的逻辑字节累计同步点负载。
  log_entry->sync_point_entry->bytes += write_bytes;
}

DiscardLogOperation::~DiscardLogOperation() { }

std::ostream &DiscardLogOperation::format(std::ostream &os) const {
  os << "(Discard) ";
  GenericWriteLogOperation::format(os);
  if (log_entry) {
    os << ", log_entry=[" << *log_entry << "]";
  } else {
    os << ", log_entry=nullptr";
  }
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const DiscardLogOperation &op) {
  return op.format(os);
}

} // namespace pwl
} // namespace cache
} // namespace librbd
