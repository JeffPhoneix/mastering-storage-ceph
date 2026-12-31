// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SyncPoint.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::SyncPoint: " << this << " " \
                           <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

// 同时建立代边界和前后两级汇合对象，稍后再安装收尾回调。
SyncPoint::SyncPoint(uint64_t sync_gen_num, CephContext *cct)
  : log_entry(std::make_shared<SyncPointLogEntry>(sync_gen_num)), m_cct(cct) {
  // 第一级接收每组写的追加通知及必要的前代依赖。
  m_prior_log_entries_persisted = new C_Gather(cct, nullptr);
  // 第二级负责在封闭本代后启动同步点操作。
  m_sync_point_persist = new C_Gather(cct, nullptr);
  // 预留两类等待队列的容量，实际长度仍可增长。
  on_sync_point_appending.reserve(MAX_WRITES_PER_SYNC_POINT + 2);
  on_sync_point_persisted.reserve(MAX_WRITES_PER_SYNC_POINT + 2);
  ldout(m_cct, 20) << "sync point " << sync_gen_num << dendl;
}

// 销毁时检查是否遗留未通知的回调或前代引用。
SyncPoint::~SyncPoint() {
  ceph_assert(on_sync_point_appending.empty());
  ceph_assert(on_sync_point_persisted.empty());
  // 前代完成路径应已断开反向链接。
  ceph_assert(!earlier_sync_point);
}

std::ostream &operator<<(std::ostream &os,
                         const SyncPoint &p) {
  os << "log_entry=[" << *p.log_entry
     << "], earlier_sync_point=" << p.earlier_sync_point
     << ", later_sync_point=" << p.later_sync_point
     << ", m_final_op_sequence_num=" << p.m_final_op_sequence_num
     << ", m_prior_log_entries_persisted=" << p.m_prior_log_entries_persisted
     << ", m_prior_log_entries_persisted_complete=" << p.m_prior_log_entries_persisted_complete
     << ", m_append_scheduled=" << p.m_append_scheduled
     << ", appending=" << p.appending
     << ", on_sync_point_appending=" << p.on_sync_point_appending.size()
     << ", on_sync_point_persisted=" << p.on_sync_point_persisted.size();
  return os;
}

// 为本代安排追加前，验证链上所有更早的代都已经安排。
void SyncPoint::persist_gather_set_finisher(Context *ctx) {
  // 先登记调度状态，与后续实际入队的状态分开。
  m_append_scheduled = true;
  /* All prior sync points that are still in this list must already be scheduled for append */
  // 从直接前代向更早的未解除依赖逐一回溯。
  std::shared_ptr<SyncPoint> previous = earlier_sync_point;
  while (previous) {
    // 若有一代尚未安排，本代就越过了必须先建立的边界。
    ceph_assert(previous->m_append_scheduled);
    previous = previous->earlier_sync_point;
  }

  // 安装刷新调度回调，由调用者稍后在锁外激活。
  m_sync_point_persist->set_finisher(ctx);
}

// 依赖若已全部满足，激活即可同步触发后续调度。
void SyncPoint::persist_gather_activate() {
  m_sync_point_persist->activate();
}

// 返回一个必须由前置完成路径通知的子回调。
Context* SyncPoint::persist_gather_new_sub() {
  return m_sync_point_persist->new_sub();
}

// 本代不再接收新写后，允许最后一个顺序通知结束第一级汇合。
void SyncPoint::prior_persisted_gather_activate() {
  m_prior_log_entries_persisted->activate();
}

// 把一项尚未确定追加顺序的工作计入本代依赖。
Context* SyncPoint::prior_persisted_gather_new_sub() {
  return m_prior_log_entries_persisted->new_sub();
}

// 用第一级的最终回调完成第二级的一个子任务。
void SyncPoint::prior_persisted_gather_set_finisher() {
  // 激活之前先登记依赖，避免第二级提前结束。
  Context *sync_point_persist_ready = persist_gather_new_sub();
  // 回调捕获共享引用，在异步等待期间保留本代对象。
  std::shared_ptr<SyncPoint> sp = shared_from_this();
  // 等全部前置通知到齐再转交结果。
  m_prior_log_entries_persisted->
    set_finisher(new LambdaContext([this, sp, sync_point_persist_ready](int r) {
      ldout(m_cct, 20) << "Prior log entries persisted for sync point =["
                       << sp << "]" << dendl;
      // 先记下结果及完成状态，下一步可能立即触发刷新调度。
      sp->m_prior_log_entries_persisted_result = r;
      sp->m_prior_log_entries_persisted_complete = true;
      // 将原返回码传入第二级，不在此处宣告同步点已持久化。
      sync_point_persist_ready->complete(r);
    }));
}

// 保存等待同步点完成的请求，交由日志操作批量通知。
void SyncPoint::add_in_on_persisted_ctxs(Context* ctx) {
  on_sync_point_persisted.push_back(ctx);
}

// 暂存只需确定日志顺序就可继续的工作。
void SyncPoint::add_in_on_appending_ctxs(Context* ctx) {
  on_sync_point_appending.push_back(ctx);
}

// 新代接续旧代时分别建立回写进度和追加顺序的依赖。
void SyncPoint::setup_earlier_sync_point(std::shared_ptr<SyncPoint> sync_point,
                                         uint64_t last_op_sequence_num) {
    // 保存前代，供后续逐写请求判断能否直接调度。
    earlier_sync_point = sync_point;
    // 在前代清理进度传来前，本代不能推进全局已回写代号。
    log_entry->prior_sync_point_flushed = false;
    // 条目链用于传播回写完成，寿命可长于同步点操作。
    earlier_sync_point->log_entry->next_sync_point_entry = log_entry;
    // 操作链让前代完成时能找到并解除本代的等待关系。
    earlier_sync_point->later_sync_point = shared_from_this();
    // 末尾序号归属于被封闭的旧代。
    earlier_sync_point->m_final_op_sequence_num = last_op_sequence_num;
    // 前代已开始追加就无需再等待其首次顺序通知。
    if (!earlier_sync_point->appending) {
      /* Append of new sync point deferred until old sync point is appending */
      // 用新代的子回调订阅前代追加事件，避免新边界先入日志。
      earlier_sync_point->add_in_on_appending_ctxs(prior_persisted_gather_new_sub());
    }
}

} // namespace pwl
} // namespace cache
} // namespace librbd
