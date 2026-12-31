// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_SYNC_POINT_H
#define CEPH_LIBRBD_CACHE_RWL_SYNC_POINT_H 

#include "librbd/ImageCtx.h"
#include "librbd/cache/pwl/LogEntry.h"
#include "librbd/cache/pwl/Types.h"

namespace librbd {
namespace cache {
namespace pwl {

// 每代用一个同步点串起追加顺序、刷新等待者和独立的回写进度。
class SyncPoint: public std::enable_shared_from_this<SyncPoint> {
public:
  // 写条目共享此代的计数与边界记录，操作完成后仍可继续回写。
  std::shared_ptr<SyncPointLogEntry> log_entry;
  /* Use lock for earlier/later links */
  // 指向尚未解除依赖的前代，持缓存锁检查和变更。
  std::shared_ptr<SyncPoint> earlier_sync_point; /* NULL if earlier has completed */
  // 前代操作完成时经此链接清掉后代的反向引用。
  std::shared_ptr<SyncPoint> later_sync_point;
  // 为真表示追加位置已确定，仍可能有等待持久化的刷新。
  bool appending = false;
  /* Signal these when this sync point is appending to the log, and its order
   * of appearance is guaranteed. One of these is is a sub-operation of the
   * next sync point's m_prior_log_entries_persisted Gather. */
  // 接收等待顺序确定的后代子任务和延迟追加的写请求。
  std::vector<Context*> on_sync_point_appending;
  /* Signal these when this sync point is appended and persisted. User
   * aio_flush() calls are added to this. */
  // 同步点完成时按实际结果通知这些等待者。
  std::vector<Context*> on_sync_point_persisted;

  // 创建指定代的日志边界和两级汇合回调。
  SyncPoint(uint64_t sync_gen_num, CephContext *cct);
  // 销毁前必须已取走等待者并解除前代依赖。
  ~SyncPoint();
  SyncPoint(const SyncPoint&) = delete;
  SyncPoint &operator=(const SyncPoint&) = delete;
  // 允许第二级汇合在依赖满足后启动同步点追加。
  void persist_gather_activate();
  // 为第二级登记依赖，由前置汇合的完成回调兑现。
  Context* persist_gather_new_sub();
  // 封闭本代时指定负责调度刷新请求的回调。
  void persist_gather_set_finisher(Context *ctx);
  // 不再接收本代新写后才激活前置汇合。
  void prior_persisted_gather_activate();
  // 为本代写请求或尚未开始追加的前代登记顺序依赖。
  Context* prior_persisted_gather_new_sub();
  // 把前置结果接到第二级汇合，并保留本对象直到回调执行。
  void prior_persisted_gather_set_finisher();
  // 登记必须等同步点写入完成的上下文。
  void add_in_on_persisted_ctxs(Context* cxt);
  // 登记只需等待同步点追加位置确定的上下文。
  void add_in_on_appending_ctxs(Context* cxt);
  // 换代时在缓存锁内连接前后代并记录前代末尾序号。
  void setup_earlier_sync_point(std::shared_ptr<SyncPoint> sync_point,
                                uint64_t last_op_sequence_num);
private:
  // 借用缓存上下文创建两组汇合对象。
  CephContext *m_cct;
  // 已为追加安装最终回调，实际操作可能还未入队。
  bool m_append_scheduled = false;
  // 换代时截取的本代末尾操作序号。
  uint64_t m_final_op_sequence_num = 0;
  /* A sync point can't appear in the log until all the writes bearing
   * it and all the prior sync points have been appended and
   * persisted.
   *
   * Writes bearing this sync gen number and the prior sync point will be
   * sub-ops of this Gather. This sync point will not be appended until all
   * these complete to the point where their persist order is guaranteed. */
  // 汇总本代写的顺序通知和必要的前代追加通知。
  C_Gather *m_prior_log_entries_persisted;
  /* The finisher for this will append the sync point to the log.  The finisher
   * for m_prior_log_entries_persisted will be a sub-op of this. */
  // 前置汇合完成且自身已激活后，才能调度边界记录。
  C_Gather *m_sync_point_persist;
  // 保存第一级返回码，零也可能是尚未完成的初值。
  int m_prior_log_entries_persisted_result = 0;
  // 单独记录前置回调是否已执行，区分未返回与成功。
  int m_prior_log_entries_persisted_complete = false;
  friend std::ostream &operator<<(std::ostream &os,
                                  const SyncPoint &p);
};

} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_RWL_SYNC_POINT_H
