// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_FLUSH_TRACKER_H
#define CEPH_LIBRBD_IO_FLUSH_TRACKER_H

#include "include/int_types.h"
#include "common/ceph_mutex.h"
#include <atomic>
#include <list>
#include <map>
#include <set>
#include <unordered_map>

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {

struct AioCompletion;

// 按本层实际登记顺序跟踪写入，让刷新只等登记时已有的操作。
template <typename ImageCtxT>
class FlushTracker {
public:
  // 绑定所属镜像并为本层建立独立的跟踪状态。
  FlushTracker(ImageCtxT* image_ctx);
  // 释放前须交付所有挂起的刷新回调。
  ~FlushTracker();

  // 层关闭时放行剩余等待者，不检查对象持久化结果。
  void shut_down();

  // 用镜像请求编号登记，返回本层用于比较先后的序号。
  uint64_t start_io(uint64_t tid);
  // 撤销该请求并放行已越过的刷新边界。
  void finish_io(uint64_t tid);

  // 等待当前在途集合，空集合允许同步完成。
  void flush(Context* on_finish);

private:
  // 同一边界的多个等待者按加入顺序保存。
  typedef std::list<Context*> Contexts;
  // 以刷新需覆盖的最大序号为键，便于从最早边界开始放行。
  typedef std::map<uint64_t, Contexts> FlushContexts;
  // 有序集合的两端分别给出最早和最晚的在途序号。
  typedef std::set<uint64_t> Tids;
  // 从完成回调携带的请求编号反查本层序号。
  typedef std::unordered_map<uint64_t, uint64_t> TidToFlushTid;

  // 所属镜像提供运行上下文。
  ImageCtxT* m_image_ctx;

  // 从零预增的计数器为三十二位，存入映射后才扩为六十四位。
  std::atomic<uint32_t> m_next_flush_tid{0};

  // 写锁覆盖编号映射、在途集合与等待队列的联合变更。
  mutable ceph::shared_mutex m_lock;
  // 同一在途请求重复登记时沿用首次分配的序号。
  TidToFlushTid m_tid_to_flush_tid;

  // 仅保留尚未收到结束通知的本层序号。
  Tids m_in_flight_flush_tids;
  // 每个键对应等待所有不晚于该键的操作退出的回调。
  FlushContexts m_flush_contexts;

};

} // namespace io
} // namespace librbd

extern template class librbd::io::FlushTracker<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_FLUSH_TRACKER_H
