// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_SSD_LOG_OPERATION_H
#define CEPH_LIBRBD_CACHE_PWL_SSD_LOG_OPERATION_H

#include "librbd/cache/pwl/LogOperation.h"


namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// SSD 丢弃操作根据持久化策略安排两阶段通知。
class DiscardLogOperation : public pwl::DiscardLogOperation {
public:
  // 基类保存所属同步点、镜像字节范围、丢弃粒度和派发时间。
  DiscardLogOperation(
      std::shared_ptr<SyncPoint> sync_point, uint64_t image_offset_bytes,
      uint64_t write_bytes, uint32_t discard_granularity_bytes,
      utime_t dispatch_time, PerfCounters *perfcounter, CephContext *cct)
    : pwl::DiscardLogOperation(sync_point, image_offset_bytes, write_bytes,
                               discard_granularity_bytes, dispatch_time,
                               perfcounter, cct) {}
  // 初始化代次和顺序信息，并接管持久化与追加两个完成上下文。
  void init_op(
      uint64_t current_sync_gen, bool persist_on_flush,
      uint64_t last_op_sequence_num, Context *write_persist,
      Context *write_append) override;
};

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_SSD_LOG_OPERATION_H
