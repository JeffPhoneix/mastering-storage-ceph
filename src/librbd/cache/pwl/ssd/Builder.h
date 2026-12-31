// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_SSD_BUILDER_H
#define CEPH_LIBRBD_CACHE_PWL_SSD_BUILDER_H

#include <iostream>
#include "LogEntry.h"
#include "ReadRequest.h"
#include "Request.h"
#include "LogOperation.h"

#include "librbd/cache/ImageWriteback.h"
#include "librbd/cache/pwl/Builder.h"

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// 通用日志通过这个工厂选择 SSD 请求和条目，共用分段、同步点和回调汇总逻辑。
template <typename T>
class Builder : public pwl::Builder<T> {
public:
  // 仅凭镜像字节范围构造普通写条目，不关联同步点。
  std::shared_ptr<pwl::WriteLogEntry> create_write_log_entry(
      uint64_t image_offset_bytes, uint64_t write_bytes) override {
    return std::make_shared<WriteLogEntry>(image_offset_bytes, write_bytes);
  }
  // 新写传入所属同步点，恢复扫描也可传空指针，稍后再按代次关联。
  std::shared_ptr<pwl::WriteLogEntry> create_write_log_entry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes) override {
    return std::make_shared<WriteLogEntry>(
        sync_point_entry, image_offset_bytes, write_bytes);
  }
  // 重复写单独保存模式长度，镜像覆盖长度仍由 write_bytes 指定。
  std::shared_ptr<pwl::WriteLogEntry> create_writesame_log_entry(
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length) override {
    return std::make_shared<WriteSameLogEntry>(
        image_offset_bytes, write_bytes, data_length);
  }
  // 让重复写与同代普通写共享同步点，并保留专用的回写方式。
  std::shared_ptr<pwl::WriteLogEntry> create_writesame_log_entry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length) override {
    return std::make_shared<WriteSameLogEntry>(
        sync_point_entry, image_offset_bytes, write_bytes, data_length);
  }
  // 普通写请求接管区间和数据，沿用日志锁、到达时间及调用方的完成通知。
  pwl::C_WriteRequest<T> *create_write_request(
      T &pwl, utime_t arrived, io::Extents &&image_extents,
      bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req) override {
    return new C_WriteRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(bl),
        fadvise_flags, lock, perfcounter, user_req);
  }
  // 将单个目标范围和模式交给重复写请求，按模式大小预留数据空间。
  pwl::C_WriteSameRequest<T> *create_writesame_request(
      T &pwl, utime_t arrived, io::Extents &&image_extents,
      bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req) override {
    return new C_WriteSameRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(bl),
        fadvise_flags, lock, perfcounter, user_req);
  }
  // 比较写沿用普通写接口，基类在取得范围保护后才读取旧值。
  pwl::C_WriteRequest<T> *create_comp_and_write_request(
      T &pwl, utime_t arrived, io::Extents &&image_extents,
      bufferlist&& cmp_bl, bufferlist&& bl, uint64_t *mismatch_offset,
      const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req) override {
    // 分别移交期望值和新数据，比较失败时通过指针返回首个不匹配的字节下标。
    return new C_CompAndWriteRequest<T>(
        pwl, arrived, std::move(image_extents), std::move(cmp_bl),
        std::move(bl), mismatch_offset, fadvise_flags,
        lock, perfcounter, user_req);
  }
  // 每个普通写分段生成一个操作，借操作集汇总同一请求的追加和持久化通知。
  std::shared_ptr<pwl::WriteLogOperation> create_write_log_operation(
      WriteLogOperationSet &set, uint64_t image_offset_bytes,
      uint64_t write_bytes, CephContext *cct,
      std::shared_ptr<pwl::WriteLogEntry> write_log_entry) {
    return std::make_shared<WriteLogOperation>(
        set, image_offset_bytes, write_bytes, cct, write_log_entry);
  }
  // 重复写操作另传实际模式字节数，避免从请求缓冲区截取整个目标长度。
  std::shared_ptr<pwl::WriteLogOperation> create_write_log_operation(
      WriteLogOperationSet &set, uint64_t image_offset_bytes,
      uint64_t write_bytes, uint32_t data_len, CephContext *cct,
      std::shared_ptr<pwl::WriteLogEntry> writesame_log_entry) {
    return std::make_shared<WriteLogOperation>(
        set, image_offset_bytes, write_bytes, data_len, cct,
        writesame_log_entry);
  }
  // 丢弃没有用户数据，保留镜像范围和丢弃粒度供下层回写使用。
  std::shared_ptr<pwl::DiscardLogOperation> create_discard_log_operation(
      std::shared_ptr<SyncPoint> sync_point, uint64_t image_offset_bytes,
      uint64_t write_bytes, uint32_t discard_granularity_bytes,
      utime_t dispatch_time, PerfCounters *perfcounter, CephContext *cct) {
    return std::make_shared<DiscardLogOperation>(
        sync_point, image_offset_bytes, write_bytes, discard_granularity_bytes,
        dispatch_time, perfcounter, cct);
  }
  // 输出缓冲区由调用方提供，所有命中段和缺失段由同一个读上下文拼装。
  C_ReadRequest *create_read_request(CephContext *cct, utime_t arrived,
      PerfCounters *perfcounter, ceph::bufferlist *bl, Context *on_finish) {
    return new C_ReadRequest(cct, arrived, perfcounter, bl, on_finish);
  }
};


} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_SSD_BUILDER_H
