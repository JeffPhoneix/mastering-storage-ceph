// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_BUILDER_H
#define CEPH_LIBRBD_CACHE_PWL_BUILDER_H

namespace librbd {
namespace cache {
namespace pwl {

// 把通用写日志流程与具体后端的条目、请求和操作类型分开。
template <typename T>
class Builder {
public:
  // 允许后端通过工厂基类指针释放具体实现。
  virtual ~Builder() {}
  // 按镜像字节偏移和覆盖长度创建尚未关联同步点的写条目。
  virtual std::shared_ptr<WriteLogEntry> create_write_log_entry(
      uint64_t image_offset_bytes, uint64_t write_bytes) = 0;
  // 新写传所属同步点，恢复扫描可先传空指针再按代号关联。
  virtual std::shared_ptr<WriteLogEntry> create_write_log_entry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes) = 0;
  // 分开指定重复写的逻辑覆盖长度和单份模式的字节数。
  virtual std::shared_ptr<WriteLogEntry> create_writesame_log_entry(
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length) = 0;
  // 将重复写关联到指定同步代，重放时允许暂缺同步点。
  virtual std::shared_ptr<WriteLogEntry> create_writesame_log_entry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length) = 0;
  // 接管区间和数据缓冲，保留到达时间、访问提示及调用方通知。
  virtual C_WriteRequest<T> *create_write_request(
      T &pwl, utime_t arrived, io::Extents &&image_extents,
      bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req) = 0;
  // 将模式缓冲绑定到完整目标区间，供范围保护和空间核算分别使用。
  virtual C_WriteSameRequest<T> *create_writesame_request(
      T &pwl, utime_t arrived, io::Extents &&image_extents,
      bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req) = 0;
  // 同时保存比较值与新值，比较失败时通过指针返回首个不同字节的位置。
  virtual C_WriteRequest<T> *create_comp_and_write_request(
      T &pwl, utime_t arrived, io::Extents &&image_extents,
      bufferlist&& cmp_bl, bufferlist&& bl, uint64_t *mismatch_offset,
      const int fadvise_flags, ceph::mutex &lock,
      PerfCounters *perfcounter, Context *user_req) = 0;
  // 为操作集合中的一个镜像区间绑定写条目，共享该集合的完成依赖。
  virtual std::shared_ptr<WriteLogOperation> create_write_log_operation(
      WriteLogOperationSet &set, uint64_t image_offset_bytes,
      uint64_t write_bytes, CephContext *cct,
      std::shared_ptr<WriteLogEntry> write_log_entry) = 0;
  // 重复写操作额外接收模式字节数，用于区分实际数据和覆盖范围。
  virtual std::shared_ptr<WriteLogOperation> create_write_log_operation(
      WriteLogOperationSet &set, uint64_t image_offset_bytes,
      uint64_t write_bytes, uint32_t data_len, CephContext *cct,
      std::shared_ptr<WriteLogEntry> writesame_log_entry) = 0;
  // 将丢弃范围、字节粒度及派发时刻绑定到当前同步点。
  virtual std::shared_ptr<pwl::DiscardLogOperation> create_discard_log_operation(
      std::shared_ptr<SyncPoint> sync_point, uint64_t image_offset_bytes,
      uint64_t write_bytes, uint32_t discard_granularity_bytes,
      utime_t dispatch_time, PerfCounters *perfcounter, CephContext *cct) = 0;
  // 创建汇总读请求，按原区间顺序填入调用方缓冲再通知完成。
  virtual C_ReadRequest *create_read_request(CephContext *cct, utime_t arrived,
      PerfCounters *perfcounter, ceph::bufferlist *bl, Context *on_finish) = 0;

};

} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_BUILDER_H
