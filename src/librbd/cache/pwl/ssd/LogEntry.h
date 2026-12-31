// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// // vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_SSD_LOG_ENTRY_H
#define CEPH_LIBRBD_CACHE_PWL_SSD_LOG_ENTRY_H

#include "librbd/cache/pwl/LogEntry.h"

namespace librbd {
namespace cache {
class ImageWritebackInterface;
namespace pwl {
namespace ssd {

// 条目在追加前提供内存数据，释放缓存后仍能按盘上位置读取。
class WriteLogEntry : public pwl::WriteLogEntry {
public:
  // 新写在创建时关联同步点，镜像偏移和覆盖长度都以字节计。
  WriteLogEntry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes)
    : pwl::WriteLogEntry(sync_point_entry, image_offset_bytes, write_bytes) {}
  // 此重载只指定普通写范围，未提供同步点。
  WriteLogEntry(
      uint64_t image_offset_bytes, uint64_t write_bytes)
    : pwl::WriteLogEntry(image_offset_bytes, write_bytes) {}
  // 重复写通过基类记录模式长度和类型，供取数时区分两种长度。
  WriteLogEntry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length)
    : pwl::WriteLogEntry(sync_point_entry, image_offset_bytes,
                         write_bytes, data_length) {}
  // 无同步点时仍需同时保存覆盖字节数和模式字节数。
  WriteLogEntry(
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length)
    : pwl::WriteLogEntry(image_offset_bytes, write_bytes, data_length) {}
  // 析构随成员释放缓冲引用，日志空间由回收流程另行归还。
  ~WriteLogEntry() {}
  // 读者计数和缓存锁属于同一条目，禁止复制或赋值。
  WriteLogEntry(const WriteLogEntry&) = delete;
  WriteLogEntry &operator=(const WriteLogEntry&) = delete;
  // 将已去掉对齐填充的数据交给镜像写接口，由下层触发完成回调。
  void writeback_bl(librbd::cache::ImageWritebackInterface &image_writeback,
                 Context *ctx, ceph::bufferlist &&bl) override;
  // 从整笔请求的数据中截取当前条目的字节区间。
  void init_cache_bl(bufferlist &src_bl, uint64_t off, uint64_t len) override;
  // 返回内部列表引用，调用者须保证取用期间缓存尚未清除。
  buffer::list &get_cache_bl() override;
  // 并发读通过受锁保护的副本保留数据引用。
  void copy_cache_bl(bufferlist *out) override;
  // 追加完成后撤销条目持有的内存引用。
  void remove_cache_bl() override;
  // 返回数据占用的整块字节数，不含共享控制块。
  unsigned int get_aligned_data_size() const override;
  // 安排设备读之前占住该条目的盘上空间。
  void inc_bl_refs() { bl_refs++; };
  // 设备数据取出后与读前登记配对。
  void dec_bl_refs() { bl_refs--; };
  // 基类判定可回收时还要求写入完成、已刷回且此计数为零。
  unsigned int reader_count() const override {
    return bl_refs;
  }
};

// 重复写只缓存一份模式，由下层按目标长度重复写入。
class WriteSameLogEntry : public WriteLogEntry {
public:
  // 带同步点的构造路径同时传递目标范围和模式长度。
  WriteSameLogEntry(
      std::shared_ptr<SyncPointLogEntry> sync_point_entry,
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length)
    : WriteLogEntry(sync_point_entry, image_offset_bytes,
                        write_bytes, data_length) {}
  // 独立构造时同样使用重复写的基类初始化路径。
  WriteSameLogEntry(
      uint64_t image_offset_bytes, uint64_t write_bytes,
      uint32_t data_length)
    : WriteLogEntry(image_offset_bytes, write_bytes, data_length) {}
  // 模式缓冲的生命周期由继承的条目管理。
  ~WriteSameLogEntry() {}
  // 保持同一个模式条目的回收状态唯一。
  WriteSameLogEntry(const WriteSameLogEntry&) = delete;
  WriteSameLogEntry &operator=(const WriteSameLogEntry&) = delete;
  // 回写时提交模式和完整覆盖范围，避免在本层展开数据。
  void writeback_bl(librbd::cache::ImageWritebackInterface &image_writeback,
                 Context *ctx, ceph::bufferlist &&bl) override;
};

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_SSD_LOG_ENTRY_H
