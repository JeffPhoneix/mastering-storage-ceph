// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/ImageWriteback.h"
#include "librbd/cache/pwl/ssd/LogEntry.h"

#include "include/intarith.h" // for round_up_to()

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::ssd::WriteLogEntry: " \
                           << this << " " <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// 操作初始化时按请求内偏移建立缓存，尚未把条目交给读路径。
void WriteLogEntry::init_cache_bl(
    bufferlist &src_bl, uint64_t off, uint64_t len) {
  // 先撤销旧引用，再引用源列表中从 off 开始的 len 个字节。
  cache_bl.clear();
  cache_bl.substr_of(src_bl, off, len);
}

// 追加线程在释放内存之前直接取列表，函数自身不加锁。
buffer::list& WriteLogEntry::get_cache_bl() {
  return cache_bl;
}

// 读命中时复制列表，使后续裁剪独立于条目缓存的清空。
void  WriteLogEntry::copy_cache_bl(bufferlist *out) {
  // 与 remove_cache_bl 互斥，读者要么取得完整引用，要么看到空列表转读设备。
  std::lock_guard locker(m_entry_bl_lock);
  *out = cache_bl;
}

// 根更新完成后，通用完成路径可释放写条目的内存数据。
void WriteLogEntry::remove_cache_bl() {
    // 只清空本条目的列表，已经复制出去的缓冲引用仍然有效。
    std::lock_guard locker(m_entry_bl_lock);
    cache_bl.clear();
}

// 追加和回收必须按相同的 SSD 分配粒度计算数据占用。
unsigned int WriteLogEntry::get_aligned_data_size() const {
  // 有内存副本时按实际数据长度向上取整。
  if (cache_bl.length()) {
    return round_up_to(cache_bl.length(), MIN_WRITE_ALLOC_SSD_SIZE);
  }
  // 释放后改查元数据，重复写的 write_bytes() 返回模式长度。
  return round_up_to(write_bytes(), MIN_WRITE_ALLOC_SSD_SIZE);
}

// 普通写使用镜像字节偏移，盘上的数据位置只用于前一步取数。
void WriteLogEntry::writeback_bl(
    librbd::cache::ImageWritebackInterface &image_writeback,
    Context *ctx, ceph::bufferlist&& bl) {
    // 移交单段数据且访问提示置零，后续刷回由 ctx 衔接。
    image_writeback.aio_write({{ram_entry.image_offset_bytes,
                                ram_entry.write_bytes}},
                               std::move(bl), 0, ctx);
}

// 重复写保留一份模式，目标范围可能比传入缓冲区长。
void WriteSameLogEntry::writeback_bl(
    librbd::cache::ImageWritebackInterface &image_writeback,
    Context *ctx, ceph::bufferlist &&bl) {
    // 下层按镜像覆盖字节数执行重复写，完成后通知同一套刷回流程。
    image_writeback.aio_writesame(ram_entry.image_offset_bytes,
                                  ram_entry.write_bytes,
                                  std::move(bl), 0, ctx);
}

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd
