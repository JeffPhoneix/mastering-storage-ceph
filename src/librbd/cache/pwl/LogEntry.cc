// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <iostream>
#include "LogEntry.h"
#include "librbd/cache/ImageWriteback.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::LogEntry: " << this << " " \
                           <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

std::ostream& GenericLogEntry::format(std::ostream &os) const {
  os << "ram_entry=[" << ram_entry
     << "], cache_entry=" << (void*)cache_entry
     << ", log_entry_index=" << log_entry_index
     << ", completed=" << completed;
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const GenericLogEntry &entry) {
  return entry.format(os);
}

std::ostream& SyncPointLogEntry::format(std::ostream &os) const {
  os << "(Sync Point) ";
  GenericLogEntry::format(os);
  os << ", writes=" << writes
     << ", bytes=" << bytes
     << ", writes_completed=" << writes_completed
     << ", writes_flushed=" << writes_flushed
     << ", prior_sync_point_flushed=" << prior_sync_point_flushed
     << ", next_sync_point_entry=" << next_sync_point_entry;
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const SyncPointLogEntry &entry) {
  return entry.format(os);
}

// 判断单条写是否具备回写顺序保证，调度器还会检查在途额度和代号。
bool GenericWriteLogEntry::can_writeback() const {
  // 自身必须已完成，有有效序号即可放行，否则还要等所属同步点完成。
  return (this->completed &&
          (ram_entry.is_sequenced() ||
           (sync_point_entry &&
            sync_point_entry->completed)));
}

std::ostream& GenericWriteLogEntry::format(std::ostream &os) const {
  GenericLogEntry::format(os);
  os << ", sync_point_entry=[";
  if (sync_point_entry) {
    os << *sync_point_entry;
  } else {
    os << "nullptr";
  }
  os << "], referring_map_entries=" << referring_map_entries;
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const GenericWriteLogEntry &entry) {
  return entry.format(os);
}

// 初始化新写的排序信息，输入缓冲的切片由写操作另行完成。
void WriteLogEntry::init(bool has_data,
                         uint64_t current_sync_gen,
                         uint64_t last_op_sequence_num, bool persist_on_flush) {
  // 数据位描述是否携带载荷，不能用它代替日志完成状态。
  ram_entry.set_has_data(has_data);
  // 把本段归入请求选定的同步代。
  ram_entry.sync_gen_number = current_sync_gen;
  // 按刷新持久化时依靠代边界确定顺序，新条目的序号位保持未置。
  if (persist_on_flush) {
    /* Persist on flush. Sequence #0 is never used. */
    ram_entry.write_sequence_number = 0;
  } else {
     /* Persist on write */
     // 逐写持久化时沿用请求在锁内为该段分配的序号。
     ram_entry.write_sequence_number = last_op_sequence_num;
     // 只有置位后回写检查才认可该序号。
     ram_entry.set_sequenced(true);
  }
  // 排除同步点和丢弃类型，保留构造时可能已设置的重复写位。
  ram_entry.set_sync_point(false);
  ram_entry.set_discard(false);
}

std::ostream& WriteLogEntry::format(std::ostream &os) const {
  os << "(Write) ";
  GenericWriteLogEntry::format(os);
  os << ", cache_buffer=" << (void*)cache_buffer;
  os << ", cache_bp=" << cache_bp;
  os << ", bl_refs=" << bl_refs;
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const WriteLogEntry &entry) {
  return entry.format(os);
}

// 直接下发丢弃操作，最终状态由下层异步返回。
void DiscardLogEntry::writeback(
    librbd::cache::ImageWritebackInterface &image_writeback, Context *ctx) {
  // 使用完整镜像长度和原丢弃粒度，不能使用值为零的载荷长度。
  image_writeback.aio_discard(ram_entry.image_offset_bytes,
                              ram_entry.write_bytes,
                              m_discard_granularity_bytes, ctx);
}

// 丢弃也会改变读结果，必须与同代数据写遵循相同的排序规则。
void DiscardLogEntry::init(uint64_t current_sync_gen, bool persist_on_flush,
                           uint64_t last_op_sequence_num) {
  // 用当前代号把丢弃和后续同步点关联起来。
  ram_entry.sync_gen_number = current_sync_gen;
  // 按刷新持久化时零表示没有逐条排序的有效序号。
  if (persist_on_flush) {
    /* Persist on flush. Sequence #0 is never used. */
    ram_entry.write_sequence_number = 0;
  } else {
    /* Persist on write */
    // 逐写持久化时接收调用方已分配的序号。
    ram_entry.write_sequence_number = last_op_sequence_num;
    // 声明该序号有效，使已完成条目可独立通过回写顺序检查。
    ram_entry.set_sequenced(true);
  }
}

std::ostream &DiscardLogEntry::format(std::ostream &os) const {
  os << "(Discard) ";
  GenericWriteLogEntry::format(os);
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const DiscardLogEntry &entry) {
  return entry.format(os);
}

} // namespace pwl
} // namespace cache
} // namespace librbd
