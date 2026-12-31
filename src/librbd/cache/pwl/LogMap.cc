// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "LogMap.h"
#include "include/ceph_assert.h"
#include "librbd/Utils.h"
#include "librbd/cache/pwl/LogEntry.h"

namespace librbd {
namespace cache {
namespace pwl {

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::LogMap: " << this << " " \
                           <<  __func__ << ": "
template <typename T>
std::ostream &operator<<(std::ostream &os,
                         LogMapEntry<T> &e) {
  os << "block_extent=" << e.block_extent
     << ", log_entry=[" << e.log_entry << "]";
  return os;
}

// 用显式边界构造查询键或保留片段，不改动原日志的偏移。
template <typename T>
LogMapEntry<T>::LogMapEntry(const BlockExtent block_extent,
                            std::shared_ptr<T> log_entry)
  : block_extent(block_extent) , log_entry(log_entry) {
}

// 从写条目取完整脏区，重复写也按展开后的范围参与覆盖。
template <typename T>
LogMapEntry<T>::LogMapEntry(std::shared_ptr<T> log_entry)
  : block_extent(log_entry->block_extent()) , log_entry(log_entry) {
}

// 每张表按自身地址区分锁实例。
template <typename T>
LogMap<T>::LogMap(CephContext *cct)
  : m_cct(cct),
    m_lock(ceph::make_mutex(pwl::unique_lock_name(
           "librbd::cache::pwl::LogMap::m_lock", this))) {
}

/**
 * Add a write log entry to the map. Subsequent queries for blocks
 * within this log entry's extent will find this log entry. Portions
 * of prior write log entries overlapping with this log entry will
 * be replaced in the map by this log entry.
 *
 * The map_entries field of the log entry object will be updated to
 * contain this map entry.
 *
 * The map_entries fields of all log entries overlapping with this
 * entry will be updated to remove the regions that overlap with
 * this.
 */
// 单条发布期间排除查询和回收，旧片段与新片段一次切换。
template <typename T>
void LogMap<T>::add_log_entry(std::shared_ptr<T> log_entry) {
  std::lock_guard locker(m_lock);
  // 在同一临界区内腾出新写范围再插入。
  add_log_entry_locked(log_entry);
}

// 批量发布只取一次锁，读者不会只看到请求的前几个分段。
template <typename T>
void LogMap<T>::add_log_entries(std::list<std::shared_ptr<T>> &log_entries) {
  std::lock_guard locker(m_lock);
  ldout(m_cct, 20) << dendl;
  // 顺次覆盖，同批中有交叠时后加入的记录胜出。
  for (auto &log_entry : log_entries) {
    add_log_entry_locked(log_entry);
  }
}

/**
 * Remove any map entries that refer to the supplied write log
 * entry.
 */
// 撤销映射时与并发覆盖互斥，身份检查和删除之间不能换入新写。
template <typename T>
void LogMap<T>::remove_log_entry(std::shared_ptr<T> log_entry) {
  std::lock_guard locker(m_lock);
  // 一条旧写可能已有多个残段，需逐个移除。
  remove_log_entry_locked(log_entry);
}

// 整批删除共用一次锁，避免查询夹在两条撤销操作之间。
template <typename T>
void LogMap<T>::remove_log_entries(std::list<std::shared_ptr<T>> &log_entries) {
  std::lock_guard locker(m_lock);
  ldout(m_cct, 20) << dendl;
  // 每轮重新查当前集合，已被完全覆盖的条目没有节点可删。
  for (auto &log_entry : log_entries) {
    remove_log_entry_locked(log_entry);
  }
}

/**
 * Returns the list of all write log entries that overlap the specified block
 * extent. This doesn't tell you which portions of these entries overlap the
 * extent, or each other. For that, use find_map_entries(). A log entry may
 * appear in the list more than once, if multiple map entries refer to it
 * (e.g. the middle of that write log entry has been overwritten).
 */
// 在锁内收集共享引用，返回后无需保留集合迭代器。
template <typename T>
std::list<std::shared_ptr<T>> LogMap<T>::find_log_entries(BlockExtent block_extent) {
  std::lock_guard locker(m_lock);
  ldout(m_cct, 20) << dendl;
  // 此接口丢弃片段边界，不能据此定位原缓冲中的命中字节。
  return find_log_entries_locked(block_extent);
}

/**
 * Returns the list of all write log map entries that overlap the
 * specified block extent.
 */
// 读请求在锁内取得同一时刻的可见区间和条目引用。
template <typename T>
LogMapEntries<T> LogMap<T>::find_map_entries(BlockExtent block_extent) {
  std::lock_guard locker(m_lock);
  ldout(m_cct, 20) << dendl;
  // 返回副本后即可释放表锁，后续读缓冲的保护由读路径负责。
  return find_map_entries_locked(block_extent);
}

// 先消除所有交叠，再把新写作为单个完整区间插入。
template <typename T>
void LogMap<T>::add_log_entry_locked(std::shared_ptr<T> log_entry) {
  // 新节点的边界取自原写，不能用实际存储的模式长度代替。
  LogMapEntry<T> map_entry(log_entry);
  ldout(m_cct, 20) << "block_extent=" << map_entry.block_extent
                   << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 先复制候选，后面的删除和重插会使原迭代器失效。
  LogMapEntries<T> overlap_entries = find_map_entries_locked(map_entry.block_extent);
  // 每轮只裁剪一个旧片段，新写的边界始终不变。
  for (auto &entry : overlap_entries) {
    ldout(m_cct, 20) << entry << dendl;
    // 新写从旧段起点或更左开始，旧段不可能留下前缀。
    if (map_entry.block_extent.block_start <= entry.block_extent.block_start) {
      // 右端也覆盖时，旧段没有任何字节仍可见。
      if (map_entry.block_extent.block_end >= entry.block_extent.block_end) {
        ldout(m_cct, 20) << "map entry completely occluded by new log entry" << dendl;
        // 只撤下这个节点，旧条目可能还有其他可见片段。
        remove_map_entry_locked(entry);
      } else {
        ceph_assert(map_entry.block_extent.block_end < entry.block_extent.block_end);
        /* The new entry occludes the beginning of the old entry */
        // 新写右端不含在覆盖区内，从这里起保留旧段后缀。
        BlockExtent adjusted_extent(map_entry.block_extent.block_end,
                                    entry.block_extent.block_end);
        // 替换旧键，仍由原条目提供后缀数据。
        adjust_map_entry_locked(entry, adjusted_extent);
      }
    } else {
      // 新写从旧段内部开始且覆盖到末尾，只留左侧前缀。
      if (map_entry.block_extent.block_end >= entry.block_extent.block_end) {
        /* The new entry occludes the end of the old entry */
        BlockExtent adjusted_extent(entry.block_extent.block_start,
                                    map_entry.block_extent.block_start);
        // 前缀止于新写起点，两个区间可直接相邻。
        adjust_map_entry_locked(entry, adjusted_extent);
      } else {
        /* The new entry splits the old entry */
        // 新写严格落在旧段内部，两侧都要继续指向旧条目。
        split_map_entry_locked(entry, map_entry.block_extent);
      }
    }
  }
  // 现在集合中没有与新键相交的节点，才能插入并记账。
  add_map_entry_locked(map_entry);
}

// 回收时只撤下目标条目仍占有的范围，不能恢复被覆盖的旧版本。
template <typename T>
void LogMap<T>::remove_log_entry_locked(std::shared_ptr<T> log_entry) {
  ldout(m_cct, 20) << "*log_entry=" << *log_entry << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 原始范围既包含目标残段，也可能包含后来写入的版本。
  LogMapEntries<T> possible_hits = find_map_entries_locked(log_entry->block_extent());
  // 遍历所有命中，不能在找到第一个残段后停止。
  for (auto &possible_hit : possible_hits) {
    // 以对象身份排除占用同一镜像范围的新写。
    if (possible_hit.log_entry == log_entry) {
      /* This map entry refers to the specified log entry */
      // 每删一段只减少一次映射引用。
      remove_map_entry_locked(possible_hit);
    }
  }
}

// 调用者已清除重叠，插入成功是增加计数的前提。
template <typename T>
void LogMap<T>::add_map_entry_locked(LogMapEntry<T> &map_entry) {
  // 纯查询键没有数据来源，禁止进入集合。
  ceph_assert(map_entry.log_entry);
  m_block_to_log_entry_map.insert(map_entry);
  // 统计集合节点数，查询副本持有的共享引用不计入。
  map_entry.log_entry->inc_map_ref();
}

// 移除节点后仍需访问它的所属条目。
template <typename T>
void LogMap<T>::remove_map_entry_locked(LogMapEntry<T> &map_entry) {
  // 依赖集合内区间互斥，使用已命中的完整键定位唯一节点。
  auto it = m_block_to_log_entry_map.find(map_entry);
  ceph_assert(it != m_block_to_log_entry_map.end());

  // 先复制共享引用，擦除节点后迭代器随即失效。
  LogMapEntry<T> erased = *it;
  m_block_to_log_entry_map.erase(it);
  // 计数归零仅表示无法再从表中命中，回收另有条件。
  erased.log_entry->dec_map_ref();
  if (0 == erased.log_entry->get_map_ref()) {
    ldout(m_cct, 20) << "log entry has zero map entries: " << erased.log_entry << dendl;
  }
}

// 集合键参与排序，单端裁剪需删除后重插。
template <typename T>
void LogMap<T>::adjust_map_entry_locked(LogMapEntry<T> &map_entry, BlockExtent &new_extent) {
  auto it = m_block_to_log_entry_map.find(map_entry);
  ceph_assert(it != m_block_to_log_entry_map.end());

  // 暂存原条目以便新键继续引用相同的数据。
  LogMapEntry<T> adjusted = *it;
  m_block_to_log_entry_map.erase(it);

  // 一段换一段，无需改变映射计数。
  m_block_to_log_entry_map.insert(LogMapEntry<T>(new_extent, adjusted.log_entry));
}

// 严格内部覆盖把一个可见片段变成两个非空片段。
template <typename T>
void LogMap<T>::split_map_entry_locked(LogMapEntry<T> &map_entry, BlockExtent &removed_extent) {
  auto it = m_block_to_log_entry_map.find(map_entry);
  ceph_assert(it != m_block_to_log_entry_map.end());

  // 先取下原节点，否则它会与左右两个新键都相交。
  LogMapEntry<T> split = *it;
  m_block_to_log_entry_map.erase(it);

  // 左段保留原起点，在覆盖起点之前结束。
  BlockExtent left_extent(split.block_extent.block_start,
                          removed_extent.block_start);
  m_block_to_log_entry_map.insert(LogMapEntry<T>(left_extent, split.log_entry));

  // 右段从覆盖终点起恢复，读取时仍按原写起点计算缓冲偏移。
  BlockExtent right_extent(removed_extent.block_end,
                           split.block_extent.block_end);
  m_block_to_log_entry_map.insert(LogMapEntry<T>(right_extent, split.log_entry));

  // 两段替换一段，原条目的映射数净增一。
  split.log_entry->inc_map_ref();
}

// 保持命中片段的顺序和重数，仅去掉范围信息。
template <typename T>
std::list<std::shared_ptr<T>> LogMap<T>::find_log_entries_locked(const BlockExtent &block_extent) {
  std::list<std::shared_ptr<T>> overlaps;
  ldout(m_cct, 20) << "block_extent=" << block_extent << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 复用持锁查询，避免重复获取同一把互斥锁。
  LogMapEntries<T> map_entries = find_map_entries_locked(block_extent);
  // 每个片段都贡献一次引用，即使前面已有同一条目。
  for (auto &map_entry : map_entries) {
    overlaps.emplace_back(map_entry.log_entry);
  }
  return overlaps;
}

/**
 * TODO: Generalize this to do some arbitrary thing to each map
 * extent, instead of returning a list.
 */
// 利用不相交节点的顺序一次找出跨越查询范围的所有片段。
template <typename T>
LogMapEntries<T> LogMap<T>::find_map_entries_locked(const BlockExtent &block_extent) {
  LogMapEntries<T> overlaps;

  ldout(m_cct, 20) << "block_extent=" << block_extent << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 查询键只带边界，比较器把与它相交的节点归入返回区间。
  auto p = m_block_to_log_entry_map.equal_range(LogMapEntry<T>(block_extent));
  ldout(m_cct, 20) << "count=" << std::distance(p.first, p.second) << dendl;
  // 右迭代器指向首个越过查询的节点，不能一并复制。
  for ( auto i = p.first; i != p.second; ++i ) {
    LogMapEntry<T> entry = *i;
    // 保留节点自身边界，读路径还要据此计算段内偏移。
    overlaps.emplace_back(entry);
    ldout(m_cct, 20) << entry << dendl;
  }
  return overlaps;
}

/* We map block extents to write log entries, or portions of write log
 * entries. These are both represented by a WriteLogMapEntry. When a
 * GenericWriteLogEntry is added to this map, a WriteLogMapEntry is created to
 * represent the entire block extent of the GenericWriteLogEntry, and the
 * WriteLogMapEntry is added to the set.
 *
 * The set must not contain overlapping write log entries. Entries
 * in the set that overlap with one being added are adjusted (shrunk, split,
 * or removed) before the new entry is added.
 *
 * This comparison works despite the ambiguity because we ensure the set
 * contains no overlapping entries. This comparison works to find entries
 * that overlap with a given block extent because equal_range() returns the
 * first entry in which the extent doesn't end before the given extent
 * starts, and the last entry for which the extent starts before the given
 * extent ends (the first entry that the key is less than, and the last entry
 * that is less than the key).
 */
// 只有左段完全结束后右段才开始时，左段才排在右段之前。
template <typename T>
bool LogMap<T>::LogMapEntryCompare::operator()(const LogMapEntry<T> &lhs,
                                               const LogMapEntry<T> &rhs) const {
  // 终点排除在区间外，端点相接不会被当作覆盖。
  if (lhs.block_extent.block_end <= rhs.block_extent.block_start) {
    return true;
  }
  // 返回假也可能表示左段在右侧，判断相交还需反向比较。
  return false;
}

} //namespace pwl
} //namespace cache
} //namespace librbd

template class librbd::cache::pwl::LogMap<librbd::cache::pwl::GenericWriteLogEntry>;
