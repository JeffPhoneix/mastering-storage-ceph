// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_LOG_MAP_H
#define CEPH_LIBRBD_CACHE_RWL_LOG_MAP_H

#include "librbd/BlockGuard.h"
#include <list>

namespace librbd {
namespace cache {
namespace pwl {

/**
 * WriteLogMap: maps block extents to GenericWriteLogEntries
 *
 * A WriteLogMapEntry (based on LogMapEntry) refers to a portion of a GenericWriteLogEntry
 */
// 每个节点表示一段仍可读的镜像范围，多段可以共享同一条写日志。
template <typename T>
class LogMapEntry {
public:
  // 按字节记录左闭右开区间，覆盖后可能只剩原写入的一部分。
  BlockExtent block_extent;
  // 查询键允许为空，实际入表的节点持有原始日志条目。
  std::shared_ptr<T> log_entry;

  // 显式范围既可作检索键，也可描述裁剪后留下的片段。
  LogMapEntry(BlockExtent block_extent,
              std::shared_ptr<T> log_entry = nullptr);
  // 新写入首次发布时采用条目的完整镜像范围。
  LogMapEntry(std::shared_ptr<T> log_entry);

  template <typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  LogMapEntry<U> &e);
};

// 查询按镜像位置返回节点副本，供读路径逐段补齐空洞。
template <typename T>
using LogMapEntries = std::list<LogMapEntry<T>>;

// 每个字节至多映射到最后发布的一条写记录。
template <typename T>
class LogMap {
public:
  // 为这张映射表单独建立互斥锁。
  LogMap(CephContext *cct);
  LogMap(const LogMap&) = delete;
  LogMap &operator=(const LogMap&) = delete;

  // 用新写覆盖相交部分，保留旧写在范围外的可见片段。
  void add_log_entry(std::shared_ptr<T> log_entry);
  // 同批按列表顺序生效，查询看不到中间版本。
  void add_log_entries(std::list<std::shared_ptr<T>> &log_entries);
  // 只删除仍归指定条目所有的片段。
  void remove_log_entry(std::shared_ptr<T> log_entry);
  // 在一次加锁期间撤下多条记录的剩余映射。
  void remove_log_entries(std::list<std::shared_ptr<T>> &log_entries);
  // 只取条目引用，同一写被切开时结果可能重复。
  std::list<std::shared_ptr<T>> find_log_entries(BlockExtent block_extent);
  // 返回与查询相交的完整节点，由调用者裁到读请求边界。
  LogMapEntries<T> find_map_entries(BlockExtent block_extent);

private:
  // 持锁完成旧范围裁剪与新范围发布。
  void add_log_entry_locked(std::shared_ptr<T> log_entry);
  // 按原写范围找候选，再按条目身份筛选。
  void remove_log_entry_locked(std::shared_ptr<T> log_entry);
  // 新建一个可见片段并增加所属条目的映射计数。
  void add_map_entry_locked(LogMapEntry<T> &map_entry);
  // 删除一个节点并扣减映射计数。
  void remove_map_entry_locked(LogMapEntry<T> &map_entry);
  // 单端裁剪只替换区间键，片段数保持不变。
  void adjust_map_entry_locked(LogMapEntry<T> &map_entry, BlockExtent &new_extent);
  // 中间被覆盖时把原节点拆成左右两段。
  void split_map_entry_locked(LogMapEntry<T> &map_entry, BlockExtent &removed_extent);
  // 从命中节点逐个提取条目，保留位置顺序。
  std::list<std::shared_ptr<T>> find_log_entries_locked(const BlockExtent &block_extent);
  // 持锁复制命中节点，调用方可据此修改原集合。
  LogMapEntries<T> find_map_entries_locked(const BlockExtent &block_extent);

  // 固定当前日志类型，供集合与比较器共用。
  using LogMapEntryT = LogMapEntry<T>;

  // 以区间完全位于另一段左侧定义先后关系。
  class LogMapEntryCompare {
  public:
    // 左段末端等于右段起点时两段相邻且不相交。
    bool operator()(const LogMapEntryT &lhs,
                    const LogMapEntryT &rhs) const;
  };

  // 集合中只存两两不重叠的片段，查询键可横跨多个片段。
  using BlockExtentToLogMapEntries = std::set<LogMapEntryT,
                                              LogMapEntryCompare>;

  // 借用缓存的运行上下文。
  CephContext *m_cct;
  // 同时保护集合结构和条目上的片段计数，避免读到拆分中间态。
  ceph::mutex m_lock;
  // 仅索引当前可读范围，旧日志的回写顺序另行维护。
  BlockExtentToLogMapEntries m_block_to_log_entry_map;
};

} //namespace pwl
} //namespace cache
} //namespace librbd

#endif //CEPH_LIBRBD_CACHE_RWL_LOG_MAP_H
