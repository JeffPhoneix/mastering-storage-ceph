// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/*
 * ECOmapJournal
 *
 * An in-memory journal to maintain OMAP consistency for Erasure Coded pools.
 *
 * Background:
 * Unlike Replicated pools which use a "roll-forward" recovery model, EC pools rely on a
 * "roll-back" mechanism for interrupted updates. To support efficient rollback without
 * incurring expensive read-before-write operations to generate rollback info, EC OMAP
 * updates are initially recorded only in the PG Log. They are applied to the underlying
 * ObjectStore only after the transaction is fully committed on all shards.
 *
 * The Problem:
 * This deferred application creates a latency window where the authoritative state exists
 * in the PG Log but the ObjectStore contains stale data. Reads served during this window
 * would return incorrect results.
 *
 * The Solution:
 * An ECOmapJournal tracks these "log-only" updates in memory. When an OMAP read occurs,
 * the backend fetches the base state from the ObjectStore and supplements it with the
 * updates stored in this journal. This ensures clients always receive the most up-to-date
 * result, merging the persistent state with the in-flight log state.
 */

#pragma once

#include <map>
#include <optional>
#include <utility>
#include <vector>

#include "include/buffer.h"
#include "os/ObjectStore.h"

#include "osd_types.h"

struct eversion_t;

// 保存一次 PG 日志修改的原始操作，首次读取时再展开键值。
class ECOmapJournalEntry {
 public:
  // 用完整日志版本区分同一对象的连续修改。
  eversion_t version;
  // 为真时先遮蔽此前全部键和头，再处理本条更新。
  bool clear_omap;
  // 缺省表示没有显式写头，长度为零的头仍是有效更新。
  std::optional<ceph::buffer::list> omap_header;
  // 按操作顺序保存类型和对应的编码参数。
  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates;

  // 接收独立的头和操作列表，供延迟解析持有。
  ECOmapJournalEntry(
    eversion_t version, 
    bool clear_omap, 
    std::optional<ceph::buffer::list> omap_header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates);
};

// 为单键保留最后一次操作及其所属版本。
class ECOmapValue {
 public:
  // 前滚旧日志时据此避免清掉后来写入的同名键。
  eversion_t version;
  // 无值表示删除，存在但长度为零表示写入空值。
  std::optional<ceph::buffer::list> value;

  // 首次遇到键时同时登记版本和可选值。
  ECOmapValue(
    const eversion_t version,
    const std::optional<ceph::buffer::list> &value)
    : version(version), value(value) {}

  // 调用者按日志顺序覆盖旧状态，函数本身不比较版本大小。
  void update_value(eversion_t new_version, std::optional<ceph::buffer::list> new_value);
};

// 同一版本内合并删除范围，跨版本保留各自的清理依据。
class ECOmapRemovedRanges {
 public:
  // 该组范围随此日志版本一起退出内存视图。
  eversion_t version;
  // 每段含起点、不含终点，缺失终点表示延伸至末键。
  std::list<std::pair<std::string, std::optional<std::string>>> ranges;

  // 为待展开的一条日志准备空范围集合。
  explicit ECOmapRemovedRanges(const eversion_t version) : version(version) {}
  // 接管调用者已有的范围列表，不额外排序。
  ECOmapRemovedRanges(
    const eversion_t version, std::list<std::pair<std::string,
    std::optional<std::string>>> ranges)
    : version(version), ranges(std::move(ranges)) {}

  // 将相交或首尾相接的范围合为一段。
  void add_range(const std::string& start, const std::optional<std::string>& end);
  // 用覆盖整个键空间的单段表示全清。
  void clear_omap();
};

// 头部独立于键表，允许只更新头的日志参与读取。
class ECOmapHeader {
 public:
  // 记录最后修改头部的日志版本。
  eversion_t version = eversion_t();
  // 未覆盖时可回读存储，显式空头则遮蔽存储中的旧头。
  std::optional<ceph::buffer::list> header = std::nullopt;

  // 接管指定版本的头部内容。
  ECOmapHeader(const eversion_t version, std::optional<ceph::buffer::list> header)
    : version(version), header(std::move(header)) {}
  // 为按对象索引时新建的节点提供未更新状态。
  ECOmapHeader() = default;

  // 将新头及其版本一起替换。
  void update_header(eversion_t new_version, std::optional<ceph::buffer::list> new_header);
};

// 后端按对象维护尚未反映在存储读取结果中的 OMAP 变化。
class ECOmapJournal {
 public:
  // 依键排序的最终点操作，包含显式删除标记。
  using UpdateMapType = std::map<std::string, ECOmapValue>;
  // 供查找前驱的区间并集，以起点索引可选终点。
  using RangeMapType = std::map<std::string, std::optional<std::string>>;
 private:
  // Unprocessed journal entries 
  // 每个对象按追加顺序等待展开，读头或键都会消耗此队列。
  std::map<hobject_t, std::list<ECOmapJournalEntry>> entries;

  // Processed journal entries
  // 展开后每个键只留下最后一次写入或删除。
  std::map<hobject_t, std::map<std::string, ECOmapValue>> key_map;
  // 按版本保存删除区间，查询时才求跨版本并集。
  std::map<hobject_t, std::list<ECOmapRemovedRanges>> removed_ranges_map;
  // 即使键表为空，头部也可能独立覆盖存储值。
  std::map<hobject_t, ECOmapHeader> header_map;

  // Contains the set of versions and lost object booleans corresponding to
  // outstanding deletes for that ob
  // 按删除版本号排序，布尔值标识该次删除是否因对象丢失。
  std::map<hobject_t, std::map<version_t, bool>> object_state_map;

  // 借用后端提供的日志上下文，生命周期由外层维持。
  const DoutPrefixProvider& dpp;

  // 将该对象积压的操作并入头、键和区间索引。
  void process_entries(const hobject_t &hoid);
  // 依原操作定位待清键，返回假也可能已经移除了部分状态。
  bool remove_processed_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  // 无原操作时扫描该对象的全部键并匹配版本。
  bool remove_processed_entry_by_version(const hobject_t &hoid, const eversion_t version);
  // 返回点操作副本，供读路径独立遍历。
  UpdateMapType get_key_map(const hobject_t &hoid) const;
  // 合并各版本区间，不改变按版本清理所需的原表。
  RangeMapType get_removed_ranges(const hobject_t &hoid) const;

 public:
  // 绑定所属后端的输出前缀，初始没有待处理对象。
  explicit ECOmapJournal(const DoutPrefixProvider& dpp_) : dpp(dpp_) {}

  // 追加时不读存储，也不解码键值。
  void add_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  // 优先移除尚未展开的版本，否则按操作清理索引。
  bool remove_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  // 只给版本时也可清理队列或展开后的状态。
  bool remove_entry_by_version(const hobject_t &hoid, const eversion_t version);
  // 同时丢弃指定对象的更新和删除历史。
  void clear(const hobject_t &hoid);
  // 后端重置时清空所有对象的内存状态。
  void clear_all();
  // 只统计待展开条数，零条仍可能有已展开更新。
  [[nodiscard]] std::size_t entries_size(const hobject_t &hoid) const;
  // 复制待展开列表，不触发解码。
  [[nodiscard]] std::list<ECOmapJournalEntry> snapshot_entries(const hobject_t &hoid) const;
  // 检查该对象是否仍有原始队列。
  [[nodiscard]] bool has_unprocessed_entries(const hobject_t &hoid) const;
  // 同时检查原始队列及展开结果，单独的删除历史不计入。
  [[nodiscard]] bool has_omap_updates(const hobject_t &hoid) const;
  // 一次取得点操作和区间并集，读取时点操作优先。
  std::tuple<UpdateMapType, RangeMapType> get_value_updates(const hobject_t &hoid);
  // 返回覆盖头，缺省时调用方可查存储。
  std::optional<ceph::buffer::list> get_updated_header(const hobject_t &hoid);
  // 隔离被删除对象的旧更新，保留前滚所需的删除版本。
  void append_delete(const hobject_t &hoid, const version_t version, const bool lost_delete);
  // 新对象不继承旧键值，仍保留待裁剪的删除记录。
  void append_create(const hobject_t &hoid);
  // 建立白化标记时清除旧内容的内存视图。
  void append_whiteout(const hobject_t &hoid);
  // 仅撤下指定版本的删除记录。
  void trim_delete(const hobject_t &hoid, const version_t version);
  // 给前滚操作选择最早待处理的删除代及其丢失标志。
  std::pair<gen_t, bool> get_generation(const hobject_t &hoid) const;
};

namespace ec_omap {

/// Whether key is in one of the ranges that the journal removed
// 在已合并的区间表中判断存储键是否被遮蔽。
bool should_be_removed(
  const ECOmapJournal::RangeMapType &removed_ranges,
  std::string_view key);

/// Erase from out the keys in the ranges that the journal removed
// 从存储结果中批量移除区间覆盖的键，后续仍可补入新值。
void remove_keys_in_ranges(
  const ECOmapJournal::RangeMapType &removed_ranges,
  std::map<std::string, ceph::buffer::list> *out);

/**
 * One iteration over the omap of an object, as the client must see it:
 * the keys in the store, with the updates of the journal that the store
 * does not have yet.
 *
 * Give each key and value of the store, in order, to on_store_entry(),
 * and call finish() once the store has no more keys. f is called for
 * each key and value of the result, in order, until it returns STOP.
 */
// 按相同起点归并存储和日志两路有序键，只向回调交付可见值。
template <typename F>
class IterateMerger {
  // 持有本次迭代的点操作快照，游标指向其中的元素。
  ECOmapJournal::UpdateMapType update_map;
  // 只用区间过滤尚未被点操作取代的存储键。
  ECOmapJournal::RangeMapType removed_ranges;
  // non-const: bufferlist::c_str() may rebuild the buffer
  // 跨多次存储回调保留下一条未消费的日志更新。
  ECOmapJournal::UpdateMapType::iterator journal_it;
  // 调用方决定每次交付后继续还是停止。
  F f;
  // 记住提前停止，防止收尾时越过分页边界继续交付。
  bool stopped = false;

  // 将日志缓冲区按实际长度借给回调，保留值中的零字节。
  ObjectStore::omap_iter_ret_t call(
    const std::string &key,
    ceph::buffer::list &value) {
    // 视图借用当前缓冲区，接收方需要长期保存时应复制。
    const auto r = f(key, std::string_view(value.c_str(), value.length()));
    // 日志键触发的停止也要传递到收尾阶段。
    if (r == ObjectStore::omap_iter_ret_t::STOP) {
      stopped = true;
    }
    return r;
  }

public:
  // 接管两张快照并将日志游标定位到与存储一致的起点。
  IterateMerger(
    std::tuple<ECOmapJournal::UpdateMapType,
               ECOmapJournal::RangeMapType> &&updates,
    const ObjectStore::omap_iter_seek_t &start_from,
    F f)
    : update_map(std::move(std::get<0>(updates))),
      removed_ranges(std::move(std::get<1>(updates))),
      f(std::move(f)) {
    // as the store does: UPPER_BOUND skips seek_position itself
    // 续读跳过上次末键，包含式查找则保留相等的键。
    journal_it =
      start_from.seek_type == ObjectStore::omap_iter_seek_t::UPPER_BOUND ?
      update_map.upper_bound(start_from.seek_position) :
      update_map.lower_bound(start_from.seek_position);
  }

  // Updates in update_map take priority over removed_ranges
  // 每收到一个存储键，先输出排序在它之前或与它同名的日志值。
  ObjectStore::omap_iter_ret_t on_store_entry(
    std::string_view store_key,
    std::string_view store_value) {
    // 同名判定只对当前存储键有效。
    bool found_store_key_in_journal = false;
    // 遇到更大的日志键就留给下一轮，维持全局键序。
    while (journal_it != update_map.end() && journal_it->first <= store_key) {
      // 同名删除也占据这个位置，必须阻止旧值再次出现。
      if (journal_it->first == store_key) {
        found_store_key_in_journal = true;
      }
      // 仅有值的记录交付给调用者，删除标记只负责遮蔽。
      if (journal_it->second.value.has_value()) {
        // 立即传播停止信号，不再交付本轮存储键。
        if (call(journal_it->first, *journal_it->second.value) ==
            ObjectStore::omap_iter_ret_t::STOP) {
          return ObjectStore::omap_iter_ret_t::STOP;
        }
      }
      // 删除标记与已交付的值都只消费一次。
      ++journal_it;
    }
    // 同名键已由日志决定，直接请求下一个存储键。
    if (found_store_key_in_journal) {
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
    // 即使从未单独更新过该键，范围删除也能遮蔽它。
    if (should_be_removed(removed_ranges, store_key)) {
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
    // 两种覆盖都未命中才交付存储原值。
    const auto r = f(store_key, store_value);
    // 记录存储键触发的停止，与日志键共用终止状态。
    if (r == ObjectStore::omap_iter_ret_t::STOP) {
      stopped = true;
    }
    return r;
  }

  /// The keys of the journal after the last key of the store.
  /// Returns STOP if f stopped the iteration.
  // 存储自然耗尽后补交仅存在于日志尾部的键。
  ObjectStore::omap_iter_ret_t finish() {
    // 若调用者已停止，即使还有日志键也不再回调。
    while (!stopped && journal_it != update_map.end()) {
      // 尾部删除标记没有可交付的内容。
      if (journal_it->second.value.has_value()) {
        // 回调若要求停止，下一轮检查会结束循环。
        call(journal_it->first, *journal_it->second.value);
      }
      ++journal_it;
    }
    // 将提前停止和自然读完区分开，供后端决定是否还有下一批。
    return stopped ? ObjectStore::omap_iter_ret_t::STOP
                   : ObjectStore::omap_iter_ret_t::NEXT;
  }
};

} // namespace ec_omap
