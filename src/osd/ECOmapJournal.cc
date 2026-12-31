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

#include "ECOmapJournal.h"

#include <utility>

// 将同一版本的清空标志、头和有序操作保存在一起。
ECOmapJournalEntry::ECOmapJournalEntry(
  const eversion_t version, const bool clear_omap, std::optional<ceph::buffer::list> omap_header,
  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates)
  // 移入可变长内容，后续读取无需依赖调用方的容器。
  : version(version), clear_omap(clear_omap),
    omap_header(std::move(omap_header)), omap_updates(std::move(omap_updates)) {}

// 用当前操作覆盖键状态，删除也要刷新所属版本。
void ECOmapValue::update_value(const eversion_t new_version, std::optional<ceph::buffer::list> new_value) {
  this->version = new_version;
  this->value = std::move(new_value);
}

// 在有序列表中插入左闭右开区间，并吸收所有相邻或相交段。
void ECOmapRemovedRanges::add_range(const std::string& start, const std::optional<std::string>& end) {
  // 用可扩展的边界暂存并集，直到找到最终插入位置。
  std::string new_start = start;
  std::optional<std::string> new_end = end;
  auto it = ranges.begin();
  bool inserted = false;
  // 从左向右扫描，已吸收的节点会在本轮移除。
  while (it != ranges.end()) {
    // Current range is to the left of new range
    // 仅跳过严格分离的左段，端点相等时仍可合并。
    if (it->second && *it->second < new_start) {
      ++it;
      continue;
    }
    // Current range is to the right of new range
    // 有限右端已经落在下一段之前，后面的范围都无需再查。
    if (new_end && *new_end < it->first) {
      ranges.insert(it, {new_start, new_end});
      // 标记已插入，避免循环结束后在尾部重复追加。
      inserted = true;
      break;
    }
    // Ranges overlap, merge them
    // 将起点向左扩到两段中较早的位置。
    if (it->first < new_start) {
      new_start = it->first;
    }
    // 已有段没有上界时，并集也覆盖后续全部键。
    if (!it->second) {
      new_end = std::nullopt;
    // 两端均有限时仅向右扩展，不能缩短已覆盖区间。
    } else if (new_end && *it->second > *new_end) {
      new_end = it->second;
    }
    // 删除已吸收的段，从返回的后继继续比较。
    it = ranges.erase(it);
  }
  // 没找到右侧间隙时，把最终并集放在表尾。
  if (!inserted) {
    ranges.emplace_back(new_start, new_end);
  }
}

// 将当前版本的局部删除折叠为一次全表删除。
void ECOmapRemovedRanges::clear_omap() {
  ranges.clear();
  // 空字符串是最小起点，无上界使所有存储键都被覆盖。
  ranges.emplace_back("", std::nullopt);
}

// 更新头时同步记下版本，供旧日志退出时核对。
void ECOmapHeader::update_header(const eversion_t new_version,
  std::optional<ceph::buffer::list> new_header) {
  this->version = new_version;
  this->header = std::move(new_header);
}


// 只排入原始修改，延迟到需要合并读取时才解码。
void ECOmapJournal::add_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry) {
  ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                      << " version=" << entry.version
                      << " clear_omap=" << entry.clear_omap
                      << " header_size=" << (entry.omap_header ? entry.omap_header->length() : 0)
                      << dendl;
  // 展开阶段按链表顺序覆盖，因此追加次序决定同名键的结果。
  entries[hoid].push_back(entry);
}

// 日志前滚时先查原始队列，已经读过的对象则可能只剩索引。
bool ECOmapJournal::remove_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry) {
  // Attempt to remove entry from unprocessed entries
  // 只在目标对象的队列中查找，不为缺失对象新建列表。
  if (const auto it_map = entries.find(hoid);
    it_map != entries.end()) {
    auto &entry_list = it_map->second;
    // 按完整版本匹配，找到第一条即结束。
    for (auto it = entry_list.begin(); it != entry_list.end(); ++it) {
      if (it->version == entry.version) {
        ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                            << " version=" << entry.version << " found_unprocessed=true" << dendl;
        // 尚未展开的记录可直接移除，无需解码其键操作。
        entry_list.erase(it);
        // 最后一条退出后移除对象节点，使队列存在性检查准确。
        if (entry_list.empty()) {
          entries.erase(it_map);
        }
        // 仅同版本的头可以一并撤下，后继版本的头仍须可见。
        if (const auto header_it = header_map.find(hoid);
          header_it != header_map.end() &&
            header_it->second.version == entry.version) {
          header_map.erase(header_it);
        }
        return true;
      }
    }
  }
  ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                      << " version=" << entry.version << " found_unprocessed=false" << dendl;

  // Attempt to remove entry from processed entries
  // 原始队列未命中时，改用操作参数定位已展开的键。
  return remove_processed_entry(hoid, entry);
}

// 缺少原操作内容时按版本清理，两种存放形式都要考虑。
bool ECOmapJournal::remove_entry_by_version(const hobject_t &hoid, const eversion_t version) {
  // Attempt to remove entry from unprocessed entries
  // 优先检查仍保留逐条版本的队列。
  if (const auto it_map = entries.find(hoid);
    it_map != entries.end()) {
    auto &entry_list = it_map->second;
    // 只移除指定版本，保留前后其他待处理修改。
    for (auto it = entry_list.begin(); it != entry_list.end(); ++it) {
      if (it->version == version) {
        entry_list.erase(it);
        // 队列耗尽时同步移除对象索引。
        if (entry_list.empty()) {
          entries.erase(it_map);
        }
        // 核对头的版本，避免误删后续更新。
        if (const auto header_it = header_map.find(hoid);
          header_it != header_map.end() &&
            header_it->second.version == version) {
          header_map.erase(header_it);
        }
        return true;
      }
    }
  }

  // Attempt to remove entry from processed entries
  // 已展开的状态没有原操作列表，需要扫描键的版本。
  return remove_processed_entry_by_version(hoid, version);
}

// 彻底忘记单个对象，包括尚未裁剪的删除记录。
void ECOmapJournal::clear(const hobject_t &hoid) {
  entries.erase(hoid);
  key_map.erase(hoid);
  removed_ranges_map.erase(hoid);
  header_map.erase(hoid);
  object_state_map.erase(hoid);
}

// 后端状态重置时同时清掉原始队列、读视图和历史代。
void ECOmapJournal::clear_all() {
  entries.clear();
  key_map.clear();
  removed_ranges_map.clear();
  header_map.clear();
  object_state_map.clear();
}

// 查询尚未解码的条数，不计入已合并的键数。
std::size_t ECOmapJournal::entries_size(const hobject_t &hoid) const {
  // 用查找避免查询本身创建空队列。
  if (const auto entries_it = entries.find(hoid);
    entries_it != entries.end()) {
    return entries_it->second.size();
  }
  return 0u;
}

// 展开结束会移除整个队列节点，因此可直接检查存在性。
bool ECOmapJournal::has_unprocessed_entries(const hobject_t &hoid) const {
  return entries.contains(hoid);
}

// 判断是否还需考虑日志对读取的影响，不主动展开队列。
bool ECOmapJournal::has_omap_updates(const hobject_t &hoid) const {
  // Check unprocessed entries
  // 原始记录尚未逐键解码也算有更新。
  if (const auto entries_it = entries.find(hoid);
    entries_it != entries.end() && !entries_it->second.empty()) {
    return true;
  }
  
  // Check processed key map
  // 已展开的单键删除同样需要过滤存储结果。
  if (const auto key_it = key_map.find(hoid);
    key_it != key_map.end() && !key_it->second.empty()) {
    return true;
  }
  
  // Check removed ranges
  // 即使没有点操作，范围删除仍可能遮住存储键。
  if (const auto ranges_it = removed_ranges_map.find(hoid);
    ranges_it != removed_ranges_map.end() && !ranges_it->second.empty()) {
    return true;
  }
  
  // Check header updates
  // 显式清空的头也会占据一个头部节点。
  if (header_map.find(hoid) != header_map.end()) {
    return true;
  }
  
  // 仅有对象删除版本时没有可叠加的键或头。
  return false;
}

// 返回未展开队列的副本，保留原队列供以后读取。
std::list<ECOmapJournalEntry> ECOmapJournal::snapshot_entries(const hobject_t &hoid) const {
  // 对象没有原始记录时返回空列表。
  if (const auto it = entries.find(hoid);
    it != entries.end()) {
    return it->second;
  }
  return {};
}

// 读头也要先吸收队列中的全清和后续写头。
std::optional<ceph::buffer::list> ECOmapJournal::get_updated_header(const hobject_t &hoid) {
  // 一次展开同时更新键表，后续读键无需重复应用。
  process_entries(hoid);
  // 无覆盖记录时以缺省值提示调用者查存储。
  if (!header_map.contains(hoid)) {
    return std::nullopt;
  }
  // 保留显式空缓冲区，避免清空后重新露出旧头。
  return header_map[hoid].header;
}

// 为同一次读提供按键的最终状态和跨版本删除区间。
std::tuple<ECOmapJournal::UpdateMapType, ECOmapJournal::RangeMapType>
ECOmapJournal::get_value_updates(const hobject_t &hoid) {
  // 先处理所有待展开记录，让两个结果反映同一批操作。
  process_entries(hoid);
  // 分别复制点操作和合并后的范围，保留原索引用于清理。
  return {get_key_map(hoid), get_removed_ranges(hoid)};
}

// 按追加次序折叠日志，新操作覆盖旧值而不回读存储。
void ECOmapJournal::process_entries(const hobject_t &hoid) {
  const auto it_map = entries.find(hoid);
  // 无新记录时保留现有索引，直接供此次读取使用。
  if (it_map == entries.end()) {
    ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                        << " no unprocessed entries" << dendl;
    return;
  }
  ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                      << " processing " << it_map->second.size() << " entries" << dendl;

  // 每轮展开一个版本，先清空，再覆盖头，最后处理键操作。
  for (auto entry_iter = it_map->second.cbegin();
        entry_iter != it_map->second.cend(); ++entry_iter) {
    // 先按版本独立收集范围，以后才可单独移除本次删除。
    ECOmapRemovedRanges removed_ranges(entry_iter->version);

    // Clear omap if specified
    // 全清需要同时遮蔽已缓存的键和从未进入缓存的存储键。
    if (entry_iter->clear_omap) {
      // Mark all keys as removed
      // 没有点操作时无需为全清创建空键表。
      if (const auto km_it = key_map.find(hoid); km_it != key_map.end()) {
        // 对每个旧键写入本版本的删除标记，防止点操作优先级使旧值复现。
        for (auto &[_, value] : km_it->second) {
          value.update_value(entry_iter->version, std::nullopt);
        }
      }

      // Mark entire range as removed
      // 用无上界区间覆盖尚未见过的存储键。
      removed_ranges.clear_omap();

      // 同条记录没有新头时，显式空头阻止读路径回退到旧头。
      if (!entry_iter->omap_header) {
        // Set the header to an empty bufferlist
        bufferlist bl;
        // 首次记录清空时创建节点，否则替换旧头及版本。
        if (!header_map.contains(hoid)) {
          header_map[hoid] = ECOmapHeader(entry_iter->version, bl);
        } else {
          header_map[hoid].update_header(entry_iter->version, bl);
        }
      }
    }

    // Update header if present
    // 显式提供的头在同一条记录的清空之后生效。
    if (entry_iter->omap_header) {
      // 首次写头创建索引，重复写入则只保留最后版本。
      if (!header_map.contains(hoid)) {
        header_map[hoid] = ECOmapHeader(entry_iter->version, entry_iter->omap_header);
      } else {
        header_map[hoid].update_header(entry_iter->version, entry_iter->omap_header);
      }
    }

    // Process key updates
    // 仅有头部更新时不分配对象键表。
    if (!entry_iter->omap_updates.empty()) {
      auto &obj_map = key_map[hoid];
      // 按原序解释操作，同一键可能在一条日志中先删后写。
      for (const auto & [type, update] : entry_iter->omap_updates) {
        // 每个操作都有独立的编码缓冲区，从头解码。
        auto iter = update.cbegin();
        switch (type) {
          // 插入载荷是整批键值，空值仍属于有效写入。
          case OmapUpdateType::Insert: {
            std::map<std::string, ceph::buffer::list> vals;
            // 先还原本批映射，再逐键覆盖对象视图。
            decode(vals, iter);
            // Insert key value pairs into update_map
            // 每个键都标记为当前版本，供前滚清理时区分新旧。
            for (auto it = vals.begin(); it != vals.end(); ++it) {
              const auto &key = it->first;
              const auto &val = it->second;
              // Check if key already exists in key map
              auto entry_it = obj_map.find(key);
              // 同名写入也可覆盖先前的删除标记。
              if (entry_it != obj_map.end()) {
                // Update existing value
                entry_it->second.update_value(entry_iter->version, val);
              } else {
                // Insert new value
                // 日志首次涉及此键时直接建立有值节点。
                obj_map.emplace(key, ECOmapValue(entry_iter->version, val));
              }
            }
            break;
          }
          // 单键删除的载荷只有键集合，无需原值。
          case OmapUpdateType::Remove: {
            std::set<std::string> keys;
            // 还原所有要遮蔽的键名。
            decode(keys, iter);
            // Mark keys in key_map as removed
            // 每个删除都要保留版本，即使日志中从未写过该键。
            for (const auto &key : keys) {
              // Check if key already exists in key map
              // 已有节点转成删除标记，后来的插入仍能将它覆盖。
              if (auto entry_it = obj_map.find(key);
                entry_it != obj_map.end()) {
                // Update existing value to null
                entry_it->second.update_value(entry_iter->version, std::nullopt);
              } else {
                // Insert new null value
                // 未缓存的键也可能在存储中存在，需要新增删除标记。
                obj_map.emplace(key, ECOmapValue(entry_iter->version, std::nullopt));
              }
            }
            break;
          }
          // 范围删除既影响存储结果，也要覆盖先前的点更新。
          case OmapUpdateType::RemoveRange: {
            std::string key_begin, key_end;
            // 依编码顺序读取包含的起点和排除的终点。
            decode(key_begin, iter);
            decode(key_end, iter);
            // Add removed range
            std::string start = key_begin;
            std::optional<std::string> end = key_end;
            // 合并本版本内的范围，保留未缓存键的删除依据。
            removed_ranges.add_range(start, end);
            // Mark keys in key_map as removed that fall within the removed range
            // 从第一个不小于起点的键开始扫描。
            auto map_it = obj_map.lower_bound(key_begin);
            while (map_it != obj_map.end()) {
              // 到达右端立即停止，右端键本身不删除。
              if (map_it->first >= key_end) {
                break;
              }
              // 以删除版本覆盖旧点值，后续同名插入可再次生效。
              map_it->second.update_value(entry_iter->version, std::nullopt);
              ++map_it;
            }
            break;
          }
          default:
            // 未知操作无法生成可信读视图，此路径直接中止进程。
            ceph_abort_msg("Unknown OmapUpdateType");
        }
      }
    }
    // 只有本版本确实删除过区间时才保留范围节点。
    if (!removed_ranges.ranges.empty()) {
      removed_ranges_map[hoid].emplace_back(removed_ranges);
    }
  }
  // 操作已转入按键、头和范围组织的索引，移除原队列以免重放。
  entries.erase(hoid);
}

// 依据原操作缩小清理范围，用版本保护随后覆盖的键。
bool ECOmapJournal::remove_processed_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry) {
  // Remove the header if version matches
  // 头可能已在后续操作中替换，只有版本相等才撤下。
  if (const auto header_it = header_map.find(hoid);
    header_it != header_map.end() && header_it->second.version == entry.version) {
      header_map.erase(header_it);
  }

  // Remove key updates if version matches
  auto &obj_map = key_map[hoid];
  // 按类型重新解码本条日志涉及的键，不扫描无关点更新。
  for (const auto & [type, update] : entry.omap_updates) {
    auto iter = update.cbegin();
    switch (type) {
      // 插入操作携带值，但清理只需要其键名。
      case OmapUpdateType::Insert: {
        std::map<std::string, ceph::buffer::list> vals;
        // 从原始映射恢复要查找的键集合。
        decode(vals, iter);
        // 逐个核对当前索引中保留的版本。
        for (auto val_it = vals.begin(); val_it != vals.end(); ++val_it) {
          const auto &key = val_it->first;
          auto key_it = obj_map.find(key);
          // 只清掉仍属于本次写的键，保留后续覆盖。
          if (key_it != obj_map.end() && 
            key_it->second.version == entry.version) {
            obj_map.erase(key);
          }
        }
        break;
      }
      // 单键删除需要清理对应的删除标记。
      case OmapUpdateType::Remove: {
        std::set<std::string> keys;
        // 从删除载荷恢复键集合。
        decode(keys, iter);
        // 对每个键独立判断是否已被更新。
        for (const auto &key : keys) {
          // 键仍存在且版本一致才可移除。
          if (auto it = obj_map.find(key);
            it != obj_map.end() &&
              it->second.version == entry.version) {
            obj_map.erase(key);
          }
        }
        break;
      }
      // 范围操作仅检查左闭右开区间内的点记录。
      case OmapUpdateType::RemoveRange: {
        std::string key_begin, key_end;
        // 按原删除操作的顺序取出两端。
        decode(key_begin, iter);
        decode(key_end, iter);
        // 跳过所有排在删除起点之前的键。
        auto map_it = obj_map.lower_bound(key_begin);
        while (map_it != obj_map.end()) {
          // 终点及其后的键不受本条日志影响。
          if (map_it->first >= key_end) {
            break;
          }
          // 删除匹配版本时用返回的后继继续，其他版本只推进游标。
          if (map_it->second.version == entry.version) {
            map_it = obj_map.erase(map_it);
          } else {
            ++map_it;
          }
        }
        break;
      }
      default: {
        // 未知类型返回失败，此前已清除的头或键不会还原。
        return false;
      }
    }
  }
  // Do not keep a node per object once nothing is left for it.
  // 清空最后一个键后释放对象节点。
  if (obj_map.empty()) {
    key_map.erase(hoid);
  }

  // Remove removed ranges if version matches
  // 范围按版本整组保存，无需再次拆分区间。
  if (const auto removed_ranges_it = removed_ranges_map.find(hoid);
    removed_ranges_it != removed_ranges_map.end()) {
    auto &removed_ranges_list = removed_ranges_it->second;
    // 找到第一组同版本范围后即可停止。
    for (auto rr_it = removed_ranges_list.begin(); rr_it != removed_ranges_list.end(); ++rr_it) {
      if (rr_it->version == entry.version) {
        removed_ranges_list.erase(rr_it);
        break;
      }
    }
    // 最后一组移除后同步清理对象索引。
    if (removed_ranges_list.empty()) {
      removed_ranges_map.erase(removed_ranges_it);
    }
  } else {
    // 即使前面已经移除键或头，缺少范围表仍会返回假。
    return false;
  }

  // 走到这里表示存在范围列表，不保证其中命中过该版本。
  return true;
}

// 没有原始操作可定位键时，直接核对各索引的版本。
bool ECOmapJournal::remove_processed_entry_by_version(const hobject_t &hoid, const eversion_t version) {
  // Remove the header if version matches
  // 只清理仍由目标版本提供的头。
  if (const auto header_it = header_map.find(hoid);
    header_it != header_map.end() && header_it->second.version == version) {
    header_map.erase(header_it);
  }

  // Remove key updates if version matches
  auto key_map_it = key_map.find(hoid);
  // 对象没有点操作时仍要继续查范围表。
  if (key_map_it != key_map.end()) {
   // 扫描全部点记录，包括全清留下的删除标记。
   for (auto it = key_map_it->second.begin(); it != key_map_it->second.end(); ) {
      // 匹配时删除并接续后继，否则保留该键。
      if (it->second.version == version) {
        it = key_map_it->second.erase(it);
      } else {
        ++it;
      }
    }
    // 清掉空表以免对象节点常驻。
    if (key_map_it->second.empty()) {
      key_map.erase(key_map_it);
    }
  }

  // Remove removed ranges if version matches
  auto removed_ranges_it = removed_ranges_map.find(hoid);
  // 有范围历史时继续按版本定位整组删除。
  if (removed_ranges_it != removed_ranges_map.end()) {
    auto &removed_ranges_list = removed_ranges_it->second;
    // 逐组扫描，移除首个匹配版本即止。
    for (auto rr_it = removed_ranges_list.begin(); rr_it != removed_ranges_list.end(); ++rr_it) {
      if (rr_it->version == version) {
        removed_ranges_list.erase(rr_it);
        break;
      }
    }
    // 移除最后一组时释放该对象的范围列表。
    if (removed_ranges_list.empty()) {
      removed_ranges_map.erase(removed_ranges_it);
    }
  } else {
    // 缺少范围列表会返回假，之前的键和头清理仍然生效。
    return false;
  }

  // 返回真也可能只是存在其他版本的范围。
  return true;
}

// 复制当前点操作，不因对象缺失在索引中插入节点。
ECOmapJournal::UpdateMapType ECOmapJournal::get_key_map(const hobject_t &hoid) const {
  if (const auto it = key_map.find(hoid); it != key_map.end()) {
    return it->second;
  }
  return {};
}

// 为一次查询构造区间并集，原列表继续保留版本归属。
ECOmapJournal::RangeMapType ECOmapJournal::get_removed_ranges(const hobject_t &hoid) const {
  // Merge all removed ranges for the object
  RangeMapType merged_ranges;
  // 对象没有范围记录时返回空并集。
  if (const auto it = removed_ranges_map.find(hoid);
    it != removed_ranges_map.end()) {
    // 逐版本纳入删除范围，读取时无需再逐版本查找。
    for (const auto &rr : it->second) {
      // 每轮把一段并入已经按起点排序的结果。
      for (const auto & [range_first, range_second] : rr.ranges) {
        // Add range to merged_ranges, merging overlapping ranges
        std::string start = range_first;
        std::optional<std::string> end = range_second;

        // Find the range that starts after the current start
        // 找到严格靠右的首段，左侧只有它的前驱可能接触新段。
        auto map_it = merged_ranges.upper_bound(start);
        // 起点排在最前时不存在可合并的前驱。
        if (map_it != merged_ranges.begin()) {
          // Merge range to the left, if they overlap
          // 前驱无上界、覆盖起点或与起点相接时向左扩展。
          if (const auto prev = std::prev(map_it);
            !prev->second || *prev->second >= start) {
            start = prev->first;
            // 当前段已经无界时保留无界状态。
            if (!end) {
              // end is already open ended so cannot be extended
            } else if (!prev->second) {
              // 无界前驱使整个并集延伸到末键。
              end = std::nullopt;
            } else if (*prev->second > *end) {
              // 两端有限时取较大的右端。
              end = *prev->second;
            }
            // 移除被吸收的前驱，右侧迭代器仍有效。
            merged_ranges.erase(prev);
          }
        }
        // Merge ranges to the right, if they overlap
        // 右端可能不断延长，每次都用新边界判断下一段。
        while (map_it != merged_ranges.end() &&
               (!end || map_it->first <= *end)) {
          // 并集无界后右侧各段都被覆盖。
          if (!end) {
            // end is already open ended so cannot be extended
          } else if (!map_it->second) {
            // 遇到无界右段后后续无需再比较有限终点。
            end = std::nullopt;
          } else if (*map_it->second > *end) {
            // 扩展右端以覆盖本段超出的部分。
            end = map_it->second;
          }
          // 从被吸收节点的后继继续，不跳过相邻范围。
          map_it = merged_ranges.erase(map_it);
        }
        // 在首个分离的右段之前写回合并结果。
        merged_ranges.emplace_hint(map_it, start, end);
      }
    }
  }
  return merged_ranges;
}

// 删除切断旧内容的读视图，前滚仍需知道修改应落在哪一代。
void ECOmapJournal::append_delete(
  const hobject_t &hoid,
  const version_t version,
  const bool lost_delete) {
  // 同时丢弃旧对象未展开的操作和已展开的三类覆盖。
  entries.erase(hoid);
  key_map.erase(hoid);
  removed_ranges_map.erase(hoid);
  header_map.erase(hoid);
  
  // 复用同名对象已有的删除历史，允许多次删除尚未裁剪。
  auto [it, inserted] = object_state_map.try_emplace(hoid, std::map<version_t, bool>{});
  // 版本号充当旧对象的代号，重复插入不会替换原丢失标志。
  it->second.insert({version, lost_delete});
  
  size_t total_versions = it->second.size();
  
  ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                      << " version=" << version
                      << " whiteout=" << lost_delete
                      << " total_versions=" << total_versions
                      << dendl;
}

// 重建同名对象时清空旧内容，保留历史删除代供前滚定位。
void ECOmapJournal::append_create(const hobject_t &hoid) {
  entries.erase(hoid);
  key_map.erase(hoid);
  removed_ranges_map.erase(hoid);
  header_map.erase(hoid);
}

// 白化对象不再暴露原键和头，此处不增加删除版本。
void ECOmapJournal::append_whiteout(const hobject_t &hoid) {
  entries.erase(hoid);
  key_map.erase(hoid);
  removed_ranges_map.erase(hoid);
  header_map.erase(hoid);
}

// 前滚处理完某次删除后，仅释放与之对应的代号。
void ECOmapJournal::trim_delete(const hobject_t &hoid, const version_t version) {
  // Capture whiteout value before erasing
  bool whiteout = false;
  if (const auto it = object_state_map.find(hoid); it != object_state_map.end()) {
    if (const auto it2 = it->second.find(version); it2 != it->second.end()) {
      whiteout = it2->second;
    }
  }
  
  // 找不到对象或版本时保持其余删除历史不变。
  if (const auto it = object_state_map.find(hoid); it != object_state_map.end()) {
    std::map<version_t,bool>& versions = it->second;
    // 按精确版本删除，避免提前跳过下一代。
    if (const auto it2 = versions.find(version); it2 != versions.end()) {
      versions.erase(it2);
    }
    // 历史耗尽后查询将回到当前对象。
    if (versions.empty()) {
      object_state_map.erase(it);
    }
  }
  
  // Get the total number of versions for this object after the operation
  size_t total_versions = 0;
  if (const auto it = object_state_map.find(hoid); it != object_state_map.end()) {
    total_versions = it->second.size();
  }
  
  ldpp_dout(&dpp, 20) << __func__ << ": hoid=" << hoid
                      << " version=" << version
                      << " whiteout=" << whiteout
                      << " total_versions=" << total_versions
                      << dendl;
}

// 为日志前滚选择尚未裁剪的最早删除代。
std::pair<gen_t, bool> ECOmapJournal::get_generation(const hobject_t &hoid) const {
  // 只有存在未处理删除时才需要寻址历史对象。
  if (const auto it = object_state_map.find(hoid); it != object_state_map.end()) {
    if (const auto& versions = it->second; !versions.empty()) {
      // 有序表首项同时给出代号和是否需要核实对象存在。
      const auto& [gen, lost] = *versions.begin();
      return {gen, lost};
    }
  }
  // 没有待处理删除时使用当前对象，免做丢失删除检查。
  return {static_cast<gen_t>(ghobject_t::NO_GEN), false};
}

// 在已合并的互不重叠区间中只需检查一个候选段。
bool ec_omap::should_be_removed(
  const ECOmapJournal::RangeMapType &removed_ranges,
  const std::string_view key) {
  // 空集合不遮蔽任何存储键。
  if (removed_ranges.empty()) {
    return false;
  }
  
  // Find range that comes after this key
  // 查找严格大于目标键的起点，让同名起点留在左侧。
  auto it = removed_ranges.upper_bound(std::string(key));

  // If all ranges start after the key, it can't be in any range
  // 没有前驱说明目标键早于全部范围。
  if (it == removed_ranges.begin()) {
    return false;
  }

  // Go back to the previous range
  // 前驱是起点不大于目标键的最后一段。
  --it;
  // If this range contains the key, return true
  const auto& end_opt = it->second;
  // 无终点覆盖余下全部键，有限终点自身保留。
  if (!end_opt || key < *end_opt) {
    return true;
  }

  // No ranges contain the key, return false
  return false;
}

// 批量过滤存储结果，调用者随后可叠加更新后的点值。
void ec_omap::remove_keys_in_ranges(
  const ECOmapJournal::RangeMapType &removed_ranges,
  std::map<std::string, ceph::buffer::list> *out) {
  // 各段互不重叠，依次从有序结果中擦除。
  for (const auto& [start, end] : removed_ranges) {
    // 两端都取首个不小于边界的键，无上界则一直删到表尾。
    out->erase(out->lower_bound(start),
               end ? out->lower_bound(*end) : out->end());
  }
}
