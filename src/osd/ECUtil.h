// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <map>
#include <ostream>
#include <set>
#include <string>

#include "erasure-code/ErasureCodeInterface.h"
#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"
#include "include/encoding.h"
#include "common/interval_map.h"
#include "common/mini_flat_map.h"

#include "osd_types.h"

// Must be a power of 2.
// 优化路径按 4096 字节划分对齐单元，块大小另由条带布局决定。
static inline constexpr uint64_t EC_ALIGN_SIZE = 4096;
// 清掉低十二位可取得所在对齐单元的起点。
static inline constexpr uint64_t EC_ALIGN_MASK = ~(EC_ALIGN_SIZE - 1);

/// If someone wants these types, but not ExtentCache, move to another file
// 为区间映射提供缓冲链的裁切与拼接规则。
struct bl_split_merge {
  // 按区间内部的相对字节偏移截取子链。
  ceph::buffer::list split(
      uint64_t offset,
      uint64_t length,
      ceph::buffer::list &bl) const {
    ceph::buffer::list out;
    // 让子链引用原内容，保留未被覆盖的那段数据。
    out.substr_of(bl, offset, length);
    return out;
  }

  // 相邻范围即使底层内存不连续也能用链表表示。
  bool can_merge(const ceph::buffer::list &left, const ceph::buffer::list &right) const {
    return true;
  }

  // 先接管左段再移入右段，保持字节顺序。
  ceph::buffer::list merge(ceph::buffer::list &&left, ceph::buffer::list &&right) const {
    ceph::buffer::list bl{std::move(left)};
    bl.claim_append(right);
    return bl;
  }

  // 区间跨度取链中总字节数。
  uint64_t length(const ceph::buffer::list &b) const { return b.length(); }
};

// 只描述字节覆盖范围，供读写计划做集合运算。
using extent_set = interval_set<uint64_t, boost::container::flat_map, false>;
// 将各段字节范围与实际内容绑定，覆盖写时可拆分旧链。
using extent_map = interval_map<uint64_t, ceph::buffer::list, bl_split_merge,
                                boost::container::flat_map, true>;

/* Slice iterator.  This looks for contiguous buffers which are common
 * across all shards in the out_set.
 *
 * It is a template, but essentially:
 * K must a key suitable for a mini_flat_map.
 * T must be either an extent map or a reference to an extent map.
 */
// 沿单片偏移同时扫描各片，在任一缓冲边界切开供插件处理。
class slice_iterator {
  // 借用原分片表，输出指针直接指向其中待写入的内存。
  mini_flat_map<shard_id_t, extent_map> &input;
  // 本次交给调用者的切片起点，以单片字节计。
  uint64_t offset = std::numeric_limits<uint64_t>::max();
  // 本轮各输入和输出视图共用的字节数。
  uint64_t length = std::numeric_limits<uint64_t>::max();
  // 下一次扫描起点，初始化时取所有首段的最小偏移。
  uint64_t start = std::numeric_limits<uint64_t>::max();
  // 当前候选切片的排他终点，遇到更近的边界就收缩。
  uint64_t end = std::numeric_limits<uint64_t>::max();
  // 每片同时保存所在区间和链内位置，允许各片独立跨段。
  shard_id_map<std::pair<extent_map::iterator,
                         bufferlist::iterator>> iters;
  // 当前切片可供插件读取的分片视图。
  shard_id_map<bufferptr> in;
  // 当前切片待插件填充的分片视图。
  shard_id_map<bufferptr> out;
  // 调用者指定的目标片集合决定同一缓冲区的读写角色。
  const shard_id_set &out_set;
  // 非空指针开启零页复用，当前扫描按指针是否存在判断。
  const shard_id_set *dedup_set;
  // 借用调用者的日志上下文记录切片位置。
  DoutPrefixProvider *dpp;

  /* zero dedup is used by the slice iterator to detect zero buffers and replace
   * them with the dedup'd zero buffer. It keeps a replacement buffer which
   * once full (bl.length() == len) can be used to swap out the input buffer.
   */
  // 为一个原区间累积替换链，收齐后才能整体覆盖。
  struct zeros {
    // 原区间在该片内的字节起点。
    uint64_t off;
    // 替换链需要达到的完整区间长度。
    uint64_t len;
    // 按扫描顺序拼入共享零段和原数据视图。
    bufferlist bl;

    // 从待替换区间的边界开始记账。
    zeros(uint64_t _off, uint64_t _len) : off(_off), len(_len) {}

    // 检查本次切片内完整对齐的零页，返回原区间是否已收齐。
    bool dedup(bufferptr &bp) {
      // 未对齐的首段先按普通数据保留。
      bool is_zeros = false;
      uint64_t bp_len = bp.length();
      // 记录尚未追加到替换链的连续段起点。
      uint64_t off = 0;
      char *c_str = bp.c_str();
      // Skip any non-aligned chunk.
      const uint64_t c_addr = (uintptr_t)c_str;
      // 先越过内存地址到下一对齐边界之间的前缀。
      uint64_t analysed = p2roundup(c_addr, EC_ALIGN_SIZE) - c_addr;

      // 逐个对齐单元检查，相邻同类页面合并成一段。
      while (off + analysed <= bp_len) {
        bool new_is_zeros;
        // 剩余不足一页时按普通数据收尾，避免越界探测。
        if (bp_len - off - analysed < EC_ALIGN_SIZE) {
          new_is_zeros = false;
        } else {
          // 只有整页字节全零才可改用零缓冲。
          new_is_zeros = mem_is_zero(c_str + off + analysed, EC_ALIGN_SIZE);
        }
        // 页面类型改变时先提交已经扫描完的前一段。
        if (new_is_zeros != is_zeros && analysed) {
          // 连续零页用零缓冲表示。
          if (is_zeros) {
            bl.append_zero2(analysed);
          } else {
            // 普通段继续引用原切片对应的内存。
            bl.append(bufferptr(bp, off, analysed));
          }
          // 从当前页重新累计下一段的长度。
          off += analysed;
          analysed = 0;
        }
        is_zeros = new_is_zeros;
        analysed += EC_ALIGN_SIZE;
      }
      // 循环退出后补上尚未提交的最后一段。
      if (is_zeros) {
        bl.append_zero2(bp_len - off);
      } else {
        bl.append(bufferptr(bp, off, bp_len - off));
      }

      // 跨切片累积到原区间长度才允许回填。
      return bl.length() == len;
    }
  };

  // 仅启用零页复用时为各片维护替换进度。
  std::optional<shard_id_map<zeros>> zeros;

  // 利用上轮插件已经写好的内容更新原分片表。
  void zeros_dedup() {
    // 逐片检查本轮是否取得了可分析的视图。
    for (auto &&[shard, _zeros] : *zeros) {

      // 没有覆盖当前切片的分片保留此前进度。
      if (!out.contains(shard) && !in.contains(shard)) {
        continue;
      }

      // 目标片使用刚写出的数据，其余片使用输入视图。
      bufferptr &bp = out.contains(shard) ? out.at(shard) : in.at(shard);
      // 只有完整区间已重组才替换原链。
      if (_zeros.dedup(bp)) {
        ldpp_dout(dpp, 20) << __func__ << ": overwrite input[" << shard << "]="
                           << _zeros.off << "~" << _zeros.len
                           << " with bl=" << _zeros.bl << dendl;
        // 按原起点和长度写回，保持区间坐标不变。
        input.at(shard).insert(_zeros.off, _zeros.len, _zeros.bl);
        // 移除已完成的累积状态。
        zeros->erase(shard);
      }
    }
  }

  // 先收尾上一轮，再找出下一个有输出的连续切片。
  void advance() {
    // 复用零页必须早于清空上轮输入输出视图。
    if (dedup_set) {
      zeros_dedup();
    }
    // 丢弃上轮视图，重置本轮起点和候选终点。
    in.clear();
    out.clear();
    offset = start;
    end = std::numeric_limits<uint64_t>::max();

    // 所有片都已耗尽时保留空视图作为结束标志。
    if (iters.empty()) {
      return;
    }

    // First we find the last buffer in the list
    // 首遍扫描找最近的区间起点或底层连续缓冲终点。
    for (auto &&[shard, iters] : iters) {
      auto &&[emap_iter, bl_iter] = iters;
      // 区间起点加上链内进度才是当前单片偏移。
      uint64_t iter_offset = emap_iter.get_off() + bl_iter.get_off();
      // 已消费的位置不能落在本轮起点之前。
      ceph_assert(iter_offset >= start);
      // If this iterator is after the current offset, then we will ignore
      // it for this buffer ptr. The end must move to or before this point.
      // 后起的分片在本轮留空，到它开始时必须重新划分切片。
      if (iter_offset > start && iter_offset < end) {
        end = iter_offset;
        continue;
      }

      // 同一段链也可能由多块内存组成，切片不能越过当前指针末端。
      uint64_t iter_end = iter_offset + bl_iter.get_current_ptr().length();
      if (iter_end < end) {
        end = iter_end;
      }
    }

    // 第二遍按刚确定的公共长度取视图并推进每片游标。
    for (auto &&iter = iters.begin(); iter != iters.end();) {
      auto shard = iter->first;
      auto &&[emap_iter, bl_iter] = iter->second;
      uint64_t iter_offset = emap_iter.get_off() + bl_iter.get_off();
      // 延迟到本轮访问完成再删除已耗尽的游标。
      bool erase = false;

      // Ignore any blank buffers.
      // 只有当前有数据的片参与，后起的片保持原位。
      if (iter_offset == start) {
        ceph_assert(iter_offset == start);

        // Create a new buffer pointer for the result. We don't want the client
        // manipulating the ptr.
        // 目标片提供可写视图，其余片作为插件输入。
        if (out_set.contains(shard)) {
          ldpp_dout(dpp, 20) << __func__ << " out[" << shard << "]="
                             << start << "~" << (end - start)
                             << dendl;
          // 限制视图长度，避免插件写到下一切片。
          out.emplace(
            shard, bufferptr(bl_iter.get_current_ptr(), 0, end - start));
        } else {
          ldpp_dout(dpp, 20) << __func__ << " in[" << shard << "]="
                   << start << "~" << (end - start)
                   << dendl;
          // 输入也截成同样长度，使各片字节位置一一对应。
          in.emplace(
            shard, bufferptr(bl_iter.get_current_ptr(), 0, end - start));
        }

        // Now we need to move on the iterators.
        // 仅推进实际参与这一轮的分片。
        bl_iter += end - start;

        // If we have reached the end of the extent, we need to move that on too.
        // 链内字节耗尽后才切换到下一段区间。
        if (bl_iter == emap_iter.get_val().end()) {
          // NOTE: Despite appearances, the following is happening BEFORE
          // the caller gets to use the buffer pointers (since the in/out is
          // set a few lines above).  This means that the caller must not
          // check the CRC.
          // 输出可能被原地改写，交给调用者前先使旧校验缓存失效。
          if (out_set.contains(shard)) {
            invalidate_crcs(shard);
          }
          // 转向同一分片的下一段，允许中间存在空洞。
          ++emap_iter;
          // 没有下一段时标记移除，当前视图仍供本轮使用。
          if (emap_iter == input[shard].end()) {
            erase = true;
          } else {
            // 新区间的链内偏移从零开始。
            iters.at(shard).second = emap_iter.get_val().begin();
            // 启用复用时登记下一区间的替换范围。
            if (zeros) {
              zeros->emplace(shard, emap_iter.get_off(), emap_iter.get_len());
            }
          }
        }
      } else {
        // 未参与的游标只能位于更靠后的偏移。
        ceph_assert(iter_offset > start);
      }

      // 删除时接住返回的后继，避免漏掉相邻分片。
      if (erase) {
        iter = iters.erase(iter);
      } else {
        ++iter;
      }
    }

    // We can now move the offset on.
    // 保存本轮长度，并把排他终点作为下一轮起点。
    length = end - start;
    start = end;

    /* This can arise in two ways:
     * 1. We can generate an empty buffer out of a gap, so just skip over.
     * 2. Only the inputs contain any interesting data.  We don't need
     *    to perform a decode/encode on a slice in that case.
     */
    // 空洞和只有输入的范围都无需调用插件，继续寻找目标。
    if (out.empty()) {
      advance();
    }
  }

  // 使输出链共享的底层缓冲不再沿用改写前的校验值。
  void invalidate_crcs(shard_id_t shard) {
    bufferlist bl = iters.at(shard).first.get_val();
    bl.invalidate_crc();
  }

public:
  // 借用分片表和输出集合，构造时直接定位到首个有效切片。
  slice_iterator(
      mini_flat_map<shard_id_t, extent_map> &_input,
      const shard_id_set &out_set,
      DoutPrefixProvider *_dpp,
      const shard_id_set *dedup_set) :
    input(_input),
    iters(input.max_size()),
    in(input.max_size()),
    out(input.max_size()),
    out_set(out_set),
    dedup_set(dedup_set),
    dpp(_dpp) {

    // 开启零页复用时按分片容量创建状态表。
    if (dedup_set) {
      zeros.emplace(input.max_size());
    }

    // 每个已登记分片须有首段，分别初始化区间和链内游标。
    for (auto &&[shard, emap] : input) {
      auto emap_iter = emap.begin();
      auto bl_iter = emap_iter.get_val().begin();
      // 从首段起累计可替换内容。
      if (zeros) {
        zeros->emplace(shard, emap_iter.get_off(), emap_iter.get_len());
      }
      // 将两级游标按实际分片号配对保存。
      auto p = std::make_pair(std::move(emap_iter), std::move(bl_iter));
      iters.emplace(shard, std::move(p));

      // 以最早出现数据的分片作为扫描起点。
      if (emap_iter.get_off() < start) {
        start = emap_iter.get_off();
      }
    }

    // 首次取值前完成边界计算并跳过无输出范围。
    advance();
  }

  // 返回本轮供插件读取的视图表。
  shard_id_map<bufferptr> &get_in_bufferptrs() { return in; }
  // 返回本轮供插件原地写入的视图表。
  shard_id_map<bufferptr> &get_out_bufferptrs() { return out; }
  // 取得本轮单片字节起点。
  uint64_t get_offset() const { return offset; }
  // 取得本轮共同的连续字节数。
  uint64_t get_length() const { return length; }
  // 两张表均为空表示再无切片可交付。
  bool is_end() const { return in.empty() && out.empty(); }

  // 检查所有视图的内存首尾是否同时满足四千零九十六字节对齐。
  bool is_page_aligned() const {
    // 任一输入地址或排他终点未对齐就需要调用方另行处理。
    for (auto &&[_, ptr] : in) {
      uintptr_t p = (uintptr_t)ptr.c_str();
      if (p & ~EC_ALIGN_MASK) return false;
      if ((p + ptr.length()) & ~EC_ALIGN_MASK) return false;
    }

    // 输出同样检查两端，不能只看切片的逻辑偏移。
    for (auto &&[_, ptr] : out) {
      uintptr_t p = (uintptr_t)ptr.c_str();
      if (p & ~EC_ALIGN_MASK) return false;
      if ((p + ptr.length()) & ~EC_ALIGN_MASK) return false;
    }

    // 全部视图通过检查才可按对齐缓冲使用。
    return true;
  }

  // 消费本轮视图后推进，最后一次推进也会执行零页收尾。
  slice_iterator &operator++() {
    advance();
    return *this;
  }
};

namespace ECUtil {
// 前置声明带内容的分片表，供布局接口直接分发对象数据。
class shard_extent_map_t;

// 表示每个分片要读、写或补齐的字节区间，不持有数据。
struct shard_extent_set_t {
  // The following boilerplate is just to make this look like a map.
  // 键为实际分片号，值为该片自身坐标中的范围集合。
  shard_id_map<extent_set> map;

  // 按可寻址分片数预留容量，初始没有已登记分片。
  shard_extent_set_t(short max_shards) : map(max_shards) {}

  // 只检查分片键是否存在，不校验区间覆盖。
  bool contains(shard_id_t shard) const { return map.contains(shard); }
  // 没有任何分片条目才返回真。
  bool empty() const { return map.empty(); }
  // 整体交换两组范围的归属。
  void swap(shard_extent_set_t &other) noexcept { map.swap(other.map); }
  // 丢弃全部分片的范围记录。
  void clear() { map.clear(); }
  // 按分片号删除整组范围。
  auto erase(shard_id_t shard) {
    // 删除前确认分片号未超过布局容量。
    ceph_assert(shard < shard_id_t(map.max_size()));
    return map.erase(shard);
  }

  // 迭代中删除当前项并返回后继。
  auto erase(shard_id_map<extent_set>::iterator &iter) {
    return map.erase(iter);
  }

  // 从所有分片扣除同一单片字节范围。
  void erase_stripe(uint64_t offset, uint64_t length) {
    // 逐片删除交叠部分，保留范围外的区间。
    for (auto it = map.begin(); it != map.end();) {
      it->second.erase(offset, length);
      // 最后一段被删光时一起移除键，避免误认为该片仍有请求。
      if (it->second.empty()) it = map.erase(it);
      else ++it;
    }
  }

  // 只读遍历已登记分片。
  auto begin() const { return map.cbegin(); }
  // 允许调用者逐片调整区间。
  auto begin() { return map.begin(); }
  // 标记只读遍历的末端。
  auto end() const { return map.cend(); }
  // 标记可修改遍历的末端。
  auto end() { return map.end(); }

  // 将现成的区间集合移入对应分片。
  void emplace(shard_id_t shard, extent_set &&set) {
    map.emplace(shard, std::move(set));
  }

  // 返回已登记的分片数，空闲槽不计入。
  size_t shard_count() const { return map.size(); }
  // 取得已有分片的可写区间引用。
  extent_set &at(shard_id_t shard) { return map.at(shard); }
  // 只读访问已登记分片，缺键不会自动创建。
  const extent_set &at(shard_id_t shard) const { return map.at(shard); }

  // 取出可独立修改的范围副本。
  extent_set get(shard_id_t shard) const {
    // 缺片按空集返回，原表不增加条目。
    if (!map.contains(shard)) {
      return extent_set();
    }
    return at(shard);
  }

  // 按需创建空集，便于累加同一片的多个范围。
  extent_set &operator[](shard_id_t shard) { return map[shard]; }

  // 比较分片键及其各自的完整区间集合。
  bool operator==(shard_extent_set_t const &other) const {
    return map == other.map;
  }

  friend std::ostream &operator<<(std::ostream &lhs,
                                  const shard_extent_set_t &rhs) {
    lhs << rhs.map;
    return lhs;
  }

  // 在已有集合上累加所有分片触及的单片位置。
  void get_extent_superset(extent_set &eset) const {
    // 不保留片号，同一偏移仅在并集中出现一次。
    for (auto &&[_, e] : map) {
      eset.union_of(e);
    }
  }

  // 从空集开始计算所有片的覆盖并集。
  extent_set get_extent_superset() const {
    extent_set eset;
    get_extent_superset(eset);
    return eset;
  }

  /* Return the extent set which is common across all populated shards. */
  // 只在已登记分片间求公共范围，缺席的分片不参与。
  extent_set get_extent_common_set() const {
    extent_set eset;
    bool first = true;
    // 遍历时维护到当前分片为止的交集。
    for (auto &&[_, e] : map) {
      // 用第一片初始化，避免直接与空集相交。
      if (first) {
        eset.insert(e);
        first = false;
      } else {
        // 后续每片只能缩小公共范围。
        eset.intersection_of(e);
      }
    }
    return eset;
  }

  // 将各片的区间分别按指定字节粒度对齐。
  void align(uint64_t a) {
    for (auto &&[_, e] : map) {
      e.align(a);
    }
  }

  // 返回布局容量，供按编号扫描所有可能的片。
  size_t get_max_shards() const { return map.max_size(); }

  // 逐片扣除对方覆盖的范围。
  void subtract(const shard_extent_set_t &set);
  // 只保留双方在同一片上共同覆盖的范围。
  void intersection_of(const shard_extent_set_t &set);
  // 将对方的区间按分片并入当前集合。
  void insert(const shard_extent_set_t &set);

  /** return the sum of extent_set.size */
  // 汇总实际覆盖的字节数，跨片重合的偏移分别计数。
  uint64_t size() const {
    uint64_t size = 0;
    // 每片累加所有区间长度，空洞不计入。
    for (auto &&[_, e] : map) {
      size += e.size();
    }

    return size;
  }

  // 将已登记的分片号写入调用方的位集合。
  void populate_shard_id_set(shard_id_set &set) const {
    map.populate_bitset_set(set);
  }

  // 返回供选择读源或目标片使用的分片集合。
  shard_id_set get_shard_id_set() const {
    shard_id_set r;
    map.populate_bitset_set(r);
    return r;
  }
};

// 将字节位置向上对齐到四千零九十六字节边界，已对齐时不动。
inline uint64_t align_next(uint64_t val) {
  return p2roundup(val, EC_ALIGN_SIZE);
}

// 取不超过给定位置的最近对齐边界。
inline uint64_t align_prev(uint64_t val) {
  return p2align(val, EC_ALIGN_SIZE);
}

// 集中保存条带布局、插件能力和池策略，负责对象与分片坐标换算。
class stripe_info_t {
  friend class shard_extent_map_t;

  // 一个条带中所有数据块合计的对象字节数。
  const uint64_t stripe_width;
  // 缓存插件支持的优化位，各项能力独立判断。
  const uint64_t plugin_flags;
  // 单个分片在一条带内的字节跨度。
  const uint64_t chunk_size;
  // 借用池配置查询覆盖写、优化开关及分区布局。
  const pg_pool_t *pool;
  // 每条带承载对象内容的数据块数。
  const unsigned int k;
  // Can be calculated with a division from above. Better to cache.
  // 每条带额外生成的校验块数。
  const unsigned int m;
  // 按原始块号索引区内实际分片号。
  const std::vector<shard_id_t> chunk_mapping;
  // 按区内分片号反查编码顺序。
  const std::vector<raw_shard_id_t> chunk_mapping_reverse;
  // 映射后承载对象字节的分片集合。
  const shard_id_set data_shards;
  // 映射后承载冗余信息的分片集合。
  const shard_id_set parity_shards;
  // 一个区内全部数据片和校验片的编号。
  const shard_id_set all_shards;

private:
  // 按非空输出参数选择生成分片范围、跨片并集或拆分后的缓冲链。
  void ro_range_to_shards(
      uint64_t ro_offset,
      uint64_t ro_size,
      ECUtil::shard_extent_set_t *shard_extent_set,
      extent_set *extent_superset,
      buffer::list *bl,
      shard_extent_map_t *shard_extent_map) const;

  // 补齐插件未明确给出的布局尾项。
  static std::vector<shard_id_t> complete_chunk_mapping(
      const std::vector<shard_id_t> &_chunk_mapping, unsigned int n) {
    unsigned int size = (int)_chunk_mapping.size();
    std::vector<shard_id_t> chunk_mapping(n);
    // 对每个原始块号确定唯一的正向表项。
    for (unsigned int i = 0; i < n; i++) {
      // 给出的排列优先，缺省位置以原始序号直接寻址。
      if (size > i) {
        chunk_mapping.at(i) = _chunk_mapping.at(i);
      } else {
        chunk_mapping.at(i) = static_cast<int>(i);
      }
    }
    return chunk_mapping;
  }

  // 反转正向表，使读回的实际分片可以还原编码角色。
  static std::vector<raw_shard_id_t> reverse_chunk_mapping(
      const std::vector<shard_id_t> &chunk_mapping) {
    size_t size = chunk_mapping.size();
    std::vector<raw_shard_id_t> reverse(size);
    // 记录已占用的分片号以识别冲突。
    shard_id_set used;
    // 逐一把原始块号写入目标分片对应的反查槽。
    for (raw_shard_id_t raw_shard; raw_shard < size; ++raw_shard) {
      shard_id_t shard = chunk_mapping[int(raw_shard)];
      // Mapping must be a bijection and a permutation
      // 重复目标会让同一片承担两个角色，必须在建表时拒绝。
      ceph_assert(!used.contains(shard));
      used.insert(shard);
      reverse.at(int(shard)) = raw_shard;
    }
    return reverse;
  }

  // 把一段连续的原始块号转换成实际分片集合。
  static shard_id_set calc_shards(raw_shard_id_t start,
                                  int count,
                                  const std::vector<shard_id_t> &chunk_mapping) {
    shard_id_set data_shards;
    // 从指定起点取给定数量的块，映射后的编号可以不连续。
    for (raw_shard_id_t raw_shard = start;
         raw_shard < int(start) + count;
         ++raw_shard) {
      shard_id_t shard = chunk_mapping[int(raw_shard)];
      data_shards.insert(shard);
    }
    return data_shards;
  }

  // 完整排列覆盖从零开始的所有区内编号。
  static shard_id_set calc_all_shards(int k_plus_m) {
    shard_id_set all_shards;
    all_shards.insert_range(shard_id_t(), k_plus_m);
    return all_shards;
  }

public:
  // 由编码插件和池建立实际读写使用的布局。
  stripe_info_t(const ErasureCodeInterfaceRef &ec_impl, const pg_pool_t *pool,
                uint64_t stripe_width
    )
    : stripe_width(stripe_width),
      // 缓存插件能力，再按数据块数均分条带宽度。
      plugin_flags(ec_impl->get_supported_optimizations()),
      chunk_size(stripe_width / ec_impl->get_data_chunk_count()),
      pool(pool),
      k(ec_impl->get_data_chunk_count()),
      m(ec_impl->get_coding_chunk_count()),
      // 先补齐排列再建反查表，数据片与校验片都沿用该排列。
      chunk_mapping(
        complete_chunk_mapping(ec_impl->get_chunk_mapping(), k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)),
      // 原始编号以 k 为界，映射后用集合判断角色。
      data_shards(calc_shards(raw_shard_id_t(), k, chunk_mapping)),
      parity_shards(calc_shards(raw_shard_id_t(k), m, chunk_mapping)),
      all_shards(calc_all_shards(k + m)) {
    // 非零条带必须恰好分成 k 个等长块。
    ceph_assert(stripe_width != 0);
    ceph_assert(stripe_width % k == 0);
  }

  // Simpler constructors for unit tests
  stripe_info_t(unsigned int k, unsigned int m, uint64_t stripe_width)
    : stripe_width(stripe_width),
      plugin_flags(0xFFFFFFFFFFFFFFFFul),
      // Everything enabled for test harnesses.
      chunk_size(stripe_width / k),
      pool(nullptr),
      k(k),
      m(m),
      chunk_mapping(complete_chunk_mapping(std::vector<shard_id_t>(), k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)),
      data_shards(calc_shards(raw_shard_id_t(), k, chunk_mapping)),
      parity_shards(calc_shards(raw_shard_id_t(k), m, chunk_mapping)),
      all_shards(calc_all_shards(k + m)) {
    ceph_assert(stripe_width != 0);
    ceph_assert(stripe_width % k == 0);
  }

  stripe_info_t(unsigned int k, unsigned int m, uint64_t stripe_width,
                const std::vector<shard_id_t> &_chunk_mapping)
    : stripe_width(stripe_width),
      plugin_flags(0xFFFFFFFFFFFFFFFFul),
      // Everything enabled for test harnesses.
      chunk_size(stripe_width / k),
      pool(nullptr),
      k(k),
      m(m),
      chunk_mapping(complete_chunk_mapping(_chunk_mapping, k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)),
      data_shards(calc_shards(raw_shard_id_t(), k, chunk_mapping)),
      parity_shards(calc_shards(raw_shard_id_t(k), m, chunk_mapping)),
      all_shards(calc_all_shards(k + m)) {
    ceph_assert(stripe_width != 0);
    ceph_assert(stripe_width % k == 0);
  }

  stripe_info_t(unsigned int k, unsigned int m, uint64_t stripe_width,
                const pg_pool_t *pool, const std::vector<shard_id_t> &_chunk_mapping)
    : stripe_width(stripe_width),
      plugin_flags(0xFFFFFFFFFFFFFFFFul),
      // Everything enabled for test harnesses.
      chunk_size(stripe_width / k),
      pool(pool),
      k(k),
      m(m),
      chunk_mapping(complete_chunk_mapping(_chunk_mapping, k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)),
      data_shards(calc_shards(raw_shard_id_t(), k, chunk_mapping)),
      parity_shards(calc_shards(raw_shard_id_t(k), m, chunk_mapping)),
      all_shards(calc_all_shards(k + m)) {
    ceph_assert(stripe_width != 0);
    ceph_assert(stripe_width % k == 0);
  }

  stripe_info_t(unsigned int k, unsigned int m, uint64_t stripe_width,
                const pg_pool_t *pool)
    : stripe_width(stripe_width),
      plugin_flags(0xFFFFFFFFFFFFFFFFul),
      // Everything enabled for test harnesses.
      chunk_size(stripe_width / k),
      pool(pool),
      k(k),
      m(m),
      chunk_mapping(complete_chunk_mapping(std::vector<shard_id_t>(), k + m)),
      chunk_mapping_reverse(reverse_chunk_mapping(chunk_mapping)),
      data_shards(calc_shards(raw_shard_id_t(), k, chunk_mapping)),
      parity_shards(calc_shards(raw_shard_id_t(k), m, chunk_mapping)),
      all_shards(calc_all_shards(k + m)) {
    ceph_assert(stripe_width != 0);
    ceph_assert(stripe_width % k == 0);
  }

  // 计算给定对象长度在指定分片上需要的对齐字节数。
  uint64_t object_size_to_shard_size(const uint64_t size, shard_id_t shard) const {
    // 拆出末条带余量，完整条带在每片所占字节数相同。
    uint64_t remainder = size % get_stripe_width();
    uint64_t shard_size = (size - remainder) / k;
    // 用原始顺序判断末条带的数据落到哪一片。
    raw_shard_id_t raw_shard = get_raw_shard(shard);
    // 校验要覆盖最远的单片位置，因此按首数据片计算尾长。
    if (raw_shard >= get_k()) {
      // coding parity shards have same size as data shard 0
      raw_shard = 0;
    }
    // 末条带尚未到达该块时无需增加当前片长度。
    if (remainder > uint64_t(raw_shard) * get_chunk_size()) {
      // 扣掉本块之前的对象字节，剩余最多计入一块。
      remainder -= uint64_t(raw_shard) * get_chunk_size();
      if (remainder > get_chunk_size()) {
        remainder = get_chunk_size();
      }
      shard_size += remainder;
    }
    // 最后才把单片总长向上补到对齐边界。
    return align_next(shard_size);
  }

  // 计算对象前缀在指定原始数据片中已占用的字节数。
  uint64_t ro_offset_to_shard_offset(uint64_t ro_offset,
                                     const raw_shard_id_t raw_shard) const {
    // 完整条带贡献固定长度，再定位尾条带中的当前块。
    uint64_t full_stripes = (ro_offset / stripe_width) * chunk_size;
    int offset_shard = (ro_offset / chunk_size) % k;

    // 正好落在该片时只计块内前缀。
    if (int(raw_shard) == offset_shard) {
      return full_stripes + ro_offset % chunk_size;
    }
    // 排在当前块之前的片已贡献完整一块。
    if (raw_shard < offset_shard) {
      return full_stripes + chunk_size;
    }
    // 排在后面的片尚未贡献末条带数据。
    return full_stripes;
  }

  /**
   * Return raw_shard's data within the ro range as {shard offset, length}.
   * The length is zero if the range holds none of raw_shard's data.
   */
  // 把对象半开区间投影到单个原始数据片，返回起点和长度。
  std::pair<uint64_t, uint64_t> ro_range_to_shard_range(
      uint64_t ro_offset, uint64_t ro_size, raw_shard_id_t raw_shard) const {
    // 校验片和超出数据片范围的编号没有直接对应的对象字节。
    if (unsigned(int(raw_shard)) >= k) {
      return {0, 0};
    }
    // 两端分别按前缀换算，再相减得出该片实际覆盖长度。
    uint64_t start = ro_offset_to_shard_offset(ro_offset, raw_shard);
    uint64_t end = ro_offset_to_shard_offset(ro_offset + ro_size, raw_shard);
    return {start, end - start};
  }

  /**
   * Return true if shard does not require metadata updates
   */
  // 由池判定该片是否属于无需更新元数据的非主分片。
  bool is_nonprimary_shard(const shard_id_t shard) const {
    return pool->is_nonprimary_shard(shard);
  }

  // 查询池是否允许纠删码覆盖写。
  bool supports_ec_overwrites() const {
    return pool->allows_ecoverwrites();
  }

  // 查询池是否启用优化后端，与各插件能力位分开判断。
  bool supports_ec_optimisations() const {
    return pool->allows_ecoptimizations();
  }

  // 检查插件是否要求以子块描述修复输入。
  bool supports_sub_chunks() const {
    return (plugin_flags &
      ErasureCodeInterface::FLAG_EC_PLUGIN_REQUIRE_SUB_CHUNKS) != 0;
  }

  // 判断插件是否声明支持局部读取。
  bool supports_partial_reads() const {
    return (plugin_flags &
      ErasureCodeInterface::FLAG_EC_PLUGIN_PARTIAL_READ_OPTIMIZATION) != 0;
  }

  // 判断写计划能否利用插件的局部写能力。
  bool supports_partial_writes() const {
    return (plugin_flags &
      ErasureCodeInterface::FLAG_EC_PLUGIN_PARTIAL_WRITE_OPTIMIZATION) != 0;
  }

  // 判断插件是否提供增量更新校验块的能力。
  bool supports_parity_delta_writes() const {
    return (plugin_flags &
      ErasureCodeInterface::FLAG_EC_PLUGIN_PARITY_DELTA_OPTIMIZATION) != 0;
  }

  // 判断插件能否在编解码中处理校验和。
  bool supports_encode_decode_crcs() const {
    return (plugin_flags &
            ErasureCodeInterface::FLAG_EC_PLUGIN_CRC_ENCODE_DECODE_SUPPORT) != 0;
  }

  // 查询插件的直接读取能力位。
  bool supports_direct_reads() const {
    return (plugin_flags &
            ErasureCodeInterface::FLAG_EC_PLUGIN_DIRECT_READS) != 0;
  }

  // 返回整条带的逻辑字节长度。
  uint64_t get_stripe_width() const {
    return stripe_width;
  }

  // 返回每条带在单片中的块长度。
  uint64_t get_chunk_size() const {
    return chunk_size;
  }

  // 取得冗余块数量。
  unsigned int get_m() const {
    return m;
  }

  // 取得参与逻辑条带排列的数据块数量。
  unsigned int get_k() const {
    return k;
  }

  // 取得一个区的分片总数，也是跨区编号步长。
  unsigned int get_k_plus_m() const {
    return k + m;
  }

  // 分区数量取自实际池配置，要求池指针有效。
  unsigned int get_num_zones() const {
    ceph_assert(pool);
    return pool->get_num_zones();
  }

  // 将编码顺序中的块号映射到区内片号。
  const shard_id_t get_shard(const raw_shard_id_t raw_shard) const {
    return chunk_mapping[int(raw_shard)];
  }

  // 先消除分区偏移，再查反向排列。
  raw_shard_id_t get_raw_shard(shard_id_t shard) const {
    return chunk_mapping_reverse.at((int)get_rel_shard(shard));
  }

  // Get the relative shard (shard ID relative to zone 0)
  // For absolute shard ID = rel_shard + zone * (k+m)
  // 把绝对分片号折回零号区的对应位置。
  shard_id_t get_rel_shard(shard_id_t shard) const {
    int k_plus_m = get_k_plus_m();
    // Fast path for common case (id < k+m), also handles negative shards
    // 零号区的编号和负哨兵直接保留。
    if (std::cmp_less(shard.id, k_plus_m)) {
      return shard;
    }
    // Modern compilers optimize % well on recent CPUs
    // 跨区编号按每区片数取余。
    return shard_id_t(shard.id % k_plus_m);
  }

  // Get the zone number for a shard
  // 求绝对分片号所在的区号。
  int get_shard_zone(shard_id_t shard) const {
    int k_plus_m = get_k_plus_m();
    // Fast path for common case (id < k+m)
    // 编号小于一个区的跨度时直接返回零。
    if (std::cmp_less(shard.id, k_plus_m)) {
      return 0;
    }
    // Modern compilers optimize / well on recent CPUs
    return shard.id / k_plus_m;
  }

  // Get both the relative shard and zone
  // For absolute shard ID = rel_shard + zone * (k+m)
  // 同时返回区内片号和所在区号。
  std::pair<shard_id_t, int> get_rel_shard_and_zone(shard_id_t shard) const {
    int k_plus_m = get_k_plus_m();
    // Fast path for common case (id < k+m), also handles negative shards
    // 首区或负编号保持原值并配上零号区。
    if (std::cmp_less(shard.id, k_plus_m)) {
      return std::make_pair(shard, 0);
    }
    // Modern compilers optimize % and / well on recent CPUs
    // 余数定位区内分片，商确定分区。
    return std::make_pair(shard_id_t(shard.id % k_plus_m), shard.id / k_plus_m);
  }

  // 为区内编号加上完整分区的跨度，得到绝对编号。
  shard_id_t get_abs_shard(shard_id_t rel_shard, int zone) const {
    return shard_id_t(rel_shard.id + zone * get_k_plus_m());
  }

  // 将多区可用片折叠为区内可用片集合。
  shard_id_set zones_or(shard_id_set in) const {
    shard_id_set out;
    shard_id_set mask;
    // 低位掩码每次只选出一个区。
    mask.insert_range(shard_id_t(0), get_k_plus_m());

    // 每轮合并当前区，再把下一区移到低位，直到没有置位的片。
    while (!in.empty()) {
      out |= (in & mask);
      in >>= get_k_plus_m();
    }

    return out;
  }

  /* Return a "span" - which can be iterated over */
  // 取得按插件排列确定的数据片集合。
  auto get_data_shards() const {
    return data_shards;
  }

  // CRCs only survive XOR, so they can be checked through the code only
  // with every data shard and the first parity shard, which is their XOR.
  // 只有全部数据片和编号为 k 的片都在场才允许此项异或校验。
  bool can_check_crcs(const shard_id_set &shards) const {
    return shards.includes(data_shards) && shards.contains(shard_id_t(k));
  }

  // 取得编码时需要填充的校验片集合。
  auto get_parity_shards() const {
    return parity_shards;
  }

  // 取得单区内所有可寻址的分片。
  auto get_all_shards() const {
    return all_shards;
  }


  // 将对象起点向下取到条带边界，返回对应单片偏移。
  uint64_t ro_offset_to_prev_chunk_offset(uint64_t offset) const {
    return (offset / stripe_width) * chunk_size;
  }

  // 将对象终点向上取到条带边界，返回对应单片偏移。
  uint64_t ro_offset_to_next_chunk_offset(uint64_t offset) const {
    return ((offset + stripe_width - 1) / stripe_width) * chunk_size;
  }

  // 返回所在条带的对象起点。
  uint64_t ro_offset_to_prev_stripe_ro_offset(uint64_t offset) const {
    return offset - (offset % stripe_width);
  }

  // 取不小于当前位置的条带边界，结果仍在对象坐标中。
  uint64_t ro_offset_to_next_stripe_ro_offset(uint64_t offset) const {
    return ((offset % stripe_width)
              ? (offset - (offset % stripe_width) + stripe_width)
              : offset);
  }

  // 对已对齐的对象位置直接按条带数换算单片偏移。
  uint64_t aligned_ro_offset_to_chunk_offset(uint64_t offset) const {
    ceph_assert(offset % stripe_width == 0);
    return (offset / stripe_width) * chunk_size;
  }

  // 允许输入落在任意完整块边界，结果回退到该条带的单片起点。
  uint64_t chunk_aligned_ro_offset_to_chunk_offset(uint64_t offset) const {
    [[maybe_unused]] const auto residue_in_stripe = offset % stripe_width;
    // 块内偏移无法用这个只保留整条带数的接口表示。
    ceph_assert(residue_in_stripe % chunk_size == 0);
    ceph_assert(stripe_width % chunk_size == 0);
    // this rounds down
    return (offset / stripe_width) * chunk_size;
  }

  // 按覆盖的条带数向上换算每片所需长度。
  uint64_t chunk_aligned_ro_length_to_shard_length(uint64_t len) const {
    // this rounds up
    return ((len + stripe_width - 1) / stripe_width) * chunk_size;
  }

  // 将数据片中的字节定位回对象中的条带、块号和块内位置。
  uint64_t shard_offset_to_ro_offset(shard_id_t shard, uint64_t offset) const {
    // 先恢复原始块号，避免把插件排列误当成对象顺序。
    raw_shard_id_t raw_shard = get_raw_shard(shard);
    uint64_t stripes = (offset / chunk_size);
    uint64_t chunk_offset = (offset % chunk_size);
    return stripes * stripe_width + (int)raw_shard * chunk_size + chunk_offset;
  }

  // 返回覆盖对象请求的整条带单片范围。
  std::pair<uint64_t, uint64_t> chunk_aligned_ro_range_to_shard_ro_range(
      uint64_t off, uint64_t len) const;

  // 向外扩到完整条带，返回对象起点及覆盖长度。
  std::pair<uint64_t, uint64_t> ro_offset_len_to_stripe_ro_offset_len(
      uint64_t _off, uint64_t _len) const {
    uint64_t off = ro_offset_to_prev_stripe_ro_offset(_off);
    // 把起点回退量计入长度再向上取整。
    uint64_t len = ro_offset_to_next_stripe_ro_offset(
      (_off - off) + _len);
    return std::make_pair(off, len);
  }

  // 在对象坐标中只扩到块边界，供逐块拼回数据。
  std::pair<uint64_t, uint64_t> ro_range_to_chunk_ro_range(
      const std::pair<uint64_t, uint64_t> &in) const {
    uint64_t off = in.first - (in.first % chunk_size);
    // 补上首块前缀后再计算是否需要补齐尾块。
    uint64_t tmp_len = (in.first - off) + in.second;
    uint64_t len = ((tmp_len % chunk_size)
                      ? (tmp_len - (tmp_len % chunk_size) + chunk_size)
                      : tmp_len);
    return std::make_pair(off, len);
  }

  // 只累加对象范围直接覆盖的数据片区间。
  void ro_range_to_shard_extent_set(
      uint64_t ro_offset,
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set) const {
    ro_range_to_shards(ro_offset, ro_size, &shard_extent_set, nullptr, nullptr, nullptr);
  }

  // 同时收集逐片范围及所有片在单片坐标中的并集。
  void ro_range_to_shard_extent_set(
      uint64_t ro_offset,
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set,
      extent_set &extent_superset) const {
    ro_range_to_shards(ro_offset, ro_size, &shard_extent_set, &extent_superset,
                       nullptr,
                       nullptr);
  }

  // 除数据片本身外，还把覆盖并集分配给每个校验片。
  void ro_range_to_shard_extent_set_with_parity(
      uint64_t ro_offset,
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set) const {
    extent_set parity;
    // 只用本次投影产生的并集决定新增校验范围。
    ro_range_to_shards(ro_offset, ro_size, &shard_extent_set, &parity, nullptr,
                       nullptr);

    // 空请求不创建空的校验片条目。
    if (parity.empty()) return;

    // 同一单片位置上的任一数据变化都计入各校验片范围。
    for (shard_id_t shard : get_parity_shards()) {
      shard_extent_set[shard].union_of(parity);
    }
  }

  // 输出逐片范围和公共坐标下的并集，不自动加入校验片。
  void ro_range_to_shard_extent_set_with_superset(
      uint64_t ro_offset,
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set,
      extent_set &superset) const {
    ro_range_to_shards(ro_offset, ro_size, &shard_extent_set, &superset, nullptr,
                       nullptr);
  }

  // 将按对象顺序排列的输入链拆到各数据片的实际偏移。
  void ro_range_to_shard_extent_map(
      uint64_t ro_offset,
      uint64_t ro_size,
      buffer::list &bl,
      shard_extent_map_t &shard_extent_map) const {
    ro_range_to_shards(ro_offset, ro_size, nullptr, nullptr, &bl, &shard_extent_map);
  }

  // 对象末尾落在首数据块时裁掉各片超出对齐尾部的范围。
  void trim_shard_extent_set_for_ro_offset(uint64_t ro_offset,
                                           ECUtil::shard_extent_set_t &
                                           shard_extent_set) const;

  // 从整条带覆盖范围生成读掩码，再应用首块尾部限制。
  void ro_size_to_stripe_aligned_read_mask(
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set) const;

  // 生成对齐对象长度内的数据和校验读取范围。
  void ro_size_to_read_mask(
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set) const;

  // 标出对齐对象末尾至条带末尾可按零补齐的数据片范围。
  void ro_size_to_zero_mask(
      uint64_t ro_size,
      ECUtil::shard_extent_set_t &shard_extent_set) const;
};

// 保存分片范围及其内容，同时缓存对象和单片两套外边界。
class shard_extent_map_t {
  // 用最大无符号值表示尚无有效边界，零是合法偏移。
  static const uint64_t invalid_offset = std::numeric_limits<uint64_t>::max();

public:
  // 借用布局，所有分片号与偏移换算都依赖它。
  const stripe_info_t *sinfo;
  // The maximal range of all extents maps within rados object space.
  // 数据片覆盖的最早对象字节，范围内部可能有空洞。
  uint64_t ro_start;
  // 对象覆盖范围的排他终点，也是判空依据。
  uint64_t ro_end;
  // 单片坐标下缓存的最小起点。
  uint64_t start_offset;
  // 单片坐标下缓存的最大排他终点。
  uint64_t end_offset;
  // 每个分片保存按字节位置索引的缓冲链。
  shard_id_map<extent_map> extent_maps;

  // 按目标片划分输入输出，非空的零页参数开启替换链收集。
  slice_iterator begin_slice_iterator(
      const shard_id_set &out,
      DoutPrefixProvider *dpp,
      const shard_id_set *dedup_zeros = nullptr);

  /* This caculates the ro offset for an offset into a particular shard */
  // 把原始数据块中的单片偏移还原为对象字节位置。
  uint64_t calc_ro_offset(raw_shard_id_t raw_shard, int shard_offset) const {
    // 先由单片偏移求整条带数，再叠加块序号和块内余量。
    int stripes = shard_offset / sinfo->chunk_size;
    return stripes * sinfo->stripe_width + uint64_t(raw_shard) * sinfo->
        chunk_size +
        shard_offset % sinfo->chunk_size;
  }

  // 先映射最后一个有效字节再加一，避免块末尾跳至同片下一条带。
  uint64_t calc_ro_end(raw_shard_id_t raw_shard, int shard_offset) const {
    return calc_ro_offset(raw_shard, shard_offset - 1) + 1;
  }

  /* This is a relatively expensive operation to update the ro offset/length.
   * Ideally, we should be able to update offset/length incrementally.
   */
  // 在裁切或删除后扫描剩余区间，重新确定两套边界。
  void compute_ro_range() {
    // 起点从无效值向下收缩，终点从零向上扩展。
    uint64_t start = invalid_offset;
    uint64_t end = 0;
    uint64_t o_start = invalid_offset;
    uint64_t o_end = 0;

    // 扫描每个非空片的首尾，无需遍历中间的空洞。
    for (auto &&[shard, emap] : extent_maps) {
      raw_shard_id_t raw_shard = sinfo->get_raw_shard(shard);
      uint64_t start_off = emap.get_start_off();
      uint64_t end_off = emap.get_end_off();
      // 单片坐标下先纳入所有片，包括校验片。
      o_start = std::min(o_start, start_off);
      o_end = std::max(o_end, end_off);

      // 只有数据块有对象中的直接位置，校验块不参与对象边界计算。
      if (raw_shard < sinfo->get_k()) {
        start = std::min(start, calc_ro_offset(raw_shard, start_off));
        end = std::max(end, calc_ro_end(raw_shard, end_off));
      }
    }
    // 找到有效数据终点才同时发布两套范围。
    if (end != 0) {
      ro_start = start;
      ro_end = end;
      start_offset = o_start;
      end_offset = o_end;
    } else {
      // 只有校验缓冲时也会把四个边界重置为无效值。
      ro_start = invalid_offset;
      ro_end = invalid_offset;
      start_offset = invalid_offset;
      end_offset = invalid_offset;
    }
  }

public:
  // 创建空表，保留布局容量供后续分片插入。
  shard_extent_map_t(const stripe_info_t *sinfo) :
    sinfo(sinfo),
    ro_start(invalid_offset),
    ro_end(invalid_offset),
    start_offset(invalid_offset),
    end_offset(invalid_offset),
    extent_maps(sinfo->get_k_plus_m()) {}

  // 接管外部构造的分片表并从实际内容建立边界。
  shard_extent_map_t(const stripe_info_t *sinfo,
                     shard_id_map<extent_map> &&_extent_maps) :
    sinfo(sinfo),
    extent_maps(std::move(_extent_maps)) {
    // Empty shards are not permitted, so clear them out.
    // 遍历接管的表，清除不能取得首段的空片。
    for (auto iter = extent_maps.begin(); iter != extent_maps.end();) {
      // 删除后从返回的后继继续，避免漏检。
      if (iter->second.empty()) {
        iter = extent_maps.erase(iter);
      } else {
        ++iter;
      }
    }
    // 过滤完成后再反算对象位置。
    compute_ro_range();
  }

  // 按对象终点是否有效判空，单独存在校验片时仍可能为空。
  bool empty() const {
    return ro_end == invalid_offset;
  }

  // 返回缓存的对象起点，空表可能返回哨兵。
  uint64_t get_ro_start() const {
    return ro_start;
  }

  // 返回对象坐标中的排他终点。
  uint64_t get_ro_end() const {
    return ro_end;
  }

  /* Return the extent maps.  For reading only, set to const as the returned
   * map should not be modified.
   * We want to avoid:
   *  - Empty extent maps on shards
   *  - getting the offset/length out of sync.
   */
  // 只读暴露分片表，避免外部改动范围却未更新边界。
  const auto &get_extent_maps() const {
    return extent_maps;
  }

  /* Return a particlar extent map. This must be const because updating it
   * would cause the shard_extent_map to become inconsistent.
   *
   * * This method will raise an exception if the shard has no extents.
   */
  // 取已有分片的只读区间表，缺片走受检访问。
  const extent_map &get_extent_map(shard_id_t shard) const {
    return extent_maps.at(shard);
  }

  // 提取单片的覆盖集合，不复制缓冲内容。
  extent_set get_extent_set(const shard_id_t &shard) const {
    // 分片号须在本布局容量内。
    ceph_assert(shard < shard_id_t(extent_maps.max_size()));
    extent_set ret;
    // 合法但没有数据的片返回空集合。
    if (extent_maps.contains(shard)) {
      extent_maps.at(shard).to_interval_set(ret);
    }
    return ret;
  }

  // 将各片的覆盖范围导出到调用者提供的表。
  void to_shard_extent_set(shard_extent_set_t &set) const {
    // 每一片单独保留坐标，避免把跨片重叠合并。
    for (auto &&[shard, emap] : extent_maps) {
      emap.to_interval_set(set[shard]);
    }
  }

  // 检查编号上界后判断是否登记了该片。
  bool contains_shard(shard_id_t shard) const {
    ceph_assert(shard < shard_id_t(extent_maps.max_size()));
    return extent_maps.contains(shard);
  }

  // 从给定对象位置开始移除尾部数据片内容。
  void erase_after_ro_offset(uint64_t ro_offset);
  // 按对象字节范围取交，保留原表。
  shard_extent_map_t intersect_ro_range(uint64_t ro_offset, uint64_t ro_length) const;
  // 未指定范围时返回同布局空表。
  shard_extent_map_t intersect(std::optional<shard_extent_set_t> const &other) const;
  // 按各片各自的掩码提取覆盖部分。
  shard_extent_map_t intersect(shard_extent_set_t const &other) const;
  // 插入单片数据，按其编码角色推算对象边界。
  void insert_in_shard(shard_id_t shard, uint64_t off, const buffer::list &bl);
  // 拆分对象数据时可直接传入已知对象起点与排他终点。
  void insert_in_shard(shard_id_t shard, uint64_t off, const buffer::list &bl,
                       uint64_t new_start, uint64_t new_end);
  // 按对象顺序把指定范围写成零。
  void insert_ro_zero_buffer(uint64_t ro_offset, uint64_t ro_length);
  // 合并另一张表的内容并扩展两套边界。
  void insert(shard_extent_map_t const &other);
  // 从现有对象末尾补零到指定位置之前。
  void append_zeros_to_ro_offset(uint64_t ro_offset);
  // 将逻辑区间逐段拆到数据片，校验另行计算。
  void insert_ro_extent_map(const extent_map &host_extent_map);
  // 忽略片号，汇总所有片在单片坐标下的区间并集。
  extent_set get_extent_superset() const;
  // 对已备好输出缓冲的切片编码，插件错误原样返回。
  int encode(const ErasureCodeInterfaceRef &ec_impl,
    DoutPrefixProvider *dpp = nullptr,
    shard_id_set *dedup_zeros = nullptr);
  // 以旧数据和新数据计算差量，在现有校验缓冲上累加。
  int encode_parity_delta(const ErasureCodeInterfaceRef &ec_impl,
                          shard_extent_map_t &old_sem,
                          DoutPrefixProvider *dpp);

  // 仅给指定片中有各自目标范围的片分配输出空间。
  void pad_on_shards(const shard_extent_set_t &pad_to,
                     const shard_id_set &shards);
  // 对所有指定片使用同一组待填范围。
  void pad_on_shards(const extent_set &pad_to,
                     const shard_id_set &shards);
  // 向外对齐并分配待写缓冲，内容由编解码插件填入。
  void pad_on_shard(const extent_set &pad_to,
                    const shard_id_t shard);
  // 要求目标范围已全部具备，就地删除其余内容。
  void trim(const shard_extent_set_t &trim_to);
  // 按目标片找缺失数据，若要求恢复校验片则在数据就绪后重新编码。
  int decode(const ErasureCodeInterfaceRef &ec_impl,
             const shard_extent_set_t &want,
             uint64_t object_size,
             DoutPrefixProvider *dpp = nullptr,
             bool dedup_zeros = false);
  // 按切片重建缺失数据片，原请求集合和本轮输出集合分别传递。
  int _decode(const ErasureCodeInterfaceRef &ec_impl,
              const shard_id_set &want_set,
              const shard_id_set &need_set,
              DoutPrefixProvider *dpp);
  // 在已登记分片上追加完整命中的范围，覆盖不足时不追加。
  void get_buffer(shard_id_t shard, uint64_t offset, uint64_t length,
                  buffer::list &append_to) const;
  // 将单片首个区间的内容追加到输出链。
  void get_shard_first_buffer(shard_id_t shard, buffer::list &append_to) const;
  // 查首段单片偏移，无可读段时返回无效位置。
  uint64_t get_shard_first_offset(shard_id_t shard) const;
  // 遍历逐片目标范围，仅对空洞写零。
  void zero_pad(shard_extent_set_t const &pad_to);
  // 在单片指定范围内保留已有字节并补零。
  void zero_pad(shard_id_t shard, uint64_t offset, uint64_t length);
  // 从另一张表补齐各片目标范围内缺少的内容。
  void pad_with_other(shard_extent_set_t const &pad_to,
                      shard_extent_map_t const &other);
  // 仅从来源表取本片未覆盖的区间。
  void pad_with_other(shard_id_t shard, uint64_t offset, uint64_t length,
                      shard_extent_map_t const &other);
  // 依对象顺序拼接指定范围，调用者应先补齐缺片。
  bufferlist get_ro_buffer(uint64_t ro_offset, uint64_t ro_length) const;
  /* Returns a buffer assuming that there is a single contigious buffer
   * represented by the map. */
  // 按缓存的对象首尾范围拼回数据。
  bufferlist get_ro_buffer() const;
  // 返回只含分片位置和长度的覆盖表。
  shard_extent_set_t get_extent_set();
  // 为各校验片准备覆盖当前区间并集的输出缓冲。
  void insert_parity_buffers();
  // 删除指定片并按剩余内容更新边界。
  void erase_shard(shard_id_t shard);
  // 用同一个单片窗口裁切各片，返回新的分片表。
  shard_extent_map_t slice_map(uint64_t offset, uint64_t length) const;
  std::string debug_string(uint64_t inteval, uint64_t offset) const;
  // 在所有片上删除相同的偏移和长度。
  void erase_stripe(uint64_t offset, uint64_t length);
  // 判断片号是否在表内，不验证它包含哪些字节。
  bool contains(shard_id_t shard) const;
  // 未指定需求时视为已满足。
  bool contains(std::optional<shard_extent_set_t> const &other) const;
  // 逐片核对要求的所有字节区间是否已覆盖。
  bool contains(shard_extent_set_t const &other) const;
  // 对每片补齐区间边界并重整内存以满足插件对齐要求。
  void pad_and_rebuild_to_ec_align();
  // 累计实际保存的字节数，包含校验片。
  uint64_t size();
  // 清除内容并使两套边界失效。
  void clear();
  // 取得单片覆盖范围的缓存起点。
  uint64_t get_start_offset() const { return start_offset; }
  // 取得单片覆盖范围的缓存排他终点。
  uint64_t get_end_offset() const { return end_offset; }
  // 逐段重建并插入副本，此接口不复制边界缓存。
  void deep_copy(shard_extent_map_t const &other);
  // 此空实现不会交换分片表或缓冲区。
  void swap() {}
  // 查询表中已登记的片数，包括校验片。
  size_t shard_count() { return extent_maps.size(); }


  void assert_buffer_contents_equal(shard_extent_map_t other) {
    for (auto &&[shard, emap] : extent_maps) {
      for (auto &&i : emap) {
        bufferlist &bl = i.get_val();
        bufferlist otherbl;
        other.get_buffer(shard, i.get_off(), i.get_len(), otherbl);
        ceph_assert(bl.contents_equal(otherbl));
      }
    }
  }

  // 把读计划确认可视为零的区间写入输入表，供后续解码。
  void add_zero_padding_for_decode(ECUtil::shard_extent_set_t &zeros) {
    bool changed = false;
    // 遍历各片的已知零范围，不能把任意读失败的区间当成零。
    for (auto &&[shard, z] : zeros) {
      // 按每段长度生成零链并直接插入给定位置。
      for (auto [off, len] : z) {
        changed = true;
        bufferlist bl;
        bl.append_zero(len);
        extent_maps[shard].insert(off, len, bl);
      }
    }

    // 实际插入过数据才统一刷新边界。
    if (changed) {
      compute_ro_range();
    }
  }

  // 为恢复推送生成紧凑数据链及对应的单片位置集合。
  template <typename IntervalSetT> requires is_interval_set_v<IntervalSetT>
  void get_sparse_buffer(shard_id_t shard, bufferlist &bl_out, IntervalSetT &iset) {
    // 输出链必须为空，便于按位置集合依次消费。
    ceph_assert(bl_out.length() == 0);
    // 缺片时没有可加入推送的数据。
    if (!extent_maps.contains(shard)) {
      return;
    }
    // 按区间起点顺序遍历，跨空洞时重新取绝对偏移。
    for (auto iter = extent_maps.at(shard).begin(); iter != extent_maps.at(shard).end(); ++iter) {
      uint64_t off = iter.get_off();
      bufferlist &bl = iter.get_val();

      auto bl_iter = bl.begin();
      // 在每段链内逐个检查底层缓冲。
      for (const auto &bp : bl.buffers()) {
        uint64_t len = bp.length();
        // 仅跳过能快速确认为零的缓冲，其余同时记录位置和内容。
        if (!bp.is_zero_fast()) {
          iset.insert(off, bp.length());
          bl_out.append(bp);
        }
        // 即使省略了零段，下一段仍按原始单片坐标定位。
        off += len;
        bl_iter += len;
      }
    }
  }

  friend std::ostream &operator<<(std::ostream &lhs,
                                  const shard_extent_map_t &rhs);

  // 相等要求布局指针、对象边界和分片表一致，不单独比较单片边界缓存。
  friend bool operator==(const shard_extent_map_t &lhs,
                         const shard_extent_map_t &rhs) {
    return lhs.sinfo == rhs.sinfo
        && lhs.ro_start == rhs.ro_start
        && lhs.ro_end == rhs.ro_end
        && lhs.extent_maps == rhs.extent_maps;
  }
};

typedef enum {
  READ_REQUEST,
  READ_DONE,
  INJECT_EIO,
  CANCELLED,
  ERROR,
  REQUEST_MISSING,
  COMPLETE_ERROR,
  ERROR_CLEAR,
  COMPLETE
} log_event_t;

struct log_entry_t {
  const log_event_t event;
  const pg_shard_t shard;
  const extent_set io;

  log_entry_t(
      const log_event_t event,
      const pg_shard_t &shard,
      const extent_set &io) :
    event(event), shard(shard), io(io) {}

  log_entry_t(
      const log_event_t event,
      const pg_shard_t &shard) :
    event(event), shard(shard) {}

  log_entry_t(
      const log_event_t event,
      const pg_shard_t &pg_shard,
      const shard_extent_map_t &extent_map) :
    event(event), shard(pg_shard),
    io(extent_map.contains(pg_shard.shard)
         ? extent_map.get_extent_set(pg_shard.shard)
         : extent_set()) {}

  friend std::ostream &operator<<(std::ostream &out, const log_entry_t &lhs);
};

// 判断属性名是否与兼容校验信息键完全匹配。
bool is_hinfo_key_string(const std::string &key);
// 取得两套后端共用的校验信息键。
const std::string &get_hinfo_key();

// The shards of an optimized EC pool that cannot become a primary: raw shards
// 1 to k-1 in every zone. The other shards may not have up to date copies of
// the xattrs, including the object info.
// 计算优化池中不具备主分片资格的绝对分片号。
inline shard_id_set nonprimary_shards(
    int k, int m, const std::vector<shard_id_t> &chunk_mapping, int num_zones) {
  shard_id_set shards;
  // 排除原始首数据块和校验块，仅枚举其余数据块。
  for (int raw_shard = 1; raw_shard < k; ++raw_shard) {
    // 先用插件排列求区内编号，缺省项沿用原始序号。
    const int rel_shard = static_cast<size_t>(raw_shard) < chunk_mapping.size()
      ? int(chunk_mapping[raw_shard]) : raw_shard;
    // 每个区都排除相同角色的片，区间跨度为全部数据片与校验片之和。
    for (int zone = 0; zone < num_zones; ++zone) {
      shards.insert(shard_id_t(rel_shard + (k + m) * zone));
    }
  }
  return shards;
}
}

