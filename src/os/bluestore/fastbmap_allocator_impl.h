// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Bitmap based in-memory allocator implementation.
 * Author: Igor Fedotov, ifedotov@suse.com
 *
 */

#ifndef __FAST_BITMAP_ALLOCATOR_IMPL_H
#define __FAST_BITMAP_ALLOCATOR_IMPL_H
#include "include/intarith.h"

#include <bit>
#include <vector>
#include <algorithm>
#include <limits>
#include <mutex>
#include <string_view>
#include <utility>

// 各层都以六十四位无符号字存储位图，位的含义由所在层决定。
typedef uint64_t slot_t;

// Ceph 分支用六十四位区间暂存候选，物理区间向量接收结果，位图字数组计入分配器内存池。
#ifdef NON_CEPH_BUILD
#include <assert.h>
struct interval_t
{
  uint64_t offset = 0;
  uint64_t length = 0;

  interval_t() {}
  interval_t(uint64_t o, uint64_t l) : offset(o), length(l) {}
  interval_t(const interval_t &ext) :
    offset(ext.offset), length(ext.length) {}
};
typedef std::vector<interval_t> interval_vector_t;
typedef std::vector<slot_t> slot_vector_t;
#else
#include "include/ceph_assert.h"
#include "common/likely.h"
#include "os/bluestore/bluestore_types.h"
#include "AllocatorBase.h"
#include "include/mempool.h"
#include "common/ceph_mutex.h"

typedef bluestore_interval_t<uint64_t, uint64_t> interval_t;
typedef PExtentVector interval_vector_t;

typedef mempool::bluestore_alloc::vector<slot_t> slot_vector_t;

#endif

// fitting into cache line on x86_64
// 每组连续八个字，上层用一条摘要覆盖整组。
static const size_t slots_per_slotset = 8; // 8 slots per set
// 一组占用的内存字节数不随设备分配粒度变化。
static const size_t slotset_bytes = sizeof(slot_t) * slots_per_slotset;
// 每个底层字可记录六十四个最小分配单元。
static const size_t bits_per_slot = sizeof(slot_t) * 8;
// 一个一级条目覆盖的底层位数也是组边界的对齐单位。
static const size_t bits_per_slotset = slotset_bytes * 8;
// 全一字在底层表示全部空闲，在二级只表示每组均有可用空间。
static const slot_t all_slot_set = 0xffffffffffffffff;
// 全零字表示本字覆盖的范围已无空闲单元。
static const slot_t all_slot_clear = 0;

// 从指定位置向高位查找一，未命中返回字宽作为哨兵。
inline size_t find_next_set_bit(slot_t slot_val, size_t start_pos)
{
#ifdef __GNUC__
  if (start_pos == 0) {
    start_pos = __builtin_ffsll(slot_val);
    return start_pos ? start_pos - 1 : bits_per_slot;
  }
#endif
  // 非零起点用单比特掩码定位首个候选位置。
  slot_t mask = slot_t(1) << start_pos;
  // 当前位为零就同时移动掩码和下标，直到命中或离开本字。
  while (start_pos < bits_per_slot && !(slot_val & mask)) {
    mask <<= 1;
    ++start_pos;
  }
  return start_pos;
}

// -----------------------------------------------------------------------
// L0 bit-range primitives, shared by the free-extent walk (see
// AllocatorLevel01Loose::get_free_extents_internal) and by any level of
// the allocator doing the same "index -> range of children" arithmetic
// (e.g. AllocatorLevel02's L2 -> L1 indexing).
// -----------------------------------------------------------------------

// Intersection of [lo, hi) with [bound_lo, bound_hi).
// 对两个半开区间取交集，调用方用左端不小于右端识别空交集。
inline std::pair<uint64_t, uint64_t> intersect(
  uint64_t lo, uint64_t hi, uint64_t bound_lo, uint64_t bound_hi)
{
  return { std::max(lo, bound_lo), std::min(hi, bound_hi) };
}

// L0 bit position where L0 word (slot) 'word_idx' begins.
// 将底层数组下标换成该字最低位的全局位号。
inline uint64_t l0_word_start(uint64_t word_idx)
{
  return word_idx * bits_per_slot;
}

// [start, end) of L0 bits covered by slotset 'l1_idx'.
// 将一级条目号展开为一整组底层位的半开区间。
inline std::pair<uint64_t, uint64_t> slotset_l0_range(uint64_t l1_idx)
{
  uint64_t start = l1_idx * bits_per_slotset;
  return { start, start + bits_per_slotset };
}

// L1 slotset index containing L0 bit position 'pos'. Inverse of
// slotset_l0_range()'s start.
// 按组宽向下取整，定位包含该底层位的一级条目。
inline uint64_t l0_bit_to_l1_idx(uint64_t pos)
{
  return pos / bits_per_slotset;
}

// Index of the first L0 word (slot) belonging to slotset 'l1_idx'.
// 将组号换成底层数组中首字的下标。
inline uint64_t slotset_first_slot(uint64_t l1_idx)
{
  return l1_idx * slots_per_slotset;
}

// [start, end) of L0 bits covered by word 'slot_num' within slotset 'l1_idx'.
// 先叠加组内字序号，再换算成全局位范围。
inline std::pair<uint64_t, uint64_t> slot_l0_range(
  uint64_t l1_idx, uint64_t slot_num)
{
  uint64_t start = l0_word_start(slotset_first_slot(l1_idx) + slot_num);
  return { start, start + bits_per_slot };
}

// Tracks a free run being accumulated while walking a bitmap. extend()
// covers both "open" (run was empty) and "extend" (run was already open) --
// callers never need to open without possibly extending.
// 保存枚举时跨字或跨组延续的空闲段，遇到占用位才闭合。
struct FreeRun {
  // 底层全局起始位号，仅在段长非零时有效。
  uint64_t off = 0;
  // 当前已累计的空闲单元数，零表示没有待交付段。
  uint64_t len = 0;

  // 以长度判定是否开段，让第零位也能成为合法起点。
  bool is_open() const { return len > 0; }

  // 调用方按位置顺序传入相邻空闲片段，此处不再检查连续性。
  void extend(uint64_t pos, uint64_t add_len) {
    // 首次接收片段时记住起点，后续只累计长度。
    if (!is_open()) {
      off = pos;
    }
    len += add_len;
  }

  // 返回本段的起点和长度副本，并允许下一次追加重新开段。
  std::pair<uint64_t, uint64_t> close() {
    std::pair<uint64_t, uint64_t> run{off, len};
    // 清零长度即可关闭区间，下次开段会覆盖旧起点。
    len = 0;
    return run;
  }
};

// 各级分配器通过共同接口描述字的条目容量和单条目的空间跨度。
class AllocatorLevel
{
protected:

  // 返回本级一个存储字能容纳的条目数。
  virtual uint64_t _children_per_slot() const = 0;
  // 返回本级每个条目覆盖的设备字节数。
  virtual uint64_t _level_granularity() const = 0;

public:
  static uint64_t l0_dives;
  static uint64_t l0_iterations;
  static uint64_t l0_inner_iterations;
  static uint64_t alloc_fragments;
  static uint64_t alloc_fragments_fast;
  static uint64_t l2_allocs;

  // 允许经基类指针析构具体层及其持有的数组。
  virtual ~AllocatorLevel()
  {}

  virtual void collect_stats(
    std::map<size_t, size_t>& bins_overall) = 0;

};

// 合并管理底层空闲位与一级摘要，由二级分配器协调并发访问。
class AllocatorLevel01 : public AllocatorLevel
{
protected:
  // 底层每个置位代表一个可分配单元，与恢复位图的占用标记极性相反。
  slot_vector_t l0; // set bit means free entry
  // 一级数组按组概括底层状态，具体编码由派生类定义。
  slot_vector_t l1;
  // 初始化时设为每个底层位代表的设备字节数。
  uint64_t l0_granularity = 0; // space per entry
  // 一级摘要覆盖的字节数等于一组底层位的总跨度。
  uint64_t l1_granularity = 0; // space per entry

  // 同时含有空闲和占用单元的一级条目数。
  size_t partial_l1_count = 0;
  // 所有单元均空闲的一级条目数，不含已占满的组。
  size_t unalloc_l1_count = 0;

  // 以仍有空闲空间的组为分母，估算其中混合组的占比。
  double get_fragmentation() const {
    double res = 0.0;
    auto total = unalloc_l1_count + partial_l1_count;
    // 无可用组时保留零值，避免分母为零。
    if (total) {
      res = double(partial_l1_count) / double(total);
    }
    return res;
  }

  // 向二级提供单个一级条目的字节跨度。
  uint64_t _level_granularity() const override
  {
    return l1_granularity;
  }

  // 一个一级字全为零才表示其中所有组均已占满。
  inline bool _is_slot_fully_allocated(uint64_t idx) const {
    return l1[idx] == all_slot_clear;
  }
public:
  // 向上层公开底层位到设备字节的换算单位。
  inline uint64_t get_min_alloc_size() const
  {
    return l0_granularity;
  }

};

// 二级索引通过模板参数选择下层摘要实现。
template <class T>
class AllocatorLevel02;

// BitmapAllocator 使用两位摘要区分整组占满、部分空闲和整组空闲。
class AllocatorLevel01Loose : public AllocatorLevel01
{
  enum {
    // 每个一级条目使用相邻两位。
    L1_ENTRY_WIDTH = 2,
    // 右移到目标条目后用此掩码截出编码。
    L1_ENTRY_MASK = (1 << L1_ENTRY_WIDTH) - 1,
    // 零编码表示没有任何可分配单元。
    L1_ENTRY_FULL = 0x00,
    // 编码为零一时组内既有空闲又有占用，具体分布需查底层。
    L1_ENTRY_PARTIAL = 0x01,
    // 重算时用作尚未读取首字的临时状态，不写入位图。
    L1_ENTRY_NOT_USED = 0x02,
    // 两位均为一时可直接使用整组，无需逐位搜索。
    L1_ENTRY_FREE = 0x03,
    // 每个一级字容纳三十二组的摘要。
    L1_ENTRIES_PER_SLOT = bits_per_slot / L1_ENTRY_WIDTH, //32
    // 每个底层字容纳六十四个单元的空闲标记。
    L0_ENTRIES_PER_SLOT = bits_per_slot, // 64
  };
  // 二级根据这个条目数换算所覆盖的一级范围。
  uint64_t _children_per_slot() const override
  {
    return L1_ENTRIES_PER_SLOT;
  }

  // 返回长度符合请求粒度的最长字节段，尾段参数用来接续相邻组的空闲位。
  interval_t _get_longest_from_l0(uint64_t pos0, uint64_t pos1,
    uint64_t min_length, interval_t* tail) const;

  // 将已占用的字节区间追加到结果，尽量合并相邻段并遵守单段上限。
  inline void _fragment_and_emplace(uint64_t max_length, uint64_t offset,
    uint64_t len,
    interval_vector_t* res)
  {
    // 只尝试与输出向量的最后一段合并。
    auto it = res->rbegin();
    // 上限非零时，扩展旧段和生成新段都不能超过它。
    if (max_length) {
      // 只有物理地址首尾相接才可复用已有条目。
      if (it != res->rend() && it->offset + it->length == offset) {
	// 先计算末段在上限以内还能容纳的字节数。
	auto l = max_length - it->length;
	// 余量足够时原地扩展，省去新增条目。
	if (l >= len) {
	  it->length += len;
	  return;
	} else {
	  // 先用前缀填满末段，起点和剩余长度同步调整。
	  offset += l;
	  len -= l;
	  it->length += l;
	}
      }

      // 逐段取走上限大小的前缀，最后留下一个非空尾段。
      while (len > max_length) {
	res->emplace_back(offset, max_length);
	offset += max_length;
	len -= max_length;
      }
      // 不足或恰好达到上限的余量独立输出。
      res->emplace_back(offset, len);
      return;
    }

    // 没有长度上限时，相邻区间可以全部并入末段。
    if (it != res->rend() && it->offset + it->length == offset) {
      it->length += len;
    } else {
      // 地址不连续或向量为空时另建物理区间。
      res->emplace_back(offset, len);
    }
  }

  // 按底层单元收集散布的空闲位，返回本组是否已经用尽。
  bool _allocate_l0(uint64_t length,
    uint64_t max_length,
    uint64_t l0_pos0, uint64_t l0_pos1,
    uint64_t* allocated,
    interval_vector_t* res)
  {
    uint64_t d0 = L0_ENTRIES_PER_SLOT;

    ++l0_dives;

    // 调用方必须传入非空的完整组范围，且请求仍有未满足部分。
    ceph_assert(l0_pos0 < l0_pos1);
    ceph_assert(length > *allocated);
    ceph_assert(0 == (l0_pos0 % (slots_per_slotset * d0)));
    ceph_assert(0 == (l0_pos1 % (slots_per_slotset * d0)));
    // 剩余请求必须能表示为整数个底层单元。
    ceph_assert(((length - *allocated) % l0_granularity) == 0);

    // 已分配量按字节累计，扫描时改用尚缺的位数。
    uint64_t need_entries = (length - *allocated) / l0_granularity;

    // 逐字查找可用空间，补齐请求后不再消耗后续空闲位。
    for (auto idx = l0_pos0 / d0; (idx < l0_pos1 / d0) && (length > *allocated);
      ++idx) {
      ++l0_iterations;
      // 引用实际位图字，让清位立即反映在后续查找中。
      slot_t& slot_val = l0[idx];
      auto base = idx * d0;
      // 全零字没有可用单元，直接跳过。
      if (slot_val == all_slot_clear) {
        continue;
      // 全一字从低位开始最多取一个字或剩余请求量。
      } else if (slot_val == all_slot_set) {
        uint64_t to_alloc = std::min(need_entries, d0);
        // 按本次取走的单元数同时更新字节进度和位数差额。
        *allocated += to_alloc * l0_granularity;
	++alloc_fragments;
        need_entries -= to_alloc;

	// 将全局位号和位数换成字节区间，交给输出逻辑拆并。
	_fragment_and_emplace(max_length, base * l0_granularity,
          to_alloc * l0_granularity, res);

        // 取完整字可直接清零，否则只能清掉已取前缀。
        if (to_alloc == d0) {
          slot_val = all_slot_clear;
        } else {
          // 保留本字未分配的高位供后续请求使用。
          _mark_alloc_l0(base, base + to_alloc);
        }
        continue;
      }

      // 混合字从最低的空闲位开始，逐段寻找连续的一。
      auto free_pos = find_next_set_bit(slot_val, 0);
      ceph_assert(free_pos < bits_per_slot);
      auto next_pos = free_pos + 1;
      // 扩展当前段直到字尾、需求已足或遇到占用位。
      while (next_pos < bits_per_slot &&
        (next_pos - free_pos) < need_entries) {
	++l0_inner_iterations;

        // 零位截断连续区间，只取到该位之前。
        if (0 == (slot_val & (slot_t(1) << next_pos))) {
          auto to_alloc = (next_pos - free_pos);
          // 计入本段的实际字节数，下一段只需补足差额。
          *allocated += to_alloc * l0_granularity;
	  ++alloc_fragments;
          need_entries -= to_alloc;
	  // 用字基址加局部起点得到物理偏移，追加这一段。
	  _fragment_and_emplace(max_length, (base + free_pos) * l0_granularity,
	    to_alloc * l0_granularity, res);
          // 清掉已交付的位，避免下一次分配再次命中。
          _mark_alloc_l0(base + free_pos, base + next_pos);
          // 越过截断段的占用位，定位同字中的下一段。
          free_pos = find_next_set_bit(slot_val, next_pos + 1);
          next_pos = free_pos + 1;
        } else {
          // 当前位仍空闲，继续试探段尾。
          ++next_pos;
        }
      }
      // 到达字尾或需求量时，尚未遇到零位的末段也要结算。
      if (need_entries && free_pos < bits_per_slot) {
        // 截取到需求量或字末，不能跨入未经检查的下一字。
        auto to_alloc = std::min(need_entries, d0 - free_pos);
        *allocated += to_alloc * l0_granularity;
	++alloc_fragments;
	need_entries -= to_alloc;
	// 将最后一段并入结果，可能与上一字的后缀相连。
	_fragment_and_emplace(max_length, (base + free_pos) * l0_granularity,
	  to_alloc * l0_granularity, res);
        // 只标记实际交付的前缀，未取走的空闲位保持为一。
        _mark_alloc_l0(base + free_pos, base + free_pos + to_alloc);
      }
    }
    // 重新检查整组，供调用者选择占满或部分空闲编码。
    return _is_empty_l0(l0_pos0, l0_pos1);
  }

protected:

  // 允许对应二级实例在持锁期间直接更新底层及其摘要。
  friend class AllocatorLevel02<AllocatorLevel01Loose>;

  // 按设备容量和最小单元建立两层位图，初始状态由调用者选择。
  void _init(uint64_t capacity, uint64_t _alloc_unit, bool mark_as_free = true)
  {
    // 一个底层位对应一个分配单元，一组位对应一个一级条目。
    l0_granularity = _alloc_unit;
    // 512 bits at L0 mapped to L1 entry
    l1_granularity = l0_granularity * bits_per_slotset;

    // capacity to have slot alignment at l1
    // 容量向上补齐到八个一级字，保证每个有效二级位都可访问完整子组。
    auto aligned_capacity =
      p2roundup((int64_t)capacity,
        int64_t(l1_granularity * slots_per_slotset * _children_per_slot()));
    // 用补齐后的容量计算一级数组所需字数。
    size_t slot_count =
      aligned_capacity / l1_granularity / _children_per_slot();
    // we use set bit(s) as a marker for (partially) free entry
    // 全空闲时两位编码均为一，全占用时从零开始等待导入。
    l1.resize(slot_count, mark_as_free ? all_slot_set : all_slot_clear);

    // l0 slot count
    // 按每字六十四个单元计算底层数组大小。
    size_t slot_count_l0 = aligned_capacity / _alloc_unit / bits_per_slot;
    // we use set bit(s) as a marker for (partially) free entry
    // 底层位的初值须与一级摘要描述的状态一致。
    l0.resize(slot_count_l0, mark_as_free ? all_slot_set : all_slot_clear);

    // 初始没有混合组，先清空两类统计。
    partial_l1_count = unalloc_l1_count = 0;
    // 从全空闲开始时先把补齐区域也计入，再通过占用操作修正。
    if (mark_as_free) {
      unalloc_l1_count = slot_count * _children_per_slot();
      // 找到容量向上对齐至分配单元后的首个填充位。
      auto l0_pos_no_use = p2roundup((int64_t)capacity, (int64_t)l0_granularity) / l0_granularity;
      // 屏蔽后续填充位，同时重算受影响的摘要和组数。
      _mark_alloc_l1_l0(l0_pos_no_use, aligned_capacity / l0_granularity);
    }
  }

  // The space past old_capacity, the old padding included, stays allocated:
  // callers follow expand() with init_add_free() for the part they can use,
  // which also accounts for it in 'available'.
  // 扩容只增加位图覆盖范围，可用区间须由上层另行导入。
  void expand(uint64_t new_capacity, uint64_t old_capacity)
  {
    // 新旧容量按同一一级字组跨度取整，判断是否需要增加存储。
    auto new_aligned_capacity =
      p2roundup((int64_t)new_capacity,
        int64_t(l1_granularity * slots_per_slotset * _children_per_slot()));

    auto old_aligned_capacity =
      p2roundup((int64_t)old_capacity,
        int64_t(l1_granularity * slots_per_slotset * _children_per_slot()));

    // 原有填充已能容纳新增范围时保留所有旧状态。
    if (new_aligned_capacity == old_aligned_capacity) {
      return;
    }

    // 新增一级字初始化为占满，暂不增加空闲组统计。
    size_t new_slot_count = new_aligned_capacity / l1_granularity / _children_per_slot();
    l1.resize(new_slot_count, all_slot_clear);

    // 底层新字也全部清零，避免提前分配尚未开放的空间。
    size_t new_slot_count_l0 = new_aligned_capacity / l0_granularity / bits_per_slot;
    l0.resize(new_slot_count_l0, all_slot_clear);
  }

  // 单次连续搜索的候选集合，整组位置用条目号，混合组候选用字节。
  struct search_ctx_t
  {
    // 已访问的部分空闲组数，提前停止时只覆盖扫描前缀。
    size_t partial_count = 0;
    // 当前保留的连续全空闲组数，零表示没有整组候选。
    size_t free_count = 0;
    // 全空闲候选的首个一级条目号，仅在组数非零时有效。
    uint64_t free_l1_pos = 0;

    // 各混合组返回的最长段中，至少够一个请求单位的最短候选长度。
    uint64_t min_affordable_len = 0;
    // 短段候选的设备字节偏移。
    uint64_t min_affordable_offs = 0;
    // 能一次满足剩余请求的混合组候选长度，零表示尚未找到。
    uint64_t affordable_len = 0;
    // 与整笔候选长度对应的设备字节偏移。
    uint64_t affordable_offs = 0;

    // 扫完整个一级窗口才为真，提前命中时仍为假。
    bool fully_processed = false;

    // 清空各类候选及扫描状态，避免跨窗口沿用旧位置。
    void reset()
    {
      *this = search_ctx_t();
    }
  };
  enum {
    // 走完整个窗口后再按候选优先级选择。
    NO_STOP,
    // 遇到首个整组空闲条目即可结束。
    STOP_ON_EMPTY,
    // 遇到首个部分空闲条目即可结束。
    STOP_ON_PARTIAL,
  };
  // 根据停止模式收集候选，不在搜索阶段改变位图。
  void _analyze_partials(uint64_t pos_start, uint64_t pos_end,
    uint64_t length, uint64_t min_length, int mode,
    search_ctx_t* ctx);

  // 读取完整底层组，更新两位摘要和两类空闲组计数。
  void _mark_l1_on_l0(int64_t l0_pos, int64_t l0_pos_end);
  // 将底层半开位区间标为已占用，摘要由上层另行维护。
  void _mark_alloc_l0(int64_t l0_pos_start, int64_t l0_pos_end);
  // 向左取走相邻空闲单元，返回新的左边界位号。
  uint64_t _claim_free_to_left_l0(int64_t l0_pos_start);
  // 从给定位起向右取走连续空闲单元，返回排他终点。
  uint64_t _claim_free_to_right_l0(int64_t l0_pos_start);


  // 按精确位范围占用，再按完整组范围更新一级状态。
  void _mark_alloc_l1_l0(int64_t l0_pos_start, int64_t l0_pos_end)
  {
    // 先改底层，避免摘要依据旧位值计算。
    _mark_alloc_l0(l0_pos_start, l0_pos_end);
    // 首尾向外扩到组边界，仅扩大重算范围。
    l0_pos_start = p2align(l0_pos_start, int64_t(bits_per_slotset));
    l0_pos_end = p2roundup(l0_pos_end, int64_t(bits_per_slotset));
    // 将受影响组的新状态写回一级数组。
    _mark_l1_on_l0(l0_pos_start, l0_pos_end);
  }

  // 归还底层单元时把目标位设为一，保留同字内其他区间的状态。
  void _mark_free_l0(int64_t l0_pos_start, int64_t l0_pos_end)
  {
    auto d0 = L0_ENTRIES_PER_SLOT;

    auto pos = l0_pos_start;
    // 以首个归还位构造掩码，并定位所在字。
    slot_t bits = (slot_t)1 << (l0_pos_start % d0);
    slot_t* val_s = &l0[pos / d0];
    // 首字最多处理到本字末端，即使起点已经对齐也要推进。
    int64_t pos_e = std::min(l0_pos_end,
                             p2roundup<int64_t>(l0_pos_start + 1, d0));
    // 逐位置一，避免覆盖首字内请求之前的占用位。
    while (pos < pos_e) {
      *val_s |=  bits;
      bits <<= 1;
      pos++;
    }
    // 末端向下取整，分离可整字归还的中间部分。
    pos_e = std::min(l0_pos_end, p2align<int64_t>(l0_pos_end, d0));
    // 指针先移到下一字，再把整个字设为空闲。
    while (pos < pos_e) {
      *(++val_s) = all_slot_set;
      pos += d0;
    }
    // 尾段从新字最低位开始，掩码也要复位。
    bits = 1;
    ++val_s;
    // 仅置位到排他终点，终点之后的高位保持不变。
    while (pos < l0_pos_end) {
      *val_s |= bits;
      bits <<= 1;
      pos++;
    }
  }

  // 将归还范围写入底层，并按组更新一级摘要。
  void _mark_free_l1_l0(int64_t l0_pos_start, int64_t l0_pos_end)
  {
    // 只恢复实际归还的单元，不能将整个相交组都置空闲。
    _mark_free_l0(l0_pos_start, l0_pos_end);
    // 两端向外对齐，纳入决定组状态所需的相邻位。
    l0_pos_start = p2align(l0_pos_start, int64_t(bits_per_slotset));
    l0_pos_end = p2roundup(l0_pos_end, int64_t(bits_per_slotset));
    // 重算后全空闲组和混合组的计数与位图一致。
    _mark_l1_on_l0(l0_pos_start, l0_pos_end);
  }

  // 判断完整底层组范围内是否已没有空闲位。
  bool _is_empty_l0(uint64_t l0_pos, uint64_t l0_pos_end)
  {
    bool no_free = true;
    uint64_t d = slots_per_slotset * L0_ENTRIES_PER_SLOT;
    // 起止都须对齐组边界，返回值才能用于一级摘要。
    ceph_assert(0 == (l0_pos % d));
    ceph_assert(0 == (l0_pos_end % d));

    // 把位号范围缩为字下标范围，按字检查是否全零。
    auto idx = l0_pos / L0_ENTRIES_PER_SLOT;
    auto idx_end = l0_pos_end / L0_ENTRIES_PER_SLOT;
    // 任一字非零即可提前判定本组还可分配。
    while (idx < idx_end && no_free) {
      no_free = l0[idx] == all_slot_clear;
      ++idx;
    }
    return no_free;
  }
  // 判断二级位覆盖的一级组内是否所有条目均已占满。
  bool _is_empty_l1(uint64_t l1_pos, uint64_t l1_pos_end)
  {
    bool no_free = true;
    uint64_t d = slots_per_slotset * _children_per_slot();
    // 每个二级位覆盖八个一级字，检查范围必须完整。
    ceph_assert(0 == (l1_pos % d));
    ceph_assert(0 == (l1_pos_end % d));

    // 将一级条目位置换成存储字的下标。
    auto idx = l1_pos / L1_ENTRIES_PER_SLOT;
    auto idx_end = l1_pos_end / L1_ENTRIES_PER_SLOT;
    // 遇到含空闲条目的字立即结束，二级提示应继续保留。
    while (idx < idx_end && no_free) {
      no_free = _is_slot_fully_allocated(idx);
      ++idx;
    }
    return no_free;
  }

  // 尝试占用一个连续字节段，长度为零时本轮未取得空间。
  interval_t _allocate_l1_contiguous(uint64_t length,
    uint64_t min_length, uint64_t max_length,
    uint64_t pos_start, uint64_t pos_end);

  // 累加本窗口取得的字节数和物理区间，布尔值仅指窗口是否耗尽。
  bool _allocate_l1(uint64_t length,
    uint64_t min_length, uint64_t max_length,
    uint64_t l1_pos_start, uint64_t l1_pos_end,
    uint64_t* allocated,
    interval_vector_t* res);

  // 将字节范围向外取整至底层单元，返回覆盖的字节数供扣账。
  uint64_t _mark_alloc_l1(uint64_t offset, uint64_t length)
  {
    // 起点向下、终点向上，所有相交单元都会被占用。
    uint64_t l0_pos_start = offset / l0_granularity;
    uint64_t l0_pos_end = p2roundup(offset + length, l0_granularity) / l0_granularity;
    // 清除底层位并重算相交组，没有检查先前是否已占用。
    _mark_alloc_l1_l0(l0_pos_start, l0_pos_end);
    return l0_granularity * (l0_pos_end - l0_pos_start);
  }

  // 归还覆盖字节范围的完整单元，调用方须避免重复归还。
  uint64_t _free_l1(uint64_t offs, uint64_t len)
  {
    // 两端按分配粒度向外取整，返回量按覆盖单元数计算。
    uint64_t l0_pos_start = offs / l0_granularity;
    uint64_t l0_pos_end = p2roundup(offs + len, l0_granularity) / l0_granularity;
    // 将底层位置空闲并更新一级计数。
    _mark_free_l1_l0(l0_pos_start, l0_pos_end);
    return l0_granularity * (l0_pos_end - l0_pos_start);
  }

  // 混合分配器向左并段时，从位图移出相邻空间并返回字节数。
  uint64_t claim_free_to_left_l1(uint64_t offs)
  {
    // 以给定字节位置作为左邻区间的排他终点。
    uint64_t l0_pos_end = offs / l0_granularity;
    // 底层回扫时已经清位，返回值是领取后的左端。
    uint64_t l0_pos_start = _claim_free_to_left_l0(l0_pos_end);
    // 只有确实向左扩展才需重算受影响的摘要。
    if (l0_pos_start < l0_pos_end) {
      _mark_l1_on_l0(
        p2align(l0_pos_start, uint64_t(bits_per_slotset)),
        p2roundup(l0_pos_end, uint64_t(bits_per_slotset)));
      // 用边界差换算移出位图的字节量。
      return l0_granularity * (l0_pos_end - l0_pos_start);
    }
    return 0;
  }

  // 从右邻起点领取连续空闲单元，供主分配器合并。
  uint64_t claim_free_to_right_l1(uint64_t offs)
  {
    uint64_t l0_pos_start = offs / l0_granularity;
    // 底层前扫会清除连续空闲位，并返回停止位置。
    uint64_t l0_pos_end = _claim_free_to_right_l0(l0_pos_start);

    // 非空区间才需要扩至组边界刷新摘要。
    if (l0_pos_start < l0_pos_end) {
      _mark_l1_on_l0(
        p2align(l0_pos_start, uint64_t(bits_per_slotset)),
        p2roundup(l0_pos_end, uint64_t(bits_per_slotset)));
      // 将领取的单元数换算成可并入主分配器的字节数。
      return l0_granularity * (l0_pos_end - l0_pos_start);
    }
    return 0;
  }


public:
  uint64_t debug_get_allocated(uint64_t pos0 = 0, uint64_t pos1 = 0)
  {
    if (pos1 == 0) {
      pos1 = l1.size() * L1_ENTRIES_PER_SLOT;
    }
    auto avail = debug_get_free(pos0, pos1);
    return (pos1 - pos0) * l1_granularity - avail;
  }

  uint64_t debug_get_free(uint64_t l1_pos0 = 0, uint64_t l1_pos1 = 0)
  {
    ceph_assert(0 == (l1_pos0 % L1_ENTRIES_PER_SLOT));
    ceph_assert(0 == (l1_pos1 % L1_ENTRIES_PER_SLOT));

    auto idx0 = l1_pos0 * slots_per_slotset;
    auto idx1 = l1_pos1 * slots_per_slotset;

    if (idx1 == 0) {
      idx1 = l0.size();
    }

    uint64_t res = 0;
    for (uint64_t i = idx0; i < idx1; ++i) {
      auto v = l0[i];
      if (v == all_slot_set) {
        res += L0_ENTRIES_PER_SLOT;
      } else if (v != all_slot_clear) {
        size_t cnt = 0;
#ifdef __GNUC__
        cnt = __builtin_popcountll(v);
#else
        // Kernighan's Alg to count set bits
        while (v) {
          v &= (v - 1);
          cnt++;
        }
#endif
        res += cnt;
      }
    }
    return res * l0_granularity;
  }
  void collect_stats(
    std::map<size_t, size_t>& bins_overall) override;

  // 在一个字内统计从指定位起连续的占用单元数。
  static inline ssize_t count_0s(slot_t slot_val, size_t start_pos);
  // 在一个字内统计从指定位起连续的空闲单元数。
  static inline ssize_t count_1s(slot_t slot_val, size_t start_pos);

  // Which l1[] word holds the packed 2-bit entry for slotset 'l1_idx', and
  // its bit shift within that word.
  // 将一级条目号拆成所在字下标和两位编码的移位量。
  static inline std::pair<size_t, size_t> l1_split(uint64_t l1_idx)
  {
    return { l1_idx / L1_ENTRIES_PER_SLOT,
             (l1_idx % L1_ENTRIES_PER_SLOT) * L1_ENTRY_WIDTH };
  }

  // Decoded L1 summary for slotset 'l1_idx': one of L1_ENTRY_FULL /
  // L1_ENTRY_PARTIAL / L1_ENTRY_NOT_USED / L1_ENTRY_FREE.
  // 读取指定底层组的两位摘要，不改变位图。
  inline slot_t l1_entry_at(uint64_t l1_idx) const
  {
    // 先定位目标编码，再屏蔽同字中的其他条目。
    auto [word, shift] = l1_split(l1_idx);
    return (l1[word] >> shift) & L1_ENTRY_MASK;
  }
  // 同步遍历全部空闲段，通知参数以底层单元计。
  void foreach_internal(std::function<void(uint64_t offset, uint64_t length)> notify);

  // Range- and count-bounded counterpart to foreach_internal(). Enumerates free
  // extents whose offsets (in L0 units, one bit per min_alloc_size) intersect
  // [l0_pos_start, l0_pos_end), emitting at most max_count of them (0 ==
  // unbounded). Each run is clipped to the window. Returns an L0 resume cursor:
  // >= l0_pos_end once the window is exhausted, otherwise the first unit past
  // the last emitted run (which may land in allocated space).
  // 分批返回窗口内相交的空闲段，返回值为下一次扫描的底层位号。
  uint64_t get_free_extents_internal(
    uint64_t l0_pos_start,
    uint64_t l0_pos_end,
    size_t max_count,
    std::function<void(uint64_t offset, uint64_t length)> notify);
};


// 紧凑布局只给出每字条目数，当前位图分配器使用上面的两位布局。
class AllocatorLevel01Compact : public AllocatorLevel01
{
  // 此布局声明每字覆盖八个子条目。
  uint64_t _children_per_slot() const override
  {
    return 8;
  }
public:
  void collect_stats(
    std::map<size_t, size_t>& bins_overall) override
  {
    // not implemented
  }
};

// 二级用一位索引八个一级字，统一管理搜索位置、可用量和各层修改。
template <class L1>
class AllocatorLevel02 : public AllocatorLevel, public AllocatorPerf
{
public:
  // 将实例上下文与名称交给分配器性能统计基类。
  AllocatorLevel02(CephContext* cct, std::string_view name)
    : AllocatorPerf(cct, name)
  {}

  uint64_t debug_get_free(uint64_t pos0 = 0, uint64_t pos1 = 0)
  {
    std::lock_guard l(lock);
    return l1.debug_get_free(pos0 * l1._children_per_slot() * bits_per_slot,
      pos1 * l1._children_per_slot() * bits_per_slot);
  }
  uint64_t debug_get_allocated(uint64_t pos0 = 0, uint64_t pos1 = 0)
  {
    std::lock_guard l(lock);
    return l1.debug_get_allocated(pos0 * l1._children_per_slot() * bits_per_slot,
      pos1 * l1._children_per_slot() * bits_per_slot);
  }

  // 读取当前可分配字节数，返回后其他请求仍可改变余额。
  uint64_t get_available()
  {
    // 与分配和归还共用一把锁，避免读到尚未同步的账面值。
    std::lock_guard l(lock);
    return available;
  }
  // 返回初始化时确定的底层单元字节数，扩容不改变它。
  inline uint64_t get_min_alloc_size() const
  {
    return l1.get_min_alloc_size();
  }
  void collect_stats(
    std::map<size_t, size_t>& bins_overall) override {

      std::lock_guard l(lock);
      l1.collect_stats(bins_overall);
  }
  // 将左邻空闲段从位图转给混合分配器，返回转移字节数。
  uint64_t claim_free_to_left(uint64_t offset) {
    // 查找、清位和扣账在同一临界区内，避免其他申请抢走相邻空间。
    std::lock_guard l(lock);
    // 先从底层取走左邻段并调整一级摘要。
    auto allocated = l1.claim_free_to_left_l1(offset);
    // 本次转移不能超过位图当前管理的可用量。
    ceph_assert(available >= allocated);
    available -= allocated;

    // 用原边界减去实际领取量，定位最左侧受影响的二级位。
    uint64_t l2_pos = (offset - allocated) / l2_granularity;
    uint64_t l2_pos_end =
      p2roundup(int64_t(offset), int64_t(l2_granularity)) / l2_granularity;
    // 重算相交组，仍含其他空闲单元的组必须保留提示。
    _mark_l2_on_l1(l2_pos, l2_pos_end);
    return allocated;
  }

  // 从给定字节偏移向右取走空闲段并同步各层状态。
  uint64_t claim_free_to_right(uint64_t offset) {
    std::lock_guard l(lock);
    // 持锁跨过整个转移过程，避免分配或归还插入两层更新之间。
    auto allocated = l1.claim_free_to_right_l1(offset);
    // 按下层实际连续领取量扣减可用字节。
    ceph_assert(available >= allocated);
    available -= allocated;

    // 右侧受影响范围从原偏移起，终点由领取长度决定。
    uint64_t l2_pos = (offset) / l2_granularity;
    int64_t end = offset + allocated;
    uint64_t l2_pos_end = p2roundup(end, int64_t(l2_granularity)) / l2_granularity;
    // 根据领取后剩余的一级空闲条目修正二级位。
    _mark_l2_on_l1(l2_pos, l2_pos_end);
    return allocated;
  }

  // 同步遍历整张位图，向外部回调交付设备字节区间。
  void foreach_internal(
    std::function<void(uint64_t offset, uint64_t length)> notify)
  {
    size_t alloc_size = get_min_alloc_size();
    // 将下层返回的单元起点和长度都换算成字节。
    auto multiply_by_alloc_size = [alloc_size, notify](size_t off, size_t len) {
      notify(off * alloc_size, len * alloc_size);
    };
    // 遍历和回调均在锁内执行，回调不能重入需要同一把锁的接口。
    std::lock_guard l(lock);
    // 使用一级摘要跳过占满组，仅下探混合组。
    l1.foreach_internal(multiply_by_alloc_size);
  }

  // 在字节窗口内分页枚举空闲段并返回下一次查询的字节位置。
  uint64_t get_free_extents_internal(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    std::function<void(uint64_t offset, uint64_t length)> notify)
  {
    // 拒绝逆序窗口，避免后续无符号差值回绕。
    ceph_assert(range_begin <= range_end);
    // 空窗口无需扫描，也不会触发通知。
    if (range_begin == range_end) {
      return range_end;
    }
    const uint64_t alloc_size = get_min_alloc_size();
    // Window expressed in L0 units (one bit per min_alloc_size).
    // 向外对齐以覆盖和窗口只有部分重合的首尾单元。
    const uint64_t l0_pos_start = range_begin / alloc_size;
    const uint64_t l0_pos_end   = p2roundup(range_end, alloc_size) / alloc_size;

    // Scale unit runs back to bytes, clipped to the exact byte window
    // (free extents are alloc-unit aligned, so only the boundary units clip).
    // 在回调前还原精确字节边界，避免报告请求之外的空间。
    auto emit = [&](uint64_t off, uint64_t len) {
      uint64_t lo = std::max(off * alloc_size, range_begin);
      uint64_t hi = std::min((off + len) * alloc_size, range_end);
      // 交付裁剪后的实际字节长度。
      notify(lo, hi - lo);
    };

    // 本批回调期间位图不变，下一批重新加锁时空间可能已经变化。
    std::lock_guard l(lock);
    // 下层按段数限制本次输出，返回值仍以单元计。
    uint64_t cursor =
      l1.get_free_extents_internal(l0_pos_start, l0_pos_end, max_count, emit);
    // 已扫完时返回原始字节终点，避免把向上取整的余量带给调用方。
    return cursor >= l0_pos_end ? range_end : cursor * alloc_size;
  }

  // [start, end) L0 bits covering the byte range.
  // 计算与字节范围相交的底层位区间，右端不包含在内。
  std::pair<uint64_t, uint64_t> bytes_to_l0_bit(
    uint64_t offset, uint64_t length) const
  {
    auto au = get_min_alloc_size();
    return { offset / au, p2roundup(offset + length, au) / au };
  }

  // [start, end) L2 bits covering the byte range.
  // 计算需更新的二级提示范围，每位覆盖一个一级字组。
  std::pair<uint64_t, uint64_t> bytes_to_l2_bit(
    uint64_t offset, uint64_t length) const
  {
    return { offset / l2_granularity,
             p2roundup(offset + length, l2_granularity) / l2_granularity };
  }

  // 在指定范围内只领取当前空闲部分，向调用方追加实际占用的物理段。
  int64_t claim_range_internal(
    uint64_t offset,
    uint64_t length,
    PExtentVector* extents)
  {
    const uint64_t alloc_size = get_min_alloc_size();

    // bluestore_pextent_t::length is 32 bit, so a longer run has to be
    // reported as several extents. Round down and align -- the cap itself
    // is not a multiple of the allocation unit.
    // 根据物理段长度字段的位宽确定单条可表示的字节上限。
    constexpr uint64_t cap =
      std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
    // 上限先向下对齐，拆出的每段都由完整分配单元组成。
    const uint64_t max_units = p2align(cap, alloc_size) / alloc_size;

    // (start, len) pairs in L0 units. Collected before anything is marked:
    // we must not mutate l0/l1 while the walk is reading them.
    // 暂存底层单元区间，使遍历和修改分成两个阶段。
    std::vector<std::pair<uint64_t, uint64_t>> free_runs;
    // 按拆分前的长度累计单元数，避免把输出条目数误作空间量。
    uint64_t units = 0;

    // 调用方已检查请求对齐和设备边界，先换算为底层位窗口。
    auto [l0_pos_start, l0_pos_end] = bytes_to_l0_bit(offset, length);

    // 从收集到占用一直持锁，其他请求不能在两步之间分走候选。
    std::lock_guard l(lock);
    // 数量限制传零，确保窗口内所有空闲段都被纳入。
    l1.get_free_extents_internal(
      l0_pos_start, l0_pos_end, 0,
      [&](uint64_t o, uint64_t len) {
        units += len;
        // 超过长度字段容量时切分前缀，逐步推进剩余段的起点。
        while (len > max_units) {
          free_runs.emplace_back(o, max_units);
          o += max_units;
          len -= max_units;
        }
        // 保留最后一段，包括恰好达到单段上限的情况。
        free_runs.emplace_back(o, len);
      });

    // Mark each run allocated at L0 and refresh the L1 summaries covering it,
    // then report it in bytes. Runs are alloc-unit aligned by construction.
    // 遍历结束后再逐段清位，不会改变扫描过程中读取的摘要。
    for (auto& [start, len] : free_runs) {
      // 只占用刚才确认为空闲的区间，原有占用部分不重复扣账。
      l1._mark_alloc_l1_l0(int64_t(start), int64_t(start + len));
      // 将领取的单元区间换回设备字节并追加到输出。
      extents->emplace_back(start * alloc_size, len * alloc_size);
    }

    // Re-summarize L2 over the whole window in one pass.
    // 全部底层修改完成后一次性刷新窗口内的二级提示。
    auto [l2_pos_start, l2_pos_end] = bytes_to_l2_bit(offset, length);
    _mark_l2_on_l1(l2_pos_start, l2_pos_end);

    // 以实际领取量扣账，窗口内没有空闲段时返回零。
    const uint64_t claimed = units * alloc_size;
    ceph_assert(available >= claimed);
    available -= claimed;
    return claimed;
  }

  // 在同一锁内读取两类组数，避免比值混用不同时间的计数。
  double get_fragmentation_internal() {
    std::lock_guard l(lock);
    return l1.get_fragmentation();
  }

  // 扩大三层位图的覆盖范围，尚未导入的新空间继续视为占用。
  void expand(uint64_t new_capacity, uint64_t old_capacity)
  {
    // 只允许增长，缩小位图会丢失已有单元的分配状态。
    ceph_assert(new_capacity >= old_capacity);
    // 与分配和枚举互斥，防止数组扩容使正在使用的引用失效。
    std::lock_guard l(lock);

    // 即使二级数组大小不变，下层也可能需要增加字组。
    l1.expand(new_capacity, old_capacity);

    // 用一个二级字的覆盖容量对齐，判断顶层是否也需增长。
    auto new_aligned_capacity =
      p2roundup((int64_t)new_capacity, (int64_t)l2_granularity * L1_ENTRIES_PER_SLOT);
    auto old_aligned_capacity =
      p2roundup((int64_t)old_capacity, (int64_t)l2_granularity * L1_ENTRIES_PER_SLOT);

    // 现有二级填充位足够时，保留下层扩容结果即可返回。
    if (new_aligned_capacity == old_aligned_capacity) {
      return;
    }

    // L1 left the new space allocated
    size_t new_elem_count = new_aligned_capacity / l2_granularity / L1_ENTRIES_PER_SLOT;
    // 新增提示全部清零，待实际归还空间后才允许搜索命中。
    l2.resize(new_elem_count, all_slot_clear);
  }

protected:
  // 实例锁保护三层位图、搜索位置和可用量，分配与归还共用。
  ceph::mutex lock = ceph::make_mutex("AllocatorLevel02::lock");
  // 内嵌下层对象持有精确空闲位、一级摘要和分类计数。
  L1 l1;
  // 二级每个置位只承诺对应的一级字组仍有空闲。
  slot_vector_t l2;
  // 初始化后固定为八个一级字覆盖的设备字节数。
  uint64_t l2_granularity = 0; // space per entry
  // 以字节累计已经开放而尚未分出的空间。
  uint64_t available = 0;
  // 下次搜索的二级位号，按二级字边界记录，零表示从头查找。
  uint64_t last_pos = 0;

  enum {
    // 此处常量用于二级字的六十四个位，与下层每字三十二条摘要不同。
    L1_ENTRIES_PER_SLOT = bits_per_slot, // 64
  };

  // 返回每个二级字可索引的一级字组数。
  uint64_t _children_per_slot() const override
  {
    return L1_ENTRIES_PER_SLOT;
  }
  // 返回一个二级提示位覆盖的字节跨度。
  uint64_t _level_granularity() const override
  {
    return l2_granularity;
  }

  // 初始化三层索引，BitmapAllocator 传假以便随后逐段导入空闲空间。
  void _init(uint64_t capacity, uint64_t _alloc_unit, bool mark_as_free = true)
  {
    // 单元大小必须是二的幂，后续边界取整依赖这一前提。
    ceph_assert(std::has_single_bit(_alloc_unit));
    // 先初始化下层，二级跨度依赖一级条目大小和每字条目数。
    l1._init(capacity, _alloc_unit, mark_as_free);

    // 一个二级位汇总八个一级字中所有条目的空间。
    l2_granularity =
      l1._level_granularity() * l1._children_per_slot() * slots_per_slotset;

    // capacity to have slot alignment at l2
    // 向上补齐到整个二级字，数组尾部可能包含无效提示位。
    auto aligned_capacity =
      p2roundup((int64_t)capacity, (int64_t)l2_granularity * L1_ENTRIES_PER_SLOT);
    size_t elem_count = aligned_capacity / l2_granularity / L1_ENTRIES_PER_SLOT;
    // we use set bit(s) as a marker for (partially) free entry
    // 按初始空闲策略填充二级位，与下层状态一致。
    l2.resize(elem_count, mark_as_free ? all_slot_set : all_slot_clear);

    // 仅全空闲初始化需要主动排除超出容量的提示位。
    if (mark_as_free) {
      // capacity to have slotset alignment at l1
      // 不足一个二级跨度的尾部仍可能含有效单元，向上取整后再屏蔽。
      auto l2_pos_no_use =
	p2roundup((int64_t)capacity, (int64_t)l2_granularity) / l2_granularity;
      // 把纯填充位清零，防止搜索访问不存在的下层组。
      _mark_l2_allocated(l2_pos_no_use, aligned_capacity / l2_granularity);
      // 账面只计入容量内完整的分配单元。
      available = p2align(capacity, _alloc_unit);
    } else {
      // 初始全占用时账面为零，由后续导入增加可用量。
      available = 0;
    }
  }

  // 清除指定半开范围内的二级提示，跳过已无可用空间的组。
  void _mark_l2_allocated(int64_t l2_pos, int64_t l2_pos_end)
  {
    auto d = L1_ENTRIES_PER_SLOT;
    // 检查排他终点与二级数组规模，位置以位为单位。
    ceph_assert(0 <= l2_pos_end);
    ceph_assert((int64_t)l2.size() >= (l2_pos_end / d));

    // 每轮仅清除当前位，保留同字中的其他提示。
    while (l2_pos < l2_pos_end) {
      l2[l2_pos / d] &= ~(slot_t(1) << (l2_pos % d));
      ++l2_pos;
    }
  }

  // 归还后，相交的每个一级字组都至少有一个可用单元。
  void _mark_l2_free(int64_t l2_pos, int64_t l2_pos_end)
  {
    auto d = L1_ENTRIES_PER_SLOT;
    // 按二级字宽检查传入终点对应的下标范围。
    ceph_assert(0 <= l2_pos_end);
    ceph_assert((int64_t)l2.size() >= (l2_pos_end / d));

    // 逐位置一，使下一次搜索能够重新发现归还的空间。
    while (l2_pos < l2_pos_end) {
        l2[l2_pos / d] |= (slot_t(1) << (l2_pos % d));
        ++l2_pos;
    }
  }

  // 占用后从一级摘要重算二级位，不能假定相交组已全部用完。
  void _mark_l2_on_l1(int64_t l2_pos, int64_t l2_pos_end)
  {
    auto d = L1_ENTRIES_PER_SLOT;
    // 开始下探前检查二级终点的范围。
    ceph_assert(0 <= l2_pos_end);
    ceph_assert((int64_t)l2.size() >= (l2_pos_end / d));

    // 将二级位区间展开为一级字下标区间。
    auto idx = l2_pos * slots_per_slotset;
    auto idx_end = l2_pos_end * slots_per_slotset;
    // 每组先假定已占满，任一非零字即可推翻该判断。
    bool all_allocated = true;
    // 逐组扫描，最多检查八个一级字即可确定一个提示位。
    while (idx < idx_end) {
      // 发现仍有可用空间时直接跳至当前组尾。
      if (!l1._is_slot_fully_allocated(idx)) {
        all_allocated = false;
        // 先前进一个字再向上对齐，避免停留在当前组首。
        idx = p2roundup(int64_t(++idx), int64_t(slots_per_slotset));
      }
      else {
        // 当前字全零，还需检查同组后续字。
        ++idx;
      }
      // 到达组边界后按最终判断写回一次。
      if ((idx % slots_per_slotset) == 0) {
        // 八个字均无空闲时清除二级提示。
        if (all_allocated) {
          l2[l2_pos / d] &= ~(slot_t(1) << (l2_pos % d));
        }
        else {
          // 仍有空闲位就继续允许后续请求下探。
          l2[l2_pos / d] |= (slot_t(1) << (l2_pos % d));
        }
        // 为下一组重新初始化判断并推进二级位号。
        all_allocated = true;
        ++l2_pos;
      }
    }
  }

  // 从提示位置环绕搜索并累加实际分配量，空间不足时保留已取得的区间。
  void _allocate_l2(uint64_t length,
    uint64_t min_length,
    uint64_t max_length,
    int64_t hint,
    
    uint64_t* allocated,
    interval_vector_t* res)
  {
    // 保存进入时的累计量，以便仅扣除本次新增字节。
    uint64_t prev_allocated = *allocated;
    uint64_t d = L1_ENTRIES_PER_SLOT;
    // 连续搜索不跨二级位，最小请求单位不能超过单个搜索窗口。
    ceph_assert(min_length <= l2_granularity);
    // 显式段长上限须容纳完整单位，零表示未指定上限。
    ceph_assert(max_length == 0 || max_length >= min_length);
    ceph_assert(max_length == 0 || (max_length % min_length) == 0);
    // 请求量至少包含一个单位，且不能留有不足一单位的尾数。
    ceph_assert(length >= min_length);
    ceph_assert((length % min_length) == 0);

    // 未指定上限或上限过大时，单段最多输出 2 GiB，避免超出物理段长度字段。
    uint64_t cap = 1ull << 31;
    if (max_length == 0 || max_length >= cap) {
      max_length = cap;
    }

    // 每个二级位对应的一级条目数用于计算下探窗口。
    uint64_t l1_w = slots_per_slotset * l1._children_per_slot();

    auto lock_wait_start = mono_clock::now();

    // 持锁完成余额检查、搜索、占用和扣账，防止两个请求选中同一段。
    std::lock_guard l(lock);

    auto lock_acquired = mono_clock::now();

    // 总量连一个请求单位都不足时无需扫描，退出时自动释放锁。
    if (available < min_length) {
      logger->tinc_with_max(
        l_bluestore_allocator_alloc_process_lat,
        mono_clock::now() - lock_acquired);
      logger->tinc_with_max(
        l_bluestore_allocator_lock_wait_lat,
        lock_acquired - lock_wait_start);
      // 保留传入的累计量和结果，外层根据实际增量判断是否失败。
      return;
    }
    // 提示为负一时沿用上轮位置，否则按提示字节偏移重选起点。
    if (hint != -1) {
      // 有效提示向下对齐到二级字首，超出数组时回到开头。
      last_pos = (hint / (d * l2_granularity)) < l2.size() ? p2align(hint / l2_granularity, d) : 0;
    }
    // 当前扫描位号随字推进，另存原起点用于限制回绕范围。
    auto l2_pos = last_pos;
    auto last_pos0 = last_pos;
    // 将起始位号转换成二级数组下标，首轮扫描至数组末尾。
    auto pos = last_pos / d;
    auto pos_end = l2.size();
    // outer loop below is intended to optimize the performance by
    // avoiding 'modulo' operations inside the internal loop.
    // Looks like they have negative impact on the performance
    // 第一轮扫描起点以后的字，第二轮只扫描原起点之前的字。
    for (auto i = 0; i < 2; ++i) {
      // 尚有缺口才继续，已满足的请求不会在回绕时重复分配。
      for(; length > *allocated && pos < pos_end; ++pos) {
	slot_t& slot_val = l2[pos];
	size_t free_pos = 0;
	bool all_set = false;
	// 字内所有提示均关闭时跳过整字，并更新下次搜索位置。
	if (slot_val == all_slot_clear) {
	  l2_pos += d;
	  last_pos = l2_pos;
	  continue;
	// 全一字只说明每个子组都有空闲，可以逐位访问而无需再查找。
	} else if (slot_val == all_slot_set) {
	  free_pos = 0;
	  all_set = true;
	} else {
	  // 混合字从最低的有效提示位开始下探。
	  free_pos = find_next_set_bit(slot_val, 0);
	  ceph_assert(free_pos < bits_per_slot);
	}
	// 依次尝试当前字内有空闲提示的一级窗口。
	do {
	  ceph_assert(length > *allocated);
	  // 用全局二级位号展开一级范围，向下层传递共享的累计量与结果。
	  bool empty = l1._allocate_l1(length,
	    min_length,
	    max_length,
	    (l2_pos + free_pos) * l1_w,
	    (l2_pos + free_pos + 1) * l1_w,
	    allocated,
	    res);
	  // 只有整个子组已无空闲才清位，当前粒度用不了的碎片仍要保留。
	  if (empty) {
	    slot_val &= ~(slot_t(1) << free_pos);
	  }
	  // 已满足请求或当前字没有剩余候选时结束字内扫描。
	  if (length <= *allocated || slot_val == all_slot_clear) {
	    break;
	  }
	  ++free_pos;
	  // 原字并非全一时需跳过没有空闲的后续子组。
	  if (!all_set) {
	    free_pos = find_next_set_bit(slot_val, free_pos);
	  }
	} while (free_pos < bits_per_slot);
	// 记住本次检查的字首，下一次仍可复用其中的剩余空间。
	last_pos = l2_pos;
	l2_pos += d;
      }
      // 回绕至零，并以原起始字为排他终点，避免重复搜索。
      l2_pos = 0;
      pos = 0;
      pos_end = last_pos0 / d;
    }

    ++l2_allocs;
    // 仅按本轮实际得到的字节数扣账，短分配也已占用空间。
    auto allocated_here = *allocated - prev_allocated;
    // 余额必须覆盖已交付的增量，不能按最初请求总量扣减。
    ceph_assert(available >= allocated_here);
    available -= allocated_here;

    logger->tinc_with_max(
      l_bluestore_allocator_alloc_process_lat,
      mono_clock::now() - lock_acquired);
    logger->tinc_with_max(
      l_bluestore_allocator_lock_wait_lat,
      lock_acquired - lock_wait_start);
  }

// Ceph 的区间集合重载在同一把锁内逐段恢复底层位和二级提示，最后按归还总量入账。
#ifndef NON_CEPH_BUILD
  // to provide compatibility with BlueStore's allocator interface
  void _free_l2(const interval_set<uint64_t> & rr)
  {
    uint64_t released = 0;
    std::lock_guard l(lock);
    for (auto r : rr) {
      released += l1._free_l1(r.first, r.second);
      uint64_t l2_pos = r.first / l2_granularity;
      uint64_t l2_pos_end = p2roundup(int64_t(r.first + r.second), int64_t(l2_granularity)) / l2_granularity;

      _mark_l2_free(l2_pos, l2_pos_end);
    }
    available += released;
  }
#endif

  // 接收带字节偏移和长度的区间序列，调用方须排除重复归还。
  template <typename T>
  void _free_l2(const T& rr)
  {
    uint64_t released = 0;
    // 批量归还期间保持互斥，直到空闲位与可用量同时更新完毕。
    std::lock_guard l(lock);
    // 逐段恢复空间，不能把不相邻区间之间的占用部分也归还。
    for (auto r : rr) {
      // 按下层覆盖的完整分配单元累计实际归还字节。
      released += l1._free_l1(r.offset, r.length);
      // 将本段字节边界向外扩展到所有相交的二级位。
      uint64_t l2_pos = r.offset / l2_granularity;
      uint64_t l2_pos_end = p2roundup(int64_t(r.offset + r.length), int64_t(l2_granularity)) / l2_granularity;

      // 每个相交组都已获得空闲单元，可以直接打开提示。
      _mark_l2_free(l2_pos, l2_pos_end);
    }
    // 全部区间更新完毕后一次性增加可用量。
    available += released;
  }

  // 初始化移除已导入的空闲范围，要求调用方提供尚未占用的单元。
  void _mark_allocated(uint64_t o, uint64_t len)
  {
    // 以字节首尾定位所有需要重新判断的二级位。
    uint64_t l2_pos = o / l2_granularity;
    uint64_t l2_pos_end = p2roundup(int64_t(o + len), int64_t(l2_granularity)) / l2_granularity;

    // 持锁跨过下层清位、余额扣减和上层重算。
    std::lock_guard l(lock);
    // 按下层覆盖的字节数扣账，不会自动剔除重复标记。
    auto allocated = l1._mark_alloc_l1(o, len);
    ceph_assert(available >= allocated);
    available -= allocated;
    // 部分占用可能仍留有余量，须读取一级摘要再决定是否清位。
    _mark_l2_on_l1(l2_pos, l2_pos_end);
  }

  // 导入一段已确认可用的空间，包括恢复扫描得到的连续零位区间。
  void _mark_free(uint64_t o, uint64_t len)
  {
    // 将字节范围换算成二级提示位的半开区间。
    uint64_t l2_pos = o / l2_granularity;
    uint64_t l2_pos_end = p2roundup(int64_t(o + len), int64_t(l2_granularity)) / l2_granularity;

    // 让分配请求只能看到导入前或导入完成后的状态。
    std::lock_guard l(lock);
    // 下层置位并更新组数，返回覆盖字节数用于增加余额。
    available += l1._free_l1(o, len);
    // 归还已确定带来空闲单元，直接设置对应二级提示。
    _mark_l2_free(l2_pos, l2_pos_end);
  }
  // 关闭时只重置搜索起点，位图数组随对象析构释放。
  void _shutdown()
  {
    // 此处不取实例锁，调用方需避免与搜索并发修改游标。
    last_pos = 0;
  }
};

#endif
