// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Bitmap based in-memory allocator implementation.
 * Author: Igor Fedotov, ifedotov@suse.com
 *
 */

#include "fastbmap_allocator_impl.h"

uint64_t AllocatorLevel::l0_dives = 0;
uint64_t AllocatorLevel::l0_iterations = 0;
uint64_t AllocatorLevel::l0_inner_iterations = 0;
uint64_t AllocatorLevel::alloc_fragments = 0;
uint64_t AllocatorLevel::alloc_fragments_fast = 0;
uint64_t AllocatorLevel::l2_allocs = 0;

// 保留候选起点，只将长度向下截成整数个最小请求单位。
inline interval_t _align2units(uint64_t offset, uint64_t len, uint64_t min_length)
{
  // 不足一个单位时返回空段，调用处的三个参数须使用同一量纲。
  return len >= min_length ?
    interval_t(offset, p2align<uint64_t>(len, min_length)) :
    interval_t();
}

// 扫描半开位区间，返回最长可用段，并单独传出可与下一组拼接的原始尾段。
interval_t AllocatorLevel01Loose::_get_longest_from_l0(uint64_t pos0,
  uint64_t pos1, uint64_t min_length, interval_t* tail) const
{
  interval_t res;
  // 空窗口直接返回空结果，不读取位图也不消费传入的尾段。
  if (pos0 >= pos1) {
    return res;
  }
  auto pos = pos0;

  // 候选段可从上一组开始，长度暂用最小分配单元数表示。
  interval_t res_candidate;
  // 相邻部分空闲组之间才由调用者传入非空尾段。
  if (tail->length != 0) {
    // 上一轮输出的是字节区间，两个量都必须能无损换回位数。
    ceph_assert((tail->offset % l0_granularity) == 0);
    ceph_assert((tail->length % l0_granularity) == 0);
    res_candidate.offset = tail->offset / l0_granularity;
    res_candidate.length = tail->length / l0_granularity;
  }
  // 先清掉旧尾段，只有本窗口最后一位空闲时才重新填入。
  *tail = interval_t();

  auto d = bits_per_slot;
  // 取出首字并移去窗口之前的低位，最低位对应当前扫描位置。
  slot_t bits = l0[pos / d];
  bits >>= pos % d;
  bool end_loop = false;
  // 将请求粒度从字节换成位数，供每次结算候选长度使用。
  auto min_granules = min_length / l0_granularity;

  // 每轮消耗一个完整字或一位，直到扫描位置到达排他终点。
  do {
    // 到新字边界时重新取数，避免继续使用移空的旧字。
    if ((pos % d) == 0) {
      bits = l0[pos / d];
      // 只有整个字都在窗口内，才允许一次跳过六十四位。
      if (pos1 - pos >= d) {
        switch(bits) {
	  // 全一字可整体接到正在累计的空闲段上。
	  case all_slot_set:
	    // slot is totally free
	    // 没有前缀时才记录起点，保留从前一组延伸来的位置。
	    if (!res_candidate.length) {
	      res_candidate.offset = pos;
	    }
	    // 同步推进连续长度和扫描位置。
	    res_candidate.length += d;
	    pos += d;
	    end_loop = pos >= pos1;
	    // 恰好扫到末端时没有后续占用位触发结算。
	    if (end_loop) {
	      // 先保存未经取整的尾段，下一组的前缀可能补足一个单位。
	      *tail = res_candidate;
	      // 只让满足请求粒度的部分参与最长段比较。
	      res_candidate = _align2units(res_candidate.offset,
		res_candidate.length, min_granules);
	      // 等长时保留先遇到的候选。
	      if(res.length < res_candidate.length) {
		res = res_candidate;
	      }
	    }
	    continue;
	  // 全零字截断此前空闲段，整字都无需逐位判断。
	  case all_slot_clear:
	    // slot is totally allocated
	    // 将截断处之前的连续长度向下取整。
	    res_candidate = _align2units(res_candidate.offset,
	      res_candidate.length, min_granules);
	    // 只有更长的可分配段才替换当前结果。
	    if (res.length < res_candidate.length) {
	      res = res_candidate;
	    }
	    // 清空候选后越过占用字，后面的空闲位必须另起一段。
	    res_candidate = interval_t();
	    pos += d;
	    end_loop = pos >= pos1;
	    continue;
	}
      }
    } //if ((pos % d) == 0)

    // 混合字或边界残字每次只消费一位，位置先推进到下一位。
    end_loop = ++pos >= pos1;
    // 移位后的最低位为一表示当前单元空闲。
    if (bits & 1) {
      // item is free
      // 新段起点要扣回刚才预增的一位。
      if (!res_candidate.length) {
	res_candidate.offset = pos - 1;
      }
      ++res_candidate.length;
      // 若最后一位空闲，同时保留原始尾段和对齐后的候选。
      if (end_loop) {
	*tail = res_candidate;
	res_candidate = _align2units(res_candidate.offset,
	  res_candidate.length, min_granules);
	// 末段也要与窗口内已经闭合的段比较。
	if (res.length < res_candidate.length) {
	  res = res_candidate;
	}
      }
    } else {
      // 遇到零位就结算之前的连续段，不能跨过占用单元拼接。
      res_candidate = _align2units(res_candidate.offset,
	res_candidate.length, min_granules);
      // 比较取整后的长度，未满一个单位的段不会入选。
      if (res.length < res_candidate.length) {
	res = res_candidate;
      }
      // 下一位若空闲就从新起点开始累计。
      res_candidate = interval_t();
    }
    // 将尚未检查的下一位移到最低位。
    bits >>= 1;
  } while (!end_loop);
  // 最长段和尾段都换回字节，前者供分配，后者供下一轮扫描。
  res.offset *= l0_granularity;
  res.length *= l0_granularity;
  tail->offset *= l0_granularity;
  tail->length *= l0_granularity;
  return res;
}

// 按指定停止条件扫描一级摘要，分别记录全空闲组和部分空闲组中的候选。
void AllocatorLevel01Loose::_analyze_partials(uint64_t pos_start,
  uint64_t pos_end, uint64_t length, uint64_t min_length, int mode,
  search_ctx_t* ctx)
{
  auto d = L1_ENTRIES_PER_SLOT;
  // 遍历以完整的一级字为单位，起止位置都须落在字边界。
  ceph_assert((pos_start % d) == 0);
  ceph_assert((pos_end % d) == 0);

  // 每个两位摘要对应八个底层字，共五百一十二个分配单元。
  uint64_t l0_w = slots_per_slotset * L0_ENTRIES_PER_SLOT;

  // 维护跨字递增的一级条目号，供候选换算物理偏移。
  uint64_t l1_pos = pos_start;
  const interval_t empty_tail;
  // 保存上一部分空闲组末尾的连续空闲字节段。
  interval_t prev_tail;

  // 用期望的下一组位置判定全空闲组之间是否连续。
  uint64_t next_free_l1_pos = 0;
  // 每轮取一个一级字的副本，逐次右移解码其中的摘要。
  for (auto pos = pos_start / d; pos < pos_end / d; ++pos) {
    slot_t slot_val = l1[pos];
    // FIXME minor: code below can be optimized to check slot_val against
    // all_slot_set(_clear) value

    // 从低位起依次处理三十二个两位条目。
    for (auto c = 0; c < d; c++) {
      switch (slot_val & L1_ENTRY_MASK) {
      case L1_ENTRY_FREE:
        // 全空闲组单独累计，不沿用部分空闲组的尾段。
        prev_tail  = empty_tail;
        // 第一次遇到整组空闲时记录连续区间起点。
        if (!ctx->free_count) {
          ctx->free_l1_pos = l1_pos;
        // 中间夹有其他状态时，先判断原先保留的整组区间是否可用。
        } else if (l1_pos != next_free_l1_pos){
	  auto o = ctx->free_l1_pos * l1_granularity;
	  auto l = ctx->free_count * l1_granularity;
          // check if already found extent fits min_length after alignment
	  // 原区间已够一个单位就保留它，此处只退出当前条目的分支。
	  if (_align2units(o, l, min_length).length >= min_length) {
	    break;
	  }
	  // if not - proceed with the next one
          // 原区间过短，改从当前全空闲组重新计数。
          ctx->free_l1_pos = l1_pos;
          ctx->free_count = 0;
	}
	// 记录下一次可以无缝接续的位置，并计入当前组。
	next_free_l1_pos = l1_pos + 1;
        ++ctx->free_count;
        // 请求恰为一组时，首个全空闲组即可满足搜索目标。
        if (mode == STOP_ON_EMPTY) {
          return;
        }
        break;
      case L1_ENTRY_FULL:
        // 全部占用的组使两侧空闲位无法拼接。
        prev_tail = empty_tail;
        break;
      case L1_ENTRY_PARTIAL:
	interval_t longest;
        // 统计已检查的混合组，不能据此推断有满足粒度的区间。
        ++ctx->partial_count;

        // 下探本组的底层位，连同紧邻混合组留下的尾段一起比较。
        longest = _get_longest_from_l0(l1_pos * l0_w, (l1_pos + 1) * l0_w, min_length, &prev_tail);

        // 在各组返回的最长段中寻找能一次满足剩余请求的候选。
        if (longest.length >= length) {
          // 首次命中或新候选更短时更新，保留能满足请求的较小候选。
          if ((ctx->affordable_len == 0) ||
              ((ctx->affordable_len != 0) &&
                (longest.length < ctx->affordable_len))) {
            ctx->affordable_len = longest.length;
	    ctx->affordable_offs = longest.offset;
          }
        }
        // 另存能提供至少一个单位的较短候选，整笔无法满足时仍可推进。
        if (longest.length >= min_length &&
	    (ctx->min_affordable_len == 0 ||
	      (longest.length < ctx->min_affordable_len))) {

          // 记录可分配的字节长度及其对应起点。
          ctx->min_affordable_len = p2align<uint64_t>(longest.length, min_length);
	  ctx->min_affordable_offs = longest.offset;
        }
        // 单个底层单元的请求遇到首个混合组便可停止。
        if (mode == STOP_ON_PARTIAL) {
          return;
        }
        break;
      }
      // 移去已读的两位，同时推进全局条目号。
      slot_val >>= L1_ENTRY_WIDTH;
      ++l1_pos;
    }
  }
  // 只有走完全部条目才设置完成标志，提前返回时保持为假。
  ctx->fully_processed = true;
}

// 根据修改后的底层位重算一级摘要，并同步修正碎片统计所用的组数。
void AllocatorLevel01Loose::_mark_l1_on_l0(int64_t l0_pos, int64_t l0_pos_end)
{
  // 空范围不触碰摘要和计数。
  if (l0_pos == l0_pos_end) {
    return;
  }
  auto d0 = bits_per_slotset;
  uint64_t l1_w = L1_ENTRIES_PER_SLOT;
  // this should be aligned with slotset boundaries
  // 两端必须覆盖完整组，否则仅凭被修改的部分无法判定整组状态。
  ceph_assert(0 == (l0_pos % d0));
  ceph_assert(0 == (l0_pos_end % d0));

  // 将位范围换算成底层字下标，逐组扫描。
  int64_t idx = l0_pos / bits_per_slot;
  int64_t idx_end = l0_pos_end / bits_per_slot;
  // 用保留编码表示本组尚未看到任何字。
  slot_t mask_to_apply = L1_ENTRY_NOT_USED;

  // 每完成八个底层字才推进一个一级条目。
  auto l1_pos = l0_pos / d0;

  // 每轮检查一个字，一旦确定组内有两种状态即可跳到组尾。
  while (idx < idx_end) {
    // 全零字表示其中所有单元均已分配。
    if (l0[idx] == all_slot_clear) {
      // if not all prev slots are allocated then no need to check the
      // current slot set, it's partial
      ++idx;
      // 首字全零时暂定整组占满，后续字仍可能推翻这一判断。
      if (mask_to_apply == L1_ENTRY_NOT_USED) {
	mask_to_apply = L1_ENTRY_FULL;
      // 已见过空闲位又遇到全零字，剩余字不会改变混合状态。
      } else if (mask_to_apply != L1_ENTRY_FULL) {
	idx = p2roundup(idx, int64_t(slots_per_slotset));
        mask_to_apply = L1_ENTRY_PARTIAL;
      }
    // 全一字说明本字的六十四个单元都空闲。
    } else if (l0[idx] == all_slot_set) {
      // if not all prev slots are free then no need to check the
      // current slot set, it's partial
      ++idx;
      // 首字全一时先按整组空闲继续检查。
      if (mask_to_apply == L1_ENTRY_NOT_USED) {
	mask_to_apply = L1_ENTRY_FREE;
      // 之前已有占用位，可以直接跳到下一组边界。
      } else if (mask_to_apply != L1_ENTRY_FREE) {
	idx = p2roundup(idx, int64_t(slots_per_slotset));
        mask_to_apply = L1_ENTRY_PARTIAL;
      }
    } else {
      // no need to check the current slot set, it's partial
      // 单字内就有零和一，无需再查看本组其他字。
      mask_to_apply = L1_ENTRY_PARTIAL;
      ++idx;
      idx = p2roundup(idx, int64_t(slots_per_slotset));
    }
    // 到组尾才回写一次摘要，避免把中间判断计入统计。
    if ((idx % slots_per_slotset) == 0) {
      // 保留编码只能用于临时判断，不能写入一级位图。
      ceph_assert(mask_to_apply != L1_ENTRY_NOT_USED);
      // 定位目标两位，保留同字内其余三十一个摘要。
      uint64_t shift = (l1_pos % l1_w) * L1_ENTRY_WIDTH;
      slot_t& slot_val = l1[l1_pos / l1_w];
      auto mask = slot_t(L1_ENTRY_MASK) << shift;

      // 覆盖前提取旧状态，先撤销该组对旧类别的贡献。
      slot_t old_mask = (slot_val & mask) >> shift;
      switch(old_mask) {
      // 原先全空闲的组从整组空闲数中移除。
      case L1_ENTRY_FREE:
	unalloc_l1_count--;
	break;
      // 原先混合的组从部分空闲数中移除。
      case L1_ENTRY_PARTIAL:
	partial_l1_count--;
	break;
      }
      // 清除旧编码后再写新编码，避免残留的高位改变含义。
      slot_val &= ~mask;
      slot_val |= slot_t(mask_to_apply) << shift;
      // 按新状态重新计数，占满的组不计入任何空闲类别。
      switch(mask_to_apply) {
      case L1_ENTRY_FREE:
	unalloc_l1_count++;
	break;
      case L1_ENTRY_PARTIAL:
	partial_l1_count++;
	break;
      }
      // 重置临时状态，让下一组从自己的首字开始判断。
      mask_to_apply = L1_ENTRY_NOT_USED;
      ++l1_pos;
    }
  }
}

// 清除半开区间内的空闲位，由调用方更新上层摘要和可用字节数。
void AllocatorLevel01Loose::_mark_alloc_l0(int64_t l0_pos_start,
  int64_t l0_pos_end)
{
  auto d0 = L0_ENTRIES_PER_SLOT;

  int64_t pos = l0_pos_start;
  // 从首字的实际起点构造单比特掩码。
  slot_t bits = (slot_t)1 << (l0_pos_start % d0);
  slot_t* val_s = l0.data() + (pos / d0);
  // 起点加一再向上取整，起点已对齐时也能处理完整首字。
  int64_t pos_e = std::min(l0_pos_end, p2roundup<int64_t>(l0_pos_start + 1, d0));
  // 首字逐位清除，保留起点前和同字终点后的其他分配状态。
  while (pos < pos_e) {
    (*val_s) &= ~bits;
    bits <<= 1;
    pos++;
  }
  // 将排他终点向下对齐，划出可以整字清零的中间部分。
  pos_e = std::min(l0_pos_end, p2align<int64_t>(l0_pos_end, d0));
  // 指针仍停在上一个已处理字，先前进再覆盖下一整字。
  while (pos < pos_e) {
    *(++val_s) = all_slot_clear;
    pos += d0;
  }
  // 若有尾部余位，从下一字的最低位重新开始。
  bits = 1;
  ++val_s;
  // 只清到排他终点，尾字剩余高位仍由其他区间使用。
  while (pos < l0_pos_end) {
    (*val_s) &= ~bits;
    bits <<= 1;
    pos++;
  }
}

// 在给定一级范围内占用一段连续空间，单段输出上限留给外层拆分。
interval_t AllocatorLevel01Loose::_allocate_l1_contiguous(uint64_t length,
  uint64_t min_length, uint64_t max_length,
  uint64_t pos_start, uint64_t pos_end)
{
  // 默认零长度表示本轮没有可接受的候选。
  interval_t res = { 0, 0 };
  uint64_t l0_w = slots_per_slotset * L0_ENTRIES_PER_SLOT;

  // 只要一个底层单元时优先填混合组里的空洞。
  if (unlikely(length <= l0_granularity)) {
    search_ctx_t ctx;
    // 找到首个混合组即可停止，同时保留此前遇到的全空闲组。
    _analyze_partials(pos_start, pos_end, l0_granularity, l0_granularity,
      STOP_ON_PARTIAL, &ctx);

    // check partially free slot sets first (including neighboring),
    // full length match required.
    // 若混合组能满足请求，就无需拆开新的空闲组。
    if (ctx.affordable_len) {
      // allocate as specified
      ceph_assert(ctx.affordable_len >= length);
      auto pos = ctx.affordable_offs / l0_granularity;
      // 只清除候选起点的一位，同时刷新其一级摘要。
      _mark_alloc_l1_l0(pos, pos + 1);
      res = interval_t(ctx.affordable_offs, length);
      return res;
    }

    // allocate from free slot sets
    // 没有合适的混合组时，从记录的全空闲组前端截取。
    if (ctx.free_count) {
      auto l = std::min(length, ctx.free_count * l1_granularity);
      ceph_assert((l % l0_granularity) == 0);
      // 将组号和本次字节数换算成底层排他位号。
      auto pos_end = ctx.free_l1_pos * l0_w + l / l0_granularity;

      // 标记实际截取的位范围后才返回对应字节段。
      _mark_alloc_l1_l0(ctx.free_l1_pos * l0_w, pos_end);
      res = interval_t(ctx.free_l1_pos * l1_granularity, l);
      return res;
    }
  // 请求恰好覆盖一组时，优先寻找整组空闲的条目。
  } else if (unlikely(length == l1_granularity)) {
    search_ctx_t ctx;
    // 遇到首个全空闲组即停，避免继续下探后面的混合组。
    _analyze_partials(pos_start, pos_end, length, min_length, STOP_ON_EMPTY, &ctx);

    // allocate using contiguous extent found at l1 if any
    // 整组候选优先于此前发现的跨混合组候选。
    if (ctx.free_count) {

      auto l = std::min(length, ctx.free_count * l1_granularity);
      ceph_assert((l % l0_granularity) == 0);
      // 用组起点加上本次占用的单元数求排他终点。
      auto pos_end = ctx.free_l1_pos * l0_w + l / l0_granularity;

      // 同步修改底层位与一级摘要，返回值仍以字节计。
      _mark_alloc_l1_l0(ctx.free_l1_pos * l0_w, pos_end);
      res = interval_t(ctx.free_l1_pos * l1_granularity, l);

      return res;
    }

    // we can terminate earlier on free entry only
    // 未找到全空闲组意味着没有触发提前停止。
    ceph_assert(ctx.fully_processed);

    // check partially free slot sets first (including neighboring),
    // full length match required.
    // 相邻混合组的尾部和头部仍可能拼出完整请求。
    if (ctx.affordable_len) {
      ceph_assert(ctx.affordable_len >= length);
      ceph_assert((length % l0_granularity) == 0);
      auto pos_start = ctx.affordable_offs / l0_granularity;
      auto pos_end = (ctx.affordable_offs + length) / l0_granularity;
      // 只占用请求所需前缀，保留候选多出的空闲位。
      _mark_alloc_l1_l0(pos_start, pos_end);
      res = interval_t(ctx.affordable_offs, length);
      return res;
    }
    // 整组请求无法一次满足时，允许先取满足最小粒度的短段。
    if (ctx.min_affordable_len) {
      auto pos_start = ctx.min_affordable_offs / l0_granularity;
      auto pos_end = (ctx.min_affordable_offs + ctx.min_affordable_len) / l0_granularity;
      // 按短段的实际边界标记，外层将继续申请差额。
      _mark_alloc_l1_l0(pos_start, pos_end);
      return interval_t(ctx.min_affordable_offs, ctx.min_affordable_len);
    }
  } else {
    search_ctx_t ctx;
    // 其他大小的请求扫完整个窗口，再比较三类可用候选。
    _analyze_partials(pos_start, pos_end, length, min_length, NO_STOP, &ctx);
    ceph_assert(ctx.fully_processed);
    // check partially free slot sets first (including neighboring),
    // full length match required.
    // 优先用混合组中能一次满足请求的区间。
    if (ctx.affordable_len) {
      ceph_assert(ctx.affordable_len >= length);
      ceph_assert((length % l0_granularity) == 0);
      auto pos_start = ctx.affordable_offs / l0_granularity;
      auto pos_end = (ctx.affordable_offs + length) / l0_granularity;
      // 将选定的字节前缀转换为占用位并重算摘要。
      _mark_alloc_l1_l0(pos_start, pos_end);
      res = interval_t(ctx.affordable_offs, length);
      return res;
    }
    // allocate using contiguous extent found at l1 if affordable
    // align allocated extent with min_length
    // 混合组无法整笔满足时，尝试连续的全空闲组。
    if (ctx.free_count) {
      auto o = ctx.free_l1_pos * l1_granularity;
      auto l = ctx.free_count * l1_granularity;
      // 对整组总长度按请求单位向下取整，起点不移动。
      interval_t aligned_extent = _align2units(o, l, min_length);
      // 只有能取出完整单位才占用，且不能超过剩余请求。
      if (aligned_extent.length > 0) {
	aligned_extent.length = std::min(length,
	  uint64_t(aligned_extent.length));
	ceph_assert((aligned_extent.offset % l0_granularity) == 0);
	ceph_assert((aligned_extent.length % l0_granularity) == 0);

	// 将截取后的字节边界还原成底层位号。
	auto pos_start = aligned_extent.offset / l0_granularity;
	auto pos_end = (aligned_extent.offset + aligned_extent.length) / l0_granularity;

	// 在返回前扣掉这段空闲位，下一轮扫描将看到新摘要。
	_mark_alloc_l1_l0(pos_start, pos_end);
	return aligned_extent;
      }
    }
    // 整组候选不足一个单位时，再试混合组中的短段。
    if (ctx.min_affordable_len) {
      auto pos_start = ctx.min_affordable_offs / l0_granularity;
      auto pos_end = (ctx.min_affordable_offs + ctx.min_affordable_len) / l0_granularity;
      // 占用可用短段，让下一轮从更新后的位图继续查找。
      _mark_alloc_l1_l0(pos_start, pos_end);
      return interval_t(ctx.min_affordable_offs, ctx.min_affordable_len);
    }
  }
  // 所有候选都不合适时返回空段，交给上层换窗口。
  return res;
}

// 在一个二级位覆盖的范围内累积分配，返回值表示该范围是否已无空闲位。
bool AllocatorLevel01Loose::_allocate_l1(uint64_t length,
  uint64_t min_length, uint64_t max_length,
  uint64_t l1_pos_start, uint64_t l1_pos_end,
  uint64_t* allocated,
  interval_vector_t* res)
{
  uint64_t d0 = L0_ENTRIES_PER_SLOT;
  uint64_t d1 = L1_ENTRIES_PER_SLOT;

  // 一级起止条目必须落在八字一组的边界上。
  ceph_assert(0 == (l1_pos_start % (slots_per_slotset * d1)));
  ceph_assert(0 == (l1_pos_end % (slots_per_slotset * d1)));
  // 请求粒度与底层单元不同时，不能把任意散位直接拼成一个单位。
  if (min_length != l0_granularity) {
    // probably not the most effecient way but
    // don't care much about that at the moment
    bool has_space = true;
    // 每轮只请求尚缺的字节，拿不到连续段时结束本窗口搜索。
    while (length > *allocated && has_space) {
      interval_t i =
        // 连续搜索已修改位图，这里只需接收实际取得的区间。
        _allocate_l1_contiguous(length - *allocated, min_length, max_length,
	  l1_pos_start, l1_pos_end);
      // 本轮无进展就停止重试，保留之前已经占用的区间。
      if (i.length == 0) {
        has_space = false;
      } else {
	// 按输出长度上限合并或拆分后，再累计已分配字节。
	_fragment_and_emplace(max_length, i.offset, i.length, res);
        *allocated += i.length;
      }
    }
  } else {
    // 请求单位等于底层粒度时可以直接利用每个空闲位。
    uint64_t l0_w = slots_per_slotset * d0;

    // 逐字扫描一级摘要，满足总量或耗尽窗口即停。
    for (auto idx = l1_pos_start / d1;
      idx < l1_pos_end / d1 && length > *allocated;
      ++idx) {
      slot_t& slot_val = l1[idx];
      // 全零字没有可分单元，无需访问底层。
      if (slot_val == all_slot_clear) {
        continue;
      // 全一字覆盖的所有组都空闲，可直接取所需前缀。
      } else if (slot_val == all_slot_set) {
        uint64_t to_alloc = std::min(length - *allocated,
          l1_granularity * d1);
        *allocated += to_alloc;
        ++alloc_fragments_fast;
	// 将整字起点换成设备字节偏移并追加分配结果。
	_fragment_and_emplace(max_length, idx * d1 * l1_granularity, to_alloc,
	  res);
        // 按实际取走的单元数清位，未用完的组仍可参与后续分配。
        _mark_alloc_l1_l0(idx * d1 * bits_per_slotset,
	  idx * d1 * bits_per_slotset + to_alloc / l0_granularity);
        continue;
      }
      // 有空闲的两种合法编码低位均为一，首个置位正好定位条目开头。
      auto free_pos = find_next_set_bit(slot_val, 0);
      ceph_assert(free_pos < bits_per_slot);
      do {
        ceph_assert(length > *allocated);

        bool empty;
        // 将两位编码的位置换成组号，只下探该组的五百一十二位。
        empty = _allocate_l0(length, max_length,
	  (idx * d1 + free_pos / L1_ENTRY_WIDTH) * l0_w,
          (idx * d1 + free_pos / L1_ENTRY_WIDTH + 1) * l0_w,
          allocated,
          res);

	// 构造本条目的两位掩码，避免覆盖相邻组。
	auto mask = slot_t(L1_ENTRY_MASK) << free_pos;

	slot_t old_mask = (slot_val & mask) >> free_pos;
	// 先扣除本组原先所属的空闲类别。
	switch(old_mask) {
	case L1_ENTRY_FREE:
	  unalloc_l1_count--;
	  break;
	case L1_ENTRY_PARTIAL:
	  partial_l1_count--;
	  break;
	}
        // 擦除旧编码后，根据底层是否还有空闲位写回摘要。
        slot_val &= ~mask;
        // 本组已耗尽时不再计入含空闲空间的组数。
        if (empty) {
          // the next line is no op with the current L1_ENTRY_FULL but left
          // as-is for the sake of uniformity and to avoid potential errors
          // in future
          slot_val |= slot_t(L1_ENTRY_FULL) << free_pos;
        } else {
          // 取走一部分后仍有空闲，按混合组重新计数。
          slot_val |= slot_t(L1_ENTRY_PARTIAL) << free_pos;
	  partial_l1_count++;
        }
        // 请求已满或当前字所有组均已耗尽时停止字内查找。
        if (length <= *allocated || slot_val == all_slot_clear) {
          break;
        }
	// 跳过刚检查过的两位编码，从下一条目寻找可用组。
	free_pos = find_next_set_bit(slot_val, free_pos + L1_ENTRY_WIDTH);
      } while (free_pos < bits_per_slot);
    }
  }
  // 即使剩余碎片不满足本次粒度，也要为更小的请求保留二级提示。
  return _is_empty_l1(l1_pos_start, l1_pos_end);
}

void AllocatorLevel01Loose::collect_stats(
  std::map<size_t, size_t>& bins_overall)
{
  size_t free_seq_cnt = 0;
  for (auto slot : l0) {
    if (slot == all_slot_set) {
      free_seq_cnt += L0_ENTRIES_PER_SLOT;
    } else if(slot != all_slot_clear) {
      size_t pos = 0;
      do {
	auto pos1 = find_next_set_bit(slot, pos);
	if (pos1 == pos) {
	  free_seq_cnt++;
	  pos = pos1 + 1;
	} else {
	  if (free_seq_cnt) {
	    bins_overall[cbits(free_seq_cnt) - 1]++;
	    free_seq_cnt = 0;
	  }
	  if (pos1 < bits_per_slot) {
	    free_seq_cnt = 1;
	  }
          pos = pos1 + 1;
	}
      } while (pos < bits_per_slot);
    } else if (free_seq_cnt) {
      bins_overall[cbits(free_seq_cnt) - 1]++;
      free_seq_cnt = 0;
    }
  }
  if (free_seq_cnt) {
    bins_overall[cbits(free_seq_cnt) - 1]++;
  }
}

// 从指定字内位置统计连续占用位，找不到一时返回余下整段长度。
inline ssize_t AllocatorLevel01Loose::count_0s(slot_t slot_val, size_t start_pos)
  {
  #ifdef __GNUC__
    size_t pos = __builtin_ffsll(slot_val >> start_pos);
    if (pos == 0)
      return sizeof(slot_t)*8 - start_pos;
    return pos - 1;
  #else
    size_t pos = start_pos;
    slot_t mask = slot_t(1) << pos;
    while (pos < bits_per_slot && (slot_val & mask) == 0) {
      mask <<= 1;
      pos++;
    }
    return pos - start_pos;
  #endif
  }

 // 取反后复用连续零计数，得到当前字内连续空闲单元数。
 inline ssize_t AllocatorLevel01Loose::count_1s(slot_t slot_val, size_t start_pos)
 {
   return count_0s(~slot_val, start_pos);
 }
// 全量枚举空闲区间，用底层位号同步通知外层换算字节。
void AllocatorLevel01Loose::foreach_internal(
    std::function<void(uint64_t offset, uint64_t length)> notify)
{
  // 保留尚未遇到占用位的段长和起点，使区间能跨字延伸。
  size_t len = 0;
  size_t off = 0;
  // 每个一级字包含三十二个组的摘要。
  for (size_t i = 0; i < l1.size(); i++)
  {
    // 每轮移动两位，从低到高解码一个组。
    for (size_t j = 0; j < L1_ENTRIES_PER_SLOT * L1_ENTRY_WIDTH; j += L1_ENTRY_WIDTH)
    {
      size_t w = (l1[i] >> j) & L1_ENTRY_MASK;
      switch (w) {
        case L1_ENTRY_FULL:
          // 占满组截断前一空闲段，只有段长非零才回调。
          if (len > 0) {
            // 交付整段后清空长度，下一空闲位会重新确定起点。
            notify(off, len);
            len = 0;
          }
          break;
        case L1_ENTRY_FREE:
          // 只有新段才需要从摘要位置反推底层全局位号。
          if (len == 0)
            off = ( ( bits_per_slot * i + j ) / L1_ENTRY_WIDTH ) * slots_per_slotset * bits_per_slot;
          // 全空闲组可直接延长五百一十二位。
          len += bits_per_slotset;
          break;
        case L1_ENTRY_PARTIAL:
          // 混合组要先定位它对应的第一个底层字。
          size_t pos = ( ( bits_per_slot * i + j ) / L1_ENTRY_WIDTH ) * slots_per_slotset;
          // 逐字读取组内分布，段长在字与字之间保留。
          for (size_t t = 0; t < slots_per_slotset; t++) {
            size_t p = 0;
            slot_t allocation_pattern = l0[pos + t];
            // 每轮跳过占用位、延长空闲段或交付刚结束的段。
            while (p < bits_per_slot) {
              // 尚无待交付区间时先定位下一个空闲位。
              if (len == 0) {
                //continue to skip allocated space, meaning bits set to 0
                ssize_t alloc_count = count_0s(allocation_pattern, p);
                p += alloc_count;
                //now we are switched to expecting free space
                // 当前字仍有余位时，跳过零后必然从一开始。
                if (p < bits_per_slot) {
                  //now @p are 1s
                  // 计算首段连续空闲长度，并把局部位置换成全局位号。
                  ssize_t free_count = count_1s(allocation_pattern, p);
                  ceph_assert(free_count > 0);
                  len = free_count;
                  off = (pos + t) * bits_per_slot + p;
                  p += free_count;
                }
              } else {
                //continue free region
                // 已有空闲段时直接检查当前位置能否继续延长。
                ssize_t free_count = count_1s(allocation_pattern, p);
                // 碰到占用位就交付前一段，下一轮仍从此处跳过零位。
                if (free_count == 0) {
                  notify(off, len);
                  len = 0;
                } else {
                  // 继续累计并推进字内游标，不在字边界拆段。
                  p += free_count;
                  len += free_count;
                }
              }
            }
          }
          break;
      }
    }
  }
  // 扫描结束也要交付没有后继占用位的最后一段。
  if (len > 0)
    notify(off, len);
}

// 在底层位窗口中分批枚举空闲段，返回可供下一批使用的位号。
uint64_t AllocatorLevel01Loose::get_free_extents_internal(
    uint64_t l0_pos_start,
    uint64_t l0_pos_end,
    size_t max_count,
    std::function<void(uint64_t offset, uint64_t length)> notify)
{
  // 数量上限为零表示不限制回调次数。
  const bool unbounded = (max_count == 0);
  // Never scan past the physical bitmap.
  // 将实际读取范围截在已分配的位图数组内。
  const uint64_t scan_end =
    std::min<uint64_t>(l0_pos_end, (uint64_t)l0.size() * bits_per_slot);
  // 空窗口直接返回请求终点，防止调用方在图外反复扫描。
  if (l0_pos_start >= scan_end) {
    return l0_pos_end;
  }

  // 用一个未闭合区间合并相邻字和相邻组的空闲部分。
  FreeRun  run;
  size_t   count  = 0;   // extents emitted so far
  // 只有达到批次上限才需要返回最后一段之后的游标。
  uint64_t resume = 0;

  // Close the open run (if any), emit it, and check the per-batch cap.
  // Returns true when the walk must stop now.
  // 统一在遇到占用位或窗口末端时交付累计的空闲段。
  auto maybe_flush = [&]() -> bool {
    // 连续遇到占用区域时不产生空回调，也不消耗名额。
    if (!run.is_open()) {
      return false;
    }
    // 关闭当前段后保存其排他终点，续扫时不会重复返回它。
    auto [off, len] = run.close();
    resume = off + len;
    // 回调收到的是底层单位数，外层负责精确的字节裁剪。
    notify(off, len);
    // 有数量限制时，每交付一段才消耗一个名额。
    return !unbounded && (++count == max_count);
  };

  // 向下定位首组，末端向上取整以纳入最后一个相交组。
  const uint64_t l1_idx_start = l0_bit_to_l1_idx(l0_pos_start);
  const uint64_t l1_idx_end =  // ceil, exclusive
    l0_bit_to_l1_idx(p2roundup(scan_end, uint64_t(bits_per_slotset)));

  // 每轮只处理当前组与有效窗口重合的部分。
  for (uint64_t l1_idx = l1_idx_start; l1_idx < l1_idx_end; ++l1_idx) {
    auto [ss_lo, ss_hi] = slotset_l0_range(l1_idx);
    // 裁去首尾组中落在请求之外的单元。
    auto [win_lo, win_hi] = intersect(ss_lo, ss_hi, l0_pos_start, scan_end);

    // 先读两位摘要，仅混合组需要检查底层字。
    switch (l1_entry_at(l1_idx)) {

    case L1_ENTRY_FULL:
      // Whole slotset allocated: a run, if any, ends here.
      // 整组占满会截断前段，若批次已满就从段尾续扫。
      if (maybe_flush()) {
        return resume;
      }
      break;

    case L1_ENTRY_FREE:
      // Whole slotset free: start or extend the run over the window slice.
      // 将窗口内全空闲部分并入当前段，不在组边界提前回调。
      run.extend(win_lo, win_hi - win_lo);
      break;

    // 临时保留值没有可枚举的空间信息，正常摘要不会写入它。
    case L1_ENTRY_NOT_USED:
      // Never actually stored in l1 (see ceph_assert in the L1 summary
      // update code); nothing to do if we ever see it.
      break;

    case L1_ENTRY_PARTIAL: {
      // The summary can't tell us where the free bits are, so scan the
      // slotset's L0 words, restricted to the window.
      // 遍历混合组的八个底层字，逐字求窗口交集。
      for (uint64_t t = 0; t < slots_per_slotset; ++t) {
        auto [word_lo, word_hi] = slot_l0_range(l1_idx, t);
        auto [lo, hi] = intersect(word_lo, word_hi, win_lo, win_hi);
        // 交集为空时跳过该字，避免将负跨度当成无符号长度。
        if (lo >= hi) {
          continue;                     // this L0 word is outside the window
        }
        // 转为相对字起点的位号，限制首尾字的扫描边界。
        size_t p     = lo - word_lo;    // first in-window bit of this word
        size_t p_end = hi - word_lo;    // one past the last in-window bit
        const slot_t pattern = l0[slotset_first_slot(l1_idx) + t];

        while (p < p_end) {
          // 没有空闲段等待闭合时，才可以直接跳过连续零位。
          if (!run.is_open()){
            // Skip allocated (0) bits, before opening a new run
            p += count_0s(pattern, p);
            // 后续空闲位已在窗口外或下一字中，本字检查完毕。
            if (p >= p_end) {
              break;
            }
          }

          // 连续一可能超出窗口，最多接收当前字内剩余的有效部分。
          size_t free_count =
            std::min<size_t>(count_1s(pattern, p), p_end - p);
          if (free_count > 0) {
            // Free bits, open or extend the run
            // 将字内位置还原为全局位号后开段或续段。
            run.extend(word_lo + p, free_count);
            p += free_count;
          // 当前位已占用，交付前段后若未达上限则下轮跳过占用位。
          } else if (maybe_flush()) {
            return resume;
          }
        }
      }
      break;
    }
    }
  }

  // Window fully enumerated; flush a still-open run.
  // 窗口已耗尽，交付尾段后直接返回请求终点。
  maybe_flush();
  return l0_pos_end;
}

// 从给定边界向左取走紧邻的空闲位，返回所取区间的左端位号。
uint64_t AllocatorLevel01Loose::_claim_free_to_left_l0(int64_t l0_pos_start)
{
  int64_t d0 = L0_ENTRIES_PER_SLOT;

  // 正常从边界前一位开始，零边界特判仍会检查第零位。
  int64_t pos = l0_pos_start ? l0_pos_start - 1 : 0;
  slot_t bits = (slot_t)1 << (pos % d0);
  int64_t idx = pos / d0;
  slot_t* val_s = l0.data() + idx;

  // 首字只回扫到本字最低位，不能越过中途的占用位。
  int64_t pos_e = p2align<int64_t>(pos, d0);

  while (pos >= pos_e) {
    // 首个零位不属于领取区间，左端应为它的后一位。
    if (0 == ((*val_s) & bits))
      return pos + 1;
    // 每经过一个空闲单元就立即清位，避免仍留在位图空闲集合中。
    (*val_s) &= ~bits;
    bits >>= 1;
    --pos;
  }
  --idx;
  val_s = l0.data() + idx;
  // 向低地址成字取走全空闲区间，索引为负时停止读取。
  while (idx >= 0 && (*val_s) == all_slot_set) {
    *val_s = all_slot_clear;
    --idx;
    pos -= d0;
    val_s = l0.data() + idx;
  }

  // 若遇到混合字，只能再取与已领取区间相连的高位后缀。
  if (idx >= 0 &&
      (*val_s) != all_slot_set && (*val_s) != all_slot_clear) {
    int64_t pos_e = p2align<int64_t>(pos, d0);
    slot_t bits = (slot_t)1 << (pos % d0);
    while (pos >= pos_e) {
      // 在第一个已占用单元右侧结束，不能越过它寻找更远的空闲位。
      if (0 == ((*val_s) & bits))
        return pos + 1;
      (*val_s) &= ~bits;
      bits >>= 1;
      --pos;
    }
  }
  // 回扫到图首时位置为负一，加一得到零起点。
  return pos + 1;
}

// 从起始位向右连续取走空闲空间，返回首个未领取的位号。
uint64_t AllocatorLevel01Loose::_claim_free_to_right_l0(int64_t l0_pos_start)
{
  auto d0 = L0_ENTRIES_PER_SLOT;

  int64_t pos = l0_pos_start;
  slot_t bits = (slot_t)1 << (pos % d0);
  size_t idx = pos / d0;
  // 起点已越过数组时原样返回，调用方据此得到零长度。
  if (idx >= l0.size()) {
    return pos;
  }
  slot_t* val_s = l0.data() + idx;

  // 先处理起点所在字的剩余高位。
  int64_t pos_e = p2roundup<int64_t>(pos + 1, d0);

  while (pos < pos_e) {
    // 遇到已占用单元立即停止，当前位置就是排他终点。
    if (0 == ((*val_s) & bits))
      return pos;
    // 清除已领取位后向高位推进一格。
    (*val_s) &= ~bits;
    bits <<= 1;
    ++pos;
  }
  ++idx;
  val_s = l0.data() + idx;
  // 在数组边界内逐字领取连续的全空闲字。
  while (idx < l0.size() && (*val_s) == all_slot_set) {
    *val_s = all_slot_clear;
    ++idx;
    pos += d0;
    val_s = l0.data() + idx;
  }

  // 末个混合字只能领取低端连续的一。
  if (idx < l0.size() &&
      (*val_s) != all_slot_set && (*val_s) != all_slot_clear) {
    int64_t pos_e = p2roundup<int64_t>(pos + 1, d0);
    slot_t bits = (slot_t)1 << (pos % d0);
    while (pos < pos_e) {
      // 遇到第一个零即结束，后面的空闲段仍留给位图。
      if (0 == ((*val_s) & bits))
        return pos;
      (*val_s) &= ~bits;
      bits <<= 1;
      ++pos;
    }
  }
  // 扫到数组末尾或整字占满时返回已推进到的边界。
  return pos;
}
