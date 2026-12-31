// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "simple_bitmap.h"

#include "include/ceph_assert.h"
#include "bluestore_types.h"
#include "common/debug.h"
#include <atomic>

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef dout_prefix
#define dout_prefix *_dout << __func__ << "::SBMAP::" << this << " "

// 查找失败时按值返回空段，调用方用长度判停。
static struct extent_t null_extent = {0, 0};

//----------------------------------------------------------------------------
//throw bad_alloc
// 建立恢复用的空位图，数组分配失败由异常传给上层。
SimpleBitmap::SimpleBitmap(CephContext *_cct, uint64_t num_bits) :cct(_cct)
{
  // 保留逻辑容量，查找时不能越过最后一个真实单元。
  m_num_bits   = num_bits;
  // 先按完整的六十四位字计算存储需求。
  m_word_count = bits_to_words(num_bits);
  // 不满一字的尾部也需要独立的数组元素。
  if (num_bits & BITS_IN_WORD_MASK) {
    m_word_count++;
  }
  // 为本实例一次分配全部存储字。
  m_arr = new uint64_t [m_word_count];
  // 在扫描对象前清空全部标记，未扫描到的位保持为零。
  clear_all();
}

//----------------------------------------------------------------------------
// 位图离开恢复作用域时归还构造阶段申请的数组。
SimpleBitmap::~SimpleBitmap()
{
  delete [] m_arr;
}

//----------------------------------------------------------------------------
// 串行记录占用范围，已置位的单元仍保持占用。
bool SimpleBitmap::set(uint64_t offset, uint64_t length)
{
  dout(20) <<" [" << std::hex << offset << ", " << length << "]" << dendl;

  // 先检查排他终点，越界触发断言前尚未改动任何字。
  if (offset + length > m_num_bits) {
    derr << __func__ << "::offset + length = " << offset + length << " exceeds map size = " << m_num_bits << dendl;
    ceph_assert(offset + length <= m_num_bits);
    return false;
  }

  // 定位首字及区间在其中的起始位。
  auto [word_index, first_bit_set] = split(offset);
  // special case optimization
  // 单个位只需对所在字做一次按位或。
  if (length == 1) {
    uint64_t set_mask  = 1ULL << first_bit_set;
    m_arr[word_index] |= set_mask;
    return true;
  }

  // handle the first word which might be incomplete
  // 起点不对齐时先保留首字内位于区间之前的低位。
  if (first_bit_set != 0) {
    uint64_t   set_mask      = FULL_MASK << first_bit_set;
    // 用字内排他终点区分单字操作和跨字操作。
    uint64_t   first_bit_clr = first_bit_set + length;
    // 终点恰在字边界也可在首字完成。
    if (first_bit_clr <= BITS_IN_WORD) {
      // 终点在字内时还要从掩码去掉后面的高位。
      if (first_bit_clr < BITS_IN_WORD) {
	uint64_t clr_bits = BITS_IN_WORD - first_bit_clr;
	uint64_t clr_mask = FULL_MASK >> clr_bits;
	set_mask     &= clr_mask;
      }
      // 一次合并裁好的掩码，避免再访问下一字。
      m_arr[word_index] |= set_mask;
      return true;
    } else {
      // set all bits in this word starting from first_bit_set
      // 跨字时先置满首字剩余部分。
      m_arr[word_index] |= set_mask;
      word_index ++;
      // 从剩余位数扣掉首字已经覆盖的后缀。
      length -= (BITS_IN_WORD - first_bit_set);
    }
  }

  // set a range of full words
  // 余下范围从字边界开始，可直接覆盖其中的整字。
  uint64_t full_words_count = bits_to_words(length);
  uint64_t end              = word_index + full_words_count;
  // 到排他字下标为止，每轮写入六十四个一。
  for (; word_index < end; word_index++) {
    m_arr[word_index] = FULL_MASK;
  }
  // 扣掉整字后只剩不足六十四位的尾段。
  length -= words_to_bits(full_words_count);

  // set bits in the last word
  // 只有尾段非空才访问下一字，并保留范围外的高位。
  if (length) {
    uint64_t set_mask = ~(FULL_MASK << length);
    m_arr[word_index] |= set_mask;
  }

  return true;
}

//----------------------------------------------------------------------------
// 串行撤销指定区间的置位，区间外标记保持原状。
bool SimpleBitmap::clr(uint64_t offset, uint64_t length)
{
  // 普通清除要求整个区间有效，越界不会先清掉合法前缀。
  if (offset + length > m_num_bits) {
    derr << __func__ << "::offset + length = " << offset + length << " exceeds map size = " << m_num_bits << dendl;
    ceph_assert(offset + length <= m_num_bits);
    return false;
  }

  // 将起点转换成数组下标和字内最低待清位。
  auto [word_index, first_bit_clr] = split(offset);
  // special case optimization
  // 单个位取反后作与掩码，其余位不变。
  if (length == 1) {
    uint64_t set_mask   = 1ULL << first_bit_clr;
    uint64_t clr_mask   = ~set_mask;
    m_arr[word_index] &= clr_mask;

    return true;
  }

  // handle the first word when we we are unaligned on word boundaries
  // 首字不对齐时构造保留起点之前低位的掩码。
  if (first_bit_clr != 0) {
    uint64_t clr_mask      = ~(FULL_MASK << first_bit_clr);
    // 首个不应清除的位置也是本次清除的排他终点。
    uint64_t first_bit_set = first_bit_clr + length;
    // special case - we only work on a single word
    // 区间在首字内结束时无需进入整字循环。
    if (first_bit_set <= BITS_IN_WORD) {
      // 若还有未覆盖的高位，就将它们并入保留掩码。
      if (first_bit_set < BITS_IN_WORD) {
	uint64_t set_mask = FULL_MASK << first_bit_set;
	clr_mask         |= set_mask;
      }
      // 只清掉两个边界之间的位。
      m_arr[word_index]     &= clr_mask;
      return true;
    }
    else {
      // clear all bits in this word starting from first_bit_clr
      // and continue to the next word
      // 跨字时清到首字末尾，再从下一字的最低位继续。
      m_arr[word_index] &= clr_mask;
      word_index ++;
      // 更新尚需清除的位数，防止尾端多清。
      length -= (BITS_IN_WORD - first_bit_clr);
    }
  }


  // clear a range of full words
  // 从剩余长度取出能直接写零的完整字数。
  uint64_t full_words_count = bits_to_words(length);
  uint64_t end              = word_index + full_words_count;
  // 每轮清除一个完全落入请求范围的字。
  for (; word_index < end; word_index++) {
    m_arr[word_index] = 0;
  }
  // 扣除整字后用余数决定尾字的掩码宽度。
  length -= words_to_bits(full_words_count);

  // set bits in the last word
  // 尾字只清低端余位，高位通过与掩码保留。
  if (length) {
    uint64_t clr_mask = (FULL_MASK << length);
    m_arr[word_index] &= clr_mask;
  }

  return true;
}

//----------------------------------------------------------------------------
// 从指定位置向右定位第一段连续置位区间。
extent_t SimpleBitmap::get_next_set_extent(uint64_t offset)
{
  // 起点已到逻辑末端时不能再读取首字。
  if (offset >= m_num_bits ) {
    return null_extent;
  }

  // 在局部副本中屏蔽起点前的置位，原图保持不变。
  auto [word_idx, bits_to_clear] = split(offset);
  uint64_t word     = m_arr[word_idx];
  word &= (FULL_MASK << bits_to_clear);

  // if there are no set bits in this word
  // 当前字没有候选时，连续跳过后面的全零字。
  if (word == 0) {
      // skip past all clear words
    while (++word_idx < m_word_count && !m_arr[word_idx]);

    // 只有找到非零字才可把首个一换算成有效下标。
    if (word_idx < m_word_count ) {
      word = m_arr[word_idx];
    } else {
      // 扫到数组末尾仍未命中，用零长度结束枚举。
      return null_extent;
    }
  }

  // ffs is 1 based, must dec by one as we are zero based
  // 位扫描从一计数，减一得到从零开始的字内位置。
  int           ffs = __builtin_ffsll(word) - 1;
  extent_t      ext;
  // 把字内位置加到该字的全局起始位号上。
  ext.offset = words_to_bits(word_idx) + ffs;
  // 拒绝落在末字填充区的候选起点。
  if (ext.offset >= m_num_bits ) {
    return null_extent;
  }

  // set all bits from current to LSB
  // 临时将段前的低位全部置一，后续查零就能定位段尾。
  uint64_t      clr_mask = FULL_MASK << ffs;
  uint64_t      set_mask = ~clr_mask;
  word |= set_mask;

  // skipped past fully set words
  // 若本字余下全为一，跨过后续全一字延续同一段。
  if (word == FULL_MASK) {
    while ( (++word_idx < m_word_count) && (m_arr[word_idx] == FULL_MASK) );

    // 第一个非全一字包含连续段的排他终点。
    if (word_idx < m_word_count) {
      word = m_arr[word_idx];
    } else {
      // bitmap is set from ext.offset until the last bit
      // 一直延伸到数组末尾时按有效位数截断。
      ext.length = (m_num_bits - ext.offset);
      return ext;
    }
  }

  // 已排除全一字，按位取反后必能找到首个一。
  ceph_assert(word != FULL_MASK);
  int      ffz     = __builtin_ffsll(~word) - 1;
  // 首个零的全局位置减去起点即为连续置位数。
  uint64_t zoffset = words_to_bits(word_idx) + ffz;
  ext.length       = (zoffset - ext.offset);

  return ext;
}

//----------------------------------------------------------------------------
// 逐段找出未标记的单元，供恢复流程导入空闲空间。
extent_t SimpleBitmap::get_next_clr_extent(uint64_t offset)
{
  // 上一段已延伸到逻辑末端时返回空段。
  if (offset >= m_num_bits ) {
    return null_extent;
  }

  // 先保存字下标，随后可将起点缩减为字内偏移。
  uint64_t word_idx = offset_to_index(offset);
  uint64_t word     = m_arr[word_idx];

  // set all bit set before offset
  offset &= BITS_IN_WORD_MASK;
  // 仅在起点不对齐时将之前的低位临时填一，跳过更早的零。
  if (offset != 0) {
    uint64_t bits_to_set = BITS_IN_WORD - offset;
    uint64_t set_mask    = FULL_MASK >> bits_to_set;
    word |= set_mask;
  }
  // 本字剩余部分已全部占用时，跳过连续全一字。
  if (word == FULL_MASK) {
    // skipped past fully set words
    while ( (++word_idx < m_word_count) && (m_arr[word_idx] == FULL_MASK) );

    // 找到候选字后才取反查找最低的零。
    if (word_idx < m_word_count) {
      word = m_arr[word_idx];
    } else {
      dout(10) << "2)Reached the end of the bitmap" << dendl;
      // 此后没有零位，结束本轮恢复枚举。
      return null_extent;
    }
  }

  // 对反码找首个一，得到原字中首个零的下标。
  int      ffz = __builtin_ffsll(~word) - 1;
  extent_t ext;
  ext.offset = words_to_bits(word_idx) + ffz;
  // 末字填充位本来就是零，必须排除由它们形成的伪空闲段。
  if (ext.offset >= m_num_bits ) {
    return null_extent;
  }

  // clear all bits from current position to LSB
  // 屏蔽段前的一，以免查找段尾时回到起点之前。
  word &= (FULL_MASK << ffz);

  // skip past all clear words
  // 当前后缀全为零时把相邻全零字并入同一段。
  if (word == 0) {
    while ( (++word_idx < m_word_count) && (m_arr[word_idx] == 0) );

    // 下一个非零字的最低置位会截断空闲段。
    if (word_idx < m_word_count) {
      word = m_arr[word_idx];
    } else {
      // bitmap is set from ext.offset until the last bit
      // 余下全为零时只返回有效位，不能把填充空间交给分配器。
      ext.length = (m_num_bits - ext.offset);
      return ext;
    }
  }

  // ffs is 1 based, must dec by one as we are zero based
  // 找到段后的首个占用位，用它的全局位号作排他终点。
  int           ffs     = __builtin_ffsll(word) - 1;
  uint64_t      soffset = words_to_bits(word_idx) + ffs;
  ext.length = (soffset - ext.offset);
  return ext;
}

//----------------------------------------------------------------------------
// 多线程扫描对象时逐字标记占用，只统计本次新增的单元。
uint64_t SimpleBitmap::set_atomic(uint64_t offset, uint64_t length)
{
  // 起点已在图外时没有可更新的位。
  if (offset >= m_num_bits) {
    return 0;
  }
  // 跨过有效末端时只处理仍在位图内的部分。
  if (offset + length >= m_num_bits) {
    length = m_num_bits - offset;
  }
  // 空区间提前返回，避免计算末位时减一回绕。
  if (length == 0) {
    return 0;
  }

  // 每次仅对一个存储字执行原子读改写。
  auto apply_mask = [&](uint64_t word, uint64_t mask) -> uint64_t {
    // Bits are completely unrelated to each other
    // Plus, we do not care who sets the which bits if 2 chains of sets overlap.
    // So, going for relaxed.
    // 同一字上的原子更新有明确的修改顺序，无需借此发布其他对象的数据。
    uint64_t old_val = std::atomic_ref<uint64_t>(m_arr[word]).fetch_or(mask, std::memory_order::relaxed);
    // We set b if mask[b] = 1 and old_val[b] = 0.
    // 使用该次原子操作取回的旧值，重叠置位时只给首次改变者计数。
    uint64_t we_set_those = ~old_val & mask;
    return std::popcount(we_set_those);
  };
  // 首尾都用包含在请求内的位号，整字结尾不会落入下一字。
  auto [word_start, bit_start] = split(offset);
  auto [word_end, bit_end] = split(offset + length - 1);

  uint64_t mask;
  // 同字时取首尾掩码的交集，一次更新即可计数。
  if (word_start == word_end) {
    mask = (FULL_MASK << bit_start) &
           (FULL_MASK >> (MAX_BIT_NO - bit_end));
    return apply_mask(word_start, mask);
  }
  uint64_t bit_set_count = 0;
  uint64_t word = word_start;
  // 跨字时先标记首字从起点到最高位的后缀。
  mask = FULL_MASK << bit_start;
  bit_set_count += apply_mask(word, mask);
  word++;
  // 中间整字也要取回旧值，不能直接覆盖后按六十四位记账。
  while (word < word_end) {
    mask = FULL_MASK;
    bit_set_count += apply_mask(word, mask);
    word++;
  }
  // 末字只置到包含的最后一位，累加各字实际新增数。
  mask = FULL_MASK >> (MAX_BIT_NO - bit_end);
  bit_set_count += apply_mask(word, mask);
  return bit_set_count;
}

//----------------------------------------------------------------------------
// 逐字原子清除指定范围，返回真正撤销的置位数。
uint64_t SimpleBitmap::clr_atomic(uint64_t offset, uint64_t length)
{
  // 图外起点没有可撤销的标记。
  if (offset >= m_num_bits) {
    return 0;
  }
  // 将清除范围限制在逻辑容量以内。
  if (offset + length >= m_num_bits) {
    length = m_num_bits - offset;
  }
  // 零长度无需构造包含末位的掩码。
  if (length == 0) {
    return 0;
  }

  // 掩码中的一代表待清位，写回时要使用反码。
  auto apply_mask = [&](uint64_t word, uint64_t mask) -> uint64_t {
    // Bits are completely unrelated to each other
    // Plus, we do not care who clears the which bits if 2 chains of sets overlap.
    // So, going for relaxed.
    // 原子与保留同字其他位，宽松顺序不保证整个区间同时可见。
    uint64_t old_val = std::atomic_ref<uint64_t>(m_arr[word]).fetch_and(~mask, std::memory_order::relaxed);
    // We cleared b if mask[b] = 1 and old_val[b] = 1.
    // 只计入旧值中确实为一的目标位，重复清除不增加结果。
    uint64_t we_cleared_those = old_val & mask;
    return std::popcount(we_cleared_those);
  };
  // 使用闭区间末位定位尾字，避免字边界多访问一字。
  auto [word_start, bit_start] = split(offset);
  auto [word_end, bit_end] = split(offset + length - 1);

  uint64_t mask;
  // 同字范围只清除首尾掩码重叠的位。
  if (word_start == word_end) {
    mask = (FULL_MASK << bit_start) &
           (FULL_MASK >> (MAX_BIT_NO - bit_end));
    return apply_mask(word_start, mask);
  }
  uint64_t bit_set_count = 0;
  uint64_t word = word_start;
  // 首字保留起点前的低位，累计实际清除数。
  mask = FULL_MASK << bit_start;
  bit_set_count += apply_mask(word, mask);
  word++;
  // 中间完整字逐个原子清零并统计各自的旧置位。
  while (word < word_end) {
    mask = FULL_MASK;
    bit_set_count += apply_mask(word, mask);
    word++;
  }
  // 最后一字只撤销截至末位的低位标记。
  mask = FULL_MASK >> (MAX_BIT_NO - bit_end);
  bit_set_count += apply_mask(word, mask);
  // 返回各字清除数之和，变量名中的置位指修改前的状态。
  return bit_set_count;
}
