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
#pragma once
#include <cstdint>
#include <iostream>
#include <string>
#include <cstring>
#include <cmath>
#include <iomanip>

#include "include/ceph_assert.h"

// 恢复扫描用位号描述连续区间，长度为零表示查找结束。
struct extent_t {
  // 从位图起点算起的首位下标，零也是合法起点。
  uint64_t offset;
  // 连续同值位的个数，导入分配器时才换算为字节。
  uint64_t length;
  // 起点和长度都相同才表示同一区间。
  bool operator==(const extent_t& other) const {
    return (this->offset == other.offset && this->length == other.length);
  }
};

// BlueStore 重建时用一位记录一个最小分配单元，置位表示已占用。
class SimpleBitmap {
public:
  // 只为指定的有效位数建立全零位图，末字允许有填充位。
  SimpleBitmap(CephContext *_cct, uint64_t num_bits);
  // 释放实例独占的字数组。
  ~SimpleBitmap();

  // 禁止浅拷贝，以免多个实例释放同一数组。
  SimpleBitmap(const SimpleBitmap&) = delete;
  // 禁止赋值覆盖已有数组的所有权。
  SimpleBitmap& operator=(const SimpleBitmap&) = delete;


  // set a bit range range of @length starting at @offset
  // 在无并发修改时置位，成功标志不区分原先已置位的部分。
  bool     set(uint64_t offset, uint64_t length);
  // clear a bit range range of @length starting at @offset
  // 清除指定范围，调用方须确保整个区间都在有效位内。
  bool     clr(uint64_t offset, uint64_t length);

  // returns a copy of the next set extent starting at @offset
  // 从给定位起向右找连续的一，若起点已置位则只返回余下部分。
  extent_t get_next_set_extent(uint64_t offset);

  // returns a copy of the next clear extent starting at @offset
  // 恢复流程逐段读取连续的零，用上一段的排他终点继续查找。
  extent_t get_next_clr_extent(uint64_t offset);

  // Sets a bit range (@length~@offset).
  // This variant is safe for multithread operations.
  // Can be intermixed with clr_atomic, but not with set or clr.
  // Returns: count of bits set
  // 按字原子置位并返回本次由零变一的位数，跨字区间没有整体原子性。
  uint64_t set_atomic(uint64_t offset, uint64_t length);

  // Clears a bit range (@length~@offset).
  // This variant is safe for multithread operations.
  // Can be intermixed with set_atomic, but not with set or clr.
  // Returns: count of bits set
  // 按字原子清除，返回本次由一变零的位数，重复清除不重复计数。
  uint64_t clr_atomic(uint64_t offset, uint64_t length);

  //----------------------------------------------------------------------------
  // 对外只报告有效位数，不计末字的填充。
  inline uint64_t get_size() {
    return m_num_bits;
  }

  //----------------------------------------------------------------------------
  // clears all bits in the bitmap
  // 整表清零使用普通写，需与并发标记阶段隔开。
  inline void clear_all() {
    // 按实际分配的字节数覆盖整个数组。
    std::memset(m_arr, 0, words_to_bytes(m_word_count));
  }

  //----------------------------------------------------------------------------
  // sets all bits in the bitmap
  // 将所有有效单元标为占用，同时维持填充位为零。
  inline void set_all() {
    std::memset(m_arr, 0xFF,  words_to_bytes(m_word_count));
    // clear bits in the last word past the last legal bit
    // 余数给出末字低端有效位数，整字对齐时为零。
    uint64_t incomplete_word_bit_offset = (m_num_bits & BITS_IN_WORD_MASK);
    // 只有不满一字时才需要裁掉高位，避免误清整个末字。
    if (incomplete_word_bit_offset) {
      // 保留低端有效位，让连续置位区间在逻辑末尾截止。
      uint64_t clr_mask   = ~(FULL_MASK << incomplete_word_bit_offset);
      m_arr[m_word_count - 1] &= clr_mask;
    }
  }

  //----------------------------------------------------------------------------
  // 按全局位号查询单个位，调用方须与修改操作隔离。
  bool bit_is_set(uint64_t offset) {
    // 先按逻辑容量检查，不能把填充位当作有效单元。
    if (offset < m_num_bits) {
      // 低六位决定字内掩码，其余位定位数组元素。
      auto [word_index, bit_offset] = split(offset);
      uint64_t mask       = 1ULL << bit_offset;
      return (m_arr[word_index] & mask);
    } else {
      // 越界属于调用错误，不能据此判定空间空闲。
      ceph_assert(offset < m_num_bits);
      return false;
    }
  }

  //----------------------------------------------------------------------------
  // 检查目标位是否为零，恢复时据此识别未标记单元。
  bool bit_is_clr(uint64_t offset) {
    // 仅在有效范围内读取数组。
    if (offset < m_num_bits) {
      auto [word_index, bit_offset] = split(offset);
      uint64_t mask       = 1ULL << bit_offset;
      // 只比较目标位，忽略同一字内其他单元的状态。
      return ( (m_arr[word_index] & mask) == 0 );
    } else {
      // 超过逻辑末端时触发断言，即使底层数组仍容得下该位。
      ceph_assert(offset < m_num_bits);
      return false;
    }
  }

private:
  //----------------------------------------------------------------------------
  // 把全局位号拆成字下标和从最低位起算的偏移。
  static inline std::pair<uint64_t, uint64_t> split(uint64_t offset) {
    return { offset_to_index(offset), (offset & BITS_IN_WORD_MASK) };
  }

  //---------------------------------------------------------------------------
  // 每六十四位共用一个数组元素，向下取整定位所在字。
  static inline uint64_t offset_to_index(uint64_t offset) {
    return offset >> BITS_IN_WORD_SHIFT;
  }

  //---------------------------------------------------------------------------
  // 把字下标换成该字第一位的全局位号。
  static inline uint64_t index_to_offset(uint64_t index) {
    return index << BITS_IN_WORD_SHIFT;
  }

  //---------------------------------------------------------------------------
  // 只统计完整字，分配数组时由构造函数另算尾部余位。
  static  inline uint64_t bits_to_words(uint64_t bit_count) {
    return bit_count >> BITS_IN_WORD_SHIFT;
  }

  //---------------------------------------------------------------------------
  // 将跨过的整字数换成位数，便于计算区间边界。
  static  inline uint64_t words_to_bits(uint64_t words_count) {
    return words_count << BITS_IN_WORD_SHIFT;
  }

  //---------------------------------------------------------------------------
  // 将字节量向下折算成完整的八字节字数。
  static  inline uint64_t bytes_to_words(uint64_t byte_count) {
    return byte_count >> BYTES_IN_WORD_SHIFT;
  }

  //---------------------------------------------------------------------------
  // 为整表内存操作换算覆盖的字节数。
  static  inline uint64_t words_to_bytes(uint64_t words_count) {
    return (words_count << BYTES_IN_WORD_SHIFT);
  }

  // 底层以无符号六十四位整数为一个存储字。
  constexpr static uint64_t      BYTES_IN_WORD       = sizeof(uint64_t);
  // 每字八字节，字节与字数之间相差三位移位。
  constexpr static uint64_t      BYTES_IN_WORD_SHIFT = 3;
  // 一个字最多记录六十四个单元。
  constexpr static uint64_t      BITS_IN_WORD        = (BYTES_IN_WORD * 8);
  // 取全局位号的低六位即可得到字内位置。
  constexpr static uint64_t      BITS_IN_WORD_MASK   = (BITS_IN_WORD - 1);
  // 字下标与起始位号相差六位移位。
  constexpr static uint64_t      BITS_IN_WORD_SHIFT  = 6;
  // 末位下标为六十三，闭区间尾掩码从这里计算移位量。
  constexpr static uint64_t      MAX_BIT_NO          = BITS_IN_WORD - 1;
  // 全一掩码既可截取部分字，也可判定整字是否置满。
  constexpr static uint64_t      FULL_MASK           = (~((uint64_t)0));

  // 借用调用方的上下文供位图日志使用。
  CephContext *cct;
  // 实例拥有连续字数组，原子操作直接引用其中的字。
  uint64_t    *m_arr;
  // 逻辑位数限定查询终点，与数组可容纳位数可能不同。
  uint64_t     m_num_bits;
  // 实际字数向上取整，决定遍历和整表写入边界。
  uint64_t     m_word_count;
};
