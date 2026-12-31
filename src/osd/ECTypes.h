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

#include <cstdint>
#include <list>
#include <ostream>
#include <utility>

#include "include/shard_id.h"
#include "common/Formatter.h"
#include "common/mini_flat_map.h"

// 一项对象读请求保留原始范围和标志，拆成分片读后仍可按此范围拼回结果。
struct ec_align_t {
  // 从 RADOS 对象起点计的字节偏移。
  uint64_t offset;
  // 请求的字节数，尚未计入条带对齐带来的额外读取。
  uint64_t size;
  // 随范围传递的读标志，同一范围的不同标志会影响相等判断。
  uint32_t flags;
  // 接收按起点和长度表示的范围，第二项不是结束位置。
  ec_align_t(std::pair<uint64_t, uint64_t> p, uint32_t flags)
    : offset(p.first), size(p.second), flags(flags) {}
  // 直接保存读请求的三个分量，构造时不做对齐。
  ec_align_t(uint64_t offset, uint64_t size, uint32_t flags)
    : offset(offset), size(size), flags(flags) {}
  // 偏移、长度和标志都相同才视为同一项读请求。
  bool operator==(const ec_align_t &other) const;
  void print(std::ostream &os) const {
    os << offset << "," << size << "," << flags;
  }
};

// 用编码布局中的原始序号区分数据块和校验块，访问分片表前须经布局映射。
struct raw_shard_id_t {
  // 原始序号从零开始，前 k 项对应条带中的数据顺序。
  int8_t id;

  // 默认从首个数据块开始枚举。
  raw_shard_id_t() : id(0) {}
  // 显式接收原始编号，构造时不查正反映射表。
  explicit constexpr raw_shard_id_t(int8_t _id) : id(_id) {}

  // 取出底层有符号编号，保留哨兵值。
  explicit constexpr operator int8_t() const { return id; }
  // For convenient use in comparisons
  // 扩为整数参与块号计算。
  explicit constexpr operator int() const { return id; }
  // 用有效的非负块号计算字节偏移时转为无符号宽整数。
  explicit constexpr operator uint64_t() const { return id; }

  // 表示未指定分片，不能用作布局表下标。
  const static raw_shard_id_t NO_SHARD;

  void dump(ceph::Formatter *f) const {
    f->dump_int("id", id);
  }
  static std::list<raw_shard_id_t> generate_test_instances() {
    std::list<raw_shard_id_t> ls;
    ls.push_back(raw_shard_id_t(1));
    ls.push_back(raw_shard_id_t(2));
    return ls;
  }
  // 沿编码顺序前进一块，跨条带回绕由调用者处理。
  raw_shard_id_t& operator++() { ++id; return *this; }
  // 两个原始编号按数值排序，与映射后的分片顺序无关。
  friend constexpr std::strong_ordering operator<=>(const raw_shard_id_t &lhs, const raw_shard_id_t &rhs) { return lhs.id <=> rhs.id; }
  // 允许把整数边界放在原始编号左侧比较。
  friend constexpr std::strong_ordering operator<=>(int lhs, const raw_shard_id_t &rhs) { return lhs <=> rhs.id; }
  // 循环可直接用 k 或 k 加 m 限定遍历范围。
  friend constexpr std::strong_ordering operator<=>(const raw_shard_id_t &lhs, int rhs) { return lhs.id <=> rhs; }

  // 赋值会收窄到有符号八位，调用者须保证编号可表示。
  raw_shard_id_t& operator=(int other) { id = other; return *this; }
  // 相等仅比较原始序号，不携带所属布局。
  bool operator==(const raw_shard_id_t &other) const { return id == other.id; }
};

// 缓冲区和区间表以映射后的分片号为键，容量由布局提供。
template <typename T>
using shard_id_map = mini_flat_map<shard_id_t, T>;
