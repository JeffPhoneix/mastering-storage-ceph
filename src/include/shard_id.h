// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_SHARD_ID_H
#define CEPH_SHARD_ID_H

#include <compare> // for std::strong_ordering
#include <cstdint>
#include <list>
#include <iosfwd>

#include "buffer.h"
#include "encoding.h"

namespace ceph {
  class Formatter;
}

// 纠删码池用主 OSD 在 acting 列表中的下标标识主分片。
struct shard_id_t {
  // 有符号单字节同时容纳分片下标和负一哨兵。
  int8_t id;

  // 默认值指向第零片，表示无分片须显式使用 NO_SHARD。
  shard_id_t() : id(0) {}
  // 显式接收窄整数，调用方负责检查下标范围。
  explicit constexpr shard_id_t(int8_t _id) : id(_id) {}

  // 取出原始有符号字节，保留哨兵值。
  explicit constexpr operator int8_t() const { return id; }
  // 扩展到宽整数时负一仍为负一。
  explicit constexpr operator int64_t() const { return id; }
  // 按有符号整数参与下标计算或边界判断。
  explicit constexpr operator int() const { return id; }
  // 转为无符号整数前应排除负一，否则会得到 unsigned 的最大值。
  explicit constexpr operator unsigned() const { return id; }

  // 标记不区分分片的 PG，不能直接用作数组下标。
  const static shard_id_t NO_SHARD;

  // 只编码一个编号字节，所属 PG 由外层结构另行编码。
  void encode(ceph::buffer::list &bl) const {
    using ceph::encode;
    encode(id, bl);
  }
  // 从缓冲链取回原始编号，合法范围仍由池的布局决定。
  void decode(ceph::buffer::list::const_iterator &bl) {
    using ceph::decode;
    decode(id, bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<shard_id_t> generate_test_instances();
  // 就地前进一片并返回自身，遍历上限由调用方控制。
  shard_id_t& operator++() { ++id; return *this; }
  // 按有符号编号排序，无分片哨兵排在第零片之前。
  friend constexpr std::strong_ordering operator<=>(const shard_id_t &lhs,
                                                    const shard_id_t &rhs) {
    return lhs.id <=> rhs.id;
  }

  // 整数在左时直接比较，避免先把边界值缩到八位。
  friend constexpr std::strong_ordering operator<=>(int lhs,
                                                    const shard_id_t &rhs) {
    return lhs <=> rhs.id;
  }
  // 分片在左时同样保留右侧整数的取值范围。
  friend constexpr std::strong_ordering operator<=>(const shard_id_t &lhs,
                                                    int rhs) {
    return lhs.id <=> rhs;
  }

  // 赋值会缩窄到单字节，不检查是否超出池的分片数。
  shard_id_t& operator=(int other) { id = other; return *this; }
  // 相等只说明编号相同，不能据此判断所属 PG 相同。
  bool operator==(const shard_id_t &other) const { return id == other.id; }

  // 向后偏移生成新编号，不修改起点。
  shard_id_t operator+(int other) const { return shard_id_t(id + other); }
  // 向前偏移不检查下界，从零减一会得到无分片哨兵。
  shard_id_t operator-(int other) const { return shard_id_t(id - other); }
};
// 让外层结构通过通用编解码接口读写分片号。
WRITE_CLASS_ENCODER(shard_id_t)
// 文本输出按无符号字节解释编号。
std::ostream &operator<<(std::ostream &lhs, const shard_id_t &rhs);

#endif
