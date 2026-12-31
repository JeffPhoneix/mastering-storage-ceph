// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_BLUESTORE_COMMON_H
#define CEPH_OSD_BLUESTORE_COMMON_H

#include <cstdint>
#include <string>
#include <unordered_set>

#include "include/byteorder.h" // for ceph_le64
#include "include/intarith.h"
#include "include/ceph_assert.h"
#include "kv/KeyValueDB.h"

// 按设备字节范围枚举位图下标，调用方须传入非零粒度并确保末端向上取整不会溢出。
template <class Bitset, class Func>
void apply_for_bitset_range(uint64_t off,
  uint64_t len,
  uint64_t granularity,
  Bitset &bitset,
  Func f) {
  // 将尾端向上取整为排他上界，恰好落在粒度边界时不会多访问下一位。
  auto end = round_up_to(off + len, granularity) / granularity;
  // 在回调改动位图前核对容量，越界直接触发断言。
  ceph_assert(end <= bitset.size());
  // 起点向下取整，因此起点未对齐时即使长度为零也会访问一位。
  uint64_t pos = off / granularity;
  // 从首位逐位走到上界，回调的返回值不能提前终止遍历。
  while (pos < end) {
    // BlueFS 回调在原位图上分配空闲块或释放已用块，遇到重复分配或重复释放则记录错误并保留该位。
    f(pos, bitset);
    pos++;
  }
}

// merge operators

// BlueStore 为 PREFIX_STAT 注册此算子，按固定字段顺序累加池级或全局空间统计增量。
struct Int64ArrayMergeOperator : public KeyValueDB::MergeOperator {
  // 键尚不存在时各计数视为零，首个增量直接成为初值。
  void merge_nonexistent(
    const char *rdata, size_t rlen, std::string *new_value) override {
    // 按字节数保留编码中的零字节，这条路径不校验数组长度。
    *new_value = std::string(rdata, rlen);
  }
  // 已有值与增量按槽相加，只生成交给数据库的结果，事务提交由外层负责。
  void merge(
    const char *ldata, size_t llen,
    const char *rdata, size_t rlen,
    std::string *new_value) override {
    // 两侧字节数必须相同，不能把缺少的统计字段当零补齐。
    ceph_assert(llen == rlen);
    // 每个计数占八字节，尾部残缺时触发断言。
    ceph_assert((rlen % 8) == 0);
    // 先确定输出缓冲区大小，再取得写入地址，避免扩容使指针失效。
    new_value->resize(rlen);
    // 旧值和增量都按磁盘小端格式解释，下标对应 volatile_statfs 编码时的字段顺序。
    const ceph_le64* lv = (const ceph_le64*)ldata;
    const ceph_le64* rv = (const ceph_le64*)rdata;
    // 调用方还须提供非空数组，两侧长度同为零虽能通过断言，但访问首字节会抛出越界异常。
    ceph_le64* nv = &(ceph_le64&)new_value->at(0);
    // 字节数除以八得到槽数，每个槽独立累加，进位不会影响下一项。
    for (size_t i = 0; i < rlen >> 3; ++i) {
      // 按 64 位无符号加法回绕，释放空间时编码的负增量也能扣减对应计数。
      nv[i] = lv[i] + rv[i];
    }
  }
  // We use each operator name and each prefix to construct the
  // overall RocksDB operator name for consistency check at open time.
  // RocksDB 打开时用前缀和算子名核对合并规则，改名会改变一致性检查所用的标识。
  const char *name() const override {
    return "int64_array";
  }
};

// write a label in the first block.  always use this size.  note that
// bluefs makes a matching assumption about the location of its
// superblock (always the second block of the device).
// 首份设备标签从字节偏移零开始，多副本标签的其他位置由 BlueStore 另行指定。
static constexpr uint64_t BDEV_FIRST_LABEL_POSITION = 0;
// 每份标签固定占 4096 字节，写入时将编码后的内容补齐到整块。
static constexpr uint64_t BDEV_LABEL_BLOCK_SIZE = 4096;

// reserved for standalone DB volume:
// label (4k) + bluefs super (4k), which means we start at 8k.
// BlueFS 超级块紧跟首份标签，字节偏移须与 BlueFS::get_super_offset 一致。
static constexpr uint64_t BLUEFS_SUPER_POSITION = 4096;
// 超级块的字节长度须与 BlueFS::get_super_length 一致。
static constexpr uint64_t BLUEFS_SUPER_BLOCK_SIZE = 4096;
// 独立 DB 卷预留前 8192 字节，BlueStore 主设备还会按最小分配单元向上取整。
static constexpr uint64_t SUPER_RESERVED = BDEV_LABEL_BLOCK_SIZE + BLUEFS_SUPER_BLOCK_SIZE;


// 按物理字节区间的相邻关系统计连续段数，供对象映射和单次读请求分别采样。
struct FragMetric {
  // Computes fragmentation as the number of disjoint segments
  // produced by a stream of mapped ranges.
  // frag_score == current disjoint segment count.

  // 每段只保留起点和排他终点，拼接后删除内部接缝，因而无需按物理地址顺序输入。
  std::unordered_set<uint64_t> endpoints;
  // 空样本从零段开始，延长已有段时段数保持不变。
  uint64_t frag_score = 0;

  // 每次采样独立构造，避免把不同样本中恰好相邻的区间连起来。
  FragMetric() {}

  // 仅靠端点判定相邻，准确计数要求区间非空、互不重叠且末端计算不溢出。
  inline void note(uint64_t offset, uint64_t length) {
    // 新段起点若已出现，就与左侧已有段的终点相接。
    bool merge_left = endpoints.count(offset);
    // 新段的排他终点若已出现，就与右侧已有段的起点相接。
    bool merge_right = endpoints.count(offset + length);
    // 两端都相接说明新段填满间隙，删除两处接缝后原来的两段合成一段。
    if (merge_left && merge_right) {
      endpoints.erase(offset);
      endpoints.erase(offset + length);
      frag_score--;
    // 只接左段时保留其起点，把终点右移到新段末尾。
    } else if (merge_left) {
      endpoints.erase(offset);
      endpoints.insert(offset + length);
    // 只接右段时保留其终点，把起点左移到新段开头。
    } else if (merge_right) {
      endpoints.erase(offset + length);
      endpoints.insert(offset);
    // 两端都未相接，登记一对新端点并增加一个独立段。
    } else {
      endpoints.insert(offset);
      endpoints.insert(offset + length);
      frag_score++;
    }
  }
};

#endif
