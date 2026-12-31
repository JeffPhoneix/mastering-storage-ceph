// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank <info@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <unordered_set>

#include "HitSet.h"

/**
 * explicitly enumerate objects in the set
 */
// 用完整对象标识记录窗口内的访问，能区分哈希相同的不同对象。
class ExplicitObjectHitSet : public HitSet::Impl {
  // 归档保留每次插入的累计值，重复访问也算在内。
  uint64_t count;
  // 哈希表用对象相等性去重，同名对象的不同快照可分别占一项。
  std::unordered_set<hobject_t> hits;
public:
  // 对象集合没有额外的建表参数，类型标签即可确定实现。
  class Params : public HitSet::Params::Impl {
  public:
    // 让配置解码器选择按对象记录的参数类型。
    HitSet::impl_type_t get_type() const override {
      return HitSet::TYPE_EXPLICIT_OBJECT;
    }
    // 返回由调用方接管的空对象集合。
    HitSet::Impl *get_new_impl() const override {
      return new ExplicitObjectHitSet;
    }
    static std::list<Params> generate_test_instances() {
      std::list<Params> o;
      o.emplace_back();
      return o;
    }
  };

  // 新窗口尚无对象记录，插入总数从零开始。
  ExplicitObjectHitSet() : count(0) {}
  // 接受统一入口传来的参数，无需据此预设容量。
  explicit ExplicitObjectHitSet(const ExplicitObjectHitSet::Params *p) : count(0) {}
  // 拷贝保留所有对象标识及重复访问贡献的次数。
  ExplicitObjectHitSet(const ExplicitObjectHitSet &o) : count(o.count),
      hits(o.hits) {}

  // 外层复制窗口时得到可独立修改的对象集合。
  HitSet::Impl *clone() const override {
    return new ExplicitObjectHitSet(*this);
  }

  // 告知归档解码器集合元素为完整对象标识。
  HitSet::impl_type_t get_type() const override {
    return HitSet::TYPE_EXPLICIT_OBJECT;
  }
  // 集合本身不触发判满，主 PG 在周期到期时仍可换窗。
  bool is_full() const override {
    return false;
  }
  // 以传入的完整标识为键，同一对象重复插入只留一份。
  void insert(const hobject_t& o) override {
    hits.insert(o);
    // 不论是否新增集合条目都累计一次访问。
    ++count;
  }
  // 查找时还会比较对象标识，单凭哈希相同不能命中。
  bool contains(const hobject_t& o) const override {
    return hits.count(o);
  }
  // 按公共接口返回包含重复项的插入次数。
  unsigned insert_count() const override {
    return count;
  }
  // 这里能直接返回不同对象标识的数量，无需概率估算。
  unsigned approx_unique_insert_count() const override {
    return hits.size();
  }
  // 将访问总数与去重后的对象集合分开写入窗口载荷。
  void encode(ceph::buffer::list &bl) const override {
    ENCODE_START(1, 1, bl);
    encode(count, bl);
    encode(hits, bl);
    ENCODE_FINISH(bl);
  }
  // 先读取访问总数，再恢复可精确查询的对象标识集合。
  void decode(ceph::buffer::list::const_iterator& bl) override {
    DECODE_START(1, bl);
    decode(count, bl);
    decode(hits, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const override;
  static std::list<ExplicitObjectHitSet> generate_test_instances() {
    std::list<ExplicitObjectHitSet> o;
    o.emplace_back();
    o.emplace_back();
    o.back().insert(hobject_t());
    o.back().insert(hobject_t("asdf", "", CEPH_NOSNAP, 123, 1, ""));
    o.back().insert(hobject_t("qwer", "", CEPH_NOSNAP, 456, 1, ""));
    return o;
  }
};
WRITE_CLASS_ENCODER(ExplicitObjectHitSet)
