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

#include "HitSet.h"

#include <unordered_set>

/**
 * explicitly enumerate hash hits in the set
 */
// 每个窗口只保留出现过的哈希值，无法区分哈希碰撞的对象。
class ExplicitHashHitSet : public HitSet::Impl {
  // 累计插入次数随归档保存，包括重复访问和碰撞。
  uint64_t count;
  // 每个不同的对象哈希只占一个集合条目，键宽为三十二位。
  std::unordered_set<uint32_t> hits;
public:
  // 这种实现无需配置容量，参数只负责选择类型。
  class Params : public HitSet::Params::Impl {
  public:
    // 指示参数解码器创建显式哈希参数。
    HitSet::impl_type_t get_type() const override {
      return HitSet::TYPE_EXPLICIT_HASH;
    }
    // 分配尚无访问记录的哈希集合，所有权交给调用者。
    HitSet::Impl *get_new_impl() const override {
      return new ExplicitHashHitSet;
    }
    static std::list<Params> generate_test_instances() {
      std::list<Params> o;
      o.emplace_back();
      return o;
    }
  };

  // 新窗口的总次数和哈希集合均从空状态开始。
  ExplicitHashHitSet() : count(0) {}
  // 统一构造入口传入参数，但这种集合没有额外建表选项。
  explicit ExplicitHashHitSet(const ExplicitHashHitSet::Params *p) : count(0) {}
  // 同时复制累计次数和去重后的键，单靠键数无法还原访问次数。
  ExplicitHashHitSet(const ExplicitHashHitSet &o) : count(o.count),
      hits(o.hits) {}

  // 为 HitSet 拷贝提供独立的哈希表。
  HitSet::Impl *clone() const override {
    return new ExplicitHashHitSet(*this);
  }

  // 归档据此选择按整数键恢复集合。
  HitSet::impl_type_t get_type() const override {
    return HitSet::TYPE_EXPLICIT_HASH;
  }
  // 不设容量触发点，主 PG 仍可按窗口到期时间归档。
  bool is_full() const override {
    return false;
  }
  // 对象名和快照号不参与此处的去重。
  void insert(const hobject_t& o) override {
    hits.insert(o.get_hash());
    // 即便哈希已存在，本次插入也计入总次数。
    ++count;
  }
  // 同一哈希下的另一个对象也会被判为命中。
  bool contains(const hobject_t& o) const override {
    return hits.count(o.get_hash());
  }
  // 通过统一的无符号整型接口返回累计次数。
  unsigned insert_count() const override {
    return count;
  }
  // 返回不同哈希的确切数量，碰撞会低估不同对象数。
  unsigned approx_unique_insert_count() const override {
    return hits.size();
  }
  // 先保存总次数，再保存可用于成员查询的哈希集合。
  void encode(ceph::buffer::list &bl) const override {
    ENCODE_START(1, 1, bl);
    encode(count, bl);
    encode(hits, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序分别恢复次数和哈希键，不从集合大小推算次数。
  void decode(ceph::buffer::list::const_iterator &bl) override {
    DECODE_START(1, bl);
    decode(count, bl);
    decode(hits, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const override;
  static std::list<ExplicitHashHitSet> generate_test_instances() {
    std::list<ExplicitHashHitSet> o;
    o.emplace_back();
    o.emplace_back();
    o.back().insert(hobject_t());
    o.back().insert(hobject_t("asdf", "", CEPH_NOSNAP, 123, 1, ""));
    o.back().insert(hobject_t("qwer", "", CEPH_NOSNAP, 456, 1, ""));
    return o;
  }
};
WRITE_CLASS_ENCODER(ExplicitHashHitSet)
