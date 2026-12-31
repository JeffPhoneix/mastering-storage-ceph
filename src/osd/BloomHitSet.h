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
#include "common/bloom_filter.hpp"

/**
 * use a bloom_filter to track hits to the set
 */
// 用对象哈希记录一个时间窗的访问，命中只能作为缓存热度的线索。
class BloomHitSet : public HitSet::Impl {
  // 位表连同历次压缩尺寸一起保存，查询时要按相同顺序折算位下标。
  compressible_bloom_filter bloom;

public:
  // 归档外层据此标记后续载荷为布隆过滤器。
  HitSet::impl_type_t get_type() const override {
    return HitSet::TYPE_BLOOM;
  }

  // 池配置提供初值，主 PG 为每个新窗口复制并调整这组参数。
  class Params : public HitSet::Params::Impl {
  public:
    // 参数标签决定解码时应创建哪种参数对象。
    HitSet::impl_type_t get_type() const override {
      return HitSet::TYPE_BLOOM;
    }
    // 此工厂只分配默认实例，按窗口参数建表走下方带参数的构造函数。
    HitSet::Impl *get_new_impl() const override {
      return new BloomHitSet;
    }

    // 误报概率以百万分之一为单位保存，避免直接编码浮点数。
    uint32_t fpp_micro;    ///< false positive probability / 1M
    // 预计的不同插入项数，配置为零时主 PG 可用上一窗的密度估算。
    uint64_t target_size;  ///< number of unique insertions we expect to this HitSet
    // 主 PG 用建窗时的秒值作为生成哈希盐的种子。
    uint64_t seed;         ///< seed to use when initializing the bloom filter

    // 先清零供解码填充，建表前由主 PG 补足容量和非零概率。
    Params()
      : fpp_micro(0), target_size(0), seed(0) {}
    // 构造时将概率放大一百万倍再转为整数，舍去小数部分。
    Params(double fpp, uint64_t t, uint64_t s)
      : fpp_micro(fpp * 1000000.0), target_size(t), seed(s) {}
    // 直接复制量化后的概率，避免再次经过浮点换算。
    Params(const Params &o)
      : fpp_micro(o.fpp_micro),
	target_size(o.target_size),
	seed(o.seed) {}
    ~Params() override {}

    // 建表前把百万分数还原成概率。
    double get_fpp() const {
      return (double)fpp_micro / 1000000.0;
    }
    // 主 PG 按保留窗口数分摊误报概率后，经当前舍入模式取整。
    void set_fpp(double f) {
      fpp_micro = (unsigned)(llrintl(f * 1000000.0));
    }

    // 参数载荷依次写入误报率、目标项数和种子，不含已记录的访问。
    void encode(ceph::buffer::list& bl) const override {
      ENCODE_START(1, 1, bl);
      encode(fpp_micro, bl);
      encode(target_size, bl);
      encode(seed, bl);
      ENCODE_FINISH(bl);
    }
    // 按第一版布局恢复建表参数，保留概率的整数精度。
    void decode(ceph::buffer::list::const_iterator& bl) override {
      DECODE_START(1, bl);
      decode(fpp_micro, bl);
      decode(target_size, bl);
      decode(seed, bl);
      DECODE_FINISH(bl);
    }
    void dump(ceph::Formatter *f) const override;
    void dump_stream(std::ostream& o) const override {
      o << "false_positive_probability: "
	<< get_fpp() << ", target_size: " << target_size
	<< ", seed: " << seed;
    }
    static std::list<Params> generate_test_instances() {
      std::list<Params> o;
      o.emplace_back();
      o.emplace_back();
      o.back().fpp_micro = 123456;
      o.back().target_size = 300;
      o.back().seed = 99;
      return o;
    }
  };

  // 解码历史窗口时先构造空壳，再从归档恢复位表。
  BloomHitSet() {}
  // 直接用预计插入量、误报概率和种子初始化过滤器。
  BloomHitSet(unsigned inserts, double fpp, int seed)
    : bloom(inserts, fpp, seed)
  {}
  // 使用主 PG 已调整的窗口参数建表，无需保留参数指针。
  explicit BloomHitSet(const BloomHitSet::Params *p) : bloom(p->target_size,
                                                    p->get_fpp(),
                                                    p->seed)
  {}

  // 通过归档格式深拷贝，连同压缩后查询所需的尺寸序列一起复制。
  BloomHitSet(const BloomHitSet &o) {
    // oh god
    ceph::buffer::list bl;
    // 将源窗口当前状态写入独立缓冲区。
    o.encode(bl);
    auto bli = std::cbegin(bl);
    // 从缓冲区起点重建本实例的过滤器。
    this->decode(bli);
  }

  // 返回由外层 HitSet 接管的独立副本。
  HitSet::Impl *clone() const override {
    return new BloomHitSet(*this);
  }

  // 底层按累计插入次数达到目标判满，反复访问同一对象也能提前换窗。
  bool is_full() const override {
    return bloom.is_full();
  }

  // 只将对象的哈希值映射到位表，重复置位仍会累计插入次数。
  void insert(const hobject_t& o) override {
    bloom.insert(o.get_hash());
  }
  // 同哈希对象或其他键置出的相同位组合都可能产生阳性结果。
  bool contains(const hobject_t& o) const override {
    return bloom.contains(o.get_hash());
  }
  // 返回含重复访问的计数，主 PG 可据此判断窗口是否为空。
  unsigned insert_count() const override {
    return bloom.element_count();
  }
  // 用置位比例及压缩前后尺寸比估算不同项数，返回时舍去小数。
  unsigned approx_unique_insert_count() const override {
    return bloom.approx_unique_element_count();
  }
  // 归档前尝试缩小稀疏位表，后续插入由主 PG 切换到新窗口。
  void seal() override {
    // aim for a density of .5 (50% of bit set)
    // 以当前置位率的两倍作为保留比例，目标是让约一半的位被占用。
    double pc = bloom.density() * 2.0;
    // 置位率达到一半时保留原表，避免再折叠增加误报。
    if (pc < 1.0)
      // 底层把尾部按位或回前部，目标尺寸为零时拒绝压缩，仍可归档原表。
      bloom.compress(pc);
  }

  // 写入过滤器本身，包含计数、位表及压缩历史。
  void encode(ceph::buffer::list &bl) const override {
    ENCODE_START(1, 1, bl);
    encode(bloom, bl);
    ENCODE_FINISH(bl);
  }
  // 从归档恢复查询状态，不用当前池参数重新计算位表。
  void decode(ceph::buffer::list::const_iterator& bl) override {
    DECODE_START(1, bl);
    decode(bloom, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const override;
  static std::list<BloomHitSet> generate_test_instances() {
    std::list<BloomHitSet> o;
    o.emplace_back();
    o.push_back(BloomHitSet(10, .1, 1));
    o.back().insert(hobject_t());
    o.back().insert(hobject_t("asdf", "", CEPH_NOSNAP, 123, 1, ""));
    o.back().insert(hobject_t("qwer", "", CEPH_NOSNAP, 456, 1, ""));
    return o;
  }
};
WRITE_CLASS_ENCODER(BloomHitSet)
