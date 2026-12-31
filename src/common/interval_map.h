// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef INTERVAL_MAP_H
#define INTERVAL_MAP_H

#include "include/interval_set.h"
#include <initializer_list>

// 按起点保存不重叠的左闭右开区间，新值覆盖旧值时只保留两侧未被覆盖的片段。
/**
 * interval_map
 *
 * Maps intervals to values.  Erasing or inserting over an existing
 * range will use S::operator() to split any overlapping existing
 * values.
 *
 * Surprisingly, boost/icl/interval_map doesn't seem to be appropriate
 * for this use case.  The aggregation concept seems to assume
 * commutativity, which doesn't work if we want more recent insertions
 * to overwrite previous ones.
 */
template <typename K, typename V, typename S, template<typename, typename, typename ...> class C = std::map, bool nonconst_iterator = false>
class interval_map {
  // 策略对象负责按相对偏移切值、检查长度并按顺序拼接相邻值。
  S s;
  // 有序索引的键为起点，条目另存长度和该段对应的值。
  using Map = C<K, std::pair<K, V> >;
  // 修改路径用底层可写位置移走待合并的值。
  using Mapiter = typename Map::iterator;
  // 只读查询通过常量位置查看区间边界。
  using Cmapiter = typename Map::const_iterator;
  // 所有端点按起点加长度计算，调用方需保证加法不溢出。
  Map m;
  // 定位修改涉及的整段条目范围，返回尾迭代器不参与操作。
  std::pair<Mapiter, Mapiter> get_range(K off, K len) {
    // fst is first iterator with end after off (may be end)
    // 先找起点严格靠后的条目，再看前一条是否跨过请求起点。
    auto fst = m.upper_bound(off);
    // 有前驱才回退，避免在首项之前继续递减。
    if (fst != m.begin())
      --fst;
    // 前驱恰在请求起点结束也没有交集，应从下一段开始。
    if (fst != m.end() && off >= (fst->first + fst->second.first))
      ++fst;

    // lst is first iterator with start after off + len (may be end)
    // 起点等于请求右端的条目已在范围之外。
    auto lst = m.lower_bound(off + len);
    return std::make_pair(fst, lst);
  }
  // 为只读裁剪取得与修改路径相同的半开迭代范围。
  std::pair<Cmapiter, Cmapiter> get_range(K off, K len) const {
    // fst is first iterator with end after off (may be end)
    // 左端可能落在已有段的中间，也可能落在空洞里。
    auto fst = get_range_fst(off);

    // lst is first iterator with start after off + len (may be end)
    // 右边界只看条目起点，跨界的末段由调用方裁短。
    auto lst = m.lower_bound(off + len);
    return std::make_pair(fst, lst);
  }
  // 找到结束位置严格大于指定偏移的首段，可能与该偏移之间有空洞。
  Cmapiter get_range_fst(K off) const {
    // fst is first iterator with end after off (may be end)
    // 按起点查上界，只有紧邻的前驱可能覆盖该偏移。
    auto fst = m.upper_bound(off);
    if (fst != m.begin())
      --fst;
    // 排除已经结束的前驱，允许返回尾后位置。
    if (fst != m.end() && off >= (fst->first + fst->second.first))
      ++fst;

    return fst;
  }
  // 新段可能同时连接左右两段，先向左合并再检查新的右邻。
  void try_merge(Mapiter niter) {
    // 位于表头时不存在可合并的前驱。
    if (niter != m.begin()) {
      auto prev = niter;
      prev--;
      // 只有边界相接且策略接受这两个值时才允许拼接。
      if (prev->first + prev->second.first == niter->first &&
	  s.can_merge(prev->second.second, niter->second.second)) {
	// 按低偏移到高偏移移交两个值，保持缓冲内容顺序。
	V n = s.merge(
	  std::move(prev->second.second),
	  std::move(niter->second.second));
	// 新段从前驱起点一直延伸到原新段的排他末端。
	K off = prev->first;
	K len = niter->first + niter->second.first - off;
	// 先把删除上界推进到两段之后，再一次移除旧记录。
	niter++;
	m.erase(prev, niter);
	// 用合并后的起点和长度重建条目。
	auto p = m.insert(
	  std::make_pair(
	    off,
	    std::make_pair(len, std::move(n))));
	// 原起点已清除，插入冲突意味着区间索引不符合预期。
	ceph_assert(p.second);
	// 底层可能是连续容器，后续必须使用插入返回的新位置。
	niter = p.first;
      }
    }
    // 从可能已经向左扩展的段重新定位后继。
    auto next = niter;
    next++;
    // 右邻必须存在、紧接当前末端且通过策略检查。
    if (next != m.end() &&
	niter->first + niter->second.first == next->first &&
	s.can_merge(niter->second.second, next->second.second)) {
      // 当前段在前，右邻在后，拼接时不能颠倒。
      V n = s.merge(
	std::move(niter->second.second),
	std::move(next->second.second));
      // 保留当前起点，将长度扩至后继末端。
      K off = niter->first;
      K len = next->first + next->second.first - off;
      // 删除范围越过后继，随后用一条合并记录替换两条。
      next++;
      m.erase(niter, next);
      auto p = m.insert(
	std::make_pair(
	  off,
	  std::make_pair(len, std::move(n))));
      // 合并后同一起点只能有一个条目。
      ceph_assert(p.second);
    }
  }
public:
  // 空映射尚不覆盖任何偏移。
  interval_map() = default;
  // 依照初始化列表的给定次序应用覆盖规则。
  interval_map(std::initializer_list<typename Map::value_type> l) {
    // 每个条目通过常规插入，后出现的值可覆盖前面的值。
    for (auto& v : l) {
      insert(v.first, v.second.first, v.second.second);
    }
  }

  // 按正长度请求截取相交片段，保留原绝对偏移且不修改源映射。
  interval_map intersect(K off, K len) const {
    interval_map ret;
    // 先筛出可能相交的条目，空洞不会生成填充值。
    auto limits = get_range(off, len);
    // 逐段复制元数据和值，在副本上裁去请求之外的两端。
    for (auto i = limits.first; i != limits.second; ++i) {
      K o = i->first;
      K l = i->second.first;
      V v = i->second.second;
      // 原段起点更早时，先去掉请求起点之前的前缀。
      if (o < off) {
	V p = v;
	// 从原长度扣去前缀，以段内偏移提取余下的值。
	l -= (off - o);
	v = s.split(off - o, l, p);
	// 裁剪后必须同步调整绝对起点，后续右端计算才正确。
	o = off;
      }
      // 同一段也可能穿过请求右端，左裁后仍需检查。
      if ((o + l) > (off + len)) {
	V p = v;
	// 保留到请求末端的长度，从当前值的零偏移起截取。
	l -= (o + l) - (off + len);
	v = s.split(0, l, p);
      }
      // 写入独立结果，复用长度校验及相邻合并。
      ret.insert(o, l, v);
    }
    return ret;
  }
  // 删除全部区间并释放条目持有的值。
  void clear() {
    m.clear();
  }
  // 挖去指定范围，保留相交旧段在范围外的内容。
  void erase(K off, K len) {
    // 零长度不应拆开包含该点的旧段。
    if (len == 0)
      return;
    // 取得将整体移除的旧条目，先不改变底层容器。
    auto range = get_range(off, len);
    // 暂存左右残段，避免遍历时插入导致迭代器失效。
    std::vector<
      std::pair<
	K,
	std::pair<K, V>
	>> to_insert;
    // 逐个检查相交条目，完全覆盖的条目无需保留。
    for (auto i = range.first; i != range.second; ++i) {
      // 旧起点在删除范围之前时，从值的零偏移切出左段。
      if (i->first < off) {
	to_insert.emplace_back(
	  std::make_pair(
	    i->first,
	    std::make_pair(
	      off - i->first,
	      s.split(0, off - i->first, i->second.second))));
      }
      // 独立检查右边，删除落在单段内部时两边都要保留。
      if ((off + len) < (i->first + i->second.first)) {
	// 用原末端减去删除末端求右段长度，切片偏移相对原值计算。
	K nlen = (i->first + i->second.first) - (off + len);
	to_insert.emplace_back(
	  std::make_pair(
	    off + len,
	    std::make_pair(
	      nlen,
	      s.split(i->second.first - nlen, nlen, i->second.second))));
      }
    }
    // 残段提取完成后才能批量销毁相交旧值。
    m.erase(range.first, range.second);
    // 以原左端或删除右端为键放回未覆盖部分。
    m.insert(to_insert.begin(), to_insert.end());
  }
  // 接管新值并覆盖对应区间，再尝试消除相邻边界。
  void insert(K off, K len, V &&v) {
    // 不接受空段，策略报告的值长度也必须等于覆盖长度。
    ceph_assert(len > 0);
    ceph_assert(len == s.length(v));
    // 先挖去旧内容，防止同起点冲突或区间重叠。
    erase(off, len);
    // 将值转入新节点，插入必须成功才能继续合并。
    auto p = m.insert(make_pair(off, std::make_pair(len, std::forward<V>(v))));
    ceph_assert(p.second);
    // 只检查本次插入改变的左右邻接关系。
    try_merge(p.first);
  }
  // 从另一个映射逐段转移所有权，已转移的条目从源中移除。
  void insert(interval_map &&other) {
    // 每轮先移动当前值，再由循环步进表达式擦除源节点。
    for (auto i = other.m.begin();
	 i != other.m.end();
	 other.m.erase(i++)) {
      insert(i->first, i->second.first, std::move(i->second.second));
    }
  }
  // 复制调用方保留的值，同样遵循后写覆盖规则。
  void insert(K off, K len, const V &v) {
    // 要求区间非空且值长度与声明一致。
    ceph_assert(len > 0);
    ceph_assert(len == s.length(v));
    // 先保留旧段未覆盖部分，再按原值副本填入新段。
    erase(off, len);
    auto p = m.insert(make_pair(off, std::make_pair(len, v)));
    // 确认起点唯一后再检查是否可与相邻段拼接。
    ceph_assert(p.second);
    try_merge(p.first);
  }
  // 从只读源逐段复制，不消耗源中的值。
  void insert(const interval_map &other) {
    // 每轮以源区间的绝对位置覆盖目标。
    for (auto &&i: other) {
      insert(i.get_off(), i.get_len(), i.get_val());
    }
  }
  // 依据是否存在条目判断有无覆盖范围。
  bool empty() const {
    return m.empty();
  }
  // 丢弃值，只返回所有已覆盖位置组成的区间集合。
  interval_set<K, C> get_interval_set() const {
    interval_set<K, C> ret;
    // 将每段起点与长度交给集合维护覆盖关系。
    for (auto &&i: *this) {
      ret.insert(i.get_off(), i.get_len());
    }
    return ret;
  }
  // 把范围追加到调用方选择的容器与严格性策略中。
  template<template<typename, typename, typename ...> class ISC = std::map, bool strict = true>
  void to_interval_set(interval_set<K, ISC, strict> &set) const {
    // 不清空目标集合，已有区间的冲突由目标插入规则处理。
    for (auto &&i: *this) {
      set.insert(i.get_off(), i.get_len());
    }
  }

  // 用只读游标封装底层键值对，向使用者暴露起点、长度和值。
  class const_iterator {
    // 保存当前位置，条目寿命由源映射管理。
    Cmapiter it;
    // 接管查询返回的临时迭代器。
    const_iterator(Cmapiter &&it) : it(std::move(it)) {}
    // 从已保存的范围边界复制位置。
    const_iterator(const Cmapiter &it) : it(it) {}

    friend class interval_map;
  public:
    // 复制游标不复制区间内容。
    const_iterator(const const_iterator &) = default;
    // 赋值后两个游标指向相同位置。
    const_iterator &operator=(const const_iterator &) = default;

    // 前置递增移至下一段并返回自身。
    const_iterator &operator++() {
      ++it;
      return *this;
    }
    // 后置递增保留移动前的区间位置。
    const_iterator operator++(int) {
      return const_iterator(it++);
    }
    // 前置递减可从尾后位置回到末段。
    const_iterator &operator--() {
      --it;
      return *this;
    }
    // 后置递减返回回退前的游标。
    const_iterator operator--(int) {
      return const_iterator(it--);
    }
    // 以底层位置判断是否到达范围边界。
    bool operator==(const const_iterator &rhs) const {
      return it == rhs.it;
    }
    // 位置不同即使值相同也属于不同段。
    bool operator!=(const const_iterator &rhs) const {
      return it != rhs.it;
    }
    // 起点取自有序索引的键。
    K get_off() const {
      return it->first;
    }
    // 长度取自条目元数据，和偏移使用同一单位。
    K get_len() const {
      return it->second.first;
    }
    // 只读借用当前值，移除或重排条目后不能继续依赖此引用。
    const V &get_val() const {
      return it->second.second;
    }
    // 解引用得到游标本身，范围循环可直接调用区间访问方法。
    const_iterator &operator*() {
      return *this;
    }
    // 比较两端，要求整个请求落在当前单段内部。
    constexpr bool contains(K _off, K _len) const {
      K off = get_off();
      K len = get_len();
      return off <= _off && _off + _len <= off + len;
    }
  };
  // 从起点最小的段开始只读遍历。
  const_iterator begin() const {
    return const_iterator(m.begin());
  }
  // 尾后位置只用于界定遍历范围。
  const_iterator end() const {
    return const_iterator(m.end());
  }

  // 显式取得只读首位置。
  const_iterator cbegin() const {
    return const_iterator(m.begin());
  }
  // 显式取得只读终止位置。
  const_iterator cend() const {
    return const_iterator(m.end());
  }

  // 可写游标允许改动值内容，区间长度仍须保持不变。
  class iterator {
    // 指向可修改值的底层位置。
    Mapiter it;
    // 标志由构造入口传入，移动游标时不会随位置重算。
    bool end;
    // 同时保存位置与是否从尾后入口构造的标志。
    iterator(Mapiter &&it, bool end) : it(std::move(it)), end(end) {}

    friend class interval_map;
  public:
    // 复制位置时也复制长度检查标志。
    iterator(const iterator &) = default;
    // 赋值一并替换位置和标志。
    iterator &operator=(const iterator &) = default;

    // 前置递增在离开当前段之前检查缓冲长度。
    iterator &operator++() {
      /* While the buffer can be modified with a non-const iterator, it
       * not change size. Allow changes in size would allow for the interval
       * to be merged into the next one, which would allow for unexpected
       * behaviour.
       */
      // 标志未置位且值长度改变时抛异常，避免带着失配的边界继续前进。
      if (!end && get_val().length() != get_len()) {
        throw std::out_of_range("buffer length has changed");
      }
      ++it;
      return *this;
    }
    // 后置递增表达式构造的是只读游标，未走前置的长度检查。
    iterator operator++(int) {
      return const_iterator(it++);
    }
    // 回退只移动底层位置，不检查当前值长度。
    iterator &operator--() {
      --it;
      return *this;
    }
    // 后置回退同样用旧位置构造只读游标。
    iterator operator--(int) {
      return const_iterator(it--);
    }
    // 相等判断仅比较位置，不比较构造标志。
    bool operator==(const iterator &rhs) const {
      return it == rhs.it;
    }
    // 以底层迭代器判定是否仍处于遍历范围内。
    bool operator!=(const iterator &rhs) const {
      return it != rhs.it;
    }
    // 起点仍由键决定，不能经值引用改写。
    K get_off() const {
      return it->first;
    }
    // 返回记录的区间长度，供核对缓冲长度。
    K get_len() const {
      return it->second.first;
    }
    // 借出可写引用，调用者只能做保持长度的修改。
    V &get_val() {
      return it->second.second;
    }
    // 解引用保留游标接口，循环体可通过它修改当前值。
    iterator &operator*() {
      return *this;
    }
    // 仅检查本段元数据能否覆盖整个请求。
    constexpr bool contains(K _off, K _len) const {
      K off = get_off();
      K len = get_len();
      return off <= _off && _off + _len <= off + len;
    }
  };
  // 暴露模板开关，供调用方判断能否取得可写游标。
  static constexpr bool nonconst_iterator_cond() { return nonconst_iterator; }
  // 启用可写遍历时，从首段开始并开启递增长度检查。
  iterator begin() requires (nonconst_iterator) {
    return iterator(m.begin(), false);
  }
  // 尾后游标构造时设置跳过长度检查的标志。
  iterator end() requires (nonconst_iterator) {
    return iterator(m.end(), true);
  }
  // 返回相交条目的只读边界，不裁剪值也不保证中间没有空洞。
  std::pair<const_iterator, const_iterator> get_containing_range(
    K off,
    K len) const {
    auto rng = get_range(off, len);
    return std::make_pair(const_iterator(rng.first), const_iterator(rng.second));
  }

  // 只按起点找候选，长度参数不会限制候选的起点。
  const_iterator get_lower_range(
      K off,
      K len) const {
    return const_iterator(get_range_fst(off));
  }
  // 读取首段起点，空映射没有有效的起始偏移。
  K get_start_off() const
  {
    auto i = m.begin();
    ceph_assert(i != m.end());
    return i->first;
  }
  // 返回末段的排他结束偏移，要求映射非空。
  K get_end_off() const
  {
    auto i = m.rbegin();
    ceph_assert(i != m.rend());
    return i->first + i->second.first;
  }
  // 要求一条记录完整覆盖请求，不会跨多个相邻条目累计。
  bool contains(K off, K len) const {
    auto it = get_range_fst(off);
    // 所有区间都已结束时立即判定未覆盖。
    if (it == m.end()) return false;

    K _off = it->first;
    K _len = it->second.first;
    // 同时检查左端无空洞、右端未越界。
    return _off <= off && _off + _len >= off + len;
  }
  // 统计区间条目数，合并相邻段会改变该值。
  unsigned ext_count() const {
    return m.size();
  }
  // 比较底层条目，覆盖位置相同但分段或值不同仍不相等。
  bool operator==(const interval_map &rhs) const {
    return m == rhs.m;
  }

  void print(std::ostream &os) const {
    bool first = true;
    os << "{";
    for (auto &&i: *this) {
      if (first) {
	first = false;
      } else {
	os << ",";
      }
      os << i.get_off() << "~" << i.get_len() << "("
	  << s.length(i.get_val()) << ")";
    }
    os << "}";
  }

  std::string fmt_print() const
  requires fmt::formattable<K> {
    std::string str = "{";
    bool first = true;
    for (auto &&i: *this) {
      if (first) {
        first = false;
      } else {
        str += ",";
      }
      str += fmt::format("{}~{}({})", i.get_off(), i.get_len(),
        s.length(i.get_val()));
    }
    str += "}";
    return str;
  }
};

// make sure fmt::range would not try (and fail) to treat interval_map as a range
template <typename K, typename V, typename S, template<typename, typename, typename ...> class C>
struct fmt::is_range<interval_map<K, V, S, C>, char> : std::false_type {};

#endif
