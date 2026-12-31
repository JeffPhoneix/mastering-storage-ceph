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

#include "ECExtentCacheL.h"

using std::ostream;

using ceph::bufferlist;

namespace ECLegacy {
// 对象树已接纳节点后再把它交给唯一的写持有者。
void ECExtentCacheL::extent::_link_pin_state(pin_state &pin_state)
{
  ceph_assert(parent_extent_set);
  ceph_assert(!parent_pin_state);
  // 反向指针与释放链必须同时指向同一笔写。
  parent_pin_state = &pin_state;
  pin_state.pin_list.push_back(*this);
}

// 换手时保留对象索引，仅撤销旧写的释放责任。
void ECExtentCacheL::extent::_unlink_pin_state()
{
  ceph_assert(parent_extent_set);
  ceph_assert(parent_pin_state);
  // 从节点自身定位链表位置，无需扫描同一写的其他区间。
  auto liter = pin_state::list::s_iterator_to(*this);
  parent_pin_state->pin_list.erase(liter);
  // 清空反向引用后才允许重新挂接。
  parent_pin_state = nullptr;
}

// 拆分或回收前解除节点的两种归属。
void ECExtentCacheL::extent::unlink()
{
  ceph_assert(parent_extent_set);
  ceph_assert(parent_pin_state);

  // 退出释放链时仍需保留对象指针。
  _unlink_pin_state();

  // remove from extent set
  {
    // 通过挂钩找回实际容器，核对与记录的对象一致。
    auto siter = object_extent_set::set::s_iterator_to(*this);
    auto &set = object_extent_set::set::container_from_iterator(siter);
    ceph_assert(&set == &(parent_extent_set->extent_set));
    // 先从区间树摘除再清空所属对象。
    set.erase(siter);
  }

  parent_extent_set = nullptr;
  ceph_assert(!parent_pin_state);
}

// 将独立节点注册到对象树和写释放链。
void ECExtentCacheL::extent::link(
  object_extent_set &extent_set,
  pin_state &pin_state)
{
  ceph_assert(!parent_extent_set);
  // 先建立对象归属，供挂接持有者时检查。
  parent_extent_set = &extent_set;
  extent_set.extent_set.insert(*this);

  // 由指定写负责最终清理该段。
  _link_pin_state(pin_state);
}

// 在不改变偏移和数据的情况下转移持有关系。
void ECExtentCacheL::extent::move(
  pin_state &to)
{
  // 同一释放挂钩不能同时挂入两条链。
  _unlink_pin_state();
  _link_pin_state(to);
}

// 仅当对象的最后一个区间消失时回收对象节点。
void ECExtentCacheL::remove_and_destroy_if_empty(object_extent_set &eset)
{
  // 其他写仍保留区间时不能移除共享索引。
  if (eset.extent_set.empty()) {
    auto siter = cache_set::s_iterator_to(eset);
    auto &set = cache_set::container_from_iterator(siter);
    ceph_assert(&set == &per_object_caches);

    // per_object_caches owns eset
    // 侵入式集合摘除元素后仍需显式销毁对象。
    per_object_caches.erase(eset);
    delete &eset;
  }
}

// 用一次查找取得现有对象或确定新节点的插入位置。
ECExtentCacheL::object_extent_set &ECExtentCacheL::get_or_create(
  const hobject_t &oid)
{
  cache_set::insert_commit_data data;
  // 插入检查同时保存可复用的位置。
  auto p = per_object_caches.insert_check(oid, Cmp(), data);
  // 键尚不存在时才分配对象树。
  if (p.second) {
    auto *eset = new object_extent_set(oid);
    // 沿用刚确定的位置完成登记。
    per_object_caches.insert_commit(*eset, data);
    return *eset;
  } else {
    // 已有对象必须复用同一棵树才能识别重叠写。
    return *(p.first);
  }
}

// 探测对象是否在缓存中，不为未命中分配节点。
ECExtentCacheL::object_extent_set *ECExtentCacheL::get_if_exists(
  const hobject_t &oid)
{
  cache_set::insert_commit_data data;
  auto p = per_object_caches.insert_check(oid, Cmp(), data);
  // 允许插入说明尚无同键对象。
  if (p.second) {
    return nullptr;
  } else {
    return &*(p.first);
  }
}

// 找出与请求有非空交集的首节点和尾后位置。
std::pair<
  ECExtentCacheL::object_extent_set::set::iterator,
  ECExtentCacheL::object_extent_set::set::iterator
  > ECExtentCacheL::object_extent_set::get_containing_range(
    uint64_t off, uint64_t len)
{
  // fst is first iterator with end after off (may be end)
  // 先找起点严格晚于请求起点的节点。
  auto fst = extent_set.upper_bound(off, uint_cmp());
  // 前驱可能从左侧跨入请求范围。
  if (fst != extent_set.begin())
    --fst;
  // 前驱恰好止于请求起点也算不相交。
  if (fst != extent_set.end() && off >= (fst->offset + fst->get_length()))
    ++fst;

  // lst is first iterator with start >= off + len (may be end)
  // 从请求终点开始的节点不属于半开区间。
  auto lst = extent_set.lower_bound(off + len, uint_cmp());
  return std::make_pair(fst, lst);
}

// 在旧值需求属于写范围的前提下，筛出必须另行读取的字节。
extent_set ECExtentCacheL::reserve_extents_for_rmw(
  const hobject_t &oid,
  write_pin &pin,
  const extent_set &to_write,
  const extent_set &to_read)
{
  // 空计划无需创建对象索引。
  if (to_write.empty() && to_read.empty()) {
    return extent_set();
  }
  extent_set must_read;
  // 同一对象的后续写复用前序预留记录。
  auto &eset = get_or_create(oid);
  extent_set missing;
  // 遍历全部将写范围，连无需旧值的整段覆盖也要预留。
  for (auto &&res: to_write) {
    // 按已有区间边界拆分，逐段判定是否缺失。
    eset.traverse_update(
      pin,
      res.first,
      res.second,
      [&](uint64_t off, uint64_t len,
	  extent *ext, object_extent_set::update_action *action) {
	// 无论数据是否到齐，都把交集留到本写完成。
	action->action = object_extent_set::update_action::UPDATE_PIN;
	// 已有占位表示前序写会提供数据，只有空洞才计入缺失。
	if (!ext) {
	  missing.insert(off, len);
	}
      });
  }
  // 排除将被完整覆盖且不需要读取旧值的空洞。
  must_read.intersection_of(
    to_read,
    missing);
  return must_read;
}

// 在前序写已发布结果后提取本次预留命中的旧值。
extent_map ECExtentCacheL::get_remaining_extents_for_rmw(
  const hobject_t &oid,
  write_pin &pin,
  const extent_set &to_get)
{
  // 全部由远读提供时无需访问对象树。
  if (to_get.empty()) {
    return extent_map();
  }
  extent_map ret;
  auto &eset = get_or_create(oid);
  // 每个连续请求段都独立检查覆盖是否完整。
  for (auto &&res: to_get) {
    bufferlist bl;
    uint64_t cur = res.first;
    // 按缓存边界逐片取值，允许一次请求跨多个持有者。
    eset.traverse_update(
      pin,
      res.first,
      res.second,
      [&](uint64_t off, uint64_t len,
	  extent *ext, object_extent_set::update_action *action) {
	// 游标必须连续推进，不能跳过缺失字节。
	ceph_assert(off == cur);
	cur = off + len;
	// 读取不夺回已转给更晚写的释放权。
	action->action = object_extent_set::update_action::NONE;
	// 到达队首时这些节点必须已有数据，不能再等待占位。
	ceph_assert(ext && ext->bl && ext->pinned_by_write());
	// 对象偏移换成节点内偏移后截取所需字节。
	bl.substr_of(
	  *(ext->bl),
	  off - ext->offset,
	  len);
	// 输出仍以逻辑对象偏移为键，便于与远读结果合并。
	ret.insert(off, len, bl);
      });
  }
  return ret;
}

// 将事务生成的逻辑写结果发布给排在后面的读改写。
void ECExtentCacheL::present_rmw_update(
  const hobject_t &oid,
  write_pin &pin,
  const extent_map &extents)
{
  // 没有产生数据的操作无需回填。
  if (extents.empty()) {
    return;
  }
  auto &eset = get_or_create(oid);
  // 逐段发布实际写出的内容。
  for (auto &&res: extents) {
    // 后续预留可能已拆分原区间，需按现有边界切片。
    eset.traverse_update(
      pin,
      res.get_off(),
      res.get_len(),
      [&](uint64_t off, uint64_t len,
	  extent *ext, object_extent_set::update_action *action) {
	// 保持最后预留者的归属，避免本写结束时提前回收。
	action->action = object_extent_set::update_action::NONE;
	// 发布只能覆盖已登记的写区间。
	ceph_assert(ext && ext->pinned_by_write());
	action->bl = bufferlist();
	// 以本次写结果的起点为基准取出当前节点对应的字节。
	action->bl->substr_of(
	  res.get_val(),
	  off - res.get_off(),
	  len);
      });
  }
}

ostream &ECExtentCacheL::print(ostream &out) const
{
  out << "ECExtentCacheL(" << std::endl;
  for (auto esiter = per_object_caches.begin();
       esiter != per_object_caches.end();
       ++esiter) {
    out << "  Extents(" << esiter->oid << ")[" << std::endl;
    for (auto exiter = esiter->extent_set.begin();
	 exiter != esiter->extent_set.end();
	 ++exiter) {
      out << "    Extent(" << exiter->offset
	  << "~" << exiter->get_length()
	  << ":" << exiter->pin_tid()
	  << ")" << std::endl;
    }
  }
  return out << ")" << std::endl;
}

ostream &operator<<(ostream &lhs, const ECExtentCacheL &cache)
{
  return cache.print(lhs);
}
}
