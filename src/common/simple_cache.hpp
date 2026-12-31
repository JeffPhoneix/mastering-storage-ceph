// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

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

#ifndef CEPH_SIMPLECACHE_H
#define CEPH_SIMPLECACHE_H

#include <list>
#include <map>
#include <unordered_map>
#include <utility>

#include "common/ceph_mutex.h"

// OSD 按版本号缓存地图，Monitor 还把影响编码的特性位放进键，以区分同版地图的不同编码。
template <class K, class V, class C = std::less<K>, class H = std::hash<K> >
class SimpleLRU {
  // 每个实例用同一把锁保护索引、链表、固定项和容量账目，命中时移动节点也要独占。
  ceph::mutex lock = ceph::make_mutex("SimpleLRU::lock");
  // 按条目数淘汰时只统计普通索引，零上限会让新加入的普通项立即出队。
  size_t max_size;
  // 字节上限独立于条目上限，初值为零，需先用 set_bytes 才能保留非空缓冲。
  size_t max_bytes = 0;
  // 仅字节路径累计值的逻辑长度，不含容器开销，也不按共享底层缓冲去重。
  size_t total_bytes = 0;
  // 哈希函数 H 用于定位普通项，保存的迭代器在链表内部移位后仍然有效。
  std::unordered_map<K, typename std::list<std::pair<K, V>>::iterator, H> contents;
  // 链表持有键值对，头部最近使用，尾部优先淘汰。
  std::list<std::pair<K, V> > lru;
  // 固定项单独按 C 排序，不参与普通淘汰，批量解除固定依赖键的升序。
  std::map<K, V, C> pinned;

  // 调用方已持锁，按条目数收缩时不维护字节账目。
  void trim_cache() {
    // 调低上限可能需要连续淘汰多项。
    while (contents.size() > max_size) {
      // 先用尾节点的键撤销索引，再销毁迭代器指向的键值对。
      contents.erase(lru.back().first);
      lru.pop_back();
    }
  }

  // 持锁按缓冲长度收缩，要求所有普通项都已按字节记账。
  void trim_cache_bytes() {
    // 恰好用满预算时保留全部节点，单项超限时连新项也会被淘汰。
    while(total_bytes > max_bytes) {
      // 必须在销毁尾节点前读出其长度并归还预算。
      total_bytes -= lru.back().second.length();
      // 同步撤销键到尾节点的映射，避免后续查找引用已释放的节点。
      contents.erase(lru.back().first);
      lru.pop_back();
    }
  }

  // 持锁插入新的普通键，重复键会覆盖索引却留下旧链表节点。
  void _add(K key, V&& value) {
    // 值移入最近使用端，键还要用于建立索引。
    lru.emplace_front(key, std::move(value)); // can't move key because we access it below
    contents[key] = lru.begin();
    // 索引包含新项后再按条目数判断是否超限。
    trim_cache();
  }

  // 字节路径同样要求普通键尚不存在，调用方已把新值长度计入总量。
  void _add_bytes(K key, V&& value) {
    // 先让链表接管值，再把稳定的节点位置写入索引。
    lru.emplace_front(key, std::move(value)); // can't move key because we access it below
    contents[key] = lru.begin();
    // 这里仅执行字节限制，不使用构造时的条目上限。
    trim_cache_bytes();
  }

public:
  // 构造参数给出条目上限，按字节使用的实例另行设置预算。
  SimpleLRU(size_t max_size) : max_size(max_size) {
    // 按预计键数预先分配哈希桶，链表节点在插入时才创建。
    contents.rehash(max_size);
  }

  // 将键值放在普通淘汰范围之外，不移除已有的同键普通项。
  void pin(K key, V val) {
    // 与批量解除固定互斥，已有同键固定项时 emplace 保留原值。
    std::lock_guard l(lock);
    pinned.emplace(std::move(key), std::move(val));
  }

  // 把不大于 e 的固定项转回按条目数淘汰的普通缓存。
  void clear_pinned(K e) {
    // 整批转移期间阻止查找观察到只完成一半的迁移。
    std::lock_guard l(lock);
    // 从最小键扫到首个越界键，每轮处理后先推进迭代器再删除旧固定项。
    for (auto i = pinned.begin();
	 i != pinned.end() && i->first <= e;
	 pinned.erase(i++)) {
      // 固定表和普通表允许同键共存，转移前先确认普通表是否已有值。
      auto iter = contents.find(i->first);
      // 缺项才移动固定值，插入时可能淘汰先前转入的项。
      if (iter == contents.end())
	_add(i->first, std::move(i->second));
      // 同键时保留普通值，只把现有节点移到最近使用端。
      else
	lru.splice(lru.begin(), lru, iter->second);
    }
  }

  // 按键移除字节计费的普通项，固定表中的同键值仍可被查到。
  void clear(K key) {
    // 锁住从定位到删除的全过程，防止淘汰使迭代器失效。
    std::lock_guard l(lock);
    auto i = contents.find(key);
    // 普通索引中没有该键就没有可扣减的长度。
    if (i == contents.end())
      return;
    // 此处无条件扣减长度，对仅用 add 插入的非空值调用可能令无符号计数下溢。
    total_bytes -= i->second->second.length();
    // 删除链表节点后只用哈希表自身的迭代器清除映射。
    lru.erase(i->second);
    contents.erase(i);
  }

  // OSD 调整地图缓存条目上限时，在同一临界区内立即淘汰超额项。
  void set_size(size_t new_size) {
    std::lock_guard l(lock);
    max_size = new_size;
    trim_cache();
  }

  // 在锁内读取普通索引的当前键数，不包含固定项。
  size_t get_size() {
    std::lock_guard l(lock);
    return contents.size();
  }

  // Monitor 重新分配预算时，在放开锁前把普通项总长度压到新上限内。
  void set_bytes(size_t num_bytes) {
    std::lock_guard l(lock);
    max_bytes = num_bytes;
    trim_cache_bytes();
  }

  // 向 Monitor 的内存管理逻辑返回当前已记账字节数，而非预算上限。
  size_t get_bytes() {
    std::lock_guard l(lock);
    return total_bytes;
  }

  // 命中时向可写的 out 赋值，两张表都未命中时保持输出原样。
  bool lookup(K key, V *out) {
    // 查找、复制和调整顺序共用一次加锁，期间节点不会被并发淘汰。
    std::lock_guard l(lock);
    // 同键并存时普通项优先。
    auto i = contents.find(key);
    if (i != contents.end()) {
      // 复制给消费者而不移走缓存值，地图缓冲列表可随消息继续持有底层数据。
      *out = i->second->second;
      // 只重接链表链接，无需更新索引中的迭代器。
      lru.splice(lru.begin(), lru, i->second);
      return true;
    }
    // 固定项不参加最近使用排序，命中后直接交付副本。
    auto i_pinned = pinned.find(key);
    if (i_pinned != pinned.end()) {
      *out = i_pinned->second;
      return true;
    }
    // 返回未命中，由上层决定是否从存储读取并回填。
    return false;
  }

  // OSD 按条目数回填地图，单次加锁不覆盖此前的查找和存储读取。
  void add(K key, V value) {
    std::lock_guard l(lock);
    // 把按值接收的参数移交给持锁插入路径，调用方仍需避免重复键。
    _add(std::move(key), std::move(value));
  }

  // Monitor 按实际编码长度回填地图，同一实例应配套使用字节淘汰路径。
  void add_bytes(K key, V value) {
    // 记账和淘汰共用一把锁，读取总量时不会看到尚未入队的增量。
    std::lock_guard l(lock);
    // 移动后缓冲列表可能为空，必须提前读取长度。
    total_bytes += value.length();
    _add_bytes(std::move(key), std::move(value));
  }
};

#endif
