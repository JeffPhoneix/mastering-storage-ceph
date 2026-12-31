// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * Author: Casey Bodley <cbodley@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef BOUNDED_KEY_COUNTER_H
#define BOUNDED_KEY_COUNTER_H

#include <algorithm>
#include <map>
#include <tuple>
#include <vector>

#include "include/ceph_assert.h"

// RGW 用桶标识累计变更次数，共享实例由调用方在同一把互斥锁下更新和取榜。
/**
 * BoundedKeyCounter
 *
 * A data structure that counts the number of times a given key is inserted,
 * and can return the keys with the highest counters. The number of unique keys
 * is bounded by the given constructor argument, meaning that new keys will be
 * rejected if they would exceed this bound.
 *
 * It is optimized for use where insertion is frequent, but sorted listings are
 * both infrequent and tend to request a small subset of the available keys.
 */
template <typename Key, typename Count>
class BoundedKeyCounter {
  // 有序映射持有键和计数，插入其他键不会移动已有节点。
  /// map type to associate keys with their counter values
  using map_type = std::map<Key, Count>;
  // 排序时通过节点中的计数比较，键仍归映射持有。
  using value_type = typename map_type::value_type;

  // 视图只重新排列节点地址，避免为每次排名复制键。
  /// view type used for sorting key-value pairs by their counter value
  using view_type = std::vector<const value_type*>;

  // 容量限制不同键的个数，零容量拒绝所有新键。
  /// maximum number of counters to store at once
  const size_t bound;

  // 映射保存真实计数，排名视图只借用其内容。
  /// map of counters, with a maximum size given by 'bound'
  map_type counters;

  // 视图为空时查询会从映射重建指针序列。
  /// storage for sorted key-value pairs
  view_type sorted;

  // 此位置之前的前缀已经降序排列，其余项仍待选择。
  /// remembers how much of the range is actually sorted
  typename view_type::iterator sorted_position;

  // 删除节点前先丢弃视图，防止下次查询解引用旧地址。
  /// invalidate view of sorted entries
  void invalidate_sorted()
  {
    // 把有序前缀长度归零并清空指针数组，保留预留空间。
    sorted_position = sorted.begin();
    sorted.clear();
  }

  // 只按计数降序比较，同分键没有额外的先后约定。
  /// value_type comparison function for sorting in descending order
  static bool value_greater(const value_type *lhs, const value_type *rhs)
  {
    return lhs->second > rhs->second;
  }

  // 将映射遍历适配为节点地址序列，供视图一次性装入。
  /// map iterator that adapts value_type to value_type*
  struct const_pointer_iterator : public map_type::const_iterator {
    // 从现有只读位置开始遍历，不复制映射节点。
    const_pointer_iterator(typename map_type::const_iterator i)
      : map_type::const_iterator(i) {}

    // 迭代器的值类型是节点指针。
    using value_type = typename map_type::const_iterator::value_type*;
    // 解引用提供只读节点，排名不能借此改写计数。
    using reference = const typename map_type::const_iterator::value_type*;

    // 取映射中实际节点的地址，寿命止于该节点被删除。
    reference operator*() const {
      return &map_type::const_iterator::operator*();
    }

    // The inherited increment and decrement return the base iterator, but the
    // C++20 iterator concepts require them to return this type - see
    // weakly_incrementable's "{ ++i } -> same_as<I&>" - so respell them.
    // libstdc++'s std::vector::assign never checked; libc++ dispatches through
    // ranges::copy_n, which does, and rejects the iterator outright.
    // 前置递增返回适配器本身，保持后续解引用的指针语义。
    const_pointer_iterator& operator++() {
      map_type::const_iterator::operator++();
      return *this;
    }
    // 后置递增保留移动前的适配器位置。
    const_pointer_iterator operator++(int) {
      const_pointer_iterator tmp{*this};
      map_type::const_iterator::operator++();
      return tmp;
    }
    // 反向移动也保留派生迭代器类型。
    const_pointer_iterator& operator--() {
      map_type::const_iterator::operator--();
      return *this;
    }
    // 后置递减返回旧位置，当前对象退到前一节点。
    const_pointer_iterator operator--(int) {
      const_pointer_iterator tmp{*this};
      map_type::const_iterator::operator--();
      return tmp;
    }
  };

 protected:
  /// return the number of sorted entries. marked protected for unit testing
  size_t get_num_sorted() const
  {
    using const_iterator = typename view_type::const_iterator;
    return std::distance<const_iterator>(sorted.begin(), sorted_position);
  }

 public:
  // 构造时一次性预留最多可登记的节点指针数。
  BoundedKeyCounter(size_t bound)
    : bound(bound)
  {
    // 预留到容量上限，避免正常追加时因重新分配而移动视图存储。
    sorted.reserve(bound);
    // 初始没有已排序的节点。
    sorted_position = sorted.begin();
  }

  // 当前占用取映射中的键数，与累计事件数无关。
  /// return the number of keys stored
  size_t size() const noexcept { return counters.size(); }

  // 返回本实例固定的不同键上限。
  /// return the maximum number of keys
  size_t capacity() const noexcept { return bound; }

  // 既可记录单次桶变更，也可一次并入对端汇总的次数。
  /// increment a counter for the given key and return its value. if the key was
  /// not present, insert it. if the map is full, return 0
  Count insert(const Key& key, Count n = 1)
  {
    typename map_type::iterator i;

    // 尚有名额时一次插入尝试即可取得新节点或已有节点。
    if (counters.size() < bound) {
      // insert new entries at count=0
      bool inserted;
      // 新键从零开始，重复键保留旧计数。
      std::tie(i, inserted) = counters.emplace(key, 0);
      // 仅为新节点追加一次地址，避免同一键重复上榜。
      if (inserted) {
        sorted.push_back(&*i);
      }
    } else {
      // when full, refuse to insert new entries
      // 已满时仍允许更新已有键，不淘汰低频键。
      i = counters.find(key);
      // 未登记的键直接返回零，不改变视图。
      if (i == counters.end()) {
        return 0;
      }
    }

    // 本地事件默认加一，合并汇总时使用传入的增量。
    i->second += n; // add to the counter

    // update sorted position if necessary. use a binary search for the last
    // element in the sorted range that's greater than this counter
    // 在计数递增的前提下，只保留严格高于新值的有序前缀。
    sorted_position = std::lower_bound(sorted.begin(), sorted_position,
                                       &*i, &value_greater);

    // 返回更新后的累计值，供调用方识别本次计数结果。
    return i->second;
  }

  // 删除单个键时同时撤销依赖该节点的排名。
  /// remove the given key from the map of counters
  void erase(const Key& key)
  {
    auto i = counters.find(key);
    // 键不存在时保留已有排序成果。
    if (i == counters.end()) {
      return;
    }
    // removing the sorted entry would require linear search; invalidate instead
    // 先清除全部借用指针，再释放映射节点。
    invalidate_sorted();

    counters.erase(i);
  }

  // 同步按排名调用回调，遍历期间回调不能使视图失效。
  /// query the highest N key-value pairs sorted by counter value, passing each
  /// in order to the given callback with arguments (Key, Count)
  template <typename Callback>
  void get_highest(size_t count, Callback&& cb)
  {
    // 只有空视图才走全量重建，删除后若先插入新键需留意视图覆盖范围。
    if (sorted.empty()) {
      // initialize the vector with pointers to all key-value pairs
      // 遍历当前所有节点，按映射顺序收集地址。
      sorted.assign(const_pointer_iterator{counters.cbegin()},
                    const_pointer_iterator{counters.cend()});
      // entire range is unsorted
      // 重建后还没有按计数排好任何前缀。
      ceph_assert(sorted_position == sorted.begin());
    }

    // 先检查上次排序留下的前缀能否满足本次请求。
    const size_t sorted_count = get_num_sorted();
    // 只有请求更多结果时才重新选择排名。
    if (sorted_count < count) {
      // move sorted_position to cover the requested number of entries
      // 请求数超过可用项时只排到视图末端。
      sorted_position = sorted.begin() + std::min(count, sorted.size());

      // sort all entries in descending order up to the given position
      // 从整个视图选出最高的若干项并排好前缀。
      std::partial_sort(sorted.begin(), sorted_position, sorted.end(),
                        &value_greater);
    }

    // return the requested range via callback
    // 顺序交付排好的节点，最多访问到视图末尾。
    for (const auto& pair : sorted) {
      // 配额为零时不再调用回调。
      if (count-- == 0) {
        return;
      }
      // RGW 在持锁期间把键和次数复制到结果容器。
      cb(pair->first, pair->second);
    }
  }

  // 桶日志裁剪完成后可清零整轮统计。
  /// remove all keys and counters and invalidate the sorted range
  void clear()
  {
    // 先撤销排名中的借用关系，再销毁所有键值节点。
    invalidate_sorted();
    counters.clear();
  }
};

#endif // BOUNDED_KEY_COUNTER_H
