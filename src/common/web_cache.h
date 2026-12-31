// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 Clyso GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <fmt/format.h>
#include <fmt/ostream.h>

#include <atomic>
#include <boost/intrusive/list.hpp>
#include <chrono>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <shared_mutex>
#include <unordered_map>
#include <utility>

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "common/ceph_time.h"
#include "common/ceph_time_fmt.h"
#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "common/perf_counters_collection.h"

// Web Cache
// A cache for data living on other systems like Key Management Systems
// Goals/Features
// (1) Thread safe, bias towards handling highly concurrent lookups
// (2) Expire entries by ttl
// (3) Cache replacement tuned to "web" workloads
//
// Algorithm
// The implementation is based on SIEVE [0] with additional TTL
// expiration support
//
// Data Structures
// - key lookup table: key -> Node{value ptr, metadata) (owns nodes)
// - SIEVE FIFO + hand intrusive list on lookup's nodes + pointer
//
// Cache Stampedes
//
// Occurs when numerous threads simultaneously request the same data
// that is not yet in the cache. This can lead to many redundant,
// costly requests, that may overwhelm external systems. Although
// WebCache does not have built-in stampede mitigation, the lookup_or
// function is designed to be used with additional logic, such as
// ceph::async::call_once / std::call_once.
//
// [0] Zhang, Yazhuo, et al. "{SIEVE} is Simpler than {LRU}: an Efficient
// {Turn-Key} Eviction Algorithm for Web Caches." 21st USENIX
// Symposium on Networked Systems Design and Implementation (NSDI 24).
// 2024.

class WebCacheTest;

namespace webcache {

enum class Metric {
  metrics_start = 84000,
  hit,
  miss,
  expired,
  size,
  capacity,
  clear,
  metrics_stop
};

// RGW 用字符串键共享一次取密钥的结果状态，实际取值和定期清扫由 KMSCache 驱动。
template <typename Key, typename Value>
class WebCache {
 public:
  // TODO(irq0) let the user choose the value pointer type
  // 调用方取得共享引用后，即使对应节点被淘汰，仍可继续使用这份值。
  using ValuePtr = std::shared_ptr<Value>;

 protected:
  // 节点直接嵌入队列链接，哈希表持有节点，队列只负责排列淘汰顺序。
  struct Node : public boost::intrusive::list_base_hook<> {
    // 多个读者可在共享锁下同时标记访问，淘汰扫描在独占锁下清除此位。
    std::atomic_bool visited;
    // 记录实时时钟上的绝对期限，只有清扫才用它判断是否过期。
    ceph::real_time expires_at;
    // 插入成功后借用哈希表内的键地址，供从队列反查并删除表项。
    Key const* key;
    // 节点持有一份共享引用，摘链本身不会释放它。
    ValuePtr value;

    // 新项从构造时刻起算存活期，首次插入不算再次访问。
    explicit Node(ValuePtr value, ceph::timespan ttl)
        : visited(false),
          expires_at(ceph::real_clock::now() + ttl),
          key(nullptr),
          value(std::move(value)) {};
    // for testing
    Node(ValuePtr value, ceph::real_time expires_at)
        : visited(false),
          expires_at(expires_at),
          key(nullptr),
          value(std::move(value)) {};

    // 插入路径直接在表内构造节点，不依赖搬移已挂链的节点。
    Node(Node&&) = default;
    Node& operator=(Node&&) = default;
    // 禁止复制带队列链接和键地址的节点，读者只复制值指针。
    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;
    // 销毁前须先摘链，成员析构会放弃节点持有的值引用。
    ~Node() = default;

    friend std::ostream& operator<<(
        std::ostream& os, const WebCache<Key, Value>::Node& node) {
      fmt::print(
          os, "$n[{}->{} v:{} expires:{}]", fmt::ptr(node.key),
          fmt::ptr(node.value.get()), node.visited.load(), node.expires_at);
      return os;
    }
  };
  // 活跃队列和清扫暂存队列复用同一个挂钩，节点不能同时挂入两者。
  using SieveQueue = boost::intrusive::list<Node>;

 private:
  // 借用系统上下文，启用计数器时其生命周期须覆盖缓存析构。
  CephContext* _cct;
  // 实例名也供 RGW 标识负责清扫该缓存的线程。
  std::string _name;
  PerfCounters* _perf;
  // 按节点数限制容量，插入时在新节点挂链前检查旧队列。
  size_t _capacity;
  // 新节点的默认存活时长以纳秒表示，RGW 从配置秒数转换而来。
  ceph::timespan _ttl;
  // 哈希表重排桶不会改变现有键和节点的地址，删除对应表项才会使借用地址失效。
  std::unordered_map<Key, Node> _lookup;
  // 新节点从头部加入，命中只置访问位，不调整队列顺序。
  SieveQueue _sieve_queue;
  // 记录下次反向扫描的起点，空指针表示尚未选定起点。
  Node* _sieve_hand;
  // 共享锁允许并发查表，改期限、改链、删表项及更新扫描位置均需独占。
  mutable ceph::shared_mutex _cache_mutex =
      ceph::make_shared_mutex("WebCache::_cache_mutex");

 protected:
  // sieve_evict removes the next node using the SIEVE algorithm from
  // _sieve_queue and returns a pointer to the evicted node
  // 调用者须独占缓存，返回的节点仍由哈希表持有，待调用者删表。
  Node* sieve_evict();

  // sieve_expire_erase_unmutexed removes all expired nodes from the
  // sieve_queue in place. It writes the expired nodes to out_expired.
  // Returns the updated sieve hand.
  // 按同一截止时刻分离过期节点，调用者还要逐个撤销其哈希映射。
  static Node* sieve_expire_erase_unmutexed(
      SieveQueue& sieve_queue, Node* sieve_hand,
      ceph::real_time eviction_cutoff, SieveQueue& out_expired);

  // 正向遍历的后继和反向淘汰的扫描位置分别返回，两者可能不同。
  using SieveRemoveRet = std::pair<typename SieveQueue::iterator, Node*>;
  // sieve_remove_unmutexed removes a node from sieve_queue and
  // returns an iterator to next (or end()) and an updated sieve hand
  // 仅摘链并修正扫描位置，节点的销毁交给持锁调用者。
  static SieveRemoveRet sieve_remove_unmutexed(
      SieveQueue& sieve_queue, Node* sieve_hand, const Node& node);

  static PerfCounters* initialize_perf_counters(
      CephContext* cct, const std::string& name);

  // 至少持有共享锁才能查表，空的可选结果表示键不存在。
  std::optional<ValuePtr> lookup_unmutexed(const Key& key);
  // 持独占锁复查并插入，返回表内实际保留的节点引用。
  Node& insert_or_existing_unmutexed(const Key& key, ValuePtr value);

  void perf_tinc(Metric metric, ceph::timespan elapsed) {
    if (_perf != nullptr) {
      _perf->tinc(static_cast<int>(metric), elapsed);
    }
  }
  void perf_inc(Metric metric, uint64_t inc = 1) {
    if (_perf != nullptr) {
      _perf->inc(static_cast<int>(metric), inc);
    }
  }
  void perf_set(Metric metric, uint64_t set = 1) {
    if (_perf != nullptr) {
      _perf->set(static_cast<int>(metric), set);
    }
  }

 public:
  // For testing, custom use
  // 自定义实例只需容量和默认存活时长，不注册系统计数器。
  explicit WebCache(size_t capacity, ceph::timespan ttl);

  // For system use, activates perf counters
  // 默认存活时长为零，新项的到期时刻就是构造时刻，仍须等清扫才会按期限删除。
  WebCache(
      CephContext* cct, const std::string& name, size_t capacity,
      ceph::timespan ttl = ceph::timespan::zero());

  // If enabled, remove perf counters (Requires perf counter subsystem
  // running)
  // 外部须先停止访问缓存的任务，RGW 在销毁缓存前停止清扫器。
  ~WebCache();

  // lookup returns the stored value for a given key or not
  // 查找只判断键是否在表内，到期但尚未清扫的项仍可命中。
  std::optional<ValuePtr> lookup(const Key& key);

  // add caches a key/value pair. If key already exists it does
  // nothing. Return the stored timestamp of the k/v mapping
  // 返回实际保留项的绝对到期时间，同键命中既不换值也不续期。
  ceph::real_time add(const Key& key, ValuePtr val);

  // lookup_or returns a value for key. If none is cached yet, insert
  // new_val and return that. A common use is with
  // ceph::async::call_once to add cache stampede mitigation
  // 返回同键竞争中留在表内的共享值，调用者在锁外协调实际加载。
  ValuePtr lookup_or(const Key& key, ValuePtr new_val);

  // update_ttl_if updates an entry's TTL if its value matches val.
  // Return true if we updated an entry. False otherwise.
  // 仅当当前值仍指向指定对象时才从现在重新计时。
  bool update_ttl_if(
      const Key& key, const ValuePtr& val_ptr, ceph::timespan new_ttl);

  // remove_if removes an entry if it finds an entry where its values
  // matches expected_val. return true if we removed an entry, false
  // otherwise
  // 以值指针匹配限制删除范围，避免旧请求误删同键的新对象。
  bool remove_if(const Key& key, const ValuePtr& expected_val);

  // 返回仍在表内的节点数，包含等待清扫的过期项。
  size_t size() const;
  // 移除全部映射并返回清空前的条目数。
  size_t clear();

  // expire_erase erases all expired cache entries
  // 清扫一次并返回移除数，缓存自身不启动计时任务。
  size_t expire_erase();

  // 返回实例内部名称的引用，使用期受缓存生命周期限制。
  const std::string& name() { return _name; }

  PerfCounters* perf() { return _perf; }

  friend std::ostream& operator<<(
      std::ostream& os, const WebCache<Key, Value>& cache) {
    std::shared_lock lock(cache._cache_mutex);
    const auto now = ceph::real_clock::now();
    os << "$" << cache._name << "[";

    for (const auto& node : cache._sieve_queue) {
      const auto ttl = node.expires_at - now;
      fmt::print(
          os, "\"{}\"({}){}{}", *(node.key),
          std::chrono::duration_cast<std::chrono::seconds>(ttl),
          (&node == cache._sieve_hand) ? "👉" : "", node.visited ? "▮" : "▯");
      if (&node != &cache._sieve_queue.back()) {
        os << ", ";
      }
    }
    os << "]";
    return os;
  }

  friend std::ostream& operator<<(std::ostream& os, const SieveQueue& nodes) {
    for (const auto& node : nodes) {
      os << node;
      if (&node != &nodes.back()) {
        os << ", ";
      }
    }
    return os;
  }

  friend class WebCacheTest;
  friend class WebCacheConcurrencyTest;
  friend class WebCacheRandomizedTest;
  friend class WebCacheTest_SieveExample_Test;
  friend class WebCacheTest_ExpireEraseOne_Test;
  friend class WebCacheTest_ExpireEraseAll_Test;
  friend class WebCacheTest_ExpireEraseEmpty_Test;
  friend class WebCacheTest_ExpireEraseUpdatedTTLs_Test;
  friend class WebCacheTest_SieveRemoveHand_Test;
};

// 独占锁下为待挂链的新项腾出一个位置，先摘链再由外层删表。
template <typename Key, typename Value>
WebCache<Key, Value>::Node* WebCache<Key, Value>::sieve_evict() {
  // 新项尚未挂链，旧队列为空时没有可淘汰的节点。
  if (_sieve_queue.empty()) {
    return nullptr;
  }
  // 首次淘汰从最早插入的队尾开始，此后沿用保存的扫描位置。
  if (_sieve_hand == nullptr) {
    _sieve_hand = &_sieve_queue.back();
  }
  // 空结果表示本轮尚未选中节点，记录原长度以核对摘链数。
  Node* result = nullptr;
  const size_t queue_size_before = _sieve_queue.size();

  // 反向迭代器指向其基准位置的前一项，因此用扫描起点的后继构造。
  auto hand = _sieve_queue.iterator_to(*_sieve_hand);
  const auto rev_it = typename SieveQueue::reverse_iterator(std::next(hand));
  // 从当前起点向队首扫描，本轮到队首为止，不绕回扫描另一段。
  for (auto it = rev_it; it != _sieve_queue.rend(); ++it) {
    Node& node = (*it);
    // 已访问项本轮先跳过，清位后必须再次命中才能重新获得保护。
    if (node.visited) {
      node.visited = false;
      // 正向迭代器向前退一位，跟随反向遍历的位置。
      --hand;
    } else {
      // 将反向位置换算为正向位置摘链，再由删除返回的后继回退到前一项。
      hand = std::prev(_sieve_queue.erase(std::next(it).base()));
      // 节点仍在表内，保存地址后结束扫描。
      result = &node;
      break;
    }
  }
  // every node was visited. we need still need to evict the tail
  // 扫过的这一段全部有访问标记时直接取队尾，即使起点并不在队尾。
  if (result == nullptr) {
    result = &_sieve_queue.back();
    _sieve_queue.pop_back();
  }

  // 非空队列的两条淘汰路径都应恰好摘掉一个节点。
  ceph_assertf(
      queue_size_before == 0 || (queue_size_before - _sieve_queue.size()) == 1,
      "%d -> %d capacity:%d", queue_size_before, _sieve_queue.size(),
      _capacity);
  // 当前位置等于队首时改取队尾，此处未单独处理摘掉唯一节点后队列为空的情况。
  _sieve_hand = (hand == _sieve_queue.begin()) ? &_sieve_queue.back() : &*hand;
  return result;
}

// 自定义构造从空表和空队列起步，首次淘汰再定位扫描起点。
template <typename Key, typename Value>
WebCache<Key, Value>::WebCache(size_t capacity, ceph::timespan ttl)
    : _cct(nullptr),
      _perf(nullptr),
      _capacity(capacity),
      _ttl(ttl),
      _lookup(),
      _sieve_queue(),
      _sieve_hand(nullptr) {}

// 系统实例在构造期间即用传入的上下文注册计数器，调用方必须提供有效上下文。
template <typename Key, typename Value>
WebCache<Key, Value>::WebCache(
    CephContext* cct, const std::string& name, size_t capacity,
    ceph::timespan ttl)
    : _cct(cct),
      _name(name),
      _perf(initialize_perf_counters(cct, name)),
      _capacity(capacity),
      _ttl(ttl),
      _lookup(),
      _sieve_queue(),
      _sieve_hand(nullptr) {
  ceph_assert(cct != nullptr);
  perf_set(Metric::capacity, capacity);
}

// 析构体结束后按成员声明的逆序先拆队列链接，再由哈希表销毁节点。
template <typename Key, typename Value>
WebCache<Key, Value>::~WebCache() {
  // 仅系统实例需要先从上下文注销再释放计数器。
  if (_cct != nullptr && _perf != nullptr) {
    _cct->get_perfcounters_collection()->remove(_perf);
    delete _perf;
  }
}

template <typename Key, typename Value>
PerfCounters* WebCache<Key, Value>::initialize_perf_counters(
    CephContext* cct, const std::string& name) {
  PerfCountersBuilder pcb(
      cct, name, static_cast<int>(Metric::metrics_start),
      static_cast<int>(Metric::metrics_stop));
  pcb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  pcb.add_u64_counter(static_cast<int>(Metric::hit), "hit", "Cache hits");
  pcb.add_u64_counter(static_cast<int>(Metric::miss), "miss", "Cache misses");
  pcb.add_u64_counter(
      static_cast<int>(Metric::expired), "expired", "Expired cache entries");
  pcb.add_u64(
      static_cast<int>(Metric::size), "size", "Total number of cache entries");
  pcb.add_u64(
      static_cast<int>(Metric::capacity), "capacity", "Maximum cache capacity");
  pcb.add_u64_counter(
      static_cast<int>(Metric::clear), "clear", "Total number of cache clears");

  auto* perf = pcb.create_perf_counters();
  cct->get_perfcounters_collection()->add(perf);
  return perf;
}

// 在同一读锁下核对表和队列，避免看到插入到一半的节点。
template <typename Key, typename Value>
size_t WebCache<Key, Value>::size() const {
  std::shared_lock lock(_cache_mutex);
  ceph_assert(_lookup.size() == _sieve_queue.size());
  return _lookup.size();
}

// 一次独占操作清空缓存，已交给请求的共享值仍由请求持有。
template <typename Key, typename Value>
size_t WebCache<Key, Value>::clear() {
  std::lock_guard lock(_cache_mutex);
  perf_inc(Metric::clear);
  // 摘链前保存移除数，侵入式队列必须在节点销毁前解除链接。
  const size_t size_before = _sieve_queue.size();
  _sieve_queue.clear();
  // 扫描位置也借用表内地址，清表前一并撤销。
  _sieve_hand = nullptr;
  _lookup.clear();
  perf_set(Metric::size, 0);
  perf_set(Metric::hit, 0);
  perf_set(Metric::miss, 0);
  perf_set(Metric::expired, 0);
  return size_before;
}

// 尝试添加一个值，向调用方报告最终表项的到期时刻。
template <typename Key, typename Value>
ceph::real_time WebCache<Key, Value>::add(const Key& key, ValuePtr value) {
  // cache hit - fast under read lock
  {
    // 共享锁挡住并发删改，找到同键就沿用原期限，无需比较当前时间。
    std::shared_lock lock(_cache_mutex);
    if (auto search = _lookup.find(key); search != _lookup.end()) {
      perf_inc(Metric::hit);
      // 重复添加也算一次访问，影响下一轮淘汰。
      search->second.visited = true;
      return search->second.expires_at;
    }
  }
  // miss, take unique lock
  {
    // 放开读锁后其他线程可能先插入，独占锁下以实际保留的节点为准。
    std::lock_guard lock(_cache_mutex);
    return insert_or_existing_unmutexed(key, value).expires_at;
  }
}

// RGW 在这里取得共享状态，返回后才用 call_once 协调同一状态上的取值请求。
template <typename Key, typename Value>
WebCache<Key, Value>::ValuePtr WebCache<Key, Value>::lookup_or(
    const Key& key, ValuePtr new_val) {
  {
    // 先允许多个请求并发查表，复制共享引用后即可释放读锁。
    std::shared_lock cache_lock(_cache_mutex);
    auto maybe_value = lookup_unmutexed(key);
    // 判断的是键是否存在，即使表内存的是空指针也不会用候选值替换。
    if (maybe_value.has_value()) {
      perf_inc(Metric::hit);
      return maybe_value.value();
    }
  }

  // miss, take unique lock
  {
    // 换锁期间若已有线程放入同键状态，返回它而舍弃本次候选值。
    std::lock_guard lock(_cache_mutex);
    return insert_or_existing_unmutexed(key, new_val).value;
  }
}

// RGW 取值失败后可按错误类型调整缓存时长，迟到的结果只影响原对象。
template <typename Key, typename Value>
bool WebCache<Key, Value>::update_ttl_if(
    const Key& key, const ValuePtr& val, ceph::timespan new_ttl) {
  // 独占锁把指针比较和改期连在一起，清扫不能在两步之间删掉该项。
  std::lock_guard lock(_cache_mutex);
  if (auto search = _lookup.find(key);
      (search != _lookup.end() && search->second.value == val)) {
    // 从本次更新时刻重算，已经到期但尚未摘除的节点也能更新。
    search->second.expires_at = ceph::real_clock::now() + new_ttl;
    return true;
  }
  // 键已消失或指向另一对象时不重新插入。
  return false;
}

// RGW 访问密钥环失败时按对象身份撤销缓存，其他请求的共享引用仍有效。
template <typename Key, typename Value>
bool WebCache<Key, Value>::remove_if(
    const Key& key, const ValuePtr& expected_val) {
  // 在同一独占锁内核对键和值地址，防止误删并发回填的新状态。
  std::lock_guard lock(_cache_mutex);
  if (auto search = _lookup.find(key);
      (search != _lookup.end() && search->second.value == expected_val)) {
    // 单项删除无需继续遍历，只取摘链后可用的扫描位置。
    auto [_, hand_moved] =
        sieve_remove_unmutexed(_sieve_queue, _sieve_hand, search->second);
    // 先摘链才能销毁表内节点，解锁前将扫描位置改为幸存节点或空指针。
    _lookup.erase(search);
    _sieve_hand = hand_moved;
    perf_set(Metric::size, _lookup.size());
    return true;
  }
  // 未匹配时保持队列和扫描位置不变。
  return false;
}

// 调用者持有读锁或写锁，查找只标记访问，不执行过期清扫。
template <typename Key, typename Value>
std::optional<typename WebCache<Key, Value>::ValuePtr>
WebCache<Key, Value>::lookup_unmutexed(const Key& key) {
  if (auto search = _lookup.find(key); search != _lookup.end()) {  // cache hit
    // 原子标记允许并发命中，无需为移动队列节点升级成写锁。
    search->second.visited = true;
    return search->second.value;
  } else {
    // 用空可选值区分缺键和命中一个空共享指针。
    return std::nullopt;
  }
}

// 独占锁下由哈希表裁定是否插入，只有真正新增的键才占用队列位置。
template <typename Key, typename Value>
WebCache<Key, Value>::Node& WebCache<Key, Value>::insert_or_existing_unmutexed(
    const Key& key, ValuePtr value) {
  // 分别传入键和节点的构造参数，让带原子访问位的节点直接在表内构造。
  const auto& [it, took_place] = _lookup.emplace(
      std::piecewise_construct, std::forward_as_tuple(key),
      std::forward_as_tuple(std::move(value), _ttl));

  // 只有本次插入成功才记为未命中，换锁期间的同键竞争走下方命中分支。
  if (took_place) {  // cache miss
    perf_inc(Metric::miss);

    // 此刻新项只在表内，队列应恰好少一个节点。
    ceph_assert(_lookup.size() == _sieve_queue.size() + 1);
    // cache full? -> evict
    // 只在旧节点中选淘汰对象，容量为零且队列为空时仍会挂入首项。
    if (_sieve_queue.size() >= _capacity) {
      const auto node = sieve_evict();
      // 旧队列非空才有被摘下的节点，删表后不得再访问该节点及其键。
      if (node != nullptr) {
        _lookup.erase(*(node->key));
      }
    }
    // 反向索引必须指向表内保存的键，不能借用调用方的临时参数。
    auto& [stored_key, node] = *it;
    node.key = &stored_key;
    // 新项挂在队首后表和队列重新等长，初始访问位仍为假。
    _sieve_queue.push_front(node);
    perf_set(Metric::size, _lookup.size());
    return node;
  } else {  // cache hit
    // 已有项保留原值和期限，竞争失败的请求也为它记一次访问。
    perf_inc(Metric::hit);
    it->second.visited = true;
    return it->second;
  }
}

// 从指定队列摘掉一个仍在表内的节点，同时维护正向遍历和反向淘汰的位置。
template <typename Key, typename Value>
WebCache<Key, Value>::SieveRemoveRet
WebCache<Key, Value>::sieve_remove_unmutexed(
    SieveQueue& sieve_queue, Node* sieve_hand, const Node& node) {
  // 摘链前确认待删节点是否正是下一次扫描的起点。
  const bool was_hand = &node == sieve_hand;
  // 通过节点自身的挂钩定位，删除返回的后继可供清扫继续遍历。
  const auto node_it = sieve_queue.iterator_to(node);
  auto it = sieve_queue.erase(node_it);
  // 删掉最后一项时既无后继也无可借用的扫描位置。
  if (sieve_queue.empty()) {
    return {sieve_queue.end(), nullptr};
  }
  // 扫描起点被删时移向原前驱，若删的是队首则绕到队尾。
  if (was_hand) {
    return {
        it,
        (it == sieve_queue.begin()) ? &sieve_queue.back() : &(*std::prev(it))};
  }
  // 删除其他节点不改变原扫描起点。
  return {it, sieve_hand};
}

// 只查询并返回共享引用，缺键时不创建占位节点。
template <typename Key, typename Value>
std::optional<typename WebCache<Key, Value>::ValuePtr>
WebCache<Key, Value>::lookup(const Key& key) {
  // 读锁保证复制引用时节点仍在，返回后由共享引用延长值的生命周期。
  std::shared_lock lock(_cache_mutex);
  auto result = lookup_unmutexed(key);
  if (result.has_value()) {
    perf_inc(Metric::hit);
  } else {
    perf_inc(Metric::miss);
  }
  return result;
}

// 持锁遍历活跃队列，把符合截止条件的节点转挂到待删除队列。
template <typename Key, typename Value>
typename WebCache<Key, Value>::Node* WebCache<Key, Value>::sieve_expire_erase_unmutexed(
    SieveQueue& sieve_queue, Node* sieve_hand, ceph::real_time eviction_cutoff,
    SieveQueue& out_expired) {
  // The sieve queue is ordered by ascending insertion time which
  // would allow for efficient epiration by finding the first not
  // expired element. BUT, since we allow updating TTLs this property
  // no longer holds and we have do a full sieve queue sweep.
  // 各项可以单独改期，遇到未到期项仍须继续检查余下节点。
  for (auto it = sieve_queue.begin(); it != sieve_queue.end();) {
    Node& node = (*it);
    // 恰好到达截止时刻也算过期，访问位不提供延期。
    const bool expired = node.expires_at <= eviction_cutoff;
    if (expired) {
      // 摘链同时取得正向后继和修正后的扫描位置，避免沿失效链接前进。
      auto [next_it, next_hand] =
          sieve_remove_unmutexed(sieve_queue, sieve_hand, node);
      // 确认挂钩已经脱离活跃队列，才可复用于暂存队列。
      ceph_assert(!node.is_linked());
      out_expired.push_back(node);
      // 后继也可能过期，下一轮直接检查它，不再额外递增。
      it = next_it;
      sieve_hand = next_hand;
    } else {
      // 保留当前节点及访问标记，只推进遍历位置。
      ++it;
    }
  }
  // 扫描位置可能随多次摘链连续移动，向调用者交回最终位置。
  return sieve_hand;
}

// RGW 的清扫线程或协程调用此入口，同步完成摘链和删表后返回移除数。
template <typename Key, typename Value>
size_t WebCache<Key, Value>::expire_erase() {
  // 整轮独占缓存，防止并发查找拿到已摘链但尚未从表中删除的节点。
  std::lock_guard lock(_cache_mutex);
  // 只取一次实时时钟，扫描期间才到期的项留给后续清扫。
  const auto expiration_cutoff = ceph::real_clock::now();
  // 记录原表大小，用于核对暂存节点是否逐一从表中删除。
  const auto lookup_size_before = _lookup.size();
  SieveQueue expired;
  // 先让扫描位置避开待销毁的节点，再清理暂存队列。
  _sieve_hand = sieve_expire_erase_unmutexed(
      _sieve_queue, _sieve_hand, expiration_cutoff, expired);
  // 清空后无法再从暂存队列取得本轮移除数。
  const auto expired_size = expired.size();
  // 每个节点先脱离暂存队列，再由回调按键删表，外部共享引用不受影响。
  expired.clear_and_dispose(
      [&](const Node* node) { _lookup.erase(*node->key); });
  // 表项减少数必须等于摘出的节点数。
  ceph_assert((lookup_size_before - expired_size) == _lookup.size());
  perf_inc(Metric::expired, expired_size);
  perf_set(Metric::size, _lookup.size());
  return expired_size;
}

}  // namespace webcache

#if FMT_VERSION >= 90000
template <typename Key, typename Value>
struct fmt::formatter<webcache::WebCache<Key, Value>> : fmt::ostream_formatter {
};
#endif
