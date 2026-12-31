// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "mgr/MgrMapCache.h"

#include <algorithm>
#include <optional>

#include "common/config_proxy.h"
#include "common/debug.h"
#include "global/global_context.h"
#include "include/scope_guard.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "api cache " << __func__ << " "

// 只读请求须命中这些名称才会尝试复用，通知也按名称定位失效项。
static const std::unordered_set<std::string> mgr_cache_keys = {
  "osd_map", "pg_dump", "pg_stats", "mon_status", "mgr_map",
  "osd_metadata", "mds_metadata", "config"
};

namespace {
// 在缓存锁外集中释放引用，Python 3.13 起若线程已有附着状态则沿用当前解释器。
void destroy_with_gil(std::vector<PyObjectRef> objects) {
  // 没有引用需要释放时跳过解释器操作。
  if (objects.empty()) {
    return;
  }
#if PY_VERSION_HEX >= 0x030d0000
  // This public API returns the calling thread's attached state. Preserve its
  // interpreter when it already holds the GIL, including a subinterpreter.
  if (PyThreadState_GetUnchecked()) {
    return;
  }
#endif
  // Older Python must always acquire the GIL: its private unchecked getter
  // can return another thread's state. This also handles unattached threads
  // on Python 3.13 and later.
  // 当前路径需要取得解释器锁，保存进入前的状态以便恢复。
  const auto state = PyGILState_Ensure();
  // 作用域退出时恢复线程状态，后声明的引用集合会先析构。
  const auto release = make_scope_guard([state] { PyGILState_Release(state); });
  // Declared after the guard: owners die before the GIL is released.
  // 将参数中的引用移入局部变量，避免它们晚于守卫释放。
  auto to_drop = std::move(objects);
}
}

// 取走节点中的值，即使它已经失效也允许取出。
template<class Value>
bool LFUCache<Value>::extract(std::string_view k, Value* out) noexcept {
  Value extracted{};
  {
    // 查找、转移和删节点在同一独占区间内完成，防止并发替换。
    std::unique_lock l(m);
    auto it = cache_data.find(k);
    // 没找到时保持调用方输出不变。
    if (it == cache_data.end()) {
      return false;
    }
    // 先接管原值再删除节点，保留该键原有代数。
    extracted = std::move(it->second.val);
    cache_data.erase(it);
  }
  // 解锁后才覆盖输出，输出原先持有的对象也可能在此析构。
  *out = std::move(extracted);
  return true;
}

// 主动删除既撤销旧节点，也使使用旧代数的在途写入失败。
template<class Value>
bool LFUCache<Value>::erase(std::string_view key) {
  // 节点句柄比锁活得久，退出时先解锁再析构节点。
  typename decltype(cache_data)::node_type retired;
  // 在同一把锁下推进代数并摘除节点，条件写入无法穿插。
  std::unique_lock l(m);
  auto generation = generations.find(key);
  // 只推进白名单内已有的代数记录。
  if (generation != generations.end()) {
    ++generation->second;
  }
  auto it = cache_data.find(key);
  // 节点不存在仍可能已经推进代数，返回值仅报告删除结果。
  if (it == cache_data.end()) {
    return false;
  }
  // 连同值一起摘下节点，避免在临界区内释放引用。
  retired = cache_data.extract(it);
  return true;
}

// 清空缓存并把仍需释放的对象整体交给调用方。
template<class Value>
std::vector<Value> LFUCache<Value>::clear() {
  std::vector<Value> values;
  // 让批量失效、移出和统计归零相对于查找及写入一次完成。
  std::unique_lock l(m);
  // 尚未填充的键也要换代，防止携带清空前快照的计算结果重新写回。
  for (auto& [key, generation] : generations) {
    ++generation;
  }
  // 按物理节点数预留空间，失效节点也持有引用。
  values.reserve(cache_data.size());
  // 逐项转移所有权，保留空节点直到遍历结束。
  for (auto& kv : cache_data) {
    values.push_back(std::move(kv.second.val));
  }
  // 删除移空的节点并重置实例统计，全局性能计数器不在此归零。
  cache_data.clear();
  hits.store(0);
  misses.store(0);
  return values;
}

// 把本次清空取得的值并入调用方的回收集合。
template<class Value>
void LFUCache<Value>::drain(std::vector<Value>& out) {
  // 先结束缓存临界区，再扩容外部集合。
  auto values = clear();
  out.reserve(out.size() + values.size());
  // 逐项移动，支持只有唯一所有权的值。
  for (auto& value : values) {
    out.push_back(std::move(value));
  }
}

// 按值读取时用异常区分预检关闭和查找失败。
template<class Value>
Value LFUCache<Value>::get(std::string_view k) requires std::copy_constructible<Value> {
  // 已关闭时直接抛出，跳过查找记账。
  if (!is_enabled()) {
    throw std::out_of_range("cache disabled");
  }
  // 在节点受锁保护时复制，随后只操作副本。
  auto value = lookup(k, [](const Value& value) { return value; });
  // 缺失、失效或等待锁时关闭都会得到空结果。
  if (!value) {
    throw std::out_of_range(std::string(k));
  }
  return std::move(*value);
}

// 用布尔值报告查找结果，调用方可要求本次读取不计数。
template<class Value>
bool LFUCache<Value>::try_get(std::string_view k, Value* out, bool count_hit) noexcept
  requires std::copyable<Value> {
  // 将计数选择传给查找，成功时才有可移交的副本。
  auto value = lookup(k, [](const Value& value) { return value; }, count_hit);
  // 查找失败时不触碰输出位置。
  if (!value) {
    return false;
  }
  // 缓存锁已释放，此时再替换调用方的旧值。
  *out = std::move(*value);
  return true;
}

// 先校验写入资格和代数，再决定原位替换还是淘汰其他键。
template<class Value>
typename LFUCache<Value>::InsertRes
LFUCache<Value>::insert(std::string_view key, Value value,
                        std::optional<uint64_t> generation) {
  // 零容量无法选择淘汰对象，关闭或不支持的键同样直接拒绝。
  if (capacity == 0 || !can_write_cache(key)) {
    return InsertRes{false};
  }
  // Keep retired owners outside the lock, including during exception unwinding.
  InsertRes res;
  // 从复查开关到发布节点始终独占，通知只能发生在这段操作之前或之后。
  std::unique_lock<std::shared_mutex> l(m);
  // Re-check enabled after acquiring lock: state may have flipped while waiting.
  // 等待期间若已关闭，丢弃本次写入而不占用槽位。
  if (!is_enabled()) {
    return InsertRes{false};
  }
  // 只有携带快照的写入才受代数约束，零也是有效快照。
  if (generation) {
    auto current = generations.find(key);
    // 计算期间发生失效或清空时拒绝旧结果，保留当前缓存内容。
    if (current == generations.end() || current->second != *generation) {
      return InsertRes{false};
    }
  }

  auto it = cache_data.find(key);
  // 同键覆盖无需淘汰其他节点，原节点的访问频次继续保留。
  if (it != cache_data.end()) {
    // 先把旧值交给结果对象，再接管新值并恢复可见性。
    res.replaced = std::move(it->second.val);
    it->second.val = std::move(value);
    it->second.valid = true;
    res.inserted = true;
    return res;
  }

  // Allocate buckets before transferring ownership into a new node.
  // 先为新键准备桶空间，避免移动值后才触发扩容。
  cache_data.reserve(cache_data.size() + 1);
  // 失效节点也占容量，满表时须先腾出一个位置。
  if (cache_data.size() >= capacity) {
    // 扫描全表选择一个候选，同频时不额外按访问时间排序。
    auto min_it = std::min_element(cache_data.begin(),
      cache_data.end(),
      [](const auto& a, const auto& b) {
        // 有效性不同则优先移走已失效节点。
        if (a.second.valid != b.second.valid) {
          return !a.second.valid;
        }
        // 有效性相同时选择累计命中较少的节点。
        return a.second.hits.load(std::memory_order_relaxed) <
               b.second.hits.load(std::memory_order_relaxed);
      });
    // 返回淘汰值供锁外释放，表内只删除移空的节点。
    res.evicted = std::move(min_it->second.val);
    cache_data.erase(min_it);
  }
  // Allocate std::string only here, when we actually need to store a new key.
  // 仅实际添加新节点时才复制键名。
  cache_data.try_emplace(std::string(key), std::move(value));
  // 新增键另计一次未命中，因此一次先查后填可能累计两次。
  mark_miss();
  res.inserted = true;
  return res;
}

// 用配置初值建立缓存，并监听运行期间的开关变化。
MgrMapCache::MgrMapCache(uint16_t size)
    : cache(mgr_cache_keys, size, g_conf().get_val<bool>("mgr_map_cache_enabled")) {
  dout(20) << ": creating cache with size " << size << dendl;
  // 将当前实例登记为配置观察者。
  g_conf().add_observer(this);
}

// 退出前停止接收配置变化，再清理仍由缓存持有的对象。
MgrMapCache::~MgrMapCache() {
  g_conf().remove_observer(this);
  // 清空时可能需要取得解释器锁。
  clear();
}

// 为调用者取得同一 Python 对象的独立强引用。
PyObjectRef MgrMapCache::get(std::string_view key) {
  // 关闭或键名不支持时直接绕过，不计入底层查找统计。
  if (!cache.is_enabled() || !cache.is_cacheable(key)) {
    return {};
  }
  // 克隆发生在缓存锁内，原引用在增加引用计数前不会被替换。
  auto value = cache.lookup(key, [](const PyObjectRef& value) { return value.clone(); });
  // 命中时移交克隆结果，否则用空引用指示调用方重新生成。
  return value ? std::move(*value) : PyObjectRef{};
}

// 直接写入由调用方移交的对象，不限制生成期间的代数变化。
void MgrMapCache::insert(std::string_view key, PyObjectRef value) {
  // 空引用不能用作后续命中结果。
  if (!value) {
    return;
  }
  // 临时结果在插入返回后析构，此时已退出底层缓存锁。
  const bool inserted = cache.insert(key, std::move(value)).inserted;
  // 被拒绝的写入不再记录成功信息。
  if (!inserted) {
    return;
  }

  dout(20) << ": inserted key: " << key << " hit/miss:"
           << cache.get_hits() << "/"
           << cache.get_misses() << dendl;
}

// 只接受与生成前快照仍处于同一代的结果。
bool MgrMapCache::insert_if_generation(std::string_view key, PyObjectRef value,
                                       uint64_t generation) {
  // 生成失败时保留已有节点。
  if (!value) {
    return false;
  }
  // 把代数比较交给持锁的插入路径，避免先检查再写入的竞态。
  return cache.insert(key, std::move(value), generation).inserted;
}

// 持有解释器锁的调用方可直接删除并释放单个对象。
void MgrMapCache::erase(std::string_view key) noexcept {
  // 未找到物理节点时跳过成功日志，底层仍会更新已登记的代数。
  if (!cache.erase(key)) {
    return;
  }

  dout(20) << ": erased key: " << key
           << " hit/miss:"
           << cache.get_hits() << "/"
           << cache.get_misses() << dendl;
}

// 将清表与获取解释器锁分开，避免持有缓存锁等待解释器。
void MgrMapCache::clear() {
  // 先移走所有条目，即使空表也会推进代数。
  auto to_drop = cache.clear();
  // 空表无需进入 Python 运行时。
  if (to_drop.empty()) {
    return;
  }
  // 将最后一批缓存引用交给持有解释器锁的作用域。
  destroy_with_gil(std::move(to_drop));
  dout(20) << ": Cache cleared" << dendl;
}

// 调用方已持有解释器锁时，直接在该解释器下释放移出的对象。
void MgrMapCache::clear_with_gil() {
  // The caller supplies the destruction context, including a subinterpreter.
  // clear() returns owners after unlocking; their destruction keeps that GIL.
  // 局部集合在函数结束时析构，此时底层已解锁。
  auto to_drop = cache.clear();
}

// 切换开关后只对关闭时移出的引用安排释放。
void MgrMapCache::set_enabled(bool enabled) {
  destroy_with_gil(cache.set_enabled(enabled));
}

// 配置通知携带变更键集合，新值从对应配置快照读取。
void MgrMapCache::handle_conf_change(
    const ConfigProxy& conf, const std::set<std::string>& changed) {
  // 无关配置变化不能清空已有结果。
  if (changed.count("mgr_map_cache_enabled")) {
    // 通过统一的开关路径处理禁用时的引用回收。
    this->set_enabled(conf.get_val<bool>("mgr_map_cache_enabled"));
  }
}

// Explicit instantiation for unit tests
template class LFUCache<int>;
template class LFUCache<std::unique_ptr<int>>;
