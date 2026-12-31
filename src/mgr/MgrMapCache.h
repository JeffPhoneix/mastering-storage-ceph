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
#pragma once

#include <algorithm>
#include <atomic>
#include <concepts>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "PyObjectRef.h"
#include "common/config_obs.h"
#include "common/perf_counters.h"
#include "mgr/mgr_perf_counters.h"

// Transparent hash so unordered containers accept std::string_view lookups
// without constructing a std::string.
// 让白名单、条目表和代数表以相同方式散列字符串视图。
struct StringViewHash {
  // 声明透明查找能力，与透明相等比较配合使用。
  using is_transparent = void;
  // 存储的字符串和临时视图按相同内容计算散列值。
  size_t operator()(std::string_view sv) const noexcept {
    return std::hash<std::string_view>{}(sv);
  }
};

// 按键保留访问频次，条件写入时用独立代数阻止失效前开始的计算回填。
template<class Value>
class LFUCache {
  // 一个键最多占一个节点，失效后仍可暂存原值。
  struct Entry {
    // 节点持有值的所有权，移出后由接收方决定析构时机。
    Value val;
    // 只累计参与统计的命中，覆盖同键时沿用原频次。
    mutable std::atomic<size_t> hits{0};
    // 通知只撤销可见性，实际移除可留到下次查找。
    bool valid = true;

    // 新节点接管传入值，初次写入不算访问命中。
    Entry(Value v) : val(std::move(v)), hits(0) {}
  };
  // 实例统计与单键淘汰频次分开，清空时重置这两个总数。
  std::atomic<uint64_t> hits{0}, misses{0};
  // 构造后不再改变，预检键名无需取得条目锁。
  const std::unordered_set<std::string, StringViewHash, std::equal_to<>> allowed_keys;
  // 表内同时包含可读节点和等待回收的失效节点。
  std::unordered_map<std::string, Entry, StringViewHash, std::equal_to<>> cache_data;
  // 即使尚无缓存值也保留代数，覆盖首次计算期间到达的通知。
  std::unordered_map<std::string, uint64_t, StringViewHash, std::equal_to<>> generations;
  // 容量按物理节点数计，零容量拒绝所有写入。
  const size_t capacity;
  // 开关可在锁外预检，真正写入前还要在锁内复查。
  std::atomic<bool> enabled{true};
  // 共享读保护表的遍历，独占写使代数检查、替换与失效互斥。
  mutable std::shared_mutex m;

  // 未命中查找和新增键都会走这里，计数不能直接当作失败请求数。
  void mark_miss() {
    misses++;
    // 全局性能计数器可用时才同步累加。
    if (perfcounter) {
      perfcounter->inc(l_mgr_cache_miss);
    }
  }

  // 命中总数独立于各节点的淘汰频次。
  void mark_hit() {
    hits++;
    // 没有全局计数器时仍保留本实例的统计。
    if (perfcounter) {
      perfcounter->inc(l_mgr_cache_hit);
    }
  }

public:
  // 固定可缓存键和容量，初始开关由调用方传入。
  explicit LFUCache(std::unordered_set<std::string> keys,
                    size_t cap = UINT16_MAX,
                    bool ena = true)
      : allowed_keys(keys.begin(), keys.end()), capacity{cap}, enabled{ena} {
    // 为每个允许的键预置零代，失效时无需临时创建记录。
    for (const auto& key : allowed_keys) {
      generations.emplace(key, 0);
    }
  }

  // 在构造值之前读取代数快照，构造期间无需持有缓存锁。
  uint64_t generation(std::string_view key) const {
    // 与失效和清空互斥，返回后仍可能出现新通知。
    std::shared_lock l(m);
    auto it = generations.find(key);
    // 未知键也返回零，能否缓存还要查白名单。
    return it == generations.end() ? 0 : it->second;
  }

  // Return retired owners so the caller controls their destruction context.
  // 返回关闭时移出的值，由调用方安排释放。
  std::vector<Value> set_enabled(bool e) {
    // 先公布开关状态，让后续查找和写入可立即跳过。
    enabled.store(e);
    // 关闭时清空并推进代数，重新开启不会恢复旧值。
    if (!e) {
      return clear();
    }
    return {};
  }

  // 这里只读取开关，不保证某个键存在。
  bool is_enabled() const noexcept {
    return enabled.load();
  }

  // 共享锁内只统计有效节点，结果可能小于实际占用的槽位数。
  size_t size() const {
    std::shared_lock l(m);
    return std::count_if(cache_data.begin(), cache_data.end(),
                         [](const auto& entry) { return entry.second.valid; });
  }

  // 键名资格与运行时是否开启无关。
  bool is_cacheable(std::string_view key) const noexcept {
    return allowed_keys.find(key) != allowed_keys.end();
  }

  // 写入预检同时要求开关开启且键名受支持。
  bool can_write_cache(std::string_view key) const noexcept {
    return is_enabled() && is_cacheable(key);
  }

  // 将写入结论和需在锁外释放的旧值一起交回。
  struct InsertRes {
    // 只有缓存接管了新值才置位。
    bool inserted{false};        // false means the cache rejected the write
    // 同键覆盖时带走原值，包括已失效的值。
    std::optional<Value> replaced; // set if an existing key was overwritten
    // 新键挤占槽位时带走被淘汰的值。
    std::optional<Value> evicted;  // set if an entry was evicted to make room
  };

  // Cloning a live value and extracting a stale owner are both protected by
  // the lock. Retired owners are destroyed after that lock has been released.
  // 调用方提供复制方式，可选择跳过本次访问的所有统计。
  template <typename Clone>
  std::optional<Value> lookup(std::string_view key, Clone&& clone, bool count_hit = true) {
    // 先声明旧值再声明锁，逆序析构时先解锁。
    [[maybe_unused]] Value retired{};
    // 查找可能顺便移除失效节点，不能只持共享锁。
    std::unique_lock l(m);
    auto it = cache_data.find(key);
    // 关闭或无节点时均不调用复制函数。
    if (!is_enabled() || it == cache_data.end()) {
      // 探测式读取可关闭计数，避免影响统计。
      if (count_hit) {
        mark_miss();
      }
      return std::nullopt;
    }
    // 失效节点仅用于回收，不能再向调用方提供副本。
    if (!it->second.valid) {
      // 先移走所有权，删除空节点时不会在锁内释放原对象。
      retired = std::move(it->second.val);
      cache_data.erase(it);
      // 这次访问按未命中处理，即使物理节点曾经存在。
      if (count_hit) {
        mark_miss();
      }
      return std::nullopt;
    }
    // 仅计数读取会改变淘汰顺序，频次本身不承担同步职责。
    if (count_hit) {
      it->second.hits.fetch_add(1, std::memory_order_relaxed);
      mark_hit();
    }
    // 在替换者能移走原值之前完成复制，调用方取得独立所有权。
    return std::forward<Clone>(clone)(std::as_const(it->second.val));
  }

  // 仅可复制的值支持输出参数形式，失败时不改写输出。
  bool try_get(std::string_view k, Value* out, bool count_hit = true) noexcept
    requires std::copyable<Value>;
  // 可携带计算前的代数，省略时不检查期间的通知。
  InsertRes insert(std::string_view key, Value value,
                   std::optional<uint64_t> generation = std::nullopt);
  // 删除节点并推进已登记键的代数，返回值只反映是否删到节点。
  bool erase(std::string_view key);
  // 取走物理节点的值，不检查有效位也不推进代数。
  bool extract(std::string_view k, Value* out) noexcept;
  // 把清空得到的值追加到调用方已有的集合。
  void drain(std::vector<Value>& out);
  // 推进全部代数并返回所有值，释放地点由调用方决定。
  std::vector<Value> clear();

  // Invalidation never destroys a value and is safe without its runtime lock.
  // A key retains at most one stale owner until lookup, replacement or clear.
  // 通知路径只更新代数和有效位，无需获取解释器锁。
  bool invalidate(std::string_view key) noexcept {
    // 与条件插入共用独占锁，避免校验通过后被通知插入其间。
    std::unique_lock l(m);
    auto generation = generations.find(key);
    // 即便当前没有值或已失效，每次通知也要拦住此前的计算。
    if (generation != generations.end()) {
      ++generation->second;
    }
    auto it = cache_data.find(key);
    // 返回假仅说明本次没有有效节点可撤销。
    if (it == cache_data.end() || !it->second.valid) {
      return false;
    }
    // 留下所有权供持有运行时锁的路径回收。
    it->second.valid = false;
    return true;
  }

  // 共享锁内检查节点可见性，不增加频次也不清理旧值。
  bool exists(std::string_view key) const noexcept {
    std::shared_lock l(m);
    auto it = cache_data.find(key);
    return it != cache_data.end() && it->second.valid;
  }

  // 读取自上次清空以来的计数命中次数。
  uint64_t get_hits() const noexcept {
    return hits.load();
  }

  // 读取未命中与新增键合计的次数。
  uint64_t get_misses() const noexcept {
    return misses.load();
  }

  // 可复制构造的值支持按值返回，取不到时抛出异常。
  Value get(std::string_view k) requires std::copy_constructible<Value>;
};

// Insertion consumes an owner. Lookup clones a live owner under the cache lock.
// Notification paths only mark entries stale; Python requests reclaim them.
// 为 Python 模块的只读查询管理对象引用和配置开关。
class MgrMapCache : public md_config_obs_t {
  // 缓存持有自己的强引用，调用方通过克隆另取一份。
  LFUCache<PyObjectRef> cache;

public:
  // 参数限制缓存的节点个数，初始开关来自进程配置。
  explicit MgrMapCache(uint16_t size = UINT16_MAX);
  // 先撤销配置观察，再清理剩余引用。
  ~MgrMapCache() override;
  // Lookup, insertion and physical erasure require the GIL. Invalidation does
  // not. Clear, disable and destruction may acquire the GIL: callers must not
  // hold manager locks. Before Python 3.13, a subinterpreter caller must use
  // clear_with_gil() before destruction. Owners die outside the cache lock.
  // 持有解释器锁时取得新引用，空引用表示需要自行生成结果。
  [[nodiscard]] PyObjectRef get(std::string_view key);
  // 直接移交非空引用，不校验计算期间的更新。
  void insert(std::string_view key, PyObjectRef value);
  // 立即移除节点，调用方须能安全释放 Python 引用。
  void erase(std::string_view key) noexcept;
  // 模块通知按名称撤销对应结果，可以在没有解释器锁时调用。
  void invalidate(std::string_view key) noexcept { cache.invalidate(key); }
  // 只读查询未命中后，在生成 Python 对象前保存此值。
  uint64_t generation(std::string_view key) const { return cache.generation(key); }
  // 若期间代数已变则拒绝缓存，调用方仍可返回自己的结果。
  bool insert_if_generation(std::string_view key, PyObjectRef value, uint64_t generation);
  // 在缓存锁外取得所需的解释器上下文并释放旧值。
  void clear();
  // Requires the GIL and preserves the caller's interpreter.
  // 沿用当前解释器释放引用，适合已持锁的子解释器。
  void clear_with_gil();
  // 关闭时连同缓存引用一起清理，开启时按需重新填充。
  void set_enabled(bool enabled);
  // 供查询路径在构造对象前决定是否尝试复用。
  bool is_enabled() const noexcept { return cache.is_enabled(); }
  // 仅判断查询名称是否在允许集合内。
  bool is_cacheable(std::string_view key) const noexcept { return cache.is_cacheable(key); }
  // 检查是否存在有效值，不取得对象引用。
  bool exists(std::string_view key) const noexcept { return cache.exists(key); }
  // 统计有效位仍为真的节点，不另检查开关。
  size_t size() const { return cache.size(); }
  // 返回实例内记录的命中数。
  uint64_t get_hits() const noexcept { return cache.get_hits(); }
  // 返回包含新增键在内的未命中计数。
  uint64_t get_misses() const noexcept { return cache.get_misses(); }

private:
  // 只订阅控制缓存启停的配置项。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {"mgr_map_cache_enabled"};
  }
  // 收到变更通知时按配置快照切换缓存。
  void handle_conf_change(const ConfigProxy&, const std::set<std::string>&) override;
};
