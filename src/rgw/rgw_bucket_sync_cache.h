// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include "common/intrusive_lru.h"
#include "rgw_data_sync.h"
#include "common/ceph_time.h"

namespace rgw::bucket_sync {

// per bucket-shard (dimensioned by generation) state cached by DataSyncShardCR
// 在同一数据日志分片内合并指向相同源分片和代次的同步请求。
struct ShardState {
  // 代次缺省与显式零代属于不同的键。
  using key_type = std::pair<rgw_bucket_shard, std::optional<uint64_t>>;
  // the source bucket shard to sync
  // 键的第一项供执行协程定位源桶分片。
  key_type key;
  // current sync obligation being processed by DataSyncSingleEntry
  // 非空表示已有协程负责同步，更新的时间戳可以替换当前任务。
  std::optional<rgw_data_sync_obligation> obligation;
  // incremented with each new obligation
  // 新增或替换任务时递增，原协程恢复后据此判断是否再同步一轮。
  uint32_t counter = 0;
  // highest timestamp applied by all sources
  // 保存成功同步进度的最大实时时间戳，用来跳过已覆盖的请求。
  ceph::real_time progress_timestamp;

  // 缓存未命中时用完整键建立空闲状态。
  ShardState(const key_type& key) noexcept
  : key(key) {}
  // 也可由源分片和可选代次直接构造键。
  ShardState(const rgw_bucket_shard& shard, std::optional<uint64_t> gen) noexcept
    : key(shard, gen) {}
};

// per bucket (dimensioned by generation) state cached by DataSyncShardCR
// 同桶同代次的多个分片共用恢复节流状态。
struct GenState {
  // 桶键字符串不含分片号，第二项区分索引代次。
  using key_type = std::pair<std::string, std::optional<uint64_t>>;
  // the source bucket/generation to sync
  // 用于缓存查找，避免不同代次相互抑制恢复。
  key_type key;
  // Last future generation recovery timestamp
  // 用单调时钟衡量距上次未来代次恢复的间隔，初值为零时刻。
  ceph::coarse_mono_time last_future_generation_recovery = ceph::coarse_mono_clock::zero();

  // 从既有桶代次键创建状态。
  GenState(const key_type& key) noexcept
    : key(key) {}
  // 接管桶键字符串以组成缓存键。
  GenState(std::string bucket, std::optional<uint64_t> gen) noexcept
  : key(std::move(bucket), gen) {}
};

template<typename State>
struct Entry;
template<typename State>
struct EntryToKey;
template<typename State>
class Handle;

// 将状态的键类型、缓存节点和取键方式绑定给侵入式缓存。
template<typename State>
using lru_config = ceph::common::intrusive_lru_config<
    typename State::key_type, Entry<State>, EntryToKey<State>>;

// a recyclable cache entry
// 把状态和回收链表节点放在同一对象内。
template<typename State>
struct Entry : State, ceph::common::intrusive_lru_base<lru_config<State>> {
  // 缓存可直接用状态的构造参数创建节点。
  using State::State;
};

// 从节点借用键，节点被索引期间应保持键不变。
template<typename State>
struct EntryToKey {
  // 键类型随分片状态或代次状态变化。
  using type = typename State::key_type;
  // 返回节点内的键引用，避免复制桶标识。
  const type& operator()(const Entry<State>& e) { return e.key; }
};

// use a non-atomic reference count since these aren't shared across threads
// 缓存引用计数不做原子同步，使用者须遵守单线程访问约束。
template <typename T>
using thread_unsafe_ref_counter = boost::intrusive_ref_counter<
    T, boost::thread_unsafe_counter>;

// A state cache for entries within a single datalog shard
// 每个数据日志分片分别拥有状态缓存。
template<typename State>
class Cache : public thread_unsafe_ref_counter<Cache<State>> {
  // 由缓存管理可回收节点，在用节点由句柄固定。
  ceph::common::intrusive_lru<lru_config<State>> cache;
 protected:
  // protected ctor to enforce the use of factory function create()
  // 目标大小以条目计，仍被引用的节点不能立即淘汰。
  explicit Cache(size_t target_size) {
    cache.set_target_size(target_size);
  }
 public:
  // 工厂返回持有缓存寿命的侵入式指针。
  static boost::intrusive_ptr<Cache> create(size_t target_size) {
    return new Cache(target_size);
  }

  // find or create a cache entry for the given key, and return a Handle that
  // keeps it lru-pinned until destruction
  // 同键复用现有状态，未命中时新建并固定节点。
  Handle<State> get(const auto& ...args);
};

// a State handle that keeps the Cache referenced
// 同时保活缓存及节点，避免协程挂起期间状态被回收。
template<typename State>
class Handle {
  // 先声明缓存，使逆序析构时节点先释放。
  boost::intrusive_ptr<Cache<State>> cache;
  // 最后一个节点引用释放后才允许缓存回收该项。
  boost::intrusive_ptr<Entry<State>> entry;
 public:
  // 默认句柄不绑定状态，解引用前可先判空。
  Handle() noexcept = default;
  // 成员逆序销毁，释放节点时缓存仍在。
  ~Handle() = default;
  // 接管两个引用，状态本身留在原节点。
  Handle(boost::intrusive_ptr<Cache<State>> cache,
         boost::intrusive_ptr<Entry<State>> entry) noexcept
    : cache(std::move(cache)), entry(std::move(entry)) {}
  // 移动只转移保活责任。
  Handle(Handle&&) = default;
  // 副本继续固定同一状态，更新对其他句柄可见。
  Handle(const Handle&) = default;
  // 移动赋值也须在原缓存存活期间放下旧节点。
  Handle& operator=(Handle&& o) noexcept {
    // move the entry first so that its cache stays referenced over destruction
    entry = std::move(o.entry);
    // 旧节点已释放，此时才能更换缓存引用。
    cache = std::move(o.cache);
    return *this;
  }
  // 复制赋值先切换节点引用，再切换所属缓存。
  Handle& operator=(const Handle& o) noexcept {
    // copy the entry first so that its cache stays referenced over destruction
    entry = o.entry;
    // 新节点由传入句柄保活，旧缓存此时可以释放。
    cache = o.cache;
    return *this;
  }

  // 以是否持有节点判断句柄可用性。
  explicit operator bool() const noexcept { return static_cast<bool>(entry); }
  // 即使句柄为常量也允许更新共享状态。
  State& operator*() const noexcept { return *entry; }
  // 只暴露状态接口，返回指针不额外保活节点。
  State* operator->() const noexcept { return entry.get(); }
};

// 查找与创建共用同一组键参数。
template<typename State>
inline Handle<State> Cache<State>::get(const auto& ...args)
{
  // 在编译期检查实参能否构成该类状态的键。
  static_assert(
      std::is_constructible_v<typename State::key_type, decltype(args)...>,
      "The arguments to Cache<State>::get must be arguments to construct "
      "State");
  // 命中时保留原任务和进度，只有缺失时构造新节点。
  auto result = cache.get_or_create({args...});
  // 忽略是否新建的标志，把节点和所属缓存一起交给调用者。
  return {this, std::move(result.first)};
}

// 分片执行协程持有此句柄以观察任务替换。
using ShardHandle = Handle<ShardState>;
// 按源分片及代次隔离同步进度。
using ShardCache = Cache<ShardState>;

// 恢复协程通过此句柄共享最近尝试时间。
using GenHandle = Handle<GenState>;
// 按桶及代次共享恢复节流记录。
using GenCache = Cache<GenState>;

} // namespace rgw::bucket_sync
