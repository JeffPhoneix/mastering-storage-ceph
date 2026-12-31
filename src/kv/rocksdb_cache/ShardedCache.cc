// Copyright (c) 2018-Present Red Hat Inc.  All rights reserved.
//
// Copyright (c) 2011-2018, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 and Apache 2.0 License
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef __STDC_FORMAT_MACROS
#define __STDC_FORMAT_MACROS
#endif

#include "ShardedCache.h"

#include <string>

namespace rocksdb_cache {

// 基类保存全局配置，具体分片由派生类构造，首个可分配编号为一。
ShardedCache::ShardedCache(size_t capacity, int num_shard_bits,
                           bool strict_capacity_limit)
    : num_shard_bits_(num_shard_bits),
      capacity_(capacity),
      strict_capacity_limit_(strict_capacity_limit),
      last_id_(1) {}

// 调整全局字节预算时保持分片数不变，已有句柄仍能按原哈希归位。
void ShardedCache::SetCapacity(size_t capacity) {
  int num_shards = 1 << num_shard_bits_;
  // 每片向上取整，各片限额之和可能略大于传入的总预算。
  const size_t per_shard = (capacity + (num_shards - 1)) / num_shards;
  // 先持配置锁再逐片取分片锁，避免两轮调容交错覆盖各片限额。
  std::lock_guard<std::mutex> l(capacity_mutex_);
  // 普通查找只锁目标片，调容期间仍可访问已经或尚未调整的分片。
  for (int s = 0; s < num_shards; s++) {
    // 缩容可能同步淘汰该片的空闲条目，外部仍持有的部分要等归还。
    GetShard(s)->SetCapacity(per_shard);
  }
  // 所有分片处理完后才发布调用方指定的总容量。
  capacity_ = capacity;
}

// 切换后续插入的拒绝策略，已有的超额占用不会在这里回收。
void ShardedCache::SetStrictCapacityLimit(bool strict_capacity_limit) {
  int num_shards = 1 << num_shard_bits_;
  // 与调容共用配置锁，使两次全局设置按顺序下发。
  std::lock_guard<std::mutex> l(capacity_mutex_);
  for (int s = 0; s < num_shards; s++) {
    // 由各片在自己的锁内切换标志，与该片的准入判断互斥。
    GetShard(s)->SetStrictCapacityLimit(strict_capacity_limit);
  }
  // 全部写完才让配置查询读到新策略。
  strict_capacity_limit_ = strict_capacity_limit;
}

// 两种插入签名共用同一路径，新版附带的压缩副本不在此缓存中保存。
#if CEPH_ROCKSDB_SINCE(8, 7)
rocksdb::Status ShardedCache::Insert(const rocksdb::Slice& key,
                            rocksdb::Cache::ObjectPtr value,
                            const rocksdb::Cache::CacheItemHelper* helper,
                            size_t charge,
                            rocksdb::Cache::Handle** handle, Priority priority,
                            const rocksdb::Slice& /*compressed*/,
                            rocksdb::CompressionType /*type*/) {
#else
rocksdb::Status ShardedCache::Insert(const rocksdb::Slice& key,
                            rocksdb::Cache::ObjectPtr value,
                            const rocksdb::Cache::CacheItemHelper* helper,
                            size_t charge,
                            rocksdb::Cache::Handle** handle, Priority priority) {
#endif
  // no compressed secondary cache, so compressed/type are ignored
  // 一次计算完整哈希，高位用于选片，片内表再用低位选桶。
  uint32_t hash = HashSlice(key);
  // 透传输出指针，调用方是否索取句柄会影响超限时的返回状态和对象归属。
  return GetShard(Shard(hash))
      ->Insert(key, hash, value, helper, charge, handle, priority);
}

// 独立句柄也按键确定记账分片，后续归还依赖保存的哈希，无需把键加入索引。
#if CEPH_ROCKSDB_SINCE(8, 1)
rocksdb::Cache::Handle* ShardedCache::CreateStandalone(
    const rocksdb::Slice& key, rocksdb::Cache::ObjectPtr value,
    const rocksdb::Cache::CacheItemHelper* helper, size_t charge,
    bool allow_uncharged) {
  uint32_t hash = HashSlice(key);
  return GetShard(Shard(hash))
      ->CreateStandalone(key, hash, value, helper, charge, allow_uncharged);
}
#endif

// 两种查找签名都同步查询内存表，缺失时直接返回空句柄。
#if CEPH_ROCKSDB_SINCE(8, 1)
rocksdb::Cache::Handle* ShardedCache::Lookup(const rocksdb::Slice& key,
                            const rocksdb::Cache::CacheItemHelper* /*helper*/,
                            rocksdb::Cache::CreateContext* /*create_context*/,
                            Priority /*priority*/,
                            rocksdb::Statistics* /*stats*/) {
#else
rocksdb::Cache::Handle* ShardedCache::Lookup(const rocksdb::Slice& key,
                            const rocksdb::Cache::CacheItemHelper* /*helper*/,
                            rocksdb::Cache::CreateContext* /*create_context*/,
                            Priority /*priority*/, bool /*wait*/,
                            rocksdb::Statistics* /*stats*/) {
#endif
  // no secondary cache, so everything but the key is ignored
  // 用与插入相同的字节范围计算哈希，避免二进制键被截断。
  uint32_t hash = HashSlice(key);
  // 命中时分片已增加外部引用，调用方用完须归还。
  return GetShard(Shard(hash))->Lookup(key, hash);
}

// 从存活句柄读取原哈希，已被同键替换的旧对象仍能单独增持。
bool ShardedCache::Ref(rocksdb::Cache::Handle* handle) {
  uint32_t hash = GetHash(handle);
  // 引用计数和淘汰链的变更在同一分片内完成。
  return GetShard(Shard(hash))->Ref(handle);
}

// 在可能销毁句柄的归还操作前完成路由，入口要求句柄有效。
bool ShardedCache::Release(rocksdb::Cache::Handle* handle, bool force_erase) {
  uint32_t hash = GetHash(handle);
  // 强制删除标志交给分片判定，返回值表示本次是否释放了对象。
  return GetShard(Shard(hash))->Release(handle, force_erase);
}

// 按当前键撤销映射，旧句柄仍按各自的引用计数存活。
void ShardedCache::Erase(const rocksdb::Slice& key) {
  uint32_t hash = HashSlice(key);
  // 只需访问插入时选中的分片。
  GetShard(Shard(hash))->Erase(key, hash);
}

// 原子递增只负责分配互异编号，无需借此同步缓存内容。
uint64_t ShardedCache::NewId() {
  return last_id_.fetch_add(1, std::memory_order_relaxed);
}

// 在配置锁内读取最近一次下发完成的总预算。
size_t ShardedCache::GetCapacity() const {
  std::lock_guard<std::mutex> l(capacity_mutex_);
  return capacity_;
}

// 与全局策略写入互斥，避免读到逐片更新过程中的中间状态。
bool ShardedCache::HasStrictCapacityLimit() const {
  std::lock_guard<std::mutex> l(capacity_mutex_);
  return strict_capacity_limit_;
}

// 汇总各片的计费字节，各次读取之间其他片仍可插入或淘汰。
size_t ShardedCache::GetUsage() const {
  // We will not lock the cache when getting the usage from shards.
  int num_shards = 1 << num_shard_bits_;
  size_t usage = 0;
  for (int s = 0; s < num_shards; s++) {
    // 每片自行加锁采样，合计值不代表某个统一时刻。
    usage += GetShard(s)->GetUsage();
  }
  return usage;
}

// 单个句柄只报告自身计费量，多次引用不会重复计费。
size_t ShardedCache::GetUsage(rocksdb::Cache::Handle* handle) const {
  return GetCharge(handle);
}

// 汇总暂时无法通过淘汰链回收的字节数。
size_t ShardedCache::GetPinnedUsage() const {
  // We will not lock the cache when getting the usage from shards.
  int num_shards = 1 << num_shard_bits_;
  size_t usage = 0;
  for (int s = 0; s < num_shards; s++) {
    // 每片在同一临界区内计算总量与可淘汰量之差。
    usage += GetShard(s)->GetPinnedUsage();
  }
  return usage;
}

// 基类通过原分片取得对象的辅助接口，派生类也可直接从句柄读取。
const rocksdb::Cache::CacheItemHelper* ShardedCache::GetCacheItemHelper(
    Handle* handle) const
{
  uint32_t hash = GetHash(handle);
  // 不按键重新查找，以免取到替换后的对象信息。
  return GetShard(Shard(hash))->GetCacheItemHelper(handle);
}

// 依次遍历各片的在表条目，此实现未按选项切分遍历批次。
void ShardedCache::ApplyToAllEntries(
    const std::function<void(const rocksdb::Slice& key,
                             rocksdb::Cache::ObjectPtr value,
                             size_t charge,
                             const rocksdb::Cache::CacheItemHelper* helper)>& callback,
    const ApplyToAllEntriesOptions& /*opts*/)
{
  int num_shards = 1 << num_shard_bits_;
  for (int s = 0; s < num_shards; s++) {
    // 请求持分片锁执行回调，回调重入同一片会再次请求这把锁。
    GetShard(s)->ApplyToAllCacheEntries(callback, true /* thread_safe */);
  }
}

// 逐片清理仅由缓存持有的条目，期间其他片仍可接收新条目。
void ShardedCache::EraseUnRefEntries() {
  int num_shards = 1 << num_shard_bits_;
  for (int s = 0; s < num_shards; s++) {
    // 分片负责摘链、撤销索引和释放对象。
    GetShard(s)->EraseUnRefEntries();
  }
}

std::string ShardedCache::GetPrintableOptions() const {
  std::string ret;
  ret.reserve(20000);
  const int kBufferSize = 200;
  char buffer[kBufferSize];
  {
    std::lock_guard<std::mutex> l(capacity_mutex_);
    snprintf(buffer, kBufferSize, "    capacity : %zu\n",
             capacity_);
    ret.append(buffer);
    snprintf(buffer, kBufferSize, "    num_shard_bits : %d\n", num_shard_bits_);
    ret.append(buffer);
    snprintf(buffer, kBufferSize, "    strict_capacity_limit : %d\n",
             strict_capacity_limit_);
    ret.append(buffer);
  }
  ret.append(GetShard(0)->GetPrintableOptions());
  return ret;
}
// 未指定分片位数时按容量估算，最少保留一个分片。
int GetDefaultCacheShardBits(size_t capacity) {
  int num_shard_bits = 0;
  size_t min_shard_size = 512L * 1024L;  // Every shard is at least 512KB.
  // 以每片目标至少五百一十二 KiB 估算片数，容量更小时商为零。
  size_t num_shards = capacity / min_shard_size;
  // 每次右移后仍非零就多用一位，取不超过估算片数的最大二次幂。
  while (num_shards >>= 1) {
    // 默认最多取六位，即六十四片，显式配置由工厂另行校验。
    if (++num_shard_bits >= 6) {
      // No more than 6.
      return num_shard_bits;
    }
  }
  return num_shard_bits;
}

}  // namespace rocksdb_cache
