// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Allen Samuels <allen.samuels@sandisk.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <thread>
#include "include/mempool.h"
#include "include/demangle.h"

// default to debug_mode off
bool mempool::debug_mode = false;

// --------------------------------------------------------------

namespace mempool {

// 分片数取二的幂，记录用于截取下标的低位宽度。
static size_t num_shard_bits;
// 各内存池共享同一分片数量。
static size_t num_shards;

// 进程统一持有计数数组，每个分片内再按池编号区分。
std::unique_ptr<shard_t[]> shards = std::make_unique<shard_t[]>(get_num_shards());
}

// 首次查询按硬件并发度确定容量，此后所有计数路径复用该值。
size_t mempool::get_num_shards(void) {
  // 一次性标志让并发首次访问者等到位宽和数量都已就绪。
  static std::once_flag once;
  std::call_once(once,[&]() {
    // 并发度只是选取分片数的提示，系统可能无法提供。
    unsigned int threads = std::thread::hardware_concurrency();
    // 返回零表示未知，改用预设数量。
    if (threads == 0) {
      threads = DEFAULT_SHARDS;
    }
    // 先限制计数数组规模，再向上取整到二的幂。
    threads = std::clamp<unsigned int>(threads, MIN_SHARDS, MAX_SHARDS);
    // 先减一可使恰为二的幂的输入不再翻倍。
    threads--;
    // 每轮右移一位，累计容纳最大下标需要的位数。
    while (threads != 0) {
      num_shard_bits++;
      threads>>=1;
    }
    // 将位宽换回数组长度，供分配与遍历共用。
    num_shards = 1 << num_shard_bits;
  });
  return num_shards;
}

// There are 2 implementations of pick_a_shard_int, SCHED GETCPU is
// the preferred implementaion, ROUND ROBIN is used if sched_getcpu() is not
// available.
// 按当前处理器低位选片，备用实现只在每线程首次分配时加锁轮转并缓存下标。
int mempool::pick_a_shard_int(void) {
#if defined(MEMPOOL_SCHED_GETCPU)
  // SCHED_GETCPU: Shards are assigned to CPU cores. Threads use sched_getcpu()
  // to query the core before every access to the shard. Other than the (very
  // rare) situation where a context switch occurs between calling
  // sched_getcpu() and updating the shard there is no cache line
  // contention
  return sched_getcpu() & ((1 << num_shard_bits) - 1);
#else
  // ROUND_ROBIN: Static assignment of threads to shards using a round robin
  // distribution. This minimizes the number of threads sharing the same shard,
  // but threads sharing the same shard will cause cache line ping pong when
  // the threads are running on different cores (likely)
  static int thread_shard_next;
  static std::mutex thread_shard_mtx;
  static thread_local size_t thread_shard_index = MAX_SHARDS;

  if (thread_shard_index == MAX_SHARDS) {
    // Thread has not been assigned to a shard yet
    std::lock_guard<std::mutex> lck (thread_shard_mtx);
    thread_shard_index = thread_shard_next++ & ((1 << num_shard_bits) - 1);
  }
  return thread_shard_index;
#endif
}

// 依据池枚举取得进程内唯一的池对象，调用者须传有效下标。
mempool::pool_t& mempool::get_pool(mempool::pool_index_t ix)
{
  // Built thread-safely on first use, even from static ctors in other
  // compilation units; that is also the only time pool_index is written.
  // 函数局部静态表允许其他编译单元的静态构造函数先访问池。
  static struct table_t {
    // 每个池持有自己的索引，实际计数分散在公共分片中。
    pool_t pools[num_pools];
    // 在表首次对外可见前完成所有池的编号。
    table_t() {
      // 逐池建立从对象到分片内计数槽的对应关系。
      for (size_t i = 0; i < num_pools; ++i) {
        pools[i].pool_index = static_cast<pool_index_t>(i);
      }
    }
  } table;
  return table.pools[ix];
}

// 按与枚举相同的池清单生成名称，索引无需另做映射。
const char *mempool::get_pool_name(mempool::pool_index_t ix) {
#define P(x) #x,
  static const char *names[num_pools] = {
    DEFINE_MEMORY_POOLS_HELPER(P)
  };
#undef P
  return names[ix];
}

void mempool::dump(ceph::Formatter *f)
{
  stats_t total;
  f->open_object_section("mempool"); // we need (dummy?) topmost section for 
				     // JSON Formatter to print pool names. It omits them otherwise.
  f->open_object_section("by_pool");
  for (size_t i = 0; i < num_pools; ++i) {
    const pool_t &pool = mempool::get_pool((pool_index_t)i);
    f->open_object_section(get_pool_name((pool_index_t)i));
    pool.dump(f, &total);
    f->close_section();
  }
  f->close_section();
  f->dump_object("total", total);
  f->close_section();
}

void mempool::set_debug_mode(bool d)
{
  debug_mode = d;
}

// --------------------------------------------------------------
// pool_t

// 跨分片累计该池当前字节数，读取过程中仍可能有分配和释放。
size_t mempool::pool_t::allocated_bytes() const
{
  ssize_t result = 0;
  // 释放可能记在不同分片，必须先按有符号数汇总所有槽。
  for (size_t i = 0; i < get_num_shards(); ++i) {
    result += shards[i].pool[pool_index].bytes;
  }
  // 并发采样得到负数时按零返回，避免转成巨大的无符号值。
  if (result < 0) {
    // we raced with some unbalanced allocations/deallocations
    result = 0;
  }
  return (size_t) result;
}

// 汇总元素数，和字节数分开读取时不保证属于同一时刻。
size_t mempool::pool_t::allocated_items() const
{
  ssize_t result = 0;
  // 逐片累加同一池的元素增减量，单片可以为负。
  for (size_t i = 0; i < get_num_shards(); ++i) {
    result += shards[i].pool[pool_index].items;
  }
  // 只修正本次返回值，不改动分片账目。
  if (result < 0) {
    // we raced with some unbalanced allocations/deallocations
    result = 0;
  }
  return (size_t) result;
}

// 接收带符号的元素数与字节数变化，原始缓冲区构造和析构分别增减。
void mempool::pool_t::adjust_count(ssize_t items, ssize_t bytes)
{
  // 一次调整只选一次分片，让两笔变化记在同一池槽。
  const auto shid = pick_a_shard_int();
  auto& shard = shards[shid].pool[pool_index];
  // 两个计数独立更新，汇总者可能只观察到其中一笔。
  shard.items += items;
  shard.bytes += bytes;
}

// 把本池数量加入调用方的累计值，可选的类型明细另行统计。
void mempool::pool_t::get_stats(
  stats_t *total,
  std::map<std::string, stats_t> *by_type) const
{
  // 先遍历公共分片，取得不依赖类型登记的池级统计。
  for (size_t i = 0; i < get_num_shards(); ++i) {
    total->items += shards[i].pool[pool_index].items;
    total->bytes += shards[i].pool[pool_index].bytes;
  }
  if (debug_mode) {
    std::lock_guard shard_lock(lock);
    for (auto &p : type_map) {
      std::string n = ceph_demangle(p.second.type_name);
      stats_t &s = (*by_type)[n];
      s.bytes = 0;
      s.items = 0;
      for (size_t i = 0 ; i < get_num_shards(); ++i) {
        s.bytes += p.second.shards[i].items * p.second.item_size;
        s.items += p.second.shards[i].items;
      }
    }
  }
}

void mempool::pool_t::dump(ceph::Formatter *f, stats_t *ptotal) const
{
  stats_t total;
  std::map<std::string, stats_t> by_type;
  get_stats(&total, &by_type);
  if (ptotal) {
    *ptotal += total;
  }
  total.dump(f);
  if (!by_type.empty()) {
    f->open_object_section("by_type");
    for (auto &i : by_type) {
      f->open_object_section(i.first.c_str());
      i.second.dump(f);
      f->close_section();
    }
    f->close_section();
  }
}
