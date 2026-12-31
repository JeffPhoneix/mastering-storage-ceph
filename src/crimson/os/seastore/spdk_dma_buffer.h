// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <vector>

#include <fmt/format.h>
#include <spdk/env.h>

#include "include/buffer_raw.h"
#include "include/ceph_assert.h"
#include "include/intarith.h"   // CEPH_PAGE_SIZE

namespace crimson::os::seastore {

namespace detail {

// Per-shard recycling pool of DMA-capable hugepage buffers, bucketed by
// power-of-two capacity.
//
// The SPDK write/read paths allocate a DMA buffer for every extent, journal
// record and coalescing bounce. Going through the DPDK heap allocator each time
// (spdk_dma_malloc -> malloc_heap_alloc -> find_suitable_element) is a free-list
// walk taken under the heap's lock; profiling the SPDK reactor showed it
// dominating the OSD core. Recycling freed buffers keeps the hot path off the
// DPDK allocator entirely: alloc/free become a vector push/pop on a thread-local
// free list. Buffers are not zeroed (matching the kernel create_page_aligned
// path, which does not zero either; callers that need zeroing do it explicitly).
// 每个线程独占空闲表，复用已注册的大页内存时无需进入 DPDK 堆锁。
class dma_pool {
public:
  // 最小桶按 4 KiB 计，即使请求不足一页也复用整页。
  static constexpr unsigned MIN_SHIFT = 12;            // 4 KiB == CEPH_PAGE_SIZE
  // 最大桶容纳 4 MiB 的单块内存，更大的请求绕过空闲表。
  static constexpr unsigned MAX_SHIFT = 22;            // pool up to 4 MiB
  // 首尾两档都计入，每增加一档容量翻倍。
  static constexpr unsigned NUM_BUCKETS = MAX_SHIFT - MIN_SHIFT + 1;
  // 每档独立限制闲置字节数，借出的内存不计入这个上限。
  static constexpr size_t   MAX_FREE_BYTES_PER_BUCKET = 32u << 20;  // 32 MiB

  // Returns {ptr, capacity}: capacity >= len, page-aligned, DMA-safe.
  // 按请求字节数借出未清零的内存，同时返回归还时必须保留的实际容量。
  std::pair<char*, unsigned> alloc(unsigned len) {
    const unsigned shift = bucket_shift(len);
    // 超出最大档时按原长度申请，避免为不回池的内存补齐到下一档。
    if (shift > MAX_SHIFT) {
      return {raw_alloc(len), len};   // too large to pool
    }
    // 桶中所有块都按同一容量分配，后续可以满足该档内不同长度的请求。
    const unsigned cap = 1u << shift;
    // 最小档对应数组下标零。
    auto& fl = m_free[shift - MIN_SHIFT];
    // 优先取最近归还的块，交给调用方之前先从空闲表移除。
    if (!fl.empty()) {
      char* p = fl.back();
      fl.pop_back();
      return {p, cap};
    }
    // 空桶首次分配也要给足整档容量，否则下次复用可能越界。
    return {raw_alloc(cap), cap};
  }

  // 在原分配线程按实际容量归还，不能用调用方可见的有效长度推算桶号。
  void free(char* p, unsigned cap) {
    // 空指针不占用空闲表名额。
    if (!p) {
      return;
    }
    const unsigned shift = bucket_shift(cap);
    // 超出范围或容量与整档不符时直接交还 SPDK，避免小块混入大容量桶。
    if (shift > MAX_SHIFT || (1u << shift) != cap) {
      spdk_dma_free(p);               // non-pooled (oversized / non-power-of-two)
      return;
    }
    auto& fl = m_free[shift - MIN_SHIFT];
    // 计入本次归还后恰好达到上限仍可缓存，超出时只释放本块。
    if (((size_t)fl.size() + 1) * cap > MAX_FREE_BYTES_PER_BUCKET) {
      spdk_dma_free(p);               // bucket full; release back to DPDK
      return;
    }
    // 只保存指针，块内旧内容会保留到下次借出。
    fl.push_back(p);
  }

private:
  // 从 SPDK 申请页对齐的 DMA 内存，调用方只需要虚拟地址。
  static char* raw_alloc(unsigned len) {
    void* p = spdk_dma_malloc(len, CEPH_PAGE_SIZE, nullptr);
    // 分配失败直接终止进程，大页预算还需覆盖各分片缓存长期持有的区间。
    if (!p) {
      ceph_abort_msg(fmt::format(
        "spdk_dma_malloc failed for len=0x{:x}: DPDK hugepage heap exhausted. "
        "Raise HUGEMEM: it must cover the seastore extent cache across all "
        "shards, not just the I/O queue depth.", len));
    }
    return static_cast<char*>(p);
  }
  // 求能覆盖请求的最小容量指数，调用方再判断该档是否可缓存。
  static unsigned bucket_shift(unsigned len) {
    unsigned shift = MIN_SHIFT;
    // 每次把候选容量翻倍，恰好等于请求长度时保留当前档。
    while ((1u << shift) < len) {
      ++shift;
    }
    return shift;
  }
  // 下标 i 对应的空闲块容量为 2^(MIN_SHIFT + i) 字节。
  std::array<std::vector<char*>, NUM_BUCKETS> m_free;
};

// 返回当前线程唯一的回收池，析构时也用它的地址辨认分配线程。
inline dma_pool& tls_dma_pool()
{
  static thread_local dma_pool pool;
  return pool;
}

}  // namespace detail

/**
 * raw_spdk_dma
 *
 * A buffer::raw backed by SPDK's registered hugepage pool, so the memory is
 * DMA-safe for direct submission to an NVMe queue pair with no bounce copy.
 * Backing buffers are drawn from / returned to a per-shard recycling pool
 * (detail::dma_pool) to keep the DPDK heap allocator off the I/O hot path.
 *
 * This deliberately lives in the SPDK-guarded crimson tier rather than in
 * libcommon: src/common/buffer.cc is always compiled and must not depend on
 * SPDK. buffer::raw is public, so the subclass is free to live here.
 */
// 让 Ceph 缓冲区的共享引用控制 DMA 内存的归还时机。
class raw_spdk_dma : public ceph::buffer::raw {
public:
  // 基类只暴露请求长度，桶容量中多出的尾部不属于有效数据。
  explicit raw_spdk_dma(unsigned len)
    : raw(nullptr, len) {
    // 零长度保留空指针和默认容量，无需创建可归还的内存块。
    if (len) {
      // 分配和记录归属使用同一个线程局部池。
      auto& pool = detail::tls_dma_pool();
      auto [p, cap] = pool.alloc(len);
      // 将 DMA 地址交给基类供读写，同时保留析构所需的容量和池身份。
      data = p;
      m_capacity = cap;
      m_pool = &pool;
    }
  }
  // 共享读结果可能在另一分片释放最后一个引用，析构时重新判断线程归属。
  ~raw_spdk_dma() override {
    // The recycling pool is per-shard (thread_local). A buffer can still be
    // released on another shard: cached extents share their raw with read
    // results, and when store shards do not match reactors the result is
    // handed back to the caller's core. Return it to the pool only on the
    // shard that allocated it; elsewhere free it straight to DPDK, whose heap
    // is lock-protected, rather than touch another shard's free list.
    // 只有当前线程拥有该池时才能无锁修改其空闲表。
    if (m_pool == &detail::tls_dma_pool()) {
      m_pool->free(data, m_capacity);
    } else if (data) {
      // 跨线程释放走带堆锁的底层分配器，零长度对象无需释放。
      spdk_dma_free(data);
    }
  }
private:
  // 实际分配字节数，池内块可能大于基类记录的长度。
  unsigned m_capacity = 0;
  // 非拥有指针标识分配线程的池，未申请内存时为空。
  detail::dma_pool* m_pool = nullptr;
};

// 向已选用 SPDK 的调用方交出原始缓冲区所有权，供 bufferptr 接管。
inline ceph::unique_leakable_ptr<ceph::buffer::raw> create_spdk_dma(unsigned len)
{
  return ceph::unique_leakable_ptr<ceph::buffer::raw>(new raw_spdk_dma(len));
}

}
