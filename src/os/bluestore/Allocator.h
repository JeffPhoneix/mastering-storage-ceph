// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_OS_BLUESTORE_ALLOCATOR_H
#define CEPH_OS_BLUESTORE_ALLOCATOR_H

#include <atomic>
#include <functional>
#include <ostream>
#include <utility>
#include <vector>
#include "include/ceph_assert.h"
#include "bluestore_types.h"
#include "common/ceph_mutex.h"

// 批量归还以字节为单位，区间集合可把相邻的物理段合成一次操作。
typedef interval_set<uint64_t> release_set_t;
// 每个条目的第二项是长度，不能直接拿作区间右端。
typedef release_set_t::value_type release_set_entry_t;

// A batch of free extents as (offset, length) pairs, matching the
// (offset, length) convention used by foreach()/notify throughout the
// allocators. Returned via the out-param of Allocator::get_free_extents().
// 分批扫描保留两个 64 位量，单个空闲段可超过物理映射的长度上限。
typedef std::vector<bluestore_interval_t<uint64_t, uint64_t>> free_extent_vector_t;

// 管理设备上当前可复用的内存区间，持久位图由 BlueStore 另随键值事务更新。
class Allocator {
public:
  // 容量和基础块大小均用字节表示，构造后还要导入可用区间。
  Allocator(std::string_view name,
	    int64_t _capacity,
	    int64_t _block_size);
  // 允许设备所有者经基类指针销毁具体分配器。
  virtual ~Allocator();

  /*
  * returns allocator type name as per names in config
  */
  // 返回配置使用的算法标识，同一算法可以服务多个设备实例。
  virtual const char* get_type() const = 0;

  /*
   * Allocate required number of blocks in n number of extents.
   * Min and Max number of extents are limited by:
   * a. alloc unit
   * b. max_alloc_size.
   * as no extent can be lesser than block_size and greater than max_alloc size.
   * Apart from that extents can vary between these lower and higher limits according
   * to free block search algorithm and availability of contiguous space.
   */
  // 按本次分配粒度追加物理段，正值只表示实际取得的字节数，要求足额的调用方须自行回退短分配。
  virtual int64_t allocate(uint64_t want_size, uint64_t block_size,
			   uint64_t max_alloc_size, int64_t hint,
			   PExtentVector *extents) = 0;

  // 未指定单段上限时允许一段覆盖整个请求，具体实现仍受长度字段限制。
  int64_t allocate(uint64_t want_size, uint64_t block_size,
		   int64_t hint, PExtentVector *extents) {
    return allocate(want_size, block_size, want_size, hint, extents);
  }

  /*
   * Claim an exact range of disk space, whatever its current state.
   *
   * Unlike allocate(), where 'hint' is advisory, [offset, offset + length)
   * is binding: no space outside it is ever touched, and no space inside it
   * is ever skipped.
   *
   * Returns the number of bytes newly allocated by this call. Zero means
   * the range was fully allocated (or length was 0) and caller has nothing
   * to do.
   *
   * POSTCONDITION
   *   On return, every byte of [offset, offset + length) is allocated. The
   *   parts that were already allocated are left as they were; the parts
   *   that were free have been allocated by this call and are the ones
   *   reported back.
   *
   * OUTPUT
   *   Extents are appended to *extents, preserving existing entries as
   *   allocate() does; callers should pass a fresh vector. Returned extents are
   *   neither sorted nor coalesced. Extents are split at p2align(UINT32_MAX,
   *   block_size) because bluestore_pextent_t::length is 32-bit.
   *
   * PRECONDITIONS (asserted - these are caller bugs, not runtime states)
   *   - offset and length are multiples of block_size. 
   *   - offset + length does not exceed the device capacity.
   * 
   *   Note this differs from init_rm_free(), which asserts on *state* (the
   *   range not being free). claim_range() never asserts on state: any mix
   *   of free and allocated space in the range is legal input.
   *
   * ATOMICITY
   *   The whole operation runs under the allocator lock, so the range is
   *   fully allocated by the time this returns and no concurrent allocate()
   *   can hand out any part of it. This is why the interface exists at all:
   *   the equivalent foreach() + init_rm_free() sequence has a window
   *   between the two calls in which the free space can be given away.
   *
   * PERSISTENCE
   *   Space claimed here is not recorded in the FreelistManager. On an
   *   unclean shutdown it is simply free again after the allocator is
   *   rebuilt at mount, which is the desired behaviour for transient
   *   claims.
   *
   * INTENDED USE
   *   Temporarily taking back space that was released but not yet acted on
   *   - e.g. deferring BlockDevice::discard() past Allocator::release().
   *   The range may by then be free, fully re-allocated, or partly both;
   *   claim_range() pins whatever is still free so it cannot be handed out
   *   while the operation is in flight, and reports exactly that subset so
   *   the caller can release it again afterwards.
   */
  // 在锁内只取走指定窗口中仍空闲的部分，后续只能归还本次新增的段。
  virtual int64_t claim_range(uint64_t offset, uint64_t length,
                              PExtentVector *extents) = 0;

  /* Bulk release. Implementations may override this method to handle the whole
   * set at once. This could save e.g. unnecessary mutex dance. */
  // 调用方须先排除仍有延迟写或异步丢弃在途的区间，归还后即可再次分配。
  virtual void release(const release_set_t& release_set) = 0;
  // 接受分配接口的输出格式，便于短分配时整批退回。
  void release(const PExtentVector& release_set);

  virtual void dump() = 0;
  // 在分配器保护下同步回调每个空闲段，回调应避免重入同一把锁。
  virtual void foreach(
    std::function<void(uint64_t offset, uint64_t length)> notify) = 0;

  /*
   * Retrieves free extents from [range_begin, range_end) window. Up to max_count
   * extents are to be retrieved. 
   * 
   * Returned value is a cursor to pass as range_begin to the next call:
   *   - cursor >= range_end: the window is fully enumerated, stop.
   *   - cursor < range_end: pass it as range_begin to resume. The cursor is a
   *     valid resume point but is NOT guaranteed there are any free extents in
   *     the range  [cursor, range_end)
   *
   * Unlike foreach(), which holds the allocator lock for the entire walk, this
   * call takes the lock only for the duration of a single batch. The extents
   * might not be gloablly consistent between each lock. 
   *
   * Note, when allocator is idle the batches received via foreach() and
   * get_free_extents()  will give the same result.
   *
   * Consistency guarantees::
   *   - The result is NOT a point-in-time snapshot of all the extents present
   *     on the disk. It's only a snapshot of the extents present in the range
   *     given to the function. Each batch observes the allocator state as of
   *     its own lock acquisition;
   *   - Extents within a single batch are mutually consistent and returned in
   *     ascending offset order, clipped to [range_begin, range_end).
   *
   * Therefore the union of all batches is an APPROXIMATION of the free space:
   * off by at most the extents concurrently allocated/released during
   * enumeration. 
   *
   * This is intended for statistical/best-effort consumers (e.g. fragmentation
   * scoring, defrag planning, emergency discard). For an exact, consistent
   * enumeration use foreach() instead.
   *
   * Caveats:
   *   - *out is appended to, not cleared. The caller owns
   *     preallocating/clearing/reusing. 
  *   - max_count bounds extents per batch, not bytes; passing 0 means
  *     unbounded for this call. A single returned extent may be arbitrarily
  *     large (it is the clipped span of one free extent).
   *   - The cursor is an opaque offset; do not assume it lands on a free
   *     extent or even on a block boundary. Only the >= range_end termination
   *     test is meaningful.
   *
   * Preconditions: 
  *    - range_begin <= range_end.
   */
  // 按字节窗口追加裁剪结果，数量上限为零时不限段数，返回值用于下一批续扫。
  virtual uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) = 0;

  /*
   * Weakly-consistent counterpart to foreach()
   * 
   * visit every free extent by driving get_free_extents() in bounded 
   * batches over [0, device_size), so the allocator lock is only held 
   * for one batch at a time instead of the whole walk. 
   * 
   * See get_free_extents() for the weak-consistency contract;
   * use foreach() when an exact, consistent snapshot is required.
   */
  // 每批取完后再调用访问者，批间允许其他请求改变空闲布局。
  void foreach_interruptible(
    std::function<void(uint64_t offset, uint64_t length)> notify);

  // 重建时把已确认空闲的设备范围交给分配器。
  virtual void init_add_free(uint64_t offset, uint64_t length) = 0;
  // 从初始空闲图中扣除已知占用区间，调用方须掌握原状态。
  virtual void init_rm_free(uint64_t offset, uint64_t length) = 0;

  // 查询当前空闲字节总量，无法据此保证存在同样长的连续段。
  virtual uint64_t get_free() = 0;
  // 未提供专用碎片度算法的实现沿用零值。
  virtual double get_fragmentation()
  {
    return 0.0;
  }
  // 按空闲段长度加权评分，分批读取期间布局可能变化。
  virtual double get_fragmentation_score();
  // 结束分配服务，具体实现决定何时释放索引存储。
  virtual void shutdown() = 0;

  // 按配置创建对象并交由调用方管理，未知类型返回空指针。
  static Allocator *create(
    CephContext* cct,
    std::string_view type,
    int64_t size,
    int64_t block_size,
    const std::string_view name = ""
    );


  // 取得实例持有的名字，引用不能跨越对象寿命。
  virtual const std::string& get_name() const = 0;
  // 读取当前容量上界，扩容区是否可分配还取决于空闲图。
  int64_t get_capacity() const
  {
    return device_size.load();
  }
  // 返回创建时指定的基础粒度，单次请求可使用更大的单位。
  int64_t get_block_size() const
  {
    return block_size;
  }
  // 基类只发布新容量，调用方另行加入允许使用的新增区间。
  virtual void expand(int64_t new_size){
    // 缩容可能使已分配段越界，此接口禁止缩小上界。
    ceph_assert(new_size >= device_size.load());
    device_size.store(new_size);
  }

protected:
  // 精确占用不允许舍入边界，非法参数按调用错误处理。
  void check_claim_range_args(uint64_t offset, uint64_t length) const
  {
    // 起点与长度都必须按基础块对齐才能整块改变归属。
    ceph_assert(p2aligned(offset, (uint64_t)block_size));
    ceph_assert(p2aligned(length, (uint64_t)block_size));
    // 先验证起点再用剩余容量比较长度，避免直接相加发生回绕。
    ceph_assert(offset <= uint64_t(device_size));
    ceph_assert(length <= uint64_t(device_size) - offset);
  }

  // 原子保存设备字节数，读容量本身不锁定空闲索引。
  std::atomic<int64_t> device_size{0};
  // 实例寿命内固定的字节粒度也用于拆分超长物理段。
  const int64_t block_size = 0;
};

#endif
