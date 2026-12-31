// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// StupidAllocator 按空闲段所含整块数分桶，每个桶独立保存按地址排列的区间集合。
// 构造时借用上下文并建立十个空桶，get_type 返回工厂标识，析构时由成员释放容器。
// 互斥锁保护各桶、空闲字节总量 num_free 和上次领取的排他终点 last_alloc，初始游标为零。
// allocator_t 将键值节点计入分配器内存池，btree_map_t 为 interval_set_t 提供有序索引。
// free 的下标由 _choose_bin 按块数位宽计算，_insert_free 在同桶合并后会复查归属。
// allocate_int 持锁取得单段并输出偏移及三十二位长度，负提示沿用上次游标。
// allocate 逐轮调用单段入口，可与结果末段合并，返回本次实际字节数，允许短分配。
// release 批量归还区间，get_free 读取空闲字节，get_fragmentation 根据各桶总段数估算碎片率。
// foreach 按桶回调，get_free_extents 则先汇总排序再按地址分页，数量为零表示不限。
// init_add_free 恢复空闲范围，init_rm_free 要求整个待扣范围都能在各桶中找到。
// claim_range 只取窗口内空闲的交集，允许有缺口，输出按桶追加。
// shutdown 不清空各桶，容器的生命周期随分配器对象结束。
#ifndef CEPH_OS_BLUESTORE_STUPIDALLOCATOR_H
#define CEPH_OS_BLUESTORE_STUPIDALLOCATOR_H

#include <mutex>

#include "Allocator.h"
#include "AllocatorBase.h"
#include "include/btree_map.h"
#include "include/interval_set.h"
#include "os/bluestore/bluestore_types.h"
#include "include/mempool.h"
#include "common/ceph_mutex.h"

class StupidAllocator : public AllocatorBase, public AllocatorPerf {
  CephContext* cct;
  ceph::mutex lock = ceph::make_mutex("StupidAllocator::lock");

  int64_t num_free;     ///< total bytes in freelist

  template <typename K, typename V> using allocator_t =
    mempool::bluestore_alloc::pool_allocator<std::pair<const K, V>>;
  template <typename K, typename V> using btree_map_t =
    btree::btree_map<K, V, std::less<K>, allocator_t<K, V>>;
  using interval_set_t = interval_set<uint64_t, btree_map_t>;
  std::vector<interval_set_t> free;  ///< leading-edge copy

  uint64_t last_alloc = 0;

  unsigned _choose_bin(uint64_t len);
  void _insert_free(uint64_t offset, uint64_t len);

public:
  StupidAllocator(CephContext* cct,
                  int64_t size,
                  int64_t block_size,
		  std::string_view name);
  ~StupidAllocator() override;
  const char* get_type() const override
  {
    return "stupid";
  }

  int64_t allocate(
    uint64_t want_size, uint64_t alloc_unit, uint64_t max_alloc_size,
    int64_t hint, PExtentVector *extents) override;

  int64_t allocate_int(
    uint64_t want_size, uint64_t alloc_unit, int64_t hint,
    uint64_t *offset, uint32_t *length);

  void release(
    const interval_set<uint64_t>& release_set) override;

  uint64_t get_free() override;
  double get_fragmentation() override;

  void dump() override;
  void foreach(std::function<void(uint64_t offset, uint64_t length)> notify) override;
  uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) override;

  void init_add_free(uint64_t offset, uint64_t length) override;
  void init_rm_free(uint64_t offset, uint64_t length) override;

  int64_t claim_range(uint64_t offset, uint64_t length,
                       PExtentVector *extents) override;
  void shutdown() override;
};

#endif
