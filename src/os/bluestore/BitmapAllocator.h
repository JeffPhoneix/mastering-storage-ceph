// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_BITMAPFASTALLOCATOR_H
#define CEPH_OS_BLUESTORE_BITMAPFASTALLOCATOR_H

#include <mutex>

#include "Allocator.h"
#include "AllocatorBase.h"
#include "os/bluestore/bluestore_types.h"
#include "fastbmap_allocator_impl.h"
#include "include/mempool.h"
#include "common/debug.h"

// 将分配器的字节接口接到多级内存位图，也可作为混合树的备用空间索引。
class BitmapAllocator : public AllocatorBase,
  public AllocatorLevel02<AllocatorLevel01Loose> {
  // 借用设备所属上下文，底层位图也使用同一上下文。
  CephContext* cct;
  // 串行化读取旧容量和扩展各层的整个过程，位图数据另由底层锁保护。
  ceph::mutex expand_lock = ceph::make_mutex("BitmapAllocator::expand_lock");
public:
  // 按设备容量预建索引，初始没有可交付的空闲块。
  BitmapAllocator(CephContext* _cct, int64_t capacity, int64_t alloc_unit,
		  std::string_view name);
  // 析构前重置搜索位置，位图存储随基类成员销毁。
  ~BitmapAllocator() override
  {
    shutdown();
  }

  // 返回工厂选择多级内存位图时使用的类型名。
  const char* get_type() const override
  {
    return "bitmap";
  }
  // 从提示附近按请求单位取段，返回实际取得的字节数。
  int64_t allocate(
    uint64_t want_size, uint64_t alloc_unit, uint64_t max_alloc_size,
    int64_t hint, PExtentVector *extents) override;

  // 在底层锁内批量恢复各层空闲标志和可用字节数。
  void release(
    const interval_set<uint64_t>& release_set) override;

  // 保留向量重载，允许混合分配器直接退回物理段。
  using Allocator::release;

  // 在位图锁内读取可用字节计数，不扫描各级摘要。
  uint64_t get_free() override
  {
    return get_available();
  }

  void dump() override;
  // 全量扫描时由底层持锁把块号和块数转换为字节后回调。
  void foreach(
    std::function<void(uint64_t offset, uint64_t length)> notify) override
  {
    foreach_internal(notify);
  }
  // 窗口和续扫位置都使用字节，数量上限只约束本批段数。
  uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) override;
  // 返回有空闲块的一级条目中仅部分空闲的比例。
  double get_fragmentation() override
  {
    return get_fragmentation_internal();
  }

  // 只取出窗口内原本空闲的块，并将对应物理段追加给调用者。
  int64_t claim_range(uint64_t offset, uint64_t length,
                       PExtentVector *extents) override;

  // 将外部确认可用的完整基础块加入位图。
  void init_add_free(uint64_t offset, uint64_t length) override;
  // 从初始化的空闲位图扣除已知占用的完整基础块。
  void init_rm_free(uint64_t offset, uint64_t length) override;

  // 扩充位图覆盖范围，新增空间仍需显式导入。
  void expand(int64_t new_size) override;

  // 重置续搜位置，调用前应停止并发分配。
  void shutdown() override;
};

#endif
