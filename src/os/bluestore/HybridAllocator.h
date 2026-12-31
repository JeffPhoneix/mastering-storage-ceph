// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <mutex>

#include "AvlAllocator.h"
#include "Btree2Allocator.h"
#include "BitmapAllocator.h"

// 复用主分配器的区间树，以按需创建的位图保存迁出的空闲范围。
template <typename PrimaryAllocator>
class HybridAllocatorBase : public PrimaryAllocator {
  // 混合对象独占后备位图，首次迁出之前为空。
  std::unique_ptr<BitmapAllocator> bmap_alloc;
public:
  // 设备容量、块大小和内存预算先交给主分配器。
  HybridAllocatorBase(CephContext* cct, int64_t device_size, int64_t _block_size,
                      uint64_t max_mem,
	              std::string_view name) :
      PrimaryAllocator(cct, device_size, _block_size, max_mem, name) {
  }
  // 后备位图随成员销毁，主树由基类析构清理。
  ~HybridAllocatorBase() = default;
  // 允许两个来源共同满足请求，返回实际分配的总字节数。
  int64_t allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector *extents) override;
  // 保留主层释放重载，入树时再经虚调用处理位图邻段。
  using PrimaryAllocator::release;
  // 查询两层合计空闲量，未建位图时只计算主层。
  uint64_t get_free() override {
    // 持主锁避免在跨层迁移的扣账和入账之间取数。
    std::lock_guard l(PrimaryAllocator::get_lock());
    return (bmap_alloc ? bmap_alloc->get_free() : 0) +
      PrimaryAllocator::_get_free();
  }

  // 依据各层空闲字节占比合成碎片率。
  double get_fragmentation() override {
    // 取主锁后再查询位图，使主树结构与迁出状态一致。
    std::lock_guard l(PrimaryAllocator::get_lock());
    // 先取得主层估值，位图无余额时直接沿用。
    auto f = PrimaryAllocator::_get_fragmentation();
    // 位图尚未创建也视作没有后备空间。
    auto bmap_free = bmap_alloc ? bmap_alloc->get_free() : 0;
    // 有后备空间才需要计算两层权重。
    if (bmap_free) {
      auto _free = PrimaryAllocator::_get_free() + bmap_free;
      // 位图用自身的块分布估算碎片率。
      auto bf = bmap_alloc->get_fragmentation();

      // 以字节数加权，避免小容量一侧与大容量一侧等权。
      f = f * PrimaryAllocator::_get_free() / _free + bf * bmap_free / _free;
    }
    return f;
  }

  void dump() override;

  // 在主锁内依次遍历两层，回调顺序不保证按地址排列。
  void foreach(
      std::function<void(uint64_t, uint64_t)> notify) override {
    // 遍历期间禁止树与位图互相迁移区间。
    std::lock_guard l(PrimaryAllocator::get_lock());
    // 主层使用内部接口避免重复取得主锁。
    PrimaryAllocator::_foreach(notify);
    // 已建位图还需枚举其中独立保存的空闲段。
    if (bmap_alloc) {
      bmap_alloc->foreach(notify);
    }
  }
  // 初始化扣除允许横跨两层，要求缺口能由位图补齐。
  void init_rm_free(uint64_t offset, uint64_t length) override;
  // 只领取两层中实际空闲的交集，结果按来源追加。
  int64_t claim_range(uint64_t offset, uint64_t length,
                      PExtentVector *extents) override;

  // 同步扩大两层的设备地址上界。
  void expand(int64_t new_size) override {
    // 复用主锁，避免扩容同时首次按旧容量创建位图。
    std::lock_guard l(PrimaryAllocator::get_lock());
    // 先保存旧容量以拒绝缩容。
    int64_t old_size = PrimaryAllocator::get_capacity();
    ceph_assert(new_size >= old_size);

    // 容量没有变化时两层都无需调整。
    if (new_size == old_size) {
      return;
    }

    // 主层先更新容量，未来新建位图会沿用新值。
    PrimaryAllocator::expand(new_size);
    // 已存在的后备位图也必须能表示新增地址。
    if (bmap_alloc) {
      bmap_alloc->expand(new_size);
    }
  }

  // 在主层空闲段之间查询位图，按地址分页返回。
  uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) override;
  // 关闭时一并释放主层索引和可选位图。
  void shutdown() override {
    // 持主锁阻止普通分配与跨层清理交错。
    std::lock_guard l(PrimaryAllocator::get_lock());
    // 调用内部清理函数，避免再次获取主锁。
    PrimaryAllocator::_shutdown();
    // 释放后备对象并把所有权指针恢复为空。
    if (bmap_alloc) {
      bmap_alloc.reset();
    }
  }

protected:
  // intended primarily for UT
  // 借出可修改的后备指针，尚未迁出时可为空。
  BitmapAllocator* get_bmap() {
    return bmap_alloc.get();
  }
  // 只读访问不触发位图创建，也不延长其生命周期。
  const BitmapAllocator* get_bmap() const {
    return bmap_alloc.get();
  }
private:
  // 将主树放弃的半开区间交给位图管理。
  void _spillover_range(uint64_t start, uint64_t end) override;
  // 供主树搜索到小段侧边界时尝试后备分配。
  uint64_t _spillover_allocate(uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector* extents) override;

  // Allocates up to 'want' bytes from primary or secondary allocator.
  // Returns:
  // 0 (and unmDodified extents) if error occurred or nothing
  //     has been allocated. 'extents' vector remains unmodified
  // amount of allocated bytes (<= want) if something has been allocated,
  //  'extents' vector gets new extents, existing ones are preserved.
  // 首参为真选主层，负值时归还本次新增段并恢复向量长度。
  uint64_t _allocate_or_rollback(bool primary,
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector* extents);

  // 提供位图空闲字节数给主层的选段策略。
  uint64_t _get_spilled_over() const override {
    return bmap_alloc ? bmap_alloc->get_free() : 0;
  }

  // called when extent to be released/marked free
  // 归还前先把位图中连续的左右邻段收回，扩大可合并范围。
  void _add_to_tree(uint64_t start, uint64_t size) override {
    // 没有位图时可直接交给主树。
    if (bmap_alloc) {
      // 从位图扣除紧靠左端的空闲字节，避免两层同时持有。
      uint64_t head = bmap_alloc->claim_free_to_left(start);
      // 右侧从原段排他终点起算，尚未改变左端。
      uint64_t tail = bmap_alloc->claim_free_to_right(start + size);
      // 左扩不得越过设备起点。
      ceph_assert(head <= start);
      // 同时调整起点和长度，使新区间覆盖原段和两侧邻段。
      start -= head;
      size += head + tail;
    }
    // 限定调用基类合并，最终仍可能按预算迁回位图。
    PrimaryAllocator::_add_to_tree(start, size);
  }
};

// 以平衡树作为主层，沿用通用混合策略。
class HybridAvlAllocator : public HybridAllocatorBase<AvlAllocator> {
public:
  // 将设备参数和内存上限传入平衡树构造路径。
  HybridAvlAllocator(CephContext* cct, int64_t device_size, int64_t _block_size,
    uint64_t max_mem,
    std::string_view name) :
    HybridAllocatorBase<AvlAllocator>(cct,
      device_size, _block_size, max_mem, name) {
  }
  // 对应工厂配置中的混合平衡树类型。
  const char* get_type() const override;
};


// 在分桶树与后备位图之外保留缓存快路径。
class HybridBtree2Allocator : public HybridAllocatorBase<Btree2Allocator>
{
public:
  // 先由模板初始化主树，再应用配置中的大段权重。
  HybridBtree2Allocator(CephContext* cct,
    int64_t device_size,
    int64_t _block_size,
    uint64_t max_mem,
    double weight_factor,
    std::string_view name) :
      HybridAllocatorBase<Btree2Allocator>(cct,
					  device_size,
					  _block_size,
					  max_mem,
					  name) {
    // 覆盖主树委托构造时设定的默认倍率。
    set_weight_factor(weight_factor);
  }
  // 对应工厂中的混合分桶树类型名。
  const char* get_type() const override;

  // 整笔命中缓存时无需进入通用混合分配。
  int64_t allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector* extents) override;
  // 缓存未接收的区间才进入主树合并路径。
  void release(const release_set_t& release_set) override;
};
