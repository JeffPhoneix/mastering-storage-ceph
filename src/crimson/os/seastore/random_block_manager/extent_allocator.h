// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "include/interval_set.h"

namespace crimson::os::seastore {

// 分配器只管理分片内的日志外空间，地址和长度均以设备字节计。
class ExtentAllocator {
public:
  /**
   * alloc_extent
   *
   * Allocate continous region as much as given size.
   * Note that the inital state of extent is RESERVED after alloc_extent().
   * see rbm_extent_state_t in random_block_manager.h
   *
   * @param size
   * @return nullopt or the address range (rbm_abs_addr, len)
   */
  // 单段请求必须完整满足，失败时不交出部分区间。
  virtual std::optional<interval_set<rbm_abs_addr>> alloc_extent(
    size_t size) = 0;

  /**
   * alloc_extents
   *
   * Allocate regions for the given size. A continuous region is returned
   * if possible.
   *
   */
  // 提示地址只影响选址，允许用多个区间凑足请求。
  virtual std::optional<interval_set<rbm_abs_addr>> alloc_extents(
    size_t size, rbm_abs_addr hint) = 0;

  /**
   * free_extent
   *
   * free given region
   *
   * @param rbm_abs_addr
   * @param size
   */
  // 归还已占用或尚未确认的区间，调用方须避免重复释放。
  virtual void free_extent(rbm_abs_addr addr, size_t size) = 0;
  /**
   * mark_extent_used
   *
   * This marks given region as used without alloc_extent.
   *
   * @param rbm_abs_addr
   * @param size
   */
  // 恢复时按已知地址扣除存活区间，无需重新选址。
  virtual void mark_extent_used(rbm_abs_addr addr, size_t size) = 0;
  /**
   * init 
   *
   * Initialize the address space the ExtentAllocator will manage
   *
   * @param start address (rbm_abs_addr)
   * @param total size
   * @param block size
   */
  // 传入数据区首地址、总字节数和分配对齐粒度。
  virtual void init(rbm_abs_addr addr, size_t size, size_t b_size) = 0;
  // 可用总量包含分散的空洞，不能据此判断连续分配能否成功。
  virtual uint64_t get_available_size() const = 0;
  // 返回一次选段的长度上限。
  virtual uint64_t get_max_alloc_size() const = 0;
  // 管理器关闭设备前先清理内存索引。
  virtual void close() = 0;
  /**
   * complete_allocation
   *
   * This changes this extent state from RESERVED to ALLOCATED
   *
   * @param start address
   * @param size
   */
  // 确认已扣除的预留空间，不再扣减空闲字节。
  virtual void complete_allocation(rbm_abs_addr start, size_t size) = 0;
  // 按整个查询范围判断状态，区分预留依赖实现的跟踪能力。
  virtual rbm_extent_state_t get_extent_state(rbm_abs_addr addr, size_t size) = 0;
  // 允许管理器通过基类指针销毁具体分配器。
  virtual ~ExtentAllocator() {}
};
// 每个管理器独占自己的分配器。
using ExtentAllocatorRef = std::unique_ptr<ExtentAllocator>;


}
