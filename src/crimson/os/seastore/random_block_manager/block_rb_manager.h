// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "crimson/os/seastore/seastore_types.h"
#include "include/buffer_fwd.h"
#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/transaction.h"
#include "rbm_device.h"
#include "crimson/os/seastore/random_block_manager.h"

#include "crimson/common/layout.h"
#include "include/buffer.h"
#include "include/uuid.h"
#include "avlallocator.h"


namespace crimson::os::seastore {

// 设备抽象提供分片布局和底层读写。
using RBMDevice = random_block_device::RBMDevice;
// 设备所有权可由独占指针持有，管理器自身只借用设备。
using RBMDeviceRef = std::unique_ptr<RBMDevice>;

device_spec_t get_rbm_ephemeral_device_spec(device_id_t);
device_config_t get_rbm_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device);

// 在随机块物理地址与本分片的字节区间之间转换。
class BlockRBManager final : public RandomBlockManager {
public:
  /*
   * Ondisk layout (TODO)
   *
   * -------------------------------------------------------------------------------
   * | 23B magic | 37B null padding | DENC-encoded superblock header | data blocks |
   * |           |                  | header (device_superblock_t)   |             |
   * -------------------------------------------------------------------------------
   */

  // 调用方保持读缓冲有效至异步读取结束。
  read_ertr::future<> read(paddr_t addr, bufferptr &buffer) override;
  // 写入按值接管缓冲引用，越过分片边界会返回范围错误。
  write_ertr::future<> write(paddr_t addr, bufferptr buf) override;
  // 在设备布局就绪后初始化日志外空间。
  open_ertr::future<> open() override;
  // 清理分配器并等待设备关闭。
  close_ertr::future<> close() override;

  /*
   * alloc_extent
   *
   * The role of this function is to find out free blocks the transaction requires.
   * To do so, alloc_extent() looks into both in-memory allocator
   * and freebitmap blocks.
   *
   */
  // 当前实现只查内存分配器，无法连续满足时返回空物理地址。
  paddr_t alloc_extent(size_t size) override; // allocator, return blocks

  // 允许按提示分段选址，失败以空列表表示。
  allocate_ret_bare alloc_extents(
    size_t size, paddr_t hint) override; // allocator, return blocks

  // 确认此前预留的范围，不能再次扣除容量。
  void complete_allocation(paddr_t addr, size_t size) override;

  // 数据区从本分片日志预留空间之后开始。
  size_t get_start_rbm_addr() const {
    return device->get_shard_journal_start() + device->get_journal_size();
  }
  // 用分片尾后地址减去数据起点，排除日志占用。
  size_t get_size() const override {
    return device->get_shard_end() - get_start_rbm_addr();
  };
  // 对齐粒度沿用设备块字节数。
  extent_len_t get_block_size() const override { return device->get_block_size(); }

  // 借用分片设备，事务管理器工厂用测试标志决定是否单独跟踪预留。
  BlockRBManager(RBMDevice * device, std::string path, bool detailed)
    : device(device), path(path) {
    // 每个管理器独立维护本分片的空闲索引。
    allocator.reset(new AvlAllocator(detailed));
  }

  // 绝对字节地址重载会把分散缓冲复制到设备缓冲。
  write_ertr::future<> write(rbm_abs_addr addr, bufferlist &bl);

  // 生成物理地址时使用底层设备编号。
  device_id_t get_device_id() const override {
    assert(device);
    return device->get_device_id();
  }

  // Allocator view; 0 until the allocator is initialized.
  // 分配器按字节记账，对外换算为完整块数。
  uint64_t get_free_blocks() const override { 
    assert(device);
    return allocator ? (allocator->get_available_size() / get_block_size()) : 0;
  }
  // 元数据引用的有效期取决于设备。
  const seastore_meta_t &get_meta() const override {
    return device->get_meta();
  }
  // 返回借用指针，不移交设备所有权。
  RBMDevice* get_device() {
    return device;
  }

  // 恢复时把已知存活的物理范围从空闲树扣除。
  void mark_space_used(paddr_t paddr, size_t len) override {
    assert(allocator);
    // 去掉设备编号后按绝对字节偏移核实数据区上下界。
    rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
    assert(addr >= get_start_rbm_addr() &&
	   addr + len <= device->get_shard_end());
    // 直接登记占用，无需走新分配的预留阶段。
    allocator->mark_extent_used(addr, len);
  }

  // 提交收尾时归还退役区间或已失效的预分配区间。
  void mark_space_free(paddr_t paddr, size_t len) override {
    assert(allocator);
    // 地址转换后仍需排除日志区和相邻分片。
    rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
    assert(addr >= get_start_rbm_addr() &&
	   addr + len <= device->get_shard_end());
    // 合并空闲段并恢复可分配容量。
    allocator->free_extent(addr, len);
  }

  // 向清理器提供带设备号的数据区下界，用于排除日志地址。
  paddr_t get_start() override {
    return convert_abs_addr_to_paddr(
      get_start_rbm_addr(),
      device->get_device_id());
  }

  // 只允许查询该管理器负责的数据区。
  rbm_extent_state_t get_extent_state(paddr_t paddr, size_t size) override {
    assert(allocator);
    // 用设备偏移和请求长度检查整个区间。
    rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
    assert(addr >= get_start_rbm_addr() &&
	   addr + size <= device->get_shard_end());
    // 预留是否单独可见由分配器的详细模式决定。
    return allocator->get_extent_state(addr, size);
  }

  // 返回本分片为日志保留的字节数。
  size_t get_journal_size() const override {
    return device->get_journal_size();
  }

  // 按缓冲长度验证分片边界，范围包含分片内的日志区。
  bool check_valid_range(rbm_abs_addr paddr, bufferptr &bptr);

#ifdef UNIT_TESTS_BUILT
  void prefill_fragmented_device() override;
#endif

private:
  /*
   * this contains the number of bitmap blocks, free blocks and
   * rbm specific information
   */
  // 独占内存分配器，负责日志外空间的预留和回收。
  ExtentAllocatorRef allocator;
  // 设备由外层持有，异步读写期间必须保持有效。
  RBMDevice * device;
  // 保存构造时传入的路径，打开时直接使用已有设备。
  std::string path;
  // 预留的多流标识，当前写入路径未使用。
  int stream_id; // for multi-stream
};
// 管理器可由设备组独占持有。
using BlockRBManagerRef = std::unique_ptr<BlockRBManager>;

}
