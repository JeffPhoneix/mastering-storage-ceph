// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/reactor.hh>

#include "crimson/common/layout.h"

#include "crimson/os/seastore/block_io_driver.h"
#include "crimson/os/seastore/seastore_dma_alloc.h"
#include "crimson/os/seastore/segment_manager.h"

namespace crimson::os::seastore::segment_manager::block {

// 状态表写出只向调用方暴露设备输入输出错误。
using write_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;
// 读表使用相同错误集合，段号检查由上层负责。
using read_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;

/**
 * SegmentStateTracker
 *
 * Tracks lifecycle state of each segment using space at the beginning
 * of the drive.
 */
// 用每段一个字节的表模拟普通块设备缺少的分区状态。
class SegmentStateTracker {
  // 表项编码来自段接口的生命周期枚举。
  using segment_state_t = Segment::segment_state_t;

  // 对齐缓冲区同时承载当前内存状态和整表读写数据。
  bufferptr bptr;

  // 以无符号字节为槽位，段序号直接用作下标。
  using L = absl::container_internal::Layout<uint8_t>;
  // 布局长度包含末块对齐产生的填充。
  const L layout;

public:
  // 根据段数计算能整块读写的表长度，单位为字节。
  static size_t get_raw_size(size_t segments, size_t block_size) {
    return p2roundup(segments, block_size);
  }

  // 按对齐后的实际长度建立布局，供格式化和挂载共用。
  SegmentStateTracker(size_t segments, size_t block_size)
    : bptr(alloc_dma_or_page_aligned(get_raw_size(segments, block_size))),
      layout(bptr.length())
  {
    // 新建时连同填充位一起置空，挂载时再读盘覆盖。
    ::memset(
      bptr.c_str(),
      static_cast<char>(segment_state_t::EMPTY),
      bptr.length());
  }

  // 计量一次整表传输的字节数。
  size_t get_size() const {
    return bptr.length();
  }

  // 每字节恰好一项，容量可能大于分片实际段数。
  size_t get_capacity() const {
    return bptr.length();
  }

  // 按设备内段序号读取当前内存状态。
  segment_state_t get(device_segment_id_t offset) const {
    // 此断言仅保护缓冲区，不能排除末尾的填充槽。
    assert(offset < get_capacity());
    return static_cast<segment_state_t>(
      layout.template Pointer<0>(
	bptr.c_str())[offset]);
  }

  // 更新单个内存槽，调用者另行发起整表写出。
  void set(device_segment_id_t offset, segment_state_t state) {
    // 下标按槽位计，写入时将枚举收窄为一个字节。
    assert(offset < get_capacity());
    layout.template Pointer<0>(bptr.c_str())[offset] =
      static_cast<uint8_t>(state);
  }

  // 从给定设备字节偏移起写回整张分片表。
  write_ertr::future<> write_out(
    device_id_t device_id,
    BlockIODriver &driver,
    uint64_t offset);

  // 用指定位置的磁盘内容覆盖初始化时的空表。
  read_ertr::future<> read_in(
    device_id_t device_id,
    BlockIODriver &driver,
    uint64_t offset);
};

class BlockSegmentManager;
// 段句柄记录顺序写边界，管理器负责实际设备访问。
class BlockSegment final : public Segment {
  friend class BlockSegmentManager;
  // 所有段共享所属分片的驱动和状态表。
  BlockSegmentManager &manager;
  // 设备号用于路由，设备内段号用于定位。
  const segment_id_t id;
  // 下次允许写入的最小字节偏移，提交前即会推进。
  segment_off_t write_pointer = 0;
public:
  // 由管理器在打开状态写出成功后构造。
  BlockSegment(BlockSegmentManager &manager, segment_id_t id);

  // 供分配器构造段头和后续物理地址。
  segment_id_t get_segment_id() const override { return id; }
  // 整个逻辑段都可用于写入。
  segment_off_t get_write_capacity() const override;
  // 返回已预留到的位置，不能用作完成通知。
  segment_off_t get_write_ptr() const override { return write_pointer; }
  // 将段尾位置交给管理器并等待关闭状态写出。
  close_ertr::future<> close() override;
  // 允许向前跳写，起点和长度都须按块对齐。
  write_ertr::future<> write(segment_off_t offset, ceph::bufferlist bl) override;
  // 普通块设备无需为跳过的区间补写数据。
  write_ertr::future<> advance_wp(segment_off_t offset) override;

  // 释放引用不会自动发起关段操作。
  ~BlockSegment() {}
};

/**
 * BlockSegmentManager
 *
 * Implements SegmentManager on a conventional block device.
 * SegmentStateTracker uses space at the start of the device to store
 * state analagous to that of the segments of a zns device.
 */
// 每个有效存储分片管理独立的数据区和状态表。
class BlockSegmentManager final : public SegmentManager {
// interfaces used by Device
public:
  // 按设备分片数为每个执行核创建本地实例。
  seastar::future<> start(uint32_t shard_nums) override;

  // 等待各核上的设备服务停止。
  seastar::future<> stop() override;

  // 按本核内的存储索引借用对应设备。
  Device& get_sharded_device(store_index_t store_index = 0) override;

  // 挂载所有实例并封闭上次遗留的打开段。
  mount_ret mount() override;

  // 先建立共享超级块，再初始化各分片状态。
  mkfs_ret mkfs(device_config_t) override;
// interfaces used by each shard device
public:
  // 关闭当前实例的驱动，区别于关闭单个段。
  close_ertr::future<> close();

  // 记录设备身份和核内索引，实际打开驱动留到访问时。
  BlockSegmentManager(
    const std::string &path,
    device_type_t dtype,
    device_id_t id,
    store_index_t store_index = 0)
  : SegmentManager(path, dtype, id),
    store_index(store_index) {
    // 格式化前以构造参数核对传入的设备类型。
    superblock.config.spec.dtype = dtype;
  }

  // 异步关闭驱动需通过显式关闭接口完成。
  ~BlockSegmentManager();

  // 驱动就绪时遵循其内存要求，否则退回页对齐分配。
  ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(
    size_t len) final {
    return driver ? driver->alloc_io_buffer(len) : ceph::buffer::create_page_aligned(len);
  }

  // 只向空段发放新句柄，等待状态写出成功才返回。
  open_ertr::future<SegmentRef> open(segment_id_t id) override;

  // 仅将已关闭段改为空闲，不擦除数据区。
  release_ertr::future<> release(segment_id_t id) override;

  // 读取段内连续区间，空段返回不存在。
  read_ertr::future<> read(
    paddr_t addr,
    size_t len,
    ceph::bufferptr &out) override;

  // 用所有目标长度之和检查同一段的读边界。
  read_ertr::future<> readv(
    paddr_t addr, std::vector<bufferptr> vecs) override;

  // 探测磁盘记录的分片数，供启动时分配实例。
  read_ertr::future<uint32_t> get_shard_nums() override;

  // 返回本分片数据区总字节数，已扣除元数据空间。
  size_t get_available_size() const override {
    return shard_info.size;
  }
  // 读写对齐以超级块中的设备块长为准。
  extent_len_t get_block_size() const {
    return superblock.block_size;
  }
  // 段长同时决定段地址步长和单段容量。
  segment_off_t get_segment_size() const {
    return superblock.segment_size;
  }

  // 返回磁盘配置中的缓存设备集合引用。
  device_set_t& get_cache_devices() override {
    return superblock.config.cache_devices;
  }
  // 数据设备集合由当前实例的超级块副本持有。
  device_set_t& get_data_devices() override {
    return superblock.config.data_devices;
  }
  // public so tests can bypass segment interface when simpler
  // 低层写入不查询状态表，调用者负责确保段可写。
  Segment::write_ertr::future<> segment_write(
    paddr_t addr,
    ceph::bufferlist bl,
    bool ignore_check=false);

  // 返回设备规格中的识别值，与超级块格式标记分开。
  magic_t get_magic() const override {
    return superblock.config.spec.magic;
  }

private:
  friend class BlockSegment;
  // 通过统一状态枚举解释表中的单字节编码。
  using segment_state_t = Segment::segment_state_t;

  struct effort_t {
    uint64_t num = 0;
    uint64_t bytes = 0;

    void increment(uint64_t read_bytes) {
      ++num;
      bytes += read_bytes;
    }
  };

  struct {
    effort_t data_read;
    effort_t data_write;
    effort_t metadata_write;
    uint64_t opened_segments;
    uint64_t closed_segments;
    uint64_t closed_segments_unused_bytes;
    uint64_t released_segments;

    void reset() {
      data_read = {};
      data_write = {};
      metadata_write = {};
      opened_segments = 0;
      closed_segments = 0;
      closed_segments_unused_bytes = 0;
      released_segments = 0;
    }
  } stats;

  void register_metrics(store_index_t store_index);
  seastar::metrics::metric_group metrics;

  // 挂载读回或格式化创建的本分片状态表。
  std::unique_ptr<SegmentStateTracker> tracker;
  // 保存分片段数、状态表起点和数据起点等布局信息。
  device_shard_info_t shard_info;
  // 本地保存设备级布局及关联设备配置。
  device_superblock_t superblock;
  // 驱动由当前实例持有，负责地址换算后的实际读写。
  BlockIODriverRef driver;

  // 先跨过元数据和前序分片，再叠加本段起点及段内偏移。
  size_t get_offset(paddr_t addr) {
    auto& seg_addr = addr.as_seg_paddr();
    return shard_info.first_segment_offset +
      (seg_addr.get_segment_id().device_segment_id() * superblock.segment_size) +
      seg_addr.get_segment_off();
  }

  // 提供超级块中的存储身份，供上层生成段标识信息。
  const seastore_meta_t &get_meta() const {
    return superblock.config.meta;
  }

  // 本实现的状态读写走跟踪表，此向量未参与状态转换。
  std::vector<segment_state_t> segment_state;

  // 数据经驱动传输，此指针在本实现中未分配。
  char *buffer = nullptr;

  // 根据句柄写指针计算未用尾部并写出关闭状态。
  Segment::close_ertr::future<> segment_close(
      segment_id_t id, segment_off_t write_pointer);

private:
  // create the I/O driver for this shard and open the underlying device,
  // returning its detected {size, block_size}. Stores the driver in `driver`.
  // 创建并保存本实例的驱动，返回探测到的设备几何参数。
  access_ertr::future<seastar::stat_data> open_driver();

  // shard 0 mkfs
  // 由发起核的首个实例写入共享超级块。
  mkfs_ret primary_mkfs(device_config_t);
  // all shards mkfs
  // 从超级块确定本核状态表位置并写入空表。
  mkfs_ret shard_mkfs();
  // all shards mount
  // 按核号和核内索引选择磁盘分片并恢复段状态。
  mount_ret shard_mount();

  // 启动传入的逻辑分片总数，用于计算每核实例数。
  uint32_t device_shard_nums = 0;
  // 同一执行核上的实例序号，从零开始。
  store_index_t store_index = 0;
  // 挂载发现实例超过磁盘分片数时标为无效。
  bool shard_status = true;

  // 每核持有一组管理器，支持单核承载多个磁盘分片。
  seastar::sharded<MultiShardDevices<BlockSegmentManager>> shard_devices;
};

}
