// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <linux/blkzoned.h>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/reactor.hh>

#include "crimson/common/layout.h"

#include "crimson/os/seastore/segment_manager.h"

#include "include/uuid.h"

namespace crimson::os::seastore::segment_manager::zbd {

  // 写请求把设备异常和短写统一报告为输入输出错误。
  using write_ertr = crimson::errorator<crimson::ct_error::input_output_error>;
  // 底层读只报告输入输出错误，段边界由管理器检查。
  using read_ertr = crimson::errorator<crimson::ct_error::input_output_error>;

  // 分区控制命令作用于按扇区描述的完整区间。
  enum class zone_op {
    // 显式打开分区以供顺序追加。
    OPEN,
    // 结束本轮写入，剩余容量不再用于追加。
    FINISH,
    // 关闭分区仍可再次打开，段封尾路径使用完成命令。
    CLOSE,
    // 将分区重置到可重新写入的起点。
    RESET,
  };

  class ZBDSegmentManager;

  // 用句柄内的写指针约束顺序写分区上的追加位置。
  class ZBDSegment final : public Segment {
  public:
    // 管理器完成打开命令后才绑定对应段号。
    ZBDSegment(ZBDSegmentManager &man, segment_id_t i) : manager(man), id(i){};

    // 上层据此构造带设备号的段地址。
    segment_id_t get_segment_id() const override { return id; }
    // 可写上限由分区容量决定，可能小于物理跨度。
    segment_off_t get_write_capacity() const override;
    // 返回已预留的写入末端，不查询硬件写指针。
    segment_off_t get_write_ptr() const override { return write_pointer; }
    // 等待分区完成命令结束本段写入。
    close_ertr::future<> close() override;
    // 仅允许从当前写指针连续追加。
    write_ertr::future<> write(segment_off_t offset, ceph::bufferlist bl) override;
    // 写零填满到目标偏移的空隙，供段尾定位使用。
    write_ertr::future<> advance_wp(segment_off_t offset) override;

    // 析构不会向设备发送分区命令。
    ~ZBDSegment() {}
  private:
    friend class ZBDSegmentManager;
    // 借用所属管理器的布局和设备句柄。
    ZBDSegmentManager &manager;
    // 段身份固定，设备内编号用于定位分区。
    const segment_id_t id;
    // 从零开始按字节计，提交数据前即推进。
    segment_off_t write_pointer = 0;
    // 将空隙拆成有大小上限的连续写请求。
    write_ertr::future<> write_padding_bytes(size_t padding_bytes);
  };

  // 用内核分区命令管理段的打开、封尾和复用。
  class ZBDSegmentManager final : public SegmentManager {
  // interfaces used by Device
  public:
    // 按逻辑分片数确定每核创建的实例数。
    seastar::future<> start(uint32_t shard_nums) override;

    // 等待所有核的管理器组停止。
    seastar::future<> stop() override;

    // 按核内存储索引借用设备实例。
    Device& get_sharded_device(store_index_t store_index = 0) override;

    // 在各实例上读取共享布局，拒绝配置了 SPDK 的挂载。
    mount_ret mount() override;
    // 主实例重置设备并写布局，其余实例读回核对。
    mkfs_ret mkfs(device_config_t meta) override;

    // 保留路径、设备身份和核内索引，延后打开文件。
    ZBDSegmentManager(
      const std::string &path,
      device_type_t dtype,
      device_id_t id,
      store_index_t store_index = 0)
    : SegmentManager(path, dtype, id),
      store_index(store_index) {}

    // 异步设备关闭由显式接口承担。
    ~ZBDSegmentManager() override = default;

  //interfaces used by each shard device
  public:
    // 只有打开分区成功才返回新段引用。
    open_ertr::future<SegmentRef> open(segment_id_t id) override;
    // 关闭本实例的文件句柄，无需逐段执行完成命令。
    close_ertr::future<> close() override;

    // 对整段执行重置，供清理器重新分配。
    release_ertr::future<> release(segment_id_t id) override;

    // 读取范围限于单段的有效容量。
    read_ertr::future<> read(
      paddr_t addr, 
      size_t len, 
      ceph::bufferptr &out) override;

    // 所有目标合计不得超出当前段可用区。
    read_ertr::future<> readv(
      paddr_t addr,
      std::vector<bufferptr> ptrs) override;

    // 从磁盘元数据探测格式化时的分片数。
    read_ertr::future<uint32_t> get_shard_nums() override;

    // 只计分配到本分片的有效容量，排除各分区不可写尾部。
    size_t get_available_size() const override {
      return shard_info.size;
    };

    // 返回构造对齐请求所用的设备块长。
    extent_len_t get_block_size() const override {
      return metadata.block_size;
    };

    // 向分配器报告可用长度，物理寻址另用完整跨度。
    segment_off_t get_segment_size() const override {
      return metadata.segment_capacity;
    };

    // 返回设备配置中保存的存储元数据。
    const seastore_meta_t &get_meta() const {
      return metadata.config.meta;
    };

    // 借用本地元数据中的缓存设备集合。
    device_set_t& get_cache_devices() override;
    // 借用本地元数据中的数据设备集合。
    device_set_t& get_data_devices() override;

    // 返回设备规格的识别值。
    magic_t get_magic() const override;

    // 低层接口按物理地址写入，顺序约束由段句柄检查。
    Segment::write_ertr::future<> segment_write(
    paddr_t addr,
    ceph::bufferlist bl,
    bool ignore_check=false);

  private:
    friend class ZBDSegment;
    // 当前分片的首段位置、段数和可用字节数。
    device_shard_info_t shard_info;
    // 设备级布局分别记录分区跨度与可写容量。
    device_superblock_t metadata;
    // 本实例持有的文件用于数据传输和分区控制。
    seastar::file device;
    // 格式化查询使用同名局部参数，此成员未参与布局计算。
    uint32_t nr_zones;

    struct effort_t {
      uint64_t num = 0;
      uint64_t bytes = 0;

      void increment(uint64_t read_bytes) {
        ++num;
        bytes += read_bytes;
      }
    };

    struct zbd_sm_stats {
      effort_t data_read = {};
      effort_t data_write = {};
      effort_t metadata_write = {};
      uint64_t opened_segments = 0;
      uint64_t closed_segments = 0;
      uint64_t closed_segments_unused_bytes = 0;
      uint64_t released_segments = 0;

      void reset() {
	*this = zbd_sm_stats{};
      }
    } stats;

    void register_metrics(store_index_t store_index);
    seastar::metrics::metric_group metrics;

    // 按完整物理跨度结束分区，不以软件写指针截短范围。
    Segment::close_ertr::future<> segment_close(
      segment_id_t id, segment_off_t write_pointer);

    // 跨段寻址必须计入每个分区末尾不可写的空间。
    uint64_t get_offset(paddr_t addr) {
      auto& seg_addr = addr.as_seg_paddr();
      // 从分片首段起按物理段长定位，再加段内字节偏移。
      return (shard_info.first_segment_offset +
	      (seg_addr.get_segment_id().device_segment_id() * 
	       metadata.segment_size)) + seg_addr.get_segment_off();
    }
  private:
    // shard 0 mkfs
    // 探测分区几何参数并写入共享超级块。
    mkfs_ret primary_mkfs(device_config_t meta);
    // all shards mkfs
    // 各实例读回布局，避免再次重置设备。
    mkfs_ret shard_mkfs();

    // 从核号和核内索引还原逻辑分片号。
    mount_ret shard_mount();

    // 启动时传入的逻辑分片总数。
    uint32_t device_shard_nums = 0;
    // 本实例在当前核的管理器数组中的位置。
    store_index_t store_index = 0;
    // 挂载发现逻辑编号越界时置为无效。
    bool shard_status = true;

    // 按执行核组织设备实例，每核可承载多个存储分片。
    seastar::sharded<MultiShardDevices<ZBDSegmentManager>> shard_devices;
  };

}

