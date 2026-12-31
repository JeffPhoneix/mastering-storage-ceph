// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "crimson/os/seastore/segment_manager.h"

#include "crimson/os/seastore/segment_manager/ephemeral.h"

namespace crimson::os::seastore::segment_manager {

// 段句柄借用管理器提供的映射和状态表。
class EphemeralSegmentManager;
// 工厂移交管理器的独占所有权。
using EphemeralSegmentManagerRef = std::unique_ptr<EphemeralSegmentManager>;

// 布局参数以字节计，初始化时再核对整除关系。
struct ephemeral_config_t {
  // 整个匿名映射的长度，零值不能用于建段。
  size_t size = 0;
  // 写入起点的对齐粒度，调用者须提供非零值。
  size_t block_size = 0;
  // 相邻段的间距也是单段可写容量。
  size_t segment_size = 0;

  // 构造时排除地址类型无法表示的布局。
  void validate() const {
    // 设备长度须为正且在设备偏移范围内。
    ceph_assert_always(size > 0);
    ceph_assert_always(size <= DEVICE_OFF_MAX);
    // 段长还受段内偏移类型限制。
    ceph_assert_always(segment_size > 0);
    ceph_assert_always(segment_size <= SEGMENT_OFF_MAX);
    // 至少容纳一段，段数须符合设备内段号限制。
    ceph_assert_always(size / segment_size > 0);
    ceph_assert_always(size / segment_size <= DEVICE_SEGMENT_ID_MAX);
  }
};

constexpr ephemeral_config_t DEFAULT_TEST_EPHEMERAL = {
  1 << 30,
  4 << 10,
  16 << 20
};

std::ostream &operator<<(std::ostream &, const ephemeral_config_t &);

EphemeralSegmentManagerRef create_test_ephemeral(
  device_id_t id,
  device_type_t dtype);

device_spec_t get_ephemeral_device_spec(
  device_id_t id, bool is_cache, bool is_cold);
device_config_t get_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device);

// 每次打开空段都生成一个访问共享映射的句柄。
class EphemeralSegment final : public Segment {
  friend class EphemeralSegmentManager;
  // 管理器须比借用它的段活得更久。
  EphemeralSegmentManager &manager;
  // 保留完整段号以构造分段地址。
  const segment_id_t id;
  // 初值为段首，写入和跳过空隙都不更新此值。
  segment_off_t write_pointer = 0;
public:
  // 构造只绑定身份，管理器已将段标为打开。
  EphemeralSegment(EphemeralSegmentManager &manager, segment_id_t id);

  // 返回包含设备号的段标识。
  segment_id_t get_segment_id() const override { return id; }
  // 每段均可写满配置段长。
  segment_off_t get_write_capacity() const override;
  // 此字段不能反映已复制的字节数。
  segment_off_t get_write_ptr() const override { return write_pointer; }
  // 封闭段后仍保留数据供读取。
  close_ertr::future<> close() override;
  // 句柄检查起点和段尾，管理器检查打开状态。
  write_ertr::future<> write(segment_off_t offset, ceph::bufferlist bl) override;
  // 接受推进请求但不填充空隙。
  write_ertr::future<> advance_wp(segment_off_t offset) override;

  // 销毁句柄不会代替显式关段。
  ~EphemeralSegment() {}
};

// 数据和段状态都只在进程内有效。
class EphemeralSegmentManager final : public SegmentManager {
  friend class EphemeralSegment;
  // 与段接口共用空闲、打开和关闭三种状态。
  using segment_state_t = Segment::segment_state_t;

  // 固定映射布局，已有地址始终按相同段长换算。
  const ephemeral_config_t config;
  // 格式化后才有设备身份和关联设备集合。
  std::optional<device_config_t> device_config;

  // 映射从第零段开始，段序号乘段长再加段内字节偏移。
  size_t get_offset(paddr_t addr) {
    auto& seg_addr = addr.as_seg_paddr();
    return (seg_addr.get_segment_id().device_segment_id() * config.segment_size) +
	     seg_addr.get_segment_off();
  }

  // 以设备内段号索引，记录各段能否打开、写入或释放。
  std::vector<segment_state_t> segment_state;

  // 成功映射后才保存基址，析构时据此解除映射。
  char *buffer = nullptr;

  // 只有打开的段可通过此入口转为关闭。
  Segment::close_ertr::future<> segment_close(segment_id_t id);

public:
  // 内存设备无需路径，设备号和类型仍用于核对配置。
  EphemeralSegmentManager(
    device_id_t id,
    device_type_t dtype,
    ephemeral_config_t config)
    : SegmentManager(std::string(), dtype, id),
      config(config) {
    // 此处只检查地址范围，尚未申请数据区。
    config.validate();
  }

  // 析构时归还整个匿名映射。
  ~EphemeralSegmentManager();

  // 设备关闭立即完成，映射保留至析构。
  close_ertr::future<> close() override {
    return close_ertr::now();
  }

  // 挂载不重建状态表，遗留打开段由重挂载入口处理。
  mount_ret mount() override {
    return mount_ertr::now();
  }

  // 保存配置，不重新分配数据区。
  mkfs_ret mkfs(device_config_t) override;

  // 成功时返回已占用空段的新句柄。
  open_ertr::future<SegmentRef> open(segment_id_t id) override;

  // 清零并归还已关闭的段。
  release_ertr::future<> release(segment_id_t id) override;

  // 将段内连续字节复制到目标缓冲区开头。
  read_ertr::future<> read(
    paddr_t addr,
    size_t len,
    ceph::bufferptr &out) override;

  // 依次填满各目标，整个请求不得跨段。
  read_ertr::future<> readv(
    paddr_t addr,
    std::vector<bufferptr> ptr) override;

  // 返回配置容量，不随空闲段数变化。
  size_t get_available_size() const override {
    return config.size;
  }
  // 返回写起点的对齐单位。
  extent_len_t get_block_size() const override {
    return config.block_size;
  }
  // 返回地址换算和边界检查共用的段长。
  segment_off_t get_segment_size() const override {
    return config.segment_size;
  }

  // 读取格式化时保存的存储元数据。
  const seastore_meta_t &get_meta() const override {
    assert(device_config);
    return device_config->meta;
  }

  // 共享配置中的缓存设备集合，要求已格式化。
  device_set_t& get_cache_devices() override {
    assert(device_config);
    return device_config->cache_devices;
  }

  // 通过引用访问同一份数据设备集合。
  device_set_t& get_data_devices() override {
    return device_config->data_devices;
  }

  // 从已就绪的设备规格中取识别值。
  magic_t get_magic() const override {
    return device_config->spec.magic;
  }

  // 区分布局非法与映射空间申请失败。
  using init_ertr = crimson::errorator<
    crimson::ct_error::enospc,
    crimson::ct_error::invarg>;
  // 首次访问前建立映射和状态表。
  init_ertr::future<> init();

  // 保留数据并封闭上次仍打开的段。
  void remount();

  // public so tests can bypass segment interface when simpler
  // 默认检查打开状态，直接调用者自行保证地址范围。
  Segment::write_ertr::future<> segment_write(
    paddr_t addr,
    ceph::bufferlist bl,
    bool ignore_check=false);
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::segment_manager::ephemeral_config_t> : fmt::ostream_formatter {};
#endif
