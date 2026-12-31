//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/device.h"

namespace ceph {
  namespace buffer {
    class bufferptr;
  }
}

namespace crimson::os::seastore::random_block_device {

// from blk/BlockDevice.h
#if defined(__linux__)
#if !defined(F_SET_FILE_RW_HINT)
#define F_LINUX_SPECIFIC_BASE 1024
#define F_SET_FILE_RW_HINT         (F_LINUX_SPECIFIC_BASE + 14)
#endif
// These values match Linux definition
// https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/include/uapi/linux/fcntl.h#n56
#define  WRITE_LIFE_NOT_SET  	0 	// No hint information set
#define  WRITE_LIFE_NONE  	1       // No hints about write life time
#define  WRITE_LIFE_SHORT  	2       // Data written has a short life time
#define  WRITE_LIFE_MEDIUM  	3    	// Data written has a medium life time
#define  WRITE_LIFE_LONG  	4       // Data written has a long life time
#define  WRITE_LIFE_EXTREME  	5     	// Data written has an extremely long life time
#define  WRITE_LIFE_MAX  	6
#else
// On systems don't have WRITE_LIFE_* only use one FD
// And all files are created equal
#define  WRITE_LIFE_NOT_SET  	0 	// No hint information set
#define  WRITE_LIFE_NONE  	0       // No hints about write life time
#define  WRITE_LIFE_SHORT  	0       // Data written has a short life time
#define  WRITE_LIFE_MEDIUM  	0    	// Data written has a medium life time
#define  WRITE_LIFE_LONG  	0       // Data written has a long life time
#define  WRITE_LIFE_EXTREME  	0    	// Data written has an extremely long life time
#define  WRITE_LIFE_MAX  	1
#endif

// 读取接口区分设备错误、参数无效、目标不存在及越界。
using read_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::invarg,
  crimson::ct_error::enoent,
  crimson::ct_error::erange>;

// 写入错误集合还允许报告句柄无效和空间不足。
using write_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::invarg,
  crimson::ct_error::ebadf,
  crimson::ct_error::enospc>;

// 打开失败可由上层按设备、参数或路径错误接收。
using open_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::invarg,
  crimson::ct_error::enoent>;

// 特性探测命令用输入输出错误表示失败。
using nvme_command_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;

// 丢弃请求通过独立的异步结果报告设备错误。
using discard_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;

// 每个分片起始处固定预留四千零九十六字节。
constexpr uint32_t RBM_SUPERBLOCK_SIZE = 4096;

// 随机块设备统一提供分片布局、超级块和按字节寻址的读写接口。
class RBMDevice : public Device {
public:
  // 保留基类中其他读取重载。
  using Device::read;
  // 单缓冲读取下传缓冲本身，实际长度由缓冲决定。
  read_ertr::future<> read (
    paddr_t addr,
    size_t len,
    ceph::bufferptr &out) final {
    // 去掉物理地址里的设备编号，得到设备内偏移。
    uint64_t rbm_addr = convert_paddr_to_abs_addr(addr);
    return read(rbm_addr, out);
  }
  // 向量读从一个物理起点顺序填充各段。
  read_ertr::future<> readv(
    paddr_t addr,
    std::vector<bufferptr> ptrs) final {
    uint64_t rbm_addr = convert_paddr_to_abs_addr(addr);
    // 移交缓冲向量，由具体后端选择读法。
    return _readv(rbm_addr, std::move(ptrs));
  }
protected:
  // 保存格式化生成或挂载验证通过的整台设备布局。
  device_superblock_t super;
  // 当前存储实例在本核对应的分片起点和容量。
  device_shard_info_t shard_info;
  // 启动时传入的设备分片总数，用于计算每核实例数。
  uint32_t device_shard_nums = 0;
  // 同一核内的实例下标，乘核数后加本核编号得到盘上分片号。
  store_index_t store_index = 0;
  // 末轮实例没有对应盘上分片时由挂载路径置为假。
  bool shard_status = true;
  // 子类接收设备字节偏移与一组目标缓冲。
  virtual read_ertr::future<> _readv(
    uint64_t offset,
    std::vector<bufferptr> ptrs) = 0;

public:
  // 基类保存路径、介质类型和设备号，本层另存核内实例下标。
  RBMDevice(
    const std::string &path,
    device_type_t dtype,
    device_id_t id,
    store_index_t store_index = 0)
  : Device(path, dtype,id),
    store_index(store_index) {}
  // 经设备基类释放时允许子类清理各自资源。
  virtual ~RBMDevice() = default;

  // 通过默认构造创建指定类型的独占实例。
  template <typename T>
  static std::unique_ptr<T> create() {
    return std::make_unique<T>();
  }

  // 从超级块读取配置中的设备标识值。
  magic_t get_magic() const final {
    return super.config.spec.magic;
  }

  // 事务管理器据此选择随机块管理器。
  backend_type_t get_backend_type() const final {
    return backend_type_t::RANDOM_BLOCK;
  }

  // 返回超级块持有的存储元数据引用。
  const seastore_meta_t &get_meta() const final {
    return super.config.meta;
  }

  // 提供设备配置中的缓存层成员集合。
  device_set_t& get_cache_devices() final {
    return super.config.cache_devices;
  }
  // 提供设备配置中的数据层成员集合。
  device_set_t& get_data_devices() final {
    return super.config.data_devices;
  }
  // 返回格式化时的设备总字节数，空闲量由分配器另算。
  std::size_t get_available_size() const { return super.total_size; }
  // 设备块字节数决定读写和分配对齐。
  extent_len_t get_block_size() const { return super.block_size; }

  // 临时打开根设备读取盘上分片数，返回前关闭探测句柄。
  read_ertr::future<uint32_t> get_shard_nums() final;

  // 从绝对偏移读满调用方提供的缓冲。
  virtual read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) = 0;

  /*
   * Multi-stream write
   *
   * Give hint to device about classification of data whose life time is similar
   * with each other. Data with same stream value will be managed together in
   * SSD for better write performance.
   */
  // 按字节偏移写入，默认流号为零，是否使用提示取决于后端。
  virtual write_ertr::future<> write(
    uint64_t offset,
    bufferptr bptr,
    uint16_t stream = 0) = 0;

  // 基类默认直接完成，不实际向介质发送丢弃命令。
  virtual discard_ertr::future<> discard(
    uint64_t offset,
    uint64_t len) { return seastar::now(); }

  // 由子类按路径和打开标志取得设备访问能力。
  virtual open_ertr::future<> open(
      const std::string& path,
      seastar::open_flags mode) = 0;

  // 将整条缓冲链写入从指定偏移开始的连续设备空间。
  virtual write_ertr::future<> writev(
    uint64_t offset,
    ceph::bufferlist bl,
    uint16_t stream = 0) = 0;

  // 根据超级块记录判断是否由设备提供端到端保护。
  bool is_end_to_end_data_protection() const final {
    return super.is_end_to_end_data_protection();
  }

  // 默认无需探测，支持特性协商的设备可覆盖此入口。
  virtual nvme_command_ertr::future<> initialize_nvme_features() { 
    return nvme_command_ertr::now(); 
  }

  // 声明通用格式化入口，具体设备在下方主分片入口建立布局。
  mkfs_ret do_mkfs(device_config_t);

  // shard 0 mkfs
  // 主分片一次生成所有分片的边界及日志预留量。
  mkfs_ret do_primary_mkfs(device_config_t, int shard_num, size_t journal_size);

  // 通用挂载声明，分片实际加载布局使用下方入口。
  mount_ret do_mount();

  // 打开本地设备实例并选择对应的盘上分片。
  mount_ret do_shard_mount();

  // 将带标识前缀和校验信息的超级块写到设备起点。
  write_ertr::future<> write_rbm_superblock();

  // 验证标识、解码及校验信息后才发布设备配置。
  read_ertr::future<device_superblock_t> read_rbm_superblock(rbm_abs_addr addr);

  // 异步取得计算布局所需的设备容量和块大小。
  using stat_device_ret =
    read_ertr::future<seastar::stat_data>;
  // 设备子类负责从文件或驱动获取几何信息。
  virtual stat_device_ret stat_device() = 0;

  // 返回打开或创建设备所用的路径。
  virtual std::string get_device_path() const = 0;

  // 每个分片单独预留的日志字节数，可为零。
  uint64_t get_journal_size() const {
    return super.journal_size;
  }

  // 布局计算使用固定保留长度。
  static rbm_abs_addr get_shard_reserved_size() {
    return RBM_SUPERBLOCK_SIZE;
  }

  // 日志起点跳过分片头部的固定保留区。
  rbm_abs_addr get_shard_journal_start() {
    return shard_info.start_offset + get_shard_reserved_size();
  }

  // 本分片包含的第一个设备字节。
  uint64_t get_shard_start() const {
    return shard_info.start_offset;
  }

  // 尾后偏移用于范围检查及计算数据区容量。
  uint64_t get_shard_end() const {
    return shard_info.start_offset + shard_info.size;
  }
};
// 设备工厂以独占指针移交具体子类。
using RBMDeviceRef = std::unique_ptr<RBMDevice>;

constexpr uint64_t DEFAULT_TEST_CBJOURNAL_SIZE = 1 << 26;

class EphemeralRBMDevice : public RBMDevice {
public:
  uint64_t size = 0;
  uint64_t block_size = 0;
  constexpr static uint32_t TEST_BLOCK_SIZE = 4096;

  EphemeralRBMDevice(
    const std::string &path,
    device_id_t id,
    size_t size,
    uint64_t block_size)
    : RBMDevice(path, device_type_t::EPHEMERAL_MAIN, id),
      size(size),
      block_size(block_size),
      buf(nullptr) {}
  ~EphemeralRBMDevice() {
    if (buf) {
      ::munmap(buf, size);
      buf = nullptr;
    }
  }

  std::size_t get_available_size() const final { return size; }
  extent_len_t get_block_size() const final { return block_size; }

  mount_ret mount() final;
  mkfs_ret mkfs(device_config_t config) final;

  open_ertr::future<> open(
    const std::string &in_path,
    seastar::open_flags mode) override;

  write_ertr::future<> write(
    uint64_t offset,
    bufferptr bptr,
    uint16_t stream = 0) override;

  using RBMDevice::read;
  read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) override;
  read_ertr::future<> _readv(
    uint64_t offset,
    std::vector<bufferptr> ptrs) override;

  close_ertr::future<> close() override;

  write_ertr::future<> writev(
    uint64_t offset,
    ceph::bufferlist bl,
    uint16_t stream = 0) final;

  stat_device_ret stat_device() final {
    seastar::stat_data stat;
    stat.block_size = block_size;
    stat.size = size;
    return stat_device_ret(
      read_ertr::ready_future_marker{},
      stat
    );
  }

  std::string get_device_path() const final {
    return "";
  }

  char *buf;
};
using EphemeralRBMDeviceRef = std::unique_ptr<EphemeralRBMDevice>;
EphemeralRBMDeviceRef create_test_ephemeral(
  device_id_t id,
  uint64_t journal_size = DEFAULT_TEST_CBJOURNAL_SIZE,
  uint64_t data_size = DEFAULT_TEST_CBJOURNAL_SIZE);

}
