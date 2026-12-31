//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>
#include <vector>

#include <seastar/core/file.hh>

#include "crimson/osd/exceptions.h"
#include "crimson/common/layout.h"
#include "rbm_device.h"
#include "nvme_command.h"
#include "nvme_io_driver.h"

namespace ceph {
  namespace buffer {
    class bufferptr;
  }
}

namespace crimson::os::seastore::random_block_device::nvme {

/*
 * Implementation of NVMeBlockDevice with POSIX APIs
 *
 * NVMeBlockDevice provides NVMe SSD interfaces through POSIX APIs which is
 * generally available at most operating environment.
 */
// 设备层管理盘上布局，具体传输由打开时选出的驱动承担。
class NVMeBlockDevice : public RBMDevice {
public:

  /*
   * Service NVMe device relative size
   *
   * size : total size of device in byte.
   *
   * block_size : IO unit size in byte. Caller should follow every IO command
   * aligned with block size.
   *
   * preffered_write_granularity(PWG), preffered_write_alignment(PWA) : IO unit
   * size for write in byte. Caller should request every write IO sized multiple
   * times of PWG and aligned starting address by PWA. Available only if NVMe
   * Device supports NVMe protocol 1.4 or later versions.
   * atomic_write_unit : The maximum size of write whose atomicity is guranteed
   * by SSD even on power failure. The write equal to or smaller than 
   * atomic_write_unit does not require fsync().
   */

  // 先记录设备身份和本核实例号，驱动延迟到打开时创建。
  NVMeBlockDevice(
    std::string device_path,
    device_type_t dtype,
    device_id_t id,
    store_index_t store_index = 0)
    : RBMDevice(device_path, dtype, id, store_index) {}
  // 异步关闭由显式关闭接口完成。
  ~NVMeBlockDevice() = default;

  // 按当前传输方式申请可用于设备读写的缓冲。
  ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(
    size_t len) final {
    // 尚无驱动时退回页对齐内存，已有驱动时允许使用专用内存。
    return driver ? driver->alloc_io_buffer(len) : ceph::buffer::create_page_aligned(len);
  }

  // 创建驱动并按识别结果更新写入参数。
  open_ertr::future<> open(
    const std::string &in_path,
    seastar::open_flags mode) override;

  // 按值接收写缓冲以覆盖驱动异步借用的时间。
  write_ertr::future<> write(
    uint64_t offset,
    bufferptr bptr,
    uint16_t stream = 0) override;

  // 保留面向物理地址的公共读取接口。
  using RBMDevice::read;
  // 单缓冲读取长度取自目标缓冲。
  read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) final;
  // 将向量所有权传给驱动的分散读入口。
  read_ertr::future<> _readv(
    uint64_t offset,
    std::vector<bufferptr> ptrs) final;

  // 仅在已有驱动时发起关闭。
  close_ertr::future<> close() override;

  // 丢弃以字节计的设备区间，具体效果依赖传输实现。
  discard_ertr::future<> discard(
    uint64_t offset,
    uint64_t len) override;

  // 所有分片加载超级块后才恢复驱动保护状态。
  mount_ret mount() final;

  // 格式化时按配置决定是否尝试启用设备保护。
  nvme_command_ertr::future<> initialize_nvme_features() final;

  // 主实例写入含日志大小的设备布局。
  mkfs_ret mkfs(device_config_t config) final;

  // 传下块大小供需要重组缓冲的驱动使用。
  write_ertr::future<> writev(
    uint64_t offset,
    ceph::bufferlist bl,
    uint16_t stream = 0) final;

  // 独立探测容量和块大小，避免替换正常读写使用的驱动。
  stat_device_ret stat_device() final {
    // sizing only: a throwaway driver does the open + identify and reports
    // {size, block_size}, then is dropped.
    // 临时驱动与正式打开走同一个传输选择入口。
    auto io_driver = make_nvme_io_driver(device_path);
    // 等待打开及能力识别，失败统一报告输入输出错误。
    auto stat = co_await io_driver->open(
      device_path, seastar::open_flags::rw | seastar::open_flags::dsync
    ).handle_error(crimson::ct_error::all_same_way([]() -> stat_device_ret {
      return crimson::ct_error::input_output_error::make();
    }));
    // 先释放探测资源，再交出已取得的几何信息。
    co_await io_driver->close();
    // driver->open() already derives block_size from the LBA format and clamps
    // it to RBM_SUPERBLOCK_SIZE.
    co_return std::move(stat);
  }

  // 返回构造时记录的设备路径。
  std::string get_device_path() const final {
    return device_path;
  }

  // 计算本核需要承载的设备实例数并启动服务。
  seastar::future<> start(uint32_t shard_nums) final;

  // 等待所有核的设备服务停止。
  seastar::future<> stop() final;

  // 返回本核指定存储实例的设备引用。
  Device& get_sharded_device(store_index_t store_index = 0) final;

  // 返回建议写入长度粒度，单位为字节。
  uint64_t get_preffered_write_granularity() const { return write_granularity; }
  // 返回建议的写入起点对齐字节数。
  uint64_t get_preffered_write_alignment() const { return write_alignment; }
  // 返回按设备块大小换算的掉电原子写入单位。
  uint64_t get_atomic_write_unit() const { return atomic_write_unit; }
  /*
   * End-to-End Data Protection
   *
   * NVMe device keeps track of data integrity similar with checksum. Client can
   * offload checksuming to NVMe device to reduce its CPU utilization. If data
   * protection is enabled, checksum is calculated on every write and used to
   * verify data on every read.
   */
  // 尝试选择带校验元数据的格式，缺少支持时允许继续格式化。
  nvme_command_ertr::future<> try_enable_end_to_end_protection();

  /*
   * Data Health
   *
   * Returns list of LBAs which have almost corrupted data. Data of the LBAs
   * will be corrupted very soon. Caller can overwrite, unmap or refresh data to
   * protect data
   */
   virtual nvme_command_ertr::future<std::list<uint64_t>> get_data_health() {
     std::list<uint64_t> fragile_lbas;
     return nvme_command_ertr::future<std::list<uint64_t>>(
	nvme_command_ertr::ready_future_marker{},
	fragile_lbas
     );
   }

  /*
   * Recovery Level
   *
   * Regulate magnitude of SSD-internal data recovery. Caller can get good read
   * latency with lower magnitude.
   */
   // 当前恢复级别接口直接完成，未下发控制命令。
   virtual nvme_command_ertr::future<> set_data_recovery_level(
     uint32_t level) { return nvme_command_ertr::now(); }

  // 多流支持标志默认关闭，当前打开流程未更新此字段。
  bool support_multistream = false;

  /*
   * Predictable Latency
   *
   * NVMe device can guarantee IO latency within pre-defined time window. This
   * functionality will be analyzed soon.
   */

private:
  // The NVMe transport (kernel today, SPDK later). Owns the device handles and
  // the NVMe control plane (identify, PI-aware I/O, streams, passthrough).
  // 分片实例独占驱动，控制命令与数据操作复用它的设备状态。
  NVMeIODriverRef driver;

  // 控制器报告值加一后的掉电原子写入块数。
  uint32_t awupf = 0;

  // 未取得优选参数前的建议写入粒度为四千零九十六字节。
  uint64_t write_granularity = 4096;
  // 写起点建议对齐量，按命名空间能力更新。
  uint64_t write_alignment = 4096;
  // 以字节缓存原子写入单位，识别成功时重新计算。
  uint32_t atomic_write_unit = 4096;


  // 各核维护本地实例数组，每个实例单独打开驱动。
  seastar::sharded<MultiShardDevices<NVMeBlockDevice>> shard_devices;
};

}
