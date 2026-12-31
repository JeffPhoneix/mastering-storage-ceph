//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <list>
#include <optional>
#include <string>
#include <vector>

#include <seastar/core/file.hh>

#include "crimson/os/seastore/block_io_driver.h"
#include "rbm_device.h"        // RBM ertr aliases (nvme_command_ertr, ...)
#include "nvme_command.h"

namespace crimson::os::seastore::random_block_device::nvme {

/**
 * NVMeIODriver
 *
 * Tier-2 transport for the random-block (RBM) backend. It is a BlockIODriver
 * (so the bulk read/write/writev/readv data path is shared with the segmented
 * backend) plus the NVMe control plane that an NVMe SSD exposes:
 *
 *   - identify-derived capabilities (caps_t),
 *   - end-to-end data protection (PI) aware I/O,
 *   - write streams,
 *   - admin / IO command passthrough.
 *
 * Ownership boundary: the *driver* owns all device interaction (data and admin)
 * and the transient PI state used to choose plain DMA vs. PI passthrough. The
 * *device* (NVMeBlockDevice/RBMDevice) still owns the on-disk superblock, which
 * persists whether PI is enabled and the formatted NVMe block size; it pushes
 * that state into the driver via set_protection_info(). Nothing in the driver
 * reaches into RBMDevice::super, which is what lets a kernel and an SPDK
 * implementation share this interface.
 */
// 在公共块读写接口之上封装命名空间探测、保护模式和透传命令。
class NVMeIODriver : public crimson::os::seastore::BlockIODriver {
public:
  /// Raw identify-derived controller/namespace capabilities, valid after open().
  /// The device combines these with its own superblock block_size to compute
  /// write_granularity / write_alignment / atomic_write_unit (kept on the device
  /// so that math stays tied to the on-disk block size, unchanged from today).
  // 缓存打开时的识别结果，设备层再按自身块大小换算。
  struct caps_t {
    // 控制器识别成功后才可使用原子写入参数。
    bool ctrl_identified = false;        ///< identify_controller succeeded
    // 命名空间识别成功后才可使用其格式相关信息。
    bool ns_identified = false;          ///< identify_namespace succeeded
    // 已换算成实际块数的掉电原子写入单位。
    uint32_t awupf = 0;                  ///< AWUPF + 1 (i.e. already 1's based)
    // 表示下方优选写入参数是否有效。
    bool opterf = false;                 ///< namespace supports NPWG/NPWA
    // 建议写入粒度，换算字节前还要加一。
    uint16_t npwg = 0;                   ///< preferred write granularity (0's based)
    // 建议起点对齐量，同样保留零基编码。
    uint16_t npwa = 0;                   ///< preferred write alignment (0's based)
    // 多流能力默认关闭。
    bool supports_multistream = false;
    // 默认只有一个写入目标，不能按流号区分。
    uint32_t stream_id_count = 1;        ///< 1 == multistream disabled
  };
  // 返回由当前驱动持有的能力快照。
  virtual const caps_t &get_caps() const = 0;

  /// NVMe namespace id, cached by identify_namespace()/open().
  // 返回识别后缓存的命名空间号供格式化命令使用。
  virtual int get_namespace_id() const = 0;

  /**
   * Configure PI for subsequent I/O. PI is a device-wide mode: the device reads
   * it from the superblock (set at mkfs, validated at mount) and pushes it here.
   * When enabled, read()/write() submit PI-carrying NVMe commands using
   * nvme_block_size as the LBA unit; otherwise they use plain DMA.
   */
  // 设备层提供保护开关及格式化后的逻辑块字节数。
  virtual void set_protection_info(bool enabled, uint32_t nvme_block_size) = 0;

  /// Whether mkfs may Format NVM the namespace to enable PI through this
  /// transport. When false, mkfs proceeds without PI, as for a device that
  /// lacks the capability.
  // 控制格式化阶段是否允许通过该传输启用保护。
  virtual bool supports_end_to_end_protection() const { return true; }

  /// Stream-aware write. stream is ignored when stream_id_count == 1. PI is
  /// applied internally per set_protection_info().
  // 单缓冲写借用源内存，调用方须持有到异步完成。
  virtual write_ertr::future<> write(
    device_id_t device_id,
    uint64_t offset,
    bufferptr &bptr,
    uint16_t stream) = 0;
  // 向量写另带对齐粒度和流号，由具体驱动安排下发。
  virtual write_ertr::future<> writev(
    device_id_t device_id,
    uint64_t offset,
    bufferlist &&bl,
    size_t block_size,
    uint16_t stream) = 0;

  // The BlockIODriver base write/writev (no stream) forward to the stream-aware
  // overloads with the default stream.
  // 通用单缓冲调用默认选择零号流。
  write_ertr::future<> write(
    device_id_t device_id, uint64_t offset, bufferptr &bptr) final {
    return write(device_id, offset, bptr, /*stream=*/0);
  }
  // 无流参数的向量写同样使用零号流并转交缓冲链。
  write_ertr::future<> writev(
    device_id_t device_id, uint64_t offset,
    bufferlist &&bl, size_t block_size) final {
    return writev(device_id, offset, std::move(bl), block_size, /*stream=*/0);
  }

  /// NVMe identify, exposed so device-level logic (mkfs PI formatting, mount
  /// validation) can run without owning the transport.
  // 控制器识别可能无结果，调用方可保留默认能力。
  virtual seastar::future<std::optional<nvme_identify_controller_data_t>>
    identify_controller() = 0;
  // 命名空间识别页供选择和核对逻辑块格式。
  virtual seastar::future<std::optional<nvme_identify_namespace_data_t>>
    identify_namespace() = 0;

  /// Raw NVMe passthrough for advanced features and PI formatting.
  // 透传管理命令，调用方还需检查返回的命令状态。
  virtual nvme_command_ertr::future<int> pass_admin(
    nvme_admin_command_t &admin_cmd) = 0;
  // 透传数据命令时命令引用的缓冲必须保持有效。
  virtual nvme_command_ertr::future<int> pass_through_io(
    nvme_io_command_t &io_cmd) = 0;

  /// Data-health / recovery-level hooks (default no-ops on devices that lack
  /// the corresponding NVMe features).
  virtual nvme_command_ertr::future<std::list<uint64_t>> get_data_health() {
    return nvme_command_ertr::make_ready_future<std::list<uint64_t>>();
  }
  // 默认实现不向设备下发恢复级别设置。
  virtual nvme_command_ertr::future<> set_data_recovery_level(uint32_t level) {
    return nvme_command_ertr::now();
  }

  /// discard/trim the given device range.
  // 丢弃范围以字节表示，完成含义取决于驱动。
  virtual discard_ertr::future<> discard(uint64_t offset, uint64_t len) = 0;
};
// 设备实例通过独占指针持有传输实现。
using NVMeIODriverRef = std::unique_ptr<NVMeIODriver>;

/**
 * make_nvme_io_driver
 *
 * RBM transport factory. Returns the SPDK NVMe driver when
 * seastore_spdk_transport_id is configured, otherwise the kernel NVMe driver.
 * Synchronous, non-blocking construction (env init / probe is deferred to
 * open()).
 */
// 仅构造驱动，打开和能力探测由调用者随后发起。
NVMeIODriverRef make_nvme_io_driver(const std::string &path);

}
