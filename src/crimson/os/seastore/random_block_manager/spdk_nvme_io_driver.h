//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <vector>

#include "crimson/os/seastore/spdk_nvme_io.h"
#include "nvme_io_driver.h"

namespace crimson::os::seastore::random_block_device::nvme {

/**
 * SPDKNVMeIODriver
 *
 * Tier-2 SPDK transport for the random-block (RBM) backend: an NVMeIODriver
 * whose data path runs over an SPDK NVMe queue pair (composing the same
 * spdk_nvme_io helper as SPDKBlockIODriver), plus the NVMe control plane
 * implemented against the SPDK controller:
 *
 *   - capabilities and identify from spdk_nvme_ctrlr_get_data() /
 *     spdk_nvme_ns_get_data() (the SPDK analogue of the NVME_IOCTL identify),
 *   - end-to-end protection applied inline via the PRACT|PRCHK_GUARD io flags,
 *   - admin / IO passthrough via spdk_nvme_ctrlr_cmd_{admin,io}_raw().
 *
 * One instance per shard. The transport id is supplied at construction; open()'s
 * path argument is ignored.
 */
// 每个设备实例通过公共队列辅助对象接入用户态传输。
class SPDKNVMeIODriver final : public NVMeIODriver {
public:
  // 保存配置中的传输标识，实际探测推迟到打开时。
  explicit SPDKNVMeIODriver(std::string transport_id)
    : transport_id(std::move(transport_id)) {}

  // BlockIODriver
  // 目标由传输标识确定，文件路径和打开标志在此实现中不参与选址。
  open_ertr::future<seastar::stat_data> open(
    const std::string &path, seastar::open_flags flags) final;
  // 退出本核队列使用后释放控制器引用。
  close_ertr::future<> close() final;
  // 从设备字节偏移读取到调用方缓冲。
  read_ertr::future<> read(
    device_id_t device_id, uint64_t offset, size_t len, bufferptr &out) final;
  // 按目标向量顺序分配连续设备偏移。
  read_ertr::future<> readv(
    device_id_t device_id, uint64_t offset, std::vector<bufferptr> ptrs) final;
  // 申请可直接供用户态驱动访问的内存。
  ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(size_t len) final;

  // NVMeIODriver
  // 公开打开时从控制器和命名空间复制的能力。
  const caps_t &get_caps() const final { return caps; }
  // 返回探测确定的命名空间编号。
  int get_namespace_id() const final { return namespace_id; }
  // 挂载已有保护格式时核对实际逻辑块大小。
  void set_protection_info(bool enabled, uint32_t block_size) final;
  /// SPDK keeps its cached namespace geometry after a raw Format NVM (only a
  /// full controller reset refreshes it), so PI cannot be enabled at mkfs.
  // 禁止本传输在格式化阶段新启用保护。
  bool supports_end_to_end_protection() const final { return false; }

  // 单缓冲写使用本核队列，忽略流提示。
  write_ertr::future<> write(
    device_id_t device_id, uint64_t offset,
    bufferptr &bptr, uint16_t stream) final;
  // 缓冲链交由底层按设备约束组织写命令。
  write_ertr::future<> writev(
    device_id_t device_id, uint64_t offset,
    bufferlist &&bl, size_t block_size, uint16_t stream) final;

  // 返回控制器识别页的副本。
  seastar::future<std::optional<nvme_identify_controller_data_t>>
    identify_controller() final;
  // 读取已探测命名空间的缓存识别页。
  seastar::future<std::optional<nvme_identify_namespace_data_t>>
    identify_namespace() final;

  // 把通用管理命令转换后交给控制器。
  nvme_command_ertr::future<int> pass_admin(
    nvme_admin_command_t &admin_cmd) final;
  // 数据透传命令在本核队列上提交。
  nvme_command_ertr::future<int> pass_through_io(
    nvme_io_command_t &io_cmd) final;

  // 当前立即完成丢弃提示，不向介质发命令。
  discard_ertr::future<> discard(uint64_t offset, uint64_t len) final;

private:
  // 生成随每次读写提交的保护标志组合。
  uint32_t pi_flags() const;

  // 配置指定的控制器定位信息。
  std::string transport_id;
  // 持有控制器引用并管理本核队列的使用关系。
  crimson::os::seastore::spdk_nvme_io nvme;
  // 保存驱动打开时提取的能力字段。
  caps_t caps;
  // 控制后续提交是否附带防护标签检查。
  bool pi_enabled = false;
  // 保存设备层传来的逻辑块字节数，实际寻址由底层完成。
  uint32_t nvme_block_size = 0;
  // 打开后从所选命名空间取得的编号。
  int namespace_id = 0;
};

}
