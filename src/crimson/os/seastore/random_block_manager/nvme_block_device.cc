// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <fcntl.h>
#include <seastar/coroutine/parallel_for_each.hh>

#include "crimson/common/log.h"
#include "crimson/common/errorator-utils.h"

#include "include/buffer.h"
#include "rbm_device.h"
#include "nvme_block_device.h"
#include "block_rb_manager.h"
#include "crimson/os/seastore/logging.h"
SET_SUBSYS(seastore_device);

namespace crimson::os::seastore::random_block_device::nvme {

// 按设备分片总数建立每核的存储实例数组。
seastar::future<> NVMeBlockDevice::start(uint32_t shard_nums)
{
  // 记录盘上分片总数，向上取整以容纳不足一轮的分片。
  device_shard_nums = shard_nums;
  auto num_shard_services = (device_shard_nums + seastar::this_smp_shard_count() - 1 ) / seastar::this_smp_shard_count();
  LOG_PREFIX(NVMeBlockDevice::start);
  DEBUG("device_shard_nums={} seastar::smp={}, num_shard_services={}", device_shard_nums, seastar::this_smp_shard_count(), num_shard_services);
  // 所有本地实例共用设备身份，各自维护访问句柄。
  return shard_devices.start(
    num_shard_services,
    device_path,
    get_device_type(),
    get_device_id());
}

// 将停止所有分片服务的完成信号交给调用方。
seastar::future<> NVMeBlockDevice::stop()
{
  return shard_devices.stop();
}

// 从当前核的数组取得指定存储实例。
Device& NVMeBlockDevice::get_sharded_device(store_index_t store_index)
{
  // 访问前检查本核下标，不在这里切换执行核。
  assert(store_index < shard_devices.local().mshard_devices.size());
  return *shard_devices.local().mshard_devices[store_index];
}

// 通过本核首个实例生成共享超级块。
NVMeBlockDevice::mkfs_ret NVMeBlockDevice::mkfs(device_config_t config) {
  using crimson::common::get_conf;
  // 格式化按当前核数划分，每片使用配置的环形日志长度。
  co_await shard_devices.local().mshard_devices[0]->do_primary_mkfs(config,
    seastar::this_smp_shard_count(),
    get_conf<Option::size_t>("seastore_cbjournal_size") 
  );
}

// 打开传输驱动并把原始能力换算成设备层的字节参数。
open_ertr::future<> NVMeBlockDevice::open(
  const std::string &in_path,
  seastar::open_flags mode) {
  LOG_PREFIX(NVMeBlockDevice::open);
  // 传输选择取决于配置及编译支持。
  driver = make_nvme_io_driver(in_path);
  // 等待驱动打开并完成能力探测，未约定的错误触发断言。
  co_await driver->open(in_path, mode
  ).handle_error(
    open_ertr::pass_further{},
    crimson::ct_error::assert_all("Invalid error in NVMeBlockDevice::open"));
  // Combine the raw identify-derived capabilities with this device's superblock
  // block size (the on-disk logical block size) to compute the write
  // granularity / alignment / atomic-write-unit, exactly as before. The math
  // stays here because it depends on super.block_size, which the driver does
  // not own.
  // 只读取驱动缓存的探测结果，不再发送识别命令。
  const auto &caps = driver->get_caps();
  // 未取得控制器信息时跳过所有能力换算。
  if (caps.ctrl_identified) {
    // 驱动已把零基计数转换成实际块数。
    awupf = caps.awupf;
    // 只有命名空间也识别成功才更新写入单位。
    if (caps.ns_identified) {
      // 此处使用当前内存超级块的块大小，挂载时盘上布局尚未读入。
      atomic_write_unit = awupf * super.block_size;
      // 仅当优选性能字段有效时采用设备建议。
      if (caps.opterf) {
	// NPWG and NPWA is 0'based value
	// 先把零基值加一，再按块字节数换算粒度和对齐量。
	write_granularity = super.block_size * (caps.npwg + 1);
	write_alignment = super.block_size * (caps.npwa + 1);
      }
    } else {
      DEBUG("identify_namespace failed.\
	Proceeding to open the device normally without adding device-specific information.");
    }
  } else {
    DEBUG("identify_controller failed.\
      Proceeding to open the device normally without adding device-specific information.");
  }
  // PI is activated on the driver once the superblock that records it is
  // available: in try_enable_end_to_end_protection() during mkfs, and in
  // mount() after read_rbm_superblock. super is not yet loaded here on the
  // mount path, so there is nothing to push at open() time.
}

// 挂载分两轮进行，先读盘上配置，再恢复各驱动的保护模式。
NVMeBlockDevice::mount_ret NVMeBlockDevice::mount()
{
  LOG_PREFIX(NVMeBlockDevice::mount);
  DEBUG("mount");
  // 等所有核完成第一轮后才进入第二轮。
  co_await shard_devices.invoke_on_all([](auto &local_device) {
    // 每核依次挂载本地实例。
    return seastar::do_for_each(local_device.mshard_devices, [](auto& mshard_device) {
      // 公共挂载负责选择分片，失败在此按断言处理。
      return mshard_device->do_shard_mount(
      ).handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in NVMeBlockDevice::do_shard_mount"
      ));
    });
  });

  // Superblocks are loaded now: activate PI on each shard's driver if the
  // device was formatted with end-to-end data protection, so subsequent I/O
  // uses the PI command path.
  // 第二轮遍历已取得超级块的实例。
  co_await shard_devices.invoke_on_all([](auto &local_device) {
    for (auto& mshard_device : local_device.mshard_devices) {
      // 逐实例检查盘上标志，只向启用保护的驱动传入逻辑块大小。
      if (mshard_device->is_end_to_end_data_protection()) {
        mshard_device->driver->set_protection_info(
          true, mshard_device->super.nvme_block_size);
      }
    }
    return seastar::now();
  });

  // 额外校验取决于当前对象自身的保护标志。
  if (is_end_to_end_data_protection()) {
    // Validate the attached device actually supports the PI the superblock
    // expects. A throwaway driver performs the identify.
    // 另建临时驱动核对实际命名空间格式。
    auto io_driver = make_nvme_io_driver(device_path);
    // 等待临时驱动打开，失败在此触发断言。
    co_await io_driver->open(device_path,
      seastar::open_flags::rw | seastar::open_flags::dsync
    ).handle_error(crimson::ct_error::assert_all(
      "Invalid error open in NVMeBlockDevice::mount PI-validate"));
    // 取回识别数据副本后即可关闭探测句柄。
    auto id_ns_data = co_await io_driver->identify_namespace();
    co_await io_driver->close();
    // 校验分支要求命名空间识别成功。
    assert(id_ns_data);
    auto id_namespace_data = *id_ns_data;
    // 当前格式必须启用第二类保护，否则中止挂载进程。
    if (id_namespace_data.dps.protection_type !=
	nvme_format_nvm_command_t::PROTECT_INFORMATION_TYPE_2) {
      ERROR("seastore was formated with end-to-end-data-protection \
	but the device being mounted to use seastore does not support \
	the functionality. Please check the device.");
      ceph_abort();
    }
    // 按正在使用的格式下标检查每块元数据长度，不匹配同样终止。
    if (id_namespace_data.lbaf[id_namespace_data.flbas.lba_index].ms !=
	nvme_identify_namespace_data_t::METASIZE_FOR_CHECKSUM_OFFLOAD) {
      ERROR("seastore was formated with end-to-end-data-protection \
	but the formatted device meta size is wrong. Please check the device.");
      ceph_abort();
    }
  }
}

// 将整块数据及流提示交给本实例驱动。
write_ertr::future<> NVMeBlockDevice::write(
  uint64_t offset,
  bufferptr bptr,
  uint16_t stream) {
  LOG_PREFIX(NVMeBlockDevice::write);
  DEBUG("block: write offset {} len {}", offset, bptr.length());
  // 写入长度必须是超级块记录的块大小的整数倍。
  assert((bptr.length() % super.block_size) == 0);
  // bptr is a by-value parameter: co_await (rather than returning the future)
  // keeps it alive in this coroutine frame for the duration of the driver call.
  // 等待驱动完成后协程才释放按值持有的写缓冲。
  co_await driver->write(get_device_id(), offset, bptr, stream);
}

// 直接借用目标内存，请求长度取自缓冲区。
read_ertr::future<> NVMeBlockDevice::read(
  uint64_t offset,
  bufferptr &bptr) {
  return driver->read(get_device_id(), offset, bptr.length(), bptr);
}

// 将目标向量交给当前传输驱动安排读取。
read_ertr::future<> NVMeBlockDevice::_readv(
  uint64_t offset,
  std::vector<bufferptr> ptrs) {
  return driver->readv(get_device_id(), offset, std::move(ptrs));
}

// 将一条缓冲链连同设备对齐要求交给驱动。
write_ertr::future<> NVMeBlockDevice::writev(
  uint64_t offset,
  ceph::bufferlist bl,
  uint16_t stream) {
  LOG_PREFIX(NVMeBlockDevice::writev);
  DEBUG("block: write offset {} len {}", offset, bl.length());
  // bl is a by-value parameter: co_await keeps it (and the iovecs the driver
  // builds from it) alive for the duration of the driver call.
  // 等待整条链的写入结果，源缓冲在等待期间仍由调用链持有。
  co_await driver->writev(
    get_device_id(), offset, std::move(bl), super.block_size, stream);
}

// 关闭本实例对应的传输资源。
Device::close_ertr::future<> NVMeBlockDevice::close() {
  LOG_PREFIX(NVMeBlockDevice::close);
  DEBUG("close");
  // 尚未创建驱动时无需等待设备操作。
  if (!driver) {
    return close_ertr::now();
  }
  // 将关闭结果直接交给调用方。
  return driver->close();
}

// 转交设备丢弃提示，不改变分配器的空闲树。
discard_ertr::future<> NVMeBlockDevice::discard(uint64_t offset, uint64_t len) {
  return driver->discard(offset, len);
}

// 格式化期间尝试启用校验卸载，探测不支持时保留软件校验。
nvme_command_ertr::future<> NVMeBlockDevice::try_enable_end_to_end_protection() {
  LOG_PREFIX(NVMeBlockDevice::try_enable_end_to_end_protection);
  // 先检查传输能否安全改变命名空间格式。
  if (!driver->supports_end_to_end_protection()) {
    INFO("the I/O transport does not support enabling end to end data "
         "protection, mkfs() will be done without this functionality.");
    co_return;
  }
  // 等待识别命名空间以取得可选逻辑块格式。
  auto id_ns_data = co_await driver->identify_namespace();
  // 未获得识别结果时跳过硬件保护。
  if (!id_ns_data) {
    INFO("the device does not support end to end data protection,\
      mkfs() will be done without this functionality.");
    co_return;
  }
  auto id_namespace_data = *id_ns_data;
  // 此实现遇到格式计数字段为零时直接退出。
  if (!id_namespace_data.nlbaf) {
    INFO("the device does not support end to end data protection,\
      mkfs() will be done without this functionality.");
    co_return;
  }
  // 以负值区分尚未找到格式和选中第零项。
  int lba_format_index = -1;
  // 只扫描下标严格小于该字段值的格式项。
  for (int i = 0; i < id_namespace_data.nlbaf; i++) {
    // TODO: enable other types of end to end data protection
    // Note that the nvme device will generate crc if the namespace
    // is formatted with meta size 8
    // The nvme device can provide other types of data protections.
    // But, for now, we only consider the checksum offload in the device side.
    // 选取首个每块附带八字节元数据的格式。
    if (id_namespace_data.lbaf[i].ms ==
	nvme_identify_namespace_data_t::METASIZE_FOR_CHECKSUM_OFFLOAD) {
      lba_format_index = i;
      // 将数据大小指数还原为字节数，供后续保护命令寻址。
      super.nvme_block_size = (1 << id_namespace_data.lbaf[i].lbads);
      break;
    }
  }
  // 无匹配格式时不发送格式化命令。
  if (lba_format_index == -1) {
    INFO("the device does not support end to end data protection,\
      mkfs() will be done without this functionality.");
    co_return;
  }

  // 使用识别阶段缓存的命名空间编号限定格式化目标。
  auto nsid = driver->get_namespace_id();
  nvme_admin_command_t cmd{};
  // 这是会改变命名空间格式的管理命令。
  cmd.common.opcode = nvme_admin_command_t::OPCODE_FORMAT_NVM;
  cmd.common.nsid = nsid;
  // TODO: configure other protect information types (2 or 3) see above
  // 指定第二类保护和之前选中的逻辑块格式。
  cmd.format.pi = nvme_format_nvm_command_t::PROTECT_INFORMATION_TYPE_2;
  cmd.format.lbaf = lba_format_index;
  // 等待管理命令完成，传输错误由协程向上传递。
  auto ret = co_await driver->pass_admin(cmd);
  // 收到非零命令状态时直接中止，不能当作不支持继续。
  if (ret != 0) {
    ERROR(
      "formt nvm command to use end-to-end-protection fails : {}", ret);
    ceph_abort();
  }

  // 格式变更后重新识别，确认设备实际采用的新设置。
  id_ns_data = co_await driver->identify_namespace();
  assert(id_ns_data);
  id_namespace_data = *id_ns_data;
  // 未得到第二类保护时不能在超级块声明已启用。
  ceph_assert(id_namespace_data.dps.protection_type ==
     nvme_format_nvm_command_t::PROTECT_INFORMATION_TYPE_2);
  // 校验通过后记录盘上保护标志。
  super.set_end_to_end_data_protection();
  // Activate PI on the driver so the superblock write that follows in
  // do_primary_mkfs() uses the PI command path.
  // 立即同步驱动状态，使接下来的超级块写入也携带保护信息。
  driver->set_protection_info(true, super.nvme_block_size);
}

// 在写超级块之前执行受配置控制的特性初始化。
nvme_command_ertr::future<> NVMeBlockDevice::initialize_nvme_features() {
  // 配置项为禁用开关，只有值为假才尝试改变格式。
  if (!crimson::common::get_conf<bool>("seastore_disable_end_to_end_data_protection")) {
    co_await try_enable_end_to_end_protection();
  }
}

}
