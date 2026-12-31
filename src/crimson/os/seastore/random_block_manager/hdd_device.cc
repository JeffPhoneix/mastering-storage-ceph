// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/random_block_manager/hdd_device.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore::random_block_device {

// 根据分片总数启动各核的机械盘实例。
seastar::future<> RotationalDevice::start(uint32_t shard_nums) {
  // 保留设备分片数供本次服务规模计算。
  device_shard_nums = shard_nums;
  // 按核数向上取整，最后一轮多出的实例由挂载时识别。
  auto num_shard_services =
    (device_shard_nums + seastar::this_smp_shard_count() - 1 ) /
      seastar::this_smp_shard_count();
  LOG_PREFIX(NVMeBlockDevice::start);
  DEBUG("device_shard_nums={} seastar::smp={}, num_shard_services={}",
    device_shard_nums, seastar::this_smp_shard_count(), num_shard_services);
  // 向各核传递相同的设备路径、类型和编号。
  return shard_devices.start(
    num_shard_services,
    device_path,
    get_device_type(),
    get_device_id());
}

// 机械盘是否承担日志取决于有无缓存设备。
RotationalDevice::mkfs_ret RotationalDevice::mkfs(device_config_t config) {
  LOG_PREFIX(RotationalDevice::mkfs);
  INFO("{}", config);
  // 由本核第一个实例一次写入整台设备的分片表。
  return shard_devices.local().mshard_devices[0]->do_primary_mkfs(
    config,
    // 此处以运行时核数作为格式化分片数。
    seastar::this_smp_shard_count(),
    // If there's no cache devices, the rotational
    // device is supposed to hold the journal
    // 无缓存层时使用环形日志配置大小，否则本盘日志长度为零。
    config.cache_devices.empty()
      ? crimson::common::get_conf<Option::size_t>("seastore_cbjournal_size") : 0);
}

// 挂载完成要等所有核上的本地实例加载完布局。
RotationalDevice::mount_ret RotationalDevice::mount() {
  LOG_PREFIX(RotationalDevice::mount);
  DEBUG("mount");
  // 在各核启动挂载，每个核内部依次遍历实例。
  return shard_devices.invoke_on_all([](auto &local_device) {
    return seastar::do_for_each(
      local_device.mshard_devices,
      [](auto &mshard_device) {
      // 复用公共分片挂载流程，外层将其错误视为断言失败。
      return mshard_device->do_shard_mount(
      ).handle_error(
	crimson::ct_error::assert_all(
	  "Invalid error in RBMDevice::do_mount"
	)
      );
    });
  });
}

// 按缓冲长度读取，短读也作为失败返回。
read_ertr::future<> RotationalDevice::read(
  uint64_t offset,
  bufferptr &bptr)
{
  // 在提交前保存预期字节数，供完成回调比较。
  auto length = bptr.length();
  // 设备只收到目标指针，调用方须保持缓冲有效直到完成。
  return device.dma_read(offset, bptr.c_str(), length
  // 将文件接口异常转为设备读取错误。
  ).handle_exception([](auto e) -> read_ertr::future<size_t> {
    return crimson::ct_error::input_output_error::make();
  }).then([length](auto result) -> read_ertr::future<> {
    // 完成字节不足时不在这里补读。
    if (result != length) {
      return crimson::ct_error::input_output_error::make();
    }
    return read_ertr::now();
  });
}

// 将多块目标内存描述成从同一设备偏移开始的向量读。
read_ertr::future<> RotationalDevice::_readv(
  uint64_t offset,
  std::vector<bufferptr> ptrs) {
  LOG_PREFIX(NVMeBlockDevice::_readv);
  DEBUG("block: read offset {}, {} buffers", offset, ptrs.size());
  // 没有目标缓冲时直接完成，不向设备提交空请求。
  if (ptrs.size() == 0) {
    return read_ertr::now();
  }

  std::vector<iovec> iov;
  size_t length = 0;
  // 逐段累加期望长度并检查每段都是完整块。
  for (auto &ptr : ptrs) {
    length += ptr.length();
    assert((ptr.length() % super.block_size) == 0);
    // 向量只保存内存地址和长度，不复制数据。
    iov.emplace_back(ptr.c_str(), ptr.length());
  }
  // 移交描述符数组，底层内存仍须由外部引用保持有效。
  return device.dma_read(offset, std::move(iov)
  // 提交或读取异常统一向上报告输入输出错误。
  ).handle_exception(
    [FNAME](auto e) -> read_ertr::future<size_t> {
    ERROR("read: dma_read got error{}", e);
    return crimson::ct_error::input_output_error::make();
  }).then([length, FNAME](auto result) -> read_ertr::future<> {
    // 按所有目标的总字节数判断是否读满。
    if (result != length) {
      ERROR("read: dma_read got error with not proper length");
      return crimson::ct_error::input_output_error::make();
    }
    return read_ertr::now();
  });
}

// 单缓冲写入期间由异步作用域持有源数据。
write_ertr::future<> RotationalDevice::write(
  uint64_t offset,
  bufferptr bptr,
  uint16_t stream)
{
  auto length = bptr.length();
  // 移入缓冲以免设备使用裸指针时源内存提前释放。
  return seastar::do_with(std::move(bptr), [this, offset, length](auto &bptr) {
    // 从指定设备字节偏移提交整段写入。
    return device.dma_write(offset, bptr.c_str(), length
    // 文件写异常转换为输入输出错误。
    ).handle_exception([](auto e) -> write_ertr::future<size_t> {
      return crimson::ct_error::input_output_error::make();
    }).then([length](auto result) -> write_ertr::future<> {
      // 即便异步操作正常返回，短写仍不能当作成功。
      if (result != length) {
        return crimson::ct_error::input_output_error::make();
      }
      return write_ertr::now();
    });
  });
}

// 打开本实例后续直接读写所需的文件句柄。
open_ertr::future<> RotationalDevice::open(
  const std::string &path,
  seastar::open_flags mode)
{
  // 打开成功后才把文件对象移入设备成员。
  return seastar::open_file_dma(path, mode).then([this](auto file) {
    device = std::move(file);
  // 打开异常以设备输入输出错误返回。
  }).handle_exception([](auto e) -> open_ertr::future<> {
    return crimson::ct_error::input_output_error::make();
  });
}

// 整理缓冲链后并发写入多组向量。
write_ertr::future<> RotationalDevice::writev(
  uint64_t offset,
  ceph::bufferlist bl,
  uint16_t stream) {
  // 按设备块粒度重组不满足对齐要求的缓冲。
  bl.rebuild_aligned(super.block_size);

  // 同时保留向量描述和源数据直到各组异步操作结束。
  return seastar::do_with(
    bl.prepare_iovs(),
    std::move(bl),
    [this, offset](auto& iovs, auto& bl)
  {
    // 各组独立下发，失败时这里不会撤销其他组已写入的数据。
    return write_ertr::parallel_for_each(
      iovs,
      [this, offset](auto& p) mutable
    {
      // 每组相对偏移叠加请求起点，完成顺序不影响目标位置。
      auto off = offset + p.offset;
      auto len = p.length;
      auto& iov = p.iov;
      // 移交该组向量，保留预期长度供回调检查。
      return device.dma_write(off, std::move(iov)
      ).handle_exception(
        [](auto e) -> write_ertr::future<size_t>
      {
        // 将该组写入异常交给并发操作汇总。
        return crimson::ct_error::input_output_error::make();
      }).then([len](size_t written) -> write_ertr::future<> {
        // 任何一组短写都会使整个请求无法成功完成。
        if (written != len) {
          return crimson::ct_error::input_output_error::make();
        }
        return write_ertr::now();
      });
    });
  });
}

}
