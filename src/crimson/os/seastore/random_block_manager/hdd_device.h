// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include "crimson/os/seastore/random_block_manager/rbm_device.h"

namespace crimson::os::seastore::random_block_device {
// 机械盘通过每个实例自己的文件句柄执行随机块读写。
class RotationalDevice : public RBMDevice {
public:
  // 将设备身份和核内实例下标交给公共布局层。
  RotationalDevice(
    std::string device_path,
    device_type_t dtype,
    device_id_t id,
    store_index_t store_index = 0)
    : RBMDevice(device_path, dtype, id, store_index)
  {}
  // 默认析构与显式异步关闭句柄分开。
  ~RotationalDevice() = default;

  /// Device interface

  // 按设备分片数在每个核建立本地实例。
  seastar::future<> start(uint32_t shard_nums) final;

  // 等待分片服务停止。
  seastar::future<> stop() final {
    return shard_devices.stop();
  }

  // 在当前核按存储实例下标取得设备引用。
  Device& get_sharded_device(store_index_t store_index) final {
    // 下标必须落在本核已创建的实例数组内。
    assert(store_index < shard_devices.local().mshard_devices.size());
    return *shard_devices.local().mshard_devices[store_index];
  }

  // 由本核首个实例格式化共享设备。
  mkfs_ret mkfs(device_config_t config) final;

  // 在所有核加载盘上分片表。
  mount_ret mount() final;

  // 返回本实例文件关闭的异步结果。
  close_ertr::future<> close() final {
    return device.close();
  }

  /// RBMDevice interface

  // 单缓冲读以缓冲字节数作为期望完成长度。
  read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) final;
  // 顺序填充向量中的目标缓冲。
  read_ertr::future<> _readv(
    uint64_t offset,
    std::vector<bufferptr> ptrs) final;

  // 写缓冲由异步操作持有，机械盘路径不使用流提示。
  write_ertr::future<> write(
    uint64_t offset,
    bufferptr bptr,
    uint16_t stream = 0) final;

  // 按给定标志打开直接读写文件。
  open_ertr::future<> open(
    const std::string &path,
    seastar::open_flags mode) final;

  // 分组写入缓冲链并等待各组完成。
  write_ertr::future<> writev(
    uint64_t offset,
    ceph::bufferlist bl,
    uint16_t stream = 0) final;

  // 结合路径属性和临时文件句柄取得块大小及容量。
  stat_device_ret stat_device() final {
    // 跟随符号链接读取实际设备的属性。
    return seastar::file_stat(device_path, seastar::follow_symlink::yes
    ).then([this](auto stat) {
      // 另开句柄查询大小，不依赖分片读写句柄已打开。
      return seastar::open_file_dma(
        device_path,
	seastar::open_flags::rw | seastar::open_flags::dsync
      ).then([stat](auto file) mutable {
	// 在异步查询期间保留临时文件对象。
	return seastar::do_with(std::move(file), [stat](auto &file) mutable {
	  // 用文件接口返回的字节容量覆盖路径属性中的大小。
	  return file.size().then([stat](auto size) mutable {
	    stat.size = size;
	    return stat;
	  }).then([file](auto stat) mutable {
	    // 正常路径等临时句柄关闭后再返回更新后的属性。
	    return file.close().then([stat] {
	      return stat;
	    });
	  });
	});
      });
    // 将属性查询、打开、取大小或关闭的异常统一映射为输入输出错误。
    }).handle_exception([](auto e) -> stat_device_ret {
      return crimson::ct_error::input_output_error::make();
    });
  }

  // 返回公共设备基类保存的路径。
  std::string get_device_path() const final {
    return device_path;
  }

private:
  // 本实例打开后用于直接读写的文件。
  seastar::file device;
  // 每核保有按存储实例下标排列的设备集合。
  seastar::sharded<MultiShardDevices<RotationalDevice>> shard_devices;
};

}
