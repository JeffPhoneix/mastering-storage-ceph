// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/nvme_block_device.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"
#include "crimson/os/seastore/random_block_manager/hdd_device.h"

namespace crimson::os::seastore {

// 为已选定的随机块后端创建介质对象，分配器由上层另行装配。
seastar::future<random_block_device::RBMDeviceRef>
get_rb_device(
  const std::string &device,
  device_type_t dtype,
  device_id_t id)
{
  // 与分段后端共用路径解析，避免对现成块文件重复追加文件名。
  std::string device_path = normalize_device_path(device);
  // 旋转介质有单独的设备实现，同样使用随机块地址空间。
  if (dtype == device_type_t::HDD) {
    // 包装为已就绪的设备引用，此处没有打开文件。
    return seastar::make_ready_future<random_block_device::RBMDeviceRef>(
      // 将外部编号平移到随机块设备号范围，供物理地址区分后端。
      std::make_unique<
        random_block_device::RotationalDevice
      >(std::move(device_path), dtype, DEVICE_ID_RANDOM_BLOCK_MIN + id));
  } else {
    // 其余介质走 NVMe 设备实现，具体驱动在该设备打开时再选择。
    return seastar::make_ready_future<random_block_device::RBMDeviceRef>(
      // NVMe 和旋转设备遵循同一编号换算规则。
      std::make_unique<
        random_block_device::nvme::NVMeBlockDevice
      >(std::move(device_path), dtype, DEVICE_ID_RANDOM_BLOCK_MIN + id));
  }
}

}
