// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <set>

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/block_rb_manager.h"

namespace crimson::os::seastore {

// 由随机块回收器持有的一组分配管理器，按设备号组织。
class RBMDeviceGroup {
public:
  // 创建空组时先建立可按设备号直接访问的槽位。
  RBMDeviceGroup() {
    // 每个槽位初始不持有管理器，编号可以不连续。
    rb_devices.resize(DEVICE_ID_MAX);
  }

  // 借出当前组已注册的有序设备号集合。
  const std::set<device_id_t>& get_device_ids() const {
    return device_ids;
  }

  // 按设备号顺序生成借用指针列表，组重置后这些指针失效。
  std::vector<RandomBlockManager*> get_rb_managers() const {
    // 调用者须先注册至少一个管理器。
    assert(device_ids.size());
    std::vector<RandomBlockManager*> ret;
    // 仅访问集合中登记过的槽位，跳过设备号空间中的空洞。
    for (auto& device_id : device_ids) {
      // 取原始指针供回收器遍历，所有权留在组内。
      auto rb_device = rb_devices[device_id].get();
      // 核对实际管理器与槽位编号一致后才加入结果。
      assert(rb_device->get_device_id() == device_id);
      ret.emplace_back(rb_device);
    }
    return ret;
  }

  // 从调用者接管单个随机块管理器。
  void add_rb_manager(RandomBlockManagerRef rbm) {
    // 以设备返回的物理编号为索引，包含随机块编号偏移。
    auto device_id = rbm->get_device_id();
    // 拒绝重复编号，避免覆盖仍被回收器引用的管理器。
    ceph_assert(!has_device(device_id));
    // 先转移所有权，再将编号加入可枚举集合。
    rb_devices[device_id] = std::move(rbm);
    device_ids.insert(device_id);
  }

  // 重置时销毁已接管的管理器并恢复空组布局。
  void reset() {
    rb_devices.clear();
    // 重新建立完整槽位表，使后续注册仍可直接按编号索引。
    rb_devices.resize(DEVICE_ID_MAX);
    // 同步清除已失效的枚举入口。
    device_ids.clear();
  }

  // 使用最小设备号成员的块字节数，注册过程未逐台比较块大小。
  auto get_block_size() const {
    assert(device_ids.size());
    return rb_devices[*device_ids.begin()]->get_block_size();
  }

  // 非空组借出首个成员的存储元数据，引用依赖底层设备存活。
  const seastore_meta_t &get_meta() const {
    assert(device_ids.size());
    return rb_devices[*device_ids.begin()]->get_meta();
  }

private:
  // 注册前检查编号有效性及是否已有对应成员。
  bool has_device(device_id_t id) const {
    assert(id <= DEVICE_ID_MAX_VALID);
    return device_ids.count(id) >= 1;
  }

  // 每个有效槽位独占一个管理器，组释放时一起销毁。
  std::vector<RandomBlockManagerRef> rb_devices;
  // 记录已占用的槽位编号，供遍历和查重使用。
  std::set<device_id_t> device_ids;
};

// 将整个管理器组的所有权移交随机块回收器。
using RBMDeviceGroupRef = std::unique_ptr<RBMDeviceGroup>;

}
