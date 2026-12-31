// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_SIMPLE_POLICY_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_SIMPLE_POLICY_H

#include "Policy.h"

namespace rbd {
namespace mirror {
namespace image_map {

// 以实例名下的镜像数量衡量负载，供领导者分配和再均衡。
class SimplePolicy : public Policy {
public:
  // 创建由 ImageMap 持有的策略，沿用其本地池上下文。
  static SimplePolicy *create(librados::IoCtx &ioctx) {
    return new SimplePolicy(ioctx);
  }

protected:
  // 由基类建立初始实例集合和映射锁。
  SimplePolicy(librados::IoCtx &ioctx);

  // 在持锁的实例表中为尚未归属的镜像选择负载最小的存活实例。
  std::string do_map(const InstanceToImageMap& map,
                     const std::string &global_image_id) override;

  // 根据总状态数和各实例现有负载，将新增迁移候选写入输出集合。
  void do_shuffle_add_instances(
      const InstanceToImageMap& map, size_t image_count,
      std::set<std::string> *remap_global_image_ids) override;

private:
  // 用存活实例数计算每个实例的目标镜像数，结果至少为一。
  size_t calc_images_per_instance(const InstanceToImageMap& map,
                                  size_t image_count);

};

} // namespace image_map
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_SIMPLE_POLICY_H
