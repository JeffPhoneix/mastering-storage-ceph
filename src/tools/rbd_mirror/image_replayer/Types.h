// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_REPLAYER_TYPES_H
#define CEPH_RBD_MIRROR_IMAGE_REPLAYER_TYPES_H

namespace rbd {
namespace mirror {
namespace image_replayer {

// ImageReplayer 将单镜像状态归为三级，InstanceReplayer 据此汇总告警和错误数量。
enum HealthState {
  // 没有保留异常或同步状态，正常回放和正常停止都可归入此级。
  HEALTH_STATE_OK,
  // 引导同步中或状态未知时提示关注，尚不计入错误数。
  HEALTH_STATE_WARNING,
  // 其余已记录的异常状态计入错误数，例如因回放失败而停止。
  HEALTH_STATE_ERROR
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_REPLAYER_TYPES_H
