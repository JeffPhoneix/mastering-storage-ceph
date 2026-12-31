// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_TYPES_H
#define CEPH_LIBRBD_MIRROR_TYPES_H

namespace librbd {
namespace mirror {

// GetInfoRequest 根据日志标签的归属或最新镜像快照判定被查询端的主从角色，复制进度另行记录。
enum PromotionState {
  // 尚无镜像快照可判定角色时，查询也能成功返回未知状态。
  PROMOTION_STATE_UNKNOWN,
  // 被查询端是主端，ImageReplayer 若在本地查到此角色就跳过回放。
  PROMOTION_STATE_PRIMARY,
  // 主端在别处或降级尚未传递完成，未指定强制提升时 PromoteRequest 返回 -EBUSY。
  PROMOTION_STATE_NON_PRIMARY,
  // 日志标签标记为孤立，或快照表明主端已降级；非主端须复制完降级快照才归入此状态。
  PROMOTION_STATE_ORPHAN
};

} // namespace mirror
} // namespace librbd

#endif // CEPH_LIBRBD_MIRROR_TYPES_H

