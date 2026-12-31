// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_UTILS_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_UTILS_H

#include "include/int_types.h"
#include "include/stringify.h"
#include <string>

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {
namespace util {

// 按镜像站点的 UUID 生成读写镜像元数据时共用的键。
std::string get_image_meta_key(const std::string& mirror_uuid);

// 检查主快照创建条件，可选输出孤立快照需求和回滚编号，实际恢复由调用者执行。
template <typename ImageCtxT = librbd::ImageCtx>
bool can_create_primary_snapshot(ImageCtxT *image_ctx, bool demoted, bool force,
                                 bool* requires_orphan,
                                 uint64_t *rollback_snap_id);

// 检查最新镜像快照是否允许继续创建普通非主快照，孤立快照由调用方另行处理。
template <typename ImageCtxT = librbd::ImageCtx>
bool can_create_non_primary_snapshot(ImageCtxT *image_ctx);

// 以镜像、快照编号和从零开始的分片序号定位同一个状态对象。
template <typename ImageCtxT = librbd::ImageCtx>
std::string image_state_object_name(ImageCtxT *image_ctx, uint64_t snap_id,
                                    uint64_t index);

} // namespace util
} // namespace snapshot
} // namespace mirror
} // namespace librbd

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_UTILS_H
