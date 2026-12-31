// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_SNAPSHOT_H
#define CEPH_LIBRBD_API_SNAPSHOT_H

#include "include/rbd/librbd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include <string>

namespace librbd {

struct ImageCtx;

namespace api {

// 按镜像上下文查询各命名空间的快照，修改请求交给 Operations。
template <typename ImageCtxT = librbd::ImageCtx>
struct Snapshot {

  // 按镜像快照 ID 查询所属组的池、组名和组快照名。
  static int get_group_namespace(ImageCtxT *ictx, uint64_t snap_id,
                                 snap_group_namespace_t *group_snap);

  // 取回快照移入回收站前的命名空间类型和名称。
  static int get_trash_namespace(ImageCtxT *ictx, uint64_t snap_id,
                                 snap_trash_namespace_t *trash_snap);

  // 读取镜像同步快照的主端标识、对端集合和复制进度。
  static int get_mirror_namespace(
      ImageCtxT *ictx, uint64_t snap_id,
      snap_mirror_namespace_t *mirror_snap);

  // 只取类型时无需再访问组目录。
  static int get_namespace_type(ImageCtxT *ictx, uint64_t snap_id,
			        snap_namespace_type_t *namespace_type);

  // 按 ID 删除时保留实际命名空间，不自动展平子镜像。
  static int remove(ImageCtxT *ictx, uint64_t snap_id);

  // 按 ID 返回快照当前名称。
  static int get_name(ImageCtxT *ictx, uint64_t snap_id, std::string *snap_name);

  // 名称反查限定用户快照，未命中返回 ENOENT。
  static int get_id(ImageCtxT *ictx, const std::string& snap_name, uint64_t *snap_id);

  // 向已有容器追加各命名空间的快照及其字节大小。
  static int list(ImageCtxT *ictx, std::vector<snap_info_t>& snaps);

  // 用命名空间和名称联合查询，查无记录时成功返回假值。
  static int exists(ImageCtxT *ictx, const cls::rbd::SnapshotNamespace& snap_namespace,
		    const char *snap_name, bool *exists);

  // 校验公开标志后创建用户快照，沿用调用方的进度接收器。
  static int create(ImageCtxT *ictx, const char *snap_name, uint32_t flags,
                    ProgressContext& pctx);

  // 按标志选择是否先展平子镜像、解除保护，再删除用户快照。
  static int remove(ImageCtxT *ictx, const char *snap_name, uint32_t flags, ProgressContext& pctx);

  // 读取快照数量上限，旧端不支持时返回无上限值。
  static int get_limit(ImageCtxT *ictx, uint64_t *limit);

  // 通过镜像操作接口设置快照数量限制。
  static int set_limit(ImageCtxT *ictx, uint64_t limit);

  // 直接读取当前快照表中的时间戳，本接口不刷新也不加锁。
  static int get_timestamp(ImageCtxT *ictx, uint64_t snap_id, struct timespec *timestamp);

  // 正在解除保护的用户快照仍按受保护返回。
  static int is_protected(ImageCtxT *ictx, const char *snap_name, bool *protect);

  // 输入命名空间参与查找，命中后用快照实际记录回填。
  static int get_namespace(ImageCtxT *ictx, const char *snap_name,
                           cls::rbd::SnapshotNamespace *snap_namespace);

};

} // namespace api
} // namespace librbd

extern template class librbd::api::Snapshot<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_SNAPSHOT_H
