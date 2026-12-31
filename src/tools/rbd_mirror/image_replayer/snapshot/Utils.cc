// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Utils.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::util::" \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {
namespace util {

// 从本地非主镜像快照中反查远端快照 ID，无需访问远端镜像。
uint64_t compute_remote_snap_id(
    const ceph::shared_mutex& local_image_lock,
    const std::map<librados::snap_t, librbd::SnapInfo>& local_snap_infos,
    uint64_t local_snap_id, const std::string& remote_mirror_uuid) {
  // 调用方在遍历期间持有本地镜像锁，防止增删快照的写路径改变快照表。
  ceph_assert(ceph_mutex_is_locked(local_image_lock));

  // Search our local non-primary snapshots for a mapping to the remote
  // snapshot. The non-primary mirror snapshot with the mappings will always
  // come at or after the snapshot we are searching against
  // 从首个不小于目标 ID 的条目开始，既检查目标自身，也查找后续快照保存的映射。
  for (auto snap_it = local_snap_infos.lower_bound(local_snap_id);
       snap_it != local_snap_infos.end(); ++snap_it) {
    // 用户快照也能作为查询目标，但只有镜像快照的命名空间能提供主端信息。
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &snap_it->second.snap_namespace);
    // 跳过其他命名空间和主端快照，已降级的非主端快照仍可参与匹配。
    if (mirror_ns == nullptr || !mirror_ns->is_non_primary()) {
      continue;
    }

    // 先核对复制来源，即使本地 ID 正好相等，也不能沿用其他主端的快照编号。
    if (mirror_ns->primary_mirror_uuid != remote_mirror_uuid) {
      dout(20) << "local snapshot " << snap_it->first << " not tied to remote"
               << dendl;
      continue;
    } else if (local_snap_id == snap_it->first) {
      dout(15) << "local snapshot " << local_snap_id << " maps to "
               << "remote snapshot " << mirror_ns->primary_snap_id << dendl;
      // 目标就是这份非主镜像快照，直接取创建它时记录的主端快照 ID。
      return mirror_ns->primary_snap_id;
    }

    // 后续镜像快照按远端 ID 存放本地 ID，反查时要逐项比较值。
    const auto& snap_seqs = mirror_ns->snap_seqs;
    for (auto [remote_snap_id_seq, local_snap_id_seq] : snap_seqs) {
      // 首次命中就返回对应的远端键，本表未命中则继续检查下一份镜像快照。
      if (local_snap_id_seq == local_snap_id) {
        dout(15) << "local snapshot " << local_snap_id << " maps to "
                 << "remote snapshot " << remote_snap_id_seq << dendl;
        return remote_snap_id_seq;
      }
    }
  }

  // 本地查不到映射时，应用镜像状态的请求还可从远端非主镜像快照反向查找。
  return CEPH_NOSNAP;
}

} // namespace util
} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd
