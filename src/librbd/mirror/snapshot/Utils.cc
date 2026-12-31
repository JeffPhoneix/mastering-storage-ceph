// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/dout.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "librbd/ImageCtx.h"
#include "librbd/mirror/snapshot/Utils.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::util: " \
                           << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {
namespace util {

namespace {

// 镜像快照的状态分片使用独立的对象名前缀。
const std::string IMAGE_STATE_OBJECT_PREFIX = "rbd_mirror_snapshot.";

// 调用者持有镜像共享锁，从未复制完的快照之前向更早的记录找回滚点。
bool get_rollback_snap_id(
    std::map<librados::snap_t, SnapInfo>::reverse_iterator it,
    std::map<librados::snap_t, SnapInfo>::reverse_iterator end,
    uint64_t *rollback_snap_id) {

  // 逆序迭代器每前进一步就检查一个更小的快照编号。
  for (; it != end; it++) {
    // 只有镜像命名空间提供复制状态。
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &it->second.snap_namespace);
    // 跳过普通快照等不参与镜像状态转换的记录。
    if (mirror_ns == nullptr) {
      continue;
    }
    // 遇到主快照或任一降级状态即选中，不再要求其完成标志为真。
    if (mirror_ns->state != cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY) {
      break;
    }
    // 普通非主快照只有复制完成才能作为回滚点，否则继续向前找。
    if (mirror_ns->complete) {
      break;
    }
  }

  // 循环提前停止时迭代器指向最近的可用记录。
  if (it != end) {
    // 仅返回快照编号，提升请求随后按编号查名称并执行回滚。
    *rollback_snap_id = it->first;
    return true;
  }

  // 遍历到头仍无可用记录，不能从这份未完成的副本提升。
  return false;
}

} // anonymous namespace

// 为同一镜像上的不同站点区分各自的镜像元数据。
std::string get_image_meta_key(const std::string& mirror_uuid) {
  // 读写和移除元数据时都要保留包含前导点的键前缀。
  return ".rbd_mirror." + mirror_uuid;
}

// 根据最近的镜像快照判断能否创建主快照，并为提升请求计算前置操作。
template <typename I>
bool can_create_primary_snapshot(I *image_ctx, bool demoted, bool force,
                                 bool* requires_orphan,
                                 uint64_t *rollback_snap_id) {
  CephContext *cct = image_ctx->cct;

  // 普通创建可省略此输出，提升请求先假定无需创建孤立快照。
  if (requires_orphan != nullptr) {
    *requires_orphan = false;
  }
  // 用无快照哨兵表示无需回滚，只有找到有效目标才改写。
  if (rollback_snap_id) {
    *rollback_snap_id = CEPH_NOSNAP;
  }

  // 共享锁防止刷新重建快照表，逆序查找及回滚点搜索都在锁内完成。
  std::shared_lock image_locker{image_ctx->image_lock};

  // 从最大编号开始，首个镜像快照决定本次角色转换。
  for (auto it = image_ctx->snap_info.rbegin();
       it != image_ctx->snap_info.rend(); it++) {
    // 提取镜像命名空间中的角色和复制完成标志。
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &it->second.snap_namespace);
    // 更新的非镜像快照不会改变前一次镜像角色。
    if (mirror_ns == nullptr) {
      continue;
    }
    ldout(cct, 20) << "previous snapshot snap_id=" << it->first << " "
                   << *mirror_ns << dendl;
    // 上一份处于任一降级状态时，只有强制请求可以继续。
    if (mirror_ns->is_demoted() && !force) {
      lderr(cct) << "trying to create primary snapshot without force "
                 << "when previous primary snapshot is demoted"
                 << dendl;
      return false;
    }

    // 普通非主快照需额外检查提升条件，已降级的非主快照不进入此分支。
    if (mirror_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY) {
      // 未要求强制切换时不能从普通非主快照直接转为主端。
      if (!force) {
        lderr(cct) << "trying to create primary snapshot without force "
                   << "when previous snapshot is non-primary"
                   << dendl;
        return false;
      }
      // 即使强制切换，也不能从普通非主状态直接生成主端降级快照。
      if (demoted) {
        lderr(cct) << "trying to create primary demoted snapshot "
                   << "when previous snapshot is non-primary"
                   << dendl;
        return false;
      }

      // 提升调用者需要先建立不关联原主端的孤立快照。
      if (requires_orphan != nullptr) {
        *requires_orphan = !mirror_ns->is_demoted();
      }
      // 未完成的复制可能已改动镜像，提升前还需退回更早的快照。
      if (!mirror_ns->complete) {
        ldout(cct, 20) << "needs rollback" << dendl;
        // 直接创建主快照的调用者不接收回滚编号，无法承担这一步恢复。
        if (!rollback_snap_id) {
          lderr(cct) << "trying to create primary snapshot "
                     << "when previous non-primary snapshot is not copied yet"
                     << dendl;
          return false;
        }
        // 先越过当前未完成的快照，再向旧记录搜索，找不到就拒绝提升。
        if (!get_rollback_snap_id(++it, image_ctx->snap_info.rend(),
                                  rollback_snap_id)) {
          lderr(cct) << "cannot rollback" << dendl;
          return false;
        }
        ldout(cct, 20) << "rollback_snap_id=" << *rollback_snap_id << dendl;
      }
      // 检查通过只返回判定和可选输出，提升请求据此安排孤立快照和回滚。
      return true;
    }

    // 主快照或已通过强制检查的降级快照无需再查更早的记录。
    return true;
  }

  ldout(cct, 20) << "no previous mirror snapshots found" << dendl;
  // 没有镜像历史时允许建立第一份主快照。
  return true;
}

// 以最近一次镜像角色和复制状态判断能否开启下一轮非主快照复制。
template <typename I>
bool can_create_non_primary_snapshot(I *image_ctx) {
  CephContext *cct = image_ctx->cct;

  // 遍历期间阻止镜像刷新替换快照表，函数返回时自动释放共享锁。
  std::shared_lock image_locker{image_ctx->image_lock};

  // 由新到旧跳过非镜像条目，找到首个镜像条目后即给出结论。
  for (auto it = image_ctx->snap_info.rbegin();
       it != image_ctx->snap_info.rend(); it++) {
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &it->second.snap_namespace);
    // 只检查镜像命名空间，避免普通快照掩盖尚未完成的复制。
    if (mirror_ns != nullptr) {
      ldout(cct, 20) << "previous mirror snapshot snap_id=" << it->first << " "
                     << *mirror_ns << dendl;

      // 普通非主状态要求上一轮已完成，降级状态另行放行。
      if (mirror_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY) {
        // 上一份还在复制时拒绝新建，保留原有复制进度的归属。
        if (!mirror_ns->complete) {
          lderr(cct) << "trying to create non-primary snapshot "
                     << "when previous non-primary snapshot is not copied yet"
                     << dendl;
          return false;
        }
        // 上一轮已复制完成，可以建立下一份非主快照。
        return true;
      }

      // 最近的主快照尚未降级，不能直接在该镜像上接收非主快照。
      if (mirror_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY) {
        lderr(cct) << "trying to create non-primary snapshot "
                   << "when previous primary snapshot is not in demoted state"
                   << dendl;
        return false;
      }
      // 两种降级状态都允许继续，不再检查完成标志。
      return true;
    }
  }

  ldout(cct, 20) << "no previous mirror snapshots found" << dendl;
  // 尚无镜像快照时允许首次接收复制。
  return true;
}

// 为写入、读取和清理状态分片构造一致的对象名。
template <typename I>
std::string image_state_object_name(I *image_ctx, uint64_t snap_id,
                                    uint64_t index) {
  // 镜像标识和快照编号限定状态所属范围，末段是对象序号而非字节偏移。
  return IMAGE_STATE_OBJECT_PREFIX + image_ctx->id + "." +
    stringify(snap_id) + "." + stringify(index);
}

} // namespace util
} // namespace snapshot
} // namespace mirror
} // namespace librbd

template bool librbd::mirror::snapshot::util::can_create_primary_snapshot(
  librbd::ImageCtx *image_ctx, bool demoted, bool force,
  bool* requires_orphan, uint64_t *rollback_snap_id);

template bool librbd::mirror::snapshot::util::can_create_non_primary_snapshot(
  librbd::ImageCtx *image_ctx);

template std::string librbd::mirror::snapshot::util::image_state_object_name(
  librbd::ImageCtx *image_ctx, uint64_t snap_id, uint64_t index);
