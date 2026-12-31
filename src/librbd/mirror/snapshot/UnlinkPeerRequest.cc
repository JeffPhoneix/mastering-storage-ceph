// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/UnlinkPeerRequest.h"
#include "include/container_ios.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::UnlinkPeerRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 入口先检查缓存是否需要刷新，后续重查则直接请求刷新。
template <typename I>
void UnlinkPeerRequest<I>::send() {
  // 没有待处理的更新时可直接检查本地快照表。
  if (!m_image_ctx->state->is_refresh_required()) {
    unlink_peer();
    return;
  }

  // 已有更新通知时先取得新视图，避免按过期的对端集合选择删除。
  refresh_image();
}

// 把刷新完成后的决策交给镜像状态机的回调。
template <typename I>
void UnlinkPeerRequest<I>::refresh_image() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 回调持有本次请求的指针，刷新期间请求保持存活。
  auto ctx = create_context_callback<
    UnlinkPeerRequest<I>, &UnlinkPeerRequest<I>::handle_refresh_image>(this);
  // 等待刷新结果后再访问重建的快照表。
  m_image_ctx->state->refresh(ctx);
}

// 初次刷新和解绑后的复查都从这里回到同一套判断。
template <typename I>
void UnlinkPeerRequest<I>::handle_refresh_image(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 刷新出错时无法确认目标现状，向上返回刷新错误。
  if (r < 0) {
    lderr(cct) << "failed to refresh image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 重新按编号定位快照，不沿用上次检查的名称或对端列表。
  unlink_peer();
}

// 先从同一份快照表判断清理范围，再在锁外发起操作。
template <typename I>
void UnlinkPeerRequest<I>::unlink_peer() {
  CephContext *cct = m_image_ctx->cct;

  // 共享锁阻止刷新路径在遍历期间清空并重建快照表。
  m_image_ctx->image_lock.lock_shared();
  // 精确查找失败时循环不会执行，保留未找到的结果。
  int r = -ENOENT;
  cls::rbd::SnapshotNamespace snap_namespace;
  std::string snap_name;
  // 只有编号更大的镜像快照才能作为删除旧快照的依据。
  bool have_newer_mirror_snapshot = false;
  // 从目标开始按编号递增扫描，目标缺失时不以相邻快照替代。
  for (auto snap_it = m_image_ctx->snap_info.find(m_snap_id);
       snap_it != m_image_ctx->snap_info.end(); ++snap_it) {
    // 首轮复制目标的命名空间和名称，解锁后删除仍需要这两个值。
    if (snap_it->first == m_snap_id) {
      r = 0;
      snap_namespace = snap_it->second.snap_namespace;
      snap_name = snap_it->second.name;
    // 后续只看命名空间，普通快照不算后继，也不要求后继镜像快照已复制完成。
    } else if (std::holds_alternative<cls::rbd::MirrorSnapshotNamespace>(
                 snap_it->second.snap_namespace)) {
      ldout(cct, 15) << "located newer mirror snapshot" << dendl;
      // 找到一个后继即可停止，无需选出最新的一份。
      have_newer_mirror_snapshot = true;
      break;
    }
  }

  // 已进回收站的快照与查无此编号一样，向调用者报告目标不存在。
  if (r == -ENOENT ||
      std::holds_alternative<cls::rbd::TrashSnapshotNamespace>(
        snap_namespace)) {
    ldout(cct, 15) << "missing or trashed snapshot: snap_id=" << m_snap_id
                   << dendl;
    // 先释放共享锁，完成回调可能再次访问镜像。
    m_image_ctx->image_lock.unlock_shared();
    finish(-ENOENT);
    return;
  }

  // 从副本取得镜像专属的对端集合。
  auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
    &snap_namespace);
  // 其他仍存在的快照类型不支持解绑，按参数错误退出。
  if (mirror_ns == nullptr) {
    lderr(cct) << "not mirror snapshot (snap_id=" << m_snap_id << ")" << dendl;
    // 在调用外部回调前结束对快照表的保护。
    m_image_ctx->image_lock.unlock_shared();
    finish(-EINVAL);
    return;
  }

  // if there is or will be no more peers in the mirror snapshot and we have
  // a more recent mirror snapshot, remove the older one
  // 已有后继且集合为空或只剩指定对端时，先判断能否整份删除。
  if ((mirror_ns->mirror_peer_uuids.empty() ||
       (mirror_ns->mirror_peer_uuids.size() == 1 &&
        mirror_ns->mirror_peer_uuids.count(m_mirror_peer_uuid) != 0)) &&
      have_newer_mirror_snapshot) {
    // 允许删除时即使集合已经为空也继续回收旧快照。
    if (m_allow_remove) {
      // 删除操作会另行访问镜像状态，先解锁再用副本发起请求。
      m_image_ctx->image_lock.unlock_shared();
      remove_snapshot(snap_namespace, snap_name);
      return;
    } else {
      // 禁止整份删除时仍须检查是否需要单独解绑。
      ldout(cct, 15) << "skipping removal of snapshot: snap_id=" << m_snap_id
                     << ", mirror_peer_uuid=" << m_mirror_peer_uuid
                     << ", mirror_peer_uuids=" << mirror_ns->mirror_peer_uuids
                     << dendl;
    }
  }

  // 未走删除分支且对端已不在集合中，重复解绑直接成功。
  if (mirror_ns->mirror_peer_uuids.count(m_mirror_peer_uuid) == 0) {
    ldout(cct, 15) << "no peer to unlink: snap_id=" << m_snap_id
                   << ", mirror_peer_uuid=" << m_mirror_peer_uuid
                   << ", mirror_peer_uuids=" << mirror_ns->mirror_peer_uuids
                   << dendl;
    // 无需写镜像头，释放读锁后即可完成。
    m_image_ctx->image_lock.unlock_shared();
    finish(0);
    return;
  }

  // 读锁只保护本地判断，解锁后由对象类核对镜像头中的实际记录。
  m_image_ctx->image_lock.unlock_shared();

  ldout(cct, 15) << "snap_id=" << m_snap_id << ", "
                 << "mirror_peer_uuid=" << m_mirror_peer_uuid << dendl;
  librados::ObjectWriteOperation op;
  // 把快照编号和对端标识编码进同一次镜像头更新。
  librbd::cls_client::mirror_image_snapshot_unlink_peer(&op, m_snap_id,
                                                        m_mirror_peer_uuid);
  // 由完成回调接收对象类对本次解绑的返回值。
  auto aio_comp = create_rados_callback<
    UnlinkPeerRequest<I>, &UnlinkPeerRequest<I>::handle_unlink_peer>(this);
  // 在元数据池的镜像头上提交操作，返回零只表示提交成功。
  r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交方的完成句柄引用，异步操作仍可触发回调。
  aio_comp->release();
}

// 按对象类的执行结果区分需要复查的状态和确定的写入失败。
template <typename I>
void UnlinkPeerRequest<I>::handle_unlink_peer(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 快照或对端缺失都可能返回未找到，刷新后才能区分两者。
  if (r == -ERESTART || r == -ENOENT) {
    // 若服务端拒绝单独解绑最后一个对端，下一轮允许检查整份删除条件。
    if (r == -ERESTART) {
      ldout(cct, 15) << "unlinking last peer not supported" << dendl;
      m_allow_remove = true;
    }
    // 两种返回值都要重新读取快照表，不能直接认定旧快照可删。
    refresh_image();
    return;
  }

  // 其余写入错误直接传回，不发送更新通知。
  if (r < 0) {
    lderr(cct) << "failed to unlink peer: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 镜像头已更新，通知观察者后再复查本地视图。
  notify_update();
}

// 触发本地更新处理并异步通知镜像头的观察者。
template <typename I>
void UnlinkPeerRequest<I>::notify_update() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 把通知结果与先前的解绑写入结果分开处理。
  auto ctx = create_context_callback<
    UnlinkPeerRequest<I>, &UnlinkPeerRequest<I>::handle_notify_update>(this);
  // 由镜像上下文标记本地更新并转交观察者发送通知。
  m_image_ctx->notify_update(ctx);
}

// 通知阶段的错误不会撤销已经完成的解绑。
template <typename I>
void UnlinkPeerRequest<I>::handle_notify_update(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 通知目标不存在或等待超时时仍继续刷新，确认解绑后的快照状态。
  if (r == -ENOENT || r == -ETIMEDOUT) {
    // non-fatel errors
    lderr(cct) << "failed to notify update: " << cpp_strerror(r) << dendl;
  // 其余通知错误直接上报，即使对端已从镜像头移除。
  } else if (r < 0) {
    lderr(cct) << "failed to notify update: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 刷新后若集合已空且允许删除，还可能继续回收这份旧快照。
  refresh_image();
}

// 将整份快照的清理交给镜像的快照删除流程。
template <typename I>
void UnlinkPeerRequest<I>::remove_snapshot(
    const cls::rbd::SnapshotNamespace& snap_namespace,
    const std::string& snap_name) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 删除分支由独立回调收尾，无需再走单独解绑的通知路径。
  auto ctx = create_context_callback<
    UnlinkPeerRequest<I>, &UnlinkPeerRequest<I>::handle_remove_snapshot>(this);
  // 按命名空间和名称删除，避免在锁外引用快照表条目。
  m_image_ctx->operations->snap_remove(snap_namespace, snap_name, ctx);
}

// 删除结果按目标是否已消失判定。
template <typename I>
void UnlinkPeerRequest<I>::handle_remove_snapshot(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 并发删除导致的未找到已满足目标，其他错误仍需上报。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to remove snapshot: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 删除成功或目标已不存在，都无需再次解绑。
  finish(0);
}

// 在调用者接手结果前结束请求的生命周期。
template <typename I>
void UnlinkPeerRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 先取出回调指针，销毁请求后不能再读取成员。
  auto on_finish = m_on_finish;
  delete this;
  // 调用者自行决定是否容忍本次清理错误。
  on_finish->complete(r);
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::UnlinkPeerRequest<librbd::ImageCtx>;
