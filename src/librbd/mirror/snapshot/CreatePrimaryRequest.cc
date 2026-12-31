// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/CreatePrimaryRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/mirror/snapshot/UnlinkPeerRequest.h"
#include "librbd/mirror/snapshot/Utils.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::CreatePrimaryRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 保存创建参数并隔离池级查询对命名空间的修改。
template <typename I>
CreatePrimaryRequest<I>::CreatePrimaryRequest(
    I *image_ctx, const std::string& global_image_id,
    uint64_t clean_since_snap_id, uint64_t snap_create_flags, uint32_t flags,
    uint64_t *snap_id, Context *on_finish)
  : m_image_ctx(image_ctx), m_global_image_id(global_image_id),
    m_clean_since_snap_id(clean_since_snap_id),
    m_snap_create_flags(snap_create_flags), m_flags(flags), m_snap_id(snap_id),
    m_on_finish(on_finish) {
  // 复制镜像元数据池上下文，保留原上下文供镜像操作使用。
  m_default_ns_ctx.dup(m_image_ctx->md_ctx);
  // 对端列表按池维护，读取时切回默认命名空间。
  m_default_ns_ctx.set_namespace("");
}

// 先判断当前镜像快照序列能否追加指定类型的主快照。
template <typename I>
void CreatePrimaryRequest<I>::send() {
  // 此处不接收回滚目标，即使强制创建也不能直接越过未完成的普通非主快照。
  if (!util::can_create_primary_snapshot(
        m_image_ctx,
        ((m_flags & CREATE_PRIMARY_FLAG_DEMOTED) != 0),
        ((m_flags & CREATE_PRIMARY_FLAG_FORCE) != 0), nullptr, nullptr)) {
    // 前序状态不允许创建时立即回调，不查询对端。
    finish(-EINVAL);
    return;
  }

  // 将全局镜像标识与每次新生成的随机后缀组合为内部名称。
  uuid_d uuid_gen;
  uuid_gen.generate_random();
  m_snap_name = ".mirror.primary." + m_global_image_id + "." +
    uuid_gen.to_string();

  // 创建前确定哪些对端需要保留该快照。
  get_mirror_peers();
}

// 从池默认命名空间异步取得对端列表。
template <typename I>
void CreatePrimaryRequest<I>::get_mirror_peers() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 把列举请求加入读操作，等待回调再解析返回内容。
  cls_client::mirror_peer_list_start(&op);

  librados::AioCompletion *comp = create_rados_callback<
    CreatePrimaryRequest<I>,
    &CreatePrimaryRequest<I>::handle_get_mirror_peers>(this);
  // 清空接收缓冲区，提交到池级镜像配置对象。
  m_out_bl.clear();
  int r = m_default_ns_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  // 返回零只表示已提交，调用方可释放完成句柄引用。
  ceph_assert(r == 0);
  comp->release();
}

// 根据本地发送方向和空集合策略决定是否继续。
template <typename I>
void CreatePrimaryRequest<I>::handle_get_mirror_peers(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  std::vector<cls::rbd::MirrorPeer> peers;
  // 读成功才解析列表，解码结果也参与错误判断。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_peer_list_finish(&iter, &peers);
  }

  // 获取配置失败时即使允许空集合也不能继续。
  if (r < 0) {
    lderr(cct) << "failed to retrieve mirror peers: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 逐个筛选可从本地接收镜像更新的对端。
  for (auto &peer : peers) {
    // 仅允许本地接收的对端无需保留这份主快照。
    if (peer.mirror_peer_direction == cls::rbd::MIRROR_PEER_DIRECTION_RX) {
      continue;
    }
    // 发送及双向对端按标识去重。
    m_mirror_peer_uuids.insert(peer.uuid);
  }

  // 筛选后没有发送目标时，只有显式允许空集合才能创建。
  if (m_mirror_peer_uuids.empty() &&
      ((m_flags & CREATE_PRIMARY_FLAG_IGNORE_EMPTY_PEERS) == 0)) {
    lderr(cct) << "no mirror tx peers configured for the pool" << dendl;
    finish(-EINVAL);
    return;
  }

  // 将筛选结果交给新快照，并保留用于后续清理。
  create_snapshot();
}

// 为普通主快照或降级交接点构造镜像命名空间。
template <typename I>
void CreatePrimaryRequest<I>::create_snapshot() {
  // 主快照不填写远端来源标识，编号字段表示数据未变的起点。
  cls::rbd::MirrorSnapshotNamespace ns{
    ((m_flags & CREATE_PRIMARY_FLAG_DEMOTED) != 0 ?
      cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED :
      cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY),
    m_mirror_peer_uuids, "", m_clean_since_snap_id};

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "name=" << m_snap_name << ", "
                 << "ns=" << ns << dendl;
  auto ctx = create_context_callback<
    CreatePrimaryRequest<I>,
    &CreatePrimaryRequest<I>::handle_create_snapshot>(this);
  // 仅传递底层快照标志，主快照的镜像状态由创建操作内部采集。
  m_image_ctx->operations->snap_create(ns, m_snap_name, m_snap_create_flags,
                                       m_prog_ctx, ctx);
}

// 等底层创建结束再刷新，避免过早读取新快照的信息。
template <typename I>
void CreatePrimaryRequest<I>::handle_create_snapshot(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 创建报错直接交给调用者，不进入旧关联清理。
  if (r < 0) {
    lderr(cct) << "failed to create mirror snapshot: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 即使不需要输出编号，清理也依赖最新完成位。
  refresh_image();
}

// 通过刷新统一取得本地和远程代建快照的最新视图。
template <typename I>
void CreatePrimaryRequest<I>::refresh_image() {
  // refresh is required to retrieve the snapshot id (if snapshot
  // created via remote RPC) and complete flag (regardless)
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    CreatePrimaryRequest<I>,
    &CreatePrimaryRequest<I>::handle_refresh_image>(this);
  // 交由刷新回调回查名称并开始筛选旧快照。
  m_image_ctx->state->refresh(ctx);
}

// 刷新后先交付可选编号，再尝试回收旧关联。
template <typename I>
void CreatePrimaryRequest<I>::handle_refresh_image(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 刷新失败仍需报错，此前创建的快照不会在这里撤销。
  if (r < 0) {
    lderr(cct) << "failed to refresh image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 未请求编号时省去名称查询。
  if (m_snap_id != nullptr) {
    // 共享锁稳定名称索引，防止查询期间快照表被更新。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    *m_snap_id = m_image_ctx->get_snap_id(
      cls::rbd::MirrorSnapshotNamespace{}, m_snap_name);
    ldout(cct, 15) << "snap_id=" << *m_snap_id << dendl;
  }

  // 离开查询锁范围后再独立扫描快照表。
  unlink_peer();
}

// 优先处理空关联和未完成的主快照，其次按对端限制保留数量。
template <typename I>
void CreatePrimaryRequest<I>::unlink_peer() {
  // TODO: Document semantics for unlink_peer
  // 上限按快照个数计算，配置至少允许保留三个。
  uint64_t max_snapshots = m_image_ctx->config.template get_val<uint64_t>(
    "rbd_mirroring_max_mirroring_snapshots");
  ceph_assert(max_snapshots >= 3);

  std::string peer_uuid;
  // 尚未选中目标时用无快照哨兵初始化编号。
  uint64_t snap_id = CEPH_NOSNAP;

  {
    // 共享锁让两轮筛选看到同一份快照表，跳出作用域后才提交修改。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    // 对每个发送目标按编号从小到大查找优先清理项。
    for (const auto& peer : m_mirror_peer_uuids) {
      for (const auto& snap_info_pair : m_image_ctx->snap_info) {
        // 只检查镜像命名空间，其他快照不参与清理。
        auto info = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
          &snap_info_pair.second.snap_namespace);
        if (info == nullptr) {
          continue;
        }
        // 空关联可直接入选，未完成的主快照则必须仍关联当前对端。
        if (info->mirror_peer_uuids.empty() ||
            (info->mirror_peer_uuids.count(peer) != 0 &&
             info->is_primary() && !info->complete)) {
          // 只复制目标标识和编号，离锁后不再引用表中元素。
          peer_uuid = peer;
          snap_id = snap_info_pair.first;
          goto do_unlink;
        }
      }
    }
    // 没有优先清理项时，分别计算每个对端关联的普通主快照数量。
    for (const auto& peer : m_mirror_peer_uuids) {
      // 从零开始计数，另存达到上限时的候选编号。
      size_t count = 0;
      uint64_t unlink_snap_id = 0;
      // 依快照编号递增扫描，遇到角色边界就重新计数。
      for (const auto& snap_info_pair : m_image_ctx->snap_info) {
        auto info = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
          &snap_info_pair.second.snap_namespace);
        // 非镜像快照既不计数也不中断当前区间。
        if (info == nullptr) {
          continue;
        }
        // 降级主快照也会截断连续的普通主快照区间。
        if (info->state != cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY) {
          // reset counters -- we count primary snapshots after the last
          // promotion
          count = 0;
          unlink_snap_id = 0;
          continue;
        }
        // 当前对端已经解除关联的快照不占其配额。
        if (info->mirror_peer_uuids.count(peer) == 0) {
          // snapshot is not linked with this peer
          continue;
        }
        count++;
        // 恰好达到上限时仅记下编号，此时还不能解除关联。
        if (count == max_snapshots) {
          unlink_snap_id = snap_info_pair.first;
        }
        // 例如上限为三时，遇到第四份才解除第三份的关联，保留新到的第四份。
        if (count > max_snapshots) {
          peer_uuid = peer;
          snap_id = unlink_snap_id;
          goto do_unlink;
        }
      }
    }
  }

  // 本轮未选出任何目标，创建流程成功结束。
  finish(0);
  return;

do_unlink:
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "peer=" << peer_uuid << ", snap_id=" << snap_id << dendl;

  // 此时已释放快照表读锁，子请求可刷新或删除快照。
  auto ctx = create_context_callback<
    CreatePrimaryRequest<I>,
    &CreatePrimaryRequest<I>::handle_unlink_peer>(this);
  // 允许在有更新镜像快照且解除后不再关联任何对端时删除旧快照。
  auto req = UnlinkPeerRequest<I>::create(m_image_ctx, snap_id, peer_uuid, true,
                                          ctx);
  // 等待这一次解除完成，避免并行清理依据同一份旧表选中目标。
  req->send();
}

// 清理属于尽力操作，只有成功才继续下一轮。
template <typename I>
void CreatePrimaryRequest<I>::handle_unlink_peer(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 解除失败立即停扫，已创建的主快照仍按成功返回。
  if (r < 0) {
    lderr(cct) << "failed to unlink peer: " << cpp_strerror(r) << dendl;
    finish(0); // not fatal
    return;
  }

  // 关联集合或快照表可能已经改变，从头选择下一个目标。
  unlink_peer();
}

// 通知上层最终创建结果并释放本轮查询和清理状态。
template <typename I>
void CreatePrimaryRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 外层回调返回后请求不再承接任何异步操作。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::CreatePrimaryRequest<librbd::ImageCtx>;
