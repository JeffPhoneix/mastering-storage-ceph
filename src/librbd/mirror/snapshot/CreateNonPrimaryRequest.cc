// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/CreateNonPrimaryRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/mirror/snapshot/Utils.h"
#include "librbd/mirror/snapshot/WriteImageStateRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::CreateNonPrimaryRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 固定本轮回放的来源和镜像状态，另备池级查询上下文。
template <typename I>
CreateNonPrimaryRequest<I>::CreateNonPrimaryRequest(
    I* image_ctx, bool demoted, const std::string &primary_mirror_uuid,
    uint64_t primary_snap_id, const SnapSeqs& snap_seqs,
    const ImageState &image_state, uint64_t *snap_id, Context *on_finish)
  : m_image_ctx(image_ctx), m_demoted(demoted),
    m_primary_mirror_uuid(primary_mirror_uuid),
    m_primary_snap_id(primary_snap_id), m_snap_seqs(snap_seqs),
    m_image_state(image_state), m_snap_id(snap_id), m_on_finish(on_finish) {
  // 复制元数据池连接，使后面的命名空间切换只影响对端查询。
  m_default_ns_ctx.dup(m_image_ctx->md_ctx);
  // 池级对端列表存放在默认命名空间。
  m_default_ns_ctx.set_namespace("");
}

// 从检查本地快照视图是否过期开始。
template <typename I>
void CreateNonPrimaryRequest<I>::send() {
  refresh_image();
}

// 只有镜像状态要求刷新时才等待异步更新。
template <typename I>
void CreateNonPrimaryRequest<I>::refresh_image() {
  // 当前视图可用时仍须单独核实镜像模式。
  if (!m_image_ctx->state->is_refresh_required()) {
    get_mirror_image();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  // 让刷新回调接管后续查询，避免用旧快照判断能否继续。
  auto ctx = create_context_callback<
    CreateNonPrimaryRequest<I>,
    &CreateNonPrimaryRequest<I>::handle_refresh_image>(this);
  m_image_ctx->state->refresh(ctx);
}

// 刷新结束后决定是否允许读取镜像记录。
template <typename I>
void CreateNonPrimaryRequest<I>::handle_refresh_image(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 刷新失败时保留原错误，不尝试创建快照。
  if (r < 0) {
    lderr(cct) << "failed to refresh image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 快照视图已更新，接着读取池中该镜像的配置。
  get_mirror_image();
}

// 按本地镜像编号查找全局标识和镜像模式。
template <typename I>
void CreateNonPrimaryRequest<I>::get_mirror_image() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 将查询编码进读操作，结果留给完成回调解码。
  cls_client::mirror_image_get_start(&op, m_image_ctx->id);

  librados::AioCompletion *comp = create_rados_callback<
    CreateNonPrimaryRequest<I>,
    &CreateNonPrimaryRequest<I>::handle_get_mirror_image>(this);
  // 使用镜像自身的命名空间，避免读到默认空间的同名对象。
  int r = m_image_ctx->md_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  // 断言仅检查提交结果，释放提交方引用后仍由回调接收读结果。
  ceph_assert(r == 0);
  comp->release();
}

// 将配置检查与最近一次镜像快照的状态检查分开执行。
template <typename I>
void CreateNonPrimaryRequest<I>::handle_get_mirror_image(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  cls::rbd::MirrorImage mirror_image;
  // 读成功才从返回缓冲区解析镜像记录。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_image_get_finish(&iter, &mirror_image);
  }

  // 记录不存在时沿用默认日志模式，其余读取或解码错误直接返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirroring state: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 缺少记录和显式日志模式都会在此返回参数错误。
  if (mirror_image.mode != cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    lderr(cct) << "snapshot based mirroring is not enabled" << dendl;
    finish(-EINVAL);
    return;
  }

  // 孤立快照可跳过前序检查，普通回放拒绝未降级的主快照或未完成的普通非主快照。
  if (!is_orphan() && !util::can_create_non_primary_snapshot(m_image_ctx)) {
    finish(-EINVAL);
    return;
  }

  // 全局镜像标识区分镜像，随机后缀区分同一镜像的多次创建。
  uuid_d uuid_gen;
  uuid_gen.generate_random();
  m_snap_name = ".mirror.non_primary." + mirror_image.global_image_id + "." +
    uuid_gen.to_string();

  // 名称固定后再按降级标志决定是否查询对端。
  get_mirror_peers();
}

// 为降级交接准备需要保留的对端集合。
template <typename I>
void CreateNonPrimaryRequest<I>::get_mirror_peers() {
  // 普通非主快照无需关联池内对端，直接提交创建。
  if (!m_demoted) {
    create_snapshot();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 请求池级配置，方向筛选留到解码后执行。
  cls_client::mirror_peer_list_start(&op);

  auto aio_comp = create_rados_callback<
    CreateNonPrimaryRequest<I>,
    &CreateNonPrimaryRequest<I>::handle_get_mirror_peers>(this);
  // 清掉上一次镜像查询的结果，避免从旧记录开始解码。
  m_out_bl.clear();
  // 在默认命名空间提交读操作，由完成回调接收列表。
  int r = m_default_ns_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  // 提交成功即可释放本地完成句柄引用。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 从池配置中选出本地能够向其发送数据的对端。
template <typename I>
void CreateNonPrimaryRequest<I>::handle_get_mirror_peers(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  std::vector<cls::rbd::MirrorPeer> peers;
  // 仅在对象读取成功时解码列表，并保留解码错误。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_peer_list_finish(&iter, &peers);
  }

  // 查询失败不能当作池内没有对端。
  if (r < 0) {
    lderr(cct) << "failed to retrieve mirror peers: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 逐个检查相对于本地池的复制方向。
  for (auto &peer : peers) {
    // 仅接收的关系无需在此快照上保留发送关联。
    if (peer.mirror_peer_direction == cls::rbd::MIRROR_PEER_DIRECTION_RX) {
      continue;
    }
    // 按对端标识合并发送和双向关系。
    m_mirror_peer_uuids.insert(peer.uuid);
  }

  // 即使筛选结果为空，非主路径也继续创建。
  create_snapshot();
}

// 把后续回放所需的来源信息写进快照命名空间。
template <typename I>
void CreateNonPrimaryRequest<I>::create_snapshot() {
  CephContext *cct = m_image_ctx->cct;

  // 降级状态与普通非主状态都携带主站标识及其快照编号。
  cls::rbd::MirrorSnapshotNamespace ns{
    (m_demoted ? cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED :
                 cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY), {},
    m_primary_mirror_uuid, m_primary_snap_id};
  // 只有降级快照继承刚筛选的对端。
  if (m_demoted) {
    ns.mirror_peer_uuids = m_mirror_peer_uuids;
  }
  // 保留两端快照编号的对应关系，使续传能复用已有快照。
  ns.snap_seqs = m_snap_seqs;
  // 孤立快照直接完成，有来源的快照要等回放器更新复制进度。
  ns.complete = is_orphan();
  ldout(cct, 15) << "ns=" << ns << dendl;

  auto ctx = create_context_callback<
    CreateNonPrimaryRequest<I>,
    &CreateNonPrimaryRequest<I>::handle_create_snapshot>(this);
  // 以默认创建标志提交本地快照，等待回调后再查编号。
  m_image_ctx->operations->snap_create(ns, m_snap_name, 0, m_prog_ctx, ctx);
}

// 快照创建回调决定能否继续写入镜像状态。
template <typename I>
void CreateNonPrimaryRequest<I>::handle_create_snapshot(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 创建失败时没有可供本请求使用的快照编号。
  if (r < 0) {
    lderr(cct) << "failed to create mirror snapshot: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 非主快照由这里显式保存来源状态。
  write_image_state();
}

// 按创建时的名称找到本地编号，并决定是否需要写状态对象。
template <typename I>
void CreateNonPrimaryRequest<I>::write_image_state() {
  uint64_t snap_id;
  {
    // 共享锁保护名称到编号的索引，查完即释放，避免跨异步写持锁。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    snap_id = m_image_ctx->get_snap_id(
      cls::rbd::MirrorSnapshotNamespace{}, m_snap_name);
  }

  // 调用者可省略输出，提供时在状态写入之前就能得到编号。
  if (m_snap_id != nullptr) {
    *m_snap_id = snap_id;
  }

  // 孤立快照没有需要恢复的远端状态，到此即可成功。
  if (is_orphan()) {
    finish(0);
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    CreateNonPrimaryRequest<I>,
    &CreateNonPrimaryRequest<I>::handle_write_image_state>(this);

  // 用本地快照编号定位对象，内容仍是远端传入的镜像状态。
  auto req = WriteImageStateRequest<I>::create(m_image_ctx, snap_id,
                                               m_image_state, ctx);
  // 由写请求完成回调接续，本请求继续持有状态副本。
  req->send();
}

// 状态保存结果决定本次创建请求的最终返回值。
template <typename I>
void CreateNonPrimaryRequest<I>::handle_write_image_state(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 此处失败不会删除已经创建的非主快照。
  if (r < 0) {
    lderr(cct) << "failed to write image state: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 状态已保存，回放器随后决定是否复制数据对象并负责更新完成位。
  finish(0);
}

// 所有终止路径都在通知调用者后释放自身。
template <typename I>
void CreateNonPrimaryRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 回调可立即推进外层状态机，之后不再访问镜像上下文。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::CreateNonPrimaryRequest<librbd::ImageCtx>;
