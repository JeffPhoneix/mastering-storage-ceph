// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SyncPointCreateRequest.h"
#include "include/uuid.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "tools/rbd_mirror/image_sync/Types.h"
#include "tools/rbd_mirror/image_sync/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_sync::SyncPointCreateRequest: " \
                           << this << " " << __func__

namespace rbd {
namespace mirror {
namespace image_sync {

using librbd::util::create_context_callback;

// 先在请求私有列表中确定新区间的起点，发送时再生成终点名称。
template <typename I>
SyncPointCreateRequest<I>::SyncPointCreateRequest(
    I *remote_image_ctx,
    const std::string &local_mirror_uuid,
    SyncPointHandler* sync_point_handler,
    Context *on_finish)
  : m_remote_image_ctx(remote_image_ctx),
    m_local_mirror_uuid(local_mirror_uuid),
    m_sync_point_handler(sync_point_handler),
    m_on_finish(on_finish) {
  // 从处理器取得副本，避免构造请求时就改动后续复制读取的进度。
  m_sync_points_copy = m_sync_point_handler->get_sync_points();
  // 追加前至多允许一个已有区间，当前 ImageSync 仅在列表为空时发起创建。
  ceph_assert(m_sync_points_copy.size() < 2);

  // initialize the updated client meta with the new sync point
  // 新点默认没有起始快照，也没有已完成的对象编号。
  m_sync_points_copy.emplace_back();
  // 若已有同步点，新区间从前一区间的终点开始。
  if (m_sync_points_copy.size() > 1) {
    m_sync_points_copy.back().from_snap_name =
      m_sync_points_copy.front().snap_name;
  }
}

// 先登记名称，后续引导才能据此检查中断时快照是否已经创建。
template <typename I>
void SyncPointCreateRequest<I>::send() {
  send_update_sync_points();
}

// 首次发送和重名重试都要提交本次候选名称。
template <typename I>
void SyncPointCreateRequest<I>::send_update_sync_points() {
  uuid_d uuid_gen;
  // 每次尝试都重新生成随机后缀，避免重试仍使用冲突名称。
  uuid_gen.generate_random();

  // 复用构造时追加的队尾，保留原有起点及此前同步点。
  auto& sync_point = m_sync_points_copy.back();
  // 前缀标识本地镜像端，后缀区分该端的不同创建尝试。
  sync_point.snap_name = util::get_snapshot_name_prefix(m_local_mirror_uuid) +
                         uuid_gen.to_string();

  // 由更新回调确认登记结果，不能把提交请求当作登记成功。
  auto ctx = create_context_callback<
    SyncPointCreateRequest<I>,
    &SyncPointCreateRequest<I>::handle_update_sync_points>(this);
  // 沿用当前快照编号映射，传入假值表示复制尚未完成。
  m_sync_point_handler->update_sync_points(
    m_sync_point_handler->get_snap_seqs(), m_sync_points_copy, false, ctx);
}

// 只有远端日志客户端接受更新后，才进入快照准备阶段。
template <typename I>
void SyncPointCreateRequest<I>::handle_update_sync_points(int r) {
  dout(20) << ": r=" << r << dendl;

  // 登记失败直接向 ImageSync 返回错误，本次尝试尚未发起快照创建。
  if (r < 0) {
    derr << ": failed to update client data: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 名称已经登记，先刷新创建操作将要查询的远端镜像状态。
  send_refresh_image();
}

// 请求创建前的刷新，完成后由首次刷新回调决定是否继续。
template <typename I>
void SyncPointCreateRequest<I>::send_refresh_image() {
  dout(20) << dendl;

  Context *ctx = create_context_callback<
    SyncPointCreateRequest<I>, &SyncPointCreateRequest<I>::handle_refresh_image>(
      this);
  // 将请求交给远端镜像状态机，等待其报告刷新结果。
  m_remote_image_ctx->state->refresh(ctx);
}

// 首次刷新失败时可能只留下同步点记录，恢复时需重新核对快照。
template <typename I>
void SyncPointCreateRequest<I>::handle_refresh_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 此处不撤销已经提交的名称，也不继续创建快照。
  if (r < 0) {
    derr << ": remote image refresh failed: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 使用刷新后的镜像视图发起创建，同名检查仍由快照操作执行。
  send_create_snap();
}

// 在远端固定本次深复制的终点，供 ImageSync 随后按名称查找。
template <typename I>
void SyncPointCreateRequest<I>::send_create_snap() {
  dout(20) << dendl;

  // 取刚刚登记的队尾名称，不能用已有区间的终点代替。
  auto& sync_point = m_sync_points_copy.back();

  // 创建回调区分名称冲突与其他失败，决定是否重新登记。
  Context *ctx = create_context_callback<
    SyncPointCreateRequest<I>, &SyncPointCreateRequest<I>::handle_create_snap>(
      this);
  // 在用户命名空间创建快照，跳过通知客户端暂停写入的步骤。
  m_remote_image_ctx->operations->snap_create(
    cls::rbd::UserSnapshotNamespace(), sync_point.snap_name.c_str(),
    librbd::SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE, m_prog_ctx, ctx);
}

// 根据快照操作的结果选择换名重试、报错或更新本地视图。
template <typename I>
void SyncPointCreateRequest<I>::handle_create_snap(int r) {
  dout(20) << ": r=" << r << dendl;

  // 同名快照可能早已存在，不能直接把它认作本次创建的复制终点。
  if (r == -EEXIST) {
    // 先以新名称覆盖队尾记录，登记成功后再走刷新和创建流程。
    send_update_sync_points();
    return;
  } else if (r < 0) {
    // 其他错误原样上报，已登记的同步点留待下次引导检查。
    derr << ": failed to create snapshot: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 快照操作成功后再刷新一次，后续复制要按名称解析远端快照编号。
  send_final_refresh_image();
}

// 将创建后的刷新结果单独交给结束回调，避免再次进入创建阶段。
template <typename I>
void SyncPointCreateRequest<I>::send_final_refresh_image() {
  dout(20) << dendl;

  Context *ctx = create_context_callback<
    SyncPointCreateRequest<I>,
    &SyncPointCreateRequest<I>::handle_final_refresh_image>(this);
  // 等待远端镜像上下文更新，不能只凭创建回调就启动深复制。
  m_remote_image_ctx->state->refresh(ctx);
}

// 末次刷新只决定本请求的结果，具体快照编号由复制路径另行查询。
template <typename I>
void SyncPointCreateRequest<I>::handle_final_refresh_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 即使创建已成功也要上报刷新失败，此处不会删除快照或撤销登记。
  if (r < 0) {
    derr << ": failed to refresh image for snapshot: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 通知 ImageSync 可以准备复制，此时尚未复制镜像对象。
  finish(0);
}

// 将首个终止错误或成功结果交还上层，结束请求生命周期。
template <typename I>
void SyncPointCreateRequest<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  // 回调可立即推进上层流程，返回后不再访问借用的处理器和镜像。
  m_on_finish->complete(r);
  // 各阶段串行移交控制权，终止路径没有下一阶段回调。
  delete this;
}

} // namespace image_sync
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_sync::SyncPointCreateRequest<librbd::ImageCtx>;
