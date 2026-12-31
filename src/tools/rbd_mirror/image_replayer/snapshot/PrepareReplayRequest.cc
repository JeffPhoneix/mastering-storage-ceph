// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PrepareReplayRequest.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/mirror/snapshot/ImageMeta.h"
#include "tools/rbd_mirror/ProgressContext.h"
#include "tools/rbd_mirror/image_replayer/snapshot/StateBuilder.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::" \
                           << "PrepareReplayRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

using librbd::util::create_context_callback;

// 为本次引导重新判定重同步需求。
template <typename I>
void PrepareReplayRequest<I>::send() {
  // 默认无需重建，也不进入通用 ImageSync 分支。
  *m_resync_requested = false;
  *m_syncing = false;

  // 先读本地持久化请求，再决定是否允许正常回放。
  load_local_image_meta();
}

// 将元数据对象放入共享状态，使其寿命跨过本请求。
template <typename I>
void PrepareReplayRequest<I>::load_local_image_meta() {
  dout(15) << dendl;

  // 同一状态只创建一次，防止覆盖尚未释放的对象。
  ceph_assert(m_state_builder->local_image_meta == nullptr);
  // 用已打开的本地映像和本站镜像标识构造读取对象。
  m_state_builder->local_image_meta =
    librbd::mirror::snapshot::ImageMeta<I>::create(
      m_state_builder->local_image_ctx, m_local_mirror_uuid);

  auto ctx = create_context_callback<
    PrepareReplayRequest<I>,
    &PrepareReplayRequest<I>::handle_load_local_image_meta>(this);
  // 加载结果由回调解释，当前调用不决定是否重建。
  m_state_builder->local_image_meta->load(ctx);
}

// 只有远端可作为主副本时才向引导方报告重同步。
template <typename I>
void PrepareReplayRequest<I>::handle_load_local_image_meta(int r) {
  dout(15) << "r=" << r << dendl;

  // 没有记录可按默认标志继续，其余错误会中止引导。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to load local image-meta: " << cpp_strerror(r) << dendl;
    // 基类通知调用方后销毁请求，元数据仍随状态关闭。
    finish(r);
    return;
  }

  // 同时要求加载成功、显式请求和引导阶段确认的远端主角色。
  if (r >= 0 && m_state_builder->local_image_meta->resync_requested &&
      m_state_builder->is_remote_primary()) {
    *m_resync_requested = true;
  }
  // 是否重建由输出标志表达，读不到记录也按准备成功返回。
  finish(0);
}

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::snapshot::PrepareReplayRequest<librbd::ImageCtx>;
