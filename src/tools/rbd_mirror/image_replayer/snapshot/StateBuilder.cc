// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "StateBuilder.h"
#include "include/ceph_assert.h"
#include "include/Context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/mirror/snapshot/ImageMeta.h"
#include "tools/rbd_mirror/image_replayer/snapshot/CreateLocalImageRequest.h"
#include "tools/rbd_mirror/image_replayer/snapshot/PrepareReplayRequest.h"
#include "tools/rbd_mirror/image_replayer/snapshot/Replayer.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::" \
                           << "StateBuilder: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

// 沿用基类保存的全局映像标识，供两端映像配对。
template <typename I>
StateBuilder<I>::StateBuilder(const std::string& global_image_id)
  : image_replayer::StateBuilder<I>(global_image_id) {
}

// 检查异步关闭所负责的元数据清理已经结束。
template <typename I>
StateBuilder<I>::~StateBuilder() {
  ceph_assert(local_image_meta == nullptr);
}

// 远端不可达时也要让本地映像先完成关闭。
template <typename I>
void StateBuilder<I>::close(Context* on_finish) {
  dout(10) << dendl;

  // 回放已停止使用元数据，先解除它对本地映像的引用。
  delete local_image_meta;
  local_image_meta = nullptr;

  // close the remote image after closing the local
  // image in case the remote cluster is unreachable and
  // we cannot close it.
  // 包装回调忽略本地返回值，仍启动远端关闭并传递原回调。
  on_finish = new LambdaContext([this, on_finish](int) {
      this->close_remote_image(on_finish);
    });
  // 本地未打开时基类可直接完成这一步。
  this->close_local_image(on_finish);
}

// 此返回值只排除日志客户端断连分支，不能证明远端可达。
template <typename I>
bool StateBuilder<I>::is_disconnected() const {
  return false;
}

// 本地为非主时，以远端池是否提供对等端标识判定关联。
template <typename I>
bool StateBuilder<I>::is_linked_impl() const {
  // the remote has to have us registered as a peer
  return !remote_mirror_peer_uuid.empty();
}

// 让引导逻辑识别本组请求对应的复制模式。
template <typename I>
cls::rbd::MirrorImageMode StateBuilder<I>::get_mirror_image_mode() const {
  return cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT;
}

// 通用同步点工厂会触发断言，快照路径通过非主快照保存进度。
template <typename I>
image_sync::SyncPointHandler* StateBuilder<I>::create_sync_point_handler() {
  dout(10) << dendl;

  // TODO
  ceph_assert(false);
  return nullptr;
}

// 用引导阶段已打开的远端映像作为创建本地副本的来源。
template <typename I>
BaseRequest* StateBuilder<I>::create_local_image_request(
    Threads<I>* threads,
    librados::IoCtx& local_io_ctx,
    const std::string& global_image_id,
    PoolMetaCache* pool_meta_cache,
    ProgressContext* progress_ctx,
    Context* on_finish) {
  // 创建请求会在标识冲突时改写共享状态，引导方按最终成功的标识打开映像。
  return CreateLocalImageRequest<I>::create(
    threads, local_io_ctx, this->remote_image_ctx, global_image_id,
    pool_meta_cache, progress_ctx, this, on_finish);
}

// 将两个输出位置交给准备请求，供引导回调选择下一步。
template <typename I>
BaseRequest* StateBuilder<I>::create_prepare_replay_request(
    const std::string& local_mirror_uuid,
    ProgressContext* progress_ctx,
    bool* resync_requested,
    bool* syncing,
    Context* on_finish) {
  // 准备请求会把本地元数据对象留在当前状态中。
  return PrepareReplayRequest<I>::create(
    local_mirror_uuid, progress_ctx, this, resync_requested, syncing,
    on_finish);
}

// 为本对映像构造接收更新通知的快照回放器。
template <typename I>
image_replayer::Replayer* StateBuilder<I>::create_replayer(
    Threads<I>* threads,
    InstanceWatcher<I>* instance_watcher,
    const std::string& local_mirror_uuid,
    const std::string& local_mirror_peer_uuid,
    PoolMetaCache* pool_meta_cache,
    ReplayerListener* replayer_listener) {
  // 通过实例观察者协调同步名额，通过监听者向外层报告状态。
  return Replayer<I>::create(
    threads, instance_watcher, local_mirror_uuid, local_mirror_peer_uuid,
    pool_meta_cache, this, replayer_listener);
}

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::snapshot::StateBuilder<librbd::ImageCtx>;
