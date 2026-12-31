// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "StateBuilder.h"
#include "include/ceph_assert.h"
#include "include/Context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "tools/rbd_mirror/image_replayer/journal/CreateLocalImageRequest.h"
#include "tools/rbd_mirror/image_replayer/journal/PrepareReplayRequest.h"
#include "tools/rbd_mirror/image_replayer/journal/Replayer.h"
#include "tools/rbd_mirror/image_replayer/journal/SyncPointHandler.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "StateBuilder: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

// 基类以全局标识关联两端，日志专属字段随后由引导流程填充。
template <typename I>
StateBuilder<I>::StateBuilder(const std::string& global_image_id)
  : image_replayer::StateBuilder<I>(global_image_id) {
}

// 检查异步关闭已经交还远端日志资源。
template <typename I>
StateBuilder<I>::~StateBuilder() {
  ceph_assert(remote_journaler == nullptr);
}

// 反向组装回调，使可能阻塞的日志关闭排在本地映像释放之后。
template <typename I>
void StateBuilder<I>::close(Context* on_finish) {
  dout(10) << dendl;

  // close the remote journaler after closing the local image
  // in case we have lost contact w/ the remote cluster and
  // will block
  // 两个映像关闭回调都不转发入参错误，最后由日志关闭给出结果。
  on_finish = new LambdaContext([this, on_finish](int) {
      shut_down_remote_journaler(on_finish);
    });
  // 远端映像关闭后再交还本地映像。
  on_finish = new LambdaContext([this, on_finish](int) {
      this->close_local_image(on_finish);
    });
  // 从最外层回调开始执行关闭链。
  this->close_remote_image(on_finish);
}

// 只检查日志记录是否明确标为断连，供引导层跳过同步。
template <typename I>
bool StateBuilder<I>::is_disconnected() const {
  return (remote_client_state == cls::journal::CLIENT_STATE_DISCONNECTED);
}

// 基类已确认本地为非主且映像编号非空，这里再核对主站点身份。
template <typename I>
bool StateBuilder<I>::is_linked_impl() const {
  // 未知远端身份不能用于比较。
  ceph_assert(!this->remote_mirror_uuid.empty());
  return (local_primary_mirror_uuid == this->remote_mirror_uuid);
}

// 通用请求据此选择日志镜像路径。
template <typename I>
cls::rbd::MirrorImageMode StateBuilder<I>::get_mirror_image_mode() const {
  return cls::rbd::MIRROR_IMAGE_MODE_JOURNAL;
}

// 将日志客户端记录适配为映像同步所需的进度接口。
template <typename I>
image_sync::SyncPointHandler* StateBuilder<I>::create_sync_point_handler() {
  dout(10) << dendl;

  // 放入基类统一销毁的槽位，调用方取得借用指针。
  this->m_sync_point_handler = SyncPointHandler<I>::create(this);
  return this->m_sync_point_handler;
}

// 用当前已打开的远端映像构造本地创建请求。
template <typename I>
BaseRequest* StateBuilder<I>::create_local_image_request(
    Threads<I>* threads,
    librados::IoCtx& local_io_ctx,
    const std::string& global_image_id,
    PoolMetaCache* pool_meta_cache,
    ProgressContext* progress_ctx,
    Context* on_finish) {
  // 全局标识取自本对象，跨创建重试保持一致。
  return CreateLocalImageRequest<I>::create(
    threads, local_io_ctx, this->remote_image_ctx, this->global_image_id,
    pool_meta_cache, progress_ctx, this, on_finish);
}

// 让引导层通过两个独立输出区分重建与继续同步。
template <typename I>
BaseRequest* StateBuilder<I>::create_prepare_replay_request(
    const std::string& local_mirror_uuid,
    ProgressContext* progress_ctx,
    bool* resync_requested,
    bool* syncing,
    Context* on_finish) {
  // 请求借用本对象检查本地标签和远端注册记录。
  return PrepareReplayRequest<I>::create(
    local_mirror_uuid, progress_ctx, this, resync_requested, syncing,
    on_finish);
}

// 将引导准备好的日志资源移交给实时回放流程使用。
template <typename I>
image_replayer::Replayer* StateBuilder<I>::create_replayer(
    Threads<I>* threads,
    InstanceWatcher<I>* instance_watcher,
    const std::string& local_mirror_uuid,
    const std::string& local_mirror_peer_uuid,
    PoolMetaCache* pool_meta_cache,
    ReplayerListener* replayer_listener) {
  // 日志实现通过本端站点标识查询客户端，无需再次查池。
  return Replayer<I>::create(
    threads, local_mirror_uuid, this, replayer_listener);
}

// 在映像关闭后停止远端日志实例。
template <typename I>
void StateBuilder<I>::shut_down_remote_journaler(Context* on_finish) {
  // 引导可能在建立日志句柄前失败，此时没有待释放的实例。
  if (remote_journaler == nullptr) {
    on_finish->complete(0);
    return;
  }

  dout(10) << dendl;
  // 捕获最终通知，让日志关闭回调先完成资源回收。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_shut_down_remote_journaler(r, on_finish);
    });
  // 这里只发起关闭，实例仍需存活到回调。
  remote_journaler->shut_down(ctx);
}

// 远端关闭结果不影响本地句柄的回收。
template <typename I>
void StateBuilder<I>::handle_shut_down_remote_journaler(int r,
                                                        Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  // 记录错误后仍继续释放，错误码传回上层。
  if (r < 0) {
    derr << "failed to shut down remote journaler: " << cpp_strerror(r)
         << dendl;
  }

  // 删除后清空指针，防止后续关闭重复释放。
  delete remote_journaler;
  remote_journaler = nullptr;
  // 通知可能引起状态对象销毁，之后不再访问成员。
  on_finish->complete(r);
}

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::StateBuilder<librbd::ImageCtx>;
