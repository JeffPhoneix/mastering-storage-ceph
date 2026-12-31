// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_STATE_BUILDER_H
#define CEPH_RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_STATE_BUILDER_H

#include "tools/rbd_mirror/image_replayer/StateBuilder.h"
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

template <typename> class ImageMeta;

} // namespace snapshot
} // namespace mirror
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

template <typename> class SyncPointHandler;

// 在引导请求与快照回放器之间传递同一对映像。
template <typename ImageCtxT>
class StateBuilder : public image_replayer::StateBuilder<ImageCtxT> {
public:
  // 按跨集群共享的全局标识建立状态。
  static StateBuilder* create(const std::string& global_image_id) {
    return new StateBuilder(global_image_id);
  }

  // 两端各自的映像标识由引导阶段填入。
  StateBuilder(const std::string& global_image_id);
  // 析构前须经关闭流程释放本地镜像元数据。
  ~StateBuilder() override;

  // 先关本地映像，再将最终回调交给远端关闭流程。
  void close(Context* on_finish) override;

  // 快照模式不使用日志客户端的断连标记。
  bool is_disconnected() const override;

  // 工厂按快照模式选择复制流程。
  cls::rbd::MirrorImageMode get_mirror_image_mode() const override;

  // 此入口尚未实现，快照回放自行记录复制进度。
  image_sync::SyncPointHandler* create_sync_point_handler() override;

  // 引导结束后仍需用远端映像扫描快照并读取对象。
  bool replay_requires_remote_image() const override {
    return true;
  }

  // 本地映像缺失时构造请求，先登记镜像再创建映像，结果写回本状态。
  BaseRequest* create_local_image_request(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      const std::string& global_image_id,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      Context* on_finish) override;

  // 向引导方返回重同步标志和是否需要通用同步流程。
  BaseRequest* create_prepare_replay_request(
      const std::string& local_mirror_uuid,
      ProgressContext* progress_ctx,
      bool* resync_requested,
      bool* syncing,
      Context* on_finish) override;

  // 由外层回放器负责启动和关闭返回的快照回放器。
  image_replayer::Replayer* create_replayer(
      Threads<ImageCtxT>* threads,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& local_mirror_uuid,
      const std::string& local_mirror_peer_uuid,
      PoolMetaCache* pool_meta_cache,
      ReplayerListener* replayer_listener) override;

  // 通用同步点处理器的预留位置，当前工厂不会填充。
  SyncPointHandler<ImageCtxT>* sync_point_handler = nullptr;

  // 远端池为本端登记的对等端标识，空值表示尚无可用关联。
  std::string remote_mirror_peer_uuid;

  // 准备阶段创建，后续每轮扫描复用，关闭时释放。
  librbd::mirror::snapshot::ImageMeta<ImageCtxT>* local_image_meta = nullptr;

private:
  // 基类先确认本地为非主映像，再检查远端登记。
  bool is_linked_impl() const override;
};

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::snapshot::StateBuilder<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_STATE_BUILDER_H
