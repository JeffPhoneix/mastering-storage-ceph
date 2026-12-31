// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_STATE_BUILDER_H
#define CEPH_RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_STATE_BUILDER_H

#include "tools/rbd_mirror/image_replayer/StateBuilder.h"
#include "cls/journal/cls_journal_types.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"
#include <string>

struct Context;

namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

template <typename> class SyncPointHandler;

// 在引导、基础同步和增量回放之间传递同一映像的日志状态。
template <typename ImageCtxT>
class StateBuilder : public image_replayer::StateBuilder<ImageCtxT> {
public:
  // 从映像类型取得配套的日志接口。
  typedef librbd::journal::TypeTraits<ImageCtxT> TypeTraits;
  // 远端日志句柄贯穿注册和实时回放。
  typedef typename TypeTraits::Journaler Journaler;

  // 按全局映像标识创建一份跨阶段状态。
  static StateBuilder* create(const std::string& global_image_id) {
    return new StateBuilder(global_image_id);
  }

  // 将两端共享的映像身份交给基类保存。
  StateBuilder(const std::string& global_image_id);
  // 析构要求远端日志句柄已经释放。
  ~StateBuilder() override;

  // 串行关闭远端映像、本地映像和远端日志句柄。
  void close(Context* on_finish) override;

  // 返回已记录的客户端断连状态，不主动探测集群。
  bool is_disconnected() const override;

  // 供通用引导流程识别日志复制模式。
  cls::rbd::MirrorImageMode get_mirror_image_mode() const override;

  // 为基础复制提供基于日志客户端记录的同步点接口。
  image_sync::SyncPointHandler* create_sync_point_handler() override;

  // 实时回放直接读取远端日志，引导结束后可关闭远端映像。
  bool replay_requires_remote_image() const override {
    return false;
  }

  // 构造负责注册新编号与创建本地映像的请求。
  BaseRequest* create_local_image_request(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      const std::string& global_image_id,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      Context* on_finish) override;

  // 构造启动检查请求，分别输出重同步要求和未完成的基础同步状态。
  BaseRequest* create_prepare_replay_request(
      const std::string& local_mirror_uuid,
      ProgressContext* progress_ctx,
      bool* resync_requested,
      bool* syncing,
      Context* on_finish) override;

  // 为上层映像回放器提供日志模式的实现。
  image_replayer::Replayer* create_replayer(
      Threads<ImageCtxT>* threads,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& local_mirror_uuid,
      const std::string& local_mirror_peer_uuid,
      PoolMetaCache* pool_meta_cache,
      ReplayerListener* replayer_listener) override;

  // 本地记录的主站点身份，用来判断与当前远端是否相连。
  std::string local_primary_mirror_uuid;

  // 持有远端日志实例，关闭回调负责删除。
  Journaler* remote_journaler = nullptr;
  // 客户端连接状态与下方元数据中的复制阶段分别维护。
  cls::journal::ClientState remote_client_state =
    cls::journal::CLIENT_STATE_CONNECTED;
  // 引导时取得的对端记录，包含目标编号、同步点和快照映射。
  librbd::journal::MirrorPeerClientMeta remote_client_meta;

  // 此成员与基类的处理器槽位不同，当前工厂使用基类槽位。
  SyncPointHandler<ImageCtxT>* sync_point_handler = nullptr;

private:
  // 核对本地所认的主站点与当前远端身份。
  bool is_linked_impl() const override;

  // 没有远端句柄时直接完成关闭。
  void shut_down_remote_journaler(Context* on_finish);
  // 即使关闭报错也释放实例并转交返回码。
  void handle_shut_down_remote_journaler(int r, Context* on_finish);
};

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::StateBuilder<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_STATE_BUILDER_H
