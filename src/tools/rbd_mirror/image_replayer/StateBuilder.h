// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_REPLAYER_STATE_BUILDER_H
#define CEPH_RBD_MIRROR_IMAGE_REPLAYER_STATE_BUILDER_H

#include "include/rados/librados_fwd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/Types.h"

struct Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

struct BaseRequest;
template <typename> class InstanceWatcher;
struct PoolMetaCache;
struct ProgressContext;
template <typename> class Threads;

namespace image_sync { struct SyncPointHandler; }

namespace image_replayer {

struct Replayer;
struct ReplayerListener;

// 保存单个镜像从引导到停止的两端状态，由具体镜像模式创建配套请求和回放器。
template <typename ImageCtxT>
class StateBuilder {
public:
  // 两端句柄和同步点处理器只能由一份状态负责收尾。
  StateBuilder(const StateBuilder&) = delete;
  // 禁止赋值覆盖仍被异步请求引用的资源。
  StateBuilder& operator=(const StateBuilder&) = delete;

  // 派生类释放专有资源后，基类检查公共句柄均已清空。
  virtual ~StateBuilder();

  // ImageReplayer 等关闭流程完成后通过此入口释放整个派生对象。
  virtual void destroy() {
    delete this;
  }

  // 由各模式决定关闭顺序，最后一项资源处理完才通知调用者。
  virtual void close(Context* on_finish) = 0;

  // 查询远端日志客户端是否被标为断开，快照模式固定返回假。
  virtual bool is_disconnected() const = 0;

  // 本地已为主时，引导请求跳过从远端回放。
  bool is_local_primary() const;
  // 远端未确认为主时，引导请求还要核对本地副本及关联关系。
  bool is_remote_primary() const;
  // 只有本地明确为非主且满足当前模式的关联条件才返回真。
  bool is_linked() const;

  // 返回构建器采用的模式，供准备阶段比对两端的镜像模式。
  virtual cls::rbd::MirrorImageMode get_mirror_image_mode() const = 0;

  // 日志引导同步时创建处理器供 ImageSync 借用，快照模式不走此接口。
  virtual image_sync::SyncPointHandler* create_sync_point_handler() = 0;
  // 同步结束或取消后由引导请求释放处理器。
  void destroy_sync_point_handler();

  // 返回真表示引导结束后仍需保留远端镜像以读取快照。
  virtual bool replay_requires_remote_image() const = 0;

  // 仅关闭远端镜像句柄，句柄为空时会同步完成回调。
  void close_remote_image(Context* on_finish);

  // 本地镜像缺失时，按远端镜像和池映射创建请求，由引导流程发送并等待结果。
  virtual BaseRequest* create_local_image_request(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      const std::string& global_image_id,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      Context* on_finish) = 0;

  // 请求完成后分别报告是否要求重新同步、是否仍需通过 ImageSync 续传。
  virtual BaseRequest* create_prepare_replay_request(
      const std::string& local_mirror_uuid,
      ProgressContext* progress_ctx,
      bool* resync_requested,
      bool* syncing,
      Context* on_finish) = 0;

  // 引导通过后创建对应模式的回放器，由监听器向 ImageReplayer 报告状态变化。
  virtual Replayer* create_replayer(
      Threads<ImageCtxT>* threads,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& local_mirror_uuid,
      const std::string& local_mirror_peer_uuid,
      PoolMetaCache* pool_meta_cache,
      ReplayerListener* replayer_listener) = 0;

  // 跨站点查找同一镜像的全局 ID，两端各自的镜像 ID 可以不同。
  std::string global_image_id;

  // 本地池内的镜像 ID，尚未找到或创建本地副本时可为空。
  std::string local_image_id;
  // 准备阶段取得的本地角色，未知时不能认定本地已关联。
  librbd::mirror::PromotionState local_promotion_state =
    librbd::mirror::PROMOTION_STATE_UNKNOWN;
  // 打开后供同步和回放写入的本地上下文，关闭请求完成前将其清空。
  ImageCtxT* local_image_ctx = nullptr;

  // 来自远端池元数据的镜像站点 UUID，日志模式用它核对本地主站点记录。
  std::string remote_mirror_uuid;
  // 全局 ID 在远端池中对应的镜像 ID，远端镜像缺失时可为空。
  std::string remote_image_id;
  // 远端准备请求查得的角色，初始未知，独立于客户端连接状态。
  librbd::mirror::PromotionState remote_promotion_state =
    librbd::mirror::PROMOTION_STATE_UNKNOWN;
  // 引导时打开的复制源，快照回放继续使用，日志回放改用远端日志。
  ImageCtxT* remote_image_ctx = nullptr;

protected:
  // 构建器持有的同步点处理器，仅在引导同步期间借给 ImageSync。
  image_sync::SyncPointHandler* m_sync_point_handler = nullptr;

  // 派生构建器以全局 ID 建立状态，允许此时尚未打开任一端。
  StateBuilder(const std::string& global_image_id);

  // 供派生类串接本地关闭步骤，未打开本地镜像时立即通知。
  void close_local_image(Context* on_finish);

private:
  // 基类已核实本地为非主，派生类只需按模式检查关联依据。
  virtual bool is_linked_impl() const = 0;

  // 本地句柄清空后通知派生类继续收尾。
  void handle_close_local_image(int r, Context* on_finish);
  // 远端句柄清空后通知发起关闭的引导或停止流程。
  void handle_close_remote_image(int r, Context* on_finish);
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::StateBuilder<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_REPLAYER_STATE_BUILDER_H
