// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_CREATE_LOCAL_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_CREATE_LOCAL_IMAGE_REQUEST_H

#include "include/rados/librados_fwd.hpp"
#include "tools/rbd_mirror/BaseRequest.h"
#include <string>

struct Context;
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

class PoolMetaCache;
class ProgressContext;
template <typename> struct Threads;

namespace image_replayer {
namespace snapshot {

template <typename> class StateBuilder;

// 为缺失的本地副本登记新标识，并按远端映像创建它。
template <typename ImageCtxT>
class CreateLocalImageRequest : public BaseRequest {
public:
  // 沿用引导方的阶段通知接口。
  typedef rbd::mirror::ProgressContext ProgressContext;

  // 返回尚未发送的请求，完成后由基类自行销毁。
  static CreateLocalImageRequest* create(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      ImageCtxT* remote_image_ctx,
      const std::string& global_image_id,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      StateBuilder<ImageCtxT>* state_builder,
      Context* on_finish) {
    return new CreateLocalImageRequest(threads, local_io_ctx, remote_image_ctx,
                                       global_image_id, pool_meta_cache,
                                       progress_ctx, state_builder, on_finish);
  }

  // 保留跨回调使用的全局标识，借用两端上下文与共享状态。
  CreateLocalImageRequest(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      ImageCtxT* remote_image_ctx,
      const std::string& global_image_id,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      StateBuilder<ImageCtxT>* state_builder,
      Context* on_finish)
    : BaseRequest(on_finish),
      m_threads(threads),
      m_local_io_ctx(local_io_ctx),
      m_remote_image_ctx(remote_image_ctx),
      m_global_image_id(global_image_id),
      m_pool_meta_cache(pool_meta_cache),
      m_progress_ctx(progress_ctx),
      m_state_builder(state_builder) {
  }

  // 从检查上次遗留的本地标识开始。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * DISABLE_MIRROR_IMAGE < * * * * * *
   *    |                             *
   *    v                             *
   * REMOVE_MIRROR_IMAGE              *
   *    |                             *
   *    v                             *
   * ADD_MIRROR_IMAGE                 *
   *    |                             *
   *    v               (id exists)   *
   * CREATE_LOCAL_IMAGE * * * * * * * *
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 供下层创建请求调度异步工作。
  Threads<ImageCtxT>* m_threads;
  // 本地目标池的操作上下文，登记和建映像共用。
  librados::IoCtx& m_local_io_ctx;
  // 已打开的复制源，提供名称及创建所需的映像信息。
  ImageCtxT* m_remote_image_ctx;
  // 两端共享的标识，本地标识冲突重试时仍保持不变。
  std::string m_global_image_id;
  // 供创建请求解析父映像相关的池信息。
  PoolMetaCache* m_pool_meta_cache;
  // 可为空，仅报告引导阶段名称。
  ProgressContext* m_progress_ctx;
  // 保存当前候选本地标识，成功后供引导方打开映像。
  StateBuilder<ImageCtxT>* m_state_builder;

  // 有旧标识时先将镜像登记转入禁用中状态。
  void disable_mirror_image();
  // 只有状态修改成功才可移除登记。
  void handle_disable_mirror_image(int r);

  // 删除旧标识的镜像记录，保留映像数据。
  void remove_mirror_image();
  // 删除成功后清空旧标识以便重新分配。
  void handle_remove_mirror_image(int r);

  // 为新标识写入创建中的镜像记录。
  void add_mirror_image();
  // 登记成功后才允许创建实际映像。
  void handle_add_mirror_image(int r);

  // 以快照模式发起通用创建请求。
  void create_local_image();
  // 区分标识冲突重试与需要返回引导方的失败。
  void handle_create_local_image(int r);

  // 将当前步骤转交给可选的进度接收方。
  void update_progress(const std::string& description);

};

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::snapshot::CreateLocalImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_CREATE_LOCAL_IMAGE_REQUEST_H
