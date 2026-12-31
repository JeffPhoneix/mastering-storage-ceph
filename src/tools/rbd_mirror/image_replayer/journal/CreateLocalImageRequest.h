// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_CREATE_LOCAL_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_CREATE_LOCAL_IMAGE_REQUEST_H

#include "include/rados/librados_fwd.hpp"
#include "tools/rbd_mirror/BaseRequest.h"
#include <string>

struct Context;
namespace journal { class Journaler; }
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

class PoolMetaCache;
class ProgressContext;
template <typename> struct Threads;

namespace image_replayer {
namespace journal {

template <typename> class StateBuilder;

// 为日志镜像建立新的本地映像与远端客户端绑定，内容复制由引导流程另行启动。
template <typename ImageCtxT>
class CreateLocalImageRequest : public BaseRequest {
public:
  // 沿用引导请求的阶段通知接口。
  typedef rbd::mirror::ProgressContext ProgressContext;

  // 返回待发送的请求，完成回调返回后由基类释放请求自身。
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

  // 借用两端资源，复制跨集群稳定的映像标识供重试复用。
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

  // 从注销旧记录开始，完成时由调用方重新打开本地映像。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UNREGISTER_CLIENT  < * * * * * * * *
   *    |                               *
   *    v                               *
   * REGISTER_CLIENT                    *
   *    |                               *
   *    v               (id exists)     *
   * CREATE_LOCAL_IMAGE * * * * * * * * *
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 创建子请求沿用镜像服务的线程资源。
  Threads<ImageCtxT>* m_threads;
  // 本地目标池既用于生成映像编号，也接收创建操作。
  librados::IoCtx& m_local_io_ctx;
  // 借用已打开的源映像以取得名称和创建参数。
  ImageCtxT* m_remote_image_ctx;
  // 同一镜像在两端共享此标识，换本地编号时保持不变。
  std::string m_global_image_id;
  // 创建克隆时用池元数据解析父映像关系。
  PoolMetaCache* m_pool_meta_cache;
  // 可空的引导阶段观察者。
  ProgressContext* m_progress_ctx;
  // 在各次异步调用间保存候选编号和远端注册结果。
  StateBuilder<ImageCtxT>* m_state_builder;

  // 清除可能指向旧映像的远端注册。
  void unregister_client();
  // 确认旧记录已不存在后才能更换本地编号。
  void handle_unregister_client(int r);

  // 以新编号和同步中状态登记镜像对端。
  void register_client();
  // 注册成功才允许发起本地创建。
  void handle_register_client(int r);

  // 按远端名称创建日志模式的本地映像。
  void create_local_image();
  // 编号冲突时重走注册流程，其他结果交还引导请求。
  void handle_create_local_image(int r);

  // 向观察者报告当前步骤。
  void update_progress(const std::string& description);

};

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::CreateLocalImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_CREATE_LOCAL_IMAGE_REQUEST_H
