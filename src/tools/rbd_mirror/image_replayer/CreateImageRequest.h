// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_CREATE_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_CREATE_IMAGE_REQUEST_H

#include "include/int_types.h"
#include "include/types.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/Types.h"
#include <string>

class Context;
namespace librbd { class ImageCtx; }
namespace librbd { class ImageOptions; }

namespace rbd {
namespace mirror {

class PoolMetaCache;
template <typename> struct Threads;

namespace image_replayer {

// 为日志和快照模式创建本地副本，保留远端已有的父快照关系。
template <typename ImageCtxT = librbd::ImageCtx>
class CreateImageRequest {
public:
  // 调用方先选定本地名称、标识和镜像模式，并提供已打开的源镜像。
  static CreateImageRequest *create(
      Threads<ImageCtxT> *threads,
      librados::IoCtx &local_io_ctx,
      const std::string &global_image_id,
      const std::string &remote_mirror_uuid,
      const std::string &local_image_name,
      const std::string &local_image_id,
      ImageCtxT *remote_image_ctx,
      PoolMetaCache* pool_meta_cache,
      cls::rbd::MirrorImageMode mirror_image_mode,
      Context *on_finish) {
    return new CreateImageRequest(threads, local_io_ctx, global_image_id,
                                  remote_mirror_uuid, local_image_name,
                                  local_image_id, remote_image_ctx,
                                  pool_meta_cache, mirror_image_mode,
                                  on_finish);
  }

  // 保存创建参数，借用远端上下文直到创建或克隆结束。
  CreateImageRequest(
      Threads<ImageCtxT> *threads, librados::IoCtx &local_io_ctx,
      const std::string &global_image_id,
      const std::string &remote_mirror_uuid,
      const std::string &local_image_name,
      const std::string &local_image_id,
      ImageCtxT *remote_image_ctx,
      PoolMetaCache* pool_meta_cache,
      cls::rbd::MirrorImageMode mirror_image_mode,
      Context *on_finish);

  // 先校验父关系，再选择普通创建或依赖本地父镜像的克隆。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>  * * * * * * * * * * * * * * * * * * * * * * * * * * * *
   *    |                                                           *
   *    | (non-clone)                                               *
   *    |\------------> CREATE_IMAGE ---------------------\         * (error)
   *    |                                                 |         *
   *    | (clone)                                         |         *
   *    \-------------> GET_PARENT_GLOBAL_IMAGE_ID  * * * | * * *   *
   *                        |                             |       * *
   *                        v                             |         *
   *                    GET_LOCAL_PARENT_IMAGE_ID * * * * | * * *   *
   *                        |                             |       * *
   *                        v                             |         *
   *                    OPEN_REMOTE_PARENT  * * * * * * * | * * *   *
   *                        |                             |       * *
   *                        v                             |         *
   *                    CLONE_IMAGE                       |         *
   *                        |                             |         *
   *                        v                             |         *
   *                    CLOSE_REMOTE_PARENT               |         *
   *                        |                             v         *
   *                        \------------------------> <finish> < * *
   * @endverbatim
   */

  // 将同步校验失败转为工作队列上的完成通知。
  Threads<ImageCtxT> *m_threads;
  // 新副本的目标池，可能不同于本地父池。
  librados::IoCtx &m_local_io_ctx;
  // 新副本与源镜像共享的全局身份。
  std::string m_global_image_id;
  // 传给创建或克隆请求的远端镜像站点标识。
  std::string m_remote_mirror_uuid;
  // 新镜像在本地目录中使用的名称。
  std::string m_local_image_name;
  // 上层分配的本地标识，冲突时由模式实现处理。
  std::string m_local_image_id;
  // 已打开的源镜像，提供布局、大小和父关系。
  ImageCtxT *m_remote_image_ctx;
  // 按本地父池编号查找生成同步快照前缀所需的站点身份。
  PoolMetaCache* m_pool_meta_cache;
  // 创建时沿用源镜像的日志或快照模式。
  cls::rbd::MirrorImageMode m_mirror_image_mode;
  // 接收创建结果的模式专属请求回调。
  Context *m_on_finish;

  // 远端父镜像所在的池及命名空间。
  librados::IoCtx m_remote_parent_io_ctx;
  // 仅克隆时临时只读打开，查询快照后经关闭请求撤回。
  ImageCtxT *m_remote_parent_image_ctx = nullptr;
  // 从镜像头和快照中选出的共同父规格，池编号为负一表示无父。
  cls::rbd::ParentImageSpec m_remote_parent_spec;

  // 根据远端父池名称和命名空间建立的本地上下文。
  librados::IoCtx m_local_parent_io_ctx;
  // 反查填入本地父镜像标识，快照另按名称匹配。
  cls::rbd::ParentImageSpec m_local_parent_spec;

  // 两次串行的父镜像映射查询复用的响应区。
  bufferlist m_out_bl;
  // 从远端父镜像记录取得的跨集群关联键。
  std::string m_parent_global_image_id;
  // 远端父池名称，用来在本地定位同名池。
  std::string m_parent_pool_name;
  // 克隆路径跨父镜像关闭保存的结果，默认成功。
  int m_ret_val = 0;

  // 无父关系时按源镜像大小创建普通镜像。
  void create_image();
  // 透传创建结果，包括标识冲突。
  void handle_create_image(int r);

  // 从远端父池读取父镜像关系记录。
  void get_parent_global_image_id();
  // 取出可供本地反查的父镜像全局标识。
  void handle_get_parent_global_image_id(int r);

  // 在本地父池中反查对应副本。
  void get_local_parent_image_id();
  // 有本地父镜像后再查远端父快照。
  void handle_get_local_parent_image_id(int r);

  // 只读打开远端父镜像以访问快照表。
  void open_remote_parent_image();
  // 打开成功后进入克隆前检查。
  void handle_open_remote_parent_image(int r);

  // 核对快照及同步状态后从本地父快照克隆。
  void clone_image();
  // 保留克隆错误并启动父句柄清理。
  void handle_clone_image(int r);

  // 关闭本请求临时打开的远端父镜像。
  void close_remote_parent_image();
  // 按关闭前保存的结果通知调用者。
  void handle_close_remote_parent_image(int r);

  // 将入口校验错误异步送回。
  void error(int r);
  // 交还创建结果并自行销毁。
  void finish(int r);

  // 拒绝不一致的父关系，并为两端父池建立上下文。
  int validate_parent();

  // 组合远端布局、本地数据池选择和克隆格式。
  void populate_image_options(librbd::ImageOptions* image_options);

};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::CreateImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_CREATE_IMAGE_REQUEST_H
