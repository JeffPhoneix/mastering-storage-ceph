// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_OPEN_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_OPEN_IMAGE_REQUEST_H

#include "include/int_types.h"
#include "librbd/ImageCtx.h"
#include <string>

class Context;
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_replayer {

// 按池内标识打开普通镜像，供启动流程访问源镜像。
template <typename ImageCtxT = librbd::ImageCtx>
class OpenImageRequest {
public:
  // 返回未发送的请求，调用方提供句柄输出地址。
  static OpenImageRequest* create(librados::IoCtx &io_ctx,
                                  ImageCtxT **image_ctx,
                                  const std::string &image_id,
                                  bool read_only, Context *on_finish) {
    return new OpenImageRequest(io_ctx, image_ctx, image_id, read_only,
                                on_finish);
  }

  // 保存打开方式和跨回调有效的输出槽。
  OpenImageRequest(librados::IoCtx &io_ctx, ImageCtxT **image_ctx,
                   const std::string &image_id, bool read_only,
                   Context *on_finish);

  // 发起异步打开，完成失败时输出为空。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN_IMAGE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 选定镜像所在的池与命名空间。
  librados::IoCtx &m_io_ctx;
  // 创建后暂存上下文，收到成功回调后方可使用。
  ImageCtxT **m_image_ctx;
  // 由镜像关系表解析出的池内标识。
  std::string m_image_id;
  // 为真时保留只读打开语义。
  bool m_read_only;
  // 接收镜像状态机的打开结果。
  Context *m_on_finish;

  // 创建上下文并应用只读策略。
  void send_open_image();
  // 清除失败的上下文或交还已打开句柄。
  void handle_open_image(int r);

  // 预留的关闭入口，当前打开流程没有调用它。
  void send_close_image(int r);
  // 预留的关闭回调，打开失败直接进入完成路径。
  void handle_close_image(int r);

  // 通知句柄持有者并销毁请求。
  void finish(int r);

};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::OpenImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_OPEN_IMAGE_REQUEST_H
