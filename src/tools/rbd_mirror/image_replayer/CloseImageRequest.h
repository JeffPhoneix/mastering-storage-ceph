// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_CLOSE_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_CLOSE_IMAGE_REQUEST_H

#include "include/int_types.h"
#include "librbd/ImageCtx.h"
#include <string>

class Context;
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_replayer {

// 异步关闭已打开的镜像，回调前清空调用方的句柄。
template <typename ImageCtxT = librbd::ImageCtx>
class CloseImageRequest {
public:
  // 调用方传入有效句柄的地址并保持该槽存活到完成。
  static CloseImageRequest* create(ImageCtxT **image_ctx, Context *on_finish) {
    return new CloseImageRequest(image_ctx, on_finish);
  }

  // 保存需要撤回的句柄位置和清理后的通知对象。
  CloseImageRequest(ImageCtxT **image_ctx, Context *on_finish);

  // 发起一次关闭，底层错误仅记录在日志中。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * CLOSE_IMAGE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 指向持有者的镜像指针，关闭完成后原位置可复用。
  ImageCtxT **m_image_ctx;
  // 收到零表示关闭流程结束，不保证底层关闭无错。
  Context *m_on_finish;

  // 将关闭委托给镜像状态机。
  void close_image();
  // 无论底层返回码如何都撤回句柄并完成请求。
  void handle_close_image(int r);
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::CloseImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_CLOSE_IMAGE_REQUEST_H
