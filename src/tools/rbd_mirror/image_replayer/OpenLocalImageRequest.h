// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_OPEN_LOCAL_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_OPEN_LOCAL_IMAGE_REQUEST_H

#include "include/int_types.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/mirror/Types.h"
#include <string>

class Context;
namespace librbd {
class ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_replayer {

// 打开回放目标，复核角色并在支持独占锁时显式接管。
template <typename ImageCtxT = librbd::ImageCtx>
class OpenLocalImageRequest {
public:
  // 调用方提供构建器中的本地句柄槽和镜像工作队列。
  static OpenLocalImageRequest* create(librados::IoCtx &local_io_ctx,
                                       ImageCtxT **local_image_ctx,
                                       const std::string &local_image_id,
                                       librbd::asio::ContextWQ *work_queue,
                                       Context *on_finish) {
    return new OpenLocalImageRequest(local_io_ctx, local_image_ctx,
                                     local_image_id, work_queue, on_finish);
  }

  // 保存本地打开参数，策略对象随后安装到镜像上下文。
  OpenLocalImageRequest(librados::IoCtx &local_io_ctx,
                        ImageCtxT **local_image_ctx,
                        const std::string &local_image_id,
                        librbd::asio::ContextWQ *work_queue,
                        Context *on_finish);

  // 启动打开和资格检查，失败回调前撤回句柄。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN_IMAGE * * * * * * * *
   *    |                     *
   *    v                     *
   * GET_MIRROR_INFO  * * * * *
   *    |                     *
   *    v (skip if primary)   v
   * LOCK_IMAGE * * * > CLOSE_IMAGE
   *    |                     |
   *    v                     |
   * <finish> <---------------/
   *
   * @endverbatim
   */
  // 本地副本所在池的访问上下文。
  librados::IoCtx &m_local_io_ctx;
  // 指向调用方的句柄，后续检查失败也通过此槽关闭。
  ImageCtxT **m_local_image_ctx;
  // 探测或创建阶段确定的池内标识。
  std::string m_local_image_id;
  // 用于异步完成日志策略中的标签分配请求。
  librbd::asio::ContextWQ *m_work_queue;
  // 接收最终打开结果或触发清理的首个错误。
  Context *m_on_finish;

  // 打开后重读的镜像状态和模式。
  cls::rbd::MirrorImage m_mirror_image;
  // 角色查询前的初值，只有查询成功后才据此判断能否接管。
  librbd::mirror::PromotionState m_promotion_state =
    librbd::mirror::PROMOTION_STATE_NON_PRIMARY;
  // 接收查询得到的主站点标识。
  std::string m_primary_mirror_uuid;
  // 跨异步关闭保留的错误，零表示尚无错误。
  int m_ret_val = 0;

  // 安装回放专用策略后再打开镜像。
  void send_open_image();
  // 打开成功才通过上下文复查角色。
  void handle_open_image(int r);

  // 获取当前镜像关系及主从状态。
  void send_get_mirror_info();
  // 拒绝正在禁用或已升主的目标。
  void handle_get_mirror_info(int r);

  // 阻止普通代理请求并按模式检查锁支持。
  void send_lock_image();
  // 在获取回调中复核当前所有权。
  void handle_lock_image(int r);

  // 保存原始错误并关闭已打开的目标。
  void send_close_image(int r);
  // 确认句柄清理完成后报告原始错误。
  void handle_close_image(int r);

  // 交还结果并结束本次打开请求。
  void finish(int r);

};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::OpenLocalImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_OPEN_LOCAL_IMAGE_REQUEST_H
