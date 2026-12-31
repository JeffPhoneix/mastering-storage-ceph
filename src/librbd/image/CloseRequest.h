// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_CLOSE_REQUEST_H
#define CEPH_LIBRBD_IMAGE_CLOSE_REQUEST_H

#include "librbd/ImageCtx.h"

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 按依赖顺序关闭镜像，也用于打开中途失败时回收已初始化的资源。
template <typename ImageCtxT = ImageCtx>
class CloseRequest {
public:
  // 由镜像状态机或打开请求创建，完成后回报清理结果。
  static CloseRequest *create(ImageCtxT *image_ctx, Context *on_finish) {
    return new CloseRequest(image_ctx, on_finish);
  }

  // 停止新的通知来源，再逐层排空和关闭。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * BLOCK_IMAGE_WATCHER (skip if R/O)
   *    |
   *    v
   * SHUT_DOWN_UPDATE_WATCHERS
   *    |
   *    v
   * FLUSH
   *    |
   *    v (skip if disabled)
   * SHUT_DOWN_EXCLUSIVE_LOCK
   *    |
   *    v
   * UNREGISTER_IMAGE_WATCHER (skip if R/O)
   *    |
   *    v
   * FLUSH_READAHEAD
   *    |
   *    v
   * SHUT_DOWN_IMAGE_DISPATCHER
   *    |
   *    v
   * SHUT_DOWN_OBJECT_DISPATCHER
   *    |
   *    v
   * FLUSH_OP_WORK_QUEUE
   *    |
   *    v (skip if no parent)
   * CLOSE_PARENT
   *    |
   *    v
   * FLUSH_IMAGE_WATCHER
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 以无错误、尚未接管独占锁的状态开始。
  CloseRequest(ImageCtxT *image_ctx, Context *on_finish);

  // 待关闭的镜像，可能只完成了部分初始化。
  ImageCtxT *m_image_ctx;
  // 最终回调由正常关闭流程或打开失败路径提供。
  Context *m_on_finish;

  // 首个经保存的负值，零表示尚无被保存的失败。
  int m_error_result;

  // 跨异步关闭保留锁对象，以便在镜像解除引用后释放它。
  decltype(m_image_ctx->exclusive_lock) m_exclusive_lock;

  // 先阻止其他客户端通过镜像监听器发来新请求。
  void send_block_image_watcher();
  // 阻止通知阶段结束后继续停用更新监听器。
  void handle_block_image_watcher(int r);

  // 要求状态机关闭本地更新监听器。
  void send_shut_down_update_watchers();
  // 保存监听器关闭错误并继续发起刷新。
  void handle_shut_down_update_watchers(int r);

  // 从镜像分发入口提交关闭来源的刷新。
  void send_flush();
  // 刷新失败也继续关闭锁，此处不保存该错误。
  void handle_flush(int r);

  // 关闭独占锁，或在无锁时直接释放快照对象映射。
  void send_shut_down_exclusive_lock();
  // 核实锁关联资源已解绑并归还锁对象引用。
  void handle_shut_down_exclusive_lock(int r);

  // 注销镜像头上的监听。
  void send_unregister_image_watcher();
  // 保存注销结果并等待在途预读。
  void handle_unregister_image_watcher(int r);

  // 等待预读完成，保留其依赖的分发层。
  void send_flush_readahead();
  // 预读等待结束后启动镜像层关闭。
  void handle_flush_readahead(int r);

  // 先关闭产生对象请求的镜像分发层。
  void send_shut_down_image_dispatcher();
  // 记录镜像层结果后再关闭对象层。
  void handle_shut_down_image_dispatcher(int r);

  // 关闭对象分发器及已注册的各层。
  void send_shut_down_object_dispatcher();
  // 保存对象层结果并安排工作队列回调。
  void handle_shut_down_object_dispatcher(int r);

  // 在操作队列中排入关闭父镜像前的衔接回调。
  void send_flush_op_work_queue();
  // 队列执行到此处时继续释放父镜像。
  void handle_flush_op_work_queue(int r);

  // 异步关闭仍被当前镜像引用的父上下文。
  void send_close_parent();
  // 清理父指针及可选的独立连接。
  void handle_close_parent(int r);

  // 等待镜像监听器剩余工作结束。
  void send_flush_image_watcher();
  // 汇入最后一项清理结果并结束关闭。
  void handle_flush_image_watcher(int r);

  // 清理镜像本地资源并向外层报告保存的结果。
  void finish();

  // 仅供需要向上报告失败的阶段调用。
  void save_result(int result) {
    // 先前失败优先，后续成功或失败均不能覆盖它。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }
};

} // namespace image
} // namespace librbd

extern template class librbd::image::CloseRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_CLOSE_REQUEST_H
