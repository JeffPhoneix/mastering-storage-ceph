// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_PRE_ACQUIRE_REQUEST_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_PRE_ACQUIRE_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "librbd/ImageCtx.h"
#include "msg/msg_types.h"
#include <string>

class Context;

namespace librbd {

namespace exclusive_lock {

// 为底层取锁协调镜像状态队列，等此前发出的通知排空。
template <typename ImageCtxT = ImageCtx>
class PreAcquireRequest {
public:
  // 创建一次性准备请求，完成时通知锁管理器继续取锁。
  static PreAcquireRequest* create(ImageCtxT &image_ctx, Context *on_finish);

  // 请求自行销毁，镜像准备状态留给后续取锁路径结束。
  ~PreAcquireRequest();
  // 启动准备流程，后续阶段由回调串联。
  void send();

private:

  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * PREPARE_LOCK
   *    |
   *    v
   * FLUSH_NOTIFIES
   *    |
   *    |
   *    |
        v
   * <finish>
   *
   * @endverbatim
   */

  // 将最终通知包装成镜像工作队列上的异步回调。
  PreAcquireRequest(ImageCtxT &image_ctx, Context *on_finish);

  // 借用镜像状态机和观察者，二者应覆盖本次准备过程。
  ImageCtxT &m_image_ctx;
  // 准备结束时交还控制权的回调，不代表独占锁已取得。
  Context *m_on_finish;

  // 初值为零，当前执行路径没有调用错误保存函数。
  int m_error_result;

  // 把锁动作排入镜像状态机，与刷新等动作串行。
  void send_prepare_lock();
  // 收到就绪通知后转入等待在途通知的阶段。
  void handle_prepare_lock(int r);

  // 请求观察者在发出的异步通知计数归零时回调。
  void send_flush_notifies();
  // 确认通知排空回调符合成功约定后结束准备。
  void handle_flush_notifies(int r);

  // 异步交回准备结果并销毁本次请求。
  void finish();

  // 预留首错记录接口，当前两个准备阶段均未调用。
  void save_result(int result) {
    // 只在尚未记错时接受负值，后续结果不能覆盖它。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }
};

} // namespace exclusive_lock
} // namespace librbd

extern template class librbd::exclusive_lock::PreAcquireRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_ACQUIRE_REQUEST_H
