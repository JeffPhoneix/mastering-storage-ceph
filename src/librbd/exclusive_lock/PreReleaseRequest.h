// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_PRE_RELEASE_REQUEST_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_PRE_RELEASE_REQUEST_H

#include "librbd/ImageCtx.h"
#include <string>

class AsyncOpTracker;
class Context;

namespace librbd {

struct ImageCtx;

namespace exclusive_lock {

template <typename> struct ImageDispatch;

// 在底层解锁前停止依赖本轮持锁状态的工作，按顺序撤下镜像资源。
template <typename ImageCtxT = ImageCtx>
class PreReleaseRequest {
public:
  // 使用独占锁提供的分派层与在途计数器创建一次释放准备请求。
  static PreReleaseRequest* create(ImageCtxT &image_ctx,
                                   ImageDispatch<ImageCtxT>* image_dispatch,
                                   bool shutting_down,
                                   AsyncOpTracker &async_op_tracker,
                                   Context *on_finish);

  // 普通让锁结束时配对完成镜像准备动作，关闭路径跳过。
  ~PreReleaseRequest();
  // 从取消镜像异步管理请求开始释放准备。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * CANCEL_OP_REQUESTS
   *    |
   *    v
   * SET_REQUIRE_LOCK
   *    |
   *    v
   * WAIT_FOR_OPS
   *    |
   *    v
   * PREPARE_LOCK
   *    |
   *    v
   * PROCESS_PLUGIN_RELEASE
   *    |
   *    v
   * SHUT_DOWN_IMAGE_CACHE
   *    |
   *    v
   * INVALIDATE_CACHE
   *    |
   *    v
   * FLUSH_IO
   *    |
   *    v
   * FLUSH_NOTIFIES . . . . . . . . . . . . . .
   *    |                                     .
   *    v                                     .
   * CLOSE_JOURNAL                            .
   *    |                (journal disabled,   .
   *    v                 object map enabled) .
   * CLOSE_OBJECT_MAP < . . . . . . . . . . . .
   *    |                                     .
   *    v               (object map disabled) .
   * <finish> < . . . . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 记录是否正在关闭，把最终回调转交镜像工作队列。
  PreReleaseRequest(ImageCtxT &image_ctx,
                    ImageDispatch<ImageCtxT>* image_dispatch,
                    bool shutting_down, AsyncOpTracker &async_op_tracker,
                    Context *on_finish);

  // 借用持锁镜像，资源撤下前仍可通过它访问日志与对象映射。
  ImageCtxT &m_image_ctx;
  // 借用已注册的独占锁分派层，用于限制新请求或在失败时恢复通行。
  ImageDispatch<ImageCtxT>* m_image_dispatch;
  // 为真表示锁正在退出，首次刷写跳过刷新且不再排入镜像锁动作。
  bool m_shutting_down;
  // 与独占锁启动操作时共用计数器，等待这些操作全部归还计数。
  AsyncOpTracker &m_async_op_tracker;
  // 向锁管理器报告准备结果，后续是否发送解锁由它决定。
  Context *m_on_finish;

  // 零表示未保存阻断准备的错误，刷写与资源关闭错误仅记录。
  int m_error_result = 0;

  // 从镜像换出的映射引用，初值为空以便交换时清空原入口。
  decltype(m_image_ctx.object_map) m_object_map = nullptr;
  // 从镜像接管的日志引用，关闭回调归还后重新置空。
  decltype(m_image_ctx.journal) m_journal = nullptr;

  // 取消镜像已登记的异步请求，等它们退出后再限制新 I/O。
  void send_cancel_op_requests();
  // 确认取消等待结束，开始设置读写限制。
  void handle_cancel_op_requests(int r);

  // 根据独占锁特性和读操作的副作用选择限制方向。
  void send_set_require_lock();
  // 首轮刷写即使出错也继续等待持锁操作。
  void handle_set_require_lock(int r);

  // 等待独占锁跟踪的在途操作归零。
  void send_wait_for_ops();
  // 收到计数归零通知后进入镜像状态协调阶段。
  void handle_wait_for_ops(int r);

  // 普通让锁与镜像动作串行，关闭时直接进入插件清理。
  void send_prepare_lock();
  // 镜像状态机回调后通知插件即将让锁。
  void handle_prepare_lock(int r);

  // 汇集所有插件的释放准备结果。
  void send_process_plugin_release_lock();
  // 插件拒绝时恢复读写通行，成功才使缓存失效。
  void handle_process_plugin_release_lock(int r);

  // 由镜像分派链执行缓存失效。
  void send_invalidate_cache();
  // 区分可继续清理的错误与必须提前返回的缓存错误。
  void handle_invalidate_cache(int r);

  // 绕开镜像刷新，再次等待下层在途 I/O。
  void send_flush_io();
  // 刷写结束后转入等待本端已发通知。
  void handle_flush_io(int r);

  // 在撤下日志前等待观察者的通知队列排空。
  void send_flush_notifies();
  // 排空完成才开始移除持锁资源。
  void handle_flush_notifies(int r);

  // 从镜像取走日志，若存在则异步关闭。
  void send_close_journal();
  // 归还日志引用后才处理对象映射。
  void handle_close_journal(int r);

  // 从镜像取走当前映射，等待其关闭。
  void send_close_object_map();
  // 归还映射引用，结束底层解锁前的资源清理。
  void handle_close_object_map(int r);

  // 把解锁时机交回锁管理器，此方法本身不发送解锁请求。
  void send_unlock();

  // 传递释放准备结果并销毁请求自身。
  void finish();

  // 只保存阻断准备的首个错误。
  void save_result(int result) {
    // 成功结果和后续失败都不能改写已记录的负值。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }

};

} // namespace exclusive_lock
} // namespace librbd

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_PRE_RELEASE_REQUEST_H
