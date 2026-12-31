// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_WATCHER_REWATCH_REQUEST_H
#define CEPH_LIBRBD_WATCHER_REWATCH_REQUEST_H

#include "common/ceph_mutex.h"
#include "include/int_types.h"
#include "include/rados/librados.hpp"

struct Context;

namespace librbd {

namespace watcher {

// 一次请求只尝试恢复一次对象监听，是否再试由外层 Watcher 决定。
class RewatchRequest {
public:

  // 创建由完成路径自行销毁的请求，调用者随后在监听写锁下启动它。
  static RewatchRequest *create(librados::IoCtx& ioctx, const std::string& oid,
                                ceph::shared_mutex &watch_lock,
                                librados::WatchCtx2 *watch_ctx,
                                uint64_t *watch_handle, Context *on_finish) {
    return new RewatchRequest(ioctx, oid, watch_lock, watch_ctx, watch_handle,
                              on_finish);
  }

  // 借用监听者的锁、回调对象和句柄槽，跨异步阶段保留目标对象名。
  RewatchRequest(librados::IoCtx& ioctx, const std::string& oid,
                 ceph::shared_mutex &watch_lock, librados::WatchCtx2 *watch_ctx,
                 uint64_t *watch_handle, Context *on_finish);

  // 调用者须持有监听写锁，以便同步取走旧句柄。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UNWATCH
   *    |
   *    |  . . . .
   *    |  .     . (recoverable error)
   *    v  v     .
   * REWATCH . . .
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 通过原监听的 I/O 上下文注销旧句柄并注册新监听。
  librados::IoCtx& m_ioctx;
  // 保存目标对象名，注销完成后仍需用它发起注册。
  std::string m_oid;
  // 与 Watcher 共享的读写锁，保护对外可见的句柄及上层监听状态。
  ceph::shared_mutex &m_watch_lock;
  // 沿用原监听者接收通知和监听错误的回调对象。
  librados::WatchCtx2 *m_watch_ctx;
  // 指向 Watcher 的共享句柄槽，取走旧值后到发布新值前为零。
  uint64_t *m_watch_handle;
  // 把本轮结果交回 Watcher，由它处理关闭、重试或恢复后的工作。
  Context *m_on_finish;

  // 仅供本轮注册写入的候选句柄，成功前不向共享槽发布。
  uint64_t m_rewatch_handle = 0;

  // 在写锁下取走旧句柄，没有旧监听时直接注册。
  void unwatch();
  // 判断注销错误是否阻止本轮重新注册。
  void handle_unwatch(int r);

  // 对同一对象提交一次新监听。
  void rewatch();
  // 把新句柄或失败时的零值写回共享槽，再通知上层。
  void handle_rewatch(int r);

  // 完成外层回调后销毁本次请求。
  void finish(int r);
};

} // namespace watcher
} // namespace librbd

#endif // CEPH_LIBRBD_WATCHER_REWATCH_REQUEST_H
