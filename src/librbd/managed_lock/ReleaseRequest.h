// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_RELEASE_REQUEST_H
#define CEPH_LIBRBD_MANAGED_LOCK_RELEASE_REQUEST_H

#include "include/rados/librados.hpp"
#include "librbd/watcher/Types.h"
#include <string>

class Context;
class ContextWQ;

namespace librbd {

class Watcher;
namespace asio { struct ContextWQ; }

namespace managed_lock {

// 尝试删除本客户端的锁记录，向上层报告释放流程结束。
template <typename ImageCtxT>
class ReleaseRequest {
private:
  // 按镜像上下文特征选用与取锁路径一致的观察者类型。
  typedef watcher::Traits<ImageCtxT> TypeTraits;
  typedef typename TypeTraits::Watcher Watcher;

public:
  // 创建一次释放请求，传入持锁时的 cookie 和接收结果的工作队列。
  static ReleaseRequest* create(librados::IoCtx& ioctx, Watcher *watcher,
                                asio::ContextWQ *work_queue,
                                const std::string& oid,
                                const std::string& cookie,
                                Context *on_finish);

  // 请求结束时回收本地副本，观察者仍由上层持有。
  ~ReleaseRequest();
  // 异步提交解锁，最终回调固定收到零，无法据此确认远端删除成功。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UNLOCK
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 绑定目标锁记录，并将上层通知包装为工作队列任务。
  ReleaseRequest(librados::IoCtx& ioctx, Watcher *watcher,
                 asio::ContextWQ *work_queue, const std::string& oid,
                 const std::string& cookie, Context *on_finish);

  // 借用原连接，由对象类根据请求来源确定解锁实体。
  librados::IoCtx& m_ioctx;
  // 仅保留观察者指针，本请求不负责注销观察者。
  Watcher *m_watcher;
  // 需要解除 RBD 锁的目标对象名副本。
  std::string m_oid;
  // 保存要删除的锁标识，不按最新观察句柄重新计算。
  std::string m_cookie;
  // 将释放完成通知转交给指定工作队列的包装上下文。
  Context *m_on_finish;

  // 向目标对象发出一次针对本客户端的解锁写操作。
  void send_unlock();
  // 对记录缺失以外的错误记日志，所有应答都进入统一收尾。
  void handle_unlock(int r);

  // 以零排队通知上层并销毁释放请求。
  void finish();

};

} // namespace managed_lock
} // namespace librbd

#endif // CEPH_LIBRBD_MANAGED_LOCK_RELEASE_REQUEST_H
