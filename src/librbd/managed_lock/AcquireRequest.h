// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_ACQUIRE_REQUEST_H
#define CEPH_LIBRBD_MANAGED_LOCK_ACQUIRE_REQUEST_H

#include "include/rados/librados.hpp"
#include "include/int_types.h"
#include "include/buffer.h"
#include "msg/msg_types.h"
#include "librbd/managed_lock/Types.h"
#include "librbd/watcher/Types.h"
#include <string>

class Context;

namespace librbd {

class AsioEngine;
class Watcher;

namespace managed_lock {

// 协调一次对象锁获取，竞争时只尝试清除通过核验的旧持有者。
template <typename ImageCtxT>
class AcquireRequest {
private:
  // 通过镜像上下文的类型特征选取配套的观察者接口。
  typedef watcher::Traits<ImageCtxT> TypeTraits;
  typedef typename TypeTraits::Watcher Watcher;

public:
  // 创建待发送请求，上层须保持连接和异步引擎有效至完成通知。
  static AcquireRequest* create(librados::IoCtx& ioctx, Watcher *watcher,
                                AsioEngine& asio_engine,
                                const std::string& oid,
                                const std::string& cookie,
                                bool exclusive,
                                bool blocklist_on_break_lock,
                                uint32_t blocklist_expire_seconds,
                                Context *on_finish);

  // 请求结束时释放自身成员，观察者和连接仍归上层管理。
  ~AcquireRequest();
  // 从查锁开始执行，最终结果通过工作队列交回。
  void send();

private:

  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_LOCKER
   *    |     ^
   *    |     . (EBUSY && no cached locker)
   *    |     .
   *    |     .          (EBUSY && cached locker)
   *    \--> LOCK_IMAGE * * * * * * * * > BREAK_LOCK . . . . .
   *            |   ^                         |              .
   *            |   |                         | (success)    .
   *            |   \-------------------------/              .
   *            v                                            .
   *         <finish>  < . . . . . . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 固定本次取锁身份和破锁策略，并包装最终回调。
  AcquireRequest(librados::IoCtx& ioctx, Watcher *watcher,
                 AsioEngine& asio_engine, const std::string& oid,
                 const std::string& cookie, bool exclusive,
                 bool blocklist_on_break_lock,
                 uint32_t blocklist_expire_seconds, Context *on_finish);

  // 借用同一对象访问上下文，使查锁、取锁与破锁指向同一池和命名空间。
  librados::IoCtx& m_ioctx;
  // 保存上层观察者指针，本请求使用传入的 cookie，不再读取观察句柄。
  Watcher *m_watcher;
  // 借用连接所属的 Ceph 上下文记录各阶段结果。
  CephContext *m_cct;
  // 提供最终回调队列及破锁时封禁客户端所需的接口。
  AsioEngine& m_asio_engine;
  // 被加锁的对象名，镜像独占锁路径传入镜像头对象名。
  std::string m_oid;
  // 本客户端的锁标识，重试时沿用同一次观察注册的编码。
  std::string m_cookie;
  // 真时请求独占锁，假时请求共享锁，查询时也使用相同模式。
  bool m_exclusive;
  // 仅在需要破锁时决定是否先封禁原持有者。
  bool m_blocklist_on_break_lock;
  // 封禁时长以秒计，零表示不显式指定期限。
  uint32_t m_blocklist_expire_seconds;
  // 包装后的完成上下文，将最终状态转发到异步引擎的工作队列。
  Context *m_on_finish;

  // 当前查锁应答由子请求自行解码，取锁流程未使用这个缓冲区。
  bufferlist m_out_bl;

  // 缓存上次查询的对端记录，空 cookie 表示竞争时必须重新查锁。
  Locker m_locker;

  // 首次尝试或缺少竞争者身份时读取持有者。
  void send_get_locker();
  // 区分无锁、可识别的持有者和不允许接管的锁。
  void handle_get_locker(int r);

  // 用本客户端的 cookie 向对象类申请所选模式的锁。
  void send_lock();
  // 仅在锁忙时按持有者缓存决定重查或尝试破锁。
  void handle_lock(int r);

  // 发起非强制破锁，保留对在线持有者的保护。
  void send_break_lock();
  // 破锁成功后重新竞争，失败时将原因交给上层。
  void handle_break_lock(int r);

  // 排队通知调用者并结束本次请求的生命周期。
  void finish(int r);
};

} // namespace managed_lock
} // namespace librbd

#endif // CEPH_LIBRBD_MANAGED_LOCK_ACQUIRE_REQUEST_H
