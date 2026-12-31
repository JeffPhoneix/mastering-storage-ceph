// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_BREAK_REQUEST_H
#define CEPH_LIBRBD_MANAGED_LOCK_BREAK_REQUEST_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "msg/msg_types.h"
#include <list>
#include <string>
#include <boost/optional.hpp>
#include "librbd/managed_lock/Types.h"

class Context;
class ContextWQ;
class obj_watch_t;

namespace librbd {

class AsioEngine;
class ImageCtx;
template <typename> class Journal;
namespace asio { struct ContextWQ; }

namespace managed_lock {

// 针对指定持有者执行破锁，先查观察者，再复核锁记录，按策略决定是否封禁。
template <typename ImageCtxT = ImageCtx>
class BreakRequest {
public:
  // 创建一次破锁请求，强制选项仅跳过匹配观察者带来的阻止条件。
  static BreakRequest* create(librados::IoCtx& ioctx,
                              AsioEngine& asio_engine,
                              const std::string& oid, const Locker &locker,
                              bool exclusive, bool blocklist_locker,
                              uint32_t blocklist_expire_seconds,
                              bool force_break_lock, Context *on_finish) {
    // 将目标身份、模式和封禁策略一起固定到独立请求中。
    return new BreakRequest(ioctx, asio_engine, oid, locker, exclusive,
                            blocklist_locker, blocklist_expire_seconds,
                            force_break_lock, on_finish);
  }

  // 先异步列出观察者，完成后请求自行销毁。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_WATCHERS
   *    |
   *    v
   * GET_LOCKER
   *    |
   *    v
   * BLOCKLIST (skip if disabled)
   *    |
   *    v
   * WAIT_FOR_OSD_MAP
   *    |
   *    v
   * BREAK_LOCK
   *    |
   *    v
   * <finish>
   *
   * @endvertbatim
   */

  // 借用调用者的对象访问上下文读取观察者并提交破锁操作。
  librados::IoCtx &m_ioctx;
  // 使用连接所属的上下文记录核验与封禁结果。
  CephContext *m_cct;
  // 提供添加封禁项和等待最新 OSD 映射的异步接口。
  AsioEngine& m_asio_engine;
  // 观察者列表和锁记录必须从同一个目标对象读取。
  std::string m_oid;
  // 保存调用者指定的原始目标，复查时不能被新结果覆盖。
  Locker m_locker;
  // 真时按独占模式复核，假时按共享模式复核。
  bool m_exclusive;
  // 启用时先封禁目标地址再提交破锁。
  bool m_blocklist_locker;
  // 显式封禁时长以秒计，零表示省略时长参数。
  uint32_t m_blocklist_expire_seconds;
  // 真时即使观察者仍匹配也继续复查，仍须通过目标身份校验。
  bool m_force_break_lock;
  // 由取锁父请求或直接破锁调用者提供的最终完成上下文。
  Context *m_on_finish;

  // 接收列举观察者的读操作应答，保留至异步读取完成。
  bufferlist m_out_bl;

  // 保存此次观察者列表，用地址和观察句柄识别原持有者。
  std::list<obj_watch_t> m_watchers;
  // 列表子操作的状态，仅在外层读操作成功后采用。
  int m_watchers_ret_val;

  // 独立保存复查结果，避免把后来接手的客户端误当作原目标。
  Locker m_refreshed_locker;

  // 复制原始持有者记录，使调用方后续修改不影响核验。
  BreakRequest(librados::IoCtx& ioctx, AsioEngine& asio_engine,
               const std::string& oid, const Locker &locker,
               bool exclusive, bool blocklist_locker,
               uint32_t blocklist_expire_seconds, bool force_break_lock,
               Context *on_finish);

  // 读取对象上的观察注册，强制模式也执行此查询。
  void send_get_watchers();
  // 非强制模式下遇到匹配的观察者就返回重试信号。
  void handle_get_watchers(int r);

  // 在观察者检查之后重新读取同一锁名下的持有者。
  void send_get_locker();
  // 目标消失视为完成，身份变动则放弃本次破锁。
  void handle_get_locker(int r);

  // 按策略直接破锁或向集群申请封禁目标地址。
  void send_blocklist();
  // 只有封禁成功才开始等待本地映射更新。
  void handle_blocklist(int r);

  // 请求本客户端追上最新的 OSD 映射。
  void wait_for_osd_map();
  // 等待失败时终止，不再发送破锁写操作。
  void handle_wait_for_osd_map(int r);

  // 按原实体和原 cookie 删除目标锁记录。
  void send_break_lock();
  // 将目标记录已经不存在视为幂等成功。
  void handle_break_lock(int r);

  // 通知调用方并释放请求持有的两份记录和观察者列表。
  void finish(int r);

};

} // namespace managed_lock
} // namespace librbd

extern template class librbd::managed_lock::BreakRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MANAGED_LOCK_BREAK_REQUEST_H
