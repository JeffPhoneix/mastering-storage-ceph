// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_WATCHER_H
#define CEPH_LIBRBD_WATCHER_H

#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "common/RWLock.h"
#include "include/rados/librados.hpp"
#include "librbd/watcher/Notifier.h"
#include "librbd/watcher/Types.h"
#include <string>
#include <shared_mutex> // for std::shared_lock
#include <utility>

namespace librbd {

namespace asio { struct ContextWQ; }
namespace watcher { struct NotifyResponse; }

// 协调单个对象的监听、错误恢复和注销，并为派生类提供通知收发接口。
class Watcher {
public:
  // 保存一次入站通知的应答身份和可选响应内容。
  struct C_NotifyAck : public Context {
    // 借用收到通知的监听器，完成时经它发送应答。
    Watcher *watcher;
    // 沿用监听器所属的客户端环境。
    CephContext *cct;
    // 标识本次通知，不能与注册句柄互换。
    uint64_t notify_id;
    // 保存接收通知时的句柄，重新注册后仍按原身份应答。
    uint64_t handle;
    // 派生类可在完成前写入响应，空缓冲表示仅确认收到。
    bufferlist out;

    // 将应答绑定到原通知和对应的监听注册。
    C_NotifyAck(Watcher *watcher, uint64_t notify_id, uint64_t handle);
    // 以零完成时发送响应，业务错误可编码在响应内容里。
    void finish(int r) override;
  };

  // 借用池上下文和工作队列，构造完成后仍需显式注册。
  Watcher(librados::IoCtx& ioctx, asio::ContextWQ *work_queue,
          const std::string& oid);
  // 销毁前须完成注销，不能留有注册或恢复动作。
  virtual ~Watcher();

  // 仅允许从空闲且无句柄的状态发起异步注册。
  void register_watch(Context *on_finish);
  // 注册或恢复期间可延迟一次注销，实际撤销后还要排空监听回调。
  virtual void unregister_watch(Context *on_finish);
  // 等待本实例经通知器发出的在途通知计数清零。
  void flush(Context *on_finish);

  // 查询是否至少还有一层入站通知限制。
  bool notifications_blocked() const;
  // 先阻止新通知进入派生类，再等待已登记的分发退出。
  virtual void block_notifies(Context *on_finish);
  // 每次只解除一层限制，最后一次解除后才恢复分发。
  void unblock_notifies();

  // 在共享锁下复制当前监听目标名。
  std::string get_oid() const;
  // 仅未注册时可改监听目标，另行构造的通知器保留原对象名。
  void set_oid(const std::string& oid);

  // 返回当前句柄快照，零表示没有可供取锁使用的句柄。
  uint64_t get_watch_handle() const {
    std::shared_lock watch_locker{m_watch_lock};
    return m_watch_handle;
  }

  // 共享读取阶段和句柄，恢复期间即使已有句柄也不算稳定注册。
  bool is_registered() const {
    std::shared_lock locker{m_watch_lock};
    return is_registered(m_watch_lock);
  }
  // 空闲且句柄为零就返回真，已提交的注销仍可能在排空底层回调。
  bool is_unregistered() const {
    std::shared_lock locker{m_watch_lock};
    return is_unregistered(m_watch_lock);
  }
  // 查询监听路径最近记录的客户端封禁状态。
  bool is_blocklisted() const {
    std::shared_lock locker{m_watch_lock};
    return m_watch_blocklisted;
  }

protected:
  // 阶段描述是否有注册工作进行，空闲时还需查看句柄判断是否已注册。
  enum WatchState {
    // 无注册或恢复工作，可能仍有有效监听。
    WATCH_STATE_IDLE,
    // 首次注册请求尚未交付结果。
    WATCH_STATE_REGISTERING,
    // 从发现错误到派生类恢复回调结束均可处于此阶段。
    WATCH_STATE_REWATCHING
  };

  // 由外部持有的池上下文，注册和应答都借用它。
  librados::IoCtx& m_ioctx;
  // 承接错误恢复和派生类回调的工作队列。
  asio::ContextWQ *m_work_queue;
  // 注册与确认通知时使用的对象名。
  std::string m_oid;
  // 池上下文所属的客户端环境。
  CephContext *m_cct;
  // 读侧联合检查句柄和阶段，写侧串行化注册、注销、错误和阻塞计数。
  mutable ceph::shared_mutex m_watch_lock;
  // 监听注册身份，重新监听时旧值会被移走，失败后可能为零。
  uint64_t m_watch_handle;
  // 跟踪经本实例发出的通知及等待排空的回调。
  watcher::Notifier m_notifier;

  // 配合句柄区分稳定状态和正在进行的注册动作。
  WatchState m_watch_state;
  // 记录监听路径观察到的封禁，供无锁错误选择使用。
  bool m_watch_blocklisted = false;

  // 统计入站通知分发调用，派生类自行延后的应答可能更晚完成。
  AsyncOpTracker m_async_op_tracker;

  // 调用方已持监听锁，空闲且有句柄才可直接发起注销。
  bool is_registered(const ceph::shared_mutex&) const {
    return (m_watch_state == WATCH_STATE_IDLE && m_watch_handle != 0);
  }
  // 空闲且无句柄才允许新的首次注册。
  bool is_unregistered(const ceph::shared_mutex&) const {
    return (m_watch_state == WATCH_STATE_IDLE && m_watch_handle == 0);
  }

  // 通过通知器异步广播，可分别省略响应收集和完成回调。
  void send_notify(bufferlist &payload,
                   watcher::NotifyResponse *response = nullptr,
                   Context *on_finish = nullptr);

  // 派生类解码通知并负责应答，参数分别标识通知、注册和发送方。
  virtual void handle_notify(uint64_t notify_id, uint64_t handle,
                             uint64_t notifier_id, bufferlist &bl) = 0;

  // 记录监听错误，稳定注册时安排一次恢复。
  virtual void handle_error(uint64_t cookie, int err);

  // 用原通知编号和句柄将响应交回对象端。
  void acknowledge_notify(uint64_t notify_id, uint64_t handle,
                          bufferlist &out);

  // 派生类可在恢复结果确定后更新锁标识或重新读取元数据。
  virtual void handle_rewatch_complete(int r) { }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UNREGISTERED
   *    |
   *    | (register_watch)
   *    |
   * REGISTERING
   *    |
   *    v      (watch error)
   * REGISTERED * * * * * * * > ERROR
   *    |   ^                     |
   *    |   |                     | (rewatch)
   *    |   |                     v
   *    |   |                   REWATCHING
   *    |   |                     |
   *    |   |                     |
   *    |   \---------------------/
   *    |
   *    | (unregister_watch)
   *    |
   *    v
   * UNREGISTERED
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 将 librados 的监听事件转交所属实例，并在入口执行通知限制。
  struct WatchCtx : public librados::WatchCtx2 {
    // 绑定外层监听器，注销必须等底层不再使用这个适配器。
    Watcher &watcher;

    // 构造时绑定父实例，重新监听仍复用该适配器。
    WatchCtx(Watcher &parent) : watcher(parent) {}

    // 受限通知直接空应答，其他通知交给派生类。
    void handle_notify(uint64_t notify_id,
                       uint64_t handle,
                       uint64_t notifier_id,
                       bufferlist& bl) override;
    // 将监听异常交给可覆盖的恢复入口。
    void handle_error(uint64_t handle, int err) override;
  };

  // 将首次注册的异步结果转回监听状态机。
  struct C_RegisterWatch : public Context {
    // 接收注册结果并更新状态的原实例。
    Watcher *watcher;
    // 状态更新后才通知这次注册的发起方。
    Context *on_finish;

    // 将状态机入口和外部回调绑定到同一次注册。
    C_RegisterWatch(Watcher *watcher, Context *on_finish)
       : watcher(watcher), on_finish(on_finish) {
    }
    // 先由监听器处理竞态，再由它决定何时交付结果。
    void finish(int r) override {
      watcher->handle_register_watch(r, on_finish);
    }
  };

  // 传给底层注册接口的回调对象，生命周期随监听器。
  WatchCtx m_watch_ctx;
  // 至多暂存一个延迟注销动作，注册或恢复结束后取出执行。
  Context *m_unregister_watch_ctx = nullptr;

  // 记录注册或恢复期间新到的异常，防止成功返回掩盖再次断连。
  bool m_watch_error = false;

  // 入站通知阻塞的嵌套层数，零允许转交派生类。
  uint32_t m_blocked_count = 0;

  // 汇合首次注册结果、延迟注销以及注册期间的异常。
  void handle_register_watch(int r, Context *on_finish);

  // 重新注册前优先检查是否已要求退出。
  void rewatch();
  // 根据底层结果决定重试、执行延迟注销或通知派生类。
  void handle_rewatch(int r);
  // 派生类返回后再次检查并发错误和注销请求。
  void handle_rewatch_callback(int r);

};

} // namespace librbd

#endif // CEPH_LIBRBD_WATCHER_H
