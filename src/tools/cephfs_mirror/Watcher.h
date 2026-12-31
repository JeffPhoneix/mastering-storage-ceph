// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_WATCHER_H
#define CEPHFS_MIRROR_WATCHER_H

#include <string_view>

#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"

class ContextWQ;

namespace cephfs {
namespace mirror {

// generic watcher class -- establish watch on a given rados object
// and invoke handle_notify() when notified. On notify error, try
// to re-establish the watch. Errors during rewatch are notified via
// handle_rewatch_complete().

// 为公共镜像对象和实例对象共用注册、重监听与注销状态机。
class Watcher {
public:
  // 复制对象名，借用池上下文和异步工作队列。
  Watcher(librados::IoCtx &ioctx, std::string_view oid, ContextWQ *work_queue);
  // 析构不发起注销，调用者需先结束依赖本对象的回调。
  virtual ~Watcher();

  // 异步注册，初次监听结果经传入的完成上下文返回。
  void register_watch(Context *on_finish);
  // 注册或重监听期间可延后注销，有有效句柄时还要等待回调排空。
  void unregister_watch(Context *on_finish);

  // 由文件系统镜像接收需要上层参与恢复的错误。
  struct ErrorListener {
    // 允许通过监听器接口销毁具体实现。
    virtual ~ErrorListener() {
    }
    // 标记客户端被隔离的时刻，供上层判断重启间隔。
    virtual void set_blocklisted_ts() = 0;
    // 记录一般故障时刻，使用独立的恢复间隔。
    virtual void set_failed_ts() = 0;
  };

protected:
  // 注册、重新建立监听和应答都针对同一对象。
  std::string m_oid;

  // 用原通知编号和监听句柄返回派生类生成的应答内容。
  void acknowledge_notify(uint64_t notify_if, uint64_t handle, bufferlist &bl);

  // 只有状态稳定且句柄非零才可按已注册处理。
  bool is_registered() const {
    return m_state == STATE_IDLE && m_watch_handle != 0;
  }
  // 空闲且句柄已清零只表示本地没有有效句柄，排空可能还在进行。
  bool is_unregistered() const {
    return m_state == STATE_IDLE && m_watch_handle == 0;
  }

  // 由派生类接收重监听结果，默认不附加业务动作。
  virtual void handle_rewatch_complete(int r) { }

private:
  // 操作阶段与句柄共同决定下一步，空闲本身不能表示注册成功。
  enum State {
    // 当前没有注册或重监听操作占用状态机。
    STATE_IDLE,
    // 等待初次注册完成，期间的注销请求需要暂存。
    STATE_REGISTERING,
    // 从安排重监听到工作队列处理结果期间保持此状态。
    STATE_REWATCHING
  };

  // 把 librados 的通知和错误入口转交同一个监听对象。
  struct WatchCtx : public librados::WatchCtx2 {
    // 借用外层对象，回调排空前必须保持其有效。
    Watcher &watcher;

    // 随外层监听对象构造并绑定回调目标。
    WatchCtx(Watcher &parent) : watcher(parent) {}

    // 原样传递通知编号、监听句柄、发送方实例号和消息体。
    void handle_notify(uint64_t notify_id,
                       uint64_t handle,
                       uint64_t notifier_id,
                       bufferlist& bl) override;
    // 将底层监听错误交给公共恢复路径。
    void handle_error(uint64_t handle, int err) override;
  };

  // 在通知初次注册的调用者前，先整理状态和延迟注销请求。
  struct C_RegisterWatch : public Context {
    // 回到发起注册的监听对象更新状态。
    Watcher *watcher;
    // 保存外层完成上下文，待初次注册返回后完成一次。
    Context *on_finish;

    // 把内部收尾和调用者的完成通知串起来。
    C_RegisterWatch(Watcher *watcher, Context *on_finish)
      : watcher(watcher),
        on_finish(on_finish) {
    }

    // 由底层异步完成结果驱动注册收尾。
    void finish(int r) override {
      watcher->handle_register_watch(r, on_finish);
    }
  };

  // 借用元数据池上下文，供监听和应答使用。
  librados::IoCtx &m_ioctx;
  // 将恢复工作从底层回调转交镜像工作队列。
  ContextWQ *m_work_queue;

  // 状态转换与重监听请求交接句柄时共用此锁的独占模式。
  mutable ceph::shared_mutex m_lock;
  // 记录注册阶段，供错误和注销路径判断是否需要等待。
  State m_state;
  // 记住在途操作期间到达的新错误，开始下一轮请求时清除。
  bool m_watch_error = false;
  // 记录监听路径观察到的隔离状态，派生类另用结果码通知上层。
  bool m_watch_blocklisted = false;
  // 由注册操作写入，零表示没有可供注销的监听句柄。
  uint64_t m_watch_handle;
  // 内嵌回调对象的地址交给 librados，随外层对象存活。
  WatchCtx m_watch_ctx;
  // 只容纳一个延后执行的注销请求，取走后恢复为空。
  Context *m_unregister_watch_ctx = nullptr;

  // 派生类解析具体消息并决定返回的应答内容。
  virtual void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist& bl) = 0;
  // 记录监听异常，已注册时安排恢复任务。
  void handle_error(uint64_t handle, int err);

  // 优先检查待注销请求，否则发起一次重监听。
  void rewatch();
  // 根据请求结果决定重试或转交工作队列。
  void handle_rewatch(int r);
  // 调用派生类后复查期间到达的错误和注销请求。
  void handle_rewatch_callback(int r);
  // 整理初次注册结果并在锁外通知调用者。
  void handle_register_watch(int r, Context *on_finish);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_WATCHER_H
