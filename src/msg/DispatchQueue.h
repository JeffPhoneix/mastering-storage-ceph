// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_DISPATCHQUEUE_H
#define CEPH_DISPATCHQUEUE_H

#include <atomic>
#include <set>
#include <queue>
#include <boost/intrusive_ptr.hpp>
#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "common/Throttle.h"
#include "common/ceph_mutex.h"
#include "common/Thread.h"
#include "common/PrioritizedQueue.h"

#include "Message.h"

class Messenger;
struct Connection;

/**
 * The DispatchQueue contains all the connections which have Messages
 * they want to be dispatched, carefully organized by Message priority
 * and permitted to deliver in a round-robin fashion.
 * See Messenger::dispatch_entry for details.
 */
// 将网络收包、连接状态通知和回环投递汇入信使的处理器链。
class DispatchQueue {
  // 用秒值排序并允许重复，同一时刻接收的两条消息各占一项。
  using ArrivalSet = std::multiset<double>;
  // 只索引主队列中尚未取出的消息，用于寻找最早接收时间。
  ArrivalSet marrival;

  // 队列项按事件码区分两种载荷，出队后仍持有对应对象。
  class QueueItem {
    // 负一专指普通消息，其余值按内部连接事件解释。
    int type = -1;
    // 事件排队期间保留连接，即使协议已停止也能传给回调。
    ConnectionRef con;
    // 消息项在交给业务处理器之前持有消息引用。
    ceph::ref_t<Message> m;
  public:
    // 移入消息时沿用默认的普通消息标记。
    explicit QueueItem(ceph::ref_t<Message>&& m) : m(std::move(m)) {}
    // 从借用的连接指针取得强引用，随事件一起入队。
    QueueItem(int type, Connection *con) : type(type), con(con) {}
    // 出队方先按标记选择允许访问的载荷。
    bool is_code() const {
      return type != -1;
    }
    // 只有事件项才能进入连接通知分支。
    int get_code () const {
      ceph_assert(is_code());
      return type;
    }
    // 借用队列项中的消息句柄，跨项存活需另持一份。
    const ceph::ref_t<Message>& get_message() {
      ceph_assert(!is_code());
      return m;
    }
    // 返回的裸指针有效期由当前事件引用保证。
    Connection *get_connection() {
      ceph_assert(is_code());
      return con.get();
    }

    /**
     * An iterator into #marrival.  This field is only initialized if
     * `!is_code()`.  It is set by add_arrival() and used by
     * remove_arrival().
     */
    // 保存本项插入位置，出队或撤销时精确删除一次。
    ArrivalSet::iterator arrival;
  };

  // 提供队列调度参数和分发限流配置。
  CephContext *cct;
  // 借用创建队列的信使，由它管理处理器的注册顺序。
  Messenger *msgr;
  // 主锁保护优先级队列、到达索引和入队时的停止检查。
  mutable ceph::mutex lock;
  // 普通消费者等待新项目或停机通知。
  ceph::condition_variable cond;

  // 按优先级调度，用连接编号归类以支持整组撤销。
  PrioritizedQueue<QueueItem, uint64_t> mqueue;

  // 主锁内登记接收时间，排队之前经过的接收耗时也计入队龄。
  void add_arrival(QueueItem &item) {
    item.arrival = marrival.insert(item.get_message()->get_recv_stamp());
  }
  // 仅对登记过且尚未移除的消息项调用。
  void remove_arrival(QueueItem &item) {
    marrival.erase(item.arrival);
  }

  // 多条连接可并发领号，零留给本地投递和控制事件。
  std::atomic<uint64_t> next_id;

  // 内部事件码只供本地分发线程解释，与线上消息类型分开。
  enum { D_CONNECT = 1, D_ACCEPT, D_BAD_REMOTE_RESET, D_BAD_RESET, D_CONN_REFUSED, D_NUM_CODES };

  /**
   * The DispatchThread runs dispatch_entry to empty out the dispatch_queue.
   */
  // 普通线程负责优先级调度和连接通知。
  class DispatchThread : public Thread {
    // 借用宿主队列，销毁前须等线程结束。
    DispatchQueue *dq;
  public:
    // 绑定唯一的主队列消费者入口。
    explicit DispatchThread(DispatchQueue *dq) : dq(dq) {}
    // 在线程上下文中持续取出主队列项目。
    void *entry() override {
      dq->entry();
      return 0;
    }
  } dispatch_thread;

  // 回环队列独立加锁，避免本地发送与网络入队共用临界区。
  ceph::mutex local_delivery_lock;
  // 本地消费者在空队列上等待投递或关闭。
  ceph::condition_variable local_delivery_cond;
  // 本地线程每次取件前检查，置位后可以留下未取的消息。
  bool stop_local_delivery;
  // 先进先出保留消息和优先级，转交主队列时再参与调度。
  std::queue<std::pair<ceph::ref_t<Message>, int>> local_messages;
  // 回环发送方只负责排队，预处理和快速回调由这个线程执行。
  class LocalDeliveryThread : public Thread {
    // 线程借用宿主的本地队列和等待条件。
    DispatchQueue *dq;
  public:
    // 将回环消费者绑定到对应信使的队列。
    explicit LocalDeliveryThread(DispatchQueue *dq) : dq(dq) {}
    // 启动本地消费循环，直到观察到本地停止位。
    void *entry() override {
      dq->run_local_delivery();
      return 0;
    }
  } local_delivery_thread;

  // 取走并清零本轮分发预留，返回需要在回调后归还的字节数。
  uint64_t pre_dispatch(const ceph::ref_t<Message>& m);
  // 按回调前的快照退还额度，避免依赖可变的消息内容。
  void post_dispatch(const ceph::ref_t<Message>& m, uint64_t msize);

 public:

  /// Throttle preventing us from building up a big backlog waiting for dispatch
  // 所有连接共享的待分发字节上限，与单连接策略的限流分开。
  Throttle dispatch_throttler;

  // 主队列停止接纳新项，已排入的连接事件仍可出队。
  bool stop;
  // 接管回环消息并补齐接收时间，供本地线程异步投递。
  void local_delivery(ceph::ref_t<Message>&& m, int priority);
  // 从本地队列取件，快速处理或以零号组转入主队列。
  void run_local_delivery();

  // 返回主队列最老消息的年龄，单位为秒，空时为零。
  double get_max_age(utime_t now) const;

  // 在主锁内读取消息与事件总数，不含仍在本地队列的消息。
  int get_queue_len() const {
    std::lock_guard l{lock};
    return mqueue.length();
  }

  /**
   * Release memory accounting back to the dispatch throttler.
   *
   * @param msize The amount of memory to release.
   */
  // 分发返回和取消路径共用同一字节归还入口。
  void dispatch_throttle_release(uint64_t msize);

  // 主动连接建立后排入普通通知，快速通知走另一条路径。
  void queue_connect(Connection *con) {
    // 持锁检查停机并插入，避免在消费者退出后留下事件。
    std::lock_guard l{lock};
    if (stop)
      return;
    // 所有连接事件使用最高严格优先级和不会随连接撤销的零号组。
    mqueue.enqueue_strict(
      0,
      CEPH_MSG_PRIO_HIGHEST,
      QueueItem(D_CONNECT, con));
    // 先保存连接引用再通知等待中的线程。
    cond.notify_all();
  }
  // 被动接受连接时通知处理器，连接可能是复用的会话。
  void queue_accept(Connection *con) {
    std::lock_guard l{lock};
    // 关闭后不再为入站连接排新通知。
    if (stop)
      return;
    // 以零号组保留接受事件，即使随后清理该连接的消息也不撤销。
    mqueue.enqueue_strict(
      0,
      CEPH_MSG_PRIO_HIGHEST,
      QueueItem(D_ACCEPT, con));
    // 让主线程有机会立即处理这次接受通知。
    cond.notify_all();
  }
  // 对端重置会话时排入广播事件。
  void queue_remote_reset(Connection *con) {
    std::lock_guard l{lock};
    // 在主锁内拒绝停机后到达的远端重置。
    if (stop)
      return;
    // 使用独立事件码，避免被当成本地重置而提前停止传播。
    mqueue.enqueue_strict(
      0,
      CEPH_MSG_PRIO_HIGHEST,
      QueueItem(D_BAD_REMOTE_RESET, con));
    // 唤醒消费者，由它在锁外调用处理器。
    cond.notify_all();
  }
  // 为本地连接失效排入可由单个处理器接手的通知。
  void queue_reset(Connection *con) {
    std::lock_guard l{lock};
    // 已关闭的队列不接收新的重置事件。
    if (stop)
      return;
    // 事件独立持有连接引用，清空该连接的消息队列不会删除通知。
    mqueue.enqueue_strict(
      0,
      CEPH_MSG_PRIO_HIGHEST,
      QueueItem(D_BAD_RESET, con));
    // 通知普通线程在后续出队时分发重置。
    cond.notify_all();
  }
  // 建连被拒绝时将失败类型保留到异步回调。
  void queue_refused(Connection *con) {
    std::lock_guard l{lock};
    // 与关闭共用主锁，停机后跳过本次拒绝通知。
    if (stop)
      return;
    // 把拒绝原因编码为事件，交给专门的拒绝回调。
    mqueue.enqueue_strict(
      0,
      CEPH_MSG_PRIO_HIGHEST,
      QueueItem(D_CONN_REFUSED, con));
    // 唤醒等待主队列的消费者。
    cond.notify_all();
  }

  // 查询是否有快速处理器愿意接收这条消息。
  bool can_fast_dispatch(const Message& m) const;
  // 在当前线程完成快速分发和对应的额度归还。
  void fast_dispatch(const ceph::ref_t<Message>& m);
  // 裸指针入口接管一份已有引用，临时句柄在返回时释放。
  void fast_dispatch(Message* m) {
    return fast_dispatch(ceph::ref_t<Message>(m, false)); /* consume ref */
  }
  // 在分流前让快速处理器预览，预览不表示认领。
  void fast_preprocess(const ceph::ref_t<Message>& m);
  // 用优先级决定调度方式，用连接编号决定撤销范围。
  void enqueue(ceph::ref_t<Message>&& m, int priority, uint64_t id);
  // 仅清除指定非零连接编号下仍未出队的消息。
  void discard_queue(uint64_t id);
  // 消费者退出且无并发投递后释放本地积压。
  void discard_local();
  // 原子后增返回本次编号，避免不同连接共享撤销范围。
  uint64_t get_id() {
    return next_id++;
  }
  // 启动主队列和回环队列的消费线程。
  void start();
  // 普通线程在这里取件并在锁外调用信使。
  void entry();
  // 等待两个线程结束，本身不设置停止位。
  void wait();
  // 请求停止两个消费循环并唤醒等待者。
  void shutdown();
  // 只查询主线程的启动状态，供关闭路径决定是否等待。
  bool is_started() const {return dispatch_thread.is_started();}

  // 同一信使的两条投递路径共用分发器和字节限额。
  DispatchQueue(CephContext *cct, Messenger *msgr, std::string &name)
    : cct(cct), msgr(msgr),
      lock(ceph::make_mutex("Messenger::DispatchQueue::lock" + name)),
      // 调度器分别限制每个优先级的令牌上限和单项最低成本。
      mqueue(cct->_conf->ms_pq_max_tokens_per_priority,
	     cct->_conf->ms_pq_min_cost),
      // 网络连接编号从 1 起分配，跳过保留组。
      next_id(1),
      dispatch_thread(this),
      local_delivery_lock(ceph::make_mutex("Messenger::DispatchQueue::local_delivery_lock" + name)),
      stop_local_delivery(false),
      local_delivery_thread(this),
      // 分发积压上限以字节配置，按信使实例分别记账。
      dispatch_throttler(cct, std::string("msgr_dispatch_throttler-") + name,
                         cct->_conf->ms_dispatch_throttle_bytes),
      stop(false)
    {}
  // 析构前主队列、时间索引及本地剩余引用都应已清空。
  ~DispatchQueue() {
    ceph_assert(mqueue.empty());
    ceph_assert(marrival.empty());
    ceph_assert(local_messages.empty());
  }
};

#endif
