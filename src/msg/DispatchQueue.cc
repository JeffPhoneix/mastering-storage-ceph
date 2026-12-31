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

#include "msg/Message.h"
#include "DispatchQueue.h"
#include "Messenger.h"
#include "common/ceph_context.h"

#define dout_subsys ceph_subsys_ms
#include "common/debug.h"

using ceph::ref_t;

/*******************
 * DispatchQueue
 */

#undef dout_prefix
#define dout_prefix *_dout << "-- " << msgr->get_myaddrs() << " "

// 以秒返回仍在普通队列中的消息自接收起经历的最长时间。
double DispatchQueue::get_max_age(utime_t now) const {
  // 和入队、出队共用锁，防止读取最早时间时对应项被删除。
  std::lock_guard l{lock};
  // 只有连接事件在排队时也没有可计时的消息。
  if (marrival.empty())
    return 0;
  else
    // 按接收时间取最小值，优先级最高的消息未必最早到达。
    return (now - *marrival.begin());
}

// 在业务回调可再次投递同一消息之前，接管本轮分发的字节额度。
uint64_t DispatchQueue::pre_dispatch(const ref_t<Message>& m)
{
  ldout(cct,1) << "<== " << m->get_source_inst()
	       << " " << m->get_seq()
	       << " ==== " << *m
	       << " ==== " << m->get_payload().length()
	       << "+" << m->get_middle().length()
	       << "+" << m->get_data().length()
	       << " (" << ceph_con_mode_name(m->get_connection()->get_con_mode())
	       << " " << m->get_footer().front_crc << " "
	       << m->get_footer().middle_crc
	       << " " << m->get_footer().data_crc << ")"
	       << " " << m << " con " << m->get_connection()
	       << dendl;
  // 使用接收时实际预留量，回调可能改写消息的缓冲长度。
  uint64_t msize = m->get_dispatch_throttle_size();
  // 先清零再调用处理器，重入分发时不会重复归还同一笔额度。
  m->set_dispatch_throttle_size(0); // clear it out, in case we requeue this message.
  return msize;
}

// 回调返回即结清分发额度，上层仍可持有消息继续异步执行。
void DispatchQueue::post_dispatch(const ref_t<Message>& m, uint64_t msize)
{
  // 使用进入回调前保存的数值，消息字段此时已清零。
  dispatch_throttle_release(msize);
  ldout(cct,20) << "done calling dispatch on " << m << dendl;
}

// 交给信使逐个询问已注册的快速处理器。
bool DispatchQueue::can_fast_dispatch(const Message& m) const
{
  return msgr->ms_can_fast_dispatch(m);
}

// 快速路径在调用线程内执行，同样需要成对结算分发额度。
void DispatchQueue::fast_dispatch(const ref_t<Message>& m)
{
  // 先把本次预留从消息转到栈上。
  uint64_t msize = pre_dispatch(m);
  // 信使重新匹配并调用首个接受者，若此时无人接受则中止进程。
  msgr->ms_fast_dispatch(m);
  // 处理器返回后即可让接收端继续申请分发额度。
  post_dispatch(m, msize);
}

// 在选择快速或普通路径之前，让快速处理器按接收顺序预览消息。
void DispatchQueue::fast_preprocess(const ref_t<Message>& m)
{
  msgr->ms_fast_preprocess(m);
}

// 普通接收按连接编号分组，回环消息使用保留编号零。
void DispatchQueue::enqueue(ref_t<Message>&& m, int priority, uint64_t id)
{
  // 在同一临界区检查停机、登记到达时间并发布队列项。
  std::lock_guard l{lock};
  // 已停机就直接返回，此时尚未移走传入引用，也不在这里归还分发额度。
  if (stop) {
    return;
  }
  ldout(cct,20) << "queue " << m << " prio " << priority << dendl;
  // 移走引用前读取调度成本，子类可以覆盖默认的数据段字节数。
  auto&& cost = m->get_cost();
  // 队列项接管消息，随后连同时间索引一起移动。
  QueueItem item{std::move(m)};
  // 每条消息保存自己的迭代器，即使接收时间相同也能单独删除。
  add_arrival(item);
  // 等于低优先级阈值也进入严格队列，只有更低的值才按成本调度。
  if (priority >= CEPH_MSG_PRIO_LOW) {
    // 严格队列优先出队，同一优先级内按连接分组。
    mqueue.enqueue_strict(id, priority, std::move(item));
  } else {
    // 普通队列用成本参与令牌分配，连接编号仍用于按组清理。
    mqueue.enqueue(id, priority, cost, std::move(item));
  }
  // 队列项已完整发布，唤醒普通分发线程。
  cond.notify_one();
}

// 回环消息跳过套接字读取，先交给独立的本地线程。
void DispatchQueue::local_delivery(ref_t<Message>&& m, int priority)
{
  // 本地路径没有分段接收过程，三个接收阶段共用一个时间点。
  auto local_delivery_stamp = ceph_clock_now();
  m->set_recv_stamp(local_delivery_stamp);
  m->set_throttle_stamp(local_delivery_stamp);
  m->set_recv_complete_stamp(local_delivery_stamp);
  // 用本地锁把空队列判断和追加合并，消费者需拿回该锁才能取件。
  std::lock_guard l{local_delivery_lock};
  // 仅从空变为非空时需要唤醒等待者。
  if (local_messages.empty())
    local_delivery_cond.notify_all();
  // 连同优先级保存引用，让本地线程稍后决定是否转入普通队列。
  local_messages.emplace(std::move(m), priority);
  return;
}

// 本地线程按投递顺序取件，快速回调可以直接在这里执行。
void DispatchQueue::run_local_delivery()
{
  // 等待和取队首共用本地锁，不占用普通分发队列的锁。
  std::unique_lock l{local_delivery_lock};
  while (true) {
    // 停机优先于取下一件，剩余引用留给线程退出后的清理步骤。
    if (stop_local_delivery)
      break;
    // 空队列时释放本地锁睡眠，让发送方可以追加消息。
    if (local_messages.empty()) {
      local_delivery_cond.wait(l);
      // 唤醒后重新检查停止位和队列，不能假定一定有消息。
      continue;
    }
    // 先移出引用再弹出队首，解锁后仍由当前线程持有消息。
    auto p = std::move(local_messages.front());
    local_messages.pop();
    // 回调可能再次本地发送，不能持有本地队列锁进入处理器。
    l.unlock();
    auto& m = p.first;
    int priority = p.second;
    // 让两条分发路径在分流前看到相同的预处理结果。
    fast_preprocess(m);
    // 有快速处理器认领时无需唤醒普通分发线程。
    if (can_fast_dispatch(*m)) {
      fast_dispatch(m);
    } else {
      // 本地消息归入零号组，不随网络连接的队列一起清除。
      enqueue(std::move(m), priority, 0);
    }
    // 再次持锁后才能检查本地停机请求和下一项。
    l.lock();
  }
}

// 归还信使级分发积压的字节额度，连接策略的计数另行结算。
void DispatchQueue::dispatch_throttle_release(uint64_t msize)
{
  // 本地消息或已经移交额度的消息无需再归还。
  if (msize) {
    ldout(cct,10) << __func__ << " " << msize << " to dispatch throttler "
	    << dispatch_throttler.get_current() << "/"
	    << dispatch_throttler.get_max() << dendl;
    // 扣减当前占用，让后续收包有机会通过限流检查。
    dispatch_throttler.put(msize);
  }
}

/*
 * This function delivers incoming messages to the Messenger.
 * Connections with messages are kept in queues; when beginning a message
 * delivery the highest-priority queue is selected, the connection from the
 * front of the queue is removed, and its message read. If the connection
 * has remaining messages at that priority level, it is re-placed on to the
 * end of the queue. If the queue is empty; it's removed.
 * The message is then delivered and the process starts again.
 */
// 普通分发线程从同一优先级队列取出连接事件和消息。
void DispatchQueue::entry()
{
  // 持锁维护主队列和到达索引，调用外部处理器时临时解锁。
  std::unique_lock l{lock};
  while (true) {
    // 先取完已排队的项目，再判断是否退出线程。
    while (!mqueue.empty()) {
      // 取出的局部对象在整个回调期间维持消息或连接的引用。
      QueueItem qitem = mqueue.dequeue();
      // 连接事件没有到达迭代器，只有普通消息需要移除时间记录。
      if (!qitem.is_code())
	remove_arrival(qitem);
      // 放开队列锁后生产者可继续追加，按连接清队列也无法撤回当前项。
      l.unlock();

      // 连接事件独立于下方的消息停机判断，已经入队的事件仍会通知。
      if (qitem.is_code()) {
	if (cct->_conf->ms_inject_internal_delays &&
	    cct->_conf->ms_inject_delay_probability &&
	    (rand() % 10000)/10000.0 < cct->_conf->ms_inject_delay_probability) {
	  utime_t t;
	  t.set_from_double(cct->_conf->ms_inject_internal_delays);
	  ldout(cct, 1) << "DispatchQueue::entry  inject delay of " << t
			<< dendl;
	  t.sleep();
	}
	// 根据协议排入的事件类型选择回调，连接指针由当前队列项保活。
	switch (qitem.get_code()) {
	case D_BAD_REMOTE_RESET:
	  // 对端忘记会话时通知所有处理器检查可能丢失的消息。
	  msgr->ms_deliver_handle_remote_reset(qitem.get_connection());
	  break;
	case D_CONNECT:
	  // 通知主动建连或重连成功，不能由此推断某条消息已送达。
	  msgr->ms_deliver_handle_connect(qitem.get_connection());
	  break;
	case D_ACCEPT:
	  // 将接受入站连接的事件交给普通处理器。
	  msgr->ms_deliver_handle_accept(qitem.get_connection());
	  break;
	case D_BAD_RESET:
	  // 本地重置按处理器顺序传播，遇到返回真的处理器即停止。
	  msgr->ms_deliver_handle_reset(qitem.get_connection());
	  break;
	case D_CONN_REFUSED:
	  // 拒绝连接走独立回调，允许首个接手者终止传播。
	  msgr->ms_deliver_handle_refused(qitem.get_connection());
	  break;
	default:
	  // 未定义的事件码违反内部队列约定。
	  ceph_abort();
	}
      } else {
	// 借用当前队列项的强引用，直到本轮分发结束。
	const ref_t<Message>& m = qitem.get_message();
	// 此处已释放队列锁，若读到停止标志则跳过回调及其前后记账。
	if (stop) {
	  ldout(cct,10) << " stop flag set, discarding " << m << " " << *m << dendl;
	} else {
	  // 在业务代码可能重排消息之前取出预留量。
	  uint64_t msize = pre_dispatch(m);
	  // 由信使解释各处理器的结果，决定是否继续向后传递。
	  msgr->ms_deliver_dispatch(m);
	  // 普通分发返回即可结清本次占用，无需等待业务回复。
	  post_dispatch(m, msize);
	}
      }

      // 回到锁内复查回调期间追加或撤销的项目。
      l.lock();
    }
    // 队列已空且收到停止请求才退出，避免漏掉已排入的事件。
    if (stop)
      break;

    // wait for something to be put on queue
    // 等待时让出锁，唤醒并重新加锁后从队列状态开始复查。
    cond.wait(l);
  }
}

// 会话失效时只撤销该连接仍在排队的消息。
void DispatchQueue::discard_queue(uint64_t id) {
  uint64_t dropped = 0;
  ldout(cct,10) << __func__ << " discarding id=" << id << dendl;
  // 与出队互斥，防止同一项同时被分发线程和清理路径结算。
  std::lock_guard l{lock};
  std::list<QueueItem> removed;
  // 跨优先级取出该编号的所有待处理项，暂存引用供逐项清理。
  mqueue.remove_by_class(id, &removed);
  // 每个移出的消息都要同步清掉时间索引和分发额度。
  for (auto i = removed.begin(); i != removed.end(); ++i) {
    // 零号组含连接事件，不能把它当作网络连接清除。
    ceph_assert(!(i->is_code())); // We don't discard id 0, ever!
    const ref_t<Message>& m = i->get_message();
    ldout(cct,15) << __func__ << " removing " << *m << dendl;
    // 先移除该消息自己的时间记录，避免队龄继续增长。
    remove_arrival(*i);
    // 这些消息不会进入分发回调，直接按接收时的记录退还字节。
    dispatch_throttle_release(m->get_dispatch_throttle_size());
    ++dropped;
  }
  ldout(cct,10) << __func__ << " dropped " << dropped << " messages" << dendl;
}

// 启动普通分发和回环投递两个消费者。
void DispatchQueue::start()
{
  // 停止标志没有复位路径，不能在关闭后重新启动。
  ceph_assert(!stop);
  // 防止同一队列重复创建普通消费者。
  ceph_assert(!dispatch_thread.is_started());
  dispatch_thread.create("ms_dispatch");
  // 本地线程可能向普通队列转交消息，因此后启动。
  local_delivery_thread.create("ms_local");
}

// 等待两个消费者退出，发出停止请求是另一项操作。
void DispatchQueue::wait()
{
  // 先等本地线程结束，确保它不会再转交普通消息。
  local_delivery_thread.join();
  dispatch_thread.join();
}

// 调用方须先排除并发访问，异步信使在等待线程退出后才清理。
void DispatchQueue::discard_local()
{
  // 用空队列换出积压消息，临时队列随即析构并释放这些引用。
  decltype(local_messages)().swap(local_messages);
}

// 分别通知两个消费者停止，此函数不等待线程退出。
void DispatchQueue::shutdown()
{
  // stop my local delivery thread
  {
    // 在本地锁内发布停止状态，避免与空队列等待错过通知。
    std::scoped_lock l{local_delivery_lock};
    stop_local_delivery = true;
    // 即使没有后续回环消息也能让本地线程退出等待。
    local_delivery_cond.notify_all();
  }
  // stop my dispatch thread
  {
    // 先释放本地锁再取得主锁，和普通入队的停止检查串行。
    std::scoped_lock l{lock};
    stop = true;
    // 唤醒空闲分发线程，使其在队列耗尽后退出。
    cond.notify_all();
  }
}
