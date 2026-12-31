// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Stack.h"
#include "include/compat.h"
#include "common/Cond.h"
#include "common/errno.h"
#include "PosixStack.h"
#ifdef HAVE_RDMA
#include "rdma/RDMAStack.h"
#endif
#ifdef HAVE_DPDK
#include "dpdk/DPDKStack.h"
#endif

#include "common/dout.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "stack "

// 为指定工作线程准备事件循环，实际启动由各传输后端负责。
std::function<void ()> NetworkStack::add_thread(Worker* w)
{
  // 闭包借用栈和工作对象，停止时必须等线程退出再释放它们。
  return [this, w]() {
      rename_thread(w->id);
      // 向事件循环传入三千万微秒的等待上限，事件或更近的定时器可提前结束等待。
      const unsigned EventMaxWaitUs = 30000000;
      // 在实际执行线程上登记归属，供事件中心判断能否直接执行回调。
      w->center.set_owner();
      ldout(cct, 10) << __func__ << " starting" << dendl;
      // 先完成后端的线程内初始化，再向等待启动的调用者发布就绪状态。
      w->initialize();
      w->init_done();
      // 停止标志只控制下一轮是否进入，当前轮已取出的回调仍可执行。
      while (!w->done.load(std::memory_order_relaxed)) {
        ldout(cct, 30) << __func__ << " calling event process" << dendl;

        ceph::timespan dur;
        // 由同一事件中心推进套接字、定时器和跨线程投递的回调。
        int r = w->center.process_events(EventMaxWaitUs, &dur);
        // 负值只触发日志，下一轮仍按停止标志决定是否继续。
        if (r < 0) {
          ldout(cct, 20) << __func__ << " process events failed: "
                         << cpp_strerror(errno) << dendl;
          // TODO do something?
        }
        w->perf_logger->tinc(l_msgr_running_total_time, dur);
      }
      // 清除本轮启动状态，再在线程退出前执行后端清理。
      w->reset();
      w->destroy();
  };
}

// 按传输类型创建共享栈和事件中心，此时还没有启动工作线程。
std::shared_ptr<NetworkStack> NetworkStack::create(CephContext *c,
						   const std::string &t)
{
  std::shared_ptr<NetworkStack> stack = nullptr;

  // 普通套接字和 SMC 共用实现，构造参数决定是否尝试 SMC。
  if (t == "posix")
    stack.reset(new PosixNetworkStack(c, false));
  else if (t == "smc")
    stack.reset(new PosixNetworkStack(c, true));
// RDMA 和 DPDK 只有在相应后端编入时才参与类型匹配。
#ifdef HAVE_RDMA
  else if (t == "rdma")
    stack.reset(new RDMAStack(c));
#endif
#ifdef HAVE_DPDK
  else if (t == "dpdk")
    stack.reset(new DPDKStack(c));
#endif

  // 未识别或未编入的传输类型会终止进程，不会自动改用普通套接字。
  if (stack == nullptr) {
    lderr(c) << __func__ << " ms_async_transport_type " << t <<
    " is not supported! " << dendl;
    ceph_abort();
    return nullptr;
  }
  
  // 工作线程数决定可供连接选择的事件中心数量。
  unsigned num_workers = c->_conf->ms_async_op_threads;
  // 至少要有一个中心承接监听和连接事件。
  ceph_assert(num_workers > 0);
  // 中心编号受固定容量限制，等于上限时也会进入提示分支。
  if (num_workers >= EventCenter::MAX_EVENTCENTER) {
    ldout(c, 0) << __func__ << " max thread limit is "
                  << EventCenter::MAX_EVENTCENTER << ", switching to this now. "
                  << "Higher thread values are unnecessary and currently unsupported."
                  << dendl;
    num_workers = EventCenter::MAX_EVENTCENTER;
  }
  // 每个事件中心初始按五千个事件槽位分配。
  const int InitEventNumber = 5000;
  // 按下标依次构造，让工作对象编号与中心编号一致。
  for (unsigned worker_id = 0; worker_id < num_workers; ++worker_id) {
    // 由选定后端提供能执行其监听和连接操作的工作对象。
    Worker *w = stack->create_worker(c, worker_id);
    // 传输类型决定事件驱动的初始化路径。
    int ret = w->center.init(InitEventNumber, worker_id, t);
    // 初始化失败时把负错误码转为异常，当前对象尚未加入栈的清理列表。
    if (ret)
      throw std::system_error(-ret, std::generic_category());
    // 栈接管已初始化的对象，后续按此顺序启动和回收线程。
    stack->workers.push_back(w);
  }

  return stack;
}

// 基类保存共享上下文，具体工作对象留给工厂创建。
NetworkStack::NetworkStack(CephContext *c)
  : cct(c)
{}

// 首次发起启动的调用者会等待每个工作线程完成初始化。
void NetworkStack::start()
{
  // 串行化启动检查和线程创建，避免共享栈被重复启动。
  std::unique_lock<decltype(pool_spin)> lk(pool_spin);

  // 已发起启动就直接返回，另一调用者此时可能仍在等待初始化。
  if (started) {
    return ;
  }

  // 逐个检查后端工作对象，只为尚未就绪的对象提交线程入口。
  for (Worker* worker : workers) {
    if (worker->is_init())
      continue;
    // 将捕获当前工作对象的事件循环交给后端启动。
    spawn_worker(add_thread(worker));
  }
  // 标志只表示启动已发起，逐线程的就绪条件另由初始化锁保护。
  started = true;
  // 等待期间释放池锁，允许其他调用者访问线程池。
  lk.unlock();

  // 即使线程已提前发出通知，也能通过各自的就绪标志确认完成。
  for (Worker* worker : workers) {
    worker->wait_for_init();
  }
}

// 按已分配引用数挑选工作对象，并为这次分配计入一个引用。
Worker* NetworkStack::get_worker()
{
  ldout(cct, 30) << __func__ << dendl;

   // start with some reasonably large number
  // 用较大的初值开始比较，候选对象随更小的负载一起更新。
  unsigned min_load = std::numeric_limits<int>::max();
  Worker* current_best = nullptr;

  // 池锁串行化选取和增加引用，连接释放引用仍可独立进行。
  std::lock_guard lk(pool_spin);
  // find worker with least references
  // tempting case is returning on references == 0, but in reality
  // this will happen so rarely that there's no need for special case.
  // 每个对象读取一次原子计数，比较的是分配量而非待发字节数。
  for (Worker* worker : workers) {
    unsigned worker_load = worker->references.load();
    // 严格小于才替换，同负载时保留先遇到的对象。
    if (worker_load < min_load) {
      current_best = worker;
      min_load = worker_load;
    }
  }

  // 正常创建的池应当能选出候选对象。
  ceph_assert(current_best);
  // take the reference before dropping pool_spin: otherwise a concurrent
  // caller can still see the old count and pick the same worker, leaving
  // the connections unevenly spread across the workers.
  // 在解锁前让下一次分配看到本次占用，连接结束时再归还。
  ++current_best->references;
  return current_best;
}

// 逐线程请求停止并等待退出，工作对象由栈析构时释放。
void NetworkStack::stop()
{
  // 回收期间阻止新的加锁分配和启动操作插入。
  std::lock_guard lk(pool_spin);
  unsigned i = 0;
  // 逐个停止并等待，后面的线程此时仍可能运行。
  for (Worker* worker : workers) {
    // 设置下一轮退出条件，再唤醒可能阻塞于事件等待的线程。
    worker->done.store(true, std::memory_order_relaxed);
    worker->center.wakeup();
    // 按创建顺序等待对应线程完成清理。
    join_worker(i++);
  }
  // 全部线程退出后才允许再次发起启动。
  started = false;
}

// 所有中心共用一个回调，每个中心执行一次就抵消一个等待名额。
class C_drain : public EventCallback {
  // 保护剩余计数，使不同中心的递减与等待方检查互斥。
  ceph::mutex drain_lock = ceph::make_mutex("C_drain::drain_lock");
  // 最后一次回调通过此条件唤醒发起排空的线程。
  ceph::condition_variable drain_cond;
  // 记录尚未执行本次标记回调的中心数。
  unsigned drain_count;

 public:
  // 投递前一次性计入所有中心，避免先执行的回调过早宣布完成。
  explicit C_drain(size_t c)
      : drain_count(c) {}
  // 回调只确认所在中心已处理到标记位置，无须使用事件编号。
  void do_request(uint64_t id) override {
    // 在同一临界区内完成递减和零值判断。
    std::lock_guard l{drain_lock};
    drain_count--;
    // 只有最后一个中心到达时才通知等待者。
    if (drain_count == 0) drain_cond.notify_all();
  }
  // 等到所有标记执行后，调用者才可销毁栈上的回调对象。
  void wait() {
    std::unique_lock l{drain_lock};
    // 等待时释放锁，醒来重查计数，也能处理通知先于等待的情况。
    drain_cond.wait(l, [this] { return drain_count == 0; });
  }
};

// 在各中心的外部事件队列中插入标记，后续新投递的工作仍可能留在队列中。
void NetworkStack::drain()
{
  ldout(cct, 30) << __func__ << " started." << dendl;
  pthread_t cur = pthread_self();
  // 持池锁完成计数和投递，避免停止线程的操作在投递途中插入。
  pool_spin.lock();
  // 回调对象位于当前调用栈上，必须等所有中心用完才能返回。
  C_drain drain(get_num_worker());
  // 每个工作线程的外部队列各接收同一个标记一次。
  for (Worker* worker : workers) {
    // 在中心所属线程同步等待会阻塞自身标记的执行。
    ceph_assert(cur != worker->center.get_owner());
    // 这里只将回调排入外部队列，执行由目标中心的事件循环负责。
    worker->center.dispatch_event_external(EventCallbackRef(&drain));
  }
  // 先释放池锁再等待，避免排在标记之前的回调因需要池锁而停住。
  pool_spin.unlock();
  // 计数归零只证明标记已执行，不代表对端已确认发送或业务已完成。
  drain.wait();
  ldout(cct, 30) << __func__ << " end." << dendl;
}
