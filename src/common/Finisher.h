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

#ifndef CEPH_FINISHER_H
#define CEPH_FINISHER_H

#include <atomic>
#include <future>
#include <list>
#include <mutex>
#include <string>
#include <vector>

#include "include/Context.h"
#include "common/Thread.h"
#include "common/ceph_mutex.h"

namespace TOPNSPC::common { class PerfCounters; }

/// Finisher queue length performance counter ID.
enum {
  l_finisher_first = 997082,
  l_finisher_queue_len,
  l_finisher_complete_lat,
  l_finisher_last
};

/** @brief Asynchronous cleanup class.
 * Finisher asynchronously completes Contexts, which are simple classes
 * representing callbacks, in a dedicated worker thread. Enqueuing
 * contexts to complete is thread-safe.
 */
// 多个提交方共用一个工作线程，提交返回时回调可能尚未开始。
class Finisher {
  // 借用服务上下文，命名实例析构时仍需访问它。
  CephContext *const cct;
  // 保护待取队列、运行标志及停止和排空协议。
  ceph::mutex finisher_lock; ///< Protects access to queues and finisher_running.
  // 新工作和停止请求共用唤醒工作线程的条件变量。
  ceph::condition_variable finisher_cond; ///< Signaled when there is something to process.
  // 排空方在此等待最后一批回调执行完毕。
  ceph::condition_variable finisher_empty_cond; ///< Signaled when the finisher has nothing more to process.
  // 由停止方置位，退出循环后清零。
  bool         finisher_stop = false; ///< Set when the finisher should stop.
  // 队列已被取空时仍用此位表示还有批次在执行。
  bool         finisher_running = false; ///< True when the finisher is currently executing contexts.
  // 表示需要空闲广播，不是等待线程的计数。
  bool	       finisher_empty_wait = false; ///< True mean someone wait finisher empty.
  // 启动时记录系统线程号，退出时不清零。
  std::atomic<pid_t> finisher_tid{0}; ///< TID of the finisher worker thread, set on startup
  // 工作线程写入线程号后兑现本轮启动通知。
  std::promise<void> tid_promise; ///< Fulfilled by the worker thread once it has started.
  // 与本轮承诺配对，重新启动会替换此对象的共享状态。
  std::future<void>  started_future; ///< Becomes ready when the finisher thread is running; use on_started() to observe.

  /// Queue for contexts for which complete(0) will be called.
  // 每项保存回调和实际传给它的结果，单项提交可指定非零值。
  std::vector<std::pair<Context*,int>> finisher_queue;
  // 工作线程独占当前批次，执行时不占用提交锁。
  std::vector<std::pair<Context*,int>> in_progress_queue;

  // 保存传给底层线程创建接口的名称。
  const std::string thread_name;

  /// Performance counter for the finisher's queue length.
  /// Only active for named finishers.
  TOPNSPC::common::PerfCounters *logger = nullptr;

  // 取批、解锁执行和空闲通知都在此入口完成。
  void *finisher_thread_entry();

  // 将通用线程入口适配到所属队列的处理循环。
  struct FinisherThread : public Thread {
    // 反向借用外层实例，退出前外层对象必须存活。
    Finisher *fin;
    // 构造只绑定队列，稍后由外层显式启动。
    explicit FinisherThread(Finisher *f) : fin(f) {}
    // 在新线程上运行队列循环并返回线程退出值。
    void* entry() override { return fin->finisher_thread_entry(); }
  } finisher_thread;

  void LoggerInc(int idx, uint64_t v = 1);

 public:
  /// Add a context to complete, optionally specifying a parameter for the complete function.
  // 接管一次完成责任，调用方不能再自行完成该指针。
  void queue(Context *c, int r = 0) {
    {
      // 在同一临界区判断唤醒需求并追加任务。
      const std::lock_guard l{finisher_lock};
      // 仅空队列且没有在执行的批次时需要主动唤醒。
      const bool should_notify = finisher_queue.empty() && !finisher_running;
      // 将结果码与指针一同保存，避免统一按成功交付。
      finisher_queue.push_back(std::make_pair(c, r));
      // 已在运行的线程会主动复查队列。
      if (should_notify) {
	finisher_cond.notify_one();
      }
    }

    LoggerInc(l_finisher_queue_len);
  }

  // TODO use C++20 concept checks instead of SFINAE
  // 批量接管可遍历容器中的回调，全部按零结果交付。
  template<typename T>
  auto queue(T &ls) -> decltype(std::distance(ls.begin(), ls.end()), void()) {
    {
      // 持锁追加整批任务，防止其他提交穿插在批内。
      const std::lock_guard l{finisher_lock};
      // 以追加前的空闲状态决定整批是否需要一次通知。
      const bool should_notify = finisher_queue.empty() && !finisher_running;
      // 保持源容器遍历顺序，逐项登记默认成功值。
      for (Context *i : ls) {
	finisher_queue.push_back(std::make_pair(i, 0));
      }
      // 一次唤醒足以让唯一消费者处理本批。
      if (should_notify) {
	finisher_cond.notify_one();
      }
    }
    LoggerInc(l_finisher_queue_len, ls.size());
    // 清空来源容器，指针的完成责任已转到队列。
    ls.clear();
  }

  /// Start the worker thread.
  // 创建工作线程，返回时线程号未必已经发布。
  void start();
  // 启动后等待此对象就绪可确认工作线程已写入线程号。
  std::future<void>& on_started() { return started_future; }

  /** @brief Stop the worker thread.
   *
   * Does not wait until all outstanding contexts are completed.
   * To ensure that everything finishes, you should first shut down
   * all sources that can add contexts to this finisher and call
   * wait_for_empty() before calling stop(). */
  // 请求退出并汇合线程，调用者须提前安排需要的排空。
  void stop();

  /** @brief Blocks until the finisher has nothing left to process.
   * This function will also return when a concurrent call to stop()
   * finishes, but this class should never be used in this way. */
  // 在生产者停止后等待待取队列和当前批次都为空。
  void wait_for_empty();

  // 只检查待取队列，不能据此释放回调依赖的资源。
  bool is_empty();
  // 返回最近一次启动写入的线程号，不能用它判断线程存活。
  pid_t get_tid() const { return finisher_tid; }

  // 返回借用名称的视图，不能超过实例寿命。
  std::string_view get_thread_name() const noexcept {
    return thread_name;
  }

  /// Construct an anonymous Finisher.
  /// Anonymous finishers do not log their queue length.
  // 使用默认线程名构造，尚不创建系统线程。
  explicit Finisher(CephContext *cct_);

  /// Construct a named Finisher that logs its queue length.
  // 队列名称与系统线程名可分开指定。
  Finisher(CephContext *cct_, std::string_view name, std::string &&tn);
  // 不隐式停止线程，销毁前由拥有者完成汇合。
  ~Finisher();
};

/// Context that is completed asynchronously on the supplied finisher.
// 把当前线程收到的完成结果转交指定工作线程。
class C_OnFinisher : public Context {
  // 尚未入队时由包装对象负责释放内层回调。
  Context *con;
  // 借用目标队列，至少须存活到转交完成。
  Finisher *fin;
public:
  // 队列和待交付回调都必须在构造时提供。
  C_OnFinisher(Context *c, Finisher *f) : con(c), fin(f) {
    ceph_assert(fin != NULL);
    ceph_assert(con != NULL);
  }

  // 包装对象被提前丢弃时回收仍由自己持有的回调。
  ~C_OnFinisher() override {
    // 已经入队则由执行线程完成，避免二次删除。
    if (con != nullptr) {
      delete con;
      con = nullptr;
    }
  }

  // 保留原结果码，只改变内层回调的执行线程。
  void finish(int r) override {
    // 提交后内层对象可能立即被工作线程销毁。
    fin->queue(con, r);
    // 清除本地所有权标志，使包装对象析构时跳过删除。
    con = nullptr;
  }
};

// 供分片工作线程批量接收回调，由外部循环负责执行。
class ContextQueue {
  // 暂存尚未被消费者整批取走的回调指针。
  std::list<Context *> q;
  // 内部锁只保护链表操作，不跨越外部唤醒过程。
  std::mutex q_mutex;
  // 借用消费者检查等待条件时使用的互斥量。
  ceph::mutex& mutex;
  // 通过外部条件变量唤醒也在等待其他事件的工作线程。
  ceph::condition_variable& cond;
  // 原子发布空闲快照，允许消费者不取链表锁就检查等待条件。
  std::atomic_bool q_empty = true;
public:
  // 绑定分片已有的等待设施，不另建专用线程。
  ContextQueue(ceph::mutex& mut,
	       ceph::condition_variable& con)
    : mutex(mut), cond(con) {}

  // 把调用者的整批回调接在已有工作之后。
  void queue(std::list<Context *>& ls) {
    bool was_empty = false;
    {
      // 在内部锁下判断原队列是否为空并更新快照。
      std::scoped_lock l(q_mutex);
      // 空队列可直接交换链表，记录稍后需要通知。
      if (q.empty()) {
	q.swap(ls);
	was_empty = true;
      } else {
	// 已有积压时只追加指针，保持旧任务在前。
	q.insert(q.end(), ls.begin(), ls.end());
      }
      // 按实际内容发布状态，传入空列表也不会伪造待办工作。
      q_empty = q.empty();
    }

    // 原队列为空时才需要提醒可能已睡眠的消费者。
    if (was_empty) {
      // 释放内部锁后再取外部锁，与消费者检查条件和睡眠衔接。
      std::scoped_lock l{mutex};
      // 广播让符合分片消费条件的线程有机会取走任务。
      cond.notify_all();
    }

    // 追加路径仍保留来源节点，此处统一清空。
    ls.clear();
  }

  // 用当前批次替换输出列表，调用方应先处理其中原有的回调。
  void move_to(std::list<Context *>& ls) {
    // 只清理列表节点，不替调用者完成旧指针。
    ls.clear();
    // 与并发提交串行交换，确保每批仅被取走一次。
    std::scoped_lock l(q_mutex);
    // 有待办工作才交换到已清空的目标容器。
    if (!q.empty()) {
      q.swap(ls);
    }
    // 在允许下一次追加之前发布队列已空。
    q_empty = true;
  }

  // 读取最近一次发布的快照，取批时仍需内部锁。
  bool empty() {
    return q_empty;
  }
};

#endif
