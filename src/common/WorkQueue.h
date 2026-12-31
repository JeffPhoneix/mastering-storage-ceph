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

#ifndef CEPH_WORKQUEUE_H
#define CEPH_WORKQUEUE_H

// Crimson 仅为对象存储接口保留句柄类型，完整线程池在另一分支定义。
#ifdef WITH_CRIMSON
// for ObjectStore.h
struct ThreadPool {
  struct TPHandle {
  };
};

#else

#include <atomic>
#include <list>
#include <set>
#include <string>
#include <vector>

#include "common/ceph_mutex.h"
#include "common/config_obs.h"
#include "common/HeartbeatMap.h"
#include "common/Thread.h"
#include "include/common_fwd.h"
#include "include/Context.h"
#include "common/HBHandle.h"


// 句柄可借用分片池，把续期范围扩展到整个分片。
class ShardedThreadPool;

// 多个异构队列共用一组线程和一把调度锁。
/// Pool of threads that share work submitted to multiple work queues.
class ThreadPool : public md_config_obs_t {
protected:
  // 借用上下文访问配置与心跳表，须覆盖线程运行期。
  CephContext *cct;
  // 池名用于区分日志和心跳记录。
  std::string name;
  // 传给线程创建接口的系统线程名。
  std::string thread_name;
  // 由池名派生，声明在锁之前以供构造使用。
  std::string lockname;
  // 串行保护队列注册、领取、收尾、线程集合和控制计数。
  ceph::mutex _lock;
  // 工作线程等待新任务或池状态改变。
  ceph::condition_variable _cond;
  // 持锁置位后下一轮退出，停池收尾时复位。
  bool _stop;
  // 未配对的暂停次数，非零时禁止新领取。
  int _pause;
  // 正在等待排空的调用数，决定是否需要完成广播。
  int _draining;
  // 暂停与排空调用者在此等待在途量变化。
  ceph::condition_variable _wait_cond;

public:
  // 把工作线程的心跳记录和当前任务时限交给业务代码。
  class TPHandle : public HBHandle {
    // 用线程所属上下文访问心跳表。
    CephContext *cct;
    // 借用线程入口登记的记录，不负责注销。
    ceph::heartbeat_handle_d *hb;
    // 普通超时的相对宽限期。
    ceph::timespan grace;
    // 强制退出的相对宽限期，零表示禁用。
    ceph::timespan suicide_grace;
    // 空指针表示只为当前线程续期。
    ShardedThreadPool *sharded_pool;
  public:
    // 按值保存时限，队列后续修改不会改变已有句柄。
    TPHandle(
      CephContext *cct,
      ceph::heartbeat_handle_d *hb,
      ceph::timespan grace,
      ceph::timespan suicide_grace,
      ShardedThreadPool *sharded_pool = nullptr)
      : cct(cct), hb(hb), grace(grace), suicide_grace(suicide_grace),
        sharded_pool(sharded_pool) {}
    // 仅当候选截止时间足够晚时刷新。
    void reset_tp_timeout() override final;
    // 清除当前线程的两项期限，保留心跳登记。
    void suspend_tp_timeout() override final;
  };
protected:

  // 用统一接口把不同类型的任务交给同一调度循环。
  /// Basic interface to a work queue used by the worker threads.
  struct WorkQueue_ {
    // 记录本次领取来自哪个队列。
    std::string name;
    // 工作线程在池锁外读取的普通超时间隔。
    std::atomic<ceph::timespan> timeout_interval = ceph::timespan::zero();
    // 独立更新的强制退出间隔，两项读取不构成原子快照。
    std::atomic<ceph::timespan> suicide_interval = ceph::timespan::zero();
    // 初始化队列名和两项相对时限，注册由派生队列完成。
    WorkQueue_(std::string n, ceph::timespan ti, ceph::timespan sti)
      : name(std::move(n)), timeout_interval(ti), suicide_interval(sti)
    { }
    // 允许通过公共接口销毁派生对象。
    virtual ~WorkQueue_() {}
    // 停池等待线程退出后持锁调用，剩余项的释放策略由实现决定。
    /// Remove all work items from the queue.
    virtual void _clear() = 0;
    // 排空者持池锁检查是否仍有待取项。
    /// Check whether there is anything to do.
    virtual bool _empty() = 0;
    // 持池锁领取，空指针让调度器继续探查其他队列。
    /// Get the next work item to process.
    virtual void *_void_dequeue() = 0;
    // 释放池锁后并行执行，句柄仅供本次调用使用。
    /** @brief Process the work item.
     * This function will be called several times in parallel
     * and must therefore be thread-safe. */
    virtual void _void_process(void *item, TPHandle &handle) = 0;
    // 重新取得池锁后执行，完成前任务仍计入全池在途量。
    /** @brief Synchronously finish processing a work item.
     * This function is called after _void_process with the global thread pool lock held,
     * so at most one copy will execute simultaneously for a given thread pool.
     * It can be used for non-thread-safe finalization. */
    virtual void _void_process_finish(void *) = 0;
    // 把以秒为单位的普通时限转换成队列时长。
    void set_timeout(time_t ti){
      timeout_interval.store(ceph::make_timespan(ti));
    }
    // 以秒更新强制退出时限，零关闭该期限。
    void set_suicide_timeout(time_t sti){
      suicide_interval.store(ceph::make_timespan(sti));
    }
  };

  // track thread pool size changes
  // 配置目标值，缩容期间可能小于活跃集合大小。
  unsigned _num_threads;
  // 空键表示不向配置系统订阅规模变化。
  std::string _thread_num_option;

  // 配置观察者只订阅本池的线程数选项。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    // 未指定选项时返回空列表。
    if (_thread_num_option.empty()) {
      return {};
    } else {
      return {_thread_num_option};
    }
  }

  // 目标增大时创建线程，减小时唤醒线程自行退出。
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set <std::string> &changed) override;

public:
  // 用两段中转列表把提交类型转换成可并行处理的值。
  /** @brief Templated by-value work queue.
   * Skeleton implementation of a queue that processes items submitted by value.
   * This is useful if the items are single primitive values or very small objects
   * (a few bytes). The queue will automatically add itself to the thread pool on
   * construction and remove itself on destruction. */
  template<typename T, typename U = T>
  class WorkQueueVal : public WorkQueue_ {
    // 保护两个中转列表，锁外业务阶段也会访问它们。
    ceph::mutex _lock = ceph::make_mutex("WorkQueueVal::_lock");
    // 借用已注册的线程池，池须晚于队列销毁。
    ThreadPool *pool;
    // 已从业务队列取出、尚未被执行线程认领的值。
    std::list<U> to_process;
    // 按处理结束后的入列顺序等待串行收尾。
    std::list<U> to_finish;
    // 派生类在池锁下接收普通提交。
    virtual void _enqueue(T) = 0;
    // 派生类决定如何把优先项放到待取队列头部。
    virtual void _enqueue_front(T) = 0;
    // 判定业务队列是否还有待转移的值。
    bool _empty() override = 0;
    // 从非空业务队列取出一个处理值。
    virtual U _dequeue() = 0;
    // 可选收尾钩子由池锁串行保护。
    virtual void _process_finish(U) {}

    // 把有类型的值放进中转列表，只向调度器返回成功标志。
    void *_void_dequeue() override {
      {
	// 持池锁再取列表锁，与锁外领取者互斥。
	std::lock_guard l(_lock);
	// 空队列不调用要求有值的出队接口。
	if (_empty())
	  return 0;
	// 将取出的值保存到锁外处理阶段仍能访问的位置。
	U u = _dequeue();
	to_process.push_back(u);
      }
      // 非空哨兵只占一个调度名额，不能解引用。
      return ((void*)1); // Not used
    }
    // 从共享列表认领一项，执行者可能与最初取出该值的线程不同。
    void _void_process(void *, TPHandle &handle) override {
      _lock.lock();
      // 每次成功出队都应对应一个待认领值。
      ceph_assert(!to_process.empty());
      U u = to_process.front();
      to_process.pop_front();
      // 调用业务前放开列表锁，允许其他线程并行领取。
      _lock.unlock();

      // 派生类可借句柄为耗时操作续期。
      _process(u, handle);

      // 重新持锁发布已处理值，供后续收尾线程领取。
      _lock.lock();
      to_finish.push_back(u);
      _lock.unlock();
    }

    // 持池锁取一项已完成值，按中转顺序执行收尾。
    void _void_process_finish(void *) override {
      _lock.lock();
      ceph_assert(!to_finish.empty());
      U u = to_finish.front();
      to_finish.pop_front();
      // 释放中转锁后再调用钩子，此时仍持有池锁。
      _lock.unlock();

      _process_finish(u);
    }

    // 默认不清理派生类的待取容器，停池前须安排其处置。
    void _clear() override {}

  public:
    // 初始化中转队列后向指定池登记。
    WorkQueueVal(std::string n,
		 ceph::timespan ti,
		 ceph::timespan sti,
		 ThreadPool *p)
      : WorkQueue_(std::move(n), ti, sti), pool(p) {
      pool->add_work_queue(this);
    }
    // 析构时退出轮询，调用方须先确保没有线程仍在处理本队列。
    ~WorkQueueVal() override {
      pool->remove_work_queue(this);
    }
    // 在池锁内追加值，发布后通知一个等待线程。
    void queue(T item) {
      std::lock_guard l(pool->_lock);
      _enqueue(item);
      pool->_cond.notify_one();
    }
    // 持池锁优先插入并唤醒一个线程，已领取的任务不会被抢占。
    void queue_front(T item) {
      std::lock_guard l(pool->_lock);
      _enqueue_front(item);
      pool->_cond.notify_one();
    }
    // 等待本队列无待取项且全池在途量归零。
    void drain() {
      pool->drain(this);
    }
  protected:
    // 允许派生类在池锁下操作自己的待取容器。
    void lock() {
      pool->lock();
    }
    // 结束与调度器互斥的容器操作。
    void unlock() {
      pool->unlock();
    }
    // 派生业务在池锁和中转锁之外处理一个值。
    virtual void _process(U u, TPHandle &) = 0;
  };

  // 直接传递任务指针，分配和释放约定由具体队列定义。
  /** @brief Template by-pointer work queue.
   * Skeleton implementation of a queue that processes items of a given type submitted as pointers.
   * This is useful when the work item are large or include dynamically allocated memory. The queue
   * will automatically add itself to the thread pool on construction and remove itself on
   * destruction. */
  template<class T>
  class WorkQueue : public WorkQueue_ {
    // 借用所属池访问调度锁与唤醒条件。
    ThreadPool *pool;
    
    // 返回值原样交给提交方，由派生实现定义是否接纳。
    /// Add a work item to the queue.
    virtual bool _enqueue(T *) = 0;
    // 按地址移除待取项，具体实现可能不支持撤回。
    /// Dequeue a previously submitted work item.
    virtual void _dequeue(T *) = 0;
    // 返回可执行指针，空指针表示没有可交付的任务。
    /// Dequeue a work item and return the original submitted pointer.
    virtual T *_dequeue() = 0;
    // 默认不回收指针，映射队列等实现可在这里删除任务。
    virtual void _process_finish(T *) {}

    // implementation of virtual methods from WorkQueue_
    // 擦除指针类型，保留原地址和空值语义。
    void *_void_dequeue() override {
      return (void *)_dequeue();
    }
    // 还原提交类型后在锁外调用业务代码。
    void _void_process(void *p, TPHandle &handle) override {
      _process(static_cast<T *>(p), handle);
    }
    // 在池锁内把原地址交给对应的收尾钩子。
    void _void_process_finish(void *p) override {
      _process_finish(static_cast<T *>(p));
    }

  protected:
    // 多个工作线程可同时处理不同任务。
    /// Process a work item. Called from the worker threads.
    virtual void _process(T *t, TPHandle &) = 0;

  public:
    // 保存所属池并把本队列加入轮询表。
    WorkQueue(std::string n,
	      ceph::timespan ti, ceph::timespan sti,
	      ThreadPool* p)
      : WorkQueue_(std::move(n), ti, sti), pool(p) {
      pool->add_work_queue(this);
    }
    // 注销阻止新的领取，无法取消已在锁外运行的调用。
    ~WorkQueue() override {
      pool->remove_work_queue(this);
    }
    
    // 同步返回入队结果，业务执行另由线程池安排。
    bool queue(T *item) {
      // 与工作线程取队首共用池锁。
      pool->_lock.lock();
      bool r = _enqueue(item);
      // 无论派生类返回何值都发通知，醒来后仍须检查队列。
      pool->_cond.notify_one();
      pool->_lock.unlock();
      return r;
    }
    // 持池锁请求派生队列按地址撤回任务。
    void dequeue(T *item) {
      pool->_lock.lock();
      _dequeue(item);
      pool->_lock.unlock();
    }
    // 持池锁清理待取项，不等待已取出的任务。
    void clear() {
      pool->_lock.lock();
      _clear();
      pool->_lock.unlock();
    }

    // 为需要组合多个队列操作的调用方取得池锁。
    void lock() {
      pool->lock();
    }
    // 结束组合操作，允许工作线程重新取队首。
    void unlock() {
      pool->unlock();
    }
    // 未持锁入口由池自行加锁再广播。
    /// wake up the thread pool (without lock held)
    void wake() {
      pool->wake();
    }
    // 已持锁入口直接广播，避免重复取得非递归锁。
    /// wake up the thread pool (with lock already held)
    void _wake() {
      pool->_wake();
    }
    // 接管调用方已有的池锁，等待返回时由局部锁对象释放。
    void _wait() {
      pool->_wait();
    }
    // 通过池级计数等待本队列排空。
    void drain() {
      pool->drain(this);
    }

  };

  // 自带先进先出容器和队列级在途计数，供回调队列复用。
  template<typename T>
  class PointerWQ : public WorkQueue_ {
  public:
    // 注销后核对所有已领取项均已结算。
    ~PointerWQ() override {
      m_pool->remove_work_queue(this);
      ceph_assert(m_processing == 0);
    }
    // 本队列已空闲时可直接返回，避免等待无关队列。
    void drain() {
      {
        // if this queue is empty and not processing, don't wait for other
        // queues to finish processing
        // 在同一临界区同时观察待取列表和在途数。
        std::lock_guard l(m_pool->_lock);
        if (m_processing == 0 && m_items.empty()) {
          return;
        }
      }
      // 放锁后进入池级等待，慢路径也受其他队列在途量影响。
      m_pool->drain(this);
    }
    // 提交非空任务指针，空值会被调度器当作无任务。
    void queue(T *item) {
      std::lock_guard l(m_pool->_lock);
      // 持锁追加后再通知，消费者醒来即可检查列表。
      m_items.push_back(item);
      m_pool->_cond.notify_one();
    }
    // 只查询待取列表，已领取项不影响结果。
    bool empty() {
      std::lock_guard l(m_pool->_lock);
      return _empty();
    }
  protected:
    // 初始化时暂不注册，派生类准备好后再公开给线程池。
    PointerWQ(std::string n,
	      ceph::timespan ti, ceph::timespan sti,
	      ThreadPool* p)
      : WorkQueue_(std::move(n), ti, sti), m_pool(p), m_processing(0) {
    }
    // 将已构造好的队列加入池的轮询表。
    void register_work_queue() {
      m_pool->add_work_queue(this);
    }
    // 仅清除列表节点，不删除所指对象或调用回调。
    void _clear() override {
      ceph_assert(ceph_mutex_is_locked(m_pool->_lock));
      m_items.clear();
    }
    // 调用者须持池锁才能直接检查列表。
    bool _empty() override {
      ceph_assert(ceph_mutex_is_locked(m_pool->_lock));
      return m_items.empty();
    }
    // 持池锁将队首从待取状态转为在途状态。
    void *_void_dequeue() override {
      ceph_assert(ceph_mutex_is_locked(m_pool->_lock));
      // 空列表不增加计数，允许继续轮询其他队列。
      if (m_items.empty()) {
        return NULL;
      }

      // 先登记领取，再摘下指针，把处理责任交给工作线程。
      ++m_processing;
      T *item = m_items.front();
      m_items.pop_front();
      return item;
    }
    // 只转交任务地址，此适配层不向派生类传递心跳句柄。
    void _void_process(void *item, ThreadPool::TPHandle &handle) override {
      process(reinterpret_cast<T *>(item));
    }
    // 仅结算在途数，避免解引用可能已经自毁的回调。
    void _void_process_finish(void *item) override {
      ceph_assert(ceph_mutex_is_locked(m_pool->_lock));
      // 每次完成都须配对一次成功领取。
      ceph_assert(m_processing > 0);
      --m_processing;
    }

    // 由派生类决定如何消费和释放指针。
    virtual void process(T *item) = 0;
    // 为自行结算的调用路径取得池锁并扣除一项。
    void process_finish() {
      std::lock_guard locker(m_pool->_lock);
      _void_process_finish(nullptr);
    }

    // 持池锁查看队首，空时返回空指针且不改变计数。
    T *front() {
      ceph_assert(ceph_mutex_is_locked(m_pool->_lock));
      if (m_items.empty()) {
        return NULL;
      }
      return m_items.front();
    }
    // 在同一把锁下撤销在途登记并放回队首，优先重试。
    void requeue_front(T *item) {
      std::lock_guard pool_locker(m_pool->_lock);
      _void_process_finish(nullptr);
      m_items.push_front(item);
    }
    // 撤销在途登记后排到队尾，让已有任务先执行。
    void requeue_back(T *item) {
      std::lock_guard pool_locker(m_pool->_lock);
      _void_process_finish(nullptr);
      m_items.push_back(item);
    }
    // 重新入队本身没有通知，需要唤醒时单独调用。
    void signal() {
      std::lock_guard pool_locker(m_pool->_lock);
      m_pool->_cond.notify_one();
    }
    // 暴露与出队和计数共用的锁，供派生类组合操作。
    ceph::mutex &get_pool_lock() {
      return m_pool->_lock;
    }
  private:
    // 所属池管理线程，队列只保留访问指针。
    ThreadPool *m_pool;
    // 由池锁保护的待取指针序列。
    std::list<T *> m_items;
    // 本队列成功领取后尚未结算的项数。
    uint32_t m_processing;
  };
protected:
  // 保存已注册队列的借用指针，注销时按原顺序压紧。
  std::vector<WorkQueue_*> work_queues;
  // 全池共用的下次探查位置，使用前按队列数回绕。
  int next_work_queue = 0;
 

  // threads
  // 把系统线程入口接到普通池的轮询循环。
  struct WorkThread : public Thread {
    // 线程运行期间所属池必须存活。
    ThreadPool *pool;
    // cppcheck-suppress noExplicitConstructor
    WorkThread(ThreadPool *p) : pool(p) {}
    // 传递自身地址，使缩容时能从活跃集合移除准确对象。
    void *entry() override {
      pool->worker(this);
      return 0;
    }
  };
  
  // 已登记且尚未转入缩容回收表的线程。
  std::set<WorkThread*> _threads;
  // 已退出调度、等待其他线程执行连接和销毁的对象。
  std::list<WorkThread*> _old_threads;  ///< need to be joined
  // 全池已领取但尚未完成串行收尾的任务数。
  int processing;

  // 持池锁补足目标规模。
  void start_threads();
  // 持池锁回收缩容留下的线程对象。
  void join_old_threads();
  // 每个工作线程运行此循环直到停止或被缩减。
  virtual void worker(WorkThread *wt);

public:
  // 可选配置键允许启动后动态调整初始线程数。
  ThreadPool(CephContext *cct_, std::string nm, std::string tn, int n, const char *option = NULL);
  // 调用方必须先停止线程再析构池。
  ~ThreadPool() override;

  // 返回持锁读取的目标数，缩容尚未结束时与实际线程数有差异。
  /// return number of threads currently running
  int get_num_threads() {
    std::lock_guard l(_lock);
    return _num_threads;
  }
  
  // 持锁追加借用指针，队列寿命由注册方管理。
  /// assign a work queue to this thread pool
  void add_work_queue(WorkQueue_* wq) {
    std::lock_guard l(_lock);
    work_queues.push_back(wq);
  }
  // 仅允许移除已登记的队列，调用本身不会等待锁外处理。
  /// remove a work queue from this thread pool
  void remove_work_queue(WorkQueue_* wq) {
    std::lock_guard l(_lock);
    unsigned i = 0;
    // 查找没有越界兜底，重复注销违反接口前提。
    while (work_queues[i] != wq)
      i++;
    // 后继项依次前移，保持其余队列的相对顺序。
    for (i++; i < work_queues.size(); i++) 
      work_queues[i-1] = work_queues[i];
    ceph_assert(i == work_queues.size());
    // 缩短轮询表，下一次探查时再修正游标。
    work_queues.resize(i-1);
  }

  // 与工作线程串行访问调度状态。
  /// take thread pool lock
  void lock() {
    _lock.lock();
  }
  // 让后续入队和调度操作重新取得池锁。
  /// release thread pool lock
  void unlock() {
    _lock.unlock();
  }

  // 接管调用者已持有的池锁，局部对象析构时会解锁。
  /// wait for a kick on this thread pool
  void wait(ceph::condition_variable &c) {
    std::unique_lock l(_lock, std::adopt_lock);
    c.wait(l);
  }

  // 持锁调用时直接唤醒所有等待工作的线程。
  /// wake up a waiter (with lock already held)
  void _wake() {
    _cond.notify_all();
  }
  // 未持锁时先与检查队列并休眠的路径互斥。
  /// wake up a waiter (without lock held)
  void wake() {
    std::lock_guard l(_lock);
    _cond.notify_all();
  }
  // 接管已有池锁等待内部通知，函数退出时释放锁。
  void _wait() {
    std::unique_lock l(_lock, std::adopt_lock);
    _cond.wait(l);
  }

  // 启用配置监听并创建初始线程。
  /// start thread pool thread
  void start();
  // 先等待线程退出再清理队列，当前实现未使用清理开关。
  /// stop thread pool thread
  void stop(bool clear_after=true);
  // 阻止新领取并等待在途量归零。
  /// pause thread pool (if it not already paused)
  void pause();
  // 增加暂停层数但不等待已有任务结束。
  /// pause initiation of new work
  void pause_new();
  // 每次恢复只抵消一层暂停。
  /// resume work in thread pool.  must match each pause() call 1:1 to resume.
  void unpause();
  // 即使传入队列也要等待全池在途量归零。
  /** @brief Wait until work completes.
   * If the parameter is NULL, blocks until all threads are idle.
   * If it is not NULL, blocks until the given work queue does not have
   * any items left to process. */
  void drain(WorkQueue_* wq = 0);
};

// 把需要心跳句柄的回调交给按值队列，传递的值是指针。
class GenContextWQ :
  public ThreadPool::WorkQueueVal<GenContext<ThreadPool::TPHandle&>*> {
  // 在池锁内维护尚未转入处理列表的回调。
  std::list<GenContext<ThreadPool::TPHandle&>*> _queue;
public:
  // 强制退出间隔取普通时限的十倍。
  GenContextWQ(const std::string &name, ceph::timespan ti, ThreadPool *tp)
    : ThreadPool::WorkQueueVal<
      GenContext<ThreadPool::TPHandle&>*>(name, ti, ti*10, tp) {}
  
  // 普通回调追加到末尾。
  void _enqueue(GenContext<ThreadPool::TPHandle&> *c) override {
    _queue.push_back(c);
  }
  // 优先回调放在尚未领取的任务之前。
  void _enqueue_front(GenContext<ThreadPool::TPHandle&> *c) override {
    _queue.push_front(c);
  }
  // 仅报告业务列表，已转移项另由池计数跟踪。
  bool _empty() override {
    return _queue.empty();
  }
  // 从非空列表摘下首个回调并转交其地址。
  GenContext<ThreadPool::TPHandle&> *_dequeue() override {
    ceph_assert(!_queue.empty());
    GenContext<ThreadPool::TPHandle&> *c = _queue.front();
    _queue.pop_front();
    return c;
  }
  // 将本轮句柄传给回调，完成后回调对象会自行销毁。
  void _process(GenContext<ThreadPool::TPHandle&> *c,
		ThreadPool::TPHandle &tp) override {
    c->complete(tp);
  }
};

// 把普通完成通知转换为一次带心跳句柄的异步提交。
class C_QueueInWQ : public Context {
  // 目标队列须存活到上游完成。
  GenContextWQ *wq;
  // 保存待转交的下一阶段回调。
  GenContext<ThreadPool::TPHandle&> *c;
public:
  // 同时绑定投递目标与后继任务。
  C_QueueInWQ(GenContextWQ *wq, GenContext<ThreadPool::TPHandle &> *c)
    : wq(wq), c(c) {}
  // 忽略上游整数结果，只把后继任务排入队列。
  void finish(int) override {
    wq->queue(c);
  }
};

// 把整数完成结果连同回调交给普通线程池。
/// Work queue that asynchronously completes contexts (executes callbacks).
/// @see Finisher
class ContextWQ : public ThreadPool::PointerWQ<Context> {
public:
  // 禁用强制退出期限，成员就绪后才注册队列。
  ContextWQ(const std::string &name, ceph::timespan ti, ThreadPool *tp)
    : ThreadPool::PointerWQ<Context>(name, ti, ceph::timespan::zero(), tp) {
    this->register_work_queue();
  }

  // 先保存非零结果，再发布回调指针。
  void queue(Context *ctx, int result = 0) {
    // 零结果由消费端默认补齐，无需占用结果表。
    if (result != 0) {
      // 结果表锁在取得池锁前释放，避免和清理路径形成反向锁序。
      std::lock_guard locker(m_lock);
      m_context_results[ctx] = result;
    }
    // 到这里仅完成提交，实际回调由工作线程执行。
    ThreadPool::PointerWQ<Context>::queue(ctx);
  }
protected:
  // 停池时先清除待取指针，再清空对应的非零结果。
  void _clear() override {
    ThreadPool::PointerWQ<Context>::_clear();

    std::lock_guard locker(m_lock);
    m_context_results.clear();
  }

  // 在池锁外取走结果并执行一次回调。
  void process(Context *ctx) override {
    int result = 0;
    {
      std::lock_guard locker(m_lock);
      // 未命中时保留默认成功码。
      auto it = m_context_results.find(ctx);
      if (it != m_context_results.end()) {
        result = it->second;
        // 调用前移除映射，避免指针释放后留下旧结果。
        m_context_results.erase(it);
      }
    }
    // 已释放结果表锁，默认完成实现会执行回调并删除自身。
    ctx->complete(result);
  }
private:
  // 单独保护生产者和锁外消费线程共享的结果表。
  ceph::mutex m_lock = ceph::make_mutex("ContextWQ::m_lock");
  // 以回调地址为键，同一地址的重复提交无法区分两次结果。
  std::unordered_map<Context*, int> m_context_results;
};

// 固定线程到分片的映射，调度和等待由绑定的队列实现。
class ShardedThreadPool {

  // 借用上下文读取休眠配置并管理心跳。
  CephContext *cct;
  // 识别池日志及心跳记录的名称。
  std::string name;
  // 创建各分片线程使用的系统名称。
  std::string thread_name;
  // 供控制锁登记依赖的名称。
  std::string lockname;
  // 保护心跳索引和暂停、排空的到达计数。
  ceph::mutex shardedpool_lock;
  // 已到达的工作线程等待控制方解除请求。
  ceph::condition_variable shardedpool_cond;
  // 控制方等待各工作线程报告到达。
  ceph::condition_variable wait_cond;
  // 暂停与排空必须等到的线程总数。
  const uint32_t num_threads;
  // 非零分片总数，同时用作同分片线程编号的步长。
  const uint32_t num_shards;
  // 从心跳句柄反查发起续期的线程号。
  std::map<heartbeat_handle_d *,uint32_t> hb_to_thread_index;
  // 正向索引用于跳过尚未注册或已退出的同伴。
  std::map<uint32_t,heartbeat_handle_d *> thread_index_to_hb;

  // 线程在循环入口读取的退出请求。
  std::atomic<bool> stop_threads = { false };
  // 布尔暂停请求不记录嵌套层数。
  std::atomic<bool> pause_threads = { false };
  // 置位后线程按各自的分片判空规则决定是否等待。
  std::atomic<bool> drain_threads = { false };

  // 当前已进入暂停区的线程数。
  uint32_t num_paused;
  // 已通过判空并留在排空等待区的线程数。
  uint32_t num_drained;

public:

  // 分片队列负责实际的取任务、休眠和解除休眠。
  class BaseShardedWQ {
  
  public:
    // 按轮次读取的普通心跳宽限期。
    std::atomic<ceph::timespan> timeout_interval = ceph::timespan::zero();
    // 强制退出宽限期，零表示禁用。
    std::atomic<ceph::timespan> suicide_interval = ceph::timespan::zero();
    // 以传入的两个时长初始化独立的原子字段。
    BaseShardedWQ(ceph::timespan ti, ceph::timespan sti)
      :timeout_interval(ti), suicide_interval(sti) {}
    // 支持通过分片队列接口析构具体对象。
    virtual ~BaseShardedWQ() {}

    // 固定线程号和分片号，借用当前线程的心跳执行一轮。
    virtual void _process(uint32_t thread_index,
                          uint32_t shard_index,
                          ceph::heartbeat_handle_d *hb ) = 0;
    // 使队列内部等待者返回池循环检查控制标志。
    virtual void return_waiting_threads() = 0;
    // 恢复空队列的正常阻塞行为。
    virtual void stop_return_waiting_threads() = 0;
    // 允许同一分片中的不同线程承担不同的判空职责。
    virtual bool is_shard_empty(uint32_t thread_index,
                                uint32_t shard_index) = 0;
    // 以秒更新下一轮使用的普通超时。
    void set_timeout(time_t ti) {
      timeout_interval.store(ceph::make_timespan(ti));
    }
    // 以秒更新强制退出超时，零可关闭该期限。
    void set_suicide_timeout(time_t sti) {
      suicide_interval.store(ceph::make_timespan(sti));
    }
  };

  // 用移动语义把任务交给具体分片调度器。
  template <typename T>
  class ShardedWQ: public BaseShardedWQ {
  
    // 借用池指针发起全池排空。
    ShardedThreadPool* sharded_pool;

  protected:
    // 由派生类选择目标分片并负责通知。
    virtual void _enqueue(T&&) = 0;
    // 由派生类定义优先重排的具体位置。
    virtual void _enqueue_front(T&&) = 0;


  public:
    // 构造时把自身设置为池唯一使用的队列。
    ShardedWQ(ceph::timespan ti,
	      ceph::timespan sti, ShardedThreadPool* tp)
      : BaseShardedWQ(ti, sti), sharded_pool(tp) {
      tp->set_wq(this);
    }
    // 析构不解除绑定，必须事先停止访问该队列的线程。
    ~ShardedWQ() override {}

    // 转交普通任务，是否接收由具体实现决定。
    void queue(T&& item) {
      _enqueue(std::move(item));
    }
    // 将优先任务移交派生实现，池不另存副本。
    void queue_front(T&& item) {
      _enqueue_front(std::move(item));
    }
    // 排空涵盖该池的全部分片。
    void drain() {
      sharded_pool->drain();
    }
    
  };

private:

  // 非拥有指针，启动线程前必须完成绑定。
  BaseShardedWQ* wq;
  // threads
  // 线程包装对象保存启动时确定的两个编号。
  struct WorkThreadSharded : public Thread {
    // 线程入口借用所属池访问控制状态。
    ShardedThreadPool *pool;
    // 全池唯一的线程序号。
    const uint32_t thread_index;
    // 按线程号取模得到的服务分片号。
    const uint32_t shard_index;
    // 创建时固定归属，后续执行期间不重新选片。
    WorkThreadSharded(ShardedThreadPool *p, uint32_t pthread_index, uint32_t pshard_index): pool(p),
      thread_index(pthread_index),
      shard_index(pshard_index) {}
    // 把线程和分片编号一同交给工作循环。
    void *entry() override {
      pool->shardedthreadpool_worker(thread_index, shard_index);
      return 0;
    }
  };

  // 池拥有这些线程对象，停止时逐个等待并销毁。
  std::vector<WorkThreadSharded*> threads_shardedpool;
  // 按固定规模创建线程并分配分片。
  void start_threads();
  // 在线程入口与退出之间维护心跳登记和控制状态。
  void shardedthreadpool_worker(uint32_t thread_index, uint32_t shard_index);
  // 启动前绑定队列，运行期间不提供同步替换机制。
  void set_wq(BaseShardedWQ* swq) {
    wq = swq;
  }



public:

  // 分别指定线程数与分片数，多个线程可以服务同一分片。
  ShardedThreadPool(CephContext *cct_, std::string nm, std::string tn, uint32_t pnum_threads, uint32_t pnum_shards);

  // 空析构函数不会替调用者停止线程。
  ~ShardedThreadPool(){};

  // 为已登记且同属一个分片的线程刷新心跳。
  void reset_tp_timeout(heartbeat_handle_d *hb,
                        ceph::timespan grace,
                        ceph::timespan suicide_grace);

  // 启动前需已绑定可用队列。
  /// start thread pool thread
  void start();
  // 请求队列放回等待者并回收所有工作线程。
  /// stop thread pool thread
  void stop();
  // 等到每个线程都进入暂停区才返回。
  /// pause thread pool (if it not already paused)
  void pause();
  // 仅发布暂停请求并唤回队列内部等待者。
  /// pause initiation of new work
  void pause_new();
  // 清除布尔暂停标志并恢复分片内部等待。
  /// resume work in thread pool.  must match each pause() call 1:1 to resume.
  void unpause();
  // 等所有线程通过判空后自动恢复调度。
  /// wait for all work to complete
  void drain();

};

#endif

#endif
