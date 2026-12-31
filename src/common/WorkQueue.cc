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

#include "WorkQueue.h"
#include "include/compat.h"
#include "common/errno.h"
#include "common/ceph_time.h"

#include <sstream>

#define dout_subsys ceph_subsys_tp
#undef dout_prefix
#define dout_prefix *_dout << name << " "

// 构造时记录初始目标规模，实际线程在启动时创建。
ThreadPool::ThreadPool(CephContext *cct_, std::string nm, std::string tn, int n, const char *option)
  : cct(cct_), name(std::move(nm)), thread_name(std::move(tn)),
    // 先生成池锁名称，供调试锁登记依赖。
    lockname(name + "::lock"),
    _lock(ceph::make_mutex(lockname)),  // this should be safe due to declaration order
    _stop(false),
    _pause(0),
    _draining(0),
    _num_threads(n),
    processing(0)
{
  // 未传配置键时保持固定规模。
  if (option) {
    _thread_num_option = option;
  }
}

// 暂停对本线程的心跳计时，清除前心跳表仍会检查旧期限。
void ThreadPool::TPHandle::suspend_tp_timeout()
{
  cct->get_heartbeat_map()->clear_timeout(hb);
}

// 按本次任务的宽限期判断是否需要续期。
void ThreadPool::TPHandle::reset_tp_timeout()
{
  // 用粗粒度单调时间计算候选截止时间。
  const auto now = ceph::coarse_mono_clock::now();
  // 新期限比旧期限多出不足半秒就跳过，切换到更短时限也会命中。
  if (now + grace - std::chrono::milliseconds(500) <
      hb->timeout.load(std::memory_order_relaxed)) {
    // Don't reset the timeout until 0.5 seconds has passed indiciating
    // the thread is actually slow
    return;
  }
  // 同分片线程可能一起阻塞在共享锁上，按分片集体续期。
  if (sharded_pool) {
    sharded_pool->reset_tp_timeout(hb, grace, suicide_grace);
  } else {
    // 普通池只更新当前线程，强制退出宽限期为零时关闭该期限。
    cct->get_heartbeat_map()->reset_timeout(
      hb, grace, suicide_grace);
  }
}

// 析构只核对活跃集合，调用方须事先停池。
ThreadPool::~ThreadPool()
{
  ceph_assert(_threads.empty());
}

// 从配置通知中提取目标规模，缩容留给工作线程自行完成。
void ThreadPool::handle_conf_change(const ConfigProxy& conf,
				    const std::set <std::string> &changed)
{
  // 无关配置变更不触发线程调整。
  if (changed.count(_thread_num_option)) {
    char *buf;
    // 由配置接口分配字符串缓冲区，转换为整数后释放。
    int r = conf.get_val(_thread_num_option.c_str(), &buf, -1);
    // 已订阅键读取失败直接断言，不能继续使用缓冲区。
    ceph_assert(r >= 0);
    int v = atoi(buf);
    free(buf);
    // 负值保留原规模，零允许全部线程陆续退出。
    if (v >= 0) {
      // 目标和活跃集合必须在同一把池锁下比较和修改。
      _lock.lock();
      _num_threads = v;
      // 扩容立即补足差额，缩容时此调用不创建线程。
      start_threads();
      // 唤醒空闲线程，使它们也能检查缩容条件。
      _cond.notify_all();
      _lock.unlock();
    }
  }
}

// 在池锁内领取和结算任务，在锁外执行队列业务。
void ThreadPool::worker(WorkThread *wt)
{
  // 和入队、暂停、停池共用池锁，休眠时临时释放。
  std::unique_lock ul(_lock);
  ldout(cct,10) << "worker start" << dendl;

  std::stringstream ss;
  ss << name << " thread " << (void *)pthread_self();
  // 每个线程登记一次心跳，跨队列切换时沿用同一记录。
  auto hb = cct->get_heartbeat_map()->add_worker(ss.str(), pthread_self());

  // 已领取的任务先收尾，下一轮才响应停止请求。
  while (!_stop) {

    // manage dynamic thread pool
    // 回收此前退出的同伴，线程不能等待自身退出。
    join_old_threads();
    // 持锁逐个比较规模，避免多个线程按同一旧数量退出。
    if (_threads.size() > _num_threads) {
      ldout(cct,1) << " worker shutting down; too many threads (" << _threads.size() << " > " << _num_threads << ")" << dendl;
      // 先扣减活跃数，再把自身交给其他线程或停池路径回收。
      _threads.erase(wt);
      _old_threads.push_back(wt);
      break;
    }

    // 注册表为空时直接走等待路径，避免对零取模。
    if (work_queues.empty()) {
      ldout(cct, 10) << "worker no work queues" << dendl;
    // 仍有暂停请求时不领取新工作。
    } else if (!_pause) {
      WorkQueue_* wq;
      // 最多探查两圈，全部落空才进入等待。
      int tries = 2 * work_queues.size();
      bool did = false;
      while (tries--) {
	// 注销队列会缩短数组，取下标前按当前长度回绕。
	next_work_queue %= work_queues.size();
	// 所有线程共用轮询位置，下次从后继队列开始。
	wq = work_queues[next_work_queue++];
	
	// 由具体队列转移任务，空指针表示此次未领到。
	void *item = wq->_void_dequeue();
	if (item) {
	  // 放锁前登记在途量，避免排空者漏掉刚离开队列的任务。
	  processing++;
	  ldout(cct,12) << "worker wq " << wq->name << " start processing " << item
			<< " (" << processing << " active)" << dendl;
	  // 允许其他线程继续领任务，也允许业务回调再次入队。
	  ul.unlock();
	  // 分别采样队列的两项时限，句柄只供本次处理借用。
	  TPHandle tp_handle(cct, hb, wq->timeout_interval.load(), wq->suicide_interval.load());
	  // 进入业务前按刷新条件更新心跳。
	  tp_handle.reset_tp_timeout();
	  // 返回只表示处理函数结束，派生实现可能已提交异步操作。
	  wq->_void_process(item, tp_handle);
	  // 重新取得池锁再串行收尾，回调可能已释放任务对象。
	  ul.lock();
	  wq->_void_process_finish(item);
	  // 收尾完成后才允许等待者看到在途量归零。
	  processing--;
	  ldout(cct,15) << "worker wq " << wq->name << " done processing " << item
			<< " (" << processing << " active)" << dendl;
	  // 通知暂停和排空者各自复查条件，一项完成未必满足全部等待者。
	  if (_pause || _draining)
	    _wait_cond.notify_all();
	  did = true;
	  break;
	}
      }
      // 每领一项就回到循环顶部检查停止和缩容。
      if (did)
	continue;
    }

    ldout(cct,20) << "worker waiting" << dendl;
    // 空闲时改用默认超时并关闭强制退出计时。
    cct->get_heartbeat_map()->reset_timeout(
      hb,
      ceph::make_timespan(cct->_conf->threadpool_default_timeout),
      ceph::make_timespan(0));
    // 空队列最大休眠时间按秒读取。
    auto wait = std::chrono::seconds(
      cct->_conf->threadpool_empty_queue_max_wait);
    // 等待时释放池锁，通知或超时后重新检查控制状态和队列。
    _cond.wait_for(ul, wait);
  }
  ldout(cct,1) << "worker finish" << dendl;

  // 正常停止与缩容退出都在这里注销心跳。
  cct->get_heartbeat_map()->remove_worker(hb);
}

// 在池锁下按目标与活跃集合的差额补充线程。
void ThreadPool::start_threads()
{
  ceph_assert(ceph_mutex_is_locked(_lock));
  while (_threads.size() < _num_threads) {
    WorkThread *wt = new WorkThread(this);
    ldout(cct, 10) << "start_threads creating and starting " << wt << dendl;
    // 启动前先登记，使新线程进入调度时已经计入规模。
    _threads.insert(wt);

    wt->create(thread_name.c_str());
  }
}

// 回收已从活跃集合移出且无需再取池锁的线程。
void ThreadPool::join_old_threads()
{
  ceph_assert(ceph_mutex_is_locked(_lock));
  while (!_old_threads.empty()) {
    ldout(cct, 10) << "join_old_threads joining and deleting " << _old_threads.front() << dendl;
    // 等入口函数返回后才能销毁线程对象。
    _old_threads.front()->join();
    delete _old_threads.front();
    // 移除已回收项，下一轮处理下一名退出者。
    _old_threads.pop_front();
  }
}

// 注册可选的配置观察者并启动初始线程。
void ThreadPool::start()
{
  ldout(cct,10) << "start" << dendl;

  // 固定规模的池跳过配置监听。
  if (_thread_num_option.length()) {
    ldout(cct, 10) << " registering config observer on " << _thread_num_option << dendl;
    cct->_conf.add_observer(this);
  }

  // 与配置回调串行检查缺额，避免重复扩容。
  _lock.lock();
  start_threads();
  _lock.unlock();
  ldout(cct,15) << "started" << dendl;
}

// 停止调度并等待线程退出，当前实现无论参数取值都调用清理钩子。
void ThreadPool::stop(bool clear_after)
{
  ldout(cct,10) << "stop" << dendl;

  // 先注销观察者，避免回收期间配置回调又创建线程。
  if (_thread_num_option.length()) {
    ldout(cct, 10) << " unregistering config observer on " << _thread_num_option << dendl;
    cct->_conf.remove_observer(this);
  }

  _lock.lock();
  // 持锁发布停止标志，再唤醒全部空闲线程。
  _stop = true;
  _cond.notify_all();
  // 已缩容线程不在活跃集合内，需要单独回收。
  join_old_threads();
  // 活跃线程还需取锁收尾和检查停止标志，等待前必须放锁。
  _lock.unlock();
  for (auto p = _threads.begin(); p != _threads.end(); ++p) {
    // 等线程退出后再释放对象，尚未领取的任务不会靠这一步执行。
    (*p)->join();
    delete *p;
  }
  _threads.clear();
  // 重新持锁遍历队列，避免清理与注册表变更交错。
  _lock.lock();
  for (unsigned i=0; i<work_queues.size(); i++)
    // 剩余任务由具体队列处置，池不代为完成回调。
    work_queues[i]->_clear();
  // 复位停止标志供再次启动，暂停层数保持不变。
  _stop = false;
  _lock.unlock();
  ldout(cct,15) << "stopped" << dendl;
}

// 先阻止领取新任务，再等待全池在途任务收尾。
void ThreadPool::pause()
{
  std::unique_lock ul(_lock);
  ldout(cct,10) << "pause" << dendl;
  // 暂停可以嵌套，每次都需要一次对应的恢复。
  _pause++;
  // 等待时交出池锁，让执行线程能够扣减在途量。
  while (processing) {
    _wait_cond.wait(ul);
  }
  ldout(cct,15) << "paused" << dendl;
}

// 仅增加暂停层数，返回时仍可能有任务在锁外运行。
void ThreadPool::pause_new()
{
  ldout(cct,10) << "pause_new" << dendl;
  _lock.lock();
  _pause++;
  _lock.unlock();
}

// 撤销一层暂停并让线程重新检查是否允许领取。
void ThreadPool::unpause()
{
  ldout(cct,10) << "unpause" << dendl;
  _lock.lock();
  // 未配对的恢复会破坏暂停计数，直接断言失败。
  ceph_assert(_pause > 0);
  _pause--;
  // 唤醒后仍须看到暂停层数为零才能取任务。
  _cond.notify_all();
  _lock.unlock();
}

// 等待全池在途量归零，指定队列时还要求该队列没有待取项。
void ThreadPool::drain(WorkQueue_* wq)
{
  std::unique_lock ul(_lock);
  ldout(cct,10) << "drain" << dendl;
  // 登记等待者，使完成路径知道需要广播。
  _draining++;
  // 空指针只检查在途量，队列仍可留有未领取项。
  while (processing || (wq != NULL && !wq->_empty())) {
    // 等待期间仍可入队和执行，醒来重新检查两项条件。
    _wait_cond.wait(ul);
  }
  // 只撤销本次登记，其余排空者仍需接收通知。
  _draining--;
}

// 固定线程和分片数，具体队列稍后绑定。
ShardedThreadPool::ShardedThreadPool(CephContext *pcct_, std::string nm, std::string tn,
				     uint32_t pnum_threads, uint32_t pnum_shards):
  cct(pcct_),
  name(std::move(nm)),
  thread_name(std::move(tn)),
  lockname(name + "::lock"),
  shardedpool_lock(ceph::make_mutex(lockname)),
  num_threads(pnum_threads),
  num_shards(pnum_shards),
  num_paused(0),
  num_drained(0),
  wq(NULL) {}

// 从发起续期的句柄找到同分片的全部已登记心跳。
void ShardedThreadPool::reset_tp_timeout(heartbeat_handle_d *hb,
                                         ceph::timespan grace,
                                         ceph::timespan suicide_grace)
{
  // For sharded pools reset the timeout for the set of shards
  // as shards are likely to share locks
  // 索引与退出注销共用锁，遍历期间句柄保持有效。
  std::lock_guard lck(shardedpool_lock);
  // 调用者须传入本池已登记的心跳。
  uint32_t thread_index = hb_to_thread_index[hb];
  // 用启动时相同的取模规则还原分片号。
  uint32_t shard_index = thread_index % num_shards;
  // 从分片号起按分片总数跨步枚举同余线程号。
  for (uint32_t index = shard_index;
       index < num_threads;
       index += num_shards) {
    auto shardhb = thread_index_to_hb.find(index);
    // 跳过尚未登记或已退出的线程。
    if (shardhb != thread_index_to_hb.end()) {
      // 对命中的每个线程应用相同的两项宽限期。
      cct->get_heartbeat_map()->reset_timeout(
        shardhb->second, grace, suicide_grace);
    }
  }
}

// 固定服务一个分片，每次从队列返回后检查池级请求。
void ShardedThreadPool::shardedthreadpool_worker(uint32_t thread_index, uint32_t shard_index)
{
  // 启动前必须绑定队列，池本身不存放业务项。
  ceph_assert(wq != NULL);
  ldout(cct,10) << "worker start" << dendl;

  std::stringstream ss;
  ss << name << " thread " << (void *)pthread_self();
  // 登记线程心跳供分片长操作续期。
  auto hb = cct->get_heartbeat_map()->add_worker(ss.str(), pthread_self());
  {
      // 同一临界区发布双向索引，避免续期者看到不完整映射。
      std::lock_guard lck(shardedpool_lock);
      hb_to_thread_index[hb] = thread_index;
      thread_index_to_hb[thread_index] = hb;
  }

  // 停止请求在轮次之间生效，不会中断队列方法。
  while (!stop_threads) {
    // 原子标志使正常执行路径可以跳过控制锁。
    if (pause_threads) {
      std::unique_lock ul(shardedpool_lock);
      // 每个进入暂停区的线程登记一次并通知控制方。
      ++num_paused;
      wait_cond.notify_all();
      // 通知或超时后仍要复查暂停标志。
      while (pause_threads) {
       // 暂停期间继续按队列时限维护本线程心跳。
       cct->get_heartbeat_map()->reset_timeout(
	        hb,
	        wq->timeout_interval.load(),
		wq->suicide_interval.load());
       // 定时放锁等待，让恢复方可以清除标志。
       shardedpool_cond.wait_for(
	 ul,
	 std::chrono::seconds(cct->_conf->threadpool_empty_queue_max_wait));
      }
      // 离开暂停区后不再计入已暂停线程数。
      --num_paused;
    }
    // 排空期间继续消费，只让符合判空条件的线程停下。
    if (drain_threads) {
      std::unique_lock ul(shardedpool_lock);
      // 同分片各线程的判空职责可能不同，因此同时传递两个编号。
      if (wq->is_shard_empty(thread_index, shard_index)) {
        // 按线程累计到达数并通知控制方复查。
        ++num_drained;
        wait_cond.notify_all();
        // 已到达者留在等待区直到本轮排空结束。
        while (drain_threads) {
	  // 等待其他线程时也要刷新自身心跳。
	  cct->get_heartbeat_map()->reset_timeout(
	    hb,
	    wq->timeout_interval.load(),
	    wq->suicide_interval.load());
          shardedpool_cond.wait_for(
	    ul,
	    std::chrono::seconds(cct->_conf->threadpool_empty_queue_max_wait));
        }
        // 离开等待区时撤销本线程的到达记录。
        --num_drained;
      }
    }

    // 每次调用前重新读取队列时限，后续轮次可采用新配置。
    cct->get_heartbeat_map()->reset_timeout(
	hb,
	wq->timeout_interval.load(),
	wq->suicide_interval.load());
    // 在控制锁外进入分片实现，由它负责调度、阻塞和唤醒。
    wq->_process(thread_index, shard_index, hb);
  }

  ldout(cct,10) << "sharded worker finish" << dendl;

  {
      // 先从两个索引同时移除，阻止同伴再为这个句柄续期。
      std::lock_guard lck(shardedpool_lock);
      hb_to_thread_index.erase(hb);
      thread_index_to_hb.erase(thread_index);
  }
  // 索引不可达后才向心跳表归还记录。
  cct->get_heartbeat_map()->remove_worker(hb);

}

// 为固定规模的线程池创建带分片归属的线程。
void ShardedThreadPool::start_threads()
{
  ceph_assert(ceph_mutex_is_locked(shardedpool_lock));
  int32_t thread_index = 0;
  while (threads_shardedpool.size() < num_threads) {
    // 分片数须非零，线程更多时同一分片由多个线程服务。
    uint32_t shard_index = thread_index % num_shards;
    WorkThreadSharded *wt = new WorkThreadSharded(this,
                                                  thread_index,
                                                  shard_index);
    ldout(cct, 10) << "start_threads creating and starting " << wt << dendl;
    // 保存对象供停止时逐一等待和释放。
    threads_shardedpool.push_back(wt);
    wt->create(thread_name.c_str());
    thread_index++;
  }
}

// 持控制锁创建线程，入口登记心跳索引时也会取该锁。
void ShardedThreadPool::start()
{
  ldout(cct,10) << "start" << dendl;

  shardedpool_lock.lock();
  start_threads();
  shardedpool_lock.unlock();
  ldout(cct,15) << "started" << dendl;
}

// 唤回队列等待者并等待退出，调用方须先解除池内暂停等等待。
void ShardedThreadPool::stop()
{
  ldout(cct,10) << "stop" << dendl;
  // 先发布停止请求，线程返回循环顶部时检查。
  stop_threads = true;
  ceph_assert(wq != NULL);
  // 让阻塞在具体分片队列中的线程有机会退出。
  wq->return_waiting_threads();
  for (auto p = threads_shardedpool.begin();
       p != threads_shardedpool.end();
       ++p) {
    // 等待线程完成心跳注销后再销毁包装对象。
    (*p)->join();
    delete *p;
  }
  // 清空线程列表，此处没有复位停止标志。
  threads_shardedpool.clear();
  ldout(cct,15) << "stopped" << dendl;
}

// 请求所有线程离开业务处理并等到全员进入暂停区。
void ShardedThreadPool::pause()
{
  std::unique_lock ul(shardedpool_lock);
  ldout(cct,10) << "pause" << dendl;
  // 布尔暂停标志不累计嵌套次数。
  pause_threads = true;
  ceph_assert(wq != NULL);
  // 唤回队列内部等待者，否则空闲线程无法登记暂停。
  wq->return_waiting_threads();
  // 等待时释放控制锁，让各线程递增到达数。
  while (num_threads != num_paused){
    wait_cond.wait(ul);
  }
  ldout(cct,10) << "paused" << dendl; 
}

// 发出暂停请求并唤回队列等待者，返回时无需全员到齐。
void ShardedThreadPool::pause_new()
{
  ldout(cct,10) << "pause_new" << dendl;
  shardedpool_lock.lock();
  pause_threads = true;
  ceph_assert(wq != NULL);
  // 使阻塞在分片内部的线程也能回到池循环。
  wq->return_waiting_threads();
  shardedpool_lock.unlock();
  ldout(cct,10) << "paused_new" << dendl;
}

// 恢复队列自身的等待机制并释放池内暂停者。
void ShardedThreadPool::unpause()
{
  ldout(cct,10) << "unpause" << dendl;
  shardedpool_lock.lock();
  pause_threads = false;
  // 在广播前允许空分片重新阻塞等待任务。
  wq->stop_return_waiting_threads();
  shardedpool_cond.notify_all();
  shardedpool_lock.unlock();
  ldout(cct,10) << "unpaused" << dendl;
}

// 等待每个线程按各自职责报告分片已空，再恢复调度。
void ShardedThreadPool::drain()
{
  std::unique_lock ul(shardedpool_lock);
  ldout(cct,10) << "drain" << dendl;
  drain_threads = true;
  ceph_assert(wq != NULL);
  // 让空闲线程退出队列内部等待，回到池中执行判空。
  wq->return_waiting_threads();
  // 目标是线程总数，同分片的多个线程都要到达。
  while (num_threads != num_drained) {
    wait_cond.wait(ul);
  }
  // 先清除排空标志，再恢复队列等待并广播给已到达线程。
  drain_threads = false;
  wq->stop_return_waiting_threads();
  shardedpool_cond.notify_all();
  ldout(cct,10) << "drained" << dendl;
}
