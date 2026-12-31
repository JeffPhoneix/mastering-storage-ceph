// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Finisher.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/perf_counters.h"
#include "include/container_ios.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#include <fmt/core.h>

#define dout_subsys ceph_subsys_finisher
#undef dout_prefix
#define dout_prefix *_dout << "finisher(" << this << ") "

// 匿名实例只绑定运行环境和工作线程，启动由调用方另行触发。
Finisher::Finisher(CephContext *cct_) :
  cct(cct_), finisher_lock(ceph::make_mutex("Finisher::finisher_lock")),
  thread_name("fn_anonymous"),
  finisher_thread(this) {}

// 分别保存队列标识和系统线程名称，工作线程借用当前实例。
Finisher::Finisher(CephContext *cct_, std::string_view name, std::string &&tn) :
  cct(cct_), finisher_lock(ceph::make_mutex(fmt::format("Finisher::{}", name))),
  thread_name(std::move(tn)),
  finisher_thread(this) {
  PerfCountersBuilder b(cct, fmt::format("finisher-{}", name),
			l_finisher_first, l_finisher_last);
  b.add_u64(l_finisher_queue_len, "queue_len");
  b.add_time_avg(l_finisher_complete_lat, "complete_latency");
  logger = b.create_perf_counters();
  cct->get_perfcounters_collection()->add(logger);
  logger->set(l_finisher_queue_len, 0);
  logger->set(l_finisher_complete_lat, 0);
}

// 析构只清理可选统计资源，拥有者应先停止工作线程。
Finisher::~Finisher() {
  if (logger && cct) {
    cct->get_perfcounters_collection()->remove(logger);
    delete logger;
  }
}

void Finisher::LoggerInc(int idx, uint64_t v)
{
    if (logger)
      logger->inc(idx, v);
}

// 为本次启动建立独立的就绪通知，再创建工作线程。
void Finisher::start()
{
  ldout(cct, 10) << __func__ << dendl;
  // 替换上轮已经兑现的承诺，允许停止后重新启动。
  tid_promise = std::promise<void>{};
  // 创建线程前准备好接收端，供调用方等待线程号发布。
  started_future = tid_promise.get_future();
  // 新线程经入口适配器进入本实例的队列循环。
  finisher_thread.create(thread_name.c_str());
}

// 请求退出并等待线程结束，需排空时应先停止生产并等待空闲。
void Finisher::stop()
{
  ldout(cct, 10) << __func__ << dendl;
  // 与工作线程检查退出条件和进入睡眠的过程互斥。
  finisher_lock.lock();
  // 即使没有新回调也要让下一次外层检查结束循环。
  finisher_stop = true;
  // we don't have any new work to do, but we want the worker to wake up anyway
  // to process the stop condition.
  // 唤醒可能正等待新任务的唯一工作线程。
  finisher_cond.notify_one();
  // 等待线程退出前必须释放它醒来后要重新取得的锁。
  finisher_lock.unlock();
  // 等待系统线程真正退出后才能销毁它所借用的实例。
  finisher_thread.join(); // wait until the worker exits completely
  ldout(cct, 10) << __func__ << " finish" << dendl;
}

// 等到共享队列和工作线程取走的批次都不再有工作。
void Finisher::wait_for_empty()
{
  // 用与交换队列相同的锁读取两个条件，避免漏看正在转移的批次。
  std::unique_lock ul(finisher_lock);
  // 即使共享队列已空，正在执行的回调也可能继续投递任务。
  while (!finisher_queue.empty() || finisher_running) {
    ldout(cct, 10) << "wait_for_empty waiting" << dendl;
    // 登记需要空闲通知，工作线程会在处理完连续批次后检查。
    finisher_empty_wait = true;
    // 睡眠时让出队列锁，醒来重新检查是否又有任务进入。
    finisher_empty_cond.wait(ul);
  }
  ldout(cct, 10) << "wait_for_empty empty" << dendl;
  // 已在锁内观察到空闲，后续入队仍可重新启动处理。
  finisher_empty_wait = false;
}

// 只查询尚未被工作线程取走的任务。
bool Finisher::is_empty()
{
  // 与提交和批次交换互斥，未检查正在执行的批次。
  const std::lock_guard l{finisher_lock};
  return finisher_queue.empty();
}

// 单个工作线程反复取走一批任务，在队列锁外逐个交付。
void *Finisher::finisher_thread_entry()
{
  // 从检查队列到睡眠都使用同一把锁，封住入队通知丢失的窗口。
  std::unique_lock ul(finisher_lock);
  ldout(cct, 10) << "finisher_thread start" << dendl;

  // 先发布当前系统线程号，再向启动等待者报告就绪。
  finisher_tid.store(ceph_gettid());
  // 兑现本轮启动通知，此时还未执行首批回调。
  tid_promise.set_value();
  utime_t start;
  uint64_t count = 0;
  // 睡眠中收到停止请求时可能直接退出，不能依赖停止来排空。
  while (!finisher_stop) {
    /// Every time we are woken up, we process the queue until it is empty.
    // 一旦开始取批就连续处理执行期间新加入的回调。
    while (!finisher_queue.empty()) {
      // To reduce lock contention, we swap out the queue to process.
      // This way other threads can submit new contexts to complete
      // while we are working.
      // 交换两个容器，让生产者可以立刻向空队列追加下一批。
      in_progress_queue.swap(finisher_queue);
      // 在解锁前标出批次仍在运行，防止排空等待者提前返回。
      finisher_running = true;
      // 外部回调可重新入队，无需递归获取队列锁。
      ul.unlock();
      ldout(cct, 10) << "finisher_thread doing " << in_progress_queue << dendl;

      if (logger) {
	start = ceph_clock_now();
	count = in_progress_queue.size();
      }

      // Now actually process the contexts.
      // 按批内提交顺序逐项取出回调及其独立结果码。
      for (auto p : in_progress_queue) {
	// 默认完成路径会自行删除回调，之后不能再解引用该指针。
	p.first->complete(p.second);
      }
      ldout(cct, 10) << "finisher_thread done with " << in_progress_queue
                     << dendl;
      // 清除已交付的指针与结果对，保留容器供下一轮交换。
      in_progress_queue.clear();
      if (logger) {
	logger->dec(l_finisher_queue_len, count);
	logger->tinc(l_finisher_complete_lat, ceph_clock_now() - start);
      }

      // 重新与生产者互斥，检查执行期间积累的新工作。
      ul.lock();
      // 此批已结束，只有共享队列也为空才可通知排空。
      finisher_running = false;
    }
    ldout(cct, 10) << "finisher_thread empty" << dendl;
    // 有等待者才广播，让各自重新判断空闲条件。
    if (unlikely(finisher_empty_wait))
      finisher_empty_cond.notify_all();
    // 处理批次期间收到停止请求就跳过睡眠。
    if (finisher_stop)
      break;
    
    ldout(cct, 10) << "finisher_thread sleeping" << dendl;
    // 原子释放队列锁并等待新工作或停止通知，醒来先检查停止位。
    finisher_cond.wait(ul);
  }
  // If we are exiting, we signal the thread waiting in stop(),
  // otherwise it would never unblock
  // 退出前唤醒空闲等待者复查条件，停止方另外通过线程汇合等待。
  finisher_empty_cond.notify_all();

  ldout(cct, 10) << "finisher_thread stop" << dendl;
  // 清除本轮退出标志，后续启动才可重新进入循环。
  finisher_stop = false;
  return 0;
}

