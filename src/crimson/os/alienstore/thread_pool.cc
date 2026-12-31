// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "thread_pool.h"

#include <chrono>
#include <pthread.h>

#include "include/ceph_assert.h"
#include "include/intarith.h" // for round_up_to()
#include "crimson/common/config_proxy.h"

using crimson::common::local_conf;

namespace crimson::os {

// 构造时启动消费者，提交端的分片资源由 start 另行初始化。
ThreadPool::ThreadPool(size_t n_threads,
                       size_t queue_sz,
                       const std::optional<seastar::resource::cpuset>& cpus)
  : n_threads(n_threads),
    // 总名额向上取整，随后按反应器数量均分时不会丢掉余数。
    queue_size{round_up_to(queue_sz, seastar::this_smp_shard_count())},
    // 在线程启动前建好各自的队列，工作循环会长期引用其中的元素。
    pending_queues(n_threads)
{
  // 配置按秒读取，调用工作循环时转成毫秒，只限制空队列的单次等待。
  auto queue_max_wait = std::chrono::seconds(local_conf()->threadpool_empty_queue_max_wait);
  // 每轮按值捕获下标，避免新线程启动时读到已经递增的循环变量。
  for (size_t i = 0; i < n_threads; i++) {
    threads.emplace_back([this, cpus, queue_max_wait, i] {
      // 只有指定了集合才修改线程亲和性，否则沿用已有设置。
      if (cpus.has_value()) {
        pin(*cpus);
      }
      // 进入阻塞等待前屏蔽依赖反应器的挂断信号。
      block_sighup();
      (void) ceph_pthread_setname("alien-store-tp");
      // 下标固定了消费队列，任务之间不会换到其他队列取工作。
      loop(queue_max_wait, i);
    });
  }
}

// 停池只发出退出通知，在成员销毁前还要等线程不再访问队列。
ThreadPool::~ThreadPool()
{
  // 逐个等待工作循环返回，未先请求停止时这里可能一直阻塞。
  for (auto& thread : threads) {
    thread.join();
  }
}

// 把配置中的核编号转换成当前工作线程的亲和性掩码。
void ThreadPool::pin(const seastar::resource::cpuset& cpus)
{
  cpu_set_t cs;
  // 先清空掩码，再逐个加入允许调度的核。
  CPU_ZERO(&cs);
  for (auto cpu : cpus) {
    CPU_SET(cpu, &cs);
  }
  // 只修改调用线程，每个工作线程都会独立执行这一步。
  [[maybe_unused]] auto r = pthread_setaffinity_np(pthread_self(),
                                                   sizeof(cs), &cs);
  // 显式要求的亲和性设置失败时终止，避免静默忽略配置。
  ceph_assert(r == 0);
}

// 只增加当前线程屏蔽的信号，保留创建线程时继承的其他屏蔽位。
void ThreadPool::block_sighup()
{
  sigset_t sigs;
  sigemptyset(&sigs);
  // alien threads must ignore the SIGHUP. It's necessary as in
  // `crimson/osd/main.cc` we set a handler using the Seastar's
  // signal handling infrastrucute which assumes the `_backend`
  // of `seastar::engine()` is not null. Grep `reactor.cc` for
  // `sigaction` or just visit `reactor::signals::handle_signal()`.
  sigaddset(&sigs, SIGHUP);
  pthread_sigmask(SIG_BLOCK, &sigs, nullptr);
}

// 持续消费指定队列，等待超时本身不会结束线程。
void ThreadPool::loop(std::chrono::milliseconds queue_max_wait, size_t shard)
{
  // 这里的分片号是工作线程下标，与请求来自哪个反应器无关。
  auto& pending = pending_queues[shard];
  for (;;) {
    WorkItem* work_item = nullptr;
    // 队列空闲时阻塞等待一次许可或到达本轮期限。
    work_item = pending.pop_front(queue_max_wait);
    // 取到任务就在当前线程执行，结果由任务自己的事件描述符通知。
    if (work_item) {
      work_item->process();
    } else if (is_stopping()) {
      // 只有取不到任务且全池已请求停止时才退出。
      break;
    }
  }
}

// 为每个反应器创建本地提交额度和在途任务门。
seastar::future<> ThreadPool::start()
{
  // 按反应器数均分总额度，单个反应器不能借用其他分片的空位。
  auto slots_per_shard = queue_size / seastar::this_smp_shard_count();
  return submit_queue.start(slots_per_shard);
}

// 停止时必须保留消费者，直到所有已获准的提交都收到结果。
seastar::future<> ThreadPool::stop()
{
  // 先关闭各分片的提交门并等待任务清理，随后才允许工作线程退出。
  return submit_queue.stop().then([this] {
    // 先设置全池标志，让空返回的工作循环知道应当退出。
    stopping = true;
    // 逐队列唤醒仍在等待的线程，无需为退出伪造工作项。
    for (auto& q : pending_queues) {
      q.stop();
    }
  });
}

} // namespace crimson::os
