// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <atomic>
#include <condition_variable>
#include <tuple>
#include <type_traits>
#include <boost/lockfree/queue.hpp>
#include <boost/optional.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/resource.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>

// std::counting_semaphore is buggy in libstdc++-11
// (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=104928),
// so we switch back to the homebrew version for now.
#include "semaphore.h"

namespace crimson::os {

// 队列只传统一的任务指针，具体返回类型留在提交者创建的派生对象里。
struct WorkItem {
  // 通过基类销毁时也要释放派生任务捕获的资源。
  virtual ~WorkItem() {}
  // 工作线程负责执行，任务本身由提交分片在收到结果后删除。
  virtual void process() = 0;
};

// 把一次同步调用的结果或异常送回发起调用的反应器。
template<typename Func>
struct Task final : WorkItem {
  // 以无参闭包的返回类型决定完成时要保存的值。
  using T = std::invoke_result_t<Func>;
  // 无返回值也需要一个可标记成功的状态槽。
  using future_stored_type_t =
    std::conditional_t<std::is_void_v<T>,
                       seastar::internal::future_stored_type_t<>,
                       seastar::internal::future_stored_type_t<T>>;
  // 用相同的返回类型构造成功和异常两种 future。
  using futurator_t = seastar::futurize<T>;
public:
  // 接管已封装参数的闭包，使排队期间调用目标仍然存在。
  explicit Task(Func&& f)
    : func(std::move(f))
  {}
  // 在工作线程写完结果后只通知一次，避免反应器提前读取状态。
  void process() override {
    try {
      // 没有返回值时先执行调用，再用占位值表示正常结束。
      if constexpr (std::is_void_v<T>) {
        func();
        state.set(seastar::internal::monostate{});
      } else {
        // 同步调用的返回值原样保存，包括由上层解释的负错误码。
        state.set(func());
      }
    } catch (...) {
      // 把抛出的异常交还提交分片，避免异常逃出工作循环。
      state.set_exception(std::current_exception());
    }
    // 成功和异常共用一次唤醒，此后提交端可能立即销毁任务。
    on_done.write_side().signal(1);
  }
  // 提交端先建立等待，再把任务指针交给工作队列。
  typename futurator_t::type get_future() {
    // 事件到达后在原分片读取结果，事件计数本身不携带业务返回值。
    return on_done.wait().then([this](size_t) {
      // 工作线程捕获的异常沿调用方的 future 链传播。
      if (state.failed()) {
        return futurator_t::make_exception_future(state.get_exception());
      } else {
        // 将保存的结果移交给等待者，任务释放后无需再访问状态槽。
        return futurator_t::from_tuple(std::move(state).get_value());
      }
    });
  }
private:
  // 保存要在普通线程执行的同步操作及其捕获内容。
  Func func;
  // 由工作线程填入结果，反应器收到通知后取走。
  seastar::future_state<future_stored_type_t> state;
  // 每个任务独占一个事件描述符，限制在途数也限制这类资源的占用。
  seastar::readable_eventfd on_done;
};

// 每个反应器分片独立控制提交额度和关闭时要等的请求。
struct SubmitQueue {
  // 从创建任务前到结果清理期间，每个任务占用一个本地名额。
  seastar::semaphore free_slots;
  // 进入门后才等待名额，关闭时连尚未入队的提交也要等完。
  seastar::gate pending_tasks;
  // 初始额度取自线程池分给当前反应器的份额。
  explicit SubmitQueue(size_t num_free_slots)
    : free_slots(num_free_slots)
  {}
  // 拒绝后续提交，等已进入的调用完成清理后再结束。
  seastar::future<> stop() {
    return pending_tasks.close();
  }
};

// 多个反应器可以向同一队列投递，只有对应的工作线程从中取任务。
struct ShardedWorkQueue {
public:
  // 最多等待给定毫秒数，空返回还可能表示队列已停止。
  WorkItem* pop_front(std::chrono::milliseconds& queue_max_wait) {
    // 先取得一次唤醒许可，超时则不访问指针队列。
    if (sem.try_acquire_for(queue_max_wait)) {
      // 停止也会发布许可，必须排除这种没有对应任务的唤醒。
      if (!is_stopping()) {
        WorkItem* work_item = nullptr;
        // 正常许可对应已经入队的指针，取不到意味着计数与队列不一致。
        [[maybe_unused]] bool popped = pending.pop(work_item);
        assert(popped);
        return work_item;
      }
    }
    // 让外层循环检查全池退出标志，普通超时后会再次等待。
    return nullptr;
  }
  // 提交端排空后才允许停止，否则尚未取出的任务将失去消费者。
  void stop() {
    stopping = true;
    // 先发布停止标志再唤醒，空队列也无需等到超时。
    sem.release();
  }
  // 入队只传指针，提交者仍负责任务的生命周期。
  void push_back(WorkItem* work_item) {
    [[maybe_unused]] bool pushed = pending.push(work_item);
    // 检查指针已经入队，随后才允许消费者尝试弹出。
    assert(pushed);
    sem.release();
  }
private:
  // 取到许可后检查当前队列是否已停止派发。
  bool is_stopping() const {
    return stopping;
  }
  // 停止线程写入，消费线程用它区分任务许可和退出通知。
  std::atomic<bool> stopping = false;
  // 此值用于预分配队列节点，提交额度另由各分片控制。
  static constexpr unsigned QUEUE_SIZE = 128;
  // 初始无任务，首次投递或停止才会唤醒消费者。
  crimson::counting_semaphore<QUEUE_SIZE> sem{0};
  // 只保存待执行指针，已经出队的任务仍占用提交端名额。
  boost::lockfree::queue<WorkItem*> pending{QUEUE_SIZE};
};

// 线程池按工作线程划分执行队列，按反应器分片限制在途任务。
/// an engine for scheduling non-seastar tasks from seastar fibers
class ThreadPool {
public:
  // 构造时即创建工作线程，可选的 CPU 集合对所有工作线程生效。
  /**
   * @param queue_sz the depth of pending queue. before a task is scheduled,
   *                 it waits in this queue. we will round this number to
   *                 multiple of the number of cores.
   * @param n_threads the number of threads in this thread pool.
   * @param cpu the CPU core to which this thread pool is assigned
   * @note each @c Task has its own crimson::thread::Condition, which possesses
   * an fd, so we should keep the size of queue under a reasonable limit.
   */
  ThreadPool(size_t n_threads, size_t queue_sz, const std::optional<seastar::resource::cpuset>& cpus);
  // 调用方先停池，析构再等待所有工作线程真正退出。
  ~ThreadPool();
  // 初始化各反应器的提交入口，完成后才可使用 submit。
  seastar::future<> start();
  // 先排空提交，再通知工作循环退出，线程回收留到析构。
  seastar::future<> stop();
  // PG 集合用放置种子对工作线程数取模，其他集合固定使用零号队列。
  size_t size() {
    return n_threads;
  }
  // 指定的是工作队列下标，结果仍返回发起提交的反应器。
  template<typename Func, typename...Args>
  auto submit(int shard, Func&& func, Args&&... args) {
    // 闭包接管函数，但参数元组只保存引用，实参必须活到调用结束。
    auto packaged = [func=std::move(func),
                     args=std::forward_as_tuple(args...)] {
      // 直到工作线程执行闭包时才展开参数调用目标函数。
      return std::apply(std::move(func), std::move(args));
    };
    // 把等待额度、排队、执行和结果清理都计入当前分片的在途范围。
    return seastar::with_gate(submit_queue.local().pending_tasks,
      [packaged=std::move(packaged), shard, this] {
        // 异步等待本地空位，额度耗尽时暂不分配事件描述符。
        return local_free_slots().wait()
          .then([packaged=std::move(packaged), shard, this] {
            // 取得额度后才创建任务，任务要活过工作线程的执行阶段。
            auto task = new Task{std::move(packaged)};
            // 先安装事件等待，再发布指针给可能立即执行的工作线程。
            auto fut = task->get_future();
            // 选定队列后唤醒对应线程，入队本身不会完成返回的 future。
            pending_queues[shard].push_back(task);
            // 无论收到值还是异常都在提交分片归还名额并销毁任务。
            return fut.finally([task, this] {
              local_free_slots().signal();
              // 释放闭包及事件描述符，此时结果已从任务中取出。
              delete task;
            });
          });
        });
  }

  // 没有集合亲和性要求时随机选队列，要求工作线程数非零。
  template<typename Func>
  auto submit(Func&& func) {
    return submit(::rand() % n_threads, std::forward<Func>(func));
  }

private:
  // 每个线程只轮询自己的队列，等待上限以毫秒计。
  void loop(std::chrono::milliseconds queue_max_wait, size_t shard);
  // 空返回时只需判断是否退出，任务内容经队列传递。
  bool is_stopping() const {
    return stopping.load(std::memory_order_relaxed);
  }
  // 将当前工作线程限制在配置允许的 CPU 集合内。
  static void pin(const seastar::resource::cpuset& cpus);
  // 避免普通线程执行依赖反应器上下文的信号处理函数。
  static void block_sighup();
  // 额度归发起提交的反应器所有，与目标工作线程编号无关。
  seastar::semaphore& local_free_slots() {
    return submit_queue.local().free_slots;
  }
  // 工作线程捕获当前池的地址，禁止复制池及其队列。
  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;

private:
  // 决定工作线程数和执行队列数，两者一一对应。
  size_t n_threads;
  // 全池退出标志供工作循环在没有任务时检查。
  std::atomic<bool> stopping = false;
  // 保留可等待的线程对象直到析构完成回收。
  std::vector<std::thread> threads;
  // 每个反应器持有自己的门和异步信号量。
  seastar::sharded<SubmitQueue> submit_queue;
  // 总提交额度向上取整到反应器数量的倍数。
  const size_t queue_size;
  // 以工作线程编号索引，多个集合可能散列到同一队列。
  std::vector<ShardedWorkQueue> pending_queues;
};

} // namespace crimson::os
