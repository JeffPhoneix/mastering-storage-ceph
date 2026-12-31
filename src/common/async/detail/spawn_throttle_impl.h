// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <exception>
#include <optional>
#include <memory>
#include <utility>
#include <boost/asio/append.hpp>
#include <boost/asio/associated_cancellation_slot.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/execution/context.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include "common/async/cancel_on_error.h"
#include "common/async/service.h"

namespace ceph::async::detail {

// 先声明交给有栈协程启动操作的完成处理器。
struct spawn_throttle_handler;

// Reference-counted spawn throttle implementation.
// 父协程通过让出执行权等待空位，链表和非原子引用计数依赖串行访问。
class spawn_throttle_impl :
    public boost::intrusive_ref_counter<spawn_throttle_impl,
        boost::thread_unsafe_counter>,
    public service_list_base_hook
{
 public:
  // 保存父协程的挂起上下文，按并发上限分配稳定的节点数组。
  spawn_throttle_impl(boost::asio::yield_context yield,
                      size_t limit, cancel_on_error on_error)
    // 在父协程执行器所属的上下文注册关闭清理。
    : svc(boost::asio::use_service<service<spawn_throttle_impl>>(
              boost::asio::query(yield.get_executor(),
                                 boost::asio::execution::context))),
      yield(yield), limit(limit), on_error(on_error),
      // 每个并发名额独占一个数组元素，回调可直接引用它。
      children(std::make_unique<child[]>(limit))
  {
    // register for service_shutdown() notifications
    // 将实现加入服务链表，使关闭时能释放仍在等待的父协程。
    svc.add(*this);

    // initialize the free list
    // 初始没有在途任务，逐个把名额放入空闲链表。
    for (size_t i = 0; i < limit; i++) {
      // 仅链接已有元素，数组继续拥有节点。
      free.push_back(children[i]);
    }
  }

  // 最后一个引用释放时撤销服务登记。
  ~spawn_throttle_impl()
  {
    // 已由服务关闭流程摘除的节点无需重复摘链。
    svc.remove(*this);
  }

  // return the completion handler for a new child. may block due to throttling
  // or rethrow an exception from a previously-spawned child
  // 启动前领取处理器，若需等待或传播旧异常就在此完成。
  spawn_throttle_handler get();

  // track each spawned coroutine for cancellation. these are stored in an
  // array, and recycled after each use via the free list
  // 用一个侵入式节点跟踪一次尚未结束的子协程。
  struct child : boost::intrusive::list_base_hook<> {
    // 仅在节点占用期间保留本次启动的取消信号。
    std::optional<boost::asio::cancellation_signal> signal;
  };

  // 使用父协程上下文提供的类型擦除执行器。
  using executor_type = boost::asio::any_io_executor;
  // 让新任务和完成处理器沿用父协程的执行器。
  executor_type get_executor()
  {
    // 外层启动子协程时从保存的上下文取执行器。
    return yield.get_executor();
  }

  // wait until count <= target_count
  // 等待剩余任务数不高于目标值，正常通过后检查子任务异常。
  void wait_for(size_t target_count)
  {
    // 仅当仍超出目标时挂起，目标为零表示等待全部结束。
    if (count > target_count) {
      // 将本次等待阈值留给后续完成回调检查。
      wait_for_count = target_count;

      // 以父协程为完成令牌，登记恢复操作后让出执行权。
      boost::asio::async_initiate<boost::asio::yield_context, WaitSignature>(
          [this] (auto handler) {
            // 从等待处理器取出父协程的关联取消槽。
            auto slot = get_associated_cancellation_slot(handler);
            // 没有连接信号源时无需安装取消回调。
            if (slot.is_connected()) {
              // 把外部对本次等待的取消转交给整个限流器。
              slot.template emplace<op_cancellation>(this);
            }
            // 保存恢复处理器及执行器工作凭据，直到完成或上下文关闭。
            waiter.emplace(std::move(handler));
          }, yield);
      // this is a coroutine, so the wait has completed by this point
    }

    // 即使进入时已满足数量条件，也可能有尚未报告的失败。
    report_exception(); // throw unreported exception
  }

  // cancel outstanding coroutines
  // 先向在途子任务请求终止，再检查父协程是否仍在等。
  void cancel()
  {
    // 从队首遍历所有在途任务，发信号可能立即触发回调。
    cancel_outstanding_from(outstanding.begin());
    // 若重入的完成回调已恢复父协程，就不能再次完成同一次等待。
    if (waiter) {
      // 用操作中止结束仍挂起的等待，无需等所有名额归还。
      wait_complete(make_error_code(boost::asio::error::operation_aborted));
    }
  }

  // complete the given child coroutine
  // 子协程结束后归还名额，再决定取消范围和是否恢复父协程。
  void on_complete(child& c, std::exception_ptr eptr)
  {
    // 发出取消信号时仍占名额，只有收到结束通知才扣减。
    --count;

    // move back to the free list
    // 从按启动顺序排列的队列摘除本节点，记下它的后继。
    auto next = outstanding.erase(outstanding.iterator_to(c));
    // 销毁本次信号，确保复用节点时重新建立取消关联。
    c.signal.reset();
    // 在唤醒父协程前先让名额可用。
    free.push_back(c);

    // 仅首个尚未报告的异常触发这一轮连带取消，其他回调仍归还名额。
    if (eptr && !unreported_exception) {
      // hold on to the first child exception until we can report it in wait()
      // or completion()
      // 暂存异常供下一次领取或等待时取走。
      unreported_exception = eptr;

      // handle cancel_on_error
      // 默认从尾后开始，即不向其他任务发信号。
      auto cancel_from = outstanding.end();
      // 后续策略从失败任务原先的下一项开始。
      if (on_error == cancel_on_error::after) {
        cancel_from = next;
      // 全部策略覆盖仍在队列里的每个任务。
      } else if (on_error == cancel_on_error::all) {
        cancel_from = outstanding.begin();
      }
      // 按选定的起点请求终止，可能递归进入结束回调。
      cancel_outstanding_from(cancel_from);
    }

    // 重新检查等待是否仍存在以及在途数是否已降到目标。
    if (waiter && count <= wait_for_count) {
      // 用成功码恢复数量等待，子协程异常由等待返回后单独报告。
      wait_complete({});
    }
  }


  // 上下文关闭时放弃等待，不再派发父协程。
  void service_shutdown()
  {
    // 同时销毁处理器和保持执行器工作的凭据。
    waiter.reset();
  }

 private:
  // 借用父协程所在上下文管理的关闭服务。
  service<spawn_throttle_impl>& svc;
  // 等待空位时挂起并恢复的父协程上下文。
  boost::asio::yield_context yield;
  // 并发名额总数，领取时要求至少有一个名额。
  const size_t limit;
  // 记录首次未报告失败时要取消哪些同伴。
  const cancel_on_error on_error;
  // 尚未收到完成通知的子任务数，包括已发出取消请求的任务。
  size_t count = 0;

  // 将暂存的首个异常至多交给调用者一次。
  void report_exception()
  {
    // 没有失败记录时允许提交或等待正常返回。
    if (unreported_exception) {
      // 抛出前先清空指针，后续失败才能成为新的待报告异常。
      std::rethrow_exception(std::exchange(unreported_exception, nullptr));
    }
  }

  // 保存自上次报告以来最先到达的异常。
  std::exception_ptr unreported_exception;
  // 数组承担全部节点的存储，两个队列只维护链接。
  std::unique_ptr<child[]> children;

  // 链表不维护长度，阈值判断直接使用在途计数。
  using child_list = boost::intrusive::list<child,
        boost::intrusive::constant_time_size<false>>;
  // 按提交顺序保存已占位且尚未结束的节点。
  child_list outstanding;
  // 空闲队首可供下一次领取处理器使用。
  child_list free;

  // 对指定位置至队尾的每个任务请求终止。
  void cancel_outstanding_from(child_list::iterator i)
  {
    // 起点为尾后位置时无需发送任何信号。
    while (i != outstanding.end()) {
      // increment before cancellation, which may invoke on_complete()
      // directly and remove the child from this list
      // 先推进迭代器，因为当前节点可能在发信号时被回调摘除。
      child& c = *i++;
      // 信号仅请求终止，节点仍由结束回调移回空闲队列。
      c.signal->emit(boost::asio::cancellation_type::terminal);
    }
  }

  // 等待完成通过错误码区分达到阈值与主动中止。
  using WaitSignature = void(boost::system::error_code);
  // 将恢复父协程所需的工作凭据和处理器放在同一个等待状态里。
  struct wait_state {
    // 工作守卫在等待期间维持执行器的工作计数。
    using Work = boost::asio::executor_work_guard<
        boost::asio::any_io_executor>;
    // 从父协程令牌和错误码签名推导实际恢复处理器。
    using Handler = typename boost::asio::async_result<
        boost::asio::yield_context, WaitSignature>::handler_type;

    // 凭据随等待状态的销毁而释放。
    Work work;
    // 处理器持有恢复这一次挂起所需的上下文。
    Handler handler;

    // 在移动处理器之前取得它的关联执行器工作凭据。
    explicit wait_state(Handler&& h)
      : work(make_work_guard(h)),
        handler(std::move(h))
    {}
  };
  // 有值表示父协程已挂起，同一时刻只保存一次等待。
  std::optional<wait_state> waiter;
  // 当前等待允许剩余的任务数，零用于最终收尾。
  size_t wait_for_count = 0;

  // 将父协程等待槽收到的信号转成限流器取消请求。
  struct op_cancellation {
    // 借用本次等待所属的实现，回调自身不增加引用计数。
    spawn_throttle_impl* self;
    // 安装取消槽时记录回调目标。
    explicit op_cancellation(spawn_throttle_impl* self) noexcept
      : self(self) {}
    // 检查收到的取消类型，再决定是否中断等待。
    void operator()(boost::asio::cancellation_type type) {
      // 空类型不要求取消，其他类型统一进入整组取消路径。
      if (type != boost::asio::cancellation_type::none) {
        // 同时请求终止在途任务并处理仍挂起的父协程。
        self->cancel();
      }
    }
  };

  // 取出等待状态后派发恢复，避免内联重入重复使用旧处理器。
  void wait_complete(boost::system::error_code ec)
  {
    // 将工作凭据连同处理器移到局部，覆盖本次派发。
    auto w = std::move(*waiter);
    // 先腾空等待位置，父协程恢复后即可登记下一轮等待。
    waiter.reset();
    // 把错误码附到处理器并交给关联执行器，可能立即恢复。
    boost::asio::dispatch(boost::asio::append(std::move(w.handler), ec));
  }
};

// A cancellable spawn() completion handler that notifies the spawn_throttle
// upon completion. This holds a reference to the implementation in order to
// extend its lifetime. This is required for per-op cancellation because the
// cancellation_signals must outlive these coroutine stacks.
// 每个有栈子协程用独立处理器把结束结果交回原节点。
struct spawn_throttle_handler {
  // 强引用保证外层对象析构后节点数组仍可用于回调。
  boost::intrusive_ptr<spawn_throttle_impl> impl;
  // 直接引用领取时分配的节点，允许任务乱序结束。
  spawn_throttle_impl::child& c;
  // 该槽接收限流器针对本次任务发出的终止请求。
  boost::asio::cancellation_slot slot;

  // 接管实现引用，并从已构造的节点信号取得关联槽。
  spawn_throttle_handler(boost::intrusive_ptr<spawn_throttle_impl> impl,
                         spawn_throttle_impl::child& c)
    : impl(std::move(impl)), c(c), slot(c.signal->slot())
  {}

  // 向启动操作声明处理器关联的执行器类型。
  using executor_type = spawn_throttle_impl::executor_type;
  // 完成通知使用父协程上下文的执行器。
  executor_type get_executor() const noexcept
  {
    // 通过强引用获取执行器，不依赖外层限流对象仍在。
    return impl->get_executor();
  }

  // 声明可由异步框架查询的取消槽类型。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 返回当前任务的取消入口。
  cancellation_slot_type get_cancellation_slot() const noexcept
  {
    return slot;
  }

  // 在子协程退出时交付异常指针，成功时指针为空。
  void operator()(std::exception_ptr eptr)
  {
    // 由实现统一回收本次占用的节点并检查等待条件。
    impl->on_complete(c, eptr);
  }
};

// 为外层即将启动的子协程预留一个名额。
inline spawn_throttle_handler spawn_throttle_impl::get()
{
  // 先报告历史失败，抛出时尚未为新任务占位。
  report_exception(); // throw unreported exception

  // 达到并发上限时必须等至少一个任务结束。
  if (count >= limit) {
    // 正上限减一给新任务留出名额，等待期间的异常也会在此传播。
    wait_for(limit - 1);
  }

  // 取得空位后计数，直到对应完成处理器执行才归还。
  ++count;

  // move a free child to the outstanding list
  // 从空闲队首选取本次启动要绑定的节点。
  child& c = free.front();
  // 摘除原链接才能将同一个挂钩用于在途队列。
  free.pop_front();
  // 追加到队尾使后续取消策略能按启动顺序选取目标。
  outstanding.push_back(c);

  // spawn the coroutine with its associated cancellation signal
  // 为本轮任务构造新的取消信号。
  c.signal.emplace();
  // 返回带强引用和节点引用的处理器，实际启动由外层执行。
  return {this, c};
}

} // namespace ceph::async::detail
