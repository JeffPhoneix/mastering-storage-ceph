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
#include <mutex>
#include <optional>
#include <boost/asio/append.hpp>
#include <boost/asio/associated_cancellation_slot.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/spawn.hpp>

namespace ceph::async {

namespace detail {

// handler wrapper that reacquires a lock immediately before completion
// 把重新取锁安排在实际恢复协程的执行线程上。
template <typename Handler, typename BasicLockable>
struct lock_handler {
  // 持有一次性恢复协程所需的原始完成处理器。
  Handler handler;
  // 借用等待方的锁对象，无锁等待时保留空指针。
  BasicLockable* lock = nullptr;

  // 接收派发时附带的完成参数，在交给协程前恢复加锁状态。
  template <typename ...Args>
  void operator()(Args&& ...args) {
    // 只有挂起前主动释放过锁的等待才需重新加锁。
    if (lock) {
      // 先取得原互斥量，恢复的协程才能继续访问受保护状态。
      lock->lock();
    }
    // 移交处理器和完成参数，锁仍由等待方的锁对象管理。
    std::move(handler)(std::forward<Args>(args)...);
  }
};

// deduction guide required by windows?
// 从处理器和锁指针推导包装类型，保留实际使用的锁接口。
template <typename Handler, typename BasicLockable>
lock_handler(Handler&&, BasicLockable*) -> lock_handler<Handler, BasicLockable>;

} // namespace detail

/// Captures a yield_context handler for deferred completion or cancellation.
// 每个对象只保存一个等待中的协程，调用方须串行安排登记、完成和取消。
template <typename Ret>
class yield_waiter {
 public:
  /// Function signature for the completion handler.
  // 错误码表示等待本身的结果，业务返回值可另行携带失败状态。
  using Signature = void(boost::system::error_code, Ret);

  // 初始没有处理器，必须先登记等待再交付结果。
  yield_waiter() = default;

  // copy and move are disabled because the cancellation handler captures 'this'
  // 取消槽保存当前地址，禁止复制构造并抑制隐式移动。
  yield_waiter(const yield_waiter&) = delete;
  // 禁止赋值替换已有等待关系，避免取消回调指向错误的状态。
  yield_waiter& operator=(const yield_waiter&) = delete;

  /// Returns true if there's a handler awaiting completion.
  // 有处理器时才允许调用完成接口。
  operator bool() const { return state.has_value(); }

  /// Returns false if there's a handler awaiting completion.
  // 空状态既可能尚未登记，也可能已经交出处理器。
  bool empty() const { return !state.has_value(); }

  /// Returns the captured completion handler's executor.
  /// Precondition: !empty()
  // 用统一的执行器类型表示不同协程的恢复目标。
  using executor_type = boost::asio::any_io_executor;
  // 仅在处理器仍由本对象保存时查询其执行器。
  executor_type get_executor() const
  {
    // 优先使用处理器关联的执行器，以工作守卫持有的执行器为后备。
    return boost::asio::get_associated_executor(
        state->handler, state->work.get_executor());
  }

  /// Suspends the given yield_context until the captured handler is invoked
  /// via complete() or cancel().
  // 登记只需等待返回值的协程，挂起时不操作外部锁。
  template <typename CompletionToken>
  auto async_wait(CompletionToken&& token)
  {
    // 按错误码和结果值的签名把令牌转换为恢复协程的处理器。
    return boost::asio::async_initiate<CompletionToken, Signature>(
        [this] (handler_type h) {
          // 从本次处理器取得上游发出取消信号的槽。
          auto slot = get_associated_cancellation_slot(h);
          // 未连接取消源时仍可正常等待外部完成通知。
          if (slot.is_connected()) {
            // 把本对象地址交给取消槽，收到信号时才能找到待完成的状态。
            slot.template emplace<op_cancellation>(this);
          }
          // 空指针告诉恢复包装器无需重取锁。
          constexpr std::unique_lock<std::mutex>* lock = nullptr;
          // 移入唯一的等待槽，重复登记会替换原处理器而不会排成队列。
          state.emplace(std::move(h), lock);
        }, token);
  }

  /// Suspends the given yield_context until the captured handler is invoked
  /// via complete() or cancel(). The given lock is released immediately before
  /// it suspends and reacquired immediately after it resumes.
  // 调用方持锁登记等待，锁对象本身须一直存活到协程恢复。
  template <typename CompletionToken>
  auto async_wait(std::unique_lock<std::mutex>& lock, CompletionToken&& token)
  {
    // 在发起阶段同时取得恢复处理器和调用方锁的引用。
    return boost::asio::async_initiate<CompletionToken, Signature>(
        [this, &lock] (handler_type h) {
          // 检查该协程是否提供了可接收取消信号的槽。
          auto slot = get_associated_cancellation_slot(h);
          // 只有连接到取消源时才安装处理器。
          if (slot.is_connected()) {
            // 取消也经过带锁的完成路径，恢复前同样会重新取锁。
            slot.template emplace<op_cancellation>(this);
          }
          // 先保存处理器和锁地址，避免其他持锁方看到尚未登记的等待。
          state.emplace(std::move(h), &lock);
          // 登记完成后再放开互斥量，让负责产生结果的一方进入临界区。
          lock.unlock(); // unlock before suspend
        }, token);
  }

  /// Schedule the completion handler with the given arguments.
  // 向已登记的协程交付一次结果，调用前必须确认状态非空。
  void complete(boost::system::error_code ec, Ret value)
  {
    // 移出处理器和工作守卫，使执行器在安排恢复期间仍有未完成工作。
    auto s = std::move(*state);
    // 派发可能立即恢复协程，先清空旧状态以免重入时再次消费。
    state.reset();
    // 允许在关联执行器上直接执行，持有待重取的互斥量时应推迟调用。
    boost::asio::dispatch(
        // 把错误码和移出的业务值绑定到恢复操作，即使延后执行也能取到结果。
        boost::asio::append(
            // 由包装器在调用原处理器之前按需取锁。
            detail::lock_handler{std::move(s.handler), s.lock},
            ec, std::move(value)));
  }

  /// Destroy the completion handler.
  // 关闭时直接销毁等待状态，不向协程派发取消结果。
  void shutdown()
  {
    // 同时释放处理器和工作守卫，解除对执行器的工作保留。
    state.reset();
  }

 private:
  // 按有返回值的签名选取有栈协程的恢复处理器类型。
  using handler_type = typename boost::asio::async_result<
      boost::asio::yield_context, Signature>::handler_type;
  // 工作守卫让关联执行器在等待外部通知期间保持工作状态。
  using work_guard = boost::asio::executor_work_guard<
      boost::asio::any_io_executor>;

  // 把一次等待的恢复目标、工作守卫和可选锁一起移交。
  struct handler_state {
    // 持有挂起协程的恢复入口。
    handler_type handler;
    // 等待尚未派发期间保留执行器工作。
    work_guard work;
    // 指向调用方持有的锁对象，不接管它的寿命。
    std::unique_lock<std::mutex>* lock = nullptr;

    // 先接收处理器，再从已保存的处理器构建工作守卫。
    handler_state(handler_type&& h, std::unique_lock<std::mutex>* lock)
      : handler(std::move(h)), work(make_work_guard(handler)), lock(lock)
    {}
  };
  // 只容纳一次等待，空值表示当前没有可交付结果的处理器。
  std::optional<handler_state> state;

  // 把上游取消信号转换成当前等待的错误完成。
  struct op_cancellation {
    // 借用等待者地址，取消源使用此地址时等待者必须仍存活。
    yield_waiter* self;
    // 登记时绑定本次等待所属对象。
    op_cancellation(yield_waiter* self) : self(self) {}
    // 按收到的取消类型决定是否唤醒协程。
    void operator()(boost::asio::cancellation_type type) {
      // 忽略空信号，其他取消类型都按等待中止处理。
      if (type != boost::asio::cancellation_type::none) {
        // 由等待者检查处理器是否已被正常完成路径取走。
        self->cancel();
      }
    }
  };

  // Cancel the coroutine with an operation_aborted error.
  // 取消只结束本次等待，外部业务操作的收尾由调用方负责。
  void cancel()
  {
    // 状态已移走时跳过，避免再次派发同一次等待。
    if (state) {
      // 以操作中止错误恢复，默认构造的占位值不能当作业务成功结果。
      complete(make_error_code(boost::asio::error::operation_aborted), Ret{});
    }
  }
};

// specialization for Ret=void
// 无返回值版本只传递等待错误，适用于等最后一份任务令牌归还。
template <>
class yield_waiter<void> {
 public:
  /// Function signature for the completion handler.
  // 恢复协程只需错误码，无需构造业务占位值。
  using Signature = void(boost::system::error_code);

  // 构造时没有待唤醒的协程。
  yield_waiter() = default;

  // copy and move are disabled because the cancellation handler captures 'this'
  // 保持取消槽引用的对象地址稳定，禁止复制并抑制隐式移动。
  yield_waiter(const yield_waiter&) = delete;
  // 已绑定的取消目标不能通过复制赋值改接另一份状态。
  yield_waiter& operator=(const yield_waiter&) = delete;

  /// Returns true if there's a handler awaiting completion.
  // 最后一份令牌归还时可据此判断是否已有协程在等。
  operator bool() const { return state.has_value(); }

  /// Returns false if there's a handler awaiting completion.
  // 没有处理器时不能直接调用完成接口。
  bool empty() const { return !state.has_value(); }

  /// Returns the captured completion handler's executor.
  /// Precondition: !empty()
  // 统一表示等待协程关联的执行器。
  using executor_type = boost::asio::any_io_executor;
  // 有等待者时可查询恢复目标，供调用方延后安排唤醒。
  executor_type get_executor() const
  {
    // 沿用原处理器的执行器关联，缺省时取工作守卫的执行器。
    return boost::asio::get_associated_executor(
        state->handler, state->work.get_executor());
  }

  /// Suspends the given yield_context until the captured handler is invoked
  /// via complete() or cancel().
  // 登记无锁等待，调用方自行维护任务计数等完成条件。
  template <typename CompletionToken>
  auto async_wait(CompletionToken&& token)
  {
    // 把令牌适配为只接收错误码的恢复处理器。
    return boost::asio::async_initiate<CompletionToken, Signature>(
        [this] (handler_type h) {
          // 查找当前协程关联的取消槽。
          auto slot = get_associated_cancellation_slot(h);
          // 没有上游取消源时跳过注册，仍保留正常唤醒路径。
          if (slot.is_connected()) {
            // 通过本对象接收取消请求，最终把中止错误交给协程。
            slot.template emplace<op_cancellation>(this);
          }
          // 无锁路径给恢复包装器传入空指针。
          constexpr std::unique_lock<std::mutex>* lock = nullptr;
          // 保存唯一的处理器，等待期间不得再次登记覆盖它。
          state.emplace(std::move(h), lock);
        }, token);
  }

  /// Suspends the given yield_context until the captured handler is invoked
  /// via complete() or cancel(). The given lock is released immediately before
  /// it suspends and reacquired immediately after it resumes.
  // 持锁等待时把挂起前释放和恢复前重取配成一对。
  template <typename CompletionToken>
  auto async_wait(std::unique_lock<std::mutex>& lock, CompletionToken&& token)
  {
    // 在发起回调内完成登记和解锁，借用的锁对象须跨越挂起期。
    return boost::asio::async_initiate<CompletionToken, Signature>(
        [this, &lock] (handler_type h) {
          // 提取本次等待的取消通道。
          auto slot = get_associated_cancellation_slot(h);
          // 连接了取消源才绑定本对象。
          if (slot.is_connected()) {
            // 取消时复用正常派发流程，确保错误返回前也能取回锁。
            slot.template emplace<op_cancellation>(this);
          }
          // 先发布恢复入口和锁地址，再允许其他持锁方唤醒它。
          state.emplace(std::move(h), &lock);
          // 交出互斥量，使负责完成条件的线程能进入临界区。
          lock.unlock(); // unlock before suspend
        }, token);
  }

  /// Schedule the completion handler with the given arguments.
  // 取得一次唤醒权并派发错误码，调用方须保证已有等待者。
  void complete(boost::system::error_code ec)
  {
    // 把工作守卫随处理器移出，保留到派发调用结束。
    auto s = std::move(*state);
    // 先清空状态，允许恢复后的协程立即登记下一次等待。
    state.reset();
    // 派发可能内联取锁，持锁唤醒的调用方可像 AsyncWaiter 那样延后执行完成操作。
    boost::asio::dispatch(
        boost::asio::append(
            // 将错误码交给包装器，重取可选锁后才恢复协程。
            detail::lock_handler{std::move(s.handler), s.lock}, ec));
  }

  /// Destroy the completion handler.
  // 执行环境关闭时丢弃等待，不再调度恢复操作。
  void shutdown()
  {
    // 销毁保存的处理器并释放执行器工作守卫。
    state.reset();
  }

 private:
  // 选择只传递错误码的协程恢复入口类型。
  using handler_type = typename boost::asio::async_result<
      boost::asio::yield_context, Signature>::handler_type;
  // 用工作守卫维持等待期间的执行器工作计数。
  using work_guard = boost::asio::executor_work_guard<
      boost::asio::any_io_executor>;

  // 一次无值等待所需的状态随完成操作整体移出。
  struct handler_state {
    // 保存实际负责恢复协程的处理器。
    handler_type handler;
    // 保留工作直到安排唤醒或关闭等待。
    work_guard work;
    // 有锁等待借用原锁对象，无锁等待以空指针区分。
    std::unique_lock<std::mutex>* lock = nullptr;

    // 从已移入的处理器取得执行器关联，并记住恢复时要取的锁。
    handler_state(handler_type&& h, std::unique_lock<std::mutex>* lock)
      : handler(std::move(h)), work(make_work_guard(handler)), lock(lock)
    {}
  };
  // 可选状态只记录是否有等待者，不代替调用方的在途计数。
  std::optional<handler_state> state;

  // 将协程取消信号转交给当前无值等待。
  struct op_cancellation {
    // 只借用等待对象，信号处理不延长对象寿命。
    yield_waiter* self;
    // 安装回调时记下等待对象的地址。
    op_cancellation(yield_waiter* self) : self(self) {}
    // 检查上游信号是否实际请求取消。
    void operator()(boost::asio::cancellation_type type) {
      // 空信号不改变等待状态。
      if (type != boost::asio::cancellation_type::none) {
        // 非空信号触发一次带错误码的唤醒尝试。
        self->cancel();
      }
    }
  };

  // Cancel the coroutine with an operation_aborted error.
  // 取消与正常唤醒共用同一个处理器。
  void cancel()
  {
    // 已派发或已关闭时没有可取消的等待。
    if (state) {
      // 用操作中止错误恢复，调用方可通过绑定的错误码识别取消。
      complete(make_error_code(boost::asio::error::operation_aborted));
    }
  }
};

} // namespace ceph::async

namespace boost::asio {

// forward the handler's associated executor, allocator, cancellation slot, etc
// 让加锁包装器保留原处理器的执行器、分配器和取消槽等关联属性。
template <template <typename, typename> class Associator,
          typename Handler, typename BasicLockable, typename DefaultCandidate>
struct associator<Associator,
    ceph::async::detail::lock_handler<Handler, BasicLockable>, DefaultCandidate>
  : Associator<Handler, DefaultCandidate>
{
  // 查询没有显式后备值的属性时直接查看内部处理器。
  static auto get(const ceph::async::detail::lock_handler<Handler, BasicLockable>& h) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler);
  }
  // 调用方指定后备值时也把该值传给内部处理器的属性查询。
  static auto get(const ceph::async::detail::lock_handler<Handler, BasicLockable>& h,
                  const DefaultCandidate& c) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler, c);
  }
};

} // namespace boost::asio
