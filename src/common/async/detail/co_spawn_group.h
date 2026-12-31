// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <exception>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/execution/executor.hpp>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include "common/async/cancel_on_error.h"
#include "common/async/co_waiter.h"
#include "common/async/service.h"
#include "include/scope_guard.h"

namespace ceph::async::detail {

// 先声明组实现，让完成处理器能持有指向组的强引用。
template <boost::asio::execution::executor Executor>
class co_spawn_group_impl;

// A cancellable co_spawn() completion handler that notifies the co_spawn_group
// upon completion. This holds a reference to the implementation in order to
// extend its lifetime. This is required for per-op cancellation because the
// cancellation_signals must outlive these coroutine frames.
// 每次直接提交一个无返回值的协程时，组为它配一个可取消的完成处理器。
template <typename Executor>
class co_spawn_group_handler {
  // 组与处理器使用同一种执行器，完成时回到组内记账。
  using impl_type = co_spawn_group_impl<Executor>;
  // 沿用组内编号宽度以定位本次提交的信号。
  using size_type = typename impl_type::size_type;
  // 延长组及其信号数组的寿命，直到处理器释放引用。
  boost::intrusive_ptr<impl_type> impl;
  // 向本协程暴露独立的取消通道。
  boost::asio::cancellation_slot slot;
  // 保存提交序号，异常时据此识别后提交的协程。
  size_type index;
 public:
  // 接管组引用并固定本次提交使用的槽和序号。
  co_spawn_group_handler(boost::intrusive_ptr<impl_type> impl,
                         boost::asio::cancellation_slot slot, size_type index)
      : impl(std::move(impl)), slot(std::move(slot)), index(index)
  {}

  // 向异步框架声明完成处理器的关联执行器类型。
  using executor_type = typename impl_type::executor_type;
  // 让完成通知使用组提供的执行器。
  executor_type get_executor() const noexcept
  {
    // 组引用使这里不必访问可能已析构的外层对象。
    return impl->get_executor();
  }

  // 声明关联槽类型，使框架能查询取消入口。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 返回与本次提交的信号配对的槽。
  cancellation_slot_type get_cancellation_slot() const noexcept
  {
    return slot;
  }

  // 子协程结束时把异常指针和固定序号一起交回组。
  void operator()(std::exception_ptr eptr)
  {
    // 正常结束也要以空异常指针参与完成计数。
    impl->child_complete(index, eptr);
  }
};

// Reference-counted spawn group implementation.
// 组按批次收齐完成通知，非原子引用计数和状态更新要求调用方串行访问。
template <boost::asio::execution::executor Executor>
class co_spawn_group_impl :
    public boost::intrusive_ref_counter<co_spawn_group_impl<Executor>,
        boost::thread_unsafe_counter>,
    public service_list_base_hook
{
 public:
  // 容量、序号与完成数均为十六位无符号数，外层传入的容量需可表示。
  using size_type = uint16_t;

  // 从执行器取得关闭服务并按本批上限预留独立信号。
  co_spawn_group_impl(Executor ex, size_type limit,
                      cancel_on_error on_error)
    : svc(boost::asio::use_service<service<co_spawn_group_impl>>(
            boost::asio::query(ex, boost::asio::execution::context))),
      ex(ex),
      // 数组使已交给协程的槽在后续提交时仍对应原信号。
      signals(std::make_unique<boost::asio::cancellation_signal[]>(limit)),
      limit(limit), on_error(on_error)
  {
    // register for service_shutdown() notifications
    // 让上下文关闭时能销毁尚未恢复的父协程处理器。
    svc.add(*this);
  }
  // 最后一个引用释放时解除服务登记。
  ~co_spawn_group_impl()
  {
    // 服务关闭已摘链时移除操作可直接返回。
    svc.remove(*this);
  }

  // 对外保持传入执行器的具体类型。
  using executor_type = Executor;
  // 提交子协程和关联完成处理器都从这里获取执行器。
  executor_type get_executor() const noexcept
  {
    return ex;
  }

  // 按回调到达顺序记录失败，按提交序号决定取消范围。
  void child_complete(size_type index, std::exception_ptr e)
  {
    // 仅异常退出触发错误策略，正常退出直接参与计数。
    if (e) {
      // 尚未记录失败时保留本批第一个到达的异常。
      if (!eptr) {
        eptr = e;
      }
      // 全部取消策略向当前已分配的所有槽发信号。
      if (on_error == cancel_on_error::all) {
        cancel_from(0);
      // 只取消后续任务时，分界点取失败协程的下一序号。
      } else if (on_error == cancel_on_error::after) {
        // 若失败者是最后一次提交，扫描区间为空。
        cancel_from(index + 1);
      }
    }
    // 每个回调都计一次，发出取消信号不能代替完成通知。
    if (++completed == spawned) {
      // 当前批次已收齐，尝试恢复正在等待的父协程。
      complete();
    }
  }

  // 接管待运行的协程，并在启动时绑定组内完成处理器。
  void spawn(boost::asio::awaitable<void, executor_type> cr)
  {
    // 先由完成处理器分配序号，再由执行器运行子协程。
    boost::asio::co_spawn(get_executor(), std::move(cr), completion());
  }

  // 等待本批结束并在向父协程报告异常前重置批次。
  boost::asio::awaitable<void, executor_type> wait()
  {
    // 空批次或回调已全部到达时无需挂起。
    if (completed < spawned) {
      // 等待本身被取消时会在此抛出，跳过下方批次重置，子协程异常则另存于组内。
      co_await waiter.get();
    }

    // clear for reuse
    // 正常通过等待点后清零两个计数，下一批可从首槽开始。
    completed = 0;
    spawned = 0;

    // 本批有失败时取走异常，避免下一批重复报告。
    if (eptr) {
      // 在抛出前清空组内异常指针。
      std::rethrow_exception(std::exchange(eptr, nullptr));
    }
  }

  // 外层主动取消或析构时向所有已提交序号请求终止。
  void cancel()
  {
    // 从首槽开始发送，完成数仍由各自回调推进。
    cancel_from(0);
  }

  // 上下文关闭时释放父协程的等待处理器。
  void service_shutdown()
  {
    // 直接销毁等待状态，不走正常完成通知。
    waiter.shutdown();
  }

 private:
  // 服务由执行上下文持有，负责关闭时回访本组。
  service<co_spawn_group_impl>& svc;
  // 单个等待器保存正在等本批结束的父协程。
  co_waiter<void, executor_type> waiter;
  // 子协程及其完成处理器共享的执行器。
  executor_type ex;
  // 每个序号对应一个信号，数组随组实现存活。
  std::unique_ptr<boost::asio::cancellation_signal[]> signals;
  // 空指针表示本批尚未观察到异常退出。
  std::exception_ptr eptr;
  // 限制两次批次重置之间可分配的序号总数。
  const size_type limit;
  // 下一次分配的下标，也等于本批已经分配的处理器数。
  size_type spawned = 0;
  // 已收到的回调数，包含异常退出的协程。
  size_type completed = 0;
  // 固定出错时的取消范围，默认策略不连带取消。
  const cancel_on_error on_error;

  // 从指定提交序号开始请求终止，不等待各协程响应。
  void cancel_from(size_type begin)
  {
    // 仅访问本批已经分配过的槽，未使用的尾部保持不动。
    for (size_type i = begin; i < spawned; i++) {
      // 终止信号由关联槽接收，是否退出要等完成处理器回报。
      signals[i].emit(boost::asio::cancellation_type::terminal);
    }
  }

  // 收齐回调时只通知已挂起的父协程。
  void complete()
  {
    // 若父协程还没调用等待接口，保留计数供它直接检查。
    if (waiter.waiting()) {
      // 用空异常恢复等待，留给等待函数统一重置并重抛。
      waiter.complete(nullptr);
    }
  }

  // 为一次提交预留固定下标并构造带组引用的处理器。
  co_spawn_group_handler<executor_type> completion()
  {
    // 即使早先的协程已完成，批次重置前也不会复用其序号。
    if (spawned >= limit) {
      // 超限在分配前抛出，不增加本批提交数。
      throw std::length_error("spawn group maximum size exceeded");
    }
    // 取递增前的值作为从零开始的数组下标。
    const size_type index = spawned++;
    // 让处理器持有实现并只关联该序号的取消槽。
    return {boost::intrusive_ptr{this}, signals[index].slot(), index};
  }
};

} // namespace ceph::async::detail
