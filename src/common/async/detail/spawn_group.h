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
#include <boost/asio/execution/executor.hpp>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include "common/async/cancel_on_error.h"
#include "common/async/co_waiter.h"
#include "common/async/service.h"
#include "include/scope_guard.h"

namespace ceph::async::detail {

// 预先声明组实现，供完成令牌转换得到的处理器引用。
template <boost::asio::execution::executor Executor>
class spawn_group_impl;

// A cancellable co_spawn() completion handler that notifies the spawn_group
// upon completion. This holds a reference to the implementation in order to
// extend its lifetime. This is required for per-op cancellation because the
// cancellation_signals must outlive these coroutine frames.
// 作为协程启动操作的完成处理器，把各分片的结束通知汇入同一组。
template <typename Executor>
class spawn_group_handler {
  // 处理器通过相同执行器类型定位组实现。
  using impl_type = spawn_group_impl<Executor>;
  // 使用组的计数类型保存本次分配的编号。
  using size_type = typename impl_type::size_type;
  // 持有实现以保证外层组释放后已交出的取消槽仍有信号源。
  boost::intrusive_ptr<impl_type> impl;
  // 启动操作通过此槽接收本任务的终止请求。
  boost::asio::cancellation_slot slot;
  // 记录领取处理器的先后顺序，与回调顺序无关。
  size_type index;
 public:
  // 将组的强引用和同一下标对应的取消槽一起交给处理器。
  spawn_group_handler(boost::intrusive_ptr<impl_type> impl,
                      boost::asio::cancellation_slot slot, size_type index)
      : impl(std::move(impl)), slot(std::move(slot)), index(index)
  {}

  // 声明关联执行器类型，供异步启动操作查询。
  using executor_type = typename impl_type::executor_type;
  // 把完成回调关联到组使用的执行器。
  executor_type get_executor() const noexcept
  {
    // 从仍被持有的实现取得执行器副本。
    return impl->get_executor();
  }

  // 暴露关联槽类型，使启动操作能接入组取消。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 返回本次领取的槽，只接收对应信号源的请求。
  cancellation_slot_type get_cancellation_slot() const noexcept
  {
    return slot;
  }

  // 子协程结束时向组报告本次领取的序号和异常。
  void operator()(std::exception_ptr eptr)
  {
    // 空异常表示成功，仍须向组交回一次完成通知。
    impl->child_complete(index, eptr);
  }
};

// Reference-counted spawn group implementation.
// 组只分配处理器并汇总结果，调用者须串行访问组状态和非原子引用计数。
template <boost::asio::execution::executor Executor>
class spawn_group_impl :
    public boost::intrusive_ref_counter<spawn_group_impl<Executor>,
        boost::thread_unsafe_counter>,
    public service_list_base_hook
{
 public:
  // 组容量和计数使用十六位无符号数，调用方需确保分片数可表示。
  using size_type = uint16_t;

  // 按执行器所属上下文登记关闭服务，并固定本批可用的槽数。
  spawn_group_impl(Executor ex, size_type limit,
                   cancel_on_error on_error)
    : svc(boost::asio::use_service<service<spawn_group_impl>>(
            boost::asio::query(ex, boost::asio::execution::context))),
      ex(ex),
      // 一次分配所有信号，避免新增任务时移动已有信号。
      signals(std::make_unique<boost::asio::cancellation_signal[]>(limit)),
      limit(limit), on_error(on_error)
  {
    // register for service_shutdown() notifications
    // 允许上下文关闭时清理仍挂起的组等待。
    svc.add(*this);
  }
  // 实现随最后一个强引用释放，届时撤销登记。
  ~spawn_group_impl()
  {
    // 若服务已先行摘链，此处无需再次操作链表。
    svc.remove(*this);
  }

  // 关联执行器保留调用方传入的类型，例如分片恢复使用的串行执行器。
  using executor_type = Executor;
  // 供外层组和各处理器查询共同的执行器。
  executor_type get_executor() const noexcept
  {
    return ex;
  }

  // 外层组用作完成令牌时，每次启动都在这里领取一个处理器。
  spawn_group_handler<executor_type> completion()
  {
    // 按本批累计领取数检查容量，单个回调完成不会腾出序号。
    if (spawned >= limit) {
      // 拒绝超限请求时保持原计数，已领取的处理器仍须完成。
      throw std::length_error("spawn group maximum size exceeded");
    }
    // 先记入待收齐的总数，旧值就是本次的信号下标。
    const size_type index = spawned++;
    // 返回的强引用覆盖子协程使用取消槽的整个期间。
    return {boost::intrusive_ptr{this}, signals[index].slot(), index};
  }

  // 接收一次结束通知，必要时请求取消同批其他任务。
  void child_complete(size_type index, std::exception_ptr e)
  {
    // 只有异常退出才检查连带取消策略。
    if (e) {
      // 保留最先回报的异常，后续失败仍参与取消判断。
      if (!eptr) {
        eptr = e;
      }
      // 全部取消覆盖已经领取的整个序号区间。
      if (on_error == cancel_on_error::all) {
        cancel_from(0);
      // 后续取消只看领取顺序，先领取但尚未结束的任务继续执行。
      } else if (on_error == cancel_on_error::after) {
        // 从当前序号之后开始，跳过失败任务本身。
        cancel_from(index + 1);
      }
    }
    // 成功和失败均推进计数，最后到达的处理器负责通知等待者。
    if (++completed == spawned) {
      // 若尚无等待者，完成计数仍可供稍后的等待直接读取。
      complete();
    }
  }

  // 父协程等待所有已领取的处理器回报，再统一接收本批错误。
  boost::asio::awaitable<void, executor_type> wait()
  {
    // 已收齐或从未领取处理器时直接进入批次重置。
    if (completed < spawned) {
      // 正常由最后一个回调恢复，等待自身被取消时会在此抛出并跳过批次重置。
      co_await waiter.get();
    }

    // clear for reuse
    // 在报告子任务异常前归零，使捕获该异常后也能开始新批次。
    completed = 0;
    spawned = 0;

    // 有失败记录才向等待方传播异常。
    if (eptr) {
      // 先清除记录再重抛，避免污染下一轮恢复。
      std::rethrow_exception(std::exchange(eptr, nullptr));
    }
  }

  // 主动取消和外层析构都可请求整批终止。
  void cancel()
  {
    // 从零号槽开始，保留计数等待实际退出。
    cancel_from(0);
  }

  // 执行上下文关闭时丢弃挂起的等待操作。
  void service_shutdown()
  {
    // 释放等待处理器，不伪造分片恢复完成。
    waiter.shutdown();
  }

 private:
  // 借用执行上下文的服务以接收关闭通知。
  service<spawn_group_impl>& svc;
  // 保存一个等待整批结束的父协程处理器。
  co_waiter<void, executor_type> waiter;
  // 组回调关联的执行器，串行性取决于调用方选择。
  executor_type ex;
  // 槽按领取序号索引，信号由实现统一持有。
  std::unique_ptr<boost::asio::cancellation_signal[]> signals;
  // 保存本批首个到达的异常直到等待方取走。
  std::exception_ptr eptr;
  // 两次重置之间允许领取的处理器总数。
  const size_type limit;
  // 本批已领取数，同时给出下一个可用下标。
  size_type spawned = 0;
  // 实际回报数，发出取消请求本身不会增加它。
  size_type completed = 0;
  // 出错时选择全部、后续或不连带取消。
  const cancel_on_error on_error;

  // 对指定起点及其后的已分配信号发出终止请求。
  void cancel_from(size_type begin)
  {
    // 逐个访问已领取的序号，不以完成数推断哪些任务还在运行。
    for (size_type i = begin; i < spawned; i++) {
      // 仅发送信号，协程退出仍经原处理器回报。
      signals[i].emit(boost::asio::cancellation_type::terminal);
    }
  }

  // 将本批收齐事件交给等待器，错误在等待函数中单独读取。
  void complete()
  {
    // 仅有父协程已登记时才需要派发恢复。
    if (waiter.waiting()) {
      // 空异常指针表示等待条件已满足，不能据此判断所有分片成功。
      waiter.complete(nullptr);
    }
  }
};

} // namespace ceph::async::detail
