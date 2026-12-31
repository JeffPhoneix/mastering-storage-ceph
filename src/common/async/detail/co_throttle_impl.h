// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Red Hat <contact@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <memory>
#include <optional>
#include <boost/asio/append.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/execution/executor.hpp>
#include <boost/intrusive/list.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include "common/async/cancel_on_error.h"
#include "common/async/co_waiter.h"
#include "common/async/service.h"
#include "include/ceph_assert.h"

namespace ceph::async::detail {

// Coroutine throttle implementation. This is reference-counted so the
// co_spawn() completion handlers can extend the implementation's lifetime.
// This is required for per-op cancellation because the cancellation_signals
// must outlive their coroutine frames.
// 父协程按在途数限制并发，调用与回调须串行访问链表和非原子引用计数。
template <boost::asio::execution::executor Executor>
class co_throttle_impl :
    public boost::intrusive_ref_counter<co_throttle_impl<Executor>,
        boost::thread_unsafe_counter>,
    public service_list_base_hook
{
 public:
  // 保留执行器类型以匹配子协程和等待操作的返回类型。
  using executor_type = Executor;
  // 向外层和协程启动操作提供同一执行器。
  executor_type get_executor() const { return ex; }

  // 根据并发上限一次分配所有节点，并接入上下文关闭通知。
  co_throttle_impl(const executor_type& ex, size_t limit,
                   cancel_on_error on_error)
    : svc(boost::asio::use_service<service<co_throttle_impl>>(
            boost::asio::query(ex, boost::asio::execution::context))),
      ex(ex), limit(limit), on_error(on_error),
      // 固定数组地址，让完成处理器在挂起期间可以引用节点。
      children(new child[limit])
  {
    // register for service_shutdown() notifications
    // 服务关闭时可据此找到尚未恢复的父协程。
    svc.add(*this);

    // initialize the free list
    // 初始化时全部名额可用，按数组顺序加入空闲队列。
    for (size_t i = 0; i < limit; i++) {
      // 链表只链接数组元素，不转移节点的存储所有权。
      free.push_back(children[i]);
    }
  }
  // 最后一个实现引用消失时结束服务登记。
  ~co_throttle_impl()
  {
    // 若关闭流程已经摘链，移除操作会跳过该节点。
    svc.remove(*this);
  }

  // 等到本次提交有空位后启动子协程，返回时子协程可能仍在运行。
  auto spawn(boost::asio::awaitable<void, executor_type> cr,
             size_t smaller_limit)
      -> boost::asio::awaitable<void, executor_type>
  {
    // 启用连带取消时先报告旧错误，避免继续启动本次任务。
    if (unreported_exception && on_error != cancel_on_error::none) {
      // 取走异常后重抛，后续等待不会再次报告同一记录。
      std::rethrow_exception(std::exchange(unreported_exception, nullptr));
    }

    // 单次限制只能收紧总并发上限，两者都需为正数。
    const size_t current_limit = std::min(smaller_limit, limit);
    // 在途数达到或超过本次上限时，必须先为新协程留出一个位置。
    if (count >= current_limit) {
      // 临时调低上限时可能要等多个任务结束才能满足目标。
      co_await wait_for(current_limit - 1);
      // 挂起期间可能新增失败，启用取消策略时在占位前复查。
      if (unreported_exception && on_error != cancel_on_error::none) {
        // 抛出时尚未取走空闲节点，当前协程也尚未提交。
        std::rethrow_exception(std::exchange(unreported_exception, nullptr));
      }
    }

    // 在启动前计入在途数，使完成路径能与本次占位配对。
    ++count;

    // move a free child to the outstanding list
    // 每个可用名额都应有一个尚未链接到在途队列的节点。
    ceph_assert(!free.empty());
    // 取空闲队首，节点地址在本轮运行期间不变。
    child& c = free.front();
    // 一个侵入式挂钩只能属于一条链表，先从空闲队列摘下。
    free.pop_front();
    // 按启动顺序追加，便于出错时定位后续任务。
    outstanding.push_back(c);

    // spawn the coroutine with its associated cancellation signal
    // 为复用的节点建立本轮独立的取消信号。
    c.signal.emplace();
    // 清除旧取消标记，使正常回调按在途链表摘除节点。
    c.canceled = false;

    // 将协程移交执行器，完成处理器同时持有实现和对应节点。
    boost::asio::co_spawn(get_executor(), std::move(cr),
        // 绑定本轮信号槽，让取消请求只发往这个子协程。
        boost::asio::bind_cancellation_slot(c.signal->slot(),
            child_completion{this, c}));

    // 不连带取消时也会在提交后检查旧错误，此处抛出时新任务已提交。
    if (unreported_exception) {
      // 清空待报告记录再把异常交给父协程。
      std::rethrow_exception(std::exchange(unreported_exception, nullptr));
    }
  }

  // 等在途数降为零，再报告尚未取走的子协程异常。
  auto wait()
      -> boost::asio::awaitable<void, executor_type>
  {
    // 已无在途任务时仍需检查之前留下的错误。
    if (count > 0) {
      // 目标为零，已请求取消但尚未回调的任务也要等。
      co_await wait_for(0);
    }
    // 只传播尚未被提交路径取走的异常。
    if (unreported_exception) {
      // 在控制权交给异常处理方之前清空记录。
      std::rethrow_exception(std::exchange(unreported_exception, nullptr));
    }
  }

  // 请求终止当前队列中的任务，名额仍由各自的结束回调归还。
  void cancel()
  {
    // 每轮重新取队首，允许发送信号时同步触发完成。
    while (!outstanding.empty()) {
      child& c = outstanding.front();
      // 先移出在途链表，避免重入时再次选中同一节点。
      outstanding.pop_front();

      // 标明回调无需再摘链，且不记录此次取消后的异常。
      c.canceled = true;
      // 发出终止请求，此时不能据此减少在途数。
      c.signal->emit(boost::asio::cancellation_type::terminal);
    }
  }

  // 上下文关闭时清理父协程等待所持有的资源。
  void service_shutdown()
  {
    // 丢弃处理器，不按达到阈值的正常路径恢复父协程。
    waiter.shutdown();
  }

 private:
  // 从执行上下文借用的关闭通知服务。
  service<co_throttle_impl>& svc;
  // 子协程运行所用的执行器，多线程下需要外部保证串行访问。
  executor_type ex;
  // 固定节点总数，也是同时占用名额的上限。
  const size_t limit;
  // 决定失败时的取消范围及提交前是否先抛旧异常。
  const cancel_on_error on_error;

  // 已占位但尚未回调的数量，可能大于在途链表长度。
  size_t count = 0;
  // 唯一等待者可恢复时允许剩下的最大任务数。
  size_t wait_for_count = 0;

  // 仅保留尚未报告的首个非取消路径异常。
  std::exception_ptr unreported_exception;

  // track each spawned coroutine for cancellation. these are stored in an
  // array, and recycled after each use via the free list
  // 每个节点对应一个可回收的并发名额。
  struct child : boost::intrusive::list_base_hook<> {
    // 占用时构造信号，完成回调中销毁后才可复用。
    std::optional<boost::asio::cancellation_signal> signal;
    // 真值表示取消路径已摘链，仍需等待回调归还名额。
    bool canceled = false;
  };
  // 数组拥有节点，链表和完成处理器只引用其中的元素。
  std::unique_ptr<child[]> children;

  // 链表不另存长度，在途数由独立计数维护。
  using child_list = boost::intrusive::list<child,
        boost::intrusive::constant_time_size<false>>;
  // 按提交顺序存放尚可选中取消的任务。
  child_list outstanding;
  // 只含可立即分配给下一次提交的节点。
  child_list free;

  // 等待空位和等待全部结束共用一个父协程等待器。
  co_waiter<void, executor_type> waiter;

  // return an awaitable that completes once count <= target_count
  // 记录本次恢复阈值并把挂起操作交给父协程。
  auto wait_for(size_t target_count)
      -> boost::asio::awaitable<void, executor_type>
  {
    // 提交等待使用上限减一，收尾等待使用零。
    wait_for_count = target_count;
    // 等待器保存恢复处理器，取消等待可单独抛出操作中止异常。
    return waiter.get();
  }

  // 每个结束回调负责归还一个节点，并在必要时触发连带取消。
  void on_complete(child& c, std::exception_ptr eptr)
  {
    // 不论退出原因如何，都在收到回调时扣减一次在途数。
    --count;

    // 已经请求取消的任务只回收资源，不把退出异常当作新失败。
    if (c.canceled) {
      // if the child was canceled, it was already removed from outstanding
      // 取消方应已将节点从待取消列表或在途列表摘除。
      ceph_assert(!c.is_linked());
      // 清除本轮标记并释放信号，使节点可以重新分配。
      c.canceled = false;
      c.signal.reset();
      // 到此才允许后续提交复用该节点。
      free.push_back(c);
    } else {
      // move back to the free list
      // 正常完成路径仍须从在途列表摘除本节点。
      ceph_assert(c.is_linked());
      // 保存删除位置的后继，作为只取消后续任务的起点。
      auto next = outstanding.erase(outstanding.iterator_to(c));
      // 先释放旧信号再归还名额，避免下一轮沿用旧槽。
      c.signal.reset();
      free.push_back(c);

      // 只有异常结束才需要选择其他取消对象。
      if (eptr) {
        // 已有待报告异常时保留原记录，但仍执行本次取消策略。
        if (eptr && !unreported_exception) {
          unreported_exception = eptr;
        }

        // handle cancel_on_error. cancellation signals may recurse into
        // on_complete(), so move the entries into a separate list first
        // 用独立链表隔离本轮目标，防止发送信号时重入修改遍历范围。
        child_list to_cancel;
        // 后续策略选取失败节点之后仍在运行的任务。
        if (on_error == cancel_on_error::after) {
          // 只搬移后缀，较早提交的节点仍留在原队列。
          to_cancel.splice(to_cancel.end(), outstanding,
                           next, outstanding.end());
        // 全部策略移走整个剩余队列，默认策略保持临时列表为空。
        } else if (on_error == cancel_on_error::all) {
          to_cancel = std::move(outstanding);
        }

        // 逐个摘下取消对象后再发信号，允许回调立即归还节点。
        for (auto i = to_cancel.begin(); i != to_cancel.end();) {
          child& c = *i;
          // 保存下一位置，当前节点在信号发出后可能已被复用。
          i = to_cancel.erase(i);

          // 回调依据此标记跳过二次摘链和异常传播。
          c.canceled = true;
          // 请求终止当前子协程，实际完成仍由其处理器确认。
          c.signal->emit(boost::asio::cancellation_type::terminal);
        }
      }
    }

    // maybe wake the waiter
    // 重入可能已经恢复父协程，须同时检查等待器和剩余数量。
    if (waiter.waiting() && count <= wait_for_count) {
      // 仅通知阈值已满足，异常由提交或等待路径另行取走。
      waiter.complete(nullptr);
    }
  }

  // 将一次子协程完成绑定到具体的限流器和节点。
  struct child_completion {
    // 强引用让节点数组与取消信号存活到回调释放。
    boost::intrusive_ptr<co_throttle_impl> impl;
    // 引用本轮占用的数组元素，避免按完成顺序猜测节点。
    child& c;

    // 把正常结束或异常退出统一交给回收路径。
    void operator()(std::exception_ptr eptr) {
      // 按原节点归还名额并重新判断父协程能否继续。
      impl->on_complete(c, eptr);
    }
  };
};

} // namespace ceph::async::detail
