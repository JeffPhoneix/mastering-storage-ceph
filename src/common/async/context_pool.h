// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_ASYNC_CONTEXT_POOL_H
#define CEPH_COMMON_ASYNC_CONTEXT_POOL_H

#include <concepts>
#include <cstdint>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/executor_work_guard.hpp>

#include "common/ceph_mutex.h"
#include "common/Thread.h"

namespace ceph::async {
// 多条工作线程共同驱动一个上下文，由池统一启动和回收。
class io_context_pool {
  // 保存待汇合的工作线程，非空时再次启动不会调整线程数。
  std::vector<std::thread> threadvec;
  // 所有线程从同一上下文取得工作，回调可能并行执行。
  boost::asio::io_context ioctx;
  // 守卫使暂时没有任务的 run 仍可等待新工作。
  std::optional<boost::asio::executor_work_guard<
		  boost::asio::io_context::executor_type>> guard;
  // 保护线程集合和守卫的启停切换，不串行化业务回调。
  ceph::mutex m = make_mutex("ceph::io_context_pool::m");

  // 调用者持有池锁，且不能在待汇合的工作线程上调用。
  void cleanup() noexcept {
    // 先撤销保活，使没有其他工作时 run 可以自然返回。
    guard = std::nullopt;
    // 逐个等待本轮启动的线程退出。
    for (auto& th : threadvec) {
      // 等待期间仍持池锁，工作线程不能依赖重新进入启停接口才能退出。
      th.join();
    }
    // 清空已汇合的句柄，让下次启动能创建新一批线程。
    threadvec.clear();
  }
public:
  // 默认只构造上下文，稍后由调用者决定线程数。
  io_context_pool() noexcept {}

  // 立即启动指定数量的线程，传入值需能由启动接口的十六位计数表示。
  io_context_pool(std::int64_t threadcnt) noexcept {
    start(threadcnt);
  }
  // 为每个新线程提供进入事件循环前的初始化动作。
  template<std::invocable<> Init>
  io_context_pool(std::int64_t threadcnt, Init&& init) noexcept {
    // 将初始化函数转交带初始化的启动路径。
    start(threadcnt, std::forward<Init>(init));
  }
  // 析构前先停止并汇合工作线程，避免继续访问池成员。
  ~io_context_pool() {
    stop();
  }
  // 启动共享事件循环，线程数非正时循环不会创建线程。
  void start(std::int16_t threadcnt) noexcept {
    // 与并发启动、自然收尾和主动停止互斥。
    auto l = std::scoped_lock(m);
    // 已经有线程时保持原规模。
    if (threadvec.empty()) {
      // 先建立守卫，避免首个线程因暂时无工作而退出。
      guard.emplace(boost::asio::make_work_guard(ioctx));
      // 清除上一轮停止状态后再进入 run。
      ioctx.restart();
      // 每轮追加一个工作线程，直到达到指定数量。
      for (std::int16_t i = 0; i < threadcnt; ++i) {
	// 线程闭包借用池对象，析构前必须汇合。
	threadvec.emplace_back(make_named_thread("io_context_pool",
						 [this] {
						   // 驱动共享上下文直到停止或所有工作耗尽。
						   ioctx.run();
						 }));
      }
    }
  }
  // 允许调用者在线程本地完成初始化后再接收任务。
  template<std::invocable<> Init>
  void start(std::int16_t threadcnt, Init&& init) noexcept {
    // 在同一临界区检查和创建线程，防止重复启动。
    auto l = std::scoped_lock(m);
    // 已启动的线程不会因本次调用重新初始化。
    if (threadvec.empty()) {
      // 初始化期间也保持上下文有工作。
      guard.emplace(boost::asio::make_work_guard(ioctx));
      // 允许已停止的上下文再次处理任务。
      ioctx.restart();
      // 为每条线程创建各自的初始化闭包。
      for (std::int16_t i = 0; i < threadcnt; ++i) {
	threadvec.emplace_back(make_named_thread("io_context_pool",
						 // 按值捕获初始化函数，启动函数返回后副本仍有效。
						 [this, init] {
						   // 在新线程中执行一次初始化。
						   init();
						   // 初始化完成后才从共享队列接收回调。
						   ioctx.run();
						 }));
      }
    }
  }
  // 等待工作自然耗尽，外部守卫或长驻操作可能延长等待。
  void finish() noexcept {
    // 防止汇合过程中另一线程重新启动池。
    auto l = std::scoped_lock(m);
    // 无工作线程时直接返回。
    if (!threadvec.empty()) {
      // 仅释放本池守卫，保留运行中上下文继续处理工作的机会。
      cleanup();
    }
  }
  // 主动要求事件循环退出，不保证排队任务都已执行。
  void stop() noexcept {
    // 串行化停止请求和线程句柄回收。
    auto l = std::scoped_lock(m);
    // 只对已启动的线程集合执行停止流程。
    if (!threadvec.empty()) {
      // 先通知各 run 返回，尚未执行的工作可能留到重启后。
      ioctx.stop();
      // 再撤销守卫并等待工作线程实际退出。
      cleanup();
    }
  }

  // 借出池内上下文，调用者须确保池仍存活。
  boost::asio::io_context& get_io_context() {
    return ioctx;
  }
  // 让要求上下文引用的接口直接使用此池。
  operator boost::asio::io_context&() {
    return ioctx;
  }
  // 暴露共享上下文对应的执行器类型。
  using executor_type = boost::asio::io_context::executor_type;
  // 返回可投递工作的执行器，不会隐式启动线程。
  boost::asio::io_context::executor_type get_executor() {
    return ioctx.get_executor();
  }
};
}

#endif // CEPH_COMMON_ASYNC_CONTEXT_POOL_H
