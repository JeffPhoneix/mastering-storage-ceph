// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "common/async/completion.h"

#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/io_context.hpp>
#include "rgw_dmclock_scheduler.h"
#include "rgw_dmclock_scheduler_ctx.h"

namespace rgw::dmclock {
  namespace async = ceph::async;

/*
 * A dmclock request scheduling service for use with boost::asio.
 *
 * An asynchronous dmclock priority queue, where scheduled requests complete
 * on a boost::asio executor.
 */
// 将网关请求放入拉取式优先队列，通过异步完成通知交付执行名额。
class AsyncScheduler : public md_config_obs_t, public Scheduler {
 public:
  // 计时器绑定传入的事件循环，其他调度参数转交队列。
  template <typename ...Args> // args forwarded to PullPriorityQueue ctor
  AsyncScheduler(CephContext *cct, boost::asio::io_context& context,
            GetClientCounters&& counters, md_config_obs_t *observer,
            Args&& ...args);
  // 取消排队项并解除已注册的配置观察关系。
  ~AsyncScheduler();

  // 完成处理默认使用事件循环的执行器。
  using executor_type = boost::asio::io_context::executor_type;

  /// return the default executor for async_request() callbacks
  // 请求没有另行指定执行器时可沿用计时器所在上下文。
  executor_type get_executor() noexcept {
    return timer.get_executor();
  }

  /// submit an async request for dmclock scheduling. the given completion
  /// handler will be invoked with (error_code, PhaseType) when the request
  /// is ready or canceled. on success, this grants a throttle unit that must
  /// be returned with a call to request_complete()
  // 完成通知区分获准执行和出错，成功取得的名额须在请求结束时归还。
  template <typename CompletionToken>
  auto async_request(const client_id& client, const ReqParams& params,
                     const Time& time, Cost cost, CompletionToken&& token);

  /// returns a throttle unit granted by async_request()
  // 归还一个执行名额并触发下一次拉取。
  void request_complete() override;

  /// cancel all queued requests, invoking their completion handlers with an
  /// operation_aborted error and default-constructed result
  // 撤销全部排队请求和计时等待。
  void cancel();

  /// cancel all queued requests for a given client, invoking their completion
  /// handler with an operation_aborted error and default-constructed result
  // 撤销单个类别后继续调度其他类别。
  void cancel(const client_id& client);

  // 由外部观察者提供关注项，缺省只列并发上限。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 应用配置后刷新队列的客户端参数。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;

 private:
  // 通用请求入口需要可挂起的调用上下文等待异步许可。
  int schedule_request_impl(const client_id& client, const ReqParams& params,
                            const Time& time, const Cost& cost,
                            optional_yield yield_ctx) override;

  // 在队列中使用非延迟的调度标签计算方式。
  static constexpr bool IsDelayed = false;
  // 调度器主动拉取当前可执行的请求。
  using Queue = crimson::dmclock::PullPriorityQueue<client_id, Request, IsDelayed>;
  // 队列持有以请求基类表示的完成对象。
  using RequestRef = typename Queue::RequestRef;
  // 未放行的请求在此等待时间条件和并发名额。
  Queue queue; //< dmclock priority queue

  // 回调同时传递调度错误和放行阶段。
  using Signature = void(boost::system::error_code, PhaseType);
  // 完成对象内嵌请求基类，出队后可恢复原处理器。
  using Completion = async::Completion<Signature, async::AsBase<Request>>;

  // 使用粗粒度实时时钟解释队列给出的绝对时间。
  using Clock = ceph::coarse_real_clock;
  // 等待与请求处理共用事件循环。
  using Timer = boost::asio::basic_waitable_timer<Clock,
        boost::asio::wait_traits<Clock>, executor_type>;
  // 保存下一次拉取的唤醒点，新期限会取消旧等待。
  Timer timer; //< timer for the next scheduled request

  // 借用配置所属的网关上下文。
  CephContext *const cct;
  // 可选观察者负责更新按客户端读取的调度参数。
  md_config_obs_t *const observer; //< observer to update ClientInfoFunc
  // 按客户端类别查询统计对象。
  GetClientCounters counters; //< provides per-client perf counters

  /// max request throttle
  // 原子上限允许配置回调在请求处理期间更新。
  std::atomic<int64_t> max_requests;
  // 记录放行和归还的差额，排队本身不增加此值。
  std::atomic<int64_t> outstanding_requests = 0;

  /// set a timer to process the next request
  // 按绝对时间预约拉取，零时刻用于尽快重查。
  void schedule(const Time& time);

  /// process ready requests, then schedule the next pending request
  // 在执行器线程中拉取，直到队列不能继续放行或名额用尽。
  void process(const Time& now);
};


// 初始化拉取队列、唤醒计时器和并发限制。
template <typename ...Args>
AsyncScheduler::AsyncScheduler(CephContext *cct, boost::asio::io_context& context,
                               GetClientCounters&& counters,
                               md_config_obs_t *observer, Args&& ...args)
  : queue(std::forward<Args>(args)...),
    timer(context), cct(cct), observer(observer),
    counters(std::move(counters)),
    max_requests(cct->_conf.get_val<int64_t>("rgw_max_concurrent_requests"))
{
  // 非正配置按无限制处理，避免零上限让队列永久停顿。
  if (max_requests <= 0) {
    max_requests = std::numeric_limits<int64_t>::max();
  }
  // 仅传入观察者时才向配置系统注册本对象。
  if (observer) {
    cct->_conf.add_observer(this);
  }
}

// 将完成令牌包装成可由队列暂存的请求。
template <typename CompletionToken>
auto AsyncScheduler::async_request(const client_id& client,
                              const ReqParams& params,
                              const Time& time, Cost cost,
                              CompletionToken&& token)
{
  // 由令牌决定调用方是挂起等待还是接收异步回调。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, auto ex, const client_id& client,
              const ReqParams& params, const Time& time, Cost cost) {
        // allocate the Request and add it to the queue
        // 把到达时间、类别和成本放入完成对象，供出队使用。
        auto completion = Completion::create(ex, std::move(handler),
                                             Request{client, time, cost});
        // cast to unique_ptr<Request>
        // 临时转为基类指针，仍由唯一指针管理同一个对象。
        auto req = RequestRef{std::move(completion)};
        // 成功时队列接管请求，拒绝时下方仍需取回完成对象。
        int r = queue.add_request(std::move(req), client, params, time, cost);
        // 入队成功只触发调度，实际许可由拉取路径发出。
        if (r == 0) {
          // schedule an immediate call to process() on the executor
          // 以已到期的时间唤醒执行器重新检查队列。
          schedule(crimson::dmclock::TimeZero);
          if (auto c = counters(client)) {
            c->inc(queue_counters::l_qlen);
            c->inc(queue_counters::l_cost, cost);
          }
        } else {
          // post the error code
          // 入队失败将队列返回值封装成系统错误。
          boost::system::error_code ec(r, boost::system::system_category());
          // cast back to Completion
          // 从未被队列接管的指针恢复具体完成类型。
          auto completion = static_cast<Completion*>(req.release());
          // 投递失败通知，阶段参数只是错误路径的占位值。
          async::post(std::unique_ptr<Completion>{completion},
                      ec, PhaseType::priority);
          if (auto c = counters(client)) {
            c->inc(queue_counters::l_limit);
            c->inc(queue_counters::l_limit_cost, cost);
          }
        }
      }, token, get_executor(), client, params, time, cost);
}

// 简单限流只比较并发数量，超额立即返回重试错误。
class SimpleThrottler : public md_config_obs_t, public dmclock::Scheduler {
public:
  // 从运行配置读取初始上限并建立独立统计。
  SimpleThrottler(CephContext *cct) :
    max_requests(cct->_conf.get_val<int64_t>("rgw_max_concurrent_requests")),
    counters(cct, "simple-throttler")
  {
    // 非正值用可表示的最大计数代替。
    if (max_requests <= 0) {
      max_requests = std::numeric_limits<int64_t>::max();
    }
    // 注册自身以接收并发上限变化。
    cct->_conf.add_observer(this);
  }

  // 此实现只关心全局并发限制。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {std::string{"rgw_max_concurrent_requests"}};
  }

  // 热更新仅改变后续准入判断，不撤销已进入的请求。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override
  {
    // 只有该配置发生变化才重新读取上限。
    if (changed.count("rgw_max_concurrent_requests")) {
      auto new_max = conf.get_val<int64_t>("rgw_max_concurrent_requests");
      max_requests = new_max > 0 ? new_max : std::numeric_limits<int64_t>::max();
    }
  }

  // 请求收尾时抵消准入检查中的递增。
  void request_complete() override {
    --outstanding_requests;
    if (auto c = counters();
        c != nullptr) {
      c->inc(throttle_counters::l_outstanding, -1);
    }

  }

private:
  // 忽略类别和成本，所有请求都占用一个计数单位。
  int schedule_request_impl(const client_id&, const ReqParams&,
                            const Time&, const Cost&,
                            optional_yield) override {
    auto c = counters();
    if (c != nullptr) {
      c->inc(throttle_counters::l_outstanding);
    }
    // 原子后增以旧值判断是否已满，拒绝路径同样依赖完成器归还计数。
    if (outstanding_requests++ >= max_requests) {
      if (c != nullptr) {
        c->inc(throttle_counters::l_throttle);
      }
      // 网关上层将可重试错误转换为限流响应。
      return -EAGAIN;
    }

    return 0 ;
  }

  // 动态配置的并发上限以请求数计。
  std::atomic<int64_t> max_requests;
  // 包含已尝试准入但尚未执行完成回调的请求。
  std::atomic<int64_t> outstanding_requests = 0;
  // 记录简单限流器自身的在途和拒绝统计。
  ThrottleCounters counters;
};

} // namespace rgw::dmclock
