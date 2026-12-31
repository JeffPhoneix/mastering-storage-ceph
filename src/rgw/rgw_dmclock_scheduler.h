// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *           (C) 2019 SUSE LLC
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "common/ceph_time.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/async/yield_context.h"
#include "rgw_dmclock.h"

namespace rgw::dmclock {

// 调度参数由请求入口传入，当前入口使用默认初始化值。
using crimson::dmclock::ReqParams;
// 出队阶段区分保留份额和按权重分配的服务。
using crimson::dmclock::PhaseType;
// 队列触及类别上限时的策略由前端选择。
using crimson::dmclock::AtLimit;
// 请求开始时间按秒表示，可与调度时钟相减。
using crimson::dmclock::Time;
// 取调度时刻以计算等待时长。
using crimson::dmclock::get_time;

// 按类别借用计数器，关闭统计时调用者须容许空指针。
/// function to provide client counters
using GetClientCounters = std::function<PerfCounters*(client_id)>;

// 排队期间保留出队和取消记账所需的信息。
struct Request {
  // 选择本次请求所属的参数和统计槽位。
  client_id client;
  // 入口从请求时间转换得到，出队延迟从此刻算起。
  Time started;
  // 入队增加的成本在出队或取消时按原值扣回。
  Cost cost;
};

// 同步调度器用这三个状态决定等待线程能否继续。
enum class ReqState {
  // 条件变量即使被唤醒也要等状态改变。
  Wait,
  // 已获调度资格，可以返回请求处理路径。
  Ready,
  // 队列移除请求后通知等待方走取消路径。
  Cancelled
};

// 把调度收尾绑定到请求作用域，正常返回和提前退出均会析构。
template <typename F>
class Completer {
public:
  // 接管可调用对象，推迟到持有者析构时才调用。
  Completer(F &&f): f(std::move(f)) {}
  // Default constructor is needed as we need to create an empty completer
  // that'll be move assigned later in process request
  // 请求尚未选出操作时先持有空回调。
  Completer() = default;
  // 离开请求作用域时检查是否装入了调度收尾动作。
  ~Completer() {
    // 空的函数包装器可直接销毁，例如入口没有调度器时。
    if (f) {
      // 通知调度器收尾，操作结果和协议回包由请求层负责。
      f();
    }
  }
  // 禁止复制，避免两个持有者各自执行同一收尾动作。
  Completer(const Completer&) = delete;
  Completer& operator=(const Completer&) = delete;
  // 返回值经移动交给请求局部变量，入口用空对象接收。
  Completer(Completer&& other) = default;
  Completer& operator=(Completer&& other) = default;
private:
  // 保存回调本身，绑定的调度器仍由前端持有。
  F f;
};

// 统一不同调度实现的无参完成通知。
using SchedulerCompleter = Completer<std::function<void()>>;

// 向请求层同时交付准入结果和作用域结束时的通知。
class Scheduler  {
public:
  // 调用方须保留返回的完成对象直到请求收尾，且调度器须活得更久。
  auto schedule_request(const client_id& client, const ReqParams& params,
			const Time& time, const Cost& cost,
			optional_yield yield)
  {
    // 异步实现借助传入的协程等待放行或错误，简单限流器直接检查并发数。
    int r = schedule_request_impl(client,params,time,cost,yield);
    // 即使返回负值也绑定回调，简单限流器在拒绝前已经递增在途数。
    return std::make_pair(r,SchedulerCompleter(std::bind(&Scheduler::request_complete,this)));
  }
  // 默认无需归还名额，异步实现还会触发下一轮调度。
  virtual void request_complete() {};

  // 前端通过基类指针销毁具体调度器。
  virtual ~Scheduler() {};
private:
  // 实现返回零表示可以继续认证，负值交由入口提前回包。
  virtual int schedule_request_impl(const client_id&, const ReqParams&,
				    const Time&, const Cost&,
				    optional_yield) = 0;
};

} // namespace rgw::dmclock
