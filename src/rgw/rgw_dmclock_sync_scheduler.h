// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 SUSE Linux Gmbh
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_dmclock_scheduler.h"
#include "rgw_dmclock_scheduler_ctx.h"

namespace rgw::dmclock {
// For a blocking SyncRequest we hold a reference to a cv and the caller must
// ensure the lifetime
// 队列持有请求副本，等待状态仍位于提交线程的栈上。
struct SyncRequest : public Request {
  // 每个请求独享一把锁，协调提交线程与放行或取消回调。
  std::mutex& req_mtx;
  // 等待线程借此在状态变化后重新竞争请求锁。
  std::condition_variable& req_cv;
  // 回调在锁内写入就绪或取消，等待者据此决定返回值。
  ReqState& req_state;
  // 借用调度器的计数器查询器，供出队后记账。
  GetClientCounters& counters;
  // 复制请求类别、到达时间和成本，同时保留等待对象的引用。
  explicit SyncRequest(client_id _id, Time started, Cost cost,
                       std::mutex& mtx, std::condition_variable& _cv,
                       ReqState& _state, GetClientCounters& counters):
    Request{_id, started, cost}, req_mtx(mtx), req_cv(_cv), req_state(_state), counters(counters) {};
};

// 通过推送队列唤醒阻塞的请求线程。
class SyncScheduler: public Scheduler {
public:
  // 将队列配置连同放行回调传给底层调度器。
  template <typename ...Args>
  SyncScheduler(CephContext *cct, GetClientCounters&& counters,
		Args&& ...args);
  // 析构前唤醒仍在排队的请求。
  ~SyncScheduler();

  // submit a blocking request for dmclock scheduling, this function waits until
  // the request is ready.
  // 入队成功后等待放行或取消，入队失败直接返回队列结果。
  int add_request(const client_id& client, const ReqParams& params,
		  const Time& time, Cost cost);


  // 取消全部等待者，已放行的业务不在队列内。
  void cancel();

  // 只唤醒指定类别中尚未放行的请求。
  void cancel(const client_id& client);

  // 队列移交请求所有权，由回调发布就绪状态。
  static void handle_request_cb(const client_id& c, std::unique_ptr<SyncRequest> req,
				PhaseType phase, Cost cost);
private:
  // 同步实现始终阻塞调用线程，不使用挂起上下文。
  int schedule_request_impl(const client_id& client, const ReqParams& params,
			    const Time& time, const Cost& cost,
			    optional_yield _y [[maybe_unused]]) override
  {
    return add_request(client, params, time, cost);
  }

  // 选择不延迟计算调度标签的队列配置。
  static constexpr bool IsDelayed = false;
  // 队列主动调用放行函数，提交者无需轮询。
  using Queue = crimson::dmclock::PushPriorityQueue<client_id, SyncRequest, IsDelayed>;
  // 移除回调接收队列转交的请求指针。
  using RequestRef = typename Queue::RequestRef;
  // 到达时间用粗粒度实时时钟换算排队时长。
  using Clock = ceph::coarse_real_clock;

  // 持有尚未放行的同步请求。
  Queue queue;
  // 借用网关运行上下文。
  CephContext const *cct;
  // 请求引用此查询器以取得对应类别的统计对象。
  GetClientCounters counters; //< provides per-client perf counters
};

// 转发队列参数并接管计数器查询器。
template <typename ...Args>
SyncScheduler::SyncScheduler(CephContext *cct, GetClientCounters&& counters,
			     Args&& ...args):
  queue(std::forward<Args>(args)...), cct(cct), counters(std::move(counters))
{}

} // namespace rgw::dmclock
