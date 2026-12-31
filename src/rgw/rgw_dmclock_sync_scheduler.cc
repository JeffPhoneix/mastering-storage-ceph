// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_dmclock_scheduler.h"
#include "rgw_dmclock_sync_scheduler.h"
#include "rgw_dmclock_scheduler_ctx.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

namespace rgw::dmclock {

// 销毁调度器前让所有仍排队的提交线程退出等待。
SyncScheduler::~SyncScheduler()
{
  cancel();
}

// 为一次提交建立独立的等待状态，直到终态可见才离开栈帧。
int SyncScheduler::add_request(const client_id& client, const ReqParams& params,
                               const Time& time, Cost cost)
{
  // 请求锁只保护本次等待状态，不用于串行化整个队列。
  std::mutex req_mtx;
  std::condition_variable req_cv;
  // 初始等待状态可能在提交线程真正睡眠前就被回调改写。
  ReqState rstate {ReqState::Wait};
  // 队列中的请求通过引用访问这些栈对象。
  auto req = SyncRequest{client, time, cost, req_mtx, req_cv, rstate, counters};
  // 按传入的到达时间和成本提交，返回值决定是否需要等待。
  int r = queue.add_request_time(req, client, params, time, cost);
  // 接收成功才计入排队数量和成本。
  if (r == 0) {
    if (auto c = counters(client)) {
      c->inc(queue_counters::l_qlen);
      c->inc(queue_counters::l_cost, cost);
    }
    // 触发队列重新调度，此时尚未持有请求锁。
    queue.request_completed();
    // Perform a blocking wait until the request callback is called
    {
      // 与放行和取消回调使用同一把锁检查终态。
      std::unique_lock lock{req_mtx};
      // 等待期间释放锁，恢复后重查谓词，兼容提前通知和虚假唤醒。
      req_cv.wait(lock, [&rstate] {return rstate != ReqState::Wait;});
    }
    // 被移除的请求不能继续执行业务，单独返回连接中止。
    if (rstate == ReqState::Cancelled) {
      //FIXME: decide on error code for cancelled request
      r = -ECONNABORTED;
    }
  } else {
      // post the error code
    // 入队拒绝时没有等待者要唤醒，保留原返回值。
    if (auto c = counters(client)) {
      c->inc(queue_counters::l_limit);
      c->inc(queue_counters::l_limit_cost, cost);
    }
  }
  return r;
}

// 推送队列选中请求后通知提交者可以开始执行。
void SyncScheduler::handle_request_cb(const client_id &c,
                                      std::unique_ptr<SyncRequest> req,
                                      PhaseType phase, Cost cost)
{
  // 先锁住提交者的等待状态，防止通知与检查交错。
  { std::lock_guard<std::mutex> lg(req->req_mtx);
    // 写入就绪再通知，等待者重新取得锁后即可离开栈帧。
    req->req_state = ReqState::Ready;
    req->req_cv.notify_one();
  }

  // 解锁后仅使用请求自身信息和调度器统计入口。
  if (auto ctr = req->counters(c)) {
    // 到达至放行的时间差只包含排队阶段。
    auto lat = Clock::from_double(get_time()) - Clock::from_double(req->started);
    if (phase == PhaseType::reservation){
      ctr->tinc(queue_counters::l_res_latency, lat);
      ctr->inc(queue_counters::l_res);
      if (cost) ctr->inc(queue_counters::l_res_cost);
    } else if (phase == PhaseType::priority){
      ctr->tinc(queue_counters::l_prio_latency, lat);
      ctr->inc(queue_counters::l_prio);
      if (cost) ctr->inc(queue_counters::l_prio_cost);
    }
    ctr->dec(queue_counters::l_qlen);
    if (cost) ctr->dec(queue_counters::l_cost);
  }
}


// 从队列撤销指定类别的请求，逐一通知对应提交线程。
void SyncScheduler::cancel(const client_id& client)
{
  ClientSum sum;

  // 仅移除仍由队列持有的项。
  queue.remove_by_client(client, false, [&](RequestRef&& request)
    {
      sum.count++;
      sum.cost += request->cost;
      {
        // 持请求锁发布取消，避免等待线程错过状态变化。
        std::lock_guard <std::mutex> lg(request->req_mtx);
        request->req_state = ReqState::Cancelled;
        // 通知结束再解锁，此后不能继续使用等待线程的栈对象。
        request->req_cv.notify_one();
      }
    });
  if (auto c = counters(client)) {
    on_cancel(c, sum);
  }

  // 移除一个类别后让其余排队请求重新竞争。
  queue.request_completed();
}

// 清空所有排队项并解除各自的阻塞等待。
void SyncScheduler::cancel()
{
  ClientSums sums;

  // 过滤回调对每个待移除请求都会执行一次。
  queue.remove_by_req_filter([&](RequestRef&& request) -> bool
           {
             inc(sums, request->client, request->cost);
             {
               // 每轮只持有当前请求的锁，逐个写入取消状态并通知。
               std::lock_guard<std::mutex> lg(request->req_mtx);
               request->req_state = ReqState::Cancelled;
               request->req_cv.notify_one();
             }
             // 返回真让队列移除已通知的请求。
             return true;
           });

  for (size_t i = 0; i < client_count; i++) {
    if (auto c = counters(static_cast<client_id>(i))) {
      on_cancel(c, sums[i]);
    }
  }
}

} // namespace rgw::dmclock
