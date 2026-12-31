// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/async/completion.h"
#include "rgw_dmclock_async_scheduler.h"
#include "rgw_dmclock_scheduler.h"

using namespace std::literals;

namespace rgw::dmclock {

// 先撤销等待中的请求，再移除配置订阅。
AsyncScheduler::~AsyncScheduler()
{
  cancel();
  // 仅构造时注册过的实例需要注销。
  if (observer) {
    cct->_conf.remove_observer(this);
  }
}

// 返回配置系统应向本调度器转发的键集合。
std::vector<std::string> AsyncScheduler::get_tracked_keys() const noexcept
{
  // 存在委托时直接采用其完整清单。
  if (observer) {
    return observer->get_tracked_keys();
  }
  // 缺省委托时只声明并发限制键。
  return {"rgw_max_concurrent_requests"s};
}
// 让队列在配置变化后立即重新评估待处理请求。
void AsyncScheduler::handle_conf_change(const ConfigProxy& conf,
                                        const std::set<std::string>& changed)
{
  // 先让委托更新客户端参数，队列随后才能读取新值。
  if (observer) {
    observer->handle_conf_change(conf, changed);
  }
  // 并发上限独立于各客户端的调度参数。
  if (changed.count("rgw_max_concurrent_requests")) {
    auto new_max = conf.get_val<int64_t>("rgw_max_concurrent_requests");
    // 与构造时一致，非正值解除实际并发限制。
    max_requests = new_max > 0 ? new_max : std::numeric_limits<int64_t>::max();
  }
  // 刷新队列已缓存的客户端信息。
  queue.update_client_infos();
  // 即使没有新请求到来，放宽配置也可能让旧请求获准。
  schedule(crimson::dmclock::TimeZero);
}

// 将异步准入结果转换为网关请求处理器使用的整数状态。
int AsyncScheduler::schedule_request_impl(const client_id& client,
                                          const ReqParams& params,
                                          const Time& time, const Cost& cost,
                                          optional_yield yield_ctx)
{
    // 该实现要求调用者可挂起，没有阻塞等待分支。
    ceph_assert(yield_ctx);

    auto &yield = yield_ctx.get_yield_context();
    boost::system::error_code ec;
    // 挂起到放行、拒绝或取消通知到达，错误写入局部变量。
    async_request(client, params, time, cost, yield[ec]);

    // 出错时不把回调中的阶段当成成功许可。
    if (ec){
      // 统一映射暂时不可用错误，供前端识别限流。
      if (ec == boost::system::errc::resource_unavailable_try_again)
        return -EAGAIN;
      else
        // 其余错误按负值回传，包括等待被取消。
        return -ec.value();
    }

    // 返回零只表示可以开始处理请求。
    return 0;
}

// 由请求完成器归还计数，再让等待者竞争空出的名额。
void AsyncScheduler::request_complete()
{
  // 此处无条件递减，调用路径需要与准入时的计数配对。
  --outstanding_requests;
  if(auto c = counters(client_id::count)){
    c->inc(throttle_counters::l_outstanding, -1);
  }
  // 立即重查因并发上限而暂停拉取的队列。
  schedule(crimson::dmclock::TimeZero);
}

// 撤销仍在队列内的所有请求，已经放行的请求不在其中。
void AsyncScheduler::cancel()
{
  ClientSums sums;

  // 逐项从请求基类恢复出保存原处理器的完成对象。
  queue.remove_by_req_filter([&] (RequestRef&& request) {
      inc(sums, request->client, request->cost);
      // 释放基类指针后立即用具体类型的唯一指针接管。
      auto c = static_cast<Completion*>(request.release());
      // 以操作中止通知等待者，调度阶段不代表获得名额。
      Completion::dispatch(std::unique_ptr<Completion>{c},
                           boost::asio::error::operation_aborted,
                           PhaseType::priority);
      // 标记该项应被移出队列。
      return true;
    });
  // 清空队列后取消预定的下一次拉取。
  timer.cancel();

  for (size_t i = 0; i < client_count; i++) {
    if (auto c = counters(static_cast<client_id>(i))) {
      on_cancel(c, sums[i]);
    }
  }
}

// 仅终止指定客户端类别的排队等待。
void AsyncScheduler::cancel(const client_id& client)
{
  ClientSum sum;

  // 队列交出每个被移除的请求，其他类别保留。
  queue.remove_by_client(client, false, [&] (RequestRef&& request) {
      sum.count++;
      sum.cost += request->cost;
      // 从请求中取回完成处理器的唯一所有权。
      auto c = static_cast<Completion*>(request.release());
      // 派发取消结果，等待协程可据错误结束。
      Completion::dispatch(std::unique_ptr<Completion>{c},
                           boost::asio::error::operation_aborted,
                           PhaseType::priority);
    });
  if (auto c = counters(client)) {
    on_cancel(c, sum);
  }
  // 队首可能改变，重新计算余下请求何时可执行。
  schedule(crimson::dmclock::TimeZero);
}

// 将队列的绝对秒值转换为计时器期限。
void AsyncScheduler::schedule(const Time& time)
{
  // 重设期限可能使前一次等待收到取消通知。
  timer.expires_at(Clock::from_double(time));
  // 回调借用调度器，正常触发时对象须仍有效。
  timer.async_wait([this] (boost::system::error_code ec) {
      // process requests unless the wait was canceled. note that a canceled
      // wait may execute after this AsyncScheduler destructs
      // 忽略被替换或撤销的等待，避免重复拉取。
      if (ec != boost::asio::error::operation_aborted) {
        // 使用实际唤醒时间评估请求，允许计时器延迟触发。
        process(get_time());
      }
    });
}

// 在同一次唤醒中批量放行已经满足调度约束的请求。
void AsyncScheduler::process(const Time& now)
{
  // must run in the executor. we should only invoke completion handlers if the
  // executor is running
  // 断言当前线程正在运行所属事件循环。
  assert(get_executor().running_in_this_thread());

  ClientSums rsums, psums;

  // 每次拉取前复查在途数，计数达到上限就停止。
  while (outstanding_requests < max_requests) {
    // 本轮始终使用同一个时间快照。
    auto pull = queue.pull_request(now);

    // 无请求时停止计时，等后续入队重新唤醒。
    if (pull.is_none()) {
      // no pending requests, cancel the timer
      timer.cancel();
      break;
    }
    // 有请求但尚未到允许时间时只安排一次未来唤醒。
    if (pull.is_future()) {
      // update the timer based on the future time
      // 采用队列计算的绝对期限，避免忙等。
      schedule(pull.getTime());
      break;
    }
    // 先占用名额再投递成功通知，使回调得到许可时已记账。
    ++outstanding_requests;
    if(auto c = counters(client_id::count)){
      c->inc(throttle_counters::l_outstanding);
    }

    // complete the request
    // 交出请求前保存阶段、时间和成本，投递后不能再访问原对象。
    auto& r = pull.get_retn();
    auto client = r.client;
    auto phase = r.phase;
    auto started = r.request->started;
    auto cost = r.request->cost;
    // 将出队请求还原成唯一拥有的完成对象。
    auto c = static_cast<Completion*>(r.request.release());
    // 异步投递成功和实际放行阶段，业务结束另由完成器通知。
    Completion::post(std::unique_ptr<Completion>{c},
                     boost::system::error_code{}, phase);

    if (auto c = counters(client)) {
      // 当前时间减到达时间得到排队延迟。
      auto lat = Clock::from_double(now) - Clock::from_double(started);
      if (phase == PhaseType::reservation) {
        inc(rsums, client, cost);
        c->tinc(queue_counters::l_res_latency, lat);
      } else {
        inc(psums, client, cost);
        c->tinc(queue_counters::l_prio_latency, lat);
      }
    }
  }

  // 满额时不继续拉取，后续归还名额会再次触发调度。
  if (outstanding_requests >= max_requests) {
    if(auto c = counters(client_id::count)){
      c->inc(throttle_counters::l_throttle);
    }
  }

  for (size_t i = 0; i < client_count; i++) {
    if (auto c = counters(static_cast<client_id>(i))) {
      on_process(c, rsums[i], psums[i]);
    }
  }
}

} // namespace rgw::dmclock
