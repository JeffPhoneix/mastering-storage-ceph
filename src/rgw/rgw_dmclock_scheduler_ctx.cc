// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *           (C) 2019 SUSE Linux LLC
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */
#include "rgw_dmclock_scheduler_ctx.h"

using namespace std::literals;

namespace rgw::dmclock {

// 将启动时的配置转换成队列可查询的参数。
ClientConfig::ClientConfig(CephContext *cct)
{
  // 首次入队前就需要各类保留速率、权重和上限。
  update(cct->_conf);
}

// 以操作类别直接定位参数，调用者不能传入 count。
ClientInfo* ClientConfig::operator()(client_id client)
{
  // 返回向量内部地址，重建参数时旧元素失效。
  return &clients[static_cast<size_t>(client)];
}

// 异步调度器转发此列表以订阅分类参数和全局并发上限。
std::vector<std::string> ClientConfig::get_tracked_keys() const noexcept
{
  return {
    // 管理类的三个键分别控制保留速率、权重和速率上限。
    "rgw_dmclock_admin_res"s,
    "rgw_dmclock_admin_wgt"s,
    "rgw_dmclock_admin_lim"s,
    // 认证服务独立调整配额。
    "rgw_dmclock_auth_res"s,
    "rgw_dmclock_auth_wgt"s,
    "rgw_dmclock_auth_lim"s,
    // 数据操作共用这一组读写参数。
    "rgw_dmclock_data_res"s,
    "rgw_dmclock_data_wgt"s,
    "rgw_dmclock_data_lim"s,
    // 元数据操作使用最后一组分类参数。
    "rgw_dmclock_metadata_res"s,
    "rgw_dmclock_metadata_wgt"s,
    "rgw_dmclock_metadata_lim"s,
    // 此键由异步调度器另行读取，不占用类别槽位。
    "rgw_max_concurrent_requests"s
  };
}

// 按枚举次序重建参数，保证直接下标查询与配置对应。
void ClientConfig::update(const ConfigProxy& conf)
{
  // 先销毁旧元素，避免重复通知把新配置追加到旧表之后。
  clients.clear();
  // 每次追加前静态核对编号，枚举换序时必须同步调整构造顺序。
  static_assert(0 == static_cast<int>(client_id::admin));
  // 管理操作排在首位，构造参数依次为保留量、权重、上限。
  clients.emplace_back(conf.get_val<double>("rgw_dmclock_admin_res"),
                       conf.get_val<double>("rgw_dmclock_admin_wgt"),
                       conf.get_val<double>("rgw_dmclock_admin_lim"));
  // 认证类必须紧随管理类。
  static_assert(1 == static_cast<int>(client_id::auth));
  // 读取认证接口独立的三个调度参数。
  clients.emplace_back(conf.get_val<double>("rgw_dmclock_auth_res"),
                       conf.get_val<double>("rgw_dmclock_auth_wgt"),
                       conf.get_val<double>("rgw_dmclock_auth_lim"));
  // 数据类固定使用第三个槽位。
  static_assert(2 == static_cast<int>(client_id::data));
  // 对象读写从同一组配置获得调度份额。
  clients.emplace_back(conf.get_val<double>("rgw_dmclock_data_res"),
                       conf.get_val<double>("rgw_dmclock_data_wgt"),
                       conf.get_val<double>("rgw_dmclock_data_lim"));
  // 元数据类补齐最后一个有效下标。
  static_assert(3 == static_cast<int>(client_id::metadata));
  // 采用元数据配置，供未覆盖类别选择的操作查询。
  clients.emplace_back(conf.get_val<double>("rgw_dmclock_metadata_res"),
                       conf.get_val<double>("rgw_dmclock_metadata_wgt"),
                       conf.get_val<double>("rgw_dmclock_metadata_lim"));
}

// 配置通知到达时整体刷新，后续由调度器更新队列参数。
void ClientConfig::handle_conf_change(const ConfigProxy& conf,
                                      const std::set<std::string>& changed)
{
  // 即使仅并发上限变化也重读全部类别。
  update(conf);
}

// 预建四组队列指标和一组跨类别的并发指标。
ClientCounters::ClientCounters(CephContext *cct)
{
  // 按管理类枚举值保存句柄，查询时沿用同一下标。
  clients[static_cast<size_t>(client_id::admin)] =
      queue_counters::build(cct, "dmclock-admin");
  // 认证服务的排队成本单独累计。
  clients[static_cast<size_t>(client_id::auth)] =
      queue_counters::build(cct, "dmclock-auth");
  // 数据队列区分放行、拒绝和取消。
  clients[static_cast<size_t>(client_id::data)] =
      queue_counters::build(cct, "dmclock-data");
  // 元数据队列有自己的等待时长样本。
  clients[static_cast<size_t>(client_id::metadata)] =
      queue_counters::build(cct, "dmclock-metadata");
  // 全局槽位使用并发指标编号，不能按队列指标访问。
  clients[static_cast<size_t>(client_id::count)] =
      throttle_counters::build(cct, "dmclock-scheduler");
}

// 将本次出队的单个请求并入所属阶段的分类小计。
void inc(ClientSums& sums, client_id client, Cost cost)
{
  // 调用方通过选择汇总数组区分阶段。
  auto& sum = sums[static_cast<size_t>(client)];
  // 每个请求只增加一次计数。
  sum.count++;
  // 成本沿用入队值，允许与次数不同。
  sum.cost += cost;
}

// 把已从队列移除的批次从等待量转为取消累计量。
void on_cancel(PerfCounters *c, const ClientSum& sum)
{
  // 跳过本批没有取消请求的类别。
  if (sum.count) {
    // 等待请求数减少，取消总数等量增加。
    c->dec(queue_counters::l_qlen, sum.count);
    c->inc(queue_counters::l_cancel, sum.count);
  }
  // 零成本请求仍可在上面计次，此处独立判断成本。
  if (sum.cost) {
    // 从当前积压成本中转出本批取消的份额。
    c->dec(queue_counters::l_cost, sum.cost);
    c->inc(queue_counters::l_cancel_cost, sum.cost);
  }
}

// 在一轮调度结束时按类别结算两个出队阶段。
void on_process(PerfCounters* c, const ClientSum& rsum, const ClientSum& psum)
{
  // 保留份额放行的请求只计入保留阶段。
  if (rsum.count) {
    c->inc(queue_counters::l_res, rsum.count);
  }
  // 保留成本按实际总量累加。
  if (rsum.cost) {
    c->inc(queue_counters::l_res_cost, rsum.cost);
  }
  // 优先级放行次数与保留次数分开记录。
  if (psum.count) {
    c->inc(queue_counters::l_prio, psum.count);
  }
  // 只把优先级阶段的成本记入该阶段。
  if (psum.cost) {
    c->inc(queue_counters::l_prio_cost, psum.cost);
  }
  // 两个阶段都消耗同一队列，合计扣除本轮已放行请求。
  if (rsum.count + psum.count) {
    c->dec(queue_counters::l_qlen, rsum.count + psum.count);
  }
  // 等待成本随出队减少，无需等到操作执行结束。
  if (rsum.cost + psum.cost) {
    c->dec(queue_counters::l_cost, rsum.cost + psum.cost);
  }
}
} // namespace rgw::dmclock

namespace queue_counters {

// 创建按类别命名的等待量、调度结果和延迟统计。
PerfCountersRef build(CephContext *cct, const std::string& name)
{
  // 关闭统计时不注册对象，调度本身仍可继续。
  if (!cct->_conf->throttler_perf_counter) {
    return {};
  }

  // 编号范围必须与队列枚举一致。
  PerfCountersBuilder b(cct, name, l_first, l_last);
  // 数量与成本是能随入队和出队双向变化的当前值。
  b.add_u64(l_qlen, "qlen", "Queue size");
  b.add_u64(l_cost, "cost", "Cost of queued requests");
  // 保留阶段按请求数和成本分别累计。
  b.add_u64_counter(l_res, "res", "Requests satisfied by reservation");
  b.add_u64_counter(l_res_cost, "res_cost", "Cost satisfied by reservation");
  // 优先级阶段使用独立的累计值。
  b.add_u64_counter(l_prio, "prio", "Requests satisfied by priority");
  b.add_u64_counter(l_prio_cost, "prio_cost", "Cost satisfied by priority");
  // 超限拒绝发生在入队失败处，不增加等待量。
  b.add_u64_counter(l_limit, "limit", "Requests rejected by limit");
  b.add_u64_counter(l_limit_cost, "limit_cost", "Cost rejected by limit");
  // 取消统计对应已入队又被撤销的请求。
  b.add_u64_counter(l_cancel, "cancel", "Cancels");
  b.add_u64_counter(l_cancel_cost, "cancel_cost", "Canceled cost");
  // 分阶段记录等待时长样本，避免混合两种放行条件。
  b.add_time_avg(l_res_latency, "res latency", "Reservation latency");
  b.add_time_avg(l_prio_latency, "prio latency", "Priority latency");

  // 句柄保留上下文，以便销毁时从集合移除。
  auto logger = PerfCountersRef{ b.create_perf_counters(), cct };
  // 向集合注册借用指针，返回句柄交给类别数组持有。
  cct->get_perfcounters_collection()->add(logger.get());
  return logger;
}

} // namespace queue_counters

namespace throttle_counters {

// 为全局并发限制注册一组共享指标。
PerfCountersRef build(CephContext *cct, const std::string& name)
{
  // 禁用时允许调用方跳过统计更新。
  if (!cct->_conf->throttler_perf_counter) {
    return {};
  }

  // 用独立编号区间避免混用队列指标。
  PerfCountersBuilder b(cct, name, l_first, l_last);
  // 触及并发上限的记录与当前在途数各占一个槽位。
  b.add_u64(l_throttle, "throttle", "Requests throttled");
  b.add_u64(l_outstanding, "outstanding", "Outstanding Requests");

  // 将计数器的清理责任交给返回句柄。
  auto logger = PerfCountersRef{ b.create_perf_counters(), cct };
  // 注册后调度器可通过句柄更新在途数。
  cct->get_perfcounters_collection()->add(logger.get());
  return logger;
}

} // namespace throttle_counters
