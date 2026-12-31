// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/common/exception.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/shard_services.h"
#include "common/Formatter.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

template <OSDMapGateType OSDMapGateTypeV>
void OSDMapGate<OSDMapGateTypeV>::OSDMapBlocker::dump_detail(Formatter *f) const
{
  f->open_object_section("OSDMapGate");
  f->dump_int("epoch", epoch);
  f->close_section();
}

// 在同一分片上检查进度并登记等待，中间没有异步让出点。
template <OSDMapGateType OSDMapGateTypeV>
std::pair<seastar::future<epoch_t>,
	  typename OSDMapGate<OSDMapGateTypeV>::OSDMapBlocker*>
OSDMapGate<OSDMapGateTypeV>::do_wait_for_map(
  epoch_t epoch,
  ShardServices *shard_services)
{
  // 停机优先于版本命中，避免已停止的服务继续接纳操作。
  if (__builtin_expect(stopping, false)) {
    return {seastar::make_exception_future<epoch_t>(
	crimson::common::system_shutdown_exception()), nullptr};
  }
  // 已追上时直接返回当前版本，无需创建阻塞节点。
  if (current >= epoch) {
    return {seastar::make_ready_future<epoch_t>(current), nullptr};
  } else {
    logger().info("evt epoch is {}, i have {}, will wait", epoch, current);
    // 相同版本插入失败时复用原节点，避免覆盖先前请求的通知。
    auto &blocker = waiting_peering.emplace(
      epoch, std::make_pair(blocker_type, epoch)).first->second;
    // 每个请求取得独立的等待句柄，共享节点上的一次兑现。
    auto fut = blocker.promise.get_shared_future();
    // 只有传入分片服务的调用方才主动补订地图。
    if (shard_services) {
      // 从本门当前版本强制订阅，订阅失败沿返回链传播。
      return {shard_services->osdmap_subscribe(current, true).then(
	  [fut=std::move(fut)]() mutable {
	    // 订阅完成后继续等实际推进，期间已经到图也能取得结果。
	    return std::move(fut);
	  }),
	&blocker};
    } else {
      // 被动等待由外部推进或停机结束。
      return {std::move(fut), &blocker};
    }
  }
}

// 给需要操作跟踪的等待关联具体版本节点。
template <OSDMapGateType OSDMapGateTypeV>
seastar::future<epoch_t> OSDMapGate<OSDMapGateTypeV>::wait_for_map(
  typename OSDMapBlocker::BlockingEvent::TriggerI&& trigger,
  epoch_t epoch,
  ShardServices *shard_services)
{
  auto [fut, blocker] = do_wait_for_map(epoch, shard_services);
  // 立即命中和停机拒绝均没有可登记的阻塞对象。
  if (blocker) {
    return trigger.maybe_record_blocking(std::move(fut), *blocker);
  }
  // 原样传递现有结果，保留停机异常。
  return std::move(fut);
}

// 无需登记事件的调用方只取完成信号。
template <OSDMapGateType OSDMapGateTypeV>
seastar::future<epoch_t> OSDMapGate<OSDMapGateTypeV>::wait_for_map_untracked(
  epoch_t epoch,
  ShardServices *shard_services)
{
  return std::move(do_wait_for_map(epoch, shard_services).first);
}

// 一次推进可以跨过多个请求所等的版本。
template <OSDMapGateType OSDMapGateTypeV>
void OSDMapGate<OSDMapGateTypeV>::got_map(epoch_t epoch) {
  // 初始空地图不推进进度，也不唤醒请求。
  if (epoch == 0) {
    return;
  }
  // 非零通知必须严格递增，重复或回退都违反调用约定。
  ceph_assert(epoch > current);
  // 先发布进度，使后续等待直接观察到新版本。
  current = epoch;
  auto first = waiting_peering.begin();
  // 上界指向首个仍需等待的版本，恰好相等的也要唤醒。
  auto last = waiting_peering.upper_bound(epoch);
  // 逐版本兑现共享承诺，每组请求收到本次实际到达的版本。
  std::for_each(first, last, [epoch](auto& blocked_requests) {
    blocked_requests.second.promise.set_value(epoch);
  });
  // 通知后移除已满足的前缀，保留更高版本的等待。
  waiting_peering.erase(first, last);
}

// 停机时终结所有等待，调用方无需再提供新地图。
template <OSDMapGateType OSDMapGateTypeV>
seastar::future<> OSDMapGate<OSDMapGateTypeV>::stop() {
  logger().info("osdmap::stop");
  // 先封闭入口，再遍历已有节点。
  stopping = true;
  auto first = waiting_peering.begin();
  auto last = waiting_peering.end();
  // 对每个目标版本广播停机异常，不伪造版本进展。
  std::for_each(first, last, [](auto& blocked_requests) {
    blocked_requests.second.promise.set_exception(
	crimson::common::system_shutdown_exception());
  });
  // 此时异常已发出，等待方的后续清理仍可异步执行。
  return seastar::now();
}

// 分别生成两种门的实现，各实例不共享等待表。
template class OSDMapGate<OSDMapGateType::PG>;
template class OSDMapGate<OSDMapGateType::OSD>;

} // namespace crimson::osd
