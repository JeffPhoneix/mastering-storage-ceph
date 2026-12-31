// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <map>
#include <optional>

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>

#include "include/types.h"
#include "crimson/osd/osd_operation.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

// 用模板参数区分分片已知的地图和单个 PG 已推进的地图。
enum class OSDMapGateType {
  OSD,
  PG,
};

// 每个实例独立维护版本进度，达到下限的请求可共享一次通知。
template <OSDMapGateType OSDMapGateTypeV>
class OSDMapGate {
public:
  // 每个目标版本只保留一个阻塞对象，供多个操作挂接。
  struct OSDMapBlocker : BlockerT<OSDMapBlocker> {
    // 记录等待发生在何种地图门上。
    const char * type_name;
    // 保存请求的最低版本，实际唤醒版本可能更高。
    epoch_t epoch;

    // 在有序表节点内直接构造，避免移动已关联的等待状态。
    OSDMapBlocker(std::pair<const char *, epoch_t> args)
      : type_name(args.first), epoch(args.second) {}

    // 禁止复制或搬移，保持操作跟踪所引用的节点地址稳定。
    OSDMapBlocker(const OSDMapBlocker &) = delete;
    OSDMapBlocker(OSDMapBlocker &&) = delete;
    OSDMapBlocker &operator=(const OSDMapBlocker &) = delete;
    OSDMapBlocker &operator=(OSDMapBlocker &&) = delete;

    // 更新时广播同一实际版本，停机时广播异常。
    seastar::shared_promise<epoch_t> promise;

    void dump_detail(Formatter *f) const final;
  };
  // 让操作流水线按门类型引用其阻塞事件。
  using Blocker = OSDMapBlocker;

private:
  // order the promises in ascending order of the waited osdmap epoch,
  // so we can access all the waiters expecting a map whose epoch is less
  // than or equal to a given epoch
  // 以最低版本为键，便于一次取出已满足的连续前缀。
  using waiting_peering_t = std::map<epoch_t,
				     OSDMapBlocker>;
  // 由构造方提供并由后续所有阻塞节点借用。
  const char *blocker_type;
  // 仅本实例负责登记和兑现这些等待。
  waiting_peering_t waiting_peering;
  // 初值零表示尚未收到非零版本。
  epoch_t current = 0;
  // 一旦停止，即使版本已满足也拒绝新的等待。
  bool stopping = false;

  /// the returned blocker is null if no wait is required
  // 同时返回完成信号和可选的跟踪对象，立即完成时无需挂接。
  std::pair<seastar::future<epoch_t>, OSDMapBlocker*>
  do_wait_for_map(epoch_t epoch, ShardServices *shard_services);
public:
  // 保存供阻塞事件使用的名称，调用方须保证其有效期。
  OSDMapGate(const char *blocker_type)
    : blocker_type(blocker_type) {}

  /**
   * wait_for_map
   *
   * Wait for an osdmap whose epoch is greater or equal to given epoch.
   * If shard_services is non-null, request map if not present.
   */
  // 操作携带跟踪触发器，缺图时可借分片服务主动订阅。
  seastar::future<epoch_t>
  wait_for_map(
    typename OSDMapBlocker::BlockingEvent::TriggerI&& trigger,
    epoch_t epoch,
    ShardServices *shard_services=nullptr
  );
  /**
   * wait_for_map_untracked
   *
   * As wait_for_map(), for callers that are not operations (e.g. admin
   * commands). The wait is not recorded as a blocking event.
   */
  // 无操作上下文时沿用相同的版本检查和停机语义。
  seastar::future<epoch_t>
  wait_for_map_untracked(
    epoch_t epoch,
    ShardServices *shard_services=nullptr
  );
  // 发布严格递增的非零版本并唤醒所有已满足的请求。
  void got_map(epoch_t epoch);
  // 使未完成的等待以停机异常结束。
  seastar::future<> stop();
};

// 连接阶段等待本核的 OSD 地图。
using OSD_OSDMapGate = OSDMapGate<OSDMapGateType::OSD>;
// 进入 PG 后还需核对该 PG 自己的推进进度。
using PG_OSDMapGate = OSDMapGate<OSDMapGateType::PG>;

}
