// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string_view>
#include <ostream>

#include <seastar/core/shared_future.hh>

class OSDMap;

namespace crimson::osd {

// seastar::sharded puts start_single on core 0
// 主控服务从零号核启动，和具体 PG 所属的核是两个概念。
constexpr core_id_t PRIMARY_CORE = 0;

/**
 * OSDState
 *
 * Maintains state representing the OSD's progress from booting through
 * shutdown.
 *
 * Shards other than PRIMARY_CORE may use their local instance to check
 * on ACTIVE and STOPPING.  All other methods are restricted to
 * PRIMARY_CORE (such methods start with an assert to this effect).
 */
// 各分片持有本地状态，主核只向全体广播激活和停止。
class OSDState : public seastar::peering_sharded_service<OSDState> {

  // 启动与停机的中间阶段供主核判断下一步。
  enum class State {
    // 本地实例尚未收到状态切换。
    INITIALIZING,
    // 主核正在准备启动。
    PREBOOT,
    // 主核已进入启动流程，尚未发布可用状态。
    BOOTING,
    // 本核可放行等待 OSD 激活的请求。
    ACTIVE,
    // 主核进入停止准备阶段，尚未向各核广播停止。
    PRESTOP,
    // 本核拒绝新的激活等待。
    STOPPING,
    // 预留健康等待状态，本类没有对应的设置入口。
    WAITING_FOR_HEALTHY,
  };

  // 每个核独立保存状态，不能从其他核的中间状态推断主核进度。
  State state = State::INITIALIZING;
  // 同一轮等候激活的请求共享本核的完成信号。
  mutable seastar::shared_promise<> wait_for_active;

  /// Sets local instance state to active, called from set_active
  // 在目标核发布激活结果。
  void _set_active() {
    // 先改变查询结果，再唤醒依赖此状态的请求。
    state = State::ACTIVE;
    wait_for_active.set_value();
    // 已发出的等待者保留旧结果，下一轮使用新信号。
    wait_for_active = {};
  }
  /// Sets local instance state to stopping, called from set_stopping
  // 在目标核结束仍挂起的激活等待。
  void _set_stopping() {
    state = State::STOPPING;
    // 用关机异常唤醒整批等待者，阻止它们继续进入等图阶段。
    wait_for_active.set_exception(crimson::common::system_shutdown_exception{});
    // 释放本轮信号，新请求由停止状态直接拒绝。
    wait_for_active = {};
  }
public:
  // 只有主核能据初始化阶段决定启动步骤。
  bool is_initializing() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return state == State::INITIALIZING;
  }
  // 主核检查是否仍在启动准备期。
  bool is_preboot() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return state == State::PREBOOT;
  }
  // 主核检查是否已经开始引导。
  bool is_booting() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return state == State::BOOTING;
  }
  // 允许请求在所属分片查询本地激活状态。
  bool is_active() const {
    return state == State::ACTIVE;
  }
  // 连接流水线在等待所需地图版本前先过本核激活关口。
  seastar::future<> when_active() const {
    // 已激活时立即放行，避免等到下一次广播。
    if (is_active()) {
      return seastar::now();
    }
    // 停止后新来的等待者也收到与旧等待者相同的异常。
    if (is_stopping()) {
      // never active again: as the waiters failed by _set_stopping()
      // (wait_for_active is a fresh promise by now, never resolved)
      return seastar::make_exception_future<>(
        crimson::common::system_shutdown_exception{});
    }
    // 其余阶段订阅当前共享结果，不消耗其他请求的等待资格。
    return wait_for_active.get_shared_future();
  };
  // 仅主核区分停止准备和正式停止。
  bool is_prestop() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return state == State::PRESTOP;
  }
  // 各核可独立判断是否已收到停机广播。
  bool is_stopping() const {
    return state == State::STOPPING;
  }
  // 只允许主核查询健康等待阶段。
  bool is_waiting_for_healthy() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return state == State::WAITING_FOR_HEALTHY;
  }
  // 在主核记录预启动，不唤醒其他分片。
  void set_preboot() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    state = State::PREBOOT;
  }
  // 启动中仍需等待显式激活。
  void set_booting() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    state = State::BOOTING;
  }
  /// Sets all shards to active
  // 由主核发起，返回的异步结果覆盖所有分片的本地切换。
  seastar::future<> set_active() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    // 每个分片在自己的核上完成等待者的信号。
    return container().invoke_on_all([](auto& osd_state) {
      osd_state._set_active();
    });
  }
  // 停止准备只改变主核的本地状态。
  void set_prestop() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    state = State::PRESTOP;
  }
  /// Sets all shards to stopping
  // 主核广播关机并等待所有本地停止回调结束。
  seastar::future<> set_stopping() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    // 在等待者所属核上设置异常，避免跨核操作共享承诺。
    return container().invoke_on_all([](auto& osd_state) {
      osd_state._set_stopping();
    });
  }
  std::string_view to_string() const {
    switch (state) {
    case State::INITIALIZING: return "initializing";
    case State::PREBOOT: return "preboot";
    case State::BOOTING: return "booting";
    case State::ACTIVE: return "active";
    case State::PRESTOP: return "prestop";
    case State::STOPPING: return "stopping";
    case State::WAITING_FOR_HEALTHY: return "waiting_for_healthy";
    default: return "???";
    }
  }
};

inline std::ostream&
operator<<(std::ostream& os, const OSDState& s) {
  return os << s.to_string();
}
}
