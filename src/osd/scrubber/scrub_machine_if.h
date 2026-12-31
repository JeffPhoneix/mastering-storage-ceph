// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
/**
 * \file the FSM API used by the scrubber
 */
#include <boost/statechart/event.hpp>
#include <boost/statechart/event_base.hpp>
#include <boost/statechart/simple_state.hpp>
#include <boost/statechart/state.hpp>
#include <boost/statechart/state_machine.hpp>

#include "osd/scrubber_common.h"

namespace Scrub {

namespace sc = ::boost::statechart;


/// the FSM API used by the scrubber
// 巡检器通过此接口投递 PG 事件并查询当前可接收的通知。
class ScrubFsmIf {
 public:
  // 允许持有接口的巡检器销毁具体状态机。
  virtual ~ScrubFsmIf() = default;

  // 将事件交给当前状态分派，后续异步工作仍由巡检器排队。
  virtual void process_event(const sc::event_base& evt) = 0;

  /// 'true' if the FSM state is PrimaryActive/PrimaryIdle
  // 主 PG 已激活且没有进入预留或扫描会话时为真。
  [[nodiscard]] virtual bool is_primary_idle() const = 0;

  /// 'true' if the FSM state is PrimaryActive/Session/ReservingReplicas
  // 仅在等待副本资源时为真，已进入扫描阶段则为假。
  [[nodiscard]] virtual bool is_reserving() const = 0;

  /// 'true' if the FSM state is PrimaryActive/Session/Act/WaitLastUpdate
  // 主 PG 用此判断是否需要唤醒等待更新应用的状态。
  [[nodiscard]] virtual bool is_accepting_updates() const = 0;

  /// verify state is not any substate of PrimaryActive/Session
  // 在重设会话起始区间前检查旧会话已经退出。
  virtual void assert_not_in_session() const = 0;

  /**
   * time passed since entering the current scrubbing session.
   * Specifically - since the Session ctor has completed.
   */
  // 时长包含副本预留阶段，未记录会话起点时返回零。
  virtual ceph::timespan get_time_scrubbing() const = 0;

  /**
   * if we are in the ReservingReplicas state - fetch the reservation status.
   * The returned data names the last request sent to the replicas, and
   * how many replicas responded / are yet expected to respond.
   */
  // 仅预留阶段可取进度，请求序号包含尚未收到答复的一项。
  virtual std::optional<pg_scrubbing_status_t> get_reservation_status()
      const = 0;

  /// "initiate" the state machine (an internal state_chart function)
  // 建立初始未激活状态，后续按 PG 角色进入主端或副本分支。
  virtual void initiate() = 0;
};

}  // namespace Scrub

