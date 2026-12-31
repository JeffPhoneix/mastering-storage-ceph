// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/osd/backfill_state.h"
#include "crimson/osd/pg.h"
#include "osd/PeeringState.h"

namespace crimson::osd {

// PeeringFacade -- main implementation of the BackfillState::PeeringFacade
// interface. We have the abstraction to decuple BackfillState from Peering
// State, and thus cut depedencies in unit testing. The second implemention
// is BackfillFixture::PeeringFacade and sits in test_backfill.cc.
// 将本 PG 的配对状态接入回填机，目标标识由 OSD 编号和数据分片号组成。
struct PeeringFacade final : BackfillState::PeeringFacade {
  // 借用 PG 持有的状态，扫描间隔内对端进度可能继续变化。
  PeeringState& peering_state;

  // 取所有回填目标中最靠前的完成边界，让主端覆盖进度最慢的目标。
  hobject_t earliest_backfill() const override {
    return peering_state.earliest_backfill();
  }

  // 返回本轮目标集合的引用，比较对象时只遍历这些对端。
  const std::set<pg_shard_t>& get_backfill_targets() const override {
    return peering_state.get_backfill_targets();
  }

  // 按完整目标标识取进度，边界及以前的对象已在该目标的回填范围内处理过。
  const hobject_t& get_peer_last_backfill(pg_shard_t peer) const override {
    return peering_state.get_peer_info(peer).last_backfill;
  }

  // 主端发起扫描前用 PG 已提交到的版本作为后续补日志的起点。
  eversion_t get_pg_committed_to() const override {
    return peering_state.get_pg_committed_to();
  }

  // 扫描版本落在日志尾界之前时，保留的日志不足以补齐变化。
  const eversion_t& get_log_tail() const override {
    return peering_state.get_info().log_tail;
  }

  // 让回填机检查常规日志是否为空，另由 PG 门面提供在途日志。
  const PGLog& get_pg_log() const override {
    return peering_state.get_pg_log();
  }

  // 按版本顺序把严格晚于 v 的条目交给区间更新函数。
  void scan_log_after(eversion_t v, scan_log_func_t f) const override {
    peering_state.get_pg_log().get_log().scan_log_after(v, std::move(f));
  }

  // 收到摘要时核实发送方仍属于回填目标集合。
  bool is_backfill_target(pg_shard_t peer) const override {
    return peering_state.is_backfill_target(peer);
  }
  // 只给完成边界尚未覆盖该对象的目标累加统计，调用时要保留旧边界。
  void update_complete_backfill_object_stats(const hobject_t &hoid,
                                             const pg_stat_t &stats) override {
    peering_state.update_complete_backfill_object_stats(hoid, stats);
  }

  // 首次触发前检查配对状态已允许回填。
  bool is_backfilling() const override {
    return peering_state.is_backfilling();
  }

  // 为指定目标登记缺失版本，生产推送路径由 PGRecovery 直接调用配对状态。
  void prepare_backfill_for_missing(
    const hobject_t &soid,
    const eversion_t &v,
    const std::vector<pg_shard_t> &peers) override {
    return peering_state.prepare_backfill_for_missing(soid, v, peers);
  }

  // 部分分片写入时借助池配置把目标分片号换算为日志中的相对编号。
  const pg_pool_t& get_pool() const override {
    return peering_state.get_pgpool().info;
  }

  // 绑定创建回填机时传入的配对状态，门面不接管其生命周期。
  PeeringFacade(PeeringState& peering_state)
    : peering_state(peering_state) {
  }
};

// PGFacade -- a facade (in the GoF-defined meaning) simplifying the huge
// interface of crimson's PG class. The motivation is to have an inventory
// of behaviour that must be provided by a unit test's mock.
// 从同一个 Crimson PG 读取主端已提交给后端的在途变更。
struct PGFacade final : BackfillState::PGFacade {
  // 引用所属 PG，访问时沿用调用方的执行分片。
  PG& pg;

  // 区间重放完成后以此版本标记已包含的最新变更。
  const eversion_t& get_projected_last_update() const override {
    return pg.projected_last_update;
  }

  // 常规日志之后再读尚未并入其中的条目，补上扫描期间的写入。
  const ProjectedLog& get_projected_log() const override {
    return pg.projected_log;
  }

  // 回填机持有门面，实际日志仍由 PG 管理。
  PGFacade(PG& pg) : pg(pg) {}
  std::ostream &print(std::ostream &out) const override {
    return out << pg;
  }
};

} // namespace crimson::osd
