// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

#include "common/hobject.h"
#include "include/types.h"
#include "osd/osd_types.h"

namespace crimson::osd {
class ShardServices;
class PglogBasedRecovery;
class RecoveryBackend;
class PGRecovery;

namespace scrub {
  class PGScrubber;
}

// PG 通过这组接口向恢复调度器提供实时状态和本核服务。
class PGRecoveryListener {
public:
  // 从所属核申请调度名额、启动操作或发送恢复消息。
  virtual crimson::osd::ShardServices& get_shard_services() = 0;
  virtual DoutPrefixProvider* get_dpp() = 0;
  // 让后台操作和后端回调找到当前 PG 的恢复调度器。
  virtual PGRecovery* get_recovery_handler() = 0;
  // 返回当前地图纪元，用于标记请求和异步操作的起点。
  virtual epoch_t get_osdmap_epoch() const = 0;
  // 判断本地是否负责协调各副本的恢复。
  virtual bool is_primary() const = 0;
  // 检查是否已完成启动日志恢复所需的对等协商。
  virtual bool is_peered() const = 0;
  // 指示当前是否处于按日志恢复的阶段。
  virtual bool is_recovering() const = 0;
  // 指示当前是否由回填流程补齐数据。
  virtual bool is_backfilling() const = 0;
  // 通过对等状态读写日志、缺失记录和各副本进度。
  virtual PeeringState& get_peering_state() = 0;
  // 返回本地 OSD 与分片号的组合，供消息标明来源。
  virtual const pg_shard_t& get_pg_whoami() const = 0;
  // 返回带分片号的 PG 标识，构造远端目标时需换用对方分片号。
  virtual const spg_t& get_pgid() const = 0;
  // 取得负责对象传输及在途等待表的后端。
  virtual RecoveryBackend* get_recovery_backend() = 0;
  // 本地缺失或当前参与集合不足以读取时为真，可选指针传给可读性检查。
  virtual bool is_unreadable_object(const hobject_t&, eversion_t* v = 0) const = 0;
  // 判断指定纪元以来是否发生过使旧恢复结果失效的重置。
  virtual bool has_reset_since(epoch_t) const = 0;
  // 返回本轮应依次检查的非主副本。
  virtual std::vector<pg_shard_t> get_replica_recovery_order() const = 0;
  // 给恢复消息提供最近一次对等重置的纪元。
  virtual epoch_t get_last_peering_reset() const = 0;
  // 读取本地 PG 的版本、历史及统计信息。
  virtual const pg_info_t& get_info() const= 0;
  // 将宿主停止过程作为可等待的异步结果返回。
  virtual seastar::future<> stop() = 0;
  // 把恢复后更新的 PG 统计发布给本地 OSD。
  virtual void publish_stats_to_osd() = 0;
  // 本机修复一个对象时增加 OSD 级修复计数。
  virtual void inc_osd_stat_repaired() = 0;
  // 把对象事务适配为快照映射可追加操作的事务。
  virtual OSDriver &get_osdriver() = 0;
  // 获取本 PG 的快照索引以同步恢复克隆关系。
  virtual SnapMapper &get_snap_mapper() = 0;
  // 登记当前日志恢复操作，便于 PG 随后取消它。
  virtual void set_pglog_based_recovery_op(
    crimson::osd::PglogBasedRecovery *op) = 0;
  // 清空操作指针，单独调用此接口不会发出取消请求。
  virtual void reset_pglog_based_recovery_op() = 0;
  // 将对等事件按秒延迟调度，零表示无需额外等待。
  virtual void schedule_event_after(PGPeeringEventRef evt, float delay) = 0;
  // 让恢复相关路径取得本 PG 的数据校验组件。
  virtual scrub::PGScrubber* get_scrubber() = 0;
};

}
