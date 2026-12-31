// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <seastar/core/future.hh>

#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/osdmap_service.h"
#include "osd/osd_types.h"
#include "crimson/common/type_helpers.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;
class PG;

// 在单个 PG 的对等处理阶段内推进映射，期间协调分裂与合并。
class PGAdvanceMap : public PhasedOperationT<PGAdvanceMap> {
public:
  // 将映射推进单独登记，仍与对等事件共享处理阶段。
  static constexpr OperationTypeCode type = OperationTypeCode::pg_advance_map;

protected:
  // 保活正在推进的 PG，排队期间它仍可能被标记删除。
  Ref<PG> pg;
  // 借用该 PG 所在核的服务来取图和协调其他 PG。
  ShardServices &shard_services;
  // 记录独占处理位置，所有退出路径都必须交还。
  PipelineHandle handle;

  // 目标映射版本包含在推进范围内，不能因中间缺图而跳过。
  epoch_t to;

  // 跨版本累积对等事务和消息，合并源移交前也要处理。
  PeeringCtx rctx;
  // 创建路径需要初始化并发布 PG，普通推进不重复发布。
  const bool do_init;

public:
  // 接管调用方已有的上下文，保留创建集合等先前安排的事务。
  PGAdvanceMap(
    Ref<PG> pg, ShardServices &shard_services, epoch_t to,
    PeeringCtx &&rctx, bool do_init);
  // 清理成员时由 PG 引用保证流水线先于所属对象释放。
  ~PGAdvanceMap();

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter *f) const final;
  // 推进到目标版本，若成为合并源则在完成移交后提前返回。
  seastar::future<> start();
  // 供阶段入口记录本次推进在 PG 流水线中的位置。
  PipelineHandle &get_handle() { return handle; }

  // 使用映射服务返回的缓存引用跨越异步等待。
  using cached_map_t = OSDMapService::cached_map_t;

  // 合并结果决定是否继续使用当前 PG 推进映射。
  enum class merge_role_t {
    // 没有执行合并，仍走普通推进路径。
    None,
    // 源 PG 需要停止并交给父 PG。
    Source,
    // 目标已应用合并，仍需推进本轮和后续版本。
    Target,
  };

  // 把合并角色和源移交所需的目的地一起返回。
  struct merge_result_t {
    // 默认没有发生合并，也用于被取消的汇合等待。
    merge_role_t role = merge_role_t::None;
    // 只有源角色会读取该目标分片标识。
    spg_t parent;
  };

  // 在推进后比较新旧池规模，找出由当前 PG 分出的子集。
  seastar::future<> check_for_splits(epoch_t old_epoch,
                                     cached_map_t next_map);
  // 在推进前判断缩容角色，目标可能需要先等待全部来源。
  seastar::future<merge_result_t> check_for_merges(epoch_t old_epoch,
                                                   cached_map_t next_map,
                                                   PeeringCtx &rctx);
  // 按子 PG 顺序拆分集合，最后写回父 PG 的统计。
  seastar::future<> split_pg(std::set<spg_t> split_children,
                             cached_map_t next_map);

  // 记录对等处理和创建等待，逐个子 PG 还会单独构造触发器。
  std::tuple<
    PGPeeringPipeline::Process::BlockingEvent,
    PGMap::PGCreationBlockingEvent
  > tracking_events;

  // 本地推进操作以目标版本作为事件版本。
  epoch_t get_epoch_sent_at() const {
    return to;
  }

private:
  // 依据两个版本的 PG 数反推来源集合并协调汇合。
  seastar::future<merge_result_t> merge_pg(cached_map_t next_map,
                                           unsigned new_pg_num,
                                           unsigned old_pg_num,
                                           PeeringCtx &rctx);
  // 映射变更必须和同一 PG 的状态机事件串行。
  PGPeeringPipeline &peering_pp(PG &pg);
  // 完成单个子 PG 的映射、集合拆分、初始化及发布等待。
  seastar::future<Ref<PG>> handle_split_pg_creation(
    spg_t child_pgid,
    cached_map_t next_map,
    const object_stat_sum_t& stats);
  // 先完成已有上下文，再停止源 PG 并向目标登记。
  seastar::future<> finish_merge_source(
    spg_t parent,
    PeeringCtx &rctx);
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::PGAdvanceMap> : fmt::ostream_formatter {};
#endif
