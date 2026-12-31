// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <set>
#include <algorithm>

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>

#include "include/types.h"
#include "crimson/common/type_helpers.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/request_orderer.h"
#include "osd/osd_types.h"

namespace crimson::osd {
class PG;

/**
 * PGShardMapping
 *
 * Maintains a mapping from spg_t to the core containing that PG.  Internally, each
 * core has a local copy of the mapping to enable core-local lookups.  Updates
 * are proxied to core 0, and the back out to all other cores -- see get_or_create_pg_mapping.
 */
// 各核就地查询路由，只有零号核决定新位置并维护负载计数。
class PGShardMapping : public seastar::peering_sharded_service<PGShardMapping> {
public:
  /// Returns mapping if present, NULL_CORE otherwise
  // 只查本核副本，未命中不会触发分配。
  core_id_t get_pg_mapping(spg_t pgid) {
    auto iter = pg_to_core.find(pgid);
    // 空核号仅表示查无映射，不能作为有效位置存入表中。
    ceph_assert_always(iter == pg_to_core.end() || iter->second.first != NULL_CORE);
    return iter == pg_to_core.end() ? NULL_CORE : iter->second.first;
  }

  /// Returns mapping for pgid, creates new one if it doesn't already exist.
  /// is_primary only matters for a new mapping: it is counted as a primary
  /// and, if core_expected is NULL_CORE, placed on the core with the fewest
  /// primary PGs.
  // 返回执行核和存储索引，加载已有集合时可传入已知位置。
  seastar::future<std::pair<core_id_t, store_index_t>> get_or_create_pg_mapping(
    spg_t pgid,
    core_id_t core_expected = NULL_CORE,
    store_index_t store_index = NULL_STORE_INDEX,
    bool is_primary = false);

  /// Remove pgid mapping
  // 等零号核扣回负载并通知其他核移除路由。
  seastar::future<> remove_pg_mapping(spg_t pgid);

  /// Record pgid's current role, so later placements see up to date counts.
  /// The pg itself stays on its core.
  // 更新主副本计数供后续分配使用，保留现有执行核。
  seastar::future<> set_pg_primary(spg_t pgid, bool is_primary);

  // 统计已分配位置的 PG，其中可能还有尚未加载的实例。
  size_t get_num_pgs() const { return pg_to_core.size(); }

  seastar::future<> dump_store_shards(Formatter *f) const;

  /// Map to cores in [min_core_mapping, core_mapping_limit)
  // 按可用核的半开区间和后端分片数建立候选表。
  PGShardMapping(core_id_t min_core_mapping, core_id_t core_mapping_limit, uint32_t store_shard_nums)
    : store_shard_nums(store_shard_nums) {
    // 至少要留出一个可分配的核。
    ceph_assert_always(min_core_mapping < core_mapping_limit);
    // 基础核数量同时受可用核数和存储分片数限制。
    auto max_core_mapping = std::min(min_core_mapping + store_shard_nums, core_mapping_limit);
    // 向上取整得到单核最多需要承载的存储服务数。
    auto num_shard_services = (store_shard_nums + seastar::this_smp_shard_count() - 1 ) / seastar::this_smp_shard_count();
    // 反向计算每个存储分片最多可供几个执行核共享。
    auto num_alien_cores = (seastar::this_smp_shard_count() + store_shard_nums -1 ) / store_shard_nums;

    // 为每个基础核分别构造两种拓扑下的候选位置。
    for (auto i = min_core_mapping; i != max_core_mapping; ++i) {
      // 核内索引每增加一，后端分片编号跨过一整轮反应器。
      for (unsigned int j = 0; j < num_shard_services; ++j) {
        // 最后一轮可能不满，排除超出实际分片数的位置。
        if (i - min_core_mapping + j * seastar::this_smp_shard_count() < store_shard_nums) {
          core_shard_to_num_pgs[i].emplace(j, 0);
        }
      }
      // 总量和主副本量从零开始，首次分配时分别记账。
      core_to_num_pgs.emplace(i, 0);
      core_to_num_primaries.emplace(i, 0);
      // 按存储分片数为步长枚举可共用该后端的执行核。
      for (unsigned int j = 0; j < num_alien_cores; ++j) {
        // 不把超过可用核上界的编号加入候选表。
        if (store_shard_nums * j + i < core_mapping_limit) {
          core_alien_to_num_pgs[i].emplace(store_shard_nums * j + i, 0);
        }
      }
    }
  }

  // 同步遍历本核路由表中的标识，无需访问远端 PG。
  template <typename F>
  void for_each_pgid(F &&f) const {
    // 每个映射只把键交给回调，不等待回调返回的 future。
    for (const auto &i: pg_to_core) {
      std::invoke(f, i.first);
    }
  }

private:

  // 后端分片总数用于区分一核多分片和多核共享分片。
  uint32_t store_shard_nums;
  // only in shard 0
  //<core_id, num_pgs>
  // 按基础核累计所有已分配的 PG。
  std::map<core_id_t, unsigned> core_to_num_pgs;
  // keyed like core_to_num_pgs, see primary_count_core()
  //<core_id, num_primary_pgs>
  // 同一组基础核中仅计入当前承担主副本角色的 PG。
  std::map<core_id_t, unsigned> core_to_num_primaries;
  // pgs counted in core_to_num_primaries
  // 以完整 PG 标识去重，防止重复角色通知改变计数。
  std::set<spg_t> primary_pgs;
  /// The core a pg on core is counted under in core_to_num_primaries.
  /// An alien core (store_shard_nums * j + i) is counted under core i.
  // 将实际执行核折回共享后端对应的基础核。
  core_id_t primary_count_core(core_id_t core) const {
    return core % store_shard_nums;
  }
  //<core_id, <shard_index, num_pgs>>  // when smp < store_shard_nums, each core more than one store shard
  // 一核承载多个后端时，按核内存储索引细分负载。
  std::map<core_id_t, std::map<unsigned, unsigned>> core_shard_to_num_pgs;
  //<core_id, <alien_core_id, num_pgs>> // when smp > store_shard_nums, more than one core share store shard
  // 多核共享后端时，按实际执行核细分负载。
  std::map<core_id_t, std::map<core_id_t, unsigned>> core_alien_to_num_pgs;
  // per-shard, updated by shard 0
  //<pg, <core_id, store_index>>
  // 每核各存一份从带分片号的 PG 到执行核和存储索引的路由。
  std::map<spg_t, std::pair<core_id_t, store_index_t>> pg_to_core;

};

/**
 * PGMap
 *
 * Maps spg_t to PG instance within a shard.  Handles dealing with waiting
 * on pg creation.
 */
// 只管理本执行核上的 PG 实例及其发布前的等待者。
class PGMap {
  // 同一标识的等待者共用状态，先有等待者不代表已有人创建。
  struct PGCreationState : BlockerT<PGCreationState> {
    static constexpr const char * type_name = "PGCreation";

    void dump_detail(Formatter *f) const final;

    // 保存本轮等待针对的 PG 标识。
    spg_t pgid;
    // 创建或加载成功时共享实例引用，取消时共享异常。
    seastar::shared_promise<Ref<PG>> promise;
    // 仅在有调用方接手创建后置真。
    bool creating = false;
    // 新建等待项时先绑定标识，保留尚未开始创建的状态。
    PGCreationState(spg_t pgid);

    // 禁止复制或移动，保持等待者关联的阻塞对象地址稳定。
    PGCreationState(const PGCreationState &) = delete;
    PGCreationState(PGCreationState &&) = delete;
    PGCreationState &operator=(const PGCreationState &) = delete;
    PGCreationState &operator=(PGCreationState &&) = delete;

    // 发布或取消时先移出承诺再销毁表项。
    ~PGCreationState();
  };

  // 未发布的 PG 按标识合并等待，包含单纯等待加载的请求。
  std::map<spg_t, PGCreationState> pgs_creating;
  // 已发布表以强引用维持本核 PG 的生命周期。
  using pgs_t = std::map<spg_t, Ref<PG>>;
  // 查询只从此表取得实例，不暴露构造中的对象。
  pgs_t pgs;

public:
  // Keep the lookup and wait paths in one ordering domain. A published PG
  // must not let a new request overtake a waiter whose continuation is queued.
  // 按 PG 排队到请求移交完成，避免新请求越过已唤醒的旧请求。
  RequestOrderer<spg_t> request_orderer;

  // 对外暴露创建等待类型，供操作记录阻塞原因。
  using PGCreationBlocker = PGCreationState;
  // 请求用此事件把等待与对应的创建状态关联。
  using PGCreationBlockingEvent = PGCreationBlocker::BlockingEvent;
  /**
   * Get future for pg with a bool indicating whether it's already being
   * created.
   */
  // 取消创建作为可由请求层显式消费的错误返回。
  using wait_for_pg_ertr = crimson::errorator<
    crimson::ct_error::ecanceled>;
  // 成功时等待者取得同一 PG 的强引用。
  using wait_for_pg_fut = wait_for_pg_ertr::future<Ref<PG>>;
  // 布尔值为真表示已存在或已有人创建，无需重复发起。
  using wait_for_pg_ret = std::pair<wait_for_pg_fut, bool>;
  // 返回等待结果和创建状态快照，调用本身不会启动创建。
  wait_for_pg_ret wait_for_pg(PGCreationBlockingEvent::TriggerI&&, spg_t pgid);

  /**
   * get PG in non-blocking manner
   */
  // 查不到已发布实例时直接返回空引用。
  Ref<PG> get_pg(spg_t pgid);

  /**
   * Set creating
   */
  // 由接手创建的调用方标记已有等待项。
  void set_creating(spg_t pgid);

  /**
   * Set newly created pg
   */
  // 发布新建实例并通知本轮所有等待者。
  void pg_created(spg_t pgid, Ref<PG> pg);

  /**
   * Add newly loaded pg
   */
  // 发布从磁盘加载的实例，允许此前没有等待者。
  void pg_loaded(spg_t pgid, Ref<PG> pg);

  /**
   * Cancel pending creation of pgid.
   */
  // 撤销未完成的创建并向本轮等待者发送取消错误。
  void pg_creation_canceled(spg_t pgid);

  // 删除本核实例引用，跨核路由另行维护。
  void remove_pg(spg_t pgid);

  // 供本核服务遍历和管理已发布实例。
  pgs_t& get_pgs() { return pgs; }
  // 只读遍历时保留表的所有权。
  const pgs_t& get_pgs() const { return pgs; }
  // 只计本核已发布的 PG，不含等待项。
  auto get_pg_count() const { return pgs.size(); }
  // 每个执行核起初持有空的实例表和等待表。
  PGMap() = default;
  // 在完整 PG 类型可见处销毁表内引用。
  ~PGMap();
};

}
