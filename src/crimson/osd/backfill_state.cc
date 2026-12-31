// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <boost/type_index.hpp>
#include <fmt/ranges.h>
#include "common/hobject.h"
#include "crimson/osd/backfill_state.h"
#include "osd/osd_types_fmt.h"

SET_SUBSYS(osd);

namespace crimson::osd {

// PGRecovery 首次取得回填预约时创建状态机，后续恢复可沿用原实例。
BackfillState::BackfillState(
  BackfillState::BackfillListener& backfill_listener,
  std::unique_ptr<BackfillState::PeeringFacade> peering_state,
  std::unique_ptr<BackfillState::PGFacade> pg)
  // 将外层对象和监听器按引用交给机器，两种门面随机器持有。
  : backfill_machine(*this,
                     backfill_listener,
                     std::move(peering_state),
                     std::move(pg)),
    // 进度跟踪器跨状态保留，扫描换批不会清除在途推送。
    progress_tracker(
      std::make_unique<BackfillState::ProgressTracker>(backfill_machine))
{
  LOG_PREFIX(BackfillState::BackfillState);
  DEBUGDPP("", *backfill_machine.pg);
  // 先进入 Initial 记录起点，等外部送入 Triggered 才开始比较。
  backfill_machine.initiate();
}

template <class S>
BackfillState::StateHelper<S>::StateHelper()
{
  LOG_PREFIX(BackfillState::StateHelper);
  DEBUGDPP("enter {}", pg(), boost::typeindex::type_id<S>().pretty_name());
}

template <class S>
BackfillState::StateHelper<S>::~StateHelper()
{
  LOG_PREFIX(BackfillState::StateHelper);
  DEBUG("exit {}", boost::typeindex::type_id<S>().pretty_name());
}

// 外部取消回填时销毁整轮状态，限流凭据由 PGRecovery 另行清理。
BackfillState::~BackfillState() = default;

// 把同一 PG 的数据视图和异步请求出口绑定到各状态共享的上下文。
BackfillState::BackfillMachine::BackfillMachine(
  BackfillState& backfill_state,
  BackfillState::BackfillListener& backfill_listener,
  std::unique_ptr<BackfillState::PeeringFacade> peering_state,
  std::unique_ptr<BackfillState::PGFacade> pg)
  // 前两个引用由外层保证有效，后两个独占指针在此交接所有权。
  : backfill_state(backfill_state),
    backfill_listener(backfill_listener),
    peering_state(std::move(peering_state)),
    pg(std::move(pg))
{}

// 释放门面时不会销毁其借用的 PG 和配对状态。
BackfillState::BackfillMachine::~BackfillMachine() = default;

// 进入初态时先确定所有目标都已覆盖到的边界。
BackfillState::Initial::Initial(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::Initial::Initial);
  // 从最慢目标的完成位置开始，避免漏掉其他目标已处理过的对象。
  backfill_state().last_backfill_started = peering_state().earliest_backfill();
    DEBUGDPP("{}: bft={} from {}",
      pg(),
      __func__,
      peering_state().get_backfill_targets(),
      backfill_state().last_backfill_started);
  for (const auto& bt : peering_state().get_backfill_targets()) {
    DEBUGDPP("{}: target shard {} from {}",
      pg(), __func__, bt, peering_state().get_peer_last_backfill(bt));
  }
  // 没有目标或所有目标已到最大边界时不应新建这轮回填。
  ceph_assert(peering_state().get_backfill_targets().size());
  ceph_assert(!backfill_state().last_backfill_started.is_max());
  // 最终按目标数等待结束确认，和对象推送数分开计算。
  backfill_state().replicas_in_backfill =
    peering_state().get_backfill_targets().size();
}

// 第一次预约触发后，为每个目标建立独立的扫描起点。
boost::statechart::result
BackfillState::Initial::react(const BackfillState::Triggered& evt)
{
  LOG_PREFIX(BackfillState::Initial::react::Triggered);
  DEBUGDPP("", pg());
  // 构造到首次触发之间最低边界应保持不变。
  ceph_assert(backfill_state().last_backfill_started == \
              peering_state().earliest_backfill());
  // 只有配对流程已进入回填阶段才可派发工作。
  ceph_assert(peering_state().is_backfilling());
  // initialize ReplicaBackfillIntervals
  // 目标已有进度可能不同，各自从本端记录的完成位置续扫。
  for (const auto& bt : peering_state().get_backfill_targets()) {
    // 清空旧对象并把区间两端都置于该目标的边界。
    backfill_state().peer_backfill_info[bt].reset(
      peering_state().get_peer_last_backfill(bt));
  }
  // 主端需覆盖所有目标，因此从公共最低边界起步。
  backfill_state().backfill_info.reset(backfill_state().last_backfill_started);
  // 防御性检查空区间是否都已到末尾，正常初态的主端起点小于最大值。
  if (Enqueuing::all_enqueued(peering_state(),
                              backfill_state().backfill_info,
                              backfill_state().peer_backfill_info)) {
    DEBUGDPP("switching to Done state", pg());
    // 没有剩余范围时直接通知监听器。
    return transit<BackfillState::Done>();
  } else {
    DEBUGDPP("switching to Enqueuing state", pg());
    // 由比较循环决定先取哪一端的对象列表。
    return transit<BackfillState::Enqueuing>();
  }
}

// -- Enqueuing
// 将扫描后发生的更新重放到主端区间，避免按过期版本决定推送。
void BackfillState::Enqueuing::maybe_update_range()
{
  LOG_PREFIX(BackfillState::Enqueuing::maybe_update_range);
  // 已追到主端预计的最新版本时无需重放。
  if (auto& primary_bi = backfill_state().backfill_info;
      primary_bi.version >= pg().get_projected_last_update()) {
    INFODPP("bi is current", pg());
    // 区间不能领先于所属 PG 已知的最新变更。
    ceph_assert(primary_bi.version == pg().get_projected_last_update());
  // 只有扫描基线未落到日志尾界之前，才能靠增量修补。
  } else if (primary_bi.version >= peering_state().get_log_tail()) {
    // 常规和在途日志都为空时没有可用条目，单看其中一份不足以早退。
    if (peering_state().get_pg_log().get_log().empty() &&
        pg().get_projected_log().empty()) {
      /* Because we don't move log_tail on split, the log might be
       * empty even if log_tail != last_update.  However, the only
       * way to get here with an empty log is if log_tail is actually
       * eversion_t(), because otherwise the entry which changed
       * last_update since the last scan would have to be present.
       */
      // 这里仅接受零版本基线，直接返回且不抬高区间版本。
      ceph_assert(primary_bi.version == eversion_t());
      return;
    }
    DEBUGDPP("bi is old, ({}) can be updated with log to {}",
	     pg(),
	     primary_bi.version,
	     pg().get_projected_last_update());
    // 两份日志共用同一回调，后处理的变更覆盖同一对象较早的版本。
    auto func =
      [&](const pg_log_entry_t& e) {
        DEBUGDPP("maybe_update_range(lambda): updating from version {}",
	  pg(), e.version);
        // 只修改左闭右开的当前范围，右端对象留给下批扫描。
        if (e.soid >= primary_bi.begin && e.soid <  primary_bi.end) {
	  // 更新条目需要重建该对象的分片版本关系。
	  if (e.is_update()) {
	    DEBUGDPP("maybe_update_range(lambda): {} updated to ver {}",
	      pg(), e.soid, e.version);
	    // 未列出写入分片表示此次更新适用于全部分片。
	    if (e.written_shards.empty()) {
	      // Log entry updates all shards, replace all entries for e.soid
	      // 先删掉同一对象的所有特例，再用 NO_SHARD 保存统一版本。
	      primary_bi.objects.erase(e.soid);
	      primary_bi.objects.insert(
			   std::make_pair(e.soid,
					  std::make_pair(shard_id_t::NO_SHARD,
							 e.version)));
	    } else {
	      // Update backfill interval for shards modified by log entry
	      // 部分写入先按实际数据分片号展开旧版本，以便保留未写分片。
	      std::map<shard_id_t,eversion_t> versions;
	      // Create map from existing entries in backfill entry
	      // 主端用多重映射保存同一对象的默认版本和例外版本。
	      const auto & [begin, end] = primary_bi.objects.equal_range(e.soid);
	      // 只拷贝当前对象的条目，不改动区间内的相邻对象。
	      for (const auto & entry : std::ranges::subrange(begin, end)) {
		const auto & [shard, version] = entry.second;
		versions[shard] = version;
	      }
	      // Update entries in map that are modified by log entry
	      // written_shards holds relative shard ids
	      // 记录是否至少一个回填目标可共用本次写入的新版本。
	      bool uses_default = false;
	      // 日志按池内相对分片编号记录写入集合。
	      const pg_pool_t &pool = peering_state().get_pool();
	      // 逐个目标决定使用新默认值还是保留自己的旧版本。
	      for (const auto & shard : peering_state().get_backfill_targets()) {
		// 将实际数据分片号转换到日志使用的编号空间再判断。
		if (e.is_written_shard(pool.get_relative_shard(shard.shard))) {
		  // 已写目标移除旧特例，否则比较时旧特例会遮住新默认值。
		  versions.erase(shard.shard);
		  uses_default = true;
		} else {
		  // 未写目标已有显式版本时保持原值。
		  if (!versions.contains(shard.shard)) {
		    // 没有显式版本时以这次变更前的版本补齐。
		    versions[shard.shard] = e.prior_version;
		  }
		  //Else: keep existing version
		}
	      }
	      // 仅当有目标命中本次写入时才需要默认版本。
	      if (uses_default) {
		versions[shard_id_t::NO_SHARD] = e.version;
	      } else {
		// 全部目标都有独立版本，移除可能残留的旧默认值。
		versions.erase(shard_id_t::NO_SHARD);
	      }
	      // Erase and recreate backfill interval for e.soid using map
	      // 用整理后的整组版本替换原记录，防止留下失效的分片条目。
	      primary_bi.objects.erase(e.soid);
	      // 同一对象保留多条记录，后续比较按目标选择。
	      for (auto & [shard, version] : versions) {
		primary_bi.objects.insert(
			     std::make_pair(e.soid,
					    std::make_pair(shard, version)));
	      }
	    }
	  // 日志已删除的对象不再作为主端推送源。
	  } else if (e.is_delete()) {
            DEBUGDPP("maybe_update_range(lambda): {} removed",
	      pg(), e.soid);
            // 一次清除所有版本，目标上的残留会在比较时进入删除路径。
            primary_bi.objects.erase(e.soid); // Erase all entries for e.soid
          }
        }
      };
    DEBUGDPP("scanning pg log first", pg());
    // 先应用扫描基线之后已进入 PG 日志的变更。
    peering_state().scan_log_after(primary_bi.version, func);
    DEBUGDPP("scanning projected log", pg());
    // 再从同一基线补上尚在后端处理的变更。
    pg().get_projected_log().scan_log_after(primary_bi.version, func);
    // 两段同步遍历完成后才推进版本，下一轮跳过已应用的条目。
    primary_bi.version = pg().get_projected_last_update();
  } else {
    // 调用方本应先安排重扫，缺少日志时继续比较会漏掉更新。
    ceph_abort_msg(
      "scan_range should have raised primary_bi.version past log_tail");
  }
}

// 重扫和日志重放后丢弃已经作出派发决定的对象前缀。
void BackfillState::Enqueuing::trim_backfill_infos()
{
  // 各目标的完成位置可能领先于公共派发游标。
  for (const auto& bt : peering_state().get_backfill_targets()) {
    // 取较大边界并连同边界对象一起裁掉，不能让快目标倒退。
    backfill_state().peer_backfill_info[bt].trim_to(
      std::max(peering_state().get_peer_last_backfill(bt),
               backfill_state().last_backfill_started));
  }
  // 主端只按公共游标裁剪，保留慢目标还需要的对象。
  backfill_state().backfill_info.trim_to(
    backfill_state().last_backfill_started);
}

// 判断对象空间是否已经遍历完，不检查后端回调或最终确认。
/* static */ bool BackfillState::Enqueuing::all_enqueued(
  const PeeringFacade& peering_state,
  const PrimaryBackfillInterval& backfill_info,
  const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info)
{
  // 主端既要扫到最大边界，又要取尽最后一批对象。
  const bool all_local_enqueued = \
    backfill_info.extends_to_end() && backfill_info.empty();
  // 任一目标还有未扫范围或残留对象都可能产生删除请求。
  const bool all_peer_enqueued = std::all_of(
    std::begin(peer_backfill_info),
    std::end(peer_backfill_info),
    [] (const auto& kv) {
      [[maybe_unused]] const auto& [ shard, peer_backfill_info ] = kv;
      // 空批次只有在右端为最大值时才表示该目标已遍历完。
      return peer_backfill_info.extends_to_end() && peer_backfill_info.empty();
    });
  // 两侧都耗尽后才可结束差异比较。
  return all_local_enqueued && all_peer_enqueued;
}

// 用目标中最小的区间起点决定下一步比较位置。
hobject_t BackfillState::Enqueuing::earliest_peer_backfill(
  const std::map<pg_shard_t,
                 ReplicaBackfillInterval>& peer_backfill_info) const
{
  // 最大哨兵不会压过任何实际对象键。
  hobject_t e = hobject_t::get_max();
  // 只纳入本轮配对选出的目标。
  for (const pg_shard_t& bt : peering_state().get_backfill_targets()) {
    const auto iter = peer_backfill_info.find(bt);
    // 目标必须已在首次触发时分配区间。
    ceph_assert(iter != peer_backfill_info.end());
    // 空区间的起点等于结束位置，也会限制主端能前进多远。
    e = std::min(e, iter->second.begin);
  }
  return e;
}

// 判断是否缺少下一次比较所需的目标摘要。
bool BackfillState::Enqueuing::should_rescan_replicas(
  const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
  const PrimaryBackfillInterval& backfill_info) const
{
  const auto& targets = peering_state().get_backfill_targets();
  // 任一目标符合条件即可切换状态，实际发送时再遍历全部目标。
  return std::any_of(std::begin(targets), std::end(targets),
    [&] (const auto& bt) {
      // 与发送端共用判定，确保进入扫描状态后确有目标可等。
      return ReplicasScanning::replica_needs_scan(peer_backfill_info.at(bt),
                                                  backfill_info);
    });
}

// 判断主端是否已用完当前批次并挡住了所有目标。
bool BackfillState::Enqueuing::should_rescan_primary(
  const std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info,
  const PrimaryBackfillInterval& backfill_info) const
{
  // 边界相等也要补扫，不能把下一批可能出现的对象当成对端多余项。
  return backfill_info.begin <= earliest_peer_backfill(peer_backfill_info) &&
	 !backfill_info.extends_to_end() && backfill_info.empty();
}

// 将比较结果应用到区间和派发游标，供下一轮重新取最小键。
void BackfillState::Enqueuing::trim_backfilled_object_from_intervals(
  BackfillState::Enqueuing::result_t&& result,
  hobject_t& last_backfill_started,
  std::map<pg_shard_t, ReplicaBackfillInterval>& peer_backfill_info)
{
  // 只消费首项确实参与此次比较的目标。
  std::for_each(std::begin(result.pbi_targets), std::end(result.pbi_targets),
    [&peer_backfill_info] (const auto& bt) {
      // 弹出后起点移到下一对象，批次耗尽时移到右边界。
      peer_backfill_info.at(bt).pop_front();
    });
  // 即使无需发送请求，也要越过已比较的对象。
  last_backfill_started = std::move(result.new_last_backfill_started);
}

// 最早目标对象排在主端首项之前时，为持有它的目标安排删除。
BackfillState::Enqueuing::result_t
BackfillState::Enqueuing::remove_on_peers(const hobject_t& check)
{
  LOG_PREFIX(BackfillState::Enqueuing::remove_on_peers);
  // set `new_last_backfill_started` to `check`
  // 以目标对象作为新游标，主端首项留给下一轮。
  result_t result { {}, check };
  // 同一多余对象可能同时存在于多个目标。
  for (const auto& bt : peering_state().get_backfill_targets()) {
    const auto& pbi = backfill_state().peer_backfill_info.at(bt);
    // 只删除首项等于最小键的目标上的副本。
    if (pbi.begin == check) {
      // 记下稍后必须消费首项的目标。
      result.pbi_targets.insert(bt);
      // 删除消息携带该目标摘要中的版本。
      const auto& version = pbi.objects.begin()->second;
      // 先按对象合并登记删除，使进度不能绕过更早的未完成推送。
      backfill_state().progress_tracker->enqueue_drop(pbi.begin);
      // 监听器按目标暂存删除，主循环随后统一发送。
      backfill_listener().enqueue_drop(bt, pbi.begin, version);
    }
  }
  DEBUGDPP("BACKFILL removing {} from peers {}",
	   pg(), check, result.pbi_targets);
  // 最小键来自目标集合，至少有一个区间必须命中。
  ceph_assert(!result.pbi_targets.empty());
  return result;
}

// 以主端首对象为准，合并需要恢复的目标并保留应消费的区间集合。
BackfillState::Enqueuing::result_t
BackfillState::Enqueuing::update_on_peers(const hobject_t& check)
{
  LOG_PREFIX(BackfillState::Enqueuing::update_on_peers);
  DEBUGDPP("check={}", pg(), check);
  const auto& primary_bi = backfill_state().backfill_info;
  // 即使所有副本都匹配，本轮仍会消费主端对象。
  result_t result { {}, primary_bi.begin };
  // 按对象汇总恢复版本和目标列表，避免逐目标启动后端恢复。
  std::map<hobject_t, std::pair<eversion_t, std::vector<pg_shard_t>>> backfills;

  // 分片版本用于比较，整个对象的最大版本用于发起恢复。
  std::map<shard_id_t,eversion_t> versions;
  auto it = primary_bi.objects.begin();
  const hobject_t& hoid = it->first;
  eversion_t obj_v;
  // 只读首对象的连续记录，后续对象留给下一轮。
  while (it != primary_bi.objects.end() && it->first == hoid) {
    // 同时计算恢复版本并索引各分片的期望版本。
    obj_v = std::max(obj_v, it->second.second);
    versions[it->second.first] = it->second.second;
    ++it;
  }

  // 每个目标独立判断版本不符、确实缺失或已越过该对象。
  for (const auto& bt : peering_state().get_backfill_targets()) {
    const auto& peer_bi = backfill_state().peer_backfill_info.at(bt);

    // Find all check peers that have the wrong version
    // 只有最小目标键和当前目标键都等于主端首项才有同名版本可比。
    if (check == primary_bi.begin && check == peer_bi.begin) {
      eversion_t replicaobj_v;
      // 优先使用该目标在部分写入后保留的显式版本。
      if (versions.contains(bt.shard)) {
	replicaobj_v = versions.at(bt.shard);
      } else {
	// 没有特例的分片共用默认版本。
	replicaobj_v = versions.at(shard_id_t::NO_SHARD);
      }
      // 对端版本只要不同就需要恢复，不能只检查是否偏小。
      if (peer_bi.objects.begin()->second != replicaobj_v) {
	// 多目标重复登记只计一次，但每个不匹配目标仍要加入推送列表。
	std::ignore = backfill_state().progress_tracker->enqueue_push(
	  primary_bi.begin);
	auto &[v, peers] = backfills[primary_bi.begin];
	// 同一对象汇总出的恢复版本必须一致，零值表示尚未填写。
	assert(v == obj_v || v == eversion_t());
	v = obj_v;
	// 只把版本有差异的目标交给后端。
	peers.push_back(bt);
      } else {
        // it's fine, keep it! OR already recovering
      }
      // 版本相同也已完成比较，仍要消费这个目标的首项。
      result.pbi_targets.insert(bt);
    } else {
      // Only include peers that we've caught up to their backfill line
      // otherwise, they only appear to be missing this object
      // because their peer_bi.begin > backfill_info.begin.
      // 主端对象严格越过该目标完成线才可判缺，否则它可能只是被裁掉了。
      if (primary_bi.begin > peering_state().get_peer_last_backfill(bt)) {
	// 缺失与版本不符共用同一对象的在途计数。
	std::ignore = backfill_state().progress_tracker->enqueue_push(
	  primary_bi.begin);
	// 缺失目标加入同一恢复批次，其当前首项仍需留待下次比较。
	auto &[v, peers] = backfills[primary_bi.begin];
	assert(v == obj_v || v == eversion_t());
	v = obj_v;
	peers.push_back(bt);
      }
    }
  }
  // 所有目标判断完再发起恢复，完全匹配时列表为空。
  for (auto &backfill : backfills) {
    auto &soid = backfill.first;
    auto &obj_v = backfill.second.first;
    auto &peers = backfill.second.second;
    // PGRecovery 登记缺失并等待限流和后端恢复，完成后回送 ObjectPushed。
    // 若后端已在恢复该对象，监听器直接返回，不为重复请求另装完成回调。
    backfill_listener().enqueue_push(soid, obj_v, peers);
  }
  // 返回应消费的目标集合，它与需要推送的目标集合可能不同。
  return result;
}

// 检查当前批次能否继续取对象，是否还需续扫另行判断。
bool BackfillState::Enqueuing::Enqueuing::all_emptied(
  const PrimaryBackfillInterval& local_backfill_info,
  const std::map<pg_shard_t,
                 ReplicaBackfillInterval>& peer_backfill_info) const
{
  const auto& targets = peering_state().get_backfill_targets();
  const auto replicas_emptied =
    // 逐个检查本轮目标，只要一个区间非空就还有候选键。
    std::all_of(std::begin(targets), std::end(targets),
      [&] (const auto& bt) {
        return peer_backfill_info.at(bt).empty();
      });
  // 主端和目标都没有现成对象时结束本批循环。
  return local_backfill_info.empty() && replicas_emptied;
}

// 每次进入都先校正区间，再按对象顺序派发，直到需要异步结果或额度。
BackfillState::Enqueuing::Enqueuing(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::Enqueuing::Enqueuing);
  auto& primary_bi = backfill_state().backfill_info;

  // update our local interval to cope with recent changes
  // 从已派发位置重放，避免漏掉扫描后插入在原首项之前的对象。
  primary_bi.begin = backfill_state().last_backfill_started;
  // 扫描期间若日志已裁过基线，增量重放无法还原整个区间。
  if (primary_bi.version < peering_state().get_log_tail()) {
    // it might be that the OSD is so flooded with modifying operations
    // that backfill will be spinning here over and over. For the sake
    // of performance and complexity we don't synchronize with entire PG.
    // similar can happen in classical OSD.
    WARNDPP("bi is old, rescanning of local backfill_info", pg());
    // 不持有整个 PG 的锁等待扫描，写入持续推进尾界时可能多次重扫。
    post_event(RequestPrimaryScanning{});
    return;
  } else {
    // 日志仍覆盖基线时就地修正，省去再次读取对象列表。
    maybe_update_range();
  }
  // 重放后再裁剪，避免旧边界上的条目被重新加入比较。
  trim_backfill_infos();

  // 先补齐挡在最前面的主端区间，避免误删尚未列出的对象。
  if (should_rescan_primary(backfill_state().peer_backfill_info,
				   primary_bi)) {
    // need to grab one another chunk of the object namespace and restart
    // the queueing.
    DEBUGDPP("reached end for current local chunk", pg());
    // 将状态切换排到本次反应之后，当前构造函数立即退出。
    post_event(RequestPrimaryScanning{});
    return;
  }

  // 每轮最多消费一个对象键，重新检查额度和目标摘要。
  do {
    // 预算由监听器检查，包括重试时已预留的额度。
    if (!backfill_listener().budget_available()) {
      // 进度表为空时没有对象回调能唤醒比较循环。
      if (backfill_state().progress_tracker->tracked_objects_completed()) {
        INFODPP("backfill budget unavailable with nothing in flight, "
                "entering BudgetBlocked", pg());
        // 单独等待限流额度，由 BudgetAvailable 触发重试。
        post_event(RequestBudgetBlocked{});
      } else {
        // 表中仍有记录时进入 Waiting，删除项自身没有推送回调。
        post_event(RequestWaiting{});
      }
      return;
    // 预算允许后再检查是否需要更多目标摘要。
    } else if (should_rescan_replicas(backfill_state().peer_backfill_info,
				      primary_bi)) {
      // Count simultaneous scans as a single op and let those complete
      // 一次切换可请求多个目标，等所需摘要收齐再比较。
      post_event(RequestReplicasScanning{});
      return;
    }

    // 所有批次都空时不能读取首项，转到循环后的续扫或收尾判断。
    if (all_emptied(primary_bi, backfill_state().peer_backfill_info)) {
      break;
    }
    // Get object within set of peers to operate on and the set of targets
    // for which that object applies.
    // 取目标最小键，与主端当前首项或空区间边界比较。
    if (const hobject_t check = \
          earliest_peer_backfill(backfill_state().peer_backfill_info);
        check < primary_bi.begin) {
      // Don't increment ops here because deletions
      // are cheap and not replied to unlike real recovery_ops,
      // and we can't increment ops without requeueing ourself
      // for recovery.
      // 严格小于主端起点的键只存在于目标侧。
      auto result = remove_on_peers(check);
      // 仅推进持有多余对象的目标，暂不消费主端首项。
      trim_backfilled_object_from_intervals(std::move(result),
					    backfill_state().last_backfill_started,
					    backfill_state().peer_backfill_info);
      // 把本轮暂存的删除消息交给发送层，此处不等对端事务完成。
      backfill_listener().maybe_flush();
    // 主端有对象且没有更早的目标键时才可比较版本或判缺。
    } else if (!primary_bi.empty()) {
      // 按目标合并需要推送的副本，保留匹配首项的消费清单。
      auto result = update_on_peers(check);
      // 先移走各目标同名项并记录已比较位置。
      trim_backfilled_object_from_intervals(std::move(result),
					    backfill_state().last_backfill_started,
					    backfill_state().peer_backfill_info);
      // 主端同一键可能有多个分片版本，一次全部弹出。
      primary_bi.pop_front();
      // 让监听器发送尚未刷出的删除批次。
      backfill_listener().maybe_flush();
    } else {
      // 主端已空且目标没有更早的键，退出后重新判断主端续扫条件。
      break;
    }
  // 只要任一批次仍有对象就重新选择最早的候选键。
  } while (!all_emptied(primary_bi, backfill_state().peer_backfill_info));

  // 消费完当前主端批次后，检查下一个区间是否会影响比较。
  if (should_rescan_primary(backfill_state().peer_backfill_info,
				   primary_bi)) {
    // need to grab one another chunk of the object namespace and restart
    // the queueing.
    DEBUGDPP("reached end for current local chunk", pg());
    // 需要下一批主端对象时先扫描，保留已登记的在途操作。
    post_event(RequestPrimaryScanning{});
    return;
  } else {
    // 所有推送已回报且两侧遍历完毕，才可以只靠本地记账收尾。
    if (backfill_state().progress_tracker->tracked_pushes_completed()
	&& Enqueuing::all_enqueued(peering_state(),
				   backfill_state().backfill_info,
				   backfill_state().peer_backfill_info)) {
      // 删除没有单独的完成事件，主动清空剩余删除并结算统计。
      backfill_state().progress_tracker->complete_drops();
      // 把派发位置置为最大哨兵，标明已遍历整个对象空间。
      backfill_state().last_backfill_started = hobject_t::get_max();
      // 监听器向尚未到达最大边界的目标发送 FINISH。
      backfill_listener().update_peers_last_backfill(hobject_t::get_max());
    }
    DEBUGDPP("reached end for both local and all peers "
	     "but still has in-flight operations", pg());
    // 有推送时等待对象回报，已发送结束消息时等待目标确认。
    post_event(RequestWaiting{});
  }
}

// -- PrimaryScanning
// 进入主端扫描状态时保存基线并委托监听器异步取一批对象。
BackfillState::PrimaryScanning::PrimaryScanning(my_context ctx)
  : my_base(ctx)
{
  // 必须在发起扫描前采样，返回后再取版本可能跳过等待期间的更新。
  backfill_state().backfill_info.version = peering_state().get_pg_committed_to();
  // PGRecovery 获取限流额度后调用后端，中断退出时不投递扫描成功事件。
  backfill_listener().request_primary_scan(
    backfill_state().backfill_info.begin);
}

// 接收本地扫描结果并决定是否立即重放增量日志。
boost::statechart::result
BackfillState::PrimaryScanning::react(PrimaryScanned evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::PrimaryScanned);
  DEBUGDPP("", pg());
  // 将扫描前保存的版本附到新批次，保留完整的重放范围。
  evt.result.version = backfill_state().backfill_info.version;
  // 暂停时也接管结果，恢复后可直接使用。
  backfill_state().backfill_info = std::move(evt.result);
  // 未暂停时立即重新检查日志尾界。
  if (!backfill_state().is_suspended()) {
    return transit<Enqueuing>();
  } else {
    DEBUGDPP("backfill suspended, not going Enqueuing", pg());
    // 暂停期间已收到结果，下一次触发无需重复扫描。
    backfill_state().go_enqueuing_on_resume();
  }
  return discard_event();
}

// 暂停主端比较，尚未返回的扫描请求仍由监听器管理。
boost::statechart::result
BackfillState::PrimaryScanning::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::SuspendBackfill);
  DEBUGDPP("suspended within PrimaryScanning", pg());
  // 记录暂停后留在原状态接收结果。
  backfill_state().on_suspended();
  return discard_event();
}

// 重新取得预约时检查本地扫描是否已经返回。
boost::statechart::result
BackfillState::PrimaryScanning::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::Triggered);
  // 扫描状态中的再次触发只允许用于恢复。
  ceph_assert(backfill_state().is_suspended());
  // 取走暂停期间登记的唤醒意图，有结果才重启比较。
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  // 先恢复后收到结果时，继续等待 PrimaryScanned。
  return discard_event();
}

// 主端扫描与上一批推送可交错完成。
boost::statechart::result
BackfillState::PrimaryScanning::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::PrimaryScanning::react::ObjectPushed);
  DEBUGDPP("PrimaryScanning::react() on ObjectPushed; evt.object={}",
    pg(), evt.object);
  // 允许在区间和进度表均耗尽时直接发布最大边界，否则仍等扫描。
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, true);
  return discard_event();
}

// -- ReplicasScanning
// 判断缺少目标摘要是否会使当前主端对象的比较失去依据。
bool BackfillState::ReplicasScanning::replica_needs_scan(
  const ReplicaBackfillInterval& replica_backfill_info,
  const PrimaryBackfillInterval& local_backfill_info)
{
  // 目标已空、起点不晚于主端且还有后续范围时才需续扫。
  return replica_backfill_info.empty() && \
         replica_backfill_info.begin <= local_backfill_info.begin && \
         !replica_backfill_info.extends_to_end();
}

// 为本轮需要续扫的每个目标分别发出摘要请求。
BackfillState::ReplicasScanning::ReplicasScanning(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::ReplicasScanning);
  // 各目标进度独立，已有可用对象的区间继续保留。
  for (const auto& bt : peering_state().get_backfill_targets()) {
    // 复用进入本状态前的判断，只请求挡住比较的目标。
    if (const auto& pbi = backfill_state().peer_backfill_info.at(bt);
        replica_needs_scan(pbi, backfill_state().backfill_info)) {
	DEBUGDPP("scanning peer osd.{} from {}", pg(), bt, pbi.end);
      // 从上批右端开始请求，实际返回的区间终点由对端提供。
      backfill_listener().request_replica_scan(bt, pbi.end, hobject_t{});

      // 每个目标本轮最多登记一次，等待集合按完整分片标识区分。
      ceph_assert(waiting_on_backfill.find(bt) == \
                  waiting_on_backfill.end());
      // 后续响应按来源移除，返回顺序无需与发送一致。
      waiting_on_backfill.insert(bt);
    }
  }
  // 空等待集合无法靠摘要唤醒，进入此状态时必须有请求。
  ceph_assert(!waiting_on_backfill.empty());
  // TODO: start_recovery_op(hobject_t::get_max()); // XXX: was pbi.end
}

#if 0
BackfillState::ReplicasScanning::~ReplicasScanning()
{
  // TODO: finish_recovery_op(hobject_t::get_max());
}
#endif

// 按来源接收目标摘要，只有本轮最后一份所需结果可以恢复比较。
boost::statechart::result
BackfillState::ReplicasScanning::react(ReplicaScanned evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::ReplicaScanned);
  DEBUGDPP("got scan result from osd={}, result={}",
    pg(), evt.from, evt.result);
  // TODO: maybe we'll be able to move waiting_on_backfill from
  // the machine to the state.
  // 非回填目标的响应违反当前轮次的前提。
  ceph_assert(peering_state().is_backfill_target(evt.from));
  // 只有仍在等待集合内的来源能替换区间，重复响应不会再次消费名额。
  if (waiting_on_backfill.erase(evt.from)) {
    // 移入该目标的新批次，其他目标已缓存的对象保持不变。
    // PGRecovery 分派前已按来源释放扫描额度，此处只接管摘要并推进状态。
    backfill_state().peer_backfill_info[evt.from] = std::move(evt.result);
    // 任一所需摘要缺席时仍无法可靠选择全局最小键。
    if (waiting_on_backfill.empty()) {
      // 收齐后检查区间表规模与配对目标数一致。
      ceph_assert(backfill_state().peer_backfill_info.size() == \
                  peering_state().get_backfill_targets().size());
      // 预约仍有效时可立即合并比较。
      if (!backfill_state().is_suspended()) {
	return transit<Enqueuing>();
      } else {
	DEBUGDPP("backfill suspended, not going Enqueuing", pg());
	// 暂停期间收齐摘要，保存恢复时应执行的转移。
	backfill_state().go_enqueuing_on_resume();
      }
    }
  } else {
    // 来源仍属目标但本轮未等待它，忽略多出的响应。
    // we suspended backfill for a while due to a too full, and this
    // is an extra response from a non-too-full peer
    DEBUGDPP("suspended backfill (too full?)", pg());
  }
  return discard_event();
}

// 暂停副本比较时保留已发请求对应的等待集合。
boost::statechart::result
BackfillState::ReplicasScanning::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::SuspendBackfill);
  DEBUGDPP("suspended within ReplicasScanning", pg());
  // 后续摘要仍可依次移出等待集合。
  backfill_state().on_suspended();
  return discard_event();
}

// 重新取得预约时恢复原来的副本扫描批次。
boost::statechart::result
BackfillState::ReplicasScanning::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::Triggered);
  // 防止把运行中的重复触发当作新一轮扫描。
  ceph_assert(backfill_state().is_suspended());
  // 仅当暂停期间最后一份摘要已经到达时回到比较。
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  // 尚缺摘要时留在原状态，不重复发送已有请求。
  return discard_event();
}

// 等待目标摘要期间独立结算早先的对象推送。
boost::statechart::result
BackfillState::ReplicasScanning::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::ReplicasScanning::react::ObjectPushed);
  DEBUGDPP("ReplicasScanning::react() on ObjectPushed; evt.object={}",
    pg(), evt.object);
  // 允许满足全部完成条件时推进到最大值，不改动摘要等待集合。
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, true);
  return discard_event();
}


// -- Waiting
// 进入等待状态后依靠已发工作的回调继续推进。
BackfillState::Waiting::Waiting(my_context ctx)
  : my_base(ctx)
{
}

// 对象回报可触发下一轮派发，也可能是最后一次推送。
boost::statechart::result
BackfillState::Waiting::react(ObjectPushed evt)
{
  LOG_PREFIX(BackfillState::Waiting::react::ObjectPushed);
  DEBUGDPP("Waiting::react() on ObjectPushed; evt.object={}", pg(), evt.object);
  // 禁止在这里直接发布最大边界，留给重新进入的比较循环统一收尾。
  backfill_state().progress_tracker->complete_to(evt.object, evt.stat, false);
  // 即使还有其他推送在途，也可以重新检查可用额度。
  if (!backfill_state().is_suspended()) {
    return transit<Enqueuing>();
  } else {
    DEBUGDPP("backfill suspended, not going Enqueuing", pg());
    // 暂停时先完成记账，恢复后再尝试派发。
    backfill_state().go_enqueuing_on_resume();
  }
  return discard_event();
}

// 在等待推送或结束确认时暂停新工作。
boost::statechart::result
BackfillState::Waiting::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::Waiting::react::SuspendBackfill);
  DEBUGDPP("suspended within Waiting", pg());
  // 保留原有在途记录，后续回调仍可更新进度。
  backfill_state().on_suspended();
  return discard_event();
}

// 恢复等待状态时检查暂停期间是否已有推送回报。
boost::statechart::result
BackfillState::Waiting::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::Waiting::react::Triggered);
  // 只接受与暂停配对的恢复触发。
  ceph_assert(backfill_state().is_suspended());
  // 有延迟唤醒就重查区间和预算。
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  // 没有对象回报时仍等待原来的完成事件。
  return discard_event();
}

// -- BudgetBlocked
// 没有可用预算和待结算对象时单独申请唤醒。
BackfillState::BudgetBlocked::BudgetBlocked(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::BudgetBlocked);
  DEBUGDPP("budget unavailable with nothing in flight, "
           "waiting for throttle slot to become available", pg());
  // PGRecovery 合并重复申请，取得额度并保留凭据后投递 BudgetAvailable。
  // 取得额度时若回填状态指针为空，监听器释放额度且不再投递事件。
  backfill_listener().request_budget_retry();
}

// 限流等待期间也可能失去回填预约。
boost::statechart::result
BackfillState::BudgetBlocked::react(SuspendBackfill evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::SuspendBackfill);
  DEBUGDPP("suspended within BudgetBlocked", pg());
  // 暂停派发，仍允许已请求的额度到达。
  backfill_state().on_suspended();
  return discard_event();
}

// 恢复预约后检查限流等待是否已结束。
boost::statechart::result
BackfillState::BudgetBlocked::react(Triggered evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::Triggered);
  // 此处触发表示恢复，不能代替额度到达事件。
  ceph_assert(backfill_state().is_suspended());
  // 只有额度在暂停期间到达才立即重试。
  if (backfill_state().on_resumed()) {
    DEBUGDPP("Backfill resumed, going Enqueuing", pg());
    return transit<Enqueuing>();
  }
  // 额度尚未到达时继续等待同一申请。
  return discard_event();
}

// 限流器已授予额度，恢复预约是否有效决定何时使用。
boost::statechart::result
BackfillState::BudgetBlocked::react(BudgetAvailable evt)
{
  LOG_PREFIX(BackfillState::BudgetBlocked::react::BudgetAvailable);
  DEBUGDPP("BudgetBlocked::react() on BudgetAvailable", pg());
  // 未暂停时重新进入比较，监听器仍持有已取得的额度。
  if (!backfill_state().is_suspended()) {
    return transit<Enqueuing>();
  } else {
    DEBUGDPP("backfill suspended, not going Enqueuing", pg());
    // 暂停中先保存唤醒意图，避免提前派发新工作。
    backfill_state().go_enqueuing_on_resume();
  }
  return discard_event();
}

// -- Done
// 进入终态后把回填完成交还给配对流程。
BackfillState::Done::Done(my_context ctx)
  : my_base(ctx)
{
  LOG_PREFIX(BackfillState::Done::Done);
  INFODPP("backfill is done", pg());
  // PGRecovery 调度 Backfilled 事件，后续 PG 状态由配对机决定。
  backfill_listener().backfilled();
}

// -- Crashed
// 当前状态无法接受该事件时进入兜底状态。
BackfillState::Crashed::Crashed()
{
  // 事件顺序错误直接中止进程，不走预约恢复路径。
  ceph_abort_msg("{}: this should not happen");
}

// ProgressTracker is an intermediary between the BackfillListener and
// BackfillMachine + its states. All requests to push or drop an object
// are directed through it. The same happens with notifications about
// completing given operations which are generated by BackfillListener
// and dispatched as i.e. ObjectPushed events.
// This allows ProgressTacker to track the list of in-flight operations
// which is essential to make the decision whether the entire machine
// should switch from Waiting to Done keep in Waiting.
// ProgressTracker also coordinates .last_backfill_started and stats
// updates.
// 判断是否还存在任何未结算项，供额度不足时选择唤醒方式。
bool BackfillState::ProgressTracker::tracked_objects_completed() const
{
  // 即使推送计数为零，尚未清理的删除也会使这里返回假。
  return registry.empty();
}

// 同一对象可由多个目标请求推送，进度表只占一个位置。
bool BackfillState::ProgressTracker::enqueue_push(const hobject_t& obj)
{
  // 保留已有记录的阶段和统计，新推送在回报前没有统计值。
  [[maybe_unused]] const auto [it, first_seen] = registry.try_emplace(
    obj, registry_item_t{op_stage_t::enqueued_push, std::nullopt});
  // 只有首次占用该键才增加待回报的对象数。
  if (first_seen) {
    // multiple targets may enqueue the same object; only count it once
    ++num_pending_pushes;
  }
  // 返回是否新建记录，目标列表仍由调用方独立汇总。
  return first_seen;
}

// 将无需单独回报的删除也放进按键排序的进度表。
void BackfillState::ProgressTracker::enqueue_drop(const hobject_t& obj)
{
  // 多个目标删除同一对象只登记一次，并提供可立即结算的默认统计。
  registry.try_emplace(
    obj, registry_item_t{op_stage_t::enqueued_drop, pg_stat_t{}});
}

// 先记录单个对象完成，再从最小键开始发布无缺口的完成前缀。
void BackfillState::ProgressTracker::complete_to(
  const hobject_t& obj,
  const pg_stat_t& stats,
  bool may_push_to_max)
{
  LOG_PREFIX(BackfillState::ProgressTracker::complete_to);
  DEBUGDPP("obj={}", pg(), obj);
  // 按回调对象查找记录，允许后派发的推送先完成。
  if (auto completion_iter = registry.find(obj);
      completion_iter != std::end(registry)) {
    // 只有仍在等待推送的记录才消耗一次计数。
    if (completion_iter->second.stage == op_stage_t::enqueued_push) {
      // 在递减前检查登记数与对象阶段一致。
      ceph_assert(num_pending_pushes > 0);
      --num_pending_pushes;
    }
    // 保存统计供顺序结算，较早的推送未完成时本项仍留在表内。
    completion_iter->second = \
      registry_item_t{ op_stage_t::completed_push, stats };
  } else {
    // 未登记或已从表中移除的对象再次回报都会中止进程。
    ceph_abort_msg("completing untracked object shall not happen");
  }
  // 以最慢目标原有的位置为起点，没有可释放前缀时保持此值。
  auto new_last_backfill = peering_state().earliest_backfill();
  // 从表头逐项结算，遇到首个未完成推送就停，不能越过它发布后面的完成项。
  for (auto it = std::begin(registry);
       it != std::end(registry) &&
         it->second.stage != op_stage_t::enqueued_push;
       it = registry.erase(it)) {
    auto& [soid, item] = *it;
    // 删除登记时已有默认统计，完成推送则由事件补齐统计。
    assert(item.stats);
    // 在更新目标边界前累计统计，以便按各自旧位置判断哪些目标需要计入。
    peering_state().update_complete_backfill_object_stats(
      soid,
      *item.stats);
    // 已结算键必须严格递增，下一轮从删除当前项后返回的迭代器继续。
    assert(soid > new_last_backfill);
    new_last_backfill = soid;
  }
  // 只有调用状态允许、对象空间已遍历完且表已清空时才直接结束派发。
  if (may_push_to_max &&
      Enqueuing::all_enqueued(peering_state(),
                              backfill_state().backfill_info,
                              backfill_state().peer_backfill_info) &&
      tracked_objects_completed()) {
    // 同步将全局派发游标置为最大值。
    backfill_state().last_backfill_started = hobject_t::get_max();
    // 发送结束进度后仍需目标确认，不能在这里直接进入 Done。
    backfill_listener().update_peers_last_backfill(hobject_t::get_max());
  } else {
    // 仅发布连续完成位置，监听器会跳过已经达到或超过它的目标。
    backfill_listener().update_peers_last_backfill(new_last_backfill);
  }
}

// 全部推送已回报后主动清理尾部删除，不依赖下一次对象回调。
void BackfillState::ProgressTracker::complete_drops()
{
  LOG_PREFIX(BackfillState::ProgressTracker::complete_drops);
  // 若还有未完成推送，遍历整张表会越过缺口。
  ceph_assert(num_pending_pushes == 0);
  // 从现有最低完成位置起逐个校验剩余键。
  auto new_last_backfill = peering_state().earliest_backfill();
  // 顺序消费整个剩余区间，每次结算后从表中移除当前项。
  for (auto it = std::begin(registry);
       it != std::end(registry);
       it = registry.erase(it)) {
    const auto& [soid, item] = *it;
    // 已完成推送应随最后一次回报结算，此处只能剩下删除。
    ceph_assert(item.stage == op_stage_t::enqueued_drop);
    // 删除登记时应已填入默认统计。
    assert(item.stats);
    DEBUGDPP("draining drop obj={}", pg(), soid);
    // 与混合前缀共用统计更新规则，按旧边界筛选目标。
    peering_state().update_complete_backfill_object_stats(
      soid,
      *item.stats);
    // 检查删除对象也按严格递增的顺序推进。
    assert(soid > new_last_backfill);
    new_last_backfill = soid;
  }
  // 先发布实际结算位置，最大边界由外层比较循环另行发送。
  backfill_listener().update_peers_last_backfill(new_last_backfill);
}

// PG 从常规区间比较之外追加推送时也必须参与有序结算。
void BackfillState::enqueue_standalone_push(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers) {
  // 先登记再调用监听器，后端若很快完成也能找到对象记录。
  progress_tracker->enqueue_push(obj);
  // 仍交给 PGRecovery 在恢复后端按对象去重并通知完成。
  backfill_machine.backfill_listener.enqueue_push(obj, v, peers);
}

// PG 追加恢复删除时沿用已有恢复对象的等待关系。
void BackfillState::enqueue_standalone_delete(
  const hobject_t &obj,
  const eversion_t &v,
  const std::vector<pg_shard_t> &peers)
{
  // 此处不转发 v，监听器从各目标缺失项读取 need，也不登记普通回填删除。
  backfill_machine.backfill_listener.send_recovery_deletes(obj, peers);
}

std::ostream &operator<<(std::ostream &out, const BackfillState::PGFacade &pg) {
  return pg.print(out);
}

} // namespace crimson::osd
