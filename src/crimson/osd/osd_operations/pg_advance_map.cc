// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/future.hh>

#include "include/types.h"
#include "common/Formatter.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osdmap_service.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/osd_operations/pg_advance_map.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include <boost/iterator/counting_iterator.hpp>
#include <seastar/coroutine/parallel_for_each.hh>
#include "osd/PeeringState.h"

SET_SUBSYS(osd);

namespace crimson::osd {

// 绑定待推进的 PG 和目标版本，创建路径还会带入已有事务。
PGAdvanceMap::PGAdvanceMap(
  Ref<PG> pg, ShardServices &shard_services, epoch_t to,
  PeeringCtx &&rctx, bool do_init)
  : pg(pg), shard_services(shard_services), to(to),
    rctx(std::move(rctx)), do_init(do_init)
{
  LOG_PREFIX(PGAdvanceMap);
  DEBUG("{}: created", *this);
}

// 析构只释放成员，阶段退出由启动协程负责。
PGAdvanceMap::~PGAdvanceMap() {}

void PGAdvanceMap::print(std::ostream &lhs) const
{
  lhs << "PGAdvanceMap("
      << "pg=" << pg->get_pgid()
      << " to=" << to;
  if (do_init) {
    lhs << " do_init";
  }
  lhs << ")";
}

void PGAdvanceMap::dump_detail(Formatter *f) const
{
  f->open_object_section("PGAdvanceMap");
  f->dump_stream("pgid") << pg->get_pgid();
  f->dump_int("to", to);
  f->dump_bool("do_init", do_init);
  f->close_section();
}

// 与对等事件共用处理阶段，使映射变化不会插入状态机转换中间。
PGPeeringPipeline &PGAdvanceMap::peering_pp(PG &pg)
{
  return pg.peering_request_pg_pipeline;
}

// 从实际已应用版本逐步推进，合并源完成移交后不再参与后续版本。
seastar::future<> PGAdvanceMap::start()
{
  LOG_PREFIX(PGAdvanceMap::start);

  DEBUG("{}: start", *this);
  // 预先持有操作引用并登记退出动作，异步异常也不会遗留阶段。
  auto exit_handle = seastar::defer([FNAME, thiz = IRef{this}] {
    DEBUG("{}: exit", *thiz);
    thiz->handle.exit();
  });

  // 先取得 PG 独占处理位置，再读取排队期间可能变化的状态。
  co_await enter_stage<>(peering_pp(*pg).process);

  // pg may have been deleted while this op was queued; see PG::do_delete_work.
  // 删除工作可能已经移除集合，即使仍持有引用也不能继续推进。
  if (pg->is_deleted()) {
    DEBUG("{}: pg is deleted, skipping advance", *this);
    // 跳过映射变化但仍交出调用方带来的上下文。
    co_await pg->complete_rctx(std::move(rctx));
    // 等正常阶段收尾完成后再撤销兜底退出。
    co_await handle.complete();
    exit_handle.cancel();
    co_return;
  }

  // 以取得独占位置时 PG 的版本为起点。
  epoch_t from = pg->get_osdmap_epoch();
  // 新建 PG 需要先在起始映射上初始化状态机。
  if (do_init) {
    // 将初始化事件产生的变化留在同一上下文。
    pg->handle_initialize(rctx);
    // 激活起始映射，即使没有更高版本也要完成初始化。
    pg->handle_activate_map(rctx);
  }
  // 映射只允许向前推进，起点等于终点时无需逐版读取。
  ceph_assert(std::cmp_less_equal(from, to));

  // The store may lack some of the maps between 'from' and 'to': when the
  // monitor has already trimmed the maps that follow our newest one, the
  // OSD stores the maps it is sent, leaving a gap (see
  // OSD::_handle_osd_map()). Skip the missing epochs, as the classic
  // OSD::advance_pg() does. 'to' is our newest map, and is never skipped.
  // 取得本地保存的版本范围，用来识别中间缺口。
  const auto stored_epochs = shard_services.get_stored_osdmap_epochs();
  // 从下一版本迭代到目标版本，合并目标仍继续后面的循环。
  for (epoch_t next_epoch = from + 1; next_epoch <= to; ++next_epoch) {
    // 只允许跳过未保存的中间版本，目标版本必须读取。
    if (next_epoch < to && !stored_epochs.contains(next_epoch)) {
      DEBUG("{}: no map {} in the store, skipping it", *this, next_epoch);
      continue;
    }
    // the PG's epoch: below next_epoch - 1 after a skipped gap
    // 跨过缺口后以上次真正应用的映射为比较基准。
    const epoch_t current_epoch = pg->get_osdmap_epoch();
    DEBUG("{}: start: getting map {}", *this, next_epoch);
    // 等待指定版本的缓存映射，后续检查都针对这同一份映射。
    cached_map_t next_map = co_await shard_services.get_map(next_epoch);
    // 在改变 PG 映射前先判断它是否将作为合并源消失。
    merge_result_t merge_result =
      co_await check_for_merges(current_epoch, next_map, rctx);
    // 只有源角色需结束本地推进，目标角色已吸收来源但仍需更新映射。
    if (merge_result.role == merge_role_t::Source) {
      // Merge source: hand the PG off to the target and finish.  The PG
      // stops existing locally, so there is nothing left to advance here.
      DEBUG("{}: merge source, handing off after e{}", *this, current_epoch);
      // 等待源状态交给父 PG，再结束当前处理阶段。
      co_await finish_merge_source(merge_result.parent, rctx);
      // 正常完成源操作后取消兜底，不再激活已移交的 PG。
      co_await handle.complete();
      exit_handle.cancel();
      co_return;
    }
    // A successful merge target (merge already applied by check_for_merges)
    // and the no-merge case both advance this epoch and keep iterating, so
    // the PG advances all the way to `to`, matching the classic OSD instead
    // of stalling at an intermediate epoch.
    DEBUG("{}: advancing map to {}", *this, next_map->get_epoch());
    // Baseline epoch for split detection: PG map epoch before advancing to next_map.
    // 保存推进前版本，后续分裂检测需要比较两个时点的池规模。
    epoch_t split_epoch = pg->get_osdmap_epoch();
    // 更新对等状态并推进该 PG 的映射门，唤醒等待相应版本的操作。
    pg->handle_advance_map(next_map, rctx);
    DEBUG("{}: checking for splits between {} and {}",
          *this, split_epoch, next_map->get_epoch());
    // 当前版本的子 PG 创建完成后才处理下一版本。
    co_await check_for_splits(split_epoch, std::move(next_map));
  }

  // Normal completion, which also covers a completed merge target: the PG was
  // fully advanced to `to` in the loop above, so just activate the final map
  // and commit.
  // 激活最终映射，这一步本身不代表 PG 已可服务客户端。
  pg->handle_activate_map(rctx);
  DEBUG("{}: map activated", *this);
  // 只有创建路径需要把实例发布到分片的 PG 表。
  if (do_init) {
    // 登记 PG 并唤醒创建等待者，此时下方上下文处理还未结束。
    shard_services.pg_created(pg->get_pgid(), pg);
    INFO("PGAdvanceMap::start new pg {}", *pg);
  }
  // 交出积累的事务和消息，等待 PG 的分派链结束。
  co_await pg->complete_rctx(std::move(rctx));
  DEBUG("{}: complete", *this);

  // 正常退出独占阶段，再撤销作用域退出动作。
  co_await handle.complete();
  exit_handle.cancel();
}

// 比较实际旧映射和刚应用的新映射，判断本 PG 是否产生子 PG。
seastar::future<> PGAdvanceMap::check_for_splits(
    epoch_t old_epoch,
    cached_map_t next_map)
{
  LOG_PREFIX(PGAdvanceMap::check_for_splits);
  // 重新取推进前的映射，不能用当前 PG 的新版本代替。
  cached_map_t old_map = co_await shard_services.get_map(old_epoch);
  // 旧映射没有该池时无法确定分裂前的规模。
  if (!old_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
	old_epoch);
    co_return;
  }
  // 读取旧池的 PG 数作为分裂起点。
  auto old_pg_num = old_map->get_pg_num(pg->get_pgid().pool());
  // 新映射已移除池时无需创建子 PG。
  if (!next_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
        next_map->get_epoch());
    co_return;
  }
  // 从目标映射读取新规模，用于计算子 PG 标识。
  auto new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  DEBUG(" pg_num change in e{} {} -> {}", next_map->get_epoch(),
                 old_pg_num, new_pg_num);
  std::set<spg_t> children;
  // 仅非零扩容才可能引起分裂。
  if (new_pg_num && new_pg_num > old_pg_num) {
    // 扩容未必影响当前 PG，由其标识推导实际子集。
    if (pg->pgid.is_split(
	    old_pg_num,
	    new_pg_num,
	    &children)) {
      // 等所有子集合拆分与统计分配结束再返回。
      co_await split_pg(children, next_map);
    }
  }
}

// 按确定顺序创建子 PG，避免并发集合事务覆盖父集合的分裂位数。
seastar::future<> PGAdvanceMap::split_pg(
    std::set<spg_t> split_children,
    cached_map_t next_map)
{
  LOG_PREFIX(PGAdvanceMap::split_pg);
  DEBUG("{}: start", *this);
  auto pg_epoch = next_map->get_epoch();
  DEBUG("{}: epoch: {}", *this, pg_epoch);

  // 用新规模计算父 PG 保留的哈希前缀位数。
  unsigned new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  // 先调整父 PG 的快照索引匹配范围。
  pg->update_snap_mapper_bits(pg->get_pgid().get_split_bits(new_pg_num));

  std::vector<object_stat_sum_t> updated_stats;
  // 生成按子 PG 分配的统计，父 PG 使用子项之后的剩余项。
  pg->start_split_stats(split_children, &updated_stats);
  // 游标随每次成功创建前进一次。
  auto stat_iter = updated_stats.begin();

  // Process children sequentially to avoid a race where concurrent
  // split_collection transactions overwrite the parent's split_bits
  // with a lower value. A future optimisation could re-introduce
  // parallel_for_each once we can guarantee that the bits would
  // be applied in order. 
  // 逐个等待子 PG 创建链完成，不能并发提交同一父集合的拆分。
  for (auto child_pgid : split_children) {
    // 每个子 PG 必须有对应的统计项。
    ceph_assert(stat_iter != updated_stats.end());
    // 将当前统计交给此子 PG 自己的事务。
    co_await handle_split_pg_creation(child_pgid, next_map, *stat_iter);
    ++stat_iter;
  }
  // 子项全部消耗后仍应留有父 PG 的统计。
  ceph_assert(stat_iter != updated_stats.end());
  // 父 PG 的统计变化随本次推进上下文提交。
  pg->finish_split_stats(*stat_iter, rctx.transaction);
}

// 为一个子 PG 建立分片映射，并协调集合拆分与创建通知。
seastar::future<Ref<PG>> PGAdvanceMap::handle_split_pg_creation(
    spg_t child_pgid,
    cached_map_t next_map,
    const object_stat_sum_t& stats)
{
  LOG_PREFIX(PGAdvanceMap::handle_split_pg_creation);

  // Map each child pg ID to a core
  // 以当前执行核和父 PG 的存储索引申请子映射，这里没有切换执行核。
  auto core = co_await shard_services.create_split_pg_mapping(child_pgid, seastar::this_shard_id(), pg->get_store_index());
  DEBUG(" PG {} mapped to {}", child_pgid.pgid, core);
  DEBUG(" {} map epoch: {}", child_pgid.pgid, next_map->get_epoch());
  // 按新映射和父存储索引创建内存中的子 PG，尚未发布给等待者。
  auto child_pg = co_await shard_services.make_pg(next_map, child_pgid, pg->get_store_index(), true);

  DEBUG(" Parent pgid: {}", pg->get_pgid());
  DEBUG(" Child pgid: {}", child_pg->get_pgid());
  // 使用目标池规模计算该子 PG 的分裂位数。
  unsigned new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  unsigned split_bits = child_pg->get_pgid().get_split_bits(new_pg_num);
  DEBUG(" pg num is {}, m_seed is {}, split bits is {}",
	new_pg_num, child_pg->get_pgid().ps(), split_bits);

  // 子 PG 持有独立事务，后续交给它自己的映射推进操作。
  PeeringCtx child_rctx;
  // 按位数和子标识种子划分集合，并把对应快照索引迁移写入子事务。
  co_await pg->split_colls(child_pg->get_pgid(), split_bits, child_pg->get_pgid().ps(),
                           &child_pg->get_pgpool().info, child_rctx.transaction);
  DEBUG(" {} split collection done", child_pg->get_pgid());
  // 从父 PG 划出子 PG 所需的状态。
  pg->split_into(child_pg->get_pgid().pgid, child_pg, split_bits);
  // 将分配给子 PG 的统计写入同一子事务。
  child_pg->finish_split_stats(stats, child_rctx.transaction);

  // We must create a new Trigger instance for each pg.
  // The BlockingEvent object which tracks whether a pg creation is complete
  // or still blocking, shouldn't be used across multiple pgs so we can track
  // each splitted pg creation separately.
  using EventT = PGMap::PGCreationBlockingEvent;
  using TriggerT = EventT::Trigger<PGAdvanceMap>;
  // 每个子 PG 独占等待记录，局部事件一直保留到创建等待结束。
  EventT event;
  // 把这次等待关联到正在推进的父操作。
  TriggerT trigger(event, *this);
  // create_split_pg waits for the pg to be created.
  // The completion of the creation depends on running PGAdvanceMap operation on that pg
  // Therefore, we must invoke PGAdvanceMap before awaiting the future returned by create_split_pg.
  // Otherwise, we would be waiting indefinitely, as the pg creation
  // cannot complete without PGAdvanceMap being executed.
  // See: ShardServices::get_or_create_pg for similar dependency
  // when calling handle_pg_create_info before returning a pg creation future.
  // 先登记创建等待，只保存结果，暂不挂起等待发布。
  auto fut = shard_services.create_split_pg(std::move(trigger),
      child_pg->get_pgid()).handle_error(crimson::ct_error::ecanceled::handle([FNAME](auto) {
	DEBUG("PG creation canceled");
	// 取消转换为空引用，后面只等待该结果结束而不采用其值。
	return seastar::make_ready_future<Ref<PG>>();
  }));
  // 先启动子 PG 初始化，内部发布动作才能兑现上面的创建等待。
  co_await shard_services.start_operation<PGAdvanceMap>(
      child_pg, shard_services, next_map->get_epoch(),
      std::move(child_rctx), true).second;
  // 子操作结束后再消费创建结果，避免反过来等尚未启动的发布者。
  co_await std::move(fut);
  // 返回本地构造的子 PG 引用，和等待结果中的引用分开。
  co_return child_pg;
}


// 在应用新映射前比较池规模，缩容时才需要协调合并。
seastar::future<PGAdvanceMap::merge_result_t> PGAdvanceMap::check_for_merges(
    epoch_t old_epoch,
    cached_map_t next_map,
    PeeringCtx &rctx)
{
  LOG_PREFIX(PGAdvanceMap::check_for_merges);
  using cached_map_t = OSDMapService::cached_map_t;
  // 获取 PG 实际停留版本的映射，兼容跨越缺失版本的情况。
  cached_map_t old_map = co_await shard_services.get_map(old_epoch);
  // 旧池不存在时无法反推来源集合，返回默认角色。
  if (!old_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
	old_epoch);
    co_return merge_result_t{};
  }
  // 记录缩容之前的 PG 数。
  auto old_pg_num = old_map->get_pg_num(pg->get_pgid().pool());
  // 目标映射没有该池时不把删除解释为合并。
  if (!next_map->have_pg_pool(pg->get_pgid().pool())) {
    DEBUG("{} pool doesn't exist in epoch {}", pg->get_pgid(),
        next_map->get_epoch());
    co_return merge_result_t{};
  }
  // 新规模决定哪些旧标识需要汇入父 PG。
  auto new_pg_num = next_map->get_pg_num(pg->get_pgid().pool());
  DEBUG("{} pg_num change in e{} {} -> {}", pg->get_pgid(), next_map->get_epoch(),
                 old_pg_num, new_pg_num);
  // 仅非零缩容会进入合并协议。
  if (new_pg_num && new_pg_num < old_pg_num) {
    // 等角色判定及可能的目标汇合结束，再交由外层决定是否继续。
    co_return co_await merge_pg(next_map, new_pg_num, old_pg_num, rctx);
  }
  // 规模未缩小时由外层照常推进。
  co_return merge_result_t{};
}

// 按缩容前后标识关系区分源、目标和不参与合并的 PG。
seastar::future<PGAdvanceMap::merge_result_t> PGAdvanceMap::merge_pg(
    cached_map_t next_map,
    unsigned new_pg_num,
    unsigned old_pg_num,
    PeeringCtx &rctx)
{
  LOG_PREFIX(PGAdvanceMap::merge_pg);
  DEBUG("{}: start", *this);
  spg_t parent;
  std::set<spg_t> merge_sources;
  // 源分支同时求出接收其集合的父 PG。
  if (pg->pgid.is_merge_source(old_pg_num,
                               new_pg_num,
                               &parent)) {
    // 将缩容反向看成分裂，枚举同一目标的全部来源。
    parent.is_split(new_pg_num, old_pg_num, &merge_sources);
    // 仅 SeaStore 要求全部来源与目标同核，跨核时服务请求停止池合并并重置目标的汇合等待。
    if (!co_await shard_services.seastore_merge_shards_ok(
          parent, merge_sources)) {
      // 检查失败时不移交当前源，外层按无合并结果继续。
      co_return merge_result_t{};
    }
    // 这里只报告目的地，外层负责先收尾再停止源 PG。
    co_return merge_result_t{merge_role_t::Source, parent};
  // 保留下来的父 PG 负责等待并合并所有来源。
  } else if (pg->pgid.is_merge_target(old_pg_num,
                                       new_pg_num)) {
    DEBUG("Target PG {} identified. Waiting for sources...", pg->get_pgid());
    // 按相同的反向分裂规则确定目标要等待的完整集合。
    pg->pgid.is_split(new_pg_num, old_pg_num, &merge_sources);

    // 目标也先检查存储后端限制，避免等待不会移交的来源。
    if (!co_await shard_services.seastore_merge_shards_ok(
          pg->get_pgid(), merge_sources)) {
      co_return merge_result_t{};
    }
    // Block until all source PGs (potentially from other shards) arrive
    // on this PG's rendezvous
    // 按来源数量等待登记，已经到达的来源也计入。
    auto sources = co_await pg->collect_merge_sources(merge_sources.size());
    // 汇合信号量被打断时返回空集合，不能用不完整的来源执行合并。
    if (sources.empty()) {
      co_return merge_result_t{};
    }

    // 缩容后的哈希位数决定目标集合和快照索引的范围。
    unsigned split_bits = pg->get_pgid().get_split_bits(new_pg_num);
    // 从下一版本的池信息取得本次合并元数据。
    const auto& merge_meta =
      next_map->get_pg_pool(pg->get_pgid().pool())->last_pg_merge_meta;
    // 合并对等状态和统计，把源集合迁移及元数据清理加入事务。
    pg->merge_from(sources, rctx, split_bits, merge_meta);

    // 返回目标角色，外层仍需应用新映射并激活。
    co_return merge_result_t{merge_role_t::Target};
  } else {
    // 缩容未影响当前 PG 时无需等待其他分片。
    co_return merge_result_t{};
  }
}

// 按处理上下文、停用源、登记来源的顺序完成所有权移交。
seastar::future<> PGAdvanceMap::finish_merge_source(
    spg_t parent,
    PeeringCtx &rctx)
{
  LOG_PREFIX(PGAdvanceMap::finish_merge_source);
  DEBUG("{}: committing rctx before handoff to target {}", *this, parent);
  // 先等待此前积累的事务和消息分派，避免交出仍有本轮工作未处理的源。
  co_await pg->complete_rctx(std::move(rctx));
  // 结束本地 PG 的运行，阻止它继续处理旧区间操作。
  co_await pg->stop();
  // 服务摘下源 PG，用 foreign_ptr 把引用和来源核编号交给父 PG，登记完成后无需等目标事务提交。
  co_await shard_services.register_merge_source(parent, pg->get_pgid());
}

}
