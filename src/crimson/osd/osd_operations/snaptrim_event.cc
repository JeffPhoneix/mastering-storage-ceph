// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/common/coroutine.h"
#include "crimson/osd/osd_operations/snaptrim_event.h"
#include "crimson/osd/ops_executer.h"
#include "crimson/osd/pg.h"
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson {
  template <>
  struct EventBackendRegistry<osd::SnapTrimEvent> {
    static std::tuple<> get_backends() {
      return {};
    }
  };

  template <>
  struct EventBackendRegistry<osd::SnapTrimObjSubEvent> {
    static std::tuple<> get_backends() {
      return {};
    }
  };

  template <>
  struct EventBackendRegistry<osd::SnapTrimInitiate> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
}

namespace crimson::osd {

// 让清理批次在自身管线中记录等待，再获取与巡检共用的 PG 后台锁。
PG::interruptible_future<>
PG::BackgroundProcessLock::lock_with_op(SnapTrimEvent &st_event) noexcept
{
  // 先进入有序并发等待阶段，实际互斥由下方的锁提供。
  return st_event.enter_stage<interruptor>(wait
  ).then_interruptible([this] {
    // 独占后台锁，直到本批离开受保护的作用域。
    return mutex.lock();
  });
}

void SnapTrimEvent::print(std::ostream &lhs) const
{
  lhs << "SnapTrimEvent("
      << "pgid=" << pg->get_pgid()
      << " snapid=" << snapid
      << " needs_pause=" << needs_pause
      << ")";
}

void SnapTrimEvent::dump_detail(Formatter *f) const
{
  f->open_object_section("SnapTrimEvent");
  f->dump_stream("pgid") << pg->get_pgid();
  f->close_section();
}

// 返回 PG 的请求管线，本批次使用单独的后台锁等待阶段。
CommonPGPipeline& SnapTrimEvent::client_pp()
{
  return pg->request_pg_pipeline;
}

// 扫描一个快照的一批克隆，并告诉外层是否还应继续取批。
SnapTrimEvent::snap_trim_event_ret_t
SnapTrimEvent::start()
{
  // 只有处于活动且干净状态的 PG 才能进入清理批次。
  ceph_assert(pg->is_active_clean());

  /* TODO: add a way to expose progress via the optracker without misusing
   * pipeline stages. https://tracker.ceph.com/issues/66473 */
  // 子任务由本 PG 所在核的分片服务启动。
  ShardServices &shard_services = pg->get_shard_services();
  {
    logger().debug("{}: waiting for pg background_process_lock", *this);
    // 在查索引前与巡检预留范围互斥，避免一边修复索引一边清理。
    co_await pg->background_process_lock.lock_with_op(*this);
    logger().debug("{}: acquired pg background_process_lock", *this);
    // 拿到锁即登记释放动作，空批、出错和中断退出也经过这里。
    auto unlocker = seastar::defer([this] {
      logger().debug("{}: releasing pg background_process_lock", *this);
      pg->background_process_lock.unlock();
    });

    // 在可挂起的上下文中查找该快照下一批候选克隆。
    auto to_trim_fut = interruptor::async([this] {
      using crimson::common::local_conf;
      // 批量上限按对象数计，索引接口要求该值大于零。
      const auto max =
	local_conf().get_val<uint64_t>("osd_pg_max_concurrent_snap_trims");
      // we need to look for at least 1 snaptrim, otherwise we'll misinterpret
      // the nullopt below and erase snapid.
      // 索引按快照号继续枚举，到末尾还会从头复查。
      auto to_trim = snap_mapper.get_next_objects_to_trim(
	snapid,
	max);
      // 索引没有更多匹配项时返回空批，区别于子操作报缺失错误。
      if (!to_trim.has_value()) {
	return std::vector<hobject_t>{};
      }
      logger().debug("{}: async almost done line {}", *this, __LINE__);
      return std::move(*to_trim);
    });
    // 等索引查询结束后再分派对象操作。
    auto to_trim = co_await std::move(to_trim_fut);

    logger().debug("{}: snap_mapper returned {} object(s) for this batch",
                   *this, to_trim.size());
    // 空批停止当前快照的循环，外层还要检查错误位才能出队。
    if (to_trim.empty()) {
      // the legit ENOENT -> done
      logger().debug("{}: to_trim is empty! Stopping iteration", *this);
      co_return seastar::stop_iteration::yes;
    }
    // 为每个候选克隆启动独立子任务，不在启动循环中逐个等待。
    for (const auto& object : to_trim) {
      logger().debug("{}: trimming {}", *this, object);
      // 把操作编号和完成结果保存到批次等待器。
      subop_blocker.emplace_back(
	// 子操作沿用当前 PG 中断条件，同时接收克隆键和要删除的快照号。
	shard_services.start_operation_may_interrupt<
	interruptor, SnapTrimObjSubEvent>(
	  pg,
	  object,
	  snapid));
    }

    logger().debug("{}: awaiting completion ({} subevent(s))", *this, to_trim.size());
    // 按登记顺序等待已启动的任务，条目缺失可经批次向外层传播。
    co_await subop_blocker.interruptible_wait_completion();
    logger().debug("{}: all subevents completed this round", *this);
    // The corrupt clone is still in the mapper. Another pass would select
    // it again and the trim operation would never finish.
    // 发现损坏时索引仍保留原项，停止取批以免反复选中同一对象。
    if (pg->get_peering_state().state_test(PG_STATE_SNAPTRIM_ERROR)) {
      logger().debug("{}: snaptrim_error set, stopping", *this);
      co_return seastar::stop_iteration::yes;
    }
  }

  // 此时后台锁已释放，批间暂停不会阻挡巡检预留范围。
  if (needs_pause) {
    using crimson::common::local_conf;
    // 配置以秒计，转换为最接近的整数毫秒。
    const auto time_to_sleep =
      local_conf().template get_val<double>("osd_snap_trim_sleep");
    logger().debug("{}: time_to_sleep {}", *this, time_to_sleep);
    // TODO: this logic should be more sophisticated and distinguish
    // between SSDs, HDDs and the hybrid case
    // 休眠可被 PG 区间变化或停机中断。
    co_await interruptor::make_interruptible(
      seastar::sleep(
	std::chrono::milliseconds(std::lround(time_to_sleep * 1000))));
  }

  logger().debug("{}: all completed", *this);
  // 非空批成功只表示本轮结束，外层继续查询同一快照。
  co_return seastar::stop_iteration::no;
}


// 提供 PG 请求管线入口，子任务实际按头对象上下文排序。
CommonPGPipeline& SnapTrimObjSubEvent::client_pp()
{
  return pg->request_pg_pipeline;
}

// 删除无人引用的克隆，修正共享区间和统计后构造删除日志。
SnapTrimObjSubEvent::snap_trim_obj_subevent_ret_t
SnapTrimObjSubEvent::remove_clone(
  ObjectContextRef obc,
  ObjectContextRef head_obc,
  ceph::os::Transaction& txn
) {
  // 从头对象的有序克隆列表中定位本次对象自身的快照号。
  const auto p = std::find(
    head_obc->ssc->snapset.clones.begin(),
    head_obc->ssc->snapset.clones.end(),
    coid.snap);
  // 索引选中的克隆若不在列表中，向外层报告缺失并停止构造事务。
  if (p == head_obc->ssc->snapset.clones.end()) {
    logger().error("{}: Snap {} not in clones",
                   *this, coid.snap);
    return crimson::ct_error::enoent::make();
  }
  assert(p != head_obc->ssc->snapset.clones.end());
  snapid_t last = coid.snap;
  // 先扣除该克隆大小减去重叠区间后的计费字节。
  delta_stats.num_bytes -= head_obc->ssc->snapset.get_clone_bytes(last);

  // 只有存在更旧克隆时，才需重新计算它跨过被删克隆后的共享部分。
  if (p != head_obc->ssc->snapset.clones.begin()) {
    // not the oldest... merge overlap into next older clone
    // 列表按编号递增，前一项就是紧邻的较旧克隆。
    std::vector<snapid_t>::iterator n = p - 1;
    hobject_t prev_coid = coid;
    prev_coid.snap = *n;

    // does the classical OSD really need is_present_clone(prev_coid)?
    // 先撤销较旧克隆按原重叠范围计算的字节数。
    delta_stats.num_bytes -= head_obc->ssc->snapset.get_clone_bytes(*n);
    // 两段共享范围取交集，只有连续共享的字节才能跨过已删克隆。
    head_obc->ssc->snapset.clone_overlap[*n].intersection_of(
      head_obc->ssc->snapset.clone_overlap[*p]);
    // 用缩小后的重叠范围重新计入较旧克隆的字节数。
    delta_stats.num_bytes += head_obc->ssc->snapset.get_clone_bytes(*n);
  }
  // 删除一个对象，并按其原有标志分别扣减分类计数。
  delta_stats.num_objects--;
  // 脏对象才占用脏对象计数。
  if (obc->obs.oi.is_dirty()) {
    delta_stats.num_objects_dirty--;
  }
  // 带对象映射的克隆才扣减相应计数。
  if (obc->obs.oi.is_omap()) {
    delta_stats.num_objects_omap--;
  }
  // 克隆本身为白化标记时还需扣减白化对象数。
  if (obc->obs.oi.is_whiteout()) {
    logger().debug("{}: trimming whiteout on {}",
                   *this, coid);
    delta_stats.num_whiteouts--;
  }
  // 无论对象标志如何，本次都少一个克隆。
  delta_stats.num_object_clones--;

  // 先标记缓存对象不存在，再从头对象移除克隆及其各项元数据。
  obc->obs.exists = false;
  head_obc->ssc->snapset.clones.erase(p);
  head_obc->ssc->snapset.clone_overlap.erase(last);
  head_obc->ssc->snapset.clone_size.erase(last);
  head_obc->ssc->snapset.clone_snaps.erase(last);

  // 重置对象信息前用原版本构造克隆删除日志。
  add_log_entry(
    pg_log_entry_t::DELETE,
    coid,
    obc->obs.oi.version,
    0,
    osd_reqid_t(),
    obc->obs.oi.mtime, // will be replaced in `apply_to()`
    0);
  // 将实际删除加入本批子任务的事务，此时还未提交。
  txn.remove(
    pg->get_collection_ref()->get_cid(),
    ghobject_t{coid, ghobject_t::NO_GEN, shard_id_t::NO_SHARD});
  // 清空已删除克隆的缓存信息，只保留对象标识。
  obc->obs.oi = object_info_t(coid);
  return interruptor::now();
}

// 最后一个克隆消失且头为白化标记时，在同一事务里删除头。
void SnapTrimObjSubEvent::remove_head_whiteout(
  ObjectContextRef obc,
  ObjectContextRef head_obc,
  ceph::os::Transaction& txn
) {
  // NOTE: this arguably constitutes minor interference with the
  // tiering agent if this is a cache tier since a snap trim event
  // is effectively evicting a whiteout we might otherwise want to
  // keep around.
  // 从克隆键派生头对象键，确保第二条日志作用于头。
  const auto head_oid = coid.get_head();
  logger().info("{}: {} removing {}",
                *this, coid, head_oid);
  // 以头对象原版本为前驱追加删除项。
  add_log_entry(
    pg_log_entry_t::DELETE,
    head_oid,
    head_obc->obs.oi.version,
    0,
    osd_reqid_t(),
    obc->obs.oi.mtime, // will be replaced in `apply_to()`
    0);
  logger().info("{}: remove snap head", *this);
  object_info_t& oi = head_obc->obs.oi;
  // 头对象额外计一次删除，分类计数根据头自身的标志扣减。
  delta_stats.num_objects--;
  // 头为脏对象时同步扣减脏对象数。
  if (oi.is_dirty()) {
    delta_stats.num_objects_dirty--;
  }
  // 头带对象映射时移除对应统计。
  if (oi.is_omap()) {
    delta_stats.num_objects_omap--;
  }
  // 调用条件要求头为白化标记，在此扣除其计数。
  if (oi.is_whiteout()) {
    logger().debug("{}: trimming whiteout on {}",
                   *this, oi.soid);
    delta_stats.num_whiteouts--;
  }
  // 标记头不存在并重置缓存的对象信息。
  head_obc->obs.exists = false;
  head_obc->obs.oi = object_info_t(head_oid);
  // 将头对象删除与克隆删除放在同一事务中。
  txn.remove(pg->get_collection_ref()->get_cid(),
             ghobject_t{head_oid, ghobject_t::NO_GEN, shard_id_t::NO_SHARD});
  // the backend clears head_obc->attr_cache: start() passes it on
}

// 还有快照引用此克隆时，只更新引用集合、对象版本和索引所需日志。
SnapTrimObjSubEvent::interruptible_future<>
SnapTrimObjSubEvent::adjust_snaps(
  ObjectContextRef obc,
  ObjectContextRef head_obc,
  const std::set<snapid_t>& new_snaps,
  ceph::os::Transaction& txn
) {
  // 把有序集合反向存为快照编号递减的向量。
  head_obc->ssc->snapset.clone_snaps[coid.snap] =
    std::vector<snapid_t>(new_snaps.rbegin(), new_snaps.rend());

  // we still do a 'modify' event on this object just to trigger a
  // snapmapper.update ... :(
  // 保留旧版本作为日志前驱，并将克隆推进到本次分配的版本。
  obc->obs.oi.prior_version = obc->obs.oi.version;
  obc->obs.oi.version = osd_op_p.at_version;
  ceph::bufferlist bl;
  // 按当前 OSD 特性编码新版本的克隆对象信息。
  obc->obs.oi.encode(
    bl,
    pg->get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
  // 把对象信息属性写入克隆，快照集合稍后写到头对象。
  txn.setattr(
    pg->get_collection_ref()->get_cid(),
    ghobject_t{coid, ghobject_t::NO_GEN, shard_id_t::NO_SHARD},
    OI_ATTR,
    bl);
  // 即使数据未变，也要用修改日志触发快照索引更新。
  auto &loge = add_log_entry(
    pg_log_entry_t::MODIFY,
    coid,
    obc->obs.oi.prior_version,
    0,
    osd_reqid_t(),
    obc->obs.oi.mtime,
    0);
  bufferlist snapsbl;
  // 将剩余快照集合编码后移交日志项，供索引更新使用。
  encode(new_snaps, snapsbl);
  loge.snaps.swap(snapsbl);
  return interruptor::now();
}

// 保留头对象时一并更新它的版本和快照集合。
void SnapTrimObjSubEvent::update_head(
  ObjectContextRef obc,
  ObjectContextRef head_obc,
  ceph::os::Transaction& txn
) {
  // 取得与克隆同名的头对象作为属性写入目标。
  const auto head_oid = coid.get_head();
  logger().info("{}: writing updated snapset on {}, snapset is {}",
                *this, head_oid, head_obc->ssc->snapset);
  // 用头对象原版本连接本次修改日志。
  add_log_entry(
    pg_log_entry_t::MODIFY,
    head_oid,
    head_obc->obs.oi.version,
    0,
    osd_reqid_t(),
    obc->obs.oi.mtime,
    0);

  // 推进头对象版本，使内存信息与下方编码属性一致。
  head_obc->obs.oi.prior_version = head_obc->obs.oi.version;
  head_obc->obs.oi.version = osd_op_p.at_version;

  std::map<std::string, ceph::bufferlist, std::less<>> attrs;
  ceph::bufferlist bl;
  // 先编码已经删除或调整过克隆的快照集合。
  encode(head_obc->ssc->snapset, bl);
  attrs[SS_ATTR] = std::move(bl);

  // 清空编码缓冲区，再按集群特性编码头对象信息。
  bl.clear();
  head_obc->obs.oi.encode(bl,
    pg->get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
  attrs[OI_ATTR] = std::move(bl);
  // 将两份属性作为同一事务中的头对象修改。
  txn.setattrs(
    pg->get_collection_ref()->get_cid(),
    ghobject_t{head_oid, ghobject_t::NO_GEN, shard_id_t::NO_SHARD},
    attrs);
  // See remove_head_whiteout(). On EC pools, ECTransaction updates
  // attr_cache.
  // 复制池直接同步两项缓存，纠删码池由后端事务维护。
  if (!pg->get_pool().is_erasure()) {
    head_obc->attr_cache[SS_ATTR] = attrs[SS_ATTR];
    head_obc->attr_cache[OI_ATTR] = attrs[OI_ATTR];
  }
}

// 从克隆覆盖的快照中去掉已删除项，再决定克隆和头对象的去留。
SnapTrimObjSubEvent::remove_or_update_iertr::future<ceph::os::Transaction>
SnapTrimObjSubEvent::remove_or_update(
  ObjectContextRef obc,
  ObjectContextRef head_obc)
{
  // 用克隆号查头对象记录的快照归属。
  auto citer = head_obc->ssc->snapset.clone_snaps.find(coid.snap);
  // 找不到归属记录就报告缺失，不能据此推断克隆已无人使用。
  if (citer == head_obc->ssc->snapset.clone_snaps.end()) {
    logger().error("{}: No clone_snaps in snapset {} for object {}",
                   *this, head_obc->ssc->snapset, coid);
    return crimson::ct_error::enoent::make();
  }
  const auto& old_snaps = citer->second;
  // 原列表为空属于异常，区别于合法列表经过过滤后变空。
  if (old_snaps.empty()) {
    logger().error("{}: no object info snaps for object {}",
                   *this, coid);
    return crimson::ct_error::enoent::make();
  }
  // 快照集合序号为零时同样停止，避免在无有效序列的集合上修改。
  if (head_obc->ssc->snapset.seq == 0) {
    logger().error("{}: no snapset.seq for object {}",
                   *this, coid);
    return crimson::ct_error::enoent::make();
  }
  // 以当前 PG 映射中的池级删除队列为过滤依据。
  const OSDMapRef& osdmap = pg->get_osdmap();
  std::set<snapid_t> new_snaps;
  // 检查该克隆覆盖的所有快照，一次可以剔除多个已删除快照。
  for (const auto& old_snap : old_snaps) {
    // 仅保留不在池删除队列且不是本轮清理目标的编号。
    if (!osdmap->in_removed_snaps_queue(pg->get_info().pgid.pgid.pool(),
                                        old_snap)
        && old_snap != snap_to_trim) {
      new_snaps.insert(old_snap);
    }
  }

  // 让同一个事务跨越克隆处理和随后更新头对象的续体。
  return seastar::do_with(ceph::os::Transaction{}, [=, this](auto &txn) {
    // 调用方已持有 PG 提交锁，先为克隆日志领取版本。
    osd_op_p.at_version = pg->get_next_version();
    auto ret = remove_or_update_iertr::now();
    // 过滤后不再有引用才允许删除实际克隆。
    if (new_snaps.empty()) {
      // remove clone from snapset
      logger().info("{}: {} snaps {} -> {} ... deleting",
		    *this, coid, old_snaps, new_snaps);
      // 删除路径还可能因克隆列表不一致而返回缺失。
      ret = remove_clone(obc, head_obc, txn);
    } else {
      // save adjusted snaps for this object
      logger().info("{}: {} snaps {} -> {}",
		    *this, coid, old_snaps, new_snaps);
      // 仍有引用时保留数据，只改快照归属和克隆信息。
      ret = adjust_snaps(obc, head_obc, new_snaps, txn);
    }
    // 只有克隆处理成功才构造同一事务的头对象变更。
    return std::move(ret).si_then(
      [&txn, obc, head_obc=std::move(head_obc), this]() mutable {
      // save head snapset
      logger().debug("{}: {} new snapset {} on {}",
		     *this, coid, head_obc->ssc->snapset, head_obc->obs.oi);
      // 第二条日志沿用同一映射纪元，版本序号紧接克隆项。
      osd_op_p.at_version.version++;
      // 头是白化标记且已没有克隆时，才连头一起删除。
      if (head_obc->ssc->snapset.clones.empty() && head_obc->obs.oi.is_whiteout()) {
	remove_head_whiteout(obc, head_obc, txn);
      } else {
	// 其余情况都要把变更后的快照集合写回头。
	update_head(obc, head_obc, txn);
      }
      // Stats reporting - Set number of objects trimmed
      // 只按实际减少的对象数累计清理量，纯引用调整不计删除。
      if (delta_stats.num_objects < 0) {
        int64_t num_objects_trimmed = std::abs(delta_stats.num_objects);
        // 将克隆与可能同时删除的头都计入清理统计。
        pg->get_peering_state().update_stats_wo_resched(
          [num_objects_trimmed](auto &history, auto &stats) {
          stats.objects_trimmed += num_objects_trimmed;
        });
      }
      // 将字节和对象分类差额计入 PG，此时事务尚待提交。
      pg->apply_stats(coid, delta_stats);
    }).si_then(
      [&txn] () mutable {
      // 把构造好的事务移交给持有提交锁的调用方。
      return std::move(txn);
    });
  });
}

// 单个克隆依次经过调度、对象处理、PG 提交和复制完成等待。
SnapTrimObjSubEvent::snap_trim_obj_subevent_ret_t
SnapTrimObjSubEvent::start()
{
  using crimson::common::local_conf;
  // 按头对象取得排序器，使同一对象族与客户端请求共用处理管线。
  obc_orderer = pg->obc_loader.get_obc_orderer(
    coid);

  // 子任务启动时再次核对 PG 仍处于活动且干净状态。
  ceph_assert(pg->is_active_clean());

  // 退出时发起阶段收尾，保留操作引用直到异步收尾结束。
  auto exit_handle = seastar::defer([this, opref = IRef(this)] {
    logger().debug("{}: exit", *opref);
    // 此处不等待句柄完成，子任务返回和管线退出是两个时间点。
    std::ignore = handle.complete().then([opref = std::move(opref)] {});
  });

  logger().debug("{}: entering obc pipeline process", *this);
  // acquire throttle BEFORE entering exclusive obc_pp.process stage
  // consistent with ClientRequest pattern -- orderer preserves ordering
  // 先申请额度再进入独占对象阶段，避免占住处理位置等待调度。
  auto throttle = co_await interruptor::make_interruptible(
    pg->get_shard_services().get_throttle(
      scheduler::params_t{
        // 按平均对象字节数估算成本，最少计一，使用快照清理优先级。
        std::max<int>(pg->get_average_object_size(), 1),
        static_cast<unsigned>(local_conf()->osd_snap_trim_priority),
        0,
        // 服务类别为后台尽力服务，依赖层级为前台以便等待下层操作。
        SchedulerClass::background_best_effort},
      scheduler::throttle_level_t::foreground));

  // 进入头对象的独占处理阶段后再加载和修改快照集合。
  co_await enter_stage<interruptor>(
    obc_orderer->obc_pp().process);

  logger().debug("{}: getting obc for {}", *this, coid);


  // 直接使用索引给出的克隆键，已删除的快照可能无法再解析到它。
  auto obc_manager = pg->obc_loader.get_obc_manager(
    *obc_orderer,
    coid, false /* resolve_oid */);

  bool load_failed = false;
  // 虽请求写模式，直接加载克隆的分支会对头和克隆保留读锁，修改还受独占处理阶段约束。
  co_await pg->obc_loader.load_and_lock(
    obc_manager, RWState::RWWRITE
  ).handle_error_interruptible(
    // 条目缺失继续传给批次，最终由 PG 标记清理错误。
    remove_or_update_iertr::pass_further{},
    // 元数据损坏转为本地失败标志，随后发布错误状态。
    crimson::ct_error::object_corrupted::handle([this, &load_failed] {
      logger().error("{}: object corrupted during snap trim - repair needed", *this);
      load_failed = true;
      return seastar::now();
    }),
    // 其余未列出的加载错误触发断言。
    crimson::ct_error::assert_all(
      "{} error SnapTrimObjSubEvent::snap_trim_obj_subevent_ret_t with {}",
      std::cref(*this), coid)
  );
  // 损坏路径保留索引项供修复，跳过事务构造和提交。
  if (load_failed) {
    // Object is corrupted - following classic OSD behavior:
    // Set error state and stop snap trimming (do not remove from snap_mapper)
    // This requires manual repair intervention
    // 设置批次会检查的错误位，并将状态发布给 OSD。
    pg->get_peering_state().state_set(PG_STATE_SNAPTRIM_ERROR);
    pg->publish_stats_to_osd();
    logger().error("{}: snap trim encountered corrupted object {}, stopping snap trim",
                   *this, coid);
    co_return;
  }

  // If we got here, the object was loaded successfully
  logger().debug("{}: got obc={}", *this, obc_manager.get_obc()->get_oid());

  // 把全部完成的等待凭据留到提交锁作用域之外。
  auto all_completed = interruptor::now();
  {
    // 在此登记作用域退出时的解锁动作，实际加锁在下方等待。
    auto unlocker = seastar::defer([this] {
      logger().debug("{}: releasing submit_lock", *this);
      pg->submit_lock.unlock();
    });
    // as with PG::submit_executer, we need to build the pg log entries
    // and submit the transaction atomically
    logger().debug("{}: acquiring submit_lock", *this);
    // 串行化 PG 版本分配与事务提交，防止其他对象的日志插入两者之间。
    co_await interruptor::make_interruptible(pg->submit_lock.lock());
    logger().debug("{}: submit_lock held", *this);

    logger().debug("{}: calling remove_or_update obc={}",
		   *this, obc_manager.get_obc()->get_oid());

    // 用已加载的克隆和头对象共同构造事务及配套日志。
    auto txn = co_await remove_or_update(
      obc_manager.get_obc(), obc_manager.get_head_obc());

    // txn also changes the head: EC needs its obc, as classic ctx->head_obc.
    // See: https://tracker.ceph.com/issues/84624
    // 另外传递头对象上下文，让纠删码后端能维护其属性缓存。
    ObjectContextRef head_obc = obc_manager.get_head_obc();
    auto submitted = interruptor::now();
    // 没有新建克隆或回滚目标，移交事务和两条日志并取回两个完成信号。
    std::tie(submitted, all_completed) = co_await pg->submit_transaction(
      ObjectContextRef(obc_manager.get_obc()),
      nullptr,
      nullptr,
      std::move(head_obc),
      std::move(txn),
      std::move(osd_op_p),
      std::move(log_entries)
    );
    logger().debug("{}: transaction submitted, waiting local apply", *this);
    // 复制后端在各次发送完成时结束提交阶段，此时即可释放 PG 提交锁。
    co_await std::move(submitted);
  }

  logger().debug("{}: entering wait_repop", *this);
  // 切换到有序并发等待阶段，后续同对象操作可以进入处理阶段。
  co_await enter_stage<interruptor>(obc_orderer->obc_pp().wait_repop);

  logger().debug("{}: waiting repop completion future", *this);
  // 等后端报告全部完成后才结束子任务并归还调度额度。
  co_await std::move(all_completed);

  logger().debug("{}: completed", *this);
  // throttle destructs here after all_completed resolves
}

void SnapTrimObjSubEvent::print(std::ostream &lhs) const
{
  lhs << "SnapTrimObjSubEvent("
      << "coid=" << coid
      << " snapid=" << snap_to_trim
      << ")";
}

void SnapTrimObjSubEvent::dump_detail(Formatter *f) const
{
  f->open_object_section("SnapTrimObjSubEvent");
  f->dump_stream("coid") << coid;
  f->close_section();
}

void SnapTrimInitiate::print(std::ostream &lhs) const
{
  fmt::print(lhs, "SnapTrimInitiate(pgid={})", pg->get_pgid());
}

void SnapTrimInitiate::dump_detail(Formatter *f) const
{
  Formatter::ObjectSection section(*f, "SnapTrimInitiate");
  f->dump_stream("pgid") << pg->get_pgid();
}

// 在所属分片重新触发一次 PG 快照清理检查。
seastar::future<> SnapTrimInitiate::start()
{
  logger().debug("{}: start", *this);
  // 由 PG 复核队列、巡检和运行状态，实际清理异步进行。
  pg->initiate_snap_trim();
  logger().debug("{}: complete", *this);
  co_return;
}

} // namespace crimson::osd
