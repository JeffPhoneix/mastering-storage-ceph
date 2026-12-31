// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <fmt/format.h>

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/ec_recovery_backend.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/replicated_recovery_backend.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/osd_operations/background_recovery.h"

#include "messages/MOSDFastDispatchOp.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"
#include "osd/osd_types.h"

SET_SUBSYS(osd);

namespace crimson::osd {

// 多块恢复每次按相同输入重算临时对象，直到末块替换正式对象。
hobject_t RecoveryBackend::get_temp_recovery_object(
  const hobject_t& target,
  eversion_t version) const
{
  LOG_PREFIX(RecoveryBackend::get_temp_recovery_object);
  // 名称纳入 PG、对象版本、区间起始代次和快照号，隔开不同恢复批次。
  hobject_t hoid =
    target.make_temp_hobject(fmt::format("temp_recovering_{}_{}_{}_{}",
                                         pg.get_info().pgid,
                                         version,
                                         pg.get_info().history.same_interval_since,
                                         target.snap));
  DEBUGDPP("{}", pg, hoid);
  return hoid;
}

// 首块创建临时对象时由数据后端统一登记。
void RecoveryBackend::add_temp_obj(const hobject_t &oid)
{
  backend->add_temp_obj(oid);
}

// 末块编排改名操作前撤销内存登记，实际替换要等事务提交。
void RecoveryBackend::clear_temp_obj(const hobject_t &oid)
{
  backend->clear_temp_obj(oid);
}

// PG 切换区间时把旧恢复的删除并入上层事务，同时解除内存等待。
void RecoveryBackend::clean_up(ceph::os::Transaction& t,
			       interrupt_cause_t why)
{
  // 只遍历仍登记的临时对象，已交给末块事务替换的对象不在其中。
  for_each_temp_obj([&](auto &soid) {
    // 按本地集合和 PG 分片号指定待删对象，删除尚未提交。
    t.remove(pg.get_collection_ref()->get_cid(),
	      ghobject_t(soid, ghobject_t::NO_GEN, pg.get_pg_whoami().shard));
  });
  // 删除项已记入事务，先清空后端的暂存清单。
  clear_temp_objs();

  // 副本不再保留旧推送首块创建的目标上下文。
  replica_push_targets.clear();

  // 逐对象拆除旧区间的锁和等待，最后统一清表。
  for (auto& [soid, recovery_waiter] : recovering) {
    // 即使阻塞请求仍持有等待器，也要立即释放邻接克隆读锁。
    recovery_waiter->drop_clone_locks();
    // 尚未建立目标上下文的拉取只需中断阶段等待。
    if (recovery_waiter->obc) {
      // 中断对象锁等待并清除恢复读标记，异常携带本机当前的主副本身份。
      recovery_waiter->obc->interrupt(
	  ::crimson::common::actingset_changed(
	      pg.is_primary()));
    }
    // 分别唤醒尚未完成的拉取、推送和对象级等待者。
    recovery_waiter->interrupt(why);
  }
  // 仅移除在途恢复，找不到来源的等待另由发现或停机路径结束。
  recovering.clear();
}

// 让旧区间的各阶段以成员变化异常结束，避免误报恢复成功。
void RecoveryBackend::WaitForObjectRecovery::interrupt(interrupt_cause_t why) {
  switch(why) {
  // 当前仅支持 PG 区间变化这一种恢复中断。
  case interrupt_cause_t::INTERVAL_CHANGE:
    // 已订阅可读通知的请求需要在新成员关系下重新判断。
    if (readable) {
      readable->set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
      readable.reset();
    }
    // 已合并到本轮的请求也不能继续等全局恢复。
    if (recovered) {
      recovered->set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
      recovered.reset();
    }
    // 拉取源即使稍后回复，也不能兑现旧区间的等待。
    if (pulled) {
      pulled->set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
      pulled.reset();
    }
    // 对尚未回包的每个目标传播相同类型的中断。
    for (auto& [pg_shard, pr] : pushes) {
      pr.set_exception(
	crimson::common::actingset_changed(pg.is_primary()));
    }
    // 清除旧目标，防止下一轮继续复用失败的承诺。
    pushes.clear();
    break;
  default:
    // 未定义的中断原因没有对应清理语义，直接终止。
    ceph_abort_msg("impossible");
    break;
  }
}

// 停止时让所有阶段收到关闭异常，调用方可与区间变化区分。
void RecoveryBackend::WaitForObjectRecovery::stop() {
  // 解除只等待对象可读的请求。
  if (readable) {
    readable->set_exception(
      crimson::common::system_shutdown_exception());
    readable.reset();
  }
  // 终止等待所有副本恢复的合并请求。
  if (recovered) {
    recovered->set_exception(
      crimson::common::system_shutdown_exception());
    recovered.reset();
  }
  // 不再等待拉取源的后续数据块。
  if (pulled) {
    pulled->set_exception(
      crimson::common::system_shutdown_exception());
    pulled.reset();
  }
  // 逐个结束远端确认等待，解除并行汇合。
  for (auto& [pg_shard, pr] : pushes) {
    pr.set_exception(
      crimson::common::system_shutdown_exception());
  }
  // 释放本轮所有目标承诺。
  pushes.clear();
}

// 副本收到结束消息后发确认并启动本地对等事件。
void RecoveryBackend::handle_backfill_finish(
  MOSDPGBackfill& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_finish);
  DEBUGDPP("", pg);
  // 只有回填接收端处理结束请求。
  ceph_assert(!pg.is_primary());
  ceph_assert(crimson::common::local_conf()->osd_kill_backfill_at != 1);
  // 回复指向主分片，沿用查询代次以便识别旧请求。
  auto reply = crimson::make_message<MOSDPGBackfill>(
    MOSDPGBackfill::OP_BACKFILL_FINISH_ACK,
    pg.get_osdmap_epoch(),
    m.query_epoch,
    spg_t(pg.get_pgid().pgid, pg.get_primary().shard));
  // 按恢复优先级发回确认，不在这里等待发送结束。
  reply->set_priority(pg.get_recovery_op_priority());
  std::ignore = conn->send(std::move(reply));
  // 以本 PG 当前地图代次投递恢复完成事件。
  shard_services.start_operation<crimson::osd::LocalPeeringEvent>(
    static_cast<crimson::osd::PG*>(&pg),
    pg.get_pg_whoami(),
    pg.get_pgid(),
    pg.get_osdmap_epoch(),
    pg.get_osdmap_epoch(),
    RecoveryDone{});
}

// 副本把主端通告的回填位置与统计一起持久化。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill_progress(
  MOSDPGBackfill& m)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_progress);
  DEBUGDPP("", pg);
  // 进度写入只在非主端执行。
  ceph_assert(!pg.is_primary());
  ceph_assert(crimson::common::local_conf()->osd_kill_backfill_at != 2);

  ObjectStore::Transaction t;
  // 修改对等状态并把脏信息追加到本地事务。
  pg.get_peering_state().update_backfill_progress(
    m.last_backfill,
    m.stats,
    // 中途进度保留副本本地字节数，最终通知用主端统计覆盖。
    m.op == MOSDPGBackfill::OP_BACKFILL_PROGRESS,
    t);
  DEBUGDPP("submitting transaction", pg);
  // 交给 PG 选定的存储实例提交，存储错误走终止路径。
  return crimson::os::with_store_do_transaction(
    shard_services.get_store(pg.get_store_index()),
    pg.get_collection_ref(), std::move(t)).or_terminate();
}

// 主端将单个目标的结束确认交回回填状态机。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill_finish_ack(
  MOSDPGBackfill& m)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_finish_ack);
  DEBUGDPP("", pg);
  // 主端负责汇集各目标确认。
  ceph_assert(pg.is_primary());
  ceph_assert(crimson::common::local_conf()->osd_kill_backfill_at != 3);
  auto recovery_handler = pg.get_recovery_handler();
  // 只报告一个目标完成，由状态机判断是否全部结束。
  recovery_handler->backfill_target_finished();
  return seastar::now();
}

// 回填控制消息先检查时效，再按操作选择本端动作。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill(
  MOSDPGBackfill& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill);
  DEBUGDPP("", pg);
  // 消息或查询代次早于最近对等重置时直接丢弃。
  if (pg.old_peering_msg(m.map_epoch, m.query_epoch)) {
    DEBUGDPP("discarding {}", pg, m);
    return seastar::now();
  }
  switch (m.op) {
    case MOSDPGBackfill::OP_BACKFILL_FINISH:
      // 先发结束确认，再贯穿到进度分支保存最终统计。
      handle_backfill_finish(m, conn);
      [[fallthrough]];
    case MOSDPGBackfill::OP_BACKFILL_PROGRESS:
      // 返回的是进度事务的完成结果，先前的确认发送没有并入等待。
      return handle_backfill_progress(m);
    case MOSDPGBackfill::OP_BACKFILL_FINISH_ACK:
      // 结束确认只推进主端状态，不重复写副本进度。
      return handle_backfill_finish_ack(m);
    default:
      // 这里断言的参数是非空字符串，未知操作仍可走到立即返回。
      ceph_assert("unknown op type for pg backfill");
      return seastar::now();
  }
}

// 副本把回填对比出的多余对象合并到一次删除提交。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_backfill_remove(
  MOSDPGBackfillRemove& m)
{
  LOG_PREFIX(RecoveryBackend::handle_backfill_remove);
  DEBUGDPP("m.ls={}", pg, m.ls);
  assert(m.get_type() == MSG_OSD_PG_BACKFILL_REMOVE);

  ObjectStore::Transaction t;
  // 逐项按对象标识删除，此处没有按消息中的版本再比较。
  for ([[maybe_unused]] const auto& [soid, ver] : m.ls) {
    // TODO: the reserved space management. PG::try_reserve_recovery_space().
    // 每次等待快照映射处理结束后才继续修改共用事务。
    co_await interruptor::async([this, soid=soid, &t] {
      // 让 PG 同时处理对象本体和可能存在的快照索引。
      pg.remove_maybe_snapmapped_object(t, soid);
    });
  }
  DEBUGDPP("submitting transaction", pg);
  // 整批准备完成才提交，等待可被 PG 中断，存储错误按致命错误处理。
  co_await interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(pg.get_store_index()),
      pg.get_collection_ref(), std::move(t)).or_terminate());
}

// 主端扫描一页对象，为不同回填目标生成版本对照表。
RecoveryBackend::interruptible_future<PrimaryBackfillInterval>
RecoveryBackend::scan_for_backfill_primary(
  const hobject_t start,
  [[maybe_unused]] const std::int64_t min,
  const std::int64_t max,
  const std::set<pg_shard_t> &backfill_targets)
{
  LOG_PREFIX(RecoveryBackend::scan_for_backfill_primary);
  DEBUGDPP("starting from {}", pg, start);
  // 同一对象可能有多个目标版本，并行查询共享这张有序多值表。
  auto version_map = seastar::make_lw_shared<std::multimap<hobject_t,
		       std::pair<shard_id_t,eversion_t>>>();
  // 上限按对象个数传给枚举，本实现没有使用最小数量参数。
  auto&& [objects, next] = co_await backend->list_objects(start, max);
  // 并行读取各对象的版本，汇合后才交出本页结果。
  co_await interruptor::parallel_for_each(objects,
    seastar::coroutine::lambda([FNAME, this, version_map, backfill_targets]
    (const hobject_t& object) -> interruptible_future<> {
    DEBUGDPP("querying obj:{}", pg, object);
    // 枚举已给出具体对象，禁止把快照再解析为其他克隆。
    auto obc_manager = pg.obc_loader.get_obc_manager(
      object, /* resolve_clone = */ false);

    // 读锁保护存在性和版本的联合读取，管理器离开本轮时释放。
    auto found = co_await pg.obc_loader.load_and_lock(
      obc_manager, RWState::RWREAD
    ).si_then([] {
      return true;
    }).handle_error_interruptible(
      // 枚举后对象可能被删除，找不到时只跳过这一项。
      crimson::ct_error::enoent::handle([](auto) {
	return false;
      }),
      // 其他加载错误无法作为正常删除处理。
      crimson::ct_error::assert_all("{} {} error when loading obc",
                                        std::cref(pg), FNAME)
    );
    // 加载失败时不访问管理器中的对象状态。
    if (!found) {
      // if the object does not exist here, it must have been removed
      // between the collection_list_partial and here.  This can happen
      // for the first item in the range, which is usually last_backfill.
      co_return;
    }

    // 即使加载成功，也要在锁内复查对象仍然存在。
    if (obc_manager.get_obc()->obs.exists) {
      auto version = obc_manager.get_obc()->obs.oi.version;
      // 取出对象版本之外的各分片版本覆盖项。
      auto shard_versions = obc_manager.get_obc()->obs.oi.shard_versions;
      // 无覆盖项时以无特定分片的记录表示通用版本。
      if (shard_versions.empty()) {
	version_map->emplace(object, std::make_pair(shard_id_t::NO_SHARD,
						    version));
      } else {
	// 多个目标可共用一条默认记录，每个对象单独去重。
	bool added_default = false;
	// 只为本次回填目标计算需要比较的版本。
	for (auto & shard: backfill_targets) {
	  // shard_versions holds relative shard ids
	  // 先将实际分片号换成池内相对编号查表。
	  const shard_id_t rel_shard =
	    pg.get_pool().get_relative_shard(shard.shard);
	  // 有专属版本时用目标的实际分片号写入结果。
	  if (shard_versions.contains(rel_shard)) {
	    auto shard_version = shard_versions.at(rel_shard);
	    version_map->emplace(object, std::make_pair(shard.shard,
							shard_version));
	  // 第一个没有专属版本的目标补入通用对象版本。
	  } else if (!added_default) {
	    version_map->emplace(object, std::make_pair(shard_id_t::NO_SHARD,
							version));
	    // 余下目标缺少覆盖项时直接复用该记录。
	    added_default = true;
	  }
	}
      }
      DEBUGDPP("found: {}  {}", pg,
               object, version);
      co_return;
    } else {
      // 已标为不存在的上下文不产生任何版本条目。
      // if the object does not exist here, it must have been removed
      // between the collection_list_partial and here.  This can happen
      // for the first item in the range, which is usually last_backfill.
      co_return;
    }
  }));
  // 汇总后使用枚举返回的下一位置作区间终点，即使期间有对象消失。
  PrimaryBackfillInterval bi;
  bi.begin = std::move(start);
  bi.end = std::move(next);
  // 转移整张多值表，保留同一对象的不同分片版本。
  bi.objects = std::move(*version_map);
  DEBUGDPP("{} PrimaryBackfillInterval filled, leaving, {}",
           "scan_for_backfill_primary",
           pg, bi);
  co_return std::move(bi);
}

// 副本扫描本地对象版本，供主端与自己的区间逐项对照。
RecoveryBackend::interruptible_future<ReplicaBackfillInterval>
RecoveryBackend::scan_for_backfill_replica(
  const hobject_t start,
  [[maybe_unused]] const std::int64_t min,
  const std::int64_t max)
{
  LOG_PREFIX(RecoveryBackend::scan_for_backfill_replica);
  DEBUGDPP("starting from {}", pg, start);
  // 一个副本对每个对象只报告本地版本。
  auto version_map = seastar::make_lw_shared<std::map<hobject_t,
						      eversion_t>>();
  // 从指定起点最多枚举指定数量的对象，最小数量在此未使用。
  auto&& [objects, next] = co_await backend->list_objects(start, max);
  // 等待本页所有异步查询，再构造摘要。
  co_await interruptor::parallel_for_each(objects,
    seastar::coroutine::lambda([FNAME, this, version_map]
    (const hobject_t& object) -> interruptible_future<> {
    DEBUGDPP("querying obj:{}", pg, object);
    // 保留枚举给出的克隆标识，避免按快照重新定位对象。
    auto obc_manager = pg.obc_loader.get_obc_manager(
      object, /* resolve_clone = */ false);

    // 在对象读锁下核实本地状态，防止并发写改变读取的版本。
    auto found = co_await pg.obc_loader.load_and_lock(
      obc_manager, RWState::RWREAD
    ).si_then([] {
      return true;
    }).handle_error_interruptible(
      // 枚举与取锁之间消失的对象按缺项处理。
      crimson::ct_error::enoent::handle([](auto) {
	return false;
      }),
      // 其他错误不能伪装成副本没有该对象。
      crimson::ct_error::assert_all("{} {} error when loading obc",
                                        std::cref(pg), FNAME)
    );
    // 加载未找到时结束本项，其他对象仍继续扫描。
    if (!found) {
      // if the object does not exist here, it must have been removed
      // between the collection_list_partial and here.  This can happen
      // for the first item in the range, which is usually last_backfill.
      co_return;
    }

    // 上下文存在也可能已记录删除，仅收集仍存在者。
    if (obc_manager.get_obc()->obs.exists) {
      auto version = obc_manager.get_obc()->obs.oi.version;
      // 用完整对象标识关联锁内读出的本地版本。
      version_map->emplace(object, version);
      DEBUGDPP("found: {}  {}", pg,
               object, version);
      co_return;
    } else {
      // 已删除的对象不进入回传摘要。
      // if the object does not exist here, it must have been removed
      // between the collection_list_partial and here.  This can happen
      // for the first item in the range, which is usually last_backfill.
      co_return;
    }
  }));
  // 区间边界沿用枚举游标，过滤对象不会使下一页回退。
  ReplicaBackfillInterval bi;
  bi.begin = std::move(start);
  bi.end = std::move(next);
  // 将按对象排序的版本表移入返回区间。
  bi.objects = std::move(*version_map);
  DEBUGDPP("{} ReplicaBackfillInterval filled, leaving, {}",
           "scan_for_backfill_replica",
           pg, bi);
  co_return std::move(bi);
}

// 接收主端的摘要请求，在原连接上返回本地扫描页。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_scan_get_digest(
  MOSDPGScan& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_scan_get_digest);
  DEBUGDPP("", pg);
  // 容量不足分支目前固定关闭，不会据此拒绝扫描。
  if (false /* FIXME: check for backfill too full */) {
    // 若进入该预留分支会向本地对等状态报告回填空间不足。
    std::ignore = shard_services.start_operation<crimson::osd::LocalPeeringEvent>(
      // TODO: abstract start_background_recovery
      static_cast<crimson::osd::PG*>(&pg),
      pg.get_pg_whoami(),
      pg.get_pgid(),
      pg.get_osdmap_epoch(),
      pg.get_osdmap_epoch(),
      PeeringState::BackfillTooFull());
    return seastar::now();
  }
  // 以消息起点和配置的扫描数量启动副本枚举。
  return scan_for_backfill_replica(
    std::move(m.begin),
    crimson::common::local_conf().get_val<std::int64_t>("osd_backfill_scan_min"),
    crimson::common::local_conf().get_val<std::int64_t>("osd_backfill_scan_max")
  ).then_interruptible(
    // 按值保存查询代次和连接，供扫描完成后的回调使用。
    [this, query_epoch=m.query_epoch, conn
    ](auto backfill_interval) {
      // 回包标明本副本身份、原查询代次和实际扫描区间。
      auto reply = crimson::make_message<MOSDPGScan>(
	MOSDPGScan::OP_SCAN_DIGEST,
	pg.get_pg_whoami(),
	pg.get_osdmap_epoch(),
	query_epoch,
	spg_t(pg.get_info().pgid.pgid, pg.get_primary().shard),
	backfill_interval.begin,
	backfill_interval.end);
      // 把有序对象版本表编码到消息数据区。
      encode(backfill_interval.objects, reply->get_data());
      // 将发送结果交回调用链，此时主端还需解码并比较。
      return conn->send(std::move(reply));
    });
}

// 主端把副本报告的区间交给回填状态机。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_scan_digest(
  MOSDPGScan& m)
{
  LOG_PREFIX(RecoveryBackend::handle_scan_digest);
  DEBUGDPP("", pg);
  // Check that from is in backfill_targets vector
  // 摘要来源必须仍是本次回填的目标。
  ceph_assert(pg.is_backfill_target(m.from));

  ReplicaBackfillInterval bi;
  // 从消息头恢复扫描边界，不能用首末对象代替。
  bi.begin = m.begin;
  bi.end = m.end;
  {
    auto p = m.get_data().cbegin();
    // Preserve ordering:
    // 清空对象条目后沿用现有容器的排序规则解码。
    bi.clear_objects();
    ::decode_noclear(bi.objects, p);
  }
  auto recovery_handler = pg.get_recovery_handler();
  // 以来源分片和完整区间构造副本扫描完成事件。
  recovery_handler->dispatch_backfill_event(
    crimson::osd::BackfillState::ReplicaScanned{
      m.from, std::move(bi) }.intrusive_from_this());
  return seastar::now();
}

// 区分要求本地扫描的请求和远端返回的版本摘要。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_scan(
  MOSDPGScan& m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(RecoveryBackend::handle_scan);
  DEBUGDPP("", pg);
  // 旧查询即使在新地图上收到回复也不得推进当前扫描。
  if (pg.old_peering_msg(m.map_epoch, m.query_epoch)) {
    DEBUGDPP("discarding {}", pg, m);
    return seastar::now();
  }
  switch (m.op) {
    case MOSDPGScan::OP_SCAN_GET_DIGEST:
      // 请求端等待沿来路连接发回扫描结果。
      return handle_scan_get_digest(m, conn);
    case MOSDPGScan::OP_SCAN_DIGEST:
      // 摘要已在消息中，直接交给状态机。
      return handle_scan_digest(m);
    default:
      // FIXME: move to errorator
      // 字符串常量本身为真，此默认分支随后返回就绪结果。
      ceph_assert("unknown op type for pg scan");
      return seastar::now();
  }
}

// 具体后端未消费的通用恢复消息由消息头选择处理器。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_recovery_op(
  Ref<MOSDFastDispatchOp> m,
  crimson::net::ConnectionXcoreRef conn)
{
  switch (m->get_header().type) {
  case MSG_OSD_PG_RECOVERY_DELETE:
    // 删除请求需要先处理本地缺失版本再回复。
    return handle_recovery_delete(
	boost::static_pointer_cast<MOSDPGRecoveryDelete>(m));
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    // 删除确认解除对应远端的恢复等待。
    return handle_recovery_delete_reply(
	boost::static_pointer_cast<MOSDPGRecoveryDeleteReply>(m));
  case MSG_OSD_PG_BACKFILL:
    // 控制消息中的结束请求需要原连接发送确认。
    return handle_backfill(*boost::static_pointer_cast<MOSDPGBackfill>(m), conn);
  case MSG_OSD_PG_BACKFILL_REMOVE:
    // 回填删除携带对象清单，独立于按版本恢复删除的协议。
    return handle_backfill_remove(*boost::static_pointer_cast<MOSDPGBackfillRemove>(m));
  case MSG_OSD_PG_SCAN:
    // 扫描请求与回复共用一种消息头，再按内部操作码区分。
    return handle_scan(*boost::static_pointer_cast<MOSDPGScan>(m), conn);
  default:
    // 未识别的消息类型通过异常未来量上报给调用方。
    return seastar::make_exception_future<>(
	std::invalid_argument(fmt::format("invalid request type: {}",
					  (uint16_t)m->get_header().type)));
  }
}

// PG 创建时按池类型配对数据后端和恢复实现。
std::unique_ptr<RecoveryBackend> RecoveryBackend::create(
  const pg_pool_t& pool,
  crimson::osd::PG& pg,
  crimson::osd::ShardServices& shard_services,
  crimson::os::CollectionRef coll,
  PGBackend* backend)
{
  switch (pool.type) {
  case pg_pool_t::TYPE_REPLICATED:
    // 复制池直接使用公共数据后端接口搬运完整对象。
    return std::make_unique<ReplicatedRecoveryBackend>(
      pg, shard_services, coll, backend);
  case pg_pool_t::TYPE_ERASURE:
    // 纠删码池由 ECBackend 提供条带布局和读取流水线，恢复由 ECCommon 驱动。
    return std::make_unique<ECRecoveryBackend>(
      pg, shard_services, coll, static_cast<ECBackend*>(backend));
  default:
    // 未支持的池无法建立有效恢复路径，立即终止。
    ceph_abort_msg(seastar::format(
      "unsupported pool type '{}'", pool.type));
  }
}

} // namespace crimson::osd
