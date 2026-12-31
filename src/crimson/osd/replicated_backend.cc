// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "replicated_backend.h"

#include <array>

#include "messages/MOSDRepOpReply.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/attr_cache_update.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/shard_services.h"
#include "osd/PeeringState.h"

SET_SUBSYS(osd);

namespace crimson::osd {

// 复制后端沿用 PG 指定的存储索引，在本地分片建立提交进度定时器。
ReplicatedBackend::ReplicatedBackend(pg_t pgid,
                                     pg_shard_t whoami,
                                     crimson::osd::PG& pg,
                                     ReplicatedBackend::CollectionRef coll,
                                     crimson::osd::ShardServices& shard_services,
				     DoutPrefixProvider &dpp)
  : PGBackend{whoami, coll, shard_services, pg.get_store_index(), dpp},
    pgid{pgid},
    pg(pg),
    // 定时器触发时才采样 PG 当前地图版本。
    pct_timer([this, &pg]() mutable {
      // 为可中断的发送链持有 PG 引用。
      Ref<crimson::osd::PG> pgref(&pg);
      // 独立启动空闲通知，定时回调本身不等待网络发送。
      std::ignore = interruptor::with_interruption([this] {
	return send_pct_update();
      }, [](std::exception_ptr ep) {
	// nothing to do, new interval
	// 区间变化等中断结束本轮通知，旧成员列表无需继续发送。
	return seastar::now();
      }, pgref, pgref->get_osdmap_epoch());
    })
{}

// 直接从本地副本读取连续数据，保留调用方的读标志。
ReplicatedBackend::ll_read_ierrorator::future<ceph::bufferlist>
ReplicatedBackend::_read(const hobject_t& hoid,
                         const uint64_t object_size,
                         const uint64_t off,
                         const uint64_t len,
                         const uint32_t flags)
{
  // 此层不依据对象总大小再裁剪范围。
  std::ignore = object_size;
  // 将字节偏移和长度交给集合所在的存储分片。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
    store, coll, ghobject_t{hoid}, off, len, flags);
}

// 为一个远端成员封装本次写的版本、事务及 PG 日志。
MURef<MOSDRepOp> ReplicatedBackend::new_repop_msg(
  const pg_shard_t &pg_shard,
  const hobject_t &hoid,
  bufferlist &encoded_txn_p_bl,
  bufferlist &encoded_txn_d_bl,
  const osd_op_params_t &osd_op_p,
  epoch_t min_epoch,
  epoch_t map_epoch,
  const std::vector<pg_log_entry_t> &log_entries,
  bool send_op,
  ceph_tid_t tid)
{
  // 主副本通过本地事务提交，不向自身发送复制消息。
  ceph_assert(pg_shard != whoami);
  // 请求标识供日志关联，事务号供回包匹配，目标分片号用于定位远端 PG。
  auto m = crimson::make_message<MOSDRepOp>(
    osd_op_p.req_id,
    whoami,
    spg_t{pgid, pg_shard.shard},
    hoid,
    // 请求确认及落盘标志，随消息携带发送时地图和最低所需版本。
    CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
    map_epoch,
    min_epoch,
    tid,
    osd_op_p.at_version);
  // 只有选中执行对象操作的副本才取得真实事务。
  if (send_op) {
    // 分离编码有独立数据段时分别填充事务载荷和数据。
    if (encoded_txn_d_bl.length() != 0) {
      m->set_txn_payload(encoded_txn_p_bl);
      m->set_data(encoded_txn_d_bl);
    } else {
      // Pre-tentacle format - everything in data
      // 单段编码全部放入消息数据区。
      m->set_data(encoded_txn_p_bl);
    }
  } else {
    // 跳过对象修改的目标仍需可解码的空事务来配合日志推进。
    ceph::os::Transaction t;
    bufferlist bl;
    encode(t, bl);
    m->set_data(bl);
  }
  // 两种消息都带同一批日志及裁剪、提交边界。
  encode(log_entries, m->logbl);
  m->pg_trim_to = osd_op_p.pg_trim_to;
  m->pg_committed_to = osd_op_p.pg_committed_to;
  // 附上构造消息时主 PG 的统计快照。
  m->pg_stats = pg.get_info().stats;
  return m;
}

// 主 PG 在已登记预期日志后交来事务，返回两个可分别等待的阶段。
ReplicatedBackend::rep_op_fut_t
ReplicatedBackend::submit_transaction(
  const std::set<pg_shard_t> &pg_shards,
  crimson::osd::ObjectContextRef &&obc,
  crimson::osd::ObjectContextRef &&new_clone,
  crimson::osd::ObjectContextRef &&rollback_to,
  crimson::osd::ObjectContextRef &&head_obc,
  ceph::os::Transaction&& t,
  osd_op_params_t&& opp,
  epoch_t min_epoch, epoch_t map_epoch,
  std::vector<pg_log_entry_t>&& logv,
  const PGLog &pg_log)
{
  LOG_PREFIX(ReplicatedBackend::submit_transaction);
  // 以目标上下文中的对象标识判断各副本是否应接收数据。
  const hobject_t& hoid = obc->obs.oi.soid;
  DEBUGDPP("object {}", dpp, hoid);
  // 将事务、日志和操作参数移入协程，供跨等待使用。
  auto log_entries = std::move(logv);
  auto txn = std::move(t);
  auto osd_op_p = std::move(opp);
  // 保持新克隆存活至提交后安排补推。
  auto _new_clone = std::move(new_clone);

  // before the first suspension point, so that the next request on these
  // obcs sees the new xattrs and omap header
  {
    static_assert(std::is_same_v<ObjectContext::attr_cache_t, attr_map_t>);
    // 只有单对象且已有待更新元属性时，才可跳过解析整笔事务。
    if (osd_op_p.pending_meta_attrs && obc && !_new_clone && !rollback_to &&
        !head_obc) {
      // 在让出执行权之前把元属性更新发布到上下文缓存。
      update_attr_cache_meta(
        obc->attr_cache, std::move(*osd_op_p.pending_meta_attrs));
    } else {
      // 多对象事务最多涉及目标、新克隆、回滚源和对象头。
      std::array<tracked_attrs_t, 4> objs;
      size_t num_objs = 0;
      // 遍历所有可能受此事务影响的上下文。
      for (auto o : {obc.get(), _new_clone.get(), rollback_to.get(),
                     head_obc.get()}) {
        // 未参与此次操作的可选上下文不占有效槽位。
        if (o) {
          // 将对象标识与对应的属性、映射头缓存绑定。
          objs[num_objs++] = {&o->get_oid(), &o->attr_cache, &o->omap_header};
        }
      }
      // 仅对已收集的对象按事务操作更新缓存，此时尚未提交存储。
      update_attr_cache(txn, std::span(objs.data(), num_objs));
    }
  }

  // 新写将携带进度，撤销上轮空闲时安排的单独通知。
  cancel_pct_update();

  // 在首次挂起前分配事务号并登记，保持事务号与写版本同序。
  const ceph_tid_t tid = shard_services.get_tid();
  auto pending_txn =
    // 按 PG 传入的完整成员集合计数，包含走本地存储的主副本。
    pending_trans.try_emplace(
      tid,
      pg_shards.size(),
      osd_op_p.at_version,
      pg.get_last_complete()).first;
  bufferlist encoded_txn_p_bl, encoded_txn_d_bl;
  // 按共同支持的特性编码一次，此时尚未追加本地快照映射修改。
  txn.encode(encoded_txn_p_bl, encoded_txn_d_bl, pg.min_peer_features());

  bool is_delete = false;
  // 逐项标记日志不支持回滚，并汇总本批是否含删除。
  for (auto &le : log_entries) {
    le.mark_unrollbackable();
    // 任一删除记录都可能要求给缺对象的回填目标补发删除。
    if (le.is_delete()) {
      is_delete = true;
    }
  }

  // 将本地快照索引变更并入事务，等准备好后再分发。
  co_await pg.update_snap_map(log_entries, txn);

  // 分开记录提交后需要补推克隆和补删对象的目标。
  std::vector<pg_shard_t> to_push_clone;
  std::vector<pg_shard_t> to_push_delete;
  // 保存各次发送的 future，末尾用 finally 持有这个数组直到所有发送结束。
  auto sends = std::make_unique<std::vector<seastar::future<>>>();
  // 对每个参与成员单独判断能否执行真实对象操作。
  for (auto &pg_shard : pg_shards) {
    // 本机已占一个计数名额，留给本地存储回调扣减。
    if (pg_shard == whoami) {
      continue;
    }
    MURef<MOSDRepOp> m;
    // should_send_op() decides based on the backfill scan watermark
    // (last_backfill_started/last_backfill), which can race ahead of a
    // freshly created head object if the backfill scan already passed
    // this hoid's position before the object existed. When that happens,
    // peer_missing is the authoritative record that the peer never
    // actually received the head object. Shipping a real op containing
    // an OP_CLONE whose source the peer doesn't have would make the
    // peer's local _do_transaction_step() abort with ENOENT, so fall
    // back to the safe "empty op + explicit push" path in that case.
    // 先由 PG 排除未就绪的回填和异步恢复目标，新建克隆还须核实对端不缺对象头。
    if (pg.should_send_op(pg_shard, hoid) &&
	!(_new_clone && pg.is_missing_on_peer(pg_shard, hoid))) {
      // 复用已编码的载荷，所有成员共享本笔事务号。
      m = new_repop_msg(
	pg_shard, hoid, encoded_txn_p_bl, encoded_txn_d_bl, osd_op_p,
	min_epoch, map_epoch, log_entries, true, tid);
    } else {
      // 无法直接执行时只同步日志，避免在缺少源对象时执行克隆。
      m = new_repop_msg(
	pg_shard, hoid, encoded_txn_p_bl, encoded_txn_d_bl, osd_op_p,
	min_epoch, map_epoch, log_entries, false, tid);
      // Explicit pushes/deletes are only needed for backfill targets.
      // Async recovery targets already got these log entries added to
      // their peer_missing (and missing_loc) by pre_submit_op().
      // 只有仍缺该对象的回填目标进入显式补发队列。
      if (pg.is_backfill_target(pg_shard) &&
        pg.is_missing_on_peer(pg_shard, hoid)) {
	// 新克隆有独立对象标识，原有对象头的推送不能覆盖它。
	if (_new_clone) {
	  // The head is in the push queue but hasn't been pushed yet.
	  // We need to ensure that the newly created clone will be
	  // pushed as well, otherwise we might skip it.
	  // See: https://tracker.ceph.com/issues/68808
	  to_push_clone.push_back(pg_shard);
	}
	// 删除也要传播给未执行真实事务的回填目标。
	if (is_delete) {
	  to_push_delete.push_back(pg_shard);
	}
      }
    }
    // 空事务也要等副本提交日志后回包，发送前一律登记来源。
    pending_txn->second.acked_peers.push_back({pg_shard, eversion_t{}});
    // TODO: set more stuff. e.g., pg_states
    // 保存发送结果，远端提交由另一条回包路径报告。
    sends->emplace_back(
      shard_services.send_to_osd(
	pg_shard.osd, std::move(m), map_epoch));
  }

  // 把主 PG 日志及进度变更并入同一笔本地事务。
  pg.log_operation(
    std::move(log_entries),
    std::nullopt,
    osd_op_p.pg_trim_to,
    osd_op_p.at_version,
    osd_op_p.pg_committed_to,
    true,
    txn,
    false);

  // Notify the scrubber that this (primary) transaction is in-flight before
  // submitting it.  on_rep_op_submitted() records the version in
  // pending_writes so that await_update() cannot be satisfied by a
  // later-versioned commit until this write is also durable.  Without this,
  // ScrubReserveRange can find the log entry in projected_log and release
  // the scan while the primary's objectstore transaction is still in-flight,
  // causing the scrub to see SHARD_MISSING for the object on the primary.
  // 提交前先登记在途版本，防止后续写先完成时巡检过早放行。
  pg.scrubber.on_rep_op_submitted(osd_op_p.at_version);

  // 本地提交可与远端发送重叠，存储若在别核执行，事务回调仍交回发起核。
  auto all_completed = interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(
      shard_services.get_store(pg.get_store_index()),
      coll, std::move(txn))
   ).then_interruptible([FNAME, this,
			// 弱引用不会让已从在途表清除的旧记录继续存活。
			peers=pending_txn->second.weak_from_this()] {
    // 正常延续必须仍能找到事务，否则进入异常断言路径。
    if (!peers) {
      // for now, only actingset_changed can cause peers
      // to be nullptr
      ERRORDPP("peers is null, this should be impossible", dpp);
      assert(0 == "impossible");
    }
    // Only now is the write actually durable in our local object store;
    // safe to let a waiting scrub chunk scan proceed against it.
    // 本地持久化后即可推进巡检等待，无需等全部远端回复。
    pg.scrubber.on_log_update(peers->at_version);
    // 若远端都已先回包，本地也可能成为最后一个确认者。
    if (--peers->pending == 0) {
      // no peers other than me, replication size is 1
      // 用登记时的版本报告完成，PG 会忽略落后于已提交位置的旧版本。
      pg.complete_write(peers->at_version, peers->last_complete);
      // 唤醒共享此提交的等待者，再换掉已兑现的承诺。
      peers->all_committed.set_value();
      peers->all_committed = {};
      return seastar::now();
    }
    // wait for all peers to ack (ReplicatedBackend::got_rep_op_reply)
    // 还有未确认成员时，由最后一个远端回包唤醒本链。
    return peers->all_committed.get_shared_future();
  }).then_interruptible([pending_txn, this, _new_clone, hoid,
			to_push_delete=std::move(to_push_delete),
			to_push_clone=std::move(to_push_clone)] {
    // 仅正常完成链用捕获的迭代器移除表项，区间变化时由清表路径接管。
    auto acked_peers = std::move(pending_txn->second.acked_peers);
    pending_trans.erase(pending_txn);
    // 新克隆存在且有遗漏目标才排入回填，使用克隆自身的版本。
    if (_new_clone && !to_push_clone.empty()) {
      pg.enqueue_push_for_backfill(
	_new_clone->obs.oi.soid,
	_new_clone->obs.oi.version,
	to_push_clone);
    }
    // 按此前收集的目标补排删除，入队后不在此等待回填结束。
    if (!to_push_delete.empty()) {
      pg.enqueue_delete_for_backfill(hoid, {}, to_push_delete);
    }
    // 移除本笔后重新判断写流是否空闲。
    maybe_kick_pct_update();
    return seastar::now();
  });

  // 汇合各目标的发送结果，PG 将提交锁的释放绑定在这条链上。
  auto sends_complete = seastar::when_all_succeed(
    sends->begin(), sends->end()
  ).finally([sends=std::move(sends)] {});
  // 两条链已并行启动，客户端先等发送，再进入 wait_repop 等全部提交。
  co_return std::make_tuple(std::move(sends_complete), std::move(all_completed));
}

// 成员集变化使旧事务的确认集合失效。
void ReplicatedBackend::on_actingset_changed(bool same_primary)
{
  // 把本机是否继续任主传给共享等待者，上层据此处理重排。
  crimson::common::actingset_changed e_actingset_changed{same_primary};
  // 逐笔以异常结束等待，避免继续等已离开的成员。
  for (auto& [tid, pending_txn] : pending_trans) {
    pending_txn.all_committed.set_exception(e_actingset_changed);
  }
  // 清表使旧弱引用失效，并取消针对旧成员的进度通知。
  pending_trans.clear();
  cancel_pct_update();
}

// PG 过滤过期复制消息后，由此按事务号和来源核销确认。
void ReplicatedBackend::got_rep_op_reply(const MOSDRepOpReply& reply)
{
  LOG_PREFIX(ReplicatedBackend::got_rep_op_reply);
  // 事务号只在本 PG 的在途表中匹配。
  auto found = pending_trans.find(reply.get_tid());
  // 已清理或未登记的事务直接忽略，不改变其他写的计数。
  if (found == pending_trans.end()) {
    WARNDPP("cannot find rep op for message {}", dpp, reply);
    return;
  }
  auto& peers = found->second;
  // 副本等待存储提交后沿原连接回包，主端只核销发送列表中的来源。
  for (auto& peer : peers.acked_peers) {
    // 此处依赖每个目标只贡献一次有效回复，匹配后并未移除该项。
    if (peer.shard == reply.from) {
      // 先保存对方报告的完整落盘位置，再更新 PG 对该成员的记录。
      peer.last_complete_ondisk = reply.get_last_complete_ondisk();
      pg.update_peer_last_complete_ondisk(
	peer.shard, peer.last_complete_ondisk);
      // 最后一个确认若来自远端，由此报告写完成，较晚返回的旧写不能回退 PG 进度。
      if (--peers.pending == 0) {
        pg.complete_write(peers.at_version, peers.last_complete);
        // 兑现共享等待，表项留给完成链统一移除。
        peers.all_committed.set_value();
        peers.all_committed = {};
      }
      return;
    }
  }
}

// PG 停止时已先调用 on_actingset_changed(false)，这里只有剩余表项会收到关闭异常。
seastar::future<> ReplicatedBackend::stop()
{
  LOG_PREFIX(ReplicatedBackend::stop);
  INFODPP("cid {}", dpp, coll->get_cid());
  // 对每笔事务传播关闭异常，区别于可重排的成员变化。
  for (auto& [tid, pending_on] : pending_trans) {
    pending_on.all_committed.set_exception(
	crimson::common::system_shutdown_exception());
  }
  // 清空登记后立即返回，此处没有等待新回包。
  pending_trans.clear();
  return seastar::now();
}

// 重复请求已由上层确定写版本，这里只查询其提交状态。
seastar::future<>
ReplicatedBackend::request_committed(const osd_reqid_t& reqid,
				    const eversion_t& at_version)
{
  // 没有在途事务时无需再等旧请求。
  if (std::empty(pending_trans)) {
    return seastar::now();
  }
  // 按事务号取最早记录，利用登记时保持的版本顺序。
  auto iter = pending_trans.begin();
  auto& pending_txn = iter->second;
  // 上层已按请求号查到旧写，若其版本早于全部在途写即可直接通过。
  if (pending_txn.at_version > at_version) {
    return seastar::now();
  }
  // 此循环依赖目标仍在有序表中，递增时没有单独的末尾保护。
  for (; iter->second.at_version < at_version; ++iter);
  // As for now, the previous client_request with the same reqid
  // mustn't have finished, as that would mean later client_requests
  // has finished before earlier ones.
  //
  // The following line of code should be "assert(pending_txn.at_version == at_version)",
  // as there can be only one transaction at any time in pending_trans due to
  // PG::request_pg_pipeline. But there's a high possibility that we will
  // improve the parallelism here in the future, which means there may be multiple
  // client requests in flight, so we loosed the restriction to as follows. Correct
  // me if I'm wrong:-)
  // 查找结果必须恰好对应重发的写版本。
  assert(iter != pending_trans.end() && iter->second.at_version == at_version);
  // 计数未清零时复用原请求的完成通知。
  if (iter->second.pending) {
    return iter->second.all_committed.get_shared_future();
  } else {
    // 已确认但尚未移除的记录无需等待新承诺。
    return seastar::now();
  }
}

// 写流暂停时补发最后的提交位置，避免只能等下次写捎带。
ReplicatedBackend::interruptible_future<> ReplicatedBackend::send_pct_update()
{
  LOG_PREFIX(ReplicatedBackend::send_pct_update);
  DEBUGDPP("", dpp);
  // 发送独立进度消息要求当前 acting 集合支持该特性。
  ceph_assert(
    PG_HAVE_FEATURE(pg.peering_state.get_pg_acting_features(), PCT));
  // 按当前集合逐个通知远端副本。
  for (const auto &i: pg.peering_state.get_actingset()) {
    // 本机已掌握提交位置，无需回送。
    if (i == pg.get_pg_whoami()) continue;

    // 携带当前地图、区间起点和 PG 提交版本定位本轮进度。
    auto pct_update = crimson::make_message<MOSDPGPCT>(
      spg_t(pg.get_pgid().pgid, i.shard),
      pg.get_osdmap_epoch(), pg.get_same_interval_since(),
      pg.peering_state.get_pg_committed_to()
    );

    // 逐次等待发送，区间变化可中断剩余通知。
    co_await interruptor::make_interruptible(
      shard_services.send_to_osd(
	i.osd,
	std::move(pct_update),
	pg.get_osdmap_epoch()));
  }
}

// 在写完成链尾部判断是否需要安排一次延迟通知。
void ReplicatedBackend::maybe_kick_pct_update()
{
  LOG_PREFIX(ReplicatedBackend::maybe_kick_pct_update);
  DEBUGDPP("", dpp);
  // 仍有写在途时留给下一次完成回调判断。
  if (!pending_trans.empty()) {
    DEBUGDPP("pending_trans queue not empty", dpp);
    return;
  }

  // 成员共同特性不足时不发送独立进度消息。
  if (!PG_HAVE_FEATURE(
	pg.peering_state.get_pg_acting_features(), PCT)) {
    DEBUGDPP("no PCT feature", dpp);
    return;
  }

  int64_t pct_delay;
  // 池未配置延迟则保持定时器未启动。
  if (!pg.peering_state.get_pgpool().info.opts.get(
        pool_opts_t::PCT_UPDATE_DELAY, &pct_delay)) {
    DEBUGDPP("pct update delay not set", dpp);
    return;
  }

  DEBUGDPP("scheduling pct callback in {} seconds", dpp, pct_delay);
  // 配置值按秒解释，单次到期后由回调读取最新进度。
  pct_timer.arm(std::chrono::seconds(pct_delay));
}

// 撤销尚未触发的通知，已经开始的发送由中断条件约束。
void ReplicatedBackend::cancel_pct_update()
{
  LOG_PREFIX(ReplicatedBackend::cancel_pct_update);
  DEBUGDPP("", dpp);
  pct_timer.cancel();
}

// 将主副本单独通告的提交边界交给对等状态更新。
void ReplicatedBackend::do_pct(const MOSDPGPCT &m)
{
  LOG_PREFIX(ReplicatedBackend::do_pct);
  DEBUGDPP("{}", dpp, m);
  pg.peering_state.update_pct(m.pg_committed_to);
}

// 为复制池读取单个扩展属性，向上返回存储层结果。
PGBackend::get_attr_ierrorator::future<ceph::bufferlist>
ReplicatedBackend::getxattr(
  const hobject_t& soid,
  std::string&& key) const
{
  // 将属性名保留到异步读取结束，避免底层引用失效。
  return seastar::do_with(key, [this, &soid](auto &key) {
    // 用本地集合及完整对象标识定位属性。
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attr>(
      store, coll, ghobject_t{soid}, key, 0);
  });
}

}
