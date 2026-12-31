// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PeeringState.h"
#include "PGPeeringEvent.h"
#include "osd_perf_counters.h"
#include "common/ceph_releases.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "common/ostream_temp.h"
#include "crush/crush.h" // for CRUSH_ITEM_NONE
#include "crush/CrushWrapper.h"

#include "messages/MOSDPGRemove.h"
#include "messages/MBackfillReserve.h"
#include "messages/MRecoveryReserve.h"
#include "messages/MPoolMigrationReserve.h"
#include "messages/MOSDScrubReserve.h"
#include "messages/MOSDPGInfo2.h"
#include "messages/MOSDPGTrim.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGNotify2.h"
#include "messages/MOSDPGQuery2.h"
#include "messages/MOSDPGLease.h"
#include "messages/MOSDPGLeaseAck.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd

using std::dec;
using std::hex;
using std::make_pair;
using std::map;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

using ceph::Formatter;
using ceph::make_message;

// 按基础优先级查找本档允许的最高值，供池级偏移限幅。
static int get_max_prio_for_base(int base) {
  // 普通档以紧邻的更高档起点减一为上限，服务不可用时的恢复和回填共用最高上限。
  static const std::map<int, int> max_prio_map = {
    {OSD_POOL_MIGRATION_PRIORITY_BASE, OSD_BACKFILL_PRIORITY_BASE -1},
    {OSD_BACKFILL_PRIORITY_BASE, OSD_BACKFILL_DEGRADED_PRIORITY_BASE - 1},
    {OSD_BACKFILL_DEGRADED_PRIORITY_BASE, OSD_RECOVERY_PRIORITY_BASE - 1},
    {OSD_RECOVERY_PRIORITY_BASE, OSD_BACKFILL_INACTIVE_PRIORITY_BASE - 1},
    {OSD_RECOVERY_INACTIVE_PRIORITY_BASE, OSD_RECOVERY_PRIORITY_MAX},
    {OSD_BACKFILL_INACTIVE_PRIORITY_BASE, OSD_RECOVERY_PRIORITY_MAX}
  };
  auto it = max_prio_map.find(base);
  // 调用方只能传表中列出的基础档位。
  ceph_assert(it != max_prio_map.end());
  return it->second;
}

// 接管上下文中已排队的消息，保留按目标 OSD 分组的顺序。
BufferedRecoveryMessages::BufferedRecoveryMessages(PeeringCtx &ctx)
  // steal messages from ctx
  : message_map{std::move(ctx.message_map)}
{}

// 把副本通告封装为面向目标分片的消息。
void BufferedRecoveryMessages::send_notify(int to, const pg_notify_t &n)
{
  // PG 编号取自发送者的摘要，分片号取接收方。
  spg_t pgid(n.info.pgid.pgid, n.to);
  send_osd_message(to, TOPNSPC::make_message<MOSDPGNotify2>(pgid, n));
}

// 将查询放入指定 OSD 的待发队列，查询内容决定对端回传摘要还是日志。
void BufferedRecoveryMessages::send_query(
  int to,
  spg_t to_spgid,
  const pg_query_t &q)
{
  send_osd_message(to, TOPNSPC::make_message<MOSDPGQuery2>(to_spgid, q));
}

// 将 PG 摘要和可选的读租约或确认一起排队。
void BufferedRecoveryMessages::send_info(
  int to,
  spg_t to_spgid,
  epoch_t min_epoch,
  epoch_t cur_epoch,
  const pg_info_t &info,
  std::optional<pg_lease_t> lease,
  std::optional<pg_lease_ack_t> lease_ack)
{
  send_osd_message(
    to,
    TOPNSPC::make_message<MOSDPGInfo2>(
      to_spgid,
      info,
      // 发送代次和最早关联代次都会进入对端事件，任一早于重置边界都可能被丢弃。
      cur_epoch,
      min_epoch,
      lease,
      lease_ack)
  );
}

// 按新地图刷新池属性，并按快照来源决定是否重建快照上下文。
void PGPool::update(OSDMapRef map)
{
  const pg_pool_t *pi = map->get_pg_pool(id);
  // 池已删除时保留原缓存，避免解引用空池描述。
  if (!pi) {
    return; // pool has been deleted
  }
  info = *pi;
  name = map->get_pool_name(id);

  // Pool snaps live on the migration chain root
  const pg_pool_t *snap_pi = pi;
  // 迁移链上的池优先沿用根池的快照视图。
  int64_t root = map->get_pool_migration_root(id);
  if (root >= 0 && root != id) {
    // 根池不可查时仍以本池为准。
    if (const pg_pool_t *rpi = map->get_pg_pool(root)) {
      snap_pi = rpi;
    }
  }

  bool updated = false;
  // 跳过地图可能漏掉快照变更，连续推进时只检查本轮是否更新。
  if ((map->get_epoch() != cached_epoch + 1) ||
      (snap_pi->get_snap_epoch() == map->get_epoch())) {
    updated = true;
  }

  pool_snaps_mode = snap_pi->is_pool_snaps_mode();
  // 仅池管理快照且缓存可能过期时重新取快照序列。
  if (pool_snaps_mode && updated) {
    snapc = snap_pi->get_snap_context();
  }
  // 记下检查过的地图版本，供下轮判断是否连续。
  cached_epoch = map->get_epoch();
}

/*-------------Peering State Helpers----------------*/
#undef dout_prefix
#define dout_prefix (dpp->gen_prefix(*_dout)) \
        << "PeeringState::" << __func__ << " "
#undef psdout
#define psdout(x) ldout(cct, x)

// 为本地 PG 分片建立日志、缺失位置索引和共享监听器的状态机。
PeeringState::PeeringState(
  CephContext *cct,
  pg_shard_t pg_whoami,
  spg_t spgid,
  const PGPool &_pool,
  OSDMapRef curmap,
  pg_feature_vec_t supported_pg_acting_features,
  DoutPrefixProvider *dpp,
  PeeringListener *pl)
  // 状态历史与状态机共用外层传入的监听器，事务和消息由它对接到 PG。
  : state_history(*pl),
    cct(cct),
    spgid(spgid),
    dpp(dpp),
    pl(pl),
    // 未进入事件处理时不持有调用方的上下文。
    orig_ctx(0),
    // 初始地图与池副本给第一次区间比较提供基准。
    osdmap_ref(curmap),
    pool(_pool),
    // 本地身份包含 OSD 和分片号，摘要以完整 PG 标识初始化。
    pg_whoami(pg_whoami),
    info(spgid),
    pg_log(cct),
    // 从本地能力开始，后续按 acting 成员的通告取交集。
    local_pg_acting_features(supported_pg_acting_features),
    pg_acting_features(local_pg_acting_features),
    last_require_osd_release(curmap->require_osd_release),
    // 缺失位置索引通过当前状态判断哪些分片组合可恢复。
    missing_loc(spgid, this, dpp, cct),
    machine(this, cct, spgid, dpp, pl, &state_history)
{
  // advance_map() refreshes this on every map, but a PG created via
  // handle_pg_create_info() may go active before any map is advanced.
  // 新建 PG 可能在首次推进地图前激活，必须预先从池配置取得读租约时长。
  readable_interval = pool.get_readable_interval(cct->_conf);
  // 初始化状态机后，后续行为由地图和对端事件驱动。
  machine.initiate();
}

// 每次事件分派借用调用者的事务上下文，禁止覆盖尚未结束的分派。
void PeeringState::start_handle(PeeringCtx *new_ctx) {
  ceph_assert(!rctx);
  ceph_assert(!orig_ctx);
  orig_ctx = new_ctx;
  // 无上下文的事件不建立事务和消息出口。
  if (new_ctx) {
    // 等待刷盘期间只改消息去向，事务仍归本次事件。
    if (messages_pending_flush) {
      rctx.emplace(*messages_pending_flush, *new_ctx);
    } else {
      // 无待刷消息时直接使用调用方的正常消息出口。
      rctx.emplace(*new_ctx);
    }
    rctx->start_time = ceph_clock_now();
  }
}

// 为等待旧区间写入完成的消息建立跨事件缓冲。
void PeeringState::begin_block_outgoing() {
  ceph_assert(!messages_pending_flush);
  ceph_assert(orig_ctx);
  ceph_assert(rctx);
  messages_pending_flush.emplace();
  // 立即切换当前事件余下操作的发送出口。
  rctx.emplace(*messages_pending_flush, *orig_ctx);
}

// 重置时废弃旧区间未放行的消息，避免再发过期应答。
void PeeringState::clear_blocked_outgoing() {
  ceph_assert(orig_ctx);
  ceph_assert(rctx);
  messages_pending_flush = std::optional<BufferedRecoveryMessages>();
}

// 收到 IntervalFlush 后，按目标 OSD 把积压消息排在当前事件已有消息之前。
void PeeringState::end_block_outgoing() {
  ceph_assert(messages_pending_flush);
  ceph_assert(orig_ctx);
  ceph_assert(rctx);

  orig_ctx->accept_buffered_messages(*messages_pending_flush);
  // 恢复正常出口后才销毁临时缓冲。
  rctx.emplace(*orig_ctx);
  messages_pending_flush = std::optional<BufferedRecoveryMessages>();
}

// 结束事件计时并解除对外层上下文的借用。
void PeeringState::end_handle() {
  if (rctx) {
    utime_t dur = ceph_clock_now() - rctx->start_time;
    machine.event_time += dur;
  }

  machine.event_count++;
  // 释放包装器后清除原指针，下一事件才能重新绑定。
  rctx = std::nullopt;
  orig_ctx = NULL;
}

// 地图变化后同步清理缺失位置、在途恢复和查询等待记录。
void PeeringState::check_recovery_sources(const OSDMapRef& osdmap)
{
  /*
   * check that any peers we are planning to (or currently) pulling
   * objects from are dealt with.
   */
  // 先从缺失位置索引剔除新地图下已不可用的来源。
  missing_loc.check_recovery_sources(osdmap);
  // 由监听器处理实际恢复任务持有的来源。
  pl->check_recovery_sources(osdmap);

  // 已离线的日志来源不能继续占据在途查询名额。
  for (auto i = peer_log_requested.begin(); i != peer_log_requested.end();) {
    if (!osdmap->is_up(i->osd)) {
      psdout(10) << "peer_log_requested removing " << *i << dendl;
      peer_log_requested.erase(i++);
    } else {
      ++i;
    }
  }

  // 缺失列表查询单独跟踪，也要允许来源重新上线后再查。
  for (auto i = peer_missing_requested.begin();
       i != peer_missing_requested.end();) {
    if (!osdmap->is_up(i->osd)) {
      psdout(10) << "peer_missing_requested removing " << *i << dendl;
      peer_missing_requested.erase(i++);
    } else {
      ++i;
    }
  }
}

// 合并对端历史，并把旧区间的读权限上界换算到本地时钟。
void PeeringState::update_history(const pg_history_t& new_history)
{
  auto mnow = pl->get_mnow();
  // 先按同一时刻刷新本地剩余时长，再与对端历史比较。
  info.history.refresh_prior_readable_until_ub(mnow, prior_readable_until_ub);
  if (info.history.merge(new_history)) {
    psdout(20) << "advanced history from " << new_history << dendl;
    // 历史推进后将摘要纳入下一次写入。
    dirty_info = true;
    // 本区间已达到 clean 时，更早区间不再参与历史追溯。
    if (info.history.last_epoch_clean >= info.history.same_interval_since) {
      psdout(20) << "clearing past_intervals" << dendl;
      past_intervals.clear();
      // 历史区间另行持久化，清空也要标脏。
      dirty_big_info = true;
    }
    // 将合并后的旧读权限重新还原成本地单调时间上界。
    prior_readable_until_ub = info.history.get_prior_readable_until_ub(mnow);
    if (prior_readable_until_ub != ceph::signedspan::zero()) {
      dout(20) << "prior_readable_until_ub " << prior_readable_until_ub
	       << " (mnow " << mnow << " + "
	       << info.history.prior_readable_until_ub << ")" << dendl;
    }
  }
}

// 取所有回填目标中最靠前的对象边界，无目标时返回最大哨兵。
hobject_t PeeringState::earliest_backfill() const
{
  hobject_t e = hobject_t::get_max();
  for (const pg_shard_t& bt : get_backfill_targets()) {
    const pg_info_t &pi = get_peer_info(bt);
    e = std::min(pi.last_backfill, e);
  }
  return e;
}

// 向在线的多余副本发删除请求，并撤销本地对这些来源的跟踪。
void PeeringState::purge_strays()
{
  // 预合并阶段仍可能用到这些副本，暂缓清理。
  if (is_premerge()) {
    psdout(10) << "purge_strays " << stray_set << " but premerge, doing nothing"
	       << dendl;
    return;
  }
  if (cct->_conf.get_val<bool>("osd_debug_no_purge_strays")) {
    return;
  }
  psdout(10) << "purge_strays " << stray_set << dendl;

  bool removed = false;
  for (auto p = stray_set.begin(); p != stray_set.end(); ++p) {
    // 任何仍参与服务、恢复或回填的分片都不能删除。
    ceph_assert(!is_acting_recovery_backfill(*p));
    if (get_osdmap()->is_up(p->osd)) {
      psdout(10) << "sending PGRemove to osd." << *p << dendl;
      vector<spg_t> to_remove;
      // 删除精确到目标分片，携带当前地图版本。
      to_remove.push_back(spg_t(info.pgid.pgid, p->shard));
      auto m = TOPNSPC::make_message<MOSDPGRemove>(
	get_osdmap_epoch(),
	to_remove);
      pl->send_cluster_message(p->osd, std::move(m), get_osdmap_epoch());
    } else {
      psdout(10) << "not sending PGRemove to down osd." << *p << dendl;
    }
    // 即使对端离线无法发信，也从本地主副本视图移除。
    peer_missing.erase(*p);
    peer_info.erase(*p);
    // 同步去掉对象位置索引中的旧来源，避免恢复继续选中它。
    missing_loc.remove_stray_recovery_sources(*p);
    // 记录已清理目标，不以此推断远端删除已经完成。
    peer_purged.insert(*p);
    removed = true;
  }

  // if we removed anyone, update peers (which include peer_info)
  // 只有成员确实减少时才重算心跳集合。
  if (removed)
    update_heartbeat_peers();

  stray_set.clear();

  // clear _requested maps; we may have to peer() again if we discover
  // (more) stray content
  // 清理后不再等待此前发出的日志和缺失查询。
  peer_log_requested.clear();
  peer_missing_requested.clear();
}

void PeeringState::query_unfound(Formatter *f, string state)
{
  psdout(20) << "Enter PeeringState common QueryUnfound" << dendl;
  {
    f->dump_string("state", state);
    f->dump_bool("available_might_have_unfound", true);
    f->open_array_section("might_have_unfound");
    for (auto p = might_have_unfound.begin();
	 p != might_have_unfound.end();
	 ++p) {
      if (peer_missing.count(*p)) {
	; // Ignore already probed OSDs
      } else {
        f->open_object_section("osd");
        f->dump_stream("osd") << *p;
	if (peer_missing_requested.count(*p)) {
	  f->dump_string("status", "querying");
        } else if (!get_osdmap()->is_up(p->osd)) {
	  f->dump_string("status", "osd is down");
        } else {
	  f->dump_string("status", "not queried");
        }
        f->close_section();
      }
    }
    f->close_section();
  }
  psdout(20) << "Exit PeeringState common QueryUnfound" << dendl;
  return;
}

// 用部分写完成区间补齐跳过写入的分片版本。
void PeeringState::apply_pwlc(const std::pair<eversion_t, eversion_t> pwlc,
			      const pg_shard_t &shard,
			      pg_info_t &info,
			      pg_log_t *log1,
			      PGLog *log2)
{
  // Check if last_complete and last_update can be advanced based on
  // knowledge of partial_writes
  const auto & [fromversion, toversion] = pwlc;
  // 只向前推进，且区间起点必须接得上本分片的进度。
  if (toversion > info.last_update) {
    if (fromversion <= info.last_update) {
      // 只有原先没有未补齐版本时才能同步推进完整水位。
      if (info.last_complete == info.last_update) {
	psdout(10) << "osd." << shard << " has last_complete"
		   << "=last_update " << info.last_update
		   << " pwlc can advance both to " << toversion
		   << dendl;
	info.last_complete = toversion;
      } else {
	psdout(10) << "osd." << shard << " has last_complete "
		   << info.last_complete << " and last_update "
		   << info.last_update
		   << " pwlc can advance last_update to " << toversion
		   << dendl;
      }
      // 有缺失时仍可推进更新水位，原完整水位保持不变。
      info.last_update = toversion;
      // 按调用方提供的日志表示同步抬高日志头，避免版本倒退。
      if (log1 && toversion > log1->head) {
	log1->head = toversion;
      }
      if (log2 && toversion > log2->get_head()) {
	log2->set_head(toversion);
      }
    // 区间起点晚于本地更新水位时中间仍有缺口，不能跳过。
    } else {
      psdout(10) << "osd." << shard << " has last_complete "
		 << info.last_complete << " and last_update "
		 << info.last_update
		 << " cannot apply pwlc from " << fromversion
		 << " to " << toversion
		 << dendl;
    }
  }
}

// 汇合各分片的部分写完成范围，修正本地和已知对端进度。
void PeeringState::update_peer_info(const pg_shard_t &from,
				    const pg_info_t &oinfo)
{
  // Merge pwlc information from another shard into
  // info.partial_writes_last_complete keeping the newest
  // updates. Ignore pwlc from nonprimary shards.
  // 只采纳允许担任主角色的分片提供的非空记录。
  if (!oinfo.partial_writes_last_complete.empty()&&
      !pool.info.is_nonprimary_shard(from.shard)) {
    bool updated = false;
    // oinfo includes partial_writes_last_complete data.
    // Merge this with our copy keeping the most up to date versions
    for (const auto & [shard, versionrange] :
	   oinfo.partial_writes_last_complete) {
      auto & [ofromversion, otoversion] = versionrange;
      if (info.partial_writes_last_complete.contains(shard)) {
	auto & [fromversion, toversion] =
	  info.partial_writes_last_complete[shard];
	// Prefer pwlc with a newer epoch, then pwlc with a newer
	// toversion, then pwlc with an older fromversion.
	// 先比较记录所属代次，同代先选终点更晚的范围，终点相同再选起点更早的范围。
	bool newer_epoch = (oinfo.partial_writes_last_complete_epoch >
			    info.partial_writes_last_complete_epoch);
	bool same_epoch = (oinfo.partial_writes_last_complete_epoch ==
			    info.partial_writes_last_complete_epoch);
	if (newer_epoch ||
	    (same_epoch && (otoversion > toversion)) ||
	    (same_epoch && (otoversion == toversion) && (ofromversion < fromversion))) {
	  if (!updated) {
	    updated = true;
	    psdout(10) << "osd." << from
		       << " has pwlc=" << oinfo.partial_writes_last_complete
		       << dendl;
	  }
          psdout(10) << "osd." << from << " updating shard " << shard << dendl;
	  info.partial_writes_last_complete[shard] = versionrange;
	}
      // 本地尚无该分片范围时直接补录。
      } else {
	if (!updated) {
	  updated = true;
	  psdout(10) << "osd." << from
		     << " has pwlc=" << oinfo.partial_writes_last_complete
		     << dendl;
	}
        psdout(10) << "osd." << from << " setting shard " << shard << dendl;
	info.partial_writes_last_complete[shard] = versionrange;
      }
    }
    if (updated) {
      // Update last updated epoch
      // 整批有变化才更新代次，旧通告不能让代次倒退。
      info.partial_writes_last_complete_epoch = std::max(
	    info.partial_writes_last_complete_epoch,
	    oinfo.partial_writes_last_complete_epoch);

      psdout(10) << "pwlc=e" << info.partial_writes_last_complete_epoch
		 << ":" << info.partial_writes_last_complete << dendl;
    }
  }
  // Primary shards might need to apply pwlc to non-primary peer_info's
  // 主端用合并后的范围重新评估已经缓存的所有对端。
  if (is_primary()) {
    for (auto & [shard, peer] : peer_info) {
      if (info.partial_writes_last_complete.contains(shard.shard)) {
	apply_pwlc(info.partial_writes_last_complete[shard.shard], shard, peer);
      }
    }
  }
  // Non-primary shards might need to apply pwlc to update info, but never
  // past the primary's last_update
  // 副本先按主端更新水位限制可用范围，避免本地逻辑头越过主端。
  if (!is_primary()) {
    consider_rollback_pwlc(oinfo.last_update);
  }
  // 本地分片也有覆盖范围时，同时校正摘要和 PGLog 的逻辑头。
  if (info.partial_writes_last_complete.contains(pg_whoami.shard)) {
    apply_pwlc(info.partial_writes_last_complete[pg_whoami.shard], pg_whoami,
	       info, &pg_log);
  }
}

// 主端接收有效副本通告，返回是否值得继续推进本轮判断。
bool PeeringState::proc_replica_notify(const pg_shard_t &from, const pg_notify_t &notify)
{
  const pg_info_t &oinfo = notify.info;
  const epoch_t send_epoch = notify.epoch_sent;

  auto p = peer_info.find(from);
  // 同一来源的更新水位未变时跳过重复通告。
  if (p != peer_info.end() && p->second.last_update == oinfo.last_update) {
    psdout(10) << " got dup osd." << from << " info "
	       << oinfo << ", identical to ours" << dendl;
    return false;
  }

  // 发送后若经历下线，旧实例的摘要不能代表当前副本。
  if (!get_osdmap()->has_been_up_since(from.osd, send_epoch)) {
    psdout(10) << " got info " << oinfo << " from down osd." << from
	     << " discarding" << dendl;
    return false;
  }

  psdout(10) << " got osd." << from << " " << oinfo << dendl;
  ceph_assert(is_primary());
  // 先缓存原始摘要，再把部分写证据应用到相关分片。
  peer_info[from] = oinfo;
  update_peer_info(from, oinfo);
  // 该来源也可能持有尚未定位的对象。
  might_have_unfound.insert(from);

  // 对端历史可能改变需要追问的过去区间。
  update_history(oinfo.history);

  // stray?
  // 同时落在 up 和 acting 之外才归为多余副本。
  if (!is_up(from) && !is_acting(from)) {
    psdout(10) << " osd." << from << " has stray content: " << oinfo << dendl;
    stray_set.insert(from);
    // 已 clean 时可立即尝试清除迟到的多余副本。
    if (is_clean()) {
      purge_strays();
    }
  }

  // 只有实际参与服务的成员限制本轮共同特性。
  if (is_acting(from)) {
    pg_acting_features &= notify.pg_features;
  }

  // was this a new info?  if so, update peers!
  // 新发现的对端需要加入心跳跟踪。
  if (p == peer_info.end())
    update_heartbeat_peers();

  return true;
}


// 地图标记对端离线时撤销其摘要、缺失集和待答请求。
void PeeringState::remove_down_peer_info(const OSDMapRef &osdmap)
{
  // Remove any downed osds from peer_info
  bool removed = false;
  auto p = peer_info.begin();
  while (p != peer_info.end()) {
    if (!osdmap->is_up(p->first.osd)) {
      psdout(10) << " dropping down osd." << p->first << " info " << p->second << dendl;
      // 先按同一个分片键移除派生状态，再删除摘要并推进迭代器。
      peer_missing.erase(p->first);
      peer_log_requested.erase(p->first);
      peer_missing_requested.erase(p->first);
      peer_info.erase(p++);
      removed = true;
    } else
      ++p;
  }

  // Remove any downed osds from peer_purged so we can re-purge if necessary
  // 清除旧实例的清理标记，允许重新上线后重新识别。
  auto it = peer_purged.begin();
  while (it != peer_purged.end()) {
    if (!osdmap->is_up(it->osd)) {
      psdout(10) << " dropping down osd." << *it << " from peer_purged" << dendl;
      peer_purged.erase(it++);
    } else {
      ++it;
    }
  }

  // if we removed anyone, update peers (which include peer_info)
  if (removed)
    update_heartbeat_peers();

  // 即使摘要集合未变，也要检查独立维护的恢复来源。
  check_recovery_sources(osdmap);
}

// 主端按 OSD 汇总服务成员、目标成员和已知历史副本的心跳对象。
void PeeringState::update_heartbeat_peers()
{
  if (!is_primary())
    return;

  set<int> new_peers;
  for (unsigned i=0; i<acting.size(); i++) {
    // 跳过没有实际 OSD 的占位槽。
    if (acting[i] != CRUSH_ITEM_NONE)
      new_peers.insert(acting[i]);
  }
  for (unsigned i=0; i<up.size(); i++) {
    if (up[i] != CRUSH_ITEM_NONE)
      new_peers.insert(up[i]);
  }
  for (auto p = peer_info.begin(); p != peer_info.end(); ++p) {
    new_peers.insert(p->first.osd);
  }
  // 把去重后的成员集合交给监听器替换。
  pl->update_heartbeat_peers(std::move(new_peers));
}

// 把待写摘要、历史和日志交给监听器编入当前事务。
void PeeringState::write_if_dirty(ObjectStore::Transaction& t)
{
  pl->prepare_write(
    info,
    last_written_info,
    past_intervals,
    pg_log,
    dirty_info,
    dirty_big_info,
    // 地图版本是否前进单独传入，供写入路径判断需要更新的元数据。
    last_persisted_osdmap < get_osdmap_epoch(),
    t);
  // 记录已编入事务的快照并清除脏位，持久化完成另由回调确认。
  if (dirty_info || dirty_big_info) {
    last_persisted_osdmap = get_osdmap_epoch();
    last_written_info = info;
    dirty_info = false;
    dirty_big_info = false;
  }
}

// 将相邻地图和新映射作为一次 AdvMap 事件交给当前状态。
void PeeringState::advance_map(
  OSDMapRef osdmap, OSDMapRef lastmap,
  vector<int>& newup, int up_primary,
  vector<int>& newacting, int acting_primary,
  PeeringCtx &rctx)
{
  // 调用方的旧地图必须与本地当前视图一致。
  ceph_assert(lastmap == osdmap_ref);
  psdout(10) << "handle_advance_map "
	    << newup << "/" << newacting
	    << " -- " << up_primary << "/" << acting_primary
	    << dendl;

  // 先安装新地图及池参数，让事件处理者能查询新视图。
  update_osdmap_ref(osdmap);
  pool.update(osdmap);

  AdvMap evt(
    osdmap, lastmap, newup, up_primary,
    newacting, acting_primary);
  // 暂存外层分派标记，事件返回时恢复。
  bool saved_dispatching = dispatching_peering_event;
  dispatching_peering_event = true;
  // 状态机在此同步消费地图事件，产生的写入与消息留在调用方上下文。
  handle_event(evt, &rctx);
  dispatching_peering_event = saved_dispatching;
  // 本轮变更过池参数才通知监听器。
  if (pool.info.last_change == osdmap_ref->get_epoch()) {
    pl->on_pool_change();
  }
  // 保存新读时长和发布版本，供后续事件使用。
  readable_interval = pool.get_readable_interval(cct->_conf);
  last_require_osd_release = osdmap->require_osd_release;
}

// 地图推进到可激活点后派发 ActMap 并汇集持久化工作。
void PeeringState::activate_map(PeeringCtx &rctx)
{
  psdout(10) << dendl;
  ActMap evt;
  bool saved_dispatching = dispatching_peering_event;
  dispatching_peering_event = true;
  handle_event(evt, &rctx);
  dispatching_peering_event = saved_dispatching;
  // 即使没有其他变动，落后超过配置的地图代数也要写回摘要。
  if (osdmap_ref->get_epoch() - last_persisted_osdmap >
    cct->_conf->osd_pg_epoch_persisted_max_stale) {
    psdout(20) << ": Dirtying info: last_persisted is "
	      << last_persisted_osdmap
	      << " while current is " << osdmap_ref->get_epoch() << dendl;
    dirty_info = true;
  } else {
    psdout(20) << ": Not dirtying info: last_persisted is "
	      << last_persisted_osdmap
	      << " while current is " << osdmap_ref->get_epoch() << dendl;
  }
  // 将激活地图引出的修改也编入当前事务。
  write_if_dirty(rctx.transaction);

  // 仅有新增封禁条目时复查观察者。
  if (get_osdmap()->check_new_blocklist_entries()) {
    pl->check_blocklisted_watchers();
  }
}

// 以当前地图代次标记重置边界，并隔离旧写入与新消息。
void PeeringState::set_last_peering_reset()
{
  psdout(20) << "set_last_peering_reset " << get_osdmap_epoch() << dendl;
  // 同一代重复重置不再启动第二次刷盘。
  if (last_peering_reset != get_osdmap_epoch()) {
    // 经典 PG 在入队和分派时都核对发送与请求代次，任一早于重置边界就丢弃。
    last_peering_reset = get_osdmap_epoch();
    psdout(10) << "Clearing blocked outgoing recovery messages" << dendl;
    // 旧缓冲随旧轮次作废，不能交给新轮次的完成事件发送。
    clear_blocked_outgoing();
    // 经典 PG 仅在仍需等待提交时阻塞消息，Crimson 总是等空事务完成后投递 IntervalFlush。
    if (!pl->try_flush_or_schedule_async()) {
      psdout(10) << "Beginning to block outgoing recovery messages" << dendl;
      begin_block_outgoing();
    } else {
      psdout(10) << "Not blocking outgoing recovery messages" << dendl;
    }
  }
}

// 每次完成抵消一次 start_flush，计数归零才通知监听器。
void PeeringState::complete_flush()
{
  // 经典 PG 的应用和提交回调都释放引用后，最后一方持 PG 锁复核区间才到这里。
  flushes_in_progress--;
  if (flushes_in_progress == 0) {
    // 经典 PG 重新排队等刷盘的请求，Crimson 在提交回调中减计数，on_flushed 为空。
    pl->on_flushed();
  }
}

// 记录池新进入满状态的地图代次。
void PeeringState::check_full_transition(OSDMapRef lastmap, OSDMapRef osdmap)
{
  const pg_pool_t *pi = osdmap->get_pg_pool(info.pgid.pool());
  if (!pi) {
    return; // pool deleted
  }
  bool changed = false;
  if (pi->has_flag(pg_pool_t::FLAG_FULL)) {
    const pg_pool_t *opi = lastmap->get_pg_pool(info.pgid.pool());
    // 持续为满时保留首次进入的代次。
    if (!opi || !opi->has_flag(pg_pool_t::FLAG_FULL)) {
      psdout(10) << " pool was marked full in " << osdmap->get_epoch() << dendl;
      changed = true;
    }
  }
  if (changed) {
    info.history.last_epoch_marked_full = osdmap->get_epoch();
    dirty_info = true;
  }
}

// 比较映射和地图语义，判断当前配对结果能否沿用。
bool PeeringState::should_restart_peering(
  int newupprimary,
  int newactingprimary,
  const vector<int>& newup,
  const vector<int>& newacting,
  OSDMapRef lastmap,
  OSDMapRef osdmap)
{
  if (PastIntervals::is_new_interval(
	primary.osd,
	newactingprimary,
	acting,
	newacting,
	up_primary.osd,
	newupprimary,
	up,
	newup,
	osdmap.get(),
	lastmap.get(),
	info.pgid.pgid)) {
    psdout(20) << "new interval newup " << newup
	       << " newacting " << newacting << dendl;
    return true;
  }
  // 即使成员向量不变，本 OSD 重新上线也必须重新配对。
  if (!lastmap->is_up(pg_whoami.osd) && osdmap->is_up(pg_whoami.osd)) {
    psdout(10) << "osd transitioned from down -> up"
	       << dendl;
    return true;
  }
  return false;
}

/* Called before initializing peering during advance_map */
// 切换配对区间时保留旧映射作比较，重建新角色所需的状态。
void PeeringState::start_peering_interval(
  const OSDMapRef lastmap,
  const vector<int>& newup, int new_up_primary,
  const vector<int>& newacting, int new_acting_primary,
  ObjectStore::Transaction &t)
{
  const OSDMapRef osdmap = get_osdmap();

  // 先划定旧事件失效的边界，再改动成员视图。
  set_last_peering_reset();

  vector<int> oldacting, oldup;
  int oldrole = get_role();

  // 旧主端的合并就绪结论不能跨区间复用。
  if (is_primary()) {
    pl->clear_ready_to_merge();
  }


  pg_shard_t old_acting_primary = get_primary();
  pg_shard_t old_up_primary = up_primary;
  bool was_old_primary = is_primary();
  bool was_old_nonprimary = is_nonprimary();

  // 换出旧向量供历史计算，新集合按分片重新编号。
  acting.swap(oldacting);
  up.swap(oldup);
  init_primary_up_acting(
    newup,
    newacting,
    new_up_primary,
    new_acting_primary);

  // 成员或主端变化才刷新统计中的映射代次。
  if (info.stats.up != up ||
      info.stats.acting != acting ||
      info.stats.up_primary != new_up_primary ||
      info.stats.acting_primary != new_acting_primary) {
    info.stats.up = up;
    info.stats.up_primary = new_up_primary;
    info.stats.acting = acting;
    info.stats.acting_primary = new_acting_primary;
    info.stats.mapping_epoch = osdmap->get_epoch();
  }

  // 旧映射发布的统计不能再代表本轮。
  pl->clear_publish_stats();

  // This will now be remapped during a backfill in cases
  // that it would not have been before.
  // 目标布局与实际服务布局不同期间标记重映射。
  if (up != acting)
    state_set(PG_STATE_REMAPPED);
  else
    state_clear(PG_STATE_REMAPPED);

  // 从实际服务集合求本地角色，未入选时也要覆盖旧角色。
  int role = osdmap->calc_pg_role(pg_whoami, acting);
  set_role(role);

  // did acting, up, primary|acker change?
  // 没有前图时以当前代次作为区间起点，同时写回两类元数据。
  if (!lastmap) {
    psdout(10) << " no lastmap" << dendl;
    dirty_info = true;
    dirty_big_info = true;
    info.history.same_interval_since = osdmap->get_epoch();
  } else {
    std::stringstream debug;
    ceph_assert(info.history.same_interval_since != 0);
    // 用旧区间起点、最近 clean 记录及可恢复条件判断是否补入历史。
    bool new_interval = PastIntervals::check_new_interval(
      old_acting_primary.osd,
      new_acting_primary,
      oldacting, newacting,
      old_up_primary.osd,
      new_up_primary,
      oldup, newup,
      info.history.same_interval_since,
      info.history.last_epoch_clean,
      osdmap.get(),
      lastmap.get(),
      info.pgid.pgid,
      missing_loc.get_recoverable_predicate(),
      &past_intervals,
      &debug);
    psdout(10) << ": check_new_interval output: "
	       << debug.str() << dendl;
    if (new_interval) {
      // 到达集群地图裁剪下界且此前尚未确认本轮 clean 时丢弃更早区间。
      if (osdmap->get_epoch() == pl->cluster_osdmap_trim_lower_bound() &&
	  info.history.last_epoch_clean < osdmap->get_epoch()) {
	psdout(10) << " map gap, clearing past_intervals and faking" << dendl;
	// our information is incomplete and useless; someone else was clean
	// after everything we know if osdmaps were trimmed.
	past_intervals.clear();
      } else {
	psdout(10) << " noting past " << past_intervals << dendl;
      }
      // 新区间的历史边界和区间集合必须一起写回。
      dirty_info = true;
      dirty_big_info = true;
      info.history.same_interval_since = osdmap->get_epoch();
      // 池仍存在才比较新旧 PG 数量，记录本 PG 实际发生的分裂。
      if (osdmap->have_pg_pool(info.pgid.pgid.pool()) &&
	  info.pgid.pgid.is_split(lastmap->get_pg_num(info.pgid.pgid.pool()),
				  osdmap->get_pg_num(info.pgid.pgid.pool()),
				  nullptr)) {
	info.history.last_epoch_split = osdmap->get_epoch();
      }
    }
  }

  // 目标集合的稳定时间与实际主端的稳定时间分别维护。
  if (old_up_primary != up_primary ||
      oldup != up) {
    info.history.same_up_since = osdmap->get_epoch();
  }
  // this comparison includes primary rank via pg_shard_t
  if (old_acting_primary != get_primary()) {
    info.history.same_primary_since = osdmap->get_epoch();
  }

  // 按新成员重算能力、删除语义和租约边界。
  on_new_interval();

  psdout(1) << "up " << oldup << " -> " << up
	    << ", acting " << oldacting << " -> " << acting
	    << ", acting_primary " << old_acting_primary << " -> "
	    << new_acting_primary
	    << ", up_primary " << old_up_primary << " -> " << new_up_primary
	    << ", role " << oldrole << " -> " << role
	    << ", features acting " << acting_features
	    << " upacting " << upacting_features
	    << dendl;

  // deactivate.
  // 撤销上一区间的服务资格和后台任务状态。
  state_clear(PG_STATE_ACTIVE);
  state_clear(PG_STATE_PEERED);
  state_clear(PG_STATE_PREMERGE);
  state_clear(PG_STATE_DOWN);
  state_clear(PG_STATE_RECOVERY_WAIT);
  state_clear(PG_STATE_RECOVERY_TOOFULL);
  state_clear(PG_STATE_RECOVERING);
  state_clear(PG_STATE_MIGRATION_WAIT);
  state_clear(PG_STATE_MIGRATION_TOOFULL);
  state_clear(PG_STATE_MIGRATING);

  // 已清理名单与恢复参与者只在原映射下有效。
  peer_purged.clear();
  acting_recovery_backfill.clear();
  acting_recovery_backfill_shard_id_set.clear();

  // reset primary/replica state?
  // 角色交接时撤回旧映射下尚未兑现的临时布局请求。
  if (was_old_primary || is_primary()) {
    pl->clear_want_pg_temp();
  } else if (was_old_nonprimary || is_nonprimary()) {
    pl->clear_want_pg_temp();
  }

  // 清空旧主端视图后由监听器在同一事务中处理区间切换。
  clear_primary_state();

  pl->on_change(t);

  ceph_assert(!deleting);

  // should we tell the primary we are here?
  // 非主分片需要向本轮主端重新通告。
  send_notify = !is_primary();

  // 角色序号或主端身份改变都要通知上层。
  if (role != oldrole ||
      was_old_primary != is_primary()) {
    // did primary change?
    // 主端身份切换时需要重新证明 clean。
    if (was_old_primary != is_primary()) {
      state_clear(PG_STATE_CLEAN);
    }

    pl->on_role_change();
  } else {
    // no role change.
    // did primary change?
    if (get_primary() != old_acting_primary) {
      psdout(10) << oldacting << " -> " << acting
	       << ", acting primary "
	       << old_acting_primary << " -> " << get_primary()
	       << dendl;
    } else {
      // primary is the same.
      // 留任主端也不能凭旧成员的完成情况认定新集合已同步。
      if (is_primary()) {
	// i am (still) primary. but my replica set changed.
	state_clear(PG_STATE_CLEAN);

	psdout(10) << oldacting << " -> " << acting
		 << ", replicas changed" << dendl;
      }
    }
  }

  // 实际集合为空时由目标主端请求清除临时映射。
  if (acting.empty() && !up.empty() && up_primary == pg_whoami) {
    psdout(10) << " acting empty, but i am up[0], clearing pg_temp" << dendl;
    pl->queue_want_pg_temp(acting);
  }
}

// 重新建立仅对本区间成员有效的能力和读租约状态。
void PeeringState::on_new_interval()
{
  dout(20) << dendl;
  const OSDMapRef osdmap = get_osdmap();

  // initialize features
  // 分开计算 acting 交集与 up、acting 联合范围内的交集。
  acting_features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  upacting_features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  pg_acting_features = local_pg_acting_features;
  for (auto p = acting.begin(); p != acting.end(); ++p) {
    if (*p == CRUSH_ITEM_NONE)
      continue;
    uint64_t f = osdmap->get_xinfo(*p).features;
    acting_features &= f;
    upacting_features &= f;
  }
  // 目标集合中尚未服务的成员也限制联合能力。
  for (auto p = up.begin(); p != up.end(); ++p) {
    if (*p == CRUSH_ITEM_NONE)
      continue;
    upacting_features &= osdmap->get_xinfo(*p).features;
  }
  psdout(20) << "upacting_features 0x" << std::hex
	     << upacting_features << std::dec
	     << " from " << acting << "+" << up << dendl;

  psdout(20) << "checking missing set deletes flag. missing = "
	     << get_pg_log().get_missing() << dendl;

  // 删除延后到恢复时，缺失集必须重建以包含删除记录。
  if (!pg_log.get_missing().may_include_deletes &&
      !perform_deletes_during_peering()) {
    pl->rebuild_missing_set_with_deletes(pg_log);
  }
  ceph_assert(
    pg_log.get_missing().may_include_deletes ==
    !perform_deletes_during_peering());

  // 换用新成员的心跳时钟估计。
  init_hb_stamps();

  // update lease bounds for a new interval
  auto mnow = pl->get_mnow();
  // 保留旧租约最晚可能失效的时刻，防止新主端过早允许冲突访问。
  prior_readable_until_ub = std::max(prior_readable_until_ub,
				     readable_until_ub);
  prior_readable_until_ub = info.history.refresh_prior_readable_until_ub(
    mnow, prior_readable_until_ub);
  psdout(10) << "prior_readable_until_ub "
	     << prior_readable_until_ub << " (mnow " << mnow << " + "
	     << info.history.prior_readable_until_ub << ")" << dendl;
  // 待后续构造历史集合时再确定哪些离线成员可能仍能读。
  prior_readable_down_osds.clear(); // we populate this when we build the priorset

  // 清零本轮各方向的读期限，不能沿用旧确认。
  readable_until =
    readable_until_ub =
    readable_until_ub_sent =
    readable_until_ub_from_primary = ceph::signedspan::zero();

  acting_readable_until_ub.clear();
  // 只有主端需要逐 acting 槽位收集上界。
  if (is_primary()) {
    acting_readable_until_ub.resize(acting.size(), ceph::signedspan::zero());
  }

  pl->on_new_interval();
}

// 从有序映射生成分片集合，同时定位目标主端和实际主端。
void PeeringState::init_primary_up_acting(
  const vector<int> &newup,
  const vector<int> &newacting,
  int new_up_primary,
  int new_acting_primary)
{
  actingset.clear();
  acting = newacting;
  for (uint8_t i = 0; i < acting.size(); ++i) {
    // 空槽不入集合，但后续纠删码分片仍使用原槽号。
    if (acting[i] != CRUSH_ITEM_NONE)
      actingset.insert(
	pg_shard_t(
	  acting[i],
	  pool.info.is_erasure() ? shard_id_t(i) : shard_id_t::NO_SHARD));
  }
  // 独立保留目标集合，允许与临时服务布局不同。
  upset.clear();
  up = newup;
  for (uint8_t i = 0; i < up.size(); ++i) {
    if (up[i] != CRUSH_ITEM_NONE)
      upset.insert(
	pg_shard_t(
	  up[i],
	  pool.info.is_erasure() ? shard_id_t(i) : shard_id_t::NO_SHARD));
  }
  // 复制池用 OSD 即可标识副本，无需分片下标。
  if (!pool.info.is_erasure()) {
    // replicated
    up_primary = pg_shard_t(new_up_primary, shard_id_t::NO_SHARD);
    primary = pg_shard_t(new_acting_primary, shard_id_t::NO_SHARD);
  } else {
    // erasure
    up_primary = pg_shard_t();
    primary = pg_shard_t();
    // 纠删码池从目标向量反查主端的分片号。
    for (uint8_t i = 0; i < up.size(); ++i) {
      if (up[i] == new_up_primary) {
	up_primary = pg_shard_t(up[i], shard_id_t(i));
	break;
      }
    }
    // Calcuating the shard of the acting_primary is tricky because in
    // error conditions the same osd can be in multiple positions in
    // the acting_set. Use pgtemp ordering (which places shards which
    // can become the primary first) to match the code in
    // OSDMap::_get_temp_osds
    const OSDMapRef osdmap = get_osdmap();
    bool has_pgtemp = osdmap->has_pgtemp(spgid.pgid);
    std::vector<int> pg_temp = acting;
    // 有临时布局时先按主端优先的排列查找。
    if (has_pgtemp) {
      pg_temp = osdmap->pgtemp_primaryfirst(pool.info, acting);
    }
    for (uint8_t i = 0; i < acting.size(); ++i) {
      if (pg_temp[i] == new_acting_primary) {
	if (has_pgtemp) {
	  primary = pg_shard_t(new_acting_primary,
			       // 将找到的位置映回原编码槽位，避免把排列位置当分片号。
			       osdmap->pgtemp_undo_primaryfirst(
				 pool.info, spgid.pgid, shard_id_t(i)));
	} else {
	  primary = pg_shard_t(new_acting_primary, shard_id_t(i));
	}
	break;
      }
    }
    ceph_assert(up_primary.osd == new_up_primary);
    ceph_assert(primary.osd == new_acting_primary);
  }
}

// 按角色选取用于租约时钟换算的心跳记录。
void PeeringState::init_hb_stamps()
{
  if (is_primary()) {
    // we care about all other osds in the acting set
    hb_stamps.resize(acting.size() - 1);
    unsigned i = 0;
    for (auto p : acting) {
      // 主端只收集有效的远端成员，末尾按实际数量收缩。
      if (p == CRUSH_ITEM_NONE || p == get_primary().osd) {
	continue;
      }
      hb_stamps[i++] = pl->get_hb_stamps(p);
    }
    hb_stamps.resize(i);
  } else if (is_nonprimary()) {
    // we care about just the primary
    // 服务副本只需跟踪主端，其他角色释放全部记录。
    hb_stamps.resize(1);
    hb_stamps[0] = pl->get_hb_stamps(get_primary().osd);
  } else {
    hb_stamps.clear();
  }
  dout(10) << "now " << hb_stamps << dendl;
}


// 清除异步恢复和回填选择，包括派生的分片索引。
void PeeringState::clear_recovery_state()
{
  async_recovery_targets.clear();
  backfill_targets.clear();
  backfill_target_shard_id_set.clear();
  usable_backfill_targets.clear();
}

// 撤销本轮主端收集的副本证据及据此计算的进度。
void PeeringState::clear_primary_state()
{
  psdout(10) << "clear_primary_state" << dendl;

  // clear peering state
  stray_set.clear();
  peer_log_requested.clear();
  peer_missing_requested.clear();
  peer_info.clear();
  peer_bytes.clear();
  peer_missing.clear();
  // 旧成员的落盘水位和激活确认不能计入下一轮。
  peer_last_complete_ondisk.clear();
  peer_activated.clear();
  // the next activation shares our full info (history included) anyway
  rebuild_stats_unshared = false;
  // 重新收齐落盘证据之前不能沿用原日志裁剪点。
  min_last_complete_ondisk = eversion_t();
  pg_trim_to = eversion_t();
  might_have_unfound.clear();
  need_up_thru = false;
  missing_loc.clear();
  // 保留日志内容，只重置恢复扫描进度。
  pg_log.reset_recovery_pointers();

  clear_recovery_state();

  // 新区间重新确定已提交版本，避免副本读沿用旧写入边界。
  pg_committed_to = eversion_t();
  missing_loc.clear();
  // 同步清理监听器持有的主端任务。
  pl->clear_primary_state();
}

/// return [start,end) bounds for required past_intervals
// 求必须覆盖的历史半开区间，终点不包含当前区间。
static pair<epoch_t, epoch_t> get_required_past_interval_bounds(
  const pg_info_t &info,
  epoch_t oldest_map) {
  // 从最近 clean 或建池时开始，最早只追到可用地图下界。
  epoch_t start = std::max(
    info.history.last_epoch_clean ? info.history.last_epoch_clean :
    info.history.epoch_pool_created,
    oldest_map);
  epoch_t end = std::max(
    info.history.same_interval_since,
    info.history.epoch_pool_created);
  return make_pair(start, end);
}


// 检查历史覆盖是否足以构造本轮需要询问的集合。
void PeeringState::check_past_interval_bounds() const
{
  // See: https://tracker.ceph.com/issues/64002
  if (cct->_conf.get_val<bool>("osd_skip_check_past_interval_bounds")) {
    return;
  }
  // cluster_osdmap_trim_lower_bound gives us a bound on needed
  // intervals, see doc/dev/osd_internals/past_intervals.rst
  auto oldest_epoch = pl->cluster_osdmap_trim_lower_bound();
  auto rpib = get_required_past_interval_bounds(
    info,
    oldest_epoch);
  // 起点不早于终点时无需额外历史。
  if (rpib.first >= rpib.second) {
    // do not warn if the start bound is dictated by oldest_map; the
    // past intervals are presumably appropriate given the pg info.
    if (!past_intervals.empty() &&
	rpib.first > oldest_epoch) {
      pl->get_clog_error() << info.pgid << " required past_interval bounds are"
			     << " empty [" << rpib << ") but past_intervals is not: "
			     << past_intervals;
      derr << info.pgid << " required past_interval bounds are"
	   << " empty [" << rpib << ") but past_intervals is not: "
	   << past_intervals << dendl;
    }
  } else {
    // 需要历史却没有任何记录时不能继续推导。
    if (past_intervals.empty()) {
      pl->get_clog_error() << info.pgid << " required past_interval bounds are"
			     << " not empty [" << rpib << ") but past_intervals "
			     << past_intervals << " is empty";
      derr << info.pgid << " required past_interval bounds are"
	   << " not empty [" << rpib << ") but past_intervals "
	   << past_intervals << " is empty" << dendl;
      ceph_assert(!past_intervals.empty());
    }

    auto apib = past_intervals.get_bounds();
    // 允许额外保留早期区间，但不能漏掉所需前缀。
    if (apib.first > rpib.first) {
      pl->get_clog_error() << info.pgid << " past_intervals [" << apib
			     << ") start interval does not contain the required"
			     << " bound [" << rpib << ") start";
      derr << info.pgid << " past_intervals [" << apib
	   << ") start interval does not contain the required"
	   << " bound [" << rpib << ") start" << dendl;
      ceph_abort_msg("past_interval start interval mismatch");
    }
    // 历史末端必须精确衔接当前区间。
    if (apib.second != rpib.second) {
      pl->get_clog_error() << info.pgid << " past_interal bound [" << apib
			     << ") end does not match required [" << rpib
			     << ") end";
      derr << info.pgid << " past_interal bound [" << apib
	   << ") end does not match required [" << rpib
	   << ") end" << dendl;
      ceph_abort_msg("past_interval end mismatch");
    }
  }
}

// 将池优先级平移为非负偏移，再限制到调用方指定的上界。
int PeeringState::clamp_recovery_priority(int priority, int pool_recovery_priority, int max)
{
  static_assert(OSD_RECOVERY_PRIORITY_MIN < OSD_RECOVERY_PRIORITY_MAX, "Invalid priority range");
  static_assert(OSD_RECOVERY_PRIORITY_MIN >= 0, "Priority range must match unsigned type");

  ceph_assert(max <= OSD_RECOVERY_PRIORITY_MAX);

  // User can't set this too high anymore, but might be a legacy value
  // 先限制池选项，防止越界值影响档位计算。
  if (pool_recovery_priority > OSD_POOL_PRIORITY_MAX)
    pool_recovery_priority = OSD_POOL_PRIORITY_MAX;
  if (pool_recovery_priority < OSD_POOL_PRIORITY_MIN)
    pool_recovery_priority = OSD_POOL_PRIORITY_MIN;
  // Shift range from min to max to 0 to max - min
  pool_recovery_priority += (0 - OSD_POOL_PRIORITY_MIN);
  ceph_assert(pool_recovery_priority >= 0 && pool_recovery_priority <= (OSD_POOL_PRIORITY_MAX - OSD_POOL_PRIORITY_MIN));

  // 把非负偏移叠加到按降级程度计算出的基础分值。
  priority += pool_recovery_priority;

  // Clamp to valid range
  return std::clamp<int>(priority, OSD_RECOVERY_PRIORITY_MIN, max);
}

// 降级时按无缺失成员距最低服务要求的差额提高恢复优先级。
unsigned PeeringState::get_recovery_priority()
{
  // a higher value -> a higher priority
  int ret = OSD_RECOVERY_PRIORITY_BASE;
  int base = ret;

  // 强制恢复直接取专用值，跳过普通池偏移。
  if (state & PG_STATE_FORCED_RECOVERY) {
    ret = OSD_RECOVERY_PRIORITY_FORCED;
  } else {
    // XXX: This priority boost isn't so much about inactive, but about data-at-risk
    if (is_degraded()) {
      vector<int> avail_osds;
      // 降级时只把无需补数据的成员计入可用集合。
      for (auto& s : info.stats.avail_no_missing) {
        avail_osds.push_back(s.osd);
      }
      if (unsigned below = get_osdmap()->num_acting_below_min_size(
            pool.info, avail_osds)) {
        // 离最低要求越远，同档内优先级越高。
        base = OSD_RECOVERY_INACTIVE_PRIORITY_BASE;
        // inactive: no. of replicas < min_size, highest priority since it blocks IO
        ret = base + below;
      }
    }

    int64_t pool_recovery_priority = 0;
    pool.info.opts.get(pool_opts_t::RECOVERY_PRIORITY, &pool_recovery_priority);

    ret = clamp_recovery_priority(ret, pool_recovery_priority, get_max_prio_for_base(base));
  }
  psdout(20) << "recovery priority is " << ret << dendl;
  return static_cast<unsigned>(ret);
}

// 按服务不足、成员短缺和数据降级依次选择回填档位。
unsigned PeeringState::get_backfill_priority()
{
  // a higher value -> a higher priority
  int ret = OSD_BACKFILL_PRIORITY_BASE;
  int base = ret;

  if (state & PG_STATE_FORCED_BACKFILL) {
    ret = OSD_BACKFILL_PRIORITY_FORCED;
  } else {
    // 回填按实际 acting 评估能否达到最低服务要求。
    if (unsigned below = get_osdmap()->num_acting_below_min_size(
          pool.info, acting)) {
      base = OSD_BACKFILL_INACTIVE_PRIORITY_BASE;
      // inactive: no. of replicas < min_size, highest priority since it blocks IO
      ret = base + below;

    // 可服务但数量不足时按缺少的成员数加权。
    } else if (is_undersized()) {
      // undersized: OSD_BACKFILL_DEGRADED_PRIORITY_BASE + num missing replicas
      ceph_assert(pool.info.size > actingset.size());
      base = OSD_BACKFILL_DEGRADED_PRIORITY_BASE;
      ret = base + (pool.info.size - actingset.size());

    // 成员齐全仍可能有对象降级。
    } else if (is_degraded()) {
      // degraded: baseline degraded
      base = ret = OSD_BACKFILL_DEGRADED_PRIORITY_BASE;
    }

    // Adjust with pool's recovery priority
    int64_t pool_recovery_priority = 0;
    pool.info.opts.get(pool_opts_t::RECOVERY_PRIORITY, &pool_recovery_priority);

    ret = clamp_recovery_priority(ret, pool_recovery_priority, get_max_prio_for_base(base));
  }

  psdout(20) << "backfill priority is " << ret << dendl;
  return static_cast<unsigned>(ret);
}

// 池迁移使用独立低优先级档，池偏移不能越过回填起点。
unsigned PeeringState::get_pool_migration_priority()
{
  // a higher value -> a higher priority
  int ret = OSD_POOL_MIGRATION_PRIORITY_BASE;
  int base = ret;

  int64_t pool_recovery_priority = 0;
  pool.info.opts.get(pool_opts_t::RECOVERY_PRIORITY, &pool_recovery_priority);

  ret = clamp_recovery_priority(ret, pool_recovery_priority, get_max_prio_for_base(base));

  psdout(20) << "pool migration priority is " << ret << dendl;
  return static_cast<unsigned>(ret);
}

// 本地空间越紧张，删除 PG 释放空间的调度优先级越高。
unsigned PeeringState::get_delete_priority()
{
  auto state = get_osdmap()->get_state(pg_whoami.osd);
  if (state & (CEPH_OSD_BACKFILLFULL |
               CEPH_OSD_FULL)) {
    return OSD_DELETE_PRIORITY_FULL;
  } else if (state & CEPH_OSD_NEARFULL) {
    return OSD_DELETE_PRIORITY_FULLISH;
  } else {
    return OSD_DELETE_PRIORITY_NORMAL;
  }
}

// 仅当强制恢复标志实际改变时返回真并调整本地排队优先级。
bool PeeringState::set_force_recovery(bool b)
{
  bool did = false;
  if (b) {
    // 已降级、等待恢复或正在恢复才接受新的强制请求。
    if (!(state & PG_STATE_FORCED_RECOVERY) &&
	(state & (PG_STATE_DEGRADED |
		  PG_STATE_RECOVERY_WAIT |
		  PG_STATE_RECOVERING))) {
      psdout(20) << "set" << dendl;
      state_set(PG_STATE_FORCED_RECOVERY);
      pl->publish_stats_to_osd();
      did = true;
    }
  // 取消只要求原标志存在，无需仍处于降级状态。
  } else if (state & PG_STATE_FORCED_RECOVERY) {
    psdout(20) << "clear" << dendl;
    state_clear(PG_STATE_FORCED_RECOVERY);
    pl->publish_stats_to_osd();
    did = true;
  }
  if (did) {
    psdout(20) << "state " << get_current_state()
	     << dendl;
    pl->update_local_background_io_priority(get_recovery_priority());
  }
  return did;
}

// 切换强制回填标志，并将变更同时反映到统计与后台调度。
bool PeeringState::set_force_backfill(bool b)
{
  bool did = false;
  if (b) {
    // 没有降级或回填任务时不预设强制标志。
    if (!(state & PG_STATE_FORCED_BACKFILL) &&
	(state & (PG_STATE_DEGRADED |
		  PG_STATE_BACKFILL_WAIT |
		  PG_STATE_BACKFILLING))) {
      psdout(10) << "set" << dendl;
      state_set(PG_STATE_FORCED_BACKFILL);
      pl->publish_stats_to_osd();
      did = true;
    }
  } else if (state & PG_STATE_FORCED_BACKFILL) {
    psdout(10) << "clear" << dendl;
    state_clear(PG_STATE_FORCED_BACKFILL);
    pl->publish_stats_to_osd();
    did = true;
  }
  // 重复设置不触发重新排队。
  if (did) {
    psdout(20) << "state " << get_current_state()
	     << dendl;
    pl->update_local_background_io_priority(get_backfill_priority());
  }
  return did;
}

// 以本轮重置代次安排半个租期后的续约。
void PeeringState::schedule_renew_lease()
{
  if (readable_interval <= ceph::signedspan::zero()) {
    // a zero interval would re-arm the renewal timer with no delay,
    // flooding the replicas with MOSDPGLease messages
    // 缓存时长无效时重读配置，仍不大于零就用一秒作为租期，避免立即反复续约。
    readable_interval = pool.get_readable_interval(cct->_conf);
    if (readable_interval <= ceph::signedspan::zero()) {
      readable_interval = std::chrono::seconds(1);
    }
    psdout(0) << "non-positive readable_interval; using "
	      << readable_interval << dendl;
  }
  pl->schedule_renew_lease(
    last_peering_reset,
    readable_interval / 2);
}

// 向除本地外的实际成员逐分片发送当前租约。
void PeeringState::send_lease()
{
  epoch_t epoch = pl->get_osdmap_epoch();
  for (auto peer : actingset) {
    if (peer == pg_whoami) {
      continue;
    }
    pl->send_cluster_message(
      peer.osd,
      TOPNSPC::make_message<MOSDPGLease>(epoch,
		      spg_t(spgid.pgid, peer.shard),
		      get_lease()),
      epoch);
  }
}

// 副本把主端租约换算为本地可读期限和最晚失效上界。
void PeeringState::proc_lease(const pg_lease_t& l)
{
  ceph_assert(HAVE_FEATURE(upacting_features, SERVER_OCTOPUS));
  // 只有正在服务的非主成员接受该租约。
  if (!is_nonprimary()) {
    psdout(20) << "no-op, !nonprimary" << dendl;
    return;
  }
  psdout(10) << l << dendl;
  // 保留主端时钟域内最大的上界供回执使用。
  if (l.readable_until_ub > readable_until_ub_from_primary) {
    // 回给主端的确认仍使用主端时钟，不能直接拿本地换算结果代替。
    readable_until_ub_from_primary = l.readable_until_ub;
  }

  std::optional<ceph::signedspan> peer_clock_delta_lb, peer_clock_delta_ub;
  // 从主端心跳记录取得两端时钟偏差的上下界。
  hb_stamps[0]->get_peer_clock_delta(&peer_clock_delta_lb, &peer_clock_delta_ub);

  ceph::signedspan ru = ceph::signedspan::zero();
  // 缺少偏差上界时不能据此延长安全读窗口。
  if (l.readable_until != ceph::signedspan::zero() &&
      peer_clock_delta_ub) {
    ru = l.readable_until - *peer_clock_delta_ub;
    psdout(20) << " peer_clock_delta_ub " << *peer_clock_delta_ub
	       << " -> ru " << ru << dendl;
  }
  // 迟到租约不能缩短已确认的期限。
  if (ru > readable_until) {
    readable_until = ru;
    psdout(20) << "readable_until now " << readable_until << dendl;
    // NOTE: if we ever decide to block/queue ops on the replica,
    // we'll need to wake them up here.
  }

  ceph::signedspan ruub;
  // 求最晚失效时间时减去时钟偏差下界，避免低估旧读权限的持续时间。
  if (peer_clock_delta_lb) {
    ruub = l.readable_until_ub - *peer_clock_delta_lb;
    psdout(20) << " peer_clock_delta_lb " << *peer_clock_delta_lb
	       << " -> ruub " << ruub << dendl;
  } else {
    // 无下界时保守地从接收时刻再算一个完整租期。
    ruub = pl->get_mnow() + l.interval;
    psdout(20) << " no peer_clock_delta_lb -> ruub " << ruub << dendl;
  }
  if (ruub > readable_until_ub) {
    readable_until_ub = ruub;
    psdout(20) << "readable_until_ub now " << readable_until_ub
	       << dendl;
  }
}

// 主端按发送者所在槽位更新租约确认。
void PeeringState::proc_lease_ack(int from, const pg_lease_ack_t& a)
{
  ceph_assert(HAVE_FEATURE(upacting_features, SERVER_OCTOPUS));
  auto now = pl->get_mnow();
  bool was_min = false;
  for (unsigned i = 0; i < acting.size(); ++i) {
    if (from == acting[i]) {
      // the lease_ack value is based on the primary's clock
      // 只接纳推进上界的回执，记下该槽是否限制了全组期限。
      if (a.readable_until_ub > acting_readable_until_ub[i]) {
	if (acting_readable_until_ub[i] == readable_until) {
	  was_min = true;
	}
	acting_readable_until_ub[i] = a.readable_until_ub;
	break;
      }
    }
  }
  // 原最小值可能改变时才重新扫描所有成员。
  if (was_min) {
    auto old_ru = readable_until;
    // 其他成员可能仍卡在旧最小值，所以不能直接采用本次回执值。
    recalc_readable_until();
    // 旧窗口已经到期时通知上层重新检查等待读取的请求。
    if (now >= old_ru) {
      pl->recheck_readable();
    }
  }
}

// 在本地单调时钟上续约并安排下一次事件。
void PeeringState::proc_renew_lease()
{
  ceph_assert(HAVE_FEATURE(upacting_features, SERVER_OCTOPUS));
  renew_lease(pl->get_mnow());
  // 单成员无需等远端确认，可直接复查可读性。
  if (actingset.size() > 1) {
    send_lease();
  } else {
    pl->recheck_readable();
  }
  schedule_renew_lease();
}

// 主端取发送上界和所有有效远端确认的最小值。
void PeeringState::recalc_readable_until()
{
  ceph_assert(is_primary());
  ceph::signedspan min = readable_until_ub_sent;
  for (unsigned i = 0; i < acting.size(); ++i) {
    // 本地和空槽都不会产生远端确认。
    if (acting[i] == pg_whoami.osd || acting[i] == CRUSH_ITEM_NONE) {
      continue;
    }
    dout(20) << "peer osd." << acting[i]
	     << " ruub " << acting_readable_until_ub[i] << dendl;
    if (acting_readable_until_ub[i] < min) {
      min = acting_readable_until_ub[i];
    }
  }
  readable_until = min;
  readable_until_ub = min;
  dout(20) << "readable_until[_ub] " << readable_until
	   << " (sent " << readable_until_ub_sent << ")" << dendl;
}

// 用新地图缩小可能仍持有旧读权限的离线成员集合。
bool PeeringState::check_prior_readable_down_osds(const OSDMapRef& map)
{
  ceph_assert(HAVE_FEATURE(upacting_features, SERVER_OCTOPUS));
  bool changed = false;
  auto p = prior_readable_down_osds.begin();
  while (p != prior_readable_down_osds.end()) {
    // 只有地图判定实例已死亡才能在此提前移除。
    if (map->is_dead(*p)) {
      dout(10) << "prior_readable_down_osds osd." << *p
	       << " is dead as of epoch " << map->get_epoch()
	       << dendl;
      p = prior_readable_down_osds.erase(p);
      changed = true;
    } else {
      ++p;
    }
  }
  // 最后一个风险成员消失时解除旧租约等待并报告变化。
  if (changed && prior_readable_down_osds.empty()) {
    psdout(10) << " empty prior_readable_down_osds, clearing ub" << dendl;
    clear_prior_readable_until_ub();
    return true;
  }
  return false;
}

// 地图确认本 OSD 的存活范围覆盖区间起点后解除等待。
bool PeeringState::adjust_need_up_thru(const OSDMapRef osdmap)
{
  epoch_t up_thru = osdmap->get_up_thru(pg_whoami.osd);
  if (need_up_thru &&
      up_thru >= info.history.same_interval_since) {
    psdout(10) << "adjust_need_up_thru now "
	       << up_thru << ", need_up_thru now false" << dendl;
    need_up_thru = false;
    return true;
  }
  return false;
}

// 从可能有写入的历史区间推导待探测分片和阻塞条件。
PastIntervals::PriorSet PeeringState::build_prior()
{
  if (1) {
    // sanity check
    for (auto it = peer_info.begin(); it != peer_info.end(); ++it) {
      // 构造前应已合并所有已知对端的启动历史。
      ceph_assert(info.history.last_epoch_started >=
		  it->second.history.last_epoch_started);
    }
  }

  const OSDMap &osdmap = *get_osdmap();
  // 启动历史限定追溯范围，实际能否重建由池对应的判据决定。
  PastIntervals::PriorSet prior = past_intervals.get_prior_set(
    pool.info.is_erasure(),
    info.history.last_epoch_started,
    &missing_loc.get_recoverable_predicate(),
    // 按区间起点解释每个历史 OSD 的当前状态。
    [&](epoch_t start, int osd, epoch_t *lost_at) {
      const osd_info_t *pinfo = 0;
      if (osdmap.exists(osd)) {
	pinfo = &osdmap.get_info(osd);
	if (lost_at)
	  *lost_at = pinfo->lost_at;
      }

      if (osdmap.is_up(osd)) {
	return PastIntervals::UP;
      } else if (!pinfo) {
	return PastIntervals::DNE;
      // 丢失声明必须晚于该区间起点才能排除旧数据。
      } else if (pinfo->lost_at > start) {
	return PastIntervals::LOST;
      } else {
	return PastIntervals::DOWN;
      }
    },
    up,
    acting,
    dpp);

  // 历史可恢复性受离线成员阻塞时标记 down。
  if (prior.pg_down) {
    state_set(PG_STATE_DOWN);
  }

  // 地图尚未确认本轮存活时，收齐日志后仍须等待 up_thru。
  if (get_osdmap()->get_up_thru(pg_whoami.osd) <
      info.history.same_interval_since) {
    psdout(10) << "up_thru " << get_osdmap()->get_up_thru(pg_whoami.osd)
	       << " < same_since " << info.history.same_interval_since
	       << ", must notify monitor" << dendl;
    // 清除该等待条件需要后续地图的 up_thru 覆盖当前区间起点。
    need_up_thru = true;
  } else {
    psdout(10) << "up_thru " << get_osdmap()->get_up_thru(pg_whoami.osd)
	       << " >= same_since " << info.history.same_interval_since
	       << ", all is well" << dendl;
    need_up_thru = false;
  }
  // 把待探测对象交给监听器跟踪。
  pl->set_probe_targets(prior.probe);
  return prior;
}

// 主端依次检查自身和恢复参与者是否有已知缺失。
bool PeeringState::needs_recovery() const
{
  ceph_assert(is_primary());

  auto &missing = pg_log.get_missing();

  // 本地缺失直接构成恢复需求。
  if (missing.num_missing()) {
    psdout(10) << "primary has " << missing.num_missing()
	       << " missing" << dendl;
    return true;
  }

  ceph_assert(!acting_recovery_backfill.empty());
  for (const pg_shard_t& peer : acting_recovery_backfill) {
    if (peer == get_primary()) {
      continue;
    }
    auto pm = peer_missing.find(peer);
    // 未取得该对端的缺失表时跳过，不能据此断言它完整。
    if (pm == peer_missing.end()) {
      psdout(10) << "osd." << peer << " doesn't have missing set"
		 << dendl;
      continue;
    }
    if (pm->second.num_missing()) {
      std::ostringstream ss;
      ss << "osd." << peer << " has "
         << pm->second.num_missing() << " missing";

      const auto &items = pm->second.get_items();
      if (!items.empty()) {
        const auto &first = *items.begin();
        const hobject_t &oid = first.first;
        ss << ", first missing oid=" << oid;
      }

      psdout(10) << ss.str() << dendl;
      return true;
    }
  }

  psdout(10) << "is recovered" << dendl;
  return false;
}

// 任一目标尚未扫到对象空间末尾就仍需要回填。
bool PeeringState::needs_backfill() const
{
  ceph_assert(is_primary());

  // We can assume that only possible osds that need backfill
  // are on the backfill_targets vector nodes.
  for (const pg_shard_t& peer : backfill_targets) {
    auto pi = peer_info.find(peer);
    ceph_assert(pi != peer_info.end());
    if (!pi->second.last_backfill.is_max()) {
      psdout(10) << "osd." << peer
		 << " has last_backfill " << pi->second.last_backfill << dendl;
      return true;
    }
  }

  psdout(10) << "does not need backfill" << dendl;
  return false;
}

// 依据池中针对当前 PG 的迁移标记决定是否安排迁移。
bool PeeringState::needs_pool_migration() const
{
  ceph_assert(is_primary());

  bool migrating = pool.info.is_pg_migrating(spgid.pgid);
  if (migrating) {
    psdout(10) << "needs pool migration" << dendl;
  } else {
    psdout(10) << "does not need pool migration" << dendl;
  }
  return migrating;
}

/**
* Returns whether a particular object can be safely read
*/
// 副本检查该对象在已提交水位之后是否有写入。
bool PeeringState::can_serve_read(const hobject_t &hoid)
{
  ceph_assert(!is_primary());
  std::string_view storage_object = "replica";
  if (pool.info.is_erasure()) {
    storage_object = "shard";
  }
  // 只检查目标对象，其他对象的未提交更新不触发此处拒读。
  if (!pg_log.get_log().has_write_since(
      hoid, pg_committed_to)) {
    psdout(20) << "can be safely read on this " << storage_object << dendl;
    return true;
  } else {
    psdout(20) << "can't read object on this " << storage_object << dendl;
    return false;
  }
}

/*
 * Returns true unless there is a non-lost OSD in might_have_unfound.
 */
// 判断所有潜在来源是否都已问过或可排除。
bool PeeringState::all_unfound_are_queried_or_lost(
  const OSDMapRef osdmap) const
{
  ceph_assert(is_primary());

  auto peer = might_have_unfound.begin();
  auto mend = might_have_unfound.end();
  for (; peer != mend; ++peer) {
    // 已取得缺失表的来源无需再等待。
    if (peer_missing.count(*peer))
      continue;
    auto iter = peer_info.find(*peer);
    // 空 PG、不存在的 PG 和已移除的 OSD 均可跳过。
    if (iter != peer_info.end() &&
        (iter->second.is_empty() || iter->second.dne()))
      continue;
    if (!osdmap->exists(peer->osd))
      continue;
    const osd_info_t &osd_info(osdmap->get_info(peer->osd));
    // 丢失声明没有晚于最近上线时，仍须查询这一实例。
    if (osd_info.lost_at <= osd_info.up_from) {
      // If there is even one OSD in might_have_unfound that isn't lost, we
      // still might retrieve our unfound.
      return false;
    }
  }
  psdout(10) << "all_unfound_are_queried_or_lost all of might_have_unfound "
	     << might_have_unfound
	     << " have been queried or are marked lost" << dendl;
  return true;
}


// 先释放本地预留空间，再向主端报告回填因容量不足被拒。
void PeeringState::reject_reservation()
{
  pl->unreserve_recovery_space();
  pl->send_cluster_message(
    primary.osd,
    TOPNSPC::make_message<MBackfillReserve>(
      MBackfillReserve::REJECT_TOOFULL,
      spg_t(info.pgid.pgid, primary.shard),
      get_osdmap_epoch()),
    get_osdmap_epoch());
}

/**
 * calculate_maxlesf_and_minlua
 *
 * Calculate max_last_epoch_started and
 * min_last_update_acceptable
 */
// 先求最近可信启动代次，再求达到该代次的最低更新版本。
void PeeringState::calculate_maxles_and_minlua( const map<pg_shard_t, pg_info_t> &infos,
						epoch_t& max_last_epoch_started,
						eversion_t& min_last_update_acceptable,
						bool exclude_nonprimary_shards,
						bool *history_les_bound) const
{
  /* See doc/dev/osd_internals/last_epoch_started.rst before attempting
   * to make changes to this process.  Also, make sure to update it
   * when you find bugs! */
  max_last_epoch_started = 0;
  for (auto i = infos.begin(); i != infos.end(); ++i) {
    // 可按调用要求排除不能担任主端的编码分片。
    if (exclude_nonprimary_shards &&
	pool.info.is_nonprimary_shard(shard_id_t(i->first.shard)))
      continue;
    // 历史启动记录也能抬高门槛，并向调用者注明约束来自历史。
    if (!cct->_conf->osd_find_best_info_ignore_history_les &&
	max_last_epoch_started < i->second.history.last_epoch_started) {
      if (history_les_bound) {
	*history_les_bound = true;
      }
      max_last_epoch_started = i->second.history.last_epoch_started;
    }
    // 分片自身的启动记录只有在其未处于 incomplete 时才用于抬高门槛。
    if (!i->second.is_incomplete() &&
	max_last_epoch_started < i->second.last_epoch_started) {
      if (history_les_bound) {
	// 分片自身的记录进一步抬高门槛后，限制来源不再是历史字段。
	*history_les_bound = false;
      }
      max_last_epoch_started = i->second.last_epoch_started;
    }
  }
  // 求更新下界时只看启动代次，非主分片和未完成回填的分片也可贡献下界。
  min_last_update_acceptable = eversion_t::max();
  for (auto i = infos.begin(); i != infos.end(); ++i) {
    if (max_last_epoch_started <= i->second.last_epoch_started) {
      if (min_last_update_acceptable > i->second.last_update)
	min_last_update_acceptable = i->second.last_update;
    }
  }
}

/**
 * find_best_info
 *
 * Returns an iterator to the best info in infos sorted by:
 *  1) Prefer newer last_update
 *  2) Prefer longer tail if it brings another info into contiguity
 *  3) Prefer current primary
 */
// 按本次分片资格重算历史门槛，再比较合格候选的日志。
map<pg_shard_t, pg_info_t>::const_iterator PeeringState::find_best_info(
  const map<pg_shard_t, pg_info_t> &infos,
  bool restrict_to_up_acting,
  bool exclude_nonprimary_shards,
  bool *history_les_bound) const
{
  epoch_t max_last_epoch_started;
  eversion_t min_last_update_acceptable;
  calculate_maxles_and_minlua( infos,
			       max_last_epoch_started,
			       min_last_update_acceptable,
			       exclude_nonprimary_shards,
			       history_les_bound);

  // 无法为最近启动代次找到更新下界时返回空迭代器。
  if (min_last_update_acceptable == eversion_t::max())
    return infos.end();

  auto best = infos.end();
  // find osd with newest last_update (oldest for ec_pool).
  // if there are multiples, prefer
  //  - a longer tail, if it brings another peer into log contiguity
  //  - the current primary
  for (auto p = infos.begin(); p != infos.end(); ++p) {
    // 限定布局时排除同时在 up 和 acting 之外的旧副本。
    if (restrict_to_up_acting && !is_up(p->first) &&
	!is_acting(p->first))
      continue;
    // Only consider peers with last_update >= min_last_update_acceptable
    // 更新版本和启动代次两个下界必须同时满足。
    if (p->second.last_update < min_last_update_acceptable)
      continue;
    // Disqualify anyone with a too old last_epoch_started
    if (p->second.last_epoch_started < max_last_epoch_started)
      continue;
    // Disqualify anyone who is incomplete (not fully backfilled)
    // 无法提供完整历史基准的分片不得当选。
    if (p->second.is_incomplete())
      continue;
    // If requested disqualify nonprimary shards (may have a sparse log)
    // 需要主端资格时再次过滤实际候选。
    if (exclude_nonprimary_shards &&
	pool.info.is_nonprimary_shard(shard_id_t(p->first.shard)))
      continue;
    // 第一个通过全部过滤条件的分片成为后续比较基准。
    if (best == infos.end()) {
      best = p;
      continue;
    }
    // Prefer newer last_update
    // 需要回滚的池优先选合格者中更新版本较低的一方。
    if (pool.info.require_rollback()) {
      if (p->second.last_update > best->second.last_update)
	continue;
      if (p->second.last_update < best->second.last_update) {
	best = p;
	continue;
      }
    } else {
      // 无回滚要求时选择更新版本较高的一方。
      if (p->second.last_update < best->second.last_update)
	continue;
      if (p->second.last_update > best->second.last_update) {
	best = p;
	continue;
      }
    }

    // Prefer longer tail
    // 更新版本相等时优先选日志尾更早者，无需证明恰有副本能用上这段历史。
    if (p->second.log_tail > best->second.log_tail) {
      continue;
    } else if (p->second.log_tail < best->second.log_tail) {
      best = p;
      continue;
    }

    // 日志范围也相同才优先选无缺失者。
    if (!p->second.has_missing() && best->second.has_missing()) {
      psdout(10) << "prefer osd." << p->first
               << " because it is complete while best has missing"
               << dendl;
      best = p;
      continue;
    } else if (p->second.has_missing() && !best->second.has_missing()) {
      psdout(10) << "skipping osd." << p->first
               << " because it has missing while best is complete"
               << dendl;
      continue;
    } else {
      // both are complete or have missing
      // fall through
    }

    // prefer current primary (usually the caller), all things being equal
    // 其余条件持平时优先本地，省去远程取日志。
    if (p->first == pg_whoami) {
      psdout(10) << "calc_acting prefer osd." << p->first
		 << " because it is current primary" << dendl;
      best = p;
      continue;
    }
  }
  return best;
}

// 按编码位置独立挑选能用权威日志追齐的服务分片。
void PeeringState::calc_ec_acting(
  map<pg_shard_t, pg_info_t>::const_iterator auth_log_shard,
  unsigned size,
  const vector<int> &acting,
  const vector<int> &up,
  const map<pg_shard_t, pg_info_t> &all_info,
  bool restrict_to_up_acting,
  vector<int> *_want,
  set<pg_shard_t> *backfill,
  set<pg_shard_t> *acting_backfill,
  ostream &ss)
{
  // 空槽保留原下标，候选按分片号分组以免混用不同编码块。
  vector<int> want(size, CRUSH_ITEM_NONE);
  map<shard_id_t, set<pg_shard_t> > all_info_by_shard;
  for (auto i = all_info.begin();
       i != all_info.end();
       ++i) {
    all_info_by_shard[i->first.shard].insert(i->first);
  }
  for (uint8_t i = 0; i < want.size(); ++i) {
    ss << "For position " << (unsigned)i << ": ";
    // 优先选完整且更新水位不早于权威日志尾的目标成员。
    if (up.size() > (unsigned)i && up[i] != CRUSH_ITEM_NONE &&
	!all_info.find(pg_shard_t(up[i], shard_id_t(i)))->second.is_incomplete() &&
	all_info.find(pg_shard_t(up[i], shard_id_t(i)))->second.last_update >=
	auth_log_shard->second.log_tail) {
      ss << " selecting up[i]: " << pg_shard_t(up[i], shard_id_t(i)) << std::endl;
      want[i] = up[i];
      continue;
    }
    // 有目标但不能靠日志接续时将其列为回填对象。
    if (up.size() > (unsigned)i && up[i] != CRUSH_ITEM_NONE) {
      ss << " backfilling up[i]: " << pg_shard_t(up[i], shard_id_t(i))
	 << " and ";
      backfill->insert(pg_shard_t(up[i], shard_id_t(i)));
    }

    // 再检查同一位置现有的服务成员能否留任。
    if (acting.size() > (unsigned)i && acting[i] != CRUSH_ITEM_NONE &&
	!all_info.find(pg_shard_t(acting[i], shard_id_t(i)))->second.is_incomplete() &&
	all_info.find(pg_shard_t(acting[i], shard_id_t(i)))->second.last_update >=
	auth_log_shard->second.log_tail) {
      ss << " selecting acting[i]: " << pg_shard_t(acting[i], shard_id_t(i)) << std::endl;
      want[i] = acting[i];
    } else if (!restrict_to_up_acting) {
      // 允许扩大范围时只从相同编码位置寻找替补。
      for (auto j = all_info_by_shard[shard_id_t(i)].begin();
	   j != all_info_by_shard[shard_id_t(i)].end();
	   ++j) {
	ceph_assert(static_cast<int>(j->shard) == i);
	if (!all_info.find(*j)->second.is_incomplete() &&
	    all_info.find(*j)->second.last_update >=
	    auth_log_shard->second.log_tail) {
	  ss << " selecting stray: " << *j << std::endl;
	  want[i] = j->osd;
	  break;
	}
      }
      if (want[i] == CRUSH_ITEM_NONE)
	ss << " failed to fill position " << (int)i << std::endl;
    }
  }

  // 汇总非空服务槽与回填目标，供后续逐分片对账。
  for (uint8_t i = 0; i < want.size(); ++i) {
    if (want[i] != CRUSH_ITEM_NONE) {
      acting_backfill->insert(pg_shard_t(want[i], shard_id_t(i)));
    }
  }
  // 回填者不必占用当前服务槽，但必须参加激活和缺失对账。
  acting_backfill->insert(backfill->begin(), backfill->end());
  _want->swap(want);
}

namespace {
// How well a CRUSH zone can serve a zone block, counted over the block's
// positions that the zone holds.  Like calc_ec_acting, prefer up[i] and
// acting[i] to strays.  Compared member by member, in order.  Not local to
// calc_ec_acting_stretch(): GCC 13 cannot compare a local class with a
// defaulted operator<=> inside another class.
// 按字段声明顺序比较一个区块在候选区域中的布局匹配程度。
struct zone_fit_t {
  // 同一位置同时命中目标和现役也只计一次。
  unsigned up_or_acting = 0; // positions held by up[i] or acting[i]
  // 同时命中目标布局的位置数用于打破第一项的平局。
  unsigned up = 0;           // positions held by up[i]
  // 仅当区域内的集合可恢复时才计入这部分覆盖。
  unsigned held_if_recoverable = 0; // held, if these shards can recover
  // 持有位置总数还包括不足以独立恢复的位置。
  unsigned held = 0;         // positions held
  // 最后再以保留现役成员的位置数区分方案。
  unsigned acting = 0;       // positions held by acting[i]

  auto operator<=>(const zone_fit_t &) const = default;
  // 合并不同区块的各项计数，保留字典序比较规则。
  zone_fit_t operator+(const zone_fit_t &o) const {
    return {up_or_acting + o.up_or_acting, up + o.up,
            held_if_recoverable + o.held_if_recoverable, held + o.held,
            acting + o.acting};
  }
};

// How well a choice of CRUSH zones serves all the zone blocks.  Compared
// member by member, in order.
// 完整方案优先保证可恢复，其次可写，最后比较布局匹配度。
struct block_zones_score_t {
  // 先比较整个候选集合能否重建 PG。
  bool recoverable = false; // the served shards can recover the PG
  // 只有可恢复性相同时才比较当前已追齐的成员能否支撑写入。
  bool writeable = false;   // the current served shards make acting writeable
  // 前两个条件相同才比较各区块的累计匹配程度。
  zone_fit_t fit;           // summed over the blocks

  auto operator<=>(const block_zones_score_t &) const = default;
};
} // anonymous namespace

// 在跨区域纠删码池中同时约束分片位置、区域容量和可恢复性。
void PeeringState::calc_ec_acting_stretch(
  map<pg_shard_t, pg_info_t>::const_iterator auth_log_shard,
  unsigned size,
  const vector<int> &acting,
  const vector<int> &up,
  const map<pg_shard_t, pg_info_t> &all_info,
  bool restrict_to_up_acting,
  vector<int> *_want,
  set<pg_shard_t> *backfill,
  set<pg_shard_t> *acting_backfill,
  const OSDMapRef osdmap,
  const PGPool& pool,
  const IsPGRecoverablePredicate &is_recoverable,
  ostream &ss)
{
  // For EC pools with stretch mode, each zone must have a complete set of k+m shards.
  // We don't support zones having a subset of k+m shards.
  // 目标区域数必须能整除分片总数，才能计算每区上限。
  ceph_assert(pool.info.peering_crush_bucket_target > 0);
  ceph_assert(pool.info.size % pool.info.peering_crush_bucket_target == 0);
  // bucket_max is the maximum number of items that can be in a single bucket.
  // With the assertion above, size is evenly divisible by num_zones, so this is always exact.
  unsigned bucket_max = pool.info.size / pool.info.peering_crush_bucket_target;

  vector<int> want(size, CRUSH_ITEM_NONE);

  boost::container::flat_map<int, int> osd_to_zone; // osd id -> CRUSH zone id
  // 缓存按池规则查到的 CRUSH 祖先，避免枚举方案时反复查树。
  auto get_crush_zone = [&](int osd) -> int {
    auto [it, inserted] = osd_to_zone.try_emplace(osd, 0);
    if (inserted) {
      it->second = osdmap->crush->get_parent_of_type(
        osd,
        pool.info.peering_crush_bucket_barrier,
        pool.info.crush_rule);
    }
    return it->second;
  };

  // 可用持有者必须有摘要、没有处于 incomplete 且能衔接权威日志。
  auto usable = [&](const pg_shard_t &shard) {
    auto it = all_info.find(shard);
    return it != all_info.end() &&
           !it->second.is_incomplete() &&
           it->second.last_update >= auth_log_shard->second.log_tail;
  };

  // OSDs with a usable copy of each absolute shard, most preferred first:
  // up[i], acting[i], then strays.
  vector<vector<int>> holders(size);
  // 每个位置按目标、现役、其余来源的次序去重。
  auto add_holder = [&](vector<int> &h, unsigned shard, int osd) {
    if (osd != CRUSH_ITEM_NONE &&
        usable(pg_shard_t(osd, shard_id_t(shard))) &&
        std::find(h.begin(), h.end(), osd) == h.end()) {
      h.push_back(osd);
    }
  };
  for (unsigned i = 0; i < size; ++i) {
    if (i < up.size()) {
      add_holder(holders[i], i, up[i]);
    }
    if (i < acting.size()) {
      add_holder(holders[i], i, acting[i]);
    }
  }
  // 受限重选时不把布局外分片加回候选。
  if (!restrict_to_up_acting) {
    for (const auto &[shard, info] : all_info) {
      if (shard.shard.id >= 0 && std::cmp_less(shard.shard.id, size)) {
        add_holder(holders[shard.shard.id], shard.shard.id, shard.osd);
      }
    }
  }

  // With more than one zone, each zone block is served from a single CRUSH
  // zone that no other block uses.
  // 多区域编码需要为每个编码区块单独选定区域。
  const bool one_zone_per_block = pool.info.get_num_zones() > 1;

  // 同时保存布局得分和参与可恢复性判断的实际分片集合。
  struct zone_holding_t {
    zone_fit_t fit;
    // 实际分片集合供编码判据使用，不能只用位置计数替代。
    set<pg_shard_t> shards;
  };
  using block_holdings_t = map<int, map<int, zone_holding_t>>; // block -> zone

  // Returns the CRUSH zone serving each block that is served.  is_current
  // tells which holders can count towards min_size.
  // 给定各位置持有者和进度判据，搜索区块到区域的分配。
  auto choose_block_zones = [&](const vector<vector<int>> &shard_holders,
                                const vector<int> &cur_acting,
                                auto is_current) {
    block_holdings_t holdings;
    for (unsigned i = 0; i < size; ++i) {
      auto &block = holdings[pool.info.get_shard_zone(shard_id_t(i))];
      set<int> held_zones, up_acting_zones;
      for (int osd : shard_holders[i]) {
        const int zone = get_crush_zone(osd);
        auto &h = block[zone];
        h.shards.insert(pg_shard_t(osd, shard_id_t(i)));
        // 同区多个 OSD 持有相同编码位置只能贡献一次覆盖。
        if (held_zones.insert(zone).second) {
          ++h.fit.held;
        }
        const bool is_up = i < up.size() && osd == up[i];
        const bool is_acting = i < cur_acting.size() && osd == cur_acting[i];
        if ((is_up || is_acting) && up_acting_zones.insert(zone).second) {
          ++h.fit.up_or_acting;
        }
        if (is_up) {
          ++h.fit.up;
        }
        if (is_acting) {
          ++h.fit.acting;
        }
      }
    }
    for (auto &[block, zones] : holdings) {
      for (auto &[zone, h] : zones) {
        // 对能独立恢复的区域额外记录其覆盖位置数。
        if (is_recoverable(h.shards)) {
          h.fit.held_if_recoverable = h.fit.held;
        }
      }
    }

    // assign() tries, for each block from b on, every zone holding some of
    // its shards that no earlier block uses, and also leaving the block
    // unserved.  fit and served are the sums for the blocks before b.  Once
    // every block is decided, it keeps the first best choice: one whose
    // shards can recover the PG, then one whose current shards can make it
    // writeable, then the one with the highest fit.
    block_zones_score_t best;
    map<int, int> block_zone, trial;
    set<int> used_zones;
    // 递归枚举部分分配，已用区域不能再分给另一区块。
    std::function<void(block_holdings_t::const_iterator, const zone_fit_t &,
                       const set<pg_shard_t> &)> assign =
      [&](block_holdings_t::const_iterator b, const zone_fit_t &fit,
          const set<pg_shard_t> &served) {
        // 到达叶子时仅将满足当前进度判据的分片放入可写性检查。
        if (b == holdings.cend()) {
          vector<int> current(size, CRUSH_ITEM_NONE);
          for (const auto &s : served) {
            if (is_current(s)) {
              current[s.shard.id] = s.osd;
            }
          }
          // 可恢复性按全部入选分片判断，可写性按已追齐的布局判断。
          const block_zones_score_t score{
            is_recoverable(served),
            osdmap->acting_set_writeable(pool.info, current), fit};
          if (score > best) {
            best = score;
            block_zone = trial;
          }
          return;
        }
        // 也尝试跳过当前区块，保留区域供后面的区块使用。
        assign(std::next(b), fit, served);
        for (const auto &[zone, h] : b->second) {
          // 区域首次被本方案占用时才能尝试把当前区块分配给它。
          if (used_zones.insert(zone).second) {
            trial[b->first] = zone;
            set<pg_shard_t> more = served;
            more.insert(h.shards.begin(), h.shards.end());
            assign(std::next(b), fit + h.fit, more);
            // 回溯时撤销本层选择，避免污染兄弟方案。
            trial.erase(b->first);
            used_zones.erase(zone);
          }
        }
      };
    assign(holdings.cbegin(), zone_fit_t{}, set<pg_shard_t>{});
    return block_zone;
  };
  map<int, int> block_zone;
  if (one_zone_per_block) {
    // 首轮按权威更新版本筛出当前已追齐的分片。
    block_zone = choose_block_zones(
      holders, acting, [&](const pg_shard_t &shard) {
        return all_info.at(shard).last_update >=
               auth_log_shard->second.last_update;
      });
    for (const auto &[block, zone] : block_zone) {
      ss << "zone block " << block << " served from zone " << zone
         << std::endl;
    }
  }

  std::map<int, unsigned> zone_shard_count;
  // 按原候选顺序逐槽填入，拒绝跨区块分配或超过区域配额的成员。
  for (unsigned i = 0; i < size; ++i) {
    ss << "For position " << i << ":";
    const auto bz = block_zone.find(pool.info.get_shard_zone(shard_id_t(i)));
    for (int osd : holders[i]) {
      pg_shard_t shard(osd, shard_id_t(i));
      const int zone = get_crush_zone(osd);
      if (one_zone_per_block &&
          (bz == block_zone.end() || zone != bz->second)) {
        ss << " skipping " << shard << " (zone " << zone << ")";
      } else if (zone_shard_count[zone] >= bucket_max) {
        ss << " skipping " << shard << " (zone at bucket_max "
           << bucket_max << ")";
      } else {
        ss << " selecting " << shard;
        // 每个位置选中首个合格来源后立即占用区域名额。
        want[i] = osd;
        ++zone_shard_count[zone];
        break;
      }
    }
    if (want[i] == CRUSH_ITEM_NONE) {
      ss << " failed to fill position";
    }
    ss << std::endl;
  }

  // Backfill an up[i] not chosen for position i only if its block would be
  // served from its zone once up holds its data, so that a completed
  // backfill target joins want.  Strays outside want are left out so that
  // calls restricted to up and acting (from Recovered) reach the same goal.
  map<int, int> goal_zone;
  // 当前布局偏离目标时再求回填完成后的区域方案。
  if (one_zone_per_block && want != up) {
    vector<vector<int>> goal(size);
    for (unsigned i = 0; i < size; ++i) {
      // 目标成员即使现在还需补齐，也可参与最终布局推演。
      if (i < up.size() && up[i] != CRUSH_ITEM_NONE) {
        goal[i].push_back(up[i]);
      }
      if (i < acting.size()) {
        add_holder(goal[i], i, acting[i]);
      }
      add_holder(goal[i], i, want[i]);
    }
    goal_zone = choose_block_zones(
      goal, want, [](const pg_shard_t &) { return true; });
  }
  for (unsigned i = 0; i < size && i < up.size(); ++i) {
    // 没有目标或已经选中的位置无需回填。
    if (up[i] == CRUSH_ITEM_NONE || want[i] == up[i]) {
      continue;
    }
    pg_shard_t shard(up[i], shard_id_t(i));
    if (one_zone_per_block) {
      const int zone = get_crush_zone(up[i]);
      const auto gz = goal_zone.find(pool.info.get_shard_zone(shard.shard));
      // 多区域时只向最终分配给该区块的区域回填。
      if (gz == goal_zone.end() || gz->second != zone) {
        ss << "not backfilling up[" << i << "]: " << shard << " (zone "
           << zone << ")" << std::endl;
        continue;
      }
    // 无区块绑定时可用分片无需重复回填。
    } else if (usable(shard)) {
      continue;
    }
    ss << "backfilling up[" << i << "]: " << shard << std::endl;
    backfill->insert(shard);
  }

  // acting_backfill includes all want and backfill items.
  // 将本轮服务成员与未来回填目标合并为对账集合。
  for (uint8_t i = 0; i < want.size(); ++i) {
    if (want[i] != CRUSH_ITEM_NONE) {
      acting_backfill->insert(pg_shard_t(want[i], shard_id_t(i)));
    }
  }
  acting_backfill->insert(backfill->begin(), backfill->end());
  _want->swap(want);
}

// 为复制池选择主端并返回可用于衔接旧日志的最早边界。
std::pair<map<pg_shard_t, pg_info_t>::const_iterator, eversion_t>
PeeringState::select_replicated_primary(
  map<pg_shard_t, pg_info_t>::const_iterator auth_log_shard,
  uint64_t force_auth_primary_missing_objects,
  const std::vector<int> &up,
  pg_shard_t up_primary,
  const map<pg_shard_t, pg_info_t> &all_info,
  const OSDMapRef osdmap,
  ostream &ss)
{
  pg_shard_t auth_log_shard_id = auth_log_shard->first;

  ss << __func__ << " newest update on osd." << auth_log_shard_id
     << " with " << auth_log_shard->second << std::endl;

  // select primary
  auto primary = all_info.find(up_primary);
  // 目标主端必须能从权威日志补齐，才有继续留任的可能。
  if (up.size() &&
      !primary->second.is_incomplete() &&
      primary->second.last_update >=
        auth_log_shard->second.log_tail) {
    ceph_assert(HAVE_FEATURE(osdmap->get_up_osd_features(), SERVER_NAUTILUS));
    // 用已有缺失数加更新序号差的绝对值估算追齐成本。
    auto approx_missing_objects =
      primary->second.stats.stats.sum.num_objects_missing;
    auto auth_version = auth_log_shard->second.last_update.version;
    auto primary_version = primary->second.last_update.version;
    if (auth_version > primary_version) {
      approx_missing_objects += auth_version - primary_version;
    } else {
      approx_missing_objects += primary_version - auth_version;
    }
    // 超过阈值才强制权威来源担任主端。
    if ((uint64_t)approx_missing_objects >
        force_auth_primary_missing_objects) {
      primary = auth_log_shard;
      ss << "up_primary: " << up_primary << ") has approximate "
         << approx_missing_objects
         << "(>" << force_auth_primary_missing_objects <<") "
         << "missing objects, osd." << auth_log_shard_id
         << " selected as primary instead"
         << std::endl;
    } else {
      ss << "up_primary: " << up_primary << ") selected as primary"
         << std::endl;
    }
  } else {
    // 目标主端无法衔接时直接选择权威来源。
    ceph_assert(!auth_log_shard->second.is_incomplete());
    ss << "up[0] needs backfill, osd." << auth_log_shard_id
       << " selected as primary instead" << std::endl;
    primary = auth_log_shard;
  }

  ss << __func__ << " primary is osd." << primary->first
     << " with " << primary->second << std::endl;

  /* We include auth_log_shard->second.log_tail because in GetLog,
   * we will request logs back to the min last_update over our
   * acting_backfill set, which will result in our log being extended
   * as far backwards as necessary to pick up any peers which can
   * be log recovered by auth_log_shard's log */
  // 后续可向权威来源请求更长的日志，因此取两个日志尾的较早者。
  eversion_t oldest_auth_log_entry =
    std::min(primary->second.log_tail, auth_log_shard->second.log_tail);

  // 主端人选与可提供的历史范围作为一对结果交给布局计算。
  return std::make_pair(primary, oldest_auth_log_entry);
}


/**
 * calculate the desired acting set.
 *
 * Choose an appropriate acting set.  Prefer up[0], unless it is
 * incomplete, or another osd has a longer tail that allows us to
 * bring other up nodes up to date.
 */
// 复制池先保留主端和可追齐的目标成员，再按进度补足副本。
void PeeringState::calc_replicated_acting(
  map<pg_shard_t, pg_info_t>::const_iterator primary,
  eversion_t oldest_auth_log_entry,
  unsigned size,
  const vector<int> &acting,
  const vector<int> &up,
  pg_shard_t up_primary,
  const map<pg_shard_t, pg_info_t> &all_info,
  bool restrict_to_up_acting,
  vector<int> *want,
  set<pg_shard_t> *backfill,
  set<pg_shard_t> *acting_backfill,
  const OSDMapRef osdmap,
  const PGPool& pool,
  ostream &ss)
{
  ss << __func__ << (restrict_to_up_acting ? " restrict_to_up_acting" : "")
     << std::endl;

  want->push_back(primary->first.osd);
  acting_backfill->insert(primary->first);

  // select replicas that have log contiguity with primary.
  // prefer up, then acting, then any peer_info osds
  for (auto i : up) {
    pg_shard_t up_cand = pg_shard_t(i, shard_id_t::NO_SHARD);
    if (up_cand == primary->first)
      continue;
    const pg_info_t &cur_info = all_info.find(up_cand)->second;
    // 目标副本不完整或落后于可用日志范围时只参与回填。
    if (cur_info.is_incomplete() ||
        cur_info.last_update < oldest_auth_log_entry) {
      ss << " shard " << up_cand << " (up) backfill " << cur_info << std::endl;
      backfill->insert(up_cand);
      acting_backfill->insert(up_cand);
    } else {
      want->push_back(i);
      acting_backfill->insert(up_cand);
      ss << " osd." << i << " (up) accepted " << cur_info << std::endl;
    }
  }

  // 已满足副本数就不再引入布局外成员。
  if (want->size() >= size) {
    return;
  }

  std::vector<std::pair<eversion_t, int>> candidate_by_last_update;
  candidate_by_last_update.reserve(acting.size());
  // This no longer has backfill OSDs, but they are covered above.
  // 从现役中剔除已考虑过的主端和目标成员。
  for (auto i : acting) {
    pg_shard_t acting_cand(i, shard_id_t::NO_SHARD);
    // skip up osds we already considered above
    if (acting_cand == primary->first)
      continue;
    auto up_it = find(up.begin(), up.end(), i);
    if (up_it != up.end())
      continue;

    const pg_info_t &cur_info = all_info.find(acting_cand)->second;
    if (cur_info.is_incomplete() ||
	cur_info.last_update < oldest_auth_log_entry) {
      ss << " shard " << acting_cand << " (acting) REJECTED "
	 << cur_info << std::endl;
    } else {
      candidate_by_last_update.emplace_back(cur_info.last_update, i);
    }
  }

  // 更新版本较大的现役副本排在前面。
  auto sort_by_eversion =[](const std::pair<eversion_t, int> &lhs,
                            const std::pair<eversion_t, int> &rhs) {
    return lhs.first > rhs.first;
  };
  // sort by last_update, in descending order.
  std::sort(candidate_by_last_update.begin(),
            candidate_by_last_update.end(), sort_by_eversion);
  for (auto &p: candidate_by_last_update) {
    ceph_assert(want->size() < size);
    want->push_back(p.second);
    pg_shard_t s = pg_shard_t(p.second, shard_id_t::NO_SHARD);
    acting_backfill->insert(s);
    ss << " shard " << s << " (acting) accepted "
       << all_info.find(s)->second << std::endl;
    if (want->size() >= size) {
      return;
    }
  }

  // 受限模式即使缺员也不再尝试多余副本。
  if (restrict_to_up_acting) {
    return;
  }
  candidate_by_last_update.clear();
  candidate_by_last_update.reserve(all_info.size()); // overestimate but fine
  // continue to search stray to find more suitable peers
  // 最后一轮只考虑未在前两轮处理过的旧成员。
  for (auto &i : all_info) {
    // skip up osds we already considered above
    if (i.first == primary->first)
      continue;
    auto up_it = find(up.begin(), up.end(), i.first.osd);
    if (up_it != up.end())
      continue;
    auto acting_it = find(
      acting.begin(), acting.end(), i.first.osd);
    if (acting_it != acting.end())
      continue;

    if (i.second.is_incomplete() ||
	i.second.last_update < oldest_auth_log_entry) {
      ss << " shard " << i.first << " (stray) REJECTED " << i.second
         << std::endl;
    } else {
      candidate_by_last_update.emplace_back(
        i.second.last_update, i.first.osd);
    }
  }

  if (candidate_by_last_update.empty()) {
    // save us some effort
    return;
  }

  // sort by last_update, in descending order.
  // 同样按更新版本从新到旧填满剩余位置。
  std::sort(candidate_by_last_update.begin(),
            candidate_by_last_update.end(), sort_by_eversion);

  for (auto &p: candidate_by_last_update) {
    ceph_assert(want->size() < size);
    want->push_back(p.second);
    pg_shard_t s = pg_shard_t(p.second, shard_id_t::NO_SHARD);
    acting_backfill->insert(s);
    ss << " shard " << s << " (stray) accepted "
       << all_info.find(s)->second << std::endl;
    if (want->size() >= size) {
      return;
    }
  }
}

// Defines osd preference order: acting set, then larger last_update
// 排序键由成员类别和版本组成，实际构造时会转换顺序。
using osd_ord_t = std::tuple<bool, eversion_t>; // <acting, last_update>
using osd_id_t = int;

// 每个故障域维护一个有序候选队列和已选数量。
class bucket_candidates_t {
  // 队列元素同时保留排序键和实际 OSD 编号。
  std::deque<std::pair<osd_ord_t, osd_id_t>> osds;
  // 计入已经直接选中的目标成员，后续补位也要占用同一配额。
  int selected = 0;

public:
  // 调用者负责按键递增插入，队首始终是本域下一候选。
  void add_osd(osd_ord_t ord, osd_id_t osd) {
    // osds will be added in smallest to largest order
    ceph_assert(osds.empty() || osds.back().first <= ord);
    osds.push_back(std::make_pair(ord, osd));
  }
  // 弹出只消耗候选，名额由调用方另行记账。
  osd_id_t pop_osd() {
    ceph_assert(!is_empty());
    auto ret = osds.front();
    osds.pop_front();
    return ret.second;
  }

  // 每实际选定一名成员才增加一次本域占用量。
  void inc_selected() { selected++; }
  // 建堆及重新入堆前都要用该计数检查配额。
  unsigned get_num_selected() const { return selected; }

  // 空队列以默认键参与比较。
  osd_ord_t get_ord() const {
    return osds.empty() ? std::make_tuple(false, eversion_t())
      : osds.front().first;
  }

  // 已用名额和剩余候选是独立条件，空桶不能继续出队。
  bool is_empty() const { return osds.empty(); }

  // 最大堆优先选已占名额较少的域，再按队首键打破平局。
  bool operator<(const bucket_candidates_t &rhs) const {
    return std::make_tuple(-selected, get_ord()) <
      std::make_tuple(-rhs.selected, rhs.get_ord());
  }

  friend std::ostream &operator<<(std::ostream &, const bucket_candidates_t &);
};

std::ostream &operator<<(std::ostream &lhs, const bucket_candidates_t &cand)
{
  return lhs << "candidates[" << cand.osds << "]";
}

// 堆中只保存候选桶的引用，出堆后仍更新原桶。
class bucket_heap_t {
  using elem_t = std::reference_wrapper<bucket_candidates_t>;
  // 引用指向外部祖先表中的桶，表的存活期覆盖整个选择过程。
  std::vector<elem_t> heap;

  // Max heap -- should emit buckets in order of preference
  // 通过引用比较实际桶，保证更新过的名额参与堆排序。
  struct comp {
    bool operator()(const elem_t &lhs, const elem_t &rhs) {
      return lhs.get() < rhs.get();
    }
  };
public:
  // 已耗尽的故障域不再参与下一轮选择。
  void push_if_nonempty(elem_t e) {
    if (!e.get().is_empty()) {
      heap.push_back(e);
      std::push_heap(heap.begin(), heap.end(), comp());
    }
  }
  // 将堆顶移到末尾取出，调用者消费候选后再决定是否放回。
  elem_t pop() {
    std::pop_heap(heap.begin(), heap.end(), comp());
    auto ret = heap.back();
    heap.pop_back();
    return ret;
  }

  // 没有候选域时即使布局未满也只能停止补位。
  bool is_empty() const { return heap.empty(); }
};

/**
 * calc_replicated_acting_stretch
 *
 * Choose an acting set using as much of the up set as possible; filling 
 * in the remaining slots so as to maximize the number of crush buckets at
 * level pool.info.peering_crush_bucket_barrier represented.
 *
 * Stretch clusters are a bit special: while they have a "size" the
 * same way as normal pools, if we happen to lose a data center
 * (we call it a "stretch bucket", but really it'll be a data center or
 * a cloud availability zone), we don't actually want to shove
 * 2 DC's worth of replication into a single site -- it won't fit!
 * So we locally calculate a bucket_max, based
 * on the targeted number of stretch buckets for the pool and
 * its size. Then we won't pull more than bucket_max from any
 * given ancestor even if it leaves us undersized.

 * There are two distinct phases: (commented below)
 */
// 跨区域复制池按故障域分摊补位名额，同时保留主端和可用目标。
void PeeringState::calc_replicated_acting_stretch(
  map<pg_shard_t, pg_info_t>::const_iterator primary,
  eversion_t oldest_auth_log_entry,
  unsigned size,
  const vector<int> &acting,
  const vector<int> &up,
  pg_shard_t up_primary,
  const map<pg_shard_t, pg_info_t> &all_info,
  bool restrict_to_up_acting,
  vector<int> *want,
  set<pg_shard_t> *backfill,
  set<pg_shard_t> *acting_backfill,
  const OSDMapRef osdmap,
  const PGPool& pool,
  ostream &ss)
{
  ceph_assert(want);
  ceph_assert(acting_backfill);
  ceph_assert(backfill);
  ss << __func__ << (restrict_to_up_acting ? " restrict_to_up_acting" : "")
     << std::endl;

  auto used = [want](int osd) {
    return std::find(want->begin(), want->end(), osd) != want->end();
  };

  // 只有完整且更新版本能接上日志的副本才可补位。
  auto usable_info = [&](const auto &cur_info) mutable {
    return !(cur_info.is_incomplete() ||
	     cur_info.last_update < oldest_auth_log_entry);
  };

  auto osd_info = [&](int osd) mutable -> const pg_info_t & {
    pg_shard_t cand = pg_shard_t(osd, shard_id_t::NO_SHARD);
    const pg_info_t &cur_info = all_info.find(cand)->second;
    return cur_info;
  };

  auto usable_osd = [&](int osd) mutable {
    return usable_info(osd_info(osd));
  };

  std::map<int, bucket_candidates_t> ancestors;
  // 按池指定的层级找祖先，启用跨区布局时将影子桶归回原桶。
  auto get_ancestor = [&](int osd) mutable {
    int ancestor = osdmap->crush->get_parent_of_type(
      osd,
      pool.info.peering_crush_bucket_barrier,
      pool.info.crush_rule);
    // as pg_pool_t::stretch_set_can_peer() counts buckets
    return &ancestors[osdmap->stretch_zones()
                      ? osdmap->crush->get_non_shadow_id(ancestor)
                      : ancestor];
  };

  // 每域名额按副本数除以目标域数向上取整。
  unsigned bucket_max = pool.info.size / pool.info.peering_crush_bucket_target;
  if (bucket_max * pool.info.peering_crush_bucket_target < pool.info.size) {
    ++bucket_max; 
  }

  /* 1) Select all usable osds from the up set as well as the primary
   *
   * We also stash any unusable osds from up into backfill.
   */
  // 必选成员去重后同时计入服务集合和所属域的已用名额。
  auto add_required = [&](int osd) {
    if (!used(osd)) {
      want->push_back(osd);
      acting_backfill->insert(
	pg_shard_t(osd, shard_id_t::NO_SHARD));
      get_ancestor(osd)->inc_selected();
    }
  };
  add_required(primary->first.osd);
  ss << " osd " << primary->first.osd << " primary accepted "
     << osd_info(primary->first.osd) << std::endl;
  for (auto upcand: up) {
    auto upshard = pg_shard_t(upcand, shard_id_t::NO_SHARD);
    auto &curinfo = osd_info(upcand);
    if (usable_osd(upcand)) {
      ss << " osd " << upcand << " (up) accepted " << curinfo << std::endl;
      add_required(upcand);
    } else {
      ss << " osd " << upcand << " (up) backfill " << curinfo << std::endl;
      // 暂时无法服务的目标仍要加入后续回填对账。
      backfill->insert(upshard);
      acting_backfill->insert(upshard);
    }
  }

  // 必选集合已足够时无需再按域补位。
  if (want->size() >= pool.info.size) { // non-failed CRUSH mappings are valid
    ss << " up set sufficient" << std::endl;
    return;
  }
  ss << " up set insufficient, considering remaining osds" << std::endl;

  /* 2) Fill out remaining slots from usable osds in all_info
   *    while maximizing the number of ancestor nodes at the
   *    barrier_id crush level.
   */
  {
    std::vector<std::pair<osd_ord_t, osd_id_t>> candidates;
    /* To do this, we first filter the set of usable osd into an ordered
     * list of usable osds
     */
    // 域内按现役在前、同类版本升序构造队列。
    auto get_osd_ord = [&](bool is_acting, const pg_info_t &info) -> osd_ord_t {
      return std::make_tuple(
	!is_acting /* acting should sort first */,
	info.last_update);
    };
    for (auto &cand : acting) {
      auto &cand_info = osd_info(cand);
      if (!used(cand) && usable_info(cand_info)) {
	ss << " acting candidate " << cand << " " << cand_info << std::endl;
	candidates.push_back(std::make_pair(get_osd_ord(true, cand_info), cand));
      }
    }
    // 放宽布局限制后才能加入未在现役中的旧副本。
    if (!restrict_to_up_acting) {
      for (auto &[cand, info] : all_info) {
	if (!used(cand.osd) && usable_info(info) &&
	    (std::find(acting.begin(), acting.end(), cand.osd)
	     == acting.end())) {
	  ss << " other candidate " << cand << " " << info << std::endl;
	  candidates.push_back(
	    std::make_pair(get_osd_ord(false, info), cand.osd));
	}
      }
    }
    // 全局排序后依次分桶，保留每桶内部顺序。
    std::sort(candidates.begin(), candidates.end());

    // We then filter these candidates by ancestor
    std::for_each(candidates.begin(), candidates.end(), [&](auto cand) {
      get_ancestor(cand.second)->add_osd(cand.first, cand.second);
    });
  }

  // 从选定故障域取一个候选，同时更新成员和域计数。
  auto pop_ancestor = [&](auto &ancestor) {
    ceph_assert(!ancestor.is_empty());
    auto osd = ancestor.pop_osd();

    ss << " accepting candidate " << osd << std::endl;

    ceph_assert(!used(osd));
    ceph_assert(usable_osd(osd));

    want->push_back(osd);
    acting_backfill->insert(
      pg_shard_t(osd, shard_id_t::NO_SHARD));
    ancestor.inc_selected();
  };

  /* Next, we use the ancestors map to grab a descendant of the
   * peering_crush_mandatory_member if not already represented.
   *
   * TODO: using 0 here to match other users.  Prior to merge, I
   * expect that this and other users should instead check against
   * CRUSH_ITEM_NONE.
   */
  // 必须覆盖的域尚未入选且有候选时先为其留一个位置。
  if (pool.info.peering_crush_mandatory_member != CRUSH_ITEM_NONE) {
    auto aiter = ancestors.find(pool.info.peering_crush_mandatory_member);
    if (aiter != ancestors.end() &&
	!aiter->second.get_num_selected()) {
      ss << " adding required ancestor " << aiter->first << std::endl;
      ceph_assert(!aiter->second.is_empty()); // wouldn't exist otherwise
      pop_ancestor(aiter->second);
    }
  }

  /* We then place the ancestors in a heap ordered by fewest selected
   * and then by the ordering token of the next osd */
  bucket_heap_t aheap;
  std::for_each(ancestors.begin(), ancestors.end(), [&](auto &anc) {
    // 达到名额上限的域不入堆。
    if (anc.second.get_num_selected() < bucket_max) {
      aheap.push_if_nonempty(anc.second);
    }
  });

  /* and pull from this heap until it's empty or we have enough.
   * "We have enough" is a sufficient check here for
   * stretch_set_can_peer() because our heap sorting always
   * pulls from ancestors with the least number of included OSDs,
   * so if it is possible to satisfy the bucket_count constraints we
   * will do so.
   */
  // 每次从堆顶补一名，直到副本足够或没有可用域。
  while (!aheap.is_empty() && want->size() < pool.info.size) {
    auto next = aheap.pop();
    pop_ancestor(next.get());
    // 计数变化后重新入堆，下一轮按新占用量排序。
    if (next.get().get_num_selected() < bucket_max) {
      aheap.push_if_nonempty(next);
    }
  }

  /* The end result is that we should have as many buckets covered as
   * possible while respecting up, the primary selection,
   * the pool size (given bucket count constraints),
   * and the mandatory member.
   */
}


// 判断候选布局是否同时满足恢复策略和实际数据重建条件。
bool PeeringState::recoverable(const vector<int> &want) const
{
  set<pg_shard_t> have;
  for (int i = 0; i < (int)want.size(); ++i) {
    // 去除空槽，纠删码池仍按原位置标识分片。
    if (want[i] != CRUSH_ITEM_NONE) {
      have.insert(
        pg_shard_t(
          want[i],
          pool.info.is_erasure() ? shard_id_t(i) : shard_id_t::NO_SHARD));
    }
  }
  // 低于最低成员要求时只有显式允许才继续检查。
  if (get_osdmap()->num_acting_below_min_size(pool.info, want) &&
      !cct->_conf.get_val<bool>("osd_allow_recovery_below_min_size")) {
    psdout(10) << "failed, recovery below min size not enabled" << dendl;
    return false;
  }

  // 即使放宽数量限制，编码规则仍须允许重建。
  if (missing_loc.get_recoverable_predicate()(have)) {
    return true;
  } else {
    psdout(10) << "failed, not recoverable " << dendl;
    return false;
  }
}

// 尝试把追齐成本高的编码分片移出同步服务集合。
void PeeringState::choose_async_recovery_ec(
  const map<pg_shard_t, pg_info_t> &all_info,
  const pg_info_t &auth_info,
  vector<int> *want,
  set<pg_shard_t> *async_recovery,
  const OSDMapRef osdmap) const
{
  set<pair<int, pg_shard_t> > candidates_by_cost;
  unsigned want_acting_size = 0;
  for (uint8_t i = 0; i < want->size(); ++i) {
    if ((*want)[i] == CRUSH_ITEM_NONE)
      continue;
    ++want_acting_size;

    // Considering log entries to recover is accurate enough for
    // now. We could use minimum_to_decode_with_cost() later if
    // necessary.
    pg_shard_t shard_i((*want)[i], shard_id_t(i));
    // do not include strays
    // 多余副本和不在目标布局中的替补不转为异步目标。
    if (stray_set.find(shard_i) != stray_set.end())
      continue;
    // Do not include an osd that is not up, since choosing it as
    // an async_recovery_target will move it out of the acting set.
    // This results in it being identified as a stray during peering,
    // because it is no longer in the up or acting set.
    if (!is_up(shard_i))
      continue;
    auto shard_info = all_info.find(shard_i)->second;
    // for ec pools we rollback all entries past the authoritative
    // last_update *before* activation. This is relatively inexpensive
    // compared to recovery, since it is purely local, so treat shards
    // past the authoritative last_update the same as those equal to it.
    version_t auth_version = auth_info.last_update.version;
    version_t candidate_version = shard_info.last_update.version;
    ceph_assert(HAVE_FEATURE(osdmap->get_up_osd_features(), SERVER_NAUTILUS));
    // 已有缺失数只加落后于权威版本的序号差。
    auto approx_missing_objects =
      shard_info.stats.stats.sum.num_objects_missing;
    if (auth_version > candidate_version) {
      approx_missing_objects += auth_version - candidate_version;
    }
    // 严格超过成本阈值才参加异步筛选。
    if (static_cast<uint64_t>(approx_missing_objects) >
       cct->_conf.get_val<uint64_t>("osd_async_recovery_min_cost")) {
      candidates_by_cost.emplace(approx_missing_objects, shard_i);
    }
  }
  ceph_assert(candidates_by_cost.size() <= want_acting_size);

  psdout(20) << "candidates by cost are: " << candidates_by_cost
	     << dendl;

  // take out as many osds as we can for async recovery, in order of cost
  // 先试代价最大的分片，每轮以上一轮保留的布局为准。
  for (auto rit = candidates_by_cost.rbegin();
       rit != candidates_by_cost.rend(); ++rit) {
    pg_shard_t cur_shard = rit->second;
    vector<int> candidate_want(*want);
    // 保留空槽防止后续编码位置发生偏移。
    candidate_want[cur_shard.shard.id] = CRUSH_ITEM_NONE;
    ceph_assert(want_acting_size > 0);
    // 移除后仍可恢复且可写才正式采纳。
    if (recoverable(candidate_want) &&
        osdmap->acting_set_writeable(pool.info, candidate_want)) {
      want->swap(candidate_want);
      async_recovery->insert(cur_shard);
      --want_acting_size;
    }
  }
  psdout(20) << "result want=" << *want
	     << " async_recovery=" << *async_recovery << dendl;
}

// 从复制池候选中挑出可在服务集合之外追齐的目标。
void PeeringState::choose_async_recovery_replicated(
  const map<pg_shard_t, pg_info_t> &all_info,
  const pg_info_t &auth_info,
  vector<int> *want,
  set<pg_shard_t> *async_recovery,
  const OSDMapRef osdmap) const
{
  set<pair<int, pg_shard_t> > candidates_by_cost;
  for (auto osd_num : *want) {
    pg_shard_t shard_i(osd_num, shard_id_t::NO_SHARD);
    // do not include strays
    // 只对目标布局内且未被标为多余的副本估算成本。
    if (stray_set.find(shard_i) != stray_set.end())
      continue;
    // Do not include an osd that is not up, since choosing it as
    // an async_recovery_target will move it out of the acting set.
    // This results in it being identified as a stray during peering,
    // because it is no longer in the up or acting set.
    if (!is_up(shard_i))
      continue;
    auto shard_info = all_info.find(shard_i)->second;
    // use the approximate magnitude of the difference in length of
    // logs plus historical missing objects as the cost of recovery
    version_t auth_version = auth_info.last_update.version;
    version_t candidate_version = shard_info.last_update.version;
    ceph_assert(HAVE_FEATURE(osdmap->get_up_osd_features(), SERVER_NAUTILUS));
    auto approx_missing_objects =
      shard_info.stats.stats.sum.num_objects_missing;
    // 复制池把两个方向的版本差都计入估算。
    if (auth_version > candidate_version) {
      approx_missing_objects += auth_version - candidate_version;
    } else {
      approx_missing_objects += candidate_version - auth_version;
    }
    if (static_cast<uint64_t>(approx_missing_objects)  >
       cct->_conf.get_val<uint64_t>("osd_async_recovery_min_cost")) {
      candidates_by_cost.emplace(approx_missing_objects, shard_i);
    }
  }

  psdout(20) << "candidates by cost are: " << candidates_by_cost
	     << dendl;
  // take out as many osds as we can for async recovery, in order of cost
  // 从高成本到低成本逐个试删，前次成功的删除会影响下次判断。
  for (auto rit = candidates_by_cost.rbegin();
       rit != candidates_by_cost.rend(); ++rit) {
    pg_shard_t cur_shard = rit->second;
    vector<int> candidate_want(*want);
    for (auto it = candidate_want.begin(); it != candidate_want.end(); ++it) {
      if (*it == cur_shard.osd) {
	// 复制副本没有固定编码位置，可直接缩短向量。
	candidate_want.erase(it);
        // 剩余成员仍可写才把该副本登记为异步恢复目标。
        if (osdmap->acting_set_writeable(pool.info, candidate_want)) {
	  want->swap(candidate_want);
	  async_recovery->insert(cur_shard);
	}
	break;
      }
    }
  }

  psdout(20) << "result want=" << *want
	     << " async_recovery=" << *async_recovery << dendl;
}

/**
 * choose acting
 *
 * calculate the desired acting, and request a change with the monitor
 * if it differs from the current acting.
 *
 * if restrict_to_up_acting=true, we filter out anything that's not in
 * up/acting.  in order to lift this restriction, we need to
 *  1) check whether it's worth switching the acting set any time we get
 *     a new pg info (not just here, when recovery finishes)
 *  2) check whether anything in want_acting went down on each new map
 *     (and, if so, calculate a new want_acting)
 *  3) remove the assertion in PG::PeeringState::Active::react(const AdvMap)
 * TODO!
 */
// 综合历史、可恢复性和临时布局决定能否继续取日志。
bool PeeringState::choose_acting(pg_shard_t &get_log_shard_id,
				 bool restrict_to_up_acting,
				 bool request_pg_temp_change_only,
				 bool *history_les_bound,
				 bool *repeat_getlog)
{
  // 把本地和远端摘要放入同一份候选快照。
  map<pg_shard_t, pg_info_t> all_info(peer_info.begin(), peer_info.end());
  all_info[pg_whoami] = info;

  if (cct->_conf->subsys.should_gather<dout_subsys, 10>()) {
    for (auto p = all_info.begin(); p != all_info.end(); ++p) {
      psdout(10) << "all_info osd." << p->first << " "
		 << p->second << dendl;
    }
  }

  // 权威候选要求主端资格，实际取日志的来源可包含非主编码分片。
  auto auth_log_shard = find_best_info(all_info, restrict_to_up_acting,
				       true, history_les_bound);
  auto get_log_shard = find_best_info(all_info, restrict_to_up_acting,
				    false, history_les_bound);

  if ((auth_log_shard == all_info.end()) ||
      (get_log_shard == all_info.end())) {
    // 无合格来源且当前有重映射时，先请求撤销临时布局。
    if (up != acting) {
      psdout(10) << "no suitable info found (incomplete backfills?),"
		 << " reverting to up" << dendl;
      want_acting = up;
      vector<int> empty;
      pl->queue_want_pg_temp(empty);
    } else {
      psdout(10) << "failed" << dendl;
      ceph_assert(want_acting.empty());
    }
    return false;
  }

  // GetLog 允许重选时，若本地落后于权威候选且拟取的 EC 日志可能稀疏，先向权威候选追齐。
  if ((repeat_getlog != nullptr) &&
      (info.last_update < auth_log_shard->second.last_update) &&
      pool.info.is_nonprimary_shard(get_log_shard->first.shard)) {
    // Only EC pools with ec_optimizations enabled:
    // Our log is behind that of the auth_log_shard and
    // the get log shard is a non-primary shard and hence may have
    // a sparse log, get a complete log from the auth_log_shard
    // first then repeat this step in the state machine to work
    // out what has to be rolled backwards
    psdout(10) << "get_log_shard " << get_log_shard->first
	       << " is ahead but is a non_primary shard" << dendl;
    psdout(10) << "auth_log_shard " << auth_log_shard->first
	       << " selected instead" << dendl;
    get_log_shard = auth_log_shard;
    // 要求调用方合并首轮回复后重新执行本阶段。
    *repeat_getlog = true;
  }

  ceph_assert(!auth_log_shard->second.is_incomplete());
  // GetLog 的同名成员 auth_log_shard 接收实际来源，可能与这里的权威候选不同。
  get_log_shard_id = get_log_shard->first;

  set<pg_shard_t> want_backfill, want_acting_backfill;
  vector<int> want;
  stringstream ss;
  if (pool.info.is_replicated()) {
    // 复制池先定主端及可衔接边界，再按是否跨区分配其余副本。
    auto [primary_shard, oldest_log] = select_replicated_primary(
      auth_log_shard,
      cct->_conf.get_val<uint64_t>(
	"osd_force_auth_primary_missing_objects"),
      up,
      up_primary,
      all_info,
      get_osdmap(),
      ss);
    if (pool.info.is_stretch_pool()) {
      psdout(20) << "calling calc_replicated_acting_stretch for replicated pool in stretch mode" << dendl;
      calc_replicated_acting_stretch(
	primary_shard,
	oldest_log,
	get_osdmap()->get_pg_size(info.pgid.pgid),
	acting,
	up,
	up_primary,
	all_info,
	restrict_to_up_acting,
	&want,
	&want_backfill,
	&want_acting_backfill,
	get_osdmap(),
	pool,
	ss);
    } else {
      psdout(20) << "calling calc_replicated_acting for replicated pool (non-stretch mode)" << dendl;
      calc_replicated_acting(
	primary_shard,
	oldest_log,
	get_osdmap()->get_pg_size(info.pgid.pgid),
	acting,
	up,
	up_primary,
	all_info,
	restrict_to_up_acting,
	&want,
	&want_backfill,
	&want_acting_backfill,
	get_osdmap(),
	pool,
	ss);
    }
  } else {
    // 多区域纠删码池额外检查区块归属，其他池按槽位挑选。
    if (pool.info.is_stretch_pool() && pool.info.get_num_zones() > 1) {
      psdout(20) << "calling calc_ec_acting_stretch for EC pool in stretch mode" << dendl;
      calc_ec_acting_stretch(
      auth_log_shard,
      get_osdmap()->get_pg_size(info.pgid.pgid),
      acting,
      up,
      all_info,
      restrict_to_up_acting,
      &want,
      &want_backfill,
      &want_acting_backfill,
      get_osdmap(),
      pool,
      missing_loc.get_recoverable_predicate(),
      ss);
    } else {
      psdout(20) << "calling calc_ec_acting for EC pool (non-stretch mode)" << dendl;
    calc_ec_acting(
      auth_log_shard,
      get_osdmap()->get_pg_size(info.pgid.pgid),
      acting,
      up,
      all_info,
      restrict_to_up_acting,
      &want,
      &want_backfill,
      &want_acting_backfill,
      ss);
    }
  }
  psdout(10) << ss.str() << dendl;

  // 缺乏可恢复组合时清空期望布局，让调用者区分失败与等待变图。
  if (!recoverable(want)) {
    want_acting.clear();
    return false;
  }

  set<pg_shard_t> want_async_recovery;
  // 集群支持异步恢复后才尝试缩小同步集合。
  if (HAVE_FEATURE(get_osdmap()->get_up_osd_features(), SERVER_MIMIC)) {
    if (pool.info.is_erasure()) {
      choose_async_recovery_ec(
	all_info, auth_log_shard->second, &want, &want_async_recovery,
	get_osdmap());
    } else {
      choose_async_recovery_replicated(
	all_info, auth_log_shard->second, &want, &want_async_recovery,
	get_osdmap());
    }
  }
  // 仍超出池大小时从末尾移除多余服务成员。
  while (want.size() > pool.info.size) {
    // async recovery should have taken out as many osds as it can.
    // if not, then always evict the last peer
    // (will get synchronously recovered later)
    psdout(10) << "evicting osd." << want.back()
               << " from oversized want " << want << dendl;
    want.pop_back();
  }
  // 成员变化或本地分片不能担任主端时必须等待重新映射。
  if ((want != acting) ||
      pool.info.is_nonprimary_shard(pg_whoami.shard)) {
    if (pool.info.is_nonprimary_shard(pg_whoami.shard)) {
      psdout(10) << "shard " << pg_whoami.shard << " cannot be primary, want "
	       << pg_vector_string(want)
	       << " acting " << pg_vector_string(acting)
	       << ", requesting pg_temp change" << dendl;
    } else {
      psdout(10) << "want " << pg_vector_string(want)
	       << " != acting " << pg_vector_string(acting)
	       << ", requesting pg_temp change" << dendl;
    }
    want_acting = want;

    if (!cct->_conf->osd_debug_no_acting_change) {
      // 可直接恢复目标布局时用空向量撤销临时覆盖。
      if ((want_acting == up) &&
	  !pool.info.is_nonprimary_shard(pg_whoami.shard)) {
	// There can't be any pending backfill if
	// want is the same as crush map up OSDs.
	ceph_assert(want_backfill.empty());
	vector<int> empty;
	pl->queue_want_pg_temp(empty);
      } else
	// 不能撤销覆盖时把明确的候选向量交给监听器申请。
	pl->queue_want_pg_temp(want);
    }
    // 返回假时由调用者结合 want_acting 判断下一状态。
    return false;
  }

  // 仅检查临时映射的调用不改写当前恢复任务。
  if (request_pg_temp_change_only)
    return true;
  want_acting.clear();
  // 确认布局后才发布服务、恢复和回填参与者及编码位置索引。
  acting_recovery_backfill = want_acting_backfill;
  acting_recovery_backfill_shard_id_set.clear();
  for (auto &ps : acting_recovery_backfill) {
    if (ps.shard != shard_id_t::NO_SHARD) {
      acting_recovery_backfill_shard_id_set.insert(ps.shard);
    }
  }
  psdout(10) << "acting_recovery_backfill is "
	     << acting_recovery_backfill << dendl;
  // 同轮已有回填目标时不允许静默换成另一批。
  ceph_assert(
    backfill_targets.empty() ||
    backfill_targets == want_backfill);
  if (backfill_targets.empty()) {
    // Caller is GetInfo
    backfill_targets = want_backfill;
    backfill_target_shard_id_set.clear();
    for (auto &&i : want_backfill) {
      if (i.shard != shard_id_t::NO_SHARD) {
        backfill_target_shard_id_set.insert(i.shard);
      }
    }
    // 多区域布局中部分回填目标仍有可接续日志，激活时可保留进度。
    if (pool.info.is_erasure() && pool.info.get_num_zones() > 1) {
      for (const auto &t : want_backfill) {
        const auto ti = all_info.find(t);
        if (ti != all_info.end() && !ti->second.is_incomplete() &&
            ti->second.last_update >= auth_log_shard->second.log_tail) {
          usable_backfill_targets.insert(t);
        }
      }
    }
  }
  // Adding !needs_recovery() to let the async_recovery_targets reset after recovery is complete
  ceph_assert(
    async_recovery_targets.empty() ||
    async_recovery_targets == want_async_recovery ||
    !needs_recovery());
  // 仍在恢复时不能覆盖已有的异步目标选择。
  if (async_recovery_targets.empty() || !needs_recovery()) {
    async_recovery_targets = want_async_recovery;
  }
  // Will not change if already set because up would have had to change
  // Verify that nothing in backfill is in stray_set
  // 回填目标不能同时落入待删除集合。
  for (auto i = want_backfill.begin(); i != want_backfill.end(); ++i) {
    ceph_assert(stray_set.find(*i) == stray_set.end());
  }
  psdout(10) << "choose_acting want=" << want << " backfill_targets="
           << want_backfill << " async_recovery_targets="
           << async_recovery_targets << dendl;
  return true;
}

void PeeringState::log_weirdness()
{
  if (pg_log.get_tail() != info.log_tail)
    pl->get_clog_error() << info.pgid
			   << " info mismatch, log.tail " << pg_log.get_tail()
			   << " != info.log_tail " << info.log_tail;
  if (pg_log.get_head() != info.last_update)
    pl->get_clog_error() << info.pgid
			   << " info mismatch, log.head " << pg_log.get_head()
			   << " != info.last_update " << info.last_update;

  if (!pg_log.get_log().empty()) {
    // sloppy check
    if ((pg_log.get_log().log.begin()->version <= pg_log.get_tail()))
      pl->get_clog_error() << info.pgid
			     << " log bound mismatch, info (tail,head] ("
			     << pg_log.get_tail() << ","
			     << pg_log.get_head() << "]"
			     << " actual ["
			     << pg_log.get_log().log.begin()->version << ","
			     << pg_log.get_log().log.rbegin()->version << "]";
  }

  if (pg_log.get_log().caller_ops.size() > pg_log.get_log().log.size()) {
    pl->get_clog_error() << info.pgid
			   << " caller_ops.size "
			   << pg_log.get_log().caller_ops.size()
			   << " > log size " << pg_log.get_log().log.size();
  }
}

/*
 * Process information from a replica to determine if it could have any
 * objects that i need.
 *
 * TODO: if the missing set becomes very large, this could get expensive.
 * Instead, we probably want to just iterate over our unfound set.
 */
// 用一个来源的摘要和缺失表查证哪些对象已有恢复来源。
bool PeeringState::search_for_missing(
  const pg_info_t &oinfo, const pg_missing_t &omissing,
  pg_shard_t from,
  PeeringCtxWrapper &ctx)
{
  uint64_t num_unfound_before = missing_loc.num_unfound();
  bool found_missing = missing_loc.add_source_info(
    from, oinfo, omissing, ctx.handle);
  // 确实发现来源且未定位数量变化时立即更新统计。
  if (found_missing && num_unfound_before != missing_loc.num_unfound())
    pl->publish_stats_to_osd();
  // avoid doing this if the peer is empty.  This is abit of paranoia
  // to avoid doing something rash if add_source_info() above
  // incorrectly decided we found something new. (if the peer has
  // last_update=0'0 that's impossible.)
  // 空副本无法提供数据，只有非空的新来源才收到同步摘要。
  if (found_missing &&
      oinfo.last_update != eversion_t()) {
    pg_info_t tinfo(oinfo);
    tinfo.pgid.shard = pg_whoami.shard;
    // add partial write from our info
    // 保留对端进度并补入主端掌握的部分写区间。
    tinfo.partial_writes_last_complete = info.partial_writes_last_complete;
    tinfo.partial_writes_last_complete_epoch = info.partial_writes_last_complete_epoch;
    if (info.partial_writes_last_complete.contains(from.shard)) {
      apply_pwlc(info.partial_writes_last_complete[from.shard], from, tinfo);
    }
    if (!tinfo.partial_writes_last_complete.empty()) {
      psdout(20) << "sending info to " << from
		 << " pwlc=e" << tinfo.partial_writes_last_complete_epoch
		 << ":" << tinfo.partial_writes_last_complete
		 << " info=" << tinfo
		 << dendl;
    }
    // 将修正后的摘要发送给对应来源分片。
    ctx.send_info(
      from.osd,
      spg_t(info.pgid.pgid, from.shard),
      get_osdmap_epoch(),  // fixme: use lower epoch?
      get_osdmap_epoch(),
      tinfo);
  }
  return found_missing;
}

// 对尚未排除的潜在来源发查询，返回本次是否新发了请求。
bool PeeringState::discover_all_missing(
  BufferedRecoveryMessages &rctx)
{
  auto &missing = pg_log.get_missing();
  uint64_t unfound = get_num_unfound();
  bool any = false;  // did we start any queries

  psdout(10) << missing.num_missing() << " missing, "
             << unfound << " unfound"
             << dendl;

  auto m = might_have_unfound.begin();
  auto mend = might_have_unfound.end();
  for (; m != mend; ++m) {
    pg_shard_t peer(*m);

    // 跳过离线、已清理或已知没有 PG 数据的来源。
    if (!get_osdmap()->is_up(peer.osd)) {
      psdout(20) << "skipping down osd." << peer << dendl;
      continue;
    }

    if (peer_purged.count(peer)) {
      psdout(20) << "skipping purged osd." << peer << dendl;
      continue;
    }

    auto iter = peer_info.find(peer);
    if (iter != peer_info.end() &&
        (iter->second.is_empty() || iter->second.dne())) {
      // ignore empty peers
      continue;
    }

    // If we've requested any of this stuff, the pg_missing_t information
    // should be on its way.
    // TODO: coalsce requested_* into a single data structure
    // 已取得缺失表或正在等待任一种日志答复时避免重复查询。
    if (peer_missing.find(peer) != peer_missing.end()) {
      psdout(20) << ": osd." << peer
		 << ": we already have pg_missing_t" << dendl;
      continue;
    }
    if (peer_log_requested.find(peer) != peer_log_requested.end()) {
      psdout(20) << ": osd." << peer
		 << ": in peer_log_requested" << dendl;
      continue;
    }
    if (peer_missing_requested.find(peer) != peer_missing_requested.end()) {
      psdout(20) << ": osd." << peer
		 << ": in peer_missing_requested" << dendl;
      continue;
    }

    // Request missing
    psdout(10) << ": osd." << peer << ": requesting pg_missing_t"
	       << dendl;
    // 先登记待答对象，再请求完整日志及缺失表。
    peer_missing_requested.insert(peer);
    rctx.send_query(
      peer.osd,
      spg_t(info.pgid.pgid, peer.shard),
      pg_query_t(
	pg_query_t::FULLLOG,
	peer.shard, pg_whoami.shard,
	info.history, get_osdmap_epoch()));
    any = true;
  }
  return any;
}

/* Build the might_have_unfound set.
 *
 * This is used by the primary OSD during recovery.
 *
 * This set tracks the OSDs which might have unfound objects that the primary
 * OSD needs. As we receive pg_missing_t from each OSD in might_have_unfound, we
 * will remove the OSD from the set.
 */
// 从历史区间和已知对端建立可能持有未定位对象的集合。
void PeeringState::build_might_have_unfound()
{
  ceph_assert(might_have_unfound.empty());
  ceph_assert(is_primary());

  psdout(10) << dendl;

  // 缺少必要历史会漏查来源，先校验覆盖范围。
  check_past_interval_bounds();

  might_have_unfound = past_intervals.get_might_have_unfound(
    pg_whoami,
    pool.info.is_erasure());

  // include any (stray) peers
  // 补入当前已收到通告但未必列入历史的成员。
  for (auto p = peer_info.begin(); p != peer_info.end(); ++p)
    might_have_unfound.insert(p->first);

  psdout(15) << ": built " << might_have_unfound << dendl;
}

// 建立本轮激活事务，向副本分发进度并为对象恢复准备来源。
void PeeringState::activate(
  ObjectStore::Transaction& t,
  epoch_t activation_epoch,
  PeeringCtxWrapper &ctx)
{
  ceph_assert(!is_peered());

  // twiddle pg state
  // 撤销 down 和待通告标记，激活完成仍需等待提交。
  state_clear(PG_STATE_DOWN);

  send_notify = false;

  if (is_primary()) {
    // pwlc merged from peers may still cover entries that peering rolled
    // back
    // 主端以最终日志头限制部分写完成范围。
    consider_rollback_pwlc(pg_log.get_head());
    // Update the epoch so that pwlc used by the primary during
    // peering becomes the definitive copy of pwlc
    info.partial_writes_last_complete_epoch = get_osdmap_epoch();

    // only update primary last_epoch_started if we will go active
    // 服务集合可写时才推进本地启动代次和对应区间。
    if (acting_set_writeable()) {
      ceph_assert(cct->_conf->osd_find_best_info_ignore_history_les ||
	     info.last_epoch_started <= activation_epoch);
      info.last_epoch_started = activation_epoch;
      info.last_interval_started = info.history.same_interval_since;

      // updating last_epoch_started ensures that last_update will not
      // become divergent after activation completes.
      // 用当前更新版本初始化判断副本读冲突的提交水位。
      pg_committed_to = info.last_update;
    }
  } else if (is_acting(pg_whoami)) {
    /* update last_epoch_started on acting replica to whatever the primary sent
     * unless it's smaller (could happen if we are going peered rather than
     * active, see doc/dev/osd_internals/last_epoch_started.rst) */
    // 服务副本只接受主端给出的更晚启动代次。
    if (info.last_epoch_started < activation_epoch) {
      info.last_epoch_started = activation_epoch;
      info.last_interval_started = info.history.same_interval_since;

      // updating last_epoch_started ensures that last_update will not
      // become divergent after activation completes.
      pg_committed_to = info.last_update;
    }
  }

  auto &missing = pg_log.get_missing();

  // 新成员的共同落盘下界尚未知，先清零再收集回报。
  min_last_complete_ondisk = eversion_t(0,0);  // we don't know (yet)!
  last_update_applied = info.last_update;
  last_rollback_info_trimmed_to_applied = pg_log.get_can_rollback_to();

  need_up_thru = false;

  // write pg info, log
  dirty_info = true;
  dirty_big_info = true; // maybe

  // 监听器持有激活事件，等事务提交后再投递，届时仍需按事件代次检查是否过期。
  pl->schedule_event_on_commit(
    t,
    std::make_shared<PGPeeringEvent>(
      get_osdmap_epoch(),
      get_osdmap_epoch(),
      ActivateCommitted(
	get_osdmap_epoch(),
	activation_epoch)));

  // init complete pointer
  // 无本地缺失时完整水位可直接追到更新水位。
  if (missing.num_missing() == 0) {
    psdout(10) << "activate - no missing, moving last_complete " << info.last_complete
	     << " -> " << info.last_update << dendl;
    info.last_complete = info.last_update;
    info.stats.stats.sum.num_objects_missing = 0;
    pg_log.reset_recovery_pointers();
  } else {
    psdout(10) << "activate - not complete, " << missing << dendl;
    info.stats.stats.sum.num_objects_missing = missing.num_missing();
    // 仍有缺失时由日志定位恢复起点和连续完整边界。
    pg_log.activate_not_complete(info, pool.info.allows_ecoptimizations());
  }

  log_weirdness();

  if (is_primary()) {
    // initialize snap_trimq
    interval_set<snapid_t> to_trim;
    // 从地图按池提取待清理的快照区间。
    auto& removed_snaps_queue = get_osdmap()->get_removed_snaps_queue();
    auto p = removed_snaps_queue.find(info.pgid.pgid.pool());
    if (p != removed_snaps_queue.end()) {
      dout(20) << "activate - purged_snaps " << info.purged_snaps
	       << " removed_snaps " << p->second
	       << dendl;
      for (auto q : p->second) {
	to_trim.insert(q.first, q.second);
      }
    }
    interval_set<snapid_t> purged;
    // 只保留仍在队列中的已清理记录，并从工作集扣除。
    purged.intersection_of(to_trim, info.purged_snaps);
    to_trim.subtract(purged);

    ceph_assert(HAVE_FEATURE(upacting_features, SERVER_OCTOPUS));
    // 先续租，让后续发给副本的激活消息带上本轮期限。
    renew_lease(pl->get_mnow());
    // do not schedule until we are actually activated

    // adjust purged_snaps: PG may have been inactive while snaps were pruned
    // from the removed_snaps_queue in the osdmap.  update local purged_snaps
    // reflect only those snaps that we thought were pruned and were still in
    // the queue.
    info.purged_snaps.swap(purged);

    // start up replicas
    // 没有仍可能读旧数据的离线成员时可解除历史租约限制。
    if (prior_readable_down_osds.empty()) {
      dout(10) << "no prior_readable_down_osds to wait on, clearing ub"
	       << dendl;
      clear_prior_readable_until_ub();
    }
    info.history.refresh_prior_readable_until_ub(pl->get_mnow(),
						 prior_readable_until_ub);

    ceph_assert(!acting_recovery_backfill.empty());
    // 逐一准备每个远端参与者的激活消息和预计缺失状态。
    for (auto i = acting_recovery_backfill.begin();
	 i != acting_recovery_backfill.end();
	 ++i) {
      if (*i == pg_whoami) continue;
      pg_shard_t peer = *i;
      auto pi_it = peer_info.find(peer);
      ceph_assert(pi_it != peer_info.end());
      pg_info_t& pi = pi_it->second;

      psdout(10) << "activate peer osd." << peer << " " << pi << dendl;

      #ifdef WITH_CRIMSON
      MURef<MOSDPGLog> m;
      #else
      MRef<MOSDPGLog> m;
      #endif
      // 每个参与者都应在 GetMissing 阶段建立过缺失表，即使内容为空。
      auto pm_it = peer_missing.find(peer);
      ceph_assert(pm_it != peer_missing.end());
      pg_missing_t& pm = pm_it->second;

      // 对端尚未创建 PG 时还需传递过去区间。
      bool needs_past_intervals = pi.dne();

      // Save num_bytes for backfill reservation request, can't be negative
      // 保留非负的原字节统计，重新回填时仍用它估算空间。
      peer_bytes[peer] = std::max<int64_t>(0, pi.stats.stats.sum.num_bytes);

      // 更新水位相同只表示日志已对齐，仍可能要继续回填。
      if (pi.last_update == info.last_update) {
        // empty log
	if (!pi.last_backfill.is_max())
	  pl->get_clog_info() << info.pgid << " continuing backfill to osd."
				<< peer
				<< " from (" << pi.log_tail << "," << pi.last_update
				<< "] " << pi.last_backfill
				<< " to " << info.last_update;
	// 非空副本可只发摘要和租约，空副本仍走日志消息路径。
	if (!pi.is_empty()) {
	  psdout(10) << "activate peer osd." << peer
		     << " is up to date, queueing in pending_activators" << dendl;
          if (!info.partial_writes_last_complete.empty()) {
	    psdout(20) << "sending info to " << peer
		       << " pwlc=e" << info.partial_writes_last_complete_epoch
		       << ":" << info.partial_writes_last_complete
		       << " info=" << info
		       << dendl;
	  }
	  ctx.send_info(
	    peer.osd,
	    spg_t(info.pgid.pgid, peer.shard),
	    get_osdmap_epoch(), // fixme: use lower epoch?
	    get_osdmap_epoch(),
	    info,
	    get_lease());
	} else {
	  psdout(10) << "activate peer osd." << peer
		     << " is up to date, but sending pg_log anyway" << dendl;
	  // 空 PG 仍需日志消息来建立初始状态。
	  m = TOPNSPC::make_message<MOSDPGLog>(
	    i->shard, pg_whoami.shard,
	    get_osdmap_epoch(), info,
	    last_peering_reset);
	}
      // 日志断档、游标在起点或目标无法复用时重新开始回填。
      } else if (
	pg_log.get_tail() > pi.last_update ||
	pi.last_backfill == hobject_t() ||
        (backfill_targets.count(*i) && pi.last_backfill.is_max() &&
         !usable_backfill_targets.count(*i))) {
	/* ^ This last case covers a situation where a replica is not contiguous
	 * with the auth_log, but is contiguous with this replica.  Reshuffling
	 * the active set to handle this would be tricky, so instead we just go
	 * ahead and backfill it anyway.  This is probably preferrable in any
	 * case since the replica in question would have to be significantly
	 * behind.
         * A usable backfill target waits for its zone block to move to it, and
         * is caught up from the log.
	 */
	// backfill
	pl->get_clog_debug() << info.pgid << " starting backfill to osd." << peer
			       << " from (" << pi.log_tail << "," << pi.last_update
			       << "] " << pi.last_backfill
			       << " to " << info.last_update;

	// 复制主端的版本和历史作为新基准，对象进度另由回填游标表示。
	pi.partial_writes_last_complete = info.partial_writes_last_complete;
	pi.partial_writes_last_complete_epoch = info.partial_writes_last_complete_epoch;
	pi.last_update = info.last_update;
	pi.last_complete = info.last_update;
	// 游标归零意味着尚不能把对象空间当成已经复制完毕。
	pi.set_last_backfill(hobject_t());
	pi.last_epoch_started = info.last_epoch_started;
	pi.last_interval_started = info.last_interval_started;
	pi.history = info.history;
	pi.hit_set = info.hit_set;
        // 清空旧对象统计但保留此前估算的占用字节。
        pi.stats.stats.clear();
        pi.stats.stats.sum.num_bytes = peer_bytes[peer];

	// initialize peer with our purged_snaps.
	pi.purged_snaps = info.purged_snaps;

	m = TOPNSPC::make_message<MOSDPGLog>(
	  i->shard, pg_whoami.shard,
	  get_osdmap_epoch(), pi,
	  last_peering_reset /* epoch to create pg at */);

	// send some recent log, so that op dup detection works well.
	// 限制初始化日志条数，发送摘要和缓存摘要都要匹配实际日志尾。
	m->log.copy_up_to(cct, pg_log.get_log(),
			  cct->_conf->osd_max_pg_log_entries);
	// 摘要中的日志尾必须与截取后实际发送的范围一致。
	m->info.log_tail = m->log.tail;
	pi.log_tail = m->log.tail;  // sigh...

	// 原缺失表基于旧进度，重新回填时作废。
	pm.clear();
      } else {
	// catch up
	ceph_assert(pg_log.get_tail() <= pi.last_update);
	m = TOPNSPC::make_message<MOSDPGLog>(
	  i->shard, pg_whoami.shard,
	  get_osdmap_epoch(), info,
	  last_peering_reset /* epoch to create pg at */);
	// send new stuff to append to replicas log
	// 能接续的副本只需接收其更新水位之后的日志。
	m->log.copy_after(cct, pg_log.get_log(), pi.last_update);
      }

      // share past_intervals if we are creating the pg on the replica
      // based on whether our info for that peer was dne() *before*
      // updating pi.history in the backfill block above.
      // 给新建分片附上构造历史视图所需的区间。
      if (m && needs_past_intervals)
	m->past_intervals = past_intervals;

      // update local version of peer's missing list!
      // 按即将发送的日志推演对端缺失表，未开始回填的目标跳过。
      if (m && pi.last_backfill != hobject_t()) {
        for (auto p = m->log.log.begin(); p != m->log.log.end(); ++p) {
	  // 只处理已回填范围内的有效更新，其余对象由后续扫描覆盖。
	  if (p->soid <= pi.last_backfill &&
	      !p->is_error()) {
	    // 配对期间直接执行的删除不再作为恢复任务保留。
	    if (perform_deletes_during_peering() && p->is_delete()) {
	      pm.rm(p->soid, p->version);
	    } else {
	      // 其他变更按目标分片的写入范围更新缺失版本。
	      pm.add_next_event(*p, pool.info, peer.shard);
	    }
	  }
	}
      }

      if (m) {
	dout(10) << "activate peer osd." << peer << " sending " << m->log
		 << dendl;
	// 随日志发送租约并移交消息所有权。
	m->lease = get_lease();
	pl->send_cluster_message(peer.osd, std::move(m), get_osdmap_epoch());
      }

      // peer now has
      // 缓存的是预期对端进度，不能替代对端提交确认。
      pi.last_update = info.last_update;

      // update our missing
      // 没有剩余日志缺失时同步预计完整水位。
      if (pm.num_missing() == 0) {
	pi.last_complete = pi.last_update;
        psdout(10) << "activate peer osd." << peer << " " << pi
		   << " uptodate" << dendl;
      } else {
        psdout(10) << "activate peer osd." << peer << " " << pi
		   << " missing " << pm << dendl;
      }
    }

    // Every peer above was just sent the current info.history wholesale
    // (directly via ctx.send_info(), or embedded in the MOSDPGLog sent for
    // the empty-log/backfill/catch-up cases), so any rebuild-stats
    // transition latched before or during this peering round has already
    // reached every peer; the AdvMap retry has nothing left to do for it.
    rebuild_stats_unshared = false;

    // Set up missing_loc
    // 汇总所有参与者缺失的对象，同时收集可批量使用的完整来源。
    set<pg_shard_t> complete_shards;
    for (auto i = acting_recovery_backfill.begin();
	 i != acting_recovery_backfill.end();
	 ++i) {
      psdout(20) << "setting up missing_loc from shard " << *i
		 << " " << dendl;
      if (*i == get_primary()) {
	// 主端直接使用本地缺失表，其余分片使用刚推演的对端视图。
	missing_loc.add_active_missing(missing);
        if (!missing.have_missing())
          complete_shards.insert(*i);
      } else {
	auto peer_missing_entry = peer_missing.find(*i);
	ceph_assert(peer_missing_entry != peer_missing.end());
	missing_loc.add_active_missing(peer_missing_entry->second);
        // 远端缺失表为空还要确认回填已到末尾。
        if (!peer_missing_entry->second.have_missing() &&
	    peer_info[*i].last_backfill.is_max())
	  complete_shards.insert(*i);
      }
    }

    // If necessary, create might_have_unfound to help us find our unfound objects.
    // NOTE: It's important that we build might_have_unfound before trimming the
    // past intervals.
    might_have_unfound.clear();
    if (needs_recovery()) {
      // If only one shard has missing, we do a trick to add all others as recovery
      // source, this is considered safe since the PGLogs have been merged locally,
      // and covers vast majority of the use cases, like one OSD/host is down for
      // a while for hardware repairing
      // 仅一个成员不完整时其余完整成员可批量登记为来源。
      if (complete_shards.size() + 1 == acting_recovery_backfill.size()) {
        missing_loc.add_batch_sources_info(complete_shards, ctx.handle);
      } else {
        // 多个成员缺失时逐个核对本地和远端的对象版本。
        missing_loc.add_source_info(pg_whoami, info, pg_log.get_missing(),
				    ctx.handle);
        for (auto i = acting_recovery_backfill.begin();
	     i != acting_recovery_backfill.end();
	     ++i) {
	  if (*i == pg_whoami) continue;
	  psdout(10) << ": adding " << *i << " as a source" << dendl;
	  auto pi_it = peer_info.find(*i);
	  ceph_assert(pi_it != peer_info.end());
	  auto pm_it = peer_missing.find(*i);
	  ceph_assert(pm_it != peer_missing.end());
	  // 结合对端回填边界和缺失版本，逐对象验证能否作为恢复来源。
	  missing_loc.add_source_info(
	    *i,
	    pi_it->second,
	    pm_it->second,
            ctx.handle);
        }
      }
      // 服务集合之外已取得缺失表的对端也可能持有需要的版本。
      for (auto i = peer_missing.begin(); i != peer_missing.end(); ++i) {
	if (is_acting_recovery_backfill(i->first))
	  continue;
	auto pi_it = peer_info.find(i->first);
	ceph_assert(pi_it != peer_info.end());
	search_for_missing(
	  pi_it->second,
	  i->second,
	  i->first,
	  ctx);
      }

      // 先扩展历史候选，再对尚未查明的来源发起查询。
      build_might_have_unfound();

      // Always call now so update_calc_stats() will be accurate
      discover_all_missing(ctx.msgs);

    }

    // num_objects_degraded if calculated should reflect this too, unless no
    // missing and we are about to go clean.
    // 成员数量不足与对象是否有缺失分别标记。
    if (get_osdmap()->get_pg_size(info.pgid.pgid) > actingset.size()) {
      state_set(PG_STATE_UNDERSIZED);
    }

    // 主端先进入激活中，收齐提交确认后还要检查预合并状态和可写性。
    state_set(PG_STATE_ACTIVATING);
    // 将待清理快照集合的所有权移交给监听器。
    pl->on_activate(std::move(to_trim));
  } else {
    // 副本由监听器准备本地激活工作，不承担主端的来源搜索。
    pl->on_replica_activate();
  }
  // 集合可写时在当前事务中推进日志并处理回滚材料。
  if (acting_set_writeable()) {
    PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
    pg_log.roll_forward(&info, rollbacker.get());
  }
}

// 将最新启动历史和租约分享给所有远端恢复参与者。
void PeeringState::share_pg_info()
{
  psdout(10) << "share_pg_info" << dendl;

  // 发送前按当前单调时间刷新旧租约剩余时长。
  info.history.refresh_prior_readable_until_ub(pl->get_mnow(),
					       prior_readable_until_ub);
  rebuild_stats_unshared = false;

  // share new pg_info_t with replicas
  ceph_assert(!acting_recovery_backfill.empty());
  for (auto pg_shard : acting_recovery_backfill) {
    if (pg_shard == pg_whoami) continue;
    // 更新已有对端缓存，不为未知成员凭空创建摘要。
    if (auto peer = peer_info.find(pg_shard); peer != peer_info.end()) {
      peer->second.last_epoch_started = info.last_epoch_started;
      peer->second.last_interval_started = info.last_interval_started;
      peer->second.history.merge(info.history);
    }
    auto m = TOPNSPC::make_message<MOSDPGInfo2>(spg_t{info.pgid.pgid, pg_shard.shard},
			  info,
			  get_osdmap_epoch(),
			  get_osdmap_epoch(),
			  std::optional<pg_lease_t>{get_lease()},
			  std::nullopt);
    pl->send_cluster_message(pg_shard.osd, std::move(m), get_osdmap_epoch());
  }
}

// 将权威日志移交 PGLog，合并产生的对象操作写入同一事务。
void PeeringState::merge_log(
  ObjectStore::Transaction& t, pg_info_t &oinfo, pg_log_t&& olog,
  pg_shard_t from)
{
  // 从监听器取得绑定该事务的日志处理器。
  PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
  // PGLog 要求日志范围相交，单独补齐旧历史不改本地缺失表，回退分歧或追加新记录则可能改变它。
  pg_log.merge_log(
    oinfo, std::move(olog), from, info, pool.info, pg_whoami,
    rollbacker.get(), dirty_info, dirty_big_info,
    pool.info.allows_ecoptimizations());
}

// 把本地分歧后缀回退到指定版本，并同步摘要脏位。
void PeeringState::rewind_divergent_log(
  ObjectStore::Transaction& t, eversion_t newhead)
{
  PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
  pg_log.rewind_divergent_log(
    newhead, info, rollbacker.get(), dirty_info, dirty_big_info,
    pool.info.allows_ecoptimizations(), pg_whoami, pool.info);
}


// 副本按主端摘要合并历史并对齐已清理快照集合。
void PeeringState::proc_primary_info(
  ObjectStore::Transaction &t, const pg_info_t &oinfo)
{
  ceph_assert(!is_primary());

  update_history(oinfo.history);
  // 本地统计有效且留有校验错误时一起清零各级错误数。
  if (!info.stats.stats_invalid && info.stats.stats.sum.num_scrub_errors) {
    info.stats.stats.sum.num_scrub_errors = 0;
    info.stats.stats.sum.num_shallow_scrub_errors = 0;
    info.stats.stats.sum.num_deep_scrub_errors = 0;
    dirty_info = true;
  }

  // 快照集合变化时摘要和扩展元数据都需写回。
  if (!(info.purged_snaps == oinfo.purged_snaps)) {
    psdout(10) << "updating purged_snaps to "
	       << oinfo.purged_snaps
	       << dendl;
    info.purged_snaps = oinfo.purged_snaps;
    dirty_info = true;
    dirty_big_info = true;
  }
}

// 以确认的接续版本重设终点不匹配的部分写范围。
void PeeringState::consider_adjusting_pwlc(eversion_t last_complete)
{
  for (const auto & [shard, versionrange] :
	 info.partial_writes_last_complete) {
    auto [fromversion, toversion] = versionrange;
    // 已超过范围时将起止点同时移动到新水位。
    if (last_complete > toversion) {
      // Full writes are being rolled forward, eventually
      // partial_write will be called to advance pwlc, but we need
      // to preempt that here before proc_master_log considers
      // rolling forward partial writes
      info.partial_writes_last_complete[shard] = std::pair(last_complete,
							   last_complete);
      psdout(10) << "shard " << shard << " pwlc rolled forward to "
		 << info.partial_writes_last_complete[shard] << dendl;
    // 落在旧终点之前时也重新建立单点基准。
    } else if (last_complete < toversion) {
      // A divergent update has advanced pwlc adhead of last_complete,
      // roll backwards to the last completed full write and then
      // let proc_master_log roll forward partial writes
      info.partial_writes_last_complete[shard] = std::pair(last_complete,
							   last_complete);
      psdout(10) << "shard " << shard << " pwlc rolled backward to "
		 << info.partial_writes_last_complete[shard] << dendl;
    }
  }
}

// 回退部分写进度时尽可能保留仍可信的前缀。
void PeeringState::consider_rollback_pwlc(eversion_t last_complete)
{
  for (const auto & [shard, versionrange] :
	 info.partial_writes_last_complete) {
    auto [fromversion, toversion] = versionrange;
    // 序号早于原起点时整个范围都不可复用。
    if (last_complete.version < fromversion.version) {
      // It is possible that we need to rollback pwlc, this can happen if
      // peering is attempted with an OSD missing but does not manage to
      // activate (typically because of a wait upthru) before the missing
      // OSD returns
      info.partial_writes_last_complete[shard] = std::pair(last_complete,
							   last_complete);
      psdout(10) << "shard " << shard << " pwlc rolled back to "
		 << info.partial_writes_last_complete[shard] << dendl;
    // 否则只截短超出新水位的终点。
    } else if (last_complete < toversion) {
      info.partial_writes_last_complete[shard].second = last_complete;
      psdout(10) << "shard " << shard << " pwlc rolled back to "
		 << info.partial_writes_last_complete[shard] << dendl;
    }
  }
}

// 尚未完成配对的主端在这里接纳所选来源的日志和缺失表。
void PeeringState::proc_master_log(
  ObjectStore::Transaction& t, pg_info_t &oinfo,
  pg_log_t&& olog, pg_missing_t&& omissing, pg_shard_t from)
{
  psdout(10) << "proc_master_log for osd." << from << ": "
	     << olog << " " << omissing << dendl;
  ceph_assert(!is_peered() && is_primary());

  // 先补齐来源因部分写而跳过的逻辑版本，再比较日志头。
  if (info.partial_writes_last_complete.contains(from.shard)) {
    apply_pwlc(info.partial_writes_last_complete[from.shard], from, oinfo,
	       &olog);
  }

  const pg_log_entry_t* head_log_entry = nullptr;
  bool invalidate_stats = false;

  // For partial writes we may be able to keep some of the divergent entries
  // 优化编码下远端日志较短，需辨别本地后缀中哪些写入仍可保留。
  if (pool.info.allows_ecoptimizations() && (olog.head < pg_log.get_head())) {
    // Iterate backwards to divergence
    auto p = pg_log.get_log().log.end();
    // 逆向定位不晚于远端逻辑头的最近本地条目。
    while (p != pg_log.get_log().log.begin()) {
      --p;
      if (p->version <= olog.head) {
        if (p->version == olog.head) {
          head_log_entry = &(*p);
        }
        break;
      }
    }
    // 分裂后本地可能没有实体条目，此时无后缀可用来延长对端日志。
    if (p == pg_log.get_log().log.end()) {
      // Empty log - probably due to a PG split - nothing to do
    } else {
      // After a PG split there may be gaps in the log where entries were
      // split to the other PG. This can result in olog.head being ahead
      // of p->version. So long as there are no entries in olog between
      // p->version and olog.head we can still try to wind forward
      // partially written entries
      // 远端无实体条目时按本地可衔接位置或日志尾重设部分写基准。
      if (olog.log.empty()) {
	if (p->version <= olog.head) {
	  consider_adjusting_pwlc(p->version);
	  ++p;
	} else {
	  consider_adjusting_pwlc(pg_log.get_tail());
	}
      } else {
	// 比较远端最后一条实际记录与本地候选，确定后缀扫描起点。
	const eversion_t olast = olog.log.back().version;
	if (olast == p->version ||
	    (olast < p->version && p->version <= olog.head)) {
	  // Normal case - both logs have entry p->version, or olog has
	  // no entries between p->version and olog.head
	  consider_adjusting_pwlc(p->version);
	  ++p;
	} else if (olast < p->version) {
	  // Divergence is before the oldest entry both logs share
	  consider_adjusting_pwlc(pg_log.get_tail());
	} else {
	  // Other log is ahead of the primary log - give up
	  // 无法按此位置接续时跳过后缀扩展。
	  p = pg_log.get_log().log.end();
	}
      }
    }
    // See if we can wind forward partially written entries
    map<pg_shard_t, pg_info_t> all_info(peer_info.begin(), peer_info.end());
    all_info[pg_whoami] = info;
    epoch_t max_last_epoch_started;
    eversion_t min_last_update_acceptable;
    // 用所有分片摘要重新计算本轮可信的启动和更新门槛。
    calculate_maxles_and_minlua(all_info,
				max_last_epoch_started,
				min_last_update_acceptable);
    PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
    shard_id_set shards_currently_present;
    // 只把达到两个门槛的编码位置计入当前可用证据。
    for (auto&& [pg_shard, pi] : all_info) {
      if ((pi.last_update >= min_last_update_acceptable) &&
	  (pi.last_epoch_started >= max_last_epoch_started)) {
	shards_currently_present.insert(pg_shard.shard);
      }
    }
    while (p != pg_log.get_log().log.end()) {
      // 这次写入本应落到日志来源时，不能再用稀疏日志解释缺口。
      if (p->is_written_shard(pool.info.get_relative_shard(from.shard))) {
        psdout(10) << "entry " << p->version << " has written shards "
		   << p->written_shards << " so is divergent" << dendl;
	// This entry was meant to be written on from, this is the first
	// divergent entry
	break;
      }
      // Test if enough shards have the update
      shard_id_set shards_with_update;
      shard_id_set shards_without_update;
      // 按编码位置汇总实际写入对象，任一实例追齐即可证明该位置已更新。
      for (auto&& [pg_shard, pi] : all_info) {
	psdout(20) << "version " << p->version
		   << " testing osd " << pg_shard
		   << " written=" << p->written_shards << dendl;
        if (p->is_written_shard(pool.info.get_relative_shard(pg_shard.shard))) {
	  if (pi.last_update < p->version) {
	    if (!shards_with_update.contains(pg_shard.shard)) {
	      shards_without_update.insert(pg_shard.shard);
	    }
	  } else {
	    // 同位置已有实例达到所需版本时，撤销此前的缺写推断。
	    shards_with_update.insert(pg_shard.shard);
	    shards_without_update.erase(pg_shard.shard);
	  }
	}
      }
      psdout(20) << "shards_with_update=" << shards_with_update
		 << " shards_without_update=" << shards_without_update
		 << " shards_currently_present=" << shards_currently_present
		 << dendl;
      // 仍在场的应写分片缺少这次更新时停止延长远端日志头。
      if (!shard_id_set::intersection(shards_without_update,
				      shards_currently_present).empty()) {
	// One or more of the currently present shards is missing this write - this
	// is the first divergent entry
	break;
      }
      // This entry can be kept, only shards that didn't participate in
      // the partial write or are not currently present missed the update.
      // If shards are not currently present there are still enough remaining
      // shards to reconstruct the data.
      psdout(20) << "keeping entry " << p->version << dendl;
      // 延长日志头后原统计未必对应新版本，先标记待核。
      invalidate_stats = true;
      eversion_t previous_version;
      // 首条记录以前的版本由日志尾表示。
      if (p == pg_log.get_log().log.begin()) {
	previous_version = pg_log.get_tail();
      } else {
	previous_version = std::prev(p)->version;
      }
      // 登记该次部分写并逐条推进可接受的日志头。
      rollbacker.get()->partial_write(&info, previous_version, *p);
      olog.head = p->version;
      head_log_entry = &(*p);

      // Process the next entry
      ++p;
    }
  }

  // Find the version we want to roll forwards to
  // Iterate over all shards and see if any have a last_update equal to where we want to roll to
  // Copy the stats for this shard into oinfo
  // Set invalidate_stats to false again if we do copy these stats
  // We will only copy stats if they are copied from a primary, or if they are
  // copied from a non-primary where the last write was a non-partial write
  // as the stats of non-primaries are stale after partial writes on objects with clones
  // 尝试寻找版本恰好匹配新日志头且有资格提供统计的成员。
  if (invalidate_stats && pool.info.allows_ecoptimizations()) {
    for (const auto& [shard, my_info] : peer_info) {
      if (invalidate_stats && my_info.stats.version == olog.head &&
          (!pool.info.is_nonprimary_shard(shard.shard) ||
           (head_log_entry &&
            head_log_entry->is_written_shard(pool.info.get_relative_shard(shard.shard))))) {
        // 复用匹配版本的统计后无需继续寻找替代来源。
        oinfo.stats = my_info.stats;
        invalidate_stats = false;
        psdout(10) << "keeping stats for " << shard
                   << " (wanted last update: " << olog.head
                   << ", stats version: " << my_info.stats.version
                   << ", shard last update: " << my_info.last_update << ")."
                   << " Stats: ";

        JSONFormatter f;
        oinfo.stats.dump(&f);
        f.flush(*_dout);

        *_dout << dendl;
      } else {
        psdout(20) << "not using stats for " << shard
                   << " (wanted last update: " << olog.head
                   << ", stats version: " << my_info.stats.version
                   << ", shard last update: " << my_info.last_update << ")."
                   << " Stats: ";

        JSONFormatter f;
        my_info.stats.dump(&f);
        f.flush(*_dout);

        *_dout << dendl;
      }
    }
  }

  // merge log into our own log to build master log.  no need to
  // make any adjustments to their missing map; we are taking their
  // log to be authoritative (i.e., their entries are by definitely
  // non-divergent).
  // 将修正后的日志交给 PGLog 合并，处理本地分歧和缺失变化。
  merge_log(t, oinfo, std::move(olog), from);
  // 非主编码来源没有参与头部写入时，其统计仍可能不可信。
  if (info.last_backfill.is_max() &&
      (pool.info.allows_ecoptimizations() &&
       pool.info.is_nonprimary_shard(from.shard) &&
      (!head_log_entry ||
       !head_log_entry->is_written_shard(pool.info.get_relative_shard(from.shard))))){
    invalidate_stats = true;
  }

  // 本轮即使找到可用统计也不能清除其他原因留下的无效标记。
  info.stats.stats_invalid |= invalidate_stats;
  increment_stats_invalidations_counter(rs_process_log_stats_invalidated,
                                        invalidate_stats);
  if (invalidate_stats)
  {
    psdout(10) << "invalidating stats for " << pg_whoami << dendl;
  }
  // 缓存来源摘要并将其纳入未定位对象的候选。
  peer_info[from] = oinfo;
  psdout(10) << " peer osd." << from << " now " << oinfo
	     << " " << omissing << dendl;
  might_have_unfound.insert(from);

  // our log is now authoritative - update pwlc information based
  // on the log head
  // 按合并后的实际日志头收缩部分写范围。
  consider_rollback_pwlc(pg_log.get_head());

  // See doc/dev/osd_internals/last_epoch_started
  // 启动代次与区间分别取较新值，历史另行合并。
  if (oinfo.last_epoch_started > info.last_epoch_started) {
    info.last_epoch_started = oinfo.last_epoch_started;
    dirty_info = true;
  }
  if (oinfo.last_interval_started > info.last_interval_started) {
    info.last_interval_started = oinfo.last_interval_started;
    dirty_info = true;
  }
  update_history(oinfo.history);
  ceph_assert(cct->_conf->osd_find_best_info_ignore_history_les ||
	 info.last_epoch_started >= info.history.last_epoch_started);

  // 来源的缺失表按分片单独保存，本地缺失表已由 PGLog 按合并结果维护。
  peer_missing[from].claim(std::move(omissing));
}

// 主端用已确定的本地历史校正副本摘要和缺失表。
void PeeringState::proc_replica_log(
  pg_info_t &oinfo,
  pg_log_t &olog,
  pg_missing_t&& omissing,
  pg_shard_t from)
{
  psdout(10) << "proc_replica_log for osd." << from << ": "
	     << oinfo << " " << olog << " " << omissing << dendl;

  // 比较日志前先补上该编码位置可以跳过的逻辑版本。
  if (info.partial_writes_last_complete.contains(from.shard)) {
    apply_pwlc(info.partial_writes_last_complete[from.shard], from, oinfo,
	       &olog);
  }
  // 对端日志头早于本地日志尾或与本地头相同时，PGLog 跳过分歧检查。
  pg_log.proc_replica_log(oinfo, olog, omissing, from, pg_whoami, pool.info.allows_ecoptimizations(), pool.info);

  // 缓存校正后的摘要，再汇合部分写证据。
  peer_info[from] = oinfo;
  update_peer_info(from, oinfo);
  psdout(10) << " peer osd." << from << " now "
	     << oinfo << " " << omissing << dendl;
  might_have_unfound.insert(from);

  for (auto i = omissing.get_items().begin();
       i != omissing.get_items().end();
       ++i) {
    psdout(20) << " after missing " << i->first
	       << " need " << i->second.need
	       << " have " << i->second.have << dendl;
  }
  // 接管修正后的对象缺失版本，供激活及后续恢复使用。
  peer_missing[from].claim(std::move(omissing));
}

/**
* Update min_last_complete_ondisk to the minimum
* last_complete_ondisk version informed by each peer.
*/
// 收齐参与者的落盘完整水位后才更新共同下界。
void PeeringState::calc_min_last_complete_ondisk() {
  ceph_assert(!acting_recovery_backfill.empty());
  // 从本地值开始取最小值，主端无需再查远端表。
  eversion_t min = last_complete_ondisk;
  for (const auto& pg_shard : acting_recovery_backfill) {
    if (pg_shard == get_primary()) {
      continue;
    }
    // 缺少任一参与者回报时保留原下界，不能只用已回复者计算。
    if (peer_last_complete_ondisk.count(pg_shard) == 0) {
      psdout(20) <<  "no complete info on: "
                 << pg_shard << dendl;
      return;
    }
    // 取各参与者与主端的最小值，最慢的一方限制常规日志裁剪。
    if (peer_last_complete_ondisk[pg_shard] < min) {
      min = peer_last_complete_ondisk[pg_shard];
    }
  }
  if (min != min_last_complete_ondisk) {
    psdout(20) << "last_complete_ondisk is "
               << "updated to: " << min
               << " from: " << min_last_complete_ondisk
               << dendl;
    min_last_complete_ondisk = min;
  }
}

// 只接受主端的摘要查询，将目标与当前摘要配对供通告使用。
void PeeringState::fulfill_info(
  pg_shard_t from, const pg_query_t &query,
  pair<pg_shard_t, pg_info_t> &notify_info)
{
  ceph_assert(from == primary);
  ceph_assert(query.type == pg_query_t::INFO);

  // info
  psdout(10) << "sending info" << dendl;
  notify_info = make_pair(from, info);
}

// 副本响应日志查询，同时附上本地缺失表和原查询代次。
void PeeringState::fulfill_log(
  pg_shard_t from, const pg_query_t &query, epoch_t query_epoch)
{
  psdout(10) << "log request from " << from << dendl;
  ceph_assert(from == primary);
  ceph_assert(query.type != pg_query_t::INFO);

  auto mlog = TOPNSPC::make_message<MOSDPGLog>(
    from.shard, pg_whoami.shard,
    get_osdmap_epoch(),
    info, query_epoch);
  mlog->missing = pg_log.get_missing();

  // primary -> other, when building master log
  if (query.type == pg_query_t::LOG) {
    psdout(10) << " sending info+missing+log since " << query.since
	       << dendl;
    // 非零起点已经被裁掉时记录异常并退回当前保留的全部日志。
    if (query.since != eversion_t() && query.since < pg_log.get_tail()) {
      pl->get_clog_error() << info.pgid << " got broken pg_query_t::LOG since "
			     << query.since
			     << " when my log.tail is " << pg_log.get_tail()
			     << ", sending full log instead";
      mlog->log = pg_log.get_log();           // primary should not have requested this!!
    } else
      // 正常增量查询排除起点本身。
      mlog->log.copy_after(cct, pg_log.get_log(), query.since);
  }
  // 完整查询也只能返回本地尚未裁掉的记录。
  else if (query.type == pg_query_t::FULLLOG) {
    psdout(10) << " sending info+missing+full log" << dendl;
    mlog->log = pg_log.get_log();
  }

  psdout(10) << " sending " << mlog->log << " " << mlog->missing << dendl;

  pl->send_cluster_message(from.osd, std::move(mlog), get_osdmap_epoch(), true);
}

// 按查询类型选择通告或日志回复，两条路径都先合并历史。
void PeeringState::fulfill_query(const MQuery& query, PeeringCtxWrapper &rctx)
{
  if (query.query.type == pg_query_t::INFO) {
    pair<pg_shard_t, pg_info_t> notify_info;
    // note this refreshes our prior_readable_until_ub value
    update_history(query.query.history);
    fulfill_info(query.from, query.query, notify_info);
    // 摘要通告携带原查询代次、本地地图代次、历史区间和本地能力。
    rctx.send_notify(
      notify_info.first.osd,
      pg_notify_t(
	notify_info.first.shard, pg_whoami.shard,
	query.query_epoch,
	get_osdmap_epoch(),
	notify_info.second,
	past_intervals,
	local_pg_acting_features));
  } else {
    update_history(query.query.history);
    fulfill_log(query.from, query.query, query.query_epoch);
  }
}

// 恢复结束后按实际成员数决定能否将本轮记为 clean。
void PeeringState::try_mark_clean()
{
  // 达到池要求的分片数才推进 clean 历史并丢弃旧区间。
  if (actingset.size() == get_osdmap()->get_pg_size(info.pgid.pgid)) {
    state_clear(PG_STATE_FORCED_BACKFILL | PG_STATE_FORCED_RECOVERY);
    state_set(PG_STATE_CLEAN);
    info.history.last_epoch_clean = get_osdmap_epoch();
    info.history.last_interval_clean = info.history.same_interval_since;
    // 本轮已具备完整冗余，过去区间不再用于下一轮追溯。
    past_intervals.clear();
    dirty_big_info = true;
    dirty_info = true;
  }

  // 只完成配对但未开放服务的 PG 可能正在等合并。
  if (!is_active() && is_peered()) {
    if (is_clean()) {
      bool target;
      if (pool.info.is_pending_merge(info.pgid.pgid, &target)) {
	// 合并目标要上报启动和清洁代次，来源只需上报更新版本。
	if (target) {
	  psdout(10) << "ready to merge (target)" << dendl;
	  pl->set_ready_to_merge_target(
	    info.last_update,
	    info.history.last_epoch_started,
	    info.history.last_epoch_clean);
	} else {
	  psdout(10) << "ready to merge (source)" << dendl;
	  pl->set_ready_to_merge_source(info.last_update);
	}
      }
    } else {
      psdout(10) << "not clean, not ready to merge" << dendl;
      // we should have notified OSD in Active state entry point
    }
  }

  // 即使暂时不能标记 clean，本次强制调度也到此结束。
  state_clear(PG_STATE_FORCED_RECOVERY | PG_STATE_FORCED_BACKFILL);

  // publish_stats_to_osd() must run before share_pg_info(): it's what
  // actually closes/records a just-finished vulnerability-window or
  // active-rebuild episode. share_pg_info() sends info.history to every
  // peer wholesale. Otherwise, replicas would receive the pre-close view
  // and if this OSD then stops being primary before anything else re-shares
  // info (a scrub, an interval change), a promoted peer inherits that stale,
  // still-open state and records a second, inflated duration for the same
  // already-closed episode, spanning all the way back to the original onset.
  // 发布统计可能更新历史，必须先完成再把历史发给副本。
  pl->publish_stats_to_osd();
  share_pg_info();
  // 发给对端的摘要准备好后清除本轮恢复目标。
  clear_recovery_state();
}

// 按分裂位数划分日志，分别重算父子 PG 的完整边界和布局。
void PeeringState::split_into(
  pg_t child_pgid, PeeringState *child, unsigned split_bits)
{
  bool ec_optimizations_enabled = pool.info.allows_ecoptimizations();

  // splits should be blocked to both the source and target pool
  // while it is migrating
  // 池迁移过程不允许同时拆分 PG。
  ceph_assert(!pool.info.is_migrating());

  child->update_osdmap_ref(get_osdmap());
  child->pool = pool;

  // Log
  // 按相同的分裂位数划分日志与缺失表，再从各自日志头取更新版本。
  pg_log.split_into(child_pgid, split_bits, &(child->pg_log));
  child->info.last_complete = info.last_complete;

  info.last_update = pg_log.get_head();
  child->info.last_update = child->pg_log.get_head();

  child->info.last_user_version = info.last_user_version;

  // fix up pwlc - it may refer to log entries that are no longer in the log
  // 继承部分写记录后分别按拆出的日志调整范围。
  child->info.partial_writes_last_complete = info.partial_writes_last_complete;
  child->info.partial_writes_last_complete_epoch = info.partial_writes_last_complete_epoch;
  // 部分写的区间要与当前 PG 实际保留的记录相符。
  pg_log.split_pwlc(info);
  child->pg_log.split_pwlc(child->info);

  info.log_tail = pg_log.get_tail();
  child->info.log_tail = child->pg_log.get_tail();

  // reset last_complete, we might have modified pg_log & missing above
  // 父子缺失对象不同，不能共用原完整进度。
  pg_log.reset_complete_to(&info, ec_optimizations_enabled);
  child->pg_log.reset_complete_to(&child->info, ec_optimizations_enabled);

  // Info
  // 子 PG 继承已有历史，创建代次改为当前地图。
  child->info.history = info.history;
  child->info.history.epoch_created = get_osdmap_epoch();
  child->info.purged_snaps = info.purged_snaps;

  // 原回填已结束时子 PG 可继承结束哨兵。
  if (info.last_backfill.is_max()) {
    child->info.set_last_backfill(hobject_t::get_max());
  } else {
    // restart backfill on parent and child to be safe.  we could
    // probably do better in the bitwise sort case, but it's more
    // fragile (there may be special work to do on backfill completion
    // in the future).
    // 部分回填的游标无法直接按分裂位拆分，两边都从头开始。
    info.set_last_backfill(hobject_t());
    child->info.set_last_backfill(hobject_t());
    // restarting backfill implies that the missing set is empty,
    // since it is only used for objects prior to last_backfill
    pg_log.reset_backfill();
    child->pg_log.reset_backfill();
  }

  // 原汇总不能精确代表任一新范围，父子统计均需重算。
  child->info.stats = info.stats;
  child->info.stats.parent_split_bits = split_bits;
  info.stats.stats_invalid = true;
  child->info.stats.stats_invalid = true;
  child->info.stats.objects_trimmed = 0;
  child->info.stats.snaptrim_duration = 0.0;
  child->info.last_epoch_started = info.last_epoch_started;
  child->info.last_interval_started = info.last_interval_started;

  increment_stats_invalidations_counter(rs_pg_split_parent_stats_invalidated,
                                        info.stats.stats_invalid);
  increment_stats_invalidations_counter(rs_pg_split_child_stats_invalidated,
                                        child->info.stats.stats_invalid);

  // There can't be recovery/backfill going on now
  int primary, up_primary;
  vector<int> newup, newacting;
  // 依据子 PG 的标识独立查询目标和实际布局。
  get_osdmap()->pg_to_up_acting_osds(
    child->info.pgid.pgid, &newup, &up_primary, &newacting, &primary);
  child->init_primary_up_acting(
    newup,
    newacting,
    up_primary,
    primary);
  child->role = OSDMap::calc_pg_role(pg_whoami, child->acting);

  // this comparison includes primary rank via pg_shard_t
  // 仅主端确实变化时重置主端稳定起点。
  if (get_primary() != child->get_primary())
    child->info.history.same_primary_since = get_osdmap_epoch();

  child->info.stats.up = newup;
  child->info.stats.up_primary = up_primary;
  child->info.stats.acting = newacting;
  child->info.stats.acting_primary = primary;
  child->info.stats.mapping_epoch = get_osdmap_epoch();

  // History
  // 复制过去区间，再按子 PG 的新成员初始化租约和能力。
  child->past_intervals = past_intervals;

  child->on_new_interval();

  // 新分片若非主端，需要在地图激活时主动通告。
  child->send_notify = !child->is_primary();

  // 将父子两侧摘要和区间变更均列入待写集合。
  child->dirty_info = true;
  child->dirty_big_info = true;
  dirty_info = true;
  dirty_big_info = true;
}

// 合并各来源 PG 的日志与历史，无法证明完整时强制重新回填。
void PeeringState::merge_from(
  map<spg_t,PeeringState *>& sources,
  PeeringCtx &rctx,
  unsigned split_bits,
  const pg_merge_meta_t& last_pg_merge_meta)
{
  // merges should be blocked to both the source and target pool
  // while it is migrating
  ceph_assert(!pool.info.is_migrating());

  bool incomplete = false;
  // 先检查目标自身是否已补齐且实际存在。
  if (info.last_complete != info.last_update ||
      info.is_incomplete() ||
      info.dne()) {
    psdout(10) << "target incomplete" << dendl;
    incomplete = true;
  }
  // 有合并元数据时还需核对父子关系和准备阶段记录的版本。
  if (last_pg_merge_meta.source_pgid != pg_t()) {
    if (info.pgid.pgid != last_pg_merge_meta.source_pgid.get_parent()) {
      psdout(10) << "target doesn't match expected parent "
		 << last_pg_merge_meta.source_pgid.get_parent()
		 << " of source_pgid " << last_pg_merge_meta.source_pgid
		 << dendl;
      incomplete = true;
    }
    if (info.last_update != last_pg_merge_meta.target_version) {
      psdout(10) << "target version doesn't match expected "
	       << last_pg_merge_meta.target_version << dendl;
      incomplete = true;
    }
  }

  PGLog::LogEntryHandlerRef handler{pl->get_log_handler(rctx.transaction)};
  // 先处理回滚材料，再临时对齐完整水位以允许裁剪旧日志。
  pg_log.roll_forward(&info, handler.get());

  info.last_complete = info.last_update;  // to fake out trim()
  pg_log.reset_recovery_pointers();
  const bool migration_src = pool.info.is_migration_src();
  pg_log.trim(info.last_update, info, true, false, migration_src);

  vector<PGLog*> log_from;
  for (auto& i : sources) {
    auto& source = i.second;
    // 来源缺席时保留不完整标记，继续汇集可用来源。
    if (!source) {
      psdout(10) << "source " << i.first << " missing" << dendl;
      incomplete = true;
      continue;
    }
    if (source->info.last_complete != source->info.last_update ||
	source->info.is_incomplete() ||
	source->info.dne()) {
      psdout(10) << "source " << source->pg_whoami
		 << " incomplete"
		 << dendl;
      incomplete = true;
    }
    // 来源身份和版本都必须与合并时的记录吻合。
    if (last_pg_merge_meta.source_pgid != pg_t()) {
      if (source->info.pgid.pgid != last_pg_merge_meta.source_pgid) {
	dout(10) << "source " << source->info.pgid.pgid
		 << " doesn't match expected source pgid "
		 << last_pg_merge_meta.source_pgid << dendl;
	incomplete = true;
      }
      if (source->info.last_update != last_pg_merge_meta.source_version) {
	dout(10) << "source version doesn't match expected "
		 << last_pg_merge_meta.target_version << dendl;
	incomplete = true;
      }
    }

    // prepare log
    // 使用来源自己的处理器，在同一合并事务内清理其日志。
    PGLog::LogEntryHandlerRef handler{
      source->pl->get_log_handler(rctx.transaction)};
    source->pg_log.roll_forward(&info, handler.get());
    // 临时抬高完整水位只为裁剪，真实缺口已由合并检查单独保留。
    source->info.last_complete = source->info.last_update;  // to fake out trim()
    source->pg_log.reset_recovery_pointers();
    source->pg_log.trim(source->info.last_update, source->info, true, false, migration_src);
    log_from.push_back(&source->pg_log);

    // combine stats
    // 合并统计并以各方最高版本为合并基准。
    info.stats.add(source->info.stats);

    // pull up last_update
    info.last_update = std::max(info.last_update, source->info.last_update);

    // adopt source's PastIntervals if target has none.  we can do this since
    // pgp_num has been reduced prior to the merge, so the OSD mappings for
    // the PGs are identical.
    // 目标没有区间记录时从有历史的来源补入。
    if (past_intervals.empty() && !source->past_intervals.empty()) {
      psdout(10) << "taking source's past_intervals" << dendl;
      past_intervals = source->past_intervals;
    }

    // merge pwlc - reset
    // 旧分片范围不能横跨合并边界，统一重置到新基准。
    if (!info.partial_writes_last_complete.empty()) {
      for (auto &&[shard, versionrange] :
	   info.partial_writes_last_complete) {
	auto &&[old_v,  new_v] = versionrange;
	old_v = new_v = info.last_update;
      }
      info.partial_writes_last_complete_epoch = get_osdmap_epoch();
      psdout(10) << "merged pwlc=e" << info.partial_writes_last_complete_epoch
		 << ":" << info.partial_writes_last_complete << dendl;
    }
  }

  info.last_complete = info.last_update;
  info.log_tail = info.last_update;
  // 日志水位对齐不代表对象齐全，校验失败必须重置回填游标。
  if (incomplete) {
    info.last_backfill = hobject_t();
  }

  // merge logs
  // PGLog 清空旧缺失表、合并日志并重建索引，要求后续重写日志。
  pg_log.merge_from(log_from, info.last_update);

  // make sure we have a meaningful last_epoch_started/clean (if we were a
  // placeholder)
  // 占位目标没有创建历史时借用来源历史。
  if (info.history.epoch_created == 0) {
    // start with (a) source's history, since these PGs *should* have been
    // remapped in concert with each other...
    info.history = sources.begin()->second->info.history;

    // we use the last_epoch_{started,clean} we got from
    // the caller, which are the epochs that were reported by the PGs were
    // found to be ready for merge.
    // 以合并准备阶段记录的共同代次覆盖来源单方进度。
    info.history.last_epoch_clean = last_pg_merge_meta.last_epoch_clean;
    info.history.last_epoch_started = last_pg_merge_meta.last_epoch_started;
    info.last_epoch_started = last_pg_merge_meta.last_epoch_started;
    psdout(10) << "set les/c to "
	       << last_pg_merge_meta.last_epoch_started << "/"
	       << last_pg_merge_meta.last_epoch_clean
	       << " from pool last_dec_*, source pg history was "
	       << sources.begin()->second->info.history
	       << dendl;

    // above we have pulled down source's history and we need to check
    // history.epoch_created again to confirm that source is not a placeholder
    // too. (peering requires a sane history.same_interval_since value for any
    // non-newly created pg and below here we know we are basically iterating
    // back a series of past maps to fake a merge process, hence we need to
    // fix history.same_interval_since first so that start_peering_interval()
    // will not complain)
    // 两边都是占位时仍需给后续区间检查提供起点。
    if (info.history.epoch_created == 0) {
      dout(10) << "both merge target and source are placeholders,"
               << " set sis to lec " << info.history.last_epoch_clean
               << dendl;
      info.history.same_interval_since = info.history.last_epoch_clean;
    }

    // if the past_intervals start is later than last_epoch_clean, it
    // implies the source repeered again but the target didn't, or
    // that the source became clean in a later epoch than the target.
    // avoid the discrepancy but adjusting the interval start
    // backwards to match so that check_past_interval_bounds() will
    // not complain.
    auto pib = past_intervals.get_bounds();
    // 必要时向前扩展历史，使其覆盖最近 clean 以来的区间。
    if (info.history.last_epoch_clean < pib.first) {
      psdout(10) << "last_epoch_clean "
		 << info.history.last_epoch_clean << " < past_interval start "
		 << pib.first << ", adjusting start backwards" << dendl;
      past_intervals.adjust_start_backwards(info.history.last_epoch_clean);
    }

    // Similarly, if the same_interval_since value is later than
    // last_epoch_clean, the next interval change will result in a
    // past_interval start that is later than last_epoch_clean.  This
    // can happen if we use the pg_history values from the merge
    // source.  Adjust the same_interval_since value backwards if that
    // happens.  (We trust the les and lec values more because they came from
    // the real target, whereas the history value we stole from the source.)
    // 启动记录早于当前区间时将区间起点前移，并限制映射稳定时间。
    if (info.history.last_epoch_started < info.history.same_interval_since) {
      psdout(10) << "last_epoch_started "
		 << info.history.last_epoch_started << " < same_interval_since "
		 << info.history.same_interval_since
		 << ", adjusting pg_history backwards" << dendl;
      info.history.same_interval_since = info.history.last_epoch_clean;
      // make sure same_{up,primary}_since are <= same_interval_since
      info.history.same_up_since = std::min(
	info.history.same_up_since, info.history.same_interval_since);
      info.history.same_primary_since = std::min(
	info.history.same_primary_since, info.history.same_interval_since);
    }
  }

  dirty_info = true;
  dirty_big_info = true;
}

// 给父 PG 和每个子 PG 各留一份分摊统计。
void PeeringState::start_split_stats(
  const set<spg_t>& childpgs, vector<object_stat_sum_t> *out)
{
  out->resize(childpgs.size() + 1);
  info.stats.stats.sum.split(*out);
}

// 安装分摊结果并将分裂产生的脏元数据写入事务。
void PeeringState::finish_split_stats(
  const object_stat_sum_t& stats, ObjectStore::Transaction &t)
{
  info.stats.stats.sum = stats;
  write_if_dirty(t);
}

// 限制发布的阻塞者数量，保留完整集合用于状态机判定。
void PeeringState::update_blocked_by()
{
  // set a max on the number of blocking peers we report. if we go
  // over, report a random subset.  keep the result sorted.
  unsigned keep = std::min<unsigned>(
    blocked_by.size(), cct->_conf->osd_max_pg_blocked_by);
  unsigned skip = blocked_by.size() - keep;
  info.stats.blocked_by.clear();
  info.stats.blocked_by.resize(keep);
  unsigned pos = 0;
  for (auto p = blocked_by.begin(); p != blocked_by.end() && keep > 0; ++p) {
    // 按剩余跳过数和保留数随机抽取，确保最终填满指定名额。
    if (skip > 0 && (rand() % (skip + keep) < skip)) {
      --skip;
    } else {
      info.stats.blocked_by[pos++] = *p;
      --keep;
    }
  }
}

// 判断集合中是否已有指定编码位置，不限定 OSD。
static bool find_shard(const set<pg_shard_t> & pgs, shard_id_t shard)
{
    for (auto&p : pgs)
      if (p.shard == shard)
        return true;
    return false;
}

// 在排除指定实例后找同一编码位置的替代者，找不到时返回空标识。
static pg_shard_t get_another_shard(const set<pg_shard_t> & pgs, pg_shard_t skip, shard_id_t shard)
{
    for (auto&p : pgs) {
      if (p == skip)
        continue;
      if (p.shard == shard)
        return p;
    }
    return pg_shard_t();
}

// 从日志、缺失位置和实际布局重算恢复调度依赖的统计。
void PeeringState::update_calc_stats()
{
  info.stats.version = info.last_update;
  info.stats.created = info.history.epoch_created;
  info.stats.last_scrub = info.history.last_scrub;
  info.stats.last_scrub_stamp = info.history.last_scrub_stamp;
  info.stats.last_deep_scrub = info.history.last_deep_scrub;
  info.stats.last_deep_scrub_stamp = info.history.last_deep_scrub_stamp;
  info.stats.last_clean_scrub_stamp = info.history.last_clean_scrub_stamp;
  info.stats.last_epoch_clean = info.history.last_epoch_clean;

  // 日志跨度取版本序号差，重复请求记录另计。
  info.stats.log_size = pg_log.get_head().version - pg_log.get_tail().version;
  info.stats.log_dups_size = pg_log.get_log().dups.size();
  info.stats.ondisk_log_size = info.stats.log_size;
  info.stats.log_start = pg_log.get_tail();
  info.stats.ondisk_log_start = pg_log.get_tail();
  info.stats.snaptrimq_len = pl->get_snap_trimq_size();

  unsigned num_shards = get_osdmap()->get_pg_size(info.pgid.pgid);

  // In rare case that upset is too large (usually transient), use as target
  // for calculations below.
  // 副本总量估算要同时容纳池目标和当前重映射成员。
  unsigned target = std::max(num_shards, (unsigned)upset.size());
  // For undersized actingset may be larger with OSDs out
  unsigned nrep = std::max(actingset.size(), upset.size());
  // calc num_object_copies
  info.stats.stats.calc_copies(std::max(target, nrep));
  info.stats.stats.sum.num_objects_degraded = 0;
  info.stats.stats.sum.num_objects_unfound = 0;
  info.stats.stats.sum.num_objects_misplaced = 0;
  info.stats.avail_no_missing.clear();
  info.stats.object_location_counts.clear();

  // We should never hit this condition, but if end up hitting it,
  // make sure to update num_objects and set PG_STATE_INCONSISTENT.
  // 负对象数不能用于缺失估算，归零并标记不一致。
  if (info.stats.stats.sum.num_objects < 0) {
    psdout(0) << "negative num_objects = "
              << info.stats.stats.sum.num_objects << " setting it to 0 "
              << dendl;
    info.stats.stats.sum.num_objects = 0;
    state_set(PG_STATE_INCONSISTENT);
  }

  // 激活中或已配对且布局或数据尚未稳定时才核算降级与错放。
  if ((is_remapped() || is_undersized() || !is_clean()) &&
      (is_peered()|| is_activating())) {
    psdout(20) << "actingset " << actingset << " upset "
	       << upset << " acting_recovery_backfill " << acting_recovery_backfill << dendl;

    ceph_assert(!acting_recovery_backfill.empty());

    bool estimate = false;

    // NOTE: we only generate degraded, misplaced and unfound
    // values for the summation, not individual stat categories.
    int64_t num_objects = info.stats.stats.sum.num_objects;

    // Objects missing from up nodes, sorted by # objects.
    // 按缺失数量分别排列目标成员和目标外的现役来源。
    boost::container::flat_set<pair<int64_t,pg_shard_t>> missing_target_objects;
    // Objects missing from nodes not in up, sort by # objects
    boost::container::flat_set<pair<int64_t,pg_shard_t>> acting_source_objects;

    // Fill missing_target_objects/acting_source_objects

    {
      int64_t missing;

      // Primary first
      // 主端缺失量直接来自本地日志的缺失表。
      missing = pg_log.get_missing().num_missing();
      ceph_assert(acting_recovery_backfill.count(pg_whoami));
      if (upset.count(pg_whoami)) {
        missing_target_objects.emplace(missing, pg_whoami);
      } else {
        acting_source_objects.emplace(missing, pg_whoami);
      }
      info.stats.stats.sum.num_objects_missing_on_primary = missing;
      if (missing == 0)
        info.stats.avail_no_missing.push_back(pg_whoami);
      psdout(20) << "shard " << pg_whoami
		 << " primary objects " << num_objects
		 << " missing " << missing
		 << dendl;
    }

    // All other peers
    for (auto& peer : peer_info) {
      // Primary should not be in the peer_info, skip if it is.
      if (peer.first == pg_whoami) continue;
      int64_t missing = 0;
      int64_t peer_num_objects =
        std::max((int64_t)0, peer.second.stats.stats.sum.num_objects);
      // Backfill targets always track num_objects accurately
      // all other peers track missing accurately, as do usable backfill
      // targets, which are caught up from the log.
      // 不能复用的回填目标按对象总数差估算尚未复制的数量。
      if (is_backfill_target(peer.first) &&
          !usable_backfill_targets.count(peer.first)) {
        missing = std::max((int64_t)0, num_objects - peer_num_objects);
      } else {
	// 有缺失表时优先使用实际记录，否则退回数量差估算。
	auto pm_it = peer_missing.find(peer.first);
        if (pm_it != peer_missing.end()) {
          missing = pm_it->second.num_missing();
        } else {
          psdout(20) << "no peer_missing found for "
		     << peer.first << dendl;
          // 恢复中无法得到精确缺失数时标记本轮存在估算。
          if (is_recovering()) {
            estimate = true;
          }
          missing = std::max((int64_t)0, num_objects - peer_num_objects);
        }
      }
      // 同时属于两组的成员只计作目标，避免把它当作额外来源。
      if (upset.count(peer.first)) {
	missing_target_objects.emplace(missing, peer.first);
      } else if (actingset.count(peer.first)) {
	acting_source_objects.emplace(missing, peer.first);
      }
      peer.second.stats.stats.sum.num_objects_missing = missing;
      // 零缺失成员列表供恢复优先级评估使用。
      if (missing == 0)
        info.stats.avail_no_missing.push_back(peer.first);
      psdout(20) << "shard " << peer.first
		 << " objects " << peer_num_objects
		 << " missing " << missing
		 << dendl;
    }

    // Compute object_location_counts
    // 将持有位置完全相同的缺失对象合并计数。
    for (auto& ml: missing_loc.get_missing_locs()) {
      info.stats.object_location_counts[ml.second]++;
      psdout(30) << ml.first << " object_location_counts["
		 << ml.second << "]=" << info.stats.object_location_counts[ml.second]
		 << dendl;
    }
    // 未列入缺失位置索引的对象按现役集合统计。
    int64_t not_missing = num_objects - missing_loc.get_missing_locs().size();
    if (not_missing) {
	// During recovery we know upset == actingset and is being populated
	// During backfill we know that all non-missing objects are in the actingset
        info.stats.object_location_counts[actingset] = not_missing;
    }
    psdout(30) << "object_location_counts["
	       << upset << "]=" << info.stats.object_location_counts[upset]
	       << dendl;
    psdout(20) << "object_location_counts "
	       << info.stats.object_location_counts << dendl;

    // A misplaced object is not stored on the correct OSD
    int64_t misplaced = 0;
    // a degraded objects has fewer replicas or EC shards than the pool specifies.
    int64_t degraded = 0;

    // 恢复中按位置分布逐组区分真正缺失和仅放错位置的副本。
    if (is_recovering()) {
      for (auto& sml: missing_loc.get_missing_by_count()) {
        for (auto& ml: sml.second) {
          int missing_shards;
          if (sml.first == shard_id_t::NO_SHARD) {
            psdout(20) << "ml " << ml.second
		       << " upset size " << upset.size()
		       << " up " << ml.first.up << dendl;
            // 复制池按目标总数计算差额，编码池逐位置最多缺一份。
            missing_shards = (int)upset.size() - ml.first.up;
          } else {
	    // Handle shards not even in upset below
            if (!find_shard(upset, sml.first))
	      continue;
	    missing_shards = std::max(0, 1 - ml.first.up);
            psdout(20) << "shard " << sml.first
		       << " ml " << ml.second
		       << " missing shards " << missing_shards << dendl;
          }
          int odegraded = ml.second * missing_shards;
          // Copies on other osds but limited to the possible degraded
          // 目标外已有的副本先抵作错放，余下差额才计为降级。
          int more_osds = std::min(missing_shards, ml.first.other);
          int omisplaced = ml.second * more_osds;
          ceph_assert(omisplaced <= odegraded);
          odegraded -= omisplaced;

          misplaced += omisplaced;
          degraded += odegraded;
        }
      }

      psdout(20) << "missing based degraded "
		 << degraded << dendl;
      psdout(20) << "missing based misplaced "
		 << misplaced << dendl;

      // Handle undersized case
      // 还要补计目标布局自身没有填上的槽位。
      if (pool.info.is_replicated()) {
        // Add degraded for missing targets (num_objects missing)
        ceph_assert(target >= upset.size());
        unsigned needed = target - upset.size();
        degraded += num_objects * needed;
      } else {
        for (unsigned i = 0 ; i < num_shards; ++i) {
          shard_id_t shard(i);

          if (!find_shard(upset, shard)) {
            // 编码位置缺席时检查现役中是否仍有同位置的副本。
            pg_shard_t pgs = get_another_shard(actingset, pg_shard_t(), shard);

            if (pgs != pg_shard_t()) {
              int64_t missing;

              if (pgs == pg_whoami)
                missing = info.stats.stats.sum.num_objects_missing_on_primary;
              else
                missing = peer_info[pgs].stats.stats.sum.num_objects_missing;

              // 该副本缺的部分算降级，已持有的部分算错放。
              degraded += missing;
              misplaced += std::max((int64_t)0, num_objects - missing);
            } else {
              // No shard anywhere
              degraded += num_objects;
            }
          }
        }
      }
      goto out;
    }

    // Handle undersized case
    // 非恢复阶段先为缺席目标构造缺失估算。
    if (pool.info.is_replicated()) {
      // Add to missing_target_objects
      ceph_assert(target >= missing_target_objects.size());
      unsigned needed = target - missing_target_objects.size();
      if (needed)
        missing_target_objects.emplace(num_objects * needed, pg_shard_t(pg_shard_t::NO_OSD));
    } else {
      for (unsigned i = 0 ; i < num_shards; ++i) {
        shard_id_t shard(i);
	bool found = false;
	for (const auto& t : missing_target_objects) {
	  if (std::get<1>(t).shard == shard) {
	    found = true;
	    break;
	  }
	}
	// 目标没有该编码位置时，先按全量对象都缺这一片计入。
	if (!found)
	  missing_target_objects.emplace(num_objects, pg_shard_t(pg_shard_t::NO_OSD,shard));
      }
    }

    for (const auto& item : missing_target_objects)
      psdout(20) << "missing shard " << std::get<1>(item)
		 << " missing= " << std::get<0>(item) << dendl;
    for (const auto& item : acting_source_objects)
      psdout(20) << "acting shard " << std::get<1>(item)
		 << " missing= " << std::get<0>(item) << dendl;

    // Handle all objects not in missing for remapped
    // or backfill
    // 从缺失最多的目标开始配对，每个额外来源只用一次。
    for (auto m = missing_target_objects.rbegin();
        m != missing_target_objects.rend(); ++m) {

      int64_t extra_missing = -1;

      if (pool.info.is_replicated()) {
	if (!acting_source_objects.empty()) {
	  // 复制池优先用缺失最少的来源抵补。
	  auto extra_copy = acting_source_objects.begin();
	  extra_missing = std::get<0>(*extra_copy);
          acting_source_objects.erase(extra_copy);
	}
      } else {	// Erasure coded
	// Use corresponding shard
	// 编码池只能用相同分片号的来源抵补。
	for (const auto& a : acting_source_objects) {
	  if (std::get<1>(a).shard == std::get<1>(*m).shard) {
	    extra_missing = std::get<0>(a);
	    acting_source_objects.erase(a);
	    break;
	  }
	}
      }

      // 来源覆盖的差额算错放，双方都缺的部分算降级。
      if (extra_missing >= 0 && std::get<0>(*m) >= extra_missing) {
	// We don't know which of the objects on the target
	// are part of extra_missing so assume are all degraded.
	misplaced += std::get<0>(*m) - extra_missing;
	degraded += extra_missing;
      } else {
	// 1. extra_missing == -1, more targets than sources so degraded
	// 2. extra_missing > std::get<0>(m), so that we know that some extra_missing
	//    previously degraded are now present on the target.
	degraded += std::get<0>(*m);
      }
    }
    // If there are still acting that haven't been accounted for
    // then they are misplaced
    // 未用于配对的额外来源上现存对象也算错放。
    for (const auto& a : acting_source_objects) {
      int64_t extra_misplaced = std::max((int64_t)0, num_objects - std::get<0>(a));
      psdout(20) << "extra acting misplaced " << extra_misplaced
		 << dendl;
      misplaced += extra_misplaced;
    }
out:
    // NOTE: Tests use these messages to verify this code
    psdout(20) << "degraded " << degraded
	       << (estimate ? " (est)": "") << dendl;
    psdout(20) << "misplaced " << misplaced
	       << (estimate ? " (est)": "")<< dendl;

    // 三种计数分别保存，未定位数量由缺失位置索引给出。
    info.stats.stats.sum.num_objects_degraded = degraded;
    info.stats.stats.sum.num_objects_unfound = get_num_unfound();
    info.stats.stats.sum.num_objects_misplaced = misplaced;
  }
}

// 生成本轮可发布的状态快照，允许省略仍有效的重复报告。
std::optional<pg_stat_t> PeeringState::prepare_stats_for_publish(
  const std::optional<pg_stat_t> &pg_stats_publish,
  const object_stat_collection_t &unstable_stats)
{
  // 依据当前校验错误数维护不一致及修复失败状态。
  if (info.stats.stats.sum.num_scrub_errors) {
    psdout(10) << "inconsistent due to " <<
      info.stats.stats.sum.num_scrub_errors << " scrub errors" << dendl;
    state_set(PG_STATE_INCONSISTENT);
  } else {
    state_clear(PG_STATE_INCONSISTENT);
    state_clear(PG_STATE_FAILED_REPAIR);
  }

  utime_t now = ceph_clock_now();

  // 比较前后状态，仅在越过相应边界时更新时间。
  if (info.stats.state != state) {
    info.stats.last_change = now;
    // Optimistic estimation, if we just find out an inactive PG,
    // assume it is active till now.
    if (!(state & PG_STATE_ACTIVE) &&
	(info.stats.state & PG_STATE_ACTIVE))
      info.stats.last_active = now;

    if ((state & PG_STATE_ACTIVE) &&
	!(info.stats.state & PG_STATE_ACTIVE))
      info.stats.last_became_active = now;
    if ((state & (PG_STATE_ACTIVE|PG_STATE_PEERED)) &&
	!(info.stats.state & (PG_STATE_ACTIVE|PG_STATE_PEERED)))
      info.stats.last_became_peered = now;
    info.stats.state = state;
  }

  // 先重算对象分布，再据降级对象数调整状态。
  update_calc_stats();
  if (info.stats.stats.sum.num_objects_degraded) {
    state_set(PG_STATE_DEGRADED);
  } else {
    state_clear(PG_STATE_DEGRADED);
  }
  update_blocked_by();

  // 尚未稳定的增量只合入发布副本，避免重复累加到基准值。
  pg_stat_t pre_publish = info.stats;
  pre_publish.stats.add(unstable_stats);

  // share (some of) our purged_snaps via the pg_stats. limit # of intervals
  // because we don't want to make the pg_stat_t structures too expensive.
  unsigned max = cct->_conf->osd_max_snap_prune_intervals_per_epoch;
  unsigned num = 0;
  auto i = info.purged_snaps.begin();
  // 每次只携带配置允许数量的已清理快照区间。
  while (num < max && i != info.purged_snaps.end()) {
    pre_publish.purged_snaps.insert(i.get_start(), i.get_len());
    ++num;
    ++i;
  }
  psdout(20) << "reporting purged_snaps "
	     << pre_publish.purged_snaps << dendl;

  // when there is no change in osdmap,
  // update info.stats.reported_epoch by the number of time seconds.
  // 分别用经过的秒数和地图代数检查是否必须重报。
  utime_t cutoff_time = now;
  cutoff_time -= *osd_pg_stat_report_interval_max_seconds;
  const bool is_time_expired = cutoff_time > info.stats.last_fresh;

  // 500 epoch osdmaps are also the minimum number of osdmaps that mon must retain.
  // if info.stats.reported_epoch less than current osdmap epoch exceeds 500 osdmaps,
  // it can be considered that the one reported by pgid is too old and needs to be updated.
  // to facilitate mon trim osdmaps
  epoch_t cutoff_epoch = info.stats.reported_epoch;
  cutoff_epoch += *osd_pg_stat_report_interval_max_epochs;
  const bool is_epoch_behind = cutoff_epoch < get_osdmap_epoch();

  // 内容相同且两个期限都未超过才跳过本轮。
  if (pg_stats_publish && pre_publish == *pg_stats_publish &&
      (!is_epoch_behind && !is_time_expired)) {
    psdout(15) << "publish_stats_to_osd " << pg_stats_publish->reported_epoch
	       << ": no change since " << info.stats.last_fresh << dendl;
    return std::nullopt;
  } else {
    // update our stat summary and timestamps
    // 更新本地上报序号和各状态最近出现时间。
    info.stats.reported_epoch = get_osdmap_epoch();
    ++info.stats.reported_seq;

    info.stats.last_fresh = now;

    if (info.stats.state & PG_STATE_CLEAN)
      info.stats.last_clean = now;
    if (info.stats.state & PG_STATE_ACTIVE)
      info.stats.last_active = now;
    if (info.stats.state & (PG_STATE_ACTIVE|PG_STATE_PEERED))
      info.stats.last_peered = now;
    if ((info.stats.state & PG_STATE_STALE) == 0)
      info.stats.last_unstale = now;
    if ((info.stats.state & PG_STATE_DEGRADED) == 0)
      info.stats.last_undegraded = now;
    if ((info.stats.state & PG_STATE_UNDERSIZED) == 0)
      info.stats.last_fullsized = now;

    /**
     * PG vulnerability-window tracking.
     *
     *  A "vulnerability window" is the wall-clock span from the moment a PG
     * first loses redundancy or placement health -- it enters
     * DEGRADED/UNDERSIZED, or shows missing (degraded) / misplaced objects
     * -- until it next returns to active+clean. Three pg_history_t fields
     * (persisted with the PG info, and genuinely merged across peers on
     * every peering info exchange -- see pg_history_t::merge()) track it:
     *  - last_degraded: latched, on the first publish of a new window, to
     *    the onset (last_change, i.e. when the state transition happened),
     *    and never moved again -- neither while the episode is open nor
     *    after it is recorded.
     *  - vuln_window_reported: the "recorded up to" marker. When a window
     *    is recorded, this advances to the time of the clean publish that
     *    closed it, so a later publish (this OSD's own, a peer's after a
     *    handover, or this OSD's own after a restart) can tell "this onset
     *    was already recorded" apart from "there's a real, unreported
     *    episode" without ever moving last_degraded itself.
     *  - last_clean: set to vuln_window_reported's value when a window is
     *    recorded, and not read by this logic. It is kept only so a peer
     *    on older code, whose merge() anchors on it, sees the same
     *    open/closed state.
     * A window is open and unrecorded exactly when last_degraded >
     * vuln_window_reported; it closes on the first publish of a clean PG
     * after the onset.
     *
     * A clean publish deliberately leaves pg_history_t unchanged outside
     * that close: stats are published on every client write, and a
     * pg_history_t change forces prepare_info_keymap() to write the full
     * _info instead of _fastinfo. Only pg_stat_t.last_clean, which
     * _fastinfo covers, is stamped above on each clean publish. That
     * pg_stat_t field is wholesale-copied from peers during peering, so
     * the close below does not read it.
     *
     * pg_stat_t.last_degraded is re-derived from pg_history_t on every
     * publish, below, purely for external reporting (ceph pg query/pg
     * dump) -- pg_history_t is the source of truth for it.
     *
     * Scope: this counter measures *exposure* time, not data-movement time.
     * An empty or dataless window still counts (durability risk exists from
     * the state transition itself, independent of whether any object was
     * ever at risk), and a misplacement-only window (e.g. benign CRUSH
     * rebalancing) still counts, indistinguishable here from a genuine failure
     * -- separating those needs OSDMap correlation, tracked separately.
     * pg_rebuild_duration is a companion counter for the active
     * recovery/backfill portion of the window only.
     */
    // 由主端维护跨区间的冗余不足时间记录。
    if (is_primary()) {
      const int64_t num_degraded  = info.stats.stats.sum.num_objects_degraded;
      const int64_t num_misplaced = info.stats.stats.sum.num_objects_misplaced;
      // Deliberately read the live state bits (is_degraded()/is_undersized()),
      // rather than info.stats.state which is a snapshot synced earlier in this
      // same function, *before* update_calc_stats(). The state_set()/
      // state_clear(PG_STATE_DEGRADED) above, called after update_calc_stats()
      // had a chance to update the live "state". Therefore, on a call where the
      // PG just became clean, info.stats.state can still carry a stale DEGRADED
      // and miss closing the window.
      // 直接检查最新状态和对象计数，避免发布快照滞后一轮。
      const bool vulnerable =
        is_degraded() || is_undersized() ||
        num_degraded > 0 || num_misplaced > 0;

      if (vulnerable) {
        // Latch the window onset once, on the first publish of a new
        // window. last_degraded <= vuln_window_reported means there is no
        // currently-open, not-yet-recorded window (either never opened, or
        // the previous one was already recorded). Prefer last_change (when
        // the state transition happened) over "now" so the window includes
        // the pre-publish detection lag.
        // 仅上一段已经记录完毕时才开始新一段，避免重复刷新起点。
        if (info.history.last_degraded <= info.history.vuln_window_reported) {
          info.history.last_degraded =
            (info.stats.last_change > info.stats.last_clean)
              ? info.stats.last_change : now;
          psdout(15) << "rebuild-stats: vulnerability window opened for "
                     << info.pgid << " at " << info.history.last_degraded
                     << dendl;
           // Mark info dirty here and let PG::publish_stats_to_osd() force an
           // immediate, standalone write if nothing else is already about to.
          dirty_info = true;
          // Also flag that replicas don't know about this onset yet.
          // Active::react(AdvMap) retries share_pg_info() on our behalf until
          // one actually goes out, the same way it does for a recorded close.
          rebuild_stats_unshared = true;
        }
      // 风险解除且已 clean 后才关闭尚未上报的时间段。
      } else if (info.history.last_degraded > info.history.vuln_window_reported &&
                 (info.stats.state & PG_STATE_CLEAN) &&
                 now > info.history.last_degraded) {
        // A previously-latched, not-yet-recorded window has closed: this
        // is a publish of a clean PG after the latched onset. (Leaving the
        // vulnerable state without reaching clean -- e.g. a transient
        // mid-peering reading where the degraded count momentarily drops
        // to zero -- does not take this branch, so the window stays open
        // until the PG is genuinely clean.) Record it once, then advance
        // vuln_window_reported so it is never recorded again (by a later
        // publish, a peer that inherits this history, or this OSD after a
        // restart) -- last_degraded itself stays pinned at the true onset.
        const utime_t dur = now - info.history.last_degraded;
        if (dur.to_msec() > 0) {
          PerfCounters &perf = pl->get_peering_perf();
          // tinc_with_max() accumulates the sum/avgcount AND tracks the
          // longest single window (exposed as pg_vulnerability_duration's
          // max_inc) with an atomic compare-exchange -- recoverystate_perf
          // is one OSD-wide object shared by every PG shard. There is no
          // built-in running min, so a companion gauge is updated the same
          // way via set_min_nonzero(). Both are nanosecond-precision, so a
          // sub-second window is not lost.
          perf.tinc_with_max(rs_pg_vulnerability_duration, dur);
          perf.set_min_nonzero(rs_pg_vulnerability_duration_min, dur.to_nsec());
          psdout(15) << "rebuild-stats: recorded vulnerability window for "
                     << info.pgid << " onset=" << info.history.last_degraded
                     << " duration=" << dur << dendl;
        } else {
          psdout(15) << "rebuild-stats: discarded vulnerability window for "
                     << info.pgid << " duration=" << dur
                     << " (below timer resolution)" << dendl;
        }
        info.history.vuln_window_reported = now;
        info.history.last_clean = now;
         // Mark dirty so a standalone write can be forced if needed, rather
         // than relying on an unrelated future transaction to pick this up.
         // Also flag that replicas don't know about this close yet: not every
         // caller of publish_stats_to_osd() is try_mark_clean() (which always
         // shares right after), so Active::react(AdvMap) retries
         // share_pg_info() on our behalf until one actually goes out.
        // 历史变更既要写回本地也要同步给可能接任的副本。
        dirty_info = true;
        rebuild_stats_unshared = true;
      }
      // pg_history_t is the source of truth for last_degraded; mirror it into
      // pg_stat_t for external reporting (ceph pg query/pg dump), and resend
      // immediately since it or last_clean may have just changed above.
      info.stats.last_degraded = info.history.last_degraded;
      pre_publish.last_degraded = info.stats.last_degraded;
      pre_publish.last_clean = info.stats.last_clean;
    }

    psdout(15) << "publish_stats_to_osd " << pre_publish.reported_epoch
	       << ":" << pre_publish.reported_seq << dendl;
    return std::make_optional(std::move(pre_publish));
  }
}

void PeeringState::increment_stats_invalidations_counter(int stats_invalidation_counter,
                                                         bool invalidation_state) {
  if (invalidation_state) {
    pl->get_peering_perf().inc(stats_invalidation_counter);
  }
}

// 用调用者给出的角色、布局和历史初始化 PG 的持久化状态。
void PeeringState::init(
  int role,
  const vector<int>& newup, int new_up_primary,
  const vector<int>& newacting, int new_acting_primary,
  const pg_history_t& history,
  const PastIntervals& pi,
  ObjectStore::Transaction &t)
{
  psdout(10) << "init role " << role << " up "
	     << newup << " acting " << newacting
	     << " history " << history
	     << " past_intervals " << pi
	     << dendl;

  set_role(role);
  init_primary_up_acting(
    newup,
    newacting,
    new_up_primary,
    new_acting_primary);

  // 当前摘要和过去区间共同构成首次配对的历史依据。
  info.history = history;
  past_intervals = pi;

  info.stats.up = up;
  info.stats.up_primary = new_up_primary;
  info.stats.acting = acting;
  info.stats.acting_primary = new_acting_primary;
  info.stats.mapping_epoch = info.history.same_interval_since;

  // 配对时不直接执行删除的池需要让缺失表容纳删除操作。
  if (!perform_deletes_during_peering()) {
    pg_log.set_missing_may_contain_deletes();
  }

  // 建立本轮能力和读期限后，将初始状态编入调用方事务。
  on_new_interval();

  dirty_info = true;
  dirty_big_info = true;
  write_if_dirty(t);
}

void PeeringState::dump_peering_state(Formatter *f)
{
  f->dump_string("state", get_pg_state_string());
  f->dump_unsigned("epoch", get_osdmap_epoch());
  f->open_array_section("up");
  for (auto p = up.begin(); p != up.end(); ++p)
    f->dump_unsigned("osd", *p);
  f->close_section();
  f->open_array_section("acting");
  for (auto p = acting.begin(); p != acting.end(); ++p)
    f->dump_unsigned("osd", *p);
  f->close_section();
  if (!backfill_targets.empty()) {
    f->open_array_section("backfill_targets");
    for (auto p = backfill_targets.begin(); p != backfill_targets.end(); ++p)
      f->dump_stream("shard") << *p;
    f->close_section();
  }
  if (!async_recovery_targets.empty()) {
    f->open_array_section("async_recovery_targets");
    for (auto p = async_recovery_targets.begin();
	 p != async_recovery_targets.end();
	 ++p)
      f->dump_stream("shard") << *p;
    f->close_section();
  }
  if (!acting_recovery_backfill.empty()) {
    f->open_array_section("acting_recovery_backfill");
    for (auto p = acting_recovery_backfill.begin();
	 p != acting_recovery_backfill.end();
	 ++p)
      f->dump_stream("shard") << *p;
    f->close_section();
  }
  f->open_object_section("info");
  update_calc_stats();
  info.dump(f);
  f->close_section();

  f->open_array_section("peer_info");
  for (auto p = peer_info.begin(); p != peer_info.end(); ++p) {
    f->open_object_section("info");
    f->dump_stream("peer") << p->first;
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

// 由回调修改历史和统计，回调结果决定是否通知 OSD。
void PeeringState::update_stats(
  std::function<bool(pg_history_t &, pg_stat_t &)> f,
  ObjectStore::Transaction *t) {
  bool previous_stats_invalidation = info.stats.stats_invalid;
  // 回调返回真才触发重新发布，和是否写入事务分别判断。
  if (f(info.history, info.stats)) {
    pl->publish_stats_to_osd();
  }

  if (previous_stats_invalidation != info.stats.stats_invalid) {
    increment_stats_invalidations_counter(rs_update_stats_invalidated,
                                          info.stats.stats_invalid);
  }

  // 提供事务时无论是否对外发布都要准备写回。
  if (t) {
    dirty_info = true;
    write_if_dirty(*t);
  }
}

// 只执行调用者的统计变更，不在这里重新调度发布。
void PeeringState::update_stats_wo_resched(
  std::function<void(pg_history_t &, pg_stat_t &)> f)
{
  f(info.history, info.stats);
}

// 追加比本地更新水位更晚的日志批次，同时维护本地缺失表。
bool PeeringState::append_log_entries_update_missing(
  const mempool::osd_pglog::list<pg_log_entry_t> &entries,
  ObjectStore::Transaction &t, std::optional<eversion_t> trim_to,
  std::optional<eversion_t> pg_committed_to)
{
  ceph_assert(!entries.empty());
  ceph_assert(entries.begin()->version > info.last_update);

  PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
  bool invalidate_stats =
    // 按回填边界和本地编码位置解释每条日志的对象影响。
    pg_log.append_new_log_entries(
      info.last_backfill,
      entries,
      &info,
      rollbacker.get(),
      pool.info,
      pg_whoami.shard,
      pool.info.allows_ecoptimizations());

  // 有提交水位且末条对象超出回填范围时先整体推进回滚边界。
  if (pg_committed_to && entries.rbegin()->soid > info.last_backfill) {
    pg_log.roll_forward(&info, rollbacker.get());
  }
  // 只向前释放已提交版本不再需要的回滚材料。
  if (pg_committed_to && *pg_committed_to > pg_log.get_can_rollback_to()) {
    pg_log.roll_forward_to(*pg_committed_to, &info, rollbacker.get());
    last_rollback_info_trimmed_to_applied = *pg_committed_to;
  }

  // 更新水位以 PGLog 接受后的逻辑头为准。
  info.last_update = pg_log.get_head();

  // 存在缺失时不能随日志头一起推进完整水位。
  if (pg_log.get_missing().num_missing() == 0) {
    // advance last_complete since nothing else is missing!
    info.last_complete = info.last_update;
  }
  info.stats.stats_invalid = info.stats.stats_invalid || invalidate_stats;
  increment_stats_invalidations_counter(rs_append_log_stats_invalidated,
                                        invalidate_stats);
  psdout(20) << "trim_to bool = " << bool(trim_to)
	     << " trim_to = " << (trim_to ? *trim_to : eversion_t()) << dendl;
  if (trim_to) {
    eversion_t trim = *trim_to;
    // 稀疏日志下裁剪请求可能超前，最多裁到可回滚边界。
    if (pool.info.allows_ecoptimizations() &&
	(trim > pg_log.get_can_rollback_to())) {
      // An exceptionally long sequence of partial writes followed by a full
      // write can result in trim_to being ahead of crt
      trim = pg_log.get_can_rollback_to();
    }
    pg_log.trim(trim, info, true, false, pool.info.is_migration_src());
  }
  dirty_info = true;
  // 摘要变更并入同一事务，返回本批是否导致统计失效。
  write_if_dirty(t);
  return invalidate_stats;
}

// 主端追加本地日志后，在内存中同步推演各副本的缺失变化。
void PeeringState::merge_new_log_entries(
  const mempool::osd_pglog::list<pg_log_entry_t> &entries,
  ObjectStore::Transaction &t,
  std::optional<eversion_t> trim_to,
  std::optional<eversion_t> pg_committed_to)
{
  psdout(10) << entries << dendl;
  ceph_assert(is_primary());

  bool rebuild_missing = append_log_entries_update_missing(
    entries, t, trim_to, pg_committed_to);
  // 遍历包括回填目标在内的远端参与者，跳过已处理的自己。
  for (auto i = acting_recovery_backfill.begin();
       i != acting_recovery_backfill.end();
       ++i) {
    pg_shard_t peer(*i);
    if (peer == pg_whoami) continue;
    auto pm_it = peer_missing.find(peer);
    ceph_assert(pm_it != peer_missing.end());
    auto pi_it = peer_info.find(peer);
    ceph_assert(pi_it != peer_info.end());
    pg_missing_t& pmissing(pm_it->second);
    psdout(20) << "peer_missing for " << peer
	       << " = " << pmissing << dendl;
    pg_info_t& pinfo = pi_it->second;
    // 以各自回填位置和分片号应用同一批日志，不执行远端对象操作。
    bool invalidate_stats = PGLog::append_log_entries_update_missing(
      pinfo.last_backfill,
      entries,
      true,
      NULL,
      pmissing,
      NULL,
      pool.info,
      peer.shard,
      dpp);
    // 同步主端缓存的对端进度，同时保留此前的统计失效标记。
    pinfo.last_update = info.last_update;
    pinfo.stats.stats_invalid = pinfo.stats.stats_invalid || invalidate_stats;
    increment_stats_invalidations_counter(rs_merge_log_stats_invalidated,
                                          invalidate_stats);
    // 任一分片需要重算时都不能沿用原位置索引。
    rebuild_missing = rebuild_missing || invalidate_stats;
  }

  if (!rebuild_missing) {
    return;
  }

  // 只重建这批日志实际触及的对象。
  for (auto &&i: entries) {
    missing_loc.rebuild(
      i.soid,
      pg_whoami,
      acting_recovery_backfill,
      info,
      pg_log.get_missing(),
      peer_missing,
      peer_info);
  }
}

// 追加单条记录，维护更新版本、连续完整版本和用户可见版本。
void PeeringState::add_log_entry(const pg_log_entry_t& e, ObjectStore::Transaction &t, bool applied)
{
  // raise last_complete only if we were previously up to date
  // 原本已追齐才允许完整水位与新记录同步推进。
  if (info.last_complete == info.last_update)
    info.last_complete = e.version;

  // raise last_update.
  // 内部版本必须严格递增，即使本次没有新的用户版本。
  ceph_assert(e.version > info.last_update);
  info.last_update = e.version;

  // raise user_version, if it increased (it may have not get bumped
  // by all logged updates)
  // 用户版本只增不减，不要求与内部日志版本相等。
  if (e.user_version > info.last_user_version)
    info.last_user_version = e.user_version;

  // log mutation
  // 把分片资格和对象事务是否应用分别交给日志层。
  enum PGLog::NonPrimary nonprimary{pool.info.is_nonprimary_shard(info.pgid.shard)};
  PGLog::LogEntryHandlerRef handler{pl->get_log_handler(t)};
  pg_log.add(e, nonprimary, applied, &info, handler.get());
}


// 为一次写入追加日志，并按本地实际进度处理回滚与裁剪。
void PeeringState::append_log(
  vector<pg_log_entry_t>&& logv,
  eversion_t trim_to,
  eversion_t roll_forward_to,
  eversion_t pct,
  ObjectStore::Transaction &t,
  bool transaction_applied,
  bool async)
{
  /* With EC optimisations on, it is possible that we are told to commit a
   * version we don't have. This happens when the multiple transactions were
   * in flight and the last was a partial write.
   * While this is technically valid, there are a number of asserts which can
   * be avoided by refusing to roll forward beyond the head of the log.
   */
  // 优化编码可能跳过部分写入，主端给出的两个水位都受本地日志头限制。
  if (pool.info.allows_ecoptimizations()) {
    if (roll_forward_to > pg_log.get_head()) {
      roll_forward_to = pg_log.get_head();
    }
    if (pct > pg_log.get_head()) {
      pct = pg_log.get_head();
    }
  }
  /* The primary has sent an info updating the history, but it may not
   * have arrived yet.  We want to make sure that we cannot remember this
   * write without remembering that it happened in an interval which went
   * active in epoch history.last_epoch_started.
   */
  // 将摘要中的启动信息补入尚未同步的历史字段。
  if (info.last_epoch_started != info.history.last_epoch_started) {
    info.history.last_epoch_started = info.last_epoch_started;
  }
  if (info.last_interval_started != info.history.last_interval_started) {
    info.history.last_interval_started = info.last_interval_started;
  }
  psdout(10) << "append_log " << pg_log.get_log() << " " << logv << dendl;

  bool invalidate_pwlc = false;

  PGLog::LogEntryHandlerRef handler{pl->get_log_handler(t)};
  // 只收日志而未应用对象事务时跳过对应前滚并作废部分写证据。
  if (!transaction_applied) {
     /* We must be a backfill or async recovery peer, so it's ok if we apply
      * out-of-turn since we won't be considered when
      * determining a min possible last_update.
      *
      * We skip_rollforward() here, which advances the crt, without
      * doing an actual rollforward. This avoids cleaning up entries
      * from the backend and we do not end up in a situation, where the
      * object is deleted before we can _merge_object_divergent_entries().
      */
    // 旧回滚材料不能证明未应用事务的对象已具备相应版本。
    pg_log.skip_rollforward(&info, handler.get());
    invalidate_pwlc = true;
  }

  // 按传入顺序追加，保证每次更新都晚于前一条。
  for (auto p = logv.begin(); p != logv.end(); ++p) {
    add_log_entry(*p, t, transaction_applied);

    /* We don't want to leave the rollforward artifacts around
     * here past last_backfill.  It's ok for the same reason as
     * above */
    // 已应用事务但不属于服务集合时及时清除前滚遗留材料。
    if (transaction_applied && !is_acting(pg_whoami)) {
      psdout(20) << __func__
             << ": rolling forward because of backfill/async_recovery, soid="
             << p->soid << " entry=" << *p << dendl;
      pg_log.roll_forward(&info, handler.get());
      invalidate_pwlc = true;
    }
  }
  // 正常应用路径只推进到请求指定的更晚边界。
  if (transaction_applied && roll_forward_to > pg_log.get_can_rollback_to()) {
    pg_log.roll_forward_to(
      roll_forward_to,
      &info,
      handler.get());
    last_rollback_info_trimmed_to_applied = roll_forward_to;
  }

  if (invalidate_pwlc) {
    /* Invalidate pwlc for this shard until the next interval when
     * it will be updated with the pwlc from another shard
     */
    // 用无效范围和零代次阻止本区间再依赖旧部分写记录。
    for (auto & [shard, versionrange] :
           info.partial_writes_last_complete) {
      auto & [fromversion, toversion] = versionrange;
      fromversion.epoch = 0;
      fromversion.version = eversion_t::max().version;
      toversion = fromversion;
    }
    // 清空代次，下一轮可用新主端提供的证据重新建立范围。
    info.partial_writes_last_complete_epoch = 0;
  }

  psdout(10) << "approx pg log length =  "
	     << pg_log.get_log().approx_size() << dendl;
  psdout(10) << "dups pg log length =  "
	     << pg_log.get_log().dups.size() << dendl;
  psdout(10) << "transaction_applied = "
	     << transaction_applied << dendl;
  if (!transaction_applied || async)
    psdout(10) << pg_whoami
	       << " is async_recovery or backfill target" << dendl;
  // 实际裁剪不能越过优化编码仍需保留的回滚点。
  if (pool.info.allows_ecoptimizations() &&
      (trim_to > pg_log.get_can_rollback_to())) {
    // An exceptionally long sequence of partial writes followed by a full
    // write can result in trim_to being ahead of crt
    trim_to = pg_log.get_can_rollback_to();
  }
  // 日志层还需区分是否应用对象事务、异步目标和迁移来源。
  pg_log.trim(trim_to, info, transaction_applied, async, pool.info.is_migration_src());

  // update the local pg, pg log
  dirty_info = true;
  write_if_dirty(t);

  // 副本保存主端传来的提交水位，用于后续读冲突判断。
  if (!is_primary())
    pg_committed_to = pct;
}

// 在恢复对象的事务中核销本地缺失并推进连续完整版本。
void PeeringState::recover_got(
  const hobject_t &oid, eversion_t v,
  bool is_delete,
  ObjectStore::Transaction &t)
{
  // 修复版本超出当前回滚点时先前滚到该版本。
  if (v > pg_log.get_can_rollback_to()) {
    /* This can only happen during a repair, and even then, it would
     * be one heck of a race.  If we are repairing the object, the
     * write in question must be fully committed, so it's not valid
     * to roll it back anyway (and we'll be rolled forward shortly
     * anyway) */
    PGLog::LogEntryHandlerRef handler{pl->get_log_handler(t)};
    pg_log.roll_forward_to(v, &info, handler.get());
  }

  psdout(10) << "got missing " << oid << " v " << v << dendl;
  // 核销对应版本后，最早仍缺的版本限制完整进度，缺失清空才可直接追到日志头。
  pg_log.recover_got(oid, v, info);
  if (pg_log.get_log().log.empty()) {
    psdout(10) << "last_complete now " << info.last_complete
               << " while log is empty" << dendl;
  } else if (pg_log.get_log().complete_to != pg_log.get_log().log.end()) {
    psdout(10) << "last_complete now " << info.last_complete
	       << " log.complete_to " << pg_log.get_log().complete_to->version
	       << dendl;
  } else {
    psdout(10) << "last_complete now " << info.last_complete
	       << " log.complete_to at end" << dendl;
    //below is not true in the repair case.
    //ceph_assert(missing.num_missing() == 0);  // otherwise, complete_to was wrong.
    // 恢复扫描走到日志末尾时，完整水位必须已与更新水位一致。
    ceph_assert(info.last_complete == info.last_update);
  }

  if (is_primary()) {
    ceph_assert(missing_loc.needs_recovery(oid));
    // 删除恢复完成后没有可供读取的对象，不能登记本地位置。
    if (!is_delete)
      missing_loc.add_location(oid, pg_whoami);
  }

  // update pg
  // 让缺失表和更新后的摘要随恢复事务一起写回。
  dirty_info = true;
  write_if_dirty(t);
}

// 将回填游标和对应统计写入同一事务。
void PeeringState::update_backfill_progress(
  const hobject_t &updated_backfill,
  const pg_stat_t &updated_stats,
  bool preserve_local_num_bytes,
  ObjectStore::Transaction &t) {
  info.set_last_backfill(updated_backfill);
  // 需保留本地占用时只沿用本分片的字节数。
  if (preserve_local_num_bytes) {
    psdout(25) << "primary " << updated_stats.stats.sum.num_bytes
	       << " local " << info.stats.stats.sum.num_bytes << dendl;
    int64_t bytes = info.stats.stats.sum.num_bytes;
    info.stats = updated_stats;
    info.stats.stats.sum.num_bytes = bytes;
  } else {
    psdout(20) << "final " << updated_stats.stats.sum.num_bytes
	       << " replaces local " << info.stats.stats.sum.num_bytes << dendl;
    info.stats = updated_stats;
  }

  dirty_info = true;
  write_if_dirty(t);
}

// 调整已清理快照区间后同时标记摘要和扩展元数据。
void PeeringState::adjust_purged_snaps(
  std::function<void(interval_set<snapid_t> &snaps)> f) {
  f(info.purged_snaps);
  dirty_info = true;
  dirty_big_info = true;
}

// 收到远端恢复结果后按版本核销缺失并登记新来源。
void PeeringState::on_peer_recover(
  pg_shard_t peer,
  const hobject_t &soid,
  const eversion_t &version)
{
  pl->publish_stats_to_osd();
  // done!
  peer_missing[peer].got(soid, version);
  missing_loc.add_location(soid, peer);
}

// 开始补副本时清空旧持有版本，保留目标版本等待完成。
void PeeringState::begin_peer_recover(
  pg_shard_t peer,
  const hobject_t soid)
{
  peer_missing[peer].revise_have(soid, eversion_t());
}

// 强制将指定分片上的对象重新纳入恢复。
void PeeringState::force_object_missing(
  const set<pg_shard_t> &peers,
  const hobject_t &soid,
  eversion_t version)
{
  for (auto &&peer : peers) {
    // 远端缺失记在主端缓存，本地缺失必须进入 PGLog。
    if (peer != primary) {
      peer_missing[peer].add(soid, version, eversion_t(), false);
    } else {
      pg_log.missing_add(soid, version, eversion_t());
      // 重新定位连续完整边界并让恢复扫描从头考虑新增缺失。
      pg_log.reset_complete_to(&info, pool.info.allows_ecoptimizations());
      pg_log.set_last_requested(0);
    }
  }

  // 汇总各方更新后的缺失表，重建该对象可用位置。
  missing_loc.rebuild(
    soid,
    pg_whoami,
    acting_recovery_backfill,
    info,
    pg_log.get_missing(),
    peer_missing,
    peer_info);
}

// 提交操作前推演各参与者的版本以及异步恢复目标仍缺的对象。
void PeeringState::pre_submit_op(
  const hobject_t &hoid,
  const vector<pg_log_entry_t>& logv,
  eversion_t at_version)
{
  if (at_version > eversion_t()) {
    for (auto &&i : get_acting_recovery_backfill()) {
      if (i == primary) continue;
      pg_info_t &pinfo = peer_info[i];
      // keep peer_info up to date
      // 仅此前完整的对端可同步推进预计完整版本。
      if (pinfo.last_complete == pinfo.last_update)
	pinfo.last_complete = at_version;
      pinfo.last_update = at_version;
    }
  }

  bool requires_missing_loc = false;
  for (auto &&i : get_async_recovery_targets()) {
    // 异步目标原本就缺该对象时，新写入也需更新其所需版本。
    if (i == primary || !get_peer_missing(i).is_missing(hoid))
      continue;
    requires_missing_loc = true;
    for (auto &&entry: logv) {
      peer_missing[i].add_next_event(entry, pool.info, i.shard);
    }
  }

  // 有异步缺失才按本批日志重建对象的需求和可取位置。
  if (requires_missing_loc) {
    for (auto &&entry: logv) {
      psdout(30) << "missing_loc before: "
		 << missing_loc.get_locations(entry.soid) << dendl;
      missing_loc.add_missing(entry.soid, entry.version,
                              eversion_t(), entry.is_delete());
      // clear out missing_loc
      // 清除旧版本来源，只登记现役中未缺该对象的分片。
      missing_loc.clear_location(entry.soid);
      for (auto &i: get_actingset()) {
        if (!get_peer_missing(i).is_missing(entry.soid))
          missing_loc.add_location(entry.soid, i);
      }
      psdout(30) << "missing_loc after: "
		 << missing_loc.get_locations(entry.soid) << dendl;
    }
  }
}

// 恢复事务提交后更新本地已落盘的连续完整水位。
void PeeringState::recovery_committed_to(eversion_t version)
{
  psdout(10) << "version " << version
	     << " now ondisk" << dendl;
  // 经典 PG 的提交回调持有 PG 锁并检查是否已重置，旧轮次不能覆盖新水位。
  last_complete_ondisk = version;

  // 追到当前更新版本时副本向主端报告，主端则重算共同下界。
  if (last_complete_ondisk == info.last_update) {
    if (!is_primary()) {
      // Either we are a replica or backfill target.
      // we are fully up to date.  tell the primary!
      // 副本借裁剪消息上报完整版本，真正的共同裁剪点由主端计算。
      pl->send_cluster_message(
	get_primary().osd,
	TOPNSPC::make_message<MOSDPGTrim>(
	  get_osdmap_epoch(),
	  spg_t(info.pgid.pgid, primary.shard),
	  last_complete_ondisk),
	get_osdmap_epoch());
    } else {
      calc_min_last_complete_ondisk();
    }
  }
}

// 写入完成时分别保存提交版本与已落盘的完整版本。
void PeeringState::complete_write(eversion_t v, eversion_t lc)
{
  pg_committed_to = v;
  last_complete_ondisk = lc;
  calc_min_last_complete_ondisk();
}

// 常规裁剪同时受全组落盘完整水位和本地回滚点约束。
void PeeringState::calc_trim_to()
{
  size_t target = pl->get_target_pg_log_entries();

  eversion_t limit = std::min(
    min_last_complete_ondisk,
    pg_log.get_can_rollback_to());
  // 只有边界已知、发生变化且日志超出保留目标时才计算。
  if (limit != eversion_t() &&
      limit != pg_trim_to &&
      pg_log.get_log().approx_size() > target) {
    // 单轮裁剪条数受上限限制，正常配置下不足最小批量就等待。
    size_t num_to_trim = std::min(pg_log.get_log().approx_size() - target,
                             cct->_conf->osd_pg_log_trim_max);
    if (num_to_trim < cct->_conf->osd_pg_log_trim_min &&
        cct->_conf->osd_pg_log_trim_max >= cct->_conf->osd_pg_log_trim_min) {
      return;
    }
    auto it = pg_log.get_log().log.begin();
    eversion_t new_trim_to;
    // 从最早实体条目向后数，碰到安全上界即停止。
    for (size_t i = 0; i < num_to_trim; ++i) {
      new_trim_to = it->version;
      ++it;
      if (new_trim_to > limit) {
        new_trim_to = limit;
        psdout(10) << "calc_trim_to trimming to min_last_complete_ondisk" << dendl;
        break;
      }
    }
    psdout(10) << "calc_trim_to " << pg_trim_to << " -> " << new_trim_to << dendl;
    // 这里只确定建议裁剪位置，实际删除由日志层执行。
    pg_trim_to = new_trim_to;
    ceph_assert(pg_trim_to <= pg_log.get_head());
    ceph_assert(pg_trim_to <= min_last_complete_ondisk);
  }
}

// 积极裁剪改用本地日志头、回滚点和提交水位共同限幅。
void PeeringState::calc_trim_to_aggressive()
{
  size_t target = pl->get_target_pg_log_entries();

  // limit pg log trimming up to the can_rollback_to value
  eversion_t limit = std::min({
    pg_log.get_head(),
    pg_log.get_can_rollback_to(),
    pg_committed_to});
  psdout(10) << "limit = " << limit << dendl;

  if (limit != eversion_t() &&
      limit != pg_trim_to &&
      pg_log.get_log().approx_size() > target) {
    psdout(10) << "approx pg log length =  "
             << pg_log.get_log().approx_size() << dendl;
    // 超出目标的估算条数仍须遵守单轮批量限制。
    uint64_t num_to_trim = std::min<uint64_t>(pg_log.get_log().approx_size() - target,
                                              cct->_conf->osd_pg_log_trim_max);
    psdout(10) << "num_to_trim =  " << num_to_trim << dendl;
    if (num_to_trim < cct->_conf->osd_pg_log_trim_min &&
	cct->_conf->osd_pg_log_trim_max >= cct->_conf->osd_pg_log_trim_min) {
      return;
    }
    // Keep the newest `target` entries and trim at most num_to_trim from the
    // tail. Versions grow towards the head, so the trim point is the entry
    // min(num_to_trim, size - target) from the tail: walk only that far,
    // not `target` entries from the head as well. num_to_trim is 0 when
    // osd_pg_log_trim_max is 0; the trim point is then the oldest entry.
    const auto& log = pg_log.get_log().log;
    const size_t len = log.size();
#ifndef NDEBUG
    // Debug builds also run the previous algorithm, which walked the log from
    // both ends, and check that the trim point is the same.
    auto walk_both_ends = [&]() -> std::optional<eversion_t> {
      auto it = log.begin(); // oldest log entry
      auto rit = log.rbegin();
      eversion_t by_n_to_keep; // start from tail
      eversion_t by_n_to_trim = eversion_t::max(); // start from head
      for (size_t i = 0; it != log.end(); ++it, ++rit) {
        i++;
        if (i > target && by_n_to_keep == eversion_t()) {
          by_n_to_keep = rit->version;
        }
        if (i >= num_to_trim && by_n_to_trim == eversion_t::max()) {
          by_n_to_trim = it->version;
        }
        if (by_n_to_keep != eversion_t() &&
            by_n_to_trim != eversion_t::max()) {
          break;
        }
      }
      if (by_n_to_keep == eversion_t()) {
        return std::nullopt;
      }
      return std::min({by_n_to_keep, by_n_to_trim, limit});
    };
#endif
    // 实体记录数未超目标时即使估算跨度更大也无需裁剪。
    if (len <= target) {
#ifndef NDEBUG
      ceph_assert(!walk_both_ends());
#endif
      return;
    }
    auto it = log.begin(); // oldest log entry
    // 最多裁到仍能保留目标条数的位置，批量上限为零时也以最老一条为候选。
    std::advance(it, std::min<uint64_t>(std::max<uint64_t>(num_to_trim, 1),
                                        len - target) - 1);

    // 目标保留条数满足后仍要服从提交与回滚边界。
    pg_trim_to = std::min(it->version, limit);
#ifndef NDEBUG
    ceph_assert(walk_both_ends() == pg_trim_to);
#endif
    psdout(10) << "pg_trim_to now " << pg_trim_to << dendl;
    ceph_assert(pg_trim_to <= pg_log.get_head());
  }
}

// 应用对象统计增量，并同步已经覆盖该对象的回填目标。
void PeeringState::apply_op_stats(
  const hobject_t &soid,
  const object_stat_sum_t &delta_stats)
{
  psdout(20) << fmt::format(
	"apply_op_stats {} d.objs={} d.clns={} d.bytes={}"
	" -> objs={} clns={} bytes={}",
	soid, delta_stats.num_objects, delta_stats.num_object_clones,
	delta_stats.num_bytes,
	info.stats.stats.sum.num_objects + delta_stats.num_objects,
	info.stats.stats.sum.num_object_clones + delta_stats.num_object_clones,
	info.stats.stats.sum.num_bytes + delta_stats.num_bytes)
	     << dendl;
  info.stats.stats.add(delta_stats);
  // 将结果限制为非负数，避免后续缺失估算使用负计数。
  info.stats.stats.floor(0);

  for (auto i = get_backfill_targets().begin();
       i != get_backfill_targets().end();
       ++i) {
    pg_shard_t bt = *i;
    pg_info_t& pinfo = peer_info[bt];
    // 游标尚未经过对象时由回填完成路径另行计入。
    if (soid <= pinfo.last_backfill)
      pinfo.stats.stats.add(delta_stats);
  }
}

// 将刚完成回填的对象统计补给游标尚未越过它的目标。
void PeeringState::update_complete_backfill_object_stats(
  const hobject_t &hoid,
  const pg_stat_t &stats)
{
  for (auto &&bt: get_backfill_targets()) {
    pg_info_t& pinfo = peer_info[bt];
    //Add stats to all peers that were missing object
    if (hoid > pinfo.last_backfill)
      pinfo.stats.add(stats);
  }
}

// 更新远端回填进度，到达末尾时用主端统计对齐累计值。
void PeeringState::update_peer_last_backfill(
  pg_shard_t peer,
  const hobject_t &new_last_backfill)
{
  pg_info_t &pinfo = peer_info[peer];
  pinfo.last_backfill = new_last_backfill;
  // 以最大对象哨兵表示回填结束，消除增量恢复造成的统计偏差。
  if (new_last_backfill.is_max()) {
    /* pinfo.stats might be wrong if we did log-based recovery on the
     * backfilled portion in addition to continuing backfill.
     */
    pinfo.stats = info.stats;
  }
}

// 将已确认保有可回退版本的对端登记为对象来源。
void PeeringState::set_revert_with_targets(
  const hobject_t &soid,
  const set<pg_shard_t> &good_peers)
{
  for (auto &&peer: good_peers) {
    missing_loc.add_location(soid, peer);
  }
}

// 按分片保存对端报告的落盘完整水位，供后续求最小值。
void PeeringState::update_peer_last_complete_ondisk(
  pg_shard_t fromosd,
  eversion_t lcod) {
  psdout(20) << "updating peer_last_complete_ondisk"
             << " of osd: "<< fromosd << " to: "
             << lcod << dendl;
  peer_last_complete_ondisk[fromosd] = lcod;
}

// 单独记录本地落盘完整水位，不在这里推断全组进度。
void PeeringState::update_last_complete_ondisk(
  eversion_t lcod) {
  psdout(20) << "updating last_complete_ondisk"
             << " to: " << lcod << dendl;
  last_complete_ondisk = lcod;
}

// 给指定回填目标登记待补版本，已有版本按未知处理。
void PeeringState::prepare_backfill_for_missing(
  const hobject_t &soid,
  const eversion_t &version,
  const vector<pg_shard_t> &targets) {
  for (auto &&peer: targets) {
    peer_missing[peer].add(soid, version, eversion_t(), false);
  }
}

// 替换摘要中的命中集历史，写回由外层安排。
void PeeringState::update_hset(const pg_hit_set_history_t &hset_history)
{
  info.hit_set = hset_history;
}

/*------------ Peering State Machine----------------*/
#undef dout_prefix
#define dout_prefix (context< PeeringMachine >().dpp->gen_prefix(*_dout) \
                    << "state<" << get_state_name() << ">: ")
#undef psdout
#define psdout(x) ldout(context< PeeringMachine >().cct, x)

#define DECLARE_LOCALS                                  \
  PeeringState *ps = context< PeeringMachine >().state; \
  std::ignore = ps;                                     \
  PeeringListener *pl = context< PeeringMachine >().pl; \
  std::ignore = pl


/*------Crashed-------*/
// 状态机收到无法处理的事件时终止，并保留上一状态与事件描述。
PeeringState::Crashed::Crashed(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Crashed")
{
  context< PeeringMachine >().log_enter(state_name);
  auto& machine = context< PeeringMachine >();
  ceph_abort_msg(
    std::string("bad state machine event in state '") +
    (machine.last_exited_state ? machine.last_exited_state : "unknown") +
    "': " + machine.last_event_desc);
}


/*------Initial-------*/
// 初始状态等待首个角色或对端消息确定启动路径。
PeeringState::Initial::Initial(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Initial")
{
  context< PeeringMachine >().log_enter(state_name);
}

// 首条通告由主端接收，先保存对端证据再进入主端分支。
boost::statechart::result PeeringState::Initial::react(const MNotifyRec& notify)
{
  DECLARE_LOCALS;
  ps->proc_replica_notify(notify.from, notify.notify);
  ps->set_last_peering_reset();
  return transit< Primary >();
}

// 先切换到等待主端的状态，再让它消费这份摘要。
boost::statechart::result PeeringState::Initial::react(const MInfoRec& i)
{
  DECLARE_LOCALS;
  ceph_assert(!ps->is_primary());
  post_event(i);
  return transit< Stray >();
}

// 日志早于角色初始化到达时重新投递，避免丢掉激活所需内容。
boost::statechart::result PeeringState::Initial::react(const MLogRec& i)
{
  DECLARE_LOCALS;
  ceph_assert(!ps->is_primary());
  post_event(i);
  return transit< Stray >();
}

void PeeringState::Initial::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_initial_latency, dur);
}

/*------Started-------*/
// 启动后的公共状态承接各角色未消费的地图和刷盘事件。
PeeringState::Started::Started(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started")
{
  context< PeeringMachine >().log_enter(state_name);
}

// 旧区间刷盘完成后，将暂存消息归还当前事件。
boost::statechart::result
PeeringState::Started::react(const IntervalFlush&)
{
  psdout(10) << "Ending blocked outgoing recovery messages" << dendl;
  context< PeeringMachine >().state->end_block_outgoing();
  return discard_event();
}

// 各子状态上交的地图变更在此统一判断是否需要重启。
boost::statechart::result PeeringState::Started::react(const AdvMap& advmap)
{
  DECLARE_LOCALS;
  psdout(10) << "Started advmap" << dendl;
  // 即使无需重新配对也要记录刚进入满状态的代次。
  ps->check_full_transition(advmap.lastmap, advmap.osdmap);
  if (ps->should_restart_peering(
	advmap.up_primary,
	advmap.acting_primary,
	advmap.newup,
	advmap.newacting,
	advmap.lastmap,
	advmap.osdmap)) {
    psdout(10) << "should_restart_peering, transitioning to Reset"
		       << dendl;
    // 重投当前地图，让 Reset 在清理旧状态后安装新区间。
    post_event(advmap);
    return transit< Reset >();
  }
  // 区间仍有效时仅剔除离线对端的证据。
  ps->remove_down_peer_info(advmap.osdmap);
  return discard_event();
}

boost::statechart::result PeeringState::Started::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->close_section();
  return discard_event();
}

boost::statechart::result PeeringState::Started::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "Started");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 离开运行层时旧读等待和滞后标志一并失效。
void PeeringState::Started::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_started_latency, dur);
  // 新角色需要重新判断旧读租约和当前租约是否仍限制访问。
  ps->state_clear(PG_STATE_WAIT | PG_STATE_LAGGY);
}

/*--------Reset---------*/
// 重置本轮刷盘计数，并划定旧事件的失效代次。
PeeringState::Reset::Reset(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Reset")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  ps->flushes_in_progress = 0;
  ps->set_last_peering_reset();
  ps->log_weirdness();
}

// 刷盘也可能在重新选定角色前完成，此时同样放行缓冲消息。
boost::statechart::result
PeeringState::Reset::react(const IntervalFlush&)
{
  psdout(10) << "Ending blocked outgoing recovery messages" << dendl;
  context< PeeringMachine >().state->end_block_outgoing();
  return discard_event();
}

// 重置期间逐张检查地图，直到收到激活地图事件。
boost::statechart::result PeeringState::Reset::react(const AdvMap& advmap)
{
  DECLARE_LOCALS;
  psdout(10) << "Reset advmap" << dendl;

  ps->check_full_transition(advmap.lastmap, advmap.osdmap);

  if (ps->should_restart_peering(
	advmap.up_primary,
	advmap.acting_primary,
	advmap.newup,
	advmap.newacting,
	advmap.lastmap,
	advmap.osdmap)) {
    psdout(10) << "should restart peering, calling start_peering_interval again"
		       << dendl;
    // 需要切换区间时把角色变动和历史更新编入当前事务。
    ps->start_peering_interval(
      advmap.lastmap,
      advmap.newup, advmap.up_primary,
      advmap.newacting, advmap.acting_primary,
      context< PeeringMachine >().get_cur_transaction());
  }
  // 清理离线来源后核对仍需保留的过去区间。
  ps->remove_down_peer_info(advmap.osdmap);
  ps->check_past_interval_bounds();
  return discard_event();
}

// 地图激活后向已知主端通告本地历史并进入角色选择。
boost::statechart::result PeeringState::Reset::react(const ActMap&)
{
  DECLARE_LOCALS;
  // 只有需要通告且实际主端存在时才构造消息。
  if (ps->should_send_notify() && ps->get_primary().osd >= 0) {
    ps->info.history.refresh_prior_readable_until_ub(
      pl->get_mnow(),
      ps->prior_readable_until_ub);
    // 携带当前读权限上界、过去区间和本地支持的特性。
    context< PeeringMachine >().send_notify(
      ps->get_primary().osd,
      pg_notify_t(
	ps->get_primary().shard, ps->pg_whoami.shard,
	ps->get_osdmap_epoch(),
	ps->get_osdmap_epoch(),
	ps->info,
	ps->past_intervals,
	ps->local_pg_acting_features));
  }

  // 以最新成员刷新心跳后再进入运行层。
  ps->update_heartbeat_peers();

  return transit< Started >();
}

boost::statechart::result PeeringState::Reset::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->close_section();
  return discard_event();
}

boost::statechart::result PeeringState::Reset::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "Reset");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

void PeeringState::Reset::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_reset_latency, dur);
}

/*-------Start---------*/
// 按当前映射投递角色事件，非主成员先等待主端指示。
PeeringState::Start::Start(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Start")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  if (ps->is_primary()) {
    psdout(1) << "transitioning to Primary" << dendl;
    post_event(MakePrimary());
  } else { //is_stray
    psdout(1) << "transitioning to Stray" << dendl;
    post_event(MakeStray());
  }
}

void PeeringState::Start::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_start_latency, dur);
}

/*---------Primary--------*/
// 主端进入时检查是否为从未成功启动的新 PG。
PeeringState::Primary::Primary(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;
  ceph_assert(ps->want_acting.empty());

  // set CREATING bit until we have peered for the first time.
  // 无历史启动记录时设置创建标志，并建立各时间字段的初值。
  if (ps->info.history.last_epoch_started == 0) {
    ps->state_set(PG_STATE_CREATING);
    // use the history timestamp, which ultimately comes from the
    // monitor in the create case.
    utime_t t = ps->info.history.last_scrub_stamp;
    ps->info.stats.last_fresh = t;
    ps->info.stats.last_active = t;
    ps->info.stats.last_change = t;
    ps->info.stats.last_peered = t;
    ps->info.history.last_clean = t;
    ps->info.history.last_degraded = t;
    ps->info.history.vuln_window_reported = t;
    ps->info.stats.last_clean = t;
    ps->info.stats.last_degraded = t;
    ps->info.stats.last_unstale = t;
    ps->info.stats.last_undegraded = t;
    ps->info.stats.last_fullsized = t;
    ps->info.stats.last_scrub_stamp = t;
    ps->info.stats.last_deep_scrub_stamp = t;
    ps->info.stats.last_clean_scrub_stamp = t;
  }
}

// 主端子状态未专门消费的通告仍要纳入对端视图。
boost::statechart::result PeeringState::Primary::react(const MNotifyRec& notevt)
{
  DECLARE_LOCALS;
  psdout(7) << "handle_pg_notify from osd." << notevt.from << dendl;
  ps->proc_replica_notify(notevt.from, notevt.notify);
  return discard_event();
}

// 地图激活后将当前主端状态交给 OSD 发布。
boost::statechart::result PeeringState::Primary::react(const ActMap&)
{
  DECLARE_LOCALS;
  psdout(7) << "handle ActMap primary" << dendl;
  pl->publish_stats_to_osd();
  return discard_event();
}

// 将强制恢复请求交给带状态条件的优先级更新路径。
boost::statechart::result PeeringState::Primary::react(
  const SetForceRecovery&)
{
  DECLARE_LOCALS;
  ps->set_force_recovery(true);
  return discard_event();
}

// 撤销恢复提权，恢复正常调度优先级。
boost::statechart::result PeeringState::Primary::react(
  const UnsetForceRecovery&)
{
  DECLARE_LOCALS;
  ps->set_force_recovery(false);
  return discard_event();
}

// 仍为主端时才将深度检查和修复选项转交监听器。
boost::statechart::result PeeringState::Primary::react(
  const RequestScrub& evt)
{
  DECLARE_LOCALS;
  if (ps->is_primary()) {
    pl->scrub_requested(evt.deep, evt.repair);
    psdout(10) << "marking for scrub" << dendl;
  }
  return discard_event();
}

// 请求提升正在等待或进行的回填任务优先级。
boost::statechart::result PeeringState::Primary::react(
  const SetForceBackfill&)
{
  DECLARE_LOCALS;
  ps->set_force_backfill(true);
  return discard_event();
}

// 取消回填提权时同步更新已有本地预约。
boost::statechart::result PeeringState::Primary::react(
  const UnsetForceBackfill&)
{
  DECLARE_LOCALS;
  ps->set_force_backfill(false);
  return discard_event();
}

// 退出主端角色时撤销期望布局和监听器中的主端状态。
void PeeringState::Primary::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  ps->want_acting.clear();
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_primary_latency, dur);
  pl->clear_primary_state();
  ps->state_clear(PG_STATE_CREATING);
}

/*---------Peering--------*/
// 进入主端配对阶段，尚不能按已配对状态提供服务。
PeeringState::Peering::Peering(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Peering"),
    history_les_bound(false)
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  ceph_assert(!ps->is_peered());
  ceph_assert(!ps->is_peering());
  ceph_assert(ps->is_primary());
  ps->state_set(PG_STATE_PEERING);
}

// 即使当前映射未变，历史探测集合也可能因新地图失效。
boost::statechart::result PeeringState::Peering::react(const AdvMap& advmap)
{
  DECLARE_LOCALS;
  psdout(10) << "Peering advmap" << dendl;
  // 必要历史成员的状态改变时交回 Reset 重新计算。
  if (prior_set.affected_by_map(*(advmap.osdmap), ps->dpp)) {
    psdout(1) << "Peering, affected_by_map, going to Reset" << dendl;
    post_event(advmap);
    return transit< Reset >();
  }

  // 可沿用历史集合时刷新存活确认与旧租约等待条件。
  ps->adjust_need_up_thru(advmap.osdmap);
  ps->check_prior_readable_down_osds(advmap.osdmap);

  // 继续让外层检查普通映射变化。
  return forward_event();
}

boost::statechart::result PeeringState::Peering::react(const QueryState& q)
{
  DECLARE_LOCALS;

  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;

  q.f->open_array_section("past_intervals");
  ps->past_intervals.dump(q.f);
  q.f->close_section();

  q.f->open_array_section("probing_osds");
  for (auto p = prior_set.probe.begin(); p != prior_set.probe.end(); ++p)
    q.f->dump_stream("osd") << *p;
  q.f->close_section();

  if (prior_set.pg_down)
    q.f->dump_string("blocked", "peering is blocked due to down osds");

  q.f->open_array_section("down_osds_we_would_probe");
  for (auto p = prior_set.down.begin(); p != prior_set.down.end(); ++p)
    q.f->dump_int("osd", *p);
  q.f->close_section();

  q.f->open_array_section("peering_blocked_by");
  for (auto p = prior_set.blocked_by.begin();
       p != prior_set.blocked_by.end();
       ++p) {
    q.f->open_object_section("osd");
    q.f->dump_int("osd", p->first);
    q.f->dump_int("current_lost_at", p->second);
    q.f->dump_string("comment", "starting or marking this osd lost may let us proceed");
    q.f->close_section();
  }
  q.f->close_section();

  if (history_les_bound) {
    q.f->open_array_section("peering_blocked_by_detail");
    q.f->open_object_section("item");
    q.f->dump_string("detail","peering_blocked_by_history_les_bound");
    q.f->close_section();
    q.f->close_section();
  }

  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::Peering::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "Peering");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 离开配对阶段时停止跟踪旧探测目标。
void PeeringState::Peering::exit()
{

  DECLARE_LOCALS;
  psdout(10) << "Leaving Peering" << dendl;
  context< PeeringMachine >().log_exit(state_name, enter_time);
  ps->state_clear(PG_STATE_PEERING);
  pl->clear_probe_targets();

  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_peering_latency, dur);
}

#undef dout_prefix
#define dout_prefix (dpp->gen_prefix(*_dout)) \
        << "PeeringState::" << __func__ << " "

// 开始累计实际重建耗时，已有未结束片段时不重复起算。
void PeeringState::arm_rebuild_span()
{
  if (info.history.last_rebuild_active_start <=
      info.history.rebuild_span_reported) {
    info.history.last_rebuild_active_start = ceph_clock_now();
    ldout(cct, 15) << "rebuild-stats: active-rebuild span armed for "
                   << info.pgid << " at "
                   << info.history.last_rebuild_active_start << dendl;
    // Mark info dirty and let PG::publish_stats_to_osd() force an immediate,
    // standalone write if nothing else is already about to.
    dirty_info = true;
    // Also flag that replicas don't know about this onset yet.
    // Active::react(AdvMap) retries share_pg_info() on our behalf until one
    // actually goes out, the same way it does for a recorded close.
    rebuild_stats_unshared = true;
  }
}

// 暂停重建时只累加尚未结算的工作时间。
void PeeringState::pause_rebuild_span()
{
  // Only rebuild_span_reported advances here -- last_rebuild_active_start
  // stays pinned (it gets overwritten by the next arm anyway) so merge()
  // can tell "currently armed" (onset > reported) apart from "not
  // currently armed" using the same single comparison it already uses
  // for the vulnerability-window onset.
  if (info.history.last_rebuild_active_start >
      info.history.rebuild_span_reported) {
    utime_t now = ceph_clock_now();
    // 保存已用时长和暂停点，让排队等待不计入下一段。
    info.history.rebuild_active_accum +=
      now - info.history.last_rebuild_active_start;
    info.history.rebuild_span_reported = now;
    ldout(cct, 15) << "rebuild-stats: paused rebuild span for " << info.pgid
                   << " accumulated=" << info.history.rebuild_active_accum
                   << dendl;
    // Mark info dirty and let PG::publish_stats_to_osd() force an immediate,
    // standalone write if nothing else is already about to.
    dirty_info = true;
    // Also flag that replicas don't know about this pause yet -- same
    // reasoning as arm_rebuild_span()'s own flag set, for a handover landing
    // between a pause and the next share.
    rebuild_stats_unshared = true;
  }
}

// 重建结束时合并最后一段工作时间并清空本轮累计值。
void PeeringState::close_rebuild_span()
{
  // Fold any still-armed remainder in first. Guarded on
  // rebuild_active_accum itself, not on whether something was *just*
  // armed -- a span paused by an earlier call already advanced
  // rebuild_span_reported (so pause_rebuild_span() above is a no-op by
  // the time close fires), but its accumulated time is still waiting
  // here to be recorded.
  pause_rebuild_span();
  if (info.history.rebuild_active_accum != utime_t()) {
    const utime_t dur = info.history.rebuild_active_accum;
    if (dur.to_msec() > 0) {
      PerfCounters &perf = pl->get_peering_perf();
      perf.tinc_with_max(rs_pg_rebuild_duration, dur);
      perf.set_min_nonzero(rs_pg_rebuild_duration_min, dur.to_nsec());
      ldout(cct, 15) << "rebuild-stats: recorded rebuild span for "
                     << info.pgid << " duration=" << dur << dendl;
    } else {
      ldout(cct, 15) << "rebuild-stats: discarded rebuild span for "
                     << info.pgid << " duration=" << dur
                     << " (below timer resolution)" << dendl;
    }
    // 清零结果也需持久化并同步给可能接任的主端。
    info.history.rebuild_active_accum = utime_t();
    dirty_info = true;
    rebuild_stats_unshared = true;
  }
}

#undef dout_prefix
#define dout_prefix (context< PeeringMachine >().dpp->gen_prefix(*_dout) \
                    << "state<" << get_state_name() << ">: ")

/*------Backfilling-------*/
// 本地和远端预约齐备后进入实际回填。
PeeringState::Backfilling::Backfilling(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/Backfilling")
{
  context< PeeringMachine >().log_enter(state_name);


  DECLARE_LOCALS;
  ps->backfill_reserved = true;
  ps->state_clear(PG_STATE_BACKFILL_TOOFULL);
  ps->state_clear(PG_STATE_BACKFILL_WAIT);
  ps->state_set(PG_STATE_BACKFILLING);
  // 通知监听器可以开始工作，再记录重建起点并发布状态。
  pl->on_backfill_reserved();
  ps->arm_rebuild_span();
  // 发布状态可能改变历史，因此在发布之后判断是否还要共享。
  pl->publish_stats_to_osd();
  // Share the arm right away instead of waiting on the AdvMap retry -- we're
  // a substate of Active, so acting_recovery_backfill is already populated
  // and share_pg_info() is safe to call directly here.
  // 起点历史尚未共享时同步给副本，便于切主后继续计算。
  if (ps->rebuild_stats_unshared) {
    ps->share_pg_info();
  }
}

// 撤销本地后台名额，并向每个回填目标发送释放消息。
void PeeringState::Backfilling::backfill_release_reservations()
{
  DECLARE_LOCALS;
  pl->cancel_local_background_io_reservation();
  for (auto it = ps->backfill_targets.begin();
       it != ps->backfill_targets.end();
       ++it) {
    ceph_assert(*it != ps->pg_whoami);
    pl->send_cluster_message(
      it->osd,
      TOPNSPC::make_message<MBackfillReserve>(
	MBackfillReserve::RELEASE,
	spg_t(ps->info.pgid.pgid, it->shard),
	ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  }
}

// 暂停回填先归还名额，再让监听器停止当前工作。
void PeeringState::Backfilling::suspend_backfill()
{
  DECLARE_LOCALS;
  backfill_release_reservations();
  // 经典 PG 清空待答扫描集合，使暂停前发出的扫描结果失效。
  pl->on_backfill_suspended();
}

// 回填完成后重新检查期间是否产生了新的日志缺失。
boost::statechart::result
PeeringState::Backfilling::react(const Backfilled &c)
{
  DECLARE_LOCALS;
  backfill_release_reservations();
  if (ps->needs_recovery()) {
    // 若需继续补对象则重新排队申请恢复名额。
    return transit<WaitLocalRecoveryReserved>();
  }
  return transit<Recovered>();
}

// 从回填转池迁移前释放原任务占用的资源。
boost::statechart::result
PeeringState::Backfilling::react(const DoPoolMigration &c)
{
  backfill_release_reservations();
  return transit<WaitLocalPoolMigrationReserved>();
}

// 延期事件只有在仍有未完成回填时才触发重排。
boost::statechart::result
PeeringState::Backfilling::react(const DeferBackfill &c)
{
  DECLARE_LOCALS;
  if (ps->needs_backfill()) {
    psdout(10) << "defer backfill, retry delay " << c.delay << dendl;
    ps->state_set(PG_STATE_BACKFILL_WAIT);
    ps->state_clear(PG_STATE_BACKFILLING);
    suspend_backfill();

    // 将事件指定的延迟和当前地图代次一起交给调度器。
    pl->schedule_event_after(
      std::make_shared<PGPeeringEvent>(
	ps->get_osdmap_epoch(),
	ps->get_osdmap_epoch(),
	RequestBackfill()),
      c.delay);
    return transit<NotBackfilling>();
  } else {
    // raced with MOSDPGBackfill::OP_BACKFILL_FINISH, ignore
    psdout(10) << "discarding stale DeferBackfill event , pg does not need "
		  "backfill anymore"
	       << dendl;
    return discard_event();
  }
}

// 未定位对象阻塞回填时暂停任务，等新来源出现。
boost::statechart::result
PeeringState::Backfilling::react(const UnfoundBackfill &c)
{
  DECLARE_LOCALS;
  psdout(10) << "backfill has unfound, can't continue" << dendl;
  ps->state_set(PG_STATE_BACKFILL_UNFOUND);
  ps->state_clear(PG_STATE_BACKFILLING);
  suspend_backfill();
  return transit<NotBackfilling>();
}

// 目标容量不足撤销授权时释放全部预约并标记空间阻塞。
boost::statechart::result
PeeringState::Backfilling::react(const RemoteReservationRevokedTooFull &)
{
  DECLARE_LOCALS;

  ps->state_set(PG_STATE_BACKFILL_TOOFULL);
  ps->state_clear(PG_STATE_BACKFILLING);
  suspend_backfill();

  // 按配置的回填重试间隔重新投递请求。
  pl->schedule_event_after(
    std::make_shared<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      RequestBackfill()),
    ps->cct->_conf->osd_backfill_retry_interval);

  return transit<NotBackfilling>();
}

// 普通撤销无需容量退避，仍有任务就重新竞争本地名额。
boost::statechart::result
PeeringState::Backfilling::react(const RemoteReservationRevoked &)
{
  DECLARE_LOCALS;
  if (ps->needs_backfill()) {
    ps->state_set(PG_STATE_BACKFILL_WAIT);
    suspend_backfill();
    return transit<WaitLocalBackfillReserved>();
  } else {
    // raced with MOSDPGBackfill::OP_BACKFILL_FINISH, ignore
    return discard_event();
  }
}

// 离开回填时撤销持有标记和本轮强制优先级。
void PeeringState::Backfilling::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  ps->backfill_reserved = false;
  ps->state_clear(PG_STATE_BACKFILLING);
  ps->state_clear(PG_STATE_FORCED_BACKFILL | PG_STATE_FORCED_RECOVERY);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_backfilling_latency, dur);
}

/*--WaitRemoteBackfillReserved--*/

// 以目标集合首项初始化迭代器，串行申请远端回填资源。
PeeringState::WaitRemoteBackfillReserved::WaitRemoteBackfillReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/WaitRemoteBackfillReserved"),
    backfill_osd_it(context< Active >().remote_shards_to_reserve_backfill.begin())
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  ps->state_set(PG_STATE_BACKFILL_WAIT);
  pl->publish_stats_to_osd();
  // 用内部事件启动首轮申请，此时还没有任何远端确认。
  post_event(RemoteBackfillReserved());
}

// 每次确认驱动下一次申请，迭代器耗尽后才报告全部就绪。
boost::statechart::result
PeeringState::WaitRemoteBackfillReserved::react(const RemoteBackfillReserved &evt)
{
  DECLARE_LOCALS;

  int64_t num_bytes = ps->info.stats.stats.sum.num_bytes;
  psdout(10) << __func__ << " num_bytes " << num_bytes << dendl;
  if (backfill_osd_it !=
      context< Active >().remote_shards_to_reserve_backfill.end()) {
    // The primary never backfills itself
    ceph_assert(*backfill_osd_it != ps->pg_whoami);
    // 将主端字节数和该目标原有字节数交给对端估算空间。
    pl->send_cluster_message(
      backfill_osd_it->osd,
      TOPNSPC::make_message<MBackfillReserve>(
	MBackfillReserve::REQUEST,
	spg_t(context< PeeringMachine >().spgid.pgid, backfill_osd_it->shard),
	ps->get_osdmap_epoch(),
	ps->get_backfill_priority(),
        num_bytes,
        ps->peer_bytes[*backfill_osd_it]),
      ps->get_osdmap_epoch());
    // 发出后即推进游标，下次收到授权才继续。
    ++backfill_osd_it;
  } else {
    // 全部获准后才释放空间估算缓存并投递就绪事件。
    ps->peer_bytes.clear();
    post_event(AllBackfillsReserved());
  }
  return discard_event();
}

void PeeringState::WaitRemoteBackfillReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;

  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitremotebackfillreserved_latency, dur);
}

// 远端申请中途失败时撤销本地预约并回收已经申请的前缀。
void PeeringState::WaitRemoteBackfillReserved::retry()
{
  DECLARE_LOCALS;
  pl->cancel_local_background_io_reservation();

  // Send CANCEL to all previously acquired reservations
  set<pg_shard_t>::const_iterator it, begin, end;
  begin = context< Active >().remote_shards_to_reserve_backfill.begin();
  end = context< Active >().remote_shards_to_reserve_backfill.end();
  ceph_assert(begin != end);
  // 游标指向下一待发目标，释放范围也覆盖刚遭拒的请求。
  for (it = begin; it != backfill_osd_it; ++it) {
    // The primary never backfills itself
    ceph_assert(*it != ps->pg_whoami);
    pl->send_cluster_message(
      it->osd,
      TOPNSPC::make_message<MBackfillReserve>(
	MBackfillReserve::RELEASE,
	spg_t(context< PeeringMachine >().spgid.pgid, it->shard),
	ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  }

  // 先撤销本轮排队状态再发布，延时到期后再重新竞争。
  ps->state_clear(PG_STATE_BACKFILL_WAIT);
  pl->publish_stats_to_osd();

  // 按配置的秒数退避后从本地预约重新开始，期间若发生重置，旧代次的重试会失效。
  pl->schedule_event_after(
    std::make_shared<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      RequestBackfill()),
    ps->cct->_conf->osd_backfill_retry_interval);
}

// 容量拒绝额外标记空间不足，然后走统一回收路径。
boost::statechart::result
PeeringState::WaitRemoteBackfillReserved::react(const RemoteReservationRejectedTooFull &evt)
{
  DECLARE_LOCALS;
  ps->state_set(PG_STATE_BACKFILL_TOOFULL);
  retry();
  return transit<NotBackfilling>();
}

// 普通撤销也必须释放此前已申请的其他目标。
boost::statechart::result
PeeringState::WaitRemoteBackfillReserved::react(const RemoteReservationRevoked &evt)
{
  retry();
  return transit<NotBackfilling>();
}

/*--WaitLocalBackfillReserved--*/
// 先排队申请本地回填名额，再进入逐个远端申请阶段。
PeeringState::WaitLocalBackfillReserved::WaitLocalBackfillReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/WaitLocalBackfillReserved")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  ps->state_set(PG_STATE_BACKFILL_WAIT);
  // 获准和被抢占分别回投本地就绪与立即延期事件。
  pl->request_local_background_io_reservation(
    ps->get_backfill_priority(),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      LocalBackfillReserved()),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DeferBackfill(0.0)));
  pl->publish_stats_to_osd();
}

void PeeringState::WaitLocalBackfillReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitlocalbackfillreserved_latency, dur);
}

/*----NotMigrating------*/
// 迁移暂停后发布当前等待或错误状态。
PeeringState::NotMigrating::NotMigrating(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/NotMigrating")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;
  pl->publish_stats_to_osd();
}

// 离开暂停状态时清掉上次迁移的未定位标志。
void PeeringState::NotMigrating::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_MIGRATION_UNFOUND);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_notmigrating_latency, dur);
}

/*----NotBackfilling------*/
// 回填暂停时结束当前计时片段，保留已累计的工作时长。
PeeringState::NotBackfilling::NotBackfilling(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/NotBackfilling")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_REPAIR);
  // Pause the active-rebuild latch: backfill is paused, not finished.
  ps->pause_rebuild_span();
  pl->publish_stats_to_osd();
  // Share the pause right away instead of waiting on the AdvMap retry -- we're
  // a substate of Active, so acting_recovery_backfill is already populated
  // and share_pg_info() is safe to call directly here.
  // 把暂停点交给副本，防止切主后继续累计空闲时间。
  if (ps->rebuild_stats_unshared) {
    ps->share_pg_info();
  }
}

boost::statechart::result PeeringState::NotBackfilling::react(const QueryUnfound& q)
{
  DECLARE_LOCALS;

  ps->query_unfound(q.f, "NotBackfilling");
  return discard_event();
}

// 已停止回填时丢弃迟到授权，不能据此重启旧任务。
boost::statechart::result
PeeringState::NotBackfilling::react(const RemoteBackfillReserved &evt)
{
  return discard_event();
}

// 已经退出预约流程时忽略迟到的容量拒绝。
boost::statechart::result
PeeringState::NotBackfilling::react(const RemoteReservationRejectedTooFull &evt)
{
  return discard_event();
}

// 下一轮回填离开等待态时清除旧的未定位标记。
void PeeringState::NotBackfilling::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_BACKFILL_UNFOUND);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_notbackfilling_latency, dur);
}

/*----NotRecovering------*/
// 对象恢复暂停后停止累计工作时间，并发布阻塞状态。
PeeringState::NotRecovering::NotRecovering(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/NotRecovering")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_REPAIR);
  // Pause the active-rebuild latch: recovery is paused, not finished.
  ps->pause_rebuild_span();
  pl->publish_stats_to_osd();
  // Share the pause right away instead of waiting on the AdvMap retry -- we're
  // a substate of Active, so acting_recovery_backfill is already populated
  // and share_pg_info() is safe to call directly here.
  // 必要时将新的累计值和暂停点同步给其他成员。
  if (ps->rebuild_stats_unshared) {
    ps->share_pg_info();
  }
}

boost::statechart::result PeeringState::NotRecovering::react(const QueryUnfound& q)
{
  DECLARE_LOCALS;

  ps->query_unfound(q.f, "NotRecovering");
  return discard_event();
}

// 离开暂停态后由新恢复结果重新判断是否仍有未定位对象。
void PeeringState::NotRecovering::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_RECOVERY_UNFOUND);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_notrecovering_latency, dur);
}

/*----MigratingSource----*/
// 来源取得迁移资格后清除旧错误并通知监听器启动迁移。
PeeringState::MigratingSource::MigratingSource(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/MigratingSource")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_MIGRATION_UNFOUND);
  ps->state_clear(PG_STATE_MIGRATION_ERROR);
  // 两端预约均可用后由监听器推进来源的迁移工作。
  pl->on_pool_migration_source_reserved();
  pl->publish_stats_to_osd();
}

// 来源同时归还本地后台名额与目标侧迁移预约。
void PeeringState::MigratingSource::migration_release_reservations()
{
  DECLARE_LOCALS;
  pl->cancel_local_background_io_reservation();
  pl->pool_migration_release_target_reservation();
}

// 暂停来源工作前先解除两侧资源占用。
void PeeringState::MigratingSource::suspend_migration()
{
  DECLARE_LOCALS;
  migration_release_reservations();
  pl->on_pool_migration_source_suspended();
}

// 来源完成时释放预约，向上报告迁移完成再进入已恢复状态。
boost::statechart::result
PeeringState::MigratingSource::react(const PoolMigrationDone &c)
{
  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_MIGRATING);
  migration_release_reservations();
  // Notify monitor that PG has completed migration
  pl->send_pg_migrated_pool();
  return transit<Recovered>();
}

// 延期迁移优先让在途操作排空后再恢复。
boost::statechart::result
PeeringState::MigratingSource::react(const DeferPoolMigration &c)
{
  DECLARE_LOCALS;
  psdout(10) << "defer pool migration, retry delay " << c.delay << dendl;
  ps->state_set(PG_STATE_MIGRATION_WAIT);
  suspend_migration();
  // 监听器未接管排空后的重试时才自行安排定时事件。
  if (!pl->pool_migration_resume_after_drain(c.delay)) {
    pl->schedule_event_after(
      std::make_shared<PGPeeringEvent>(
        ps->get_osdmap_epoch(),
        ps->get_osdmap_epoch(),
        DoPoolMigration()),
      c.delay);
  }
  return transit<NotMigrating>();
}

// 在外层收到迁移停止通知时保留未定位原因。
boost::statechart::result
PeeringState::Active::react(const PoolMigrationStoppedUnfound &)
{
  DECLARE_LOCALS;
  psdout(10) << "migration unfound signalled while not migrating, recording" << dendl;
  ps->state_set(PG_STATE_MIGRATION_UNFOUND);
  return discard_event();
}

// 已不在来源子状态时也要记录迟到的迁移错误。
boost::statechart::result
PeeringState::Active::react(const PoolMigrationStoppedError &evt)
{
  DECLARE_LOCALS;
  psdout(10) << "migration error " << evt.error_code
             << " signalled while not migrating, recording" << dendl;
  ps->state_set(PG_STATE_MIGRATION_ERROR);
  return discard_event();
}

// 来源发现无法定位的对象时停工并保留阻塞标志。
boost::statechart::result
PeeringState::MigratingSource::react(const PoolMigrationStoppedUnfound &)
{
  DECLARE_LOCALS;
  psdout(10) << "migration has unfound, can't continue" << dendl;
  ps->state_set(PG_STATE_MIGRATION_UNFOUND);
  ps->state_clear(PG_STATE_MIGRATING);
  suspend_migration();
  return transit<NotMigrating>();
}

// 容量不足时暂停来源，按池迁移重试间隔退避。
boost::statechart::result
PeeringState::MigratingSource::react(const PoolMigrationStoppedTooFull &)
{
  DECLARE_LOCALS;
  ps->state_set(PG_STATE_MIGRATION_TOOFULL);
  suspend_migration();
  float delay = ps->cct->_conf.get_val<double>("osd_pool_migration_retry_interval");
  // 排空回调和定时重试只能选一条路径。
  if (!pl->pool_migration_resume_after_drain(delay)) {
    pl->schedule_event_after(
      std::make_shared<PGPeeringEvent>(
        ps->get_osdmap_epoch(),
        ps->get_osdmap_epoch(),
        DoPoolMigration()),
      delay);
  }
  return transit<NotMigrating>();
}

// 预约被抢占后如无需等待在途操作即可重新排本地队列。
boost::statechart::result
PeeringState::MigratingSource::react(const PoolMigrationStoppedRevoked &)
{
  DECLARE_LOCALS;
  ps->state_set(PG_STATE_MIGRATION_WAIT);
  suspend_migration();
  if (pl->pool_migration_resume_after_drain(0)) {
    return transit<NotMigrating>();
  }
  return transit<WaitLocalPoolMigrationReserved>();
}

// 来源发生迁移错误时释放资源并保留错误状态，不在此自动重试。
boost::statechart::result
PeeringState::MigratingSource::react(const PoolMigrationStoppedError &evt)
{
  DECLARE_LOCALS;
  psdout(1) << "migration stopped with error " << evt.error_code << dendl;
  ps->state_set(PG_STATE_MIGRATION_ERROR);
  ps->state_clear(PG_STATE_MIGRATING);
  suspend_migration();
  return transit<NotMigrating>();
}

// 离开来源运行态时统一清除迁移中标记。
void PeeringState::MigratingSource::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_MIGRATING);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_migratingsource_latency, dur);
}

/*----MigratingTarget----*/
// 目标侧取得全部预约后清理旧阻塞状态并通知监听器。
PeeringState::MigratingTarget::MigratingTarget(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/MigratingTarget")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_MIGRATION_TOOFULL);
  ps->state_clear(PG_STATE_MIGRATION_WAIT);
  ps->state_clear(PG_STATE_MIGRATION_UNFOUND);
  ps->state_clear(PG_STATE_MIGRATION_ERROR);
  ps->state_set(PG_STATE_MIGRATING);
  // 交出当前恢复上下文的句柄，供监听器启动目标侧工作。
  pl->on_pool_migration_target_reserved(
    context< PeeringMachine >().get_recovery_ctx().handle);
  pl->publish_stats_to_osd();
}

// 释放目标集合资源，本地直接归还空间和名额，远端按分片发信。
void PeeringState::MigratingTarget::migration_release_reservations()
{
  DECLARE_LOCALS;
  for (auto i : context< Active >().remote_shards_to_reserve_migration) {
    if (i == ps->pg_whoami) {
      pl->unreserve_recovery_space();
      pl->cancel_remote_recovery_reservation();
    } else {
      pl->send_cluster_message(
	i.osd,
	TOPNSPC::make_message<MPoolMigrationReserve>(
	  MPoolMigrationReserve::RELEASE,
	  spg_t(ps->info.pgid.pgid, i.shard),
	  ps->get_osdmap_epoch()),
	ps->get_osdmap_epoch());
    }
  }
}

// 显式停止目标迁移时同时撤销后续再次预约的意图。
boost::statechart::result
PeeringState::MigratingTarget::react(const StopTargetPoolMigration &c)
{
  DECLARE_LOCALS;
  context< Active >().pool_migration_target_reservation_requested = false;
  migration_release_reservations();
  return transit<Clean>();
}

// 对象恢复优先，先按非容量原因暂停迁移再切换预约队列。
boost::statechart::result
PeeringState::MigratingTarget::react(const DoRecovery &c)
{
  DECLARE_LOCALS;
  pl->on_pool_migration_target_suspended(false);
  migration_release_reservations();
  return transit<WaitLocalRecoveryReserved>();
}

// 目标遭到容量拒绝时通知监听器并退回 Clean。
boost::statechart::result
PeeringState::MigratingTarget::react(const RemotePoolMigrationRejectedTooFull &)
{
  DECLARE_LOCALS;
  pl->on_pool_migration_target_suspended(true);
  migration_release_reservations();
  return transit<Clean>();
}

// 已授予的名额因空间不足被撤回时同样释放整组预约。
boost::statechart::result
PeeringState::MigratingTarget::react(const RemotePoolMigrationRevokedTooFull &)
{
  DECLARE_LOCALS;
  pl->on_pool_migration_target_suspended(true);
  migration_release_reservations();
  return transit<Clean>();
}

// 其他抢占保留等待标记，让目标稍后重新申请。
boost::statechart::result
PeeringState::MigratingTarget::react(const RemotePoolMigrationRevoked &)
{
  DECLARE_LOCALS;
  ps->state_set(PG_STATE_MIGRATION_WAIT);
  pl->on_pool_migration_target_suspended(false);
  migration_release_reservations();
  return transit<Clean>();
}

// 目标退出运行状态后不再对外标为迁移中。
void PeeringState::MigratingTarget::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_MIGRATING);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_migratingtarget_latency, dur);
}

/*--WaitRemotePoolMigrationReserved--*/
// 从目标参与集合首项开始逐个申请迁移资源。
PeeringState::WaitRemotePoolMigrationReserved::WaitRemotePoolMigrationReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/WaitRemotePoolMigrationReserved"),
    migration_osd_it(context< Active >().remote_shards_to_reserve_migration.begin())
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  // If first attempt at acquiring reservation set WAIT,
  // if retrying then retain either TOOFULL or WAIT from
  // previous attempt
  // 保留容量阻塞原因，避免重试时将它覆盖成普通等待。
  if (!ps->state_test(PG_STATE_MIGRATION_TOOFULL)) {
    ps->state_set(PG_STATE_MIGRATION_WAIT);
  }
  ps->state_clear(PG_STATE_MIGRATION_UNFOUND);
  ps->state_clear(PG_STATE_MIGRATION_ERROR);
  pl->publish_stats_to_osd();
  // 首次内部事件只用于驱动申请循环。
  post_event(RemotePoolMigrationReserved());
}

// 逐个为目标分片申请空间和调度名额，全部确认后再启动迁移。
boost::statechart::result
PeeringState::WaitRemotePoolMigrationReserved::react(const RemotePoolMigrationReserved &evt)
{
  DECLARE_LOCALS;
  int64_t num_objects = context< Active >().pool_migration_target_reservation_num_objects;
  int64_t num_bytes = context< Active >().pool_migration_target_reservation_num_bytes;
  psdout(10) << __func__ << " num_bytes " << num_bytes
	     << " num_objects " << num_objects << dendl;
  if (migration_osd_it !=
      context< Active >().remote_shards_to_reserve_migration.end()) {
    // 目标主端自身也在集合中，直接检查字节数和对象数。
    if (*migration_osd_it == ps->pg_whoami) {
      if (!pl->try_reserve_recovery_space(
	     num_bytes, 0, num_objects, true)) {
	post_event(RemotePoolMigrationRejectedTooFull());
      } else {
	// 空间预留成功才排队，获准或被撤销均由回调投递事件。
	pl->request_remote_recovery_reservation(
	  ps->get_pool_migration_priority(),
	  std::make_unique<PGPeeringEvent>(
	    pl->get_osdmap_epoch(),
	    pl->get_osdmap_epoch(),
	    RemotePoolMigrationReserved()),
          std::make_unique<PGPeeringEvent>(
	    pl->get_osdmap_epoch(),
	    pl->get_osdmap_epoch(),
	    RemotePoolMigrationRevoked()));
      }
    } else {
      // 其他分片通过迁移请求接收相同的规模估计和优先级。
      pl->send_cluster_message(
	migration_osd_it->osd,
	TOPNSPC::make_message<MPoolMigrationReserve>(
	  MPoolMigrationReserve::REQUEST,
	  spg_t(context< PeeringMachine >().spgid.pgid,migration_osd_it->shard),
	  ps->get_osdmap_epoch(),
	  ps->get_pool_migration_priority(),
	  num_bytes,
	  num_objects),
	ps->get_osdmap_epoch());
    }
    // 游标越过已发请求，供下一次授权和中途回收共同使用。
    ++migration_osd_it;
  } else {
    // 最后一项也已确认，才允许目标进入迁移中。
    post_event(AllPoolMigrationsReserved());
  }
  return discard_event();
}

void PeeringState::WaitRemotePoolMigrationReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;

  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitremotepoolmigrationreserved_latency, dur);
}

// 预约尚未收齐时只撤销已经发起申请的那部分资源。
void PeeringState::WaitRemotePoolMigrationReserved::migration_release_reservations()
{
  DECLARE_LOCALS;

  // Send CANCEL to all previously acquired reservations
  set<pg_shard_t>::const_iterator it, begin, end;
  begin = context< Active >().remote_shards_to_reserve_migration.begin();
  end = context< Active >().remote_shards_to_reserve_migration.end();
  ceph_assert(begin != end);
  for (it = begin; it != migration_osd_it; ++it) {
    // 本地需同时撤销容量预留和排队请求。
    if (*it == ps->pg_whoami) {
      pl->unreserve_recovery_space();
      pl->cancel_remote_recovery_reservation();
    } else {
      pl->send_cluster_message(
        it->osd,
	TOPNSPC::make_message<MPoolMigrationReserve>(
	  MPoolMigrationReserve::RELEASE,
	  spg_t(context< PeeringMachine >().spgid.pgid, it->shard),
	  ps->get_osdmap_epoch()),
	ps->get_osdmap_epoch());
    }
  }

  pl->publish_stats_to_osd();
}

// 先释放部分预约，再携带原字节数和对象数延时重试。
void PeeringState::WaitRemotePoolMigrationReserved::retry()
{
  DECLARE_LOCALS;
  migration_release_reservations();
  pl->schedule_event_after(
    std::make_shared<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      StartTargetPoolMigration(
        context< Active >().pool_migration_target_reservation_num_bytes,
	context< Active >().pool_migration_target_reservation_num_objects)),
    ps->cct->_conf.get_val<double>("osd_pool_migration_retry_interval"));
}

// 区分首次空间拒绝和已经标记空间不足后的再次失败。
boost::statechart::result
PeeringState::WaitRemotePoolMigrationReserved::react(const RemotePoolMigrationRejectedTooFull &evt)
{
  DECLARE_LOCALS;
  bool again = true;
  ps->state_clear(PG_STATE_MIGRATION_WAIT);
  if (!ps->state_test(PG_STATE_MIGRATION_TOOFULL)) {
    ps->state_set(PG_STATE_MIGRATION_TOOFULL);
    again = false;
  }
  // 重复失败由本状态安排重试，首次失败则通知目标暂停。
  if (again) {
    // Source PG knows target is too full - retry locally
    retry();
  } else {
    // Tell source PG, it will retry
    migration_release_reservations();
    pl->on_pool_migration_target_suspended(true);
  }
  return transit<Clean>();
}

// 普通抢占释放已申请资源并安排目标重新排队。
boost::statechart::result
PeeringState::WaitRemotePoolMigrationReserved::react(const RemotePoolMigrationRevoked &evt)
{
  // Keep PG_STATE_MIGRATION_WAIT set
  // Source PG knows target is waiting - retry locally
  retry();
  return transit<Clean>();
}

// 等待期间已有授权因空间不足被撤销时也区分首次和重复失败。
boost::statechart::result
PeeringState::WaitRemotePoolMigrationReserved::react(const RemotePoolMigrationRevokedTooFull &evt)
{
  DECLARE_LOCALS;
  bool again = true;
  ps->state_clear(PG_STATE_MIGRATION_WAIT);
  if (!ps->state_test(PG_STATE_MIGRATION_TOOFULL)) {
    ps->state_set(PG_STATE_MIGRATION_TOOFULL);
    again = false;
  }
  // 已有容量标记才在这里直接启动延时重试。
  if (again) {
    // Source PG knows target is too full - retry locally
    retry();
  } else {
    // Tell source PG, it will retry
    migration_release_reservations();
    pl->on_pool_migration_target_suspended(true);
  }
  return transit<Clean>();
}

// 明确取消时清除请求意图并释放已发出的预约。
boost::statechart::result
PeeringState::WaitRemotePoolMigrationReserved::react(const StopTargetPoolMigration &evt)
{
  DECLARE_LOCALS;
  context< Active >().pool_migration_target_reservation_requested = false;
  ps->state_clear(PG_STATE_MIGRATION_WAIT);
  migration_release_reservations();
  return transit<Clean>();
}

/*--WaitLocalPoolMigrationReserved--*/
// 来源等待本地迁移名额时保留已有的容量阻塞原因。
PeeringState::WaitLocalPoolMigrationReserved::WaitLocalPoolMigrationReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/WaitLocalPoolMigrationReserved")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  // If first attempt at acquiring reservation set WAIT,
  // if retrying then retain either TOOFULL or WAIT from
  // previous attempt
  if (!ps->state_test(PG_STATE_MIGRATION_TOOFULL)) {
    ps->state_set(PG_STATE_MIGRATION_WAIT);
  }
  // 清除上次任务的未定位和错误标志，让本次结果重新决定。
  ps->state_clear(PG_STATE_MIGRATION_UNFOUND);
  ps->state_clear(PG_STATE_MIGRATION_ERROR);
  // 按迁移优先级排队，将获准和被抢占事件交给预约器。
  pl->request_local_background_io_reservation(
    ps->get_pool_migration_priority(),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      LocalPoolMigrationReserved()),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DeferPoolMigration(0.0)));
  pl->publish_stats_to_osd();
}

void PeeringState::WaitLocalPoolMigrationReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitlocalpoolmigrationreserved_latency, dur);
}

/*---RepNotRecovering----*/
// 服务副本空闲时等待主端发起恢复、回填或迁移预约。
PeeringState::RepNotRecovering::RepNotRecovering(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ReplicaActive/RepNotRecovering")
{
  context< PeeringMachine >().log_enter(state_name);
}

// 本地空间拒绝转成发往主端的拒绝消息和本地收尾事件。
boost::statechart::result
PeeringState::RepNotRecovering::react(const RejectTooFullRemoteReservation &evt)
{
  DECLARE_LOCALS;
  ps->reject_reservation();
  post_event(RemoteReservationRejectedTooFull());
  return discard_event();
}

void PeeringState::RepNotRecovering::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_repnotrecovering_latency, dur);
}

// 回填先检查所需净空间，再申请接收端的恢复名额。
boost::statechart::result
PeeringState::RepNotRecovering::react(const RequestBackfillPrio &evt)
{

  DECLARE_LOCALS;

  // 经典 PG 用 stat_lock 保护容量检查和预留记账，Crimson 的这个接口直接返回成功。
  if (!pl->try_reserve_recovery_space(
	evt.primary_num_bytes, evt.local_num_bytes)) {
    // 容量不足也先投递事件，由等待状态统一处理拒绝。
    post_event(RejectTooFullRemoteReservation());
  } else {
    PGPeeringEventURef preempt;
    // 所有相关成员支持新版协议时才安装抢占回调。
    if (HAVE_FEATURE(ps->upacting_features, RECOVERY_RESERVATION_2)) {
      // older peers will interpret preemption as TOOFULL
      preempt = std::make_unique<PGPeeringEvent>(
	pl->get_osdmap_epoch(),
	pl->get_osdmap_epoch(),
	RemoteBackfillPreempted());
    }
    // 将授权与可选的抢占事件移交给远端恢复预约器。
    pl->request_remote_recovery_reservation(
      evt.priority,
      std::make_unique<PGPeeringEvent>(
	pl->get_osdmap_epoch(),
	pl->get_osdmap_epoch(),
        RemoteBackfillReserved()),
      std::move(preempt));
  }
  return transit<RepWaitBackfillReserved>();
}

// 副本按主端指定的优先级申请恢复名额。
boost::statechart::result
PeeringState::RepNotRecovering::react(const RequestRecoveryPrio &evt)
{
  DECLARE_LOCALS;

  // fall back to a local reckoning of priority of primary doesn't pass one
  // (pre-mimic compat)
  // 请求未给出非零优先级时采用本地计算值。
  int prio = evt.priority ? evt.priority : ps->get_recovery_priority();

  PGPeeringEventURef preempt;
  // 旧协议不注册无法向主端表达的抢占通知。
  if (HAVE_FEATURE(ps->upacting_features, RECOVERY_RESERVATION_2)) {
    // older peers can't handle this
    preempt = std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      RemoteRecoveryPreempted());
  }

  pl->request_remote_recovery_reservation(
    prio,
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      RemoteRecoveryReserved()),
    std::move(preempt));
  return transit<RepWaitRecoveryReserved>();
}

// 目标副本按迁移来源的对象数和字节数预留容量。
boost::statechart::result
PeeringState::RepNotRecovering::react(const RemotePoolMigrationRequest &evt)
{
  DECLARE_LOCALS;
  if (!pl->try_reserve_recovery_space(
	evt.source_num_bytes, 0, evt.source_num_objects, true)) {
    // 容量检查失败时把拒绝投给即将进入的迁移等待状态。
    post_event(RemotePoolMigrationRejectedTooFull());
  } else {
    // 有空间后才申请名额，并登记获准与撤销两种回调。
    pl->request_remote_recovery_reservation(
      evt.priority,
      std::make_unique<PGPeeringEvent>(
	pl->get_osdmap_epoch(),
	pl->get_osdmap_epoch(),
        RemotePoolMigrationReserved()),
      std::make_unique<PGPeeringEvent>(
	pl->get_osdmap_epoch(),
	pl->get_osdmap_epoch(),
	RemotePoolMigrationRevoked()));
  }
  return transit<RepWaitPoolMigrationReserved>();
}

/*---RepWaitRecoveryReserved--*/
// 等待本地预约器决定能否接受主端的恢复请求。
PeeringState::RepWaitRecoveryReserved::RepWaitRecoveryReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ReplicaActive/RepWaitRecoveryReserved")
{
  context< PeeringMachine >().log_enter(state_name);
}

// 名额实际获准后才向主端发送恢复授权并进入工作状态。
boost::statechart::result
PeeringState::RepWaitRecoveryReserved::react(const RemoteRecoveryReserved &evt)
{
  DECLARE_LOCALS;
  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MRecoveryReserve>(
      MRecoveryReserve::GRANT,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
    ps->get_osdmap_epoch());
  return transit<RepRecovering>();
}

// 排队期间收到取消时一并释放空间并撤销预约。
boost::statechart::result
PeeringState::RepWaitRecoveryReserved::react(
  const RemoteReservationCanceled &evt)
{
  DECLARE_LOCALS;
  pl->unreserve_recovery_space();

  pl->cancel_remote_recovery_reservation();
  return transit<RepNotRecovering>();
}

void PeeringState::RepWaitRecoveryReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_repwaitrecoveryreserved_latency, dur);
}

/*-RepWaitBackfillReserved*/
// 等待回填授权，同时允许容量变化或主端取消中断排队。
PeeringState::RepWaitBackfillReserved::RepWaitBackfillReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ReplicaActive/RepWaitBackfillReserved")
{
  context< PeeringMachine >().log_enter(state_name);
}

void PeeringState::RepWaitBackfillReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_repwaitbackfillreserved_latency, dur);
}

// 等待期间空间不足时先告知主端，再投递本地清理事件。
boost::statechart::result
PeeringState::RepWaitBackfillReserved::react(const BackfillTooFull &)
{
  DECLARE_LOCALS;
  ps->reject_reservation();
  post_event(RemoteReservationRejectedTooFull());
  return discard_event();
}

// 回填名额获准后发回对应分片的授权消息。
boost::statechart::result
PeeringState::RepWaitBackfillReserved::react(const RemoteBackfillReserved &evt)
{
  DECLARE_LOCALS;


  pl->send_cluster_message(
      ps->primary.osd,
      TOPNSPC::make_message<MBackfillReserve>(
	MBackfillReserve::GRANT,
	spg_t(ps->info.pgid.pgid, ps->primary.shard),
	ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  return transit<RepRecovering>();
}

// 接收预留空间检查产生的拒绝事件并通知主端。
boost::statechart::result
PeeringState::RepWaitBackfillReserved::react(
  const RejectTooFullRemoteReservation &evt)
{
  DECLARE_LOCALS;
  ps->reject_reservation();
  post_event(RemoteReservationRejectedTooFull());
  return discard_event();
}

// 处理本地拒绝收尾，撤销可能尚在排队的调度请求。
boost::statechart::result
PeeringState::RepWaitBackfillReserved::react(
  const RemoteReservationRejectedTooFull &evt)
{
  DECLARE_LOCALS;
  pl->unreserve_recovery_space();

  pl->cancel_remote_recovery_reservation();
  return transit<RepNotRecovering>();
}

// 主端取消未完成的回填申请时释放两类预留。
boost::statechart::result
PeeringState::RepWaitBackfillReserved::react(
  const RemoteReservationCanceled &evt)
{
  DECLARE_LOCALS;
  pl->unreserve_recovery_space();

  pl->cancel_remote_recovery_reservation();
  return transit<RepNotRecovering>();
}

/*-RepWaitPoolMigrationReserved*/
// 目标副本等待迁移名额或空间拒绝结果。
PeeringState::RepWaitPoolMigrationReserved::RepWaitPoolMigrationReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ReplicaActive/RepWaitPoolMigrationReserved")
{
  context< PeeringMachine >().log_enter(state_name);
}

void PeeringState::RepWaitPoolMigrationReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_repwaitmigrationreserved_latency, dur);
}

// 迁移授权使用独立消息类型，随后复用副本工作状态。
boost::statechart::result
PeeringState::RepWaitPoolMigrationReserved::react(const RemotePoolMigrationReserved &evt)
{
  DECLARE_LOCALS;

  pl->send_cluster_message(
      ps->primary.osd,
      TOPNSPC::make_message<MPoolMigrationReserve>(
	MPoolMigrationReserve::GRANT,
	spg_t(ps->info.pgid.pgid, ps->primary.shard),
	ps->get_osdmap_epoch()),
	ps->get_osdmap_epoch());
  return transit<RepRecovering>();
}

// 空间拒绝先取消本地预留，再把容量原因返回给主端。
boost::statechart::result
PeeringState::RepWaitPoolMigrationReserved::react(
  const RemotePoolMigrationRejectedTooFull &evt)
{
  DECLARE_LOCALS;

  pl->unreserve_recovery_space();
  pl->cancel_remote_recovery_reservation();
  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MPoolMigrationReserve>(
      MPoolMigrationReserve::REJECT_TOOFULL,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  return transit<RepNotRecovering>();
}

// 主端撤销迁移请求时只清理本地资源，无需再发拒绝。
boost::statechart::result
PeeringState::RepWaitPoolMigrationReserved::react(
  const RemotePoolMigrationReservationCanceled &evt)
{
  DECLARE_LOCALS;

  pl->unreserve_recovery_space();
  pl->cancel_remote_recovery_reservation();
  return transit<RepNotRecovering>();
}

/*---RepRecovering-------*/
// 副本已向主端授权，在此接收运行中的撤销事件。
PeeringState::RepRecovering::RepRecovering(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ReplicaActive/RepRecovering")
{
  context< PeeringMachine >().log_enter(state_name);
}

// 恢复被抢占时释放空间并通知主端，当前事件不切换状态。
boost::statechart::result
PeeringState::RepRecovering::react(const RemoteRecoveryPreempted &)
{
  DECLARE_LOCALS;


  pl->unreserve_recovery_space();
  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MRecoveryReserve>(
      MRecoveryReserve::REVOKE,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
    ps->get_osdmap_epoch());
  return discard_event();
}

// 回填中空间不足时用专门的撤销原因让主端执行容量退避。
boost::statechart::result
PeeringState::RepRecovering::react(const BackfillTooFull &)
{
  DECLARE_LOCALS;


  pl->unreserve_recovery_space();
  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MBackfillReserve>(
      MBackfillReserve::REVOKE_TOOFULL,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
    ps->get_osdmap_epoch());
  return discard_event();
}

// 普通回填抢占只报告撤销，避免触发空间不足处理。
boost::statechart::result
PeeringState::RepRecovering::react(const RemoteBackfillPreempted &)
{
  DECLARE_LOCALS;


  pl->unreserve_recovery_space();
  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MBackfillReserve>(
      MBackfillReserve::REVOKE,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
    ps->get_osdmap_epoch());
  return discard_event();
}

// 迁移因容量撤销时发送通知并立即退出副本工作态。
boost::statechart::result
PeeringState::RepRecovering::react(const RemotePoolMigrationRevokedTooFull &)
{
  DECLARE_LOCALS;

  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MPoolMigrationReserve>(
      MPoolMigrationReserve::REVOKE_TOOFULL,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  return transit<RepNotRecovering>();
}

// 普通迁移撤销同样退出，由退出动作归还本地名额。
boost::statechart::result
PeeringState::RepRecovering::react(const RemotePoolMigrationRevoked &)
{
  DECLARE_LOCALS;

  pl->send_cluster_message(
    ps->primary.osd,
    TOPNSPC::make_message<MPoolMigrationReserve>(
      MPoolMigrationReserve::REVOKE,
      spg_t(ps->info.pgid.pgid, ps->primary.shard),
      ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  return transit<RepNotRecovering>();
}

// 副本工作态退出时释放容量并取消远端恢复预约。
void PeeringState::RepRecovering::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  pl->unreserve_recovery_space();

  // 退出路径也覆盖区间切换，不能只依靠主端显式释放。
  pl->cancel_remote_recovery_reservation();
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_reprecovering_latency, dur);
}

/*------Activating--------*/
// 主端进入激活子状态，等待本地事务与所有参与者确认。
PeeringState::Activating::Activating(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/Activating")
{
  context< PeeringMachine >().log_enter(state_name);
}

void PeeringState::Activating::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_activating_latency, dur);
}

// 申请本地恢复名额前先按当前地图检查参与者空间。
PeeringState::WaitLocalRecoveryReserved::WaitLocalRecoveryReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/WaitLocalRecoveryReserved")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  // Make sure all nodes that part of the recovery aren't full
  // 命中满状态时改投容量事件，不进入本地预约队列。
  if (!ps->cct->_conf->osd_debug_skip_full_check_in_recovery &&
      ps->get_osdmap()->check_full(ps->acting_recovery_backfill)) {
    post_event(RecoveryTooFull());
    return;
  }

  ps->state_clear(PG_STATE_RECOVERY_TOOFULL);
  ps->state_set(PG_STATE_RECOVERY_WAIT);
  // 获准后继续申请远端，名额被抢占时用零延迟延期事件通知。
  pl->request_local_background_io_reservation(
    ps->get_recovery_priority(),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      LocalRecoveryReserved()),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DeferRecovery(0.0)));
  pl->publish_stats_to_osd();
}

// 容量不足时标记阻塞，并在配置的恢复重试间隔后重新申请。
boost::statechart::result
PeeringState::WaitLocalRecoveryReserved::react(const RecoveryTooFull &evt)
{
  DECLARE_LOCALS;
  ps->state_set(PG_STATE_RECOVERY_TOOFULL);
  pl->schedule_event_after(
    std::make_shared<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DoRecovery()),
    ps->cct->_conf->osd_recovery_retry_interval);
  return transit<NotRecovering>();
}

// 等待本地名额期间新地图也可能使某个参与者变满。
boost::statechart::result
PeeringState::WaitLocalRecoveryReserved::react(const AdvMap& ev)
{
  DECLARE_LOCALS;
  if (!ps->cct->_conf->osd_debug_skip_full_check_in_recovery &&
      ps->get_osdmap()->check_full(ps->acting_recovery_backfill)) {
    post_event(RecoveryTooFull());
    return discard_event();
  }
  // 未被容量检查拦截时仍要让外层检查区间变化。
  return forward_event();
}

void PeeringState::WaitLocalRecoveryReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitlocalrecoveryreserved_latency, dur);
}

// 取得本地名额后用内部事件启动远端逐项预约。
PeeringState::WaitRemoteRecoveryReserved::WaitRemoteRecoveryReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/WaitRemoteRecoveryReserved"),
    remote_recovery_reservation_it(context< Active >().remote_shards_to_reserve_recovery.begin())
{
  context< PeeringMachine >().log_enter(state_name);
  post_event(RemoteRecoveryReserved());
}

// 每次授权只推动一个远端请求，最后一次确认才触发恢复。
boost::statechart::result
PeeringState::WaitRemoteRecoveryReserved::react(const RemoteRecoveryReserved &evt) {
  DECLARE_LOCALS;

  if (remote_recovery_reservation_it !=
      context< Active >().remote_shards_to_reserve_recovery.end()) {
    ceph_assert(*remote_recovery_reservation_it != ps->pg_whoami);
    // 发送目标分片、当前地图代次及本轮恢复优先级。
    pl->send_cluster_message(
      remote_recovery_reservation_it->osd,
      TOPNSPC::make_message<MRecoveryReserve>(
	MRecoveryReserve::REQUEST,
	spg_t(context< PeeringMachine >().spgid.pgid,
	      remote_recovery_reservation_it->shard),
	ps->get_osdmap_epoch(),
	ps->get_recovery_priority()),
      ps->get_osdmap_epoch());
    // 请求发出即推进迭代器，仍需等待对应的授权事件。
    ++remote_recovery_reservation_it;
  } else {
    // 没有远端参与者时首次内部事件就能走到这里。
    post_event(AllRemotesReserved());
  }
  return discard_event();
}

// 等待远端确认时也要根据新地图重新检查容量。
boost::statechart::result
PeeringState::WaitRemoteRecoveryReserved::react(const AdvMap& ev)
{
  DECLARE_LOCALS;
  if (!ps->cct->_conf->osd_debug_skip_full_check_in_recovery &&
      ps->get_osdmap()->check_full(ps->acting_recovery_backfill)) {
    post_event(RecoveryTooFull());
    return discard_event();
  }
  return forward_event();
}

void PeeringState::WaitRemoteRecoveryReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitremoterecoveryreserved_latency, dur);
}

// 全部恢复名额已就绪，可以让监听器安排对象恢复。
PeeringState::Recovering::Recovering(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/Recovering")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_RECOVERY_WAIT);
  ps->state_clear(PG_STATE_RECOVERY_TOOFULL);
  ps->state_set(PG_STATE_RECOVERING);
  // 经典 PG 将恢复工作排队，Crimson 由恢复处理器启动基于日志的恢复。
  pl->on_recovery_reserved();
  ceph_assert(!ps->state_test(PG_STATE_ACTIVATING));
  ps->arm_rebuild_span();
  pl->publish_stats_to_osd();
  // Share the arm right away instead of waiting on the AdvMap retry -- we're
  // a substate of Active, so acting_recovery_backfill is already populated
  // and share_pg_info() is safe to call directly here.
  // 将重建开始时间同步给可能接任的副本。
  if (ps->rebuild_stats_unshared) {
    ps->share_pg_info();
  }
}

// 向所有参与预约的远端归还名额，本地名额由调用者释放。
void PeeringState::Recovering::release_reservations(bool cancel)
{
  DECLARE_LOCALS;
  // 正常结束要求本地没有缺失，中途取消才允许带着缺失退出。
  ceph_assert(cancel || !ps->pg_log.get_missing().have_missing());

  // release remote reservations
  for (auto i = context< Active >().remote_shards_to_reserve_recovery.begin();
       i != context< Active >().remote_shards_to_reserve_recovery.end();
       ++i) {
    if (*i == ps->pg_whoami) // skip myself
      continue;
    pl->send_cluster_message(
      i->osd,
      TOPNSPC::make_message<MRecoveryReserve>(
	MRecoveryReserve::RELEASE,
	spg_t(ps->info.pgid.pgid, i->shard),
	ps->get_osdmap_epoch()),
      ps->get_osdmap_epoch());
  }
}

// 全部副本恢复后撤销强制优先级并归还两侧名额。
boost::statechart::result
PeeringState::Recovering::react(const AllReplicasRecovered &evt)
{
  DECLARE_LOCALS;
  psdout(10) << "handling AllReplicasRecovered" << dendl;
  ps->state_clear(PG_STATE_FORCED_RECOVERY);
  release_reservations();
  // 远端释放消息发出后再归还本地后台名额。
  pl->cancel_local_background_io_reservation();
  return transit<Recovered>();
}

// 从日志恢复转入回填前先释放当前预约。
boost::statechart::result
PeeringState::Recovering::react(const RequestBackfill &evt)
{
  DECLARE_LOCALS;

  release_reservations();

  ps->state_clear(PG_STATE_FORCED_RECOVERY);
  pl->cancel_local_background_io_reservation();
  pl->publish_stats_to_osd();
  // transit any async_recovery_targets back into acting
  // so pg won't have to stay undersized for long
  // as backfill might take a long time to complete..
  // 异步目标可能已追齐，在现有布局范围内重新评估服务集合。
  if (!ps->async_recovery_targets.empty()) {
    pg_shard_t get_log_shard;
    // FIXME: Uh-oh we have to check this return value; choose_acting can fail!
    ps->choose_acting(get_log_shard, true);
  }
  return transit<WaitLocalBackfillReserved>();
}

// 转入池迁移前结束恢复预约，重新按迁移优先级排队。
boost::statechart::result
PeeringState::Recovering::react(const DoPoolMigration &evt)
{
  DECLARE_LOCALS;

  release_reservations();

  ps->state_clear(PG_STATE_FORCED_RECOVERY);
  pl->cancel_local_background_io_reservation();
  pl->publish_stats_to_osd();
  // transit any async_recovery_targets back into acting
  // so pg won't have to stay undersized for long
  // as pool migration might take a long time to complete..
  // 有异步目标时先检查能否把已追齐成员纳回服务集合。
  if (!ps->async_recovery_targets.empty()) {
    pg_shard_t get_log_shard;
    // FIXME: Uh-oh we have to check this return value; choose_acting can fail!
    ps->choose_acting(get_log_shard, true);
  }
  return transit<WaitLocalPoolMigrationReserved>();
}

// 延期恢复时撤销所有预约，再按事件携带的延迟重新排队。
boost::statechart::result
PeeringState::Recovering::react(const DeferRecovery &evt)
{
  DECLARE_LOCALS;
  // 恢复标记已撤销时忽略迟到的延期事件。
  if (!ps->state_test(PG_STATE_RECOVERING)) {
    // we may have finished recovery and have an AllReplicasRecovered
    // event queued to move us to the next state.
    psdout(10) << "got defer recovery but not recovering" << dendl;
    return discard_event();
  }
  psdout(10) << "defer recovery, retry delay " << evt.delay << dendl;
  ps->state_set(PG_STATE_RECOVERY_WAIT);
  pl->cancel_local_background_io_reservation();
  // 取消时本地仍可有缺失，向各远端发出释放请求即可继续。
  release_reservations(true);
  // Crimson 请求取消基于日志的恢复，经典 PG 的回调为空，此处不等待在途操作排空。
  pl->on_recovery_cancelled();
  // 经典 PG 由定时器持有事件，延迟指定秒数后持 PG 锁入队，重置前的事件会被过滤。
  pl->schedule_event_after(
    std::make_shared<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DoRecovery()),
    evt.delay);
  psdout(10) << "DeferRecovery: transitioning to NotRecovering, "
	     << "any pending AllReplicasRecovered will be lost" << dendl;
  return transit<NotRecovering>();
}

// 未定位对象导致停工时保留原因，等待新的来源证据。
boost::statechart::result
PeeringState::Recovering::react(const UnfoundRecovery &evt)
{
  DECLARE_LOCALS;
  psdout(10) << "recovery has unfound, can't continue" << dendl;
  ps->state_set(PG_STATE_RECOVERY_UNFOUND);
  pl->cancel_local_background_io_reservation();
  release_reservations(true);
  pl->on_recovery_cancelled();
  return transit<NotRecovering>();
}

// 离开恢复状态后清除正在工作的标记。
void PeeringState::Recovering::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  ps->state_clear(PG_STATE_RECOVERING);
  pl->get_peering_perf().tinc(rs_recovering_latency, dur);
}

// 对象恢复结束后重新评估临时布局和进入 clean 的条件。
PeeringState::Recovered::Recovered(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/Recovered")
{
  pg_shard_t get_log_shard;

  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;

  psdout(10) << "Recovered::Recovered: entering Recovered state" << dendl;

  // Close the active-rebuild latch. This is the *success* close
  // point for both tracks -- AllReplicasRecovered (from Recovering) and
  // Backfilled (from Backfilling) both transition straight here.
  // A no-op if nothing ever needed recovering (e.g. Activating -> Recovered).
  // 结算实际工作时长，在可能切主前共享结果。
  ps->close_rebuild_span();
  // Share the close right away instead of waiting on the AdvMap retry --
  // we're a substate of Active, so acting_recovery_backfill is already
  // populated and share_pg_info() is safe to call directly here. GoClean()
  // may fire below and have try_mark_clean() share again right after this;
  // that's one harmless extra message, not a correctness issue, and it's
  // only when GoClean() does *not* fire immediately (not every replica is
  // activated yet) that this share is the only thing closing the gap.
  if (ps->rebuild_stats_unshared) {
    ps->share_pg_info();
  }

  // 即使不再缺对象，也可能还需要改变服务成员。
  ceph_assert(!ps->needs_recovery());

  // if we finished backfill, all acting are active; recheck if
  // DEGRADED | UNDERSIZED is appropriate.
  ceph_assert(!ps->acting_recovery_backfill.empty());
  // 参与者数量已达到池目标时撤销强制调度。
  if (ps->get_osdmap()->get_pg_size(context< PeeringMachine >().spgid.pgid) <=
      ps->acting_recovery_backfill.size()) {
    ps->state_clear(PG_STATE_FORCED_BACKFILL | PG_STATE_FORCED_RECOVERY);
    pl->publish_stats_to_osd();
  }

  // adjust acting set?  (e.g. because backfill completed...)
  // 重映射尚未消除时只在现有 up 和 acting 范围内重选。
  if (ps->acting != ps->up &&
      !ps->choose_acting(get_log_shard, true)) {
    ceph_assert(ps->want_acting.size());
  } else if (!ps->async_recovery_targets.empty()) {
    // FIXME: Uh-oh we have to check this return value; choose_acting can fail!
    ps->choose_acting(get_log_shard, true);
  }

  // 只有激活确认齐全且没有异步目标才进入下一阶段。
  if (context< Active >().all_replicas_activated  &&
      ps->async_recovery_targets.empty()) {
    // 已有迁移目标请求则恢复预约，否则投递进入 clean 的事件。
    if (context< Active >().pool_migration_target_reservation_requested) {
      post_event(StartTargetPoolMigration(
        context< Active >().pool_migration_target_reservation_num_bytes,
        context< Active >().pool_migration_target_reservation_num_objects));
    } else {
      // 这里发出的是尝试进入 Clean 的事件，成员数仍需再次核对。
      post_event(GoClean());
    }
  }

  psdout(10) << "Recovered::Recovered: exiting Recovered constructor" << dendl;
}

void PeeringState::Recovered::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;

  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_recovered_latency, dur);
}

// 本地连续完整水位必须追平更新水位，才能尝试标记 clean。
PeeringState::Clean::Clean(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active/Clean")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;

  if (ps->info.last_complete != ps->info.last_update) {
    ceph_abort();
  }


  // 仍需按池要求复核成员数，并同步历史与统计。
  ps->try_mark_clean();

  // 此处立即调用 on_clean，经典 PG 在提交回调中持锁复核删除状态、clean 标志和回调身份后才清理多余副本。
  context< PeeringMachine >().get_cur_transaction().register_on_commit(
    pl->on_clean());
}

// 保存来源的容量需求，以便目标侧预约失败后按原规模重试。
boost::statechart::result
PeeringState::Clean::react(const StartTargetPoolMigration &evt)
{
  context< Active >().pool_migration_target_reservation_requested = true;
  context< Active >().pool_migration_target_reservation_num_bytes = evt.source_num_bytes;
  context< Active >().pool_migration_target_reservation_num_objects = evt.source_num_objects;
  return transit<WaitRemotePoolMigrationReserved>();
}

// 回到 Clean 后丢弃上一轮迟到的迁移授权。
boost::statechart::result
PeeringState::Clean::react(const RemotePoolMigrationReserved &evt)
{
  DECLARE_LOCALS;
  // This is a late reservation message that arrived after we already
  // revoked the reservation and returned to Clean state. This can happen
  // when OSDs are going down and up rapidly. Just ignore it.
  psdout(20) << "Clean: ignoring stale RemotePoolMigrationReserved event" << dendl;
  return discard_event();
}

// 离开此状态时撤销对外展示的 clean 标志。
void PeeringState::Clean::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  ps->state_clear(PG_STATE_CLEAN);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_clean_latency, dur);
}

// 过滤指定分片后按 OSD 去重，同一 OSD 上的多个分片共用一次预约。
template <typename T>
set<pg_shard_t> unique_osd_shard_set(const pg_shard_t & skip, const T &in)
{
  set<int> osds_found;
  set<pg_shard_t> out;
  for (auto i = in.begin(); i != in.end(); ++i) {
    if (*i != skip && !osds_found.count(i->osd)) {
      osds_found.insert(i->osd);
      out.insert(*i);
    }
  }
  return out;
}

/*---------Active---------*/
// 主端进入激活流程，先固定本轮各类任务的预约对象。
PeeringState::Active::Active(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Active"),
    // 恢复覆盖所有参与者，回填仅覆盖目标，两者均排除自身分片。
    remote_shards_to_reserve_recovery(
      unique_osd_shard_set(
	context< PeeringMachine >().state->pg_whoami,
	context< PeeringMachine >().state->acting_recovery_backfill)),
    remote_shards_to_reserve_backfill(
      unique_osd_shard_set(
	context< PeeringMachine >().state->pg_whoami,
	context< PeeringMachine >().state->backfill_targets)),
    // 迁移目标需要为本地也预留空间，因此包含主端。
    remote_shards_to_reserve_migration(
      unique_osd_shard_set(
        pg_shard_t(), // Don't skip the primary
	context< PeeringMachine >().state->actingset)),
    // 激活确认和待处理的目标迁移请求都从空状态开始。
    all_replicas_activated(false),
    pool_migration_target_reservation_requested(false),
    pool_migration_target_reservation_num_bytes(0),
    pool_migration_target_reservation_num_objects(0)
{
  context< PeeringMachine >().log_enter(state_name);


  DECLARE_LOCALS;

  ceph_assert(!ps->backfill_reserved);
  ceph_assert(ps->is_primary());
  psdout(10) << "In Active, about to call activate" << dendl;
  // 先登记本次刷盘，再把激活编入同一事务，激活确认由独立的提交事件驱动。
  ps->start_flush(context< PeeringMachine >().get_cur_transaction());
  ps->activate(context< PeeringMachine >().get_cur_transaction(),
	       ps->get_osdmap_epoch(),
	       context< PeeringMachine >().get_recovery_ctx());

  // everyone has to commit/ack before we are truly active
  // 按分片号记录激活阻塞项，实际确认集合另按完整分片标识去重。
  ps->blocked_by.clear();
  for (auto p = ps->acting_recovery_backfill.begin();
       p != ps->acting_recovery_backfill.end();
       ++p) {
    if (p->shard != ps->pg_whoami.shard) {
      ps->blocked_by.insert(static_cast<int>(p->shard));
    }
  }
  pl->publish_stats_to_osd();
  psdout(10) << "Activate Finished" << dendl;
}

// 活动主端只在当前区间仍适用时原地处理新地图。
boost::statechart::result PeeringState::Active::react(const AdvMap& advmap)
{
  DECLARE_LOCALS;

  // 需要重启时交给 Started 统一重投地图和切换状态。
  if (ps->should_restart_peering(
	advmap.up_primary,
	advmap.acting_primary,
	advmap.newup,
	advmap.newacting,
	advmap.lastmap,
	advmap.osdmap)) {
    psdout(10) << "Active advmap interval change, fast return" << dendl;
    return forward_event();
  }
  psdout(10) << "Active advmap" << dendl;

  // 先让监听器处理地图变更，再同步有变化的历史。
  pl->on_active_advmap(advmap.osdmap);
  if (ps->dirty_big_info || ps->rebuild_stats_unshared) {
    // share updated purged_snaps to mgr/mon so that we (a) stop reporting
    // purged snaps and (b) perhaps share more snaps that we have purged
    // but didn't fit in pg_stat_t. Also share any rebuild-stats transition
    // not yet shared (see rebuild_stats_unshared): the vulnerability-window
    // branches in prepare_stats_for_publish() rely on this, while the
    // rebuild span's arm/pause/close already share at their own state
    // transitions and only need it as a fallback.
    ps->share_pg_info();
  }

  bool need_acting_change = false;
  // 检查等待采用的临时布局中是否有布局外候选已经离线。
  for (size_t i = 0; i < ps->want_acting.size(); i++) {
    int osd = ps->want_acting[i];
    if (!advmap.osdmap->is_up(osd)) {
      pg_shard_t osd_with_shard(osd, shard_id_t(i));
      if (!ps->is_acting(osd_with_shard) && !ps->is_up(osd_with_shard)) {
        psdout(10) << "Active stray osd." << osd << " in want_acting is down"
                   << dendl;
        need_acting_change = true;
      }
    }
  }
  // 期望布局失效时剔除离线摘要，仅重算临时映射请求。
  if (need_acting_change) {
     psdout(10) << "Active need acting change, call choose_acting again"
                << dendl;
    // possibly because we re-add some strays into the acting set and
    // some of them then go down in a subsequent map before we could see
    // the map changing the pg temp.
    // call choose_acting again to clear them out.
    // note that we leave restrict_to_up_acting to false in order to
    // not overkill any chosen stray that is still alive.
    pg_shard_t get_log_shard;
    ps->remove_down_peer_info(advmap.osdmap);
    ps->choose_acting(get_log_shard, false, true);
  }

  /* Check for changes in pool size (if the acting set changed as a result,
   * this does not matter) */
  // 即使实际成员不变，池大小变化也会改变是否缺员。
  if (advmap.lastmap->get_pg_size(ps->info.pgid.pgid) !=
      ps->get_osdmap()->get_pg_size(ps->info.pgid.pgid)) {
    if (ps->get_osdmap()->get_pg_size(ps->info.pgid.pgid) <=
	ps->actingset.size()) {
      ps->state_clear(PG_STATE_UNDERSIZED);
    } else {
      ps->state_set(PG_STATE_UNDERSIZED);
    }
    // degraded changes will be detected by call from publish_stats_to_osd()
  }

  // 更新成员短缺标记后重新发布本轮状态。
  pl->publish_stats_to_osd();

  // 最后一个可能保有旧租约的离线实例消失时复查等待读请求。
  if (ps->check_prior_readable_down_osds(advmap.osdmap)) {
    pl->recheck_readable();
  }

  return forward_event();
}

// 激活新地图时继续查找此前无法定位的对象。
boost::statechart::result PeeringState::Active::react(const ActMap&)
{
  DECLARE_LOCALS;
  psdout(10) << "Active: handling ActMap" << dendl;
  ceph_assert(ps->is_primary());

  pl->on_active_actmap();

  // 新上线的历史成员现在可能可以回答完整日志查询。
  if (ps->have_unfound()) {
    // object may have become unfound
    ps->discover_all_missing(context<PeeringMachine>().get_recovery_ctx().msgs);
  }

  uint64_t unfound = ps->missing_loc.num_unfound();
  // 已查尽来源仍未找到对象时只报告风险，这里没有自动标记丢失的实现。
  if (unfound > 0 &&
      ps->all_unfound_are_queried_or_lost(ps->get_osdmap())) {
    if (ps->cct->_conf->osd_auto_mark_unfound_lost) {
      pl->get_clog_error() << context< PeeringMachine >().spgid.pgid << " has " << unfound
			    << " objects unfound and apparently lost, would automatically "
			    << "mark these objects lost but this feature is not yet implemented "
			    << "(osd_auto_mark_unfound_lost)";
    } else
      pl->get_clog_error() << context< PeeringMachine >().spgid.pgid << " has "
                             << unfound << " objects unfound and apparently lost";
  }

  return forward_event();
}

// 活动期间收到通告时只对新发现且未清理的成员继续探测。
boost::statechart::result PeeringState::Active::react(const MNotifyRec& notevt)
{

  DECLARE_LOCALS;
  ceph_assert(ps->is_primary());
  if (ps->peer_info.count(notevt.from)) {
    psdout(10) << "Active: got notify from " << notevt.from
		       << ", already have info from that osd, ignoring"
		       << dendl;
  } else if (ps->peer_purged.count(notevt.from)) {
    psdout(10) << "Active: got notify from " << notevt.from
		       << ", already purged that peer, ignoring"
		       << dendl;
  } else {
    psdout(10) << "Active: got notify from " << notevt.from
		       << ", calling proc_replica_notify and discover_all_missing"
		       << dendl;
    ps->proc_replica_notify(notevt.from, notevt.notify);
    // 仍有未定位对象或降级时出现潜在来源，就补发查询。
    if (ps->have_unfound() || (ps->is_degraded() && ps->might_have_unfound.count(notevt.from))) {
      ps->discover_all_missing(
	context<PeeringMachine>().get_recovery_ctx().msgs);
    }
    // check if it is a previous down acting member that's coming back.
    // if so, request pg_temp change to trigger a new interval transition
    pg_shard_t get_log_shard;
    // FIXME: Uh-oh we have to check this return value; choose_acting can fail!
    // 仅尝试调整临时映射，不替换正在使用的恢复集合。
    ps->choose_acting(get_log_shard, false, true);
    if (!ps->want_acting.empty() && ps->want_acting != ps->acting) {
      psdout(10) << "Active: got notify from previous acting member "
                 << notevt.from << ", requesting pg_temp change"
                 << dendl;
    }
  }
  return discard_event();
}

// 主端将裁剪消息解释为副本报告的落盘完整水位。
boost::statechart::result PeeringState::Active::react(const MTrim& trim)
{
  DECLARE_LOCALS;
  ceph_assert(ps->is_primary());

  // peer is informing us of their last_complete_ondisk
  ldout(ps->cct,10) << " replica osd." << trim.from << " lcod " << trim.trim_to << dendl;
  ps->update_peer_last_complete_ondisk(pg_shard_t{trim.from, trim.shard},
                                       trim.trim_to);
  // trim log when the pg is recovered
  // 重新计算全组可共同承诺的裁剪下界。
  ps->calc_min_last_complete_ondisk();
  return discard_event();
}

// 主端接收副本提交后的摘要，租约回执与激活确认分开处理。
boost::statechart::result PeeringState::Active::react(const MInfoRec& infoevt)
{
  DECLARE_LOCALS;
  ceph_assert(ps->is_primary());

  ceph_assert(!ps->acting_recovery_backfill.empty());
  if (infoevt.lease_ack) {
    // 即使激活确认重复，所携带的租约上界仍有可能更新。
    ps->proc_lease_ack(infoevt.from.osd, *infoevt.lease_ack);
  }
  // don't update history (yet) if we are active and primary; the replica
  // may be telling us they have activated (and committed) but we can't
  // share that until _everyone_ does the same.
  // 仅当前参与者的首次确认可推进激活计数。
  if (ps->is_acting_recovery_backfill(infoevt.from) &&
      ps->peer_activated.insert(infoevt.from).second) {
    psdout(10) << " peer osd." << infoevt.from
	       << " activated and committed" << dendl;
    // 阻塞统计按分片号删除，完成判定使用完整参与者集合。
    ps->blocked_by.erase(static_cast<int>(infoevt.from.shard));
    pl->publish_stats_to_osd();
    // 远端可能最后完成，和本地提交回调汇入同一完成路径。
    if (ps->peer_activated.size() == ps->acting_recovery_backfill.size()) {
      all_activated_and_committed();
    }
  }
  return discard_event();
}

// 激活后收到补查日志时更新对端缺失表并寻找可用来源。
boost::statechart::result PeeringState::Active::react(const MLogRec& logevt)
{
  DECLARE_LOCALS;
  psdout(10) << "searching osd." << logevt.from
		     << " log for unfound items" << dendl;
  ps->proc_replica_log(
    logevt.msg->info, logevt.msg->log, std::move(logevt.msg->missing), logevt.from);
  // 用校正后的对端进度核对每个仍缺的对象。
  bool got_missing = ps->search_for_missing(
    ps->peer_info[logevt.from],
    ps->peer_missing[logevt.from],
    logevt.from,
    context< PeeringMachine >().get_recovery_ctx());
  // If there are missing AND we are "fully" active then start recovery now
  // 发现来源且已经 active 时才重新触发恢复。
  if (got_missing && ps->state_test(PG_STATE_ACTIVE)) {
    post_event(DoRecovery());
  }
  return discard_event();
}

boost::statechart::result PeeringState::Active::react(const QueryState& q)
{
  DECLARE_LOCALS;

  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;

  {
    q.f->open_array_section("might_have_unfound");
    for (auto p = ps->might_have_unfound.begin();
	 p != ps->might_have_unfound.end();
	 ++p) {
      q.f->open_object_section("osd");
      q.f->dump_stream("osd") << *p;
      if (ps->peer_missing.count(*p)) {
	q.f->dump_string("status", "already probed");
      } else if (ps->peer_missing_requested.count(*p)) {
	q.f->dump_string("status", "querying");
      } else if (!ps->get_osdmap()->is_up(p->osd)) {
	q.f->dump_string("status", "osd is down");
      } else {
	q.f->dump_string("status", "not queried");
      }
      q.f->close_section();
    }
    q.f->close_section();
  }
  {
    q.f->open_object_section("recovery_progress");
    q.f->open_array_section("backfill_targets");
    for (auto p = ps->backfill_targets.begin();
	 p != ps->backfill_targets.end(); ++p)
      q.f->dump_stream("replica") << *p;
    q.f->close_section();
    pl->dump_recovery_info(q.f);
    q.f->close_section();
  }

  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::Active::react(const QueryUnfound& q)
{
  DECLARE_LOCALS;

  ps->query_unfound(q.f, "Active");
  return discard_event();
}

// 本地激活事务提交后把主端自身加入确认集合。
boost::statechart::result PeeringState::Active::react(
  const ActivateCommitted &evt)
{
  DECLARE_LOCALS;
  auto p = ps->peer_activated.insert(ps->pg_whoami);
  // 本地提交事件只应生效一次。
  ceph_assert(p.second);
  psdout(10) << "_activate_committed " << evt.epoch
	     << " peer_activated now " << ps->peer_activated
	     << " last_interval_started "
	     << ps->info.history.last_interval_started
	     << " last_epoch_started "
	     << ps->info.history.last_epoch_started
	     << " same_interval_since "
	     << ps->info.history.same_interval_since
	     << dendl;
  ceph_assert(!ps->acting_recovery_backfill.empty());
  // 若副本先到齐，则由本次本地回调触发汇合。
  if (ps->peer_activated.size() == ps->acting_recovery_backfill.size())
    all_activated_and_committed();
  return discard_event();
}

// 收齐激活确认后按合并状态和可写性决定服务资格。
boost::statechart::result PeeringState::Active::react(const AllReplicasActivated &evt)
{

  DECLARE_LOCALS;
  pg_t pgid = context< PeeringMachine >().spgid.pgid;
  auto &rctx = context<PeeringMachine>().get_recovery_ctx();

  all_replicas_activated = true;

  ps->state_clear(PG_STATE_ACTIVATING);
  ps->state_clear(PG_STATE_CREATING);
  ps->state_clear(PG_STATE_PREMERGE);

  bool merge_target;
  // 正在准备合并的 PG 只进入已配对和预合并状态。
  if (ps->pool.info.is_pending_merge(pgid, &merge_target)) {
    ps->state_set(PG_STATE_PEERED);
    ps->state_set(PG_STATE_PREMERGE);

    // 缺少成员时分别通知合并目标或来源尚未就绪。
    if (ps->actingset.size() != ps->get_osdmap()->get_pg_size(pgid)) {
      if (merge_target) {
	pg_t src = pgid;
	src.set_ps(ps->pool.info.get_pg_num_pending());
	ceph_assert(src.get_parent() == pgid);
	pl->set_not_ready_to_merge_target(pgid, src);
      } else {
	pl->set_not_ready_to_merge_source(pgid);
      }
    }
  // 集合不可写时保留 peered，不设置 active。
  } else if (!ps->acting_set_writeable()) {
    ps->state_set(PG_STATE_PEERED);
  } else {
    // 可写且不在预合并时才设置 active，读租约仍是独立条件。
    ps->state_set(PG_STATE_ACTIVE);
  }

  auto mnow = pl->get_mnow();
  // 即使已激活，旧租约尚未过期时仍需等待并定时复查。
  if (ps->prior_readable_until_ub > mnow) {
    psdout(10) << " waiting for prior_readable_until_ub "
	       << ps->prior_readable_until_ub << " > mnow " << mnow << dendl;
    ps->state_set(PG_STATE_WAIT);
    // 复查事件绑定重置代次，延迟取旧上界距当前时刻的差值。
    pl->queue_check_readable(
      ps->last_peering_reset,
      ps->prior_readable_until_ub - mnow);
  } else {
    psdout(10) << " mnow " << mnow << " >= prior_readable_until_ub "
	       << ps->prior_readable_until_ub << dendl;
  }

  // 池仍在创建时向上报告此 PG 已创建。
  if (ps->pool.info.has_flag(pg_pool_t::FLAG_CREATING)) {
    pl->send_pg_created(pgid);
  }

  psdout(1) << __func__ << " AllReplicasActivated Activating complete" << dendl;

  // 此时才把本地启动记录提升为可向其他成员传播的历史。
  ps->info.history.last_epoch_started = ps->info.last_epoch_started;
  ps->info.history.last_interval_started = ps->info.last_interval_started;
  ps->dirty_info = true;

  // 共享确认后的历史并发布状态，再让监听器决定后续恢复任务。
  ps->share_pg_info();
  pl->publish_stats_to_osd();

  // 经典 PG 依次检查恢复、回填和池迁移需求，Crimson 仅在已置 active 时唤醒等待激活的请求。
  pl->on_activate_complete(rctx.handle);

  return discard_event();
}

// 周期续约事件由主端更新期限并安排下一轮。
boost::statechart::result PeeringState::Active::react(const RenewLease& rl)
{
  DECLARE_LOCALS;
  ps->proc_renew_lease();
  return discard_event();
}

// 独立租约回执与激活摘要中的回执共用同一更新路径。
boost::statechart::result PeeringState::Active::react(const MLeaseAck& la)
{
  DECLARE_LOCALS;
  ps->proc_lease_ack(la.from, la.lease_ack);
  return discard_event();
}


// 等待期限到达后由监听器重新判断当前是否可读。
boost::statechart::result PeeringState::Active::react(const CheckReadable &evt)
{
  DECLARE_LOCALS;
  pl->recheck_readable();
  return discard_event();
}

// 已配对时可对迟到的创建事件补发创建确认。
boost::statechart::result PeeringState::Active::react(const PgCreateEvt &evt)
{
  DECLARE_LOCALS;
  pg_t pgid = context< PeeringMachine >().spgid.pgid;

  psdout(10) << __func__ << " receive PgCreateEvt"
             << " is_peered=" << ps->is_peered() << dendl;

  if (ps->is_peered()) {
    psdout(10) << __func__ << " pg is peered, reply pg_created" << dendl;
    pl->send_pg_created(pgid);
  }

  return discard_event();
}

/*
 * update info.history.last_epoch_started ONLY after we and all
 * replicas have activated AND committed the activate transaction
 * (i.e. the peering results are stable on disk).
 */
// 主端本地提交与远端确认中最后到达的一方负责完成汇合。
void PeeringState::Active::all_activated_and_committed()
{
  DECLARE_LOCALS;
  psdout(10) << "all_activated_and_committed" << dendl;
  ceph_assert(ps->is_primary());
  // 参与者必须全部确认，且此前登记的阻塞项已经清空。
  ceph_assert(ps->peer_activated.size() == ps->acting_recovery_backfill.size());
  ceph_assert(!ps->acting_recovery_backfill.empty());
  ceph_assert(ps->blocked_by.empty());

  ceph_assert(HAVE_FEATURE(ps->upacting_features, SERVER_OCTOPUS));
  // this is overkill when the activation is quick, but when it is slow it
  // is important, because the lease was renewed by the activate itself but we
  // don't know how long ago that was, and simply scheduling now may leave
  // a gap in lease coverage.  keep it simple and aggressively renew.
  // 重新生成并分发租约，安排下一次续约。
  ps->renew_lease(pl->get_mnow());
  ps->send_lease();
  ps->schedule_renew_lease();

  // Degraded?
  // 在触发激活完成事件前重算降级状态，供后续恢复决策使用。
  ps->update_calc_stats();
  if (ps->info.stats.stats.sum.num_objects_degraded) {
    ps->state_set(PG_STATE_DEGRADED);
  } else {
    ps->state_clear(PG_STATE_DEGRADED);
  }

  // 通过事件统一处理可写、仅配对和预合并三种结果。
  post_event(PeeringState::AllReplicasActivated());
}


// 离开主端活动层时撤销本地预约和本轮等待标记。
void PeeringState::Active::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);


  DECLARE_LOCALS;
  pl->cancel_local_background_io_reservation();

  ps->blocked_by.clear();
  ps->backfill_reserved = false;
  ps->state_clear(PG_STATE_ACTIVATING);
  ps->state_clear(PG_STATE_DEGRADED);
  ps->state_clear(PG_STATE_UNDERSIZED);
  ps->state_clear(PG_STATE_BACKFILL_TOOFULL);
  ps->state_clear(PG_STATE_BACKFILL_WAIT);
  ps->state_clear(PG_STATE_RECOVERY_WAIT);
  ps->state_clear(PG_STATE_RECOVERY_TOOFULL);
  ps->state_clear(PG_STATE_MIGRATION_WAIT);
  ps->state_clear(PG_STATE_MIGRATION_TOOFULL);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_active_latency, dur);
  // 通知监听器结束依赖当前活动区间的工作。
  pl->on_active_exit();
}

/*------ReplicaActive-----*/
// 副本进入活动层时先跟踪当前事务的刷盘完成。
PeeringState::ReplicaActive::ReplicaActive(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ReplicaActive")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  ps->start_flush(context< PeeringMachine >().get_cur_transaction());
}


// 继续处理从 Stray 投递的激活事件，采用主端给出的启动代次。
boost::statechart::result PeeringState::ReplicaActive::react(
  const Activate& actevt) {
  DECLARE_LOCALS;
  psdout(10) << "In ReplicaActive, about to call activate" << dendl;
  ps->activate(
    context< PeeringMachine >().get_cur_transaction(),
    actevt.activation_epoch,
    context< PeeringMachine >().get_recovery_ctx());
  psdout(10) << "Activate Finished" << dendl;
  return discard_event();
}

// 副本激活事务提交后才向主端确认本轮启动。
boost::statechart::result PeeringState::ReplicaActive::react(
  const ActivateCommitted &evt)
{
  DECLARE_LOCALS;
  psdout(10) << __func__ << " " << evt.epoch << " telling primary" << dendl;

  auto &rctx = context<PeeringMachine>().get_recovery_ctx();
  auto epoch = ps->get_osdmap_epoch();
  // 在发出的摘要副本上填写本轮历史，避免提前改写本地共享历史。
  pg_info_t i = ps->info;
  i.history.last_epoch_started = evt.activation_epoch;
  i.history.last_interval_started = i.history.same_interval_since;
  if (!i.partial_writes_last_complete.empty()) {
    psdout(20) << "sending info to " << ps->get_primary() << " pwlc=e"
	       << i.partial_writes_last_complete_epoch
	       << ":" << i.partial_writes_last_complete
	       << " info=" << i << dendl;
  }
  // 将租约确认搭载于激活应答中。
  rctx.send_info(
    ps->get_primary().osd,
    spg_t(ps->info.pgid.pgid, ps->get_primary().shard),
    epoch,
    epoch,
    i,
    {}, /* lease */
    ps->get_lease_ack());

  // 按当前服务集合的可写性区分 active 和仅 peered。
  if (ps->acting_set_writeable()) {
    ps->state_set(PG_STATE_ACTIVE);
  } else {
    ps->state_set(PG_STATE_PEERED);
  }
  /* Update the state in the stats. This will normally get overwritten when the next write
   * transaction is applied, but if the PG is idle then these stats may get copied to the
   * next primary (see PG::merge_log). The state update ensures that prepare_stats_for_publish
   * will update last_active when the primary changes and this stops health check generating
   * false positive stuck in peering alerts.
   */
  if (ps->info.stats.state != ps->state) {
    ps->info.stats.state = ps->state;
  }
  // 通知监听器检查等待配对及刷盘的请求。
  pl->on_activate_committed(rctx.handle);

  return discard_event();
}

// 副本接收独立租约后向当前主端返回可确认的期限。
boost::statechart::result PeeringState::ReplicaActive::react(const MLease& l)
{
  DECLARE_LOCALS;
  spg_t spgid = context< PeeringMachine >().spgid;
  epoch_t epoch = pl->get_osdmap_epoch();

  ps->proc_lease(l.lease);
  pl->send_cluster_message(
    ps->get_primary().osd,
    TOPNSPC::make_message<MOSDPGLeaseAck>(epoch,
		       spg_t(spgid.pgid, ps->get_primary().shard),
		       ps->get_lease_ack()),
    epoch);
  return discard_event();
}

// 激活后的主端摘要用于同步历史和已清理快照。
boost::statechart::result PeeringState::ReplicaActive::react(const MInfoRec& infoevt)
{
  DECLARE_LOCALS;
  ps->proc_primary_info(context<PeeringMachine>().get_cur_transaction(),
			infoevt.info);
  return discard_event();
}

// 副本继续接收主端日志，在当前事务中更新本地历史。
boost::statechart::result PeeringState::ReplicaActive::react(const MLogRec& logevt)
{
  DECLARE_LOCALS;
  psdout(10) << "received log from " << logevt.from << dendl;
  MOSDPGLog *msg = logevt.msg.get();
  ObjectStore::Transaction &t = context<PeeringMachine>().get_cur_transaction();
  // 本分片可跳过的部分写范围不得超过消息中的更新版本。
  if (msg->info.partial_writes_last_complete.contains(ps->pg_whoami.shard)) {
    auto [from, to] = msg->info.partial_writes_last_complete[ps->pg_whoami.shard];
    ps->apply_pwlc({from, std::min(to, msg->info.last_update)},
                   ps->pg_whoami, ps->info, &ps->pg_log);
  }
  // 先合并实体日志，再汇合其余分片的部分写证据。
  ps->merge_log(t, logevt.msg->info, std::move(logevt.msg->log), logevt.from);
  ps->update_peer_info(logevt.from, logevt.msg->info);
  // 合并后的摘要进度和实际日志头必须指向同一版本。
  ceph_assert(ps->pg_log.get_head() == ps->info.last_update);
  // 日志随附租约时同步刷新本地可读期限。
  if (logevt.msg->lease) {
    ps->proc_lease(*logevt.msg->lease);
  }

  return discard_event();
}

// 副本将裁剪消息解释为主端发来的裁剪指令。
boost::statechart::result PeeringState::ReplicaActive::react(const MTrim& trim)
{
  DECLARE_LOCALS;
  // primary is instructing us to trim
  eversion_t trim_to = trim.trim_to;
  // 优化编码下计算本地回滚点能允许的裁剪范围。
  if (ps->pool.info.allows_ecoptimizations() &&
      (trim_to > ps->pg_log.get_can_rollback_to())) {
    // An exceptionally long sequence of partial writes followed by a full
    // write can result in trim_to being ahead of crt
    trim_to = ps->pg_log.get_can_rollback_to();
  }
  // 此处实际传入消息原值，前面限幅后的局部变量未用于调用。
  ps->pg_log.trim(trim.trim_to, ps->info, true, false, ps->pool.info.is_migration_src());
  ps->dirty_info = true;
  return discard_event();
}

// 激活新地图时仍需通告且主端有效才再次发送本地摘要。
boost::statechart::result PeeringState::ReplicaActive::react(const ActMap&)
{
  DECLARE_LOCALS;
  if (ps->should_send_notify() && ps->get_primary().osd >= 0) {
    ps->info.history.refresh_prior_readable_until_ub(
      pl->get_mnow(), ps->prior_readable_until_ub);
    context< PeeringMachine >().send_notify(
      ps->get_primary().osd,
      pg_notify_t(
	ps->get_primary().shard, ps->pg_whoami.shard,
	ps->get_osdmap_epoch(),
	ps->get_osdmap_epoch(),
	ps->info,
	ps->past_intervals,
	ps->local_pg_acting_features));
  }
  return discard_event();
}

// 活动副本仍可按主端要求返回摘要、日志和缺失信息。
boost::statechart::result PeeringState::ReplicaActive::react(
  const MQuery& query)
{
  DECLARE_LOCALS;
  ps->fulfill_query(query, context<PeeringMachine>().get_recovery_ctx());
  return discard_event();
}

boost::statechart::result PeeringState::ReplicaActive::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::ReplicaActive::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "ReplicaActive");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 退出副本活动层时撤销空间与远端名额，并清空共同落盘下界。
void PeeringState::ReplicaActive::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  pl->unreserve_recovery_space();

  pl->cancel_remote_recovery_reservation();
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_replicaactive_latency, dur);

  // 旧成员的最小落盘值不能约束下一轮布局。
  ps->min_last_complete_ondisk = eversion_t();
}

/*-------Stray---*/
// 未确定服务资格的非主成员先等待主端下发摘要或日志。
PeeringState::Stray::Stray(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Stray")
{
  context< PeeringMachine >().log_enter(state_name);


  DECLARE_LOCALS;
  ceph_assert(!ps->is_peered());
  ceph_assert(!ps->is_peering());
  ceph_assert(!ps->is_primary());

  // 池已经删除时直接启动清理，否则跟踪当前事务的刷盘进度。
  if (!ps->get_osdmap()->have_pg_pool(ps->info.pgid.pgid.pool())) {
    ldout(ps->cct,10) << __func__ << " pool is deleted" << dendl;
    post_event(DeleteStart());
  } else {
    ps->start_flush(context< PeeringMachine >().get_cur_transaction());
  }
}

// 用主端发来的日志建立副本激活基准。
boost::statechart::result PeeringState::Stray::react(const MLogRec& logevt)
{
  DECLARE_LOCALS;
  MOSDPGLog *msg = logevt.msg.get();
  psdout(10) << "got info+log from osd." << logevt.from << " " << msg->info << " " << msg->log << dendl;

  ObjectStore::Transaction &t = context<PeeringMachine>().get_cur_transaction();
  // 起始回填游标表示要重新建立副本，直接采用主端指定的摘要。
  if (msg->info.last_backfill == hobject_t()) {
    // restart backfill
    ps->info = msg->info;
    ps->dirty_info = true;
    ps->dirty_big_info = true;  // maybe.

    PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
    // 接管初始化日志并清除原回填进度。
    ps->pg_log.reset_backfill_claim_log(msg->log, &ps->info, rollbacker.get());

    ps->pg_log.reset_backfill();
  } else {
    // 可接续时先按本分片的部分写范围补齐逻辑头。
    if (msg->info.partial_writes_last_complete.contains(ps->pg_whoami.shard)) {
      auto [from, to] = msg->info.partial_writes_last_complete[ps->pg_whoami.shard];
      ps->apply_pwlc({from, std::min(to, msg->info.last_update)},
                     ps->pg_whoami, ps->info, &ps->pg_log);
    }
    // 将主端日志合入本地后再处理对端的部分写记录。
    ps->merge_log(t, msg->info, std::move(msg->log), logevt.from);
    ps->update_peer_info(logevt.from, msg->info);
  }
  // 租约可随激活日志抵达，进入副本活动态前先换算读期限。
  if (logevt.msg->lease) {
    ps->proc_lease(*logevt.msg->lease);
  }

  ceph_assert(ps->pg_log.get_head() == ps->info.last_update);

  // 核对日志头后投递激活事件，由 ReplicaActive 继续处理。
  post_event(Activate(logevt.msg->info.last_epoch_started));
  return transit<ReplicaActive>();
}

// 仅收到主端摘要时先检查是否需要回退本地分歧。
boost::statechart::result PeeringState::Stray::react(const MInfoRec& infoevt)
{
  DECLARE_LOCALS;
  psdout(10) << "got info from osd." << infoevt.from << " " << infoevt.info << dendl;

  // 本地超前时按主端水位回退，同时采用对应的统计和命中集。
  if (ps->info.last_update > infoevt.info.last_update) {
    // rewind divergent log entries
    ObjectStore::Transaction &t = context<PeeringMachine>().get_cur_transaction();
    ps->rewind_divergent_log(t, infoevt.info.last_update);
    ps->info.stats = infoevt.info.stats;
    ps->info.hit_set = infoevt.info.hit_set;
  }

  if (infoevt.lease) {
    ps->proc_lease(*infoevt.lease);
  }

  // 主端更晚却未附日志时只能依靠非主编码分片的部分写证据。
  if (infoevt.info.last_update > ps->info.last_update) {
    // Log is missing entries, this is only allowed if the
    // missing entries are all partial writes that did not
    // update this shard

    // Must be a non-primary shard (which implies it is an EC pool
    // with ec_optimizations_main set)
    ceph_assert(ps->pool.info.is_nonprimary_shard(ps->pg_whoami.shard));
    // There must be a partial write last_complete entry for this shard
    ceph_assert(infoevt.info.partial_writes_last_complete.contains(
						   ps->pg_whoami.shard));
    auto pwlc = infoevt.info.partial_writes_last_complete.at(
						   ps->pg_whoami.shard);
    psdout(20) << "info from osd." << infoevt.from
	       << " last_update=" << infoevt.info.last_update
	       << " last_complete=" << infoevt.info.last_complete
	       << " pwlc=e" << infoevt.info.partial_writes_last_complete_epoch
	       << ":" << pwlc
	       << " our last_update=" << ps->info.last_update << dendl;
    // Our last update must be in the range described by partial write
    // last_complete
    // 本地必须接得上区间起点，且区间终点恰好覆盖主端进度。
    ceph_assert(ps->info.last_update >= pwlc.first);
    // Last complete must match the partial write last_update
    ceph_assert(pwlc.second == infoevt.info.last_update);
  } else {
    // Log must match after any divergent entries were rewound
    ceph_assert(infoevt.info.last_update == ps->info.last_update);
  }
  // Log must be consistent with info
  ceph_assert(ps->pg_log.get_head() == ps->info.last_update);
  // Update pwlc
  // 应用部分写证据后按主端启动代次转入副本激活。
  ps->update_peer_info(infoevt.from, infoevt.info);
  post_event(Activate(infoevt.info.last_epoch_started));
  return transit<ReplicaActive>();
}

// 未激活的分片也能提供主端选择历史所需的查询结果。
boost::statechart::result PeeringState::Stray::react(const MQuery& query)
{
  DECLARE_LOCALS;
  ps->fulfill_query(query, context<PeeringMachine>().get_recovery_ctx());
  return discard_event();
}

// 地图激活时向有效主端通告仍保留的本地历史。
boost::statechart::result PeeringState::Stray::react(const ActMap&)
{
  DECLARE_LOCALS;
  if (ps->should_send_notify() && ps->get_primary().osd >= 0) {
    ps->info.history.refresh_prior_readable_until_ub(
      pl->get_mnow(), ps->prior_readable_until_ub);
    // 通告同时送出过去区间，使主端能据此重新核对探测范围。
    context< PeeringMachine >().send_notify(
      ps->get_primary().osd,
      pg_notify_t(
	ps->get_primary().shard, ps->pg_whoami.shard,
	ps->get_osdmap_epoch(),
	ps->get_osdmap_epoch(),
	ps->info,
	ps->past_intervals,
	ps->local_pg_acting_features));
  }
  return discard_event();
}

void PeeringState::Stray::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_stray_latency, dur);
}


/*--------ToDelete----------*/
// 进入删除流程后把该 PG 计入正在移除的集合。
PeeringState::ToDelete::ToDelete(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ToDelete")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;
  pl->get_perf_logger().inc(l_osd_pg_removing);
}

// 离开删除流程时撤销后台预约并对消移除计数。
void PeeringState::ToDelete::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  // note: on a successful removal, this path doesn't execute. see
  // do_delete_work().
  pl->get_perf_logger().dec(l_osd_pg_removing);

  pl->cancel_local_background_io_reservation();
}

/*----WaitDeleteReserved----*/
// 按本地容量压力确定删除优先级，申请可抢占的后台名额。
PeeringState::WaitDeleteReserved::WaitDeleteReserved(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history,
	       "Started/ToDelete/WaitDeleteReserved")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;
  context< ToDelete >().priority = ps->get_delete_priority();

  // 撤销先前名额后，分别注册获准和中断事件。
  pl->cancel_local_background_io_reservation();
  pl->request_local_background_io_reservation(
    context<ToDelete>().priority,
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DeleteReserved()),
    std::make_unique<PGPeeringEvent>(
      ps->get_osdmap_epoch(),
      ps->get_osdmap_epoch(),
      DeleteInterrupted()));
}

// 地图激活改变删除优先级时重新进入删除流程排队。
boost::statechart::result PeeringState::ToDelete::react(
  const ActMap& evt)
{
  DECLARE_LOCALS;
  if (ps->get_delete_priority() != priority) {
    psdout(10) << __func__ << " delete priority changed, resetting"
		   << dendl;
    return transit<ToDelete>();
  }
  return discard_event();
}

void PeeringState::WaitDeleteReserved::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
}

/*----Deleting-----*/
// 取得删除资格后先清理回滚信息并将 PG 标记为未回填。
PeeringState::Deleting::Deleting(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/ToDelete/Deleting")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  ps->deleting = true;
  ObjectStore::Transaction &t = context<PeeringMachine>().get_cur_transaction();

  // clear log
  PGLog::LogEntryHandlerRef rollbacker{pl->get_log_handler(t)};
  // 删除前在当前事务中处理仍保留的前滚材料。
  ps->pg_log.roll_forward(&ps->info, rollbacker.get());
  // invalidate pwlc
  ps->info.partial_writes_last_complete.clear();
  // adjust info to backfill
  // 重置回填边界，使部分删除的 PG 不能被当成完整来源。
  ps->info.set_last_backfill(hobject_t());
  ps->pg_log.reset_backfill();
  ps->dirty_info = true;

  // 将实际移除的启动工作交给监听器。
  pl->on_removal(t);
}

// 每个删除事件只推进一批，保留监听器返回的下一对象游标。
boost::statechart::result PeeringState::Deleting::react(
  const DeleteSome& evt)
{
  DECLARE_LOCALS;
  std::pair<ghobject_t, bool> p;
  // 经典 PG 在批次提交后安排下一次删除，遇到节流时也可能原地等待。
  p = pl->do_delete_work(context<PeeringMachine>().get_cur_transaction(),
    next);
  next = p.first;
  // 返回真表示仍需等后续事件，只有全部完成才终止状态机。
  return p.second ? discard_event() : terminate();
}

// 离开批量删除阶段时解除删除标记并归还本地名额。
void PeeringState::Deleting::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  ps->deleting = false;
  pl->cancel_local_background_io_reservation();
}

/*--------GetInfo---------*/
// 主端先追溯可能接受过写入的历史区间，再决定向谁索取摘要。
PeeringState::GetInfo::GetInfo(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Peering/GetInfo")
{
  context< PeeringMachine >().log_enter(state_name);


  DECLARE_LOCALS;
  ps->check_past_interval_bounds();
  ps->log_weirdness();
  PastIntervals::PriorSet &prior_set = context< Peering >().prior_set;

  ceph_assert(ps->blocked_by.empty());

  // 将历史探测集合保存在外层配对状态，供后续地图事件检查失效。
  prior_set = ps->build_prior();
  // 离线历史成员还可能持有未过期的读权限。
  ps->prior_readable_down_osds = prior_set.down;

  if (ps->prior_readable_down_osds.empty()) {
    psdout(10) << " no prior_set down osds, will clear prior_readable_until_ub before activating"
	       << dendl;
  }

  // 重置共同能力，再综合已有摘要和新查询。
  ps->reset_min_peer_features();
  get_infos();
  // 历史证据受离线成员阻塞时优先进入 Down，即使当前没有待答请求。
  if (prior_set.pg_down) {
    post_event(IsDown());
  // 没有欠缺的在线摘要时可立即进入 GetLog，无需等待额外消息。
  } else if (peer_info_requested.empty()) {
    post_event(GotInfo());
  }
}

// 重建本轮摘要请求和阻塞名单，已在途的查询不重复发送。
void PeeringState::GetInfo::get_infos()
{
  DECLARE_LOCALS;
  PastIntervals::PriorSet &prior_set = context< Peering >().prior_set;

  ps->blocked_by.clear();
  for (auto it = prior_set.probe.begin(); it != prior_set.probe.end(); ++it) {
    pg_shard_t peer = *it;
    // 本地摘要已经可用，无需给自己发查询。
    if (peer == ps->pg_whoami) {
      continue;
    }
    // 对已有摘要的成员直接从地图取得能力并纳入交集。
    if (ps->peer_info.count(peer)) {
      uint64_t f = ps->get_osdmap()->get_xinfo(peer.osd).features;
      psdout(10) << " have osd." << peer << " info " << ps->peer_info[peer]
                 << " peer features: " << hex << f << dec << dendl;
      ps->apply_peer_features(f);
      continue;
    }
    // 在途成员仍计入阻塞集合，离线且尚未查询的成员暂不发信。
    if (peer_info_requested.count(peer)) {
      psdout(10) << " already requested info from osd." << peer << dendl;
      ps->blocked_by.insert(peer.osd);
    } else if (!ps->get_osdmap()->is_up(peer.osd)) {
      psdout(10) << " not querying info from down osd." << peer << dendl;
    } else {
      psdout(10) << " querying info from osd." << peer << dendl;
      // INFO 查询带上本地历史和当前代次，供接收方合并及原样关联回复。
      context< PeeringMachine >().send_query(
	peer.osd,
	pg_query_t(pg_query_t::INFO,
		   it->shard, ps->pg_whoami.shard,
		   ps->info.history,
		   ps->get_osdmap_epoch()));
      // 待答集合按分片去重，对外发布的阻塞名单按 OSD 记录。
      peer_info_requested.insert(peer);
      ps->blocked_by.insert(peer.osd);
    }
  }

  // 按当前地图剔除已死亡的旧读者。
  ps->check_prior_readable_down_osds(ps->get_osdmap());

  pl->publish_stats_to_osd();
}

// 摘要回复可能抬高最近启动代次，从而改变整个探测范围。
boost::statechart::result PeeringState::GetInfo::react(const MNotifyRec& infoevt)
{

  DECLARE_LOCALS;

  // 先核销对应的在途请求，再判断通告是否提供了新证据。
  auto p = peer_info_requested.find(infoevt.from);
  if (p != peer_info_requested.end()) {
    peer_info_requested.erase(p);
    ps->blocked_by.erase(infoevt.from.osd);
  }

  epoch_t old_start = ps->info.history.last_epoch_started;
  if (ps->proc_replica_notify(infoevt.from, infoevt.notify)) {
    // we got something new ...
    PastIntervals::PriorSet &prior_set = context< Peering >().prior_set;
    // 只有启动历史前进才需要重新推导过去哪些成员可能参与写入。
    if (old_start < ps->info.history.last_epoch_started) {
      psdout(10) << " last_epoch_started moved forward, rebuilding prior" << dendl;
      prior_set = ps->build_prior();
      ps->prior_readable_down_osds = prior_set.down;

      // filter out any osds that got dropped from the probe set from
      // peer_info_requested.  this is less expensive than restarting
      // peering (which would re-probe everyone).
      // 从等待集合移除新历史已排除的分片，避免被无关回复阻塞。
      auto p = peer_info_requested.begin();
      while (p != peer_info_requested.end()) {
	if (prior_set.probe.count(*p) == 0) {
	  psdout(20) << " dropping osd." << *p << " from info_requested, no longer in probe set" << dendl;
	  peer_info_requested.erase(p++);
	} else {
	  ++p;
	}
      }
      // 对更新后的探测集合补发尚未提出的请求。
      get_infos();
    }
    psdout(20) << "Adding osd: " << infoevt.from.osd << " peer features: "
		       << hex << infoevt.features << dec << dendl;
    // 将本次有效回复的能力并入已知成员交集。
    ps->apply_peer_features(infoevt.features);

    // are we done getting everything?
    // 所需摘要收齐且历史集合没有判定 down 才进入选日志阶段。
    if (peer_info_requested.empty() && !prior_set.pg_down) {
      psdout(20) << "Common peer features: " << hex << ps->get_min_peer_features() << dec << dendl;
      psdout(20) << "Common acting features: " << hex << ps->get_min_acting_features() << dec << dendl;
      psdout(20) << "Common upacting features: " << hex << ps->get_min_upacting_features() << dec << dendl;
      psdout(20) << "Common pg_acting_features: " << hex << ps->get_pg_acting_features() << dec << dendl;
      post_event(GotInfo());
    }
  }
  return discard_event();
}

boost::statechart::result PeeringState::GetInfo::react(const QueryState& q)
{
  DECLARE_LOCALS;
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;

  q.f->open_array_section("requested_info_from");
  for (auto p = peer_info_requested.begin();
       p != peer_info_requested.end();
       ++p) {
    q.f->open_object_section("osd");
    q.f->dump_stream("osd") << *p;
    if (ps->peer_info.count(*p)) {
      q.f->open_object_section("got_info");
      ps->peer_info[*p].dump(q.f);
      q.f->close_section();
    }
    q.f->close_section();
  }
  q.f->close_section();

  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::GetInfo::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "GetInfo");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 退出摘要阶段后不再沿用它的阻塞名单。
void PeeringState::GetInfo::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_getinfo_latency, dur);
  ps->blocked_by.clear();
}

/*------GetLog------------*/
// 选择服务布局和本轮日志来源，区分等待重映射与历史不足。
PeeringState::GetLog::GetLog(my_context ctx)
  : my_base(ctx),
    NamedState(
      context< PeeringMachine >().state_history,
      "Started/Primary/Peering/GetLog"),
    msg(0)
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;

  ps->log_weirdness();

  // adjust acting?
  // 允许使用布局外的旧副本，并接收是否需要第二轮取日志的标志。
  if (!ps->choose_acting(auth_log_shard, false, false,
			 &context< Peering >().history_les_bound,
                         &repeat_getlog)) {
    // 有期望布局时等地图兑现，否则当前信息不足以继续。
    if (!ps->want_acting.empty()) {
      post_event(NeedActingChange());
    } else {
      post_event(IsIncomplete());
    }
    return;
  }

  // am i the best?
  // 本地就是所选来源时跳过网络请求，直接投递日志就绪事件。
  if (auth_log_shard == ps->pg_whoami) {
    // 后续 GotLog 看到空消息引用时会跳过远端合并。
    post_event(GotLog());
    return;
  }

  const pg_info_t& best = ps->peer_info[auth_log_shard];

  // am i broken?
  // 本地更新版本早于对端保留的日志尾，缺口无法靠这次合并跨过。
  if (ps->info.last_update < best.log_tail) {
    psdout(10) << " not contiguous with osd." << auth_log_shard << ", down" << dendl;
    // 日志不重叠时重复查询也无法填补缺口，终止本次两轮选择。
    repeat_getlog = false;
    post_event(IsIncomplete());
    return;
  }

  // how much log to request?
  // 默认从本地更新水位开始请求，必要时为更落后的成员多取一段。
  eversion_t request_log_from = ps->info.last_update;
  ceph_assert(!ps->acting_recovery_backfill.empty());
  for (auto p = ps->acting_recovery_backfill.begin();
       p != ps->acting_recovery_backfill.end();
       ++p) {
    if (*p == ps->pg_whoami) continue;
    pg_info_t& ri = ps->peer_info[*p];
    // 只为本地日志覆盖不到但来源仍覆盖的副本向前扩展起点。
    if (ri.last_update < ps->info.log_tail && ri.last_update >= best.log_tail &&
        ri.last_update < request_log_from)
      request_log_from = ri.last_update;
  }

  // how much?
  psdout(10) << " requesting log from osd." << auth_log_shard << dendl;
  // 向选定分片请求起点之后的增量日志。
  context<PeeringMachine>().send_query(
    auth_log_shard.osd,
    pg_query_t(
      pg_query_t::LOG,
      auth_log_shard.shard, ps->pg_whoami.shard,
      request_log_from, ps->info.history,
      ps->get_osdmap_epoch()));

  ceph_assert(ps->blocked_by.empty());
  // 当前只等待选定来源，向外发布其 OSD 编号。
  ps->blocked_by.insert(auth_log_shard.osd);
  pl->publish_stats_to_osd();
}

// 等待日志时来源下线会直接使本轮选择失效。
boost::statechart::result PeeringState::GetLog::react(const AdvMap& advmap)
{
  // make sure our log source didn't go down.  we need to check
  // explicitly because it may not be part of the prior set, which
  // means the Peering state check won't catch it going down.
  if (!advmap.osdmap->is_up(auth_log_shard.osd)) {
    psdout(10) << "GetLog: auth_log_shard osd."
		       << auth_log_shard.osd << " went down" << dendl;
    // 将触发失效的地图重新交给 Reset，不能继续等待旧实例。
    post_event(advmap);
    return transit< Reset >();
  }

  // let the Peering state do its checks.
  return forward_event();
}

// 只接收选定来源的日志，其他分片的消息不能满足本次等待。
boost::statechart::result PeeringState::GetLog::react(const MLogRec& logevt)
{
  ceph_assert(!msg);
  if (logevt.from != auth_log_shard) {
    psdout(10) << "GetLog: discarding log from "
		       << "non-auth_log_shard osd." << logevt.from << dendl;
    return discard_event();
  }
  psdout(10) << "GetLog: received master log from osd."
		     << logevt.from << dendl;
  // GetLog 增持消息引用，当前事件销毁后仍能在 GotLog 中取出载荷。
  msg = logevt.msg;
  post_event(GotLog());
  return discard_event();
}

// 本地来源和远端回复在此汇合，只有远端路径需要合并。
boost::statechart::result PeeringState::GetLog::react(const GotLog&)
{

  DECLARE_LOCALS;
  psdout(10) << "leaving GetLog" << dendl;
  if (msg) {
    psdout(10) << "processing master log" << dendl;
    // 把日志及缺失表移交主端处理，相关对象变动并入当前事务。
    ps->proc_master_log(context<PeeringMachine>().get_cur_transaction(),
			msg->info, std::move(msg->log), std::move(msg->missing),
			auth_log_shard);
    // 首轮从具备主端资格的分片追齐后，再用更新后的本地摘要判断是否需要回退。
    if (repeat_getlog) {
      // Only EC pools with ec_optimizations enabled:
      // Our log was behind that of the auth_log_shard which was a non-primary
      // with a sparse log. We have just got a log from a primary shard to
      // catch up and now need to recheck if we need to rollback the log to
      // the auth_log_shard. Discard the received missing log as this does
      // may not be consistent with the authorative log
      // 首轮缺失表可能与最终历史不符，重选前丢弃。
      ps->peer_missing.erase(auth_log_shard);
      psdout(10) << "repeating auth_log_shard selection" << dendl;
      // 重新进入 GetLog 时保留已合并的历史，新状态从空消息和未要求重选开始。
      post_event(RepeatGetLog());
      return discard_event();
    }
  }
  // 只登记当前事务的完成回调，经典 PG 等应用和提交两方释放引用，Crimson 只跟踪提交。
  ps->start_flush(context< PeeringMachine >().get_cur_transaction());
  // 立即开始核对副本缺失，无需在此等待刷盘计数归零。
  return transit< GetMissing >();
}

boost::statechart::result PeeringState::GetLog::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->dump_stream("auth_log_shard") << auth_log_shard;
  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::GetLog::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "GetLog");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 结束取日志阶段后清空对单一来源的阻塞记录。
void PeeringState::GetLog::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_getlog_latency, dur);
  ps->blocked_by.clear();
}

/*------WaitActingChange--------*/
// 已请求临时映射变动，等待地图给出新的服务集合。
PeeringState::WaitActingChange::WaitActingChange(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/WaitActingChange")
{
  context< PeeringMachine >().log_enter(state_name);
}

// 等待期间逐个检查拟采用的成员是否仍然在线。
boost::statechart::result PeeringState::WaitActingChange::react(const AdvMap& advmap)
{
  DECLARE_LOCALS;
  OSDMapRef osdmap = advmap.osdmap;

  psdout(10) << "verifying no want_acting " << ps->want_acting << " targets didn't go down" << dendl;
  for (auto p = ps->want_acting.begin(); p != ps->want_acting.end(); ++p) {
    // 任一拟用成员失效就重算布局，其余地图事件继续交给外层。
    if (!osdmap->is_up(*p)) {
      psdout(10) << " want_acting target osd." << *p << " went down, resetting" << dendl;
      post_event(advmap);
      return transit< Reset >();
    }
  }
  return forward_event();
}

// 等待重映射时旧日志不能再决定下一轮的历史。
boost::statechart::result PeeringState::WaitActingChange::react(const MLogRec& logevt)
{
  psdout(10) << "In WaitActingChange, ignoring MLocRec" << dendl;
  return discard_event();
}

// 此时的摘要不计入新布局的激活确认。
boost::statechart::result PeeringState::WaitActingChange::react(const MInfoRec& evt)
{
  psdout(10) << "In WaitActingChange, ignoring MInfoRec" << dendl;
  return discard_event();
}

// 通告不能替代新的地图，继续等待实际成员变化。
boost::statechart::result PeeringState::WaitActingChange::react(const MNotifyRec& evt)
{
  psdout(10) << "In WaitActingChange, ignoring MNotifyRec" << dendl;
  return discard_event();
}

boost::statechart::result PeeringState::WaitActingChange::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->dump_string("comment", "waiting for pg acting set to change");
  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::WaitActingChange::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "WaitActingChange");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

void PeeringState::WaitActingChange::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitactingchange_latency, dur);
}

/*------Down--------*/
// 历史探测受阻时退出正在配对的标记，并发布离线阻塞者。
PeeringState::Down::Down(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Peering/Down")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  ps->state_clear(PG_STATE_PEERING);
  ps->state_set(PG_STATE_DOWN);

  auto &prior_set = context< Peering >().prior_set;
  ceph_assert(ps->blocked_by.empty());
  ps->blocked_by.insert(prior_set.down.begin(), prior_set.down.end());
  pl->publish_stats_to_osd();
}

// 离开 Down 后清除旧的离线等待名单。
void PeeringState::Down::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;

  ps->state_clear(PG_STATE_DOWN);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_down_latency, dur);

  ps->blocked_by.clear();
}

boost::statechart::result PeeringState::Down::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->dump_string("comment",
		   "not enough up instances of this PG to go active");
  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::Down::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "Down");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 在 Down 中仍接受新来源带来的更晚启动历史。
boost::statechart::result PeeringState::Down::react(const MNotifyRec& infoevt)
{
  DECLARE_LOCALS;

  ceph_assert(ps->is_primary());
  epoch_t old_start = ps->info.history.last_epoch_started;
  // 只采纳尚未缓存且发送后一直在线的实例所提供的历史。
  if (!ps->peer_info.count(infoevt.from) &&
      ps->get_osdmap()->has_been_up_since(infoevt.from.osd, infoevt.notify.epoch_sent)) {
    ps->update_history(infoevt.notify.info.history);
  }
  // if we got something new to make pg escape down state
  // 新启动记录可能缩小必要探测范围，回到 GetInfo 重新推导。
  if (ps->info.history.last_epoch_started > old_start) {
      psdout(10) << " last_epoch_started moved forward, re-enter getinfo" << dendl;
    ps->state_clear(PG_STATE_DOWN);
    ps->state_set(PG_STATE_PEERING);
    return transit< GetInfo >();
  }

  return discard_event();
}


/*------Incomplete--------*/
// 不能确定可用历史或可恢复布局时保留不完整状态等待新证据。
PeeringState::Incomplete::Incomplete(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Peering/Incomplete")
{
  context< PeeringMachine >().log_enter(state_name);
  DECLARE_LOCALS;

  ps->state_clear(PG_STATE_PEERING);
  ps->state_set(PG_STATE_INCOMPLETE);

  PastIntervals::PriorSet &prior_set = context< Peering >().prior_set;
  ceph_assert(ps->blocked_by.empty());
  ps->blocked_by.insert(prior_set.down.begin(), prior_set.down.end());
  pl->publish_stats_to_osd();
}

// 检查地图是否移除了池或放宽了此前阻止配对的条件。
boost::statechart::result PeeringState::Incomplete::react(const AdvMap &advmap) {
  DECLARE_LOCALS;
  int64_t poolnum = ps->info.pgid.pool();

  // Reset if min_size turn smaller than previous value, pg might now be able to go active
  // 降低最低副本数或跨区桶数要求后，旧的失败结论可能不再成立。
  if (!advmap.osdmap->have_pg_pool(poolnum) ||
      advmap.lastmap->get_pools().find(poolnum)->second.min_size >
      advmap.osdmap->get_pools().find(poolnum)->second.min_size ||
      (advmap.osdmap->get_pools().find(poolnum)->second.is_stretch_pool() &&
       advmap.lastmap->get_pools().find(poolnum)->second.peering_crush_bucket_count >
       advmap.osdmap->get_pools().find(poolnum)->second.peering_crush_bucket_count)) {
    post_event(advmap);
    return transit< Reset >();
  }

  return forward_event();
}

// 新的有效摘要足以触发重新选日志，重复通告则继续等待。
boost::statechart::result PeeringState::Incomplete::react(const MNotifyRec& notevt) {
  DECLARE_LOCALS;
  psdout(7) << "handle_pg_notify from osd." << notevt.from << dendl;
  if (ps->proc_replica_notify(notevt.from, notevt.notify)) {
    // We got something new, try again!
    return transit< GetLog >();
  } else {
    return discard_event();
  }
}

boost::statechart::result PeeringState::Incomplete::react(
  const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->dump_string("comment", "not enough complete instances of this PG");
  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::Incomplete::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "Incomplete");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 退出不完整状态时撤销相应标志和阻塞名单。
void PeeringState::Incomplete::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;

  ps->state_clear(PG_STATE_INCOMPLETE);
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_incomplete_latency, dur);

  ps->blocked_by.clear();
}

/*------GetMissing--------*/
// 权威历史确定后逐分片判断是否还需要取日志来还原缺失集合。
PeeringState::GetMissing::GetMissing(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Peering/GetMissing")
{
  context< PeeringMachine >().log_enter(state_name);

  DECLARE_LOCALS;
  ps->log_weirdness();
  ceph_assert(!ps->acting_recovery_backfill.empty());
  eversion_t since;
  for (auto i = ps->acting_recovery_backfill.begin();
       i != ps->acting_recovery_backfill.end();
       ++i) {
    // 主端的缺失表已由本地 PGLog 维护。
    if (*i == ps->get_primary()) continue;
    pg_info_t& pi = ps->peer_info[*i];
    // reset this so to make sure the pg_missing_t is initialized and
    // has the correct semantics even if we don't need to get a
    // missing set from a shard. This way later additions due to
    // lost+unfound delete work properly.
    // 即使无需查询也要初始化删除语义，供以后加入缺失记录。
    ps->peer_missing[*i].may_include_deletes = !ps->perform_deletes_during_peering();

    // 空 PG 没有可能分歧的旧对象历史。
    if (pi.is_empty())
      continue;                                // no pg data, nothing divergent

    // 更新水位早于本地日志尾的成员需要回填，不能沿用旧缺失表。
    if (pi.last_update < ps->pg_log.get_tail()) {
      psdout(10) << " osd." << *i << " is not contiguous, will restart backfill" << dendl;
      ps->peer_missing[*i].clear();
      continue;
    }
    // 从头回填的对象由回填扫描覆盖，日志缺失表可先清空。
    if (pi.last_backfill == hobject_t()) {
      psdout(10) << " osd." << *i << " will fully backfill; can infer empty missing set" << dendl;
      ps->peer_missing[*i].clear();
      continue;
    }

    // 更新水位相同且副本自身已完整时才可直接推断无缺失。
    if (pi.last_update == pi.last_complete &&  // peer has no missing
	pi.last_update == ps->info.last_update) {  // peer is up to date
      // replica has no missing and identical log as us.  no need to
      // pull anything.
      // FIXME: we can do better here.  if last_update==last_complete we
      //        can infer the rest!
      psdout(10) << " osd." << *i << " has no missing, identical log" << dendl;
      ps->peer_missing[*i].clear();
      continue;
    }

    // We pull the log from the peer's last_epoch_started to ensure we
    // get enough log to detect divergent updates.
    // 从对端最近启动代次的起点取日志，以便辨认其分歧后缀。
    since.epoch = pi.last_epoch_started;
    ceph_assert(pi.last_update >= ps->info.log_tail);  // or else choose_acting() did a bad thing
    // 对端保留的日志能覆盖该起点时请求增量。
    if (pi.log_tail <= since) {
      psdout(10) << " requesting log+missing since " << since << " from osd." << *i << dendl;
      context< PeeringMachine >().send_query(
	i->osd,
	pg_query_t(
	  pg_query_t::LOG,
	  i->shard, ps->pg_whoami.shard,
	  since, ps->info.history,
	  ps->get_osdmap_epoch()));
    } else {
      psdout(10) << " requesting fulllog+missing from osd." << *i
			 << " (want since " << since << " < log.tail "
			 << pi.log_tail << ")" << dendl;
      // 起点已被裁掉时请求全部保留日志和缺失表。
      context< PeeringMachine >().send_query(
	i->osd, pg_query_t(
	  pg_query_t::FULLLOG,
	  i->shard, ps->pg_whoami.shard,
	  ps->info.history, ps->get_osdmap_epoch()));
    }
    // 只为真正发出的查询登记待答分片和阻塞 OSD。
    peer_missing_requested.insert(*i);
    ps->blocked_by.insert(i->osd);
  }

  // 无需等待远端时仍须通过本轮存活代次检查。
  if (peer_missing_requested.empty()) {
    // 即便无需网络往返也可能还缺地图对本轮存活的确认。
    if (ps->need_up_thru) {
      psdout(10) << " still need up_thru update before going active"
			 << dendl;
      post_event(NeedUpThru());
      return;
    }

    // all good!
    // 存活要求已满足才用当前地图代次发起激活。
    post_event(Activate(ps->get_osdmap_epoch()));
  } else {
    pl->publish_stats_to_osd();
  }
}

// 消费副本日志应答，先校正其缺失版本再判断能否激活。
boost::statechart::result PeeringState::GetMissing::react(const MLogRec& logevt)
{
  DECLARE_LOCALS;

  // 即使来源不在待答集合中也会处理其日志，只有命中待答项才会减少等待数。
  peer_missing_requested.erase(logevt.from);
  // 借用对端日志校正其摘要，移交缺失表供激活阶段继续推演。
  ps->proc_replica_log(logevt.msg->info,
		       logevt.msg->log,
		       std::move(logevt.msg->missing),
		       logevt.from);

  // 最后一个回复到达后检查 up_thru，不能仅凭缺失表收齐就放行。
  if (peer_missing_requested.empty()) {
    if (ps->need_up_thru) {
      psdout(10) << " still need up_thru update before going active"
			 << dendl;
      post_event(NeedUpThru());
    } else {
      psdout(10) << "Got last missing, don't need missing "
			 << "posting Activate" << dendl;
      // 收齐回复且地图条件已满足时，用此刻的代次启动激活。
      post_event(Activate(ps->get_osdmap_epoch()));
    }
  }
  return discard_event();
}

boost::statechart::result PeeringState::GetMissing::react(const QueryState& q)
{
  DECLARE_LOCALS;
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;

  q.f->open_array_section("peer_missing_requested");
  for (auto p = peer_missing_requested.begin();
       p != peer_missing_requested.end();
       ++p) {
    q.f->open_object_section("osd");
    q.f->dump_stream("osd") << *p;
    if (ps->peer_missing.count(*p)) {
      q.f->open_object_section("got_missing");
      ps->peer_missing[*p].dump(q.f);
      q.f->close_section();
    }
    q.f->close_section();
  }
  q.f->close_section();

  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::GetMissing::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "GetMising");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

// 退出缺失收集阶段时清空对外报告的阻塞者。
void PeeringState::GetMissing::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);

  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_getmissing_latency, dur);
  ps->blocked_by.clear();
}

/*------WaitUpThru--------*/
// 日志已对齐，等待地图确认本 OSD 在当前区间内存活。
PeeringState::WaitUpThru::WaitUpThru(my_context ctx)
  : my_base(ctx),
    NamedState(context< PeeringMachine >().state_history, "Started/Primary/Peering/WaitUpThru")
{
  context< PeeringMachine >().log_enter(state_name);
}

// AdvMap 已更新等待条件，轮到 ActMap 时才决定是否发起激活。
boost::statechart::result PeeringState::WaitUpThru::react(const ActMap& am)
{
  DECLARE_LOCALS;
  if (!ps->need_up_thru) {
    post_event(Activate(ps->get_osdmap_epoch()));
  }
  // 继续上交地图激活事件，让外层完成本轮公共动作。
  return forward_event();
}

// 等待存活确认期间仍可接收迟到的对端缺失表和摘要。
boost::statechart::result PeeringState::WaitUpThru::react(const MLogRec& logevt)
{
  DECLARE_LOCALS;
  psdout(10) << "Noting missing from osd." << logevt.from << dendl;
  // 接管缺失表并更新部分写进度，不在此重新合并权威日志。
  ps->peer_missing[logevt.from].claim(std::move(logevt.msg->missing));
  ps->peer_info[logevt.from] = logevt.msg->info;
  ps->update_peer_info(logevt.from, logevt.msg->info);
  return discard_event();
}

boost::statechart::result PeeringState::WaitUpThru::react(const QueryState& q)
{
  q.f->open_object_section("state");
  q.f->dump_string("name", state_name);
  q.f->dump_stream("enter_time") << enter_time;
  q.f->dump_string("comment", "waiting for osdmap to reflect a new up_thru for this osd");
  q.f->close_section();
  return forward_event();
}

boost::statechart::result PeeringState::WaitUpThru::react(const QueryUnfound& q)
{
  q.f->dump_string("state", "WaitUpThru");
  q.f->dump_bool("available_might_have_unfound", false);
  return discard_event();
}

void PeeringState::WaitUpThru::exit()
{
  context< PeeringMachine >().log_exit(state_name, enter_time);
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  pl->get_peering_perf().tinc(rs_waitupthru_latency, dur);
}

/*----PeeringState::PeeringMachine Methods-----*/
#undef dout_prefix
#define dout_prefix dpp->gen_prefix(*_dout)

void PeeringState::PeeringMachine::log_enter(const char *state_name)
{
  DECLARE_LOCALS;
  psdout(5) << "enter " << state_name << dendl;
  pl->log_state_enter(state_name);
}

void PeeringState::PeeringMachine::log_exit(const char *state_name, utime_t enter_time)
{
  DECLARE_LOCALS;
  utime_t dur = ceph_clock_now() - enter_time;
  psdout(5) << "exit " << state_name << " " << dur << " " << event_count << " " << event_time << dendl;
  pl->log_state_exit(state_name, enter_time, event_count, event_time);
  event_count = 0;
  event_time = utime_t();
}

ostream &operator<<(ostream &out, const PeeringState &ps) {
  out << "pg[" << ps.info
      << " " << pg_vector_string(ps.up);
  if (ps.acting != ps.up)
    out << "/" << pg_vector_string(ps.acting);
  if (ps.is_ec_pg())
    out << "p" << ps.get_primary();
  if (!ps.async_recovery_targets.empty())
    out << " async=[" << ps.async_recovery_targets << "]";
  if (!ps.backfill_targets.empty())
    out << " backfill=[" << ps.backfill_targets << "]";
  out << " r=" << ps.get_role();
  out << " lpr=" << ps.get_last_peering_reset();

  if (ps.deleting)
    out << " DELETING";

  if (!ps.past_intervals.empty()) {
    out << " pi=[" << ps.past_intervals.get_bounds()
	<< ")/" << ps.past_intervals.size();
  }

  if (ps.is_peered()) {
    if (ps.pg_committed_to != ps.info.last_update)
      out << " pct=" << ps.pg_committed_to;
    if (ps.last_update_applied != ps.info.last_update)
      out << " lua=" << ps.last_update_applied;
  }

  if (ps.pg_log.get_tail() != ps.info.log_tail ||
      ps.pg_log.get_head() != ps.info.last_update)
    out << " (info mismatch, " << ps.pg_log.get_log() << ")";

  if (!ps.pg_log.get_log().empty()) {
    if ((ps.pg_log.get_log().log.begin()->version <= ps.pg_log.get_tail())) {
      out << " (log bound mismatch, actual=["
	  << ps.pg_log.get_log().log.begin()->version << ","
	  << ps.pg_log.get_log().log.rbegin()->version << "]";
      out << ")";
    }
  }

  out << " crt=" << ps.pg_log.get_can_rollback_to();

  if (ps.last_complete_ondisk != ps.info.last_complete)
    out << " lcod " << ps.last_complete_ondisk;

  if (ps.is_primary())
    out << " mlcod " << ps.min_last_complete_ondisk;

  out << " " << pg_state_string(ps.get_state());
  if (ps.should_send_notify())
    out << " NOTIFY";

  if (ps.prior_readable_until_ub != ceph::signedspan::zero()) {
    out << " pruub " << ps.prior_readable_until_ub
	<< "@" << ps.get_prior_readable_down_osds();
  }
  return out;
}

// 为 Crimson 的副本恢复循环排列分片，同步参与者优先于异步目标。
std::vector<pg_shard_t> PeeringState::get_replica_recovery_order() const
{
  std::vector<std::pair<unsigned int, pg_shard_t>> replicas_by_num_missing,
    async_by_num_missing;
  replicas_by_num_missing.reserve(get_acting_recovery_backfill().size() - 1);
  for (auto &p : get_acting_recovery_backfill()) {
    // 主端的本地恢复另行安排，此处只排序其余分片。
    if (p == get_primary()) {
      continue;
    }
    auto pm = get_peer_missing().find(p);
    ceph_assert(pm != get_peer_missing().end());
    auto nm = pm->second.num_missing();
    // 无缺失者不占恢复位置，有缺失者按是否异步分组。
    if (nm != 0) {
      if (is_async_recovery_target(p)) {
	async_by_num_missing.push_back(make_pair(nm, p));
      } else {
	replicas_by_num_missing.push_back(make_pair(nm, p));
      }
    }
  }
  // sort by number of missing objects, in ascending order.
  // 每组内按缺失对象数从少到多排列，同数时未指定次序。
  auto func = [](const std::pair<unsigned int, pg_shard_t> &lhs,
		 const std::pair<unsigned int, pg_shard_t> &rhs) {
    return lhs.first < rhs.first;
  };
  // acting goes first
  std::sort(replicas_by_num_missing.begin(), replicas_by_num_missing.end(), func);
  // then async_recovery_targets
  std::sort(async_by_num_missing.begin(), async_by_num_missing.end(), func);
  // 两组分别排完再拼接，异步目标不会因缺失少而越过同步成员。
  replicas_by_num_missing.insert(replicas_by_num_missing.end(),
    async_by_num_missing.begin(), async_by_num_missing.end());

  // 只向调用方返回有序分片标识，缺失数量仍由原表维护。
  std::vector<pg_shard_t> ret;
  ret.reserve(replicas_by_num_missing.size());
  for (auto p : replicas_by_num_missing) {
    ret.push_back(p.second);
  }
  return ret;
}


