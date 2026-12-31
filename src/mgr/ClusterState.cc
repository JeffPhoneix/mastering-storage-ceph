// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 John Spray <john.spray@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "mgr/ClusterState.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "messages/MMgrDigest.h"
#include "messages/MMonMgrReport.h"
#include "messages/MPGStats.h"
#include "osd/osd_types_fmt.h"

#include <time.h>
#include <boost/range/adaptor/reversed.hpp>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

using std::ostream;
using std::set;
using std::string;
using std::stringstream;

// 活跃 Mgr 创建集群视图时传入选主所用的 MgrMap，稍后再接入 Objecter。
ClusterState::ClusterState(
  MonClient *monc_,
  Objecter *objecter_,
  const MgrMap& mgrmap)
  // 保存借用的客户端指针，构造时即复制传入的 MgrMap。
  : monc(monc_),
    objecter(objecter_),
    mgr_map(mgrmap),
    asok_hook(NULL)
{}

// Mgr 在启动服务前补齐访问 OSDMap 所需的 Objecter。
void ClusterState::set_objecter(Objecter *objecter_)
{
  // 写指针时持有状态锁，单独读取 OSDMap 的路径仍依赖初始化顺序。
  std::lock_guard l(lock);

  objecter = objecter_;
}

// 用 Mgr 解码出的完整 FSMap 替换本地副本。
void ClusterState::set_fsmap(FSMap const &new_fsmap)
{
  // 与启动等待条件及模块读取共用一把锁，避免读到复制中的地图。
  std::lock_guard l(lock);

  fsmap = new_fsmap;
}

// 活跃 Mgr 确认无需重启后才把新 MgrMap 交给这里。
void ClusterState::set_mgr_map(MgrMap const &new_mgrmap)
{
  // 等待正在读取旧 MgrMap 的回调退出再替换。
  std::lock_guard l(lock);
  mgr_map = new_mgrmap;
}

// 接收 Mgr 从服务地图消息中取出的快照。
void ClusterState::set_service_map(ServiceMap const &new_service_map)
{
  // 与服务查询互斥，避免查询跨越两版服务列表。
  std::lock_guard l(lock);
  servicemap = new_service_map;
}

// 接管 MON 摘要中的两个缓冲区，随后由 Mgr 通知模块读取。
void ClusterState::load_digest(MMgrDigest *m)
{
  // 两项在同一临界区内替换，分别调用读取接口仍可能跨越两次更新。
  std::lock_guard l(lock);
  // 接管健康信息的存储，模块读取时无需再访问原消息。
  health_json = std::move(m->health_json);
  // MON 状态与健康信息各自保留原始 JSON。
  mon_status_json = std::move(m->mon_status_json);
}

// 把一次 OSD 上报拆成整机、逐 PG 和逐池统计，暂存到当前增量。
void ClusterState::ingest_pgstats(ref_t<MPGStats> stats)
{
  // 串行化并发上报和增量应用，使版本检查与覆盖之间不会插入另一份报告。
  std::lock_guard l(lock);

  // 用消息原始来源的编号关联 OSDMap 记录及各池的统计。
  const int from = stats->get_orig_source().num();
  // 在同一次 Objecter 读锁内取得三个判断依据，回调退出后只保留值。
  const auto [exists, is_in, stale_before] =
    with_osdmap([from](const OSDMap& osdmap) {
      // pg stats produced before the reporter was last marked down
      // describe a PG interval that has already ended. Keep the cutoff
      // after the OSD is back up, so that a delayed pre-down report
      // cannot clear PG_STATE_STALE.
      // 先确认该编号仍有记录，才能读取最近一次被标记为 down 的纪元。
      const bool exists = osdmap.exists(from);
      const epoch_t cutoff = exists ? osdmap.get_info(from).down_at : 0;
      // 是否参与数据放置与当前是否在线是两个不同条件。
      return std::make_tuple(exists, osdmap.is_in(from), cutoff);
    });

  // Once the reporter is removed from the OSDMap, its down_at is gone
  // too, and the cutoff above can no longer filter its old reports. A
  // delayed (or zombie) report would then match the version kept by
  // the stale-marked PGs and clear PG_STATE_STALE, and would also
  // re-create osd_stat and pool_statfs entries for the removed OSD.
  // If our OSDMap is merely behind a new OSD, its next report will
  // carry all of its PG stats.
  // 来源不存在时整包丢弃，若只是本地地图落后则等该 OSD 下次上报。
  if (!exists) {
    dout(10) << fmt::format(
		  "ignoring pg stats from osd.{}: not in the OSDMap", from)
	     << dendl;
    return;
  }

  // 仍在放置集合中的 OSD 用本次整机统计覆盖同编号的待应用值。
  if (is_in) {
    pending_inc.update_stat(from, std::move(stats->osd_stat));
  } else {
    // 已 out 的 OSD 只保留报告序号，后面的 PG 与池统计仍分别处理。
    osd_stat_t empty_stat;
    empty_stat.seq = stats->osd_stat.seq;
    // 用空统计替换旧值，避免继续计入该 OSD 的容量。
    pending_inc.update_stat(from, std::move(empty_stat));  
  }

  const auto existing_pools_end_it = existing_pools.end();
  const auto pg_map_pg_stat_end_it = pg_map.pg_stat.end();
  // 逐个筛选 PG，拒绝一条记录不会撤销已暂存的整机统计。
  for (auto p : stats->pg_stat) {
    pg_t pgid = p.first;
    const auto &pg_stats = p.second;

    // In case we're hearing about a PG that according to last
    // OSDMap update should not exist
    // 按上次同步到 PGMap 的池范围校验，避免混用更新的放置边界。
    auto r = existing_pools.find(pgid.pool());
    // 池已删除或尚未同步时跳过该 PG，防止在本轮凭报告创建池。
    if (r == existing_pools_end_it) {
      dout(15) << " got " << pgid
	       << " reported at " << pg_stats.reported_epoch << ":"
               << pg_stats.reported_seq
               << " state " << pg_state_string(pg_stats.state)
               << " but pool not in " << existing_pools
               << dendl;
      continue;
    }
    // PG 编号从零开始，等于当前 pg_num 就已经越界。
    if (pgid.ps() >= r->second) {
      dout(15) << " got " << pgid
	       << " reported at " << pg_stats.reported_epoch << ":"
               << pg_stats.reported_seq
               << " state " << pg_state_string(pg_stats.state)
               << " but > pg_num " << r->second
               << dendl;
      continue;
    }
    // In case the reporter was marked down after producing these stats
    // 仅拒绝早于最近一次 down 的报告，同纪元仍须继续比较版本。
    if (pg_stats.reported_epoch < stale_before) {
      dout(15) << fmt::format(
		    " got {} reported at {}:{} but osd.{} was marked down at e{}",
		    pgid, pg_stats.reported_epoch, pg_stats.reported_seq,
		    from, stale_before)
	       << dendl;
      continue;
    }
    // In case we already heard about more recent stats from this PG
    // from another OSD
    // 先查已应用的 PG 记录，主 OSD 切换后不同来源也按同一 PG 比较。
    const auto q = pg_map.pg_stat.find(pgid);
    // 先比上报纪元再比序号，已有版本严格较新才丢弃来报。
    if (q != pg_map_pg_stat_end_it &&
	q->second.get_version_pair() > pg_stats.get_version_pair()) {
      dout(15) << " had " << pgid << " from "
	       << q->second.reported_epoch << ":"
	       << q->second.reported_seq << dendl;
      continue;
    }
    // ... or from another OSD, earlier in this same reporting window
    // 再查本轮尚未应用的记录，防止乱序到达的旧值覆盖新值。
    if (const auto pq = pending_inc.pg_stat_updates.find(pgid);
	pq != pending_inc.pg_stat_updates.end() &&
	pq->second.get_version_pair() > pg_stats.get_version_pair()) {
      dout(15) << fmt::format(
		    " got {} reported at {}:{} but already pending {}:{}",
		    pgid, pg_stats.reported_epoch, pg_stats.reported_seq,
		    pq->second.reported_epoch, pq->second.reported_seq)
	       << dendl;
      continue;
    }

    // 相同版本也允许替换，因此不能省略前面对 down 纪元的检查。
    pending_inc.pg_stat_updates.insert_or_assign(pgid, pg_stats);
  }
  // 池级空间统计独立遍历，不沿用某个 PG 的过滤结果。
  for (auto p : stats->pool_stat) {
    // 同一池按来源 OSD 分开保存，重复上报只替换对应的那一份。
    pending_inc.pool_statfs_updates.insert_or_assign(std::make_pair(p.first, from), p.second);
  }
}

// DaemonServer 在可写 PGMap 回调内结束本轮统计并准备生成摘要。
void ClusterState::update_delta_stats()
{
  // 以应用时刻作为统计差值的时间边界，调用者已持有状态锁。
  pending_inc.stamp = ceph_clock_now();
  // 增量版本必须紧跟当前 PGMap 版本，与 OSDMap 纪元无关。
  pending_inc.version = pg_map.version + 1; // to make apply_incremental happy
  dout(10) << " v" << pending_inc.version << dendl;

  if (!pending_inc.empty()) {
    dout(30) << " incremental:\n";
    JSONFormatter jf(true);
    jf.dump_object("pending_inc", pending_inc);
    jf.flush(*_dout);
    *_dout << dendl;
  }

  // 即使没有更新也推进版本和时间戳，供随后编码摘要及计算健康状态。
  pg_map.apply_incremental(g_ceph_context, pending_inc);
  // 应用完成后换成空增量，下一轮从新的 PGMap 基线开始。
  pending_inc = PGMap::Incremental();
}

// 首次取得或随后更新 OSDMap 时，把拓扑变化与待应用报告合并到同一版 PGMap。
void ClusterState::notify_osdmap(const OSDMap &osd_map)
{
  // 调用者已先锁住集群状态再读锁 OSDMap，这里检查前提并沿用两把锁。
  assert(ceph_mutex_is_locked(lock));

  // 地图更新也会结束统计窗口，记录本次合并时间。
  pending_inc.stamp = ceph_clock_now();
  // 从已应用的版本分配下一版，避免与定期报告重复使用版本号。
  pending_inc.version = pg_map.version + 1; // to make apply_incremental happy
  dout(10) << " v" << pending_inc.version << dendl;

  // 按 OSD 去留和池的 PG 数变化修正增量，包括删除旧 PG 和补入新 PG。
  PGMapUpdater::check_osd_map(g_ceph_context, osd_map, pg_map, &pending_inc);

  // update our list of pools that exist, so that we can filter pg_map updates
  // in synchrony with this OSDMap.
  // 整体重建池索引，使已删除的池不再接受后续 PG 报告。
  existing_pools.clear();
  // 遍历当前地图中的池，保存实际 PG 数而非调节目标。
  for (auto& p : osd_map.get_pools()) {
    existing_pools[p.first] = p.second.get_pg_num();
  }

  // brute force this for now (don't bother being clever by only
  // checking osds that went up/down)
  set<int> need_check_down_pg_osds;
  // 传入 true 表示扫描全部已有 PG，结合待更新的主 OSD 判断是否标为 stale。
  PGMapUpdater::check_down_pgs(osd_map, pg_map, true,
			       need_check_down_pg_osds, &pending_inc);

  if (!pending_inc.empty()) {
    dout(30) << " incremental:\n";
    JSONFormatter jf(true);
    jf.dump_object("pending_inc", pending_inc);
    jf.flush(*_dout);
    *_dout << dendl;
  }

  // 在释放状态锁前同步应用统计和拓扑修正，使后续读取与池索引一致。
  pg_map.apply_incremental(g_ceph_context, pending_inc);
  // 此批报告已计入 PGMap，定期上报时无需再次应用。
  pending_inc = PGMap::Incremental();
  // TODO: Complete the separation of PG state handling so
  // that a cut-down set of functionality remains in PGMonitor
  // while the full-blown PGMap lives only here.
}

class ClusterSocketHook : public AdminSocketHook {
  ClusterState *cluster_state;
public:
  explicit ClusterSocketHook(ClusterState *o) : cluster_state(o) {}
  int call(std::string_view admin_command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    stringstream outss;
    int r = 0;
    try {
      r = cluster_state->asok_command(admin_command, cmdmap, f, outss);
      out.append(outss);
    } catch (const TOPNSPC::common::bad_cmd_get& e) {
      errss << e.what();
      r = -EINVAL;
    }
    return r;
  }
};

void ClusterState::final_init()
{
  AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
  asok_hook = new ClusterSocketHook(this);
  int r = admin_socket->register_command(
    "dump_osd_network name=value,type=CephInt,req=false", asok_hook,
    "Dump osd heartbeat network ping times");
  ceph_assert(r == 0);
}

bool ClusterState::asok_command(
  std::string_view admin_command,
  const cmdmap_t& cmdmap,
  Formatter *f,
  ostream& ss)
{
  std::lock_guard l(lock);

  if (admin_command == "dump_osd_network") {
    int64_t value = 0;
    // Default to health warning level if nothing specified
    if (!(TOPNSPC::common::cmd_getval(cmdmap, "value", value))) {
      // Convert milliseconds to microseconds
      value = static_cast<int64_t>(g_ceph_context->_conf.get_val<double>("mon_warn_on_slow_ping_time")) * 1000;
      if (value == 0) {
        double ratio = g_conf().get_val<double>("mon_warn_on_slow_ping_ratio");
	value = g_conf().get_val<int64_t>("osd_heartbeat_grace");
	value *= 1000000 * ratio; // Seconds of grace to microseconds at ratio
      }
    } else {
      // Convert user input to microseconds
      value *= 1000;
    }
    if (value < 0)
      value = 0;

    struct mgr_ping_time_t {
      uint32_t pingtime;
      int from;
      int to;
      bool back;
      std::array<uint32_t,3> times;
      std::array<uint32_t,3> min;
      std::array<uint32_t,3> max;
      uint32_t last;
      uint32_t last_update;

      bool operator<(const mgr_ping_time_t& rhs) const {
        if (pingtime < rhs.pingtime)
          return true;
        if (pingtime > rhs.pingtime)
          return false;
        if (from < rhs.from)
          return true;
        if (from > rhs.from)
          return false;
        if (to < rhs.to)
          return true;
        if (to > rhs.to)
          return false;
        return back;
      }
    };

    set<mgr_ping_time_t> sorted;
    utime_t now = ceph_clock_now();
    for (auto i : pg_map.osd_stat) {
      for (auto j : i.second.hb_pingtime) {

	if (j.second.last_update == 0)
	  continue;
	auto stale_time = g_ceph_context->_conf.get_val<int64_t>("osd_mon_heartbeat_stat_stale");
	if (now.sec() - j.second.last_update > stale_time) {
	  dout(20) << __func__ << " time out heartbeat for osd " << i.first
	           << " last_update " << j.second.last_update << dendl;
	   continue;
	}
	mgr_ping_time_t item;
	item.pingtime = std::max(j.second.back_pingtime[0], j.second.back_pingtime[1]);
	item.pingtime = std::max(item.pingtime, j.second.back_pingtime[2]);
	if (!value || item.pingtime >= value) {
	  item.from = i.first;
	  item.to = j.first;
	  item.times[0] = j.second.back_pingtime[0];
	  item.times[1] = j.second.back_pingtime[1];
	  item.times[2] = j.second.back_pingtime[2];
	  item.min[0] = j.second.back_min[0];
	  item.min[1] = j.second.back_min[1];
	  item.min[2] = j.second.back_min[2];
	  item.max[0] = j.second.back_max[0];
	  item.max[1] = j.second.back_max[1];
	  item.max[2] = j.second.back_max[2];
	  item.last = j.second.back_last;
	  item.back = true;
	  item.last_update = j.second.last_update;
	  sorted.emplace(item);
	}

	if (j.second.front_last == 0)
	  continue;
	item.pingtime = std::max(j.second.front_pingtime[0], j.second.front_pingtime[1]);
	item.pingtime = std::max(item.pingtime, j.second.front_pingtime[2]);
	if (!value || item.pingtime >= value) {
	  item.from = i.first;
	  item.to = j.first;
	  item.times[0] = j.second.front_pingtime[0];
	  item.times[1] = j.second.front_pingtime[1];
	  item.times[2] = j.second.front_pingtime[2];
	  item.min[0] = j.second.front_min[0];
	  item.min[1] = j.second.front_min[1];
	  item.min[2] = j.second.front_min[2];
	  item.max[0] = j.second.front_max[0];
	  item.max[1] = j.second.front_max[1];
	  item.max[2] = j.second.front_max[2];
	  item.last = j.second.front_last;
	  item.back = false;
	  item.last_update = j.second.last_update;
	  sorted.emplace(item);
	}
      }
    }

    // Network ping times (1min 5min 15min)
    f->open_object_section("network_ping_times");
    f->dump_int("threshold", value / 1000);
    f->open_array_section("entries");
    for (auto &sitem : boost::adaptors::reverse(sorted)) {
      ceph_assert(!value || sitem.pingtime >= value);

      f->open_object_section("entry");

      const time_t lu(sitem.last_update);
      char buffer[26];
      string lustr(ctime_r(&lu, buffer));
      lustr.pop_back();   // Remove trailing \n
      auto stale = g_ceph_context->_conf.get_val<int64_t>("osd_heartbeat_stale");
      f->dump_string("last update", lustr);
      f->dump_bool("stale", ceph_clock_now().sec() - sitem.last_update > stale);
      f->dump_int("from osd", sitem.from);
      f->dump_int("to osd", sitem.to);
      f->dump_string("interface", (sitem.back ? "back" : "front"));
      f->open_object_section("average");
      f->dump_format_unquoted("1min", "%s", fixed_u_to_string(sitem.times[0],3).c_str());
      f->dump_format_unquoted("5min", "%s", fixed_u_to_string(sitem.times[1],3).c_str());
      f->dump_format_unquoted("15min", "%s", fixed_u_to_string(sitem.times[2],3).c_str());
      f->close_section(); // average
      f->open_object_section("min");
      f->dump_format_unquoted("1min", "%s", fixed_u_to_string(sitem.min[0],3).c_str());
      f->dump_format_unquoted("5min", "%s", fixed_u_to_string(sitem.min[1],3).c_str());
      f->dump_format_unquoted("15min", "%s", fixed_u_to_string(sitem.min[2],3).c_str());
      f->close_section(); // min
      f->open_object_section("max");
      f->dump_format_unquoted("1min", "%s", fixed_u_to_string(sitem.max[0],3).c_str());
      f->dump_format_unquoted("5min", "%s", fixed_u_to_string(sitem.max[1],3).c_str());
      f->dump_format_unquoted("15min", "%s", fixed_u_to_string(sitem.max[2],3).c_str());
      f->close_section(); // max
      f->dump_format_unquoted("last", "%s", fixed_u_to_string(sitem.last,3).c_str());
      f->close_section(); // entry
    }
    f->close_section(); // entries
    f->close_section(); // network_ping_times
  } else {
    ceph_abort_msg("broken asok registration");
  }
  return true;
}
