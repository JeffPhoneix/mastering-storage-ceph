// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2017 OVH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "OSD.h"

#include "acconfig.h"

#include <algorithm>
#include <cctype>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>

#include <unistd.h>
#include <sys/stat.h>
#include <signal.h>
#include <time.h>
#include <boost/range/adaptor/reversed.hpp>

#ifdef HAVE_SYS_PARAM_H
#include <sys/param.h>
#endif

#ifdef HAVE_SYS_MOUNT_H
#include <sys/mount.h>
#endif

#include "mgr/DaemonHealthMetric.h" // for enum daemon_metric
#include "osd/PG.h"
#include "osd/scrubber/scrub_machine.h"
#include "osd/scrubber/pg_scrubber.h"
#include "osd/ECCommon.h"
#include "osd/ECInject.h"

#include "include/types.h"
#include "include/compat.h"
#include "include/random.h"
#include "include/scope_guard.h"

#include "OSDMap.h"
#include "Watch.h"
#include "osdc/Objecter.h"

#include "common/errno.h"
#include "common/ceph_argparse.h"
#include "common/ceph_releases.h"
#include "common/ceph_time.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/version.h"
#include "common/async/blocked_completion.h"
#include "common/pick_address.h"
#include "common/blkdev.h"
#include "common/numa.h"

#include "os/ObjectStore.h"
#ifdef HAVE_LIBFUSE
#include "os/FuseStore.h"
#endif

#include "PrimaryLogPG.h"

#include "msg/Messenger.h"
#include "msg/Message.h"

#include "mon/MonClient.h"

#include "messages/MLog.h"

#include "messages/MGenericMessage.h"
#include "messages/MOSDPing.h"
#include "messages/MOSDFailure.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDMarkMeDead.h"
#include "messages/MOSDFull.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDPGTemp.h"
#include "messages/MOSDPGReadyToMerge.h"
#include "messages/MOSDPGMigratedPool.h"

#include "messages/MOSDMap.h"
#include "messages/MMonGetOSDMap.h"
#include "messages/MOSDPGNotify.h"
#include "messages/MOSDPGNotify2.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPGInfo.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDForceRecovery.h"
#include "messages/MOSDPGCreated.h"

#include "messages/MOSDPeeringOp.h"

#include "messages/MOSDAlive.h"

#include "messages/MOSDScrub2.h"

#include "messages/MCommand.h"
#include "messages/MCommandReply.h"

#include "messages/MPGStats.h"

#include "messages/MMonGetPurgedSnaps.h"
#include "messages/MMonGetPurgedSnapsReply.h"

#include "common/perf_counters.h"
#include "common/Timer.h"
#include "common/LogClient.h"
#include "common/AsyncReserver.h"
#include "common/HeartbeatMap.h"
#include "common/admin_socket.h"
#include "common/ceph_context.h"

#include "global/signal_handler.h"
#include "global/pidfile.h"

#include "include/color.h"
#include "log/Log.h"
#include "perfglue/cpu_profiler.h"
#include "perfglue/heap_profiler.h"

#include "osd/ClassHandler.h"
#include "osd/OpRequest.h"

#include "auth/AuthAuthorizeHandler.h"
#include "auth/RotatingKeyRing.h"

#include "objclass/objclass.h"

#include "common/cmdparse.h"
#include "include/str_list.h"
#include "include/util.h"

#include "include/ceph_assert.h"
#include "common/config.h"
#include "common/EventTrace.h"

#include "json_spirit/json_spirit_reader.h"
#include "json_spirit/json_spirit_writer.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/osd.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

#include "osd_tracer.h"


#define dout_context cct
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, whoami, get_osdmap_epoch())

using std::deque;
using std::list;
using std::lock_guard;
using std::make_pair;
using std::make_tuple;
using std::make_unique;
using std::map;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::to_string;
using std::unique_ptr;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::decode;
using ceph::encode;
using ceph::fixed_u_to_string;
using ceph::Formatter;
using ceph::heartbeat_handle_d;
using ceph::make_mutex;

using namespace ceph::osd::scheduler;
using TOPNSPC::common::cmd_getval;
using TOPNSPC::common::cmd_getval_or;
using TOPNSPC::common::cmd_getval_cast_or;
using namespace std::literals;

static ostream& _prefix(std::ostream* _dout, int whoami, epoch_t epoch) {
  return *_dout << "osd." << whoami << " " << epoch << " ";
}


//Initial features in new superblock.
//Features here are also automatically upgraded
// 构造新建超级块的磁盘格式基线，缺少任一不兼容特性的实现不能安全打开它。
CompatSet OSD::get_osd_initial_compat_set() {
  CompatSet::FeatureSet ceph_osd_feature_compat;
  CompatSet::FeatureSet ceph_osd_feature_ro_compat;
  CompatSet::FeatureSet ceph_osd_feature_incompat;
  // 初始要求集中在不兼容集合，普通兼容和只读兼容集合保持为空。
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BASE);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_PGINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_OLOC);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEC);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_CATEGORIES);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_HOBJECTPOOL);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BIGINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEVELDBINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEVELDBLOG);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_HINTS);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_PGMETA);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_MISSING);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_FASTINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_RECOVERY_DELETES);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER2);
  return CompatSet(ceph_osd_feature_compat, ceph_osd_feature_ro_compat,
		   ceph_osd_feature_incompat);
}

//Features are added here that this OSD supports.
// 计算当前程序可识别的完整格式集合，供打开已有存储时检查。
CompatSet OSD::get_osd_compat_set() {
  CompatSet compat =  get_osd_initial_compat_set();
  //Any features here can be set in code, but not in initial superblock
  // 额外支持带分片标识的格式，初建时并未在基线中声明这一位。
  compat.incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_SHARDS);
  return compat;
}

// 将 OSD 持有的通信和存储资源接入 PG 共用的服务，并建立独立的后台调度状态。
OSDService::OSDService(OSD *osd, ceph::async::io_context_pool& poolctx) :
  osd(osd),
  cct(osd->cct),
  // 借用宿主的对象存储指针，所有权仍在 OSD。
  whoami(osd->whoami), store(osd->store.get()),
  log_client(osd->log_client), clog(osd->clog),
  pg_recovery_stats(osd->pg_recovery_stats),
  // 分离副本间通信与客户端通信，内部对象请求另用专属信使。
  cluster_messenger(osd->cluster_messenger),
  client_messenger(osd->client_messenger),
  logger(osd->logger),
  recoverystate_perf(osd->recoverystate_perf),
  monc(osd->monc),
  osd_max_object_size(cct->_conf, "osd_max_object_size"),
  osd_skip_data_digest(cct->_conf, "osd_skip_data_digest"),
  // 已发布视图与预发布地图的预留计数分别同步。
  publish_lock{ceph::make_mutex("OSDService::publish_lock")},
  pre_publish_lock{ceph::make_mutex("OSDService::pre_publish_lock")},
  m_osd_scrub{cct, *this, cct->_conf},
  // 层级代理尚未选中 PG，在途操作数和高压刷写计数从零开始。
  agent_valid_iterator(false),
  agent_ops(0),
  flush_mode_high_count(0),
  agent_active(true),
  agent_thread(this),
  agent_stop_flag(false),
  agent_timer(osd->client_messenger->cct, agent_timer_lock),
  // 以当前时刻作为首次计算提升速率的采样起点。
  last_recalibrate(ceph_clock_now()),
  promote_max_objects(0),
  promote_max_bytes(0),
  poolctx(poolctx),
  // 内部对象客户端复用监视器连接及异步执行池。
  objecter(make_unique<Objecter>(osd->client_messenger->cct,
				 osd->objecter_messenger,
				 osd->monc, poolctx)),
  m_objecter_finishers(cct->_conf->osd_objecter_finishers),
  // 通知计时器与观察者状态共用锁，通知序号从零起步。
  watch_timer(osd->client_messenger->cct, watch_lock),
  next_notif_id(0),
  // 恢复请求和节流休眠各自使用独立的定时器与锁。
  recovery_request_timer(cct, recovery_request_lock, false),
  sleep_timer(cct, sleep_lock, false),
  reserver_finisher(cct),
  // 本地与远端回填分别申请名额，共用完成线程和最低恢复优先级。
  local_reserver(cct, &reserver_finisher, cct->_conf->osd_max_backfills,
		 cct->_conf->osd_min_recovery_priority),
  remote_reserver(cct, &reserver_finisher, cct->_conf->osd_max_backfills,
		  cct->_conf->osd_min_recovery_priority),
  // 快照裁剪按 PG 数限制，清理任务另有并发上限。
  snap_reserver(cct, &reserver_finisher,
		cct->_conf->osd_max_trimming_pgs),
  scrub_reserver(cct, &reserver_finisher,
		cct->_conf->osd_max_scrubs),
  // 已启动的恢复和已预留但未启动的推送分别记账。
  recovery_ops_active(0),
  recovery_ops_reserved(0),
  recovery_paused(false),
  // 解码后的地图、完整编码和增量编码分别缓存。
  map_cache(cct, cct->_conf->osd_map_cache_size),
  map_bl_cache(cct->_conf->osd_map_cache_size),
  map_bl_inc_cache(cct->_conf->osd_map_cache_size),
  cur_state(NONE),
  cur_ratio(0), physical_ratio(0),
  // 零表示本次启动、上线或重新绑定尚无对应版本。
  boot_epoch(0), up_epoch(0), bind_epoch(0)
{
  // 先初始化内部客户端，等正式发布地图后再启动它。
  objecter->init();

  // 这里只构造各个完成队列，工作线程由服务初始化阶段启动。
  for (int i = 0; i < m_objecter_finishers; i++) {
    ostringstream str;
    str << "objecter-finisher-" << i;
    auto fin = make_unique<Finisher>(osd->client_messenger->cct, str.str(), "finisher");
    objecter_finishers.push_back(std::move(fin));
  }
}

#ifdef PG_DEBUG_REFS
void OSDService::add_pgid(spg_t pgid, PG *pg) {
  std::lock_guard l(pgid_lock);
  if (!pgid_tracker.count(pgid)) {
    live_pgs[pgid] = pg;
  }
  pgid_tracker[pgid]++;
}
void OSDService::remove_pgid(spg_t pgid, PG *pg)
{
  std::lock_guard l(pgid_lock);
  ceph_assert(pgid_tracker.count(pgid));
  ceph_assert(pgid_tracker[pgid] > 0);
  pgid_tracker[pgid]--;
  if (pgid_tracker[pgid] == 0) {
    pgid_tracker.erase(pgid);
    live_pgs.erase(pgid);
  }
}
void OSDService::dump_live_pgids()
{
  std::lock_guard l(pgid_lock);
  derr << "live pgids:" << dendl;
  for (map<spg_t, int>::const_iterator i = pgid_tracker.cbegin();
       i != pgid_tracker.cend();
       ++i) {
    derr << "\t" << *i << dendl;
    live_pgs[i->first]->dump_live_ids();
  }
}
#endif


// 以进程启动时刻为原点计算单调时间差，供心跳比较使用。
ceph::signedspan OSDService::get_mnow() const
{
  return ceph::mono_clock::now() - osd->startup_time;
}

// 沿池的 PG 数变化历史找出跨越多个版本时要预留的子项和合并参与者。
void OSDService::identify_splits_and_merges(
  OSDMapRef old_map,
  OSDMapRef new_map,
  spg_t pgid,
  set<pair<spg_t,epoch_t>> *split_children,
  set<pair<spg_t,epoch_t>> *merge_pgs)
{
  dout(20) << __func__ << " " << pgid << " e" << old_map->get_epoch()
	   << " to e" << new_map->get_epoch() << dendl;
  // 旧图中尚无此池时没有可用的起始布局。
  if (!old_map->have_pg_pool(pgid.pool())) {
    dout(20) << __func__ << " " << pgid << " pool " << pgid.pool()
	     << " does not exist in old map" << dendl;
    return;
  }
  int old_pgnum = old_map->get_pg_num(pgid.pool());
  // 没有该池的变更记录就无需推演中间布局。
  if (!osd->pg_num_history.pg_nums.contains(pgid.pool())) {
    dout(20) << __func__ << " " << pgid << " pool " << pgid.pool()
	     << " has no history" << dendl;
    return;
  }
  // The pgid's pool [epoch -> pg_num] map
  const auto& pool_pg_num_history_map = osd->pg_num_history.pg_nums[pgid.pool()];
  dout(20) << __func__ << " " << pgid << " e" << old_map->get_epoch()
	   << " to e" << new_map->get_epoch()
	   << " pg_nums " << pool_pg_num_history_map << dendl;
  // 以当前分片为起点，把后来发现的亲属也加入待检查队列。
  deque<spg_t> queue;
  queue.push_back(pgid);
  set<spg_t> did;
  while (!queue.empty()) {
    auto cur = queue.front();
    queue.pop_front();
    // 记录已经展开的标识，避免沿父子关系反复回访。
    did.insert(cur);
    unsigned pgnum = old_pgnum;
    // 每个候选都从旧图的 PG 数开始，按版本顺序重放变化。
    for (auto map_iter = pool_pg_num_history_map.lower_bound(old_map->get_epoch());
	 map_iter != pool_pg_num_history_map.end();
	 ++map_iter) {
      const auto& [new_epoch, new_pgnum] = *map_iter;
      // 超过目标图的变化留给以后处理。
      if (new_epoch > new_map->get_epoch()) {
        // don't handle any changes recorded later than new_map's epoch
        break;
      }
      // 数量增加时先区分已有父项和刚进入编号范围的子项。
      if (pgnum < new_pgnum) {
	// split?
	if (cur.ps() < pgnum) {
	  set<spg_t> children;
	  if (cur.is_split(pgnum, new_pgnum, &children)) {
	    dout(20) << __func__ << " " << cur << " e" << new_epoch
		     << " pg_num " << pgnum << " -> " << new_pgnum
		     << " children " << children << dendl;
	    // 记录子项出现的版本，后续它还可能继续分裂。
	    for (auto i : children) {
	      split_children->insert(make_pair(i, new_epoch));
              if (!did.count(i))
	        queue.push_back(i);
	    }
	  }
	// 旧布局没有这个编号而新布局已有时，当前候选本身就是待建子项。
	} else if (cur.ps() < new_pgnum) {
	  dout(20) << __func__ << " " << cur << " e" << new_epoch
		   << " pg_num " << pgnum << " -> " << new_pgnum
		   << " is a child" << dendl;
	  // normally we'd capture this from the parent, but it's
	  // possible the parent doesn't exist yet (it will be
	  // fabricated to allow an intervening merge).  note this PG
	  // as a split child here to be sure we catch it.
	  split_children->insert(make_pair(cur, new_epoch));
	} else {
	  dout(20) << __func__ << " " << cur << " e" << new_epoch
		   << " pg_num " << pgnum << " -> " << new_pgnum
		   << " is post-split, skipping" << dendl;
	}
      // 调用方只收集分裂时不展开合并关系。
      } else if (merge_pgs) {
	// merge?
	if (cur.ps() >= new_pgnum) {
	  // 只有收缩前存在且收缩后越界的编号才可能成为合并源。
	  if (cur.ps() < pgnum) {
	    spg_t parent;
	    if (cur.is_merge_source(pgnum, new_pgnum, &parent)) {
	      set<spg_t> children;
	      // 反向模拟分裂，找齐归入同一目标的其他来源。
	      parent.is_split(new_pgnum, pgnum, &children);
	      dout(20) << __func__ << " " << cur << " e" << new_epoch
		       << " pg_num " << pgnum << " -> " << new_pgnum
		       << " is merge source, target " << parent
		       << ", source(s) " << children << dendl;
	      // 同时登记目标和所有来源，跨分片准备时不能只等当前 PG。
	      merge_pgs->insert(make_pair(parent, new_epoch));
              if (!did.count(parent)) {
                // queue (and re-scan) parent in case it might not exist yet
                // and there are some future splits pending on it
                queue.push_back(parent);
              }
	      for (auto c : children) {
		merge_pgs->insert(make_pair(c, new_epoch));
                if (!did.count(c))
                  queue.push_back(c);
	      }
	    }
	  } else {
	    dout(20) << __func__ << " " << cur << " e" << new_epoch
		     << " pg_num " << pgnum << " -> " << new_pgnum
		     << " is beyond old pgnum, skipping" << dendl;
	  }
	} else {
	  set<spg_t> children;
	  // 仍在范围内的候选也可能是目标，反推被并入的子项。
	  if (cur.is_split(new_pgnum, pgnum, &children)) {
	    dout(20) << __func__ << " " << cur << " e" << new_epoch
		     << " pg_num " << pgnum << " -> " << new_pgnum
		     << " is merge target, source " << children << dendl;
	    for (auto c : children) {
	      merge_pgs->insert(make_pair(c, new_epoch));
              if (!did.count(c))
                queue.push_back(c);
	    }
	    merge_pgs->insert(make_pair(cur, new_epoch));
	  }
	}
      }
      // 用本次变化后的数量作为下次比较的起点。
      pgnum = new_pgnum;
    }
  }
}

// 通知宿主重新评估心跳对端集合。
void OSDService::need_heartbeat_peer_update()
{
  osd->need_heartbeat_peer_update();
}

// 按对端编号共享心跳时间记录，锁内扩容并按需创建。
HeartbeatStampsRef OSDService::get_hb_stamps(unsigned peer)
{
  std::lock_guard l(hb_stamp_lock);
  // 编号直接用作下标，数组至少需容纳到该编号。
  if (peer >= hb_stamps.size()) {
    hb_stamps.resize(peer + 1);
  }
  if (!hb_stamps[peer]) {
    hb_stamps[peer] = ceph::make_ref<HeartbeatStamps>(peer);
  }
  return hb_stamps[peer];
}

// 把租约续期作为指定版本的对等事件排队，交给 PG 串行处理。
void OSDService::queue_renew_lease(epoch_t epoch, spg_t spgid)
{
  osd->enqueue_peering_evt(
    spgid,
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
	epoch, epoch,
	RenewLease())));
}

// 分别在对应锁下关闭后台计时器，阻止关停期间继续触发工作。
void OSDService::start_shutdown()
{
  {
    std::lock_guard l(agent_timer_lock);
    agent_timer.shutdown();
  }

  {
    std::lock_guard l(sleep_lock);
    sleep_timer.shutdown();
  }

  {
    std::lock_guard l(recovery_request_lock);
    recovery_request_timer.shutdown();
  }
}

// 等待已投递的名额回调排空再停止完成线程。
void OSDService::shutdown_reserver()
{
  reserver_finisher.wait_for_empty();
  reserver_finisher.stop();
}

// 依次停止 PG 计时、观察者通知和内部对象请求，最后撤销地图引用。
void OSDService::shutdown()
{
  pg_timer.stop();

  mono_timer.suspend();

  {
    std::lock_guard l(watch_lock);
    watch_timer.shutdown();
  }

  // 先停止内部请求来源，再逐个排空并停止其完成线程。
  objecter->shutdown();
  for (auto& f : objecter_finishers) {
    f->wait_for_empty();
    f->stop();
  }

  // 撤销公开地图并放掉预发布引用。
  publish_map(OSDMapRef());
  next_osdmap = OSDMapRef();
}

// 快速退出只在这里暂停单调计时并关闭观察者定时器。
void OSDService::fast_shutdown()
{
  mono_timer.suspend();
  {
    std::lock_guard l(watch_lock);
    watch_timer.shutdown();
  }
}

// 在接收后台工作前启动名额和对象请求的完成线程。
void OSDService::init()
{
  reserver_finisher.start();
  for (auto& f : objecter_finishers) {
    f->start();
  }
  // 初始客户端实例号先置零，正式上线时再使用地图版本。
  objecter->set_client_incarnation(0);

  // deprioritize objecter in daemonperf output
  objecter->get_logger()->set_prio_adjust(-3);

  watch_timer.init();
  agent_timer.init();
  mono_timer.resume();

  // 计时设施就绪后才运行层级代理线程。
  agent_thread.create("osd_srv_agent");

  // 配置了启动延迟时暂缓恢复工作。
  if (cct->_conf->osd_recovery_delay_start)
    defer_recovery(cct->_conf->osd_recovery_delay_start);
}

// 使用已经发布的地图启动内部对象客户端。
void OSDService::final_init()
{
  objecter->start(osdmap.get());
}

// 按地图标志及本机活动状态调整层级代理的运行资格。
void OSDService::activate_map()
{
  // wake/unwake the tiering agent
  // 在代理锁内更改等待条件并通知线程重新检查。
  std::lock_guard l{agent_lock};
  agent_active =
    !osdmap->test_flag(CEPH_OSDMAP_NOTIERAGENT) &&
    osd->is_active();
  agent_cond.notify_all();
}

// 返回预发布地图并为本轮使用登记版本，调用者须配对归还。
OSDMapRef OSDService::get_nextmap_reserved() {
  // 与替换预发布地图串行，确保计数对应实际返回的引用。
  std::lock_guard l(pre_publish_lock);

  epoch_t e = next_osdmap->get_epoch();

  // 同版并发使用者共用一个计数，首次使用从零开始。
  std::map<epoch_t, unsigned>::iterator i =
    map_reservations.insert(std::make_pair(e, 0)).first;
  i->second++;
  dout(20) << __func__  << " map_reservations: " << map_reservations << dendl;
  return next_osdmap;
}

/// releases reservation on map
// 按所借地图的版本归还预留，即使预发布指针已指向更新版本。
void OSDService::release_map(OSDMapRef osdmap) {
  std::lock_guard l(pre_publish_lock);
  dout(20) << __func__  << " epoch: " << osdmap->get_epoch() << dendl;
  std::map<epoch_t, unsigned>::iterator i =
    map_reservations.find(osdmap->get_epoch());
  ceph_assert(i != map_reservations.end());
  ceph_assert(i->second > 0);
  // 最后一位使用者退出才删除版本键，使最早在用版本向前移动。
  if (--(i->second) == 0) {
    map_reservations.erase(i);
  }
  // 通知切图方重查最小键，仍有其他旧版本时还要继续等。
  if (pre_publish_waiter) {
    dout(20) << __func__  << " notify all." << dendl;
    pre_publish_cond.notify_all();
  }
}

/// blocks until there are no reserved maps prior to next_osdmap
// 等待早于预发布版本的使用者退出，同版新请求不阻塞发布。
void OSDService::await_reserved_maps() {
  std::unique_lock l{pre_publish_lock};
  dout(20) << __func__  << " epoch:" << next_osdmap->get_epoch() << dendl;

  ceph_assert(next_osdmap);
  // 锁内登记等待者，睡眠期间释放锁让请求归还预留。
  pre_publish_waiter++;
  pre_publish_cond.wait(l, [this] {
    // 有序表首键就是最旧的在用版本，空表也满足条件。
    auto i = map_reservations.cbegin();
    return (i == map_reservations.cend() ||
            i->first >= next_osdmap->get_epoch());
  });
  pre_publish_waiter--;
  dout(20) << __func__  << " done " <<  pre_publish_waiter << dendl;
}

// 将 PG 所缺的最低版本交给宿主合并订阅请求。
void OSDService::request_osdmap_update(epoch_t e)
{
  osd->osdmap_subscribe(e, false);
}


// 延时回调持有 PG 引用，超时后重新选择层级代理工作模式。
class AgentTimeoutCB : public Context {
  PGRef pg;
public:
  explicit AgentTimeoutCB(PGRef _pg) : pg(_pg) {}
  void finish(int) override {
    pg->agent_choose_mode_restart();
  }
};

// 在最高优先级集合中选取 PG，按剩余配额启动层级工作。
void OSDService::agent_entry()
{
  dout(10) << __func__ << " start" << dendl;
  std::unique_lock agent_locker{agent_lock};

  while (!agent_stop_flag) {
    // 无候选时释放代理锁等待，醒后从停机标志重新检查。
    if (agent_queue.empty()) {
      dout(20) << __func__ << " empty queue" << dendl;
      agent_cond.wait(agent_locker);
      continue;
    }
    uint64_t level = agent_queue.rbegin()->first;
    set<PGRef>& top = agent_queue.rbegin()->second;
    dout(10) << __func__
	     << " tiers " << agent_queue.size()
	     << ", top is " << level
	     << " with pgs " << top.size()
	     << ", ops " << agent_ops << "/"
	     << cct->_conf->osd_agent_max_ops
	     << (agent_active ? " active" : " NOT ACTIVE")
	     << dendl;
    dout(20) << __func__ << " oids " << agent_oids << dendl;
    // 在途操作占用总名额，低压刷写另受较小的并发额度约束。
    int max = cct->_conf->osd_agent_max_ops - agent_ops;
    int agent_flush_quota = max;
    if (!flush_mode_high_count)
      agent_flush_quota = cct->_conf->osd_agent_max_low_ops - agent_ops;
    // 配额耗尽、最高级集合为空或代理暂停时都不能发起新工作。
    if (agent_flush_quota <= 0 || top.empty() || !agent_active) {
      agent_cond.wait(agent_locker);
      continue;
    }

    // 原位置失效或已到末尾时重新从当前最高级集合开头选择。
    if (!agent_valid_iterator || agent_queue_pos == top.end()) {
      agent_queue_pos = top.begin();
      agent_valid_iterator = true;
    }
    PGRef pg = *agent_queue_pos;
    dout(10) << "high_count " << flush_mode_high_count
	     << " agent_ops " << agent_ops
	     << " flush_quota " << agent_flush_quota << dendl;
    // 用强引用保住选中的 PG，释放队列锁后才进入 PG 工作路径。
    agent_locker.unlock();
    if (!pg->agent_work(max, agent_flush_quota)) {
      dout(10) << __func__ << " " << pg->pg_id
	<< " no agent_work, delay for " << cct->_conf->osd_agent_delay_time
	<< " seconds" << dendl;

      logger->inc(l_osd_tier_delay);
      // Queue a timer to call agent_choose_mode for this pg in 5 seconds
      // 暂时无法继续时交给定时器延后重试，避免立即空转。
      std::lock_guard timer_locker{agent_timer_lock};
      Context *cb = new AgentTimeoutCB(pg);
      agent_timer.add_event_after(cct->_conf->osd_agent_delay_time, cb);
    }
    // 重新持锁后再检查队列和停止标志。
    agent_locker.lock();
  }
  dout(10) << __func__ << " finish" << dendl;
}

// 在代理队列清空后通知后台线程退出。
void OSDService::agent_stop()
{
  {
    std::lock_guard l(agent_lock);

    // By this time all ops should be cancelled
    ceph_assert(agent_ops == 0);
    // By this time all PGs are shutdown and dequeued
    // 仍有排队集合说明上游清理未完成，此处直接中止。
    if (!agent_queue.empty()) {
      set<PGRef>& top = agent_queue.rbegin()->second;
      derr << "agent queue not empty, for example " << (*top.begin())->get_pgid() << dendl;
      ceph_abort_msg("agent queue not empty");
    }

    agent_stop_flag = true;
    agent_cond.notify_all();
  }
  // 等待线程退出前必须释放代理锁，线程醒后还要持锁检查标志。
  agent_thread.join();
}

// -------------------------------------

// 根据上个采样窗口的提升尝试和实际流量调整缓存提升概率。
void OSDService::promote_throttle_recalibrate()
{
  utime_t now = ceph_clock_now();
  // 用两次校准的实际秒差折算速率，随即更新下次采样起点。
  double dur = now - last_recalibrate;
  last_recalibrate = now;
  unsigned prob = promote_probability_millis;

  uint64_t target_obj_sec = cct->_conf->osd_tier_promote_max_objects_sec;
  uint64_t target_bytes_sec = cct->_conf->osd_tier_promote_max_bytes_sec;

  unsigned min_prob = 1;

  uint64_t attempts, obj, bytes;
  // 同时采样尝试数、成功对象数和字节数，并衰减旧样本的权重。
  promote_counter.sample_and_attenuate(&attempts, &obj, &bytes);
  dout(10) << __func__ << " " << attempts << " attempts, promoted "
	   << obj << " objects and " << byte_u_t(bytes) << "; target "
	   << target_obj_sec << " obj/sec or "
	   << byte_u_t(target_bytes_sec) << "/sec"
	   << dendl;

  // calculate what the probability *should* be, given the targets
  unsigned new_prob;
  // 有尝试且时长为正时才可从目标速率推算千分概率。
  if (attempts && dur > 0) {
    uint64_t avg_size = 1;
    // 没有成功样本或平均不足一字节时按一字节估算。
    if (obj)
      avg_size = std::max<uint64_t>(bytes / obj, 1);
    unsigned po = (double)target_obj_sec * dur * 1000.0 / (double)attempts;
    unsigned pb = (double)target_bytes_sec / (double)avg_size * dur * 1000.0
      / (double)attempts;
    dout(20) << __func__ << "  po " << po << " pb " << pb << " avg_size "
	     << avg_size << dendl;
    // 两种限制同时启用时选较小概率，只启用一种就按该目标计算。
    if (target_obj_sec && target_bytes_sec)
      new_prob = std::min(po, pb);
    else if (target_obj_sec)
      new_prob = po;
    else if (target_bytes_sec)
      new_prob = pb;
    else
      new_prob = 1000;
  } else {
    new_prob = 1000;
  }
  dout(20) << __func__ << "  new_prob " << new_prob << dendl;

  // correct for persistent skew between target rate and actual rate, adjust
  double ratio = 1.0;
  unsigned actual = 0;
  // 用实际成功比例修正期望概率，补偿尝试后未能提升的情况。
  if (attempts && obj) {
    actual = obj * 1000 / attempts;
    ratio = (double)actual / (double)prob;
    new_prob = (double)new_prob / ratio;
  }
  // 将候选值限制在千分之一到全部放行之间。
  new_prob = std::max(new_prob, min_prob);
  new_prob = std::min(new_prob, 1000u);

  // adjust
  // 新旧概率取均值，降低单个采样窗口的波动。
  prob = (prob + new_prob) / 2;
  prob = std::max(prob, min_prob);
  prob = std::min(prob, 1000u);
  dout(10) << __func__ << "  actual " << actual
	   << ", actual/prob ratio " << ratio
	   << ", adjusted new_prob " << new_prob
	   << ", prob " << promote_probability_millis << " -> " << prob
	   << dendl;
  promote_probability_millis = prob;

  // set hard limits for this interval to mitigate stampedes
  // 用两个周期的目标量作为对象数和字节数上限。
  promote_max_objects = target_obj_sec * osd->OSD_TICK_INTERVAL * 2;
  promote_max_bytes = target_bytes_sec * osd->OSD_TICK_INTERVAL * 2;
}

// -------------------------------------

// 将大于一的保护阈值按百分数换算为比例。
float OSDService::get_failsafe_full_ratio()
{
  float full_ratio = cct->_conf->osd_failsafe_full_ratio;
  if (full_ratio > 1.0) full_ratio /= 100.0;
  return full_ratio;
}

// 结合物理占用率和计入回填后的占用率确定空间压力级别。
OSDService::s_names OSDService::recalc_full_state(float ratio, float pratio, string &inject)
{
  // The OSDMap ratios take precendence.  So if the failsafe is .95 and
  // the admin sets the cluster full to .96, the failsafe moves up to .96
  // too.  (Not that having failsafe == full is ideal, but it's better than
  // dropping writes before the clusters appears full.)
  OSDMapRef osdmap = get_osdmap();
  // 尚无有效地图时不从缺省阈值推断空间不足。
  if (!osdmap || osdmap->get_epoch() == 0) {
    return NONE;
  }
  float nearfull_ratio = osdmap->get_nearfull_ratio();
  // 逐级抬高阈值下界，避免更严重的状态反而先触发。
  float backfillfull_ratio = std::max(osdmap->get_backfillfull_ratio(), nearfull_ratio);
  float full_ratio = std::max(osdmap->get_full_ratio(), backfillfull_ratio);
  float failsafe_ratio = std::max(get_failsafe_full_ratio(), full_ratio);

  // 旧集群不能提供完整阈值时统一回退到本机保护阈值。
  if (osdmap->require_osd_release < ceph_release_t::luminous) {
    // use the failsafe for nearfull and full; the mon isn't using the
    // flags anyway because we're mid-upgrade.
    full_ratio = failsafe_ratio;
    backfillfull_ratio = failsafe_ratio;
    nearfull_ratio = failsafe_ratio;
  // 任一常规阈值非正时同样采用保护阈值。
  } else if (full_ratio <= 0 ||
	     backfillfull_ratio <= 0 ||
	     nearfull_ratio <= 0) {
    derr << __func__ << " full_ratio, backfillfull_ratio or nearfull_ratio is <= 0" << dendl;
    // use failsafe flag.  ick.  the monitor did something wrong or the user
    // did something stupid.
    full_ratio = failsafe_ratio;
    backfillfull_ratio = failsafe_ratio;
    nearfull_ratio = failsafe_ratio;
  }

  if (injectfull_state > NONE && injectfull) {
    inject = "(Injected)";
    return injectfull_state;
  // 最终保护看物理占用，只有严格超过阈值才触发。
  } else if (pratio > failsafe_ratio) {
    return FAILSAFE;
  // 满盘及禁止回填使用调整值，接近满盘则再次看物理占用。
  } else if (ratio > full_ratio) {
    return FULL;
  } else if (ratio > backfillfull_ratio) {
    return BACKFILLFULL;
  } else if (pratio > nearfull_ratio) {
    return NEARFULL;
  }
   return NONE;
}

// 在空间状态锁内同时更新两种比例及其对应级别。
void OSDService::check_full_status(float ratio, float pratio)
{
  std::lock_guard l(full_status_lock);

  cur_ratio = ratio;
  physical_ratio = pratio;

  string inject;
  s_names new_state;
  new_state = recalc_full_state(ratio, pratio, inject);

  dout(20) << __func__ << " cur ratio " << ratio
           << ", physical ratio " << pratio
	   << ", new state " << get_full_state_name(new_state)
	   << " " << inject
	   << dendl;

  // warn
  // 只在级别发生变化时记录新状态，单独报告最终保护的进入与退出。
  if (cur_state != new_state) {
    dout(10) << __func__ << " " << get_full_state_name(cur_state)
	     << " -> " << get_full_state_name(new_state) << dendl;
    if (new_state == FAILSAFE) {
      clog->error() << "full status failsafe engaged, dropping updates, now "
		    << (int)roundf(ratio * 100) << "% full";
    } else if (cur_state == FAILSAFE) {
      clog->error() << "full status failsafe disengaged, no longer dropping "
		     << "updates, now " << (int)roundf(ratio * 100) << "% full";
    }
    cur_state = new_state;
  }
}

// 将地图里的空间标志与本机期望上报的最高级别比较。
bool OSDService::need_fullness_update()
{
  OSDMapRef osdmap = get_osdmap();
  s_names cur = NONE;
  // 地图中没有本机时以无标志为基线，多位并存时优先取最严重者。
  if (osdmap->exists(whoami)) {
    if (osdmap->get_state(whoami) & CEPH_OSD_FULL) {
      cur = FULL;
    } else if (osdmap->get_state(whoami) & CEPH_OSD_BACKFILLFULL) {
      cur = BACKFILLFULL;
    } else if (osdmap->get_state(whoami) & CEPH_OSD_NEARFULL) {
      cur = NEARFULL;
    }
  }
  s_names want = NONE;
  // 本机最终保护也归入满盘标志，只有级别不一致才需要上报。
  if (is_full())
    want = FULL;
  else if (is_backfillfull())
    want = BACKFILLFULL;
  else if (is_nearfull())
    want = NEARFULL;
  return want != cur;
}

bool OSDService::_check_inject_full(DoutPrefixProvider *dpp, s_names type) const
{
  if (injectfull && injectfull_state >= type) {
    // injectfull is either a count of the number of times to return failsafe full
    // or if -1 then always return full
    if (injectfull > 0)
      --injectfull;
    ldpp_dout(dpp, 10) << __func__ << " Injected " << get_full_state_name(type) << " OSD ("
             << (injectfull < 0 ? "set" : std::to_string(injectfull)) << ")"
             << dendl;
    return true;
  }
  return false;
}

// 在空间状态锁内判断当前压力是否已达指定级别或更严重。
bool OSDService::_check_full(DoutPrefixProvider *dpp, s_names type) const
{
  std::lock_guard l(full_status_lock);

  if (_check_inject_full(dpp, type))
    return true;

  if (cur_state >= type)
    ldpp_dout(dpp, 10) << __func__ << " current usage is " << cur_ratio
                       << " physical " << physical_ratio << dendl;

  return cur_state >= type;
}

// 用调用方提供的统计副本预测新增占用后的压力，不改写已发布状态。
bool OSDService::_tentative_full(DoutPrefixProvider *dpp, s_names type, uint64_t adjust_used, osd_stat_t adjusted_stat)
{
  ldpp_dout(dpp, 20) << __func__ << " type " << get_full_state_name(type) << " adjust_used " << (adjust_used >> 10) << "KiB" << dendl;
  {
    std::lock_guard l(full_status_lock);
    if (_check_inject_full(dpp, type)) {
      return true;
    }
  }

  float pratio;
  // 先把预计新增字节和回填调整计入副本，再用相同阈值判定。
  float ratio = compute_adjusted_ratio(adjusted_stat, &pratio, adjust_used);

  string notused;
  s_names tentative_state = recalc_full_state(ratio, pratio, notused);

  if (tentative_state >= type)
    ldpp_dout(dpp, 10) << __func__ << " tentative usage is " << ratio << dendl;

  return tentative_state >= type;
}

// 检查是否达到需要停止更新的最终保护级别。
bool OSDService::check_failsafe_full(DoutPrefixProvider *dpp) const
{
  return _check_full(dpp, FAILSAFE);
}

// 满盘及更严重的保护状态都阻止普通写入放行。
bool OSDService::check_full(DoutPrefixProvider *dpp) const
{
  return _check_full(dpp, FULL);
}

// 按额外占用字节预测回填是否将触及空间限制。
bool OSDService::tentative_backfill_full(DoutPrefixProvider *dpp, uint64_t adjust_used, osd_stat_t stats)
{
  return _tentative_full(dpp, BACKFILLFULL, adjust_used, stats);
}

// 检查当前状态是否已禁止继续回填。
bool OSDService::check_backfill_full(DoutPrefixProvider *dpp) const
{
  return _check_full(dpp, BACKFILLFULL);
}

// 以最低告警级别检查是否已接近满盘。
bool OSDService::check_nearfull(DoutPrefixProvider *dpp) const
{
  return _check_full(dpp, NEARFULL);
}

// 在锁内精确判断最终保护是否已启用。
bool OSDService::is_failsafe_full() const
{
  std::lock_guard l(full_status_lock);
  return cur_state == FAILSAFE;
}

// 读取已发布状态，最终保护也计作满盘。
bool OSDService::is_full() const
{
  std::lock_guard l(full_status_lock);
  return cur_state >= FULL;
}

// 回填阈值以上的所有级别均视为回填空间不足。
bool OSDService::is_backfillfull() const
{
  std::lock_guard l(full_status_lock);
  return cur_state >= BACKFILLFULL;
}

// 只要达到任一空间告警级别就返回真。
bool OSDService::is_nearfull() const
{
  std::lock_guard l(full_status_lock);
  return cur_state >= NEARFULL;
}

void OSDService::set_injectfull(s_names type, int64_t count)
{
  std::lock_guard l(full_status_lock);
  injectfull_state = type;
  injectfull = count;
}

// 将存储层容量和告警交给本机统计，容量字段均以字节计。
void OSDService::set_statfs(const struct store_statfs_t &stbuf,
			    osd_alert_list_t& alerts)
{
  uint64_t bytes = stbuf.total;
  uint64_t avail = stbuf.available;
  uint64_t used = stbuf.get_used_raw();

  // For testing fake statfs values so it doesn't matter if all
  // OSDs are using the same partition.
  if (cct->_conf->fake_statfs_for_testing) {
    uint64_t total_num_bytes = 0;
    vector<PGRef> pgs;
    osd->_get_pgs(&pgs);
    for (auto p : pgs) {
      total_num_bytes += p->get_stats_num_bytes();
    }
    bytes = cct->_conf->fake_statfs_for_testing;
    if (total_num_bytes < bytes)
      avail = bytes - total_num_bytes;
    else
      avail = 0;
    dout(0) << __func__ << " fake total " << cct->_conf->fake_statfs_for_testing
            << " adjust available " << avail
            << dendl;
    used = bytes - avail;
  }

  logger->set(l_osd_stat_bytes, bytes);
  logger->set(l_osd_stat_bytes_used, used);
  logger->set(l_osd_stat_bytes_avail, avail);

  // 在统计锁内同步替换文件系统快照和本机告警集合。
  std::lock_guard l(stat_lock);
  osd_stat.statfs = stbuf;
  osd_stat.os_alerts.clear();
  osd_stat.os_alerts[whoami].swap(alerts);
  if (cct->_conf->fake_statfs_for_testing) {
    osd_stat.statfs.total = bytes;
    osd_stat.statfs.available = avail;
    // For testing don't want used to go negative, so clear reserved
    osd_stat.statfs.internally_reserved = 0;
  }
}

// 生成包含心跳对端、请求年龄和 PG 数的统计快照。
osd_stat_t OSDService::set_osd_stat(vector<int>& hb_peers,
				    int num_pgs)
{
  utime_t now = ceph_clock_now();
  auto stale_time = g_conf().get_val<int64_t>("osd_mon_heartbeat_stat_stale");
  // 统计锁覆盖字段替换和返回副本的构造，防止读到部分更新。
  std::lock_guard l(stat_lock);
  osd_stat.hb_peers.swap(hb_peers);
  osd->op_tracker.get_age_ms_histogram(&osd_stat.op_queue_age_hist);
  osd_stat.num_pgs = num_pgs;
  // Clean entries that aren't updated
  // This is called often enough that we can just remove 1 at a time
  for (auto i: osd_stat.hb_pingtime) {
    // 未记录更新时间的样本跳过，过期秒数为零表示不按年龄删除。
    if (i.second.last_update == 0)
      continue;
    if (stale_time && now.sec() - i.second.last_update > stale_time) {
      dout(20) << __func__ << " time out heartbeat for osd " << i.first
	       << " last_update " << i.second.last_update << dendl;
      // 每次只移除首个过期样本，删除后立即停止遍历。
      osd_stat.hb_pingtime.erase(i.first);
      break;
    }
  }
  return osd_stat;
}

// 在统计锁内累计已修复的分片数。
void OSDService::inc_osd_stat_repaired()
{
  std::lock_guard l(stat_lock);
  osd_stat.num_shards_repaired++;
}

// 用指定值整体替换修复计数，与增量更新互斥。
void OSDService::set_osd_stat_repaired(int64_t count)
{
  std::lock_guard l(stat_lock);
  osd_stat.num_shards_repaired = count;
}

// 保留调整前的物理比例，另返回计入预期空间变化后的比例。
float OSDService::compute_adjusted_ratio(osd_stat_t new_stat, float *pratio,
				         uint64_t adjust_used)
{
  *pratio =
   ((float)new_stat.statfs.get_used_raw()) / ((float)new_stat.statfs.total);

  // 只在统计副本中扣减预计新增字节，可用空间最低为零。
  if (adjust_used) {
    dout(20) << __func__ << " Before kb_used() " << new_stat.statfs.kb_used()  << dendl;
    if (new_stat.statfs.available > adjust_used)
      new_stat.statfs.available -= adjust_used;
    else
      new_stat.statfs.available = 0;
    dout(20) << __func__ << " After kb_used() " << new_stat.statfs.kb_used() << dendl;
  }

  // Check all pgs and adjust kb_used to include all pending backfill data
  int backfill_adjusted = 0;
  vector<PGRef> pgs;
  // 收集 PG 引用后逐个修正回填占用，最终按修正后的原始用量计算。
  osd->_get_pgs(&pgs);
  for (auto p : pgs) {
    backfill_adjusted += p->pg_stat_adjust(&new_stat);
  }
  if (backfill_adjusted) {
    dout(20) << __func__ << " backfill adjusted " << new_stat << dendl;
  }
  return ((float)new_stat.statfs.get_used_raw()) / ((float)new_stat.statfs.total);
}

// 使用预发布地图校验目标实例，并让地图预留覆盖整次发送移交。
void OSDService::send_message_osd_cluster(int peer, Message *m, epoch_t from_epoch)
{
  dout(20) << __func__ << " " << m->get_type_name() << " to osd." << peer
	   << " from_epoch " << from_epoch << dendl;
  OSDMapRef next_map = get_nextmap_reserved();
  // service map is always newer/newest
  ceph_assert(from_epoch <= next_map->get_epoch());

  // 对端已离线或在消息依据的版本之后重启时，释放消息并归还预留。
  if (next_map->is_down(peer) ||
      next_map->get_info(peer).up_from > from_epoch) {
    m->put();
    release_map(next_map);
    return;
  }
  ConnectionRef peer_con;
  // 发给自己使用回环连接，其他目标按预留图的集群地址连接。
  if (peer == whoami) {
    peer_con = osd->cluster_messenger->get_loopback_connection();
  } else {
    peer_con = osd->cluster_messenger->connect_to_osd(
	next_map->get_cluster_addrs(peer), false, true);
  }
  // 先尝试补图再移交消息，随后归还预留，无需等待网络应答。
  maybe_share_map(peer_con.get(), next_map);
  peer_con->send_message(m);
  release_map(next_map);
}

// 整批共用一次地图预留，各目标仍分别检查实例有效性。
void OSDService::send_message_osd_cluster(std::vector<std::pair<int, Message*>>& messages, epoch_t from_epoch)
{
  dout(20) << __func__ << " from_epoch " << from_epoch << dendl;
  OSDMapRef next_map = get_nextmap_reserved();
  // service map is always newer/newest
  ceph_assert(from_epoch <= next_map->get_epoch());

  for (auto& iter : messages) {
    // 失效目标只丢弃本条消息，其余消息继续使用同一视图。
    if (next_map->is_down(iter.first) ||
	next_map->get_info(iter.first).up_from > from_epoch) {
      iter.second->put();
      continue;
    }
    ConnectionRef peer_con;
    // 自发消息绕过网络建连，远端消息使用该版公布的地址。
    if (iter.first == whoami) {
      peer_con = osd->cluster_messenger->get_loopback_connection();
    } else {
      peer_con = osd->cluster_messenger->connect_to_osd(
	  next_map->get_cluster_addrs(iter.first), false, true);
    }
    // 每条消息发送前按连接进度补图，批次结束才归还地图。
    maybe_share_map(peer_con.get(), next_map);
    peer_con->send_message(iter.second);
  }
  release_map(next_map);
}
// 在预留期间取得目标连接，返回的连接引用不延长地图预留。
ConnectionRef OSDService::get_con_osd_cluster(int peer, epoch_t from_epoch)
{
  dout(20) << __func__ << " to osd." << peer
	   << " from_epoch " << from_epoch << dendl;
  OSDMapRef next_map = get_nextmap_reserved();
  // service map is always newer/newest
  ceph_assert(from_epoch <= next_map->get_epoch());

  // 离线或已换实例时先归还预留，再返回空连接。
  if (next_map->is_down(peer) ||
      next_map->get_info(peer).up_from > from_epoch) {
    release_map(next_map);
    return NULL;
  }
  ConnectionRef con;
  // 本机走集群回环，远端按当前集群地址建立连接。
  if (peer == whoami) {
    con = osd->cluster_messenger->get_loopback_connection();
  } else {
    con = osd->cluster_messenger->connect_to_osd(
	next_map->get_cluster_addrs(peer), false, true);
  }
  release_map(next_map);
  return con;
}

// 从同一版地图建立后端和前端两条心跳连接。
pair<ConnectionRef,ConnectionRef> OSDService::get_con_osd_hb(int peer, epoch_t from_epoch)
{
  dout(20) << __func__ << " to osd." << peer
	   << " from_epoch " << from_epoch << dendl;
  OSDMapRef next_map = get_nextmap_reserved();
  // service map is always newer/newest
  ceph_assert(from_epoch <= next_map->get_epoch());

  pair<ConnectionRef,ConnectionRef> ret;
  // 目标失效时归还预留并返回两个空引用。
  if (next_map->is_down(peer) ||
      next_map->get_info(peer).up_from > from_epoch) {
    release_map(next_map);
    return ret;
  }
  // 返回对的第一项对应后端，第二项对应前端。
  ret.first = osd->hb_back_client_messenger->connect_to_osd(
    next_map->get_hb_back_addrs(peer));
  ret.second = osd->hb_front_client_messenger->connect_to_osd(
    next_map->get_hb_front_addrs(peer));
  release_map(next_map);
  return ret;
}

// 取副本通信信使使用的本地实体名。
entity_name_t OSDService::get_cluster_msgr_name() const
{
  return cluster_messenger->get_myname();
}

// 在临时布局锁内按 PG 合并待发送的实际副本列表。
void OSDService::queue_want_pg_temp(pg_t pgid,
				    const vector<int>& want,
				    bool forced)
{
  std::lock_guard l(pg_temp_lock);
  auto p = pg_temp_pending.find(pgid);
  // 与已发请求相同的普通请求可以省略，强制请求仍要登记。
  if (p == pg_temp_pending.end() ||
      p->second.acting != want ||
      forced) {
    pg_temp_wanted[pgid] = {want, forced};
  }
}

// 同时撤销尚未发送和等待重发的临时布局记录。
void OSDService::remove_want_pg_temp(pg_t pgid)
{
  std::lock_guard l(pg_temp_lock);
  pg_temp_wanted.erase(pgid);
  pg_temp_pending.erase(pgid);
}

// 将待发集合并入已发集合，同键已有记录不会被插入操作覆盖。
void OSDService::_sent_pg_temp()
{
#ifdef HAVE_STDLIB_MAP_SPLICING
  pg_temp_pending.merge(pg_temp_wanted);
#else
  pg_temp_pending.insert(make_move_iterator(begin(pg_temp_wanted)),
			 make_move_iterator(end(pg_temp_wanted)));
#endif
  pg_temp_wanted.clear();
}

// 监视器会话重建时将两批记录合并后移回待发集合。
void OSDService::requeue_pg_temp()
{
  std::lock_guard l(pg_temp_lock);
  // wanted overrides pending.  note that remove_want_pg_temp
  // clears the item out of both.
  unsigned old_wanted = pg_temp_wanted.size();
  unsigned old_pending = pg_temp_pending.size();
  // 复用发送后的合并步骤，交换后已发集合为空。
  _sent_pg_temp();
  pg_temp_wanted.swap(pg_temp_pending);
  dout(10) << __func__ << " " << old_wanted << " + " << old_pending << " -> "
	   << pg_temp_wanted.size() << dendl;
}

std::ostream& operator<<(std::ostream& out,
			 const OSDService::pg_temp_t& pg_temp)
{
  out << pg_temp.acting;
  if (pg_temp.forced) {
    out << " (forced)";
  }
  return out;
}

// 在临时布局锁内按是否强制拆成至多两条监视器消息。
void OSDService::send_pg_temp()
{
  std::lock_guard l(pg_temp_lock);
  // 没有新增布局时不重发已发集合。
  if (pg_temp_wanted.empty())
    return;
  dout(10) << "send_pg_temp " << pg_temp_wanted << dendl;
  MOSDPGTemp *ms[2] = {nullptr, nullptr};
  for (auto& [pgid, pg_temp] : pg_temp_wanted) {
    // 强制位属于整条消息，同类请求共用一个版本和消息头。
    auto& m = ms[pg_temp.forced];
    if (!m) {
      m = new MOSDPGTemp(osdmap->get_epoch());
      m->forced = pg_temp.forced;
    }
    m->pg_temp.emplace(pgid, pg_temp.acting);
  }
  // 仅发送实际填入条目的批次，再将本轮请求转入待确认集合。
  for (auto m : ms) {
    if (m) {
      monc->send_mon_message(m);
    }
  }
  _sent_pg_temp();
}

// 在支持创建通知的集群中记住 PG 并向监视器报告。
void OSDService::send_pg_created(pg_t pgid)
{
  std::lock_guard l(pg_created_lock);
  dout(20) << __func__ << dendl;
  auto o = get_osdmap();
  if (o->require_osd_release >= ceph_release_t::luminous) {
    // 先保存重发依据，发送本身不能证明池已结束创建。
    pg_created.insert(pgid);
    dout(20) << __func__ << " reply to mon " << pgid << " created." << dendl;
    monc->send_mon_message(new MOSDPGCreated(pgid));
  }
}

// 监视器重连后重发仍保留的 PG 创建通知。
void OSDService::send_pg_created()
{
  std::lock_guard l(pg_created_lock);
  dout(20) << __func__ << dendl;
  auto o = get_osdmap();
  if (o->require_osd_release >= ceph_release_t::luminous) {
    for (auto pgid : pg_created) {
      dout(20) << __func__ << " reply to mon " << pgid << " created!" << dendl;
      monc->send_mon_message(new MOSDPGCreated(pgid));
    }
  }
}

// 按新图缩减创建通知集合，与发送和重发共用同一把锁。
void OSDService::prune_pg_created()
{
  std::lock_guard l(pg_created_lock);
  dout(20) << __func__ << dendl;
  auto o = get_osdmap();
  auto i = pg_created.begin();
  while (i != pg_created.end()) {
    auto p = o->get_pg_pool(i->pool());
    // 池消失或创建标志撤销后无需再报告该 PG。
    if (!p || !p->has_flag(pg_pool_t::FLAG_CREATING)) {
      dout(20) << __func__ << " pruning " << *i << dendl;
      i = pg_created.erase(i);
    } else {
      dout(20) << __func__ << " keeping " << *i << dendl;
      ++i;
    }
  }
}


// --------------------------------------
// dispatch

// 在版本锁内一次读取调用者选定的启动、上线及绑定版本。
void OSDService::retrieve_epochs(epoch_t *_boot_epoch, epoch_t *_up_epoch,
                                 epoch_t *_bind_epoch) const
{
  std::lock_guard l(epoch_lock);
  if (_boot_epoch)
    *_boot_epoch = boot_epoch;
  if (_up_epoch)
    *_up_epoch = up_epoch;
  if (_bind_epoch)
    *_bind_epoch = bind_epoch;
}

// 同一临界区内只更新非空指针对应的版本，允许显式写入零。
void OSDService::set_epochs(const epoch_t *_boot_epoch, const epoch_t *_up_epoch,
                            const epoch_t *_bind_epoch)
{
  std::lock_guard l(epoch_lock);
  if (_boot_epoch) {
    ceph_assert(*_boot_epoch == 0 || *_boot_epoch >= boot_epoch);
    boot_epoch = *_boot_epoch;
  }
  if (_up_epoch) {
    ceph_assert(*_up_epoch == 0 || *_up_epoch >= up_epoch);
    up_epoch = *_up_epoch;
  }
  if (_bind_epoch) {
    ceph_assert(*_bind_epoch == 0 || *_bind_epoch >= bind_epoch);
    bind_epoch = *_bind_epoch;
  }
}

// 由首个停机请求发起下线协商，重复请求直接返回假。
bool OSDService::prepare_to_stop()
{
  std::unique_lock l(is_stopping_lock);
  // 锁内检查状态，防止两个线程重复向监视器请求下线。
  if (get_state() != NOT_STOPPING)
    return false;

  OSDMapRef osdmap = get_osdmap();
  // 仅在当前图仍显示本机在线时请求下线确认。
  if (osdmap && osdmap->is_up(whoami)) {
    dout(0) << __func__ << " telling mon we are shutting down and dead " << dendl;
    // 发送前先进入准备状态，快速返回的确认才能匹配本轮等待。
    set_state(PREPARING_TO_STOP);
    monc->send_mon_message(
      new MOSDMarkMeDown(
	monc->get_fsid(),
	whoami,
	osdmap->get_addrs(whoami),
	osdmap->get_epoch(),
	true,  // request ack
	true   // mark as down and dead
	));
    const auto timeout = ceph::make_timespan(cct->_conf->osd_mon_shutdown_timeout);
    // 等待时释放状态锁，确认或配置的超时时间到达都继续退出。
    is_stopping_cond.wait_for(l, timeout,
      [this] { return get_state() == STOPPING; });
  }

  dout(0) << __func__ << " starting shutdown" << dendl;
  // 即使没有收到确认也关闭新请求入口。
  set_state(STOPPING);
  return true;
}

// 只在准备阶段接受确认并唤醒停机线程，迟到的确认不改变状态。
void OSDService::got_stop_ack()
{
  std::scoped_lock l(is_stopping_lock);
  if (get_state() == PREPARING_TO_STOP) {
    dout(0) << __func__ << " starting shutdown" << dendl;
    set_state(STOPPING);
    is_stopping_cond.notify_all();
  } else {
    dout(10) << __func__ << " ignoring msg" << dendl;
  }
}

// 从指定首版开始组装补图消息，受版本数量和编码字节预算共同限制。
MOSDMap *OSDService::build_incremental_map_msg(epoch_t since, epoch_t to,
                                               OSDSuperblock& sblock)
{
  auto get_map_and_adjust_counters = [] (
    bufferlist& bl,
    int& max,
    ssize_t& max_bytes,
    std::function<bool()> map_getter) {
      // 读取失败不消耗预算，成功后按实际长度扣减，末张图可超出剩余字节。
      if (!map_getter()) {
        return false;
      }
      max--;
      max_bytes -= bl.length();
      return true;
  };

  MOSDMap *m = new MOSDMap(monc->get_fsid(),
			   osdmap->get_encoding_features());
  // 携带集群裁剪下界和本地最新版本，便于对端识别缺口。
  m->cluster_osdmap_trim_lower_bound = sblock.cluster_osdmap_trim_lower_bound;
  m->newest_map = sblock.get_newest_map();

  int max = cct->_conf->osd_map_message_max;
  ssize_t max_bytes = cct->_conf->osd_map_message_max_bytes;

  // 请求起点已被裁剪时从保留边界提供完整基底。
  if (since < m->cluster_osdmap_trim_lower_bound) {
    // we don't have the next map the target wants, so start with a
    // full map.
    dout(10) << __func__ << " cluster osdmap lower bound "
             << sblock.cluster_osdmap_trim_lower_bound
             << " > since " << since << ", starting with full map"
             << dendl;
    since = m->cluster_osdmap_trim_lower_bound;
    if (bufferlist bl;
        get_map_and_adjust_counters(bl, max, max_bytes, [&] { return get_map_bl(since, bl);})) {
      m->maps[since] = std::move(bl);
      // 基底已随消息携带，增量从其后一版开始。
      ++since;
    } else {
      derr << __func__ << " missing full map after map gap " << since << dendl;
      goto panic;
    }
  }

  // 只要两项预算都还有余量就按版本递增收集。
  for (epoch_t e = since; e <= to && max > 0 && max_bytes > 0; ++e) {
    if (bufferlist bl;
        get_map_and_adjust_counters(bl, max, max_bytes, [&] { return get_inc_map_bl(e, bl);})) {
        m->incremental_maps[e] = std::move(bl);
    } else {
      dout(10) << __func__ << " missing incremental map " << e << dendl;
      // 增量不可读时退回同版完整图，两者都没有则停止拼接。
      if (bufferlist bl;
          get_map_and_adjust_counters(bl, max, max_bytes, [&] { return get_map_bl(e, bl);})) {
        m->maps[e] = std::move(bl);
      } else {
        derr << __func__ << " also missing full map " << e << dendl;
        goto panic;
      }
    }
  }
  return m;

 panic:
  // 已取得连续前缀就先返回，交给对端继续追图。
  if (!m->maps.empty() ||
      !m->incremental_maps.empty()) {
    // send what we have so far
    return m;
  }
  // send something if we can
  bufferlist bl;
  // 没有可发前缀时尝试附上最新增量或完整图，均不可读则返回空消息。
  if (get_inc_map_bl(m->newest_map, bl)) {
    m->incremental_maps[m->newest_map] = std::move(bl);
  } else if (get_map_bl(m->newest_map, bl)) {
    m->maps[m->newest_map] = std::move(bl);
  } else {
    derr << __func__ << " unable to load latest map " << m->newest_map
	 << ", sending empty map message (peer will drop or re-request from mon)"
	 << dendl;

  }
  return m;
}

// 根据对端特性和共享跨度约束一次连接补图。
void OSDService::send_incremental_map(epoch_t since, Connection *con,
                                      const OSDMapRef& osdmap)
{
  epoch_t to = osdmap->get_epoch();
  dout(10) << fmt::format("{} epoch range: ({}, {}] to {} {}",
                          __func__, since, to,
                          con->get_peer_entity_name().to_str(),
                          con->get_peer_addr()) << dendl;

  // an OSD of an earlier release would judge the intervals of these maps
  // by its rules and keep them on disk
  // 跨区域布局下不向缺少对应特性的 OSD 发送该地图。
  if (osdmap->stretch_zones() &&
      con->get_peer_type() == CEPH_ENTITY_TYPE_OSD &&
      !con->has_features(CEPH_FEATUREMASK_OSD_STRETCH_ZONES)) {
    dout(10) << __func__ << " not sending to an OSD without OSD_STRETCH_ZONES"
             << dendl;
    return;
  }
  OSDSuperblock sblock(get_superblock());
  // 跨度过大时前移起点，实际条数仍受消息构造预算限制。
  if (to > since && (int64_t)(to - since) > cct->_conf->osd_map_share_max_epochs) {
    dout(10) << "  " << (to - since) << " > max "
             << cct->_conf->osd_map_share_max_epochs
             << ", only sending most recent" << dendl;
    since = to - cct->_conf->osd_map_share_max_epochs;
  }
  con->send_message(build_incremental_map_msg(since, to, sblock));
}

// 优先复用完整图编码，未命中时从元数据对象读取。
bool OSDService::_get_map_bl(epoch_t e, bufferlist& bl)
{
  bool found = map_bl_cache.lookup(e, &bl);
  if (found) {
    logger->inc(l_osd_map_bl_cache_hit);
    return true;
  }
  logger->inc(l_osd_map_bl_cache_miss);
  found = store->read(meta_ch,
		      OSD::get_osdmap_pobject_name(e), 0, 0, bl,
		      CEPH_OSD_OP_FLAG_FADVISE_WILLNEED) >= 0;
  // 只有读成功才整理页对齐并回填完整图缓存。
  if (found) {
    if (!bl.is_page_aligned()) {
      bl.rebuild_page_aligned();
    }
    _add_map_bl(e, bl);
  }
  return found;
}

// 在地图缓存锁内查找增量编码，缺失时读取独立的增量对象。
bool OSDService::get_inc_map_bl(epoch_t e, bufferlist& bl)
{
  std::lock_guard l(map_cache_lock);
  bool found = map_bl_inc_cache.lookup(e, &bl);
  if (found) {
    logger->inc(l_osd_map_bl_cache_hit);
    return true;
  }
  logger->inc(l_osd_map_bl_cache_miss);
  found = store->read(meta_ch,
		      OSD::get_inc_osdmap_pobject_name(e), 0, 0, bl,
		      CEPH_OSD_OP_FLAG_FADVISE_WILLNEED) >= 0;
  // 读取失败保留未命中结果，调用者可退回同版完整图。
  if (found) {
    if (!bl.is_page_aligned()) {
      bl.rebuild_page_aligned();
    }
    _add_map_inc_bl(e, bl);
  }
  return found;
}

// 缓存完整图前合并分散缓冲区并尝试归入地图内存池。
void OSDService::_add_map_bl(epoch_t e, bufferlist& bl)
{
  dout(10) << "add_map_bl " << e << " " << bl.length() << " bytes" << dendl;
  // cache a contiguous buffer
  if (bl.get_num_buffers() > 1) {
    bl.rebuild();
  }
  bl.try_assign_to_mempool(mempool::mempool_osd_mapbl);
  map_bl_cache.add(e, bl);
}

// 增量编码单独按版本缓存，避免与同版完整编码混用。
void OSDService::_add_map_inc_bl(epoch_t e, bufferlist& bl)
{
  dout(10) << "add_map_inc_bl " << e << " " << bl.length() << " bytes" << dendl;
  // cache a contiguous buffer
  if (bl.get_num_buffers() > 1) {
    bl.rebuild();
  }
  bl.try_assign_to_mempool(mempool::mempool_osd_mapbl);
  map_bl_inc_cache.add(e, bl);
}

// 将解码后的地图交给版本缓存，返回缓存最终持有的实例。
OSDMapRef OSDService::_add_map(OSDMap *o)
{
  epoch_t e = o->get_epoch();

  // 启用去重时选取缓存中的候选图以共享相同内容。
  if (cct->_conf->osd_map_dedup) {
    // Dedup against an existing map at a nearby epoch
    OSDMapRef for_dedup = map_cache.lower_bound(e);
    if (for_dedup) {
      OSDMap::dedup(for_dedup.get(), o);
    }
  }
  bool existed;
  OSDMapRef l = map_cache.add(e, o, &existed);
  // 同版已存在时销毁本次传入的冗余对象。
  if (existed) {
    delete o;
  }
  return l;
}

// 在缓存锁内查找指定地图，允许调用者处理历史版本缺失。
OSDMapRef OSDService::try_get_map(epoch_t epoch)
{
  std::lock_guard l(map_cache_lock);
  OSDMapRef retval = map_cache.lookup(epoch);
  // 命中时直接返回共享引用，避免再次读盘解码。
  if (retval) {
    dout(30) << "get_map " << epoch << " -cached" << dendl;
    logger->inc(l_osd_map_cache_hit);
    return retval;
  }
  {
    logger->inc(l_osd_map_cache_miss);
    epoch_t lb = map_cache.cached_key_lower_bound();
    if (epoch < lb) {
      dout(30) << "get_map " << epoch << " - miss, below lower bound" << dendl;
      logger->inc(l_osd_map_cache_miss_low);
      logger->inc(l_osd_map_cache_miss_low_avg, lb - epoch);
    }
  }

  OSDMap *map = new OSDMap;
  // 零版使用空图，正版本必须取得非空的完整编码。
  if (epoch > 0) {
    dout(20) << "get_map " << epoch << " - loading and decoding " << map << dendl;
    bufferlist bl;
    // 读取失败或空对象均释放临时实例并返回空引用。
    if (!_get_map_bl(epoch, bl) || bl.length() == 0) {
      derr << "failed to load OSD map for epoch " << epoch << ", got " << bl.length() << " bytes" << dendl;
      delete map;
      return OSDMapRef();
    }
    map->decode(bl);
  } else {
    dout(20) << "get_map " << epoch << " - return initial " << map << dendl;
  }
  // 将新图纳入去重和缓存流程，后续读者可直接复用。
  return _add_map(map);
}

// ops


// 未提供版本和子操作结果时使用空值构造错误回复。
void OSDService::reply_op_error(OpRequestRef op, int err)
{
  reply_op_error(op, err, eversion_t(), 0, {});
}

// 按原客户端请求的应答选项携带错误、版本和子操作结果。
void OSDService::reply_op_error(OpRequestRef op, int err, eversion_t v,
                                version_t uv,
				vector<pg_log_op_return_item_t> op_returns)
{
  auto m = op->get_req<MOSDOp>();
  ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);
  int flags;
  // 仅继承确认与落盘应答位，回复中的地图版本取服务当前图。
  flags = m->get_flags() & (CEPH_OSD_FLAG_ACK|CEPH_OSD_FLAG_ONDISK);

  MOSDOpReply *reply = new MOSDOpReply(m, err, osdmap->get_epoch(), flags,
				       !m->has_flag(CEPH_OSD_FLAG_RETURNVEC));
  reply->set_reply_versions(v, uv);
  reply->set_op_returns(op_returns);
  // 通过原连接移交回复，发送调用不等待客户端确认。
  m->get_connection()->send_message(reply);
}

void OSDService::handle_misdirected_op(PG *pg, OpRequestRef op)
{
  if (!cct->_conf->osd_debug_misdirected_ops) {
    return;
  }

  auto m = op->get_req<MOSDOp>();
  ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);

  ceph_assert(m->get_map_epoch() >= pg->get_history().same_primary_since);

  if (pg->is_ec_pg()) {
    /**
       * OSD recomputes op target based on current OSDMap. With an EC pg, we
       * can get this result:
       * 1) client at map 512 sends an op to osd 3, pg_t 3.9 based on mapping
       *    [CRUSH_ITEM_NONE, 2, 3]/3
       * 2) OSD 3 at map 513 remaps op to osd 3, spg_t 3.9s0 based on mapping
       *    [3, 2, 3]/3
       * 3) PG 3.9s0 dequeues the op at epoch 512 and notices that it isn't primary
       *    -- misdirected op
       * 4) client resends and this time PG 3.9s0 having caught up to 513 gets
       *    it and fulfils it
       *
       * We can't compute the op target based on the sending map epoch due to
       * splitting.  The simplest thing is to detect such cases here and drop
       * them without an error (the client will resend anyway).
       */
    ceph_assert(m->get_map_epoch() <= superblock.get_newest_map());
    OSDMapRef opmap = try_get_map(m->get_map_epoch());
    if (!opmap) {
      dout(7) << __func__ << ": " << *pg << " no longer have map for "
	      << m->get_map_epoch() << ", dropping" << dendl;
      return;
    }
    pg_t _pgid = m->get_raw_pg();
    spg_t pgid;
    if ((m->get_flags() & CEPH_OSD_FLAG_PGOP) == 0)
      _pgid = opmap->raw_pg_to_pg(_pgid);
    if (opmap->get_primary_shard(_pgid, &pgid) &&
	pgid.shard != pg->pg_id.shard) {
      dout(7) << __func__ << ": " << *pg << " primary changed since "
	      << m->get_map_epoch() << ", dropping" << dendl;
      return;
    }
  }

  dout(7) << *pg << " misdirected op in " << m->get_map_epoch() << dendl;
  clog->warn() << m->get_source_inst() << " misdirected " << m->get_reqid()
	       << " pg " << m->get_raw_pg()
	       << " to osd." << whoami
	       << " not " << pg->get_acting()
	       << " in e" << m->get_map_epoch() << "/" << osdmap->get_epoch();
}

// 将新后台工作按正常顺序移交宿主分片队列。
void OSDService::enqueue_back(OpSchedulerItem&& qi)
{
  osd->op_shardedwq.queue(std::move(qi));
}

// 让 PG 重试项进入前插路径，必要时还会调整槽内已出队工作。
void OSDService::enqueue_front(OpSchedulerItem&& qi)
{
  osd->op_shardedwq.queue_front(std::move(qi));
}

// 从工作队列取得调度器采用的单次输入输出成本。
double OSDService::get_cost_per_io() const
{
  return osd->op_shardedwq.get_cost_per_io();
}

// 把带线程池句柄的恢复回调包装成按 PG 调度的工作。
void OSDService::queue_recovery_context(
  PG *pg,
  GenContext<ThreadPool::TPHandle&> *c,
  uint64_t cost,
  int priority)
{
  epoch_t e = get_osdmap_epoch();

  uint64_t cost_for_queue = [this, cost] {
    // 时钟调度器使用调用者估算的成本，旧加权队列采用配置常量。
    if (op_queue_type_t::mClockScheduler == osd->osd_op_queue_type()) {
      return cost;
    } else {
      /* We retain this legacy behavior for WeightedPriorityQueue. It seems to
       * require very large costs for several messages in order to do any
       * meaningful amount of throttling.  This branch should be removed after
       * Reef.
       */
      return cct->_conf->osd_recovery_cost;
    }
  }();

  // PGRecoveryContext 独占回调，运行时交给 complete，未运行就被丢弃时直接销毁。
  enqueue_back(
    OpSchedulerItem(
      unique_ptr<OpSchedulerItem::OpQueueable>(
	new PGRecoveryContext(pg->get_pgid(), c, e, priority)),
      cost_for_queue,
      cct->_conf->osd_recovery_priority,
      ceph_clock_now(),
      0,
      e));
}

// 将快照裁剪作为绑定当前 PG 版本的后台工作排队。
void OSDService::queue_for_snap_trim(PG *pg, uint64_t cost_per_object)
{
  dout(10) << "queueing " << *pg << " for snaptrim" << dendl;
  uint64_t cost_for_queue = [this, cost_per_object] {
    // 仅配置名为 mclock_scheduler 时按单对象成本乘并发上限估算，这里不查实际队列类型。
    if (cct->_conf->osd_op_queue == "mclock_scheduler") {
      /* The cost calculation is valid for most snap trim iterations except
       * for the following cases:
       * 1) The penultimate iteration which may return 1 object to trim, in
       *    which case the cost will be off by a factor equivalent to the
       *    average object size, and,
       * 2) The final iteration which returns -ENOENT and performs clean-ups.
       */
      return cost_per_object * cct->_conf->osd_pg_max_concurrent_snap_trims;
    } else {
      return cct->_conf->osd_snap_trim_cost;
    }
  }();

  // 同一 PG 版本同时写入裁剪工作和外层调度项。
  enqueue_back(
    OpSchedulerItem(
      unique_ptr<OpSchedulerItem::OpQueueable>(
	new PGSnapTrim(pg->get_pgid(), pg->get_osdmap_epoch())),
      cost_for_queue,
      cct->_conf->osd_snap_trim_priority,
      ceph_clock_now(),
      0,
      pg->get_osdmap_epoch()));
}

// 携带本次清理活动标识和原优先级，按 PG 版本创建具体清理事件。
template <class MSG_TYPE>
void OSDService::queue_scrub_event_msg(PG* pg,
				       Scrub::scrub_prio_t with_priority,
				       unsigned int qu_priority,
				       Scrub::act_token_t act_token,
				       uint64_t cost)
{
  const auto epoch = pg->get_osdmap_epoch();
  auto msg = new MSG_TYPE(pg->get_pgid(), epoch, act_token);
  dout(15) << "queue a scrub event (" << *msg << ") for " << *pg
           << ". Epoch: " << epoch << " token: " << act_token << dendl;
  // 由 PG 选择重排优先级，工作项接管事件对象。
  enqueue_back(OpSchedulerItem(
    unique_ptr<OpSchedulerItem::OpQueueable>(msg), cost,
    pg->scrub_requeue_priority(with_priority, qu_priority), ceph_clock_now(), 0, epoch));
}

// 不需要活动标识的清理事件只绑定目标 PG 和版本。
template <class MSG_TYPE>
void OSDService::queue_scrub_event_msg(PG* pg,
                                       Scrub::scrub_prio_t with_priority,
				        uint64_t cost)
{
  const auto epoch = pg->get_osdmap_epoch();
  auto msg = new MSG_TYPE(pg->get_pgid(), epoch);
  dout(15) << "queue a scrub event (" << *msg << ") for " << *pg << ". Epoch: " << epoch << dendl;
  // 将调用方提供的成本与 PG 计算的优先级一起提交。
  enqueue_back(OpSchedulerItem(
    unique_ptr<OpSchedulerItem::OpQueueable>(msg), cost,
    pg->scrub_requeue_priority(with_priority), ceph_clock_now(), 0, epoch));
}

// 副本清理重排沿用活动标识，成本取统一事件配置。
template <class MSG_TYPE>
void OSDService::queue_scrub_event_msg_default_cost(PG* pg,
		                                     Scrub::scrub_prio_t with_priority,
						     unsigned int qu_priority,
						     Scrub::act_token_t act_token)
{
  uint64_t cost = cct->_conf->osd_scrub_event_cost;
  queue_scrub_event_msg<MSG_TYPE>(pg, with_priority, qu_priority, act_token, cost);
}

// 为无需单独估算成本的清理事件补上默认成本。
template <class MSG_TYPE>
void OSDService::queue_scrub_event_msg_default_cost(PG* pg,
		                                     Scrub::scrub_prio_t with_priority)
{
  uint64_t cost = cct->_conf->osd_scrub_event_cost;
  queue_scrub_event_msg<MSG_TYPE>(pg, with_priority, cost);
}

// 将启动清理的请求按 PG 选择的优先级排队。
void OSDService::queue_for_scrub(PG* pg, Scrub::scrub_prio_t with_priority)
{
  queue_scrub_event_msg_default_cost<PGScrub>(pg, with_priority);
}

// 副本清理使用传入的工作量估计并携带活动标识。
void OSDService::queue_for_rep_scrub(PG* pg,
				     Scrub::scrub_prio_t with_priority,
				     unsigned int qu_priority,
				     Scrub::act_token_t act_token,
				     uint64_t cost)
{
  queue_scrub_event_msg<PGRepScrub>(pg, with_priority, qu_priority, act_token, cost);
}

// 重新调度副本清理时保留原队列优先级和活动标识。
void OSDService::queue_for_rep_scrub_resched(PG* pg,
					     Scrub::scrub_prio_t with_priority,
					     unsigned int qu_priority,
					     Scrub::act_token_t act_token)
{
  // Resulting scrub event: 'SchedReplica'
  queue_scrub_event_msg_default_cost<PGRepScrubResched>(pg, with_priority, qu_priority,
					                act_token);
}

// 用默认事件成本重新唤起清理流程。
void OSDService::queue_for_scrub_resched(PG* pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'InternalSchedScrub'
  queue_scrub_event_msg_default_cost<PGScrubResched>(pg, with_priority);
}

// 将推送进度变化交给清理状态机重新判断。
void OSDService::queue_scrub_pushes_update(PG* pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'ActivePushesUpd'
  queue_scrub_event_msg_default_cost<PGScrubPushesUpdate>(pg, with_priority);
}

// 区块可用时把预计清理成本随事件交给调度器。
void OSDService::queue_scrub_chunk_free(PG* pg, Scrub::scrub_prio_t with_priority, uint64_t cost)
{
  // Resulting scrub event: 'SelectedChunkFree'
  queue_scrub_event_msg<PGScrubChunkIsFree>(pg, with_priority, cost);
}

// 区块忙时只排入状态通知，使用默认事件成本。
void OSDService::queue_scrub_chunk_busy(PG* pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'ChunkIsBusy'
  queue_scrub_event_msg_default_cost<PGScrubChunkIsBusy>(pg, with_priority);
}

// 写入应用进度变化后排队重查清理条件。
void OSDService::queue_scrub_applied_update(PG* pg, Scrub::scrub_prio_t with_priority)
{
  queue_scrub_event_msg_default_cost<PGScrubAppliedUpdate>(pg, with_priority);
}

// 通过分片工作队列通知清理流程阻塞已解除。
void OSDService::queue_scrub_unblocking(PG* pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'Unblocked'
  queue_scrub_event_msg_default_cost<PGScrubUnblocked>(pg, with_priority);
}

// 摘要更新后让清理状态机在 PG 执行路径继续推进。
void OSDService::queue_scrub_digest_update(PG* pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'DigestUpdate'
  queue_scrub_event_msg_default_cost<PGScrubDigestUpdate>(pg, with_priority);
}

// 收到副本清理图后排队通知主侧继续比较。
void OSDService::queue_scrub_got_repl_maps(PG* pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'GotReplicas'
  queue_scrub_event_msg_default_cost<PGScrubGotReplMaps>(pg, with_priority);
}

// 将副本推送相关事件交回所属 PG 串行执行。
void OSDService::queue_scrub_replica_pushes(PG *pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'ReplicaPushesUpd'
  queue_scrub_event_msg_default_cost<PGScrubReplicaPushes>(pg, with_priority);
}

// 清理结束通知固定使用高优先级，以便及时执行收尾。
void OSDService::queue_scrub_is_finished(PG *pg)
{
  // Resulting scrub event: 'ScrubFinished'
  queue_scrub_event_msg_default_cost<PGScrubScrubFinished>(pg, Scrub::scrub_prio_t::high_priority);
}

// 将下一块的选择延后到调度器再次授予执行机会。
void OSDService::queue_scrub_next_chunk(PG *pg, Scrub::scrub_prio_t with_priority)
{
  // Resulting scrub event: 'NextChunk'
  queue_scrub_event_msg_default_cost<PGScrubGetNextChunk>(pg, with_priority);
}

// 将一批 PG 删除工作绑定到指定版本并按删除优先级调度。
void OSDService::queue_for_pg_delete(spg_t pgid, epoch_t e, int64_t num_objects)
{
  dout(10) << __func__ << " on " << pgid << " e " << e  << dendl;
  uint64_t cost_for_queue = [this, num_objects] {
    // 时钟调度按对象数计费，其他策略每批只计一次配置成本。
    if (op_queue_type_t::mClockScheduler == osd->osd_op_queue_type()) {
      return num_objects * cct->_conf->osd_pg_delete_cost;
    } else {
      return cct->_conf->osd_pg_delete_cost;
    }
  }();
  enqueue_back(
    OpSchedulerItem(
      unique_ptr<OpSchedulerItem::OpQueueable>(
	new PGDelete(pgid, e)),
      cost_for_queue,
      cct->_conf->osd_pg_delete_priority,
      ceph_clock_now(),
      0,
      e));
}

// 由宿主核对合并依赖并撤销旧布局下的分裂占位。
bool OSDService::try_finish_pg_delete(PG *pg, unsigned old_pg_num)
{
  return osd->try_finish_pg_delete(pg, old_pg_num);
}

// ---

// 在合并锁内更新来源版本，随即尝试与目标配对上报。
void OSDService::set_ready_to_merge_source(PG *pg, eversion_t version)
{
  std::lock_guard l(merge_lock);
  dout(10) << __func__ << " " << pg->pg_id << dendl;
  ready_to_merge_source[pg->pg_id.pgid] = version;
  ceph_assert(not_ready_to_merge_source.count(pg->pg_id.pgid) == 0);
  _send_ready_to_merge();
}

// 保存目标版本及最近启动和清洁版本，供合并就绪消息携带。
void OSDService::set_ready_to_merge_target(PG *pg,
					   eversion_t version,
					   epoch_t last_epoch_started,
					   epoch_t last_epoch_clean)
{
  std::lock_guard l(merge_lock);
  dout(10) << __func__ << " " << pg->pg_id << dendl;
  ready_to_merge_target.insert(make_pair(pg->pg_id.pgid,
					 make_tuple(version,
						    last_epoch_started,
						    last_epoch_clean)));
  ceph_assert(not_ready_to_merge_target.count(pg->pg_id.pgid) == 0);
  _send_ready_to_merge();
}

// 标记来源尚未就绪并立即尝试发送否定报告。
void OSDService::set_not_ready_to_merge_source(pg_t source)
{
  std::lock_guard l(merge_lock);
  dout(10) << __func__ << " " << source << dendl;
  not_ready_to_merge_source.insert(source);
  ceph_assert(ready_to_merge_source.count(source) == 0);
  _send_ready_to_merge();
}

// 记录未就绪目标对应的来源，监视器按来源识别本轮合并。
void OSDService::set_not_ready_to_merge_target(pg_t target, pg_t source)
{
  std::lock_guard l(merge_lock);
  dout(10) << __func__ << " " << target << " source " << source << dendl;
  not_ready_to_merge_target[target] = source;
  ceph_assert(ready_to_merge_target.count(target) == 0);
  _send_ready_to_merge();
}

// 在共同的合并锁下重新评估尚未发送的报告。
void OSDService::send_ready_to_merge()
{
  std::lock_guard l(merge_lock);
  _send_ready_to_merge();
}

// 优先上报未就绪状态，双方都就绪才发送带版本的肯定报告。
void OSDService::_send_ready_to_merge()
{
  dout(20) << __func__
	   << " ready_to_merge_source " << ready_to_merge_source
    	   << " not_ready_to_merge_source " << not_ready_to_merge_source
	   << " ready_to_merge_target " << ready_to_merge_target
    	   << " not_ready_to_merge_target " << not_ready_to_merge_target
	   << " sent_ready_to_merge_source " << sent_ready_to_merge_source
	   << dendl;
  for (auto src : not_ready_to_merge_source) {
    // 按来源去重，发送否定报告后也要登记防止重复发送。
    if (sent_ready_to_merge_source.count(src) == 0) {
      monc->send_mon_message(new MOSDPGReadyToMerge(
			       src,
			       {}, {}, 0, 0,
			       false,
			       osdmap->get_epoch()));
      sent_ready_to_merge_source.insert(src);
    }
  }
  // 目标未就绪也转换为对应来源的否定报告。
  for (auto p : not_ready_to_merge_target) {
    if (sent_ready_to_merge_source.count(p.second) == 0) {
      monc->send_mon_message(new MOSDPGReadyToMerge(
			       p.second,
			       {}, {}, 0, 0,
			       false,
			       osdmap->get_epoch()));
      sent_ready_to_merge_source.insert(p.second);
    }
  }
  for (auto src : ready_to_merge_source) {
    // 任一侧有否定记录时禁止再报就绪。
    if (not_ready_to_merge_source.count(src.first) ||
	not_ready_to_merge_target.count(src.first.get_parent())) {
      continue;
    }
    // 按来源的父项寻找目标，双方记录齐全且尚未发送才上报。
    auto p = ready_to_merge_target.find(src.first.get_parent());
    if (p != ready_to_merge_target.end() &&
	sent_ready_to_merge_source.count(src.first) == 0) {
      monc->send_mon_message(new MOSDPGReadyToMerge(
			       src.first,           // source pgid
			       src.second,          // src version
			       std::get<0>(p->second), // target version
			       std::get<1>(p->second), // PG's last_epoch_started
			       std::get<2>(p->second), // PG's last_epoch_clean
			       true,
			       osdmap->get_epoch()));
      sent_ready_to_merge_source.insert(src.first);
    }
  }
}

// 同时清除该 PG 的正反状态及以它为来源的去重记录。
void OSDService::clear_ready_to_merge(PG *pg)
{
  std::lock_guard l(merge_lock);
  dout(10) << __func__ << " " << pg->pg_id << dendl;
  ready_to_merge_source.erase(pg->pg_id.pgid);
  ready_to_merge_target.erase(pg->pg_id.pgid);
  not_ready_to_merge_source.erase(pg->pg_id.pgid);
  not_ready_to_merge_target.erase(pg->pg_id.pgid);
  sent_ready_to_merge_source.erase(pg->pg_id.pgid);
}

// 仅清空发送历史，保留双方状态供监视器重连后重报。
void OSDService::clear_sent_ready_to_merge()
{
  std::lock_guard l(merge_lock);
  sent_ready_to_merge_source.clear();
}

// 新图已移除的来源不再需要保留发送记录。
void OSDService::prune_sent_ready_to_merge(const OSDMapRef& osdmap)
{
  std::lock_guard l(merge_lock);
  auto i = sent_ready_to_merge_source.begin();
  while (i != sent_ready_to_merge_source.end()) {
    if (!osdmap->pg_exists(*i)) {
      dout(10) << __func__ << " " << *i << dendl;
      i = sent_ready_to_merge_source.erase(i);
    } else {
      dout(20) << __func__ << " exist " << *i << dendl;
      ++i;
    }
  }
}

// ---

// 迁移目标必须已知，按 PG 保存目标后发送迁移完成通知。
void OSDService::send_pg_migrated_pool(std::optional<int64_t> migration_target, pg_t pgid)
{
  ceph_assert(migration_target.has_value());
  std::lock_guard l(pg_migrated_pool_lock);
  dout(20) << __func__ << " " << pgid << dendl;
  // Remember it until the osdmap shows the PG has stopped migrating, so it
  // can be resent on a new mon session.
  pg_migrated_pool[pgid] = *migration_target;
  monc->send_mon_message(new MOSDPGMigratedPool(get_osdmap_epoch(),
						*migration_target,
						pgid));
}

// 用当前地图版本重发仍在跟踪的迁移通知。
void OSDService::send_pg_migrated_pool()
{
  std::lock_guard l(pg_migrated_pool_lock);
  epoch_t epoch = get_osdmap_epoch();
  for (const auto& [pgid, migration_target] : pg_migrated_pool) {
    dout(20) << __func__ << " resending " << pgid << dendl;
    monc->send_mon_message(new MOSDPGMigratedPool(epoch,
						  migration_target,
						  pgid));
  }
}

// 在迁移锁内按新图检查每个待重发目标。
void OSDService::prune_pg_migrated_pool()
{
  std::lock_guard l(pg_migrated_pool_lock);
  auto o = get_osdmap();
  auto i = pg_migrated_pool.begin();
  while (i != pg_migrated_pool.end()) {
    auto p = o->get_pg_pool(i->first.pool());
    // 池消失、迁移结束或目标改变时撤销旧通知。
    if (!p || !p->is_pg_migrating(i->first) ||
	p->migration_target != i->second) {
      dout(20) << __func__ << " pruning " << i->first << dendl;
      i = pg_migrated_pool.erase(i);
    } else {
      ++i;
    }
  }
}

// ---

// 将限流队首和分配到的推送名额一起封装为恢复工作。
void OSDService::_queue_for_recovery(
  pg_awaiting_throttle_t p,
  uint64_t reserved_pushes)
{
  ceph_assert(ceph_mutex_is_locked_by_me(recovery_lock));

  uint64_t cost_for_queue = [this, &reserved_pushes, &p] {
    if (op_queue_type_t::mClockScheduler == osd->osd_op_queue_type()) {
      // 时钟调度按单对象成本乘预留数量计费，旧队列使用固定恢复成本。
      return p.cost_per_object * reserved_pushes;
    } else {
      /* We retain this legacy behavior for WeightedPriorityQueue. It seems to
       * require very large costs for several messages in order to do any
       * meaningful amount of throttling.  This branch should be removed after
       * Reef.
       */
      return cct->_conf->osd_recovery_cost;
    }
  }();

  // PGRecovery 保留原版本和优先级供重排，外层调度项另用统一的恢复优先级。
  enqueue_back(
    OpSchedulerItem(
      unique_ptr<OpSchedulerItem::OpQueueable>(
	new PGRecovery(
	  p.pg->get_pgid(),
	  p.epoch_queued,
          reserved_pushes,
	  p.priority)),
      cost_for_queue,
      cct->_conf->osd_recovery_priority,
      ceph_clock_now(),
      0,
      p.epoch_queued));
}

// ====================================================================
// OSD

#undef dout_prefix
#define dout_prefix *_dout

// Commands shared between OSD's console and admin console:
namespace ceph::osd_cmds {

int heap(CephContext& cct,
         const cmdmap_t& cmdmap,
         std::ostream& outos,
         std::ostream& erros);

} // namespace ceph::osd_cmds

// 将超级块的两份编码更新并入调用者事务，由调用方决定何时提交。
void OSD::write_superblock(CephContext* cct, OSDSuperblock& sb, ObjectStore::Transaction& t)
{
  dout(10) << "write_superblock " << sb << dendl;

  //hack: at minimum it's using the baseline feature set
  // 写回前补足基础格式标志，使已有记录具备最低兼容声明。
  if (!sb.compat_features.incompat.contains(CEPH_OSD_FEATURE_INCOMPAT_BASE))
    sb.compat_features.incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BASE);

  bufferlist bl;
  encode(sb, bl);
  // 先截断旧对象以免短编码留下尾部，再用同一编码更新键值副本。
  t.truncate(coll_t::meta(), OSD_SUPERBLOCK_GOBJECT, 0);
  t.write(coll_t::meta(), OSD_SUPERBLOCK_GOBJECT, 0, bl.length(), bl);
  std::map<std::string, ceph::buffer::list> attrs;
  attrs.emplace(OSD_SUPERBLOCK_OMAP_KEY, bl);
  t.omap_setkeys(coll_t::meta(), OSD_SUPERBLOCK_GOBJECT, attrs);
}

// 初始化对象存储并核对已有身份，成功挂载后所有返回路径都要卸载。
int OSD::mkfs(CephContext *cct,
	      std::unique_ptr<ObjectStore> store,
	      uuid_d fsid,
	      int whoami,
	      string osdspec_affinity)
{
  int ret;

  OSDSuperblock sb;
  bufferlist sbbl;
  // if we are fed a uuid for this osd, use it.
  // 先指定本地存储标识，集群标识另存于超级块。
  store->set_fsid(cct->_conf->osd_uuid);

  ret = store->mkfs();
  // 后端初始化失败直接返回，尚未进入挂载阶段。
  if (ret) {
    derr << "OSD::mkfs: ObjectStore::mkfs failed with error "
         << cpp_strerror(ret) << dendl;
    return ret;
  }

  store->set_cache_shards(1);  // doesn't matter for mkfs!

  // 挂载后才能判断元数据集合是否已经存在。
  ret = store->mount();
  if (ret) {
    derr << "OSD::mkfs: couldn't mount ObjectStore: error "
         << cpp_strerror(ret) << dendl;
    return ret;
  }

  // 作用域退出时统一卸载，覆盖身份不符和写入失败等早退路径。
  auto umount_store = make_scope_guard([&] {
    store->umount();
  });

  ObjectStore::CollectionHandle ch =
    store->open_collection(coll_t::meta());
  // 已存在的集合必须读出原超级块，不能按新盘覆盖。
  if (ch) {
    ret = store->read(ch, OSD_SUPERBLOCK_GOBJECT, 0, 0, sbbl);
    if (ret < 0) {
      derr << "OSD::mkfs: have meta collection but no superblock" << dendl;
      return ret;
    }
    /* if we already have superblock, check content of superblock */
    dout(0) << " have superblock" << dendl;
    auto p = sbbl.cbegin();
    decode(sb, p);
    // 逐项核对本机编号与集群标识，任一不符均拒绝复用。
    if (whoami != sb.whoami) {
      derr << "provided osd id " << whoami << " != superblock's " << sb.whoami
	   << dendl;
      return -EINVAL;
    }
    if (fsid != sb.cluster_fsid) {
      derr << "provided cluster fsid " << fsid
	   << " != superblock's " << sb.cluster_fsid << dendl;
      return -EINVAL;
    }
  } else {
    // create superblock
    // 首次创建时将集群、本地存储及节点编号绑定到初始格式。
    sb.cluster_fsid = fsid;
    sb.osd_fsid = store->get_fsid();
    sb.whoami = whoami;
    sb.compat_features = get_osd_initial_compat_set();
    ObjectStore::CollectionHandle ch = store->create_new_collection(
      coll_t::meta());
    ObjectStore::Transaction t;
    // 将元数据集合与首份超级块放入同一事务。
    t.create_collection(coll_t::meta(), 0);
    write_superblock(cct, sb, t);
    ret = store->queue_transaction(ch, std::move(t));
    // 排队失败直接返回存储错误，成功才刷新集合。
    if (ret) {
      derr << "OSD::mkfs: error while writing OSD_SUPERBLOCK_GOBJECT: "
	   << "queue_transaction returned " << cpp_strerror(ret) << dendl;
      return ret;
    }
    ch->flush();
  }

  // 最后写入启动时可单独读取的身份元数据。
  ret = write_meta(cct, store.get(), sb.cluster_fsid, sb.osd_fsid, whoami, osdspec_affinity);
  if (ret) {
    derr << "OSD::mkfs: failed to write fsid file: error "
         << cpp_strerror(ret) << dendl;
  }
  return ret;
}

tl::expected<std::string, int>
OSD::run_osd_bench(CephContext *cct,
                   ObjectStore *store)
{
  // Bench test details:
  //  1. Prefill 100 4 MiB objects with blocksize 4 KiB
  //  2. Write to random offsets within a randomly selected object
  //     prefilled above with block size 4 KiB.
  //  3. Repeat step 2 until writing the count of Bytes.
  constexpr int64_t count = 12288000; // Count of bytes to write
  constexpr int64_t bsize = 4096;     // Block size
  constexpr int64_t osize = 4194304;  // Object size
  constexpr int64_t onum = 100;       // Count of objects to write

  ObjectStore::CollectionHandle ch =
    store->open_collection(coll_t::meta());

  OSDBenchTest osd_bench{cct, store, ch, count, bsize, osize, onum};

  int ret = osd_bench.run_test();
  if (ret != 0) {
    return tl::unexpected(ret);
  }

  // Format the result in json format
  std::string result;
  auto f = Formatter::create_unique("json");
  if (f) {
    bufferlist out;
    f->open_object_section("osd_bench_results");
    f->dump_int("status", ret);
    f->dump_int("bytes_written", count);
    f->dump_int("blocksize", bsize);
    f->dump_float("prefill_time", osd_bench.get_prefill_time());
    f->dump_float("elapsed_sec", osd_bench.get_elapsed_time());
    f->dump_float("bytes_per_sec", osd_bench.get_bandwidth_rate());
    f->dump_float("iops", osd_bench.get_iops_rate());
    f->dump_int("is_rotational", store->is_rotational() ? 1 : 0);
    f->close_section();
    f->flush(out);
    result = std::string(out.c_str(), out.length());
  } else {
    return tl::unexpected(-1);
  }

  return result;
}

// 依次写入存储身份与创建信息，任一步失败都不继续写就绪标志。
int OSD::write_meta(CephContext *cct, ObjectStore *store, uuid_d& cluster_fsid, uuid_d& osd_fsid, int whoami, string& osdspec_affinity)
{
  char val[80];
  int r;

  // 先记录磁盘格式标识和节点编号，便于挂载前识别。
  snprintf(val, sizeof(val), "%s", CEPH_OSD_ONDISK_MAGIC);
  r = store->write_meta("magic", val);
  if (r < 0)
    return r;

  snprintf(val, sizeof(val), "%d", whoami);
  r = store->write_meta("whoami", val);
  if (r < 0)
    return r;

  // 集群标识按文本保存，与后端自身的存储标识区分。
  cluster_fsid.print(val);
  r = store->write_meta("ceph_fsid", val);
  if (r < 0)
    return r;

  string key = cct->_conf.get_val<string>("key");
  // 优先使用直接提供的配置值，未设置时再考虑文件来源。
  if (key.size()) {
    r = store->write_meta("osd_key", key);
    if (r < 0)
      return r;
  } else {
    string keyfile = cct->_conf.get_val<string>("keyfile");
    if (!keyfile.empty()) {
      bufferlist keybl;
      string err;
      // 文件读取失败原样返回错误，避免写入不完整内容。
      r = keybl.read_file(keyfile.c_str(), &err);
      if (r < 0) {
	derr << __func__ << " failed to read keyfile " << keyfile << ": "
	     << err << ": " << cpp_strerror(r) << dendl;
	return r;
      }
      r = store->write_meta("osd_key", keybl.to_str());
      if (r < 0)
	return r;
    }
  }
  // 仅在指定了归属时保存对应元数据。
  if (!osdspec_affinity.empty()) {
    r = store->write_meta("osdspec_affinity", osdspec_affinity.c_str());
    if (r < 0)
      return r;
  }

  // 保存创建时版本和协调世界时，最后才标记就绪。
  r = store->write_meta("ceph_version_when_created", pretty_version_to_str());
  if (r < 0)
    return r;

  ostringstream created_at;
  utime_t now = ceph_clock_now();
  now.gmtime(created_at);
  r = store->write_meta("created_at", created_at.str());
  if (r < 0)
    return r;

  r = store->write_meta("ready", "ready");
  if (r < 0)
    return r;

  return 0;
}

// 读取启动所需的轻量元数据，区分必需的集群身份和可缺省的旧字段。
int OSD::peek_meta(ObjectStore *store,
		   std::string *magic,
		   uuid_d *cluster_fsid,
		   uuid_d *osd_fsid,
		   int *whoami,
		   ceph_release_t *require_osd_release)
{
  string val;

  // 格式、节点编号和集群标识读取失败都向上传递。
  int r = store->read_meta("magic", &val);
  if (r < 0)
    return r;
  *magic = val;

  r = store->read_meta("whoami", &val);
  if (r < 0)
    return r;
  *whoami = atoi(val.c_str());

  r = store->read_meta("ceph_fsid", &val);
  if (r < 0)
    return r;
  // 读到文本但无法解析成集群标识时返回参数错误。
  r = cluster_fsid->parse(val.c_str());
  if (!r)
    return -EINVAL;

  r = store->read_meta("fsid", &val);
  // 本地标识读取失败时用空标识兼容旧记录，存在但格式错误仍拒绝。
  if (r < 0) {
    *osd_fsid = uuid_d();
  } else {
    r = osd_fsid->parse(val.c_str());
    if (!r)
      return -EINVAL;
  }

  r = store->read_meta("require_osd_release", &val);
  // 只在读到发行版记录时更新调用者输出。
  if (r >= 0) {
    *require_osd_release = ceph_release_from_name(val);
  }

  return 0;
}


#undef dout_prefix
#define dout_prefix _prefix(_dout, whoami, get_osdmap_epoch())

// cons/des

// 建立通信入口、分片线程池与服务对象，实际接收消息要等初始化注册。
OSD::OSD(CephContext *cct_,
	 std::unique_ptr<ObjectStore> store_,
	 int id,
	 Messenger *internal_messenger,
	 Messenger *external_messenger,
	 Messenger *hb_client_front,
	 Messenger *hb_client_back,
	 Messenger *hb_front_serverm,
	 Messenger *hb_back_serverm,
	 Messenger *osdc_messenger,
	 MonClient *mc,
	 const std::string &dev, const std::string &jdev,
	 ceph::async::io_context_pool& poolctx) :
  Dispatcher(cct_),
  // 两组周期任务分别依赖全局锁和独立定时器锁。
  tick_timer(cct, osd_lock),
  tick_timer_without_osd_lock(cct, tick_timer_lock),
  gss_ktfile_client(cct->_conf.get_val<std::string>("gss_ktab_client_file")),
  // 副本通信、客户端请求和内部对象客户端各自绑定信使。
  cluster_messenger(internal_messenger),
  client_messenger(external_messenger),
  objecter_messenger(osdc_messenger),
  monc(mc),
  mgrc(cct_, client_messenger, &mc->monmap),
  logger(create_logger()),
  recoverystate_perf(create_recoverystate_perf()),
  // 接管存储所有权，后续按介质类型选择分片和并发默认值。
  store(std::move(store_)),
  log_client(cct, client_messenger, &mc->monmap, LogClient::NO_FLAGS),
  clog(log_client.create_channel()),
  whoami(id),
  dev_path(dev), journal_path(jdev),
  store_is_rotational(store->is_rotational()),
  trace_endpoint("0.0.0.0", 0, "osd"),
  asok_hook(nullptr),
  // 缓存允许落后的倍数，用于收图时限制最慢 PG 与当前图的距离。
  m_osd_pg_epoch_max_lag_factor(cct->_conf.get_val<double>(
				  "osd_pg_epoch_max_lag_factor")),
  osd_compat(get_osd_compat_set()),
  // 线程池同时接收总线程数和分片数，一个分片可以有多个工作线程。
  osd_op_tp(cct, "OSD::osd_op_tp", "tp_osd_tp",
	    get_num_op_threads(), get_num_op_shards()),
  // 首轮心跳需建立对端列表，前后网络各有收发信使。
  heartbeat_stop(false),
  heartbeat_need_update(true),
  hb_front_client_messenger(hb_client_front),
  hb_back_client_messenger(hb_client_back),
  hb_front_server_messenger(hb_front_serverm),
  hb_back_server_messenger(hb_back_serverm),
  daily_loadavg(0.0),
  heartbeat_thread(this),
  heartbeat_dispatcher(this),
  op_tracker(cct, cct->_conf->osd_enable_op_tracker,
                  cct->_conf->osd_num_op_tracker_shard),
  test_ops_hook(nullptr),
  // 工作队列绑定分片线程池，分别设置处理超时和强制退出超时。
  op_shardedwq(
    this,
    ceph::make_timespan(cct->_conf->osd_op_thread_timeout),
    ceph::make_timespan(cct->_conf->osd_op_thread_suicide_timeout),
    &osd_op_tp),
  // 尚未记录创建进度、存活上界或缺失的完整图区间。
  last_pg_create_epoch(0),
  boot_finisher(cct),
  up_thru_wanted(0),
  requested_full_first(0),
  requested_full_last(0),
  // 宿主资源就绪后再构造供 PG 共享的服务。
  service(this, poolctx)
{

  if (!gss_ktfile_client.empty()) {
    // Assert we can export environment variable
    /*
        The default client keytab is used, if it is present and readable,
        to automatically obtain initial credentials for GSSAPI client
        applications. The principal name of the first entry in the client
        keytab is used by default when obtaining initial credentials.
        1. The KRB5_CLIENT_KTNAME environment variable.
        2. The default_client_keytab_name profile variable in [libdefaults].
        3. The hardcoded default, DEFCKTNAME.
    */
    const int32_t set_result(setenv("KRB5_CLIENT_KTNAME",
                                    gss_ktfile_client.c_str(), 1));
    ceph_assert(set_result == 0);
  }

  // 监视器客户端通过外部信使接入，普通请求另由跟踪器管理。
  monc->set_messenger(client_messenger);
  op_tracker.set_complaint_and_threshold(cct->_conf->osd_op_complaint_time,
                                         cct->_conf->osd_op_log_threshold);
  op_tracker.set_history_size_and_duration(cct->_conf->osd_op_history_size,
                                           cct->_conf->osd_op_history_duration);
  op_tracker.set_history_slow_op_size_and_threshold(cct->_conf->osd_op_history_slow_op_size,
                                                    cct->_conf->osd_op_history_slow_op_threshold);
  ObjectCleanRegions::set_max_num_intervals(cct->_conf->osd_object_clean_region_max_num_intervals);
#ifdef WITH_BLKIN
  std::stringstream ss;
  ss << "osd." << whoami;
  trace_endpoint.copy_name(ss.str());
#endif

  // Determine scheduler type for this OSD
  // 先决定全机共用的队列类型，避免分片间采用不同的调度成本规则。
  auto get_op_queue_type = [this, &conf = cct->_conf]() {
    op_queue_type_t queue_type;
    if (auto type = conf.get_val<std::string>("osd_op_queue");
        type != "debug_random") {
      // 显式配置无法解析时终止构造，不能默默切换到其他策略。
      if (auto qt = get_op_queue_type_by_name(type); qt.has_value()) {
        queue_type = *qt;
      } else {
        // This should never happen
        dout(0) << "Invalid value passed for 'osd_op_queue': " << type << dendl;
        ceph_abort_msg("Unsupported op queue type");
      }
    } else {
      static const std::vector<op_queue_type_t> index_lookup = {
        op_queue_type_t::mClockScheduler,
        op_queue_type_t::WeightedPriorityQueue
      };
      std::mt19937 random_gen(std::random_device{}());
      auto which = random_gen() % index_lookup.size();
      queue_type = index_lookup[which];
    }
    return queue_type;
  };
  op_queue_type_t op_queue = get_op_queue_type();

  // Determine op queue cutoff
  // 选择调度器使用的优先级分界，所有分片沿用同一结果。
  auto get_op_queue_cut_off = [&conf = cct->_conf]() {
    if (conf.get_val<std::string>("osd_op_queue_cut_off") == "debug_random") {
      std::random_device rd;
      std::mt19937 random_gen(rd());
      return (random_gen() % 2 < 1) ? CEPH_MSG_PRIO_HIGH : CEPH_MSG_PRIO_LOW;
    } else if (conf.get_val<std::string>("osd_op_queue_cut_off") == "high") {
      return CEPH_MSG_PRIO_HIGH;
    } else {
      // default / catch-all is 'low'
      return CEPH_MSG_PRIO_LOW;
    }
  };
  unsigned op_queue_cut_off = get_op_queue_cut_off();

  // initialize shards
  num_shards = get_num_op_shards();
  // 每个调度分片各有一张槽位表，哈希到同一分片的多个 PG 共用调度器和回调队列。
  for (uint32_t i = 0; i < num_shards; i++) {
    OSDShard *one_shard = new OSDShard(
      i,
      cct,
      this,
      op_queue,
      op_queue_cut_off);
    shards.push_back(one_shard);
  }
}

// 释放逐个分配的分片，并在销毁计数器前撤销注册。
OSD::~OSD()
{
  while (!shards.empty()) {
    delete shards.back();
    shards.pop_back();
  }
  cct->get_perfcounters_collection()->remove(recoverystate_perf);
  cct->get_perfcounters_collection()->remove(logger);
  delete recoverystate_perf;
  delete logger;
}

// 对基准周期加入上下百分之五的随机扰动，分散各节点的周期工作。
double OSD::get_tick_interval() const
{
  // vary +/- 5% to avoid scrub scheduling livelocks
  constexpr auto delta = 0.05;
  return (OSD_TICK_INTERVAL *
	  ceph::util::generate_random_number(1.0 - delta, 1.0 + delta));
}

// 将退出信号转交统一停机入口。
void OSD::handle_signal(int signum)
{
  ceph_assert(signum == SIGINT || signum == SIGTERM);
  derr << "*** Got signal " << sig_str(signum) << " ***" << dendl;
  shutdown();
}

// 在全局锁内排除已开始关停或存储被占用的情况。
int OSD::pre_init()
{
  std::lock_guard lock(osd_lock);
  if (is_stopping())
    return 0;

  // 已有挂载使用者时返回忙，成功通过后才订阅配置变化。
  if (store->test_mount_in_use()) {
    derr << "OSD::pre_init: object store '" << dev_path << "' is "
         << "currently in use. (Is ceph-osd already running?)" << dendl;
    return -EBUSY;
  }

  cct->_conf.add_observer(this);
  return 0;
}

// 结合存储和两条网络所在节点决定线程的处理器亲和性。
int OSD::set_numa_affinity()
{
  // storage numa node
  int store_node = -1;
  store->get_numa_node(&store_node, nullptr, nullptr);
  if (store_node >= 0) {
    dout(1) << __func__ << " storage numa node " << store_node << dendl;
  }

  // check network numa node(s)
  int front_node = -1, back_node = -1;
  // 根据客户端地址与集群地址分别找出前后端网卡。
  string front_iface = pick_iface(
    cct,
    client_messenger->get_myaddrs().front().get_sockaddr_storage());
  string back_iface = pick_iface(
    cct,
    cluster_messenger->get_myaddrs().front().get_sockaddr_storage());
  int r = get_iface_numa_node(front_iface, &front_node);
  if (r >= 0 && front_node >= 0) {
    dout(1) << __func__ << " public network " << front_iface << " numa node "
            << front_node << dendl;
    r = get_iface_numa_node(back_iface, &back_node);
    if (r >= 0 && back_node >= 0) {
      dout(1) << __func__ << " cluster network " << back_iface << " numa node "
	      << back_node << dendl;
      // 自动选择要求两张网卡和存储处于同一节点且配置已启用。
      if (front_node == back_node &&
	  front_node == store_node) {
	dout(1) << " objectstore and network numa nodes all match" << dendl;
	if (g_conf().get_val<bool>("osd_numa_auto_affinity")) {
	  numa_node = front_node;
	}
      } else if (front_node != back_node) {
        dout(1) << __func__ << " public and cluster network numa nodes do not match"
                << dendl;
      } else {
	dout(1) << __func__ << " objectstore and network numa nodes do not match"
		<< dendl;
      }
    } else if (back_node == -2) {
      dout(1) << __func__ << " cluster network " << back_iface
              << " ports numa nodes do not match" << dendl;
    } else {
      derr << __func__ << " unable to identify cluster interface '" << back_iface
           << "' numa node: " << cpp_strerror(r) << dendl;
    }
  } else if (front_node == -2) {
    dout(1) << __func__ << " public network " << front_iface
            << " ports numa nodes do not match" << dendl;
  } else {
    derr << __func__ << " unable to identify public interface '" << front_iface
	 << "' numa node: " << cpp_strerror(r) << dendl;
  }
  // 显式指定的非负节点覆盖自动推断结果。
  if (int node = g_conf().get_val<int64_t>("osd_numa_node"); node >= 0) {
    // this takes precedence over the automagic logic above
    numa_node = node;
  }
  if (numa_node >= 0) {
    // 获取处理器集合失败时撤销选择，仍允许启动继续。
    int r = get_numa_node_cpu_set(numa_node, &numa_cpu_set_size, &numa_cpu_set);
    if (r < 0) {
      dout(1) << __func__ << " unable to determine numa node " << numa_node
	      << " CPUs" << dendl;
      numa_node = -1;
    } else {
      dout(1) << __func__ << " setting numa affinity to node " << numa_node
	      << " cpus "
	      << cpu_set_to_str_list(numa_cpu_set_size, &numa_cpu_set)
	      << dendl;
      // 尝试为所有线程应用亲和性，失败时将节点恢复为未选定。
      r = set_cpu_affinity_all_threads(numa_cpu_set_size, &numa_cpu_set);
      if (r < 0) {
	r = -errno;
	derr << __func__ << " failed to set numa affinity: " << cpp_strerror(r)
	     << dendl;
	numa_node = -1;
      }
    }
  } else {
    dout(1) << __func__ << " not setting numa affinity" << dendl;
  }
  return 0;
}

// asok

class OSDSocketHook : public AdminSocketHook {
  OSD *osd;
public:
  explicit OSDSocketHook(OSD *o) : osd(o) {}
  int call(std::string_view prefix, const cmdmap_t& cmdmap,
	   const bufferlist& inbl,
	   Formatter *f,
	   std::ostream& ss,
	   bufferlist& out) override {
    ceph_abort("should use async hook");
  }
  void call_async(
    std::string_view prefix,
    const cmdmap_t& cmdmap,
    Formatter *f,
    const bufferlist& inbl,
    asok_finisher on_finish) override {
    try {
      osd->asok_command(prefix, cmdmap, f, inbl, on_finish);
    } catch (const TOPNSPC::common::bad_cmd_get& e) {
      bufferlist empty;
      on_finish(-EINVAL, e.what(), empty);
    }
  }
};

std::set<int64_t> OSD::get_mapped_pools()
{
  std::set<int64_t> pools;
  std::vector<spg_t> pgids;
  _get_pgids(&pgids);
  for (const auto &pgid : pgids) {
    pools.insert(pgid.pool());
  }
  return pools;
}

OSD::PGRefOrError OSD::locate_asok_target(const cmdmap_t& cmdmap,
				     stringstream& ss,
				     bool only_primary)
{
  string pgidstr;
  if (!cmd_getval(cmdmap, "pgid", pgidstr)) {
    ss << "no pgid specified";
    return OSD::PGRefOrError{std::nullopt, -EINVAL};
  }

  pg_t pgid;
  if (!pgid.parse(pgidstr.c_str())) {
    ss << "couldn't parse pgid '" << pgidstr << "'";
    return OSD::PGRefOrError{std::nullopt, -EINVAL};
  }

  spg_t pcand;
  PGRef pg;
  if (get_osdmap()->get_primary_shard(pgid, &pcand) && (pg = _lookup_lock_pg(pcand))) {
    if (pg->is_primary() || !only_primary) {
      return OSD::PGRefOrError{pg, 0};
    }

    ss << "not primary for pgid " << pgid;
    pg->unlock();
    return OSD::PGRefOrError{std::nullopt, -EAGAIN};
  } else {
    ss << "don't have pgid " << pgid;
    return OSD::PGRefOrError{std::nullopt, -ENOENT};
  }
}

// note that the cmdmap is explicitly copied into asok_route_to_pg()
int OSD::asok_route_to_pg(
  bool only_primary,
  std::string_view prefix,
  cmdmap_t cmdmap,
  Formatter* f,
  stringstream& ss,
  const bufferlist& inbl,
  bufferlist& outbl,
  asok_finisher on_finish)
{
  auto [target_pg, ret] = locate_asok_target(cmdmap, ss, only_primary);

  if (!target_pg.has_value()) {
    // 'ss' and 'ret' already contain the error information
    on_finish(ret, ss.str(), outbl);
    return ret;
  }

  //  the PG was locked by locate_asok_target()
  try {
    (*target_pg)->do_command(prefix, cmdmap, inbl, on_finish);
    (*target_pg)->unlock();
    return 0;  // the pg handler calls on_finish directly
  } catch (const TOPNSPC::common::bad_cmd_get& e) {
    (*target_pg)->unlock();
    ss << e.what();
    on_finish(-EINVAL, ss.str(), outbl);
    return -EINVAL;
  }
}

void OSD::asok_command(
  std::string_view prefix, const cmdmap_t& cmdmap,
  Formatter *f,
  const bufferlist& inbl,
  asok_finisher on_finish)
{
  int ret = 0;
  stringstream ss;   // stderr error message stream
  bufferlist outbl;  // if empty at end, we'll dump formatter as output

  // --- PG commands are routed here to PG::do_command ---
  if (prefix == "pg" ||
      prefix == "query" ||
      prefix == "log" ||
      prefix == "mark_unfound_lost" ||
      prefix == "list_unfound" ||
      prefix == "scrub" ||
      prefix == "deep-scrub" ||
      prefix == "scrub-abort" ||
      prefix == "schedule-scrub" ||      ///< dev/tests only!
      prefix == "schedule-deep-scrub"    ///< dev/tests only!
    ) {
    string pgidstr;
    pg_t pgid;
    if (!cmd_getval(cmdmap, "pgid", pgidstr)) {
      ss << "no pgid specified";
      ret = -EINVAL;
      goto out;
    }
    if (!pgid.parse(pgidstr.c_str())) {
      ss << "couldn't parse pgid '" << pgidstr << "'";
      ret = -EINVAL;
      goto out;
    }
    spg_t pcand;
    PGRef pg;
    if (get_osdmap()->get_primary_shard(pgid, &pcand) &&
	(pg = _lookup_lock_pg(pcand))) {
      if (pg->is_primary()) {
	cmdmap_t new_cmdmap = cmdmap;
	try {
	  pg->do_command(prefix, new_cmdmap, inbl, on_finish);
	  pg->unlock();
	  return; // the pg handler calls on_finish directly
	} catch (const TOPNSPC::common::bad_cmd_get& e) {
	  pg->unlock();
	  ss << e.what();
	  ret = -EINVAL;
	  goto out;
	}
      } else {
	ss << "not primary for pgid " << pgid;
	// do not reply; they will get newer maps and realize they
	// need to resend.
	pg->unlock();
	ret = -EAGAIN;
	goto out;
      }
    } else {
      ss << "i don't have pgid " << pgid;
      ret = -ENOENT;
    }
  }

  // --- PG commands that will be answered even if !primary ---

  else if (prefix == "scrubdebug") {
    asok_route_to_pg(false, prefix, cmdmap, f, ss, inbl, outbl, on_finish);
    return;
  }

  // --- OSD commands follow ---

  else if (prefix == "status") {
    lock_guard l(osd_lock);
    f->open_object_section("status");
    f->dump_stream("cluster_fsid") << superblock.cluster_fsid;
    f->dump_stream("osd_fsid") << superblock.osd_fsid;
    f->dump_unsigned("whoami", superblock.whoami);
    f->dump_string("state", get_state_name(get_state()));
    f->dump_stream("maps") << superblock.get_maps();
    f->dump_stream("oldest_map") << superblock.get_oldest_map();
    f->dump_stream("newest_map") << superblock.get_newest_map();
    f->dump_unsigned("cluster_osdmap_trim_lower_bound",
                     superblock.cluster_osdmap_trim_lower_bound);
    f->dump_unsigned("num_pgs", num_pgs);
    f->close_section();
  } else if (prefix == "flush_journal") {
    store->flush_journal();
  } else if (prefix == "dump_ops_in_flight" ||
             prefix == "ops" ||
             prefix == "dump_blocked_ops" ||
             prefix == "dump_blocked_ops_count" ||
             prefix == "dump_historic_ops" ||
             prefix == "dump_historic_ops_by_duration" ||
             prefix == "dump_historic_slow_ops") {

    const string error_str = "op_tracker tracking is not enabled now, so no ops are tracked currently, \
even those get stuck. Please enable \"osd_enable_op_tracker\", and the tracker \
will start to track new ops received afterwards.";

    set<string> filters;
    vector<string> filter_str;
    if (cmd_getval(cmdmap, "filterstr", filter_str)) {
        copy(filter_str.begin(), filter_str.end(),
           inserter(filters, filters.end()));
    }

    if (prefix == "dump_ops_in_flight" ||
        prefix == "ops") {
      if (!op_tracker.dump_ops_in_flight(f, false, filters)) {
        ss << error_str;
	ret = -EINVAL;
	goto out;
      }
    }
    if (prefix == "dump_blocked_ops") {
      if (!op_tracker.dump_ops_in_flight(f, true, filters)) {
        ss << error_str;
	ret = -EINVAL;
	goto out;
      }
    }
    if (prefix == "dump_blocked_ops_count") {
      if (!op_tracker.dump_ops_in_flight(f, true, filters, true)) {
        ss << error_str;
	ret = -EINVAL;
	goto out;
      }
    }
    if (prefix == "dump_historic_ops") {
      if (!op_tracker.dump_historic_ops(f, false, filters)) {
        ss << error_str;
	ret = -EINVAL;
	goto out;
      }
    }
    if (prefix == "dump_historic_ops_by_duration") {
      if (!op_tracker.dump_historic_ops(f, true, filters)) {
        ss << error_str;
	ret = -EINVAL;
	goto out;
      }
    }
    if (prefix == "dump_historic_slow_ops") {
      if (!op_tracker.dump_historic_slow_ops(f, filters)) {
        ss << error_str;
	ret = -EINVAL;
	goto out;
      }
    }
  } else if (prefix == "dump_op_pq_state") {
    f->open_object_section("pq");
    op_shardedwq.dump(f);
    f->close_section();
  } else if (prefix == "dump_blocklist") {
    list<pair<entity_addr_t,utime_t> > bl;
    list<pair<entity_addr_t,utime_t> > rbl;
    OSDMapRef curmap = service.get_osdmap();
    curmap->get_blocklist(&bl, &rbl);

    f->open_array_section("blocklist");
    for (list<pair<entity_addr_t,utime_t> >::iterator it = bl.begin();
	it != bl.end(); ++it) {
      f->open_object_section("entry");
      f->open_object_section("entity_addr_t");
      it->first.dump(f);
      f->close_section(); //entity_addr_t
      it->second.localtime(f->dump_stream("expire_time"));
      f->close_section(); //entry
    }
    f->close_section(); //blocklist
    f->open_array_section("range_blocklist");
    for (list<pair<entity_addr_t,utime_t> >::iterator it = rbl.begin();
	it != rbl.end(); ++it) {
      f->open_object_section("entry");
      f->open_object_section("entity_addr_t");
      it->first.dump(f);
      f->close_section(); //entity_addr_t
      it->second.localtime(f->dump_stream("expire_time"));
      f->close_section(); //entry
    }
    f->close_section(); //blocklist
  } else if (prefix == "dump_watchers") {
    list<obj_watch_item_t> watchers;
    // scan pg's
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    for (auto& pg : pgs) {
      list<obj_watch_item_t> pg_watchers;
      pg->get_watchers(&pg_watchers);
      watchers.splice(watchers.end(), pg_watchers);
    }

    f->open_array_section("watchers");
    for (list<obj_watch_item_t>::iterator it = watchers.begin();
	it != watchers.end(); ++it) {

      f->open_object_section("watch");

      f->dump_string("namespace", it->obj.nspace);
      f->dump_string("object", it->obj.oid.name);

      f->open_object_section("entity_name");
      it->wi.name.dump(f);
      f->close_section(); //entity_name_t

      f->dump_unsigned("cookie", it->wi.cookie);
      f->dump_unsigned("timeout", it->wi.timeout_seconds);

      f->open_object_section("entity_addr_t");
      it->wi.addr.dump(f);
      f->close_section(); //entity_addr_t

      f->close_section(); //watch
    }

    f->close_section(); //watchers
  } else if (prefix == "dump_recovery_reservations") {
    f->open_object_section("reservations");
    f->open_object_section("local_reservations");
    service.local_reserver.dump(f);
    f->close_section();
    f->open_object_section("remote_reservations");
    service.remote_reserver.dump(f);
    f->close_section();
    f->close_section();
  } else if (prefix == "dump_scrub_reservations") {
    f->open_object_section("scrub_reservations");
    service.get_scrub_services().dump_scrub_reservations(f);
    f->close_section();
  } else if (prefix == "get_latest_osdmap") {
    const epoch_t epoch = get_latest_osdmap();
    Formatter::ObjectSection os{*f, "osdmap"};
    f->dump_unsigned("epoch", epoch);
  } else if (prefix == "set_heap_property") {
    string property;
    int64_t value = 0;
    string error;
    bool success = false;
    if (!cmd_getval(cmdmap, "property", property)) {
      error = "unable to get property";
      success = false;
    } else if (!cmd_getval(cmdmap, "value", value)) {
      error = "unable to get value";
      success = false;
    } else if (value < 0) {
      error = "negative value not allowed";
      success = false;
    } else if (!ceph_heap_set_numeric_property(property.c_str(), (size_t)value)) {
      error = "invalid property";
      success = false;
    } else {
      success = true;
    }
    f->open_object_section("result");
    f->dump_string("error", error);
    f->dump_bool("success", success);
    f->close_section();
  } else if (prefix == "get_heap_property") {
    string property;
    size_t value = 0;
    string error;
    bool success = false;
    if (!cmd_getval(cmdmap, "property", property)) {
      error = "unable to get property";
      success = false;
    } else if (!ceph_heap_get_numeric_property(property.c_str(), &value)) {
      error = "invalid property";
      success = false;
    } else {
      success = true;
    }
    f->open_object_section("result");
    f->dump_string("error", error);
    f->dump_bool("success", success);
    f->dump_int("value", value);
    f->close_section();
  } else if (prefix == "dump_objectstore_kv_stats") {
    store->get_db_statistics(f);
  } else if (prefix == "dump_scrubs") {
    service.get_scrub_services().dump_scrubs(f);
  } else if (prefix == "calc_objectstore_db_histogram") {
    store->generate_db_histogram(f);
  } else if (prefix == "flush_store_cache") {
    store->flush_cache(&ss);
  } else if (prefix == "rotate-stored-key") {
    store->write_meta("osd_key", inbl.to_str());
  } else if (prefix == "dump_pgstate_history") {
    f->open_object_section("pgstate_history");
    f->open_array_section("pgs");
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    for (auto& pg : pgs) {
      f->open_object_section("pg");
      f->dump_stream("pg") << pg->pg_id;
      f->dump_string("currently", pg->get_current_state());
      pg->dump_pgstate_history(f);
      f->close_section();
    }
    f->close_section();
    f->close_section();
  } else if (prefix == "compact") {
    dout(1) << "triggering manual compaction" << dendl;
    auto start = ceph::coarse_mono_clock::now();
    int r = store->compact();
    if (r == 0) {
      auto end = ceph::coarse_mono_clock::now();
      double duration = std::chrono::duration<double>(end-start).count();

      dout(1) << "finished manual compaction in "
              << duration
              << " seconds" << dendl;
      f->open_object_section("compact_result");
      f->dump_float("elapsed_time", duration);
      f->close_section();
    } else  if ( r == -EINPROGRESS) {
      dout(1) << "manual compaction is being executed asynchronously" << dendl;
    } else {
      derr << "error starting manual compaction:" << cpp_strerror(r) << dendl;
    }
  } else if (prefix == "get_mapped_pools") {
    f->open_array_section("mapped_pools");
    set<int64_t> poollist = get_mapped_pools();
    for (auto pool : poollist) {
      f->dump_int("pool_id", pool);
    }
    f->close_section();
  } else if (prefix == "smart") {
    string devid;
    cmd_getval(cmdmap, "devid", devid);
    ostringstream out;
    probe_smart(devid, out);
    outbl.append(out.str());
  } else if (prefix == "list_devices") {
    set<string> devnames;
    store->get_devices(&devnames);
    f->open_array_section("list_devices");
    for (auto dev : devnames) {
      if (dev.find("dm-") == 0) {
	continue;
      }
      string err;
      f->open_object_section("device");
      f->dump_string("device", "/dev/" + dev);
      f->dump_string("device_id", get_device_id(dev, &err));
      f->close_section();
    }
    f->close_section();
  } else if (prefix == "send_beacon") {
    lock_guard l(osd_lock);
    if (is_active()) {
      send_beacon(ceph::coarse_mono_clock::now());
    }
  }

  else if (prefix == "cluster_log") {
    vector<string> msg;
    cmd_getval(cmdmap, "message", msg);
    if (msg.empty()) {
      ret = -EINVAL;
      ss << "ignoring empty log message";
      goto out;
    }
    string message = msg.front();
    for (vector<string>::iterator a = ++msg.begin(); a != msg.end(); ++a)
      message += " " + *a;
    string lvl;
    cmd_getval(cmdmap, "level", lvl);
    clog_type level = string_to_clog_type(lvl);
    if (level < 0) {
      ret = -EINVAL;
      ss << "unknown level '" << lvl << "'";
      goto out;
    }
    clog->do_log(level, message);
  }

  else if (prefix == "bench") {
    // default count 1G, size 4MB
    int64_t count = cmd_getval_or<int64_t>(cmdmap, "count", 1LL << 30);
    int64_t bsize = cmd_getval_or<int64_t>(cmdmap, "size", 4LL << 20);
    int64_t osize = cmd_getval_or<int64_t>(cmdmap, "object_size", 0);
    int64_t onum = cmd_getval_or<int64_t>(cmdmap, "object_num", 0);
    double elapsed = 0.0;

    ret = run_osd_bench_test(count, bsize, osize, onum, &elapsed, ss);
    if (ret != 0) {
      goto out;
    }

    double rate = count / elapsed;
    double iops = rate / bsize;
    f->open_object_section("osd_bench_results");
    f->dump_int("bytes_written", count);
    f->dump_int("blocksize", bsize);
    f->dump_float("elapsed_sec", elapsed);
    f->dump_float("bytes_per_sec", rate);
    f->dump_float("iops", iops);
    f->close_section();
  }

  else if (prefix == "flush_pg_stats") {
    mgrc.send_pgstats();
    f->dump_unsigned("stat_seq", service.get_osd_stat_seq());
  }

  else if (prefix == "heap") {
    std::stringstream outss;
    ret = ceph::osd_cmds::heap(*cct, cmdmap, outss, ss);
    outbl.append(outss);
  }

  else if (prefix == "debug dump_missing") {
    f->open_array_section("pgs");
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    for (auto& pg : pgs) {
      string s = stringify(pg->pg_id);
      f->open_array_section(s.c_str());
      pg->lock();
      pg->dump_missing(f);
      pg->unlock();
      f->close_section();
    }
    f->close_section();
  }

  else if (prefix == "debug kick_recovery_wq") {
    int64_t delay;
    cmd_getval(cmdmap, "delay", delay);
    ostringstream oss;
    oss << delay;
    ret = cct->_conf.set_val("osd_recovery_delay_start", oss.str().c_str());
    if (ret != 0) {
      ss << "kick_recovery_wq: error setting "
	 << "osd_recovery_delay_start to '" << delay << "': error "
	 << ret;
      goto out;
    }
    cct->_conf.apply_changes(nullptr);
    ss << "kicking recovery queue. set osd_recovery_delay_start "
       << "to " << cct->_conf->osd_recovery_delay_start;
  }

  else if (prefix == "cpu_profiler") {
    ostringstream ds;
    string arg;
    cmd_getval(cmdmap, "arg", arg);
    vector<string> argvec;
    get_str_vec(arg, argvec);
    cpu_profiler_handle_command(argvec, ds);
    outbl.append(ds.str());
  }

  else if (prefix == "dump_pg_recovery_stats") {
    lock_guard l(osd_lock);
    pg_recovery_stats.dump_formatted(f);
  }

  else if (prefix == "reset_pg_recovery_stats") {
    lock_guard l(osd_lock);
    pg_recovery_stats.reset();
  }

  else if (prefix == "perf histogram dump") {
    std::string logger;
    std::string counter;
    cmd_getval(cmdmap, "logger", logger);
    cmd_getval(cmdmap, "counter", counter);
    cct->get_perfcounters_collection()->dump_formatted_histograms(
      f, false, logger, counter);
  }

  else if (prefix == "trim stale osdmaps") {
    // osd_lock is not taken since trimming won't go past
    // the superblock's oldest_map. The superblock won't
    // be updated. Only the stored stale (no longer referenced)
    // osdmaps are removed.
    int ret = trim_stale_maps();
    if (ret < 0) {
     ss << " Error trimming stale osdmaps: " << cpp_strerror(ret);
     goto out;
    }
    dout(20) << fmt::format("Trimmed {} osdmaps", ret) << dendl;
  }

  else if (prefix == "cache drop") {
    lock_guard l(osd_lock);
    dout(20) << "clearing all caches" << dendl;
    // Clear the objectstore's cache - onode and buffer for Bluestore,
    // system's pagecache for Filestore
    ret = store->flush_cache(&ss);
    if (ret < 0) {
      ss << "Error flushing objectstore cache: " << cpp_strerror(ret);
      goto out;
    }
    // Clear the objectcontext cache (per PG)
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    for (auto& pg: pgs) {
      pg->clear_cache();
    }
  }

  else if (prefix == "cache status") {
    lock_guard l(osd_lock);
    int obj_ctx_count = 0;
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    for (auto& pg: pgs) {
      obj_ctx_count += pg->get_cache_obj_count();
    }
    f->open_object_section("cache_status");
    f->dump_int("object_ctx", obj_ctx_count);
    store->dump_cache_stats(f);
    f->close_section();
  }

  else if (prefix == "scrub_purged_snaps") {
    // the scrub runs on its own thread. The command still waits for it.
    // Unlike the periodic scrub (see tick()), the scrub of the command is
    // started whatever the state of the OSD - e.g. while it is booting.
    C_SaferCond scrub_done;
    bool queued = false;
    {
      lock_guard l(osd_lock);
      queued = queue_purged_snaps_scrub(&scrub_done);
    }
    if (queued) {
      ret = scrub_done.wait();
      if (ret < 0) {
        ss << "the purged_snaps scrub did not complete: the OSD is stopping";
      }
    } else {
      ret = -EBUSY;
      ss << "a purged_snaps scrub is already running, or the OSD is stopping";
    }
  }

  else if (prefix == "clear_shards_repaired") {
    int64_t count = cmd_getval_or<int64_t>(cmdmap, "count", 0);
    service.set_osd_stat_repaired(count);
  }

  else if (prefix == "reset_purged_snaps_last") {
    lock_guard l(osd_lock);
    superblock.purged_snaps_last = 0;
    ObjectStore::Transaction t;
    dout(10) << __func__ << " updating superblock" << dendl;
    write_superblock(cct, superblock, t);
    ret = store->queue_transaction(service.meta_ch, std::move(t), nullptr);
    if (ret < 0) {
      ss << "Error writing superblock: " << cpp_strerror(ret);
      goto out;
    }
  }

  else if (prefix == "dump_osd_network") {
    lock_guard l(osd_lock);
    int64_t value = 0;
    if (!(cmd_getval(cmdmap, "value", value))) {
      // Convert milliseconds to microseconds
      value = static_cast<double>(g_conf().get_val<double>(
				    "mon_warn_on_slow_ping_time")) * 1000;
      if (value == 0) {
	double ratio = g_conf().get_val<double>("mon_warn_on_slow_ping_ratio");
	value = g_conf().get_val<int64_t>("osd_heartbeat_grace");
	value *= 1000000 * ratio; // Seconds of grace to microseconds at ratio
      }
    } else {
      // Convert user input to microseconds
      value *= 1000;
    }
    if (value < 0) value = 0;

    struct osd_ping_time_t {
      uint32_t pingtime;
      int to;
      bool back;
      std::array<uint32_t,3> times;
      std::array<uint32_t,3> min;
      std::array<uint32_t,3> max;
      uint32_t last;
      uint32_t last_update;

      bool operator<(const osd_ping_time_t& rhs) const {
	if (pingtime < rhs.pingtime)
          return true;
	if (pingtime > rhs.pingtime)
	  return false;
        if (to < rhs.to)
	  return true;
        if (to > rhs.to)
	  return false;
	return back;
      }
    };

    set<osd_ping_time_t> sorted;
    // Get pingtimes under lock and not on the stack
    map<int, osd_stat_t::Interfaces> *pingtimes = new map<int, osd_stat_t::Interfaces>;
    service.get_hb_pingtime(pingtimes);
    for (auto j : *pingtimes) {
      if (j.second.last_update == 0)
	continue;
      osd_ping_time_t item;
      item.pingtime = std::max(j.second.back_pingtime[0], j.second.back_pingtime[1]);
      item.pingtime = std::max(item.pingtime, j.second.back_pingtime[2]);
      if (item.pingtime >= value) {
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
      if (item.pingtime >= value) {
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
	item.last_update = j.second.last_update;
	item.back = false;
	sorted.emplace(item);
      }
    }
    delete pingtimes;
    //
    // Network ping times (1min 5min 15min)
    f->open_object_section("network_ping_times");
    f->dump_int("threshold", value / 1000);
    f->open_array_section("entries");
    for (auto &sitem : boost::adaptors::reverse(sorted)) {
      ceph_assert(sitem.pingtime >= value);
      f->open_object_section("entry");

      const time_t lu(sitem.last_update);
      char buffer[26];
      string lustr(ctime_r(&lu, buffer));
      lustr.pop_back();   // Remove trailing \n
      auto stale = cct->_conf.get_val<int64_t>("osd_heartbeat_stale");
      f->dump_string("last update", lustr);
      f->dump_bool("stale", ceph_clock_now().sec() - sitem.last_update > stale);
      f->dump_int("from osd", whoami);
      f->dump_int("to osd", sitem.to);
      f->dump_string("interface", (sitem.back ? "back" : "front"));
      f->open_object_section("average");
      f->dump_format_unquoted("1min", "%s", fixed_u_to_string(sitem.times[0],3).c_str());
      f->dump_format_unquoted("5min", "%s", fixed_u_to_string(sitem.times[1],3).c_str());
      f->dump_format_unquoted("15min", "%s", fixed_u_to_string(sitem.times[2],3).c_str());
      f->close_section();  // average
      f->open_object_section("min");
      f->dump_format_unquoted("1min", "%s", fixed_u_to_string(sitem.min[0],3).c_str());
      f->dump_format_unquoted("5min", "%s", fixed_u_to_string(sitem.min[1],3).c_str());
      f->dump_format_unquoted("15min", "%s", fixed_u_to_string(sitem.min[2],3).c_str());
      f->close_section();  // min
      f->open_object_section("max");
      f->dump_format_unquoted("1min", "%s", fixed_u_to_string(sitem.max[0],3).c_str());
      f->dump_format_unquoted("5min", "%s", fixed_u_to_string(sitem.max[1],3).c_str());
      f->dump_format_unquoted("15min", "%s", fixed_u_to_string(sitem.max[2],3).c_str());
      f->close_section();  // max
      f->dump_format_unquoted("last", "%s", fixed_u_to_string(sitem.last,3).c_str());
      f->close_section();  // entry
    }
    f->close_section(); // entries
    f->close_section(); // network_ping_times
  } else if (prefix == "dump_pool_statfs") {
    lock_guard l(osd_lock);

    int64_t p = 0;
    if (!(cmd_getval(cmdmap, "poolid", p))) {
      ss << "Error dumping pool statfs: no poolid provided";
      ret = -EINVAL;
      goto out;
    }

    store_statfs_t st;
    bool per_pool_omap_stats = false;

    ret = store->pool_statfs(p, &st, &per_pool_omap_stats);
    if (ret < 0) {
      ss << "Error dumping pool statfs: " << cpp_strerror(ret);
      goto out;
    } else {
      ss << "dumping pool statfs...";
      f->open_object_section("pool_statfs");
      f->dump_int("poolid", p);
      st.dump(f);
      f->close_section();
    }
  } else if (prefix == "dump_osd_pg_stats") {
    lock_guard l(osd_lock);

    MPGStats* m = collect_pg_stats();
    ceph_assert(m);
    m->dump_stats(f);
    m->put();
  } else {
    ceph_abort_msg("broken asok registration");
  }

 out:
  on_finish(ret, ss.str(), outbl);
}

int OSD::run_osd_bench_test(
  int64_t count,
  int64_t bsize,
  int64_t osize,
  int64_t onum,
  double *elapsed,
  ostream &ss)
{
  int ret = 0;

  OSDBenchTest osd_bench{cct, store.get(), service.meta_ch,
                         count, bsize, osize, onum};
  ret = osd_bench.run_test();
  if (ret != 0) {
    ss << osd_bench.get_errstr();
    return ret;
  }

  // get elapsed time
  *elapsed = osd_bench.get_elapsed_time();

 return ret;
}

class TestOpsSocketHook : public AdminSocketHook {
  OSDService *service;
  ObjectStore *store;
public:
  TestOpsSocketHook(OSDService *s, ObjectStore *st) : service(s), store(st) {}
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    int r = 0;
    stringstream outss;
    try {
      test_ops(service, store, command, cmdmap, outss);
      out.append(outss);
    } catch (const TOPNSPC::common::bad_cmd_get& e) {
      errss << e.what();
      r = -EINVAL;
    }
    return r;
  }
  void test_ops(OSDService *service, ObjectStore *store,
		std::string_view command, const cmdmap_t& cmdmap, ostream &ss);

};

class OSD::C_Tick : public Context {
  OSD *osd;
  public:
  explicit C_Tick(OSD *o) : osd(o) {}
  void finish(int r) override {
    osd->tick();
  }
};

class OSD::C_Tick_WithoutOSDLock : public Context {
  OSD *osd;
  public:
  explicit C_Tick_WithoutOSDLock(OSD *o) : osd(o) {}
  void finish(int r) override {
    osd->tick_without_osd_lock();
  }
};

int OSD::enable_disable_fuse(bool stop)
{
#ifdef HAVE_LIBFUSE
  int r;
  string mntpath = cct->_conf->osd_data + "/fuse";
  if (fuse_store && (stop || !cct->_conf->osd_objectstore_fuse)) {
    dout(1) << __func__ << " disabling" << dendl;
    fuse_store->stop();
    delete fuse_store;
    fuse_store = NULL;
    r = ::rmdir(mntpath.c_str());
    if (r < 0) {
      r = -errno;
      derr << __func__ << " failed to rmdir " << mntpath << ": "
           << cpp_strerror(r) << dendl;
      return r;
    }
    return 0;
  }
  if (!fuse_store && cct->_conf->osd_objectstore_fuse) {
    dout(1) << __func__ << " enabling" << dendl;
    r = ::mkdir(mntpath.c_str(), 0700);
    if (r < 0)
      r = -errno;
    if (r < 0 && r != -EEXIST) {
      derr << __func__ << " unable to create " << mntpath << ": "
	   << cpp_strerror(r) << dendl;
      return r;
    }
    fuse_store = new FuseStore(store.get(), mntpath);
    r = fuse_store->start();
    if (r < 0) {
      derr << __func__ << " unable to start fuse: " << cpp_strerror(r) << dendl;
      delete fuse_store;
      fuse_store = NULL;
      return r;
    }
  }
#endif  // HAVE_LIBFUSE
  return 0;
}

// 读取存储缓存的分片数，操作调度另行选择分片数。
size_t OSD::get_num_cache_shards()
{
  return cct->_conf.get_val<Option::size_t>("osd_num_cache_shards");
}

// 操作分片数优先使用显式值，零表示按存储介质选默认值。
int OSD::get_num_op_shards()
{
  if (cct->_conf->osd_op_num_shards)
    return cct->_conf->osd_op_num_shards;
  if (store_is_rotational)
    return cct->_conf->osd_op_num_shards_hdd;
  else
    return cct->_conf->osd_op_num_shards_ssd;
}

// 总工作线程数等于分片数乘每片线程数，后者可按介质分别配置。
int OSD::get_num_op_threads()
{
  if (cct->_conf->osd_op_num_threads_per_shard)
    return get_num_op_shards() * cct->_conf->osd_op_num_threads_per_shard;
  if (store_is_rotational)
    return get_num_op_shards() * cct->_conf->osd_op_num_threads_per_shard_hdd;
  else
    return get_num_op_shards() * cct->_conf->osd_op_num_threads_per_shard_ssd;
}

// 选择普通恢复批次间隔秒数，统一值为零时再区分数据盘和日志盘。
float OSD::get_osd_recovery_sleep()
{
  if (cct->_conf->osd_recovery_sleep)
    return cct->_conf->osd_recovery_sleep;
  if (!store_is_rotational && !journal_is_rotational)
    return cct->_conf->osd_recovery_sleep_ssd;
  // 旋转数据盘搭配非旋转日志盘采用混合介质间隔。
  else if (store_is_rotational && !journal_is_rotational)
    return cct->_conf.get_val<double>("osd_recovery_sleep_hybrid");
  else
    return cct->_conf->osd_recovery_sleep_hdd;
}

// 降级恢复独立选择间隔秒数，正的统一配置优先于介质默认值。
float OSD::get_osd_recovery_sleep_degraded() {
  float osd_recovery_sleep_degraded =
    cct->_conf.get_val<double>("osd_recovery_sleep_degraded");
  if (osd_recovery_sleep_degraded > 0) {
    return osd_recovery_sleep_degraded;
  }
  if (!store_is_rotational && !journal_is_rotational) {
    return cct->_conf.get_val<double>("osd_recovery_sleep_degraded_ssd");
  } else if (store_is_rotational && !journal_is_rotational) {
    return cct->_conf.get_val<double>("osd_recovery_sleep_degraded_hybrid");
  } else {
    return cct->_conf.get_val<double>("osd_recovery_sleep_degraded_hdd");
  }
}

// 删除批次的统一间隔未设为正时按两种介质组合选择秒数。
float OSD::get_osd_delete_sleep()
{
  float osd_delete_sleep = cct->_conf.get_val<double>("osd_delete_sleep");
  if (osd_delete_sleep > 0)
    return osd_delete_sleep;
  if (!store_is_rotational && !journal_is_rotational)
    return cct->_conf.get_val<double>("osd_delete_sleep_ssd");
  if (store_is_rotational && !journal_is_rotational)
    return cct->_conf.get_val<double>("osd_delete_sleep_hybrid");
  return cct->_conf.get_val<double>("osd_delete_sleep_hdd");
}

// 返回全机恢复并发预算，零配置回退到对应介质的上限。
int OSD::get_recovery_max_active()
{
  if (cct->_conf->osd_recovery_max_active)
    return cct->_conf->osd_recovery_max_active;
  if (store_is_rotational)
    return cct->_conf->osd_recovery_max_active_hdd;
  else
    return cct->_conf->osd_recovery_max_active_ssd;
}

// 为快照裁剪选择秒级休眠时长，允许单独设置混合介质。
float OSD::get_osd_snap_trim_sleep()
{
  float osd_snap_trim_sleep = cct->_conf.get_val<double>("osd_snap_trim_sleep");
  if (osd_snap_trim_sleep > 0)
    return osd_snap_trim_sleep;
  if (!store_is_rotational && !journal_is_rotational)
    return cct->_conf.get_val<double>("osd_snap_trim_sleep_ssd");
  if (store_is_rotational && !journal_is_rotational)
    return cct->_conf.get_val<double>("osd_snap_trim_sleep_hybrid");
  return cct->_conf.get_val<double>("osd_snap_trim_sleep_hdd");
}

// 从本地持久状态恢复 PG 和调度分片，接通消息入口后发起上线协商。
int OSD::init()
{
  OSDMapRef osdmap;
  CompatSet initial, diff;
  // 与停机及普通消息分发串行，停机已经开始时不再初始化。
  std::lock_guard lock(osd_lock);
  if (is_stopping())
    return 0;
  tracing::osd::tracer.init(cct, "osd");
  // 先启动两组周期计时器和恢复相关计时器，再启动后台完成线程。
  tick_timer.init();
  tick_timer_without_osd_lock.init();
  service.recovery_request_timer.init();
  service.sleep_timer.init();

  boot_finisher.start();
  purged_snaps_scrub_finisher.start();

  {
    string val;
    // 从存储恢复上次记录的最低发行版，后续切图时只更新变化值。
    store->read_meta("require_osd_release", &val);
    last_require_osd_release = ceph_release_from_name(val);
  }

  // mount.
  dout(2) << "init " << dev_path
	  << " (looks like " << (store_is_rotational ? "hdd" : "ssd") << ")"
	  << dendl;
  dout(2) << "journal " << journal_path << dendl;
  ceph_assert(store);  // call pre_init() first!

  // 挂载前配置后端缓存分片，挂载完成后再查询日志介质。
  store->set_cache_shards(get_num_cache_shards());

 int rotating_auth_attempts = 0;
 auto rotating_auth_timeout =
   g_conf().get_val<int64_t>("rotating_keys_bootstrap_timeout");

  int r = store->mount();
  // 挂载本身失败时直接交回错误，无需执行已挂载路径的卸载。
  if (r < 0) {
    derr << "OSD:init: unable to mount object store" << dendl;
    return r;
  }
  journal_is_rotational = store->is_journal_rotational();
  dout(2) << "journal looks like " << (journal_is_rotational ? "hdd" : "ssd")
          << dendl;

  enable_disable_fuse(false);

  dout(2) << "boot" << dendl;

  // 后续超级块和地图都依赖元数据集合，缺失时进入统一清理。
  service.meta_ch = store->open_collection(coll_t::meta());
  if (!service.meta_ch) {
    derr << "OSD:init: unable to open meta collection"
         << dendl;
    r = -ENOENT;
    goto out;
  }
  // initialize the daily loadavg with current 15min loadavg
  double loadavgs[3];
  if (getloadavg(loadavgs, 3) == 3) {
    daily_loadavg = loadavgs[2];
  } else {
    derr << "OSD::init() : couldn't read loadavgs\n" << dendl;
    daily_loadavg = 1.0;
  }

  // sanity check long object name handling
  {
    hobject_t l;
    // 用配置允许的最大名称、键和命名空间验证后端可接受的对象标识。
    l.oid.name = string(cct->_conf->osd_max_object_name_len, 'n');
    l.set_key(string(cct->_conf->osd_max_object_name_len, 'k'));
    l.nspace = string(cct->_conf->osd_max_object_namespace_len, 's');
    r = store->validate_hobject_key(l);
    if (r < 0) {
      derr << "backend (" << store->get_type() << ") is unable to support max "
	   << "object name[space] len" << dendl;
      derr << "   osd max object name len = "
	   << cct->_conf->osd_max_object_name_len << dendl;
      derr << "   osd max object namespace len = "
	   << cct->_conf->osd_max_object_namespace_len << dendl;
      derr << cpp_strerror(r) << dendl;
      // 严格检查启用时因长度不兼容退出，否则允许继续。
      if (cct->_conf->osd_check_max_object_name_len_on_startup) {
	goto out;
      }
      derr << "osd_check_max_object_name_len_on_startup = false, starting anyway"
	   << dendl;
    } else {
      dout(20) << "configured osd_max_object_name[space]_len looks ok" << dendl;
    }
  }

  // read superblock
  // 恢复超级块失败统一转为无效存储状态。
  r = read_superblock();
  if (r < 0) {
    derr << "OSD::init() : unable to read osd superblock" << dendl;
    r = -EINVAL;
    goto out;
  }

  // 对照程序支持集合检查磁盘格式，不支持的组合以不支持操作退出。
  if (osd_compat.compare(superblock.compat_features) < 0) {
    derr << "The disk uses features unsupported by the executable." << dendl;
    derr << " ondisk features " << superblock.compat_features << dendl;
    derr << " daemon features " << osd_compat << dendl;

    if (osd_compat.writeable(superblock.compat_features)) {
      CompatSet diff = osd_compat.unsupported(superblock.compat_features);
      derr << "it is still writeable, though. Missing features: " << diff << dendl;
      r = -EOPNOTSUPP;
      goto out;
    }
    else {
      CompatSet diff = osd_compat.unsupported(superblock.compat_features);
      derr << "Cannot write to disk! Missing features: " << diff << dendl;
      r = -EOPNOTSUPP;
      goto out;
    }
  }

  assert_warn(whoami == superblock.whoami);
  // 编号与本机配置不一致时拒绝加载这份存储。
  if (whoami != superblock.whoami) {
    derr << "OSD::init: superblock says osd"
	 << superblock.whoami << " but I am osd." << whoami << dendl;
    r = -EINVAL;
    goto out;
  }

  // 记录单调时间起点，供心跳交换相对时间。
  startup_time = ceph::mono_clock::now();

  // load up "current" osdmap
  assert_warn(!get_osdmap());
  // 已有当前图说明启动前提不成立，避免重复安装地图。
  if (get_osdmap()) {
    derr << "OSD::init: unable to read current osdmap" << dendl;
    r = -EINVAL;
    goto out;
  }
  // 从超级块所指版本恢复当前图，后续按它核对本地集合。
  osdmap = get_map(superblock.current_epoch);
  set_osdmap(osdmap);

  // make sure we don't have legacy pgs deleting
  {
    vector<coll_t> ls;
    int r = store->list_collections(ls);
    ceph_assert(r >= 0);
    for (auto c : ls) {
      spg_t pgid;
      // 已删池留下的 PG 必须还能找到最终池配置，否则无法按旧布局恢复。
      if (c.is_pg(&pgid) &&
	  !osdmap->have_pg_pool(pgid.pool())) {
	ghobject_t oid = make_final_pool_info_oid(pgid.pool());
	if (!store->exists(service.meta_ch, oid)) {
	  derr << __func__ << " missing pg_pool_t for deleted pool "
	       << pgid.pool() << " for pg " << pgid
	       << "; please downgrade to luminous and allow "
	       << "pg deletion to complete before upgrading" << dendl;
	  ceph_abort();
	}
      }
    }
  }

  // 检查旧存储缺少的初始特性，再将当前基线并入超级块。
  initial = get_osd_initial_compat_set();
  diff = superblock.compat_features.unsupported(initial);
  if (superblock.compat_features.merge(initial)) {
    // Are we adding SNAPMAPPER2?
    // 缺少新版快照映射格式时不能仅补特性位继续启动。
    if (diff.incompat.contains(CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER2)) {
      derr << __func__ << " snap_mapper upgrade from pre-octopus"
	   << " is no longer supported" << dendl;
      ceph_abort();
    }
    // We need to persist the new compat_set before we
    // do anything else
    dout(5) << "Upgrading superblock adding: " << diff << dendl;

    // 旧超级块没有集群裁剪下界时以本地最早版本初始化。
    if (!superblock.cluster_osdmap_trim_lower_bound) {
      superblock.cluster_osdmap_trim_lower_bound = superblock.get_oldest_map();
    }

    ObjectStore::Transaction t;
    // 将兼容信息写回元数据事务，排队失败转入卸载路径。
    write_superblock(cct, superblock, t);
    r = store->queue_transaction(service.meta_ch, std::move(t));
    if (r < 0)
      goto out;
  }

  // make sure snap mapper object exists
  // 分别补建缺失的快照映射对象和已清除快照记录对象。
  if (!store->exists(service.meta_ch, OSD::make_snapmapper_oid())) {
    dout(10) << "init creating/touching snapmapper object" << dendl;
    ObjectStore::Transaction t;
    t.touch(coll_t::meta(), OSD::make_snapmapper_oid());
    r = store->queue_transaction(service.meta_ch, std::move(t));
    if (r < 0)
      goto out;
  }
  if (!store->exists(service.meta_ch, OSD::make_purged_snaps_oid())) {
    dout(10) << "init creating/touching purged_snaps object" << dendl;
    ObjectStore::Transaction t;
    t.touch(coll_t::meta(), OSD::make_purged_snaps_oid());
    r = store->queue_transaction(service.meta_ch, std::move(t));
    if (r < 0)
      goto out;
  }

  // 允许启动时预先装载对象类，失败在此只记录。
  if (cct->_conf->osd_open_classes_on_start) {
    int r = ClassHandler::get_instance().open_all_classes();
    if (r)
      dout(1) << "warning: got an error loading one or more classes: " << cpp_strerror(r) << dendl;
  }

  // 按恢复出的图调整通信特性，记住本次绑定所依据的版本。
  check_osdmap_features();

  {
    epoch_t bind_epoch = osdmap->get_epoch();
    service.set_epochs(NULL, NULL, &bind_epoch);
  }

  // 加载正常 PG 前先清除中断操作遗留的临时对象。
  clear_temp_objects();

  // initialize osdmap references in sharded wq
  // 在各自地图锁内设置分片起始视图，使槽位注册有可用布局。
  for (auto& shard : shards) {
    std::lock_guard l(shard->osdmap_lock);
    shard->shard_osdmap = osdmap;
  }

  // load up pgs (as they previously existed)
  // 从磁盘恢复 PG，并把集合提交回调连到对应分片。
  load_pgs();

  dout(2) << "superblock: I am osd." << superblock.whoami << dendl;

  // prime osd stats
  {
    struct store_statfs_t stbuf;
    osd_alert_list_t alerts;
    // 首次采集空间数据供启动期间的满盘判断使用。
    int r = store->statfs(&stbuf, &alerts);
    ceph_assert(r == 0);
    service.set_statfs(stbuf, alerts);
  }

  // client_messenger's auth_client will be set up by monc->init() later.
  // 发起连接的信使通过监视器客户端取得认证支持。
  for (auto m : { cluster_messenger,
	objecter_messenger,
	hb_front_client_messenger,
	hb_back_client_messenger,
	hb_front_server_messenger,
	hb_back_server_messenger } ) {
    m->set_auth_client(monc);
  }
  // 接收入站连接的信使也要设置认证服务端。
  for (auto m : { client_messenger,
	cluster_messenger,
	hb_front_server_messenger,
	hb_back_server_messenger }) {
    m->set_auth_server(monc);
  }
  // 将认证结果交给 OSD 建立会话，再请求各通信角色的密钥。
  monc->set_handle_authentication_dispatcher(this);

  monc->set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD
                      | CEPH_ENTITY_TYPE_MGR);
  // 监视器客户端初始化失败时走统一卸载路径。
  r = monc->init();
  if (r < 0)
    goto out;

  // 管理器按需拉取 PG 统计，回调同时更新信标所需的清洁版本。
  mgrc.set_pgstats_cb([this]() { return collect_pg_stats(); });
  mgrc.set_perf_metric_query_cb(
    [this](const ConfigPayload &config_payload) {
        set_perf_queries(config_payload);
      },
      [this] {
        return get_perf_reports();
      });
  mgrc.init();

  // tell monc about log_client so it will know about mon session resets
  monc->set_log_client(&log_client);
  update_log_config();

  // i'm ready!
  // 客户端信使先注册管理器，集群信使将 OSD 放在分发链首。
  client_messenger->add_dispatcher_tail(&mgrc);
  client_messenger->add_dispatcher_tail(this);
  cluster_messenger->add_dispatcher_head(this);

  // 前后端心跳连接都走独立分发器，避免混入普通请求路径。
  hb_front_client_messenger->add_dispatcher_head(&heartbeat_dispatcher);
  hb_back_client_messenger->add_dispatcher_head(&heartbeat_dispatcher);
  hb_front_server_messenger->add_dispatcher_head(&heartbeat_dispatcher);
  hb_back_server_messenger->add_dispatcher_head(&heartbeat_dispatcher);

  // 内部对象请求的回包由内部客户端自行分发。
  objecter_messenger->add_dispatcher_head(service.objecter.get());

  // 启动后台服务后发布起始地图和超级块。
  service.init();
  service.publish_map(osdmap);
  service.publish_superblock(superblock);

  // 工作线程启动前收集已加载的 PG，避免准备槽位时改变正在遍历的集合。
  for (auto& shard : shards) {
    // put PGs in a temporary set because we may modify pg_slots
    // unordered_map below.
    set<PGRef> pgs;
    for (auto& i : shard->pg_slots) {
      PGRef pg = i.second->pg;
      if (!pg) {
	continue;
      }
      pgs.insert(pg);
    }
    for (auto pg : pgs) {
      // 持单个 PG 锁比较磁盘版本和当前图，找出停机期间遗漏的布局变化。
      std::scoped_lock l{*pg};
      set<pair<spg_t,epoch_t>> new_children;
      set<pair<spg_t,epoch_t>> merge_pgs;
      service.identify_splits_and_merges(pg->get_osdmap(), osdmap, pg->pg_id,
					 &new_children, &merge_pgs);
      // 分裂子项可能散落在多个分片，逐片消费待登记集合。
      if (!new_children.empty()) {
	for (auto shard : shards) {
	  shard->prime_splits(osdmap, &new_children);
	}
	ceph_assert(new_children.empty());
      }
      // 合并参与者同样需要在工作线程取项前准备齐全。
      if (!merge_pgs.empty()) {
	for (auto shard : shards) {
	  shard->prime_merges(osdmap, &merge_pgs);
	}
	ceph_assert(merge_pgs.empty());
      }
    }
  }

  // 槽位及等待依赖就绪后启动操作线程池，再启用心跳和周期回调。
  osd_op_tp.start();

  // start the heartbeat
  heartbeat_thread.create("osd_srv_heartbt");

  // tick
  tick_timer.add_event_after(get_tick_interval(),
			     new C_Tick(this));
  {
    // 不依赖全局锁的周期任务通过自身计时器锁注册。
    std::lock_guard l(tick_timer_lock);
    tick_timer_without_osd_lock.add_event_after(get_tick_interval(),
						new C_Tick_WithoutOSDLock(this));
  }

  // 放开全局锁后再阻塞等待认证和监视器命令，允许连接回调进入。
  osd_lock.unlock();

  r = monc->authenticate();
  // 认证失败直接退出，区别于前面挂载阶段的错误返回。
  if (r < 0) {
    derr << __func__ << " authentication failed: " << cpp_strerror(r)
         << dendl;
    exit(1);
  }

  // 轮换密钥等待超时可以重试，超过配置次数才退出。
  while (monc->wait_auth_rotating(rotating_auth_timeout) < 0) {
    derr << "unable to obtain rotating service keys; retrying" << dendl;
    ++rotating_auth_attempts;
    if (rotating_auth_attempts > g_conf()->max_rotating_auth_attempts) {
        derr << __func__ << " wait_auth_rotating timed out"
	     <<" -- maybe I have a clock skew against the monitors?" << dendl;
	exit(1);
    }
  }

  // 依次更新设备类别和放置位置，任一步失败都会中断上线。
  r = update_crush_device_class();
  if (r < 0) {
    derr << __func__ << " unable to update_crush_device_class: "
	 << cpp_strerror(r) << dendl;
    exit(1);
  }

  r = update_crush_location();
  if (r < 0) {
    derr << __func__ << " unable to update_crush_location: "
         << cpp_strerror(r) << dendl;
    exit(1);
  }

  // 重获全局锁后复查停机，防止等待期间已开始关闭。
  osd_lock.lock();
  if (is_stopping())
    return 0;

  if (cct->_conf.get_val<bool>("osd_compact_on_start")) {
    dout(2) << "compacting object store's DB" << dendl;
    store->compact();
  }

  // start objecter *after* we have authenticated, so that we don't ignore
  // the OSDMaps it requests.
  // 用初始地图启动内部对象客户端，随后检查配置并触发首轮地图消费。
  service.final_init();

  check_config();

  dout(10) << "ensuring pgs have consumed prior maps" << dendl;
  consume_map();

  dout(0) << "done with init, starting boot process" << dendl;

  // subscribe to any pg creations
  // 从已知创建进度订阅 PG 创建通知，并订阅管理器地图。
  monc->sub_want("osd_pg_creates", last_pg_create_epoch, 0);

  // MgrClient needs this (it doesn't have MonClient reference itself)
  monc->sub_want("mgrmap", 0, 0);

  // we don't need to ask for an osdmap here; objecter will
  //monc->sub_want("osdmap", osdmap->get_epoch(), CEPH_SUBSCRIBE_ONETIME);

  // 合并刷新订阅后发起异步启动，返回成功时未必已被地图标为在线。
  monc->renew_subs();

  start_boot();

  // Override a few options if mclock scheduler is enabled.
  // 按实际调度策略调整后台休眠和恢复并发设置。
  maybe_override_sleep_options_for_qos();
  maybe_override_options_for_qos();
  maybe_override_max_osd_capacity_for_qos();

  return 0;

// 已挂载阶段的失败在这里卸载并释放存储，向调用方返回错误。
out:
  enable_disable_fuse(true);
  store->umount();
  store.reset();
  return r;
}

void OSD::final_init()
{
  AdminSocket *admin_socket = cct->get_admin_socket();
  asok_hook = new OSDSocketHook(this);
  int r = admin_socket->register_command("status", asok_hook,
					 "high-level status of OSD");
  ceph_assert(r == 0);
  r = admin_socket->register_command("flush_journal",
                                     asok_hook,
                                     "flush the journal to permanent store");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_ops_in_flight " \
				     "name=filterstr,type=CephString,n=N,req=false",
				     asok_hook,
				     "show the ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("ops " \
				     "name=filterstr,type=CephString,n=N,req=false",
				     asok_hook,
				     "show the ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocked_ops " \
				     "name=filterstr,type=CephString,n=N,req=false",
				     asok_hook,
				     "show the blocked ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocked_ops_count " \
             "name=filterstr,type=CephString,n=N,req=false",
             asok_hook,
             "show the count of blocked ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_ops " \
                                     "name=filterstr,type=CephString,n=N,req=false",
				     asok_hook,
				     "show recent ops");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_slow_ops " \
                                     "name=filterstr,type=CephString,n=N,req=false",
				     asok_hook,
				     "show slowest recent ops");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_ops_by_duration " \
                                     "name=filterstr,type=CephString,n=N,req=false",
				     asok_hook,
				     "show slowest recent ops, sorted by duration");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_op_pq_state",
				     asok_hook,
				     "dump op queue state");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocklist",
				     asok_hook,
				     "dump blocklisted clients and times");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_watchers",
				     asok_hook,
				     "show clients which have active watches,"
				     " and on which objects");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_recovery_reservations",
				     asok_hook,
				     "show recovery reservations");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_scrub_reservations",
				     asok_hook,
				     "show scrub reservations");
  ceph_assert(r == 0);
  r = admin_socket->register_command("get_latest_osdmap",
				     asok_hook,
				     "force osd to update the latest map from "
				     "the mon");
  ceph_assert(r == 0);

  r = admin_socket->register_command("set_heap_property " \
				     "name=property,type=CephString " \
				     "name=value,type=CephInt",
				     asok_hook,
				     "update malloc extension heap property");
  ceph_assert(r == 0);

  r = admin_socket->register_command("get_heap_property " \
				     "name=property,type=CephString",
				     asok_hook,
				     "get malloc extension heap property");
  ceph_assert(r == 0);

  r = admin_socket->register_command("dump_objectstore_kv_stats",
				     asok_hook,
				     "print statistics of kvdb which used by bluestore");
  ceph_assert(r == 0);

  r = admin_socket->register_command("dump_scrubs",
				     asok_hook,
				     "print scheduled and active scrubs");
  ceph_assert(r == 0);

  r = admin_socket->register_command("calc_objectstore_db_histogram",
                                     asok_hook,
                                     "Generate key value histogram of kvdb(rocksdb) which used by bluestore");
  ceph_assert(r == 0);

  r = admin_socket->register_command("flush_store_cache",
                                     asok_hook,
                                     "Flush bluestore internal cache");
  ceph_assert(r == 0);
  r = admin_socket->register_command("rotate-stored-key",
                                     asok_hook,
                                     "Update the stored osd_key");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_pgstate_history",
				     asok_hook,
				     "show recent state history");
  ceph_assert(r == 0);

  r = admin_socket->register_command("compact",
				     asok_hook,
				     "Compact object store's omap."
                                     " WARNING: Compaction probably slows your requests");
  ceph_assert(r == 0);

  r = admin_socket->register_command("get_mapped_pools",
                                     asok_hook,
                                     "dump pools whose PG(s) are mapped to this OSD.");

  ceph_assert(r == 0);

  r = admin_socket->register_command("smart name=devid,type=CephString,req=false",
                                     asok_hook,
                                     "probe OSD devices for SMART data.");

  ceph_assert(r == 0);

  r = admin_socket->register_command("list_devices",
                                     asok_hook,
                                     "list OSD devices.");
  r = admin_socket->register_command("send_beacon",
                                     asok_hook,
                                     "send OSD beacon to mon immediately");

  r = admin_socket->register_command(
    "dump_osd_network name=value,type=CephInt,req=false", asok_hook,
    "Dump osd heartbeat network ping times");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "dump_pool_statfs name=poolid,type=CephInt,req=true", asok_hook,
    "Dump store's statistics for the given pool");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "dump_osd_pg_stats ", asok_hook,
    "Dump OSD PGs' statistics");
  ceph_assert(r == 0);

  test_ops_hook = new TestOpsSocketHook(&(this->service), this->store.get());
  // Note: pools are CephString instead of CephPoolname because
  // these commands traditionally support both pool names and numbers
  r = admin_socket->register_command(
   "setomapval " \
   "name=pool,type=CephString " \
   "name=objname,type=CephObjectname " \
   "name=key,type=CephString "\
   "name=val,type=CephString",
   test_ops_hook,
   "set omap key");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "rmomapkey " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=key,type=CephString",
    test_ops_hook,
    "remove omap key");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "setomapheader " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=header,type=CephString",
    test_ops_hook,
    "set omap header");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "getomap " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname",
    test_ops_hook,
    "output entire object map");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "truncobj " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=len,type=CephInt",
    test_ops_hook,
    "truncate object to length");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "injectdataerr " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=false,range=0|255",
    test_ops_hook,
    "inject data error to an object");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "injectmdataerr " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=false,range=0|255",
    test_ops_hook,
    "inject metadata error to an object");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "injectecreaderr " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=true,range=0|255 " \
    "name=type,type=CephInt,req=false " \
    "name=when,type=CephInt,req=false " \
    "name=duration,type=CephInt,req=false",
    test_ops_hook,
    "inject error for read of object in an EC pool");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "injectecclearreaderr " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=true,range=0|255 " \
    "name=type,type=CephInt,req=false",
    test_ops_hook,
    "clear read error injects for object in an EC pool");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "injectecwriteerr " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=true,range=0|255 " \
    "name=type,type=CephInt,req=false " \
    "name=when,type=CephInt,req=false " \
    "name=duration,type=CephInt,req=false",
    test_ops_hook,
    "inject error for write of object in an EC pool");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "injectecclearwriteerr " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=true,range=0|255 " \
    "name=type,type=CephInt,req=false",
    test_ops_hook,
    "clear write error inject for object in an EC pool");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "set_recovery_delay " \
    "name=utime,type=CephInt,req=false",
    test_ops_hook,
     "Delay osd recovery by specified seconds");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
   "injectfull " \
   "name=type,type=CephString,req=false " \
   "name=count,type=CephInt,req=false ",
   test_ops_hook,
   "Inject a full disk (optional count times)");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "injectparityread " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname ",
    test_ops_hook,
    "Tell the OSD to return the parity chunks along with the next read");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "injectclearparityread " \
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname ",
    test_ops_hook,
    "Clear a parity read inject");
  ceph_assert(r == 0);

  r = admin_socket->register_command(
    "bench " \
    "name=count,type=CephInt,req=false "    \
    "name=size,type=CephInt,req=false "		   \
    "name=object_size,type=CephInt,req=false "	   \
    "name=object_num,type=CephInt,req=false ",
    asok_hook,
    "OSD benchmark: write <count> <size>-byte objects(with <obj_size> <obj_num>), " \
    "(default count=1G default size=4MB). Results in log.");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "cluster_log " \
    "name=level,type=CephChoices,strings=error,warning,info,debug "	\
    "name=message,type=CephString,n=N",
    asok_hook,
    "log a message to the cluster log");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "flush_pg_stats",
    asok_hook,
    "flush pg stats");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "heap " \
    "name=heapcmd,type=CephChoices,strings="				\
    "dump|start_profiler|stop_profiler|release|get_release_rate|set_release_rate|stats " \
    "name=value,type=CephString,req=false",
    asok_hook,
    "show heap usage info (available only if compiled with tcmalloc)");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "debug dump_missing "			\
    "name=filename,type=CephFilepath",
    asok_hook,
    "dump missing objects to a named file");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "debug kick_recovery_wq "						\
    "name=delay,type=CephInt,range=0",
    asok_hook,
    "set osd_recovery_delay_start to <val>");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "cpu_profiler "						\
    "name=arg,type=CephChoices,strings=status|flush",
    asok_hook,
    "run cpu profiling on daemon");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "dump_pg_recovery_stats",
    asok_hook,
    "dump pg recovery statistics");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "reset_pg_recovery_stats",
    asok_hook,
    "reset pg recovery statistics");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "trim stale osdmaps",
    asok_hook,
    "cleanup any existing osdmap from the store "
    "in the range of 0 up to the superblock's oldest_map.");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "cache drop",
    asok_hook,
    "Drop all OSD caches");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "cache status",
    asok_hook,
    "Get OSD caches statistics");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "scrub_purged_snaps",
    asok_hook,
    "Scrub purged_snaps vs snapmapper index");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "reset_purged_snaps_last",
    asok_hook,
    "Reset the superblock's purged_snaps_last");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "scrubdebug "						\
    "name=pgid,type=CephPgid "	                                \
    "name=cmd,type=CephChoices,strings=block|unblock|set|unset " \
    "name=value,type=CephString,req=false",
    asok_hook,
    "debug the scrubber");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "clear_shards_repaired "
    "name=count,type=CephInt,req=false,range=0",
    asok_hook,
    "clear num_shards_repaired to clear health warning");
  ceph_assert(r == 0);

  // -- pg commands --
  // old form: ceph pg <pgid> command ...
  r = admin_socket->register_command(
    "pg "			   \
    "name=pgid,type=CephPgid "	   \
    "name=cmd,type=CephChoices,strings=query",
    asok_hook,
    "");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "pg "			   \
    "name=pgid,type=CephPgid "	   \
    "name=cmd,type=CephChoices,strings=log",
    asok_hook,
    "");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "pg "			   \
    "name=pgid,type=CephPgid "	   \
    "name=cmd,type=CephChoices,strings=mark_unfound_lost " \
    "name=mulcmd,type=CephChoices,strings=revert|delete",
    asok_hook,
    "");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "pg "			   \
    "name=pgid,type=CephPgid "	   \
    "name=cmd,type=CephChoices,strings=list_unfound " \
    "name=offset,type=CephString,req=false",
    asok_hook,
    "");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "pg "
    "name=pgid,type=CephPgid "
    "name=cmd,type=CephChoices,strings=scrub",
    asok_hook,
    "");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "pg "
    "name=pgid,type=CephPgid "
    "name=cmd,type=CephChoices,strings=deep-scrub",
    asok_hook,
    "");
  ceph_assert(r == 0);
  // new form: tell <pgid> <cmd> for both cli and rest
  r = admin_socket->register_command(
    "query",
    asok_hook,
    "show details of a specific pg");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "log",
    asok_hook,
    "dump pg_log of a specific pg");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "mark_unfound_lost "					\
    "name=pgid,type=CephPgid,req=false "			\
    "name=mulcmd,type=CephChoices,strings=revert|delete",
    asok_hook,
    "mark all unfound objects in this pg as lost, either removing or reverting to a prior version if one is available");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "list_unfound "					\
    "name=pgid,type=CephPgid,req=false "		\
    "name=offset,type=CephString,req=false",
    asok_hook,
    "list unfound objects on this pg, perhaps starting at an offset given in JSON");
  ceph_assert(r == 0);
  // the operator commands (force a scrub)
  r = admin_socket->register_command(
    "scrub "
    "name=pgid,type=CephPgid,req=false",
    asok_hook,
    "Trigger a scrub");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "deep-scrub "
    "name=pgid,type=CephPgid,req=false",
    asok_hook,
    "Trigger a deep scrub");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "scrub-abort "
    "name=pgid,type=CephPgid,req=false",
    asok_hook,
    "Abort an ongoing scrub. Cancel any operator-initiated scrub");
  ceph_assert(r == 0);
  // debug/test commands (faking the timestamps)
  r = admin_socket->register_command(
    "schedule-scrub "
    "name=pgid,type=CephPgid,req=false "
    "name=time,type=CephInt,req=false",
    asok_hook,
    "Schedule a scrub");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "schedule-deep-scrub "
    "name=pgid,type=CephPgid,req=false "
    "name=time,type=CephInt,req=false",
    asok_hook,
    "Schedule a deep scrub");
  ceph_assert(r == 0);
}

PerfCounters* OSD::create_logger()
{
  PerfCounters* logger = build_osd_logger(cct);
  cct->get_perfcounters_collection()->add(logger);
  return logger;
}

PerfCounters* OSD::create_recoverystate_perf()
{
  PerfCounters* recoverystate_perf = build_recoverystate_perf(cct);
  cct->get_perfcounters_collection()->add(recoverystate_perf);
  return recoverystate_perf;
}

/**
 * Wait until the transactions queued on ch so far have committed. Their
 * on-commit callbacks go to the context queue of the PG's shard, and
 * the op threads of a stopping OSD delete what they find there without
 * running it (ShardedOpWQ::_process()). So the waiter signals when it
 * is released, whether it runs or not. Call it while the op threads
 * run: a callback that reaches the queue after they stopped stays
 * there with what it holds, and a FlushState, for one, holds its PG.
 * Returns false when nothing was in flight.
 */
// 关停期间等待集合提交回调被释放，兼容工作线程只销毁回调的路径。
static bool wait_for_commit(ObjectStore::CollectionHandle& ch)
{
  // 等待线程和回调共享完成标志，互斥锁保护标志与条件等待的衔接。
  struct released_t {
    ceph::mutex lock = ceph::make_mutex("OSD::wait_for_commit");
    ceph::condition_variable cond;
    bool done = false;
  };
  // 把通知放在回调析构阶段，使正常完成和停机丢弃都能唤醒等待者。
  class C_Released : public Context {
    std::shared_ptr<released_t> r;
  public:
    explicit C_Released(std::shared_ptr<released_t> r) : r(std::move(r)) {}
    // 最后释放回调时先在锁内置位再通知，提前到达的通知也不会丢失。
    ~C_Released() override {
      std::lock_guard l(r->lock);
      r->done = true;
      r->cond.notify_all();
    }
    void finish(int) override {}
  };
  auto r = std::make_shared<released_t>();
  Context *c = new C_Released(r);
  // BlueStore 队列为空或尾事务已达 KV_DONE 时返回真，回调仍归调用方。
  if (ch->flush_commit(c)) {
    // nothing in flight, and the store did not take c
    delete c;
    return false;
  }
  // 返回假时回调已挂到尾事务，等待其析构即可，即使停机时工作线程跳过了 finish。
  std::unique_lock l(r->lock);
  r->cond.wait(l, [&r] { return r->done; });
  return true;
}

// 先协商下线，再按退出模式停止接入、回收在途工作并卸载存储。
int OSD::shutdown()
{
  // vstart overwrites osd_fast_shutdown value in the conf file -> force the value here!
  //cct->_conf->osd_fast_shutdown = true;

  dout(0) << "Fast Shutdown: - cct->_conf->osd_fast_shutdown = "
	  << cct->_conf->osd_fast_shutdown
	  << ", null-fm = " << store->has_null_manager() << dendl;

  utime_t  start_time_func = ceph_clock_now();

  if (cct->_conf->osd_fast_shutdown) {
    derr << "*** Immediate shutdown (osd_fast_shutdown=true) ***" << dendl;
    // 快速退出可选通知监视器，常规退出则通过准备状态排除重复执行。
    if (cct->_conf->osd_fast_shutdown_notify_mon)
      service.prepare_to_stop();

    // There is no state we need to keep wehn running in NULL-FM moode
    // 只有 has_null_manager 返回假时才在这里刷新日志并直接退出进程。
    if (!store->has_null_manager()) {
      cct->_log->flush();
      _exit(0);
    }
  } else if (!service.prepare_to_stop()) {
    return 0; // already shutting down
  }

  // 取得全局锁后再次检查，另一个停机线程可能已经开始清理。
  osd_lock.lock();
  if (is_stopping()) {
    osd_lock.unlock();
    return 0;
  }

  if (!cct->_conf->osd_fast_shutdown) {
    dout(0) << "shutdown" << dendl;
  }

  // don't accept new task for this OSD
  // 先切到停止状态，阻止工作线程把新任务交给 PG。
  set_state(STATE_STOPPING);

  // the purged_snaps scrub reads the store and requeues snaps in the PGs:
  // it must be done before those are shut down
  // 清除快照扫描仍会读取存储并向 PG 投递工作，必须先让它退出。
  stop_purged_snaps_scrub();

  // Disabled debugging during fast-shutdown
  if (!cct->_conf->osd_fast_shutdown && cct->_conf.get_val<bool>("osd_debug_shutdown")) {
    cct->_conf.set_val("debug_osd", "100");
    cct->_conf.set_val("debug_journal", "100");
    cct->_conf.set_val("debug_filestore", "100");
    cct->_conf.set_val("debug_bluestore", "100");
    cct->_conf.set_val("debug_ms", "100");
    cct->_conf.apply_changes(nullptr);
  }

  // stop MgrClient earlier as it's more like an internal consumer of OSD
  // 
  // should occur before unmounting the database in fast-shutdown to avoid
  // a race condition (see https://tracker.ceph.com/issues/56101)
  // 停止管理器客户端，避免继续拉取正在拆除的 PG 状态。
  mgrc.shutdown();

  if (cct->_conf->osd_fast_shutdown) {
    // first, stop new task from being taken from op_shardedwq
    // and clear all pending tasks
    // 快速清理分支关闭工作入口并丢弃调度器里的积压项。
    op_shardedwq.stop_for_fast_shutdown();

    utime_t  start_time_timer = ceph_clock_now();
    // 分别在各自锁的保护下关闭两组周期任务。
    tick_timer.shutdown();
    {
      std::lock_guard l(tick_timer_lock);
      tick_timer_without_osd_lock.shutdown();
    }

    // unregister commands
    cct->get_admin_socket()->unregister_commands(asok_hook);
    delete asok_hook;
    asok_hook = nullptr;

    cct->get_admin_socket()->unregister_commands(test_ops_hook);
    delete test_ops_hook;
    test_ops_hook = nullptr;

    // 释放全局锁后再等操作线程退出，避免阻塞需要此锁的工作。
    osd_lock.unlock();
    utime_t  start_time_osd_drain = ceph_clock_now();

    // then, wait on osd_op_tp to drain (TBD: should probably add a timeout)
    // 等线程池排空后停止线程，再结束层级代理。
    osd_op_tp.drain();
    osd_op_tp.stop();

    dout(10) << "stopping agent" << dendl;
    service.agent_stop();

    utime_t  start_time_umount = ceph_clock_now();
    // 通知后端进入快速退出流程，并在卸载前停止剩余计时活动。
    store->prepare_for_fast_shutdown();
    service.fast_shutdown();
    std::lock_guard lock(osd_lock);
    // TBD: assert in allocator that nothing is being add
    store->umount();

    utime_t end_time = ceph_clock_now();
    dout(0) <<"Fast Shutdown duration total     :" << end_time              - start_time_func       << " seconds" << dendl;
    if (cct->_conf->osd_fast_shutdown_timeout &&
        end_time - start_time_func > cct->_conf->osd_fast_shutdown_timeout) {
      dout(0) << "Fast Shutdown duration exceeded :" << cct->_conf->osd_fast_shutdown_timeout       << " seconds"
              << dendl;
    }
    dout(0) <<"Fast Shutdown duration osd_drain :" << start_time_umount     - start_time_osd_drain  << " seconds" << dendl;
    dout(0) <<"Fast Shutdown duration umount    :" << end_time              - start_time_umount     << " seconds" << dendl;
    dout(0) <<"Fast Shutdown duration timer     :" << start_time_osd_drain  - start_time_timer      << " seconds" << dendl;
    cct->_log->flush();

    // now it is safe to exit
    _exit(0);
  }

  // 常规退出先关闭能够再次投递后台工作的服务计时器。
  service.start_shutdown();

  // stop sending work to pgs.  this just prevents any new work in _process
  // from racing with on_shutdown and potentially entering the pg after.
  // 第一轮排空防止工作线程在 PG 关闭过程中再次进入 PG。
  op_shardedwq.drain();

  // Shutdown PGs
  {
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    // 逐个关闭 PG，此阶段保证事务已提交给存储队列，尚未等到提交回调。
    for (auto pg : pgs) {
      pg->shutdown();
    }
    // pg->shutdown() waits until the PG's transactions are submitted,
    // not until they commit. The map that marks this OSD down starts a
    // new interval in each PG just now, and the on-commit callback of
    // that transaction holds the PG (FlushState). Should it reach the
    // shard's context queue after the op threads stopped, it would keep
    // the PG, and through it the PG's collection, past the PG's detach
    // and the store's umount
    // 在线程池仍能消费提交回调时逐集合等待最后一批事务提交。
    for (auto pg : pgs) {
      if (wait_for_commit(pg->ch)) {
	dout(10) << "waited for the last commits of " << pg->pg_id << dendl;
      }
    }
  }

  // drain op queue again (in case PGs requeued something)
  // PG 关闭期间可能重新入队，第二轮排空后才继续拆除线程。
  op_shardedwq.drain();

  // unregister commands
  cct->get_admin_socket()->unregister_commands(asok_hook);
  delete asok_hook;
  asok_hook = nullptr;

  cct->get_admin_socket()->unregister_commands(test_ops_hook);
  delete test_ops_hook;
  test_ops_hook = nullptr;

  // 放开全局锁再唤醒并等待心跳线程退出。
  osd_lock.unlock();

  {
    // 心跳锁内同时设置退出标志、通知睡眠线程并清空对端。
    std::lock_guard l{heartbeat_lock};
    heartbeat_stop = true;
    heartbeat_cond.notify_all();
    heartbeat_peers.clear();
  }
  // 离开心跳锁再等待线程结束，随后断开前后端连接。
  heartbeat_thread.join();

  hb_back_server_messenger->mark_down_all();
  hb_front_server_messenger->mark_down_all();
  hb_front_client_messenger->mark_down_all();
  hb_back_client_messenger->mark_down_all();

  // 清空线程池并停止消费者，随后停止代理并等启动回调排空。
  osd_op_tp.drain();
  osd_op_tp.stop();
  dout(10) << "op sharded tp stopped" << dendl;

  dout(10) << "stopping agent" << dendl;
  service.agent_stop();

  // 启动回调也要取得全局锁，因此在重新加锁之前等待。
  boot_finisher.wait_for_empty();

  osd_lock.lock();

  boot_finisher.stop();
  purged_snaps_scrub_finisher.stop();
  reset_heartbeat_peers(true);

  // 两组定时器分别停用，避免继续订阅地图和调度恢复。
  tick_timer.shutdown();

  {
    std::lock_guard l(tick_timer_lock);
    tick_timer_without_osd_lock.shutdown();
  }

  // note unmount epoch
  dout(10) << "noting clean unmount in epoch " << get_osdmap_epoch() << dendl;
  // 将本轮挂载版本和清洁进度写入最后的超级块事务。
  superblock.mounted = service.get_boot_epoch();
  superblock.clean_thru = get_osdmap_epoch();
  ObjectStore::Transaction t;
  write_superblock(cct, superblock, t);
  int r = store->queue_transaction(service.meta_ch, std::move(t));
  // 保留排队错误作为最终返回值，仍继续后续资源清理。
  if (r) {
    derr << "OSD::shutdown: error writing superblock: "
	 << cpp_strerror(r) << dendl;
  }


  // 先排空名额回调，减少解除 PG 绑定后仍被引用的机会。
  service.shutdown_reserver();

  // Remove PGs
#ifdef PG_DEBUG_REFS
  service.dump_live_pgids();
#endif
  while (true) {
    vector<PGRef> pgs;
    // 批量持有强引用并从槽位摘除，直到没有待清理的 PG。
    _get_pgs(&pgs, true);
    if (pgs.empty()) {
      break;
    }
    for (auto& pg : pgs) {
      if (pg->is_deleted()) {
	continue;
      }
      dout(20) << " kicking pg " << pg << dendl;
      // 在 PG 锁内核对剩余引用，并在卸载前释放集合句柄。
      pg->lock();
      if (pg->get_num_ref() != 1) {
	derr << "pgid " << pg->get_pgid() << " has ref count of "
	     << pg->get_num_ref() << dendl;
#ifdef PG_DEBUG_REFS
	pg->dump_live_ids();
#endif
	if (cct->_conf->osd_shutdown_pgref_assert) {
	  ceph_abort();
	}
      }
      pg->ch.reset();
      pg->unlock();
    }
  }
#ifdef PG_DEBUG_REFS
  service.dump_live_pgids();
#endif

  // 撤销配置观察者时暂放全局锁，避免与正在进入的配置回调互等。
  osd_lock.unlock();
  cct->_conf.remove_observer(this);
  osd_lock.lock();

  // 释放元数据集合，按配置决定是否再刷新日志。
  service.meta_ch.reset();

  dout(10) << "syncing store" << dendl;
  enable_disable_fuse(true);

  if (cct->_conf->osd_journal_flush_on_shutdown) {
    dout(10) << "flushing journal" << dendl;
    store->flush_journal();
  }

  // 停止监视器通信后在各自锁内撤销全局和分片地图。
  monc->shutdown();
  osd_lock.unlock();
  {
    std::unique_lock l{map_lock};
    set_osdmap(OSDMapRef());
  }
  for (auto s : shards) {
    std::lock_guard l(s->osdmap_lock);
    s->shard_osdmap = OSDMapRef();
  }
  // 关闭内部客户端及回调线程，再卸载并释放存储。
  service.shutdown();

  std::lock_guard lock(osd_lock);
  store->umount();
  store.reset();
  dout(10) << "Store synced" << dendl;

  // 最后停止跟踪器、对象类和各条消息通道。
  op_tracker.on_shutdown();

  ClassHandler::get_instance().shutdown();
  client_messenger->shutdown();
  cluster_messenger->shutdown();
  hb_front_client_messenger->shutdown();
  hb_back_client_messenger->shutdown();
  objecter_messenger->shutdown();
  hb_front_server_messenger->shutdown();
  hb_back_server_messenger->shutdown();

  utime_t duration = ceph_clock_now() - start_time_func;
  dout(0) <<"Slow Shutdown duration:" << duration << " seconds" << dendl;


  return r;
}

// 同步等待监视器命令，首次找不到节点时尝试补建后再进循环。
int OSD::mon_cmd_maybe_osd_create(string &&cmd)
{
  bool created = false;
  while (true) {
    dout(10) << __func__ << " cmd: " << cmd << dendl;
    C_SaferCond w;
    string outs;
    monc->start_mon_command({std::move(cmd)}, {}, NULL, &outs, &w);
    int r = w.wait();
    if (r < 0) {
      // 只对首次对象不存在的错误发起创建，其他错误直接上交。
      if (r == -ENOENT && !created) {
	string newcmd = "{\"prefix\": \"osd create\", \"id\": " + stringify(whoami)
	  + ", \"uuid\": \"" + stringify(superblock.osd_fsid) + "\"}";
	C_SaferCond w;
	string outs;
	monc->start_mon_command({std::move(newcmd)}, {}, NULL, &outs, &w);
	int r = w.wait();
	// 补建失败不再重试，成功后设置标志避免反复创建。
	if (r < 0) {
	  derr << __func__ << " fail: osd does not exist and created failed: "
	       << cpp_strerror(r) << dendl;
	  return r;
	}
	created = true;
	continue;
      }
      derr << __func__ << " fail: '" << outs << "': " << cpp_strerror(r) << dendl;
      return r;
    }
    break;
  }

  return 0;
}

// 启动时按开关将本机权重和位置交给监视器更新。
int OSD::update_crush_location()
{
  if (!cct->_conf->osd_crush_update_on_start) {
    dout(10) << __func__ << " osd_crush_update_on_start = false" << dendl;
    return 0;
  }

  char weight[32];
  // 显式非负权重优先，否则读取存储总字节数并按二的四十次方折算。
  if (cct->_conf->osd_crush_initial_weight >= 0) {
    snprintf(weight, sizeof(weight), "%.4lf", cct->_conf->osd_crush_initial_weight);
  } else {
    struct store_statfs_t st;
    osd_alert_list_t alerts;
    int r = store->statfs(&st, &alerts);
    // 无法取得容量时返回错误，不提交推算出的权重。
    if (r < 0) {
      derr << "statfs: " << cpp_strerror(r) << dendl;
      return r;
    }
    snprintf(weight, sizeof(weight), "%.4lf",
	     std::max(.00001,
		      double(st.total) /
		      double(1ull << 40 /* TB */)));
  }

  dout(10) << __func__ << " crush location is " << cct->crush_location << dendl;

  string cmd =
    string("{\"prefix\": \"osd crush create-or-move\", ") +
    string("\"id\": ") + stringify(whoami) + ", " +
    string("\"weight\":") + weight + ", " +
    string("\"args\": [") + stringify(cct->crush_location) + "]}";
  return mon_cmd_maybe_osd_create(std::move(cmd));
}

// 按启动策略设置设备类别，优先采用存储中显式记录的类别。
int OSD::update_crush_device_class()
{
  if (!cct->_conf->osd_class_update_on_start) {
    dout(10) << __func__ << " osd_class_update_on_start = false" << dendl;
    return 0;
  }

  string device_class;
  int r = store->read_meta("crush_device_class", &device_class);
  // 元数据缺失或为空时回退到后端默认值，两者都空则跳过。
  if (r < 0 || device_class.empty()) {
    device_class = store->get_default_device_class();
  }

  if (device_class.empty()) {
    dout(20) << __func__ << " no device class stored locally" << dendl;
    return 0;
  }

  string cmd =
    string("{\"prefix\": \"osd crush set-device-class\", ") +
    string("\"class\": \"") + device_class + string("\", ") +
    string("\"ids\": [\"") + stringify(whoami) + string("\"]}");

  r = mon_cmd_maybe_osd_create(std::move(cmd));
  // 监视器返回忙时允许启动继续，其余结果传给调用方。
  if (r == -EBUSY) {
    // good, already bound to a device-class
    return 0;
  } else {
    return r;
  }
}


// 独立解码键值副本和对象正文，再按可读性与地图版本选择超级块。
int OSD::read_superblock()
{
  // Read superblock from both object data and omap metadata
  // for better robustness.
  // Use the most recent superblock replica if obtained versions
  // mismatch.
  bufferlist bl;

  set<string> keys;
  keys.insert(OSD_SUPERBLOCK_OMAP_KEY);
  map<string, bufferlist> vals;
  OSDSuperblock super_omap;
  OSDSuperblock super_disk;
  // 先单独读取超级块键，把缺失值和解码异常标记为不可用。
  int r_omap = store->omap_get_values(
    service.meta_ch, OSD_SUPERBLOCK_GOBJECT, keys, &vals);
  if (r_omap >= 0 && vals.size() > 0) {
    try {
      auto p = vals.begin()->second.cbegin();
      decode(super_omap, p);
    } catch(...) {
      derr << __func__ << " omap replica is corrupted."
            << dendl;
      r_omap = -EFAULT;
    }
  } else {
    derr << __func__ << " omap replica is missing."
         << dendl;
    r_omap = -ENOENT;
  }
  // 无论键值副本是否成功，都再读取正文以便比较版本。
  int r_disk = store->read(service.meta_ch, OSD_SUPERBLOCK_GOBJECT, 0, 0, bl);
  if (r_disk >= 0) {
    try {
      auto p = bl.cbegin();
      decode(super_disk, p);
    } catch(...) {
      derr << __func__ << " disk replica is corrupted."
            << dendl;
      r_disk = -EFAULT;
    }
  } else {
    derr << __func__ << " disk replica is missing."
         << dendl;
    r_disk = -ENOENT;
  }

  // 只有一份可读时采用该份，两份都失败时统一报告不存在。
  if (r_omap >= 0 && r_disk < 0) {
    std::swap(superblock, super_omap);
    dout(1) << __func__ << " got omap replica but failed to get disk one."
            << dendl;
  } else if (r_omap < 0 && r_disk >= 0) {
    std::swap(superblock, super_disk);
    dout(1) << __func__ << " got disk replica but failed to get omap one."
            << dendl;
  } else if (r_omap < 0 && r_disk < 0) {
    // error to be logged by the caller
    return -ENOENT;
  } else {
    // 两份都可读时先选键值副本，仅当正文版本更高才替换。
    std::swap(superblock, super_omap); // let omap be the primary source
    if (superblock.current_epoch != super_disk.current_epoch) {
      derr << __func__ << " got mismatching superblocks, omap:"
           << superblock << " vs. disk:" << super_disk
           << dendl;
      if (superblock.current_epoch < super_disk.current_epoch) {
        std::swap(superblock, super_disk);
        dout(0) << __func__ << " using disk superblock"
                << dendl;
      } else {
        dout(0) << __func__ << " using omap superblock"
                << dendl;
      }
    }
  }

  dout(10) << "read_superblock " << superblock << dendl;
  return 0;
}

// 启动时按集合扫描排序靠前的临时对象并分批排队删除。
void OSD::clear_temp_objects()
{
  dout(10) << __func__ << dendl;
  vector<coll_t> ls;
  store->list_collections(ls);
  for (vector<coll_t>::iterator p = ls.begin(); p != ls.end(); ++p) {
    spg_t pgid;
    // 只处理 PG 集合，跳过元数据等其他集合。
    if (!p->is_pg(&pgid))
      continue;

    // list temp objects
    dout(20) << " clearing temps in " << *p << " pgid " << pgid << dendl;

    vector<ghobject_t> temps;
    ghobject_t next;
    while (1) {
      vector<ghobject_t> objects;
      auto ch = store->open_collection(*p);
      ceph_assert(ch);
      // 从上批返回的游标继续，单次枚举量取后端建议值。
      store->collection_list(ch, next, ghobject_t::get_max(),
			     store->get_ideal_list_max(),
			     &objects, &next);
      if (objects.empty())
	break;
      vector<ghobject_t>::iterator q;
      for (q = objects.begin(); q != objects.end(); ++q) {
	// Hammer set pool for temps to -1, so check for clean-up
	// 收集临时标记及特殊池编号的对象，遇到普通对象就结束前缀扫描。
	if (q->hobj.is_temp() || (q->hobj.pool == -1)) {
	  temps.push_back(*q);
	} else {
	  break;
	}
      }
      // If we saw a non-temp object and hit the break above we can
      // break out of the while loop too.
      // 本批遇到普通对象时后续页也无需再枚举。
      if (q != objects.end())
	break;
    }
    if (!temps.empty()) {
      ObjectStore::Transaction t;
      unsigned removed = 0;
      for (vector<ghobject_t>::iterator q = temps.begin(); q != temps.end(); ++q) {
	dout(20) << "  removing " << *p << " object " << *q << dendl;
	t.remove(*p, *q);
        // 超过目标数量即移交这一批并重置事务与计数。
        if (++removed > cct->_conf->osd_target_transaction_size) {
          store->queue_transaction(service.meta_ch, std::move(t));
          t = ObjectStore::Transaction();
          removed = 0;
        }
      }
      // 遍历结束后仍有余项时补交最后一批。
      if (removed) {
        store->queue_transaction(service.meta_ch, std::move(t));
      }
    }
  }
}

// 分批移除遗留集合中的快照索引和对象，最后等待集合删除提交。
void OSD::recursive_remove_collection(CephContext* cct,
				      ObjectStore *store, spg_t pgid,
				      coll_t tmp)
{
  OSDriver driver(
    store,
    coll_t(),
    make_snapmapper_oid());

  ObjectStore::CollectionHandle ch = store->open_collection(tmp);
  ObjectStore::Transaction t;
  SnapMapper mapper(cct, &driver, 0, 0, 0, pgid.shard);

  ghobject_t next;
  int max = cct->_conf->osd_target_transaction_size;
  vector<ghobject_t> objects;
  objects.reserve(max);
  // 沿存储返回的游标继续枚举，每轮最多取配置的目标对象数。
  while (true) {
    objects.clear();
    store->collection_list(ch, next, ghobject_t::get_max(),
      max, &objects, &next);
    generic_dout(10) << __func__ << " " << objects << dendl;
    if (objects.empty())
      break;
    for (auto& p: objects) {
      // 在同一事务中撤销对象的快照映射并删除对象。
      OSDriver::OSTransaction _t(driver.get_transaction(&t));
      int r = mapper.remove_oid(p.hobj, &_t);
      // 缺少映射可继续清理，其他错误不能忽略。
      if (r != 0 && r != -ENOENT)
        ceph_abort();
      t.remove(tmp, p);
    }
    // 每批移交后重新构造事务，避免所有对象常驻一批。
    int r = store->queue_transaction(ch, std::move(t));
    ceph_assert(r == 0);
    t = ObjectStore::Transaction();
  }
  // 对象清空后才将删除集合排入同一集合的事务序列。
  t.remove_collection(tmp);
  int r = store->queue_transaction(ch, std::move(t));
  ceph_assert(r == 0);

  C_SaferCond waiter;
  // 若尚未全部提交则等待回调，已完成时无需再等。
  if (!ch->flush_commit(&waiter)) {
    waiter.wait();
  }
}


// ======================================================
// PG's

// 根据创建时布局构造 PG 实例，集合打开与槽位注册由调用方负责。
PG* OSD::_make_pg(
  OSDMapRef createmap,
  spg_t pgid)
{
  dout(10) << __func__ << " " << pgid << dendl;
  pg_pool_t pi;
  map<string,string> ec_profile;
  string name;
  // 优先读取创建图中的池名、配置及纠删码参数。
  if (createmap->have_pg_pool(pgid.pool())) {
    pi = *createmap->get_pg_pool(pgid.pool());
    name = createmap->get_pool_name(pgid.pool());
    if (pi.is_erasure()) {
      ec_profile = createmap->get_erasure_code_profile(pi.erasure_code_profile);
    }
  } else {
    // pool was deleted; grab final pg_pool_t off disk.
    // 已删池的遗留 PG 依赖删池时写入的最终配置。
    ghobject_t oid = make_final_pool_info_oid(pgid.pool());
    bufferlist bl;
    int r = store->read(service.meta_ch, oid, 0, 0, bl);
    // 取不到最后的池定义就无法重建该 PG。
    if (r < 0) {
      derr << __func__ << " missing pool " << pgid.pool() << " tombstone"
	   << dendl;
      return nullptr;
    }
    ceph_assert(r >= 0);
    auto p = bl.cbegin();
    decode(pi, p);
    decode(name, p);
    // 旧记录缺少编码配置字段时也返回空，避免按错误布局加载。
    if (p.end()) { // dev release v13.0.2 did not include ec_profile
      derr << __func__ << " missing ec_profile from pool " << pgid.pool()
	   << " tombstone" << dendl;
      return nullptr;
    }
    decode(ec_profile, p);
  }
  PGPool pool(createmap, pgid.pool(), pi, name);
  PG *pg;
  // 副本池和纠删码池共用日志型 PG 实现，缓存按调度分片选择。
  if (pi.type == pg_pool_t::TYPE_REPLICATED ||
      pi.type == pg_pool_t::TYPE_ERASURE)
    pg = new PrimaryLogPG(&service, createmap, pool, ec_profile, pgid, lookup_ec_extent_cache_lru(pgid));
  else
    ceph_abort();
  return pg;
}

// 逐分片收集仍存在的 PG 强引用，可选地同时解除槽位绑定。
void OSD::_get_pgs(vector<PGRef> *v, bool clear_too)
{
  v->clear();
  v->reserve(get_num_pgs());
  for (auto& s : shards) {
    // 一次只锁一个分片，所得列表并非所有分片同一时刻的快照。
    std::lock_guard l(s->shard_lock);
    for (auto& j : s->pg_slots) {
      // 跳过空占位和已删除实例，确保先持有引用再按需摘除。
      if (j.second->pg &&
	  !j.second->pg->is_deleted()) {
	v->push_back(j.second->pg);
	if (clear_too) {
	  s->_detach_pg(j.second.get());
	}
      }
    }
  }
}

// 只收集可用 PG 的标识，供换图后逐个投递推进事件。
void OSD::_get_pgids(vector<spg_t> *v)
{
  v->clear();
  v->reserve(get_num_pgs());
  for (auto& s : shards) {
    // 在分片锁内同步检查绑定和删除状态，不携带 PG 锁跨越分片。
    std::lock_guard l(s->shard_lock);
    for (auto& j : s->pg_slots) {
      if (j.second->pg &&
	  !j.second->pg->is_deleted()) {
	v->push_back(j.first);
      }
    }
  }
}

// 把启动时从磁盘载入的 PG 注册到其工作项将要访问的槽位。
void OSD::register_pg(PGRef pg)
{
  spg_t pgid = pg->get_pgid();
  uint32_t shard_index = pgid.hash_to_shard(num_shards);
  auto sdata = shards[shard_index];
  // 在分片锁内创建唯一槽位并建立双向关联和版本索引。
  std::lock_guard l(sdata->shard_lock);
  auto r = sdata->pg_slots.emplace(pgid, make_unique<OSDShardPGSlot>());
  ceph_assert(r.second);
  auto *slot = r.first->second.get();
  dout(20) << __func__ << " " << pgid << " " << pg << dendl;
  sdata->_attach_pg(slot, pg.get());
}

// 仅当 PG 仍在且没有合并依赖时完成删除路径的解绑。
bool OSD::try_finish_pg_delete(PG *pg, unsigned old_pg_num)
{
  auto sdata = pg->osd_shard;
  ceph_assert(sdata);
  {
    // 在同一分片锁内核对槽位并摘除，避免与合并准备交错。
    std::lock_guard l(sdata->shard_lock);
    auto p = sdata->pg_slots.find(pg->pg_id);
    if (p == sdata->pg_slots.end() ||
	!p->second->pg) {
      dout(20) << __func__ << " " << pg->pg_id << " not found" << dendl;
      return false;
    }
    // 已被合并流程预留时不能提前移走来源或目标。
    if (p->second->waiting_for_merge_epoch) {
      dout(20) << __func__ << " " << pg->pg_id << " waiting for merge" << dendl;
      return false;
    }
    dout(20) << __func__ << " " << pg->pg_id << " " << pg << dendl;
    sdata->_detach_pg(p->second.get());
  }

  // 退出本分片锁后逐个撤销各分片中该父项的分裂占位。
  for (auto shard : shards) {
    shard->unprime_split_children(pg->pg_id, old_pg_num);
  }

  // update pg count now since we might not get an osdmap any time soon.
  // 解绑成功后才按原角色扣减计数。
  if (pg->is_primary())
    service.logger->dec(l_osd_pg_primary);
  else if (pg->is_nonprimary())
    service.logger->dec(l_osd_pg_replica); // misnomver
  else
    service.logger->dec(l_osd_pg_stray);

  return true;
}

// 用与请求调度相同的哈希选择纠删码范围缓存。
ECExtentCache::LRU &OSD::lookup_ec_extent_cache_lru(spg_t pgid) const
{
  uint32_t shard_index = pgid.hash_to_shard(num_shards);
  auto sdata = shards[shard_index];
  return sdata->ec_extent_cache_lru;
}

// 仅在分片锁内取得 PG 引用，返回时尚未锁定 PG。
PGRef OSD::_lookup_pg(spg_t pgid)
{
  uint32_t shard_index = pgid.hash_to_shard(num_shards);
  auto sdata = shards[shard_index];
  std::lock_guard l(sdata->shard_lock);
  auto p = sdata->pg_slots.find(pgid);
  // 槽不存在和仅有等待占位两种情况都可能返回空。
  if (p == sdata->pg_slots.end()) {
    return nullptr;
  }
  return p->second->pg;
}

// 先取强引用再等 PG 锁，避免持分片锁阻塞在 PG 上。
PGRef OSD::_lookup_lock_pg(spg_t pgid)
{
  PGRef pg = _lookup_pg(pgid);
  if (!pg) {
    return nullptr;
  }
  pg->lock();
  // 等锁期间可能已经删除，失败时必须释放刚取得的锁。
  if (!pg->is_deleted()) {
    return pg;
  }
  pg->unlock();
  return nullptr;
}

// 向调用方交付已锁定的存活 PG，查找失败不留下锁。
PGRef OSD::lookup_lock_pg(spg_t pgid)
{
  return _lookup_lock_pg(pgid);
}

// 从元数据和集合重建本机 PG，并连接到各自的提交回调队列。
void OSD::load_pgs()
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  dout(0) << "load_pgs" << dendl;

  {
    auto pghist = make_pg_num_history_oid();
    bufferlist bl;
    int r = store->read(service.meta_ch, pghist, 0, 0, bl, 0);
    // 读到非空历史才恢复各池的 PG 数变化，后续追图依赖这些记录。
    if (r >= 0 && bl.length() > 0) {
      auto p = bl.cbegin();
      decode(pg_num_history, p);
    }
    dout(20) << __func__ << " pg_num_history " << pg_num_history << dendl;
  }

  vector<coll_t> ls;
  int r = store->list_collections(ls);
  if (r < 0) {
    derr << "failed to list pgs: " << cpp_strerror(-r) << dendl;
  }

  int num = 0;
  // 逐集合区分待清理残留、非 PG 元数据和正常 PG。
  for (vector<coll_t>::iterator it = ls.begin();
       it != ls.end();
       ++it) {
    spg_t pgid;
    // 临时集合或已有移除标志的 PG 继续执行中断的清理。
    if (it->is_temp(&pgid) ||
       (it->is_pg(&pgid) && PG::_has_removal_flag(store.get(), pgid))) {
      dout(10) << "load_pgs " << *it
	       << " removing, legacy or flagged for removal pg" << dendl;
      recursive_remove_collection(cct, store.get(), pgid, *it);
      continue;
    }

    if (!it->is_pg(&pgid)) {
      dout(10) << "load_pgs ignoring unrecognized " << *it << dendl;
      continue;
    }

    dout(10) << "pgid " << pgid << " coll " << coll_t(pgid) << dendl;
    epoch_t map_epoch = 0;
    // 先窥读磁盘记录的地图版本，以便按原布局解释 PG 状态。
    int r = PG::peek_map_epoch(store.get(), pgid, &map_epoch);
    // 无法取得版本时跳过该集合，不能据此假设它属于当前版本。
    if (r < 0) {
      derr << __func__ << " unable to peek at " << pgid << " metadata, skipping"
	   << dendl;
      continue;
    }

    PGRef pg;
    if (map_epoch > 0) {
      OSDMapRef pgosdmap = service.try_get_map(map_epoch);
      // 缺图且池已删除时跳过，仍在使用的池缺图则中止加载。
      if (!pgosdmap) {
	if (!get_osdmap()->have_pg_pool(pgid.pool())) {
	  derr << __func__ << ": could not find map for epoch " << map_epoch
	       << " on pg " << pgid << ", but the pool is not present in the "
	       << "current map, so this is probably a result of bug 10617.  "
	       << "Skipping the pg for now, you can use ceph-objectstore-tool "
	       << "to clean it up later." << dendl;
	  continue;
	} else {
	  derr << __func__ << ": have pgid " << pgid << " at epoch "
	       << map_epoch << ", but missing map.  Crashing."
	       << dendl;
	  ceph_abort_msg("Missing map in load_pgs");
	}
      }
      pg = _make_pg(pgosdmap, pgid);
    } else {
      // 版本为零的旧记录以当前图构造实例。
      pg = _make_pg(get_osdmap(), pgid);
    }
    // 无法重建池配置时沿集合删除路径清理遗留数据。
    if (!pg) {
      recursive_remove_collection(cct, store.get(), pgid, *it);
      continue;
    }

    // there can be no waiters here, so we don't call _wake_pg_slot

    // 持 PG 锁打开集合并恢复状态，此时尚未向调度器公开。
    pg->lock();
    pg->ch = store->open_collection(pg->coll);

    // read pg state, log
    pg->read_state(store.get());

    // 磁盘状态表明 PG 不存在时先释放句柄和锁，再清空集合。
    if (pg->dne())  {
      dout(10) << "load_pgs " << *it << " deleting dne" << dendl;
      pg->ch = nullptr;
      pg->unlock();
      recursive_remove_collection(cct, store.get(), pgid, *it);
      continue;
    }
    {
      uint32_t shard_index = pgid.hash_to_shard(shards.size());
      ceph_assert(NULL != shards[shard_index]);
      // BlueStore 把集合的异步应用和提交回调都送往此分片，MemStore 忽略这项设置。
      store->set_collection_commit_queue(pg->coll, &(shards[shard_index]->context_queue));
    }

    dout(10) << __func__ << " loaded " << *pg << dendl;
    pg->unlock();

    // 状态加载完成并释放 PG 锁后再注册槽位。
    register_pg(pg);
    ++num;
  }
  dout(0) << __func__ << " opened " << num << " pgs" << dendl;
}


// 从创建事件构造带锁的 PG，拒绝或延期时返回空引用。
PGRef OSD::handle_pg_create_info(const OSDMapRef& osdmap,
				 const PGCreateInfo *info)
{
  spg_t pgid = info->pgid;

  // 达到本机数量限制时只记录延期需求，暂不分配集合。
  if (maybe_wait_for_max_pg(osdmap, pgid, info->by_mon)) {
    dout(10) << __func__ << " hit max pg, dropping" << dendl;
    return nullptr;
  }

  // 创建身份按事件版本计算，是否仍允许监视器创建则看当前图。
  OSDMapRef startmap = get_map(info->epoch);

  if (info->by_mon) {
    int64_t pool_id = pgid.pgid.pool();
    const pg_pool_t *pool = osdmap->get_pg_pool(pool_id);
    // 事件排队期间池已删除时放弃创建。
    if (!pool) {
      dout(10) << __func__ << " ignoring " << pgid << ", pool dne" << dendl;
      return nullptr;
    }
    // 支持创建标志的集群还要排除已经结束创建阶段的旧请求。
    if (osdmap->require_osd_release >= ceph_release_t::nautilus &&
	!pool->has_flag(pg_pool_t::FLAG_CREATING)) {
      // this ensures we do not process old creating messages after the
      // pool's initial pgs have been created (and pg are subsequently
      // allowed to split or merge).
      dout(20) << __func__ << "  dropping " << pgid
	       << "create, pool does not have CREATING flag set" << dendl;
      return nullptr;
    }
  }

  int up_primary, acting_primary;
  vector<int> up, acting;
  // 从起始图还原期望布局、实际布局及各自的主副本。
  startmap->pg_to_up_acting_osds(
    pgid.pgid, &up, &up_primary, &acting, &acting_primary);

  const pg_pool_t* pp = startmap->get_pg_pool(pgid.pool());
  if (pp->has_flag(pg_pool_t::FLAG_EC_OVERWRITES) &&
      store->get_type() != "bluestore") {
    clog->warn() << "pg " << pgid
		 << " is at risk of silent data corruption: "
		 << "the pool allows ec overwrites but is not stored in "
		 << "bluestore, so deep scrubbing will not detect bitrot";
  }
  PeeringCtx rctx;
  // 在同一事务内建立集合和磁盘元数据，分裂位数由起始布局决定。
  create_pg_collection(
    rctx.transaction, pgid, pgid.get_split_bits(pp->get_pg_num()));
  init_pg_ondisk(rctx.transaction, pgid, pp);

  // 结合本机编号和分片号求实际角色，区分同一 PG 的不同分片。
  int role = startmap->calc_pg_role(pg_shard_t(whoami, pgid.shard), acting);

  PGRef pg = _make_pg(startmap, pgid);
  pg->ch = store->create_new_collection(pg->coll);

  {
    uint32_t shard_index = pgid.hash_to_shard(shards.size());
    ceph_assert(NULL != shards[shard_index]);
    // BlueStore 也能在新集合登记表中绑定队列，使创建事务的回调进入目标分片。
    store->set_collection_commit_queue(pg->coll, &(shards[shard_index]->context_queue));
  }

  // 首次加锁后初始化角色、历史和过去区间，锁一直交给调用者。
  pg->lock(true);

  // we are holding the shard lock
  ceph_assert(!pg->is_deleted());

  pg->init(
    role,
    up,
    up_primary,
    acting,
    acting_primary,
    info->history,
    info->past_intervals,
    rctx.transaction);

  pg->init_collection_pool_opts();

  if (pg->is_primary()) {
    std::lock_guard locker{m_perf_queries_lock};
    pg->set_dynamic_perf_stats_queries(m_perf_queries);
  }

  // 驱动初始化和首版激活，让状态机把消息和写入放进同一上下文。
  pg->handle_initialize(rctx);
  pg->handle_activate_map(rctx, startmap->get_epoch());

  // 移交创建事务后即可返回带锁引用，提交回调可能尚未执行。
  dispatch_context(rctx, pg.get(), osdmap, nullptr);

  dout(10) << __func__ << " new pg " << *pg << dendl;
  return pg;
}

// 达到硬上限时按创建来源登记不同的重试线索。
bool OSD::maybe_wait_for_max_pg(const OSDMapRef& osdmap,
				spg_t pgid,
				bool is_mon_create)
{
  const auto max_pgs_per_osd =
    (cct->_conf.get_val<uint64_t>("mon_max_pg_per_osd") *
     cct->_conf.get_val<double>("osd_max_pg_per_osd_hard_ratio"));

  // 数量严格小于阈值才立即放行。
  if (num_pgs < max_pgs_per_osd) {
    return false;
  }

  // 与恢复创建及切图清理共同保护延期记录。
  std::lock_guard l(pending_creates_lock);
  // 监视器来源只累计次数，后续靠重新订阅取得创建消息。
  if (is_mon_create) {
    pending_creates_from_mon++;
  } else {
    // 对端来源按分片标识去重，同时记下当时本机是否为主。
    bool is_primary = osdmap->get_pg_acting_role(pgid, whoami) == 0;
    pending_creates_from_osd.emplace(pgid, is_primary);
  }
  dout(1) << __func__ << " withhold creation of pg " << pgid
	  << ": " << num_pgs << " >= "<< max_pgs_per_osd << dendl;
  return true;
}

// to re-trigger a peering, we have to twiddle the pg mapping a little bit,
// see PG::should_restart_peering(). OSDMap::pg_to_up_acting_osds() will turn
// to up set if pg_temp is empty. so an empty pg_temp won't work.
// 构造变化后的临时副本列表，用于重新触发延期 PG 的对等协商。
static vector<int32_t> twiddle(const vector<int>& acting, const OSDMapRef& osdmap, pg_t pgid) {
  vector<int32_t> twiddled;
  // 多副本只保留首项，否则添加占位使列表区别于原布局。
  if (acting.size() > 1) {
    twiddled = {acting[0]};
  } else {
    twiddled = vector<int32_t>(acting.begin(), acting.end());
    twiddled.push_back(-1);
  }
  
  // Optimized EC does not cope with pg temp with a mismatched size.
  // Only resize for EC pools with optimizations enabled.
  const pg_pool_t *pool = osdmap->get_pg_pool(pgid.pool());
  // 开启优化的纠删码池需将位置补齐到池宽度。
  if (pool && pool->is_erasure() && pool->allows_ecoptimizations()) {
    unsigned pool_size = pool->get_size();
    if (twiddled.size() < pool_size) {
      twiddled.resize(pool_size, CRUSH_ITEM_NONE);
    }
  }
  
  return twiddled;
}

// 有空位后重新订阅创建请求，并为延期的对端请求申请临时布局。
void OSD::resume_creating_pg()
{
  bool do_sub_pg_creates = false;
  bool have_pending_creates = false;
  {
    const auto max_pgs_per_osd =
      (cct->_conf.get_val<uint64_t>("mon_max_pg_per_osd") *
       cct->_conf.get_val<double>("osd_max_pg_per_osd_hard_ratio"));
    // 仍处于硬上限时保留全部延期记录。
    if (max_pgs_per_osd <= num_pgs) {
      // this could happen if admin decreases this setting before a PG is removed
      return;
    }
    unsigned spare_pgs = max_pgs_per_osd - num_pgs;
    // 在延期锁内优先用空位抵扣监视器来源，再处理对端来源。
    std::lock_guard l(pending_creates_lock);
    if (pending_creates_from_mon > 0) {
      dout(20) << __func__ << " pending_creates_from_mon "
	       << pending_creates_from_mon << dendl;
      do_sub_pg_creates = true;
      // 待补数量覆盖全部空位时本轮不再触发对端创建。
      if (pending_creates_from_mon >= spare_pgs) {
	spare_pgs = pending_creates_from_mon = 0;
      } else {
	spare_pgs -= pending_creates_from_mon;
	pending_creates_from_mon = 0;
      }
    }
    auto pg = pending_creates_from_osd.cbegin();
    // 每消费一个空位就按最新实际布局构造一次强制临时映射请求。
    while (spare_pgs > 0 && pg != pending_creates_from_osd.cend()) {
      dout(20) << __func__ << " pg " << pg->first << dendl;
      vector<int> acting;
      get_osdmap()->pg_to_up_acting_osds(pg->first.pgid, nullptr, nullptr, &acting, nullptr);
      service.queue_want_pg_temp(pg->first.pgid, twiddle(acting, get_osdmap(), pg->first.pgid), true);
      pg = pending_creates_from_osd.erase(pg);
      do_sub_pg_creates = true;
      spare_pgs--;
    }
    have_pending_creates = (pending_creates_from_mon > 0 ||
			    !pending_creates_from_osd.empty());
  }

  bool do_renew_subs = false;
  if (do_sub_pg_creates) {
    // 从最后记录的创建版本重新订阅，交给监视器重发。
    if (monc->sub_want("osd_pg_creates", last_pg_create_epoch, 0)) {
      dout(4) << __func__ << ": resolicit pg creates from mon since "
	      << last_pg_create_epoch << dendl;
      do_renew_subs = true;
    }
  }
  version_t start = get_osdmap_epoch() + 1;
  // 仍有积压时持续订阅地图，以便根据布局变化清理延期项。
  if (have_pending_creates) {
    // don't miss any new osdmap deleting PGs
    if (monc->sub_want("osdmap", start, 0)) {
      dout(4) << __func__ << ": resolicit osdmap from mon since "
	      << start << dendl;
      do_renew_subs = true;
    }
  // 积压已消化时只需从下一版开始一次性订阅。
  } else if (do_sub_pg_creates) {
    // no need to subscribe the osdmap continuously anymore
    // once the pgtemp and/or mon_subscribe(pg_creates) is sent
    if (monc->sub_want_increment("osdmap", start, CEPH_SUBSCRIBE_ONETIME)) {
      dout(4) << __func__ << ": re-subscribe osdmap(onetime) since "
	      << start << dendl;
      do_renew_subs = true;
    }
  }

  // 合并刷新有变化的订阅，随后发送积攒的临时布局请求。
  if (do_renew_subs) {
    monc->renew_subs();
  }

  service.send_pg_temp();
}

// 为新心跳对端建立双通道会话，已有对端只刷新选中版本。
void OSD::_add_heartbeat_peer(int p)
{
  // 不向本机发送对端探测。
  if (p == whoami)
    return;
  HeartbeatInfo *hi;

  map<int,HeartbeatInfo>::iterator i = heartbeat_peers.find(p);
  if (i == heartbeat_peers.end()) {
    // 按当前版本取得两条连接，目标失效时不创建半初始化记录。
    pair<ConnectionRef,ConnectionRef> cons = service.get_con_osd_hb(p, get_osdmap_epoch());
    if (!cons.first)
      return;
    ceph_assert(cons.second);

    hi = &heartbeat_peers[p];
    hi->peer = p;

    // 同一对端的两个会话共享时钟差记录，但各自绑定连接。
    auto stamps = service.get_hb_stamps(p);

    auto sb = ceph::make_ref<Session>(cct, cons.first.get());
    sb->peer = p;
    sb->stamps = stamps;
    hi->hb_interval_start = ceph_clock_now();
    hi->con_back = cons.first.get();
    hi->con_back->set_priv(sb);

    // 前端独立记录连接身份，回包时据此区分接收时间。
    auto sf = ceph::make_ref<Session>(cct, cons.second.get());
    sf->peer = p;
    sf->stamps = stamps;
    hi->con_front = cons.second.get();
    hi->con_front->set_priv(sf);

    dout(10) << "_add_heartbeat_peer: new peer osd." << p
	     << " " << hi->con_back->get_peer_addr()
	     << " " << hi->con_front->get_peer_addr()
	     << dendl;
  } else {
    hi = &i->second;
  }
  // 用当前地图版本标记本轮仍需要这个对端。
  hi->epoch = get_osdmap_epoch();
}

// 断开该对端的心跳连接后再移除跟踪记录。
void OSD::_remove_heartbeat_peer(int n)
{
  map<int,HeartbeatInfo>::iterator q = heartbeat_peers.find(n);
  ceph_assert(q != heartbeat_peers.end());
  dout(20) << " removing heartbeat peer osd." << n
	   << " " << q->second.con_back->get_peer_addr()
	   << " " << (q->second.con_front ? q->second.con_front->get_peer_addr() : entity_addr_t())
	   << dendl;
  q->second.clear_mark_down();
  heartbeat_peers.erase(q);
}

// 只在仍可调度时请求下轮刷新心跳集合。
void OSD::need_heartbeat_peer_update()
{
  if (is_stopping())
    return;
  dout(20) << "need_heartbeat_peer_update" << dendl;
  heartbeat_set_peers_need_update();
}

// 综合 PG 对等关系、相邻在线节点和故障域要求选择心跳伙伴。
void OSD::maybe_update_heartbeat_peers()
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));

  if (is_waiting_for_healthy() || is_active()) {
    utime_t now = ceph_clock_now();
    // 首次采样立即标记更新，之后即使没有显式请求也按宽限期重采样。
    if (last_heartbeat_resample == utime_t()) {
      last_heartbeat_resample = now;
      heartbeat_set_peers_need_update();
    } else if (!heartbeat_peers_need_update()) {
      utime_t dur = now - last_heartbeat_resample;
      if (dur > cct->_conf->osd_heartbeat_grace) {
	dout(10) << "maybe_update_heartbeat_peers forcing update after " << dur << " seconds" << dendl;
	heartbeat_set_peers_need_update();
	last_heartbeat_resample = now;
	// automatically clean up any stale heartbeat peers
	// if we are unhealthy, then clean all
	// 等待健康时全部重建，活动状态下只清除陈旧对端。
	reset_heartbeat_peers(is_waiting_for_healthy());
      }
    }
  }

  // 没有更新请求就跳过扫描，开始扫描前消费本次标志。
  if (!heartbeat_peers_need_update())
    return;
  heartbeat_clear_peers_need_update();

  // 心跳锁与回包、连接重置和故障队列维护互斥。
  std::lock_guard l(heartbeat_lock);

  dout(10) << "maybe_update_heartbeat_peers updating" << dendl;


  // build heartbeat from set
  // 活动态优先纳入每个 PG 需要且地图仍标记在线的对端。
  if (is_active()) {
    vector<PGRef> pgs;
    _get_pgs(&pgs);
    for (auto& pg : pgs) {
      pg->with_heartbeat_peers([&](int peer) {
	  if (get_osdmap()->is_up(peer)) {
	    _add_heartbeat_peer(peer);
	  }
	});
    }
  }

  // include next and previous up osds to ensure we have a fully-connected set
  set<int> want, extras;
  // 额外选择编号相邻的在线节点，前后相同只加入一次。
  const int next = get_osdmap()->get_next_up_osd_after(whoami);
  if (next >= 0)
    want.insert(next);
  int prev = get_osdmap()->get_previous_up_osd_before(whoami);
  if (prev >= 0 && prev != next)
    want.insert(prev);

  // make sure we have at least **min_down** osds coming from different
  // subtree level (e.g., hosts) for fast failure detection.
  auto min_down = cct->_conf.get_val<uint64_t>("mon_osd_min_down_reporters");
  auto subtree = cct->_conf.get_val<string>("mon_osd_reporter_subtree_level");
  // 取故障报告人数要求与心跳最少对端数的较大者，再按子树补选。
  auto limit = std::max(min_down, (uint64_t)cct->_conf->osd_heartbeat_min_peers);
  get_osdmap()->get_random_up_osds_by_subtree(
    whoami, subtree, limit, want, &want);

  // 将额外要求的对端加入心跳集合，后续裁剪时保留这些目标。
  for (set<int>::iterator p = want.begin(); p != want.end(); ++p) {
    dout(10) << " adding neighbor peer osd." << *p << dendl;
    extras.insert(*p);
    _add_heartbeat_peer(*p);
  }

  // remove down peers; enumerate extras
  map<int,HeartbeatInfo>::iterator p = heartbeat_peers.begin();
  while (p != heartbeat_peers.end()) {
    // 已经离线的对端立即移除，先移动迭代器再删除当前项。
    if (!get_osdmap()->is_up(p->first)) {
      int o = p->first;
      ++p;
      _remove_heartbeat_peer(o);
      continue;
    }
    // 旧版选中但本轮未刷新的节点列为可裁剪候选。
    if (p->second.epoch < get_osdmap_epoch()) {
      extras.insert(p->first);
    }
    ++p;
  }

  // too few?
  // 数量不足时沿在线节点环补齐，回到起点就停止以免无限循环。
  for (int n = next; n >= 0; ) {
    if ((int)heartbeat_peers.size() >= cct->_conf->osd_heartbeat_min_peers)
      break;
    if (!extras.count(n) && !want.count(n) && n != whoami) {
      dout(10) << " adding random peer osd." << n << dendl;
      extras.insert(n);
      _add_heartbeat_peer(n);
    }
    n = get_osdmap()->get_next_up_osd_after(n);
    if (n == next)
      break;  // came full circle; stop
  }

  // too many?
  // 只在超过最少数量时裁剪额外项，显式要求的目标不参与删除。
  for (set<int>::iterator p = extras.begin();
       (int)heartbeat_peers.size() > cct->_conf->osd_heartbeat_min_peers && p != extras.end();
       ++p) {
    if (want.count(*p))
      continue;
    _remove_heartbeat_peer(*p);
  }

  dout(10) << "maybe_update_heartbeat_peers " << heartbeat_peers.size() << " peers, extras " << extras << dendl;

  // clean up stale failure pending
  // 已不再监控的对端无法继续确认故障，撤回已发送的报告。
  for (auto it = failure_pending.begin(); it != failure_pending.end();) {
    if (heartbeat_peers.count(it->first) == 0) {
      send_still_alive(get_osdmap_epoch(), it->first, it->second.second);
      failure_pending.erase(it++);
    } else {
      it++;
    }
  }
}

// 在心跳锁内重置全部或超过失效时间的伙伴。
void OSD::reset_heartbeat_peers(bool all)
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  dout(10) << "reset_heartbeat_peers" << dendl;
  utime_t stale = ceph_clock_now();
  stale -= cct->_conf.get_val<int64_t>("osd_heartbeat_stale");
  std::lock_guard l(heartbeat_lock);
  for (auto it = heartbeat_peers.begin(); it != heartbeat_peers.end();) {
    auto& [peer, hi] = *it;
    // 断开连接时一并移除待报和待确认的故障，避免旧状态污染新会话。
    if (all || hi.is_stale(stale)) {
      hi.clear_mark_down();
      // stop sending failure_report to mon too
      failure_queue.erase(peer);
      failure_pending.erase(peer);
      it = heartbeat_peers.erase(it);
    } else {
      ++it;
    }
  }
}

// 接收心跳探测、答复和离线提示，按连接更新对端存活信息。
void OSD::handle_osd_ping(MOSDPing *m)
{
  // 先过滤其他集群的探测，避免更新本集群的时间记录。
  if (superblock.cluster_fsid != m->fsid) {
    dout(20) << "handle_osd_ping from " << m->get_source_inst()
	     << " bad fsid " << m->fsid << " != " << superblock.cluster_fsid
	     << dendl;
    m->put();
    return;
  }

  int from = m->get_source().num();

  // 持心跳锁检查停机，拒绝分支均先解锁再释放消息。
  heartbeat_lock.lock();
  if (is_stopping()) {
    heartbeat_lock.unlock();
    m->put();
    return;
  }

  utime_t now = ceph_clock_now();
  auto mnow = service.get_mnow();
  ConnectionRef con(m->get_connection());
  OSDMapRef curmap = service.get_osdmap();
  // 服务尚无可用地图时不能判断发送者是否仍在线。
  if (!curmap) {
    heartbeat_lock.unlock();
    m->put();
    return;
  }

  auto sref = con->get_priv();
  Session *s = static_cast<Session*>(sref.get());
  // 连接已解绑会话时不再使用其时间记录。
  if (!s) {
    heartbeat_lock.unlock();
    m->put();
    return;
  }
  // 入站会话首次收到探测时才按发送方编号关联共享时间记录。
  if (!s->stamps) {
    s->peer = from;
    s->stamps = service.get_hb_stamps(from);
  }

  switch (m->op) {

  case MOSDPing::PING:
    {
      if (cct->_conf->osd_debug_drop_ping_probability > 0) {
	auto heartbeat_drop = debug_heartbeat_drops_remaining.find(from);
	if (heartbeat_drop != debug_heartbeat_drops_remaining.end()) {
	  if (heartbeat_drop->second == 0) {
	    debug_heartbeat_drops_remaining.erase(heartbeat_drop);
	  } else {
	    --heartbeat_drop->second;
	    dout(5) << "Dropping heartbeat from " << from
		    << ", " << heartbeat_drop->second
		    << " remaining to drop" << dendl;
	    break;
	  }
	} else if (cct->_conf->osd_debug_drop_ping_probability >
	           ((((double)(rand()%100))/100.0))) {
	  heartbeat_drop =
	    debug_heartbeat_drops_remaining.insert(std::make_pair(from,
	                     cct->_conf->osd_debug_drop_ping_duration)).first;
	  dout(5) << "Dropping heartbeat from " << from
		  << ", " << heartbeat_drop->second
		  << " remaining to drop" << dendl;
	  break;
	}
      }

      ceph::signedspan sender_delta_ub{};
      // 结合对端上线版本及单调时间更新时钟差上界，并准备回传本端估计。
      s->stamps->got_ping(
	m->up_from,
	mnow,
	m->mono_send_stamp,
	m->delta_ub,
	&sender_delta_ub);
      dout(20) << __func__ << " new stamps " << *s->stamps << dendl;

      // 本地线程健康检查失败时不回正常心跳，避免掩盖本机停滞。
      if (!cct->get_heartbeat_map()->is_healthy()) {
	dout(10) << "internal heartbeat not healthy, dropping ping request"
		 << dendl;
	break;
      }

      // 答复回显原探测时间戳，使发送者能对应到同一轮双通道探测。
      Message *r = new MOSDPing(monc->get_fsid(),
				curmap->get_epoch(),
				MOSDPing::PING_REPLY,
				m->ping_stamp,
				m->mono_ping_stamp,
				mnow,
				service.get_up_epoch(),
				cct->_conf->osd_heartbeat_min_size,
				sender_delta_ub);
      con->send_message(r);

      // 对端在线且本机活动时，另经集群连接尝试补图。
      if (curmap->is_up(from)) {
	if (is_active()) {
	  ConnectionRef cluster_con = service.get_con_osd_cluster(
	    from, curmap->get_epoch());
	  if (cluster_con) {
	    service.maybe_share_map(cluster_con.get(), curmap, m->map_epoch);
	  }
	}
      // 对端已不存在或持有早于下线记录的图时，额外提示它重新取图。
      } else if (!curmap->exists(from) ||
		 curmap->get_down_at(from) > m->map_epoch) {
	// tell them they have died
	Message *r = new MOSDPing(monc->get_fsid(),
				  curmap->get_epoch(),
				  MOSDPing::YOU_DIED,
				  m->ping_stamp,
				  m->mono_ping_stamp,
				  mnow,
				  service.get_up_epoch(),
				  cct->_conf->osd_heartbeat_min_size);
	con->send_message(r);
      }
    }
    break;

  case MOSDPing::PING_REPLY:
    {
      // 先找仍在跟踪的对端，再按发送时间匹配未完成探测。
      map<int,HeartbeatInfo>::iterator i = heartbeat_peers.find(from);
      if (i != heartbeat_peers.end()) {
        auto acked = i->second.ping_history.find(m->ping_stamp);
        // 历史中已被更新回复覆盖的旧时间戳不再扣减待确认数。
        if (acked != i->second.ping_history.end()) {
          int &unacknowledged = acked->second.second;
          // 根据实际回包连接分别记录后端和前端最近接收时间。
          if (con == i->second.con_back) {
            dout(25) << "handle_osd_ping got reply from osd." << from
                     << " first_tx " << i->second.first_tx
                     << " last_tx " << i->second.last_tx
                     << " last_rx_back " << i->second.last_rx_back
		     << " -> " << now
                     << " last_rx_front " << i->second.last_rx_front
                     << dendl;
            i->second.last_rx_back = now;
            ceph_assert(unacknowledged > 0);
            --unacknowledged;
            // if there is no front con, set both stamps.
            // 没有前端连接时后端应答同时满足两个位置的确认要求。
            if (i->second.con_front == NULL) {
              i->second.last_rx_front = now;
              ceph_assert(unacknowledged > 0);
              --unacknowledged;
            }
          } else if (con == i->second.con_front) {
            dout(25) << "handle_osd_ping got reply from osd." << from
                     << " first_tx " << i->second.first_tx
                     << " last_tx " << i->second.last_tx
                     << " last_rx_back " << i->second.last_rx_back
                     << " last_rx_front " << i->second.last_rx_front
		     << " -> " << now
                     << dendl;
            i->second.last_rx_front = now;
            ceph_assert(unacknowledged > 0);
            --unacknowledged;
          }

          // 本轮所需确认全部到齐后才统计往返时间并淘汰历史探测。
          if (unacknowledged == 0) {
            // succeeded in getting all replies
            dout(25) << "handle_osd_ping got all replies from osd." << from
                     << " , erase pending ping(sent at " << m->ping_stamp << ")"
                     << " and older pending ping(s)"
                     << dendl;

#define ROUND_S_TO_USEC(sec) (uint32_t)((sec) * 1000 * 1000 + 0.5)
	    ++i->second.hb_average_count;
	    uint32_t back_pingtime = ROUND_S_TO_USEC(i->second.last_rx_back - m->ping_stamp);
	    i->second.hb_total_back += back_pingtime;
	    if (back_pingtime < i->second.hb_min_back)
	      i->second.hb_min_back = back_pingtime;
	    if (back_pingtime > i->second.hb_max_back)
	      i->second.hb_max_back = back_pingtime;
	    uint32_t front_pingtime = ROUND_S_TO_USEC(i->second.last_rx_front - m->ping_stamp);
	    i->second.hb_total_front += front_pingtime;
	    if (front_pingtime < i->second.hb_min_front)
	      i->second.hb_min_front = front_pingtime;
	    if (front_pingtime > i->second.hb_max_front)
	      i->second.hb_max_front = front_pingtime;

	    ceph_assert(i->second.hb_interval_start != utime_t());
	    if (i->second.hb_interval_start == utime_t())
	      i->second.hb_interval_start = now;
	    int64_t hb_avg_time_period = 60;
	    if (cct->_conf.get_val<int64_t>("debug_heartbeat_testing_span")) {
	      hb_avg_time_period = cct->_conf.get_val<int64_t>("debug_heartbeat_testing_span");
	    }
	    if (now - i->second.hb_interval_start >=  utime_t(hb_avg_time_period, 0)) {
              uint32_t back_avg = i->second.hb_total_back / i->second.hb_average_count;
              uint32_t back_min = i->second.hb_min_back;
              uint32_t back_max = i->second.hb_max_back;
              uint32_t front_avg = i->second.hb_total_front / i->second.hb_average_count;
              uint32_t front_min = i->second.hb_min_front;
              uint32_t front_max = i->second.hb_max_front;

	      // Reset for new interval
	      i->second.hb_average_count = 0;
	      i->second.hb_interval_start = now;
	      i->second.hb_total_back = i->second.hb_max_back = 0;
	      i->second.hb_min_back =  UINT_MAX;
	      i->second.hb_total_front = i->second.hb_max_front = 0;
	      i->second.hb_min_front = UINT_MAX;

	      // Record per osd interace ping times
	      // Based on osd_heartbeat_interval ignoring that it is randomly short than this interval
	      if (i->second.hb_back_pingtime.size() == 0) {
		ceph_assert(i->second.hb_front_pingtime.size() == 0);
		for (unsigned k = 0 ; k < hb_vector_size; ++k) {
	          i->second.hb_back_pingtime.push_back(back_avg);
	          i->second.hb_back_min.push_back(back_min);
	          i->second.hb_back_max.push_back(back_max);
	          i->second.hb_front_pingtime.push_back(front_avg);
	          i->second.hb_front_min.push_back(front_min);
	          i->second.hb_front_max.push_back(front_max);
	          ++i->second.hb_index;
		}
	      } else {
	        int index = i->second.hb_index & (hb_vector_size - 1);
	        i->second.hb_back_pingtime[index] = back_avg;
	        i->second.hb_back_min[index] = back_min;
	        i->second.hb_back_max[index] = back_max;
	        i->second.hb_front_pingtime[index] = front_avg;
	        i->second.hb_front_min[index] = front_min;
	        i->second.hb_front_max[index] = front_max;
	        ++i->second.hb_index;
	      }

	      {
		std::lock_guard l(service.stat_lock);
		service.osd_stat.hb_pingtime[from].last_update = now.sec();
		service.osd_stat.hb_pingtime[from].back_last =  back_pingtime;

		uint32_t total = 0;
		uint32_t min = UINT_MAX;
		uint32_t max = 0;
		uint32_t count = 0;
		uint32_t which = 0;
		uint32_t size = (uint32_t)i->second.hb_back_pingtime.size();
		for (int32_t k = size - 1 ; k >= 0; --k) {
		  ++count;
		  int index = (i->second.hb_index + k) % size;
		  total += i->second.hb_back_pingtime[index];
		  if (i->second.hb_back_min[index] < min)
		    min = i->second.hb_back_min[index];
		  if (i->second.hb_back_max[index] > max)
		    max = i->second.hb_back_max[index];
		  if (count == 1 || count == 5 || count == 15) {
		    service.osd_stat.hb_pingtime[from].back_pingtime[which] = total / count;
		    service.osd_stat.hb_pingtime[from].back_min[which] = min;
		    service.osd_stat.hb_pingtime[from].back_max[which] = max;
		    which++;
		    if (count == 15)
		      break;
		  }
		}

                if (i->second.con_front != NULL) {
		  service.osd_stat.hb_pingtime[from].front_last = front_pingtime;

		  total = 0;
		  min = UINT_MAX;
		  max = 0;
		  count = 0;
		  which = 0;
		  for (int32_t k = size - 1 ; k >= 0; --k) {
		    ++count;
		    int index = (i->second.hb_index + k) % size;
		    total += i->second.hb_front_pingtime[index];
		    if (i->second.hb_front_min[index] < min)
		      min = i->second.hb_front_min[index];
		    if (i->second.hb_front_max[index] > max)
		      max = i->second.hb_front_max[index];
		    if (count == 1 || count == 5 || count == 15) {
		      service.osd_stat.hb_pingtime[from].front_pingtime[which] = total / count;
		      service.osd_stat.hb_pingtime[from].front_min[which] = min;
		      service.osd_stat.hb_pingtime[from].front_max[which] = max;
		      which++;
		      if (count == 15)
		        break;
		    }
		  }
		}
	      }
	    } else {
		std::lock_guard l(service.stat_lock);
		service.osd_stat.hb_pingtime[from].back_last =  back_pingtime;
                if (i->second.con_front != NULL)
		  service.osd_stat.hb_pingtime[from].front_last = front_pingtime;
	    }
            // 连同本轮一起删除更早的未完成探测，它们已被更新的成功回复覆盖。
            i->second.ping_history.erase(i->second.ping_history.begin(), ++acked);
          }

          // 重新确认健康后撤销故障状态，区分尚未发送和已经上报两种情况。
          if (i->second.is_healthy(now)) {
            // Cancel false reports
            auto failure_queue_entry = failure_queue.find(from);
            if (failure_queue_entry != failure_queue.end()) {
              dout(10) << "handle_osd_ping canceling queued "
                       << "failure report for osd." << from << dendl;
              // 本地待发报告直接移除即可。
              failure_queue.erase(failure_queue_entry);
            }

            auto failure_pending_entry = failure_pending.find(from);
            if (failure_pending_entry != failure_pending.end()) {
              dout(10) << "handle_osd_ping canceling in-flight "
                       << "failure report for osd." << from << dendl;
              // 已发报告需用当时记录的地址向监视器撤回，再删除本地记录。
              send_still_alive(curmap->get_epoch(),
                               from,
                               failure_pending_entry->second.second);
              failure_pending.erase(failure_pending_entry);
            }
          }
        } else {
          // old replies, deprecated by newly sent pings.
          dout(10) << "handle_osd_ping no pending ping(sent at " << m->ping_stamp
                   << ") is found, treat as covered by newly sent pings "
                   << "and ignore"
                   << dendl;
        }
      }

      // 即使旧答复未匹配探测记录，也可按携带的非零版本判断是否补图。
      if (m->map_epoch &&
	  curmap->is_up(from)) {
	if (is_active()) {
	  ConnectionRef cluster_con = service.get_con_osd_cluster(
	    from, curmap->get_epoch());
	  if (cluster_con) {
	    service.maybe_share_map(cluster_con.get(), curmap, m->map_epoch);
	  }
	}
      }

      // 用本地单调接收时间和对端发送时间更新共享时钟差记录。
      s->stamps->got_ping_reply(
	mnow,
	m->mono_send_stamp,
	m->delta_ub);
      dout(20) << __func__ << " new stamps " << *s->stamps << dendl;
    }
    break;

  // 收到离线提示后订阅下一版地图，由地图确认本机状态。
  case MOSDPing::YOU_DIED:
    dout(10) << "handle_osd_ping " << m->get_source_inst()
	     << " says i am down in " << m->map_epoch << dendl;
    osdmap_subscribe(curmap->get_epoch()+1, false);
    break;
  }

  // 所有正常处理分支在这里统一解锁并归还消息。
  heartbeat_lock.unlock();
  m->put();
}

// 心跳线程在持锁发送和释放锁等待之间循环。
void OSD::heartbeat_entry()
{
  std::unique_lock l(heartbeat_lock);
  if (is_stopping())
    return;
  while (!heartbeat_stop) {
    heartbeat();

    double wait;
    if (cct->_conf.get_val<bool>("debug_disable_randomized_ping")) {
      wait = (float)cct->_conf->osd_heartbeat_interval;
    } else {
      wait = .5 + ((float)(rand() % 10)/10.0) * (float)cct->_conf->osd_heartbeat_interval;
    }
    auto w = ceph::make_timespan(wait);
    dout(30) << "heartbeat_entry sleeping for " << wait << dendl;
    // 等待期间允许回包更新记录，停机通知也能提前结束等待。
    heartbeat_cond.wait_for(l, w);
    if (is_stopping())
      return;
    dout(30) << "heartbeat_entry woke up" << dendl;
  }
}

// 从未完成探测判断对端是否超时，只登记故障起点供稍后上报。
void OSD::heartbeat_check()
{
  ceph_assert(ceph_mutex_is_locked(heartbeat_lock));
  utime_t now = ceph_clock_now();

  // check for incoming heartbeats (move me elsewhere?)
  for (map<int,HeartbeatInfo>::iterator p = heartbeat_peers.begin();
       p != heartbeat_peers.end();
       ++p) {

    // 从未发出探测时没有有效超时基准。
    if (p->second.first_tx == utime_t()) {
      dout(25) << "heartbeat_check we haven't sent ping to osd." << p->first
               << " yet, skipping" << dendl;
      continue;
    }

    dout(25) << "heartbeat_check osd." << p->first
	     << " first_tx " << p->second.first_tx
	     << " last_tx " << p->second.last_tx
	     << " last_rx_back " << p->second.last_rx_back
	     << " last_rx_front " << p->second.last_rx_front
	     << dendl;
    // 只有超过探测期限的对端才进入待报故障队列。
    if (p->second.is_unhealthy(now)) {
      utime_t oldest_deadline = p->second.ping_history.begin()->second.first;
      // 任一通道尚无回复时用首次发送时间作为故障起点。
      if (p->second.last_rx_back == utime_t() ||
	  p->second.last_rx_front == utime_t()) {
        derr << "heartbeat_check: no reply from "
             << p->second.con_front->get_peer_addr().get_sockaddr()
             << " osd." << p->first
             << " ever on either front or back, first ping sent "
             << p->second.first_tx
             << " (oldest deadline " << oldest_deadline << ")"
             << dendl;
	// fail
	failure_queue[p->first] = p->second.first_tx;
      } else {
	derr << "heartbeat_check: no reply from "
             << p->second.con_front->get_peer_addr().get_sockaddr()
	     << " osd." << p->first << " since back " << p->second.last_rx_back
	     << " front " << p->second.last_rx_front
	     << " (oldest deadline " << oldest_deadline << ")"
             << dendl;
	// fail
	// 两条通道都有历史回复时取较早者，反映较久未响应的一侧。
	failure_queue[p->first] = std::min(p->second.last_rx_back, p->second.last_rx_front);
      }
    }
  }
}

// 在心跳锁内刷新空间状态，并给本轮各对端发送带相同时间基准的探测。
void OSD::heartbeat()
{
  ceph_assert(ceph_mutex_is_locked_by_me(heartbeat_lock));
  logger->set(
      l_osd_loadavg,
      100.0 * service.get_scrub_services().update_load_average().value_or(0.0));
  dout(30) << "heartbeat checking stats" << dendl;

  // refresh peer list and osd stats
  vector<int> hb_peers;
  for (map<int,HeartbeatInfo>::iterator p = heartbeat_peers.begin();
       p != heartbeat_peers.end();
       ++p)
    hb_peers.push_back(p->first);

  // 将本轮对端集合和本机 PG 数合并到统计快照。
  auto new_stat = service.set_osd_stat(hb_peers, get_num_pgs());
  dout(5) << __func__ << " " << new_stat << dendl;
  ceph_assert(new_stat.statfs.total);

  float pratio;
  // 计算物理与回填调整后的占用，再更新空间保护状态。
  float ratio = service.compute_adjusted_ratio(new_stat, &pratio);

  service.check_full_status(ratio, pratio);

  utime_t now = ceph_clock_now();
  auto mnow = service.get_mnow();
  // 以发送时间加配置的宽限秒数得到本轮截止时刻。
  utime_t deadline = now;
  deadline += cct->_conf->osd_heartbeat_grace;

  // send heartbeats
  for (map<int,HeartbeatInfo>::iterator i = heartbeat_peers.begin();
       i != heartbeat_peers.end();
       ++i) {
    int peer = i->first;
    Session *s = static_cast<Session*>(i->second.con_back->get_priv().get());
    // 后端连接失去会话时跳过该对端，避免留下未发送的探测记录。
    if (!s) {
      dout(30) << "heartbeat osd." << peer << " has no open con" << dendl;
      continue;
    }
    dout(30) << "heartbeat sending ping to osd." << peer << dendl;

    i->second.last_tx = now;
    // 首次发送时间只初始化一次，供从未收到应答的故障判断使用。
    if (i->second.first_tx == utime_t())
      i->second.first_tx = now;
    // 发送前按时间戳登记截止时间和应收确认数。
    i->second.ping_history[now] = make_pair(deadline,
      HeartbeatInfo::HEARTBEAT_MAX_CONN);
    if (i->second.hb_interval_start == utime_t())
      i->second.hb_interval_start = now;

    std::optional<ceph::signedspan> delta_ub;
    // 取得可选的时钟差上界，随同一轮前后端探测一起发送。
    s->stamps->sent_ping(&delta_ub);

    i->second.con_back->send_message(
      new MOSDPing(monc->get_fsid(),
		   service.get_osdmap_epoch(),
		   MOSDPing::PING,
		   now,
		   mnow,
		   mnow,
		   service.get_up_epoch(),
		   cct->_conf->osd_heartbeat_min_size,
		   delta_ub));

    // 前端存在时复用后端探测的发送时间，便于联合确认。
    if (i->second.con_front)
      i->second.con_front->send_message(
	new MOSDPing(monc->get_fsid(),
		     service.get_osdmap_epoch(),
		     MOSDPing::PING,
		     now,
		     mnow,
		     mnow,
		     service.get_up_epoch(),
		     cct->_conf->osd_heartbeat_min_size,
		     delta_ub));
  }

  logger->set(l_osd_hb_to, heartbeat_peers.size());

  // hmm.. am i all alone?
  dout(30) << "heartbeat lonely?" << dendl;
  // 没有对端可交换版本时，活动节点按间隔主动向监视器订阅新图。
  if (heartbeat_peers.empty()) {
    if (now - last_mon_heartbeat > cct->_conf->osd_mon_heartbeat_interval && is_active()) {
      last_mon_heartbeat = now;
      dout(10) << "i have no heartbeat peers; checking mon for new map" << dendl;
      osdmap_subscribe(get_osdmap_epoch() + 1, false);
    }
  }

  dout(30) << "heartbeat done" << dendl;
}

// 在心跳锁内处理连接重置，防止过期连接的通知覆盖新连接。
bool OSD::heartbeat_reset(Connection *con)
{
  std::lock_guard l(heartbeat_lock);
  auto s = con->get_priv();
  dout(20) << __func__ << " con " << con << " s " << s.get() << dendl;
  // 先从失效连接摘下会话，局部引用供后续重绑使用。
  con->set_priv(nullptr);
  if (s) {
    if (is_stopping()) {
      return true;
    }
    auto session = static_cast<Session*>(s.get());
    auto p = heartbeat_peers.find(session->peer);
    // 只有当前记录仍指向这条前端或后端连接时才重建。
    if (p != heartbeat_peers.end() &&
	(p->second.con_back == con ||
	 p->second.con_front == con)) {
      dout(10) << "heartbeat_reset failed hb con " << con << " for osd." << p->second.peer
	       << ", reopening" << dendl;
      p->second.clear_mark_down(con);
      // 用选中对端时的版本复核实例，避免重连到已换代的节点。
      pair<ConnectionRef,ConnectionRef> newcon = service.get_con_osd_hb(p->second.peer, p->second.epoch);
      if (newcon.first) {
	p->second.con_back = newcon.first.get();
	p->second.con_back->set_priv(s);
	if (newcon.second) {
	  p->second.con_front = newcon.second.get();
	  p->second.con_front->set_priv(s);
	}
        // 重建成功后清空旧探测，不能让旧连接的截止时间触发新故障。
        p->second.ping_history.clear();
      } else {
	dout(10) << "heartbeat_reset failed hb con " << con << " for osd." << p->second.peer
		 << ", raced with osdmap update, closing out peer" << dendl;
	// 无法重建时移除伙伴，交给后续心跳选择重新评估。
	heartbeat_peers.erase(p);
      }
    } else {
      dout(10) << "heartbeat_reset closing (old) failed hb con " << con << dendl;
    }
  }
  return true;
}



// =========================================

// 在全局锁保护的周期任务中重查启动条件和快照清理计划。
void OSD::tick()
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  dout(10) << "tick" << dendl;

  utime_t now = ceph_clock_now();
  // throw out any obsolete markdown log
  utime_t grace = utime_t(cct->_conf->osd_max_markdown_period, 0);
  // 按秒数窗口淘汰旧下线记录，限制反复重启的判断只看近期。
  while (!osd_markdown_log.empty() &&
          osd_markdown_log.front() + grace < now)
    osd_markdown_log.pop_front();

  // 活动或等待健康时刷新心跳对端，等待中的实例还要重新尝试启动。
  if (is_active() || is_waiting_for_healthy()) {
    maybe_update_heartbeat_peers();
  }

  if (is_waiting_for_healthy()) {
    start_boot();
  }

  // 未完成上线时在心跳锁内限制主动向监视器要图的频率。
  if (is_waiting_for_healthy() || is_booting()) {
    std::lock_guard l(heartbeat_lock);
    if (now - last_mon_heartbeat > cct->_conf->osd_mon_heartbeat_interval) {
      last_mon_heartbeat = now;
      dout(1) << __func__ << " checking mon for new map" << dendl;
      osdmap_subscribe(get_osdmap_epoch() + 1, false);
    }
  }

  // scrub purged_snaps once per osd_scrub_min_interval (the interval of
  // the PGs' regular scrubs, not of their deep scrubs), plus a random
  // delay, counted from the end of the previous scrub. The scrub runs on
  // its own thread: it may take hours, and tick() must keep running (e.g.
  // to re-boot the OSD if it is marked down meanwhile).
  // 仅活动且没有同类任务在运行时计算下一次已清除快照扫描时间。
  if (is_active() && !purged_snaps_scrub_running) {
    const utime_t last = superblock.last_purged_snaps_scrub;
    utime_t next = last;
    next += cct->_conf->osd_scrub_min_interval;
    std::mt19937 rng;
    // use a seed that is stable for each scrub interval, but varies
    // by OSD to avoid any herds.
    // 用节点编号和上次扫描时间生成本周期稳定的随机偏移。
    rng.seed(whoami + superblock.last_purged_snaps_scrub.sec());
    double r = (rng() % 1024) / 1024.0;
    next +=
      cct->_conf->osd_scrub_min_interval *
      cct->_conf->osd_scrub_interval_randomize_ratio * r;
    // 到期后只向后台队列提交任务，扫描本身不在周期回调中执行。
    if (next < ceph_clock_now()) {
      dout(20) << __func__ << " last_purged_snaps_scrub " << last
	       << " next " << next << " ... now" << dendl;
      queue_purged_snaps_scrub();
    } else {
      dout(20) << __func__ << " last_purged_snaps_scrub " << last
	       << " next " << next << dendl;
    }
  }

  // 为持全局锁的下一轮周期检查重新计时。
  tick_timer.add_event_after(get_tick_interval(), new C_Tick(this));
}

// 在独立定时器上更新存储容量、监视器报告及各类后台队列。
void OSD::tick_without_osd_lock()
{
  ceph_assert(ceph_mutex_is_locked(tick_timer_lock));
  dout(10) << "tick_without_osd_lock" << dendl;

  logger->set(l_osd_cached_crc, ceph::buffer::get_cached_crc());
  logger->set(l_osd_cached_crc_adjusted, ceph::buffer::get_cached_crc_adjusted());
  logger->set(l_osd_missed_crc, ceph::buffer::get_missed_crc());

  // refresh osd stats
  struct store_statfs_t stbuf;
  osd_alert_list_t alerts;
  // 先向存储层读取最新容量和告警，再交给服务快照保存。
  int r = store->statfs(&stbuf, &alerts);
  ceph_assert(r == 0);
  service.set_statfs(stbuf, alerts);

  // osd_lock is not being held, which means the OSD state
  // might change when doing the monitor report
  if (is_active() || is_waiting_for_healthy()) {
    {
      // 在心跳锁内判断超时，退出该作用域后才取得地图读锁。
      std::lock_guard l{heartbeat_lock};
      heartbeat_check();
    }
    // 按地图读锁、报告锁的顺序串行本轮上报与重连重发。
    map_lock.lock_shared();
    std::lock_guard l(mon_report_lock);

    // mon report?
    utime_t now = ceph_clock_now();
    // 空间级别有变化时可提前报告，否则等到周期届满再发送故障。
    if (service.need_fullness_update() ||
	now - last_mon_report > cct->_conf->osd_mon_report_interval) {
      last_mon_report = now;
      send_full_update();
      send_failures();
    }
    map_lock.unlock_shared();

    epoch_t max_waiting_epoch = 0;
    // 汇总各分片等待中的最高对等事件版本，检查是否缺少推进所需的图。
    for (auto s : shards) {
      max_waiting_epoch = std::max(max_waiting_epoch,
				   s->get_max_waiting_epoch());
    }
    // 目标超过当前图时从超级块已记录的下一版续订，避免跳过中间版本。
    if (max_waiting_epoch > get_osdmap()->get_epoch()) {
      dout(20) << __func__ << " max_waiting_epoch " << max_waiting_epoch
	       << ", requesting new map" << dendl;
      osdmap_subscribe(superblock.get_newest_map() + 1, false);
    }
  }

  if (is_active()) {
    // 每五轮更新一次快照裁剪积压量，减少逐 PG 扫描。
    constexpr uint_fast16_t snap_trim_scan_interval = 5;
    if (++trim_queue_length_countdown >= snap_trim_scan_interval) {
      trim_queue_length_countdown = 0;
      service.snap_trim_queue_total =
	service.calc_snap_trim_queue_total();
    }
    // 让清理调度考虑恢复活动，再校准提升限速并尝试恢复延期创建。
    service.get_scrub_services().initiate_scrub(service.is_recovery_active());
    service.promote_throttle_recalibrate();
    resume_creating_pg();
    maybe_send_beacon();
  }

  cct->check_debug_level_guard();
  mgrc.update_daemon_health(get_health_metrics());
  // 重查延迟或限流中的恢复工作，然后为下一轮注册计时。
  service.kick_recovery_queue();
  tick_timer_without_osd_lock.add_event_after(get_tick_interval(),
					      new C_Tick_WithoutOSDLock(this));
}

// Usage:
//   setomapval <pool-id> [namespace/]<obj-name> <key> <val>
//   rmomapkey <pool-id> [namespace/]<obj-name> <key>
//   setomapheader <pool-id> [namespace/]<obj-name> <header>
//   getomap <pool> [namespace/]<obj-name>
//   truncobj <pool-id> [namespace/]<obj-name> <newlen>
//   injectmdataerr [namespace/]<obj-name> [shardid]
//   injectdataerr [namespace/]<obj-name> [shardid]
//
//   set_recovery_delay [utime]
void TestOpsSocketHook::test_ops(OSDService *service, ObjectStore *store,
				 std::string_view command,
				 const cmdmap_t& cmdmap, ostream &ss)
{
  //Test support
  //Support changing the omap on a single osd by using the Admin Socket to
  //directly request the osd make a change.
  if (command == "setomapval" || command == "rmomapkey" ||
      command == "setomapheader" || command == "getomap" ||
      command == "truncobj" ||
      command == "injectmdataerr" || command == "injectdataerr" ||
      command == "injectecreaderr" || command == "injectecclearreaderr" ||
      command == "injectecwriteerr" || command == "injectecclearwriteerr" ||
      command == "injectparityread" || command == "injectclearparityread"
    ) {
    pg_t rawpg;
    int64_t pool;
    OSDMapRef curmap = service->get_osdmap();
    int r = -1;

    string poolstr;

    cmd_getval(cmdmap, "pool", poolstr);
    pool = curmap->lookup_pg_pool_name(poolstr);
    //If we can't find it by name then maybe id specified
    if (pool < 0 && isdigit(poolstr[0]))
      pool = atoll(poolstr.c_str());
    if (pool < 0) {
      ss << "Invalid pool '" << poolstr << "''";
      return;
    }

    string objname, nspace;
    cmd_getval(cmdmap, "objname", objname);
    std::size_t found = objname.find_first_of('/');
    if (found != string::npos) {
      nspace = objname.substr(0, found);
      objname = objname.substr(found+1);
    }
    object_locator_t oloc(pool, nspace);
    r = curmap->object_locator_to_pg(object_t(objname), oloc,  rawpg);

    if (r < 0) {
      ss << "Invalid namespace/objname";
      return;
    }

    shard_id_t shardid =
	cmd_getval_cast_or<int64_t>(cmdmap, "shardid", shard_id_t::NO_SHARD);
    hobject_t obj(
	object_t(objname), ""s, CEPH_NOSNAP, rawpg.ps(), pool, nspace);
    ghobject_t gobj(obj, ghobject_t::NO_GEN, shardid);
    spg_t pgid(curmap->raw_pg_to_pg(rawpg), shardid);
    if (curmap->pg_is_ec(rawpg)) {
        if ((command != "injectdataerr") &&
	    (command != "injectmdataerr") &&
	    (command != "injectecreaderr") &&
	    (command != "injectecclearreaderr") &&
	    (command != "injectecwriteerr") &&
	    (command != "injectecclearwriteerr") &&
            (command != "injectparityread") &&
            (command != "injectclearparityread")) {
            ss << "Must not call on ec pool";
            return;
        }
    } else {
        if ((command == "injectecreaderr") ||
	    (command == "injectecclearreaderr") ||
	    (command == "injectecwriteerr") ||
	    (command == "injectecclearwriteerr") ||
            (command == "injectparityread") ||
            (command == "injectclearparityread")) {
            ss << "Only supported on ec pool";
            return;
        }
    }

    ObjectStore::Transaction t;

    if (command == "setomapval") {
      map<string, bufferlist> newattrs;
      bufferlist val;
      string key, valstr;
      cmd_getval(cmdmap, "key", key);
      cmd_getval(cmdmap, "val", valstr);

      val.append(valstr);
      newattrs[key] = val;
      t.omap_setkeys(coll_t(pgid), ghobject_t(obj), newattrs);
      r = store->queue_transaction(service->meta_ch, std::move(t));
      if (r < 0)
        ss << "error=" << r;
      else
        ss << "ok";
    } else if (command == "rmomapkey") {
      string key;
      cmd_getval(cmdmap, "key", key);

      t.omap_rmkey(coll_t(pgid), ghobject_t(obj), key);
      r = store->queue_transaction(service->meta_ch, std::move(t));
      if (r < 0)
        ss << "error=" << r;
      else
        ss << "ok";
    } else if (command == "setomapheader") {
      bufferlist newheader;
      string headerstr;

      cmd_getval(cmdmap, "header", headerstr);
      newheader.append(headerstr);
      t.omap_setheader(coll_t(pgid), ghobject_t(obj), newheader);
      r = store->queue_transaction(service->meta_ch, std::move(t));
      if (r < 0)
        ss << "error=" << r;
      else
        ss << "ok";
    } else if (command == "getomap") {
      //Debug: Output entire omap
      bufferlist hdrbl;
      map<string, bufferlist> keyvals;
      auto ch = store->open_collection(coll_t(pgid));
      if (!ch) {
	ss << "unable to open collection for " << pgid;
	r = -ENOENT;
      } else {
	r = store->omap_get(ch, ghobject_t(obj), &hdrbl, &keyvals);
	if (r >= 0) {
          ss << "header=" << string(hdrbl.c_str(), hdrbl.length());
          for (map<string, bufferlist>::iterator it = keyvals.begin();
	       it != keyvals.end(); ++it)
            ss << " key=" << (*it).first << " val="
               << string((*it).second.c_str(), (*it).second.length());
	} else {
          ss << "error=" << r;
	}
      }
    } else if (command == "truncobj") {
      int64_t trunclen;
      cmd_getval(cmdmap, "len", trunclen);
      t.truncate(coll_t(pgid), ghobject_t(obj), trunclen);
      r = store->queue_transaction(service->meta_ch, std::move(t));
      if (r < 0)
	ss << "error=" << r;
      else
	ss << "ok";
    } else if (command == "injectdataerr") {
      store->inject_data_error(gobj);
      ss << "ok";
    } else if (command == "injectmdataerr") {
      store->inject_mdata_error(gobj);
      ss << "ok";
    } else if (command == "injectecreaderr") {
      if (service->cct->_conf->bluestore_debug_inject_read_err) {
	int64_t type = cmd_getval_or<int64_t>(cmdmap, "type", 0);
        int64_t when = cmd_getval_or<int64_t>(cmdmap, "when", 0);
        int64_t duration = cmd_getval_or<int64_t>(cmdmap, "duration", 1);
	ss << ECInject::read_error(gobj, type, when, duration);
      } else {
	ss << "bluestore_debug_inject_read_err not enabled";
      }
    } else if (command == "injectecclearreaderr") {
      if (service->cct->_conf->bluestore_debug_inject_read_err) {
	int64_t type = cmd_getval_or<int64_t>(cmdmap, "type", 0);
	ss << ECInject::clear_read_error(gobj, type);
      } else {
	ss << "bluestore_debug_inject_read_err not enabled";
      }
    } else if (command == "injectecwriteerr") {
      if (service->cct->_conf->bluestore_debug_inject_read_err) {
	int64_t type = cmd_getval_or<int64_t>(cmdmap, "type", 0);
	int64_t when = cmd_getval_or<int64_t>(cmdmap, "when", 0);
        int64_t duration = cmd_getval_or<int64_t>(cmdmap, "duration", 1);
	ss << ECInject::write_error(gobj, type, when, duration);
      } else {
	ss << "bluestore_debug_inject_read_err not enabled";
      }
    } else if (command == "injectecclearwriteerr") {
      if (service->cct->_conf->bluestore_debug_inject_read_err) {
	int64_t type = cmd_getval_or<int64_t>(cmdmap, "type", 0);
	ss << ECInject::clear_write_error(gobj, type);
      } else {
	ss << "bluestore_debug_inject_read_err not enabled";
      }
    } else if (command == "injectparityread") {
      if (service->cct->_conf->bluestore_debug_inject_read_err) {
        ss << "injectparityread: " << ECInject::parity_read(obj);
      } else {
        ss << "bluestore_debug_inject_read_err not enabled";
      }
    } else if (command == "injectclearparityread") {
      if (service->cct->_conf->bluestore_debug_inject_read_err) {
        ss << "injectclearparityread: " << ECInject::clear_parity_read(obj);
      } else {
        ss << "bluestore_debug_inject_read_err not enabled";
      }
    }
    return;
  }
  if (command == "set_recovery_delay") {
    int64_t delay = cmd_getval_or<int64_t>(cmdmap, "utime", 0);
    ostringstream oss;
    oss << delay;
    int r = service->cct->_conf.set_val("osd_recovery_delay_start",
					 oss.str().c_str());
    if (r != 0) {
      ss << "set_recovery_delay: error setting "
	 << "osd_recovery_delay_start to '" << delay << "': error "
	 << r;
      return;
    }
    service->cct->_conf.apply_changes(nullptr);
    ss << "set_recovery_delay: set osd_recovery_delay_start "
       << "to " << service->cct->_conf->osd_recovery_delay_start;
    return;
  }
  if (command == "injectfull") {
    int64_t count = cmd_getval_or<int64_t>(cmdmap, "count", -1);
    string type = cmd_getval_or<string>(cmdmap, "type", "full");
    OSDService::s_names state;

    if (type == "none" || count == 0) {
      type = "none";
      count = 0;
    }
    state = service->get_full_state(type);
    if (state == OSDService::s_names::INVALID) {
      ss << "Invalid type use (none, nearfull, backfillfull, full, failsafe)";
      return;
    }
    service->set_injectfull(state, count);
    return;
  }
  ss << "Internal error - command=" << command;
}

// =========================================

// 监视器连接恢复后按启动阶段重试上线或重发尚待确认的状态。
void OSD::ms_handle_connect(Connection *con)
{
  dout(10) << __func__ << " con " << con << dendl;
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    // 在全局锁内核对停机与启动阶段，避免重连把已停止的实例重新拉起。
    std::lock_guard l(osd_lock);
    if (is_stopping())
      return;
    dout(10) << __func__ << " on mon" << dendl;

    // 预启动重新查询地图边界，已发送过上线请求则直接重发。
    if (is_preboot()) {
      start_boot();
    } else if (is_booting()) {
      _send_boot();       // resend boot message
    } else {
      // 先取地图读锁再取报告锁，和周期上报保持同一加锁次序。
      map_lock.lock_shared();
      std::lock_guard l2(mon_report_lock);

      utime_t now = ceph_clock_now();
      last_mon_report = now;

      // resend everything, it's a new session
      // 重新报告空间和存活需求，再恢复临时布局及合并的重发资格。
      send_full_update();
      send_alive();
      service.requeue_pg_temp();
      service.clear_sent_ready_to_merge();
      // 按保存的本地状态重发临时布局、合并、创建和迁移通知。
      service.send_pg_temp();
      service.send_ready_to_merge();
      service.send_pg_created();
      service.send_pg_migrated_pool();
      // 先把未确认的故障移回待发集合，再按当前地图重新报告。
      requeue_failures();
      send_failures();

      map_lock.unlock_shared();
      // 已活动实例额外发送信标，补齐监视器会话重建期间的进度。
      if (is_active()) {
	send_beacon(ceph::coarse_mono_clock::now());
      }
    }

    // full map requests may happen while active or pre-boot
    // 曾因校验等原因请求完整图时，重连后继续索取剩余区间。
    if (requested_full_first) {
      rerequest_full_maps();
    }
  }
}

// 给主动建立的 OSD 连接补建会话，监视器和管理器另有连接管理。
void OSD::ms_handle_fast_connect(Connection *con)
{
  if (con->get_peer_type() != CEPH_ENTITY_TYPE_MON &&
      con->get_peer_type() != CEPH_ENTITY_TYPE_MGR) {
    // 已有会话时保留原有的等图队列和预计版本。
    if (auto s = ceph::ref_cast<Session>(con->get_priv()); !s) {
      s = ceph::make_ref<Session>(cct, con);
      con->set_priv(s);
      dout(10) << " new session (outgoing) " << s << " con=" << s->con
          << " addr=" << s->con->get_peer_addr() << dendl;
      // we don't connect to clients
      ceph_assert(con->get_peer_type() == CEPH_ENTITY_TYPE_OSD);
      s->entity_name.set_type(CEPH_ENTITY_TYPE_OSD);
    }
  }
}

// 被动接入与主动连接交错时，为尚未绑定会话的对端补建 OSD 会话。
void OSD::ms_handle_fast_accept(Connection *con)
{
  if (con->get_peer_type() != CEPH_ENTITY_TYPE_MON &&
      con->get_peer_type() != CEPH_ENTITY_TYPE_MGR) {
    // 只有连接仍无私有状态才绑定，避免覆盖认证阶段建立的会话。
    if (auto s = ceph::ref_cast<Session>(con->get_priv()); !s) {
      s = ceph::make_ref<Session>(cct, con);
      con->set_priv(s);
      dout(10) << "new session (incoming)" << s << " con=" << con
          << " addr=" << con->get_peer_addr()
          << " must have raced with connect" << dendl;
      ceph_assert(con->get_peer_type() == CEPH_ENTITY_TYPE_OSD);
      s->entity_name.set_type(CEPH_ENTITY_TYPE_OSD);
    }
  }
}

// 连接重置时断开双向引用并清理会话级等待工作。
bool OSD::ms_handle_reset(Connection *con)
{
  auto session = ceph::ref_cast<Session>(con->get_priv());
  dout(2) << "ms_handle_reset con " << con << " session " << session.get() << dendl;
  // 没有关联会话时返回未处理，交由其他分发器判断。
  if (!session)
    return false;
  // 先重置观察者连接状态，再解除连接与会话之间的强引用环。
  session->wstate.reset(con);
  session->con->set_priv(nullptr);
  session->con.reset();  // break con <-> session ref cycle
  // note that we break session->con *before* the session_handle_reset
  // cleanup below.  this avoids a race between us and
  // PG::add_backoff, Session::check_backoff, etc.
  // 在会话分发锁内撤销等图登记、清除退避并逐项归还等待引用。
  session_handle_reset(session);
  return true;
}

// 按快速失败开关决定是否将连接被拒转换成即时故障报告。
bool OSD::ms_handle_refused(Connection *con)
{
  if (!cct->_conf->osd_fast_fail_on_connection_refused)
    return false;

  auto session = ceph::ref_cast<Session>(con->get_priv());
  dout(2) << "ms_handle_refused con " << con << " session " << session.get() << dendl;
  // 缺少会话时无法沿此路径认领拒绝事件。
  if (!session)
    return false;
  int type = con->get_peer_type();
  // handle only OSD failures here
  if (monc && (type == CEPH_ENTITY_TYPE_OSD)) {
    OSDMapRef osdmap = get_osdmap();
    if (osdmap) {
      // 从各通信地址反查节点，只上报当前地图仍认为在线的 OSD。
      int id = osdmap->identify_osd_on_all_channels(con->get_peer_addr());
      if (id >= 0 && osdmap->is_up(id)) {
	// I'm cheating mon heartbeat grace logic, because we know it's not going
	// to respawn alone. +1 so we won't hit any boundary case.
	// 将失败时长设为宽限秒数加一，并携带立即失败标志。
	monc->send_mon_message(
	  new MOSDFailure(
	    monc->get_fsid(),
	    id,
	    osdmap->get_addrs(id),
	    cct->_conf->osd_heartbeat_grace + 1,
	    osdmap->get_epoch(),
	    MOSDFailure::FLAG_IMMEDIATE | MOSDFailure::FLAG_FAILED
	    ));
      }
    }
  }
  return true;
}

// 监视器版本查询回调把最新、最旧两个参数换成预启动需要的顺序。
struct CB_OSD_GetVersion {
  OSD *osd;
  explicit CB_OSD_GetVersion(OSD *o) : osd(o) {}
  void operator ()(boost::system::error_code ec, version_t newest,
		   version_t oldest) {
    // 只有查询成功才把区间交回 OSD，失败不使用回调中的版本值。
    if (!ec)
      osd->_got_mon_epochs(oldest, newest);
  }
};

// 先通过健康门槛，再异步查询监视器保留的地图区间。
void OSD::start_boot()
{
  // 不健康时进入等待状态并催促心跳采样，本轮不发送上线请求。
  if (!_is_healthy()) {
    // if we are not healthy, do not mark ourselves up (yet)
    dout(1) << "not healthy; waiting to boot" << dendl;
    if (!is_waiting_for_healthy())
      start_waiting_for_healthy();
    // send pings sooner rather than later
    heartbeat_kick();
    return;
  }
  dout(1) << __func__ << dendl;
  // 先登记预启动态，让版本回调能够识别结果是否仍然适用。
  set_state(STATE_PREBOOT);
  dout(10) << "start_boot - have maps " << superblock.get_maps() << dendl;
  monc->get_version("osdmap", CB_OSD_GetVersion(this));
}

// 在全局锁内复查启动阶段，忽略关停或已离开预启动后的迟到结果。
void OSD::_got_mon_epochs(epoch_t oldest, epoch_t newest)
{
  std::lock_guard l(osd_lock);
  if (is_preboot()) {
    _preboot(oldest, newest);
  }
}

// 综合地图新旧、空间状态和快照记录决定能否发送上线请求。
void OSD::_preboot(epoch_t oldest, epoch_t newest)
{
  ceph_assert(is_preboot());
  dout(10) << __func__ << " _preboot mon has osdmaps "
	   << oldest << ".." << newest << dendl;

  // ensure our local fullness awareness is accurate
  {
    // 在心跳锁下刷新容量判断，避免依据过期的满盘状态启动。
    std::lock_guard l(heartbeat_lock);
    heartbeat();
  }

  const auto& monmap = monc->monmap;
  const auto osdmap = get_osdmap();
  // if our map within recent history, try to add ourselves to the osdmap.
  // 零版地图尚无有效集群布局，继续走末尾订阅路径。
  if (osdmap->get_epoch() == 0) {
    derr << "waiting for initial osdmap" << dendl;
  // 若本机已标为销毁，只有地图追到监视器最新版本才退出，否则继续取图核实。
  } else if (osdmap->is_destroyed(whoami)) {
    derr << "osdmap says I am destroyed" << dendl;
    // provide a small margin so we don't livelock seeing if we
    // un-destroyed ourselves.
    if (osdmap->get_epoch() > newest - 1) {
      exit(0);
    }
  // 禁止上线或缺少所需排序特性时暂缓发送启动消息。
  } else if (osdmap->is_noup(whoami)) {
    derr << "osdmap NOUP flag is set, waiting for it to clear" << dendl;
  } else if (!osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE)) {
    derr << "osdmap SORTBITWISE OSDMap flag is NOT set; please set it"
	 << dendl;
  // 本机空间标志与地图不符时先上报，等待后续地图反映变更。
  } else if (service.need_fullness_update()) {
    derr << "osdmap fullness state needs update" << dendl;
    send_full_update();
  // 支持清除历史补取的集群在上线前先补齐缺失的快照区间。
  } else if (monmap.min_mon_release >= ceph_release_t::octopus &&
	     superblock.purged_snaps_last < superblock.current_epoch) {
    dout(10) << __func__ << " purged_snaps_last " << superblock.purged_snaps_last
	     << " < newest_map " << superblock.current_epoch << dendl;
    _get_purged_snaps();
  // 本地图可接上保留区间且剩余差距小于一批消息容量时才安排上线。
  } else if (osdmap->get_epoch() >= oldest - 1 &&
	     osdmap->get_epoch() + cct->_conf->osd_map_message_max > newest) {

    // wait for pgs to fully catch up in a different thread, since
    // this thread might be required for splitting and merging PGs to
    // make progress.
    // 由启动完成线程等待 PG 追图，避免阻塞消息分发线程。
    boot_finisher.queue(
      new LambdaContext(
	[this](int r) {
	  std::unique_lock l(osd_lock);
	  if (is_preboot()) {
	    dout(10) << __func__ << " waiting for peering work to drain"
		     << dendl;
	    // 放开全局锁逐分片等待最慢的 PG，允许并发切图继续推进。
	    l.unlock();
	    for (auto shard : shards) {
	      shard->wait_min_pg_epoch(get_osdmap_epoch());
	    }
	    l.lock();
	  }
	  // 等待结束重获锁后仍在预启动态才真正发出上线请求。
	  if (is_preboot()) {
	    _send_boot();
	  }
	}));
    return;
  }

  // get all the latest maps
  // 能接续时从下一版订阅，已落到裁剪边界之外则强制重订。
  if (osdmap->get_epoch() + 1 >= oldest)
    osdmap_subscribe(osdmap->get_epoch() + 1, false);
  else
    osdmap_subscribe(oldest - 1, true);
}

// 从超级块记录的清除进度开始，向监视器索取缺失的快照历史。
void OSD::_get_purged_snaps()
{
  // NOTE: this is a naive, stateless implementaiton.  it may send multiple
  // overlapping requests to the mon, which will be somewhat inefficient, but
  // it should be reliable.
  dout(10) << __func__ << " purged_snaps_last " << superblock.purged_snaps_last
	   << ", newest_map " << superblock.current_epoch << dendl;
  // The monitor returns the epochs (start, last]. Only ask for the epochs
  // we have maps for: the maps that follow are recorded as they arrive
  // (see handle_osd_map()).
  const epoch_t start = superblock.purged_snaps_last;
  const epoch_t last = superblock.current_epoch;
  // 同一起点的重试不扩大原请求末版，避免追逐不断前移的地图。
  if (purged_snaps_request && purged_snaps_request->start == start) {
    // a reply may match either request: assume the narrower range
    purged_snaps_request->last = std::min(purged_snaps_request->last, last);
  } else {
    purged_snaps_request = purged_snaps_request_t{start, last};
  }
  // 将本次固定的起止边界随消息交给监视器。
  MMonGetPurgedSnaps *m =
    new MMonGetPurgedSnaps(start, purged_snaps_request->last);
  monc->send_mon_message(m);
}

// 按请求边界接收已清除快照区间，分段持久化后继续启动。
void OSD::handle_get_purged_snaps_reply(MMonGetPurgedSnapsReply *m)
{
  dout(10) << __func__ << " " << *m << dendl;
  // 用作用域清理覆盖正常处理和所有过期回复分支。
  auto put_msg = make_scope_guard([m] { m->put(); });

  // 只接受仍在预启动且起点同时匹配请求与本地水位的回复。
  if (!is_preboot() || !purged_snaps_request ||
      m->start != purged_snaps_request->start ||
      m->start != superblock.purged_snaps_last) {
    dout(10) << __func__ << " not matching the pending request" << dendl;
    return;
  }
  // The reply covers the epochs (start, last] - but its 'last' may be
  // beyond the requested range: the monitor may report the first epoch
  // it did not return, or (if it found nothing) the requested 'last'.
  // 回复覆盖范围不得超出已请求末版，也不得使本地进度倒退。
  const epoch_t covered = std::min(m->last, purged_snaps_request->last);
  if (covered < superblock.purged_snaps_last) {
    return;
  }
  // 有效回复消费本轮请求，超出覆盖范围的快照记录不参与写入。
  purged_snaps_request.reset();
  // the rows of the epochs beyond 'covered' are fetched again later
  m->purged_snaps.erase(
    m->purged_snaps.upper_bound(covered), m->purged_snaps.end());

  ObjectStore::Transaction t;
  {
    OSDriver osdriver{store.get(), service.meta_ch, make_purged_snaps_oid()};
    // 将快照清除区间和对应超级块水位放进同一个事务。
    SnapMapper::record_purged_snaps(
      cct,
      osdriver,
      osdriver.get_transaction(&t),
      m->purged_snaps);
  }
  superblock.purged_snaps_last = covered;
  write_superblock(cct, superblock, t);
  store->queue_transaction(
    service.meta_ch,
    std::move(t));
  // 排队后先发布内存进度，仍落后则继续请求，否则重新核对启动条件。
  service.publish_superblock(superblock);
  if (covered < superblock.current_epoch) {
    _get_purged_snaps();
  } else {
    start_boot();
  }
}

// 只在地图标志与本地容量级别不一致时报告最高压力级别。
void OSD::send_full_update()
{
  if (!service.need_fullness_update())
    return;
  unsigned state = 0;
  // 由重到轻选择一个标志，全部解除时发送零以清除原状态。
  if (service.is_full()) {
    state = CEPH_OSD_FULL;
  } else if (service.is_backfillfull()) {
    state = CEPH_OSD_BACKFILLFULL;
  } else if (service.is_nearfull()) {
    state = CEPH_OSD_NEARFULL;
  }
  set<string> s;
  OSDMap::calc_state_set(state, s);
  dout(10) << __func__ << " want state " << s << dendl;
  monc->send_mon_message(new MOSDFull(get_osdmap_epoch(), state));
}

// 重置健康采样起点并订阅下一版，等待本机可再次尝试上线。
void OSD::start_waiting_for_healthy()
{
  dout(1) << "start_waiting_for_healthy" << dendl;
  set_state(STATE_WAITING_FOR_HEALTHY);
  last_heartbeat_resample = utime_t();

  // subscribe to osdmap updates, in case our peers really are known to be dead
  osdmap_subscribe(get_osdmap_epoch() + 1, false);
}

// 同时检查本地工作线程健康和重新上线所需的心跳覆盖率。
bool OSD::_is_healthy()
{
  if (!cct->get_heartbeat_map()->is_healthy()) {
    dout(1) << "is_healthy false -- internal heartbeat failed" << dendl;
    return false;
  }

  // 只有等待恢复健康时才进一步检查对端响应比例。
  if (is_waiting_for_healthy()) {
     utime_t now = ceph_clock_now();
     // 最近下线记录已过期时直接通过额外的对端检查。
     if (osd_markdown_log.empty()) {
       dout(5) << __func__ << " force returning true since last markdown"
               << " was " << cct->_conf->osd_max_markdown_period
               << "s ago" << dendl;
       return true;
    }
    // 心跳锁内对同一批对端计算健康数与总数。
    std::lock_guard l(heartbeat_lock);
    int num = 0, up = 0;
    for (map<int,HeartbeatInfo>::iterator p = heartbeat_peers.begin();
	 p != heartbeat_peers.end();
	 ++p) {
      if (p->second.is_healthy(now))
	++up;
      ++num;
    }
    // 健康数低于配置比例才拒绝，空集合不会因这一条件被拒绝。
    if ((float)up < (float)num * cct->_conf->osd_heartbeat_min_healthy_ratio) {
      dout(1) << "is_healthy false -- only " << up << "/" << num << " up peers (less than "
	      << int(cct->_conf->osd_heartbeat_min_healthy_ratio * 100.0) << "%)" << dendl;
      return false;
    }
  }

  return true;
}

// 补齐通信地址和回环会话后，将本机身份及启动版本交给监视器。
void OSD::_send_boot()
{
  dout(10) << "_send_boot" << dendl;
  Connection *local_connection =
    cluster_messenger->get_loopback_connection().get();
  entity_addrvec_t client_addrs = client_messenger->get_myaddrs();
  entity_addrvec_t cluster_addrs = cluster_messenger->get_myaddrs();

  dout(20) << " initial client_addrs " << client_addrs
	   << ", cluster_addrs " << cluster_addrs
	   << ", hb_back_addrs " << hb_back_server_messenger->get_myaddrs()
	   << ", hb_front_addrs " << hb_front_server_messenger->get_myaddrs()
	   << dendl;
  // 借客户端地址补全未知的集群地址，变更后重新读取。
  if (cluster_messenger->set_addr_unknowns(client_addrs)) {
    dout(10) << " assuming cluster_addrs match client_addrs "
	     << client_addrs << dendl;
    cluster_addrs = cluster_messenger->get_myaddrs();
  }
  // 回环连接还没有会话时补发快速连接通知。
  if (auto session = local_connection->get_priv(); !session) {
    cluster_messenger->ms_deliver_handle_fast_connect(local_connection);
  }

  // 后端心跳跟随集群地址，前端心跳跟随客户端地址。
  local_connection = hb_back_server_messenger->get_loopback_connection().get();
  if (hb_back_server_messenger->set_addr_unknowns(cluster_addrs)) {
    dout(10) << " assuming hb_back_addrs match cluster_addrs "
	     << cluster_addrs << dendl;
  }
  if (auto session = local_connection->get_priv(); !session) {
    hb_back_server_messenger->ms_deliver_handle_fast_connect(local_connection);
  }

  local_connection = hb_front_server_messenger->get_loopback_connection().get();
  if (hb_front_server_messenger->set_addr_unknowns(client_addrs)) {
    dout(10) << " assuming hb_front_addrs match client_addrs "
	     << client_addrs << dendl;
  }
  if (auto session = local_connection->get_priv(); !session) {
    hb_front_server_messenger->ms_deliver_handle_fast_connect(local_connection);
  }

  // we now know what our front and back addrs will be, and we are
  // about to tell the mon what our metadata (including numa bindings)
  // are, so now is a good time!
  set_numa_affinity();

  // 发送前重新读取各地址，纳入初始化期间发生的后台更新。
  cluster_addrs = cluster_messenger->get_myaddrs(); // honor background updates
  entity_addrvec_t hb_back_addrs = hb_back_server_messenger->get_myaddrs();
  entity_addrvec_t hb_front_addrs = hb_front_server_messenger->get_myaddrs();
  MOSDBoot *mboot = new MOSDBoot(
    superblock, get_osdmap_epoch(), service.get_boot_epoch(),
    hb_back_addrs, hb_front_addrs, cluster_addrs,
    CEPH_FEATURES_ALL);
  dout(10) << " final client_addrs " << client_addrs
	   << ", cluster_addrs " << cluster_addrs
	   << ", hb_back_addrs " << hb_back_addrs
	   << ", hb_front_addrs " << hb_front_addrs
	   << dendl;
  _collect_metadata(&mboot->metadata);
  // 消息交给监视器后只进入启动中，正式活动要等地图确认本轮上线。
  monc->send_mon_message(mboot);
  set_state(STATE_BOOTING);
}

void OSD::_collect_metadata(map<string,string> *pm)
{
  // config info
  (*pm)["osd_data"] = dev_path;
  if (store->get_type() == "filestore") {
    // not applicable for bluestore
    (*pm)["osd_journal"] = journal_path;
  }
  (*pm)["front_addr"] = stringify(client_messenger->get_myaddrs());
  (*pm)["back_addr"] = stringify(cluster_messenger->get_myaddrs());
  (*pm)["hb_front_addr"] = stringify(hb_front_server_messenger->get_myaddrs());
  (*pm)["hb_back_addr"] = stringify(hb_back_server_messenger->get_myaddrs());

  // backend
  (*pm)["osd_objectstore"] = store->get_type();
  (*pm)["rotational"] = store_is_rotational ? "1" : "0";
  (*pm)["journal_rotational"] = journal_is_rotational ? "1" : "0";
  (*pm)["default_device_class"] = store->get_default_device_class();
  string osdspec_affinity;
  int r = store->read_meta("osdspec_affinity", &osdspec_affinity);
  if (r < 0 || osdspec_affinity.empty()) {
    osdspec_affinity = "";
  }
  (*pm)["osdspec_affinity"] = osdspec_affinity;
  string ceph_version_when_created;
  r = store->read_meta("ceph_version_when_created", &ceph_version_when_created);
  if (r <0 || ceph_version_when_created.empty()) {
    ceph_version_when_created = "";
  }
  (*pm)["ceph_version_when_created"] = ceph_version_when_created;
  string created_at;
  r = store->read_meta("created_at", &created_at);
  if (r < 0 || created_at.empty()) {
    created_at = "";
  }
  (*pm)["created_at"] = created_at;
  store->collect_metadata(pm);

  collect_sys_info(pm, cct);

  (*pm)["front_iface"] = pick_iface(
    cct,
    client_messenger->get_myaddrs().front().get_sockaddr_storage());
  (*pm)["back_iface"] = pick_iface(
    cct,
    cluster_messenger->get_myaddrs().front().get_sockaddr_storage());

  // network numa
  {
    int node = -1;
    set<int> nodes;
    set<string> unknown;
    for (auto nm : { "front_iface", "back_iface" }) {
      if (!(*pm)[nm].size()) {
	unknown.insert(nm);
	continue;
      }
      int n = -1;
      int r = get_iface_numa_node((*pm)[nm], &n);
      if (r < 0) {
	unknown.insert((*pm)[nm]);
	continue;
      }
      nodes.insert(n);
      if (node < 0) {
	node = n;
      }
    }
    if (unknown.size()) {
      (*pm)["network_numa_unknown_ifaces"] = stringify(unknown);
    }
    if (!nodes.empty()) {
      (*pm)["network_numa_nodes"] = stringify(nodes);
    }
    if (node >= 0 && nodes.size() == 1 && unknown.empty()) {
      (*pm)["network_numa_node"] = stringify(node);
    }
  }

  if (numa_node >= 0) {
    (*pm)["numa_node"] = stringify(numa_node);
    (*pm)["numa_node_cpus"] = cpu_set_to_str_list(numa_cpu_set_size,
						  &numa_cpu_set);
  }

  set<string> devnames;
  store->get_devices(&devnames);
  map<string,string> errs;
  get_device_metadata(devnames, pm, &errs);
  for (auto& i : errs) {
    dout(1) << __func__ << " " << i.first << ": " << i.second << dendl;
  }
  dout(10) << __func__ << " " << *pm << dendl;
}

// 合并各 PG 要求的存活版本上界，只为更大的目标发起报告。
void OSD::queue_want_up_thru(epoch_t want)
{
  // 先固定地图读视图，再用报告锁保护多个 PG 共享的目标值。
  std::shared_lock map_locker{map_lock};
  epoch_t cur = get_osdmap()->get_up_thru(whoami);
  std::lock_guard report_locker(mon_report_lock);
  if (want > up_thru_wanted) {
    dout(10) << "queue_want_up_thru now " << want << " (was " << up_thru_wanted << ")"
	     << ", currently " << cur
	     << dendl;
    up_thru_wanted = want;
    send_alive();
  } else {
    dout(10) << "queue_want_up_thru want " << want << " <= queued " << up_thru_wanted
	     << ", currently " << cur
	     << dendl;
  }
}

// 本机仍在图中且目标超过已确认的存活版本时向监视器发送存活报告。
void OSD::send_alive()
{
  ceph_assert(ceph_mutex_is_locked(mon_report_lock));
  const auto osdmap = get_osdmap();
  if (!osdmap->exists(whoami))
    return;
  epoch_t up_thru = osdmap->get_up_thru(whoami);
  dout(10) << "send_alive up_thru currently " << up_thru << " want " << up_thru_wanted << dendl;
  if (up_thru_wanted > up_thru) {
    dout(10) << "send_alive want " << up_thru_wanted << dendl;
    monc->send_mon_message(new MOSDAlive(osdmap->get_epoch(), up_thru_wanted));
  }
}

// 合并尚未满足的完整图请求，只发送新增的尾部版本区间。
void OSD::request_full_map(epoch_t first, epoch_t last)
{
  dout(10) << __func__ << " " << first << ".." << last
	   << ", previously requested "
	   << requested_full_first << ".." << requested_full_last << dendl;
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  ceph_assert(first > 0 && last > 0);
  ceph_assert(first <= last);
  ceph_assert(first >= requested_full_first);  // we shouldn't ever ask for older maps
  // 零起点表示没有在途区间，首次请求同时记录两端。
  if (requested_full_first == 0) {
    // first request
    requested_full_first = first;
    requested_full_last = last;
  // 已有末版覆盖本次需求时不重复申请。
  } else if (last <= requested_full_last) {
    // dup
    return;
  } else {
    // additional request
    // 扩展时从旧末版的下一版开始，保持请求区间连续。
    first = requested_full_last + 1;
    requested_full_last = last;
  }
  MMonGetOSDMap *req = new MMonGetOSDMap;
  req->request_full(first, last);
  monc->send_mon_message(req);
}

// 收到或成功还原完整图后推进待补区间的起点。
void OSD::got_full_map(epoch_t e)
{
  ceph_assert(requested_full_first <= requested_full_last);
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  if (requested_full_first == 0) {
    dout(20) << __func__ << " " << e << ", nothing requested" << dendl;
    return;
  }
  // 更早的版本不能推进当前请求，直接忽略。
  if (e < requested_full_first) {
    dout(10) << __func__ << " " << e << ", requested " << requested_full_first
	     << ".." << requested_full_last
	     << ", ignoring" << dendl;
    return;
  }
  // 已到达请求末版就清空两端，否则从当前版之后继续补取。
  if (e >= requested_full_last) {
    dout(10) << __func__ << " " << e << ", requested " << requested_full_first
	     << ".." << requested_full_last << ", resetting" << dendl;
    requested_full_first = requested_full_last = 0;
    return;
  }

  requested_full_first = e + 1;

  dout(10) << __func__ << " " << e << ", requested " << requested_full_first
           << ".." << requested_full_last
           << ", still need more" << dendl;
}

// 监视器重连后把未确认的故障连同原始起始时间移回待报队列。
void OSD::requeue_failures()
{
  std::lock_guard l(heartbeat_lock);
  unsigned old_queue = failure_queue.size();
  unsigned old_pending = failure_pending.size();
  for (auto p = failure_pending.begin(); p != failure_pending.end(); ) {
    failure_queue[p->first] = p->second.first;
    failure_pending.erase(p++);
  }
  dout(10) << __func__ << " " << old_queue << " + " << old_pending << " -> "
	   << failure_queue.size() << dendl;
}

// 在心跳锁内发送新增故障，并保存撤回报告所需的实例地址。
void OSD::send_failures()
{
  ceph_assert(ceph_mutex_is_locked(map_lock));
  ceph_assert(ceph_mutex_is_locked(mon_report_lock));
  std::lock_guard l(heartbeat_lock);
  utime_t now = ceph_clock_now();
  const auto osdmap = get_osdmap();
  while (!failure_queue.empty()) {
    int osd = failure_queue.begin()->first;
    // 已在等待监视器处理的故障不重复发送。
    if (!failure_pending.count(osd)) {
      // 将故障起点到当前的时长折为整数秒随报告发送。
      int failed_for = (int)(double)(now - failure_queue.begin()->second);
      monc->send_mon_message(
	new MOSDFailure(
	  monc->get_fsid(),
	  osd,
	  osdmap->get_addrs(osd),
	  failed_for,
	  osdmap->get_epoch()));
      // 保留原起点和本次报告所用地址，随后移除待发项。
      failure_pending[osd] = make_pair(failure_queue.begin()->second,
				       osdmap->get_addrs(osd));
    }
    failure_queue.erase(osd);
  }
}

// 用存活标志和原实例地址撤回针对该对端的失败判断。
void OSD::send_still_alive(epoch_t epoch, int osd, const entity_addrvec_t &addrs)
{
  MOSDFailure *m = new MOSDFailure(monc->get_fsid(), osd, addrs, 0, epoch,
				   MOSDFailure::FLAG_ALIVE);
  monc->send_mon_message(m);
}

// 在心跳锁内逐条撤销已发报告，避免沿用旧实例的故障判断。
void OSD::cancel_pending_failures()
{
  std::lock_guard l(heartbeat_lock);
  auto it = failure_pending.begin();
  while (it != failure_pending.end()) {
    dout(10) << __func__ << " canceling in-flight failure report for osd."
             << it->first << dendl;
    send_still_alive(get_osdmap_epoch(), it->first, it->second.second);
    failure_pending.erase(it++);
  }
}

// 向支持信标的监视器报告本机版本、清洁进度和快照扫描时间。
void OSD::send_beacon(const ceph::coarse_mono_clock::time_point& now)
{
  const auto& monmap = monc->monmap;
  // send beacon to mon even if we are just connected, and the monmap is not
  // initialized yet by then.
  if (monmap.epoch > 0 &&
      monmap.get_required_features().contains_all(
        ceph::features::mon::FEATURE_LUMINOUS)) {
    dout(20) << __func__ << " sending" << dendl;
    MOSDBeacon* beacon = nullptr;
    {
      // 锁内同时复制最低清洁版本及对应统计中的 PG 列表，并记录发送时刻。
      std::lock_guard l{min_last_epoch_clean_lock};
      beacon = new MOSDBeacon(get_osdmap_epoch(),
			      min_last_epoch_clean,
			      superblock.last_purged_snaps_scrub,
			      cct->_conf->osd_beacon_report_interval);
      beacon->pgs = min_last_epoch_clean_pgs;
      last_sent_beacon = now;
    }
    // 退出统计锁后再把信标交给监视器客户端。
    monc->send_mon_message(beacon);
  } else {
    dout(20) << __func__ << " not sending" << dendl;
  }
}

// 用单调时钟检查距上次信标是否已超过配置秒数。
void OSD::maybe_send_beacon()
{
  bool need_send_beacon = false;
  const auto now = ceph::coarse_mono_clock::now();
  {
    // borrow lec lock to protect last_sent_beacon from changing
    std::lock_guard l{min_last_epoch_clean_lock};
    const auto elapsed = now - last_sent_beacon;
    if (std::chrono::duration_cast<std::chrono::seconds>(elapsed).count() >
      cct->_conf->osd_beacon_report_interval) {
      need_send_beacon = true;
    }
  }
  // 在锁外调用发送函数，避免重复取得清洁进度锁。
  if (need_send_beacon) {
    send_beacon(now);
  } else {
    dout(20) << __func__ << " beacon would be too frequent; skipping" << dendl;
  }
}

void OSD::handle_command(MCommand *m)
{
  ConnectionRef con = m->get_connection();
  auto session = ceph::ref_cast<Session>(con->get_priv());
  if (!session) {
    con->send_message(new MCommandReply(m, -EACCES));
    m->put();
    return;
  }
  if (!session->caps.allow_all()) {
    con->send_message(new MCommandReply(m, -EACCES));
    m->put();
    return;
  }
  cct->get_admin_socket()->queue_tell_command(m);
  m->put();
}

namespace {
  // 在等待 PG 版本期间暂时释放调用者持有的互斥锁，离开作用域时恢复。
  class unlock_guard {
    ceph::mutex& m;
  public:
    explicit unlock_guard(ceph::mutex& mutex)
      : m(mutex)
    {
      m.unlock();
    }
    // 禁止复制，避免多个析构函数对同一把锁重复加锁。
    unlock_guard(unlock_guard&) = delete;
    ~unlock_guard() {
      m.lock();
    }
  };
}

// 在全局锁内认领一次已清除快照扫描，并将实际遍历交给后台线程。
bool OSD::queue_purged_snaps_scrub(Context *on_finish)
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  // 已有扫描或正在停机时返回假，此分支不会调用完成通知。
  if (purged_snaps_scrub_running || is_stopping()) {
    dout(10) << __func__ << " not queued: "
	     << (is_stopping() ? "stopping" : "already running") << dendl;
    return false;
  }
  dout(10) << __func__ << dendl;
  // 先设置运行标志再排队，避免并发入口重复提交。
  purged_snaps_scrub_running = true;
  purged_snaps_scrub_finisher.queue(new LambdaContext(
    [this, on_finish](int) {
      const int r = scrub_purged_snaps();
      // 有完成回调时传回扫描结果，排队成功本身不代表扫描完成。
      if (on_finish) {
        on_finish->complete(r);
      }
    }));
  return true;
}

// 请求后台扫描中止，并在关闭存储之前等待扫描队列排空。
void OSD::stop_purged_snaps_scrub()
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  ceph_assert(is_stopping());  // no new scrub is queued from now on
  dout(10) << __func__ << dendl;
  purged_snaps_scrub_abort = true;
  // the scrub takes osd_lock to finish
  // 扫描退出时也要持有全局锁，因此等待期间暂时释放。
  osd_lock.unlock();
  purged_snaps_scrub_finisher.wait_for_empty();
  osd_lock.lock();
  dout(10) << __func__ << " done" << dendl;
}

// 比对快照映射与清除记录，为残留条目重新安排 PG 裁剪。
int OSD::scrub_purged_snaps()
{
  dout(10) << __func__ << dendl;
  std::unique_lock l{osd_lock};
  // destroyed before 'l': osd_lock is held
  // 用作用域清理在所有返回路径撤销运行标志。
  auto clear_running = make_scope_guard([this] {
    ceph_assert(ceph_mutex_is_locked_by_me(osd_lock));
    purged_snaps_scrub_running = false;
  });
  // 任务排队后若已停机，直接将关闭错误返回给完成回调。
  if (is_stopping()) {
    return -ESHUTDOWN;
  }
  // 将中止标志交给扫描器，后台遍历期间无需持有全局锁。
  SnapMapper::Scrubber s(cct, store.get(), service.meta_ch,
			 make_snapmapper_oid(),
			 make_purged_snaps_oid(),
			 &purged_snaps_scrub_abort);
  clog->debug() << "purged_snaps scrub starts";
  l.unlock();

  // for testing: a long scrub
  if (const auto delay = cct->_conf.get_val<double>(
	"osd_debug_purged_snaps_scrub_delay"); delay > 0) {
    dout(10) << __func__ << " delaying for " << delay << "s" << dendl;
    const auto until = ceph::mono_clock::now() + ceph::make_timespan(delay);
    while (!purged_snaps_scrub_abort && ceph::mono_clock::now() < until) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }

  s.run();
  // 扫描被中止时重获全局锁再返回，避免无锁清除运行标志。
  if (s.aborted) {
    // stray results are incomplete, and the PGs are about to be shut down
    dout(10) << __func__ << " aborted" << dendl;
    l.lock();
    return -ESHUTDOWN;
  }
  if (s.stray.size()) {
    clog->debug() << "purged_snaps scrub found " << s.stray.size() << " strays";
  } else {
    clog->debug() << "purged_snaps scrub ok";
  }
  set<pair<spg_t,snapid_t>> queued;
  // 逐个把残留对象的池、哈希和分片号换算成当前 PG。
  for (auto& [pool, snap, hash, shard] : s.stray) {
    // 停机也可能发生在扫描结束后的重排阶段，此时停止继续投递。
    if (purged_snaps_scrub_abort) {
      // shutting down: do not hold it up by waiting for the PGs' locks.
      // last_purged_snaps_scrub is not updated, so the scrub is due again
      // once the OSD is restarted
      dout(10) << __func__ << " aborted while requeueing" << dendl;
      break;
    }
    const pg_pool_t *pi = get_osdmap()->get_pg_pool(pool);
    // 池已经消失时无法再映射到有效 PG。
    if (!pi) {
      dout(20) << __func__ << " pool " << pool << " dne" << dendl;
      continue;
    }
    pg_t pgid(pi->raw_hash_to_pg(hash), pool);
    spg_t spgid(pgid, shard);
    pair<spg_t,snapid_t> p(spgid, snap);
    // 同一 PG 中同一快照只安排一次重裁剪。
    if (queued.count(p)) {
      dout(20) << __func__ << " pg " << spgid << " snap " << snap
	       << " already queued" << dendl;
      continue;
    }
    // 重新查找并锁定 PG，扫描后已经移除的实例直接跳过。
    PGRef pg = lookup_lock_pg(spgid);
    if (!pg) {
      dout(20) << __func__ << " pg " << spgid << " not found" << dendl;
      continue;
    }
    queued.insert(p);
    dout(10) << __func__ << " requeue pg " << spgid << " " << pg << " snap "
	     << snap << dendl;
    // 只在 PG 锁内登记重裁剪请求，提交后立即放锁。
    pg->queue_snap_retrim(snap);
    pg->unlock();
  }
  // 恢复全局锁并复查停机，避免关停期间继续更新超级块。
  l.lock();
  if (is_stopping()) {
    return -ESHUTDOWN;
  }
  dout(10) << __func__ << " done queueing pgs, updating superblock" << dendl;
  ObjectStore::Transaction t;
  // 持久化的是本轮扫描时间，重新排队的裁剪仍可能尚未完成。
  superblock.last_purged_snaps_scrub = ceph_clock_now();
  write_superblock(cct, superblock, t);
  int tr = store->queue_transaction(service.meta_ch, std::move(t), nullptr);
  ceph_assert(tr == 0);
  // 活动态下按信标间隔向监视器报告最新进度。
  if (is_active()) {
    maybe_send_beacon();
  }
  dout(10) << __func__ << " done" << dendl;
  return 0;
}

void OSD::probe_smart(const string& only_devid, ostream& ss)
{
  set<string> devnames;
  store->get_devices(&devnames);
  uint64_t smart_timeout = cct->_conf.get_val<uint64_t>(
    "osd_smart_report_timeout");

  // == typedef std::map<std::string, mValue> mObject;
  json_spirit::mObject json_map;

  for (auto dev : devnames) {
    // smartctl works only on physical devices; filter out any logical device
    if (dev.find("dm-") == 0) {
      continue;
    }

    string err;
    string devid = get_device_id(dev, &err);
    if (devid.size() == 0) {
      dout(10) << __func__ << " no unique id for dev " << dev << " ("
	       << err << "), skipping" << dendl;
      continue;
    }
    if (only_devid.size() && devid != only_devid) {
      continue;
    }

    json_spirit::mValue smart_json;
    if (block_device_get_metrics(dev, smart_timeout,
				 &smart_json)) {
      dout(10) << "block_device_get_metrics failed for /dev/" << dev << dendl;
      continue;
    }
    json_map[devid] = smart_json;
  }
  json_spirit::write(json_map, ss, json_spirit::pretty_print);
}

// 专用心跳分发器只将 OSD 探测消息交给心跳状态处理。
bool OSD::heartbeat_dispatch(Message *m)
{
  dout(30) << "heartbeat_dispatch " << m << dendl;
  switch (m->get_type()) {

  case CEPH_MSG_PING:
    dout(10) << "ping from " << m->get_source_inst() << dendl;
    m->put();
    break;

  // 处理函数接管消息引用，普通探测及未知类型由此处直接释放。
  case MSG_OSD_PING:
    handle_osd_ping(static_cast<MOSDPing*>(m));
    break;

  default:
    dout(0) << "dropping unexpected message " << *m << " from " << m->get_source_inst() << dendl;
    m->put();
  }

  return true;
}

// 普通分发串行修改 OSD 状态，停机确认另走唤醒路径。
bool OSD::ms_dispatch(Message *m)
{
  dout(20) << "OSD::ms_dispatch: " << *m << dendl;
  // 停机线程可能正持有 osd_lock 等确认，先通知它再释放消息。
  if (m->get_type() == MSG_OSD_MARK_ME_DOWN) {
    service.got_stop_ack();
    m->put();
    return true;
  }

  // lock!

  // 与切图和停机串行，拿到锁后再判断这条消息能否执行。
  osd_lock.lock();
  if (is_stopping()) {
    // 停机时退出临界区并归还消息引用。
    osd_lock.unlock();
    m->put();
    return true;
  }

  // 由具体处理函数接管消息，地图还可能被提交回调持有。
  _dispatch(m);

  osd_lock.unlock();

  return true;
}

// 按连接记录预计已发送到的版本，减少同一会话重复补图。
void OSDService::maybe_share_map(
  Connection *con,
  const OSDMapRef& osdmap,
  epoch_t peer_epoch_lb)
{
  // NOTE: we assume caller hold something that keeps the Connection itself
  // pinned (e.g., an OpRequest's MessageRef).
  auto session = ceph::ref_cast<Session>(con->get_priv());
  // 连接已失去会话时没有可更新的发送进度。
  if (!session) {
    return;
  }

  // assume the peer has the newer of the op's sent_epoch and what
  // we think we sent them.
  epoch_t send_from = 0;
  {
    // 把提升版本下界和认领发送区间放在同一把锁内。
    std::lock_guard l(session->projected_epoch_lock);

    // 对端自行取得的新图也能缩短本次补发区间。
    if (peer_epoch_lb > session->projected_epoch) {
      dout(10) << __func__ << ": con " << con->get_peer_addr()
               << " updating session's projected_epoch from "
               << session->projected_epoch
               << " to ping map epoch of " << peer_epoch_lb
               << dendl;
      session->projected_epoch = peer_epoch_lb;
    }

    // 本地图没有越过预计进度时无需重复发送。
    if (osdmap->get_epoch() <= session->projected_epoch) {
      dout(10) << __func__ << ": con " << con->get_peer_addr()
               << " our osdmap epoch of " << osdmap->get_epoch()
               << " is not newer than session's projected_epoch of "
               << session->projected_epoch << dendl;
      return;
    }
    // send incremental maps in the range of:
    // (projected_epoch, osdmap]
    // 预计进度的下一版是补发起点，实际发送范围还受共享跨度和消息预算限制。
    send_from = session->projected_epoch + 1;
    dout(10) << __func__ << ": con " << con->get_peer_addr()
             << " map epoch " << session->projected_epoch
             << " -> " << osdmap->get_epoch()
             << " (shared)" << dendl;
    // 先登记目标版本供并发调用去重，这里还没收到对端确认。
    session->projected_epoch = osdmap->get_epoch();
  }
  // 放开进度锁后再读取地图并交给连接发送。
  send_incremental_map(send_from, con, osdmap);
}

// 在会话锁内按到达顺序重新判断等待请求能否定位 PG。
void OSD::dispatch_session_waiting(const ceph::ref_t<Session>& session, OSDMapRef osdmap)
{
  // 调用者必须持会话分发锁，同一连接的新消息、换图重试和重置清理共用它。
  ceph_assert(ceph_mutex_is_locked(session->session_dispatch_lock));

  // 从链首而非刚加入的请求开始，较早的请求决定本轮可释放的前缀。
  auto i = session->waiting_on_map.begin();
  while (i != session->waiting_on_map.end()) {
    // 先持有局部强引用，摘链后仍要读取消息并可能转交调度器。
    OpRequestRef op = &(*i);
    ceph_assert(ms_can_fast_dispatch(op->get_req()));
    auto m = op->get_req<MOSDFastDispatchOp>();
    // 队首所需最低版本尚未到达时保留整个后缀，后来的请求不能越过它。
    if (m->get_min_epoch() > osdmap->get_epoch()) {
      break;
    }
    // 先把迭代器移到下一项再摘链，随后归还入链时额外取得的引用。
    session->waiting_on_map.erase(i++);
    op->put();

    spg_t pgid;
    // 不支持分裂重发的客户端只给出原始 PG，需要按当前池布局重新定位。
    if (m->get_type() == CEPH_MSG_OSD_OP &&
	!m->get_connection()->has_features(CEPH_FEATUREMASK_RESEND_ON_SPLIT)) {
      // 用当前池的 PG 数折算原始编号，以覆盖消息在途时发生的分裂。
      pg_t actual_pgid = osdmap->raw_pg_to_pg(
	static_cast<const MOSDOp*>(m)->get_pg());
      // 无法确定主分片时跳过已摘链的请求，继续检查下一项。
      if (!osdmap->get_primary_shard(actual_pgid, &pgid)) {
	continue;
      }
    } else {
      // 已带目标分片的消息仍可能使用旧的纠删码分片编号。
      pgid = m->get_spg();
      //Pre-tentacle clients encode the shard_id_t incorrectly for optimized EC
      //pools with pg_temp set, and later ones without OSD_STRETCH_ZONES for
      //such pools over zones. Correct the mistake here. A client of an
      //earlier release with OSD_STRETCH_ZONES computes the shard the current
      //way once the map carries the current pool format; one it sent before
      //that epoch predates the pools' last_force_op_resend and the PG drops it.
      const auto& con = m->get_connection();
      // 同时核对连接能力和地图编码，兼容提前支持跨区域布局的对端。
      const bool current_format =
        con->has_features(CEPH_FEATUREMASK_SERVER_TENTACLE) ||
        (con->has_features(CEPH_FEATUREMASK_OSD_STRETCH_ZONES) &&
         HAVE_FEATURE(osdmap->get_encoding_features(), OSD_STRETCH_ZONES));
      // 按对端格式撤销旧主分片排序，转换失败时不能投给错误的分片。
      if (!current_format
          ? !osdmap->undo_pre_tentacle_primaryfirst(&pgid)
          : (con->get_peer_type() == CEPH_ENTITY_TYPE_CLIENT &&
             !con->has_features(CEPH_FEATUREMASK_OSD_STRETCH_ZONES) &&
             !osdmap->undo_pre_stretch_zones_primaryfirst(&pgid))) {
        dout(10) << __func__ << " dropping " << *m << ": shard " << pgid.shard
                 << " is not in e" << osdmap->get_epoch() << dendl;
        // 此时链表引用已归还，跳过后由局部强引用负责释放。
        continue;
      }
    }
    // 保留发送时的版本用于后续判断，当前图只用于本次定位。
    enqueue_op(pgid, std::move(op), m->get_map_epoch());
  }

  // 队列排空就解除登记，否则下次消化地图时再检查队首。
  if (session->waiting_on_map.empty()) {
    // 不再保留全局等待集合对空会话的引用。
    clear_session_waiting_on_map(session);
  } else {
    // 重新登记尚有积压的会话，下一次换图仍从原队首开始。
    register_session_waiting_on_map(session);
  }
}

// 在消息线程按类型分流，只有需要按会话重新定位的请求先进入等图链表。
void OSD::ms_fast_dispatch(Message *m)
{
  FUNCTRACE(cct);
  // 停机后直接归还消息引用，避免继续增加待处理工作。
  if (service.is_stopping()) {
    m->put();
    return;
  }
  // peering event?
  // 控制消息各自校验来源并分发，提前返回的分支不创建普通请求。
  switch (m->get_type()) {
  // 普通探测无需目标 PG，直接消费消息。
  case CEPH_MSG_PING:
    dout(10) << "ping from " << m->get_source() << dendl;
    m->put();
    return;
  case MSG_OSD_FORCE_RECOVERY:
    handle_fast_force_recovery(static_cast<MOSDForceRecovery*>(m));
    return;
  case MSG_OSD_SCRUB2:
    handle_fast_scrub(static_cast<MOSDScrub2*>(m));
    return;
  // 批量创建、通知、信息和删除各自拆成按目标分片排序的事件。
  case MSG_OSD_PG_CREATE2:
    return handle_fast_pg_create(static_cast<MOSDPGCreate2*>(m));
  case MSG_OSD_PG_NOTIFY:
    return handle_fast_pg_notify(static_cast<MOSDPGNotify*>(m));
  case MSG_OSD_PG_INFO:
    return handle_fast_pg_info(static_cast<MOSDPGInfo*>(m));
  case MSG_OSD_PG_REMOVE:
    return handle_fast_pg_remove(static_cast<MOSDPGRemove*>(m));
    // these are single-pg messages that handle themselves
  // 已携带单个对等事件的消息共用下方来源校验与入队路径。
  case MSG_OSD_PG_LOG:
  case MSG_OSD_PG_TRIM:
  case MSG_OSD_PG_NOTIFY2:
  case MSG_OSD_PG_QUERY2:
  case MSG_OSD_PG_INFO2:
  case MSG_OSD_BACKFILL_RESERVE:
  case MSG_OSD_RECOVERY_RESERVE:
  case MSG_OSD_POOLMIGRATION_RESERVE:
  case MSG_OSD_PG_LEASE:
  case MSG_OSD_PG_LEASE_ACK:
    {
      // 这些对等消息已能自行构造状态机事件。
      MOSDPeeringOp *pm = static_cast<MOSDPeeringOp*>(m);
      // 只允许来自 OSD 的消息驱动这些对等状态转换。
      if (require_osd_peer(pm)) {
	enqueue_peering_evt(
	  pm->get_spg(),
	  PGPeeringEventRef(pm->get_event()));
      }
      // 无论事件是否入队都归还原消息引用。
      pm->put();
      return;
    }
  }

  // 用可跟踪的请求持有消息，后续等待与调度均传递请求引用。
  OpRequestRef op = op_tracker.create_request<OpRequest, Message*>(m);
  {
#ifdef WITH_LTTNG
    osd_reqid_t reqid = op->get_reqid();
#endif
    tracepoint(osd, ms_fast_dispatch, reqid.name._type,
        reqid.name._num, reqid.tid, reqid.inc);
  }

  if (m->otel_trace.IsValid()) {
    op->osd_parent_span = tracing::osd::tracer.add_span("op-request-created", m->otel_trace);
  } else {
    op->osd_parent_span = tracing::osd::tracer.start_trace("op-request-created");
  }

  if (m->trace)
    op->osd_trace.init("osd op", &trace_endpoint, &m->trace);

  // note sender epoch, min req's epoch
  // 发送版本用于调度和补图，最低版本用于等图判断，普通 MOSDOp 的两者相同。
  op->sent_epoch = static_cast<MOSDFastDispatchOp*>(m)->get_map_epoch();
  op->min_epoch = static_cast<MOSDFastDispatchOp*>(m)->get_min_epoch();
  // 最低可处理版本不能晚于发送者据以构造请求的版本。
  ceph_assert(op->min_epoch <= op->sent_epoch); // sanity check!

  service.maybe_inject_dispatch_delay();

  // Pre-tentacle clients, and later ones without OSD_STRETCH_ZONES for pools
  // over zones, sending requests to EC shards other than 0 may set the
  // shard incorrectly because of how pg_temp encodes primary shards first. These requests need to be routed through
  // dispatch_session_waiting which uses the OSDMap to correct the shard.
  const auto& con = m->get_connection();
  // 根据对端能力初判是否需要借助地图修正旧分片编号。
  bool legacy = !con->has_features(CEPH_FEATUREMASK_SERVER_TENTACLE) ||
    (con->get_peer_type() == CEPH_ENTITY_TYPE_CLIENT &&
     !con->has_features(CEPH_FEATUREMASK_OSD_STRETCH_ZONES));
  // 先读取消息自带的目标，兼容路径可能在获得足够新的地图后改写它。
  spg_t spg = static_cast<MOSDFastDispatchOp*>(m)->get_spg();
  if (legacy) {
    // Optimization - replica pools and EC shard 0 are never remapped
    // 无分片或编号为零时免做旧编号转换，仍需检查分裂重发能力。
    if ((spg.shard == shard_id_t::NO_SHARD) ||
	(spg.shard == shard_id_t(0))) {
      legacy = false;
    }
  }
  // 目标分片可信且无需代客户端处理分裂时可直接排队，PG 仍会检查最低版本。
  if (!legacy &&
      (m->get_connection()->has_features(CEPH_FEATUREMASK_RESEND_ON_SPLIT) ||
       m->get_type() != CEPH_MSG_OSD_OP)) {
    // queue it directly
    // 直接移动请求引用，调度项携带发送版本而非最低可处理版本。
    enqueue_op(
      spg,
      std::move(op),
      static_cast<MOSDFastDispatchOp*>(m)->get_map_epoch());
  } else {
    // legacy client, and this is an MOSDOp (the *only* fast dispatch
    // message that didn't have an explicit spg_t); we need to map
    // them to an spg_t while preserving delivery order.
    // 兼容路径依赖连接会话，取不到会话时局部请求随作用域释放。
    auto priv = m->get_connection()->get_priv();
    if (auto session = static_cast<Session*>(priv.get()); session) {
      // 与切图重试、连接清理串行，避免并发摘取同一条请求。
      std::lock_guard l{session->session_dispatch_lock};
      // 侵入式链表自身不增引用，额外持有到摘链或会话清理。
      op->get();
      // 即使当前地图已经足够也先追加到队尾，避免绕过同会话的旧请求。
      session->waiting_on_map.push_back(*op);
      // 预留即将使用的地图，让切图方能等本轮定位和等待登记结束。
      OSDMapRef nextmap = service.get_nextmap_reserved();
      // 新请求到达也从旧队首开始尝试，地图足够时无需等下一次更新。
      dispatch_session_waiting(session, nextmap);
      // 归还本轮版本预留，尚未就绪的请求由会话继续持有。
      service.release_map(nextmap);
    }
  }
  OID_EVENT_TRACE_WITH_MSG(m, "MS_FAST_DISPATCH_END", false);
}

// 为连接建立或复用会话，并把对端授权信息解析为后续访问检查的依据。
bool OSD::ms_handle_fast_authentication(Connection *con)
{
  auto s = ceph::ref_cast<Session>(con->get_priv());
  // 仅在首次建立时绑定连接和对端身份，复用时保留会话状态。
  if (!s) {
    s = ceph::make_ref<Session>(cct, con);
    con->set_priv(s);
    s->entity_name = con->get_peer_entity_name();
    dout(10) << __func__ << " new session " << s << " con " << s->con
	     << " entity " << s->entity_name
	     << " addr " << con->get_peer_addrs() << dendl;
  } else {
    dout(10) << __func__ << " existing session " << s << " con " << s->con
	     << " entity " << s->entity_name
	     << " addr " << con->get_peer_addrs() << dendl;
  }

  auto& caps_info = con->get_peer_caps_info();
  // 显式全权授权无需再解析权限串。
  if (caps_info.allow_all) {
    s->caps.set_allow_all();
    return true;
  // 普通授权必须先从二进制载荷解出字符串。
  } else if (caps_info.caps.length() > 0) {
    bufferlist::const_iterator p = caps_info.caps.cbegin();
    string str;
    try {
      decode(str, p);
    }
    // 编码损坏直接拒绝认证，不能沿用不完整的权限。
    catch (ceph::buffer::error& e) {
      dout(10) << __func__ << " session " << s << " " << s->entity_name
	       << " failed to decode caps string" << dendl;
      return false;
    }
    // 权限语法也必须合法，空载荷走末尾拒绝分支。
    bool success = s->caps.parse(str);
    if (success) {
      dout(10) << __func__ << " session " << s
               << " " << s->entity_name
               << " has caps " << s->caps << " '" << str << "'" << dendl;
      return true;
    } else {
      dout(10) << __func__ << " session " << s << " " << s->entity_name
               << " failed to parse caps '" << str << "'" << dendl;
      return false;
    }
  } else {
    return false;
  }
}

// 普通消息在全局锁内交给对应的控制面入口。
void OSD::_dispatch(Message *m)
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  dout(20) << "_dispatch " << m << " " << *m << dendl;

  // 地图消息经普通分发进入持久化流程，快速请求不会在消息线程同步推进 PG。
  switch (m->get_type()) {
    // -- don't need OSDMap --

    // map and replication
  case CEPH_MSG_OSD_MAP:
    handle_osd_map(static_cast<MOSDMap*>(m));
    break;
  case MSG_MON_GET_PURGED_SNAPS_REPLY:
    // 补取历史的回复由处理函数核对预启动阶段和本地清除水位。
    handle_get_purged_snaps_reply(static_cast<MMonGetPurgedSnapsReply*>(m));
    break;

    // osd
  case MSG_COMMAND:
    handle_command(static_cast<MCommand*>(m));
    return;
  }
}

// 把集群下发的清理请求拆成独立的 PG 事件。
void OSD::handle_fast_scrub(MOSDScrub2 *m)
{
  dout(10) << __func__ <<  " " << *m << dendl;
  // 仅接受监视器或管理器发来的指令。
  if (!require_mon_or_mgr_peer(m)) {
    m->put();
    return;
  }
  // 即使角色正确也要拒绝其他集群的指令并释放消息。
  if (m->fsid != monc->get_fsid()) {
    dout(0) << __func__ << " fsid " << m->fsid << " != " << monc->get_fsid()
	    << dendl;
    m->put();
    return;
  }
  // 每个目标沿自己的调度顺序接收深度检查和修复选项。
  for (auto pgid : m->scrub_pgs) {
    enqueue_peering_evt(
      pgid,
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  m->epoch,
	  m->epoch,
	  PeeringState::RequestScrub(m->deep, m->repair))));
  }
  m->put();
}

// 将已加锁的 PG 交给作用域包装器，查找失败返回空值。
std::optional<PGLockWrapper> OSDService::get_locked_pg(spg_t pgid)
{
  auto pg = osd->lookup_lock_pg(pgid);
  if (pg) {
    return PGLockWrapper{std::move(pg)};
  } else {
    return std::nullopt;
  }
}


// 逐个锁定仍存在的主 PG，汇总快照裁剪排队长度。
uint64_t OSDService::calc_snap_trim_queue_total()
{
  std::vector<spg_t> pgids;
  osd->_get_pgids(&pgids);
  uint64_t total = 0;
  for (auto& pgid : pgids) {
    // 标识收集后 PG 可能已被移除，重新查找成功才能访问。
    if (auto locked_pg = get_locked_pg(pgid)) {
      const auto& pg = locked_pg->pg();
      if (pg->is_primary()) {
	total += pg->get_snap_trimq_size();
      }
    }
  }
  return total;
}

// 构造管理器所需的 PG 统计，同时刷新信标使用的清洁版本下界。
MPGStats* OSD::collect_pg_stats()
{
  dout(15) << __func__ << dendl;
  // This implementation unconditionally sends every is_primary PG's
  // stats every time we're called.  This has equivalent cost to the
  // previous implementation's worst case where all PGs are busy and
  // their stats are always enqueued for sending.
  // 地图读锁使本次上报使用的版本与清洁进度的初始值一致。
  std::shared_lock l{map_lock};

  osd_stat_t cur_stat = service.get_osd_stat();
  cur_stat.os_perf_stat = store->get_cur_stats();

  auto m = new MPGStats(monc->get_fsid(), get_osdmap_epoch());
  m->osd_stat = cur_stat;

  // 清洁版本及 PG 列表在同一锁内重建，避免信标读到半份结果。
  std::lock_guard lec{min_last_epoch_clean_lock};
  min_last_epoch_clean = get_osdmap_epoch();
  min_last_epoch_clean_pgs.clear();

  auto now_is = ceph::coarse_real_clock::now();

  std::set<int64_t> pool_set;
  vector<PGRef> pgs;
  _get_pgs(&pgs);
  for (auto& pg : pgs) {
    auto pool = pg->pg_id.pgid.pool();
    // 所有本地池都要收集容量，但每个 PG 只由主副本报告统计。
    pool_set.emplace((int64_t)pool);
    if (!pg->is_primary()) {
      continue;
    }
    // 在统计回调内更新跨 PG 的最低清洁版本并记录本轮上报成员。
    pg->with_pg_stats(now_is, [&](const pg_stat_t& s, epoch_t lec) {
	m->pg_stat[pg->pg_id.pgid] = s;
	min_last_epoch_clean = std::min(min_last_epoch_clean, lec);
	min_last_epoch_clean_pgs.push_back(pg->pg_id.pgid);
      });
  }
  store_statfs_t st;
  bool per_pool_stats = true;
  bool per_pool_omap_stats = false;
  for (auto p : pool_set) {
    int r = store->pool_statfs(p, &st, &per_pool_omap_stats);
    // 后端不支持按池统计时停止枚举，并在报告中标记能力缺失。
    if (r == -ENOTSUP) {
      per_pool_stats = false;
      break;
    } else {
      ceph_assert(r >= 0);
      m->pool_stat[p] = st;
    }
  }

  // indicate whether we are reporting per-pool stats
  m->osd_stat.num_osds = 1;
  m->osd_stat.num_per_pool_osds = per_pool_stats ? 1 : 0;
  m->osd_stat.num_per_pool_omap_osds = per_pool_omap_stats ? 1 : 0;

  return m;
}

vector<DaemonHealthMetric> OSD::get_health_metrics()
{
  vector<DaemonHealthMetric> metrics;
  {
    utime_t oldest_secs;
    const utime_t now = ceph_clock_now();
    auto too_old = now;
    too_old -= cct->_conf.get_val<double>("osd_op_complaint_time");
    int slow = 0;
    TrackedOpRef oldest_op;
    OSDMapRef osdmap = get_osdmap();
    // map of slow op counts by slow op event type for an aggregated logging to
    // the cluster log.
    map<uint8_t, int> slow_op_types;
    // map of slow op counts by pool for reporting a pool name with highest
    // slow ops.
    map<uint64_t, int> slow_op_pools;
    bool log_aggregated_slow_op =
	    cct->_conf.get_val<bool>("osd_aggregated_slow_ops_logging");
    auto count_slow_ops = [&](TrackedOp& op) {
      if (op.get_initiated() < too_old) {
        stringstream ss;
        ss << "slow request " << op.get_desc()
           << " initiated "
           << op.get_initiated()
           << " currently "
           << op.state_string();
        lgeneric_subdout(cct,osd,20) << ss.str() << dendl;
        if (log_aggregated_slow_op) {
          if (const OpRequest *req = dynamic_cast<const OpRequest *>(&op)) {
            uint8_t op_type = req->state_flag();
            auto m = req->get_req<MOSDFastDispatchOp>();
            uint64_t poolid = m->get_spg().pgid.m_pool;
            slow_op_types[op_type]++;
            if (poolid > 0 && poolid <= (uint64_t) osdmap->get_pool_max()) {
              slow_op_pools[poolid]++;
            }
          }
        } else {
          clog->warn() << ss.str();
        }
	slow++;
	if (!oldest_op || op.get_initiated() < oldest_op->get_initiated()) {
	  oldest_op = &op;
	}
	return true;
      } else {
	return false;
      }
    };
    if (op_tracker.visit_ops_in_flight(&oldest_secs, count_slow_ops)) {
      if (slow) {
	derr << __func__ << " reporting " << slow << " slow ops, oldest is "
	     << oldest_op->get_desc() << dendl;
        if (log_aggregated_slow_op &&
             slow_op_types.size() > 0) {
          stringstream ss;
          ss << slow << " slow requests (by type [ ";
          for (const auto& [op_type, count] : slow_op_types) {
            ss << "'" << OpRequest::get_state_string(op_type)
               << "' : " << count
               << " ";
          }
          auto slow_pool_it = std::max_element(slow_op_pools.begin(), slow_op_pools.end(),
                                 [](std::pair<uint64_t, int> p1, std::pair<uint64_t, int> p2) {
                                   return p1.second < p2.second;
                                 });
          if (slow_pool_it != slow_op_pools.end() &&
              osdmap->get_pools().find(slow_pool_it->first) != osdmap->get_pools().end()) {
            string pool_name = osdmap->get_pool_name(slow_pool_it->first);
            ss << "] most affected pool [ '"
               << pool_name
               << "' : "
               << slow_pool_it->second
               << " ])";
          } else {
            ss << "])";
          }
          lgeneric_subdout(cct,osd,20) << ss.str() << dendl;
          clog->warn() << ss.str();
        }
      }
      metrics.emplace_back(daemon_metric::SLOW_OPS, slow, oldest_secs);
    } else {
      // no news is not good news.
      metrics.emplace_back(daemon_metric::SLOW_OPS, 0, 0);
    }
  }
  {
    std::lock_guard l(pending_creates_lock);
    auto n_primaries = pending_creates_from_mon;
    for (const auto& create : pending_creates_from_osd) {
      if (create.second) {
	n_primaries++;
      }
    }
    metrics.emplace_back(daemon_metric::PENDING_CREATING_PGS, n_primaries);
  }
  {
    auto threshold = cct->_conf.get_val<int64_t>("high_debug_level_threshold");
    auto [count, max_level] = DebugLevelGuard::count_elevated(
      cct->_conf->subsys, threshold);
    metrics.emplace_back(daemon_metric::HIGH_DEBUG_LEVEL, count, max_level);
  }
  return metrics;
}

// =====================================================
// MAP
/** update_map
 * assimilate new OSDMap(s).  scan pgs, etc.
 */

// 对端从在线转为离线时断开旧地址并撤销针对旧实例的故障状态。
void OSD::note_down_osd(int peer)
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  cluster_messenger->mark_down_addrs(get_osdmap()->get_cluster_addrs(peer));

  // 在心跳锁内同步清除待发报告、已发报告和心跳连接。
  std::lock_guard l{heartbeat_lock};
  failure_queue.erase(peer);
  failure_pending.erase(peer);
  map<int,HeartbeatInfo>::iterator p = heartbeat_peers.find(peer);
  if (p != heartbeat_peers.end()) {
    p->second.clear_mark_down();
    heartbeat_peers.erase(p);
  }
}

// 对端上线后标记需要重选心跳伙伴。
void OSD::note_up_osd(int peer)
{
  heartbeat_set_peers_need_update();
}

// 提交回调携带实际接受的地图区间及原消息，供切图和后续订阅使用。
struct C_OnMapCommit : public Context {
  // 回调借用宿主，保存本批实际起止版本并负责归还原始消息。
  OSD *osd;
  epoch_t first, last;
  MOSDMap *msg;
  C_OnMapCommit(OSD *o, epoch_t f, epoch_t l, MOSDMap *m)
    : osd(o), first(f), last(l), msg(m) {}
  // 回调进入切图路径后才归还消息，即使停机导致切图提前返回。
  void finish(int r) override {
    // 不另按回调参数分支，直接把登记的闭区间交给提交后处理。
    osd->_committed_osd_maps(first, last, msg);
    msg->put();
  }
};

// 在订阅锁内合并并发要图请求，强制请求允许重发。
void OSD::osdmap_subscribe(version_t epoch, bool force_request)
{
  std::lock_guard l(osdmap_subscribe_lock);
  // 普通请求未越过历史最高订阅版本时不重复通知监视器。
  if (latest_subscribed_epoch >= epoch && !force_request)
    return;

  // 强制回补较早版本也不降低本地记录的上界。
  latest_subscribed_epoch = std::max<uint64_t>(epoch, latest_subscribed_epoch);

  // 一次性订阅有变动或明确要求重发时才刷新订阅。
  if (monc->sub_want_increment("osdmap", epoch, CEPH_SUBSCRIBE_ONETIME) ||
      force_request) {
    monc->renew_subs();
  }
}

// 按集群裁剪边界和缓存仍需保留的版本共同限制删除范围。
void OSD::trim_maps(epoch_t oldest)
{
  epoch_t min = std::min(oldest, service.map_cache.cached_key_lower_bound());
  dout(20) <<  __func__ << ": min=" << min << " oldest_map="
           << superblock.get_oldest_map() << dendl;
  // 删除上界没有前移时无需提交空事务。
  if (min <= superblock.get_oldest_map())
    return;

  // Trim from the superblock's oldest_map up to `min`.
  // Break if we have exceeded the txn target size.
  ObjectStore::Transaction t;
  // 按事务操作数限制本轮工作，每版同时移除完整图和增量图。
  while (superblock.get_oldest_map() < min &&
         t.get_num_ops() < cct->_conf->osd_target_transaction_size) {
    dout(20) << " removing old osdmap epoch " << superblock.get_oldest_map() << dendl;
    t.remove(coll_t::meta(), get_osdmap_pobject_name(superblock.get_oldest_map()));
    t.remove(coll_t::meta(), get_inc_osdmap_pobject_name(superblock.get_oldest_map()));
    superblock.erase_oldest_maps();
  }

  // 将更新后的保留区间发布到内存，并与删除操作一起写入事务。
  service.publish_superblock(superblock);
  write_superblock(cct, superblock, t);
  int tr = store->queue_transaction(service.meta_ch, std::move(t), nullptr);
  ceph_assert(tr == 0);

  // we should not trim past service.map_cache.cached_key_lower_bound() 
  // as there may still be PGs with those map epochs recorded.
  ceph_assert(min <= service.map_cache.cached_key_lower_bound());
}

// 从地图对象名中的版本前缀后提取编号，其他名字返回空值。
std::optional<epoch_t> OSD::get_epoch_from_osdmap_object(const ghobject_t& osdmap) {
  const auto& name = osdmap.hobj.oid.name;
  string osdmap_prefix = "osdmap.";
  auto osdmap_pos = name.find(osdmap_prefix);
  if (osdmap_pos == string::npos) {
    return std::nullopt;
  }
  auto osdmap_string = name.substr(osdmap_pos + osdmap_prefix.size());
  return stoul(osdmap_string);
}

// 扫描元数据集合，清除早于超级块保留范围的遗留地图。
int OSD::trim_stale_maps()
{
  int num_removed = 0;
  vector<ghobject_t> objects;
  int r = store->collection_list(
      service.meta_ch,
      ghobject_t{},
      ghobject_t::get_max(),
      INT_MAX,
      &objects,
      NULL);
  // 枚举失败直接向调用方返回存储错误。
  if (r != 0) {
    derr << __func__ << " list collection " << service.meta_ch
         << " got: " << cpp_strerror(r) << dendl;
    return r;
  }
  ObjectStore::Transaction t;
  for (const auto& osdmap_obj : objects) {
    // 只删除能识别出版本且低于最早保留版本的对象。
    if (auto epoch = get_epoch_from_osdmap_object(osdmap_obj);
        epoch.has_value() && epoch < superblock.get_oldest_map()) {
      dout(20) << __func__ << " removing stale osdmap epoch "
               << epoch << dendl;
      t.remove(coll_t::meta(), osdmap_obj);
    }
    // 超过目标操作数就移交当前批次并重置事务。
    if (t.get_num_ops() > cct->_conf->osd_target_transaction_size) {
      num_removed += t.get_num_ops();
      int tr = store->queue_transaction(service.meta_ch, t.claim_and_reset(), nullptr);
      ceph_assert(tr == 0);
    }
  }

  // 不足一批的尾部也要提交，返回的是排入删除事务的对象数。
  if (t.get_num_ops() > 0) {
    num_removed += t.get_num_ops();
    int tr = store->queue_transaction(service.meta_ch, t.claim_and_reset(), nullptr);
    ceph_assert(tr == 0);
  }

  return num_removed;
}

// 在普通分发路径接收地图，校验并提交元数据事务，实际切图由回调推进。
void OSD::handle_osd_map(MOSDMap *m)
{
  // wait for pgs to catch up
  {
    // we extend the map cache pins to accomodate pgs slow to consume maps
    // for some period, until we hit the max_lag_factor bound, at which point
    // we block here to stop injesting more maps than they are able to keep
    // up with.
    // 将缓存容量乘以滞后系数，得到允许 PG 落后的版本数。
    epoch_t max_lag = cct->_conf->osd_map_cache_size *
      m_osd_pg_epoch_max_lag_factor;
    ceph_assert(max_lag > 0);
    epoch_t osd_min = 0;
    // 从分片的有序索引读取最慢进度，空分片返回零。
    for (auto shard : shards) {
      epoch_t min = shard->get_min_pg_epoch();
      // 零同时用作初值和空分片的返回值，遇到零后下一分片可重新设定结果。
      if (osd_min == 0 || min < osd_min) {
	osd_min = min;
      }
    }
    epoch_t osdmap_epoch = get_osdmap_epoch();
    // 只有取得非零进度且差距超过上限才施加背压。
    if (osd_min > 0 &&
	osdmap_epoch > max_lag &&
	osdmap_epoch - max_lag > osd_min) {
      epoch_t need = osdmap_epoch - max_lag;
      dout(10) << __func__ << " waiting for pgs to catch up (need " << need
	       << " max_lag " << max_lag << ")" << dendl;
      // 逐分片重读最小版本，只等待尚未追到目标的分片。
      for (auto shard : shards) {
	epoch_t min = shard->get_min_pg_epoch();
	if (need > min) {
	  dout(10) << __func__ << " waiting for pgs to consume " << need
		   << " (shard " << shard->shard_id << " min " << min
		   << ", map cache is " << cct->_conf->osd_map_cache_size
		   << ", max_lag_factor " << m_osd_pg_epoch_max_lag_factor
		   << ")" << dendl;
	  // 等待期间暂放全局锁，允许推进 PG 的路径取得它，离开作用域时重新加锁。
	  unlock_guard unlock{osd_lock};
	  shard->wait_min_pg_epoch(need);
	}
      }
    }
  }

  ceph_assert(ceph_mutex_is_locked(osd_lock));
  // 暂存本批已还原的强引用，供增量重建和布局变更比较复用。
  map<epoch_t,OSDMapRef> added_maps;
  // 集群标识不匹配时归还消息，不让外来地图进入本地缓存。
  if (m->fsid != monc->get_fsid()) {
    dout(0) << "handle_osd_map fsid " << m->fsid << " != "
	    << monc->get_fsid() << dendl;
    m->put();
    return;
  }
  // 初始化尚未结束时不能在此应用收到的地图。
  if (is_initializing()) {
    dout(0) << "ignoring osdmap until we have initialized" << dendl;
    m->put();
    return;
  }

  auto session = ceph::ref_cast<Session>(m->get_connection()->get_priv());
  // 有会话时要求身份为监视器或 OSD，非法来源直接丢弃。
  if (session && !(session->entity_name.is_mon() ||
		   session->entity_name.is_osd())) {
    //not enough perms!
    dout(10) << "got osd map from Session " << session
             << " which we can't take maps from (not a mon or osd)" << dendl;
    m->put();
    return;
  }

  // share with the objecter
  // 预启动阶段跳过内部对象客户端，其他阶段先让它接收地图。
  if (!is_preboot())
    service.objecter->handle_osd_map(m);

  epoch_t first = m->get_first();
  epoch_t last = m->get_last();
  dout(3) << "handle_osd_map epochs [" << first << "," << last << "], i have "
	  << superblock.get_newest_map()
	  << ", src has [" << m->cluster_osdmap_trim_lower_bound
          << "," << m->newest_map << "]"
	  << dendl;

  logger->inc(l_osd_map);
  if (!m->maps.empty()) {
    logger->inc(l_osd_full_map_received, m->maps.size());
  }
  if (!m->incremental_maps.empty()) {
    logger->inc(l_osd_inc_map_received, m->incremental_maps.size());
  }
  dout(10) << __func__
           << ": received " << m->maps.size() << " full maps "
           << "and " << m->incremental_maps.size()
           << " incremental maps"
           << dendl;

  logger->inc(l_osd_mape, last - first + 1);
  if (first <= superblock.get_newest_map())
    logger->inc(l_osd_mape_dup, superblock.get_newest_map() - first + 1);

  // 集群裁剪下界只前移，即使整批版本重复也先吸收这个信息。
  if (superblock.cluster_osdmap_trim_lower_bound <
      m->cluster_osdmap_trim_lower_bound) {
    superblock.cluster_osdmap_trim_lower_bound =
      m->cluster_osdmap_trim_lower_bound;
    dout(10) << " superblock cluster_osdmap_trim_lower_bound new epoch is: "
             << superblock.cluster_osdmap_trim_lower_bound << dendl;
    ceph_assert(
      superblock.cluster_osdmap_trim_lower_bound >= superblock.get_oldest_map());
  }

  // make sure there is something new, here, before we bother flushing
  // the queues and such
  // 本地已记录到消息末版时不再写盘。
  if (last <= superblock.get_newest_map()) {
    dout(10) << " no new maps here, dropping" << dendl;
    m->put();
    return;
  }

  // 首版越过本地下一版时先查缺口是否仍可从集群补齐。
  if (first > superblock.get_newest_map() + 1) {
    dout(10) << "handle_osd_map message skips epochs "
	     << superblock.get_newest_map() + 1 << ".." << (first-1) << dendl;
    // 缺失起点仍被保留就从本地下一版订阅并放弃本批。
    if (m->cluster_osdmap_trim_lower_bound <= superblock.get_newest_map() + 1) {
      osdmap_subscribe(superblock.get_newest_map() + 1, false);
      m->put();
      return;
    }
    // always try to get the full range of maps--as many as we can.  this
    //  1- is good to have
    //  2- is at present the only way to ensure that we get a *full* map as
    //     the first map!
    // 起点已被裁剪但还有更早可取的图时，强制刷新订阅以缩小缺口。
    if (m->cluster_osdmap_trim_lower_bound < first) {
      osdmap_subscribe(m->cluster_osdmap_trim_lower_bound - 1, true);
      m->put();
      return;
    }
  }

  ObjectStore::Transaction t;
  uint64_t txn_size = 0;

  map<epoch_t,mempool::osdmap::map<int64_t,snap_interval_set_t>> purged_snaps;

  // store new maps: queue for disk and put in the osdmap cache
  // 跳过与本地重叠的前缀，只为新版本构造事务。
  epoch_t start = std::max(superblock.get_newest_map() + 1, first);
  for (epoch_t e = start; e <= last; e++) {
    // 用上次记录的事务字节数检查本轮读数是否严格增加，初始比较值为零。
    if (txn_size >= t.get_num_bytes()) {
      derr << __func__ << " transaction size overflowed" << dendl;
      ceph_assert(txn_size < t.get_num_bytes());
    }
    txn_size = t.get_num_bytes();
    map<epoch_t,bufferlist>::iterator p;
    p = m->maps.find(e);
    // 同版优先直接采用完整图，无需再应用增量。
    if (p != m->maps.end()) {
      dout(10) << "handle_osd_map  got full map for epoch " << e << dendl;
      OSDMap *o = new OSDMap;
      bufferlist& bl = p->second;

      // 解码前按页整理缓冲区，随后保存该版新清除的快照区间。
      if (!bl.is_page_aligned()) {
        bl.rebuild_page_aligned();
      }
      o->decode(bl);

      purged_snaps[e] = o->get_new_purged_snaps();

      ghobject_t fulloid = get_osdmap_pobject_name(e);
      // 完整编码加入元数据事务，解码结果同时留给本批后续版本使用。
      t.write(coll_t::meta(), fulloid, 0, bl.length(), bl);
      added_maps[e] = add_map(o);
      // 更新尚待补取的完整图区间。
      got_full_map(e);
      continue;
    }

    p = m->incremental_maps.find(e);
    // 缺少完整图时先将原始增量加入事务，再重建对应完整图。
    if (p != m->incremental_maps.end()) {
      dout(10) << "handle_osd_map  got inc map for epoch " << e << dendl;
      bufferlist& bl = p->second;
      ghobject_t oid = get_inc_osdmap_pobject_name(e);
      // 先把增量编码写入待提交事务，完整图的校验在后面进行。
      t.write(coll_t::meta(), oid, 0, bl.length(), bl);

      OSDMap *o = new OSDMap;
      // 第一版可从空图开始，其余版本必须以紧邻的上一版为基底。
      if (e > 1) {
        OSDMapRef prev;
        auto p = added_maps.find(e - 1);
        // 优先复用本批已经还原的地图，跨批时再从缓存或存储读取。
        if (p != added_maps.end()) {
          prev = p->second;
        } else {
          prev = get_map(e - 1);
        }

        // 复制基底后应用变化，避免改写其他读者持有的上一版。
        o->deepish_copy_from(*prev);
      }

      OSDMap::Incremental inc;
      if (!bl.is_page_aligned()) {
        bl.rebuild_page_aligned();
      }
      auto p = bl.cbegin();
      inc.decode(p);

      // 应用增量失败被视为集群标识异常，不能继续沿错误基底推算。
      if (o->apply_incremental(inc) < 0) {
	derr << "ERROR: bad fsid?  i have " << get_osdmap()->get_fsid() << " and inc has " << inc.fsid << dendl;
	ceph_abort_msg("bad fsid");
      }

      bufferlist fbl;
      // 按增量声明的特性重新编码，才能和发送方的完整图校验值比较。
      o->encode(fbl, inc.encode_features | CEPH_FEATURE_RESERVED);

      bool injected_failure = false;
      if (cct->_conf->osd_inject_bad_map_crc_probability > 0 &&
	  (rand() % 10000) < cct->_conf->osd_inject_bad_map_crc_probability*10000.0) {
	derr << __func__ << " injecting map crc failure" << dendl;
	injected_failure = true;
      }

      if ((inc.have_crc && o->get_crc() != inc.full_crc) || injected_failure) {
	dout(2) << "got incremental " << e
		<< " but failed to encode full with correct crc; requesting"
		<< dendl;
	clog->warn() << "failed to encode map e" << e << " with expected crc";
	dout(20) << "my encoded map was:\n";
	fbl.hexdump(*_dout);
	*_dout << dendl;
	// 放弃校验失败的重建图，从出错版本到原批尾改求完整图。
	delete o;
	request_full_map(e, last);
	// 将可推进的末版截到错误之前，已加入事务的增量并未在这里撤回。
	last = e - 1;

	// don't continue committing if we failed to enc the first inc map
	// 连首版也无法还原时直接释放消息，不提交本批事务。
	if (last < start) {
	  dout(10) << __func__ << " bailing because last < start (" << last << "<" << start << ")" << dendl;
	  m->put();
	  return;
	}
	break;
      }
      // 校验通过的重建图也满足对该版完整图的需求。
      got_full_map(e);
      purged_snaps[e] = o->get_new_purged_snaps();

      ghobject_t fulloid = get_osdmap_pobject_name(e);
      t.write(coll_t::meta(), fulloid, 0, fbl.length(), fbl);
      added_maps[e] = add_map(o);
      continue;
    }

    // 声明的连续区间内两种编码都没有时无法继续，视为内部约定被破坏。
    ceph_abort_msg("MOSDMap lied about what maps it had?");
  }

  // even if this map isn't from a mon, we may have satisfied our subscription
  // 只向订阅端确认处理到实际接受的末版。
  monc->sub_got("osdmap", last);

  // 收到完整图后仍有缺口就继续请求余下区间。
  if (!m->maps.empty() && requested_full_first) {
    dout(10) << __func__ << " still missing full maps " << requested_full_first
	     << ".." << requested_full_last << dendl;
    rerequest_full_maps();
  }

  // 在更改超级块版本范围之前比较池布局，保留分裂合并所需历史。
  track_pools_and_pg_num_changes(added_maps, t);

  // 已有地图时按集群下界裁剪旧图，再按实际保留边界清理历史。
  if (!superblock.is_maps_empty()) {
    trim_maps(m->cluster_osdmap_trim_lower_bound);
    pg_num_history.prune(superblock.get_oldest_map());
  }
  // 把本批区间并入超级块，允许裁剪导致的非连续区间。
  superblock.insert_osdmap_epochs(first, last);
  if (superblock.get_maps_num_intervals() > 1) {
    // we had a map gap and not yet trimmed all the way up to
    // cluster_osdmap_trim_lower_bound
    dout(10) << __func__ << " osd maps are not contiguous"
             << superblock.get_maps() << dendl;
  }
  // 当前版本只推进到本批最后一张可用图，错误后缀留待补取。
  superblock.current_epoch = last;

  // note in the superblock that we were clean thru the prior epoch
  epoch_t boot_epoch = service.get_boot_epoch();
  // 已知本次启动版本且不早于原挂载记录时同步推进清洁边界。
  if (boot_epoch && boot_epoch >= superblock.mounted) {
    superblock.mounted = boot_epoch;
    superblock.clean_thru = last;
  }

  {
    bufferlist bl;
    ::encode(pg_num_history, bl);
    auto oid = make_pg_num_history_oid();
    // 重写变长历史前先截短旧对象，防止尾部残留。
    t.truncate(coll_t::meta(), oid, 0); // we don't need bytes left if new data
                                        // block is shorter than the previous
                                        // one. And better to trim them, e.g.
                                        // this allows to avoid csum eroors
                                        // when issuing overwrite
                                        // (which happens to be partial)
                                        // and original data is corrupted.
                                        // Another side effect is that the
                                        // superblock is not permanently
                                        // anchored to a fixed disk location
                                        // any more.
    t.write(coll_t::meta(), oid, 0, bl.length(), bl);
    dout(20) << __func__ << " pg_num_history " << pg_num_history << dendl;
  }

  // record new purged_snaps
  // 只有紧接已有快照清除记录时才推进连续水位，缺口另行补齐。
  if (superblock.purged_snaps_last == start - 1) {
    OSDriver osdriver{store.get(), service.meta_ch, make_purged_snaps_oid()};
    SnapMapper::record_purged_snaps(
      cct,
      osdriver,
      osdriver.get_transaction(&t),
      purged_snaps);
    superblock.purged_snaps_last = last;
  } else {
    dout(10) << __func__ << " superblock purged_snaps_last is "
	     << superblock.purged_snaps_last
	     << ", not recording new purged_snaps" << dendl;
  }

  // superblock and commit
  // 将超级块与地图写入同一事务，避免重启后两者版本脱节。
  write_superblock(cct, superblock, t);
  // 原消息留给提交回调，回调负责推进地图并释放消息。
  t.register_on_commit(new C_OnMapCommit(this, start, last, m));
  // 在元数据集合上移交事务，返回后原事务的内容已转给存储层。
  store->queue_transaction(
    service.meta_ch,
    std::move(t));
  // 这里发布的是超级块内存视图，分片地图仍由提交后的 consume_map 更新。
  service.publish_superblock(superblock);
}

/*
 *  Compare between the previous last_map we had to
 *  each one of the added_maps.
 *  Track all of the changes relevant in pg_num_history.
 */
// 按新增地图的版本顺序逐对比较布局，记录整批历史覆盖到的末版。
void OSD::track_pools_and_pg_num_changes(
  const map<epoch_t,OSDMapRef>& added_maps,
  ObjectStore::Transaction& t)
{
  epoch_t first = added_maps.begin()->first;
  epoch_t last = added_maps.rbegin()->first;

  // Unless this is the first start of this OSD,
  // lastmap should be the newest_map we have.
  OSDMapRef lastmap;

  // 首次收图没有前驱，用批首自身作为比较基线。
  if (superblock.is_maps_empty()) {
    dout(10) << __func__ << " no maps stored, this is probably "
             << "the first start of this osd" << dendl;
    lastmap = added_maps.at(first);
  } else {
    if (first > superblock.get_newest_map() + 1) {
      ceph_assert(first == superblock.cluster_osdmap_trim_lower_bound);
      dout(20) << __func__ << " can't get previous map "
               << superblock.get_newest_map()
               << " first start of this osd after a map gap" << dendl;
    }
    // 已有记录时必须能取回本地末图，否则无法判断变化来源。
    if (!(lastmap =
          service.try_get_map(superblock.get_newest_map()))) {
      // This is unexpected
      ceph_abort();
    }
  }

  // For each added map, record any changes into pg_num_history
  // and update lastmap afterwards.
  // 每轮用当前图替换比较基底，避免只比较首尾漏掉中间变化。
  for (auto& [current_added_map_epoch, current_added_map] : added_maps) {
    _track_pools_and_pg_num_changes(t, lastmap,
                                    current_added_map,
                                    current_added_map_epoch);
    lastmap = current_added_map;
  }
  pg_num_history.epoch = last;
}

// 比较相邻布局中的删池、改 PG 数和建池三类变化。
void OSD::_track_pools_and_pg_num_changes(
  ObjectStore::Transaction& t,
  const OSDMapRef& lastmap,
  const OSDMapRef& current_added_map,
  epoch_t current_added_map_epoch)
{
  // 1) Check if a pool was deleted
  for (auto& [pool_id, pg_pool] : lastmap->get_pools()) {
    // 先记删除版本，再保留池最后的配置供遗留 PG 加载。
    if (!current_added_map->have_pg_pool(pool_id)) {
      pg_num_history.log_pool_delete(current_added_map_epoch, pool_id);
      dout(10) << __func__ << " recording final pg_pool_t for pool "
               << pool_id << dendl;
      // this information is needed by _make_pg() if have to restart before
      // the pool is deleted and need to instantiate a new (zombie) PG[Pool].
      ghobject_t obj = make_final_pool_info_oid(pool_id);
      bufferlist bl;
      encode(pg_pool, bl, CEPH_FEATURES_ALL);
      string name = lastmap->get_pool_name(pool_id);
      encode(name, bl);
      map<string,string> profile;
      // 纠删码池还需保存对应编码配置，删池后不能依赖新图查找。
      if (lastmap->get_pg_pool(pool_id)->is_erasure()) {
        profile = lastmap->get_erasure_code_profile(
        lastmap->get_pg_pool(pool_id)->erasure_code_profile);
      }
      encode(profile, bl);
      t.write(coll_t::meta(), obj, 0, bl.length(), bl);

    // 2) For existing pools, check if pg_num was changed
    // 仍存在的池只在 PG 数发生改变时追加历史。
    } else if (unsigned new_pg_num = current_added_map->get_pg_num(pool_id);
               new_pg_num != pg_pool.get_pg_num()) {
      dout(10) << __func__ << " recording pool " << pool_id << " pg_num "
               << pg_pool.get_pg_num() << " -> " << new_pg_num << dendl;
      pg_num_history.log_pg_num_change(current_added_map_epoch,
                                       pool_id,
                                       new_pg_num);
    }
  }

  // 3) Check if a pool was created
  // 反向遍历新图，为旧图中没有的池登记初始 PG 数。
  for (auto& [pool_id, pg_pool] : current_added_map->get_pools()) {
    if (!lastmap->have_pg_pool(pool_id)) {
        dout(10) << __func__ << " recording new pool " <<pool_id << " pg_num "
                 << pg_pool.get_pg_num() << dendl;
    pg_num_history.log_pg_num_change(current_added_map_epoch,
                                     pool_id,
                                     pg_pool.get_pg_num());
    }
  }
}

// 地图事务提交后按版本推进 OSD 状态，再把本批最终布局交给各分片。
void OSD::_committed_osd_maps(epoch_t first, epoch_t last, MOSDMap *m)
{
  dout(10) << __func__ << " " << first << ".." << last << dendl;
  // 停机中的回调不再发布新图，原消息仍由回调外层归还。
  if (is_stopping()) {
    dout(10) << __func__ << " bailing, we are shutting down" << dendl;
    return;
  }
  // 等全局锁期间可能开始停机，取得锁后必须复查。
  std::lock_guard l(osd_lock);
  if (is_stopping()) {
    dout(10) << __func__ << " bailing, we are shutting down" << dendl;
    return;
  }
  // 地图写锁覆盖逐版更新，后续通知分片前会释放。
  map_lock.lock();

  ceph_assert(first <= last);

  bool do_shutdown = false;
  bool do_restart = false;
  bool network_error = false;
  bool need_rebind = false;
  OSDMapRef osdmap = get_osdmap();

  // advance through the new maps
  // 即使最终状态相同也逐版检查，避免漏掉中途下线和重新上线。
  for (epoch_t cur = first; cur <= last; cur++) {
    dout(10) << " advance to epoch " << cur
	     << " (<= last " << last
	     << " <= newest_map " << superblock.get_newest_map()
	     << ")" << dendl;

    // 按提交区间逐个取得先前已加入缓存的地图。
    OSDMapRef newmap = get_map(cur);
    ceph_assert(newmap);  // we just cached it above!

    // start blocklisting messages sent to peers that go down.
    // 先切换新预留的来源，后续发送不再借到上一版地图。
    service.pre_publish_map(newmap);

    // kill connections to newly down osds
    bool waited_for_reservations = false;
    set<int> old;
    osdmap = get_osdmap();
    osdmap->get_all_osds(old);
    for (set<int>::iterator p = old.begin(); p != old.end(); ++p) {
      if (*p != whoami &&
	  osdmap->is_up(*p) && // in old map
	  newmap->is_down(*p)) {    // but not the new one
        // 本版首次发现对端下线时等旧预留退出，再断开旧实例连接。
        if (!waited_for_reservations) {
          service.await_reserved_maps();
          waited_for_reservations = true;
        }
	note_down_osd(*p);
      } else if (*p != whoami &&
                osdmap->is_down(*p) &&
                newmap->is_up(*p)) {
        // 重新上线的对端需要重新评估心跳关系。
        note_up_osd(*p);
      }
    }

    // 启动中禁止上线标志发生变化时安排重新走启动判断。
    if (osdmap->is_noup(whoami) != newmap->is_noup(whoami)) {
      dout(10) << __func__ << " NOUP flag changed in " << newmap->get_epoch()
	       << dendl;
      if (is_booting()) {
	// this captures the case where we sent the boot message while
	// NOUP was being set on the mon and our boot request was
	// dropped, and then later it is cleared.  it imperfectly
	// handles the case where our original boot message was not
	// dropped and we restart even though we might have booted, but
	// that is harmless (boot will just take slightly longer).
	do_restart = true;
      }
    }

    osdmap = std::move(newmap);
    // 更新 OSD 当前图，服务和各分片的发布另有步骤。
    set_osdmap(osdmap);
    epoch_t up_epoch;
    epoch_t boot_epoch;
    service.retrieve_epochs(&boot_epoch, &up_epoch, NULL);
    // 本机已上线且客户端地址匹配时登记本轮上线版本。
    if (!up_epoch &&
	osdmap->is_up(whoami) &&
	osdmap->get_addrs(whoami) == client_messenger->get_myaddrs()) {
      up_epoch = osdmap->get_epoch();
      dout(10) << "up_epoch is " << up_epoch << dendl;
      // 首次上线还要留下进程启动版本，重新绑定时保留它。
      if (!boot_epoch) {
	boot_epoch = osdmap->get_epoch();
	dout(10) << "boot_epoch is " << boot_epoch << dendl;
      }
      service.set_epochs(&boot_epoch, &up_epoch, NULL);
    }
  }

  epoch_t _bind_epoch = service.get_bind_epoch();
  // 上线记录必须晚于绑定版本，防止把旧实例当成本轮启动成功。
  if (osdmap->is_up(whoami) &&
      osdmap->get_addrs(whoami).legacy_equals(
	client_messenger->get_myaddrs()) &&
      _bind_epoch < osdmap->get_up_from(whoami)) {

    if (is_booting()) {
      dout(1) << "state: booting -> active" << dendl;
      // 进入活动态后取消重启计划，并用当前版本区分内部客户端实例。
      set_state(STATE_ACTIVE);
      do_restart = false;

      // set incarnation so that osd_reqid_t's we generate for our
      // objecter requests are unique across restarts.
      service.objecter->set_client_incarnation(osdmap->get_epoch());
      // 清除旧实例遗留的故障报告。
      cancel_pending_failures();
    }
  }

  if (osdmap->get_epoch() > 0 &&
      is_active()) {
    // 本机被移除或要求停止时先记下退出决定，避免持地图锁关停。
    if (!osdmap->exists(whoami)) {
      derr << "map says i do not exist.  shutting down." << dendl;
      do_shutdown = true;   // don't call shutdown() while we have
			    // everything paused
    } else if (osdmap->is_stop(whoami)) {
      derr << "map says i am stopped by admin. shutting down." << dendl;
      do_shutdown = true;
    // 下线或任一通信地址与本机不符时，当前实例需重新确认身份。
    } else if (!osdmap->is_up(whoami) ||
	       !osdmap->get_addrs(whoami).legacy_equals(
		 client_messenger->get_myaddrs()) ||
	       !osdmap->get_cluster_addrs(whoami).legacy_equals(
		 cluster_messenger->get_myaddrs()) ||
	       !osdmap->get_hb_back_addrs(whoami).legacy_equals(
		 hb_back_server_messenger->get_myaddrs()) ||
	       !osdmap->get_hb_front_addrs(whoami).legacy_equals(
		 hb_front_server_messenger->get_myaddrs())) {
      if (!osdmap->is_up(whoami)) {
	// 正在准备退出时，地图中的下线也可充当停机确认。
	if (service.is_preparing_to_stop() || service.is_stopping()) {
	  service.got_stop_ack();
	} else {
          clog->warn() << "Monitor daemon marked osd." << whoami << " down, "
                          "but it is still running";
          clog->debug() << "map e" << osdmap->get_epoch()
                        << " wrongly marked me down at e"
                        << osdmap->get_down_at(whoami);
	}
	// 支持死亡标记的监视器可接收本机对意外下线的补充报告。
	if (monc->monmap.min_mon_release >= ceph_release_t::octopus) {
	  // note that this is best-effort...
	  monc->send_mon_message(
	    new MOSDMarkMeDead(
	      monc->get_fsid(),
	      whoami,
	      osdmap->get_epoch()));
	}
      } else if (!osdmap->get_addrs(whoami).legacy_equals(
		   client_messenger->get_myaddrs())) {
	clog->error() << "map e" << osdmap->get_epoch()
		      << " had wrong client addr (" << osdmap->get_addrs(whoami)
		      << " != my " << client_messenger->get_myaddrs() << ")";
      } else if (!osdmap->get_cluster_addrs(whoami).legacy_equals(
		   cluster_messenger->get_myaddrs())) {
	clog->error() << "map e" << osdmap->get_epoch()
		      << " had wrong cluster addr ("
		      << osdmap->get_cluster_addrs(whoami)
		      << " != my " << cluster_messenger->get_myaddrs() << ")";
      } else if (!osdmap->get_hb_back_addrs(whoami).legacy_equals(
		   hb_back_server_messenger->get_myaddrs())) {
	clog->error() << "map e" << osdmap->get_epoch()
		      << " had wrong heartbeat back addr ("
		      << osdmap->get_hb_back_addrs(whoami)
		      << " != my " << hb_back_server_messenger->get_myaddrs()
		      << ")";
      } else if (!osdmap->get_hb_front_addrs(whoami).legacy_equals(
		   hb_front_server_messenger->get_myaddrs())) {
	clog->error() << "map e" << osdmap->get_epoch()
		      << " had wrong heartbeat front addr ("
		      << osdmap->get_hb_front_addrs(whoami)
		      << " != my " << hb_front_server_messenger->get_myaddrs()
		      << ")";
      }

      // 非停机路径清零上线版本，以当前图作为重新绑定的版本门槛。
      if (!service.is_stopping()) {
        epoch_t up_epoch = 0;
        epoch_t bind_epoch = osdmap->get_epoch();
        service.set_epochs(NULL,&up_epoch, &bind_epoch);
	do_restart = true;

	//add markdown log
	utime_t now = ceph_clock_now();
	utime_t grace = utime_t(cct->_conf->osd_max_markdown_period, 0);
	osd_markdown_log.push_back(now);
	// 被标记下线次数超过配置上限时改为关闭，避免反复尝试上线。
	if ((int)osd_markdown_log.size() > cct->_conf->osd_max_markdown_count) {
	  derr << __func__ << " marked down "
	       << osd_markdown_log.size()
	       << " > osd_max_markdown_count "
	       << cct->_conf->osd_max_markdown_count
	       << " in last " << grace << " seconds, shutting down"
	       << dendl;
	  do_restart = false;
	  do_shutdown = true;
	}

	// 转入等待健康状态，重建通信前断开原有心跳连接。
	start_waiting_for_healthy();

	need_rebind = true;

	hb_back_server_messenger->mark_down_all();
	hb_front_server_messenger->mark_down_all();
	hb_front_client_messenger->mark_down_all();
	hb_back_client_messenger->mark_down_all();

	reset_heartbeat_peers(true);
      }
    }
  } else if (osdmap->get_epoch() > 0 && osdmap->is_stop(whoami)) {
    derr << "map says i am stopped by admin. shutting down." << dendl;
    do_shutdown = true;
  }

  // 结束逐版修改后释放地图锁，再更新协议要求并通知分片。
  map_lock.unlock();

  check_osdmap_features();

  // yay!
  // 本批只在这里把最终图交给分片，PG 各自按历史推进。
  consume_map();

  if (need_rebind) {
    // Rebind cluster_messenger after consume_map() so that all shards
    // have the updated OSDMap before peers can reconnect and retransmit
    // messages. See https://tracker.ceph.com/issues/58417
    set<int> avoid_ports;
#if defined(__FreeBSD__)
    // prevent FreeBSD from grabbing the client_messenger port during
    // rebinding. In which case a cluster_messenger will connect also
    // to the same port
    client_messenger->get_myaddrs().get_ports(&avoid_ports);
#endif
    cluster_messenger->get_myaddrs().get_ports(&avoid_ports);

    // 重新绑定集群通信失败时标记网络错误并安排退出。
    int r = cluster_messenger->rebind(avoid_ports);
    if (r != 0) {
      do_shutdown = true;  // FIXME: do_restart?
      network_error = true;
      derr << __func__ << " marked down:"
	   << " rebind cluster_messenger failed" << dendl;
    }
  }

  // 活动中或等待健康检查时都需要重新选择心跳对端。
  if (is_active() || is_waiting_for_healthy())
    maybe_update_heartbeat_peers();

  // 只有活动态才按新图启停恢复及层级代理。
  if (is_active()) {
    activate_map();
  }

  if (do_shutdown) {
    // 网络故障退出前撤销尚未确认的失败报告。
    if (network_error) {
      cancel_pending_failures();
    }
    // trigger shutdown in a different thread
    dout(0) << __func__ << " shutdown OSD via async signal" << dendl;
    // 异步发出停机信号，避免在提交回调中直接执行关闭流程。
    queue_async_signal(SIGINT);
  }
  // 对端还有更新版本时优先续订，追平后再继续预启动或重启。
  else if (m->newest_map && m->newest_map > last) {
    dout(10) << " msg say newest map is " << m->newest_map
	     << ", requesting more" << dendl;
    osdmap_subscribe(osdmap->get_epoch()+1, false);
  }
  else if (is_preboot()) {
    // 来自监视器的边界可直接用于预启动，其他来源需重新查询。
    if (m->get_source().is_mon())
      _preboot(m->cluster_osdmap_trim_lower_bound, m->newest_map);
    else
      start_boot();
  }
  else if (do_restart)
    start_boot();

}

// 按最新地图调整各通信角色的特性要求和本地兼容记录。
void OSD::check_osdmap_features()
{
  // adjust required feature bits?

  // we have to be a bit careful here, because we are accessing the
  // Policy structures without taking any lock.  in particular, only
  // modify integer values that can safely be read by a racing CPU.
  // since we are only accessing existing Policy structures a their
  // current memory location, and setting or clearing bits in integer
  // fields, and we are the only writer, this is not a problem.

  const auto osdmap = get_osdmap();
  {
    Messenger::Policy p = client_messenger->get_default_policy();
    uint64_t mask;
    uint64_t features = osdmap->get_features(entity_name_t::TYPE_CLIENT, &mask);
    // 只替换受地图掩码控制的客户端特性，保留其他策略位。
    if ((p.features_required & mask) != features) {
      dout(0) << "crush map has features " << features
	      << ", adjusting msgr requires for clients" << dendl;
      // 清除掩码覆盖的旧要求后再合入新值，允许已撤销的要求真正消失。
      p.features_required = (p.features_required & ~mask) | features;
      client_messenger->set_default_policy(p);
    }
  }
  {
    // 监视器使用独立的角色策略，不能直接复用客户端要求。
    Messenger::Policy p = client_messenger->get_policy(entity_name_t::TYPE_MON);
    uint64_t mask;
    uint64_t features = osdmap->get_features(entity_name_t::TYPE_MON, &mask);
    if ((p.features_required & mask) != features) {
      dout(0) << "crush map has features " << features
	      << " was " << p.features_required
	      << ", adjusting msgr requires for mons" << dendl;
      p.features_required = (p.features_required & ~mask) | features;
      client_messenger->set_policy(entity_name_t::TYPE_MON, p);
    }
  }
  {
    // 副本间连接在集群信使上单独更新所需特性。
    Messenger::Policy p = cluster_messenger->get_policy(entity_name_t::TYPE_OSD);
    uint64_t mask;
    uint64_t features = osdmap->get_features(entity_name_t::TYPE_OSD, &mask);

    if ((p.features_required & mask) != features) {
      dout(0) << "crush map has features " << features
	      << ", adjusting msgr requires for osds" << dendl;
      p.features_required = (p.features_required & ~mask) | features;
      cluster_messenger->set_policy(entity_name_t::TYPE_OSD, p);
    }

    // 若磁盘尚未声明分片格式，在超级块中补记并排队写入。
    if (!superblock.compat_features.incompat.contains(CEPH_OSD_FEATURE_INCOMPAT_SHARDS)) {
      dout(0) << __func__ << " enabling on-disk ERASURE CODES compat feature" << dendl;
      superblock.compat_features.incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_SHARDS);
      ObjectStore::Transaction t;
      write_superblock(cct, superblock, t);
      int err = store->queue_transaction(service.meta_ch, std::move(t), NULL);
      ceph_assert(err == 0);
    }
  }

  // 旧集群允许心跳不带认证凭据，新集群对前后端同时要求认证。
  if (osdmap->require_osd_release < ceph_release_t::nautilus) {
    hb_front_server_messenger->set_require_authorizer(false);
    hb_back_server_messenger->set_require_authorizer(false);
  } else {
    hb_front_server_messenger->set_require_authorizer(true);
    hb_back_server_messenger->set_require_authorizer(true);
  }

  // 最低发行版变化时同步更新本地存储元数据。
  if (osdmap->require_osd_release != last_require_osd_release) {
    dout(1) << __func__ << " require_osd_release " << last_require_osd_release
	    << " -> " << to_string(osdmap->require_osd_release) << dendl;
    store->write_meta("require_osd_release",
		      stringify((int)osdmap->require_osd_release));
    last_require_osd_release = osdmap->require_osd_release;
  }
}

// 分裂回调持有新子项的强引用，等事务应用后再交给调度分片。
struct C_FinishSplits : public Context {
  OSD *osd;
  // 回调复制整组强引用，父项清空本地集合后子项仍然存活。
  set<PGRef> pgs;
  C_FinishSplits(OSD *osd, const set<PGRef> &in)
    : osd(osd), pgs(in) {}
  void finish(int r) override {
    osd->_finish_splits(pgs);
  }
};

// 将已应用分裂事务的子 PG 初始化并挂入先前预留的槽位。
void OSD::_finish_splits(set<PGRef>& pgs)
{
  dout(10) << __func__ << " " << pgs << dendl;
  // 停机期间不再向工作队列引入新子项。
  if (is_stopping())
    return;
  for (set<PGRef>::iterator i = pgs.begin();
       i != pgs.end();
       ++i) {
    PG *pg = i->get();

    PeeringCtx rctx;
    // 逐个持有子 PG 锁进行初始化，并安排空事件继续推进。
    pg->lock();
    dout(10) << __func__ << " " << *pg << dendl;
    epoch_t e = pg->get_osdmap_epoch();
    pg->handle_initialize(rctx);
    pg->queue_null(e, e);
    // 先移交初始化上下文再释放 PG 锁，随后才进入分片注册路径。
    dispatch_context(rctx, pg, service.get_osdmap());
    pg->unlock();

    unsigned shard_index = pg->pg_id.hash_to_shard(num_shards);
    // 按子项自己的哈希定位，父子可能由不同工作线程负责。
    shards[shard_index]->register_and_wake_split_child(pg);
  }
};

// 以合并版本和目标分组保存来源引用，返回来源数量是否已齐。
bool OSD::add_merge_waiter(OSDMapRef nextmap, spg_t target, PGRef src,
			   unsigned need)
{
  // 在合并锁内按源标识覆盖登记，重复来源不会额外增加计数。
  std::lock_guard l(merge_lock);
  auto& p = merge_waiters[nextmap->get_epoch()][target];
  p[src->pg_id] = src;
  dout(10) << __func__ << " added merge_waiter " << src->pg_id
	   << " for " << target  << ", have " << p.size() << "/" << need
	   << dendl;
  return p.size() == need;
}

// 持 PG 锁逐版推进布局，返回假表示本轮已解锁且调用方应停止投递原事件。
bool OSD::advance_pg(
  epoch_t osd_epoch,
  PG *pg,
  ThreadPool::TPHandle &handle,
  PeeringCtx &rctx)
{
  // 已达到或超过目标版本时可直接处理事件。
  if (osd_epoch <= pg->get_osdmap_epoch()) {
    return true;
  }
  ceph_assert(pg->is_locked());
  OSDMapRef lastmap = pg->get_osdmap();
  set<PGRef> new_pgs;  // any split children
  bool ret = true;
  auto first_new_epoch = pg->get_osdmap_epoch() + 1;

  unsigned old_pg_num = lastmap->have_pg_pool(pg->pg_id.pool()) ?
    lastmap->get_pg_num(pg->pg_id.pool()) : 0;
  // 从 PG 自身版本的下一版开始推进，保留上一张可用图作为比较基准。
  for (epoch_t next_epoch = first_new_epoch;
       next_epoch <= osd_epoch;
       ++next_epoch) {
    OSDMapRef nextmap = service.try_get_map(next_epoch);
    // 中间版本取不到时跳过，下一张可用图仍与上次成功版本比较。
    if (!nextmap) {
      dout(20) << __func__ << " missing map " << next_epoch << dendl;
      continue;
    }

    unsigned new_pg_num =
      (old_pg_num && nextmap->have_pg_pool(pg->pg_id.pool())) ?
      nextmap->get_pg_num(pg->pg_id.pool()) : 0;
    // 只有前后布局都存在且数量改变时才判断合并角色。
    if (old_pg_num && new_pg_num && old_pg_num != new_pg_num) {
      // check for merge
      if (nextmap->have_pg_pool(pg->pg_id.pool())) {
	spg_t parent;
	// 收缩时先判断本项是否要并入另一个 PG，以决定后续锁和引用的归属。
	if (pg->pg_id.is_merge_source(
	      old_pg_num,
	      new_pg_num,
	      &parent)) {
	  // we are merge source
	  // 额外持有来源引用，防止从槽位摘除时对象被释放。
	  PGRef spg = pg; // carry a ref
	  dout(1) << __func__ << " " << pg->pg_id
		  << " is merge source, target is " << parent
		   << dendl;
	  // 合并前写出已有变更，先前分出的子项仍需在事务应用后完成注册。
	  pg->write_if_dirty(rctx);
	  if (!new_pgs.empty()) {
	    rctx.transaction.register_on_applied(new C_FinishSplits(this,
								    new_pgs));
	    new_pgs.clear();
	  }
	  // 移交上下文并刷新集合，随后才能关闭来源 PG。
	  dispatch_context(rctx, pg, pg->get_osdmap(), &handle);
	  pg->ch->flush();
	  // release backoffs explicitly, since the on_shutdown path
	  // aggressively tears down backoff state.
	  // 主副本先解除对客户端施加的退避，再执行 PG 关闭流程。
	  if (pg->is_primary()) {
	    pg->release_pg_backoffs();
	  }
	  pg->on_shutdown();
	  OSDShard *sdata = pg->osd_shard;
	  {
	    // 在所属分片锁内解除绑定，后续请求不能再取得这个来源实例。
	    std::lock_guard l(sdata->shard_lock);
	    if (pg->pg_slot) {
	      sdata->_detach_pg(pg->pg_slot);
	      // update pg count now since we might not get an osdmap
	      // any time soon.
	      if (pg->is_primary())
		logger->dec(l_osd_pg_primary);
	      else if (pg->is_nonprimary())
		logger->dec(l_osd_pg_replica); // misnomer
	      else
		logger->dec(l_osd_pg_stray);
	    }
	  }
	  // 放开来源 PG 锁后才登记到目标的合并等待表。
	  pg->unlock();

	  set<spg_t> children;
	  // 按收缩前的布局反推需要到齐的所有来源。
	  parent.is_split(new_pg_num, old_pg_num, &children);
	  // 最后一个来源就绪时向目标投递空事件，重新驱动合并。
	  if (add_merge_waiter(nextmap, parent, pg, children.size())) {
	    enqueue_peering_evt(
	      parent,
	      PGPeeringEventRef(
		std::make_shared<PGPeeringEvent>(
		  nextmap->get_epoch(),
		  nextmap->get_epoch(),
		  NullEvt())));
	  }
	  // 来源已解绑并解锁，调用方不能继续在它上面处理原事件。
	  ret = false;
	  goto out;
	} else if (pg->pg_id.is_merge_target(old_pg_num, new_pg_num)) {
	  // we are merge target
	  set<spg_t> children;
	  // 目标也按相同的逆向分裂规则计算所需来源数。
	  pg->pg_id.is_split(new_pg_num, old_pg_num, &children);
	  dout(20) << __func__ << " " << pg->pg_id
		   << " is merge target, sources are " << children
		   << dendl;
	  map<spg_t,PGRef> sources;
	  {
	    // 与来源登记互斥，凑齐时一次取走整组引用并清除空桶。
	    std::lock_guard l(merge_lock);
	    auto& s = merge_waiters[nextmap->get_epoch()][pg->pg_id];
	    unsigned need = children.size();
	    dout(20) << __func__ << " have " << s.size() << "/"
		     << need << dendl;
	    // 未凑齐时保留原等待表，不能只合入一部分来源。
	    if (s.size() == need) {
	      sources.swap(s);
	      merge_waiters[nextmap->get_epoch()].erase(pg->pg_id);
	      if (merge_waiters[nextmap->get_epoch()].empty()) {
		merge_waiters.erase(nextmap->get_epoch());
	      }
	    }
	  }
	  // 集齐后在合并锁外按新布局位数合入来源数据。
	  if (!sources.empty()) {
	    unsigned new_pg_num = nextmap->get_pg_num(pg->pg_id.pool());
	    unsigned split_bits = pg->pg_id.get_split_bits(new_pg_num);
	    dout(1) << __func__ << " merging " << pg->pg_id << dendl;
	    pg->merge_from(
	      sources, rctx, split_bits,
	      nextmap->get_pg_pool(
		pg->pg_id.pool())->last_pg_merge_meta);
	    // 解除槽位的合并依赖，使后续删除不再被它阻塞。
	    pg->pg_slot->waiting_for_merge_epoch = 0;
	  } else {
	    dout(20) << __func__ << " not ready to merge yet" << dendl;
	    // 来源未齐时先保存本轮进度，已产生的分裂子项仍交给应用回调。
	    pg->write_if_dirty(rctx);
	    if (!new_pgs.empty()) {
	      rctx.transaction.register_on_applied(new C_FinishSplits(this,
								      new_pgs));
	      new_pgs.clear();
	    }
	    dispatch_context(rctx, pg, pg->get_osdmap(), &handle);
	    // 投递催促事件前放开目标锁，避免一直占锁等来源推进。
	    pg->unlock();
	    // kick source(s) to get them ready
	    // 逐个唤起来源，最后到达者将反过来唤醒目标。
	    for (auto& i : children) {
	      dout(20) << __func__ << " kicking source " << i << dendl;
	      enqueue_peering_evt(
		i,
		PGPeeringEventRef(
		  std::make_shared<PGPeeringEvent>(
		    nextmap->get_epoch(),
		    nextmap->get_epoch(),
		    NullEvt())));
	    }
	    ret = false;
	    goto out;
	  }
	}
      }
    }

    vector<int> newup, newacting;
    int up_primary, acting_primary;
    // 计算新图的期望和实际放置，把前后两版连同主副本身份交给 PG。
    nextmap->pg_to_up_acting_osds(
      pg->pg_id.pgid,
      &newup, &up_primary,
      &newacting, &acting_primary);
    pg->handle_advance_map(
      nextmap, lastmap, newup, up_primary,
      newacting, acting_primary, rctx);

    auto oldpool = lastmap->get_pools().find(pg->pg_id.pool());
    auto newpool = nextmap->get_pools().find(pg->pg_id.pool());
    // 只有两版都含该池时才读取前后的清理周期选项。
    if (oldpool != lastmap->get_pools().end()
        && newpool != nextmap->get_pools().end()) {
      dout(20) << __func__
	       << " new pool opts " << newpool->second.opts
	       << " old pool opts " << oldpool->second.opts
	       << dendl;

      double old_min_interval = 0, new_min_interval = 0;
      oldpool->second.opts.get(pool_opts_t::SCRUB_MIN_INTERVAL, &old_min_interval);
      newpool->second.opts.get(pool_opts_t::SCRUB_MIN_INTERVAL, &new_min_interval);

      double old_max_interval = 0, new_max_interval = 0;
      oldpool->second.opts.get(pool_opts_t::SCRUB_MAX_INTERVAL, &old_max_interval);
      newpool->second.opts.get(pool_opts_t::SCRUB_MAX_INTERVAL, &new_max_interval);
    }

    // 数量变化还可能产生子项，只有当前 PG 是分裂父项时才拆集合。
    if (new_pg_num && old_pg_num != new_pg_num) {
      // check for split
      set<spg_t> children;
      if (pg->pg_id.is_split(
	    old_pg_num,
	    new_pg_num,
	    &children)) {
	split_pgs(
	  pg, children, &new_pgs, lastmap, nextmap,
	  rctx);
      }
    }

    // 更新比较基底，每推进一版刷新工作线程超时。
    lastmap = nextmap;
    old_pg_num = new_pg_num;
    handle.reset_tp_timeout();
  }
  // 激活时 PG 按来源检查等图队首，满足最低版本就逆序前插该来源整队，再由请求入口逐项复查。
  pg->handle_activate_map(rctx, first_new_epoch);

  ret = true;
 out:
  if (!new_pgs.empty()) {
    // 将子项发布挂在事务应用回调上，不能在构造事务时就对外暴露。
    rctx.transaction.register_on_applied(new C_FinishSplits(this, new_pgs));
  }
  return ret;
}

// 将本批地图发布给服务和调度分片，再分别唤起等图会话及已有 PG。
void OSD::consume_map()
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  auto osdmap = get_osdmap();
  dout(20) << __func__ << " version " << osdmap->get_epoch() << dendl;

  /** make sure the cluster is speaking in SORTBITWISE, because we don't
   *  speak the older sorting version any more. Be careful not to force
   *  a shutdown if we are merely processing old maps, though.
   */
  // 仅在活动态强制要求位序排序，允许启动时经过更老的地图。
  if (!osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE) && is_active()) {
    derr << __func__ << " SORTBITWISE flag is not set" << dendl;
    ceph_abort();
  }
  // 先让新借用者看到新图，再等旧预留退出，最后替换服务公开视图。
  service.pre_publish_map(osdmap);
  service.await_reserved_maps();
  service.publish_map(osdmap);
  dout(20) << "consume_map " << osdmap->get_epoch() << " -- publish done" << dendl;
  // prime splits and merges
  set<pair<spg_t,epoch_t>> newly_split;  // splits, and when
  set<pair<spg_t,epoch_t>> merge_pgs;    // merge participants, and when
  // 在改变分片地图之前从各自旧图收集全部布局变化。
  for (auto& shard : shards) {
    shard->identify_splits_and_merges(osdmap, &newly_split, &merge_pgs);
  }
  // 先为子项建立等待槽，防止后续任务在分裂完成前自行创建。
  if (!newly_split.empty()) {
    for (auto& shard : shards) {
      shard->prime_splits(osdmap, &newly_split);
    }
    ceph_assert(newly_split.empty());
  }

  // prune sent_ready_to_merge
  // 清除已不再适用的合并就绪报告。
  service.prune_sent_ready_to_merge(osdmap);

  // FIXME, maybe: We could race against an incoming peering message
  // that instantiates a merge PG after identify_merges() below and
  // never set up its peer to complete the merge.  An OSD restart
  // would clear it up.  This is a hard race to resolve,
  // extraordinarily rare (we only merge PGs that are stable and
  // clean, so it'd have to be an imported PG to an OSD with a
  // slightly stale OSDMap...), so I'm ignoring it for now.  We plan to
  // replace all of this with a seastar-based code soon anyway.
  // 在各分片消费新图之前补齐合并参与者和等待版本。
  if (!merge_pgs.empty()) {
    // mark the pgs we already have, or create new and empty merge
    // participants for those we are missing.  do this all under the
    // shard lock so we don't have to worry about racing pg creates
    // via _process.
    for (auto& shard : shards) {
      shard->prime_merges(osdmap, &merge_pgs);
    }
    ceph_assert(merge_pgs.empty());
  }

  // 按已发布地图清理无需继续重发的创建与迁移通知。
  service.prune_pg_created();
  service.prune_pg_migrated_pool();

  unsigned pushes_to_free = 0;
  // 每个分片独立换图并累计丢弃工作携带的预留推送数。
  for (auto& shard : shards) {
    // 槽位的等图事件由分片重排，尚未绑定目标的会话另有等待集合。
    shard->consume_map(osdmap, &pushes_to_free);
  }

  vector<spg_t> pgids;
  // 复制 PG 标识供稍后投递事件，避免持有分片锁重新入队。
  _get_pgids(&pgids);

  // count (FIXME, probably during seastar rewrite)
  int num_pg_primary = 0, num_pg_replica = 0, num_pg_stray = 0;
  vector<PGRef> pgs;
  _get_pgs(&pgs);
  for (auto& pg : pgs) {
    // FIXME (probably during seastar rewrite): this is lockless and
    // racy, but we don't want to take pg lock here.
    if (pg->is_primary())
      num_pg_primary++;
    else if (pg->is_nonprimary())
      num_pg_replica++;  // misnomer
    else
      num_pg_stray++;
  }

  {
    // FIXME (as part of seastar rewrite): move to OSDShard
    // 与创建限流路径互斥，移除本机已不在实际副本集的延期项。
    std::lock_guard l(pending_creates_lock);
    for (auto pg = pending_creates_from_osd.begin();
	 pg != pending_creates_from_osd.end();) {
      if (osdmap->get_pg_acting_role(pg->first, whoami) < 0) {
	dout(10) << __func__ << " pg " << pg->first << " doesn't map here, "
		 << "discarding pending_create_from_osd" << dendl;
	pg = pending_creates_from_osd.erase(pg);
      } else {
	++pg;
      }
    }
  }

  service.maybe_inject_dispatch_delay();

  // 先换出等待集合再逐个取会话锁，仍缺图的会话可重新登记到下一批。
  dispatch_sessions_waiting_on_map();

  service.maybe_inject_dispatch_delay();

  // 所有分片锁已释放，此时归还配额可以安全触发新恢复项入队。
  service.release_reserved_pushes(pushes_to_free);

  // queue null events to push maps down to individual PGs
  // 逐 PG 投递空事件触发追图，服务发布完成不等于每个 PG 已追平。
  for (auto pgid : pgids) {
    // 空事件使用新图版本，经过对等工作项才会在 PG 锁下执行推进。
    enqueue_peering_evt(
      pgid,
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  osdmap->get_epoch(),
	  osdmap->get_epoch(),
	  NullEvt())));
  }
  logger->set(l_osd_pg, pgids.size());
  logger->set(l_osd_pg_primary, num_pg_primary);
  logger->set(l_osd_pg_replica, num_pg_replica);
  logger->set(l_osd_pg_stray, num_pg_stray);
}

// 将活动地图的全局标志落实到后台恢复和层级代理。
void OSD::activate_map()
{
  ceph_assert(ceph_mutex_is_locked(osd_lock));
  auto osdmap = get_osdmap();

  dout(7) << "activate_map version " << osdmap->get_epoch() << dendl;

  // norecover?
  // 禁止恢复时只在尚未暂停的情况下改变状态。
  if (osdmap->test_flag(CEPH_OSDMAP_NORECOVER)) {
    if (!service.recovery_is_paused()) {
      dout(1) << "pausing recovery (NORECOVER flag set)" << dendl;
      service.pause_recovery();
    }
  } else {
    // 标志撤销后恢复先前暂停的调度。
    if (service.recovery_is_paused()) {
      dout(1) << "unpausing recovery (NORECOVER flag unset)" << dendl;
      service.unpause_recovery();
    }
  }

  // 重新计算层级代理是否可以执行。
  service.activate_map();
}

// 只接受连接身份为监视器的控制消息。
bool OSD::require_mon_peer(const Message *m)
{
  if (!m->get_connection()->peer_is_mon()) {
    dout(0) << "require_mon_peer received from non-mon "
	    << m->get_connection()->get_peer_addr()
	    << " " << *m << dendl;
    return false;
  }
  return true;
}

// 允许监视器或管理器下发集群控制指令。
bool OSD::require_mon_or_mgr_peer(const Message *m)
{
  if (!m->get_connection()->peer_is_mon() &&
      !m->get_connection()->peer_is_mgr()) {
    dout(0) << "require_mon_or_mgr_peer received from non-mon, non-mgr "
	    << m->get_connection()->get_peer_addr()
	    << " " << *m << dendl;
    return false;
  }
  return true;
}

// 对等事件必须来自 OSD 连接，失败由调用者释放消息。
bool OSD::require_osd_peer(const Message *m)
{
  if (!m->get_connection()->peer_is_osd()) {
    dout(0) << "require_osd_peer received from non-osd "
	    << m->get_connection()->get_peer_addr()
	    << " " << *m << dendl;
    return false;
  }
  return true;
}

// ----------------------------------------
// pg creation

// 在父项的对等事务中拆分集合和内存状态，子项暂留给应用回调。
void OSD::split_pgs(
  PG *parent,
  const set<spg_t> &childpgids, set<PGRef> *out_pgs,
  OSDMapRef curmap,
  OSDMapRef nextmap,
  PeeringCtx &rctx)
{
  unsigned pg_num = nextmap->get_pg_num(parent->pg_id.pool());
  // 先按新布局修正父项快照映射的分裂位数。
  parent->update_snap_mapper_bits(parent->get_pgid().get_split_bits(pg_num));

  vector<object_stat_sum_t> updated_stats;
  // 预先分配统计结果，按子项遍历次序取值，最后一份留给父项。
  parent->start_split_stats(childpgids, &updated_stats);

  vector<object_stat_sum_t>::iterator stat_iter = updated_stats.begin();
  for (set<spg_t>::const_iterator i = childpgids.begin();
       i != childpgids.end();
       ++i, ++stat_iter) {
    ceph_assert(stat_iter != updated_stats.end());
    dout(10) << __func__ << " splitting " << *parent << " into " << *i << dendl;
    // 用新图创建并锁住子项，输出集合持有其引用直到异步注册。
    PG* child = _make_pg(nextmap, *i);
    child->lock(true);
    out_pgs->insert(child);
    child->ch = store->create_new_collection(child->coll);

    {
      uint32_t shard_index = i->hash_to_shard(shards.size());
      ceph_assert(NULL != shards[shard_index]);
      // 新集合的提交回调由子项所属分片处理。
      store->set_collection_commit_queue(child->coll, &(shards[shard_index]->context_queue));
    }

    unsigned split_bits = i->get_split_bits(pg_num);
    dout(10) << " pg_num is " << pg_num
	     << ", m_seed " << i->ps()
	     << ", split_bits is " << split_bits << dendl;
    // 将集合分裂写入父项事务，再按相同位数切分内存状态。
    parent->split_colls(
      *i,
      split_bits,
      i->ps(),
      &child->get_pgpool().info,
      rctx.transaction);
    parent->split_into(
      i->pgid,
      child,
      split_bits);

    child->init_collection_pool_opts();

    // 在解锁前将该子项统计写入同一事务。
    child->finish_split_stats(*stat_iter, rctx.transaction);
    child->unlock();
  }
  ceph_assert(stat_iter != updated_stats.end());
  // 子项处理完毕后更新保留在父项上的统计。
  parent->finish_split_stats(*stat_iter, rctx.transaction);
}

// ----------------------------------------
// peering and recovery

// 分别移交状态机产生的对端消息和本地事务，两者的执行条件不同。
void OSD::dispatch_context(PeeringCtx &ctx, PG *pg, OSDMapRef curmap,
                           ThreadPool::TPHandle *handle)
{
  // 本机未上线或尚未活动时跳过对外发送，仍可提交本地事务。
  if (!service.get_osdmap()->is_up(whoami)) {
    dout(20) << __func__ << " not up in osdmap" << dendl;
  } else if (!is_active()) {
    dout(20) << __func__ << " not active" << dendl;
  } else {
    // 按目标 OSD 批量发送，先排除在本轮地图中已离线的目标。
    for (auto& [osd, ls] : ctx.message_map) {
      if (!curmap->is_up(osd)) {
	dout(20) << __func__ << " skipping down osd." << osd << dendl;
	continue;
      }
      // 取连接时用当前事件依据的版本排除已经重启的对端。
      ConnectionRef con = service.get_con_osd_cluster(
	osd, curmap->get_epoch());
      if (!con) {
	dout(20) << __func__ << " skipping osd." << osd << " (NULL con)"
		 << dendl;
	continue;
      }
      // 先按连接进度补图，再依次转交发给该对端的消息。
      service.maybe_share_map(con.get(), curmap);
      // 共用一条有效连接依次发送该目标的消息，发送后清空对应列表。
      for (auto m : ls) {
	con->send_message2(m);
      }
      ls.clear();
    }
  }
  // 有 PG 时即使只注册了回调也要提交事务，入队失败会触发断言。
  if ((!ctx.transaction.empty() || ctx.transaction.has_contexts()) && pg) {
    int tr = store->queue_transaction(
      pg->ch,
      std::move(ctx.transaction), TrackedOpRef(),
      handle);
    ceph_assert(tr == 0);
  }
}

// 校验监视器批量创建请求，将每个有效条目转换为可建 PG 的对等事件。
void OSD::handle_fast_pg_create(MOSDPGCreate2 *m)
{
  dout(7) << __func__ << " " << *m << " from " << m->get_source() << dendl;
  // 来源不符时释放整条消息，不接受其中任何创建信息。
  if (!require_mon_peer(m)) {
    m->put();
    return;
  }
  for (auto& p : m->pgs) {
    spg_t pgid = p.first;
    epoch_t created = p.second.first;
    utime_t created_stamp = p.second.second;
    auto q = m->pg_extra.find(pgid);
    // 缺少历史和区间信息时只跳过对应条目。
    if (q == m->pg_extra.end()) {
      clog->error() << __func__ << " " << pgid << " e" << created
                    << "@" << created_stamp << " with no history or past_intervals"
                    << ", this should be impossible after octopus.  Ignoring.";
    } else {
      dout(20) << __func__ << " " << pgid << " e" << created
	       << "@" << created_stamp
	       << " history " << q->second.first
	       << " pi " << q->second.second << dendl;
      // 事件版本不能早于所带历史区间的结束边界。
      if (!q->second.second.empty() &&
	  m->epoch < q->second.second.get_bounds().second) {
	clog->error() << "got pg_create on " << pgid << " epoch " << m->epoch
		      << " and unmatched past_intervals " << q->second.second
		      << " (history " << q->second.first << ")";
      } else {
	// 以消息版本排队并标明来自监视器，出队时仍要复查主副本身份。
	enqueue_peering_evt(
	  pgid,
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      m->epoch,
	      m->epoch,
	      PgCreateEvt(),
	      true,
	      new PGCreateInfo(
		pgid,
		m->epoch,
		q->second.first,
		q->second.second,
		true)
	      )));
      }
    }
  }

  {
    // 只有没有延期的监视器请求时才推进重新订阅的起点。
    std::lock_guard l(pending_creates_lock);
    if (pending_creates_from_mon == 0) {
      last_pg_create_epoch = m->epoch;
    }
  }

  m->put();
}

// 将对端通知按接收分片拆开，附带可用于补建 PG 的历史信息。
void OSD::handle_fast_pg_notify(MOSDPGNotify* m)
{
  dout(7) << __func__ << " " << *m << " from " << m->get_source() << dendl;
  // 非 OSD 来源不能借通知创建 PG。
  if (!require_osd_peer(m)) {
    m->put();
    return;
  }
  int from = m->get_source().num();
  for (auto& p : m->get_pg_list()) {
    // 使用接收分片定位目标，发送分片和连接特性随事件保留。
    spg_t pgid(p.info.pgid.pgid, p.to);
    enqueue_peering_evt(
      pgid,
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  p.epoch_sent,
	  p.query_epoch,
	  MNotifyRec(
	    pgid, pg_shard_t(from, p.from),
	    p,
	    m->get_connection()->get_features()),
	  true,
	  // 创建基线使用查询版本，事件调度仍按发送版本判断。
	  new PGCreateInfo(
	    pgid,
	    p.query_epoch,
	    p.info.history,
	    p.past_intervals,
	    false)
	  )));
  }
  m->put();
}

// 按目标分片投递对端信息，事件自身没有附带创建参数。
void OSD::handle_fast_pg_info(MOSDPGInfo* m)
{
  dout(7) << __func__ << " " << *m << " from " << m->get_source() << dendl;
  if (!require_osd_peer(m)) {
    m->put();
    return;
  }
  int from = m->get_source().num();
  // 保留发送和查询两个版本，让状态机判断回复是否仍适用。
  for (auto& p : m->pg_list) {
    enqueue_peering_evt(
      spg_t(p.info.pgid.pgid, p.to),
      PGPeeringEventRef(
       std::make_shared<PGPeeringEvent>(
         p.epoch_sent, p.query_epoch,
         MInfoRec(
           pg_shard_t(from, p.from),
           p.info,
           p.epoch_sent)))
      );
  }
  m->put();
}

// 将合法对端的移除请求转为逐 PG 的删除起始事件。
void OSD::handle_fast_pg_remove(MOSDPGRemove *m)
{
  dout(7) << __func__ << " " << *m << " from " << m->get_source() << dendl;
  if (!require_osd_peer(m)) {
    m->put();
    return;
  }
  // 各 PG 按消息版本自行推进删除，接收线程不直接删除集合。
  for (auto& pgid : m->pg_list) {
    enqueue_peering_evt(
      pgid,
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  m->get_epoch(), m->get_epoch(),
	  PeeringState::DeleteStart())));
  }
  m->put();
}

// 将强制恢复或回填指令转换为各 PG 的状态变更。
void OSD::handle_fast_force_recovery(MOSDForceRecovery *m)
{
  dout(10) << __func__ << " " << *m << dendl;
  // 来源必须是监视器或管理器，拒绝时归还消息。
  if (!require_mon_or_mgr_peer(m)) {
    m->put();
    return;
  }
  epoch_t epoch = get_osdmap_epoch();
  for (auto pgid : m->forced_pgs) {
    // 回填分支优先，取消位决定撤销还是设置强制状态。
    if (m->options & OFR_BACKFILL) {
      if (m->options & OFR_CANCEL) {
	enqueue_peering_evt(
	  pgid,
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      epoch, epoch,
	      PeeringState::UnsetForceBackfill())));
      } else {
	enqueue_peering_evt(
	  pgid,
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      epoch, epoch,
	      PeeringState::SetForceBackfill())));
      }
    // 未选回填时再判断恢复选项，同样区分设置与撤销。
    } else if (m->options & OFR_RECOVERY) {
      if (m->options & OFR_CANCEL) {
	enqueue_peering_evt(
	  pgid,
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      epoch, epoch,
	      PeeringState::UnsetForceRecovery())));
      } else {
	enqueue_peering_evt(
	  pgid,
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      epoch, epoch,
	      PeeringState::SetForceRecovery())));
      }
    }
  }
  m->put();
}

// 对本地不存在的 PG 查询按请求类型构造空状态答复。
void OSD::handle_pg_query_nopg(const MQuery& q)
{
  spg_t pgid = q.pgid;
  dout(10) << __func__ << " " << pgid << dendl;

  OSDMapRef osdmap = get_osdmap();
  // 池已不存在时不再回复旧查询。
  if (!osdmap->have_pg_pool(pgid.pool()))
    return;

  dout(10) << " pg " << pgid << " dne" << dendl;
  pg_info_t empty(spg_t(pgid.pgid, q.query.to));
  // 只有仍可连接到发起查询的实例时才构造回信。
  ConnectionRef con = service.get_con_osd_cluster(q.from.osd, osdmap->get_epoch());
  if (con) {
    Message *m;
    // 日志查询返回空日志，其余查询用空历史的通知回答。
    if (q.query.type == pg_query_t::LOG ||
	q.query.type == pg_query_t::FULLLOG) {
      m = new MOSDPGLog(
	q.query.from, q.query.to,
	osdmap->get_epoch(), empty,
	q.query.epoch_sent);
    } else {
      pg_notify_t notify{q.query.from, q.query.to,
			 q.query.epoch_sent,
			 osdmap->get_epoch(),
			 empty,
			 PastIntervals(),
			 PG_FEATURE_CLASSIC_ALL};
      m = new MOSDPGNotify2(spg_t{pgid.pgid, q.query.from},
			    std::move(notify));
    }
    // 发出答复前按会话进度补齐地图。
    service.maybe_share_map(con.get(), osdmap);
    con->send_message(m);
  }
}

// 在指定延迟后重新检查 PG 可读性，事件保留原重置版本。
void OSDService::queue_check_readable(spg_t spgid,
				      epoch_t lpr,
				      ceph::signedspan delay)
{
  // 零延迟直接入队，避免无谓地经过定时器。
  if (delay == ceph::signedspan::zero()) {
    osd->enqueue_peering_evt(
      spgid,
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  lpr, lpr,
	  PeeringState::CheckReadable())));
  } else {
    // 延迟路径只捕获标识和版本，到期后回到立即入队分支。
    mono_timer.add_event(
      delay,
      [this, spgid, lpr]() {
	queue_check_readable(spgid, lpr);
      });
  }
}


// =========================================================
// RECOVERY

// 持恢复锁按等待次序分配推送名额，每发出一项就重新核算剩余额度。
void OSDService::_maybe_queue_recovery() {
  // 调用者持续持锁，出队方即使立即运行也要等本轮登记完预留数才能归还。
  ceph_assert(ceph_mutex_is_locked_by_me(recovery_lock));
  uint64_t available_pushes;
  while (!awaiting_throttle.empty() &&
	 _recover_now(&available_pushes)) {
    // 单轮启动数量同时受全局余量和单次启动上限约束。
    uint64_t to_start = std::min(
      available_pushes,
      cct->_conf->osd_recovery_max_single_start);
    // 将队首连同名额交给调度器，再从限流等待队列移除。
    _queue_for_recovery(awaiting_throttle.front(), to_start);
    awaiting_throttle.pop_front();
    dout(10) << __func__ << " starting " << to_start
	     << ", recovery_ops_reserved " << recovery_ops_reserved
	     << " -> " << (recovery_ops_reserved + to_start) << dendl;
    // 已排队的名额也占用并发预算，防止下一轮重复分配。
    recovery_ops_reserved += to_start;
  }
}

// 判断当前是否允许恢复，可选地返回尚可预留的推送数量。
bool OSDService::_recover_now(uint64_t *available_pushes)
{
  // 预先将输出置零，使所有拒绝分支都不会留下旧额度。
  if (available_pushes)
      *available_pushes = 0;

  // 启动延迟尚未结束时即使有空位也不能恢复。
  if (ceph_clock_now() < defer_recovery_until) {
    dout(15) << __func__ << " defer until " << defer_recovery_until << dendl;
    return false;
  }

  // 地图或管理路径暂停恢复时保留等待队列。
  if (recovery_paused) {
    dout(15) << __func__ << " paused" << dendl;
    return false;
  }

  uint64_t max = osd->get_recovery_max_active();
  // 同时扣除在途工作和队列中已预留的名额，避免无符号减法下溢。
  if (max <= recovery_ops_active + recovery_ops_reserved) {
    dout(15) << __func__ << " active " << recovery_ops_active
	     << " + reserved " << recovery_ops_reserved
	     << " >= max " << max << dendl;
    return false;
  }

  // 查询者只关心能否启动时可省略输出指针。
  if (available_pushes)
    *available_pushes = max - recovery_ops_active - recovery_ops_reserved;

  return true;
}

// 按本机 PG 数均分日志条目预算，再用每个 PG 的上下限约束。
unsigned OSDService::get_target_pg_log_entries() const
{
  auto num_pgs = osd->get_num_pgs();
  auto target = cct->_conf->osd_target_pg_log_entries_per_osd;
  // 未启用总预算或尚无 PG 时直接采用最小条目数。
  if (num_pgs > 0 && target > 0) {
    // target an even spread of our budgeted log entries across all
    // PGs.  note that while we only get to control the entry count
    // for primary PGs, we'll normally be responsible for a mix of
    // primary and replica PGs (for the same pool(s) even), so this
    // will work out.
    return std::max<unsigned>(
      std::min<unsigned>(target / num_pgs,
			 cct->_conf->osd_max_pg_log_entries),
      cct->_conf->osd_min_pg_log_entries);
  } else {
    // fall back to a per-pg value.
    return cct->_conf->osd_min_pg_log_entries;
  }
}

// 执行一批已预留的恢复工作，延时重排时连同配额一起移交。
void OSD::do_recovery(
  PG *pg, epoch_t queued, uint64_t reserved_pushes, int priority,
  ThreadPool::TPHandle &handle)
{
  uint64_t started = 0;

  /*
   * When the value of osd_recovery_sleep is set greater than zero, recovery
   * ops are scheduled after osd_recovery_sleep amount of time from the previous
   * recovery event's schedule time. This is done by adding a
   * recovery_requeue_callback event, which re-queues the recovery op using
   * queue_recovery_after_sleep. (osd_recovery_sleep_degraded will be
   * used instead of osd_recovery_sleep when pg is degraded)
   */
  // 降级 PG 使用单独的秒数配置，其他情况用常规恢复间隔。
  float recovery_sleep = pg->is_degraded() 
                        ? get_osd_recovery_sleep_degraded() 
                        : get_osd_recovery_sleep();
  {
    // 休眠锁串行保护共享调度时刻及下一次是否需要延时的标志。
    std::lock_guard l(service.sleep_lock);
    if (recovery_sleep > 0 && service.recovery_needs_sleep) {
      // 回调持有 PG 引用、原版本和预留数，等待期间不归还这批名额。
      PGRef pgref(pg);
      auto recovery_requeue_callback = new LambdaContext(
	[this, pgref, queued, reserved_pushes, priority](int r) {
        dout(20) << "do_recovery wake up at "
                 << ceph_clock_now()
	         << ", re-queuing recovery" << dendl;
	// 计时到期后重新持锁，清除休眠标志并按原优先级重排。
	std::lock_guard l(service.sleep_lock);
        service.recovery_needs_sleep = false;
        service.queue_recovery_after_sleep(pgref.get(), queued, reserved_pushes, priority);
      });

      // This is true for the first recovery op and when the previous recovery op
      // has been scheduled in the past. The next recovery op is scheduled after
      // completing the sleep from now.

      // 从当前时刻与上次计划时刻中较晚者起算，避免多批同时到期。
      if (auto now = ceph::real_clock::now();
	  service.recovery_schedule_time < now) {
        service.recovery_schedule_time = now;
      }
      service.recovery_schedule_time += ceph::make_timespan(recovery_sleep);
      // 将重排交给定时器，提前返回绕过本次配额释放。
      service.sleep_timer.add_event_at(service.recovery_schedule_time,
				       recovery_requeue_callback);
      dout(20) << "Recovery event scheduled at "
               << service.recovery_schedule_time << dendl;
      return;
    }
  }

  {
    {
      // 本轮准备实际执行，让后续恢复再次遵守间隔。
      std::lock_guard l(service.sleep_lock);
      service.recovery_needs_sleep = true;
    }

    // 排队后 PG 已重置时跳过旧任务，仍走统一归还路径。
    if (pg->pg_has_reset_since(queued)) {
      goto out;
    }

    dout(10) << "do_recovery starting " << reserved_pushes << " " << *pg << dendl;
#ifdef DEBUG_RECOVERY_OIDS
    dout(20) << "  active was " << service.recovery_oids[pg->pg_id] << dendl;
#endif

    // 让 PG 在预留上限内启动恢复，实际启动数另行统计。
    bool do_unfound = pg->start_recovery_ops(reserved_pushes, handle, &started);
    dout(10) << "do_recovery started " << started << "/" << reserved_pushes
	     << " on " << *pg << dendl;

    // 若需寻找缺失对象的来源，收集查询并移交状态机上下文。
    if (do_unfound) {
      PeeringCtx rctx;
      rctx.handle = &handle;
      pg->find_unfound(queued, rctx);
      dispatch_context(rctx, pg, pg->get_osdmap());
    }
  }

 out:
  ceph_assert(started <= reserved_pushes);
  // 已启动的操作另计在途数，本批全部预留都可归还。
  service.release_reserved_pushes(reserved_pushes);
}

// 在恢复锁内登记实际启动的对象恢复，与队列预留分开计数。
void OSDService::start_recovery_op(PG *pg, const hobject_t& soid)
{
  std::lock_guard l(recovery_lock);
  dout(10) << "start_recovery_op " << *pg << " " << soid
	   << " (" << recovery_ops_active << "/"
	   << osd->get_recovery_max_active() << " rops)"
	   << dendl;
  recovery_ops_active++;

#ifdef DEBUG_RECOVERY_OIDS
  dout(20) << "  active was " << recovery_oids[pg->pg_id] << dendl;
  ceph_assert(recovery_oids[pg->pg_id].count(soid) == 0);
  recovery_oids[pg->pg_id].insert(soid);
#endif
}

// 对象恢复结束时扣减在途计数，并尝试唤起下一批等待工作。
void OSDService::finish_recovery_op(PG *pg, const hobject_t& soid, bool dequeue)
{
  std::lock_guard l(recovery_lock);
  dout(10) << "finish_recovery_op " << *pg << " " << soid
	   << " dequeue=" << dequeue
	   << " (" << recovery_ops_active << "/"
	   << osd->get_recovery_max_active() << " rops)"
	   << dendl;

  // adjust count
  ceph_assert(recovery_ops_active > 0);
  recovery_ops_active--;

#ifdef DEBUG_RECOVERY_OIDS
  dout(20) << "  active oids was " << recovery_oids[pg->pg_id] << dendl;
  ceph_assert(recovery_oids[pg->pg_id].count(soid));
  recovery_oids[pg->pg_id].erase(soid);
#endif

  // 持恢复锁重新分配刚腾出的名额。
  _maybe_queue_recovery();
}

// 常规路径通过本地或远端是否持有预约判断恢复活动。
bool OSDService::is_recovery_active()
{
  if (cct->_conf->osd_debug_pretend_recovery_active) {
    return true;
  }
  return local_reserver.has_reservation() || remote_reserver.has_reservation();
}

// 在恢复锁内归还排队名额并立即重查限流队列。
void OSDService::release_reserved_pushes(uint64_t pushes)
{
  std::lock_guard l(recovery_lock);
  dout(10) << __func__ << "(" << pushes << "), recovery_ops_reserved "
	   << recovery_ops_reserved << " -> " << (recovery_ops_reserved-pushes)
	   << dendl;
  ceph_assert(recovery_ops_reserved >= pushes);
  // 扣减的是预留数，已经启动的对象由完成路径另行扣减。
  recovery_ops_reserved -= pushes;
  _maybe_queue_recovery();
}

// =========================================================
// OPS

// 以客户端连接是否仍然存活判断请求能否丢弃。
bool OSD::op_is_discardable(const MOSDOp *op)
{
  // drop client request if they are not connected and can't get the
  // reply anyway.
  if (!op->get_connection()->is_connected()) {
    return true;
  }
  return false;
}

// 将已定位的请求及发送版本封装成分片工作队列接收的调度项。
void OSD::enqueue_op(spg_t pg, OpRequestRef&& op, epoch_t epoch)
{
  // 沿用消息接收时间，使入队前的会话等待也计入延迟。
  const utime_t stamp = op->get_req()->get_recv_stamp();
  const utime_t latency = ceph_clock_now() - stamp;
  // 优先级和成本取自消息，来源实体编号作为调度所有者。
  const unsigned priority = op->get_req()->get_priority();
  const int cost = op->get_req()->get_cost();
  const uint64_t owner = op->get_req()->get_source().num();
  const int type = op->get_req()->get_type();

  dout(15) << "enqueue_op " << *op->get_req() << " prio " << priority
           << " type " << type
	   << " cost " << cost
	   << " latency " << latency
	   << " epoch " << epoch << dendl;
  op->osd_trace.event("enqueue op");
  op->osd_trace.keyval("priority", priority);
  op->osd_trace.keyval("cost", cost);

  auto enqueue_span = tracing::osd::tracer.add_span(__func__, op->osd_parent_span);
  enqueue_span->AddEvent(__func__, {
    {"priority", priority},
    {"cost", cost},
    {"epoch", epoch},
    {"owner", owner},
    {"type", type}
    });

  // 标记开始排队，此时尚未取得目标 PG 锁。
  op->mark_queued_for_pg();
  logger->tinc(l_osd_op_before_queue_op_lat, latency);
  // 推送、拉取、回填和扫描等消息在 PGRecoveryMsg::run 中分类型统计排队时间，再进入 dequeue_op。
  if (PGRecoveryMsg::is_recovery_msg(op)) {
    // 恢复网络消息已有请求引用，与携带预留推送数的 PGRecovery 工作分开调度。
    op_shardedwq.queue(
      OpSchedulerItem(
        unique_ptr<OpSchedulerItem::OpQueueable>(new PGRecoveryMsg(pg, std::move(op))),
        cost, priority, stamp, owner, epoch));
  } else {
    // 普通工作项接管请求引用，出队后由 PGOpItem 调用 dequeue_op。
    op_shardedwq.queue(
      OpSchedulerItem(
        unique_ptr<OpSchedulerItem::OpQueueable>(new PGOpItem(pg, std::move(op))),
        cost, priority, stamp, owner, epoch));
  }
}

// 对等事件以发送版本参与等图判断，使用独立配置的优先级。
void OSD::enqueue_peering_evt(spg_t pgid, PGPeeringEventRef evt)
{
  dout(15) << __func__ << " " << pgid << " " << evt->get_desc() << dendl;
  // 固定成本为十且所有者为零，目标分片决定与哪些工作串行。
  op_shardedwq.queue(
    OpSchedulerItem(
      unique_ptr<OpSchedulerItem::OpQueueable>(new PGPeeringItem(pgid, evt)),
      10,
      cct->_conf->osd_peering_op_priority,
      utime_t(),
      0,
      evt->get_epoch_sent()));
}

/*
 * NOTE: dequeue called in worker thread, with pg lock
 */
// 工作线程持有 PG 锁进入，普通工作项在此函数返回后解锁。
void OSD::dequeue_op(
  PGRef pg, OpRequestRef op,
  ThreadPool::TPHandle &handle)
{
  const Message *m = op->get_req();

  FUNCTRACE(cct);
  OID_EVENT_TRACE_WITH_MSG(m, "DEQUEUE_OP_BEGIN", false);

  utime_t now = ceph_clock_now();
  // 记录实际出队时间，下面的延迟从接收消息时起算。
  op->set_dequeued_time(now);

  utime_t latency = now - m->get_recv_stamp();
  dout(10) << "dequeue_op " << *op->get_req()
           << " prio " << m->get_priority()
	   << " cost " << m->get_cost()
	   << " latency " << latency
	   << " " << *m
	   << " pg " << *pg << dendl;

  logger->tinc(l_osd_op_before_dequeue_op_lat, latency);

  // 以发送版本为对端进度下界，按该 PG 已采用的地图尝试补发。
  service.maybe_share_map(m->get_connection().get(),
			  pg->get_osdmap(),
			  op->sent_epoch);

  // 删除中的 PG 不再承接请求，提前返回仍由外层工作项解锁。
  if (pg->is_deleting())
    return;

  // 到达 PG 只标记分发进度，不能据此认定操作已完成。
  op->mark_reached_pg();
  op->osd_trace.event("dequeue_op");

  // 已有同来源积压时先保序，否则最低版本不足会挂入 PG 的 waiting_for_map 并请求补图。
  pg->do_request(op, handle);

  // finish
  dout(10) << "dequeue_op " << *op->get_req() << " finish"
    << " latency " << (ceph_clock_now() - now) << dendl;
  OID_EVENT_TRACE_WITH_MSG(m, "DEQUEUE_OP_END", false);
}


// 以分片当前地图为推进目标，再将事件交给 PG 状态机。
void OSD::dequeue_peering_evt(
  OSDShard *sdata,
  PG *pg,
  PGPeeringEventRef evt,
  ThreadPool::TPHandle& handle)
{
  // 在处理时读取分片图快照，可能已经晚于事件最初排队的版本。
  auto curmap = sdata->get_osdmap();
  bool need_up_thru = false;
  epoch_t same_interval_since = 0;
  // 没有 PG 时只接受能直接构造缺失答复的查询。
  if (!pg) {
    if (const MQuery *q = dynamic_cast<const MQuery*>(evt->evt.get())) {
      handle_pg_query_nopg(*q);
    } else {
      derr << __func__ << " unrecognized pg-less event " << evt->get_desc() << dendl;
      ceph_abort();
    }
  } else {
    // 收集本轮状态转换产生的消息和事务，并传入工作线程超时句柄。
    PeeringCtx rctx;
    rctx.handle = &handle;
    // 只有推进成功才投递原事件，合并等路径可能已释放 PG 锁。
    if (advance_pg(curmap->get_epoch(), pg, handle, rctx)) {
      // 先追图再交给状态机，由状态机根据推进后的区间判断事件是否仍有效。
      pg->do_peering_event(evt, rctx);
      // 事件已删除 PG 时立即解锁返回，跳过常规上下文分发。
      if (pg->is_deleted()) {
	pg->unlock();
	return;
      }
      // 先移交本轮产生的消息和事务，再在锁内取出上报所需的区间信息。
      dispatch_context(rctx, pg, curmap, &handle);
      need_up_thru = pg->get_need_up_thru();
      same_interval_since = pg->get_same_interval_since();
      // 上报所需字段已复制到局部变量，后续与监视器通信无需继续持锁。
      pg->unlock();
    }
  }

  // 释放 PG 锁后才向监视器申请延长存活区间。
  if (need_up_thru) {
    queue_want_up_thru(same_interval_since);
  }

  // 一并发送积累的临时放置请求。
  service.send_pg_temp();
}

// 把一次分批删除调度转为状态机的 DeleteSome 事件。
void OSD::dequeue_delete(
  OSDShard *sdata,
  PG *pg,
  epoch_t e,
  ThreadPool::TPHandle& handle)
{
  dequeue_peering_evt(
    sdata,
    pg,
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
	e, e,
	PeeringState::DeleteSome())),
    handle);
}



// --------------------------------

// 列出 OSD 需要接收动态变更通知的配置键。
std::vector<std::string> OSD::get_tracked_keys() const noexcept
{
  return {
    "osd_max_backfills"s,
    "osd_min_recovery_priority"s,
    "osd_max_trimming_pgs"s,
    "osd_op_complaint_time"s,
    "osd_op_log_threshold"s,
    "osd_op_history_size"s,
    "osd_op_history_duration"s,
    "osd_op_history_slow_op_size"s,
    "osd_op_history_slow_op_threshold"s,
    "osd_enable_op_tracker"s,
    "osd_map_cache_size"s,
    "osd_pg_epoch_max_lag_factor"s,
    "osd_pg_epoch_persisted_max_stale"s,
    "osd_recovery_sleep"s,
    "osd_recovery_sleep_hdd"s,
    "osd_recovery_sleep_ssd"s,
    "osd_recovery_sleep_hybrid"s,
    "osd_recovery_sleep_degraded"s,
    "osd_recovery_sleep_degraded_hdd"s,
    "osd_recovery_sleep_degraded_ssd"s,
    "osd_recovery_sleep_degraded_hybrid"s,
    "osd_delete_sleep"s,
    "osd_delete_sleep_hdd"s,
    "osd_delete_sleep_ssd"s,
    "osd_delete_sleep_hybrid"s,
    "osd_snap_trim_sleep"s,
    "osd_snap_trim_sleep_hdd"s,
    "osd_snap_trim_sleep_ssd"s,
    "osd_snap_trim_sleep_hybrid"s,
    "osd_scrub_sleep"s,
    "osd_recovery_max_active"s,
    "osd_recovery_max_active_hdd"s,
    "osd_recovery_max_active_ssd"s,
    // clog & admin clog
    "clog_to_monitors"s,
    "clog_to_syslog"s,
    "clog_to_syslog_facility"s,
    "clog_to_syslog_level"s,
    "osd_objectstore_fuse"s,
    "clog_to_graylog"s,
    "clog_to_graylog_host"s,
    "clog_to_graylog_port"s,
    "host"s,
    "fsid"s,
    "osd_recovery_delay_start"s,
    "osd_client_message_size_cap"s,
    "osd_client_message_cap"s,
    "osd_heartbeat_min_size"s,
    "osd_heartbeat_interval"s,
    "osd_object_clean_region_max_num_intervals"s,
    "osd_scrub_min_interval"s,
    "osd_scrub_max_interval"s,
    "osd_deep_scrub_interval"s,
    "osd_deep_scrub_interval_cv"s,
    "osd_scrub_interval_randomize_ratio"s,
    "osd_op_thread_timeout"s,
    "osd_op_thread_suicide_timeout"s,
    "osd_max_scrubs"s
  };
}

// 在全局锁内将本轮配置变化应用到名额、缓存和消息接入限制。
void OSD::handle_conf_change(const ConfigProxy& conf,
			     const std::set <std::string> &changed)
{
  std::lock_guard l{osd_lock};

  if (changed.count("osd_max_backfills") ||
      changed.count("osd_recovery_max_active") ||
      changed.count("osd_recovery_max_active_hdd") ||
      changed.count("osd_recovery_max_active_ssd")) {
    // 先让调度策略接管恢复设置，未接管时才直接调整两端回填名额。
    if (!maybe_override_options_for_qos(&changed) &&
        changed.count("osd_max_backfills")) {
      // Scheduler is not "mclock". Fallback to earlier behavior
      service.local_reserver.set_max(cct->_conf->osd_max_backfills);
      service.remote_reserver.set_max(cct->_conf->osd_max_backfills);
    }
  }
  // 任一后台休眠配置改变都需重查是否由调度器统一限速。
  if (changed.count("osd_delete_sleep") ||
      changed.count("osd_delete_sleep_hdd") ||
      changed.count("osd_delete_sleep_ssd") ||
      changed.count("osd_delete_sleep_hybrid") ||
      changed.count("osd_snap_trim_sleep") ||
      changed.count("osd_snap_trim_sleep_hdd") ||
      changed.count("osd_snap_trim_sleep_ssd") ||
      changed.count("osd_snap_trim_sleep_hybrid") ||
      changed.count("osd_scrub_sleep") ||
      changed.count("osd_recovery_sleep") ||
      changed.count("osd_recovery_sleep_hdd") ||
      changed.count("osd_recovery_sleep_ssd") ||
      changed.count("osd_recovery_sleep_hybrid") ||
      changed.count("osd_recovery_sleep_degraded") ||
      changed.count("osd_recovery_sleep_degraded_hdd") ||
      changed.count("osd_recovery_sleep_degraded_ssd") ||
      changed.count("osd_recovery_sleep_degraded_hybrid")) {
    maybe_override_sleep_options_for_qos();
  }
  // 本地和远端名额同时更新可接受的最低恢复优先级。
  if (changed.count("osd_min_recovery_priority")) {
    service.local_reserver.set_min_priority(cct->_conf->osd_min_recovery_priority);
    service.remote_reserver.set_min_priority(cct->_conf->osd_min_recovery_priority);
  }
  // 快照裁剪并发按 PG 数限制，清理预约使用另一套上限。
  if (changed.count("osd_max_trimming_pgs")) {
    service.snap_reserver.set_max(cct->_conf->osd_max_trimming_pgs);
  }
  if (changed.count("osd_max_scrubs")) {
    dout(0) << fmt::format(
                   "{}: scrub concurrency max changed to {}",
                   __func__, cct->_conf->osd_max_scrubs)
            << dendl;
    service.scrub_reserver.set_max(cct->_conf->osd_max_scrubs);
  }
  if (changed.count("osd_op_complaint_time") ||
      changed.count("osd_op_log_threshold")) {
    op_tracker.set_complaint_and_threshold(cct->_conf->osd_op_complaint_time,
                                           cct->_conf->osd_op_log_threshold);
  }
  if (changed.count("osd_op_history_size") ||
      changed.count("osd_op_history_duration")) {
    op_tracker.set_history_size_and_duration(cct->_conf->osd_op_history_size,
                                             cct->_conf->osd_op_history_duration);
  }
  if (changed.count("osd_op_history_slow_op_size") ||
      changed.count("osd_op_history_slow_op_threshold")) {
    op_tracker.set_history_slow_op_size_and_threshold(cct->_conf->osd_op_history_slow_op_size,
                                                      cct->_conf->osd_op_history_slow_op_threshold);
  }
  if (changed.count("osd_enable_op_tracker")) {
      op_tracker.set_tracking(cct->_conf->osd_enable_op_tracker);
  }
  // 三种地图缓存一起调整容量，保持版本保留策略一致。
  if (changed.count("osd_map_cache_size")) {
    service.map_cache.set_size(cct->_conf->osd_map_cache_size);
    service.map_bl_cache.set_size(cct->_conf->osd_map_cache_size);
    service.map_bl_inc_cache.set_size(cct->_conf->osd_map_cache_size);
  }
  if (changed.count("clog_to_monitors") ||
      changed.count("clog_to_syslog") ||
      changed.count("clog_to_syslog_level") ||
      changed.count("clog_to_syslog_facility") ||
      changed.count("clog_to_graylog") ||
      changed.count("clog_to_graylog_host") ||
      changed.count("clog_to_graylog_port") ||
      changed.count("host") ||
      changed.count("fsid")) {
    update_log_config();
  }
  // 更新收图背压系数，下次检查时与当前缓存容量共同计算上限。
  if (changed.count("osd_pg_epoch_max_lag_factor")) {
    m_osd_pg_epoch_max_lag_factor = conf.get_val<double>(
      "osd_pg_epoch_max_lag_factor");
  }

#ifdef HAVE_LIBFUSE
  if (changed.count("osd_objectstore_fuse")) {
    if (store) {
      enable_disable_fuse(false);
    }
  }
#endif

  // 重新计算恢复延期后立即唤起队列，缩短等待时无需等下轮周期任务。
  if (changed.count("osd_recovery_delay_start")) {
    service.defer_recovery(cct->_conf->osd_recovery_delay_start);
    service.kick_recovery_queue();
  }

  // 客户端消息条数和总字节数分别限流，只更新策略中已有的限流器。
  if (changed.count("osd_client_message_cap")) {
    uint64_t newval = cct->_conf->osd_client_message_cap;
    Messenger::Policy pol = client_messenger->get_policy(entity_name_t::TYPE_CLIENT);
    if (pol.throttler_messages) {
      pol.throttler_messages->reset_max(newval);
    }
  }
  if (changed.count("osd_client_message_size_cap")) {
    uint64_t newval = cct->_conf->osd_client_message_size_cap;
    Messenger::Policy pol = client_messenger->get_policy(entity_name_t::TYPE_CLIENT);
    if (pol.throttler_bytes) {
      pol.throttler_bytes->reset_max(newval);
    }
  }
  // 更新允许跟踪的干净区间数，限制对象恢复元数据规模。
  if (changed.count("osd_object_clean_region_max_num_intervals")) {
    ObjectCleanRegions::set_max_num_intervals(cct->_conf->osd_object_clean_region_max_num_intervals);
  }

  // 清理周期或随机分布变化时通知清理服务重新评估计划。
  if (changed.count("osd_scrub_min_interval") ||
      changed.count("osd_scrub_max_interval") ||
      changed.count("osd_deep_scrub_interval") ||
      changed.count("osd_deep_scrub_interval_cv") ||
      changed.count("osd_scrub_interval_randomize_ratio")) {
    service.get_scrub_services().on_config_change();
    dout(0) << fmt::format(
		   "{}: scrub interval change (min:{} deep:{} max:{} ratio:{})",
		   __func__, cct->_conf->osd_scrub_min_interval,
		   cct->_conf->osd_deep_scrub_interval,
		   cct->_conf->osd_scrub_max_interval,
		   cct->_conf->osd_scrub_interval_randomize_ratio)
	    << dendl;
  }

  check_config();
  // 异步线程数变化时先停止原执行池，再按新数量启动。
  if (changed.count("osd_asio_thread_count")) {
    service.poolctx.stop();
    service.poolctx.start(conf.get_val<std::uint64_t>("osd_asio_thread_count"));
  }
  // 工作超时和强制退出超时独立更新，供工作线程刷新监控使用。
  if (changed.count("osd_op_thread_timeout")) {
    op_shardedwq.set_timeout(g_conf().get_val<int64_t>("osd_op_thread_timeout"));
  }
  if (changed.count("osd_op_thread_suicide_timeout")) {
    op_shardedwq.set_suicide_timeout(g_conf().get_val<int64_t>("osd_op_thread_suicide_timeout"));
  }
}

void OSD::maybe_override_max_osd_capacity_for_qos()
{
  // If the scheduler enabled is mclock, override the default
  // osd capacity with the value obtained from running the
  // osd bench test. This is later used to setup mclock.
  if ((op_queue_type_t::mClockScheduler == osd_op_queue_type()) &&
      (cct->_conf.get_val<bool>("osd_mclock_skip_benchmark") == false) &&
      (store->get_type() != "memstore")) {
    std::string max_capacity_iops_config;
    bool force_run_benchmark =
      cct->_conf.get_val<bool>("osd_mclock_force_run_benchmark_on_init");

    if (store_is_rotational) {
      max_capacity_iops_config = "osd_mclock_max_capacity_iops_hdd";
    } else {
      max_capacity_iops_config = "osd_mclock_max_capacity_iops_ssd";
    }

    double default_iops = 0.0;
    double cur_iops = 0.0;
    if (!force_run_benchmark) {
      // Get the current osd iops capacity
      cur_iops = cct->_conf.get_val<double>(max_capacity_iops_config);

      // Get the default max iops capacity
      auto val = cct->_conf.get_val_default(max_capacity_iops_config);
      if (!val.has_value()) {
        derr << __func__ << " Unable to determine default value of "
            << max_capacity_iops_config << dendl;
        // Cannot determine default iops. Force a run of the OSD benchmark.
        force_run_benchmark = true;
      } else {
        // Default iops
        default_iops = std::stod(val.value());
      }

      // Determine if we really need to run the osd benchmark
      if (!force_run_benchmark && (default_iops != cur_iops)) {
        dout(1) << __func__ << std::fixed << std::setprecision(2)
                << " default_iops: " << default_iops
                << " cur_iops: " << cur_iops
                << ". Skip OSD benchmark test." << dendl;
        return;
      }
    }

    // Run osd bench: write 100 4MiB objects with blocksize 4KiB
    int64_t count = 12288000; // Count of bytes to write
    int64_t bsize = 4096;     // Block size
    int64_t osize = 4194304;  // Object size
    int64_t onum = 100;       // Count of objects to write
    OSDBenchTest osd_bench{cct, store.get(), service.meta_ch,
                           count, bsize, osize, onum};
    int ret = osd_bench.run_test();
    if (ret != 0) {
      derr << __func__
           << " osd bench err: " << ret
           << " osd bench errstr: " << osd_bench.get_errstr()
           << dendl;
      return;
    }

    // Get the threshold IOPS set for the underlying hdd/ssd.
    double hi_threshold_iops = 0.0;
    double lo_threshold_iops = 0.0;
    if (store_is_rotational) {
      hi_threshold_iops = cct->_conf.get_val<double>(
        "osd_mclock_iops_capacity_threshold_hdd");
      lo_threshold_iops = cct->_conf.get_val<double>(
        "osd_mclock_iops_capacity_low_threshold_hdd");
    } else {
      hi_threshold_iops = cct->_conf.get_val<double>(
        "osd_mclock_iops_capacity_threshold_ssd");
      lo_threshold_iops = cct->_conf.get_val<double>(
        "osd_mclock_iops_capacity_low_threshold_ssd");
    }

    // Persist the iops value to the MON store or throw cluster warning
    // if the measured iops is not in the threshold range. If the iops is
    // not within the threshold range, the current/default value is retained.
    double iops = osd_bench.get_iops_rate();
    if (iops < lo_threshold_iops || iops > hi_threshold_iops) {
      clog->warn() << "OSD bench result of " << std::to_string(iops)
                   << " IOPS is not within the threshold limit range of "
                   << std::to_string(lo_threshold_iops) << " IOPS and "
                   << std::to_string(hi_threshold_iops) << " IOPS for osd."
                   << std::to_string(whoami) << ". IOPS capacity is unchanged"
                   << " at " << std::to_string(cur_iops) << " IOPS. The"
                   << " recommendation is to establish the osd's IOPS capacity"
                   << " using other benchmark tools (e.g. Fio) and then"
                   << " override osd_mclock_max_capacity_iops_[hdd|ssd].";
    } else {
      mon_cmd_set_config(max_capacity_iops_config, std::to_string(iops));
    }
  }
}

// 判断恢复选项是否由时钟调度器接管，返回值供配置回调避免重复应用。
bool OSD::maybe_override_options_for_qos(const std::set<std::string> *changed)
{
  // Override options only if the scheduler enabled is mclock and the
  // underlying objectstore is supported by mclock
  if (op_queue_type_t::mClockScheduler == osd_op_queue_type()) {
    static const std::map<std::string, uint64_t> recovery_qos_defaults {
      {"osd_recovery_max_active", 0},
      {"osd_recovery_max_active_hdd", 3},
      {"osd_recovery_max_active_ssd", 10},
      {"osd_max_backfills", 1},
    };

    // Check if we were called because of a configuration change
    // 非空变更集合表示运行时更新，空指针则走启动默认值路径。
    if (changed != nullptr) {
      // 允许覆盖时把新的回填上限同时交给本地及远端预约器。
      if (cct->_conf.get_val<bool>("osd_mclock_override_recovery_settings")) {
        if (changed->count("osd_max_backfills")) {
          dout(1) << __func__ << " Set local and remote max backfills to "
                   << cct->_conf->osd_max_backfills << dendl;
          service.local_reserver.set_max(cct->_conf->osd_max_backfills);
          service.remote_reserver.set_max(cct->_conf->osd_max_backfills);
        }
      } else {
        // Recovery options change was attempted without setting
        // the 'osd_mclock_override_recovery_settings' option.
        // Find the key to remove from the configuration db.
        // 未允许覆盖时准备全体 OSD 和当前实例两个配置作用域，后续向这两处请求移除覆盖值。
        static const std::vector<std::string> osds = {
          "osd",
          "osd." + std::to_string(whoami)
        };
        auto check_key = [&](const std::string& key) {
          // Remove the current entry from the configuration if
          // different from its default value.
          auto val = recovery_qos_defaults.find(key);
          // 仅对受控且偏离默认值的键发出移除请求。
          if (val != recovery_qos_defaults.end() &&
            cct->_conf.get_val<uint64_t>(key) != val->second) {
            for (auto osd : osds) {
              std::string cmd =
                "{"
                  "\"prefix\": \"config rm\", "
                  "\"who\": \"" + osd + "\", "
                  "\"name\": \"" + key + "\""
                "}";

              dout(1) << __func__ << " Removing Key: " << key
                      << " for " << osd << " from Mon db" << dendl;
              // 异步请求监视器移除覆盖值，此处不等待配置传播完成。
              monc->start_mon_command({std::move(cmd)}, {}, nullptr, nullptr, nullptr);
            }

            // Raise a cluster warning indicating that the changes did not
            // take effect and indicate the reason why.
            clog->warn() << "Change to " << key << " on osd."
                         << std::to_string(whoami) << " did not take effect."
                         << " Enable osd_mclock_override_recovery_settings before"
                         << " setting this option.";
          }
        };
        for(auto& k : *changed) {
          check_key(k);
        }
      }
    } else { // if (changed != nullptr) (osd boot-up)
      /**
       * This section is executed only during osd boot-up.
       * Override the default recovery max active (hdd & ssd) and max backfills
       * config options to either the mClock defaults or retain their respective
       * overridden values before the osd was restarted.
       */
      // 启动时逐项设置调度默认值，保留更高配置层级已经指定的值。
      for (auto opt : recovery_qos_defaults) {
        /**
         * Note: set_val_default doesn't overwrite an option if it was earlier
         * set at a config level greater than CONF_DEFAULT. It doesn't return
         * a status. With get_val(), the config subsystem is guaranteed to
         * either return the overridden value (if any) or the default value.
         */
        cct->_conf.set_val_default(opt.first, std::to_string(opt.second));
        auto opt_val = cct->_conf.get_val<uint64_t>(opt.first);
        dout(1) << __func__ << " "
                << opt.first << " set to " << opt_val
                << dendl;
        // 预约器采用配置系统最终读回的回填上限。
        if (opt.first == "osd_max_backfills") {
          service.local_reserver.set_max(opt_val);
          service.remote_reserver.set_max(opt_val);
        }
      }
    }
    return true;
  }
  return false;
}

// 时钟调度器负责控制后台工作速率，清零各介质额外的休眠间隔。
void OSD::maybe_override_sleep_options_for_qos()
{
  // Override options only if the scheduler enabled is mclock and the
  // underlying objectstore is supported by mclock
  if (op_queue_type_t::mClockScheduler == osd_op_queue_type()) {
    // Override the various sleep settings
    // Disable recovery sleep
    cct->_conf.set_val("osd_recovery_sleep", std::to_string(0));
    cct->_conf.set_val("osd_recovery_sleep_hdd", std::to_string(0));
    cct->_conf.set_val("osd_recovery_sleep_ssd", std::to_string(0));
    cct->_conf.set_val("osd_recovery_sleep_hybrid", std::to_string(0));

    // Disable recovery sleep for pg degraded
    // 降级恢复另有一组回退配置，也需一同清零。
    cct->_conf.set_val("osd_recovery_sleep_degraded", std::to_string(0));
    cct->_conf.set_val("osd_recovery_sleep_degraded_hdd", std::to_string(0));
    cct->_conf.set_val("osd_recovery_sleep_degraded_ssd", std::to_string(0));
    cct->_conf.set_val("osd_recovery_sleep_degraded_hybrid", std::to_string(0));

    // Disable delete sleep
    // 删除、快照裁剪及清理同样不再叠加固定延时。
    cct->_conf.set_val("osd_delete_sleep", std::to_string(0));
    cct->_conf.set_val("osd_delete_sleep_hdd", std::to_string(0));
    cct->_conf.set_val("osd_delete_sleep_ssd", std::to_string(0));
    cct->_conf.set_val("osd_delete_sleep_hybrid", std::to_string(0));

    // Disable snap trim sleep
    cct->_conf.set_val("osd_snap_trim_sleep", std::to_string(0));
    cct->_conf.set_val("osd_snap_trim_sleep_hdd", std::to_string(0));
    cct->_conf.set_val("osd_snap_trim_sleep_ssd", std::to_string(0));
    cct->_conf.set_val("osd_snap_trim_sleep_hybrid", std::to_string(0));

    // Disable scrub sleep
    cct->_conf.set_val("osd_scrub_sleep", std::to_string(0));
  }
}


/**
 * A context for receiving status from a background mon command to set
 * a config option and optionally apply the changes on each op shard.
 */
class MonCmdSetConfigOnFinish : public Context {
  OSD *osd;
  CephContext *cct;
  std::string key;
  std::string val;
public:
  explicit MonCmdSetConfigOnFinish(
    OSD *o,
    CephContext *cct,
    const std::string &k,
    const std::string &v) : osd(o), cct(cct), key(k), val(v) {}
  void finish(int r) override {
    if (r != 0) {
      // Fallback to setting the config within the in-memory "values" map.
      cct->_conf.set_val_default(key, val);
    }
    cct->_conf.apply_changes(nullptr);
  }
};

void OSD::mon_cmd_set_config(const std::string &key, const std::string &val)
{
  std::string cmd =
    "{"
      "\"prefix\": \"config set\", "
      "\"who\": \"osd." + std::to_string(whoami) + "\", "
      "\"name\": \"" + key + "\", "
      "\"value\": \"" + val + "\""
    "}";

  auto on_finish = new MonCmdSetConfigOnFinish(this, cct, key, val);
  dout(10) << __func__ << " Set " << key << " = " << val << dendl;
  monc->start_mon_command({std::move(cmd)}, {}, nullptr, nullptr, on_finish);
}

// 各分片构造时共用同一策略，因此可从零号分片查询实际队列类型。
op_queue_type_t OSD::osd_op_queue_type() const
{
  /**
   * All OSD shards employ the same scheduler type. Therefore, return
   * the scheduler type set on the OSD shard with lowest id(0).
   */
  ceph_assert(shards.size());
  return shards[0]->get_op_queue_type();
}

void OSD::update_log_config()
{
  auto parsed_options = clog->parse_client_options(cct);
  derr << "log_to_monitors " << parsed_options.log_to_monitors << dendl;
}

void OSD::check_config()
{
  // some sanity checks
  if (cct->_conf->osd_map_cache_size <= (int)cct->_conf->osd_pg_epoch_persisted_max_stale + 2) {
    clog->warn() << "osd_map_cache_size (" << cct->_conf->osd_map_cache_size << ")"
		 << " is not > osd_pg_epoch_persisted_max_stale ("
		 << cct->_conf->osd_pg_epoch_persisted_max_stale << ")";
  }
  if (cct->_conf->osd_object_clean_region_max_num_intervals < 0) {
    clog->warn() << "osd_object_clean_region_max_num_intervals ("
                 << cct->_conf->osd_object_clean_region_max_num_intervals
                << ") is < 0";
  }
}

// --------------------------------

// 等待内部对象客户端刷新地图，再读出它当前持有的版本。
epoch_t OSD::get_latest_osdmap()
{
  dout(10) << fmt::format("{} -- start", __func__) << dendl;

  boost::system::error_code ec;
  service.objecter->wait_for_latest_osdmap(ceph::async::use_blocked[ec]);
  // 等待错误保存在局部错误码中，本函数仍返回可读到的版本。
  const epoch_t epoch =
    service.objecter->with_osdmap(std::mem_fn(&OSDMap::get_epoch));

  dout(10) << fmt::format("{} -- finish (epoch {})", __func__, epoch) << dendl;
  return epoch;
}

// --------------------------------

void OSD::set_perf_queries(const ConfigPayload &config_payload) {
  const OSDConfigPayload &osd_config_payload = std::get<OSDConfigPayload>(config_payload);
  const std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> &queries = osd_config_payload.config;
  dout(10) << "setting " << queries.size() << " queries" << dendl;

  std::list<OSDPerfMetricQuery> supported_queries;
  for (auto &it : queries) {
    auto &query = it.first;
    if (!query.key_descriptor.empty()) {
      supported_queries.push_back(query);
    }
  }
  if (supported_queries.size() < queries.size()) {
    dout(1) << queries.size() - supported_queries.size()
            << " unsupported queries" << dendl;
  }
  {
    std::lock_guard locker{m_perf_queries_lock};
    m_perf_queries = supported_queries;
    m_perf_limits = queries;
  }
  std::vector<PGRef> pgs;
  _get_pgs(&pgs);
  for (auto& pg : pgs) {
    std::scoped_lock l{*pg};
    pg->set_dynamic_perf_stats_queries(supported_queries);
  }
}

MetricPayload OSD::get_perf_reports() {
  OSDMetricPayload payload;
  std::map<OSDPerfMetricQuery, OSDPerfMetricReport> &reports = payload.report;

  std::vector<PGRef> pgs;
  _get_pgs(&pgs);
  DynamicPerfStats dps;
  for (auto& pg : pgs) {
    // m_perf_queries can be modified only in set_perf_queries by mgr client
    // request, and it is protected by by mgr client's lock, which is held
    // when set_perf_queries/get_perf_reports are called, so we may not hold
    // m_perf_queries_lock here.
    DynamicPerfStats pg_dps(m_perf_queries);
    pg->lock();
    pg->get_dynamic_perf_stats(&pg_dps);
    pg->unlock();
    dps.merge(pg_dps);
  }
  dps.add_to_reports(m_perf_limits, &reports);
  dout(20) << "reports for " << reports.size() << " queries" << dendl;

  return payload;
}

// =============================================================

#undef dout_context
#define dout_context cct
#undef dout_prefix
#define dout_prefix *_dout << "osd." << osd->get_nodeid() << ":" << shard_id << "." << __func__ << " "

// 将 PG 与槽位双向绑定，同时纳入本分片的版本索引。
void OSDShard::_attach_pg(OSDShardPGSlot *slot, PG *pg)
{
  dout(10) << pg->pg_id << " " << pg << dendl;
  slot->pg = pg;
  pg->osd_shard = this;
  pg->pg_slot = slot;
  // 只在实际挂接 PG 时增加计数，空等待槽不计入。
  osd->inc_num_pgs();

  // 以 PG 自身已推进到的版本排序，供切图方查找最慢的 PG。
  slot->epoch = pg->get_osdmap_epoch();
  pg_slots_by_epoch.insert(*slot);
}

// 断开双向关联并移除版本索引，槽位本身仍可保留等待项。
void OSDShard::_detach_pg(OSDShardPGSlot *slot)
{
  dout(10) << slot->pg->pg_id << " " << slot->pg << dendl;
  // 先清除反向指针再释放槽位持有的 PG 引用。
  slot->pg->osd_shard = nullptr;
  slot->pg->pg_slot = nullptr;
  // 清空槽位的强引用后更新本机已挂接总数。
  slot->pg = nullptr;
  osd->dec_num_pgs();

  // 移除索引节点后把零留给空槽，零值不再参与最小版本比较。
  pg_slots_by_epoch.erase(pg_slots_by_epoch.iterator_to(*slot));
  slot->epoch = 0;
  // 移走最慢的 PG 也可能满足版本屏障，通知等待方重新取最小值。
  if (waiting_for_min_pg_epoch) {
    min_pg_epoch_cond.notify_all();
  }
}

// 在分片锁内调整有序索引，避免读者看到更新到一半的排序键。
void OSDShard::update_pg_epoch(OSDShardPGSlot *slot, epoch_t e)
{
  std::lock_guard l(shard_lock);
  dout(30) << "min was " << pg_slots_by_epoch.begin()->epoch
	   << " on " << pg_slots_by_epoch.begin()->pg->pg_id << dendl;
  // 必须先摘除节点再改版本，最后按新键插回。
  pg_slots_by_epoch.erase(pg_slots_by_epoch.iterator_to(*slot));
  dout(20) << slot->pg->pg_id << " " << slot->epoch << " -> " << e << dendl;
  slot->epoch = e;
  pg_slots_by_epoch.insert(*slot);
  dout(30) << "min is now " << pg_slots_by_epoch.begin()->epoch
	   << " on " << pg_slots_by_epoch.begin()->pg->pg_id << dendl;
  // 各等待者目标可能不同，统一唤醒后各自重查。
  if (waiting_for_min_pg_epoch) {
    min_pg_epoch_cond.notify_all();
  }
}

// 在同一把分片锁下读取最小版本，零表示没有挂接的 PG。
epoch_t OSDShard::get_min_pg_epoch()
{
  std::lock_guard l(shard_lock);
  auto p = pg_slots_by_epoch.begin();
  if (p == pg_slots_by_epoch.end()) {
    return 0;
  }
  return p->epoch;
}

// 等待本分片所有已挂接的 PG 至少推进到指定版本。
void OSDShard::wait_min_pg_epoch(epoch_t need)
{
  // 在分片锁内登记并检查条件，避免检查后睡眠前错过版本变化。
  std::unique_lock l{shard_lock};
  // 在锁内登记等待者，使更新和摘除路径知道是否需要通知。
  ++waiting_for_min_pg_epoch;
  // 睡眠时释放分片锁，醒后重新持锁检查最慢的 PG。
  min_pg_epoch_cond.wait(l, [need, this] {
    // 空分片没有需要继续追图的 PG。
    if (pg_slots_by_epoch.empty()) {
      return true;
    // 索引首项已达标就意味着其余已挂接 PG 也不落后于目标。
    } else if (pg_slots_by_epoch.begin()->epoch >= need) {
      return true;
    } else {
      dout(10) << need << " waiting on "
	       << pg_slots_by_epoch.begin()->epoch << dendl;
      return false;
    }
  });
  // 退出屏障后撤销本线程的等待计数。
  --waiting_for_min_pg_epoch;
}

// 取所有槽位等待的最高对等事件版本，普通请求不参与这个上界。
epoch_t OSDShard::get_max_waiting_epoch()
{
  std::lock_guard l(shard_lock);
  epoch_t r = 0;
  // 每个槽位的版本桶已有序，只需查看最后一桶。
  for (auto& i : pg_slots) {
    if (!i.second->waiting_peering.empty()) {
      r = std::max(r, i.second->waiting_peering.rbegin()->first);
    }
  }
  return r;
}

// 发布分片新图，重排可重试的事件并汇总被丢弃工作的恢复配额。
void OSDShard::consume_map(
  const OSDMapRef& new_osdmap,
  unsigned *pushes_to_free)
{
  // 分片锁覆盖换图和槽位扫描，工作线程不能在两者之间取走等待项。
  std::lock_guard l(shard_lock);
  OSDMapRef old_osdmap;
  {
    // 另用地图锁与只读取分片地图的线程同步引用替换。
    std::lock_guard l(osdmap_lock);
    // 将旧引用移到锁外的局部变量，替换分片地图时不在地图锁内释放旧图。
    old_osdmap = std::move(shard_osdmap);
    shard_osdmap = new_osdmap;
  }
  dout(10) << new_osdmap->get_epoch()
           << " (was " << (old_osdmap ? old_osdmap->get_epoch() : 0) << ")"
	   << dendl;
  int queued = 0;

  // check slots
  auto p = pg_slots.begin();
  // 遍历时可能删除空槽，删除分支用返回的迭代器继续。
  while (p != pg_slots.end()) {
    OSDShardPGSlot *slot = p->second.get();
    const spg_t& pgid = p->first;
    dout(20) << __func__ << " " << pgid << dendl;
    // 分裂子项由父 PG 完成分裂后登记，此处不能提前清空占位。
    if (!slot->waiting_for_split.empty()) {
      dout(20) << __func__ << "  " << pgid
	       << " waiting for split " << slot->waiting_for_split << dendl;
      ++p;
      continue;
    }
    // 合并目标版本尚未到达时也保留槽位。
    if (slot->waiting_for_merge_epoch > new_osdmap->get_epoch()) {
      dout(20) << __func__ << "  " << pgid
	       << " waiting for merge by epoch " << slot->waiting_for_merge_epoch
	       << dendl;
      ++p;
      continue;
    }
    // 只要有对等事件就跳过下方普通项清理，即使最早的事件还在等图。
    if (!slot->waiting_peering.empty()) {
      epoch_t first = slot->waiting_peering.begin()->first;
      // 最早一桶到期就重排整个槽位，较新的事件出队后可再次等待。
      if (first <= new_osdmap->get_epoch()) {
	dout(20) << __func__ << "  " << pgid
		 << " pending_peering first epoch " << first
		 << " <= " << new_osdmap->get_epoch() << ", requeueing" << dendl;
	// 唤醒会把同槽普通项和已取出项也送回调度器，实际执行前还需复查。
	queued += _wake_pg_slot(pgid, slot);
      }
      ++p;
      continue;
    }
    if (!slot->waiting.empty()) {
      // 本机仍在 up 或 acting 中时保留普通项，等建 PG 或分裂完成等路径唤醒槽位。
      if (new_osdmap->is_up_acting_osd_shard(pgid, osd->get_nodeid())) {
	dout(20) << __func__ << "  " << pgid << " maps to us, keeping"
		 << dendl;
	++p;
	continue;
      }
      // 已不归本机时只丢弃队首起版本不超过新图的连续区间。
      while (!slot->waiting.empty() &&
	     slot->waiting.front().get_map_epoch() <= new_osdmap->get_epoch()) {
	auto& qi = slot->waiting.front();
	dout(20) << __func__ << "  " << pgid
		 << " waiting item " << qi
		 << " epoch " << qi.get_map_epoch()
		 << " <= " << new_osdmap->get_epoch()
		 << ", "
		 << (qi.get_map_epoch() < new_osdmap->get_epoch() ? "stale" :
		     "misdirected")
		 << ", dropping" << dendl;
        // 销毁工作项前累计预留推送数，由外层退出分片锁后统一归还。
        *pushes_to_free += qi.get_reserved_pushes();
	// 配额已经转入外层统计，此时移除队首并释放其中持有的请求。
	slot->waiting.pop_front();
      }
    }
    // 没有等待请求、占用线程、待分裂版本及 PG 时才回收该槽。
    if (slot->waiting.empty() &&
	slot->num_running == 0 &&
	slot->waiting_for_split.empty() &&
	!slot->pg) {
      dout(20) << __func__ << "  " << pgid << " empty, pruning" << dendl;
      p = pg_slots.erase(p);
      continue;
    }

    ++p;
  }
  // 有重排工作才通知，单项唤醒一个线程，多项允许并发竞争。
  if (queued) {
    std::lock_guard l{sdata_wait_lock};
    if (queued == 1)
      sdata_cond.notify_one();
    else
      sdata_cond.notify_all();
  }
}

// 将槽内工作移回调度器前端，返回移交数量供调用方决定如何通知。
int OSDShard::_wake_pg_slot(
  spg_t pgid,
  OSDShardPGSlot *slot)
{
  int count = 0;
  dout(20) << __func__ << " " << pgid
	   << " to_process " << slot->to_process
	   << " waiting " << slot->waiting
	   << " waiting_peering " << slot->waiting_peering << dendl;
  // 先逆序前插已出调度器但还没拿到 PG 锁的工作。
  for (auto i = slot->to_process.rbegin();
       i != slot->to_process.rend();
       ++i) {
    scheduler->enqueue_front(std::move(*i));
    count++;
  }
  // 调度器已接管原待取项，清空留下的已移动元素。
  slot->to_process.clear();
  // 再逆序前插普通等待项，使它们在同一调度子队列中排在刚取出的工作之前。
  for (auto i = slot->waiting.rbegin();
       i != slot->waiting.rend();
       ++i) {
    scheduler->enqueue_front(std::move(*i));
    count++;
  }
  slot->waiting.clear();
  // 从高版本到低版本逐桶前插对等事件，未到期的桶也会移出，出队时再检查。
  for (auto i = slot->waiting_peering.rbegin();
       i != slot->waiting_peering.rend();
       ++i) {
    // this is overkill; we requeue everything, even if some of these
    // items are waiting for maps we don't have yet.  FIXME, maybe,
    // someday, if we decide this inefficiency matters
    // 同版对等事件使用相同的优先级和所有者，逆序前插可恢复桶内次序。
    for (auto j = i->second.rbegin(); j != i->second.rend(); ++j) {
      scheduler->enqueue_front(std::move(*j));
      count++;
    }
  }
  // 各版本桶都已迁出，后续仍缺图的事件将重新建桶。
  slot->waiting_peering.clear();
  // 即使槽中又出现新工作，旧线程也能凭序号变化识别这次重排。
  ++slot->requeue_seq;
  return count;
}

// 对照分片旧图和目标图，为本地槽位收集跨版本的分裂与合并。
void OSDShard::identify_splits_and_merges(
  const OSDMapRef& as_of_osdmap,
  set<pair<spg_t,epoch_t>> *split_pgs,
  set<pair<spg_t,epoch_t>> *merge_pgs)
{
  std::lock_guard l(shard_lock);
  dout(20) << __func__ << " " << pg_slots.size() << " slots" << dendl;
  // 首次安装地图时还没有可供比较的旧布局。
  if (shard_osdmap) {
    for (auto& i : pg_slots) {
      dout(20) << __func__ << " slot pgid:" << i.first << "slot:" << i.second.get() << dendl;
      const spg_t& pgid = i.first;
      auto *slot = i.second.get();
      // 已挂接的 PG 既可能分出子项，也可能参与合并。
      if (slot->pg) {
	osd->service.identify_splits_and_merges(
	  shard_osdmap, as_of_osdmap, pgid,
	  split_pgs, merge_pgs);
      // 尚未创建的分裂子项也可能再次分裂，只追踪其后代。
      } else if (!slot->waiting_for_split.empty()) {
	osd->service.identify_splits_and_merges(
	  shard_osdmap, as_of_osdmap, pgid,
	  split_pgs, nullptr);
      } else {
	dout(20) << __func__ << " slot " << pgid
		 << " has no pg and waiting_for_split " << dendl;
      }
    }
  }
  dout(20) << __func__ << " " << split_pgs->size() << " splits, "
	   << merge_pgs->size() << " merges" << dendl;
}

// 在本分片登记分裂依赖，并处理准备期间地图已推进的情况。
void OSDShard::prime_splits(const OSDMapRef& as_of_osdmap,
			    set<pair<spg_t,epoch_t>> *pgids)
{
  std::lock_guard l(shard_lock);
  // 先从共享集合取走归本分片的条目。
  _prime_splits(pgids);
  // 本地地图更晚时还要从剩余条目推算后续分裂。
  if (shard_osdmap->get_epoch() > as_of_osdmap->get_epoch()) {
    set<pair<spg_t,epoch_t>> newer_children;
    for (auto i : *pgids) {
      osd->service.identify_splits_and_merges(
	as_of_osdmap, shard_osdmap, i.first,
	&newer_children, nullptr);
    }
    newer_children.insert(pgids->begin(), pgids->end());
    dout(10) << "as_of_osdmap " << as_of_osdmap->get_epoch() << " < shard "
	     << shard_osdmap->get_epoch() << ", new children " << newer_children
	     << dendl;
    // 只在当前锁保护的分片内补登记这些子项。
    _prime_splits(&newer_children);
    // note: we don't care what is left over here for other shards.
    // if this shard is ahead of us and one isn't, e.g., one thread is
    // calling into prime_splits via _process (due to a newly created
    // pg) and this shard has a newer map due to a racing consume_map,
    // then any grandchildren left here will be identified (or were
    // identified) when the slower shard's osdmap is advanced.
    // _prime_splits() will tolerate the case where the pgid is
    // already primed.
  }
}

// 从候选集合中消费哈希到本分片的子项，保留其余项给其他分片。
void OSDShard::_prime_splits(set<pair<spg_t,epoch_t>> *pgids)
{
  dout(10) << *pgids << dendl;
  auto p = pgids->begin();
  while (p != pgids->end()) {
    unsigned shard_index = p->first.hash_to_shard(osd->num_shards);
    if (shard_index == shard_id) {
      // 首次遇到子项时创建空槽，已有槽则保留原来的等待工作。
      auto r = pg_slots.emplace(p->first, nullptr);
      if (r.second) {
	dout(10) << "priming slot " << p->first << " e" << p->second << dendl;
	r.first->second = make_unique<OSDShardPGSlot>();
	r.first->second->waiting_for_split.insert(p->second);
      } else {
	auto q = r.first;
	ceph_assert(q != pg_slots.end());
	dout(10) << "priming (existing) slot " << p->first << " e" << p->second
		 << dendl;
	// 同一标识可能对应多次分裂，用版本集合分别跟踪。
	q->second->waiting_for_split.insert(p->second);
      }
      p = pgids->erase(p);
    } else {
      ++p;
    }
  }
}

// 在合并发生前准备参与的槽位，必要时补建缺失的 PG。
void OSDShard::prime_merges(const OSDMapRef& as_of_osdmap,
			    set<pair<spg_t,epoch_t>> *merge_pgs)
{
  std::lock_guard l(shard_lock);
  dout(20) << __func__ << " checking shard " << shard_id
	   << " for remaining merge pgs " << merge_pgs << dendl;
  auto p = merge_pgs->begin();
  while (p != merge_pgs->end()) {
    spg_t pgid = p->first;
    epoch_t epoch = p->second;
    unsigned shard_index = pgid.hash_to_shard(osd->num_shards);
    // 其他分片负责的条目留在集合中继续传递。
    if (shard_index != shard_id) {
      ++p;
      continue;
    }
    OSDShardPGSlot *slot;
    auto r = pg_slots.emplace(pgid, nullptr);
    if (r.second) {
      r.first->second = make_unique<OSDShardPGSlot>();
    }
    slot = r.first->second.get();
    // 已挂接的 PG 可直接参与，较早的分裂也可能负责创建它。
    if (slot->pg) {
      // already have pg
      dout(20) << __func__ << "  have merge participant pg " << pgid
	       << " " << slot->pg << dendl;
    // 若分裂先于合并发生，则等父项建立真实子项，避免重复创建。
    } else if (!slot->waiting_for_split.empty() &&
	       *slot->waiting_for_split.begin() < epoch) {
      dout(20) << __func__ << "  pending split on merge participant pg " << pgid
	       << " " << slot->waiting_for_split << dendl;
    } else {
      dout(20) << __func__ << "  creating empty merge participant " << pgid
	       << " for merge in " << epoch << dendl;
      // leave history zeroed; PG::merge_from() will fill it in.
      // 两种来源都没有时以合并前一版构造占位 PG。
      pg_history_t history;
      PGCreateInfo cinfo(pgid, epoch - 1,
			 history, PastIntervals(), false);
      PGRef pg = osd->handle_pg_create_info(shard_osdmap, &cinfo);
      // 挂接后先重排旧工作，再释放创建路径交付的 PG 锁。
      _attach_pg(r.first->second.get(), pg.get());
      _wake_pg_slot(pgid, slot);
      pg->unlock();
    }
    // mark slot for merge
    dout(20) << __func__ << "  marking merge participant " << pgid << dendl;
    // 记录合并版本，避免此前的地图扫描过早回收槽位。
    slot->waiting_for_merge_epoch = epoch;
    p = merge_pgs->erase(p);
  }
}

// 将分裂产生的子 PG 交给预留槽位，并触发它继续追图。
void OSDShard::register_and_wake_split_child(PG *pg)
{
  dout(15) <<  __func__ << ": " << pg << " #:" << pg_slots.size() << dendl;
  epoch_t epoch;
  {
    std::lock_guard l(shard_lock);
    dout(10) << __func__ << ": " << pg->pg_id << " " << pg << dendl;
    // 父 PG 完成分裂前必须已经为这个子项建好空槽。
    auto p = pg_slots.find(pg->pg_id);
    ceph_assert(p != pg_slots.end());
    auto *slot = p->second.get();
    dout(20) << __func__ << ": " << pg->pg_id << " waiting_for_split "
	     << slot->waiting_for_split << dendl;
    ceph_assert(!slot->pg);
    ceph_assert(!slot->waiting_for_split.empty());
    _attach_pg(slot, pg);

    // 只消去本次创建对应的版本，其他分裂依赖仍然有效。
    epoch = pg->get_osdmap_epoch();
    ceph_assert(slot->waiting_for_split.count(epoch));
    slot->waiting_for_split.erase(epoch);
    // 所有待分裂版本都已处理才重排槽内请求。
    if (slot->waiting_for_split.empty()) {
      _wake_pg_slot(pg->pg_id, slot);
    } else {
      dout(10) << __func__ << " still waiting for split on "
	       << slot->waiting_for_split << dendl;
    }
  }

  // kick child to ensure it pulls up to the latest osdmap
  // 退出分片锁后投递空事件，即使没有客户端请求也会推进子 PG。
  osd->enqueue_peering_evt(
    pg->pg_id,
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
	epoch,
	epoch,
	NullEvt())));

  // 通知等待该分片工作的线程重新取项。
  std::lock_guard l{sdata_wait_lock};
  sdata_cond.notify_one();
}

// 父项取消分裂时，撤销旧布局下属于它的子槽。
void OSDShard::unprime_split_children(spg_t parent, unsigned old_pg_num)
{
  std::lock_guard l(shard_lock);
  vector<spg_t> to_delete;
  for (auto& i : pg_slots) {
    // 按旧 PG 数回溯祖先并排除父项自身。
    if (i.first != parent &&
	i.first.get_ancestor(old_pg_num) == parent) {
      dout(10) << __func__ << " parent " << parent << " clearing " << i.first
	       << dendl;
      // 先移出槽内工作供重新判断归属，再记录待删键。
      _wake_pg_slot(i.first, i.second.get());
      to_delete.push_back(i.first);
    }
  }
  // 扫描结束后统一删槽，避免遍历期间破坏迭代器。
  for (auto pgid : to_delete) {
    pg_slots.erase(pgid);
  }
}

// 返回这个分片实际创建的调度策略。
op_queue_type_t OSDShard::get_op_queue_type() const
{
  return scheduler->get_type();
}

// 每个分片独立维护调度器、地图、等待条件和纠删码缓存。
OSDShard::OSDShard(
  int id,
  CephContext *cct,
  OSD *osd,
  op_queue_type_t osd_op_queue,
  unsigned osd_op_queue_cut_off)
  : shard_id(id),
    cct(cct),
    osd(osd),
    shard_name(string("OSDShard.") + stringify(id)),
    sdata_wait_lock_name(shard_name + "::sdata_wait_lock"),
    // 休眠通知与地图引用分别加锁，槽位和调度器共用分片锁。
    sdata_wait_lock{make_mutex(sdata_wait_lock_name)},
    osdmap_lock{make_mutex(shard_name + "::osdmap_lock")},
    shard_lock_name(shard_name + "::shard_lock"),
    shard_lock{make_mutex(shard_lock_name)},
    // 工厂对 FileStore 强制使用加权优先队列，其他后端按选定策略创建 WPQ 或 mClock。
    scheduler(ceph::osd::scheduler::make_scheduler(
      cct, osd->whoami, osd->num_shards, id, osd->store->is_rotational(),
      osd->store->get_type(), osd_op_queue, osd_op_queue_cut_off)),
    // 提交回调和新工作共用唤醒条件，空闲线程也能及时处理回调。
    context_queue(sdata_wait_lock, sdata_cond),
    ec_extent_cache_lru(cct->_conf.get_val<uint64_t>(
      "ec_extent_cache_size"))
{
  dout(0) << "using op scheduler " << *scheduler << dendl;
}


// =============================================================

#undef dout_context
#define dout_context osd->cct
#undef dout_prefix
#define dout_prefix *_dout << "osd." << osd->whoami << " op_wq "

// 转移暂时无法执行的工作，等待期间不占用工作线程。
void OSD::ShardedOpWQ::_add_slot_waiter(
  spg_t pgid,
  OSDShardPGSlot *slot,
  OpSchedulerItem&& qi)
{
  // 对等事件按发送版本分桶，使换图时能单独检查最低版本。
  if (qi.is_peering()) {
    dout(20) << __func__ << " " << pgid
	     << " peering, item epoch is "
	     << qi.get_map_epoch()
	     << ", will wait on " << qi << dendl;
    // 同版事件按到达次序追加，换图时只需读最小版本桶判断能否唤醒。
    slot->waiting_peering[qi.get_map_epoch()].push_back(std::move(qi));
  } else {
    dout(20) << __func__ << " " << pgid
	     << " item epoch is "
	     << qi.get_map_epoch()
	     << ", will wait on " << qi << dendl;
    // 普通项按进入等待队列的顺序保存，清理时从队首判断。
    slot->waiting.push_back(std::move(qi));
  }
}

#undef dout_prefix
#define dout_prefix *_dout << "osd." << osd->whoami << " op_wq(" << shard_index << ") "

// 从分片调度器领取工作，按槽位顺序取得 PG 后再执行。
void OSD::ShardedOpWQ::_process(uint32_t thread_index, uint32_t shard_index, heartbeat_handle_d *hb)
{
  auto& sdata = osd->shards[shard_index];
  ceph_assert(sdata);

  // If all threads of shards do oncommits, there is a out-of-order
  // problem.  So we choose the thread which has the smallest
  // thread_index(thread_index < num_shards) of shard to do oncommit
  // callback.
  // 每个分片只让编号最小的工作线程处理提交回调，避免多个线程交错执行同一分片的回调。
  bool is_smallest_thread_index = thread_index < osd->num_shards;

  // peek at spg_t
  // 分片锁保护调度器和槽位，睡眠前还要与通知方同步。
  sdata->shard_lock.lock();
  if (sdata->scheduler->empty() &&
      (!is_smallest_thread_index || sdata->context_queue.empty())) {
    std::unique_lock wait_lock{sdata->sdata_wait_lock};
    // 拿到等待锁后复查回调队列，覆盖首次判空以来的提交。
    if (is_smallest_thread_index && !sdata->context_queue.empty()) {
      // we raced with a context_queue addition, don't wait
      wait_lock.unlock();
    // 只有尚未要求工作线程退出等待时，才允许在空队列上睡眠。
    } else if (!sdata->stop_waiting) {
      dout(20) << __func__ << " empty q, waiting" << dendl;
      // 空闲睡眠不计入执行超时，放开分片锁让生产者入队。
      osd->cct->get_heartbeat_map()->clear_timeout(hb);
      sdata->shard_lock.unlock();
      // 条件等待原子释放等待锁，醒后先放开它再重新取得分片锁。
      sdata->sdata_cond.wait(wait_lock);
      wait_lock.unlock();
      sdata->shard_lock.lock();
      // 其他线程可能先取走工作，醒来仍为空就结束本轮。
      if (sdata->scheduler->empty() &&
         !(is_smallest_thread_index && !sdata->context_queue.empty())) {
	sdata->shard_lock.unlock();
	return;
      }
      // found a work item; reapply default wq timeouts
      // 真正开始处理前恢复工作线程的超时监控。
      osd->cct->get_heartbeat_map()->reset_timeout(hb,
        timeout_interval.load(), suicide_interval.load());
    } else {
      dout(20) << __func__ << " need return immediately" << dendl;
      // 排空流程已要求线程返回，依次放开等待锁和分片锁。
      wait_lock.unlock();
      sdata->shard_lock.unlock();
      return;
    }
  }

  list<Context *> oncommits;
  // 指定线程接管这批回调，列表虽名为 oncommits，也可能含 BlueStore 的异步应用回调。
  if (is_smallest_thread_index) {
    sdata->context_queue.move_to(oncommits);
  }

  WorkItem work_item;
  // 调度器也可返回下次可执行时间，因此要循环到取得实际工作。
  while (!std::get_if<OpSchedulerItem>(&work_item)) {
    if (sdata->scheduler->empty()) {
      // 停机时销毁尚未执行的回调，避免将丢弃误报为成功。
      if (osd->is_stopping()) {
        sdata->shard_lock.unlock();
        for (auto c : oncommits) {
          dout(10) << __func__ << " discarding in-flight oncommit " << c << dendl;
          delete c;
        }
        return;    // OSD shutdown, discard.
      }
      // 没有调度项也要在锁外完成已取出的回调。
      sdata->shard_lock.unlock();
      // 这些回调由指定线程以成功状态完成，回调执行期间允许再次排队。
      handle_oncommits(oncommits);
      return;
    }

    // 分片锁内取出一个调度结果，可能是工作项，也可能是下一次可运行的时刻。
    work_item = sdata->scheduler->dequeue();
    // 取项期间若进入停机，释放锁并放弃本批工作和回调。
    if (osd->is_stopping()) {
      sdata->shard_lock.unlock();
      for (auto c : oncommits) {
        dout(10) << __func__ << " discarding in-flight oncommit " << c << dendl;
        delete c;
      }
      return;    // OSD shutdown, discard.
    }

    // If the work item is scheduled in the future, wait until
    // the time returned in the dequeue response before retrying.
    // mClock 可返回下次尝试的绝对时刻，工作仍归调度器，醒来后需重新出队。
    if (auto when_ready = std::get_if<double>(&work_item)) {
      // 指定线程先在锁外完成手中已有的回调，避免它们跟着限速工作睡眠。
      if (is_smallest_thread_index) {
        sdata->shard_lock.unlock();
        handle_oncommits(oncommits);
        sdata->shard_lock.lock();
      }
      std::unique_lock wait_lock{sdata->sdata_wait_lock};
      // 把秒表示的绝对时刻转为实时时钟的等待截止点。
      auto future_time = ceph::real_clock::from_double(*when_ready);
      dout(10) << __func__ << " dequeue future request at " << future_time << dendl;
      // Disable heartbeat timeout until we find a non-future work item to process.
      // 限速等待期间暂停执行超时计时，避免把主动休眠判成线程卡死。
      osd->cct->get_heartbeat_map()->clear_timeout(hb);
      sdata->shard_lock.unlock();
      // 在等待锁内登记定时等待者，使新入队工作可以提前唤醒它。
      ++sdata->waiting_threads;
      // 截止时刻到达或新工作发来通知都可结束等待，醒后重新参与调度。
      sdata->sdata_cond.wait_until(wait_lock, future_time);
      --sdata->waiting_threads;
      // 唤醒后按原顺序重新加锁，再交由调度器判断能否出队。
      wait_lock.unlock();
      sdata->shard_lock.lock();
      // Reapply default wq timeouts
      osd->cct->get_heartbeat_map()->reset_timeout(hb,
        timeout_interval.load(), suicide_interval.load());
      // Populate the oncommits list if there were any additions
      // to the context_queue while we were waiting
      // 补取定时等待期间到达的回调。
      if (is_smallest_thread_index) {
        sdata->context_queue.move_to(oncommits);
      }
    }
  } // while

  // Access the stored item
  auto item = std::move(std::get<OpSchedulerItem>(work_item));
  // 进入槽位前最后检查停机状态，避免留下无人执行的槽内工作。
  if (osd->is_stopping()) {
    sdata->shard_lock.unlock();
    for (auto c : oncommits) {
      dout(10) << __func__ << " discarding in-flight oncommit " << c << dendl;
      delete c;
    }
    return;    // OSD shutdown, discard.
  }

  // 用工作项的排序键找槽，同一目标的多个线程在这里汇合。
  const auto token = item.get_ordering_token();
  auto r = sdata->pg_slots.emplace(token, nullptr);
  // 槽位可以早于实际 PG 出现，首次收到工作只创建空槽。
  if (r.second) {
    r.first->second = make_unique<OSDShardPGSlot>();
  }
  OSDShardPGSlot *slot = r.first->second.get();
  dout(20) << __func__ << " " << token
	   << (r.second ? " (new)" : "")
	   << " to_process " << slot->to_process
	   << " waiting " << slot->waiting
	   << " waiting_peering " << slot->waiting_peering
	   << dendl;
  // 先按出队次序排入槽尾，随后竞争 PG 锁的线程不再独占该项。
  slot->to_process.push_back(std::move(item));
  dout(20) << __func__ << " " << slot->to_process.back()
	   << " queued" << dendl;

 retry_pg:
  // 持有 PG 强引用跨越解锁窗口，重试时重新读取当前绑定。
  PGRef pg = slot->pg;

  // lock pg (if we have it)
  // 只有绑定了 PG 才需要跨越取锁窗口，空槽直接进入归属判断。
  if (pg) {
    // note the requeue seq now...
    // 记住重排代次并计入正在取锁的线程，防止常规清理误删槽位。
    uint64_t requeue_seq = slot->requeue_seq;
    ++slot->num_running;

    // 放开分片锁再阻塞于 PG 锁，让持有 PG 锁的线程也能更新分片。
    sdata->shard_lock.unlock();
    osd->service.maybe_inject_dispatch_delay();
    // 当前线程已不持有分片锁，其他线程可继续出队或重排该槽。
    pg->lock();
    osd->service.maybe_inject_dispatch_delay();
    // 取得 PG 锁后重新锁住分片，之前的槽位和排队状态都需复查。
    sdata->shard_lock.lock();

    // 槽可能在解锁期间被撤销，必须按键重新查找。
    auto q = sdata->pg_slots.find(token);
    if (q == sdata->pg_slots.end()) {
      // this can happen if we race with pg removal.
      dout(20) << __func__ << " slot " << token << " no longer there" << dendl;
      // 找不到槽就放掉两把锁，仍要完成本线程带出的提交回调。
      pg->unlock();
      sdata->shard_lock.unlock();
      handle_oncommits(oncommits);
      return;
    }
    slot = q->second.get();
    // 结束取锁窗口，后续检查都在分片锁内完成。
    --slot->num_running;

    // 取锁期间槽内工作可能已被整体移回调度器，此时放锁并处理回调。
    if (slot->to_process.empty()) {
      // raced with _wake_pg_slot or consume_map
      dout(20) << __func__ << " " << token
	       << " nothing queued" << dendl;
      pg->unlock();
      sdata->shard_lock.unlock();
      handle_oncommits(oncommits);
      return;
    }
    // 重排后即使队列非空也属于新一轮，旧线程不得取走新队首。
    if (requeue_seq != slot->requeue_seq) {
      dout(20) << __func__ << " " << token
	       << " requeue_seq " << slot->requeue_seq << " > our "
	       << requeue_seq << ", we raced with _wake_pg_slot"
	       << dendl;
      pg->unlock();
      sdata->shard_lock.unlock();
      handle_oncommits(oncommits);
      return;
    }
    // 若槽已改绑则只释放旧 PG 锁，在分片锁内重新选择 PG。
    if (slot->pg != pg) {
      // this can happen if we race with pg removal.
      dout(20) << __func__ << " slot " << token << " no longer attached to "
	       << pg << dendl;
      // 已锁住的是旧实例，先释放它再回到槽位重新取引用。
      pg->unlock();
      goto retry_pg;
    }
  }

  dout(20) << __func__ << " " << token
	   << " to_process " << slot->to_process
	   << " waiting " << slot->waiting
	   << " waiting_peering " << slot->waiting_peering << dendl;

  ThreadPool::TPHandle tp_handle(osd->cct, hb, timeout_interval.load(),
				 suicide_interval.load(), &osd->osd_op_tp);

  // take next item
  // 取当前队首而非本线程最初领到的项，避免取锁次序颠倒请求。
  auto qi = std::move(slot->to_process.front());
  // 队首已由局部工作项接管，后续挂起时再移动到对应的等待队列。
  slot->to_process.pop_front();
  dout(20) << __func__ << " " << qi << " pg " << pg << dendl;
  set<pair<spg_t,epoch_t>> new_children;
  OSDMapRef osdmap;

  // 缺少 PG 时按分片地图决定等待、创建、直接答复或丢弃。
  while (!pg) {
    // should this pg shard exist on this osd in this (or a later) epoch?
    osdmap = sdata->shard_osdmap;
    // 只有工作项明确携带创建信息时才有机会补建缺失的 PG。
    const PGCreateInfo *create_info = qi.creates_pg();
    // 分裂占位优先于普通创建，必须等父 PG 交付子项。
    if (!slot->waiting_for_split.empty()) {
      dout(20) << __func__ << " " << token
	       << " splitting " << slot->waiting_for_split << dendl;
      _add_slot_waiter(token, slot, std::move(qi));
    // 地图比工作项旧时还不能据此否定本机归属。
    } else if (qi.get_map_epoch() > osdmap->get_epoch()) {
      dout(20) << __func__ << " " << token
	       << " map " << qi.get_map_epoch() << " > "
	       << osdmap->get_epoch() << dendl;
      _add_slot_waiter(token, slot, std::move(qi));
    } else if (qi.is_peering()) {
      // 无需 PG 的查询在分片锁内运行，由槽位顺序代替 PG 锁。
      if (!qi.peering_requires_pg()) {
	// for pg-less events, we run them under the ordering lock, since
	// we don't have the pg lock to keep them ordered.
	qi.run(osd, sdata, pg, tp_handle);
      // 需要 PG 的事件仅在本机属于该分片的 up 或 acting 集合时考虑创建。
      } else if (osdmap->is_up_acting_osd_shard(token, osd->whoami)) {
	// 没有创建信息的对等事件在此丢弃，不能靠普通通知臆造 PG 历史。
	if (create_info) {
	  // 监视器发来的创建要求本机仍是实际主副本。
	  if (create_info->by_mon &&
	      osdmap->get_pg_acting_primary(token.pgid) != osd->whoami) {
	    dout(20) << __func__ << " " << token
		     << " no pg, no longer primary, ignoring mon create on "
		     << qi << dendl;
	  } else {
	    dout(20) << __func__ << " " << token
		     << " no pg, should create on " << qi << dendl;
	    // 池已删除或不再接受监视器创建时可返回空，成功则带回已锁定的 PG。
	    pg = osd->handle_pg_create_info(osdmap, create_info);
	    // 若因数量上限返回空，只保留延期记录，原创建事件不会留在槽内重试。
	    if (pg) {
	      // we created the pg! drop out and continue "normally"!
	      // 先绑定新 PG 再重排旧等待项，使下一位线程能找到它。
	      sdata->_attach_pg(slot, pg.get());
	      sdata->_wake_pg_slot(token, slot);

	      // identify split children between create epoch and shard epoch.
	      // 从创建版本追到分片当前图，先在已有锁内登记本分片子项。
	      osd->service.identify_splits_and_merges(
		pg->get_osdmap(), osdmap, pg->pg_id, &new_children, nullptr);
	      // 先消费属于本分片的子项，剩余集合留给放锁后的跨分片登记。
	      sdata->_prime_splits(&new_children);
	      // distribute remaining split children to other shards below!
	      // 保留当前创建事件继续执行，其他等待项已由调度器接管。
	      break;
	    }
	    dout(20) << __func__ << " ignored create on " << qi << dendl;
	  }
	} else {
	  dout(20) << __func__ << " " << token
		   << " no pg, peering, !create, discarding " << qi << dendl;
	}
      } else {
	dout(20) << __func__ << " " << token
		 << " no pg, peering, doesn't map here e" << osdmap->get_epoch()
		 << ", discarding " << qi
		 << dendl;
      }
    // 普通工作不能自行创建 PG，归属正确时挂起等待创建事件。
    } else if (osdmap->is_up_acting_osd_shard(token, osd->whoami)) {
      dout(20) << __func__ << " " << token
	       << " no pg, should exist e" << osdmap->get_epoch()
	       << ", will wait on " << qi << dendl;
      _add_slot_waiter(token, slot, std::move(qi));
    } else {
      dout(20) << __func__ << " " << token
	       << " no pg, shouldn't exist e" << osdmap->get_epoch()
	       << ", dropping " << qi << dendl;
      // share map with client?
      // 已不归本机的请求可向发送者补图，随后放弃本次工作。
      if (std::optional<OpRequestRef> _op = qi.maybe_get_op()) {
	osd->service.maybe_share_map((*_op)->get_req()->get_connection().get(),
				     sdata->shard_osdmap,
				     (*_op)->sent_epoch);
      }
      // 丢弃恢复项前取出预留数量，解开分片锁后再归还以免重入调度。
      unsigned pushes_to_free = qi.get_reserved_pushes();
      // 没有配额的丢弃项直接走下方公共收尾，有配额的先解锁再触发恢复调度。
      if (pushes_to_free > 0) {
	sdata->shard_lock.unlock();
	osd->service.release_reserved_pushes(pushes_to_free);
	handle_oncommits(oncommits);
	return;
      }
    }
    // 未创建 PG 的其他分支到此结束，锁外完成已接收的回调。
    sdata->shard_lock.unlock();
    handle_oncommits(oncommits);
    return;
  }
  // 已有 PG 时这里仅对对等事件检查发送版本，普通请求由 PG 检查最低版本。
  if (qi.is_peering()) {
    OSDMapRef osdmap = sdata->shard_osdmap;
    if (qi.get_map_epoch() > osdmap->get_epoch()) {
      // 事件需要未来地图时移入版本桶，释放两把锁后等待换图重排。
      _add_slot_waiter(token, slot, std::move(qi));
      sdata->shard_lock.unlock();
      pg->unlock();
      // 已把事件交给槽位保存，处理本轮提交回调后即可让出线程。
      handle_oncommits(oncommits);
      return;
    }
  }
  // 运行工作前放开分片锁，PG 锁交给具体工作项处理。
  sdata->shard_lock.unlock();

  // 跨分片登记子项时逐个取锁，避免同时持有两个分片锁。
  if (!new_children.empty()) {
    for (auto shard : osd->shards) {
      shard->prime_splits(osdmap, &new_children);
    }
    // 全部分片各自取走归属条目后，不能再剩下无人负责的子项。
    ceph_assert(new_children.empty());
  }

  // osd_opwq_process marks the point at which an operation has been dequeued
  // and will begin to be handled by a worker thread.
  {
#ifdef WITH_LTTNG
    osd_reqid_t reqid;
    if (std::optional<OpRequestRef> _op = qi.maybe_get_op()) {
      reqid = (*_op)->get_reqid();
    }
#endif
    tracepoint(osd, opwq_process_start, reqid.name._type,
        reqid.name._num, reqid.tid, reqid.inc);
  }

  lgeneric_subdout(osd->cct, osd, 30) << "dequeue status: ";
  Formatter *f = Formatter::create("json");
  f->open_object_section("q");
  dump(f);
  f->close_section();
  f->flush(*_dout);
  delete f;
  *_dout << dendl;

  // 普通项转入 dequeue_op 并在返回后解锁，对等项由事件处理路径负责解锁。
  qi.run(osd, sdata, pg, tp_handle);

  {
#ifdef WITH_LTTNG
    osd_reqid_t reqid;
    if (std::optional<OpRequestRef> _op = qi.maybe_get_op()) {
      reqid = (*_op)->get_reqid();
    }
#endif
    tracepoint(osd, opwq_process_finish, reqid.name._type,
        reqid.name._num, reqid.tid, reqid.inc);
  }

  // 完成本线程取出的提交回调，它们未必属于刚运行的工作项。
  handle_oncommits(oncommits);
}

// 将新工作交给目标分片的调度器，并按之前是否为空决定通知范围。
void OSD::ShardedOpWQ::_enqueue(OpSchedulerItem&& item) {
  // 快速停机后拒收新工作，避免重新填充正在排空的调度器。
  if (unlikely(m_fast_shutdown) ) {
    // stop enqueing when we are in the middle of a fast shutdown
    return;
  }

  // 与前插和分裂占位使用同一哈希规则，保持同一目标落在同一分片。
  uint32_t shard_index =
    item.get_ordering_token().hash_to_shard(osd->shards.size());

  OSDShard* sdata = osd->shards[shard_index];
  assert (NULL != sdata);

  dout(20) << fmt::format("{} {}", __func__, item) << dendl;

  bool empty = true;
  {
    // 在分片锁内同时观察原队列状态并移交工作项。
    std::lock_guard l{sdata->shard_lock};
    empty = sdata->scheduler->empty();
    sdata->scheduler->enqueue(std::move(item));
  }

  {
    // 放开分片锁后再同步等待者，避免通知与进入睡眠交错丢失。
    std::lock_guard l{sdata->sdata_wait_lock};
    // 从空转为非空时唤醒所有线程，已有工作时只需打断一个定时等待。
    if (empty) {
      sdata->sdata_cond.notify_all();
    } else if (sdata->waiting_threads) {
      sdata->sdata_cond.notify_one();
    }
  }
}

// 优先把重试项插到同槽已出队工作之前，槽内无待取项时由调度器决定前插位置。
void OSD::ShardedOpWQ::_enqueue_front(OpSchedulerItem&& item)
{
  // 快速退出时也要拒绝重试项，防止前插路径重新填充队列。
  if (unlikely(m_fast_shutdown) ) {
    // stop enqueing when we are in the middle of a fast shutdown
    return;
  }

  auto shard_index = item.get_ordering_token().hash_to_shard(osd->shards.size());
  auto& sdata = osd->shards[shard_index];
  ceph_assert(sdata);
  // 分片锁同时保护已出队的槽内工作和仍在调度器中的工作。
  sdata->shard_lock.lock();
  // 查找的是同一个排序键下已被线程取出但尚未执行的工作。
  auto p = sdata->pg_slots.find(item.get_ordering_token());
  // 若有线程已经领走同槽工作，只向调度器前插会被这些工作越过。
  if (p != sdata->pg_slots.end() &&
      !p->second->to_process.empty()) {
    // we may be racing with _process, which has dequeued a new item
    // from scheduler, put it on to_process, and is now busy taking the
    // pg lock.  ensure this old requeued item is ordered before any
    // such newer item in to_process.
    // 把重试项插到槽首并换出槽尾，使已领到工作的线程数与这一轮待取的项数保持原有关系。
    p->second->to_process.push_front(std::move(item));
    item = std::move(p->second->to_process.back());
    // 移出的尾项只保留在局部变量中，稍后交回调度器前端。
    p->second->to_process.pop_back();
    dout(20) << __func__
	     << " " << p->second->to_process.front()
	     << " shuffled w/ " << item << dendl;
  } else {
    dout(20) << __func__ << " " << item << dendl;
  }
  // 有交换时送回原槽尾，否则直接前插重试项。
  sdata->scheduler->enqueue_front(std::move(item));
  sdata->shard_lock.unlock();
  // 工作已可见后唤醒一个等待线程。
  std::lock_guard l{sdata->sdata_wait_lock};
  sdata->sdata_cond.notify_one();
}

// 快速停机先关闭两种入队入口，再逐分片丢弃调度器中的工作。
void OSD::ShardedOpWQ::stop_for_fast_shutdown()
{
  m_fast_shutdown = true;

  for (uint64_t shard_index = 0; shard_index < osd->num_shards; shard_index++) {
    auto& sdata = osd->shards[shard_index];
    ceph_assert(sdata);
    // 与正在出队的线程串行，取出的项不再交给 PG 运行。
    std::lock_guard l(sdata->shard_lock);
    while (!sdata->scheduler->empty()) {
      sdata->scheduler->dequeue();
    }
  }
}

// =============================================================

#undef dout_context
#define dout_context cct
#undef dout_prefix
#define dout_prefix *_dout << "OSDBenchTest: "

/**
 * Perform multiple pre-checks before initiating the test
 *  - Validate the store and meta collection
 *  - Validate input parameters and associated limits
 *    (see comments below for more details)
 */
int OSDBenchTest::precheck()
{
  int ret = 0;

  if (!store) {
    derr << "OSDBenchTest: objectstore not specified!" << dendl;
    errmsg << "ObjectStore not found!";
    ret = -ENOENT;
    return ret;
  }

  if (!ch) {
    derr << "OSDBenchTest: meta collection not specified!" << dendl;
    errmsg << "Meta collection on the ObjectStore not found!";
    ret = -ENOENT;
    return ret;
  }

  // The minimum requirement to run the test is:
  //  - count of Bytes to write and
  //  - block size
  if (!count || !bsize) {
    errmsg << "block size and/or count of Bytes to write not specified";
    ret = -EINVAL;
    return ret;
  }

  uint32_t duration = cct->_conf->osd_bench_duration;

  if (bsize > (int64_t) cct->_conf->osd_bench_max_block_size) {
    // let us limit the block size because the next checks rely on it
    // having a sane value.  If we allow any block size to be set things
    // can still go sideways.
    errmsg << "block 'size' values are capped at "
           << byte_u_t(cct->_conf->osd_bench_max_block_size)
           << ". If you wish to use a higher value, please adjust"
           << " 'osd_bench_max_block_size'";
    ret = -EINVAL;
    return ret;
  } else if (bsize < (int64_t) (1 << 20)) {
    // entering the realm of small block sizes.
    // limit the count to a sane value, assuming a configurable amount of
    // IOPS and duration, so that the OSD doesn't get hung up on this,
    // preventing timeouts from going off
    int64_t max_count =
      bsize * duration * cct->_conf->osd_bench_small_size_max_iops;
    if (count > max_count) {
      errmsg << "'count' values greater than " << max_count
             << " for a block size of " << byte_u_t(bsize) << ", assuming "
             << cct->_conf->osd_bench_small_size_max_iops << " IOPS,"
             << " for " << duration << " seconds,"
             << " can cause ill effects on osd. "
             << " Please adjust 'osd_bench_small_size_max_iops' with a higher"
             << " value if you wish to use a higher 'count'.";
      ret = -EINVAL;
      return ret;
    }
  } else {
    // 1MB block sizes are big enough so that we get more stuff done.
    // However, to avoid the osd from getting hung on this and having
    // timers being triggered, we are going to limit the count assuming
    // a configurable throughput and duration.
    // NOTE: max_count is the total amount of bytes that we believe we
    //       will be able to write during 'duration' for the given
    //       throughput.  The block size hardly impacts this unless it's
    //       way too big.  Given we already check how big the block size
    //       is, it's safe to assume everything will check out.
    int64_t max_count =
      cct->_conf->osd_bench_large_size_max_throughput * duration;
    if (count > max_count) {
      errmsg << "'count' values greater than " << max_count
             << " for a block size of " << byte_u_t(bsize) << ", assuming "
             << byte_u_t(cct->_conf->osd_bench_large_size_max_throughput)
             << "/s," << " for " << duration << " seconds,"
             << " can cause ill effects on osd. "
             << " Please adjust 'osd_bench_large_size_max_throughput'"
             << " with a higher value if you wish to use a higher 'count'.";
      ret = -EINVAL;
      return ret;
    }
  }

  if (osize && bsize > osize) {
    dout(0) << fmt::format(
                   "{}: bsize: {} is greater than osize: {}. Running test by"
                   " overriding bsize to {}.", __func__, byte_u_t(bsize),
                   byte_u_t(osize), byte_u_t(osize))
            << dendl;
    bsize = osize;
  }

  return ret;
}

/**
 * Run a bench test.
 *
 * Run a bench test based on the set parameters. The test performs
 *  - Prechecks to ensure the minimum requirements are satisified
 *  - Flushes the objectstore cache
 *  - Prefill the objectstore if object size('osize') and number of
 *    objects('onum') are specified
 *  - Perform the writes ('count' of bytes) to the test objects in
 *    'bsize' chunks based on the passed parameters
 *  - Clean-up: All the objects written for the test are cleaned up.
 *  - Calculate and set the 'bandwidth' and 'iops'.
 */
int OSDBenchTest::run_test()
{
  int ret = precheck();
  if (ret != 0) {
    return ret;
  }

  dout(0) << fmt::format(
                 "{}: running osd bench with "
                 "count: {} Bytes bsize: {} onum: {} osize: {}",
                 __func__, count, byte_u_t(bsize), onum, byte_u_t(osize))
          << dendl;

  // flush store cache
  ret = flush_store_cache();
  if (ret != 0) {
    errmsg << "Error flushing objectstore cache: " << cpp_strerror(ret);
    return ret;
  }

  // Prefill
  prefill_objects();

  // write test
  perform_write_test();

  // cleanup
  cleanup();

  // Calculate bandwidth & iops
  if (elapsed && bsize) {
    bandwidth = count / elapsed;
    iops = bandwidth / bsize;
    dout(0) << fmt::format(
                   "{}: osd bench result - "
                   "bandwidth: {}/s iops: {:.2f} elapsed_sec: {:.2f}",
                    __func__, byte_u_t(bandwidth), iops, elapsed)
            << dendl;
  } else {
    ret = -EIO;
    errmsg << "Unable to determine bench result."
           << " elapsed time: " << elapsed
           << " bsize: " << bsize;
  }

  return ret;
}

/**
 * Flush and commit writes to the ObjectStore
 */
void OSDBenchTest::wait_for_flush_commit()
{
  C_SaferCond waiter;
  if (!ch->flush_commit(&waiter)) {
    waiter.wait();
  }
}

/**
 * Prefill objects for the bench test
 *
 * The prefill phase is contingent on 'osize' and 'onum' as
 * described below:
 *
 * case 1:
 * If both object size ('osize') and number of objects ('onum')
 * are specified, then the objectstore is prefilled. Prefilling
 * is done to allow performing writes to random offsets within
 * an object.
 *
 * case 2:
 * If both 'osize' and 'onum' are not specified(set to 0), the
 * prefill step is skipped. The test later on instead creates
 * new objects and writes to them from offset 0 (sequential).
 */
void OSDBenchTest::prefill_objects()
{
  if (osize && onum) {
    utime_t start = ceph_clock_now();
    bufferptr bp(osize);
    memset(bp.c_str(), 'a', bp.length());
    bufferlist bl = bufferlist::static_from_mem(bp.c_str(), osize);
    bl.rebuild_page_aligned();
    for (int i = 0; i < onum; ++i) {
      std::string nm = fmt::format("disk_bw_test_{}", i);
      object_t oid(nm);
      hobject_t soid(sobject_t(oid, 0));
      ObjectStore::Transaction t;
      t.write(coll_t(), ghobject_t(soid), 0, osize, bl);
      store->queue_transaction(ch, std::move(t), nullptr);
      cleanupt.remove(coll_t(), ghobject_t(soid));
    }

    wait_for_flush_commit();

    prefill_time = ceph_clock_now() - start;
    dout(0) << fmt::format(
                   "{}: Prefill took {:.2f} secs.",
                   __func__, prefill_time)
            << dendl;
  } else {
    dout(0) << fmt::format("{}: Prefill skipped.", __func__) << dendl;
  }
}

/**
 * Perform bench write test
 *
 * There are some key differences in the way writes are performed
 * based on the specification of 'osize' and 'onum'.
 *
 * case 1:
 * If object size ('osize') and number of objects ('onum') are
 * specified, writes are performed starting at random offsets on
 * each randomly selected object from the prefilled set.
 *
 * case 2:
 * If 'osize' and 'onum' are not specified(set to 0), writes are
 * performed starting at offset 0 on a new object.
 *
 * The test writes the specified 'count' of bytes in 'bsize'
 * chunks. Note that in case 2 the object size will be equal to
 * the block size.
 */
void OSDBenchTest::perform_write_test()
{
  std::mt19937 random_gen(std::random_device{}());
  bufferlist bl;

  utime_t start = ceph_clock_now();
  for (int64_t bytes_written = 0;
       bytes_written < count;
       bytes_written += bsize) {
    std::string nm;
    unsigned offset = 0;
    bufferptr bp(bsize);
    std::generate_n(bp.c_str(), bp.length(), [&random_gen]() {
        return static_cast<char>(random_gen() & 0xff);
    });
    bl.push_back(std::move(bp));
    bl.rebuild_page_aligned();
    if (onum && osize) {
      nm = fmt::format("disk_bw_test_{}", (int)(random_gen() % onum));
      offset = random_gen() % (osize / bsize) * bsize;
    } else {
      nm = fmt::format("disk_bw_test_{}", (long long)bytes_written);
    }
    object_t oid(nm);
    hobject_t soid(sobject_t(oid, 0));
    // The write transaction relies on the ObjectStore's
    // internal throttling implementation.
    ObjectStore::Transaction t;
    t.write(coll_t::meta(), ghobject_t(soid), offset, bsize, bl);
    store->queue_transaction(ch, std::move(t), nullptr);
    if (!onum || !osize) {
      cleanupt.remove(coll_t::meta(), ghobject_t(soid));
    }
    bl.clear();
  }

  wait_for_flush_commit();

  elapsed = ceph_clock_now() - start;
  dout(0) << fmt::format(
                 "{}: Test took {:.2f} secs.",
                 __func__, elapsed)
          << dendl;
}

/**
 * Initiates the transaction to cleanup all the test objects
 */
void OSDBenchTest::cleanup()
{
  store->queue_transaction(ch, std::move(cleanupt), nullptr);
  wait_for_flush_commit();
  dout(0) << fmt::format("{}: Clean-up done.", __func__) << dendl;
}

OSDBenchTest::OSDBenchTest(
  CephContext *cct,
  ObjectStore *store,
  ObjectStore::CollectionHandle& ch,
  int64_t count,
  int64_t bsize,
  int64_t osize,
  int64_t onum)
  : cct(cct),
    store(store),
    ch(ch),
    count(count),
    bsize(bsize),
    osize(osize),
    onum(onum),
    prefill_time(0.0),
    elapsed(0.0),
    bandwidth(0.0),
    iops(0.0)
{
  dout(0) << fmt::format(
                 "OSD Bench Test Params:"
                 " count: {} Bytes block size: {}"
                 " number of objects: {} object size: {}",
                 count, byte_u_t(bsize), onum, byte_u_t(osize))
          << dendl;
}

namespace ceph::osd_cmds {

int heap(CephContext& cct,
         const cmdmap_t& cmdmap,
         std::ostream& outos,
         std::ostream& erros)
{
  if (!ceph_using_tcmalloc()) {
        erros << "could not issue heap profiler command -- not using tcmalloc!";
        return -EOPNOTSUPP;
  }

  string cmd;
  if (!cmd_getval(cmdmap, "heapcmd", cmd)) {
        erros << "unable to get value for command \"" << cmd << "\"";
       return -EINVAL;
  }

  std::vector<std::string> cmd_vec;
  get_str_vec(cmd, cmd_vec);

  string val;
  if (cmd_getval(cmdmap, "value", val)) {
    cmd_vec.push_back(val);
  }

  ceph_heap_profiler_handle_command(cmd_vec, outos);

  return 0;
}

} // namespace ceph::osd_cmds
