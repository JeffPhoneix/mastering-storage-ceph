// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "Beacon.h"
#include "BatchOp.h"
#include "Server.h"

#include "common/debug.h"
#include "common/likely.h"
#include "common/HeartbeatMap.h"

#include "include/compat.h" // for ceph_pthread_setname()
#include "include/stringify.h"
#include "include/util.h"

#include "mon/MonClient.h"
#include "mds/MDCache.h"
#include "mds/MDLog.h"
#include "mds/MDSContext.h" // for MDSIOContextBase
#include "mds/MDSRank.h"
#include "mds/Locker.h"
#include "mds/mdstypes.h"
#include "osdc/Objecter.h"

#include "messages/MMDSBeacon.h"

#include <chrono>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds.beacon." << name << ' '

using std::map;
using std::string;

using namespace std::chrono_literals;

// 构造阶段只准备上报所需的身份、间隔和特性，等初始地图到达再启动线程。
Beacon::Beacon(CephContext *cct, MonClient *monc, std::string_view name)
  :
    Dispatcher(cct),
    // 从配置读取秒数，供周期线程反复计算剩余等待时间。
    beacon_interval(g_conf()->mds_beacon_interval),
    monc(monc),
    // 将视图复制到对象内，供后续异步组包使用。
    name(name),
    // 声明本进程能支持的完整兼容集合。
    compat(MDSMap::get_compat_set_all())
{
}

// 析构沿用显式停机路径，避免线程继续访问即将销毁的成员。
Beacon::~Beacon()
{
  shutdown();
}

// 将退出请求与周期线程的条件检查串行化。
void Beacon::shutdown()
{
  std::unique_lock<std::mutex> lock(mutex);
  // 只有首次置位的调用者负责回收线程。
  if (!finished) {
    finished = true;
    // 让处于间隔等待的发送线程提前醒来。
    cvar.notify_all();
    // 等待线程退出前释放锁，否则它无法重新取得锁检查退出标志。
    lock.unlock();
    // 尚未初始化时没有线程需要回收。
    if (sender.joinable())
      sender.join();
  }
}

// 在同一临界区发布初始版本并创建发送线程。
void Beacon::init(const MDSMap &mdsmap)
{
  std::unique_lock lock(mutex);

  // 首次组包前就要带上守护进程已经处理的版本。
  _notify_mdsmap(mdsmap);

  // 线程借用当前对象，生命周期由停机时的等待约束。
  sender = std::thread([this]() {
    ceph_pthread_setname("mds-beacon");
    // 和立即发送路径共用一把锁，避免同时分配序号或覆盖发送时间。
    std::unique_lock<std::mutex> lock(mutex);
    bool sent;
    // 每次从条件变量返回后都要先确认是否停机。
    while (!finished) {
      auto now = clock::now();
      // 按秒计算距任意路径上次发送的时间，手动发送也影响周期。
      auto since = std::chrono::duration<double>(now-last_send).count();
      auto interval = beacon_interval;
      // 本轮是否发送只用于判定随后的等待超时。
      sent = false;
      // 已过九成间隔即可发送，较早被唤醒则继续补足余下时间。
      if (since >= interval*.90) {
        // 本机心跳不健康时暂不上报，半秒后重新检查。
        if (!_send()) {
          interval = 0.5; /* 500ms */
        }
        else {
          sent = true;
        }
      } else {
        // 扣掉已过时间，避免每次回包都把下次发送推迟一个完整周期。
        interval -= since;
      }
      dout(20) << "sender thread waiting interval " << interval << "s" << dendl;
      // 等待期间释放信标锁，让回包或停机路径能够更新状态并唤醒线程。
      if (cvar.wait_for(lock, interval*1s) == std::cv_status::timeout) {
        // 只有本轮确实发送过才记录等待超时，短暂重试不算漏收确认。
        if (sent) {
          //missed beacon ack because we timedout after a beacon send
          dout(0) << "missed beacon ack from the monitors" << dendl;
          missed_beacon_ack_dump = true;
        }
      }
    }
  });
}

// 按消息类型分流，非信标消息留给后续分发器。
Dispatcher::dispatch_result_t Beacon::ms_dispatch2(const ref_t<Message>& m)
{
  dout(25) << __func__ << ": processing " << m << dendl;
  if (m->get_type() == MSG_MDS_BEACON) {
    // 仅监视器连接发来的信标可更新本地确认进度。
    if (m->get_connection()->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
      // 保持消息引用有效，直接在分发路径按序号处理回包。
      handle_mds_beacon(ref_cast<MMDSBeacon>(m));
    }
    // 即使来源不符也消费该类型，避免交由其他处理器误用。
    return true;
  }

  return false;
}


/**
 * Update lagginess state based on response from remote MDSMonitor
 */
// 用回包对应的发送时刻推进进度，同时清理被覆盖的早期记录。
void Beacon::handle_mds_beacon(const cref_t<MMDSBeacon> &m)
{
  // 查找、推进和删除与发送登记互斥，等待者不会看见中间状态。
  std::unique_lock lock(mutex);

  // 监视器即使忽略了旧地图上的状态请求也可回显序号，因此这里只确认通信进度。
  version_t seq = m->get_seq();

  // update lab
  // 只接受仍在表内的序号，旧回包不能倒退确认时间。
  auto it = seq_stamp.find(seq);
  if (it != seq_stamp.end()) {
    auto now = clock::now();

    // 保留原发送时刻，使慢回包的传输时间也计入滞后判断。
    last_acked_stamp = it->second;
    // 用同一单调时钟计算往返秒数。
    auto rtt = std::chrono::duration<double>(now - last_acked_stamp).count();

    dout(5) << "received beacon reply " << ceph_mds_state_name(m->get_state()) << " seq " << m->get_seq() << " rtt " << rtt << dendl;

    // 已判滞后时，只有往返严格短于宽限期才解除。
    if (laggy && rtt < g_conf()->mds_beacon_grace) {
      dout(0) << " MDS is no longer laggy" << dendl;
      laggy = false;
      // 记录恢复发生的当前时刻，供上层衡量恢复持续时间。
      last_laggy = now;
    }

    // clean up seq_stamp map
    // 连同本项一起删掉更小序号，较新确认可以结束较早的等待。
    seq_stamp.erase(seq_stamp.begin(), ++it);

    // Wake a waiter up if present
    // 同时唤醒周期线程和限时等待者，由各自重新检查条件。
    cvar.notify_all();
  } else {
    // 重复、迟到或未登记的确认均不改动在途表。
    dout(1) << "discarding unexpected beacon reply " << ceph_mds_state_name(m->get_state())
	    << " seq " << m->get_seq() << " dne" << dendl;
  }
}


// 立即发送与周期发送共享序号和计时，调用方无需等待应答。
void Beacon::send()
{
  std::unique_lock lock(mutex);
  // 内部心跳不健康时本次直接跳过，周期线程仍可重试。
  _send();
}


// 为退出前的最后一次上报限定等待时间。
void Beacon::send_and_wait(const double duration)
{
  std::unique_lock lock(mutex);
  // 在锁内尝试发送并固定等待目标，期间其他线程不能插入发送。
  _send();
  // 若发送被跳过，目标仍是之前的最后序号。
  auto awaiting_seq = last_seq;
  dout(20) << __func__ << ": awaiting " << awaiting_seq
           << " for up to " << duration << "s" << dendl;

  auto start = clock::now();
  // 只要还有不大于目标的记录就继续等，后续新增序号不会延长等待。
  while (!seq_stamp.empty() && seq_stamp.begin()->first <= awaiting_seq) {
    auto now = clock::now();
    // 每轮从原预算的九成五扣除总耗时，唤醒不会重置期限。
    auto s = duration*.95-std::chrono::duration<double>(now-start).count();
    if (s < 0) {
      //missed beacon ACKs
      // 预算耗尽仅记录超时，在途项仍可被迟到确认清除。
      missed_beacon_ack_dump = true;
      break;
    }
    // 暂时释放锁供回包删除记录，重新加锁后再查表。
    cvar.wait_for(lock, s*1s);
  }
}


/**
 * Call periodically, or when you have updated the desired state
 */
// 持锁检查本机进度并向监视器客户端移交一封新信标。
bool Beacon::_send()
{
  auto now = clock::now();
  auto since = std::chrono::duration<double>(now-last_acked_stamp).count();

  // 内部工作线程失去进展时停止续报，让监视器有机会判定此进程滞后。
  if (!cct->get_heartbeat_map()->is_healthy()) {
    /* If anything isn't progressing, let avoid sending a beacon so that
     * the MDS will consider us laggy */
    dout(0) << "Skipping beacon heartbeat to monitors (last acked " << since << "s ago); MDS internal heartbeat is not healthy!" << dendl;
    //missed internal heartbeat
    missed_internal_heartbeat_dump = true;
    // 返回失败时还未占用序号，也未改变上次发送时间。
    return false;
  }

  // 周期和主动上报在同一序列中递增。
  ++last_seq;
  dout(5) << "Sending beacon " << ceph_mds_state_name(want_state) << " seq " << last_seq << dendl;

  // 移交消息前登记发送时间，回包据此计算往返耗时。
  seq_stamp[last_seq] = now;

  // 禁止把未指定状态作为状态请求发送。
  ceph_assert(want_state != MDSMap::STATE_NULL);
  
  // 将集群标识、进程全局编号和本地所见版本绑定到本次状态请求。
  auto beacon = make_message<MMDSBeacon>(
      monc->get_fsid(), mds_gid_t(monc->get_global_id()),
      name,
      epoch,
      want_state,
      last_seq,
      CEPH_FEATURES_SUPPORTED_DEFAULT);
  // 复制上次采集的健康指标，发送线程无需访问MDSRank。
  beacon->set_health(health);
  // 携带兼容特性供监视器判断能否加入文件系统。
  beacon->set_compat(compat);
  // 每次读取期望加入的文件系统名，供监视器选择备用进程。
  beacon->set_fs(g_conf().get_val<std::string>("mds_join_fs"));
  // piggyback the sys info on beacon msg
  // 只在启动注册阶段附带主机信息。
  if (want_state == MDSMap::STATE_BOOT) {
    map<string, string> sys_info;
    collect_sys_info(&sys_info, cct);
    // 补入当前客户端地址，随注册信息一起移交。
    sys_info["addr"] = stringify(monc->get_myaddrs());
    beacon->set_sys_info(sys_info);
  }
  // 交出消息所有权，此处尚无远端接收或状态批准的保证。
  monc->send_mon_message(beacon.detach());
  // 周期调度从本次发送起点重新计时。
  last_send = now;
  return true;
}

/**
 * Call this when there is a new MDSMap available
 */
// 主线程处理完地图后，在信标锁下发布所见版本。
void Beacon::notify_mdsmap(const MDSMap &mdsmap)
{
  std::unique_lock lock(mutex);

  _notify_mdsmap(mdsmap);
}

// 允许重复通知同一版本，拒绝把已见版本回退。
void Beacon::_notify_mdsmap(const MDSMap &mdsmap)
{
  ceph_assert(mdsmap.get_epoch() >= epoch);

  // 仅复制版本号，发送线程无需保留外部地图引用。
  if (mdsmap.get_epoch() >= epoch) {
    epoch = mdsmap.get_epoch();
  }
}


// 按获确认信标的年龄判断是否需要延后上层工作。
bool Beacon::is_laggy()
{
  // 取锁后读取确认进度，避免和回包解除滞后的操作交错。
  std::unique_lock lock(mutex);

  auto now = clock::now();
  // 尚无确认时从时钟零点算起，后续按原发送时刻计算秒数。
  auto since = std::chrono::duration<double>(now-last_acked_stamp).count();
  // 只有严格超过宽限期才报告滞后。
  if (since > g_conf()->mds_beacon_grace) {
    // 持续超期时只在首次进入滞后状态打印提示。
    if (!laggy) {
      dout(1) << "MDS connection to Monitors appears to be laggy; " << since
	      << "s since last acked beacon" << dendl;
    }
    laggy = true;
    return true;
  }
  // 本次未超期直接返回，解除标志和恢复时刻由回包路径维护。
  return false;
}

// 同时发布地图版本和请求状态，避免周期线程拿到跨版本组合。
void Beacon::set_want_state(const MDSMap &mdsmap, MDSMap::DaemonState newstate)
{
  std::unique_lock lock(mutex);

  // Update mdsmap epoch atomically with updating want_state, so that when
  // we send a beacon with the new want state it has the latest epoch, and
  // once we have updated to the latest epoch, we are not sending out
  // a stale want_state (i.e. one from before making it through MDSMap
  // handling)
  // 即使期望状态不变也要推进所见地图版本。
  _notify_mdsmap(mdsmap);

  // 状态改变后由下次发送携带，本调用自身不发消息。
  if (want_state != newstate) {
    dout(5) << __func__ << ": "
      << ceph_mds_state_name(want_state) << " -> "
      << ceph_mds_state_name(newstate) << dendl;
    want_state = newstate;
  }
}


/**
 * We are 'shown' an MDS briefly in order to update
 * some health metrics that we will send in the next
 * beacon.
 */
// 在调用方持有MDS 主锁期间重建健康副本，供随后独立发送。
void Beacon::notify_health(MDSRank const *mds)
{
  // 先由调用方持有主锁，再取信标锁，发送线程不会反向索取主锁。
  std::unique_lock lock(mutex);
  // 没有分配 rank 时直接返回，原有指标不会在这里清空。
  if (!mds) {
    // No MDS rank held
    return;
  }

  // I'm going to touch this MDS, so it must be locked
  // 读取会话、缓存和日志状态前确认调用线程持有主锁。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  // 全量重建本轮指标，使已消失的问题不再随新信标上报。
  health.metrics.clear();

  if (unlikely(g_conf().get_val<bool>("mds_inject_health_dummy"))) {
    MDSHealthMetric m(MDS_HEALTH_DUMMY, HEALTH_ERR, std::string("dummy"));
    health.metrics.push_back(m);
  }

  // Detect presence of entries in DamageTable
  // 损坏表非空即报告元数据错误，此处不改变 rank 的分配状态。
  if (!mds->damage_table.empty()) {
    MDSHealthMetric m(MDS_HEALTH_DAMAGE, HEALTH_ERR, std::string(
          "Metadata damage detected"));
    health.metrics.push_back(m);
  }

  // Detect MDS_HEALTH_TRIM condition
  // Indicates MDS is not trimming promptly
  {
    // 日志判定裁剪过慢时同时上报当前段数与上限。
    if (mds->mdlog->is_trim_slow()) {
      auto num_segments = mds->mdlog->get_num_segments();
      auto max_segments = mds->mdlog->get_max_segments();
      CachedStackStringStream css;
      *css << "Behind on trimming (" << num_segments << "/" << max_segments << ")";

      MDSHealthMetric m(MDS_HEALTH_TRIM, HEALTH_WARN, css->strv());
      m.metadata["num_segments"] = stringify(num_segments);
      m.metadata["max_segments"] = stringify(max_segments);
      health.metrics.push_back(m);
    }
  }

  // Detect clients failing to respond to modifications to capabilities in
  // CLIENT_CAPS messages.
  {
    // 以地图中的会话超时筛出未及时响应权限撤销的客户端。
    auto&& late_clients = mds->locker->get_late_revoking_clients(mds->mdsmap->get_session_timeout());
    std::vector<MDSHealthMetric> late_cap_metrics;

    // 每个客户端只按其实体编号查找当前会话。
    for (const auto& client : late_clients) {
      // client_t is equivalent to session.info.inst.name.num
      // Construct an entity_name_t to lookup into SessionMap
      entity_name_t ename(CEPH_ENTITY_TYPE_CLIENT, client.v);
      Session const *s = mds->sessionmap.get_session(ename);
      // 找不到会话则略过该项，继续采集其他客户端。
      if (s == NULL) {
        // Shouldn't happen, but not worth crashing if it does as this is
        // just health-reporting code.
        derr << "Client ID without session: " << client.v << dendl;
        continue;
      }

      CachedStackStringStream css;
      *css << "Client " << s->get_human_name() << " failing to respond to capability release";
      MDSHealthMetric m(MDS_HEALTH_CLIENT_LATE_RELEASE, HEALTH_WARN, css->strv());
      // 保留机器可读的客户端编号，便于监视器区分明细。
      m.metadata["client_id"] = stringify(client.v);
      late_cap_metrics.emplace_back(std::move(m));
    }

    // 等于汇总阈值时仍逐项上报，超过才折叠成客户端总数。
    if (late_cap_metrics.size() <= (size_t)g_conf()->mds_health_summarize_threshold) {
      auto&& m = late_cap_metrics;
      health.metrics.insert(std::end(health.metrics), std::cbegin(m), std::cend(m));
    } else {
      CachedStackStringStream css;
      *css << "Many clients (" << late_cap_metrics.size()
          << ") failing to respond to capability release";
      MDSHealthMetric m(MDS_HEALTH_CLIENT_LATE_RELEASE_MANY, HEALTH_WARN, css->strv());
      m.metadata["client_count"] = stringify(late_cap_metrics.size());
      health.metrics.push_back(std::move(m));
    }
  }

  // Detect clients failing to generate cap releases from CEPH_SESSION_RECALL_STATE
  // messages. May be due to buggy client or resource-hogging application.
  //
  // Detect clients failing to advance their old_client_tid
  {
    std::set<Session*> sessions;
    // 一次收集会话，同时检查缓存回收和已完成操作积压。
    mds->sessionmap.get_client_session_set(sessions);

    const auto min_caps_working_set = g_conf().get_val<uint64_t>("mds_min_caps_working_set");
    const auto recall_warning_threshold = g_conf().get_val<Option::size_t>("mds_recall_warning_threshold");
    const auto max_completed_requests = g_conf()->mds_max_completed_requests;
    const auto max_completed_flushes = g_conf()->mds_max_completed_flushes;
    std::vector<MDSHealthMetric> late_recall_metrics;
    std::vector<MDSHealthMetric> large_completed_requests_metrics;
    // 对同一会话独立检查两类问题，允许同时产生告警。
    for (auto& session : sessions) {
      const uint64_t num_caps = session->get_num_caps();
      const uint64_t recall_caps = session->get_recall_caps();
      // 召回量超限且持有量仍高于最小工作集时才报告回收慢。
      if (recall_caps > recall_warning_threshold && num_caps > min_caps_working_set) {
        dout(2) << "Session " << *session <<
             " is not releasing caps fast enough. Recalled caps at " << recall_caps
          << " > " << recall_warning_threshold << " (mds_recall_warning_threshold)." << dendl;
        CachedStackStringStream css;
        *css << "Client " << session->get_human_name() << " failing to respond to cache pressure";
        MDSHealthMetric m(MDS_HEALTH_CLIENT_RECALL, HEALTH_WARN, css->strv());
        m.metadata["client_id"] = stringify(session->get_client());
        late_recall_metrics.emplace_back(std::move(m));
      }
      // 请求或刷写任一队列已警告过且仍达到上限，提示最老事务号未推进。
      if ((session->get_num_trim_requests_warnings() > 0 &&
	   session->get_num_completed_requests() >= max_completed_requests) ||
	  (session->get_num_trim_flushes_warnings() > 0 &&
	   session->get_num_completed_flushes() >= max_completed_flushes)) {
	CachedStackStringStream css;
	*css << "Client " << session->get_human_name() << " failing to advance its oldest client/flush tid. ";
	MDSHealthMetric m(MDS_HEALTH_CLIENT_OLDEST_TID, HEALTH_WARN, css->strv());
	m.metadata["client_id"] = stringify(session->get_client());
	large_completed_requests_metrics.emplace_back(std::move(m));
      }
    }

    // 单独按回收慢的会话数决定是否保留明细。
    if (late_recall_metrics.size() <= (size_t)g_conf()->mds_health_summarize_threshold) {
      auto&& m = late_recall_metrics;
      health.metrics.insert(std::end(health.metrics), std::cbegin(m), std::cend(m));
    } else {
      CachedStackStringStream css;
      *css << "Many clients (" << late_recall_metrics.size()
          << ") failing to respond to cache pressure";
      MDSHealthMetric m(MDS_HEALTH_CLIENT_RECALL_MANY, HEALTH_WARN, css->strv());
      m.metadata["client_count"] = stringify(late_recall_metrics.size());
      health.metrics.push_back(m);
      late_recall_metrics.clear();
    }

    // 事务号积压独立汇总，不与回收慢的客户端合并计数。
    if (large_completed_requests_metrics.size() <= (size_t)g_conf()->mds_health_summarize_threshold) {
      auto&& m = large_completed_requests_metrics;
      health.metrics.insert(std::end(health.metrics), std::cbegin(m), std::cend(m));
    } else {
      CachedStackStringStream css;
      *css << "Many clients (" << large_completed_requests_metrics.size()
	<< ") failing to advance their oldest client/flush tid";
      MDSHealthMetric m(MDS_HEALTH_CLIENT_OLDEST_TID_MANY, HEALTH_WARN, css->strv());
      m.metadata["client_count"] = stringify(large_completed_requests_metrics.size());
      health.metrics.push_back(m);
      large_completed_requests_metrics.clear();
    }
  }

  // Detect MDS_HEALTH_SLOW_REQUEST condition
  {
    // 读取MDSRank统计的慢请求数，非零时才附加警告。
    int slow = mds->get_mds_slow_req_count();
    if (slow) {
      dout(20) << slow << " slow request found" << dendl;
      CachedStackStringStream css;
      *css << slow << " slow requests are blocked > " << g_conf()->mds_op_complaint_time << " secs";

      MDSHealthMetric m(MDS_HEALTH_SLOW_REQUEST, HEALTH_WARN, css->strv());
      health.metrics.push_back(m);
    }
  }

  {
    // 元数据存储操作采用 OSD 操作的告警秒数。
    auto complaint_time = g_conf()->osd_op_complaint_time;
    auto now = clock::now();
    // 从当前时刻回推截止点，筛选仍在途的旧操作。
    auto cutoff = now - ceph::make_timespan(complaint_time);

    std::string count;
    ceph::coarse_mono_time oldest;
    // 存在超时操作时取回数量描述和最早开始时间。
    if (MDSIOContextBase::check_ios_in_flight(cutoff, count, oldest)) {
      dout(20) << count << " slow metadata IOs found" << dendl;

      // 将最老操作已等待的时间转换为秒。
      auto oldest_secs = std::chrono::duration<double>(now - oldest).count();
      CachedStackStringStream css;
      *css << count << " slow metadata IOs are blocked > " << complaint_time
	  << " secs, oldest blocked for " << (int64_t)oldest_secs << " secs";

      MDSHealthMetric m(MDS_HEALTH_SLOW_METADATA_IO, HEALTH_WARN, css->strv());
      health.metrics.push_back(m);
    }
  }

  // Report a health warning if we are readonly
  // 只读状态来自元数据缓存，这里仅将状态带给监视器。
  if (mds->mdcache->is_readonly()) {
    MDSHealthMetric m(MDS_HEALTH_READ_ONLY, HEALTH_WARN,
                      "MDS in read-only mode");
    health.metrics.push_back(m);
  }

  // Report a health warning if clients have broken root_squash
  // 仅有已识别的不兼容会话时才构造权限映射错误报告。
  if (auto c = mds->sessionmap.num_broken_root_squash_clients(); c > 0) {
    std::vector<MDSHealthMetric> metrics;

    // 逐个记录受影响的客户端身份。
    for (auto&& session : mds->sessionmap.get_broken_root_squash_clients()) {
      CachedStackStringStream css;
      *css << "Client " << session->get_human_name() << " has broken root_squash implementation";
      MDSHealthMetric m(MDS_HEALTH_CLIENTS_BROKEN_ROOTSQUASH, HEALTH_ERR, css->strv());
      m.metadata["client_id"] = stringify(session->get_client());
      metrics.emplace_back(std::move(m));
    }

    // 超过阈值后仍保持错误级别，只把客户端明细替换成数量。
    if (metrics.size() <= (size_t)g_conf()->mds_health_summarize_threshold) {
      health.metrics.insert(std::end(health.metrics), std::make_move_iterator(std::begin(metrics)), std::make_move_iterator(std::end(metrics)));
    } else {
      CachedStackStringStream css;
      *css << "There are " << c << " clients with broken root_squash implementations";
      dout(20) << css->strv() << dendl;
      MDSHealthMetric m(MDS_HEALTH_CLIENTS_BROKEN_ROOTSQUASH, HEALTH_ERR, css->strv());
      m.metadata["client_count"] = stringify(c);
      health.metrics.push_back(std::move(m));
    }
  }

  // Report if we have significantly exceeded our cache size limit
  // 缓存判定严重超限后，报告实际占用和内存限制。
  if (mds->mdcache->cache_overfull()) {
    CachedStackStringStream css;
    *css << "MDS cache is too large (" << bytes2str(mds->mdcache->cache_size())
        << "/" << bytes2str(mds->mdcache->cache_limit_memory()) << ")";
    // Don't include inode and stray counters in the report for standby-replay
    // MDSs. Since it is standby-replay, both will be zero, which might
    // confuse users.
    // 跟随回放的备用进程不附带缺乏代表性的客户端及孤儿文件统计。
    if (!mds->is_standby_replay()) {
	*css << "; " << mds->mdcache->num_inodes_with_caps << " inodes in "
	     << "use by clients, " << mds->mdcache->get_num_strays()
	     << " stray files";
    }

    MDSHealthMetric m(MDS_HEALTH_CACHE_OVERSIZED, HEALTH_WARN, css->strv());
    health.metrics.push_back(m);
  }

  // Report laggy client(s) due to laggy OSDs
  {
    // 配置允许延迟驱逐时才读取当前 OSDMap 检查是否存在滞后设备。
    bool defer_client_eviction =
    g_conf().get_val<bool>("defer_client_eviction_on_laggy_osds")
    && mds->objecter->with_osdmap([](const OSDMap &map) {
      return map.any_osd_laggy(); });
    // 受影响的客户端集合由服务端维护，此处不执行驱逐。
    auto&& laggy_clients = mds->server->get_laggy_clients();
    // 延迟条件成立且确有滞后客户端时才告警。
    if (defer_client_eviction && !laggy_clients.empty()) {
      // 少量客户端逐个列出，超过阈值后仅报总量。
      if (laggy_clients.size() <= (size_t)g_conf()->mds_health_summarize_threshold) {
	std::vector<MDSHealthMetric> laggy_clients_metrics;
	for (const auto& laggy_client: laggy_clients) {
	  CachedStackStringStream css;
	  *css << "Client " << laggy_client << " is laggy; not evicted"
	       << " because some OSD(s) is/are laggy";
	  MDSHealthMetric m(MDS_HEALTH_CLIENTS_LAGGY, HEALTH_WARN, css->strv());
	  laggy_clients_metrics.emplace_back(std::move(m));
	}
	auto&& m = laggy_clients_metrics;
	health.metrics.insert(std::end(health.metrics), std::cbegin(m),
			      std::cend(m));
      } else {
	CachedStackStringStream css;
	*css << "Many client (" << laggy_clients.size()
	     << ") are laggy; not evicting since some OSD(s) are laggy";
	MDSHealthMetric m(MDS_HEALTH_CLIENTS_LAGGY_MANY, HEALTH_WARN, css->strv());
	m.metadata["client_count"] = stringify(laggy_clients.size());
	health.metrics.push_back(std::move(m));
      }
    }
  }
  // 只有处于日志回放阶段才查询恢复进度估算。
  if (mds->is_replay()) {
    CachedStackStringStream css;
    auto estimate = mds->mdlog->get_estimated_replay_finish_time();
    // this probably should be configurable, however, its fine to report
    // if replay is running for more than 30 seconds.
    // 已耗时超过三十秒才报告百分比和预计剩余时间。
    if (estimate.elapsed_time > std::chrono::seconds(30)) {
      *css << "replay: " << estimate.percent_complete << "% complete - elapsed time: "
	   << estimate.elapsed_time << ", estimated time remaining: "
	   << estimate.estimated_time;
      MDSHealthMetric m(MDS_HEALTH_ESTIMATED_REPLAY_TIME, HEALTH_WARN, css->strv());
      health.metrics.push_back(m);
    }
  }
}

// 持锁读取期望状态，调用者得到的是副本。
MDSMap::DaemonState Beacon::get_want_state() const
{
  std::unique_lock lock(mutex);
  return want_state;
}

