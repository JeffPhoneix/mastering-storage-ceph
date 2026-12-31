// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <boost/tokenizer.hpp>
#include "include/stringify.h"
#include "NVMeofGwMon.h"
#include "Monitor.h"
#include "common/errno.h"
#include "messages/MMonCommand.h"
#include "messages/MNVMeofGwBeacon.h"
#include "messages/MNVMeofGwMap.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix *_dout << "nvmeofgw " << __PRETTY_FUNCTION__ << " "

using std::string;

// 服务初始化时尚不在此建立心跳表，重启钩子会按映射恢复。
void NVMeofGwMon::init()
{
  dout(10) <<  "called " << dendl;
}

// 使旧提案中的成员和版本失效，避免下次创建提案时接回旧运行状态。
void NVMeofGwMon::cleanup_pending_map()
{
  dout(10) << "cleanup pending :" << pending_map  << dendl;
  // 网关和对应的状态机计时器必须一起丢弃。
  pending_map.created_gws.clear();
  pending_map.fsm_timers.clear();
  // 组版本和全局版本都不能继续代表新一轮提案。
  pending_map.gw_epoch.clear();
  pending_map.epoch = 0;
}

// 监视器重新选举时从本机当前时间重新计算心跳宽限期。
void NVMeofGwMon::on_restart()
{
  dout(10) <<  "called " << dendl;
  // 丢弃前一轮收集的心跳，防止沿用过早的最后活跃时间。
  last_beacon.clear();
  // 为本轮所有已上线网关取同一个起点。
  last_beacon_check = ceph::coarse_mono_clock::now();
  // 清掉旧草稿后再以已提交成员为准恢复跟踪。
  cleanup_pending_map();
  // 重新建立本地超时记录及信标同步标志。
  synchronize_last_beacon();
}


// 把选举前的可用状态转换成本轮监视器可以继续跟踪的心跳记录。
void NVMeofGwMon::synchronize_last_beacon()
{
  dout(10) << "called, is leader : " << mon.is_leader()
	   << " active " << is_active()  << dendl;
  // Initialize last_beacon to identify transitions of available
  // GWs to unavailable state
  // 按池和组遍历已提交映射，保留同名网关的组边界。
  for (auto &created_map_pair: map.created_gws) {
    const auto &group_key = created_map_pair.first;
    NvmeGwMonStates& gw_created_map = created_map_pair.second;
    // 每个成员都要重新同步序列，即使尚未开始计时。
    for (auto& gw_created_pair: gw_created_map) {
      auto& gw_id = gw_created_pair.first;
      // 只有原先可用的网关需要在收不到新心跳时主动判定下线。
      if (gw_created_pair.second.availability ==
	  gw_availability_t::GW_AVAILABLE) {
	dout(10) << "synchronize last_beacon for  GW :" << gw_id << dendl;
	// 用完整身份登记，允许该网关从本次重启起再等待一个宽限期。
	LastBeacon lb = {gw_id, group_key};
	last_beacon[lb] = last_beacon_check;
      }
      // force send ack after nearest beacon after leader re-election
      // 将计数设为应答周期的整倍数，使下一次取模命中。
      gw_created_pair.second.beacon_index =
          g_conf().get_val<uint64_t>("mon_nvmeofgw_beacons_till_ack");
     // force send full beacon after leader election
      // 本机缺少连续的差量基线，要求对端重新提供完整内容。
      gw_created_pair.second.beacon_sequence = 0;
      gw_created_pair.second.beacon_sequence_ooo = true;
    }
  }
}

// 关闭时不在此发送最后一轮映射。
void NVMeofGwMon::on_shutdown()
{
  dout(10) <<  "called " << dendl;
}

// 统一处理心跳超时和暂停接管窗口结束这两种时间事件。
void NVMeofGwMon::check_beacon_timeout(ceph::coarse_mono_clock::time_point now,
     bool &propose_pending)
{
  // 心跳宽限期按秒配置，和上次心跳使用同一单调时钟比较。
  const auto nvmegw_beacon_grace =
	  g_conf().get_val<std::chrono::seconds>("mon_nvmeofgw_beacon_grace");
  // 按最后一次登记时间逐个判断，当前收到的信标尚未续期。
  for (auto &itr : last_beacon) {
    auto& lb = itr.first;
    auto last_beacon_time = itr.second;
    // 刚好等于宽限期仍保留，严格超过才触发下线。
    if (last_beacon_time < (now - nvmegw_beacon_grace)) {
      auto diff = now - last_beacon_time;
      int seconds = std::chrono::duration_cast<std::chrono::seconds>(diff).count();
          dout(1) << "beacon timeout for GW " << lb.gw_id << " for "
                  << seconds <<" sec" << dendl;
      // 先用记录中的组和网关推进待提交状态，再撤销这次跟踪。
      pending_map.process_gw_map_gw_down(lb.gw_id, lb.group_key, propose_pending);
      // 此处擦除的正是范围循环当前元素，后续迭代需留意迭代器失效。
      last_beacon.erase(lb);
    } else {
      dout(20) << "beacon live for GW " << lb.group_key <<" "<< lb.gw_id << dendl;
    }
  }
  // 记录扫描时刻，供周期任务区分心跳丢失与监视器停顿。
  last_beacon_check = now;

  // check_beacon_timeout() is called on every beacon, so it gives much finer
  // resolution than the monitor tick (5 sec). If "skip failovers" interval of
  // some GW has expired, handle abandoned ANA groups right now (once) instead
  // of waiting for the next tick (tick still serves as a fallback).
  // 仅有新到期的暂停期限才触发这次额外扫描。
  if (pending_map.consume_expired_skip_failovers()) {
    dout(10) << "skip-failovers just expired, handle abandoned ANA groups"
             << dendl;
    bool abandoned_propose = false;
    // 重新为无人服务的 ANA 组寻找接管者。
    pending_map.handle_abandoned_ana_groups(abandoned_propose);
    // 保留此前超时处理已经提出的提交需求。
    propose_pending |= abandoned_propose;
  }
}

// 领导者在一次周期内汇总多种状态变化，最后统一决定是否提案。
void NVMeofGwMon::tick()
{
  // 非活动服务或跟随者都不能依据本地计时发起变更。
  if (!is_active() || !mon.is_leader()) {
    dout(10) << "NVMeofGwMon leader : " << mon.is_leader()
	     << "active : " << is_active()  << dendl;
    return;
  }
  // 监视器定时器与消息分派共用监视器锁，扫描期间信标处理不会并发改写草稿。
  bool _propose_pending = false;
  
  // 本轮各网关共用扫描时刻，周期配置按秒换算。
  const auto now = ceph::coarse_mono_clock::now();
  const std::chrono::duration<double>
    mon_tick_interval(g_conf()->mon_tick_interval);

  dout(15) <<  "NVMeofGwMon leader got a tick, pending epoch "
	   << pending_map.epoch << dendl;

  // handle exception of tick overdued in order to avoid false detection of
  // overdued beacons, like it done in  MgrMonitor::tick
  // 已有扫描基准且间隔超过两个周期时，优先考虑本机调度延误。
  if (last_beacon_check != ceph::coarse_mono_clock::zero() &&
    (now - last_beacon_check > (2 * mon_tick_interval))) { // 1 mon tick was missed
    // This case handles either local slowness (calls being delayed
    // for whatever reason) or cluster election slowness (a long gap
    // between calls while an election happened)
    dout(4) << ": resetting beacon timeouts due to mon delay "
      "(slow election?) of " << now - last_beacon_check << " seconds" << dendl;
    // 给所有受跟踪网关重新计时，避免紧接着的扫描批量判死。
    for (auto &i : last_beacon) {
      i.second = now;
    }
  }

  bool propose = false;

  // Periodic: check active FSM timers
  // 先推进到期的接管和回切状态机，保留它们产生的变更。
  pending_map.update_active_timers(propose);
  _propose_pending |= propose;

  // Pass over all the stored beacons
  NvmeGroupKey old_group_key;
  // 再检查心跳失联以及刚结束的接管暂停窗口。
  check_beacon_timeout(now, propose);
  _propose_pending |= propose;

  BeaconSubsystems empty_subsystems;
  // 每组独立寻找一份可用于确认命名空间迁移进度的报告。
  for (auto &[group_key, gws_states]: pending_map.created_gws) {
    // 本组找不到可用报告时传空列表，不能沿用上一组的数据。
    BeaconSubsystems *subsystems = &empty_subsystems;
    for (auto& gw_state : gws_states) { // loop for GWs inside nqn group
      // 仅从当前可用的网关借用子系统快照。
      if (gw_state.second.availability == gw_availability_t::GW_AVAILABLE) {
        subsystems = &gw_state.second.subsystems;
      }
      // 第一份非空快照即结束查找，无需合并同组重复报告。
      if (subsystems->size()) { // Set subsystems to the valid value
        break;
      }
    }
    // 依据剩余命名空间数判断删除中的成员能否真正移除。
    pending_map.track_deleting_gws(group_key, *subsystems, propose);
    _propose_pending |= propose;
  }

  // 只有法定人数中的监视器都支持差量信标才能自动发布该能力。
  if (mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    /* only automatically upgrade once: */
    // 历史位一旦置位，后续周期就不会覆盖管理员的手动关闭。
    if ((pending_map.ever_enabled_features & NVMeofGwMap::FLAG_BEACONDIFF) == 0) {
      // 同时记录曾经启用和当前发布两个事实。
      pending_map.ever_enabled_features |= NVMeofGwMap::FLAG_BEACONDIFF;
      pending_map.published_features |= NVMeofGwMap::FLAG_BEACONDIFF;
      dout(4) << " Updating map to enable beacon-diff, features "
              << pending_map.published_features << dendl;
      // 即使本轮没有网关状态变化，也要提交新能力。
      _propose_pending = true;
    }
  }

  // Periodically: take care of not handled ANA groups
  // 周期扫描为信标触发的接管检查提供兜底。
  pending_map.handle_abandoned_ana_groups(propose);
  _propose_pending |= propose;

  // 任一阶段有待提交变更就发起一次提案。
  if (_propose_pending) {
    dout(10) << "propose pending " <<dendl;
    // 交给 PaxosService 编码，订阅发送要等已提交版本重新装载。
    propose_pending();
  }
}

// 根据当前全局版本与配置的保留数量计算裁剪边界。
version_t NVMeofGwMon::get_trim_to() const
{
  // we don't actually need *any* old states, but keep a few.
  int64_t max = g_conf().get_val<int64_t>("mon_max_nvmeof_epochs");
  // 版本数量超过保留窗口才做减法。
  if (map.epoch > max) {
    return map.epoch - max;
  }
  // 仍在窗口内时不请求裁剪。
  return 0;
}

/**
 * restore_pending_map_info
 * function called during new paxos epochs
 * function called to restore in pending map all data that is not serialized
 * to paxos peons. Othervise it would be overriden in "pending_map = map"
 * currently "allow_failovers_ts", "last_gw_down_ts",
 * "last_gw_map_epoch_valid", "beacon_sequence", "beacon_index" variables are restored
 */
// 在新草稿中按原身份接回不会随映射完整恢复的运行信息。
void NVMeofGwMon::restore_pending_map_info(NVMeofGwMap & tmp_map) {
  // 旧草稿提供运行进度，新草稿决定哪些网关仍然存在。
  for (auto& created_map_pair: tmp_map.created_gws) {
    auto group_key = created_map_pair.first;
    NvmeGwMonStates& gw_created_map = created_map_pair.second;
    for (auto& gw_created_pair: gw_created_map) {
      auto gw_id = gw_created_pair.first;
      // 按组取得新成员表，查找网关时避免按名字创建新成员。
      auto& pending_gws_states = pending_map.created_gws[group_key];
      auto  gw_state = pending_gws_states.find(gw_id);
      // 跳过已经移除的网关，不能因恢复心跳而将其复活。
      if (gw_state == pending_gws_states.end()) {
        continue;
      }
      // restore not persistent information upon new epochs, including an
      // already expired value, so the expiration is handled (once)
      // by consume_expired_skip_failovers()
      // 已过期的期限也交给到期扫描消费，避免漏掉接管机会。
      pending_map.created_gws[group_key][gw_id].allow_failovers_ts =
        gw_created_pair.second.allow_failovers_ts;
      // 保留下线时间以判断后续启动与故障的间隔。
      pending_map.created_gws[group_key][gw_id].last_gw_down_ts =
          gw_created_pair.second.last_gw_down_ts;
      // 保留恢复后的回切等待窗口。
      pending_map.created_gws[group_key][gw_id].delay_failbacks_ts =
          gw_created_pair.second.delay_failbacks_ts;
      // 沿用上次信标对组版本的确认结果。
      pending_map.created_gws[group_key][gw_id].last_gw_map_epoch_valid =
	  gw_created_pair.second.last_gw_map_epoch_valid;
      // 应答计数跨提案累计，避免每次换版都从零开始。
      pending_map.created_gws[group_key][gw_id].beacon_index =
            gw_created_pair.second.beacon_index;
      // 序列号和乱序标志一起恢复，防止在不完整基线上应用差量。
      pending_map.created_gws[group_key][gw_id].beacon_sequence =
            gw_created_pair.second.beacon_sequence;
      pending_map.created_gws[group_key][gw_id].beacon_sequence_ooo =
            gw_created_pair.second.beacon_sequence_ooo;
    }
  }
}

// 为下一次 Paxos 更新准备一份可独立修改的映射。
void NVMeofGwMon::create_pending()
{
  // 覆盖前保留旧草稿中的本地运行信息。
  NVMeofGwMap tmp_map = pending_map;
  // 以已经提交的内容为准，避免延续未提交的配置修改。
  pending_map = map;// deep copy of the object
  // 只为仍可匹配的成员恢复运行进度。
  restore_pending_map_info(tmp_map);
  // 预留下一个全局版本，组版本由各自的变更路径维护。
  pending_map.epoch++;
  dout(10) << " pending " << pending_map  << dendl;
}

// 编码前补齐已有成员但缺少组版本的记录。
void NVMeofGwMon::recreate_gw_epoch() {
  //check pending map - if exists group_key but no gw_epoch[group_key]
  //- create it and assign to epoch (offset)
  // 检查每个组，已存在的组版本不随其他组提交而改写。
  for (auto& created_map_pair: pending_map.created_gws) {
    auto group_key = created_map_pair.first;
    // 缺项才用下一次全局提交的版本作起点。
    if (pending_map.gw_epoch.find(group_key) ==
        pending_map.gw_epoch.end()) {
      pending_map.gw_epoch[group_key] = pending_map.epoch;
      dout(10) << "recreated gw epoch for group " << group_key
           << " set epoch " << pending_map.epoch << dendl;
    }
  }
}

// 把完整网关映射和最新版本指针放入同一笔监视器事务。
void NVMeofGwMon::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << dendl;
  // 待提交全局版本必须紧接当前已提交版本，跳号会触发断言。
  ceph_assert(get_last_committed() + 1 == pending_map.epoch);
  bufferlist bl;
  // 以法定人数支持的连接特性决定嵌套结构的编码方式。
  uint64_t features = mon.get_quorum_con_features();
  {
    // 先补组版本，让解码后的订阅检查具备比较依据。
    recreate_gw_epoch();
  }
  // 序列化领导者合并后的整图，信标差量已在此前应用。
  pending_map.encode(bl, features);
  dout(10) << " has BEACON_DIFF: "
       <<  mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF) << dendl;
  // 按版本写入事务，此时其他监视器尚不能据此发送新图。
  put_version(t, pending_map.epoch, bl);
  // 同一事务记录最新版本，刷新时用它定位上面的数据。
  put_last_committed(t, pending_map.epoch);

  //health
  auto& checks = get_health_checks_pending_writeable();
  pending_map.get_health_checks(&checks);
}

// 只在提交版本改变时装载完整映射并通知订阅者。
void NVMeofGwMon::update_from_paxos(bool *need_bootstrap)
{
  // 读取本服务提交进度，不能拿本地草稿版本作为发布依据。
  version_t version = get_last_committed();
  dout(20) << " has BEACON_DIFF: "
           << mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)
		   << dendl;
  // 同一版本重复刷新无需重新解码或扫描订阅。
  if (version != map.epoch) {
    dout(10) << " NVMeGW loading version " << version
	     << " " << map.epoch << dendl;
    bufferlist bl;
    // 按提交指针取回对应的全量数据。
    int err = get_version(version, bl);
    // 已提交版本缺失会触发断言，不能继续发布旧内容。
    ceph_assert(err == 0);

    auto p = bl.cbegin();
    // 原地更新订阅读取的映射，保留所属监视器指针。
    map.decode(p);
    if (!mon.is_leader()) {
      dout(10) << "leader map: " << map <<  dendl;
    }
    // 领导者和跟随者在应用版本后都检查各自连接上的订阅。
    check_subs(true);
  }
}

// 从已提交成员的信标地址反查订阅连接对应的组和网关。
bool NVMeofGwMon::get_gw_by_addr(const entity_addr_t &sub_addr,
     NvmeGwId &gw_id, NvmeGroupKey& group_key)
{
  // 地址查询遍历所有组，输出键随候选成员变化。
  for (auto& created_map_pair: map.created_gws) {
     group_key = created_map_pair.first;
     NvmeGwMonStates& gw_created_map = created_map_pair.second;
     for (auto& gw_created_pair: gw_created_map) {
       gw_id = gw_created_pair.first;
       // 跳过仅创建的成员，其余成员要求整个地址向量与连接地址匹配。
       if ((gw_created_pair.second.availability !=
          gw_availability_t::GW_CREATED) &&
          (gw_created_pair.second.addr_vect == entity_addrvec_t(sub_addr))) {
         dout(10) << "found gw-vect " << gw_created_pair.second.addr_vect
               << " GW " << gw_id << " group-key " << group_key <<  dendl;
         // 首个匹配项确定单播目标。
         return true;
       }
     }
  }
  // 未命中时输出键不代表有效成员，调用方不会推进订阅。
  return false;
}

/**
 * check_sub_unconditional
 *
 * Unconditionally sends the next map to the subscription without referring
 * to the gw_epoch map.  Used until mon quorum supports NVMEOFHAMAP
 */
// 兼容发送路径按全局版本满足订阅，不筛选单个网关。
void NVMeofGwMon::check_sub_unconditional(Subscription *sub)
{
  dout(10) << "sub->next , map-epoch " << sub->next
	   << " " << map.epoch << dendl;
  // 请求的起始版本尚未提交时保留原订阅等待。
  if (sub->next <= map.epoch)
  {
    dout(10) << "Sending map to subscriber " << sub->session->con
	     << " " << sub->session->con->get_peer_addr() << dendl;
    // 把整图转换为客户端状态交给连接发送。
    sub->session->con->send_message2(make_message<MNVMeofGwMap>(map));

    // 一次性订阅在交给连接后移除，无需等待对端回执。
    if (sub->onetime) {
      mon.session_map.remove_sub(sub);
    } else {
      // 持续订阅下次从更高的全局版本开始。
      sub->next = map.epoch + 1;
    }
  }
}

// 将订阅起点与目标组版本比较，只向匹配连接发送该网关的状态。
void NVMeofGwMon::check_sub(Subscription *sub)
{
  // 新订阅在会话表锁释放后进入此处，按连接地址读取已提交成员。
  NvmeGwId gw_id;
  NvmeGroupKey group_key;
  // 先按对端地址匹配，尚未登记地址时保留订阅。
  if (get_gw_by_addr(sub->session->con->get_peer_addr(),
      gw_id, group_key)) {
    dout(10) << "sub->next(epoch) " << sub->next << " map.gw_epoch "
       << map.gw_epoch[group_key] << dendl;
    // 其他组引起的全局换版不会单独满足这个条件。
    if (sub->next <= map.gw_epoch[group_key]) {
      dout(4) << "Send unicast map to GW "<< gw_id << dendl;
      NVMeofGwMap unicast_map;
      // 切片仅含目标网关，但保留它对各 ANA 组的状态。
      unicast_map.created_gws[group_key][gw_id]
          = map.created_gws[group_key][gw_id];
      // respond with a map slice correspondent to the same GW
      // 消息头使用目标组的进度，与持续订阅的下一起点一致。
      unicast_map.epoch =  map.gw_epoch[group_key];//map.epoch;
      // 客户端还需据此判断后续是否发送差量信标。
      unicast_map.published_features =  map.published_features;
      // 消息构造时转换客户端视图，入队不代表网关已经应用。
      sub->session->con->send_message2(make_message<MNVMeofGwMap>(unicast_map));
      // 单次请求发出即移除，后续不能再访问该订阅。
      if (sub->onetime) {
        mon.session_map.remove_sub(sub);
      } else {
        // 持续订阅跳过本次已经发送的组版本。
        sub->next = map.gw_epoch[group_key] + 1;
      }
    }
  }
}

// 每次装载新版本后复查本监视器登记的网关订阅。
void NVMeofGwMon::check_subs(bool t)
{
  // 订阅名必须与网关客户端调用 sub_want 时使用的名称相同。
  const std::string type = "NVMeofGw";
  dout(10) <<  "count " << mon.session_map.subs.count(type) << dendl;

  // 没有订阅时直接退出，避免用下标创建空入口。
  if (mon.session_map.subs.count(type) == 0) {
    return;
  }
  // 各连接的起始版本和一次性标志互相独立。
  for (auto sub : *(mon.session_map.subs[type])) {
    dout(10) << " dump subscriber peer_addr : "
       << sub->session->con->get_peer_addr() <<  dendl;
    {
      // 当前调用始终走按地址和组版本筛选的路径。
      check_sub(sub);
    }
  }
}

// 在转给领导者前先处理可本地完成的请求。
bool NVMeofGwMon::preprocess_query(MonOpRequestRef op)
{
  dout(20) << dendl;

  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MNVMEOF_GW_BEACON:
    // 信标需要更新领导者的本地计时记录，预处理不会消费它。
    return preprocess_beacon(op);

  case MSG_MON_COMMAND:
    try {
      // 只读查询可以在这里完成，写命令继续流转。
      return preprocess_command(op);
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      // 参数类型错误立即回报，返回真阻止再次分派。
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }

  default:
    // 不支持的消息标记为无需回复，结束预处理。
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
  return false;
}

// 在领导者上区分信标和管理命令，返回值决定是否继续安排提案。
bool NVMeofGwMon::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MNVMEOF_GW_BEACON:
    // 信标可能只刷新计时并直接应答。
    return prepare_beacon(op);

  case MSG_MON_COMMAND:
    try {
      // 命令修改草稿后可登记等待提交的回复。
      return prepare_command(op);
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      // 参数异常已回报给发起方，此次不申请提案。
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return false; /* nothing to propose! */
    }

  default:
    // 未知消息既不等待应答也不提交变更。
    mon.no_reply(op);
    dout(1) << "Unhandled message type " << m->get_type() << dendl;
    return false; /* nothing to propose! */
  }
}

bool NVMeofGwMon::nvme_gw_show_command(ceph::Formatter* f, bufferlist &rdata, const std::string  &pool,
                                      const std::string &group) {
  auto group_key = std::make_pair(pool, group);
  std::stringstream sstrm ("");
  dout(10) << "nvme-gw show  pool " << pool << " group " << group << dendl;

  f->open_object_section("common");
  f->dump_unsigned("epoch", map.epoch);
  f->dump_string("pool", pool);
  f->dump_string("group", group);
  f->dump_bool("beacon_diff_enabled",
               map.published_features & NVMeofGwMap::FLAG_BEACONDIFF);
  {
    f->dump_string("features", "LB");
    if (map.created_gws[group_key].size()) {
      time_t seconds_since_1970 = time(NULL);
      uint32_t index = ((seconds_since_1970/60) %
           map.created_gws[group_key].size());
      auto it = map.created_gws[group_key].begin();
      std::advance(it, index);
      f->dump_unsigned("rebalance_ana_group", it->second.ana_grp_id + 1);
    }
  }
  f->dump_unsigned("num gws", map.created_gws[group_key].size());
  if (map.gw_epoch.find(group_key) != map.gw_epoch.end())
    f->dump_unsigned("GW-epoch", map.gw_epoch[group_key]);
  if (map.created_gws[group_key].size() != 0) {
    sstrm << "[ ";
    NvmeGwId gw_id;
    BeaconSubsystems   *subsystems = NULL;
    for (auto& gw_created_pair: map.created_gws[group_key]) {
      gw_id = gw_created_pair.first;
      auto& st = gw_created_pair.second;
      if (st.availability != gw_availability_t::GW_DELETING) {
        // not show ana group of deleting gw in the list -
        // it is information for the GW used in rebalancing process
        sstrm << st.ana_grp_id+1 << " ";
      }
      if (st.availability == gw_availability_t::GW_AVAILABLE) {
        subsystems = &st.subsystems;
      }
    }
    sstrm << "]";
    f->dump_string("Anagrp list", sstrm.str());
    std::map<NvmeAnaGrpId, uint16_t> num_ns;
    uint16_t total_ns = 0;
    if (subsystems && subsystems->size()) {
      for (auto & subs_it:*subsystems) {
        for (auto & ns :subs_it.namespaces) {
          if (num_ns.find(ns.anagrpid) == num_ns.end()) num_ns[ns.anagrpid] = 0;
            num_ns[ns.anagrpid] +=1;
            total_ns += 1;
        }
      }
    }
    f->dump_unsigned("num-namespaces", total_ns);
    f->open_array_section("Created Gateways:");
    uint32_t i = 0;
    for (auto& gw_created_pair: map.created_gws[group_key]) {
      auto& gw_id = gw_created_pair.first;
      auto& state = gw_created_pair.second;
      i = 0;
      f->open_object_section("stat");
      f->dump_string("gw-id", gw_id);
      f->dump_unsigned("anagrp-id",state.ana_grp_id+1);
      f->dump_string("location", state.location);
      bool cleanup_in_process;
      bool is_disaster = map.is_location_in_disaster
	             (group_key, state.location, cleanup_in_process);
      if (is_disaster) {
        std::string disaster_state = (cleanup_in_process) ? "Disaster-cleanup":
	                              "Disaster";
        f->dump_string("disaster state", disaster_state);
      }
      std::string admin_state = (state.gw_admin_state ==
	    gw_admin_state_t::GW_ADMIN_ENABLED) ? "ENABLED" : "DISABLED";
      f->dump_string("admin state", admin_state);
      f->dump_unsigned("num-namespaces", num_ns[state.ana_grp_id+1]);
      f->dump_unsigned("performed-full-startup", state.performed_full_startup);
      std::stringstream  sstrm1;
      sstrm1 << state.availability;
      f->dump_string("Availability", sstrm1.str());
      uint32_t num_listeners = 0;
      if ((state.availability == gw_availability_t::GW_AVAILABLE) ||
          (state.availability == gw_availability_t::GW_CREATED)) {
        for (auto &subs: state.subsystems) {
          num_listeners += subs.listeners.size();
        }
        f->dump_unsigned("num-listeners", num_listeners);
      }
      sstrm1.str("");
      for (auto &state_itr: map.created_gws[group_key][gw_id].sm_state) {
        sstrm1 << " " << state_itr.first + 1 << ": "
               << state.sm_state[state_itr.first];
        if (++i < map.created_gws[group_key][gw_id].sm_state.size())
          sstrm1<<  ", ";
      }
      f->dump_string("ana states", sstrm1.str());
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
  return true;
}

// 先解析命令并分离可直接读取现有映射的查询。
bool NVMeofGwMon::preprocess_command(MonOpRequestRef op)
{
  dout(10) << dendl;
  auto m = op->get_req<MMonCommand>();
  std::stringstream sstrm;
  bufferlist rdata;
  string rs;
  int err = 0;
  cmdmap_t cmdmap;
  // 无法解析的命令在进入写路径前结束。
  if (!cmdmap_from_json(m->cmd, &cmdmap, sstrm))
  {
    string rs = sstrm.str();
    dout(4) << "Error : Invalid command "  << m->cmd
	    << "Error " << rs << dendl;
    // 将解析错误连同当前提交版本返回。
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  dout(10) << "MonCommand : "<< prefix <<  dendl;
  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));
  if (!f) {
    f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
  }
  if (prefix == "nvme-gw show-all") {
    f->open_array_section("gateways");
    for (auto &[group_key, gws_states]:map.created_gws) {
      nvme_gw_show_command(f.get(), rdata, group_key.first, group_key.second);
    }
    f->close_section(); // gateways

    f->flush(rdata);
    sstrm.str("");
    getline(sstrm, rs);
    mon.reply_command(op, err, rs, rdata, get_last_committed());
    return true;
  } else if (prefix == "nvme-gw show") {
    std::string  pool, group;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    nvme_gw_show_command(f.get(), rdata, pool, group);
    f->flush(rdata);
    sstrm.str("");
    getline(sstrm, rs);
    mon.reply_command(op, err, rs, rdata, get_last_committed());
    return true;
  } else if (prefix == "nvme-gw listeners") {
    std::string  pool, group;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    auto group_key = std::make_pair(pool, group);
    dout(10) << "nvme-gw listeners pool " << pool << " group " << group << dendl;

    f->open_object_section("common");
    f->dump_unsigned("epoch", map.epoch);
    f->dump_string("pool", pool);
    f->dump_string("group", group);

    f->dump_unsigned("num gws", map.created_gws[group_key].size());
    if (map.gw_epoch.find(group_key) != map.gw_epoch.end())
      f->dump_unsigned("GW-epoch", map.gw_epoch[group_key]);
    if (map.created_gws[group_key].size() == 0) {
      f->close_section();
      f->flush(rdata);
      sstrm.str("");
    } else {
      get_gw_listeners(f.get(), group_key); 
      f->close_section();
      f->flush(rdata);
      sstrm.str("");
    }
    getline(sstrm, rs);
    mon.reply_command(op, err, rs, rdata, get_last_committed());
    return true;
  }
  // 未被查询分支消费的命令留给领导者执行。
  return false;
}

void NVMeofGwMon::get_gw_listeners(Formatter *f, std::pair<std::string, std::string>& group_key){
  std::map<std::string, std::list<std::pair<BeaconListener, std::string>>> subsystem_listeners;
  for (auto& gw_created_pair: map.created_gws[group_key]) {
    auto& gw_id = gw_created_pair.first;
    auto& state = gw_created_pair.second;
    if (state.availability == gw_availability_t::GW_AVAILABLE) {
      for (auto &subs: state.subsystems) {
        auto& lst = subsystem_listeners[subs.nqn];
        for (auto& listener : subs.listeners) {
            lst.push_back({listener, gw_id});
        }
      }
    }
  }
  f->open_object_section("Created listeners");
  for (auto& listener_pair: subsystem_listeners) {
    auto& subsystem_nqn = listener_pair.first;
    auto& listeners = listener_pair.second;
    f->open_array_section(subsystem_nqn);
    for (auto& [listener, gw_id] : listeners) {
      f->open_object_section("stat");
      f->dump_string("address_family", listener.address_family);
      f->dump_string("address", listener.address);
      f->dump_string("svcid", listener.svcid);
      f->dump_string("gw_id", gw_id);
      f->close_section();
    }
    f->close_section();
  }
  f->close_section(); 
}

// 在领导者的草稿上执行命令，区分业务返回码和是否等待提交。
bool NVMeofGwMon::prepare_command(MonOpRequestRef op)
{
  dout(10)  << dendl;
  auto m = op->get_req<MMonCommand>();
  int rc;
  std::stringstream sstrm;
  bufferlist rdata;
  string rs;
  // 最终回复使用 err，分支内部的 rc 只有显式转存才影响应答码。
  int err = 0;
  cmdmap_t cmdmap;
  // 默认直接回复，只有确需提交的分支才切换到异步应答。
  bool response = false;

  // 再次解析原始命令，解析失败直接向请求方报告参数错误。
  if (!cmdmap_from_json(m->cmd, &cmdmap, sstrm))
  {
    string rs = sstrm.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    // 此处返回真会进入服务的提案判断，通常预处理已拦截此错误。
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  // 用命令前缀选择要修改的网关或组级配置。
  const auto prefix = cmd_getval_or<string>(cmdmap, "prefix", string{});

  dout(10) << "MonCommand : "<< prefix <<  dendl;
  if (prefix == "nvme-gw create" || prefix == "nvme-gw delete") {
    std::string id, pool, group;

    // 创建和删除共用网关名、池名和组名三个定位参数。
    cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    // 池名在前，避免同名组跨池共享成员。
    auto group_key = std::make_pair(pool, group);
    dout(10) << " id "<< id <<" pool "<< pool << " group "<< group << dendl;
    if (prefix == "nvme-gw create") {
      // 先尝试复用删除中的成员，否则分配新的 ANA 组号。
      rc = pending_map.cfg_add_gw(id, group_key,
		   mon.get_quorum_con_features());
      // 组号容量已满时将失败码传给命令应答。
      if (rc == -EINVAL) {
	err = rc;
	dout (4) << "Error: GW cannot be created " << id
		 << " " << pool << " " << group << "  rc " << rc << dendl;
	sstrm.str("");
      }
    } else {
      // 删除先登记删除态，通常还需等待命名空间迁走。
      rc = pending_map.cfg_delete_gw(id, group_key);
      // 只有命中已有网关才继续处理其原先承载的路径。
      if (rc == 0) {
        bool propose = false;
        // Simulate  immediate Failover of this GW
        // 撤销本地心跳跟踪并按下线事件处理各 ANA 组。
        process_gw_down(id, group_key, propose);
        // 整组都在删除时已无人继续报告迁移进度，直接尝试清理。
        pending_map.check_all_gws_in_deleting_state(id, group_key);
      // 删除不存在的成员按幂等成功回复。
      } else if (rc == -EINVAL) {
	dout (4) << "Error: GW not found in the database " << id << " "
		 << pool << " " << group << "  rc " << rc << dendl;
	err = 0;
	sstrm.str("");
      }
    }
    // propose pending would be generated by the PaxosService
    // 重复创建和无效操作均不登记提交回调。
    if ((rc != -EEXIST) && (rc != -EINVAL)) {
      response = true;
    }
  }
  else if (prefix == "nvme-gw enable" || prefix == "nvme-gw disable") {

    std::string id, pool, group;
    // 管理状态只针对指定池和组内的单个网关。
    cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    auto group_key = std::make_pair(pool, group);
    dout(10) << " id "<< id <<" pool "<< pool << " group "<< group
             << " " << prefix << dendl;
    // 将命令方向转换为管理状态，与信标上报的可用性分开。
    gw_admin_state_t set =  (prefix == "nvme-gw enable") ?
             gw_admin_state_t::GW_ADMIN_ENABLED :
             gw_admin_state_t::GW_ADMIN_DISABLED;
    bool propose = false;
    // 禁用在线网关还会触发下线处理。
    rc = pending_map.cfg_admin_state_change(id, group_key, set, propose);
    // 找不到目标时返回参数错误。
    if (rc == -EINVAL) {
      err = rc;
      dout (4) << "Error: GW cannot be set to admin state " << id
          << " " << pool << " " << group << "  rc " << rc << dendl;
      sstrm.str("");
    }
    // propose pending would be generated by the PaxosService
    // 重复设置同一状态成功但无需等待新版本。
    if (rc == 0 && propose == true) {
      response = true;
    }

  } else if (prefix == "nvme-gw ok-to-stop") {
    std::string  pool, group, id;
    // 默认只探测，调用方可要求检查通过后同时禁用。
    bool disable_if_ok = false;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    // 是否提供标识决定检查单个网关还是整组停机余量。
    bool gw_present = cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "disable-if-ok", disable_if_ok);
    bool propose = false;
    auto group_key = std::make_pair(pool, group);
    dout(10) << prefix << " pool " << pool << " group " << group
             << " present gw " << gw_present << " gw-id " << id
             << " disable if ok " << disable_if_ok << dendl;
    // 让检查和可选的禁用共用同一版草稿。
    rc = pending_map.is_ok_to_stop(group_key, id, gw_present,
                                   disable_if_ok, propose);
    // 保留检查返回的具体错误，未定制文字时由公共出口补充。
    if (rc != 0) {
      err = rc;
      // 指定网关时可区分目标缺失、参数错误及已经禁用。
      if (gw_present) {
        dout (4) << "Error: GW cannot be stopped " << id
                 << " " << pool << " " << group << "  rc " << rc << dendl;
        if (rc == -ENOENT) {
          sstrm << "gateway '" << id << "' not found";
        } else if (rc==-EINVAL) {
          sstrm << "gateway '" << id << "' is unsafe to stop";
        } else if (rc== -EALREADY ) {
          sstrm << "gateway '" << id << "' is already disabled";
        }
      } else {
        dout (4) << "Error: GWs cannot be stopped "
                 << pool << " " << group << " rc " << rc << dendl;
        sstrm << "unsafe to stop";
      }
    } else {
      if (gw_present) {
        sstrm << "gateway '" << id << "' is safe to stop";
      } else {
        sstrm << "safe to stop";
      }
    }
    // propose pending would be generated by the PaxosService
    // 单纯探测直接应答，实际改变管理状态才等待提交。
    if (rc == 0 && propose == true) {
      dout(4) << "response = true" << dendl;
      response = true;
    }
  } else if (prefix == "nvme-gw set-location") {

    std::string id, pool, group, location;
    // 位置绑定以池、组和网关为范围。
    cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    cmd_getval(cmdmap, "location", location);
    auto group_key = std::make_pair(pool, group);
    dout(10) << " id "<< id <<" pool "<< pool << " group "<< group
             <<" location "<< location << dendl;
    bool propose = false;
    // 修改位置前核对已有绑定，位置数量校验当前始终放行。
    rc = pending_map.cfg_set_location(id, group_key, location, propose);
    // 将无效位置或已有绑定的错误传回调用者。
    if (rc == -EINVAL || rc == -EEXIST) {
      err = rc;
      dout (4) << "Error: GW cannot  set location " << id
           << " " << pool << " " << group << "  rc " << rc << dendl;
      sstrm.str("");
      if (rc == -EEXIST) {
        sstrm.str("The location is already set");
      }
    }
    // propose pending would be generated by the PaxosService
    // 只有成功写入位置变更才安排提案。
    if (rc == 0 && propose == true) {
      response = true;
    }
  } else if (prefix == "nvme-gw disaster-set") {
    std::string id, pool, group, location;
    bool propose = false;
    // 灾难状态以组内位置为单位，无需指定单个网关。
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    cmd_getval(cmdmap, "location", location);
    auto group_key = std::make_pair(pool, group);
    dout(10) << id <<" pool "<< pool << " group "<< group
             <<" location "<< location << dendl;
    // 只有该位置已配置且没有可用网关时才能标记受灾。
    rc = pending_map.cfg_location_disaster_set(group_key,
                     location, propose);
    // 区分无效目标、重复操作与集群能力不足。
    if (rc == -EINVAL || rc == -EEXIST || rc == -EOPNOTSUPP) {
      err = rc;
      sstrm.str("");
      if (rc == -EEXIST) {
        sstrm.str("command already set please wait until completed");
      } else if (rc == -EINVAL) {
        sstrm.str("command cannot be executed");
      } else if (rc == -EOPNOTSUPP) {
        sstrm.str("command not supported");
      }
    }
    // 受灾标记产生变更后再等提交回复。
    if (rc == 0 && propose == true) {
      response = true;
    }
  } else if (prefix == "nvme-gw disaster-clear") {
      std::string pool, group, location;
      bool propose = false;
      // 恢复命令与受灾命令使用相同的组和位置键。
      cmd_getval(cmdmap, "pool", pool);
      cmd_getval(cmdmap, "group", group);
      cmd_getval(cmdmap, "location", location);
      auto group_key = std::make_pair(pool, group);
      dout(10) << " pool "<< pool << " group "<< group
               <<" location "<< location << dendl;
      // 由映射决定能否进入恢复阶段，命令成功不代表所有路径已回迁。
      rc = pending_map.cfg_location_disaster_clear(group_key,
                       location, propose);
      // 保留映射返回的失败原因供命令端判断。
      if (rc == -EINVAL || rc == -EEXIST || rc == -EOPNOTSUPP) {
        err = rc;
        sstrm.str("");
        if (rc == -EEXIST) {
          sstrm.str("command already set please wait until completed");
        } else if (rc == -EINVAL) {
          sstrm.str("command cannot be executed");
        } else if (rc == -EOPNOTSUPP) {
          sstrm.str("command not supported");
        }
      }
      // 恢复阶段发生变更才需要等待下一版本。
      if (rc == 0 && propose == true) {
        response = true;
      }
    } else if (prefix == "nvme-gw set") {
      std::string choice, value;
      // 取出功能名和目标值，当前分支只识别差量信标。
      cmd_getval(cmdmap, "var", choice);
      cmd_getval(cmdmap, "val", value);
      if (choice == "beacon-diff") {
        bool propose = false;
        dout(10) << "Command "<< prefix << " " << choice
                 << " " << value << dendl;
        // 非法值在此只设置局部 rc 和提示，公共回复仍使用 err。
        if (value != "enable" && value != "disable") {
          rc = -EINVAL;
          sstrm.str("command not permitted - illegal value");
        } else {
          bool command = (value == "enable") ? true: false;
          // 修改映射向网关公布的能力位。
          rc = pending_map.cfg_enable_disable_beacon_diff(command, propose);
          // 法定人数能力不足时将不支持错误写入实际应答码。
          if (rc == -EOPNOTSUPP) {
            err = rc;
            sstrm.str("");
            if (rc == -EOPNOTSUPP) {
              sstrm.str("command not supported");
            }
          }
          // 功能开关确有变化时才走提交回调。
          if (rc == 0 && propose == true) {
            response = true;
          }
        }
      } else {
         // 未识别的配置项也只写局部 rc 和提示。
         rc = -EPERM;
         sstrm.str("command not permitted - illegal choice");
      }
    }
  getline(sstrm, rs);
  // 未登记等待的命令在当前版本上同步收尾。
  if (response == false) {
    // 对没有专用错误文字的负返回码补充系统说明。
    if (err < 0 && rs.length() == 0) {
      rs = cpp_strerror(err);
      dout(10) << "Error command  err : "<< err  << " rs-len: "
               << rs.length() <<  dendl;
    }
    // 此路径不等待新的 Paxos 版本。
    mon.reply_command(op, err, rs, rdata, get_last_committed());
  } else {
    // 回调持有请求，提交刷新后回复，遇到 EAGAIN 重新分派，取消则退出。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
       get_last_committed() + 1));
  }
  // 返回真让 PaxosService 安排产生回调所等待的下一版本。
  return response;
}

// 将主动下线与删除命令汇入同一条故障处理路径。
void NVMeofGwMon::process_gw_down(const NvmeGwId &gw_id,
   const NvmeGroupKey& group_key, bool &propose_pending)
{
  // 使用和心跳登记一致的复合键，避免影响其他组的同名成员。
  LastBeacon lb = {gw_id, group_key};
  auto it = last_beacon.find(lb);
  // 已有跟踪记录才删除，避免后续再次因超时触发下线。
  if (it != last_beacon.end()) {
    last_beacon.erase(it);
  }
  // 即使没有计时记录，仍按映射中的实际状态处理。
  pending_map.process_gw_map_gw_down(gw_id, group_key, propose_pending);
}

// 预处理不在跟随者上修改心跳或判断增量是否连续。
bool NVMeofGwMon::preprocess_beacon(MonOpRequestRef op)
{
  auto m = op->get_req<MNVMeofGwBeacon>();
  const BeaconSubsystems& sub = m->get_subsystems();
  dout(15) << "beacon from " << m->get_type()
	   << " GW : " << m->get_gw_id()
	   << " num subsystems " << sub.size() <<  dendl;

  // allways  return false to call leader's prepare beacon
  // 返回假使请求进入领导者的准备阶段。
  return false;
}

// 为即时应答选择客户端可与订阅消息比较的版本。
epoch_t NVMeofGwMon::get_ack_map_epoch(bool gw_created,
    const NvmeGroupKey& group_key) {
  epoch_t rc;
  // 未登记的启动请求得到版本为零的空图。
  if (!gw_created) {
    rc = 0;
  // 已知组优先使用已提交的组版本。
  } else if (map.gw_epoch.find(group_key) != map.gw_epoch.end()) {
    rc = map.gw_epoch[group_key];
  } else { // feature bit NVMEOFHAMAP was not applied
    // 旧映射尚无组版本时退回全局版本。
    rc = map.epoch;
  }
  return rc;
}

// 构造信标即时应答，状态来源和应答版本分别选择。
void NVMeofGwMon::do_send_map_ack(MonOpRequestRef op,
	bool gw_created, bool gw_propose,
    uint64_t stored_sequence, bool is_correct_sequence,
    const NvmeGroupKey& group_key, const NvmeGwId &gw_id) {
  /* always send beacon ack to gw in Created state,
   * it should be temporary state
   * if epoch-filter-bit: send ack to beacon in case no propose
   * or if changed something not relevant to gw-epoch
  */
  NVMeofGwMap ack_map;
  // 未登记成员保持空切片，不通过下标创建网关。
  if (gw_created) {
	NvmeGwMonState& pending_gw_map = pending_map.created_gws[group_key][gw_id];
    // respond with a map slice correspondent to the same GW
    // 本轮有网关提案时取草稿状态，否则取已提交成员。
    ack_map.created_gws[group_key][gw_id] = (gw_propose) ? //avail = CREATED
      pending_gw_map : map.created_gws[group_key][gw_id];
    // 序列进度可在两次提交之间变化，始终采用草稿中的值。
    ack_map.created_gws[group_key][gw_id].beacon_sequence =
      pending_gw_map.beacon_sequence;
    // 应答也携带当前草稿公布的差量能力。
    ack_map.published_features = pending_map.published_features;
    // 乱序时不能把刚收到的序列当成已接受进度。
    if (!is_correct_sequence) {
      dout(4) << " GW " << gw_id <<
      " sending ACK due to receiving beacon_sequence out of order" << dendl;
      // 返回最后接受的序列并标记乱序，客户端据此重设下一序列并清空差量基线。
      ack_map.created_gws[group_key][gw_id].beacon_sequence = stored_sequence;
      ack_map.created_gws[group_key][gw_id].beacon_sequence_ooo = true;
    } else {
        // 连续信标的应答不要求客户端重建基线。
        ack_map.created_gws[group_key][gw_id].beacon_sequence_ooo = false;
    }
    if (gw_propose) {
     dout(10) << "GW in Created " << gw_id << " ack map " << ack_map << dendl;
    }
  }
  // 即使用了草稿成员，版本仍由已提交映射或零值给出。
  ack_map.epoch = get_ack_map_epoch(gw_created, group_key);
  if (!gw_created)
    dout(10) << "gw not created, ack map "
             << ack_map << " epoch " << ack_map.epoch << dendl;
  dout(20) << "ack_map, features " << ack_map.published_features << " "
           << ack_map <<dendl;
  // 构造消息时还会过滤删除中和不可用的成员。
  auto msg = make_message<MNVMeofGwMap>(ack_map);
  // 将消息所有权交给回复路径，无需等待本轮提案。
  mon.send_reply(op, msg.detach());
}

/*
 * Any subsystem was added to the Beacon only if it( or it's encapsulated fields)
 * was changed, added or deleted. If nothing changed the beacon did not
 * encode any subsystem.
 * New descriptor was added under the subsystem to describe
 * the change : ADDED, DELETED, CHANGED
 * rules for apply the subsystems to the map:
 * Pass all subsystems in the beacon->sub list
 * if descriptor is ADDED or CHANGED do the following
 * look for subs nqn in the gw.subs list and if found - substitute,
 * if not found - add
 * if descriptor is DELETED do the following
 * look for subs nqn in the gw.subs list and if found - delete
 */
// 按信标头版本更新子系统，并根据合并后的完整内容修正可用性。
int NVMeofGwMon::apply_beacon(const NvmeGwId &gw_id, int affected_version,
        const NvmeGroupKey& group_key, void *msg,
        const BeaconSubsystems& sub, gw_availability_t &avail,
        bool &propose_pending)
{
  bool found = false;
  bool changed = false;
  // 直接修改草稿中的列表，差量中的缺项应保留原值。
  BeaconSubsystems &gw_subs =
                     pending_map.created_gws[group_key][gw_id].subsystems;
  auto &state = pending_map.created_gws[group_key][gw_id];

  // 旧协议每次都提供完整列表。
  if (affected_version == BEACON_VERSION_LEGACY) {
    // 内容一致时连同原有随机标识表一起保留。
    if (gw_subs != sub) {
      dout(10) << "BEACON_DIFF logic not applied."
          "subsystems of GW changed, propose pending " << gw_id << dendl;
      // 替换完整快照后同步旧版隔离所用的标识。
      gw_subs = sub;
      //rebuild  nonce map.
      // 从原始信标取与这份快照配套的标识表。
      state.nonce_map = ((MNVMeofGwBeacon *)msg)->get_nonce_map();
      changed = true;
    }
  } else {
    // 切换到增强协议后清理旧版专用字段。
    if (!state.nonce_map.empty()) {
      dout(4) << "Erase nonce map when Beacon-diff feature enabled for GW "
              << gw_id << dendl;
      state.nonce_map.clear();// no need anymore,used just in compatibility mode
      // 即使本轮没有子系统变更，清理也需要提交。
      propose_pending = true;
    }
    // 乱序后首个通过校验的信标应从空列表开始重建。
    if (state.beacon_sequence_ooo) {
      dout(10) << "Good sequence after out of order detection "
         "sequence "<< state.beacon_sequence << " " << gw_id << dendl;
      // need to clear subsystems for correct calculation of difference
      // 清除旧快照并消费乱序标记，避免保留遗漏的删除项。
      state.subsystems.clear();
      state.beacon_sequence_ooo = false;
      propose_pending = true;
    }

    // 按消息中的顺序逐项应用，空增量不会自行清空已有列表。
    for (auto &subs_it: sub) {
      // 新增和修改都按 NQN 查找，可兼容本机尚无该项的情况。
      if (subs_it.change_descriptor == subsystem_change_t::SUBSYSTEM_ADDED ||
          subs_it.change_descriptor == subsystem_change_t::SUBSYSTEM_CHANGED) {
        // 每条描述单独记录是否命中，不能沿用上一条结果。
        found = false;
        for (auto &gw_subs_it: gw_subs) {
          // 命中时整项替换，连同监听器和命名空间一起更新。
          if (gw_subs_it.nqn == subs_it.nqn) {
            gw_subs_it = subs_it;
            dout(10) << "subsystem changed " << subs_it.nqn << " change descr "
                     << (uint32_t)subs_it.change_descriptor << dendl;
            found = true;
            changed = true;
            // 同一条描述只替换首个匹配项。
            break;
          }
        }
        // 本机没有该 NQN 时追加，后续描述可以直接命中它。
        if (!found) {
          gw_subs.push_back(subs_it);
          changed = true;
          dout(10) << "subsystem added " << subs_it.nqn <<  " change descr "
                 << (uint32_t)subs_it.change_descriptor << dendl;
        }
      }
      else
        // 仅显式删除描述会移除子系统。
        if (subs_it.change_descriptor == subsystem_change_t::SUBSYSTEM_DELETED)
        {
           // 按 NQN 定位，忽略删除描述中其他字段。
           auto it = std::find_if(gw_subs.begin(), gw_subs.end(),
           [&](const auto& gw_subs_it) {
             return gw_subs_it.nqn == subs_it.nqn;
           });
           // 重复删除缺失的条目不会单独触发变更。
           if (it != gw_subs.end()) {
             gw_subs.erase(it);
             dout(10) << "subsystem deleted " << subs_it.nqn << " change descr "
                      << (uint32_t)subs_it.change_descriptor << dendl;
             changed = true;
           }
        }
    }
  }
  // 内容发生变化时先按可用处理，再检查更严格的服务条件。
  if (changed) {
    avail = gw_availability_t::GW_AVAILABLE;
  }
  // 管理禁用优先于信标上报的可用状态。
  if (state.gw_admin_state ==gw_admin_state_t::GW_ADMIN_DISABLED) {
    avail = gw_availability_t::GW_CREATED;
  }
  // 合并后没有子系统时仅保留已创建状态。
  if (gw_subs.size() == 0) {
      avail = gw_availability_t::GW_CREATED;
      dout(10) << "No-subsystems condition detected for GW " << gw_id <<dendl;
    } else {
      bool listener_found = false;
      // 只需一个子系统具备监听器即可通过这项检查。
      for (auto &subs: gw_subs) {
        if (subs.listeners.size()) {
          listener_found = true;
          break;
        }
      }
      // 全部缺少监听器时与没有子系统走同一状态转换。
      if (!listener_found) {
       dout(10) << "No-listeners condition detected for GW " << gw_id << dendl;
       avail = gw_availability_t::GW_CREATED;
      }
    }// for HA no-subsystems and no-listeners are same usecases
  if (avail == gw_availability_t::GW_UNAVAILABLE) {
	  dout(4) << "Warning: UNAVAILABLE gw " << gw_id << dendl;
  }
  // 返回值只反映列表变更，兼容字段清理另经引用传出。
  return (changed == true ? 1:0);
}

// 在领导者汇合启动握手、增量校验、存活判定和即时应答。
bool NVMeofGwMon::prepare_beacon(MonOpRequestRef op)
{
  // 消息分派持有监视器锁，心跳续期与周期扫描不能同时修改本机跟踪表。
  auto m = op->get_req<MNVMeofGwBeacon>();
  // 提取上报序列，用消息头版本决定是否需要校验。
  uint64_t sequence = m->get_sequence();
  int version = m->version;
  uint16_t header_ver =  m->get_header().version;
  dout(10) << "availability " << m->get_availability()
           << " sequence " << sequence << " version " << version
	   << " header version " << header_ver
	   << " GW : " << m->get_gw_id()
	   << " osdmap_epoch " << m->get_last_osd_epoch()
	   << " subsystems " << m->get_subsystems().size() << dendl;

  // 连接对端地址用于后续将订阅关联到本次上报的成员。
  ConnectionRef con = op->get_connection();
  NvmeGwId gw_id = m->get_gw_id();
  // 以池和组限定网关名的查找范围。
  NvmeGroupKey group_key = std::make_pair(m->get_gw_pool(),  m->get_gw_group());
  //"avail" variable will be changed inside the function
  // when it becomes CREATED for several reasons GW's load balance group
  //  is serviced by another GW
  // 保留可修改的可用性副本，后续可能因乱序或没有监听器降级。
  gw_availability_t  avail = m->get_availability();
  // 分别记录内容、计时器及网关状态变化，后者还参与应答判断。
  bool propose = false;
  bool nonce_propose = false;
  bool timer_propose = false;
  bool gw_propose    = false;
  // 此标志表示是否已登记，并非上报状态是否为已创建。
  bool gw_created = true;
  bool correct_sequence = true;
  // only read when correct_sequence is false, which implies
  // put_gw_beacon_sequence_number() set it
  uint64_t stored_sequence = 0;
  NVMeofGwMap ack_map;
  bool epoch_filter_enabled = true; // NVMEOFHAMAP
  // 同时查已提交映射和草稿，不能只凭其中一份接纳普通信标。
  auto& group_gws = map.created_gws[group_key];
  auto gw = group_gws.find(gw_id);
  auto& pend_gws =  pending_map.created_gws[group_key];
  auto pend_gw = pend_gws.find(gw_id);

  // 新建尚未提交或草稿已移除的成员都不满足双重存在条件。
  bool gw_exists = (gw != group_gws.end() && (pend_gw != pend_gws.end()));
  const BeaconSubsystems& sub = m->get_subsystems();
  auto now = ceph::coarse_mono_clock::now();
  // 正常在线信标按配置次数抽样应答，取模要求周期非零。
  int beacons_till_ack =
        g_conf().get_val<uint64_t>("mon_nvmeofgw_beacons_till_ack");
  bool apply_ack_logic = true;
  bool send_ack =  false;

  // 在本条心跳续期前先检查此前的失联和接管期限。
  check_beacon_timeout(now, gw_propose);
  // 已创建信标代表一次启动握手，不按普通增量合并。
  if (avail == gw_availability_t::GW_CREATED) {
    // 尚未登记的启动请求仍走应答出口，返回零版本空图。
    if (!gw_exists) {
      gw_created = false;
      dout(10) << "Warning: GW " << gw_id << " group_key " << group_key
	       << " was not found in the  map.created_gws "
	       << map.created_gws << dendl;
      goto set_propose;
    } else {
      // 已进入删除流程的成员不能靠启动信标重新上线。
      if (pending_map.created_gws[group_key][gw_id].availability ==
	  gw_availability_t::GW_DELETING) {
	  dout(4) << "Beacon from GW in Created while in monitor's"
	             " map it in DELETING state, ignore it"
	          << gw_id << dendl;
	  // 不发送应答并跳过下面的提案标志汇总。
	  mon.no_reply(op);
	  goto false_return; // not sending ack to this beacon
      }
      // 新进程不能继承上次运行的子系统快照。
      pending_map.created_gws[group_key][gw_id].subsystems.clear();
      // 增强版启动信标直接设定序列起点，无需与旧序列连续。
      pending_map.set_gw_beacon_sequence_number(gw_id, header_ver,
            group_key, sequence);
      dout(4) << "GW beacon: Created state - full startup done " << gw_id
	       << " GW state in monitor data-base : "
	       << pending_map.created_gws[group_key][gw_id].availability
	       << dendl;
      // 原先不可用的成员先回到已创建，避免转换客户端视图时被过滤。
      if (pending_map.created_gws[group_key][gw_id].availability ==
          gw_availability_t::GW_UNAVAILABLE) {
        pending_map.created_gws[group_key][gw_id].availability =
          gw_availability_t::GW_CREATED; // prevent sending empty map to this GW after restart
      }
      // 监视器仍认为在线却收到启动握手，按快速重启处理。
      if (pending_map.created_gws[group_key][gw_id].availability ==
	  gw_availability_t::GW_AVAILABLE) {
	dout(1) << " Warning :GW marked as Available in the NVmeofGwMon "
		<< "database, performed full startup - Apply it but don't allow failover!"
		<< gw_id << dendl;
	 // 先退出原有服务状态，再设置后续接管的暂停窗口。
	 pending_map.process_gw_map_gw_pass_to_created
                               (gw_id, group_key, gw_propose);
	 // 为同组网关设置配置指定的等待时间。
	 pending_map.skip_failovers_for_group(group_key);
	 dout(4) << "fast_reboot:set skip-failovers for group " << gw_id << " group "
	 << group_key << dendl;
      // 尚未记录完整启动时才补做启动登记。
      } else if (
	pending_map.created_gws[group_key][gw_id].performed_full_startup ==
	false) {
	// 标记本轮已完成握手，允许接受后续普通信标。
	pending_map.created_gws[group_key][gw_id].performed_full_startup = true;
	// 根据上次下线时间评估是否需要暂缓同组接管。
	pending_map.gw_performed_startup(gw_id, group_key, gw_propose);
	// 用这次握手的连接地址更新订阅匹配依据。
	pending_map.set_addr_vect(gw_id, group_key, con->get_peer_addr());
      }
      LastBeacon lb = {gw_id, group_key};
      // 登记启动心跳后直接判断应答，不执行普通保活流程。
      last_beacon[lb] = now; //Update last beacon
      goto set_propose;
    }
  // gw already created
  } else { // first GW beacon should come with avail = Created
    // if GW reports Avail/Unavail but in monitor's database it is Unavailable
    // 已登记成员的非启动信标才进入序列校验。
    if (gw_exists) {
      // 乱序时保留此前接受的序列供应答使用。
      correct_sequence = pending_map.put_gw_beacon_sequence_number
           (gw_id, header_ver, group_key, sequence, stored_sequence);
      // it means it did not perform "exit" after failover was set by
      // NVMeofGWMon
      // 下线后尚未重新握手却仍报告可用或不可用，要求旧进程退出。
      if ((pending_map.created_gws[group_key][gw_id].availability ==
	   gw_availability_t::GW_UNAVAILABLE) &&
	  (pending_map.created_gws[group_key][gw_id].performed_full_startup ==
	   false) &&
	  (avail == gw_availability_t::GW_AVAILABLE ||
	   avail == gw_availability_t::GW_UNAVAILABLE )) {
	// 携带已知版本但不附成员，区别于未登记时的零版本空图。
	ack_map.epoch = get_ack_map_epoch(true, group_key);
	dout(1) << "Send empty map. Force gw to exit: first beacon in state "
		<< avail << " GW " << gw_id << dendl;
	auto msg = make_message<MNVMeofGwMap>(ack_map);
	// 直接交还空图，不再走普通应答与状态合并。
	mon.send_reply(op, msg.detach());
	goto false_return;
      }
      // 序列不连续时跳过差量应用，避免在缺项的快照上继续更新。
      if (!correct_sequence) {
        // 仅对仍报告可用的网关额外留出补发时间。
        if (avail == gw_availability_t::GW_AVAILABLE) {
          /*prevent failover - give GW a chance to send the expected sequence */
          dout(4) << "sequence ooo: set skip-failovers for group " << gw_id
                  << " group " << group_key << dendl;
          // 本次明确要求暂停七秒，具体期限还受组内已有窗口影响。
          pending_map.skip_failovers_for_group(group_key,
                                               std::chrono::seconds(7));
        }
        // 降为已创建并转入可用性分支，后面会回送乱序标记。
        avail = gw_availability_t::GW_CREATED;
        // availability would be set to Active and GW receive the full map
        // when it sends the correct beacon-sequence,
        goto check_availability;
      }
    }
  }
  // Beacon from GW in !Created state but it does not appear in the map
  // 未登记的普通信标没有启动握手的空图应答。
  if (!gw_exists) {
    dout(4) << "GW that does not appear in the map sends beacon, ignore "
       << gw_id << dendl;
    mon.no_reply(op);
    goto false_return; // not sending ack to this beacon
  }
  // 到达这里的删除中成员不再合并子系统或续期。
  if (pending_map.created_gws[group_key][gw_id].availability ==
    gw_availability_t::GW_DELETING) {
    dout(4) << "GW sends beacon in DELETING state, ignore it"
       << gw_id << dendl;
    mon.no_reply(op);
    goto false_return; // not sending ack to this beacon
  }
  // 对端地址变化会影响后续订阅单播，即使子系统没变也要记录。
  if (epoch_filter_enabled &&
      pending_map.created_gws[group_key][gw_id].addr_vect !=
      entity_addrvec_t(con->get_peer_addr()) ) {
    dout(4) << "Warning: entity addr need to set for GW client " << gw_id
      << " was " <<  pending_map.created_gws[group_key][gw_id].addr_vect
      << " now " << entity_addrvec_t(con->get_peer_addr()) << dendl;
    // 清掉同组重复地址再绑定当前网关。
    pending_map.set_addr_vect(gw_id, group_key, con->get_peer_addr());
    gw_propose = true;
  }
  // 按头版本合并报告，列表变更与其他清理分别提出提交需求。
  if (apply_beacon(gw_id, header_ver, group_key, (void *)m, sub, avail, propose) !=0) {
    nonce_propose = true;
    dout(10) << "subsystem(subs/listener/nonce/NM) of GW changed, propose pending "
             << gw_id << " available " << avail <<  dendl;
    dout(20) << "subsystems of GW " << gw_id << " "
             << pending_map.created_gws[group_key][gw_id].subsystems << dendl;
  }
  // 对照应答使用的已提交版本，记录网关是否已追上该组进度。
  pending_map.created_gws[group_key][gw_id].last_gw_map_epoch_valid =
    (get_ack_map_epoch(true, group_key) == m->get_last_gwmap_epoch());
  if (pending_map.created_gws[group_key][gw_id].last_gw_map_epoch_valid ==
      false) {
    dout(20) <<  "map epoch of gw is not up-to-date " << gw_id
	     << " epoch " << get_ack_map_epoch(true, group_key)
	     << " beacon_epoch " << m->get_last_gwmap_epoch() <<  dendl;
  }

check_availability:
  // 根据修正后的可用性选择状态机事件，版本落后本身不在此丢弃信标。
  if (avail == gw_availability_t::GW_AVAILABLE) {
    // check pending_map.epoch vs m->get_version() -
    // if different - drop the beacon
    LastBeacon lb = {gw_id, group_key};
    // 在线信标刷新本地失联期限。
    last_beacon[lb] = now;
    // 上报的 OSD 映射版本供接管状态机判断隔离是否已可见。
    epoch_t last_osd_epoch = m->get_last_osd_epoch();
    // 推进各 ANA 组的保活事件并评估回切。
    pending_map.process_gw_map_ka(gw_id, group_key, last_osd_epoch, gw_propose);
  // state set by GW client application
  // 主动报告不可用时立即撤销跟踪并推进下线。
  } else if (avail == gw_availability_t::GW_UNAVAILABLE) {
    process_gw_down(gw_id, group_key, gw_propose);
  // 降级为已创建时仍保持心跳跟踪，但不继续作为正常在线网关服务。
  } else if (avail == gw_availability_t::GW_CREATED) {
    LastBeacon lb = {gw_id, group_key};
    last_beacon[lb] = now;
    // 用无可用子系统的状态转换处理这一轮降级。
    pending_map.process_gw_map_gw_pass_to_created
      (gw_id, group_key, gw_propose);
  }
  // Periodic: check active FSM timers
  // 普通信标也检查状态机超时，减少等待下一次周期扫描的延迟。
  pending_map.update_active_timers(timer_propose);

set_propose:
  // 保留合并信标时已有的提交需求，再并入各阶段的变更。
  propose |= (timer_propose | gw_propose | nonce_propose);
  // 仅连续且可用的信标受应答周期限制。
  apply_ack_logic = ((avail == gw_availability_t::GW_AVAILABLE)
                      && correct_sequence) ? true : false;
  // 先用旧计数取模再自增，其他状态短路绕过计数并要求应答。
  if ( (apply_ack_logic &&
      ((pending_map.created_gws[group_key][gw_id].beacon_index++
          % beacons_till_ack) == 0))|| (!apply_ack_logic) ) {
    send_ack = true;
    if (apply_ack_logic) {
      dout(20) << "ack sent: beacon index "
      << pending_map.created_gws[group_key][gw_id].beacon_index
      << " gw " << gw_id << " epoch-filter  " << epoch_filter_enabled
      << " propose " << propose << " gw-propose " << gw_propose << dendl;
    }
  }
  // 开启组版本过滤时，网关变更通常等订阅推送，已创建状态仍可立即应答。
  if (send_ack && ((!gw_propose && epoch_filter_enabled) ||
                    (!propose && !epoch_filter_enabled) ||
                    (avail == gw_availability_t::GW_CREATED)) ) {
    // 把序列校验结果和实际登记状态一同交给应答构造逻辑。
    do_send_map_ack(op, gw_created, gw_propose, stored_sequence,
			        correct_sequence, group_key, gw_id);
  } else {
    // 本请求不另发即时回复，是否提案仍由下方判断。
    mon.no_reply(op);
  }
false_return:
  // 直接跳到此处的分支没有执行上面的标志合并，只看已有的 propose。
  if (propose) {
    dout(10) << "decision in prepare_beacon" <<dendl;
    return true;
  } else {
    return false; // if no changes are need in the map
  }
}
