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
#include "NVMeofGwMap.h"
#include "Monitor.h"
#include "OSDMonitor.h"
#include "mon/health_check.h"
#include "messages/MNVMeofGwBeacon.h"

using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::string;

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix *_dout << "nvmeofgw " << __PRETTY_FUNCTION__ << " "

// 将监视器内部状态转换成映射消息携带的客户端视图。
void NVMeofGwMap::to_gmap(
  std::map<NvmeGroupKey, NvmeGwMonClientStates>& Gmap) const
{
  // 输出可能被复用，先移除本次切片不再包含的网关。
  Gmap.clear();
  // 保留池与组的边界，单播应答传入的映射可能只有一个成员。
  for (const auto& [group_key, gw_created_map]: created_gws) {
    for (const auto& [gw_id, gw_created]: gw_created_map) {
      gw_availability_t availability = gw_created.availability;
      // 删除中和不可用的网关都不导出，单成员切片因此可能变成空图。
      if (gw_created.availability == gw_availability_t::GW_DELETING ||
          gw_created.availability == gw_availability_t::GW_UNAVAILABLE) {
        dout (4) << "GW " << gw_id << " Send empty unicast map in state "
                 << gw_created.availability << dendl;
        continue;
      }

      // 把当前映射版本、信标同步进度及能力位一起交给网关。
      auto gw_state = NvmeGwClientState(
	gw_created.ana_grp_id, epoch, availability, gw_created.beacon_sequence,
	gw_created.beacon_sequence_ooo, published_features);
      // 每个子系统以 NQN 为键，共用该网关的逐组路径状态。
      for (const auto& sub: gw_created.subsystems) {
	gw_state.subsystems.insert({
	    sub.nqn,
	    // 活动和等待隔离都导出优化路径，客户端还会读取对应的 OSD 版本。
	    NqnState(sub.nqn, gw_created.sm_state, gw_created)
	  });
      }
      // 只写入通过可用性筛选的成员，不为被过滤的组预建空表。
      Gmap[group_key][gw_id] = gw_state;
      dout (20) << gw_id << " Gw-Client: " << gw_state << dendl;
    }
  }
}

// 在一个网关上同时建立指定 ANA 组的状态、计时和隔离记录。
void NVMeofGwMap::add_grp_id(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, const NvmeAnaGrpId grpid)
{
  Tmdata tm_data;
  Blocklist_data blklist_data;
  // 新路径从备用开始，只有后续状态机事件才能激活。
  created_gws[group_key][gw_id].sm_state[grpid] =
    gw_states_per_group_t::GW_STANDBY_STATE;
  // 计时器独立于网关状态存储，按同一组号建立对应项。
  fsm_timers[group_key][gw_id].data[grpid] = tm_data;
  // 导出路径时会按组号直接查隔离数据，初始记录也不能缺。
  created_gws[group_key][gw_id].blocklist_data[grpid] = blklist_data;
}

// 组号退役时一并删除该网关上以它为键的三份记录。
void NVMeofGwMap::remove_grp_id(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, const NvmeAnaGrpId grpid)
{
  // 不再导出该路径，也不再沿用它等待的隔离版本。
  created_gws[group_key][gw_id].sm_state.erase(grpid);
  created_gws[group_key][gw_id].blocklist_data.erase(grpid);
  // 删除计时记录，避免组号复用后处理旧期限。
  fsm_timers[group_key][gw_id].data.erase(grpid);
}

// 在指定池和组内优先复用删除中的成员，否则分配最小空闲 ANA 组号。
int NVMeofGwMap::cfg_add_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, uint64_t features)
{
  // 用有序集合记录已占用的内部组号，后面从零查找缺口。
  std::set<NvmeAnaGrpId> allocated;
  {
    auto gw_epoch_it = gw_epoch.find(group_key);
    // 新组以本次草稿的全局版本作为订阅进度起点。
    if (gw_epoch_it == gw_epoch.end()) {
      gw_epoch[group_key] = epoch;
      dout(10) << "Allocated first gw_epoch : group_key "
          << group_key << " epoch " << gw_epoch[group_key] << dendl;
    }
  }
  // 先处理同名请求，不能让其他删除中的成员抢先被复用。
  for (auto& [created_gw_id, state]: created_gws[group_key]) {
    allocated.insert(state.ana_grp_id);
    if (created_gw_id == gw_id) {
      // 已登记且未在删除的同名网关返回重复，命令层据此免提案。
      if (state.availability  != gw_availability_t::GW_DELETING) {
        dout(1) << __func__ << " ERROR create GW: already exists in map "
	          << gw_id << dendl;
        return -EEXIST;
      } else {
        //this GW exists in the map in "Deleting" state
        // but user again creates it - need just set attribute values
        // 撤销同名删除时沿用原有组号及状态表，只重设启动和可用性标志。
        created_gws[group_key][gw_id].performed_full_startup = true;
        created_gws[group_key][gw_id].availability
          = gw_availability_t::GW_CREATED;
        dout(4) << "GW in Deleting state " << gw_id
             << " was created again" << dendl;
        // 到此已完成复用，无需再分配路径。
        return 0;
      }
    }
  }
  // 不存在同名网关时再查可由新名字接替的删除中成员。
  for (auto& [created_gw_id, state]: created_gws[group_key]) {
    // 首个删除中的成员提供现有 ANA 组号。
    if (state.availability == gw_availability_t::GW_DELETING) {
      //Was found some GW in "Deleting" state. Just to inherit its ANA group
      NvmeGwMonState & gw_created = created_gws[group_key][created_gw_id];
      // 复制网关状态，独立存储的计时器表不在这次赋值内。
      created_gws[group_key][gw_id] = gw_created;
      // Deep copy of all data of "Deleting" GW
      // 新身份从已创建开始，不能继承删除标志。
      created_gws[group_key][gw_id].performed_full_startup = true;
      created_gws[group_key][gw_id].availability
         =  gw_availability_t::GW_CREATED;
      dout(4) << "Created GW inherits ANA group of deleting GW-id :"
          << created_gw_id << " group " << state.ana_grp_id  <<  dendl;
      // 只擦除旧身份及其计时器，保留其他网关对该组号的状态。
      do_erase_gw_id(created_gw_id, group_key);
      dout(4) << "Created GWS after create/delete:  "
         << created_gws << dendl;
      return 0;
   }
  }
  // 仅新分配需要检查容量，复用分支在此前已返回。
  if (allocated.size() == MAX_SUPPORTED_ANA_GROUPS) {
    dout(4) << "Warning:  cannot add GW " << gw_id
         << " since number GWs in the group is "
         <<  MAX_SUPPORTED_ANA_GROUPS << dendl;
    // 容量用尽时由创建命令回报参数错误。
    return -EINVAL;
  }
  // Allocate the new group id
  // 内部组号从零开始，信标中的命名空间组号另从一开始。
  NvmeAnaGrpId i = 0;
  bool was_allocated = false;

  // "allocated" is a sorted set (!),so if found any gap between numbers,
  // it should be filled
  // 顺序扫描连续前缀，每匹配一项就向后试探一个编号。
  for (NvmeAnaGrpId elem: allocated) {
    // 首次不相等时当前编号就是最小缺口。
    if (i != elem) {
      // 新编号也要进入集合，稍后为新网关建立自身路径。
      allocated.insert(i);
      was_allocated = true;
      break;
    }
    i++;
  }
  // 空组或连续无缺口时使用前缀之后的编号。
  if (!was_allocated) allocated.insert(i);

  dout(10) << "allocated ANA groupId " << i << " for GW " << gw_id << dendl;
  // add new allocated grp_id to maps of created gateways
  // 让每个已有成员都具备接管新增 ANA 组的备用路径。
  for (auto& itr: created_gws[group_key]) {
    // 初始化旧网关针对新组号的三张表。
    add_grp_id(itr.first, group_key, i);
  }
  // 以分配到的组号记录新网关的原属路径。
  NvmeGwMonState gw_created(i);
  created_gws[group_key][gw_id] = gw_created;
  // 配置创建直接置启动标志，下线后才重新要求完整握手。
  created_gws[group_key][gw_id].performed_full_startup = true;
  // 反向为新成员补齐本组所有路径，包括刚分配的组号。
  for (NvmeAnaGrpId elem: allocated) {
    // add all existed grp_ids to newly created gateway
    // 每条路径各有独立状态及计时记录。
    add_grp_id(gw_id, group_key, elem);
    dout(4) << "adding group " << elem << " to gw " << gw_id << dendl;
  }
  dout(10) << __func__ << " Created GWS:  " << created_gws  <<  dendl;
  return 0;
}

// 先把成员标为删除中，命令层随后处理下线和整组清理。
int NVMeofGwMap::cfg_delete_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key)
{
  {
    // 只在给定池和组内匹配要删除的身份。
    for (auto& [created_gw_id, state]: created_gws[group_key]) {
      if (created_gw_id == gw_id) {
        // 在线成员正在提供服务，立即隔离有可能影响进行中的请求。
        if (state.availability == gw_availability_t::GW_AVAILABLE) {
		   /*prevent failover because blocklisting right now cause IO errors */
		   dout(4) << "Delete GW: set skip-failovers for group " << gw_id
				   << " group " << group_key << dendl;
		   // 读取内部接管延迟，单位为秒。
		   const auto delay = g_conf().get_val<std::chrono::seconds>(
		     "mon_nvmeofgw_delay_internal_failovers");
		   // 仅正值才暂停，避免零值被下层解释为采用默认窗口。
		   if (delay > std::chrono::seconds(0)) {
		     // 同组所有成员共用这次暂停期限。
		     skip_failovers_for_group(group_key, delay);
		   }
		}
        // 保留成员及其组号，供后续检查剩余命名空间或复用。
        state.availability = gw_availability_t::GW_DELETING;
        dout(4) << " Deleting  GW :"<< gw_id  << " in state  "
            << state.availability <<  " Resulting GW availability: "
            << state.availability  << dendl;
        // 以墙钟记录删除起点，重复删除也会刷新这一时刻。
        utime_t now = ceph_clock_now();
        // 起点保存在本机监视器服务中，不随网关映射编码。
        mon->nvmegwmon()->gws_deleting_time[group_key][gw_id] = now;
        return 0;
      }
    }
  }
  // 未命中时返回无效目标，删除命令会按已删除处理。
  return -EINVAL;
}

// 无成员能再报告迁移进度时，尝试直接清理整个组。
void NVMeofGwMap::check_all_gws_in_deleting_state(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key) {
  // 是否强制清理由整组状态决定，不只检查刚删除的网关。
  for (auto& gws_states: created_gws[group_key]) {
    auto& state = gws_states.second;
    // 任一成员尚未进入删除态就继续等待正常清理。
    if (state.availability != gw_availability_t::GW_DELETING) {
      return;
    }
  }
  dout(5) << "all gws in DELETING state, remove them from the map: pool/group "
		  << group_key << dendl;
  /* Monitor have to force remove GWs because otherwise all GW will stay forever
   * in  DELETING state - no beacons from the group and monitor cannot update
   * number namespaces in each group so delete condition newer turns true.
  */
  // 下方删除会擦除当前成员，范围循环继续递增时存在迭代器失效风险。
  for (auto& gws_states: created_gws[group_key]) {
    // 完整删除还会撤销其他成员对该组号的路径记录。
    do_delete_gw(gws_states.first, group_key);
  }
  return;
}

// 只移除网关身份及计时器，供彻底删除和保留组号的替换共用。
int  NVMeofGwMap::do_erase_gw_id(const NvmeGwId &gw_id,
      const NvmeGroupKey& group_key) {

  // 先撤销此网关所有 ANA 组的超时记录。
  fsm_timers[group_key].erase(gw_id);
  // 计时表为空时连同外层组键一起释放。
  if (fsm_timers[group_key].size() == 0)
    fsm_timers.erase(group_key);

  // 再移除成员，其他网关的路径表由调用方决定是否保留。
  created_gws[group_key].erase(gw_id);
  // 最后一个成员消失时才丢弃组版本，避免影响仍在订阅的同组网关。
  if (created_gws[group_key].size() == 0) {
    created_gws.erase(group_key);
    gw_epoch.erase(group_key);
  }
  return 0;
}

// 真正删除前先处置该网关参与的交接，再撤销它原属的 ANA 组号。
int NVMeofGwMap::do_delete_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key)
{
  for (auto& [created_gw_id, state]: created_gws[group_key]) {

    // 找到目标后仍需读取其位置和原属组号，暂不擦除身份。
    if (created_gw_id == gw_id) {
      // 逐条检查该网关可能正在代管或交还的路径。
      for (auto& [grp_id, state_per_grp]: created_gws[group_key][gw_id].sm_state) {
	// 此局部标志未经初始化就按引用传入，未找到代管者时存在读取未定值的风险。
	bool modified;
	// 在计时器和对端状态仍可查时结束相关状态转换。
	fsm_handle_gw_delete(
	  gw_id, group_key, state_per_grp , grp_id, modified);
      }
      dout(10) << " Delete GW :"<< gw_id  << " ANA grpid: "
        << state.ana_grp_id  << dendl;
      // 若该位置不再有其他成员，也无需继续保留受灾记录。
      if(is_last_gw_in_location(gw_id, group_key, state.location)) {
        // 移除空位置对应的灾难或恢复标记。
        disaster_map_remove_location(group_key, state.location);
      }

      // 所有成员都要去掉退役组号，包括即将删除的成员。
      for (auto& itr: created_gws[group_key]) {
        // Update state map and other maps
	// 只撤销目标原属组号，不能把它曾代管的其他组一并删除。
	remove_grp_id(itr.first, group_key, state.ana_grp_id);
	// of all created gateways. Removed key = anagrp
      }
      // 最后擦除身份以及可能已空的外层组。
      return do_erase_gw_id(gw_id, group_key);
    }
  }

  // 目标已不存在时没有可清理的路径。
  return -EINVAL;
}

// 改变管理开关，禁用在线成员时先执行下线流程。
int NVMeofGwMap::cfg_admin_state_change(const NvmeGwId &gw_id,
        const NvmeGroupKey& group_key,
        gw_admin_state_t state, bool &propose_pending)
{
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  // 仅对已创建的网关变更管理状态。
  if (gw_state != gws_states.end()) {
    auto& st = gw_state->second;
    // 禁用需要考虑当前正在承载的路径。
    if (state == gw_admin_state_t::GW_ADMIN_DISABLED) {
      // 重复禁用不会重新设置暂停期限或发起提案。
      if (st.gw_admin_state == gw_admin_state_t::GW_ADMIN_ENABLED) {
        dout(4) << "GW-id set admin Disabled " << group_key
                << " " << gw_id << dendl;
        // 只有在线成员需要主动撤出服务。
        if (st.availability == gw_availability_t::GW_AVAILABLE) {
          const auto delay = g_conf().get_val<std::chrono::seconds>(
            "mon_nvmeofgw_delay_internal_failovers");
          // 延迟为正才为组设置内部接管等待时间。
          if (delay > std::chrono::seconds(0)) {
            // 在执行下线事件之前设置期限，候选选择才能看到它。
            skip_failovers_for_group(group_key, delay);
          }
          // 按故障路径释放当前角色，保留产生的提交需求。
          process_gw_map_gw_down(gw_id, group_key, propose_pending);
        }
        // 即使网关原本不在线，管理开关变化也需要提交。
        st.gw_admin_state = state;
        propose_pending = true;
      }
    // 重新启用只解除管理限制，实际可用性仍由信标决定。
    } else if (state == gw_admin_state_t::GW_ADMIN_ENABLED) {
      // 已启用时不重复提案。
      if (st.gw_admin_state == gw_admin_state_t::GW_ADMIN_DISABLED) {
        dout(4) << "GW-id set admin Enabled " << group_key
                << " " << gw_id << dendl;
        st.gw_admin_state = state;
        propose_pending = true;
      }
    }
  } else {
     dout(4) << "GW-id not created yet " << group_key << " " << gw_id << dendl;
     // 未登记的网关无法预设管理开关。
     return -EINVAL;
  }
  return 0;
}

// 评估停机余量，指定目标且要求禁用时在同一草稿内完成变更。
int NVMeofGwMap::is_ok_to_stop(const NvmeGroupKey& group_key, const NvmeGwId &gw_id,
    bool gw_present,  bool disable_if_ok, bool &propose_pending)
{
  auto grp_it = created_gws.find(group_key);
  // 组不存在时直接返回未找到，不创建空组。
  if (grp_it == created_gws.end()) {
    return -ENOENT;
  }
  const uint32_t num_gws = grp_it->second.size();
  uint32_t num_down_gws = 0;
  uint32_t num_avail_gws = 0;

  // 仅提供网关名时才检查目标是否存在及其管理状态。
  if (gw_present) {
    // 指定成员缺失与整组余量不足使用不同错误码。
    if (created_gws[group_key].find(gw_id) == created_gws[group_key].end()) {
       dout(1) << "ok to stop not approved: gw not found " << gw_id << dendl;
       return -ENOENT;
    }
    // 已禁用的目标返回已完成，避免重复执行停机操作。
    if (created_gws[group_key][gw_id].gw_admin_state ==
          gw_admin_state_t::GW_ADMIN_DISABLED) {
      dout(1) << "the gw is already in state "
              << created_gws[group_key][gw_id].gw_admin_state << dendl;
      return -EALREADY;
    }
    /* It is safe to stop the Gateway that is not Active - no impact on IOs*/
    // 已不在线的成员无需占用额外停机名额。
    if (created_gws[group_key][gw_id].availability
      != gw_availability_t::GW_AVAILABLE ) {
          dout(1) << "Safe to stop the gw " << gw_id << " in availability state "
                  << created_gws[group_key][gw_id].availability << dendl;
      // 按请求决定只返回成功还是同时禁用目标。
      if (disable_if_ok) {
        // 复用管理命令的状态变更并传出提交需求。
        return cfg_admin_state_change(gw_id, group_key,
           gw_admin_state_t::GW_ADMIN_DISABLED, propose_pending);
      }
      return 0;
    }
  }
  // 遍历全组统计当前可用数和其余成员数。
  for (const auto& [_, state] : grp_it->second) {
    // 已创建和删除中的成员也计入不可用数量。
    if (state.availability != gw_availability_t::GW_AVAILABLE) {
      num_down_gws++; // GWs passing redeploy process
    } else {
      num_avail_gws++;
    }
  }
  // 上限按网关个数配置，零表示不限制这一数量。
  const uint64_t max_down_gws =
      g_conf().get_val<uint64_t>("mon_nvmeofgw_max_down_gws");

  dout(10) << "num gws " << num_gws << " num down gws " << num_down_gws
           << " configured max down " << max_down_gws << dendl;

  // 进入整组检查后若无可用成员则拒绝，优先于上限豁免。
  if (num_avail_gws == 0) {
    return -EBUSY;
  // 当前不可用数必须严格小于非零上限，此处没有要求至少两台在线。
  } else if (max_down_gws == 0 || max_down_gws > num_down_gws) {
      // 组级探测没有可供禁用的单个目标。
      if (gw_present) {
        // 只有显式要求时才将探测转为写操作。
        if (disable_if_ok) {
          dout(1) << "ok to stop approved: set gw to admin disabled " << gw_id << dendl;
          // 在判定通过的同一份映射上禁用该网关。
          return cfg_admin_state_change(gw_id, group_key, gw_admin_state_t::GW_ADMIN_DISABLED,
                                 propose_pending);
        } else {
          dout(1) << "the probe approved" << dendl;
          return 0;
        }
      } else {
        dout(1) << "the probe approved" << dendl;
        return 0;
      }
  } else {
    dout(1) << "not approved - busy" << dendl;
    // 已达到允许的不可用数量，返回忙供调用方稍后再试。
    return -EBUSY;
  }
}

// 位置数量校验目前始终放行，调用者不能据此推断拓扑满足冗余要求。
bool NVMeofGwMap::validate_number_locations(int num_gws, int num_locations)
{
  return true; // TODO: add validation in the separate PR
}

// 修改已登记网关的位置，必要时清除旧位置的灾难记录。
int NVMeofGwMap::cfg_set_location(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key,
    std::string &location, bool &propose_pending) {

  // 依赖法定人数支持扩展映射字段，此处检查监视器能力而非手动发布开关。
  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "Command is not allowed - feature is not installed"
    << group_key << " " << gw_id << dendl;
    return -EINVAL;
  }
  // validate that location differs from gw location
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  std::set<std::string>  locations;
  int num_gws = gws_states.size();
  // 先确认成员存在，再基于现有绑定计算移动后的不同位置数。
  if (gw_state != gws_states.end()) {
    auto& st = gw_state->second;
    // 目标位置和当前位置相同则返回重复，不产生新提案。
    if (st.location == location) {
      dout(4) << "GW-id same location is set " << group_key
              << " " << gw_id << " " << location << dendl;
      return -EEXIST;
    } else { //is_last_gw_in_location
      // 判断移动后旧位置是否还会有其他成员。
      bool last_gw = is_last_gw_in_location(gw_id, group_key, st.location);
      // 以集合消除同一位置多个网关造成的重复计数。
      for (auto& states: created_gws[group_key]) {
        locations.insert(states.second.location);
      }
      // 仅移走最后一个成员时才从模拟结果删除旧位置。
      if (last_gw) { // this location would be removed so erase from set
        locations.erase(st.location);
      }
      // 考虑目标位置可能已存在，插入后再计算数量。
      locations.insert(location);
      dout(10) << "num GWs " << num_gws << " num set locations "
               << locations.size() << dendl;
      // 把移动后的拓扑传给校验入口，该入口目前总是返回真。
      bool rc = validate_number_locations(num_gws, locations.size());
      // 预留的拒绝路径在修改实际位置之前退出。
      if (rc == false) {
        dout(4) << "defined invalid number of locations "
        << locations.size() << dendl;
        return -EINVAL;
      }
      // 旧位置即将无人使用时才清除它的灾难状态。
      if (last_gw) {
       dout(4) << "remove location:last gw-id " << gw_id << " location "
               << st.location << dendl;
       // 清理前仍可从成员读取原位置名。
       disaster_map_remove_location(group_key, st.location);
      }
      // 将新位置写入草稿，供后续选择接管者时比较。
      st.location = location;
      dout(10) << "GW-id  location is set " << group_key
        << " " << gw_id << " " << location << dendl;
      // 由命令层等待这次变更提交。
      propose_pending = true;
      return 0;
    }
  } else {
    dout(4) << "GW-id not created yet " << group_key << " " << gw_id << dendl;
    // 无法给尚未创建的网关绑定位置。
    return -EINVAL;
  }
}

// 判断排除指定网关后，同组内是否还存在使用该位置的成员。
bool NVMeofGwMap::is_last_gw_in_location(const NvmeGwId &gw_id,
            const NvmeGroupKey& group_key, NvmeLocation& location) {
  // 检查全部配置成员，离线成员也保留位置归属。
  for (auto& states: created_gws[group_key]) {
    auto &state = states.second;
    // 找到任意其他同位置网关即可阻止位置清理。
    if (state.location == location && states.first != gw_id) {
      return false;
    }
  }
  return true;
}

// 同时返回位置是否登记受灾以及是否已经进入回迁阶段。
bool NVMeofGwMap::is_location_in_disaster(const NvmeGroupKey& group_key,
           NvmeLocation& location, bool &cleanup_in_process) {
  auto grp_it = disaster_locations.find(group_key);
  // 未命中时也重置输出参数，避免沿用上次查询结果。
  cleanup_in_process = false;
  if (grp_it != disaster_locations.end()) {
    auto &loc_states = grp_it->second;
    // 恢复中的位置仍在灾难表内，调用方需另看恢复标志。
    if (loc_states.find(location) != loc_states.end()) {
      // 读取该位置是否正在回切，供候选筛选区分两个阶段。
      cleanup_in_process =
        disaster_locations[group_key][location].failbacks_in_process;
      return true;
    }
  }
  return false;
}

// 按位置表顺序查找首个恢复中位置，当前回迁扫描自行遍历位置集合。
bool NVMeofGwMap::get_location_in_disaster_cleanup(const NvmeGroupKey& group_key,
           NvmeLocation& returned_location) {
  auto grp_it = disaster_locations.find(group_key);
  // 没有灾难记录的组无需启动回迁扫描。
  if (grp_it != disaster_locations.end()) {
    // 按位置表顺序查找，其他恢复任务留待后续扫描。
    for (auto &entry : grp_it->second) {
      const NvmeLocation &location = entry.first;
      // 只返回已经请求恢复的位置。
      if (entry.second.failbacks_in_process) { // find first location in recovering state and return
        returned_location = location;
        return true;
      }
    }
  }
  // 返回假时调用方不能使用输出位置。
  return false;
}

// 删除组内指定位置的灾难记录，并报告是否实际移除。
bool NVMeofGwMap::disaster_map_remove_location(const NvmeGroupKey& group_key,
           NvmeLocation& location) {
  // this function called when GW with last location removed from the group
  //or when removed location from the disaster_location map
  auto grp_it = disaster_locations.find(group_key);
  // 先查组，避免清理操作产生新的空记录。
  if (grp_it != disaster_locations.end()) {
    auto& locs = grp_it->second;
    // 擦除数量区分实际删除和重复清理。
    const bool erased = locs.erase(location) != 0;
    // 最后一个位置移除后释放组键。
    if (locs.empty()) {
      disaster_locations.erase(grp_it);
    }
    return erased;
  }
  return false;
}

// 仅允许将确有成员且全都不可用的位置登记为受灾。
int NVMeofGwMap::cfg_location_disaster_set(
         const NvmeGroupKey& group_key,
         std::string &location, bool &propose_pending) {

  // 法定人数不支持扩展字段时拒绝记录灾难状态。
  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "Command is not allowed - feature is not installed"
            << group_key << dendl;
    return -EOPNOTSUPP;
  }
  bool cleanup_in_process = false;
  bool location_exists = false;
  auto& gws_states = created_gws[group_key];
  // 已在灾难表中即拒绝重复标记，恢复中的位置也在内。
  if (is_location_in_disaster(group_key, location, cleanup_in_process)) {
      dout(4) << "command cannot be accepted since location already in disaster "
              << location << dendl;
      return -EEXIST;
  }
  // validate: check that all gws in location are not available
  // 扫描整组，既要确认位置存在又要排除任何在线成员。
  for (auto& [gw_id, st]: gws_states) {
    // 只要目标位置仍有一台可用网关就拒绝标记。
    if (st.location == location &&
        st.availability == gw_availability_t::GW_AVAILABLE) {
      dout(4) << "command cannot be accepted since gw " << gw_id
              <<" in location " << location << " is available" << dendl;
      return -EINVAL;
    }
    // 即使成员不可用，其位置配置仍能证明目标存在。
    if (st.location == location) {
      location_exists = true;
    }
  }
  // 不能把从未配置的位置当作全员下线。
  if (!location_exists) {
      dout(4) << "command cannot be accepted since in group " << group_key
             <<" location " << location << " was not configured yet" << dendl;
      return -EINVAL;
  }
  dout(10) << " set disaster location " << location << " in group "
           << group_key << dendl;
  // 通过默认构造登记受灾位置，后续周期扫描再决定接管。
  disaster_locations[group_key][location];
  // 将灾难记录纳入下一次提交。
  propose_pending = true;
  return 0;
}

// 解除灾难时根据是否存在可接回路径的成员选择恢复或直接清理。
int NVMeofGwMap::cfg_location_disaster_clear(
         const NvmeGroupKey& group_key,
         std::string &location, bool &propose_pending) {

  // 旧监视器无法共同维护恢复标志，拒绝该命令。
  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "Command is not allowed - feature is not installed"
            << group_key << dendl;
       return -EOPNOTSUPP;
  }
  auto& gws_states = created_gws[group_key];
  bool accept = false;
  bool cleanup_in_process = false;
  // for all the gateways of the subsystem
  // 目标必须已有受灾记录才能发起恢复。
  if (!is_location_in_disaster(group_key, location, cleanup_in_process)) {
      dout(4) << "command cannot be accepted: in a group " << group_key
              << " disaster location " << location << " was not found" << dendl;
      return -EINVAL;
  // 已在回迁时拒绝再次启动同一流程。
  } else if (cleanup_in_process) {
    dout(4)
    << "command cannot be accepted since recovering already started for group "
    << group_key << "and location " << location << dendl;
    return -EEXIST;
  }
  // 查找目标位置是否至少有一个在线且原属路径备用的网关。
  for (auto& found_gw_state: gws_states) {
    auto st = found_gw_state.second;
    // 其他位置的在线网关不能证明目标可以接回路径。
    if (st.location == location) {
      // 网关本身可用而原属路径仍备用，才需要后续回迁。
      if (st.availability == gw_availability_t::GW_AVAILABLE &&
        st.sm_state[st.ana_grp_id] == gw_states_per_group_t::GW_STANDBY_STATE) {
        dout(10) << "command  accepted found gw in state " << st.availability
                 << " ana grp state " << st.sm_state[st.ana_grp_id] << dendl;
        accept = true;
        break;
      }
    }
  }
  // 满足条件时保留灾难表条目，用阶段标志允许恢复处理。
  if (accept) { // conditions for a cleanup
    // 周期扫描根据该标志寻找需要迁回的 ANA 组。
    disaster_locations[group_key][location].failbacks_in_process = true;
    propose_pending = true;
    return 0;
  } else {
    dout(10) << "command  accepted: but not found AVAILABLE GW"
          "with ANA grp in standby state so disaster just removed"
           << dendl;
    // 缺少符合条件的成员时直接移除灾难标记，同样需要提交。
    disaster_map_remove_location(group_key, location);
    propose_pending = true;
    return 0;
  }
}

// 改变向网关公布的差量能力，不在这里改写自动启用的历史位。
int NVMeofGwMap::cfg_enable_disable_beacon_diff(bool enable,
      bool &propose_pending)
{
  int rc = 0;
  // 只有从关闭切换到开启才需要检查法定人数能力。
  if (enable && ((published_features & FLAG_BEACONDIFF) == 0)) {
    // 任一法定成员不支持时保留原值并回报不支持。
    if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
      dout(1) << "beacon-diff not supported by a quorum of monitors" << dendl;
      rc = -EOPNOTSUPP;
    } else {
      // 已知该位为零，翻转后发布差量能力。
      published_features ^= FLAG_BEACONDIFF;
      dout (10) << "enabled beacon-diff" << dendl;
      propose_pending = true;
    }
  // 关闭已发布的能力无需再次检查支持情况。
  } else if (!enable && (published_features & FLAG_BEACONDIFF)) {
    // 仅清除目标位，保留其他发布能力。
    published_features ^= FLAG_BEACONDIFF;
    dout (10) << "disabled beacon-diff" << dendl;
    propose_pending = true;
  } else {
    dout (10) << "no change" << dendl;
    /* allow idempotency */
  }
  // 当前值已符合请求时成功返回且不额外要求提交。
  return rc;
}

// 记录完整启动，并根据下线到重现的间隔判断是否暂缓后续接管。
void  NVMeofGwMap::gw_performed_startup(const NvmeGwId &gw_id,
      const NvmeGroupKey& group_key, bool &propose_pending)
{
  // 与下线时间一样使用系统墙钟，不能直接减去本地单调心跳时刻。
  std::chrono::system_clock::time_point now = std::chrono::system_clock::now();
  dout(4) << "GW  performed the full startup " << gw_id << dendl;
  // 启动会改变网关可见状态，要求提交并推进组版本。
  propose_pending = true;
  increment_gw_epoch( group_key);
  // 从该网关上次被判下线的时刻估算实际失联时间。
  auto &st = created_gws[group_key][gw_id];
  // 两个配置均按秒计量，分别决定暂停窗口和失联判定延迟。
  const auto skip_failovers_sec = g_conf().get_val<std::chrono::seconds>
    ("mon_nvmeofgw_skip_failovers_interval");
  const auto beacon_grace_sec =
    g_conf().get_val<std::chrono::seconds>("mon_nvmeofgw_beacon_grace");
 /*
    This is a heuristic that meant to identify "cephadm redeploy" of the nvmeof gws.
    We would like to identify that redeploy is going on, because it helps us to prevent
    redundant failover and failback actions.
    It is very important to minimize fo/fb during redeploy, because during redeploy
    all GWs go down and up again, and the amount of fo/fb that could be driven by that
    is big, which also triggers a lot of changes on the hosts the are nvmeof connected
    to the gws, even up to the point that the host will get stuck.
    This heuristic assumes that if a gw disappears and shows back in less than
    REDEPLOY_TIMEOUT seconds, then it might be that a redeploy started, so we will
    do a failover for this GW, but will not do failover for the next REDEPLOY_TIMEOUT.
    Then again for the next GW that disappears and so on.
    If it works as designed, than regardless of the number of GWs, redeploy will only
    cause one fo/fb. */
  // 从判定下线时刻扣除心跳宽限期，再比较估算的离线时长。
  if ((now - (st.last_gw_down_ts - beacon_grace_sec)) < skip_failovers_sec) {
    // 短时间内恢复可能意味着连续重启，为整个组延后后续接管。
    skip_failovers_for_group(group_key);
    dout(4) << "startup: set skip-failovers for group " << gw_id << " group "
	         << group_key << dendl;
  }
}

// 绑定信标连接地址前先清除同组旧成员对该地址的占用。
void NVMeofGwMap::set_addr_vect(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key, const entity_addr_t &addr) {
  // 转成订阅反查时使用的单地址向量。
  entity_addrvec_t addrvec(addr);
  // 只扫描同池同组，其他组的地址记录不在这里修改。
  for (auto& [gw_found, state]: created_gws[group_key]) {
     // 相同地址已属于别的网关时可能发生了重启后的地址复用。
     if (state.addr_vect == addrvec && gw_found != gw_id) {
      /* This can happen when several GWs restart simultaneously and
       * they got entity_addr that differ from the previous one
       */
       entity_addr_t a;
       // 用默认地址替换旧绑定，降低单播命中错误身份的风险。
       state.addr_vect = entity_addrvec_t(a);// cleanup duplicated address
       dout(4) << "found duplicated addr vect in gw " << gw_found << dendl;
     }
  }
  // 最后写入当前身份，调用方负责决定是否提交。
  created_gws[group_key][gw_id].addr_vect = addrvec;
  dout(10) << "Set addr vect " << addrvec << " for gw " << gw_id << dendl;
}

// 推进用于单播过滤的组计数，同一全局提案内可以多次调用。
void NVMeofGwMap::increment_gw_epoch(const NvmeGroupKey& group_key)
{
  {
    // 组尚无计数时先取当前映射版本作为基数。
    if (gw_epoch.find(group_key) == gw_epoch.end()) {
      gw_epoch[group_key] = epoch;
      dout(4) << "recreated GW epoch of " << group_key
           << " " << gw_epoch[group_key] << dendl;
    }
    // 包括刚补建的组在内，每次调用都再加一。
    gw_epoch[group_key] ++;
    dout(4) << "incremented epoch of " << group_key
         << " " << gw_epoch[group_key] << dendl;
  }
}

// 从同组报告中统计仍引用待删网关原属 ANA 组的命名空间。
int NVMeofGwMap::get_num_namespaces(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key,  const BeaconSubsystems&  subs)
{
  // 以配置分配的组号统计，即使当前路径由其他网关代管。
  auto grpid = created_gws[group_key][gw_id].ana_grp_id;
  int num_ns = 0;
  if (subs.size() == 0) {
    dout(20) << "Empty subsystems  for GW " << gw_id  << dendl;
  }
  // 汇总每个子系统的命名空间，不能只看第一条报告。
  for (auto & subsystem:subs) {
    for (auto & ns :subsystem.namespaces) {
      // 信标组号从一开始，内部组号从零开始。
      if (ns.anagrpid == (grpid+1)) {
         num_ns++;
      }
    }
  }
  return num_ns;
}

// 以非空报告确认组号已无人使用，每次调用至多完成一个成员的删除。
void NVMeofGwMap::track_deleting_gws(const NvmeGroupKey& group_key,
    const BeaconSubsystems& subs,  bool &propose_pending)
{
  // 此处重置输出，调用者须先保存前面阶段的提案需求。
  propose_pending = false;
  // 在同一池和组内依次查找已标记删除的成员。
  for (auto& [gw_id, state]: created_gws[group_key]) {
    // 空报告无法证明命名空间已经迁走，保留删除态等待下一轮。
    if (subs.size() &&
	 state.availability == gw_availability_t::GW_DELETING) {
      int num_ns = 0;
      dout(4) << " to delete ? " << gw_id
          << " subsystems size "<< subs.size() << dendl;
      // 完整报告中不再引用该组号才可撤销路径。
      if ( (num_ns = get_num_namespaces(gw_id, group_key, subs)) == 0) {
        // 调用完整删除流程后请求提交，当前循环随后停止。
        do_delete_gw(gw_id, group_key);
        propose_pending =  true;
      }
      dout(4)  << " num_ns " << num_ns << dendl;
      // 当前元素已被删除，立即结束遍历。
      if (propose_pending) {
        break; // handle just one GW in "Deleting" state in time.
      }
    }
  }
}

// 为同组所有成员延长接管暂停窗口，避免短窗口覆盖长窗口。
void NVMeofGwMap::skip_failovers_for_group(const NvmeGroupKey& group_key,
   std::chrono::seconds interval)
{
  std::chrono::seconds skip_failovers = interval;
  // 显式零秒表示使用配置时长，不能用它撤销已有暂停。
  if (interval == std::chrono::seconds(0)) {
    skip_failovers = g_conf().get_val<std::chrono::seconds>
	      ("mon_nvmeofgw_skip_failovers_interval");
  }
  // 以墙钟加秒数计算统一的绝对截止时刻。
  const auto new_ts = std::chrono::system_clock::now() + skip_failovers;
  bool updated = false;
  // 逐成员更新，之后选择接管者时只需检查故障成员的期限。
  for (auto& gw_created: created_gws[group_key]) {
    // Never shorten a skip-failovers period that is already active:
    // set the new timestamp only if the current one is not set, already
    // expired, or completes before the new interval.
    // 只向后延长截止时间，保留更晚结束的已有窗口。
    if (gw_created.second.allow_failovers_ts < new_ts) {
      gw_created.second.allow_failovers_ts = new_ts;
      updated = true;
    }
  }
  if (updated) {
    dout(4) << "skip-failovers set for group " << group_key << " for "
            << skip_failovers.count() << " sec" << dendl;
  }
}

/*
 This function called in the following cases:
  - Gw has no subsystems and no listeners
  - GW performed fast startup
  - GW sends the beacon with a wrong sequence number
  - GW starts in ADMIN_DISABLED state
 In all cases when GW passes to CREATED state it should not have active ANA groups
 No failover started in all these cases, GW stay alive and beacon timer is armed
*/
// 保留仍有心跳但暂不能提供路径的成员，撤下其活动角色。
int NVMeofGwMap::process_gw_map_gw_pass_to_created(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, bool &propose_pending)
{
  int rc = 0;
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  // 只对已有成员执行状态迁移。
  if (gw_state != gws_states.end()) {
    dout(10) << "GW-id no subsystems configured " << gw_id << dendl;
    auto& st = gw_state->second;
    // 已经降级的网关无需重做交接清理。
    if (st.availability == gw_availability_t::GW_CREATED) {
       dout(20) << "GW-id was already in Created state " <<gw_id << dendl;
       return 0;
    }
    // 先改变可用性，再逐条撤销该网关参与的路径。
    st.availability = gw_availability_t::GW_CREATED;
    for (auto& [grp_id, state]: created_gws[group_key][gw_id].sm_state) {
      // 按每条路径当前角色取消等待或退回备用，不在这里主动选接管者。
      fsm_handle_gw_no_subsystems(
    gw_id, group_key, state, grp_id, propose_pending);
    }
    // 即使所有路径原本都备用，可用性变化也需要提交。
    propose_pending = true; // map should reflect that gw becames Created
    if (propose_pending) {
      // 检查活动路径是否冲突，再推进订阅使用的组版本。
      validate_gw_map(group_key);
      increment_gw_epoch(group_key);
    }
  } else {
    dout(1)  << __FUNCTION__ << "ERROR GW-id was not found in the map "
         << gw_id << dendl;
    // 未找到网关时不创建新身份。
    rc = -EINVAL;
  }
  return rc;
}

// 将超时、主动下线及管理操作统一转换为各 ANA 组的故障事件。
int NVMeofGwMap::process_gw_map_gw_down(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, bool &propose_pending)
{
  int rc = 0;
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  // 先确认身份存在，避免为迟到的超时事件重建已删成员。
  if (gw_state != gws_states.end()) {
    dout(10) << "GW down " << gw_id << dendl;
    auto& st = gw_state->second;
    // 保留删除态，其他成员置不可用，并要求下次重新启动握手。
    st.set_unavailable_state();
    // 留下墙钟时间，供快速恢复判定使用。
    st.set_last_gw_down_ts();
    // 旧进程的序列进度不再作为正常递增的起点。
    st.reset_beacon_sequence();
    // 一台网关可能代管多个组，逐条按原角色处置。
    for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
      // 在覆盖旧状态之前决定是否需要接管或中止回切。
      fsm_handle_gw_down(
	gw_id, group_key, state_itr.second,
	state_itr.first, propose_pending);
      // 无论是否找到接管者，下线方都退回备用。
      state_itr.second = gw_states_per_group_t::GW_STANDBY_STATE;
    }
    // 无接管候选时也要公布下线事实。
    propose_pending = true; // map should reflect that gw becames Unavailable
    if (propose_pending) {
      // 检查同一组号是否重复激活，再推进组版本。
      validate_gw_map(group_key);
      increment_gw_epoch(group_key);
    }
  } else {
    dout(1)  << __FUNCTION__ << "ERROR GW-id was not found in the map "
	     << gw_id << dendl;
    // 迟到的下线请求找不到目标时返回参数错误。
    rc = -EINVAL;
  }
  return rc;
}

// 按首次恢复和持续在线两种情况推进网关保活事件。
void NVMeofGwMap::process_gw_map_ka(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  epoch_t& last_osd_epoch, bool &propose_pending)
{
  auto& gws_states = created_gws[group_key];
  // 调用方已查过成员存在，这里直接使用查找结果。
  auto  gw_state = gws_states.find(gw_id);
  auto& st = gw_state->second;
  dout(20)  << "KA beacon from the GW " << gw_id
	    << " in state " << (int)st.availability << dendl;

  // 从已创建或不可用恢复时才重新评估原属路径。
  if (st.availability == gw_availability_t::GW_CREATED ||
      st.availability == gw_availability_t::GW_UNAVAILABLE) {
    // 先标为可用，路径是否激活还取决于交接进度。
    st.availability = gw_availability_t::GW_AVAILABLE;
    // 冗余成员没有需要主动收回的原属组号。
    if (st.ana_grp_id == REDUNDANT_GW_ANA_GROUP_ID) {
      // 将冗余网关所有路径初始化为备用并要求提交。
      for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
	state_itr.second = gw_states_per_group_t::GW_STANDBY_STATE;
      }
      propose_pending = true;
    } else {
      //========= prepare to Failback to this GW =========
      // find the GW that took over on the group st.ana_grp_id
      // 普通成员按秒读取恢复后等待回切的时间。
      std::chrono::seconds failback_delay = g_conf().get_val<std::chrono::seconds>
                           ("mon_nvmeofgw_failback_delay");
      // 零延迟时立即判断路径能否接回。
      if (failback_delay == std::chrono::seconds{0}) {
        // 查找代管方，必要时启动双端回切。
        find_failback_gw(gw_id, group_key, propose_pending);
      } else {
        // 有延迟时只记录绝对期限，由后续周期扫描再尝试。
        st.delay_failbacks_ts = std::chrono::system_clock::now() + failback_delay;
        dout(4) << "failback delay " << failback_delay
                << " set for gw "<< gw_id << dendl;
      }
    }
  // 已经可用的成员通过后续信标报告隔离版本进度。
  } else if (st.availability == gw_availability_t::GW_AVAILABLE) {
    // 逐个检查正在等待 OSD 版本的路径。
    for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
      // 以信标携带的 OSD 版本判断等待能否结束。
      fsm_handle_gw_alive(
	gw_id, group_key, gw_state->second, state_itr.second,
	state_itr.first, last_osd_epoch, propose_pending);
    }
  }
  // 依赖传入的累计提案标志，单纯续期不一定推进组版本。
  if (propose_pending) {
    // 检查活动角色冲突并让订阅看到新的组进度。
    validate_gw_map(group_key);
    increment_gw_epoch(group_key);
  }
}

// 一次性消费所有刚到期的暂停期限，通知调用者补查无人服务的路径。
bool NVMeofGwMap::consume_expired_skip_failovers()
{
  // 默认构造的时间点表示没有待消费的期限。
  const std::chrono::system_clock::time_point not_set{};
  const auto now = std::chrono::system_clock::now();
  bool expired = false;
  // 一次扫描覆盖全部组，任一成员到期就需要后续检查。
  for (auto& [group_key, gws_states] : created_gws) {
    for (auto& [gw_id, state] : gws_states) {
      // 必须先排除未设置的零时间点，否则每次扫描都会重复触发。
      if (state.allow_failovers_ts != not_set &&
          state.allow_failovers_ts <= now) {
        // 在返回前清空到期值，避免下一个信标重复消费。
        state.allow_failovers_ts = not_set;
        expired = true;
      }
    }
  }
  return expired;
}

// 补做暂停期间遗漏的接管和回切，再检查跨位置路径是否可以迁回。
void NVMeofGwMap::handle_abandoned_ana_groups(bool& propose)
{
  // 从本轮空结果开始，进入下一个组时仍沿用累计结果。
  propose = false;
  std::chrono::system_clock::time_point now =
           std::chrono::system_clock::now();
  // 逐组独立寻找能够承担同一 ANA 组号的成员。
  for (auto& [group_key, gws_states]: created_gws) {

    // 每个成员以自己的原属组号为入口检查服务缺口。
    for (auto& [gw_id, state] : gws_states) { // loop for GWs inside nqn group
      bool disaster_cleanup = false;
      // 恢复中的位置和仍处于灾难状态的位置适用不同规则。
      bool in_disaster =
        is_location_in_disaster(group_key, state.location, disaster_cleanup);
      // 1. Failover missed : is there is a GW in unavailable state?
      // if yes, is its ANA group handled by some other GW?
      // 原属网关不能服务或位置仍受灾时，检查是否已有其他活动路径。
      if ( (state.availability == gw_availability_t::GW_UNAVAILABLE ||
          state.availability == gw_availability_t::GW_DELETING ||
          state.availability == gw_availability_t::GW_CREATED ||
	      (in_disaster && !disaster_cleanup)) &&
 	      state.ana_grp_id != REDUNDANT_GW_ANA_GROUP_ID) {
	// 冗余成员没有原属组号，已在上面的条件中排除。
	auto found_gw_for_ana_group = false;
	// 在本组逐一检查成员对目标组号的角色。
	for (auto& gw_state2 : gws_states) {
	  NvmeGwMonState& state2 = gw_state2.second;
	  // 必须同时在线且路径已激活，等待隔离的路径不计入。
	  if (state2.availability == gw_availability_t::GW_AVAILABLE &&
	      (state2.sm_state[state.ana_grp_id] ==
	       gw_states_per_group_t::GW_ACTIVE_STATE)) {
	    found_gw_for_ana_group = true; // found GW that currently handles the ana group
	    break;
	  }
	}
        // choose the GW for handle ana group
	// 找不到活动方才尝试补做接管。
	if (found_gw_for_ana_group == false) {
	  dout(10) << "Not found GW  that handles ANA grp "
		   << (int)state.ana_grp_id << " find candidate "<< dendl;
	  // 遍历该网关的整个状态表，候选函数再筛选原属或活动路径。
	  for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
	    // 重新检查暂停期限和在途交接，避免重复启动。
	    find_failover_candidate(gw_id, group_key, state_itr.first, propose);
	  }
	}
      // 在线且原属路径仍备用时，可能遗漏了恢复后的回切。
      } else if (state.availability == gw_availability_t::GW_AVAILABLE &&
		 state.ana_grp_id != REDUNDANT_GW_ANA_GROUP_ID &&
		 (state.sm_state[state.ana_grp_id] ==
		  gw_states_per_group_t::GW_STANDBY_STATE)) {
	// 2. Failback missed: Check this GW is Available and Standby and
	// no other GW is doing Failback to it

  // 只有回切期限已过才查代管方，否则留待后续扫描。
  if (state.delay_failbacks_ts < now) {
	// 没有代管者时也可能直接恢复原属路径。
	find_failback_gw(gw_id, group_key, propose);
  } else {
    dout(4) << "failback not allowed for GW "<< gw_id
            << " failback delay  not expired yet" << dendl;
  }
      }
    }
    // 逐成员检查后再按位置尝试回迁。
    check_relocate_ana_groups(group_key, propose);
    // 标志跨组累计，前组的变更也可能使后续组进入这里。
    if (propose) {
      // 检查当前组并推进它的订阅版本。
      validate_gw_map(group_key);
      increment_gw_epoch(group_key);
    }
  }
}

// 按位置检查离线成员的原属路径是否仍由异地代管。
void NVMeofGwMap::check_relocate_ana_groups(const NvmeGroupKey& group_key,
         bool &propose) {
  /* loop for all locations:
   * if location in normal state or "disaster_locations"
   * found in recovering state state - find all gws in location.
   * add ana-grp of not Available gws to the list.
   * if ana-grp is already active on some gw in location skip it
   * for ana-grp in list make relocation.
   * if all ana-grps in location active remove location from the map disaster_locations.group
  */
  // 法定人数尚不支持位置扩展时跳过回迁。
  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "relocate is not allowed - feature is not installed"
            << group_key << dendl;
       return ;
  }
  std::list<NvmeAnaGrpId>  reloc_list;
  std::unordered_set<NvmeLocation> locations_set;
  auto& gws_states = created_gws[group_key];
  // 汇总本组出现过的位置，每个位置只扫描一次。
  for (auto& gw_state : gws_states) {// build locations set
    locations_set.insert(gw_state.second.location);
  }
  // 各位置分别计算待迁列表和活动路径数量。
  for (NvmeLocation location : locations_set) {
    bool cleanup_in_process;
    // 清空上一位置的候选，避免把不同位置的组号混用。
    reloc_list.clear();
    // 区分正常、受灾和开始恢复三种情况。
    bool disaster =  is_location_in_disaster(group_key, location, cleanup_in_process);
    // 只有正常位置和已开始恢复的位置可以接收迁回的路径。
    if ((disaster && cleanup_in_process) || (!disaster)) {
      uint32_t num_gw_in_location = 0;
      uint32_t num_active_ana_in_location = 0;
      // 在同一轮中统计当地网关数和在线成员承载的活动路径数。
      for (auto& gw_state : gws_states) { // loop for GWs inside group-key
        NvmeGwMonState& state = gw_state.second;
        // 只统计配置位置与本轮目标相同的网关。
        if (state.location == location) {
          num_gw_in_location++;
          // 不在线成员无法自行回切，记录其原属组号以寻找当地替代者。
          if (state.availability != gw_availability_t::GW_AVAILABLE) {
            reloc_list.push_back(state.ana_grp_id);
          } else { // in parallel check condition to complete failback-in-process
            // 在线成员可能承载多条路径，每条活动记录都计数。
            for (auto& state_it: state.sm_state) {
              if (state_it.second == gw_states_per_group_t::GW_ACTIVE_STATE) {
                num_active_ana_in_location ++;
              }
            }
          }
        }
      }
      // 恢复结束条件比较两个数量，没有逐一比对组号归属。
      if (disaster && (num_gw_in_location == num_active_ana_in_location))
      { // All ana groups of disaster location are in Active state
        // 数量相等时移除该位置的灾难记录。
        bool removed_loc = disaster_map_remove_location(group_key, location);
        // 实际移除了记录才追加提交需求。
        if (removed_loc) {
          dout(4) <<  "the location entry is erased "<< location
                  << " from disaster-locations num_ana_groups in location "
                  << num_gw_in_location
                  << " from the failbacks-in-progress of group " << group_key <<dendl;
          propose = true;
        }
        // 本轮完成一个位置的清理后即返回。
        return;
      }
    // for all ana groups in the list do relocate
      // 对每个待迁组号查找当前的活动网关。
      for (auto& anagrp : reloc_list) {
        for (auto& [gw_id, state] : gws_states) { // loop for GWs inside group-key
          // 只有活动路径可以作为迁移来源。
          if (state.sm_state[anagrp] == gw_states_per_group_t::GW_ACTIVE_STATE) {
            // 已由目标位置的其他网关代管时无需再迁。
            if (state.location == location) { // already relocated to the location
              dout(10) << "ana " << anagrp << " already in " << location << dendl;
              break;
            } else { // try to relocate
                dout(10) << "ana " << anagrp
                    << " relocate to " << location << dendl;
                // 借用回切流程将异地路径交给目标位置的成员。
                relocate_ana_grp(gw_id, group_key, anagrp,
                      location, propose);
                // 即使未选中目标，本次调用也不再尝试第二条路径。
                return; // allow just 1 relocation during a tick()
            }
          }
        }
      }
    }
  }
}

// 为异地活动路径寻找当地接收方，遇到过渡状态时推迟整次迁移。
int NVMeofGwMap::relocate_ana_grp(const NvmeGwId &src_gw_id,
  const NvmeGroupKey& group_key, NvmeAnaGrpId grpid, NvmeLocation& location,
  bool &propose){
  /* grpid should be in Active state on src_gw_id as precondition
   * function tries to found the minimum loaded gw in location
   * if found, relocate ana grp to it using regular failback FSM
  */
  // 用哨兵值区分尚未选中候选和已有负载计数。
  constexpr uint32_t   MAX_NUM_ANA_GROUPS_FOR_RELOCATE = 0xFFF;
  uint32_t min_num_ana_groups_in_gw =  MAX_NUM_ANA_GROUPS_FOR_RELOCATE;
  NvmeGwId min_gw_id;
  auto& gws_states = created_gws[group_key];

  // 每个候选从零累计其活动路径数。
  for (auto& [gw_id, state] : gws_states) { // loop for GWs inside group-key
    uint32_t current_ana_groups_in_gw = 0;
    // 只考虑指定位置的在线成员。
    if (state.location == location && state.availability ==
        gw_availability_t::GW_AVAILABLE) {
     //find minimum loaded gw in location for relocate anagr to it
      // 遍历路径角色，发现交接未完成时当前负载尚不稳定。
      for (auto& state_itr: state.sm_state) {
        NvmeAnaGrpId anagrp = state_itr.first;
        // if found some gw in intermediate state - exit the process
        // need to calculate the correct loading of Active groups
        // 除活动与备用外的状态都会中止本轮选择。
        if ( (state.sm_state[anagrp] !=
           gw_states_per_group_t::GW_ACTIVE_STATE) &&
            (state.sm_state[anagrp] !=
                gw_states_per_group_t::GW_STANDBY_STATE)
           ) {
          dout(10) << "relocatе: found gw in intermediate state "
           << gw_id << " state " << state.sm_state[anagrp] << dendl;
          // 返回零也可能没有启动迁移，调用方依赖提案标志。
          return 0;
        }
        // 只有活动路径会进入计数和候选比较，零负载成员不会入选。
        if (state.sm_state[anagrp] ==
          gw_states_per_group_t::GW_ACTIVE_STATE) {
          // how many ANA groups are handled by this GW
          current_ana_groups_in_gw ++;
          // 比较发生在逐条累加期间，首条活动路径就可能确定候选。
          if (current_ana_groups_in_gw < min_num_ana_groups_in_gw ) {
            min_num_ana_groups_in_gw = current_ana_groups_in_gw;
            min_gw_id = gw_id;
          }
        }
      }
    }
  }
  dout(10) << "found min loaded gw for relocate " << min_gw_id << " location "
      << location << "min load " << min_num_ana_groups_in_gw << dendl;

  // 哨兵未变表示没有找到接收方。
  if (min_num_ana_groups_in_gw <  MAX_NUM_ANA_GROUPS_FOR_RELOCATE) {
    dout(4) << "relocate starts ANA group " << grpid << " location " << location << dendl;
    // 目标作为接收方，当前活动网关作为交出方，共用回切状态机。
    fsm_handle_failback_and_relocation(min_gw_id, src_gw_id, group_key, grpid, propose);
  }
  return 0;
}

// 根据故障方状态和隔离请求结果决定接管方能否直接激活。
void NVMeofGwMap::set_failover_gw_for_ANA_group(
  const NvmeGwId &failed_gw_id, const NvmeGroupKey& group_key,
  const NvmeGwId &gw_id, NvmeAnaGrpId ANA_groupid)
{
  // 区分将要接管的网关和提供旧访问地址的故障网关。
  NvmeGwMonState& gw_state = created_gws[group_key][gw_id];
  // 隔离目标始终取故障方的地址，接管方只记录所需的 OSD 版本。
  NvmeGwMonState& failed_gw_state = created_gws[group_key][failed_gw_id];
  // 输出版本从零开始，延迟到可写回调的请求可能保留零值。
  epoch_t epoch = 0;
  dout(10) << "Found failover GW " << gw_id
	   << " for ANA group " << (int)ANA_groupid << dendl;
  // 仅创建的成员无需在此提交隔离请求。
  if (failed_gw_state.availability == gw_availability_t::GW_CREATED) {
    dout(10) << "Failover GW " << gw_id <<
       " takes over the group of GW in Created state " <<
       failed_gw_id  << dendl;
    // just take over on the group of created GW
    // 直接激活接管路径并清掉之前记录的等待版本。
    gw_state.active_state(ANA_groupid);
    return;
  }
  // 尝试将故障网关的访问地址加入 OSD 映射的隔离名单。
  int rc = blocklist_gw(failed_gw_id, group_key, ANA_groupid, epoch, true);
  // 缺少地址或解析失败时返回非零，这条路径仍直接激活接管方。
  if (rc) {
    //start failover even when nonces are empty !
    gw_state.active_state(ANA_groupid);
  } else {
    // 请求已发起或排队时先等待接管方报告 OSD 版本。
    gw_state.sm_state[ANA_groupid] =
      gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL;
    // 保存此次调用返回的版本，后续保活按它判断是否结束等待。
    gw_state.blocklist_data[ANA_groupid].osd_epoch = epoch;
    // 标记本次等待来自故障接管，计时器属于接管方。
    gw_state.blocklist_data[ANA_groupid].is_failover = true;
    // start Failover preparation timer
    // 三十秒内未完成则由超时处理将接管方判为下线。
    start_timer(gw_id, group_key, ANA_groupid, 30);
  }
}

// 为重新上线的原属网关判断应直接激活、等待还是启动回切。
void NVMeofGwMap::find_failback_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, bool &propose)
{
  auto& gws_states = created_gws[group_key];
  auto& gw_state = created_gws[group_key][gw_id];
  bool do_failback = false;
  bool allow_inter_location = true;
  bool cleanup_in_process = false;
  // 受灾位置只有进入恢复阶段才重新允许跨位置回切。
  if (is_location_in_disaster(group_key, gw_state.location, cleanup_in_process)) {
    // 尚未恢复时还会禁止无人代管情况下的直接激活。
    if (!cleanup_in_process) {
      allow_inter_location = false;
    }
  }
  dout(10) << "Find failback GW for GW " << gw_id << "location "
           << gw_state.location << dendl;
  // 查找原属组号上的任意非备用状态，包括尚未完成的交接。
  for (auto& [found_gw_id, st]: gws_states) {
    // some other gw owns or owned the desired ana-group
    // 发现一条即可排除直接激活，稍后再找真正的活动方。
    if (st.sm_state[gw_state.ana_grp_id] !=
	gw_states_per_group_t::GW_STANDBY_STATE) {
      // if candidate is in state ACTIVE for the desired ana-group,
      // then failback starts immediately, otherwise need to wait
      do_failback = true;
      dout(10) << "Found some gw " << found_gw_id
	       << " in state " << st.sm_state[gw_state.ana_grp_id]  << dendl;
      break;
    }
  }

  // 所有成员均为备用时没有需要先交出路径的网关。
  if (do_failback == false) {
    // No other gw currently performs some activity with desired ana
    // group of coming-up GW - so it just takes over on the group
    // 位置仍受灾时保持备用，等待灾难解除。
    if(allow_inter_location == false) {
      dout (10) << "Failback GW candidate was not found but "
                << "location of the gw " << gw_id
                << "is currently in disaster state" <<dendl;
      return;
    }
    dout(10) << "Failback GW candidate was not found, "
	     << "just set Optimized to group " << gw_state.ana_grp_id
	     << " to GW " << gw_id << dendl;
    // 无交接冲突时直接恢复原属路径并要求提交。
    gw_state.active_state(gw_state.ana_grp_id);
    propose = true;
    return;
  }

  // try to do_failback
  // 已有非备用角色时再查活动方，若只有过渡状态就继续等待。
  for (auto& [failback_gw_id, st]: gws_states) {
    // 只有当前活动者才能交还路径。
    if (st.sm_state[gw_state.ana_grp_id] ==
	gw_states_per_group_t::GW_ACTIVE_STATE) {
      dout(10)  << "Found Failback GW " << failback_gw_id
		<< " that previously took over the ANAGRP "
		<< gw_state.ana_grp_id << " of the available GW "
		<< gw_id << "location " << st.location << dendl;
      // 跨位置回切受灾难标志限制，同位置交接不受此判断阻止。
      if (st.location != gw_state.location && !allow_inter_location ) {
        //not allowed inter-location failbacks
        dout(10) << "not allowed interlocation failbacks. GW "
        << gw_id << dendl;
        return;
      }
      // 用原属网关接收路径，由现有活动方启动准备计时。
      fsm_handle_failback_and_relocation(gw_id, failback_gw_id, group_key,
                    gw_state.ana_grp_id, propose);
      break;
    }
  }
}


// 在允许的位置范围内按活动路径总数挑选负载最低的稳定网关。
int  NVMeofGwMap::find_failover_gw_logic(const NvmeGroupKey& group_key,
                  NvmeGwMonStates& gws_states, NvmeLocation& location,
                   NvmeGwId& min_loaded_gw_id, bool ignore_locations)
{
#define ILLEGAL_GW_ID " "
#define MIN_NUM_ANA_GROUPS 0xFFF
    // 最小值和输出身份每次重置，跨位置重试不会沿用旧候选。
    int min_num_ana_groups_in_gw = MIN_NUM_ANA_GROUPS;
    min_loaded_gw_id = ILLEGAL_GW_ID;
    int active_ana_groups_in_gw = 0;
    int num_busy = 0, num_gws = 0;
    // for all the gateways of the subsystem
    // find the gws  related to the same location as in anagrp
    // 逐网关计算负载，遍历顺序决定同负载下谁优先。
    for (auto& [found_gw_id, st]: gws_states) {
      // 首轮只看同位置，放宽位置后仍要求网关可用。
      if ((st.availability == gw_availability_t::GW_AVAILABLE) &&
          (ignore_locations || st.location == location)) {
	num_gws ++;
	active_ana_groups_in_gw = 0;
	bool cleanup_in_process = false;
	// 灾难表中尚未清除的位置一律跳过，包括恢复中的位置。
	if (is_location_in_disaster(group_key, st.location, cleanup_in_process)) {
	  continue;
	}
	// 检查候选网关的所有路径，任一路径尚在切换都会影响选择。
	for (auto& state_itr: st.sm_state) {
	  NvmeAnaGrpId anagrp = state_itr.first;
	  // 回切任一端或等待隔离的网关都算忙。
	  if ((st.sm_state[anagrp] ==
	       gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) ||
	      (st.sm_state[anagrp] ==
	       gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED) ||
	      (st.sm_state[anagrp] ==
	       gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL)) {
	    // 用超过初始最小值的负载排除该成员，并记下暂时繁忙的原因。
	    active_ana_groups_in_gw = 0xFFFF;
	    num_busy ++;
	    break; // dont take into account   GWs in the transitive state
	  // 稳定成员只按活动路径计数，全部备用时负载为零。
	  } else if (st.sm_state[anagrp] ==
		     gw_states_per_group_t::GW_ACTIVE_STATE) {
            // how many ANA groups are handled by this GW
	    active_ana_groups_in_gw++;
	  }
	}
	// 完整统计后严格择小，负载相同时保留先遇到的候选。
	if (min_num_ana_groups_in_gw > active_ana_groups_in_gw) {
	  min_num_ana_groups_in_gw = active_ana_groups_in_gw;
	  min_loaded_gw_id = found_gw_id;
	  dout(10) << "choose: gw-id  min_ana_groups " << min_loaded_gw_id
		   << active_ana_groups_in_gw << " min "
		   << min_num_ana_groups_in_gw << dendl;
	}
      }
    }
    // 输出身份有效时即使其他网关仍忙也可接管。
    if (min_loaded_gw_id !=ILLEGAL_GW_ID) { // some GW choosen
      return 0;
    // 无候选但有交接正在进行时返回忙，阻止立即跨位置重试。
    } else if (num_busy) {
      dout(4) << "some GWs are busy " << num_busy
              << "num Available " << num_gws << dendl;
      return -EBUSY;
    } else {
      dout(4) << "no GWs in Active state. num Available " << num_gws << dendl;
      // 没有可用候选且未遇到繁忙成员，允许调用者扩大范围。
      return -ENOENT;
    }
}

// 针对故障网关的一条路径检查暂停窗口、已有交接和接管位置。
void  NVMeofGwMap::find_failover_candidate(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid, bool &propose_pending)
{
  dout(10) << __func__<< " for " << gw_id << " Ana-grp " << grpid << dendl;
  std::chrono::system_clock::time_point now = std::chrono::system_clock::now();
  NvmeGwId min_loaded_gw_id = ILLEGAL_GW_ID;
  auto& gws_states = created_gws[group_key];
  auto gw_state = gws_states.find(gw_id);
  // 优先寻找与当前故障网关同位置的候选。
  NvmeLocation ana_location = gw_state->second.location;
  // 暂停期限未过时暂不选举，交给到期或周期扫描补做。
  if (gw_state->second.allow_failovers_ts > now) {
    dout(4) << "gw " << gw_id << " skip-failovers is set " << dendl;
    return;
  }
  // this GW may handle several ANA groups and  for each
  // of them need to found the candidate GW
  // 只处理该成员正在服务或原本归它所有的组号。
  if ((gw_state->second.sm_state[grpid] ==
       gw_states_per_group_t::GW_ACTIVE_STATE) ||
      gw_state->second.ana_grp_id == grpid) {

    // for all the gateways of the subsystem
    // 在本组查找是否已有人等待该路径的隔离版本。
    for (auto& [gw_id, st]: gws_states) {
      // some GW already started failover/failback on this group
      // 已有等待方时不再启动第二次接管。
      if (st.sm_state[grpid] ==  gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL) {
	dout(4) << "Warning : Failover" << st.blocklist_data[grpid].is_failover
		<<  " already started for the group " << grpid
		<< " by GW " << gw_id << dendl;
	// 原网关退回备用，保留现有等待方。
	gw_state->second.standby_state(grpid);
	return ;
      }
    }
    // Find a GW that takes over the ANA group(s)
    //Find GW among the GWs belong to the same location
    // 首轮严格限定位置并统计稳定成员的活动路径数。
    int rc = find_failover_gw_logic(group_key, gws_states, ana_location,
               min_loaded_gw_id, false);
    // 只有没有候选才放宽位置，繁忙返回值不会触发跨位置选择。
    if (rc == -ENOENT) {
      // looks at all GWs
      dout(10) << "Find Failover GW -look at all Gateways in the pool/group" << dendl;
      // 第二轮允许全组参与，仍排除受灾和过渡中的成员。
      rc = find_failover_gw_logic(group_key, gws_states, ana_location,
                 min_loaded_gw_id, true);
    }
    // 以输出身份是否有效判断两轮中是否选到了接管方。
    if (min_loaded_gw_id != ILLEGAL_GW_ID) {
      propose_pending = true;
      // 启动隔离或直接激活，变更留给外层统一提交。
      set_failover_gw_for_ANA_group(gw_id, group_key, min_loaded_gw_id, grpid);
    } else {
      // not found candidate but map changed.
      // 即使没有接管方，撤销旧活动角色也需要记录。
      if (gw_state->second.sm_state[grpid] ==
	  gw_states_per_group_t::GW_ACTIVE_STATE) {
	propose_pending = true;
	dout(10) << "gw down:  no candidate found " << dendl;
      }
    }
    // 当前故障成员退出该路径，后续扫描可重试无人接管的组号。
    gw_state->second.standby_state(grpid);
  }
}

// 在线网关通过保活信标报告 OSD 进度，推动等待隔离的路径激活。
void NVMeofGwMap::fsm_handle_gw_alive(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeGwMonState & gw_state, gw_states_per_group_t state,
  NvmeAnaGrpId grpid, epoch_t& last_osd_epoch, bool &map_modified)
{
  switch (state) {
  // 只有等待隔离完成的路径依赖本次上报的 OSD 版本。
  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
  {
    // 读取原先设定的秒数供记录，是否完成由版本比较决定。
    int timer_val = get_timer(gw_id, group_key, grpid);
    NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
    // 达到或超过保存的版本即可通过，保存值为零时该比较也成立。
    if (gw_map.blocklist_data[grpid].osd_epoch <= last_osd_epoch) {
      dout(10) << "is-failover: " << gw_map.blocklist_data[grpid].is_failover
	       << " osd epoch changed from "
	       << gw_map.blocklist_data[grpid].osd_epoch
	       << " to "<< last_osd_epoch
	       << " Ana-grp: " << grpid
	       << " timer:" << timer_val << dendl;
      // Failover Gw still alive and guaranteed that
      // 激活该组号并清除已满足的隔离版本。
      gw_state.active_state(grpid);
      // ana group wouldnt be taken back  during blocklist wait period
      // 取消等待计时，避免随后将已完成接管的网关判为超时。
      cancel_timer(gw_id, group_key, grpid);
      // 将激活结果交给保活调用方更新组版本。
      map_modified = true;
    } else {
      dout(20) << "osd epoch not changed from "
	       <<  gw_map.blocklist_data[grpid].osd_epoch
	       << " to "<< last_osd_epoch
	       << " Ana-grp: " << grpid
	       << " timer:" << timer_val << dendl;
    }
  }
  break;

  // 其他角色不会仅凭本次 OSD 版本变化而转换。
  default:
    break;
  }
}

// 网关仍存活但不再提供路径时，按当前角色撤销未完成的交接。
void NVMeofGwMap::fsm_handle_gw_no_subsystems(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified)
{
  switch (state) {
  // 备用或空闲路径不持有需要交出的活动角色。
  case gw_states_per_group_t::GW_STANDBY_STATE:
  case gw_states_per_group_t::GW_IDLE_STATE:
    // nothing to do
    break;

  // 接管准备失去服务条件时不再等待隔离版本。
  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
  {
    // 先停掉接管超时，防止后续触发整台网关下线。
    cancel_timer(gw_id, group_key, grpid);
    auto& gw_st = created_gws[group_key][gw_id];
    // 撤回到备用，等待外层重新评估可用性。
    gw_st.standby_state(grpid);
    map_modified = true;
  }
  break;

  // 当前网关是回切的交出方，失去服务能力时需解除双方等待。
  case gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED:
  {
    auto& gw_id_st = created_gws[group_key][gw_id];
    // 交出方持有回切计时器，在此终止本轮准备。
    cancel_timer(gw_id, group_key,  grpid);
    map_modified = true;
    // 按同一组号查找原计划接收路径的对端。
    for (auto& gw_st: created_gws[group_key]) {
      auto& st = gw_st.second;
      // found GW   that was intended for  Failback for this ana grp
      // 只有处于接收准备态的路径需要一起撤销。
      if (st.sm_state[grpid] ==
      gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) {
    dout(4) << "Warning: Outgoing Failback when GW is without subsystems"
        <<" Owner GW set to standby state " << gw_st.first << "for ANA Group "
        << grpid << dendl;
    // 接收方回到备用，不在中止流程中直接激活。
    st.standby_state(grpid);
    break;
      }
    }
    dout(4) << "Warning: Outgoing Failback when GW is without subsystems"
       <<" Failback GW set to standby state " << gw_id << "for ANA Group "
       << grpid << dendl;
    // 即使没有找到接收方，交出方也要退出等待。
    gw_id_st.standby_state(grpid);
  }
  break;

  // 接收方失去条件或原活动路径撤出时，只改变本端角色。
  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
  case gw_states_per_group_t::GW_ACTIVE_STATE:
  {
    dout(4) << "Set state to Standby for GW " << gw_id << " group "
        << grpid << dendl;
    auto& gw_st = created_gws[group_key][gw_id];
    // 转入备用，外层仍会为网关降级申请提案。
    gw_st.standby_state(grpid);
  }
  break;

  default:
  {
    dout(4) << "Error : Invalid state " << state << "for GW " << gw_id  << dendl;
  }
  }
}

// 根据下线前的路径角色决定取消计时、撤销交接或另选接管方。
void NVMeofGwMap::fsm_handle_gw_down(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified)
{
  switch (state) {
  // 空闲和备用路径没有正在承载的业务需要接管。
  case gw_states_per_group_t::GW_STANDBY_STATE:
  case gw_states_per_group_t::GW_IDLE_STATE:
    // nothing to do
    break;

  // 正等待隔离的接管方也已下线，本轮接管不能继续。
  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
  {
    // 取消原等待，外层会统一将故障方置为备用。
    cancel_timer(gw_id, group_key, grpid);
    map_modified = true;
  }
  break;

  // 回切交出方下线时，双方都不能继续依赖原来的准备过程。
  case gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED:
  {
    auto& gw_id_st = created_gws[group_key][gw_id];
    // 停止由交出方持有的准备计时器。
    cancel_timer(gw_id, group_key,  grpid);
    map_modified = true;
    // 查找同一路径上等待接收的成员。
    for (auto& gw_st: created_gws[group_key]) {
      auto& st = gw_st.second;
      // found GW   that was intended for  Failback for this ana grp
      // 只撤销匹配组号的接收角色，不动其他路径。
      if (st.sm_state[grpid] ==
	  gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) {
	dout(4) << "Warning: Outgoing Failback when GW is down back"
		<<"Owner GW set to standby state " << gw_id << "for ANA Group "
		<< grpid << dendl;
	// 对端回到备用，后续由扫描重新选择服务方。
	st.standby_state(grpid);
	break;
      }
    }
    dout(4) << "Warning: Outgoing Failback when GW is down back"
       <<" Failback GW set to standby state " << gw_id << "for ANA Group "
       << grpid << dendl;
    // 找不到对端时也结束本端准备。
    gw_id_st.standby_state(grpid);
  }
  break;

  // 接收方下线时计时器留在交出方，由其超时检查目标是否仍在。
  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
    // nothing to do - let failback timer expire
    break;

  // 原来正在服务的路径需要尝试接管。
  case gw_states_per_group_t::GW_ACTIVE_STATE:
  {
    // 在调用方清掉活动角色前查找候选，才能识别代管的组号。
    find_failover_candidate(gw_id, group_key, grpid, map_modified);
  }
  break;

  default:
  {
    dout(4) << "Error : Invalid state " << state << "for GW " << gw_id  << dendl;
  }
  }
}

// 成员最终移除前，撤下仍在代管其原属组号的网关。
void NVMeofGwMap::fsm_handle_gw_delete(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  gw_states_per_group_t state , NvmeAnaGrpId grpid, bool &map_modified) {
  //This function is called when GW already passed Failover and its native
  //Ana group has no volumes, so some states are not relevant
  switch (state) {
  // 这里只对备用、空闲和等待接收的删除方寻找代管者。
  case gw_states_per_group_t::GW_STANDBY_STATE:
  case gw_states_per_group_t::GW_IDLE_STATE:
  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
  {
    NvmeGwMonState& gw_state = created_gws[group_key][gw_id];

    // Try to find GW that temporary owns gw-id group that is about to disappear!
    // - if found, this GW should pass to standby for this group
    // 只退役被删网关自己的组号，其他组号仍可能需要服务。
    if (grpid == gw_state.ana_grp_id) {
      auto& gateway_states = created_gws[group_key];
      // 在组号记录仍存在时扫描同组网关。
      for (auto& gs: gateway_states) {
	// 代管者可能仍在服务，也可能已经开始交还路径。
	if ((gs.second.sm_state[grpid] ==
	     gw_states_per_group_t::GW_ACTIVE_STATE) ||
	    (gs.second.sm_state[grpid] ==
	     gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED)) {
	  // 先把匹配者退回备用，并记录组视图变化。
	  gs.second.standby_state(grpid);
	  map_modified = true;
	  // 此处重新读取的是刚改成备用的状态，无法再据此识别先前的回切等待。
	  if (gs.second.sm_state[grpid] ==
	      gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED) {
	    cancel_timer(gs.first, group_key, grpid);
	  }
	  break;
	}
      }
    }
  }
  break;

  default: {
    dout(4) << "Error : Invalid state " << state
	    << "for GW " << gw_id  << dendl;
  }
  }
  // 依赖调用方传入的标志，未命中代管者时本函数没有为其赋值。
  if (map_modified) {
    // 检查活动角色后推进组计数，后续才真正删除组号。
    validate_gw_map(group_key);
    increment_gw_epoch(group_key);
  }
}

// 回切和位置迁移共用同一对准备状态，只有交出方持有计时器。
void NVMeofGwMap::fsm_handle_failback_and_relocation(
  const NvmeGwId &owner_gw_id, const NvmeGwId &failover_gw_id,
  const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid,  bool &map_modified)
{
  auto& gws_states = created_gws[group_key];
  // 先让当前服务方退出活动态并进入交还准备。
  gws_states[failover_gw_id].sm_state[grpid] =
    gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED;
  // 三秒是首次检查双方是否就绪的等待时间，期满未必完成。
  start_timer(failover_gw_id, group_key, grpid, 3);

  // 目标暂处于等待接收状态，不能在此立即激活。
  gws_states[owner_gw_id].sm_state[grpid] =
    gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED;
  // 把两端的准备状态一起交给外层提案。
  map_modified = true;
}

// 在期限到达后复查当前角色，分别处理回切准备和隔离等待。
void NVMeofGwMap::fsm_handle_to_expired(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid,  bool &map_modified)
{
  // GW in Fail-back preparation state fbp
  // 以持有计时器的网关为交出方或等待隔离的接管方。
  auto& fbp_gw_state = created_gws[group_key][gw_id];
  bool grp_owner_found = false;
  // 回切准备计时到期后仍需寻找当前接收方。
  if (fbp_gw_state.sm_state[grpid] ==
      gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED) {
    // 遍历同组成员，用同一个 ANA 组号匹配交接两端。
    for (auto& gw_state: created_gws[group_key]) {
      auto& st = gw_state.second;
      // group owner
      // 目标已退回备用时不会再匹配本次交接。
      if (st.sm_state[grpid] ==
          gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) {
	grp_owner_found = true;
	// 目标仍可用时还需双方都已确认映射进度。
	if (st.availability == gw_availability_t::GW_AVAILABLE) {
	  // 只要一方上次信标的组版本不匹配，就保留已到期的计时器。
	  if (!(fbp_gw_state.last_gw_map_epoch_valid &&
		st.last_gw_map_epoch_valid)) {
	    // Timer is not cancelled so it would expire over
	    // and over as long as both gws are not updated
	    dout(10) << "gw " << gw_id  <<" or gw "
		     << gw_state.first  << "map epochs are not updated "<< dendl;
	    // 不取消也不重设计时，下次扫描再次检查。
	    return;
	  }
	}
	// 找到目标且无需继续等待时停止交出方计时。
	cancel_timer(gw_id, group_key, grpid);
	map_modified = true;
	// unconditionaly previous failover GW  set to standby
	// 无论目标是否仍可用，原服务方都先退回备用。
	fbp_gw_state.standby_state(grpid);
	// 再次按目标可用性决定是否完成交接。
	if (st.availability == gw_availability_t::GW_AVAILABLE) {
	  // 接收方成为活动路径并清除旧的隔离等待版本。
	  st.active_state(grpid);
	  dout(10)  << "Expired Failback-preparation timer from GW "
	            << gw_id << " ANA groupId "<< grpid << dendl;
	  break;
	}
	else {
      // 目标失去服务能力时两端都保持备用。
      st.standby_state(grpid);
      dout(10) << "GW failed during failback/relocation persistency interval"
               << gw_state.first << dendl;
    }
      }
    }
    // 找不到等待接收的成员时中止这次回切。
    if (grp_owner_found == false) {
      // 停止计时并撤销交出方角色，避免反复处理同一次失败。
      cancel_timer(gw_id, group_key, grpid);
      fbp_gw_state.standby_state(grpid);
      dout(4) << "group owner/relocation target not found "
              << grpid << " GW: " << gw_id << dendl;
      dout(10) << "Failback unsuccessfull GW: " << gw_id
               << " becomes Standby for the ANA groupId " << grpid  << dendl;
      map_modified = true;
    }
  // 等待隔离超时意味着接管方未及时报告所需的 OSD 版本。
  } else if (fbp_gw_state.sm_state[grpid] ==
	     gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL) {
    dout(4) << "Warning: Expired GW_WAIT_BLOCKLIST_CMPL timer "
	    << "from GW, Force exit the GW " << gw_id
	    << " ANA groupId: "<< grpid << dendl;
    //another Trigger for GW down (failover)
    // 以整台接管网关下线处理，连同其他路径一起重新评估。
    process_gw_map_gw_down(gw_id, group_key, map_modified);
  }
  // 这里使用累计修改标志，下线流程本身也可能已推进组版本。
  if (map_modified) {
    // 复查活动路径冲突，再使订阅能够观察状态变化。
    validate_gw_map(group_key);
    increment_gw_epoch(group_key);
  }
}

// OSD 服务暂不可写时，由等待回调保存稍后重新发起隔离所需的数据。
struct CMonRequestProposal : public Context {
  // 借用原映射访问所属监视器，回调不拥有映射对象。
  NVMeofGwMap *m;
  // 复制待隔离地址，原信标内容在登记回调前已被清除。
  entity_addrvec_t addr_vect;
  // 保存绝对失效时刻，等待可写期间不延长期限。
  utime_t expires;
  // 按值保存地址和期限，未保存原接管路径的组号或版本引用。
  CMonRequestProposal(
    NVMeofGwMap *mon , entity_addrvec_t addr_vector, utime_t until)
    : m(mon), addr_vect(addr_vector), expires (until)  {}
  // 唤醒后按此时的可写性行动，未根据回调结果码单独区分取消。
  void finish(int r) {
    dout(10) << "osdmon is  writable? "
	     << m->mon->osdmon()->is_writeable() << dendl;
    // 排队期间服务状态可能改变，重新检查能否修改 OSD 草稿。
    if (m->mon->osdmon()->is_writeable()) {
      // 写入待提交的隔离名单，所得版本只存在于本次回调中。
      epoch_t epoch = m->mon->osdmon()->blocklist(addr_vect, expires);
      dout(10) << "epoch " << epoch << dendl;
      // 请求 OSD 服务发起自己的提案，此处不等待其提交。
      m->mon->nvmegwmon()->request_proposal(m->mon->osdmon());
    } else {
      // 仍不可写时把新的上下文交给等待队列，沿用原地址和到期时刻。
      m->mon->osdmon()->wait_for_writeable_ctx(
	new CMonRequestProposal(m, addr_vect, expires)
      );
    }
  }
};

void NVMeofGwMap::get_health_checks(health_check_map_t *checks) 
{
  list<string> singleGatewayDetail;
  list<string> gatewayDownDetail;
  list<string> gatewayInDeletingDetail;
  int deleting_gateways = 0;
  for (const auto& [group_key, gw_created_map]: created_gws) {
    auto& group = group_key.second;
    if ( gw_created_map.size() == 1) {
      ostringstream ss;
      ss << "NVMeoF Gateway Group '" << group << "' has 1 gateway." ;
      singleGatewayDetail.push_back(ss.str());
    }
    for (const auto& [gw_id, gw_created]: gw_created_map) {
      if (gw_created.availability == gw_availability_t::GW_UNAVAILABLE) {
        ostringstream ss;
        ss << "NVMeoF Gateway '" << gw_id << "' is unavailable." ;
        gatewayDownDetail.push_back(ss.str());
      } else if (gw_created.availability == gw_availability_t::GW_DELETING) {
        deleting_gateways++;
        utime_t now = ceph_clock_now();
        bool found_deleting_time = false;
        auto gws_deleting_time = mon->nvmegwmon()->gws_deleting_time;
        auto group_it = gws_deleting_time.find(group_key);
        if (group_it != gws_deleting_time.end()) {
          auto& gw_map = group_it->second;
          auto gw_it = gw_map.find(gw_id);
          if (gw_it != gw_map.end()) {
            found_deleting_time = true;
            utime_t delete_time = gw_it->second;
            if ((now - delete_time) > g_conf().get_val<std::chrono::seconds>("mon_nvmeofgw_delete_grace").count()) {
              ostringstream ss;
              ss << "NVMeoF Gateway '" << gw_id << "' is in deleting state.";
              gatewayInDeletingDetail.push_back(ss.str());
            }
          }
        }
        if (!found_deleting_time) {
          // DELETING gateway not found in gws_deleting_time, set timeout now 
          mon->nvmegwmon()->gws_deleting_time[group_key][gw_id] = now; 
        }
      }
    }
  }
  if (deleting_gateways == 0) {
    // no gateway in GW_DELETING state currently, flush old gws_deleting_time
    mon->nvmegwmon()->gws_deleting_time.clear();
  }

  if (!singleGatewayDetail.empty()) {
    ostringstream ss;
    ss << singleGatewayDetail.size() << " group(s) have only 1 nvmeof gateway"
      << "; HA is not possible with single gateway.";
    auto& d = checks->add("NVMEOF_SINGLE_GATEWAY", HEALTH_WARN,
        ss.str(), singleGatewayDetail.size());
    d.detail.swap(singleGatewayDetail);
  }
  if (!gatewayDownDetail.empty()) {
    ostringstream ss;
    ss << gatewayDownDetail.size() << " gateway(s) are in unavailable state"
      << "; gateway might be down, try to redeploy.";
    auto& d = checks->add("NVMEOF_GATEWAY_DOWN", HEALTH_WARN,
        ss.str(), gatewayDownDetail.size());
    d.detail.swap(gatewayDownDetail);
  }
  if (!gatewayInDeletingDetail.empty()) {
    ostringstream ss;
    ss << gatewayInDeletingDetail.size() << " gateway(s) are in deleting state"
      << "; namespaces are automatically balanced across remaining gateways, "
      << "this should take a few minutes.";
    auto& d = checks->add("NVMEOF_GATEWAY_DELETING", HEALTH_WARN,
        ss.str(), gatewayInDeletingDetail.size());
    d.detail.swap(gatewayInDeletingDetail);
  }
}

// 从故障网关的命名空间重建访问地址，向 OSD 服务申请限时隔离。
int NVMeofGwMap::blocklist_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid, epoch_t &epoch, bool failover)
{
  // find_already_created_gw(gw_id, group_key);
  // 地址取自故障方而非将要接管路径的成员。
  NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
  NvmeNonceVector nonces;

  // 本次按子系统重建分组地址，不依赖旧版信标附带的随机标识表。
  NvmeAnaNonceMap nonce_map;
  // 扫描所有子系统，不能仅隔离触发本次接管的单个组号。
  for (const auto& sub: gw_map.subsystems) { // recreate nonce map from subsystems
    // 每个命名空间提供所属 ANA 组及对应的访问标识。
    for (const auto& ns: sub.namespaces) {
	  // 外部组号减一后才能与状态表中的内部下标对应。
	  auto& nonce_vec = nonce_map[ns.anagrpid-1]; //Converting  ana groups to offsets
	  // 同一组内重复出现的地址只收集一次。
	  if (std::find(nonce_vec.begin(), nonce_vec.end(), ns.nonce) == nonce_vec.end())
	    nonce_vec.push_back(ns.nonce);
    }
  }
  // 依次合并故障网关状态表中全部组号对应的地址。
  for (auto& state_itr: gw_map.sm_state) {
    // to make blocklist on all clusters of the failing GW
    // 这里按组追加，同一地址跨组出现时仍可能重复。
    nonces.insert(nonces.end(), nonce_map[state_itr.first].begin(),
        nonce_map[state_itr.first].end());
  }
  // 提取后立即清空子系统，即使随后解析失败也不会在这里恢复。
  gw_map.subsystems.clear();
  // 至少有一个访问标识才构造隔离请求。
  if (nonces.size() > 0) {
    NvmeNonceVector &nonce_vector = nonces;
    std::string str = "[";
    entity_addrvec_t addr_vect;

    // 读取默认隔离持续秒数，换算成 OSD 映射所需的绝对时刻。
    double d = g_conf().get_val<double>("mon_osd_blocklist_default_expire");
    utime_t expires = ceph_clock_now();
    // 排队重试也沿用这个截止时间。
    expires += d;
    dout(10) << " blocklist timestamp " << expires << dendl;
    // 将各地址按地址向量语法组成带方括号的列表。
    for (auto &it: nonce_vector ) {
      if (str != "[") str += ",";
      str += it;
    }
    str += "]";
    // 整体解析成功后才能把地址交给 OSD 服务。
    bool success = addr_vect.parse(&str[0]);
    dout(10) << str << " parse success " << success <<  " network vector: " << addr_vect
	     << " " << addr_vect.size() << dendl;
    // 解析失败返回非零，调用方会直接激活接管路径。
    if (!success) {
      return 1;
    }

    // OSD 服务不可写时不能直接修改待提交增量。
    if (!mon->osdmon()->is_writeable()) {
      dout(10) << "osdmon is not writable, waiting, epoch = " << epoch << dendl;
      // 等待队列接管回调，此分支不会给调用方的版本引用赋值。
      mon->osdmon()->wait_for_writeable_ctx(
	new CMonRequestProposal(this, addr_vect, expires)
      );
      // return false;
    } else {
      // 取得的是包含隔离项的待提交 OSD 版本，尚无提交完成通知。
      epoch = mon->osdmon()->blocklist(addr_vect, expires);
      // 写入增量后再次检查可写性，避免直接请求不可写服务提案。
      if (!mon->osdmon()->is_writeable()) {
	dout(10) << "osdmon is not writable after blocklist is "
		 << "done, waiting, epoch = " << epoch << dendl;
	// 再次排队时保留已取得的版本，回调不回填后续版本。
	mon->osdmon()->wait_for_writeable_ctx(
	  new CMonRequestProposal(this, addr_vect, expires)
	);
        // return false;
      } else {
	// 显式要求 OSD 服务提案，网关映射仍由本服务另行提交。
	mon->nvmegwmon()->request_proposal(mon->osdmon());
      }
    }
    dout(10) << str << " mon->osdmon()->blocklist: epoch : " << epoch
	     << " address vector: " << addr_vect << " "
	     << addr_vect.size() << dendl;
  } else {
    dout(4) << "Error: No nonces context present for gw: "
	    << gw_id  << " ANA group: " << grpid << dendl;
    // 没有地址可隔离时与地址解析失败使用相同返回值。
    return 1;
  }
  // 返回零也覆盖仅登记可写回调的情况，不能据此认定隔离已生效。
  return 0;
}

void  NVMeofGwMap::validate_gw_map(const NvmeGroupKey& group_key)
{
  for (auto& gw_created: created_gws[group_key]) {
    auto gw_id = gw_created.first;
    for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
      NvmeAnaGrpId ana_group = state_itr.first;
      int count = 0;
      for (auto& gw_created_pair: created_gws[group_key]) {
	auto& st = gw_created_pair.second;
	if (st.sm_state[ana_group] == gw_states_per_group_t::GW_ACTIVE_STATE) {
	  count ++;
	  if (count == 2) {
	    dout(1) << "Critical Error : number active states per ana-group "
		    << ana_group << "more than 1 in pool-group " << group_key
		    << dendl;
	    dout(4) << created_gws[group_key] << dendl;
	  }
	}
      }
    }
    break;
  }
}

// 校验普通差量信标的连续性，失败时返回本机最后接受的序列。
bool NVMeofGwMap::put_gw_beacon_sequence_number(const NvmeGwId &gw_id,
	  int gw_version, const NvmeGroupKey& group_key,
	  uint64_t beacon_sequence, uint64_t& old_sequence)
{
  bool rc = true;
  NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
  // 旧协议传完整列表，跳过序列约束。
  if (gw_version > BEACON_VERSION_LEGACY) {
    uint64_t seq_number = gw_map.beacon_sequence;
    // 正常要求加一，双方均为零的启动情形也允许通过。
    if ((beacon_sequence != seq_number+1) &&
        !(beacon_sequence == 0 && seq_number == 0 )) {// new GW startup
        rc = false;
        // 保留旧进度供应答，不能让缺失中间更新的信标推进基线。
        old_sequence = seq_number;
        dout(4) << "Warning: GW " << gw_id
                << " sent beacon sequence out of order, expected "
                << seq_number +1 << " received " << beacon_sequence << dendl;
        // 标记下次正确上报需要从空快照重建。
        gw_map.beacon_sequence_ooo = true;
    } else {
      // 记录已接受的序列，乱序标记留给合并子系统时消费。
      gw_map.beacon_sequence = beacon_sequence;
    }
  }
  return rc;
}

// 启动握手直接建立新的序列基准，不与上次进程的尾号比较。
bool NVMeofGwMap::set_gw_beacon_sequence_number(const NvmeGwId &gw_id,
	 int gw_version, const NvmeGroupKey& group_key, uint64_t beacon_sequence)
{
  NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
  // 只有增强版信标维护这两个序列字段。
  if (gw_version > BEACON_VERSION_LEGACY) {
      gw_map.beacon_sequence = beacon_sequence;
      // 新握手已重置基线，不再要求按旧序列补发。
      gw_map.beacon_sequence_ooo = false;
      dout(10) << gw_id << " set beacon_sequence " << beacon_sequence << dendl;
  }
  return true;
}


// 由周期任务和普通信标共同驱动，按绝对期限扫描各路径计时器。
void NVMeofGwMap::update_active_timers(bool &propose_pending)
{
  // 本轮使用同一墙钟时刻，与启动时计算截止时间的时钟一致。
  const auto now = std::chrono::system_clock::now();
  // 先按池和组定位计时表，再按网关与 ANA 组号分派。
  for (auto& [group_key, timers]: fsm_timers) {
    auto& [pool, group] = group_key;
    for (auto& [gw_id, to]: timers) {
      // 每个组号有独立开关，取消后仍可保留原来的截止值。
      for (auto &to_itr:to.data) {
	// 未启动或已取消的记录不再参与时间比较。
	if (to.data[to_itr.first].timer_started == 0) continue;
	dout(20) << "Checking timer for GW " << gw_id << " ANA GRP "
		 << to_itr.first<< " value(seconds): "
		 << (int)to.data[to_itr.first].timer_value << dendl;
	// 到达截止时刻即检查，是否撤销计时由状态机决定。
	if (now >= to.data[to_itr.first].end_time) {
	  // 将修改标志传给超时处理，等待双方版本时可以保留到下次扫描。
	  fsm_handle_to_expired(
	    gw_id,
	    std::make_pair(pool, group), to_itr.first, propose_pending);
	}
      }
    }
  }
}

// 启动或覆盖指定路径的计时器，传入值按秒解释。
void NVMeofGwMap::start_timer(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId anagrpid, uint8_t value_sec)
{
  // 启用该记录并保存原始时长，便于与绝对截止时间区分。
  fsm_timers[group_key][gw_id].data[anagrpid].timer_started = 1;
  fsm_timers[group_key][gw_id].data[anagrpid].timer_value = value_sec;
  dout(10) << "start timer for ana " << anagrpid << " gw "
	   << gw_id << "value sec " << (int)value_sec << dendl;
  // 按当前系统时间重新计算期限，覆盖此前可能已过期的时间点。
  const auto now = std::chrono::system_clock::now();
  fsm_timers[group_key][gw_id].data[anagrpid].end_time =
    now + std::chrono::seconds(value_sec);
}

// 读取上次设置的持续秒数，不能用它判断还剩多久或是否仍在计时。
int NVMeofGwMap::get_timer(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, NvmeAnaGrpId anagrpid)
{
  auto timer = fsm_timers[group_key][gw_id].data[anagrpid].timer_value;
  return timer;
}

// 只关闭扫描开关，保留时长和截止时刻供后续重用。
void NVMeofGwMap::cancel_timer(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, NvmeAnaGrpId anagrpid)
{
  // 下次扫描即使发现旧期限已过，也会跳过此记录。
  fsm_timers[group_key][gw_id].data[anagrpid].timer_started = 0;
}
