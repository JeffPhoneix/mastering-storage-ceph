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

#ifndef MON_NVMEOFGWTYPES_H_
#define MON_NVMEOFGWTYPES_H_
#include <string>
#include <iomanip>
#include <map>
#include <iostream>
#include <list>
#include <vector>
#include <cstdint>
#include <chrono>
#include "include/types.h"
#include "msg/msg_types.h"

// 网关标识在所属池和网关组内索引监视器记录。
using NvmeGwId = std::string;
// 回切位置以字符串表示。
using FailbackLocation = std::string;
// 同一位置的网关共用一份灾难恢复状态。
using NvmeLocation = std::string;
// 先按存储池、再按网关组区分同名网关。
using NvmeGroupKey = std::pair<std::string, std::string>;
// 子系统的限定名称用于关联两次信标中的同一子系统。
using NvmeNqnId = std::string;
// 监视器以从零开始的偏移索引 ANA 组，信标中的组号从一开始。
using NvmeAnaGrpId = uint32_t;


// 每个网关对每个 ANA 组各有一个内部状态，回切时两端的状态不同。
enum class gw_states_per_group_t {
  // 旧版定长表用空闲态填充尚未分配的槽。
  GW_IDLE_STATE = 0, //invalid state
  // 备用网关对该组导出不可访问路径。
  GW_STANDBY_STATE,
  // 该网关已承担此组的访问。
  GW_ACTIVE_STATE,
  // 原属网关等待接管方退出，尚未恢复优化路径。
  GW_OWNER_WAIT_FAILBACK_PREPARED,
  // 临时接管方进入回切准备，由它启动回切计时器。
  GW_WAIT_FAILBACK_PREPARED,
  // 此态会导出优化路径，监视器仍在等信标回报所需的 OSDMap 版本。
  GW_WAIT_BLOCKLIST_CMPL
};

// 客户端只接收路径可达性，无法据此区分所有内部过渡态。
enum class gw_exported_states_per_group_t {
  // 客户端把该路径通知为优化路径。
  GW_EXPORTED_OPTIMIZED_STATE = 0,
  // 向量中的空槽和回切准备中的组都按不可访问下发。
  GW_EXPORTED_INACCESSIBLE_STATE
};

// 整台网关的可用性独立于它在各 ANA 组中的角色。
enum class gw_availability_t {
  // 创建记录或快速重启后，网关尚未上报可用态。
  GW_CREATED = 0,
  // 可用信标触发保活和各组状态检查。
  GW_AVAILABLE,
  // 生成客户端映射时跳过不可用网关。
  GW_UNAVAILABLE,
  // 删除进行中仍保留记录，掉线不能覆盖这个状态。
  GW_DELETING,
  // 枚举另留删除完成值，不能据此推断映射仍含该网关。
  GW_DELETED
};

// 管理员设置的开关独立于信标报告的在线状态。
enum class gw_admin_state_t {
  // 新建记录默认允许网关参与服务。
  GW_ADMIN_ENABLED = 0,
  // 管理禁用可触发组迁移，即使网关仍在发信标。
  GW_ADMIN_DISABLED,
};

// 增量信标用操作类型说明如何更新已有子系统列表。
enum class subsystem_change_t {
  // 新增项也是未携带操作描述时的构造默认值。
  SUBSYSTEM_ADDED,
  // 同一限定名称下的子系统内容发生变化。
  SUBSYSTEM_CHANGED,
  // 接收方按限定名称移除旧项。
  SUBSYSTEM_DELETED
};

// 冗余网关尚未分配自有组时用此哨兵值。
#define REDUNDANT_GW_ANA_GROUP_ID 0xFF
// 键是本机参与的组偏移，可能包含替其他网关接管的组。
using SmState = std::map < NvmeAnaGrpId, gw_states_per_group_t>;

// 向量下标就是组偏移，每项同时带导出状态和封禁所需的 OSDMap 版本。
using ana_state_t =
  std::vector<std::pair<gw_exported_states_per_group_t, epoch_t>>;

// 信标只保留关联 ANA 组和封禁地址所需的命名空间信息。
struct BeaconNamespace {
  // 构造封禁列表时要将上报的组号减一才能匹配状态表。
  NvmeAnaGrpId anagrpid;
  // 此字符串参与拼装故障网关的 Ceph 地址向量。
  std::string  nonce;

  // Define the equality operator
  // 组归属或地址标识改变都应触发子系统差异。
  bool operator==(const BeaconNamespace& other) const {
    return anagrpid == other.anagrpid &&
      nonce == other.nonce;
  }
};

// Beacon Listener represents an NVME Subsystem listener,
// which generally does not have to use TCP/IP.
// It is derived from the SPDK listener JSON RPC representation.
// For more details, see
// https://spdk.io/doc/jsonrpc.html#rpc_nvmf_listen_address.
// 监听端点按信标中的三个字符串保存。
struct BeaconListener {
  // 地址族参与比较，不能只比较地址文本。
  std::string address_family; // IPv4 or IPv6
  // 保存监听地址原文。
  std::string address;        //
  // 服务标识按字符串传递，编解码时不转为整数端口。
  std::string svcid;          // port

  // Define the equality operator
  // 三项逐一相等才把两次上报视为同一端点。
  bool operator==(const BeaconListener& other) const {
    return address_family == other.address_family &&
      address == other.address &&
      svcid == other.svcid;
  }
};

// 一个子系统同时携带前端监听信息和后端命名空间归属。
struct BeaconSubsystem {
  // 增量合并时以此名称查找旧记录。
  NvmeNqnId nqn;
  // 监听器顺序也会影响列表相等性。
  std::list<BeaconListener>  listeners;
  // 故障转移时从这些命名空间重建各组的封禁地址。
  std::list<BeaconNamespace> namespaces;
  // 操作描述单独编码，不属于子系统内容。
  subsystem_change_t change_descriptor = subsystem_change_t::SUBSYSTEM_ADDED;

  // Define the equality operator
  // 只比较名称和两份有序列表，操作标签不同不会单独造成内容变化。
  bool operator==(const BeaconSubsystem& other) const {
    return nqn == other.nqn &&
      listeners == other.listeners &&
      namespaces == other.namespaces;
  }
};

// 变更描述按此列表的顺序逐项配对。
using BeaconSubsystems = std::list<BeaconSubsystem>;

// 一个组可涉及多个待封禁的地址标识。
using NvmeNonceVector = std::vector<std::string>;
// 按内部组偏移汇集命名空间上报的地址标识。
using NvmeAnaNonceMap = std::map <NvmeAnaGrpId, NvmeNonceVector>;

// 每个组独立记录封禁进度，供接管状态机和客户端视图共同使用。
struct Blocklist_data{
  // 信标报告的 OSDMap 版本达到此值时可结束等待。
  epoch_t osd_epoch;
  // 标记此条记录是否用于故障接管。
  bool is_failover;
  // 默认插入的记录没有待确认的版本。
  Blocklist_data() {
    osd_epoch = 0;
    // 新记录默认按故障转移标记。
    is_failover = true;
  };
  // 解码时同时恢复版本和用途，避免套用默认标记。
  Blocklist_data(epoch_t epoch, bool failover)
    : osd_epoch(epoch), is_failover(failover) {};
};

// 真实状态项需要有同键的封禁记录，导出时按键查找。
using BlocklistData = std::map<NvmeAnaGrpId, Blocklist_data>;

// 监视器保留网关的完整状态，从中提取客户端可见的子集。
struct NvmeGwMonState {
  // ana-group-id allocated for this GW, GW owns this group-id
  // 自有组与当前实际服务的组集合可以不同。
  NvmeAnaGrpId ana_grp_id;
  // in absence of  beacon  heartbeat messages it becomes inavailable
  // 删除中和不可用的记录都会被客户端视图过滤。
  gw_availability_t availability;
  // "true" if the last epoch seen by the gw-client is up-to-date
  // 回切时若原属网关可用，双方都要确认映射版本才结束准备。
  bool last_gw_map_epoch_valid;
  // in order to identify gws that did not exit upon failover
  // 掉线后清除此标记，用来识别未重新完成启动的网关。
  bool performed_full_startup;
  // gateway susbsystem and their state machine states
  // 监视器把信标差异合并到这份子系统列表。
  BeaconSubsystems subsystems;
  // 兼容旧信标的缓存，切换到增量处理后可清空。
  NvmeAnaNonceMap nonce_map;

  // state machine states per ANA group
  // 按组记录本机是备用、活动还是等待交接。
  SmState sm_state;
  // 各组等待的 OSDMap 版本随内部状态一起保存。
  BlocklistData blocklist_data;
  //ceph entity address allocated for the GW-client that represents this GW-id
  // 订阅检查用对端地址查找该网关及其所属组。
  entity_addrvec_t addr_vect;
  // 记录已接收的信标序号，供应答和乱序恢复使用。
  uint64_t beacon_sequence = 0;// sequence number of last beacon copied to GW state
  // 置位时客户端会丢弃差异基准并重新对齐序号。
  bool beacon_sequence_ooo = false; // last beacon sequence was out of order;
  // 按取模结果控制可用且序号正确的信标应答频率。
  uint16_t beacon_index = 0; // used for filter acks sent to the client as response to beacon
  /**
   * during redeploy action and maybe other emergency use-cases gw performs scenario
   * that we call fast-reboot. It quickly reboots(due to redeploy f.e) and sends the
   * first beacon to monitor in "Created" state while according to monitor FSM it
   * still appears "Available".
   * This lost of synchronizarion with GW is detected by monitor. After fast reboot, the monitor
   * still considers this GW as not eligible for owning any ANA group until it becomes
   * in Available state (sends the next beacon that includes the subsystems information).
   * In this specific fast-reboot case, we prefer to avoid failing over the ANA groups
   * that were owned by this GW for a short time frame, assuming that this GW will be
   * in Available State in few seconds. Doing too many failovers and failbacks
   * in a very short times frame, on many GWs, is causing a lot of pain to the
   * initiators, up to the point that they might stuck.
   *
   * So was decided to set to GW new timeout varible "allow_failovers_ts" - no failovers
   * are performed to GW's pool-group until this time. The duration is configurable:
   * "mon_nvmeofgw_skip_failovers_interval" for the fast-reboot/redeploy case and
   * "mon_nvmeofgw_delay_internal_failovers" for self initiated failovers (GW delete,
   * GW admin disable). The epoch value (default) means "not set". When the time
   * expires, the monitor handles the abandoned ANA groups once and resets it to "not set".
   * this variable is not persistent - not serialized to peers, so need to prevent
   * it from being overriden by new epochs in monitor's function create_pending -
   * function restore_pending_map_info is called for this purpose
  */
  // 管理状态随网关映射扩展字段保存，默认启用。
  gw_admin_state_t gw_admin_state = gw_admin_state_t::GW_ADMIN_ENABLED;
  // 位置用于判断跨位置回切是否获准。
  std::string location = "";
  // default (epoch) means "skip-failovers is not set"
  // 本地推迟故障转移的截止时刻，默认时间原点表示未设置。
  std::chrono::system_clock::time_point allow_failovers_ts{};
  // 初始值回拨三十秒，之后由掉线路径记录实际时刻。
  std::chrono::system_clock::time_point last_gw_down_ts =
             std::chrono::system_clock::now() - std::chrono::seconds(30);
  // 回切检查需等系统时钟越过此时刻，初始无额外延迟。
  std::chrono::system_clock::time_point delay_failbacks_ts =
             std::chrono::system_clock::now();
  // 默认构造只显式指定冗余组号，读取可用性等字段前需另行赋值。
  NvmeGwMonState(): ana_grp_id(REDUNDANT_GW_ANA_GROUP_ID) {}

  // 指定组号创建记录时从创建态开始，尚未确认映射和完整启动。
  NvmeGwMonState(NvmeAnaGrpId id)
    : ana_grp_id(id), availability(gw_availability_t::GW_CREATED),
      last_gw_map_epoch_valid(false), performed_full_startup(false) {}
  // 掉线后要求网关重新完成启动，同时保留正在删除的状态。
  void set_unavailable_state() {
    // 仅非删除中的网关转为不可用。
    if (availability != gw_availability_t::GW_DELETING) {
      //for not to override Deleting
      availability = gw_availability_t::GW_UNAVAILABLE;
    }
     // after setting this state, the next time monitor sees GW,
     // it expects it performed the full startup
    // 即使保留删除态，也要撤销上一次启动确认。
    performed_full_startup = false;
  }
  // 掉线后清零序号，乱序标志和应答计数另行维护。
  void reset_beacon_sequence(){
    beacon_sequence = 0;
  }
  // 仅切换指定组的备用角色，保留已有封禁记录。
  void standby_state(NvmeAnaGrpId grpid) {
    sm_state[grpid]       = gw_states_per_group_t::GW_STANDBY_STATE;
  }
  // 接管完成或直接激活时结束该组的版本等待。
  void active_state(NvmeAnaGrpId grpid) {
    sm_state[grpid]       = gw_states_per_group_t::GW_ACTIVE_STATE;
    // 清零版本后，后续导出不再携带本次封禁门槛。
    blocklist_data[grpid].osd_epoch = 0;
  }
  // 用系统时钟记录掉线时间，供后续判断重启间隔。
  void set_last_gw_down_ts(){
    last_gw_down_ts = std::chrono::system_clock::now();
  }
};

// 客户端按子系统接收整份按组排列的路径状态。
struct NqnState {
  // 编码时从值对象取名称，解码时也用它重建索引。
  std::string nqn;          // subsystem NQN
  // 空缺组保留占位项，避免后续路径对应到错误的组。
  ana_state_t ana_state;    // subsystem's ANA state

  // constructors
  // 解码已导出的向量时直接复制，无需再次推导状态。
  NqnState(const std::string& _nqn, const ana_state_t& _ana_state)
    : nqn(_nqn), ana_state(_ana_state)  {}
  // 监视器为每个子系统把稀疏的组状态展开为连续向量。
  NqnState(
    const std::string& _nqn, const SmState& sm_state,
    const NvmeGwMonState & gw_created)
    : nqn(_nqn)  {
    // 始终指向下一项要占用的向量下标。
    uint32_t i = 0;
    // 按组偏移升序处理，只需在尾部追加。
    for (auto& state_itr: sm_state) {
      // 遇到跳号先补齐前面的空槽。
      if (state_itr.first > i) {
	uint32_t num_to_add = state_itr.first - i;
        // add fake elements to the ana_state in order to
	// preserve vector index == correct ana_group_id
	// 每个缺失偏移都要占一项，客户端会把下标加一作为组号。
	for (uint32_t j = 0; j < num_to_add; j++) {
	  std::pair<gw_exported_states_per_group_t, epoch_t> state_pair;
	  // 空槽不能让客户端启用路径。
	  state_pair.first =
	    gw_exported_states_per_group_t::GW_EXPORTED_INACCESSIBLE_STATE;
	  // 占位项没有需要确认的封禁版本。
	  state_pair.second = 0;
	  ana_state.push_back(state_pair);
	}
	// 补齐后下一个下标恰好等于当前真实组的偏移。
	i += num_to_add;
      }
      std::pair<gw_exported_states_per_group_t, epoch_t> state_pair;
      // 活动态和等待封禁确认态均导出优化路径，其余状态一律不可访问。
      state_pair.first = (
	(sm_state.at(state_itr.first) ==
	 gw_states_per_group_t::GW_ACTIVE_STATE) ||
	(sm_state.at(state_itr.first) ==
	 gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL))
	? gw_exported_states_per_group_t::GW_EXPORTED_OPTIMIZED_STATE
	: gw_exported_states_per_group_t::GW_EXPORTED_INACCESSIBLE_STATE;
      // 每个真实组都必须有封禁记录，缺键时 at 会抛出异常。
      state_pair.second =
	gw_created.blocklist_data.at(state_itr.first).osd_epoch;
      // 写入真实组后再推进下标，不额外填充尾部。
      ana_state.push_back(state_pair);
      i++;
    }
  }
};

// 客户端以限定名称索引子系统，便于和上次映射逐项比较。
typedef std::map<NvmeNqnId, NqnState> GwSubsystems;

// 单个网关的下发视图只保留应用路径变化和确认信标所需的信息。
struct NvmeGwClientState {
  // 表示网关自有组偏移，冗余网关可携带哨兵值。
  NvmeAnaGrpId group_id;
  // 取自待发送映射，单播切片使用所属组的版本。
  epoch_t gw_map_epoch;
  // 客户端逐个子系统比较路径状态，找出需要通知的变化。
  GwSubsystems subsystems;
  // 传递生成视图时的网关可用性。
  gw_availability_t availability;
  // 发生乱序时客户端从这个序号加一重新发送。
  uint64_t last_beacon_seq_number;
  // 置位后客户端忽略本次路径更新并清空上次信标基准。
  bool last_beacon_seq_ooo; //out of order sequence
  // 来自映射已发布的特性位，和连接编码参数分开传递。
  uint64_t map_features; // last map features
  // 先复制网关级状态，随后由调用方逐个填入子系统。
  NvmeGwClientState(NvmeAnaGrpId id, epoch_t epoch, gw_availability_t available,
     uint64_t sequence, bool sequence_ooo, uint64_t last_published_features)
    : group_id(id), gw_map_epoch(epoch), availability(available),
      last_beacon_seq_number(sequence), last_beacon_seq_ooo(sequence_ooo),
	  map_features(last_published_features) {}

  // 旧版解码缺少序号和特性时，新对象保留这里的零值。
  NvmeGwClientState()
    : NvmeGwClientState(
      REDUNDANT_GW_ANA_GROUP_ID, 0, gw_availability_t::GW_UNAVAILABLE, 0, 0, 0) {}
};

// 每个网关的每个组可独立等待回切准备或封禁确认超时。
struct Tmdata {
  // 启动时置一、取消时清零，扫描时据此跳过已取消项。
  uint32_t timer_started; // statemachine timer(timestamp) set in some state
  // 保存启动时指定的超时秒数。
  uint8_t timer_value;
  // 扫描使用系统时钟的绝对截止时刻，跨监视器按毫秒传递。
  std::chrono::system_clock::time_point end_time;
  // 新建槽未启动，截止时刻暂不参与超时判断。
  Tmdata() {
    timer_started = 0;
    timer_value = 0;
  }
};

// 组偏移决定超时应交给哪个状态机。
using TmData = std::map<NvmeAnaGrpId, Tmdata>;

// 汇集一台网关的组计时器，独立于客户端路径视图。
struct NvmeGwTimerState {
  // 取消后可保留槽位，是否有效由启动标记决定。
  TmData data;
  // 初始映射为空，按需创建各组计时器。
  NvmeGwTimerState() {};
};

// 灾难位置在恢复阶段单独记录是否已开始回切。
struct LocationState {
  // 为真时允许恢复中的位置参与回切。
  bool failbacks_in_process; //failbacks allowed in recovering state
  // 新建位置记录尚未进入回切阶段。
  LocationState() {
    failbacks_in_process = 0;
  }
};

// 同一网关组内按网关标识分发客户端视图。
using NvmeGwMonClientStates = std::map<NvmeGwId, NvmeGwClientState>;
// 计时器先按网关定位，再按组偏移定位。
using NvmeGwTimers = std::map<NvmeGwId, NvmeGwTimerState>;
// 监视器在这里保留同组各网关的内部记录。
using NvmeGwMonStates = std::map<NvmeGwId, NvmeGwMonState>;
// 同一网关组内按位置跟踪灾难恢复进度。
using LocationStates = std::map<NvmeLocation, LocationState>;

#endif /* SRC_MON_NVMEOFGWTYPES_H_ */
