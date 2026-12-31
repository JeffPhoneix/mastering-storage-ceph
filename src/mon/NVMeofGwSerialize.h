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
#ifndef MON_NVMEOFGWSERIALIZE_H_
#define MON_NVMEOFGWSERIALIZE_H_

#include "include/container_ios.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define MODULE_PREFFIX "nvmeofgw "
#define dout_prefix *_dout << MODULE_PREFFIX << __PRETTY_FUNCTION__ << " "
// 旧版按十六个固定槽传输，当前带键的组表按实际条数编码。
#define MAX_SUPPORTED_ANA_GROUPS 16

inline std::ostream& operator<<(
  std::ostream& os, const gw_exported_states_per_group_t value) {
  switch (value) {
  case gw_exported_states_per_group_t::GW_EXPORTED_OPTIMIZED_STATE:
    os << "OPTIMIZED ";
    break;
  case gw_exported_states_per_group_t::GW_EXPORTED_INACCESSIBLE_STATE:
    os << "INACCESSIBLE ";
    break;
  default:
    os << "Invalid " << (int)value << " ";
  }
  return os;
}

inline std::ostream& operator<<(
  std::ostream& os, const gw_states_per_group_t value) {
  switch (value) {
  case gw_states_per_group_t::GW_IDLE_STATE:
    os << "IDLE ";
    break;
  case gw_states_per_group_t::GW_STANDBY_STATE:
    os << "STANDBY ";
    break;
  case gw_states_per_group_t::GW_ACTIVE_STATE:
    os << "ACTIVE ";
    break;
  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
    os << "OWNER_FAILBACK_PREPARED ";
    break;
  case gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED:
    os << "WAIT_FAILBACK_PREPARED ";
    break;
  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
    os <<   "WAIT_BLOCKLIST_CMPL ";
    break;
  default:
    os << "Invalid " << (int)value << " ";
  }
  return os;
}

inline std::ostream& operator<<(
  std::ostream& os, const gw_availability_t value) {
  switch (value) {

  case gw_availability_t::GW_CREATED:
    os << "CREATED";
    break;
  case gw_availability_t::GW_AVAILABLE:
    os << "AVAILABLE";
    break;
  case gw_availability_t::GW_UNAVAILABLE:
    os << "UNAVAILABLE";
    break;
  case gw_availability_t::GW_DELETING:
    os << "DELETING"; break;

  default:
    os << "Invalid " << (int)value << " ";
  }
  return os;
}

inline std::ostream& operator<<(
  std::ostream& os, const  gw_admin_state_t value) {
  switch (value) {

  case gw_admin_state_t:: GW_ADMIN_ENABLED:
    os << "ADMIN_ENABLED";
    break;
  case gw_admin_state_t:: GW_ADMIN_DISABLED:
    os << "ADMIN_DISABLED";
    break;
  default:
    os << "Invalid " << (int)value << " ";
  }
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const SmState value) {
  os << "SM_STATE [ ";
  for (auto& state_itr: value ) {
    os << value.at(state_itr.first);
  }
  os << "]";
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const BeaconNamespace value) {
  os << "BeaconNamespace( anagrpid:" << value.anagrpid
     << ", nonce:" << value.nonce <<" )";
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const BeaconListener value) {
  os << "BeaconListener( addrfam:" << value.address_family
     << ", addr:" << value.address
     << ", svcid:" << value.svcid << " )";
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const BeaconSubsystem value) {
  os << "BeaconSubsystem( nqn:" << value.nqn << " descr "
     << (uint32_t)value.change_descriptor << ", listeners [ ";
  for (const auto& list: value.listeners) os << list << " ";
  os << "] namespaces [ ";
  for (const auto& ns: value.namespaces) os << ns << " ";
  os << "] )";
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const NqnState value) {
  os << "NqnState( nqn: " << value.nqn << ", " << value.ana_state << " )";
  return os;
}

inline std::ostream& operator<<(
  std::ostream& os, const NvmeGwClientState value) {
  os <<  "NvmeGwState { group id: " << value.group_id
     << " gw_map_epoch " <<  value.gw_map_epoch
     << " availablilty " << value.availability
     << " sequence " << value.last_beacon_seq_number
     << " sequence-ooo " << value.last_beacon_seq_ooo
     << " map_features " << value.map_features
     << " GwSubsystems: [ ";
  for (const auto& sub: value.subsystems) {
    os << sub.second << " ";
  }
  os << " ] }";

  return os;
};

inline std::ostream& operator<<(std::ostream& os, const NvmeGroupKey value) {
  os << "NvmeGroupKey {" << value.first << "," << value.second << "}";
  return os;
};

inline std::ostream& operator<<(
  std::ostream& os, const NvmeGwMonClientStates value) {
  os << "NvmeGwMap ";
  for (auto& gw_state: value) {
    os << "\n" << MODULE_PREFFIX <<" { == gw_id: " << gw_state.first
       << " -> " <<  gw_state.second << "}";
  }
  os << "}";

  return os;
};

inline std::ostream& operator<<(std::ostream& os, const NvmeNonceVector value) {
  for (auto & nonces : value) {
    os <<  nonces << " ";
  }
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const NvmeAnaNonceMap value) {
  if (value.size()) {
    os << "\n" << MODULE_PREFFIX;
  }
  for (auto &nonce_map : value) {
    os  << "  ana_grp: " << nonce_map.first
	<< " [ " << nonce_map.second << "]\n"<< MODULE_PREFFIX;
  }
  return os;
}

inline std::ostream& print_gw_created_t(
  std::ostream& os, const NvmeGwMonState value, size_t num_ana_groups) {
  os << "==Internal map ==NvmeGwCreated { ana_group_id "
     << value.ana_grp_id << " osd_epochs: ";
  for (auto& blklst_itr: value.blocklist_data) {
    os << " " << blklst_itr.first <<": " << blklst_itr.second.osd_epoch
       << ":" <<blklst_itr.second.is_failover ;
  }
  os << "\n" << MODULE_PREFFIX << "nonces: " << value.nonce_map << " }";

  for (auto& state_itr: value.sm_state )
  {
    os << " " << state_itr.first <<": " << state_itr.second << ",";
  }
  os << "]\n"<< MODULE_PREFFIX << " entity-addr : " << value.addr_vect
     << " availability " << value.availability << " location " << value.location
     << " admin state " << value.gw_admin_state
     << " full-startup " << value.performed_full_startup  << " ]";

  return os;
}

inline std::ostream& operator<<(std::ostream& os, const NvmeGwMonState value) {
  os << "==Internal map ==G W_CREATED_T { ana_group_id " << value.ana_grp_id
     << " osd_epochs: ";
  for (auto &blklst_itr: value.blocklist_data) {
    os << " " << blklst_itr.second.osd_epoch;
  }
  os << "\n" << MODULE_PREFFIX << "nonces: " << value.nonce_map << " }";

  for (auto& state_itr: value.sm_state ) {
    os << value.sm_state.at(state_itr.first) << ",";
  }

  os <<  "]\n"<< MODULE_PREFFIX << " beacon-subsystems ";
  for (const auto& sub: value.subsystems) {
    os << sub << ",";
  }

  os << "]\n"<< MODULE_PREFFIX << "availability " << value.availability << "]";

  return os;
}

inline std::ostream& operator<<(std::ostream& os, const NvmeGwMonStates value) {
  if(value.size()) os << "\n" << MODULE_PREFFIX;;

  for (auto &gw_created_map : value) {
    os  <<  "gw_id: " << gw_created_map.first  << " [ " ;
      //<< gw_created_map.second << "] \n"<< MODULE_PREFFIX;
    print_gw_created_t(os, gw_created_map.second,  value.size());
    os << "] \n"<< MODULE_PREFFIX;
  }
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const LocationStates value) {
  if(value.size()) os << "\n" << MODULE_PREFFIX;;

  for (auto &locations : value) {
    os  <<  "location " << locations.first  << " recovering state "
        << locations.second.failbacks_in_process;
    os  << "\n"<< MODULE_PREFFIX;
  }
  return os;
}

inline std::ostream& operator<<(std::ostream& os, const NVMeofGwMap value) {
  os <<  "\n" <<  MODULE_PREFFIX << "== NVMeofGwMap [ Created_gws: epoch "
     << value.epoch  << " features " << value.published_features;
  for (auto& group_gws: value.gw_epoch) {
    os <<  "\n" <<  MODULE_PREFFIX  << "{ " << group_gws.first
       << " } -> GW epoch: " << group_gws.second << " }";
  }
  for (auto& group_gws: value.disaster_locations) {
    os <<  "\n" <<  MODULE_PREFFIX  << "{ " << group_gws.first
       << " } -> disaster-locations: " << group_gws.second << " }";
  }
  for (auto& group_gws: value.created_gws) {
   os <<  "\n" <<  MODULE_PREFFIX  << "{ " << group_gws.first
      << " } -> { " << group_gws.second << " }";
  }
  return os;
}

// 增量信标和网关映射扩展共用按子系统顺序排列的操作描述。
inline void encode_beacon_change_descriptors(const BeaconSubsystems& sub, ceph::bufferlist &bl);
// 调用方须先恢复子系统列表，描述段不重复保存名称和条数。
inline void decode_beacon_change_descriptors(BeaconSubsystems& subs, ceph::buffer::list::const_iterator &bl);


// 按向量顺序写出一个子系统的 ANA 视图，位置隐含组偏移。
inline void encode(const ana_state_t& st,  ceph::bufferlist &bl) {
  ENCODE_START(1, 1, bl);
  // 长度包含为跳号组保留的不可访问项。
  encode((uint32_t)st.size(), bl);
  // 每个槽固定写两个三十二位值。
  for (const auto& gr: st) {
    // 先写客户端可见的路径状态，内部等待态已在构造视图时折叠。
    encode((uint32_t)gr.first, bl);
    // 再写封禁对应的 OSDMap 版本，零表示没有非零版本要求。
    encode((uint32_t)gr.second, bl);
  }
  ENCODE_FINISH(bl);
}

// 依照发送方给出的长度重建按组偏移索引的路径向量。
inline void decode(ana_state_t& st, ceph::buffer::list::const_iterator &bl) {
  uint32_t n;
  DECODE_START(1, bl);
  decode(n, bl);
  // 先调整到准确长度，避免保留旧映射多出的尾部组。
  st.resize(n);
  // 逐槽消费状态和版本，不能跳过不可访问的占位项。
  for (uint32_t i = 0; i < n; i++) {
    uint32_t a, b;
    decode(a, bl);
    decode(b, bl);
    // 按协议数值转回枚举，这里不校验枚举范围。
    st[i].first  = (gw_exported_states_per_group_t)a;
    // 保留同一槽的版本，供客户端汇总转为优化路径的组。
    st[i].second = (epoch_t)b;
  }
  DECODE_FINISH(bl);
}

// 将一台网关的各子系统名称和路径向量写入客户端映射。
inline void encode(
  const GwSubsystems& subsystems,  ceph::bufferlist &bl, uint64_t features) {
  uint8_t version = 1;
  {
    // 此处无条件选用第二版，连接特性不会切换到定长分支。
    version = 2;
  }
  // 最低兼容版本也设为当前版本，旧读端不能按第一版解读。
  ENCODE_START(version, version, bl);
  encode((uint32_t)subsystems.size(), bl);
  // 每个子系统只写一次名称，接收方以它重建索引。
  for (const auto& sub: subsystems) {
    encode(sub.second.nqn, bl);
    // 保留的第一版分支要求恰好十六项，当前编码不会进入。
    if (version == 1) {
      dout(20) << "encode ana_state vector version1 = " << (int)version << dendl;
      /* Version 1 requires exactly 16 entries */
      // 仅修改副本，超长截断，过短则补不可访问且版本为零的槽。
      ana_state_t filled(sub.second.ana_state);
      filled.resize(
	MAX_SUPPORTED_ANA_GROUPS,
	std::make_pair(
	  gw_exported_states_per_group_t::GW_EXPORTED_INACCESSIBLE_STATE,
	  0));
      encode(filled, bl);
    } else {
      dout(20) << "encode ana_state vector version2 = " << (int)version << dendl;
      // 第二版直接传实际向量，保留内部空洞而不补齐尾部。
      encode(sub.second.ana_state, bl);
    }
  }
  ENCODE_FINISH(bl);
}

// 两版都从向量自身读取长度，旧版的尾部占位也会保留。
inline  void decode(
  GwSubsystems& subsystems, ceph::bufferlist::const_iterator& bl) {
  uint32_t num_subsystems;
  DECODE_START(2, bl);
  decode(num_subsystems, bl);
  // 用收到的整份子系统视图替换旧内容。
  subsystems.clear();
  // 每轮读取一个名称和紧随其后的路径向量。
  for (uint32_t i=0; i<num_subsystems; i++) {
    std::string  nqn;
    decode(nqn, bl);
    ana_state_t st;
    // 内层解码消费完整向量，下一字段才是后续子系统。
    decode(st, bl);
    // 同名项用插入语义，重复名称保留首次读到的值。
    subsystems.insert({nqn, NqnState(nqn, st)});
  }
  DECODE_FINISH(bl);
}

// 编码单个网关的下发状态，第二版将信标反馈和特性追加在末尾。
inline void encode(const NvmeGwClientState& state,  ceph::bufferlist &bl, uint64_t features) {
  static const uint8_t version = 2;
  // 外层保留第一版可读的字段前缀，嵌套结构另有版本要求。
  static const uint8_t cversion = 1;
  ENCODE_START(version, cversion, bl);
  // 自有组号和本次下发的映射版本先于各子系统发送。
  encode(state.group_id, bl);
  encode(state.gw_map_epoch, bl);
  // 传给内层的是连接特性，末尾另写映射发布的特性。
  encode (state.subsystems, bl, features);
  // 网关可用性占三十二位，和各组的路径状态分开。
  encode((uint32_t)state.availability, bl);
  // 序号与乱序标志配对，供客户端决定是否重建信标基准。
  encode((uint64_t)state.last_beacon_seq_number, bl);
  encode((uint8_t)state.last_beacon_seq_ooo, bl);
  // 传递发布时的特性快照。
  encode((uint64_t)state.map_features, bl);
  ENCODE_FINISH(bl);
}

// 恢复客户端视图，按记录版本决定是否读取信标反馈。
inline  void decode(
  NvmeGwClientState& state,  ceph::bufferlist::const_iterator& bl) {
  DECODE_START(2, bl);
  // 先恢复自有组和下发版本，随后读出按名称索引的路径。
  decode(state.group_id, bl);
  decode(state.gw_map_epoch, bl);
  decode(state.subsystems, bl);
  uint32_t avail;
  uint64_t last_beacon_seq_number;
  decode(avail, bl);
  // 将公共前缀最后的整数还原为网关可用性。
  state.availability = (gw_availability_t)avail;
  // 第一版不覆盖尾部字段，调用方新建的对象会保留零值。
  if (struct_v >= 2) {
    // 读回监视器认可的序号，乱序恢复时客户端从下一号开始。
    decode(last_beacon_seq_number, bl);
    state.last_beacon_seq_number = last_beacon_seq_number;
    uint8_t last_beacon_seq_ooo;
    decode(last_beacon_seq_ooo, bl);
    // 非零标志会让客户端放弃本次路径更新。
    state.last_beacon_seq_ooo = (bool)last_beacon_seq_ooo;
    // 特性位只有第二版及以上的记录才携带。
    decode(state.map_features, bl);
  }
  DECODE_FINISH(bl);
}

// 保存单台网关的状态机计时器，使读端能按原截止时刻检查超时。
inline  void encode(const NvmeGwTimerState& state,  ceph::bufferlist &bl,
  uint64_t features) {
  uint8_t version = 1;
  {
    // 当前无条件写第二版，计时器槽不再依赖连续组号。
    version = 2;
  }
  ENCODE_START(version, version, bl);

  // 带键格式只写表中存在的槽，包括已取消但未删除的项。
  if (version >= 2) {
    encode((uint32_t)state.data.size(), bl);
    // 每个槽先写内部组偏移，不能用循环序号代替。
    for (auto &tm_itr:state.data) {
      encode((uint32_t)tm_itr.first, bl);// encode key
      // 启动标记按三十二位保存，超时秒数只占一个字节。
      uint32_t tick = tm_itr.second.timer_started;
      uint8_t  val  = tm_itr.second.timer_value;
      encode(tick, bl);
      encode(val,  bl);
      // 保存系统时钟绝对时间，恢复时无需重新起算超时间隔。
      auto endtime  = tm_itr.second.end_time;
      // Convert the time point to milliseconds since the epoch
      // 转成自时间原点起的毫秒数，舍去不足一毫秒的部分。
      uint64_t  millisecondsSinceEpoch =
      std::chrono::duration_cast<std::chrono::milliseconds>(
      endtime.time_since_epoch()).count();
      encode(millisecondsSinceEpoch , bl);
    }
  } else {
    // 旧格式按位置写满十六槽，当前版本不会进入。
    encode((uint32_t)MAX_SUPPORTED_ANA_GROUPS, bl);
    Tmdata empty;
    // 逐一查找固定槽，缺项也要占据相同的字段宽度。
    for (uint32_t i = 0; i < MAX_SUPPORTED_ANA_GROUPS; i++) {
      auto tmiter = state.data.find(i);
      const Tmdata *to_encode = &empty;
      // 找到记录才替换默认的未启动计时器。
      if (tmiter != state.data.end()) {
	to_encode = &(tmiter->second);
      }
      // 旧槽省略组键，仍按启动标记、秒数和绝对毫秒时间排列。
      encode(to_encode->timer_started, bl);
      encode(to_encode->timer_value,  bl);
      auto endtime  = to_encode->end_time;
      // Convert the time point to milliseconds since the epoch
      uint64_t  millisecondsSinceEpoch =
         std::chrono::duration_cast<std::chrono::milliseconds>(
      endtime.time_since_epoch()).count();
      encode(millisecondsSinceEpoch , bl);
    }
  }
  ENCODE_FINISH(bl);
}

// 按记录版本区分显式组键和旧版隐式槽号。
inline  void decode(
  NvmeGwTimerState& state,  ceph::bufferlist::const_iterator& bl) {
  DECODE_START(2, bl);
  dout(20) << "decode NvmeGwTimers version = " << struct_v << dendl;
  uint32_t size;
  // 数量表示线上槽数，旧版读完后保留的项可能更少。
  decode(size, bl);
  // 逐槽覆盖目标表中的对应键，函数本身不清空其他键。
  for (uint32_t i = 0; i <size; i ++) {
    uint32_t tm_key;
    uint32_t tick;
    uint8_t val;
    // 第二版先取组偏移，再读取启动标记和超时秒数。
    if (struct_v >= 2) {
      decode(tm_key, bl);
      decode(tick, bl);
      decode(val,  bl);
      Tmdata tm;
      // 还原标记与原定时长，是否到期另看截止时刻。
      tm.timer_started = tick;
      tm.timer_value = val;
      uint64_t milliseconds;
      decode(milliseconds, bl);
      // 按毫秒重建系统时钟时间点，不能把它当作剩余秒数。
      auto duration = std::chrono::milliseconds(milliseconds);
      tm.end_time = std::chrono::time_point<std::chrono::system_clock>(duration);
      // 新格式即使未启动也保留显式传来的槽。
      state.data[tm_key] = tm;
    } else {
      // 第一版从启动标记开始，循环下标就是组偏移。
      decode(tick, bl);
      decode(val,  bl);
      Tmdata tm;
      tm.timer_started = tick;
      tm.timer_value = val;
      uint64_t milliseconds;
      // 即使槽未启动也要消费截止时间，才能对齐下一槽。
      decode(milliseconds, bl);
      // 固定表中的未启动槽不加入新表。
      if (tm.timer_started) {
        // relevant only entries with started timers in the state
        auto duration = std::chrono::milliseconds(milliseconds);
        tm.end_time = std::chrono::time_point<std::chrono::system_clock>(duration);
        // 用原下标保留组归属，不能按已恢复的条数重新编号。
        state.data[i] = tm;
      }
    }
  }
  DECODE_FINISH(bl);
}

// 编码旧信标模式下按组汇集的封禁地址标识。
inline void encode(const NvmeAnaNonceMap& nonce_map,  ceph::bufferlist &bl,
  uint64_t features) {
  ENCODE_START(1, 1, bl);
  // 外层数量统计组键，内层数量才统计该组地址。
  encode((uint32_t)nonce_map.size(), bl);
  dout(20) << "encode nonce map  size " << nonce_map.size() << dendl;
  // 每组先写从零开始的组偏移。
  for (auto& ana_group_nonces : nonce_map) {
    // ana group id
    encode(ana_group_nonces.first, bl);
    // encode the vector size
    // 先写地址数量，再按向量原序写出各字符串。
    encode ((uint32_t)ana_group_nonces.second.size(), bl);
    for (auto& nonce: ana_group_nonces.second) encode(nonce, bl);
  }
  ENCODE_FINISH(bl);
}

// 按组追加地址标识，调用方用新网关记录接收这份缓存。
inline void decode(
  NvmeAnaNonceMap& nonce_map, ceph::buffer::list::const_iterator &bl) {
  dout(20) << "decode nonce map  " << dendl;
  uint32_t map_size;
  NvmeAnaGrpId ana_grp_id;
  uint32_t vector_size;
  std::string nonce;
  DECODE_START(1, bl);
  decode(map_size, bl);
  // 外层按组数读取组偏移和该组向量长度。
  for (uint32_t i = 0; i<map_size; i++) {
    decode(ana_grp_id, bl);
    decode(vector_size,bl);
    // 内层只消费本组声明的字符串数量。
    for (uint32_t j = 0; j < vector_size; j++) {
      decode (nonce, bl);
      // 仅在追加时创建键，因此空向量不会在新表中留下键。
      nonce_map[ana_grp_id].push_back(nonce);
    }
  }
  DECODE_FINISH(bl);
}

// 将同一池和网关组中的监视器内部记录编码到待提交映射。
inline void encode(const NvmeGwMonStates& gws,  ceph::bufferlist &bl,
  uint64_t features) {
  uint8_t version = 1;
  {
    version = 2;
  }
  {
    // 当前写端最终固定为第三版，前面的赋值不会触发特性协商。
    version = 3;
  }
  ENCODE_START(version, version, bl);
  dout(20) << "encode NvmeGwMonStates. struct_v: " << (int)version << dendl;
  // 该计数包含未对客户端下发的不可用和删除中记录。
  encode ((uint32_t)gws.size(), bl); // number of gws in the group
  // 每台网关先写标识和自有组，再写它参与的全部组。
  for (auto& gw : gws) {
    encode(gw.first, bl);// GW_id
    encode(gw.second.ana_grp_id, bl); // GW owns this group-id
    dout(20) << "encode gw-id " << gw.first << dendl;
    // 第二版起用显式键表示稀疏状态表。
    if (version >= 2) {
      encode((uint32_t)gw.second.sm_state.size(), bl);
      // 每项写组偏移和内部状态，保留客户端视图无法区分的等待态。
      for (auto &state_it:gw.second.sm_state) {
        encode((uint32_t)state_it.first, bl); //key of map
        encode((uint32_t)state_it.second, bl);//value of map
      }
      // 网关可用性之后的两个布尔标记各占十六位。
      encode((uint32_t)gw.second.availability, bl);
      // 保存启动确认和映射确认，二者用于不同的状态转换。
      encode((uint16_t)gw.second.performed_full_startup, bl);
      encode((uint16_t)gw.second.last_gw_map_epoch_valid, bl);
      dout(20) << "encode availability " << gw.second.availability
               << " startup " << (int)gw.second.performed_full_startup << dendl;
      // 这里只写子系统主体，操作描述由外层映射的扩展段补齐。
      encode(gw.second.subsystems, bl);

      // 封禁表单独计数，读端不能沿用前面状态表的条数。
      encode((uint32_t)gw.second.blocklist_data.size(), bl);
      // 每组独立写出偏移、目标 OSDMap 版本和故障转移标志。
      for (auto &blklst_itr: gw.second.blocklist_data) {
        encode((uint32_t)blklst_itr.first, bl);
        encode((uint32_t)blklst_itr.second.osd_epoch, bl);
        // 此格式把布尔值扩为三十二位，区别于旧版的单字节表示。
        encode((uint32_t)blklst_itr.second.is_failover, bl);
      }
    } else {
      // 第一版用数组下标代替组键，要求偏移落在十六槽内。
      gw_states_per_group_t states[MAX_SUPPORTED_ANA_GROUPS];
      // 先将未分配的槽设为空闲，再按真实组偏移覆盖。
      for (int i = 0; i < MAX_SUPPORTED_ANA_GROUPS; i++) states[i] = gw_states_per_group_t::GW_IDLE_STATE;
      for (auto &state_it:gw.second.sm_state) states[state_it.first] = state_it.second;
      // 所有槽都占用空间，不能省略空闲项。
      for (int i = 0; i < MAX_SUPPORTED_ANA_GROUPS; i++) encode((uint32_t)states[i], bl);

      // 定长状态表之后仍写公共的可用性、确认标记和子系统。
      encode((uint32_t)gw.second.availability, bl);
      encode((uint16_t)gw.second.performed_full_startup, bl);
      encode((uint16_t)gw.second.last_gw_map_epoch_valid, bl);
      encode(gw.second.subsystems, bl);
      // 未分配的封禁槽沿用默认构造值。
      Blocklist_data bl_data[MAX_SUPPORTED_ANA_GROUPS];
      // 只覆盖实际存在的记录，位置与前面的状态数组一致。
      for (auto &blklst_itr: gw.second.blocklist_data) {
        bl_data[blklst_itr.first].osd_epoch   = blklst_itr.second.osd_epoch;
        bl_data[blklst_itr.first].is_failover = blklst_itr.second.is_failover;
      }
      // 逐槽写版本和布尔值，第一版没有独立封禁表长度。
      for (int i = 0; i < MAX_SUPPORTED_ANA_GROUPS; i++) {
        encode((uint32_t)bl_data[i].osd_epoch, bl);
        encode((bool)bl_data[i].is_failover, bl);
      }
    }
    // 两种布局都在封禁表之后保留兼容信标的地址缓存。
    encode(gw.second.nonce_map, bl, features);
    // 第三版追加订阅定位所需的地址和应答计数。
    if (version >= 3) {
      dout(20) << "encode addr_vect and beacon_index" << dendl;
      // 地址向量按连接特性选择自身编码。
      gw.second.addr_vect.encode(bl, features);
      // 此处保存应答抽样计数，信标序号和乱序标记不在这个记录中。
      encode(gw.second.beacon_index, bl);
    }
  }
  ENCODE_FINISH(bl);
}

// 恢复同组网关的内部记录，旧版定长表需等所有自有组读完再裁剪。
inline void decode(
  NvmeGwMonStates& gws, ceph::buffer::list::const_iterator &bl) {
  // 先清空旧表，若随后解码异常，本函数不会恢复旧内容。
  gws.clear();
  uint32_t num_created_gws;
  // 读端声明支持到第四版，当前同名写端输出第三版。
  DECODE_START(4, bl);
  dout(20) << "decode NvmeGwMonStates. struct_v: " << struct_v << dendl;
  decode(num_created_gws, bl);
  dout(20) << "decode NvmeGwMonStates. num gws  " << num_created_gws << dendl;
  // 旧版用全组网关的自有组集合区分真实槽和填充槽。
  std::set<uint32_t> created_anagrps;
  // 每轮从网关名和自有组号开始重建一台网关。
  for (uint32_t i = 0; i<num_created_gws; i++) {
    std::string gw_name;
    decode(gw_name, bl);
    NvmeAnaGrpId ana_grp_id;
    decode(ana_grp_id, bl);
    dout(20) << "decode NvmeGwMonStates. GW-id " << gw_name << " ana grpid "<< ana_grp_id <<  dendl;
    // 先用自有组构造新记录，旧格式未携带的成员保留初值。
    NvmeGwMonState gw_created(ana_grp_id);
    uint32_t sm_state;
    uint32_t sm_key;
    uint32_t size;
    // 第二版起状态条数由报文指定，组键无需连续。
    if (struct_v >= 2) {
      decode(size, bl);
      // 逐项按显式偏移恢复内部状态。
      for (uint32_t i = 0; i <size; i ++) {
        decode(sm_key, bl);
        decode(sm_state, bl);
        gw_created.sm_state[sm_key] = ((gw_states_per_group_t)sm_state);
      }
    } else {
      // 第一版先记住本机自有组，后面的网关还可能引入其他有效组。
      created_anagrps.insert(ana_grp_id);
      // 必须读满十六槽，不能根据目前已见的组提前过滤。
      for (uint32_t i = 0; i <MAX_SUPPORTED_ANA_GROUPS; i ++) {
        decode(sm_state, bl);
        dout(20) << "decode NvmeGwMonStates state: "
                 << i << " " << sm_state << dendl;
        gw_created.sm_state[i] = ((gw_states_per_group_t)sm_state);
        //here create all 16 states but need to erase not relevant states after loop on created GW
      }
    }
    // common code
    uint32_t avail;
    // 两版都在状态表后读取整台网关的可用性。
    decode(avail, bl);
    dout(20) << "decode NvmeGwMonStates avail : " << avail << dendl;
    gw_created.availability = (gw_availability_t)avail;
    uint16_t performed_startup;
    // 启动确认按十六位读取后再转成布尔值。
    decode(performed_startup, bl);
    gw_created.performed_full_startup = (bool)performed_startup;
    uint16_t last_epoch_valid;
    // 映射确认同样占十六位，回切时还要检查对端的确认。
    decode(last_epoch_valid, bl);
    gw_created.last_gw_map_epoch_valid = (bool)last_epoch_valid;
    BeaconSubsystems   subsystems;
    // 先恢复子系统主体，后续扩展段依赖列表原序。
    decode(subsystems, bl);
    gw_created.subsystems = subsystems;

    // 第二版起封禁表有自己的长度和组偏移。
    if (struct_v >= 2) {
      decode(size, bl);
      // 按每条记录的键关联版本和故障转移标志。
      for (uint32_t i=0; i<size; i++) {
        uint32_t blklist_key;
        uint32_t osd_epoch;
        uint32_t is_failover;
        decode(blklist_key, bl);
        decode(osd_epoch,   bl);
        // 先消费完整的三十二位标志，再转换为布尔值。
        decode(is_failover, bl);
        Blocklist_data blst((epoch_t)osd_epoch, (bool)is_failover);
        gw_created.blocklist_data[blklist_key] = blst;
      }
    } else {
      // 第一版没有封禁条数，仍要读完十六个位置。
      for (uint32_t i=0; i<MAX_SUPPORTED_ANA_GROUPS; i++) {
        uint32_t osd_epoch;
        bool is_failover;
        decode(osd_epoch,   bl);
        dout(20) << "decode osd epoch  " << osd_epoch << dendl;
        // 此处按布尔宽度读取，不能套用新版的三十二位布局。
        decode(is_failover, bl);
        dout(20) << "decode is-failover  " << is_failover << dendl;
        Blocklist_data blst((epoch_t)osd_epoch, (bool)is_failover);
        // the same action as with "states"
        // 先按原位置保存，稍后与状态表一起裁剪。
        gw_created.blocklist_data[i] = blst;
      }
    }
    // 地址缓存位于所有版本的封禁表之后。
    decode(gw_created.nonce_map, bl);
    // 旧于第三版的记录没有地址向量和应答计数。
    if (struct_v >= 3) {
      dout(20) << "decode addr_vect and beacon_index" << dendl;
      // 先恢复用于匹配订阅连接的地址，再取应答抽样位置。
      gw_created.addr_vect.decode(bl);
      decode(gw_created.beacon_index, bl);
      dout(20) << "decoded beacon_index " << gw_created.beacon_index << dendl;
    }
    // 当前网关字段读完后以名称覆盖同键记录。
    gws[gw_name] = gw_created;
  }
  // 只有第一版需要根据全组分配结果清除填充项。
  if (struct_v == 1) {  //Fix allocations of states and blocklist_data
    //since only after full loop on gws we know what states are relevant
    // 同一套有效组偏移适用于每台网关，包括备用网关。
    for (auto &gw_it:gws) {
      auto &state = gw_it.second;
      // 检查固定范围内每个槽是否有对应的自有组。
      for (uint32_t i=0; i<MAX_SUPPORTED_ANA_GROUPS; i++) {
        // 没有网关拥有该偏移时，同时删除状态和封禁记录。
        if (created_anagrps.count(i) == 0) {
          state.sm_state.erase(i);
          state.blocklist_data.erase(i);
        }
      }
    }
  }
  DECODE_FINISH(bl);
}

// 保存各池和网关组独立推进的版本，供单播订阅判断是否需要更新。
inline void encode(const std::map<NvmeGroupKey, epoch_t>& gw_epoch,
                   ceph::bufferlist &bl) {
  ENCODE_START(1, 1, bl);
  encode ((uint32_t)gw_epoch.size(), bl); // number of groups
  // 每条版本记录都携带完整组键，避免不同池中的同名组混用版本。
  for (auto& group_epoch: gw_epoch) {
    auto& group_key = group_epoch.first;
    encode(group_key.first, bl); // pool
    encode(group_key.second, bl); // group
    // 写入该组版本，外层映射另存全局版本。
    encode(group_epoch.second, bl);
  }
  ENCODE_FINISH(bl);
}

// 从映射中的组版本表重建订阅比较所需的索引。
inline void decode(std::map<NvmeGroupKey, epoch_t>& gw_epoch,
                   ceph::buffer::list::const_iterator &bl) {
  // 清除旧版本表，已移除的组不再沿用上次版本。
  gw_epoch.clear();
  uint32_t ngroups;
  DECODE_START(1, bl);
  decode(ngroups, bl);
  // 按记录数依次读取池名、组名和版本。
  for(uint32_t i = 0; i<ngroups; i++){
    std::string pool, group;
    decode(pool, bl);
    decode(group, bl);
    epoch_t gepoch;
    decode(gepoch, bl);
    // 按发送时的键顺序恢复，重复键以后读到的版本为准。
    gw_epoch[std::make_pair(pool, group)] = gepoch;
}
  DECODE_FINISH(bl);
}

// 位置名由外层映射保存，值只写恢复期间的回切标志。
inline void encode(const LocationState &locationstate, ceph::bufferlist &bl) {
  encode(locationstate.failbacks_in_process, bl);
}

// 从当前位置对应的布尔值恢复回切进度。
inline void decode(LocationState &locationstate,
                  ceph::buffer::list::const_iterator &bl) {
  decode(locationstate.failbacks_in_process, bl);
}

// 编码监视器持有的分组网关主体，供完整映射持久化。
inline void encode(
  const std::map<NvmeGroupKey, NvmeGwMonStates>& created_gws,
  ceph::bufferlist &bl, uint64_t features) {
  ENCODE_START(1, 1, bl);
  encode ((uint32_t)created_gws.size(), bl); // number of groups
  // 每个组以池名和组名开头，后接该组的全部网关。
  for (auto& group_gws: created_gws) {
    auto& group_key = group_gws.first;
    encode(group_key.first, bl); // pool
    encode(group_key.second, bl); // group

    auto& gws = group_gws.second;
    // 交给内部记录编码器保存状态机和封禁进度。
    encode(gws, bl, features); // encode group gws
  }
  ENCODE_FINISH(bl);
}

// 在映射扩展段补写主体未包含的管理状态、位置和信标操作。
inline void encode_gws_beacon_diff_additions(
  const std::map<NvmeGroupKey, NvmeGwMonStates>& created_gws,
  ceph::bufferlist &bl, uint64_t features) {
  ENCODE_START(1, 1, bl);
  // 扩展段省略组数和组键，必须沿用主体映射的遍历顺序。
  for (auto& group_gws: created_gws) {
    auto& gws = group_gws.second;
    // 组内同样省略网关名，每台网关先写一个字节的管理状态。
    for (auto& gw : gws) {
      encode((uint8_t)gw.second.gw_admin_state, bl);
      dout(10) << "encode location " << gw.second.location << " admin state " << (int)gw.second.gw_admin_state << dendl;
      // 位置紧随管理状态，供灾难恢复逻辑按位置归类。
      encode(gw.second.location, bl);
      // 每个子系统追加一个操作描述，名称已在主体中写过。
      encode_beacon_change_descriptors(gw.second.subsystems, bl);
    }
  }
  ENCODE_FINISH(bl);
}

// 将第三版外层映射的扩展字段填回已经解码的网关主体。
inline void decode_gws_beacon_diff_additions(
  std::map<NvmeGroupKey, NvmeGwMonStates>& created_gws,
  ceph::buffer::list::const_iterator &bl) {
  DECODE_START(1, bl);
  // 读取次数由主体的组表决定，不能先裁掉不下发的网关。
  for (auto& group_gws: created_gws) {
    auto& gws = group_gws.second;
    // 按组内网关键顺序消费扩展数据，途中不能增删记录。
    for (auto& gw : gws) {
      dout(20) << "decode admin state and location" << dendl;
      uint8_t admin_state;
      // 管理状态按单字节读取，与可用性的编码宽度不同。
      decode(admin_state, bl);
      gw.second.gw_admin_state = (gw_admin_state_t)admin_state;
      // 恢复所属位置后，下一段对应本机已有的子系统列表。
      decode(gw.second.location, bl);
      dout(20) << "decoded location " << gw.second.location << " admin state " << (int)gw.second.gw_admin_state <<  dendl;
      // 按主体中的列表顺序回填操作类型。
      decode_beacon_change_descriptors(gw.second.subsystems, bl);
    }
  }
  DECODE_FINISH(bl);
}

// 重建监视器的分组网关主体，为计时器和扩展字段提供关联键。
inline void decode(
  std::map<NvmeGroupKey, NvmeGwMonStates>& created_gws,
  ceph::buffer::list::const_iterator &bl) {
  // 完整快照替换旧组表，未出现的组不再保留。
  created_gws.clear();
  uint32_t ngroups = 0;
  DECODE_START(1, bl);
  decode(ngroups, bl);
  // 每轮先读完整组键，再读组内的网关状态。
  for (uint32_t i = 0; i<ngroups; i++) {
    std::string pool, group;
    decode(pool, bl);
    decode(group, bl);
    NvmeGwMonStates cmap;
    // 在独立组表中完成旧版槽位裁剪，避免其他组的分配干扰。
    decode(cmap, bl);
    // 以池和组的组合键保存本组结果。
    created_gws[std::make_pair(pool, group)] = cmap;
  }
  DECODE_FINISH(bl);
}

// 编码一个网关组内经过筛选的客户端视图。
inline void encode(
  const NvmeGwMonClientStates& subsyst_gwmap, ceph::bufferlist &bl, uint64_t features) {
  ENCODE_START(1, 1, bl);
  // 数量取自下发视图，可能少于监视器保存的网关数。
  encode((uint32_t)subsyst_gwmap.size(), bl);
  // 每台网关先写标识，后接不含内部计时器的客户端状态。
  for (auto& subsyst: subsyst_gwmap) {
    encode(subsyst.first, bl);
    // 内层继续编码该网关的子系统和信标反馈。
    encode(subsyst.second, bl, features);
  }
  ENCODE_FINISH(bl);
}

// 按网关标识恢复单组客户端快照。
inline void decode(
  NvmeGwMonClientStates& subsyst_gwmap, ceph::buffer::list::const_iterator &bl) {
  // 先移除上一份快照中的条目，空表也能表达网关缺席。
  subsyst_gwmap.clear();
  uint32_t num_gws;
  DECODE_START(1, bl);
  decode(num_gws, bl);

  // 逐个读取下发的网关标识及其视图。
  for (uint32_t i = 0; i < num_gws; i++) {
    NvmeGwId gw_id;
    decode(gw_id, bl);
    // 每次新建对象，避免旧版缺失的信标字段继承上一台网关的值。
    NvmeGwClientState gw_st;
    decode(gw_st, bl);
    // 当前视图读完后再加入组内索引。
    subsyst_gwmap[gw_id] = gw_st;
  }
  DECODE_FINISH(bl);
}

// Start encode  NvmeGroupKey, GMAP
// 将消息中的客户端映射按池和组分层编码，单播也沿用此布局。
inline void encode(
  const std::map<NvmeGroupKey, NvmeGwMonClientStates>& gmap,
  ceph::bufferlist &bl,
  uint64_t features) {
  ENCODE_START(1, 1, bl);
  // 被过滤后没有可下发网关时，外层组数可以为零。
  encode ((uint32_t)gmap.size(), bl); // number of groups
  // 按组写出两个键分量，随后写该组的网关视图。
  for (auto& group_state: gmap) {
    auto& group_key = group_state.first;
    encode(group_key.first, bl); // pool
    encode(group_key.second, bl); // group
    // 传递连接特性供嵌套的客户端状态编码使用。
    encode(group_state.second, bl, features);
  }
  ENCODE_FINISH(bl);
}

// Start decode NvmeGroupKey, NvmeGwMap
// 从网关映射消息恢复客户端按池、组和网关查找的视图。
inline void decode(
  std::map<NvmeGroupKey, NvmeGwMonClientStates>& gmap,
  ceph::buffer::list::const_iterator &bl) {
  // 清空旧内容，使组数为零的映射也能移除上次的路径记录。
  gmap.clear();
  uint32_t ngroups;
  DECODE_START(1, bl);
  decode(ngroups, bl);
  // 逐组读取池名和组名，组内网关数由下一层解析。
  for (uint32_t i = 0; i<ngroups; i++) {
    std::string pool, group;
    decode(pool, bl);
    decode(group, bl);
    NvmeGwMonClientStates grp_map;
    // 先解出本组全部客户端状态，再将其挂到对应组键下。
    decode(grp_map, bl);
    gmap[std::make_pair(pool, group)] = grp_map;
  }
  DECODE_FINISH(bl);
}

// 将状态机计时器按所属池和网关组独立写入完整映射。
inline void encode(
  const std::map<NvmeGroupKey, NvmeGwTimers>& gmetadata,
  ceph::bufferlist &bl,  uint64_t features) {
  ENCODE_START(1, 1, bl);
  encode ((uint32_t)gmetadata.size(), bl); // number of groups
  // 每组重复写出组合键，无需依赖网关主体的排列位置。
  for (auto& group_md: gmetadata) {
    auto& group_key = group_md.first;
    encode(group_key.first, bl); // pool
    encode(group_key.second, bl); // group

    // 组内再按网关标识写出各自的计时器表。
    encode(group_md.second, bl, features);
  }
  ENCODE_FINISH(bl);
}

// 从完整映射恢复各组的超时状态，供后续扫描使用。
inline void decode(
  std::map<NvmeGroupKey, NvmeGwTimers>& gmetadata,
  ceph::buffer::list::const_iterator &bl) {
  // 用新快照替换旧表，防止已删除组的计时器再次触发。
  gmetadata.clear();
  uint32_t ngroups;
  DECODE_START(1, bl);
  decode(ngroups, bl);
  // 根据计时器段自己的组数读取组合键。
  for (uint32_t i = 0; i<ngroups; i++) {
    std::string pool, group;
    decode(pool, bl);
    decode(group, bl);
    // 每组使用新表，内层解码只按键写入。
    NvmeGwTimers gmd;
    decode(gmd, bl);
    // 以相同的池名和组名关联计时器与网关状态机。
    gmetadata[std::make_pair(pool, group)] = gmd;
  }
  DECODE_FINISH(bl);
}

// 保存一组内各台网关的计时器集合。
inline void encode(const NvmeGwTimers& group_md,  ceph::bufferlist &bl,
  uint64_t features) {
  ENCODE_START(1, 1, bl);
  // 这里统计网关数，每台网关的组槽数另行编码。
  encode ((uint32_t)group_md.size(), bl); // number of groups
  // 以网关标识引出它的全部 ANA 组计时器。
  for (auto& gw_md: group_md) {
    encode(gw_md.first, bl); // gw
    encode(gw_md.second, bl, features); //  map of this gw
  }
  ENCODE_FINISH(bl);
}

// 恢复网关到计时器集合的映射，调用方传入空组表。
inline void decode(NvmeGwTimers& md, ceph::buffer::list::const_iterator &bl) {
  uint32_t num_gws;
  DECODE_START(1, bl);
  decode(num_gws, bl);
  // 按网关数解码，同名记录后写覆盖，不主动清除其他键。
  for (uint32_t i = 0; i < num_gws; i++) {
    std::string gw_id;
    decode(gw_id, bl);
    // 新建空槽表，使旧版未启动的占位项可以直接丢弃。
    NvmeGwTimerState gw_meta;
    decode(gw_meta, bl);
    // 以网关名保存恢复后的各组截止时刻。
    md[gw_id] = gw_meta;
  }
  DECODE_FINISH(bl);
}

// 信标按原始组号和地址标识传递命名空间归属。
inline void encode(const BeaconNamespace& ns,  ceph::bufferlist &bl) {
  ENCODE_START(1, 1, bl);
  // 保留从一开始的组号，构建监视器索引时才减一。
  encode(ns.anagrpid, bl);
  // 地址标识按字符串原样保存，封禁时再解析为地址。
  encode(ns.nonce, bl);
  ENCODE_FINISH(bl);
}

// 读回命名空间的上报值，此处不转换为状态表偏移。
inline void decode(BeaconNamespace& ns, ceph::buffer::list::const_iterator &bl) {
  DECODE_START(1, bl);
  // 将组号和紧随其后的地址标识保存在同一条记录。
  decode(ns.anagrpid, bl);
  decode(ns.nonce, bl);
  DECODE_FINISH(bl);
}

// 用三个字符串描述监听端点，服务标识不做数值转换。
inline void encode(const BeaconListener& ls,  ceph::bufferlist &bl) {
  ENCODE_START(1, 1, bl);
  // 先写地址族再写地址，最后写服务标识。
  encode(ls.address_family, bl);
  encode(ls.address, bl);
  encode(ls.svcid, bl);
  ENCODE_FINISH(bl);
}

// 还原信标监听端点，供后续按三个字段比较变化。
inline void decode(BeaconListener& ls, ceph::buffer::list::const_iterator &bl) {
  DECODE_START(1, bl);
  // 按写入次序分别保留地址族、地址和服务标识。
  decode(ls.address_family, bl);
  decode(ls.address, bl);
  decode(ls.svcid, bl);
  DECODE_FINISH(bl);
}

// 子系统主体只含名称和两份列表，增量操作放在单独的描述段。
inline void encode(const BeaconSubsystem& sub,  ceph::bufferlist &bl) {
  uint8_t version = 1;

  ENCODE_START(version, version, bl);
  // 限定名称用于接收方匹配要更新的子系统。
  encode(sub.nqn, bl);
  dout(20) << "encode BeaconSubsystems " << sub.nqn
           << " version " << (int)version << dendl;
  // 监听器和命名空间分别计数，前一份列表可以为空。
  encode((uint32_t)sub.listeners.size(), bl);
  // 保留原顺序，列表比较会区分相同端点的不同排列。
  for (const auto& ls: sub.listeners)
    encode(ls, bl);
  // 写完监听器才开始命名空间段。
  encode((uint32_t)sub.namespaces.size(), bl);
  // 逐个写出组号和地址标识，供监视器重建封禁列表。
  for (const auto& ns: sub.namespaces)
    encode(ns, bl);
  ENCODE_FINISH(bl);
}



// 将信标增量操作与子系统主体分开，使主体继续使用原布局。
inline void encode_beacon_change_descriptors(const BeaconSubsystems& subs, ceph::bufferlist &bl) {
  ENCODE_START(1, 1, bl);
  // 顺序必须与主体列表一致，段内没有额外的名称或数量。
  for (auto &sub_it:subs) {
    // 每个操作固定占三十二位，包括只需按名称匹配的删除操作。
    encode((uint32_t)sub_it.change_descriptor, bl);
    dout(20) << "encode change_descriptor " << (uint32_t)sub_it.change_descriptor <<  dendl;
  }
  ENCODE_FINISH(bl);
}

// 按已有子系统列表的长度和顺序读取操作描述。
inline void decode_beacon_change_descriptors(BeaconSubsystems& subs, ceph::buffer::list::const_iterator &bl) {
  DECODE_START(1, bl);
  // 每个已有节点恰好消费一个操作值，不在此处增删节点。
  for (auto &sub_it:subs) {
    uint32_t change_desc;
    decode(change_desc, bl);
    // 此处只还原枚举，新增、替换或删除由监视器合并信标时执行。
    sub_it.change_descriptor = static_cast<subsystem_change_t>(change_desc);
    dout(20) << "decode change_descriptor " << change_desc <<  dendl;
  }
  DECODE_FINISH(bl);
}

// 恢复子系统主体，操作描述留给带扩展段的调用方填写。
inline void decode(BeaconSubsystem& sub, ceph::buffer::list::const_iterator &bl) {
  DECODE_START(1, bl);
  // 先读名称，后面两份列表都属于这个子系统。
  decode(sub.nqn, bl);
  dout(20) << "decode BeaconSubsystems " << sub.nqn << dendl;
  uint32_t s;
  // 清除旧监听器，使零条记录也能替换原列表。
  sub.listeners.clear();
  decode(s, bl);
  dout(20) << "decode Nlisteners " << s << dendl;
  // 按第一个计数逐项恢复监听端点。
  for (uint32_t i = 0; i < s; i++) {
    BeaconListener ls;
    decode(ls, bl);
    // 尾插保留发送顺序，避免下一次比较产生顺序差异。
    sub.listeners.push_back(ls);
  }

  // 命名空间使用独立计数，不能复用上次的列表内容。
  sub.namespaces.clear();
  decode(s, bl);
  // 每轮恢复一条命名空间记录并保持原始次序。
  for (uint32_t i = 0; i < s; i++) {
    BeaconNamespace ns;
    decode(ns, bl);
    sub.namespaces.push_back(ns);
  }
  DECODE_FINISH(bl);
}


#undef dout_subsys
#endif /* SRC_MON_NVMEOFGWSERIALIZEP_H_ */
