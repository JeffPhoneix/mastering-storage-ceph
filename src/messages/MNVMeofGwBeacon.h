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
 *
 */

#ifndef CEPH_NVMEOFGWBEACON_H
#define CEPH_NVMEOFGWBEACON_H

#include <cstddef>
#include <vector>
#include "messages/PaxosServiceMessage.h"
#include "mon/MonCommand.h"
#include "mon/NVMeofGwMap.h"
#include "include/types.h"
#include "mon/NVMeofGwBeaconConstants.h"

// 网关向监视器上报存活状态，增强格式还携带相对上次上报的子系统变化。
class MNVMeofGwBeacon final : public PaxosServiceMessage {

protected:
    // 同一网关组内用此标识查找已登记的网关。
    std::string       gw_id;
    // 存储池名是网关组复合键的第一项。
    std::string       gw_pool;
    // 组名与池名共同限定网关状态的查找范围。
    std::string       gw_group;
    // 发送方按集群能力选取完整子系统列表或带变更描述的差异列表。
    BeaconSubsystems  subsystems;                           // gateway susbsystem and their state machine states
    // 网关自报的可用性还要经过监视器的启动状态和序号检查。
    gw_availability_t availability;                         // in absence of  beacon  heartbeat messages it becomes inavailable
    // 网关已观察到的 OSDMap 版本供监视器处理保活时使用。
    epoch_t           last_osd_epoch;
    // 监视器将此值与该组应答的网关图版本比较，判断网关是否跟上更新。
    epoch_t           last_gwmap_epoch;
    // 网关把信标交给 MonClient 后就递增本地序号，即使消息还在等待会话也不等应答。
    uint64_t          sequence = 0;                         // sequence number for each beacon message
    // 此成员保持默认值，构造参数直接决定消息头版本，载荷中没有单独的特性字段。
    uint64_t          affected_features = 0;

public:
  // 接收端先按增强格式构造空消息，解码时以收到的消息头为准。
  MNVMeofGwBeacon()
    : PaxosServiceMessage{MSG_MNVMEOF_GW_BEACON, 0, BEACON_VERSION_ENHANCED,
	  BEACON_VERSION_ENHANCED}, sequence(0)
  {
    // 新建消息默认使用高优先级，接收路径随后会装入对端发来的消息头。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

  // 发送方用同一次能力检查选择子系统内容和格式，非零标志同时提高编码版本与最低兼容版本。
  MNVMeofGwBeacon(const std::string &gw_id_,
        const std::string& gw_pool_,
        const std::string& gw_group_,
        const BeaconSubsystems& subsystems_,
        const gw_availability_t& availability_,
        const epoch_t& last_osd_epoch_,
        const epoch_t& last_gwmap_epoch_,
        uint64_t sequence_ = 0,  // default sequence for backward compatibility
        uint64_t features = 0)
    : PaxosServiceMessage{MSG_MNVMEOF_GW_BEACON,
            0,
            features ? BEACON_VERSION_ENHANCED : BEACON_VERSION_LEGACY,
            features ? BEACON_VERSION_ENHANCED : BEACON_VERSION_LEGACY},
      // 复制本次身份与子系统快照，发送方随后可更新下一轮差异比较的基准。
      gw_id(gw_id_), gw_pool(gw_pool_), gw_group(gw_group_), subsystems(subsystems_),
      availability(availability_), last_osd_epoch(last_osd_epoch_),
      last_gwmap_epoch(last_gwmap_epoch_), sequence(sequence_)
  {
    // 高优先级只影响调度，监视器是否采纳本次上报还取决于网关状态。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

  // 监视器在组内按返回的网关名查找当前状态和待提交状态。
  const std::string& get_gw_id() const { return gw_id; }
  // 返回构造组键所需的池名引用。
  const std::string& get_gw_pool() const { return gw_pool; }
  // 返回同一池内区分各网关组的名称。
  const std::string& get_gw_group() const { return gw_group; }
  // 旧格式的子系统列表发生变化时，监视器调用此方法按 ANA 组重建 nonce 索引。
  NvmeAnaNonceMap get_nonce_map() const {
    // 所有子系统共用结果表，同组的重复值只保留首次出现的一份。
    NvmeAnaNonceMap nonce_map;
    // 同一 ANA 组可跨子系统出现，不能在每轮清空分组结果。
    for (const auto& sub: subsystems) {
      // 每个命名空间分别提供所属组号和要登记的 nonce。
      for (const auto& ns: sub.namespaces) {
        // 此处假定组号从一开始，减一后按零起点索引取得或创建列表。
        auto& nonce_vec = nonce_map[ns.anagrpid-1];//Converting   ana groups to offsets
        // 只在当前组内查重，允许不同组记录相同的值。
        if (std::find(nonce_vec.begin(), nonce_vec.end(), ns.nonce) == nonce_vec.end())
          nonce_vec.push_back(ns.nonce);
      }
    }
    // 返回独立的分组结果，增强格式改为逐项应用差异并清除旧索引。
    return nonce_map;
  }

  // 返回上报值，监视器可在本地将乱序上报按已创建状态处理。
  const gw_availability_t& get_availability()   const   { return availability; }
  // 取出可用网关保活时携带的 OSDMap 进度。
  const epoch_t&           get_last_osd_epoch() const   { return last_osd_epoch; }
  // 提供网关最近收到的图版本，供监视器核对该组的同步进度。
  const epoch_t&           get_last_gwmap_epoch() const { return last_gwmap_epoch; }
  // 监视器借用原列表应用变更，引用的有效期受消息对象限制。
  const BeaconSubsystems&  get_subsystems()     const   { return subsystems; };
  // 增强信标通常要求前序号加一，初始两端同为零也可通过，传输层确认不参与比较。
  uint64_t get_sequence() const { return sequence; }

private:
  // 最后一个消息引用释放时一并销毁上报快照。
  ~MNVMeofGwBeacon() final {}

public:

  std::string_view get_type_name() const override { return "nvmeofgwbeacon"; }

  // 载荷布局由构造时选定的消息头决定，连接传入的特性不会再次切换格式。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务版本和历史占位字段，随后才是网关身份。
    paxos_encode();
    // 身份三项按网关、池、组排列，接收方用后两项重建组键。
    encode(gw_id, payload);
    encode(gw_pool, payload);
    encode(gw_group, payload);
    // 两种格式都先写子系统记录，增强格式的变更描述另放在尾部。
    encode(subsystems, payload);
    // 固定以无符号三十二位整数传输可用性枚举。
    encode((uint32_t)availability, payload);
    // 先写 OSDMap 进度，再写网关图进度，两个版本独立推进。
    encode(last_osd_epoch, payload);
    encode(last_gwmap_epoch, payload);
    // Only encode sequence for enhanced beacons (version >= 2)
    // 旧格式到网关图版本为止，不能向旧解码器要求额外的序号。
    if (get_header().version >= 2) {
      // 先写本次差异对应的序号，供监视器识别漏报。
      encode(sequence, payload);
      // 按子系统列表的原顺序逐项写变更类型，接收端按位置配对。
      encode_beacon_change_descriptors(subsystems, payload);
    }
  }

  // 先还原公共部分，再根据消息头和剩余字节决定是否读取增强尾部。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    
    // 消费服务前缀后，游标才指向网关标识。
    paxos_decode(p);
    // 恢复网关身份及组成组键的两个字符串。
    decode(gw_id, p);
    decode(gw_pool, p);
    decode(gw_group, p);
    // 先建立子系统列表，后续变更描述依赖它的长度和次序。
    decode(subsystems, p);
    // 按线上整数宽度读取后再转回可用性枚举。
    uint32_t tmp;
    decode(tmp, p);
    availability = static_cast<gw_availability_t>(tmp);
    // 分别恢复两个图的版本，不能拿服务前缀版本替代。
    decode(last_osd_epoch, p);
    decode(last_gwmap_epoch, p);
    // Only decode sequence for enhanced beacons (version >= 2)
    // 只有增强版本且还有字节时才尝试读取尾部，此检查不保证尾部完整。
    if (get_header().version >= 2 && !p.end()) {
      decode(sequence, p);
      // 在已解出的子系统上依次补回变更类型。
      decode_beacon_change_descriptors(subsystems, p);
    } else {
      // 旧格式或公共部分后恰好结束的消息统一回退到序号零。
      sequence = 0;  // Legacy beacons don't have sequence field
    }
  }

private:
  // 允许消息工厂创建由侵入式引用计数管理的信标。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};


#endif
