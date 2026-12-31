// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MOSDBOOT_H
#define CEPH_MOSDBOOT_H

#include "messages/PaxosServiceMessage.h"

#include "include/ceph_features.h"
#include "include/types.h"
#include "osd/osd_types.h"

// OSD 用启动消息申请上线，旧实例仍在线时监视器先提议将其置为离线再重试。
class MOSDBoot final : public PaxosServiceMessage {
private:
  // 第七版使用地址向量表示各网络端点。
  static constexpr int HEAD_VERSION = 7;
  // 最低兼容版本同为七，本实现不生成更早的启动布局。
  static constexpr int COMPAT_VERSION = 7;

 public:
  // 超级块快照提供设备身份、已有映射范围和上次清理进度等上线依据。
  OSDSuperblock sb;
  // 分别通告后端和前端心跳监听地址，监视器将两者写入不同的增量字段。
  entity_addrvec_t hb_back_addrs, hb_front_addrs;
  // 集群通信地址由消息提供，客户端网络地址另取自原始消息来源。
  entity_addrvec_t cluster_addrs;
  // 该进程上次被加入映射的时期，零表示尚无记录，监视器据此区分重连情况。
  epoch_t boot_epoch;  // last epoch this daemon was added to the map (if any)
  // 构造后补入采集的守护进程信息，监视器按 OSD 编号暂存到待提交元数据。
  std::map<std::string,std::string> metadata; ///< misc metadata about this osd
  // 声明 OSD 自身能力，供监视器检查能否加入当前集群。
  uint64_t osd_features;

  // 为解码构造空消息，先将映射版本、上线时期和能力位清零。
  MOSDBoot()
    : PaxosServiceMessage{MSG_OSD_BOOT, 0, HEAD_VERSION, COMPAT_VERSION},
      boot_epoch(0), osd_features(0)
  { }
  // 复制启动时的超级块与各组地址，后续发送无需继续引用调用方的参数。
  MOSDBoot(const OSDSuperblock& s, epoch_t e, epoch_t be,
	   const entity_addrvec_t& hb_back_addr_ref,
	   const entity_addrvec_t& hb_front_addr_ref,
           const entity_addrvec_t& cluster_addr_ref,
	   uint64_t feat)
    // e 是本机当前映射版本，与本进程上次上线的 be 分开传递。
    : PaxosServiceMessage{MSG_OSD_BOOT, e, HEAD_VERSION, COMPAT_VERSION},
      sb(s),
      // 分别保留两组心跳端点和用于集群通信的地址。
      hb_back_addrs(hb_back_addr_ref),
      hb_front_addrs(hb_front_addr_ref),
      cluster_addrs(cluster_addr_ref),
      // 保存进程上线历史及自身能力，二者均独立于当前连接协商结果。
      boot_epoch(be),
      osd_features(feat)
  { }
  
private:
  // 发送后由消息引用计数管理超级块副本和各组地址的生命周期。
  ~MOSDBoot() final { }

public:
  // 标识申请加入 OSDMap 的启动请求。
  std::string_view get_type_name() const override { return "osd_boot"; }
  // 并列显示进程上线时期与当前映射版本，便于辨别重复启动请求。
  void print(std::ostream& out) const override {
    out << "osd_boot(osd." << sb.whoami << " booted " << boot_epoch
	<< " features " << osd_features
	<< " v" << version << ")";
  }

  // 按第七版固定顺序写入启动快照，地址编码使用连接协商的能力。
  void encode_payload(uint64_t features) override {
    // 同时指定当前版本和最低可读版本，避免按旧地址格式解读。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    using ceph::encode;
    // 先写含本机映射版本的服务公共头。
    paxos_encode();
    // 断言连接具备 Nautilus 服务端特性，此处没有旧格式回退路径。
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 先写超级块，接着写后端心跳和集群网络的地址向量。
    encode(sb, payload);
    encode(hb_back_addrs, payload, features);
    encode(cluster_addrs, payload, features);
    // 线上布局将上线时期放在集群地址和前端心跳地址之间。
    encode(boot_epoch, payload);
    encode(hb_front_addrs, payload, features);
    // 最后发送元数据和 OSD 声明的完整能力位。
    encode(metadata, payload);
    encode(osd_features, payload);
  }
  // 按线上顺序解码，不能直接照成员声明顺序读取三组地址。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 取出映射版本后检查布局版本，再读取启动信息。
    paxos_decode(p);
    assert(header.version >= 7);
    // 恢复超级块以及排在上线时期之前的两组地址。
    decode(sb, p);
    decode(hb_back_addrs, p);
    decode(cluster_addrs, p);
    // 读过上线时期后才是前端心跳地址。
    decode(boot_epoch, p);
    decode(hb_front_addrs, p);
    // 最后还原供监视器存档和准入检查的字段。
    decode(metadata, p);
    decode(osd_features, p);
  }
private:
  // 消息工厂可通过默认构造接收启动请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
