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

#ifndef CEPH_MMGRBEACON_H
#define CEPH_MMGRBEACON_H

#include "messages/PaxosServiceMessage.h"
#include "mon/MonCommand.h"
#include "mon/MgrMap.h"

#include "include/types.h"


// 主备 mgr 都用心跳续报存活，只有 MON 选中的实例才能更新主服务地址和可用状态。
class MMgrBeacon final : public PaxosServiceMessage {
private:
  // 第 11 版在客户端地址列表之后补上对应的注册名。
  static constexpr int HEAD_VERSION = 11;
  // 接收端至少要能解读第 8 版的多地址格式。
  static constexpr int COMPAT_VERSION = 8;

protected:
  // MON 分配的全局实例号让同名 mgr 重启后仍能与旧进程区分。
  uint64_t gid;
  // MgrStandby 仅在上报可用时填入 DaemonServer 的监听地址。
  entity_addrvec_t server_addrs;
  // 主实例完成初始化或超过初始化期限都可置真，个别模块仍可能未就绪。
  bool available;
  // 实例名跨重启保持不变，MON 用它与 gid 一起识别替换关系。
  std::string name;
  // MON 在更新存活时间前核验集群标识和会话的 mgr 执行权限。
  uuid_d fsid;

  // From active daemon to populate MgrMap::services
  // 活动模块发布的服务名及访问地址会随主实例的心跳刷新。
  std::map<std::string, std::string> services;

  // Only populated during activation
  // 主实例自报可用而地图尚未确认时，附带内建命令和 Python 模块命令。
  std::vector<MonCommand> command_descs;

  // Information about the modules found locally on this daemon
  // 本机发现的模块还包含运行条件、错误和选项，不能据此认定模块已启用。
  std::vector<MgrMap::ModuleInfo> modules;

  // 此处记录发送心跳的 mgr 的客户端地址和系统信息，MON 按实例名保存。
  std::map<std::string,std::string> metadata; ///< misc metadata about this osd

  // 同一注册名可对应多组 RADOS 地址，撤换主实例时 MON 会逐组加入阻止列表。
  std::multimap<std::string, entity_addrvec_t> clients;

  // 实例声明的能力随主备记录传播，客户端据此选择命令消息格式。
  uint64_t mgr_features = 0;   ///< reporting mgr's features

public:
  // 解码前以零实例号和未就绪状态构造接收对象。
  MMgrBeacon()
    : PaxosServiceMessage{MSG_MGR_BEACON, 0, HEAD_VERSION, COMPAT_VERSION},
      gid(0), available(false)
  {
    // 心跳参与超时判定，使用高优先级传递。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

  // MgrStandby 持锁采集本轮身份与状态，将模块、元数据和客户端快照移交给消息。
  MMgrBeacon(const uuid_d& fsid_, uint64_t gid_, const std::string &name_,
             entity_addrvec_t server_addrs_, bool available_,
	     std::vector<MgrMap::ModuleInfo>&& modules_,
	     std::map<std::string,std::string>&& metadata_,
             std::multimap<std::string, entity_addrvec_t>&& clients_,
	     uint64_t feat)
    // 基类服务版本传零，消息格式版本由后两个参数单独指定。
    : PaxosServiceMessage{MSG_MGR_BEACON, 0, HEAD_VERSION, COMPAT_VERSION},
      gid(gid_), server_addrs(server_addrs_), available(available_), name(name_),
      fsid(fsid_), modules(std::move(modules_)), metadata(std::move(metadata_)),
      clients(std::move(clients_)),
      mgr_features(feat)
  {
    // 主备实例发送的心跳都使用相同的高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

  // MON 以此为键记录最近一次心跳时间。
  uint64_t get_gid() const { return gid; }
  // 返回可写入待提交地图的服务地址副本。
  entity_addrvec_t get_server_addrs() const { return server_addrs; }
  // MON 先比对主实例号，再决定是否采纳可用声明。
  bool get_available() const { return available; }
  // 供 MON 检查主备记录中是否已有同名实例。
  const std::string& get_name() const { return name; }
  // 供接收端与本地 MonMap 的集群标识比较。
  const uuid_d& get_fsid() const { return fsid; }
  // 新增主备记录时，MON 从消息借用元数据并编码到待提交区。
  const std::map<std::string,std::string>& get_metadata() const {
    return metadata;
  }
  // 主实例的服务表有变化时，MON 用整张表替换旧值。
  const std::map<std::string,std::string>& get_services() const {
    return services;
  }
  // 选定主实例时将其能力写入 active_mgr_features。
  uint64_t get_mgr_features() const { return mgr_features; }

  // 将活动模块当前发布的端点复制到本轮心跳。
  void set_services(const std::map<std::string, std::string> &svcs)
  {
    services = svcs;
  }

  // 保存合并后的命令描述，使发送不依赖调用方临时向量的寿命。
  void set_command_descs(const std::vector<MonCommand> &cmds)
  {
    command_descs = cmds;
  }

  // MON 在可用状态变化时取命令表，空表不会阻止状态更新。
  const std::vector<MonCommand> &get_command_descs()
  {
    return command_descs;
  }

  // 供 MON 比较本机模块信息与已有主备记录。
  const std::vector<MgrMap::ModuleInfo> &get_available_modules() const
  {
    return modules;
  }

  // 供 MON 保存主实例使用的客户端地址，留待故障切换时隔离。
  const auto& get_clients() const
  {
    return clients;
  }

private:
  // 消息在最后一个引用释放时销毁。
  ~MMgrBeacon() final {}

public:

  std::string_view get_type_name() const override { return "mgrbeacon"; }

  void print(std::ostream& out) const override {
    out << get_type_name() << " mgr." << name << "(" << fsid << ","
	<< gid << ", " << server_addrs << ", " << available
	<< ")";
  }

  // 固定按当前布局发送，连接特性用于选择地址编码。
  void encode_payload(uint64_t features) override {
    // 同时标明发送格式和接收端必须理解的最低版本。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    using ceph::encode;
    // 先写服务版本和历史会话字段，与接收端读取的公共前缀对齐。
    paxos_encode();

    // 此路径要求对端具备 Nautilus 能力，没有单地址回退分支。
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 先写监听地址，再按顺序写实例号、可用声明、名称和集群标识。
    encode(server_addrs, payload, features);
    encode(gid, payload);
    encode(available, payload);
    encode(name, payload);
    encode(fsid, payload);

    // Fill out old-style list of module names (deprecated by
    // later field of full ModuleInfos)
    std::set<std::string> module_names;
    // 从每份模块描述提取名称，集合会合并重名项。
    for (const auto &info : modules) {
      module_names.insert(info.name);
    }
    // 即使后面另有完整描述，仍须保留旧名称集合的位置。
    encode(module_names, payload);

    // 依次传输激活命令、主机信息和模块发布的服务表。
    encode(command_descs, payload);
    encode(metadata, payload);
    encode(services, payload);

    // 完整模块描述之后写入 mgr 自报的能力位。
    encode(modules, payload);
    encode(mgr_features, payload);

    // 名称与地址分列传输，同一下标必须来自同一条注册记录。
    std::vector<std::string> clients_names;
    std::vector<entity_addrvec_t> clients_addrs;
    // 在同一轮遍历中追加两列，保留同名客户端的全部地址。
    for (const auto& i : clients) {
      clients_names.push_back(i.first);
      clients_addrs.push_back(i.second);
    }
    // The address vector needs to be encoded first to produce a
    // backwards compatible messsage for older monitors.
    // 让只认识第 10 版的接收端读完地址即可停止。
    encode(clients_addrs, payload, features);
    encode(clients_names, payload, features);
  }
  // 按发送方版本恢复心跳，旧版缺失的扩展字段沿用初值。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 消耗公共前缀后，游标才指向 mgr 的地址字段。
    paxos_decode(p);
    // 早于第 8 版的单地址布局不能按下面的向量读取。
    assert(header.version >= 8);
    decode(server_addrs, p);  // entity_addr_t for version < 8
    // 依次恢复身份和可用声明，角色判定留给 MgrMonitor。
    decode(gid, p);
    decode(available, p);
    decode(name, p);
    decode(fsid, p);
    // 读过旧名称集合以对齐游标，实际模块信息取自后面的完整记录。
    std::set<std::string> module_name_list;
    decode(module_name_list, p);
    // 恢复命令表、实例元数据和服务端点。
    decode(command_descs, p);
    decode(metadata, p);
    decode(services, p);
    // 保留每个模块的可运行状态等详细信息。
    decode(modules, p);
    // 第 8 版没有能力位，新建消息保留零值。
    if (header.version >= 9) {
      decode(mgr_features, p);
    }
    // 第 10 版开始携带主实例使用的 RADOS 客户端地址。
    if (header.version >= 10) {
      std::vector<entity_addrvec_t> clients_addrs;
      decode(clients_addrs, p);
      // 用本次快照重建映射，避免与原有地址混合。
      clients.clear();
      // 第 11 版才可按下标为地址找回注册名。
      if (header.version >= 11) {
	std::vector<std::string> clients_names;
	decode(clients_names, p);
	// 两列长度不同就拒绝整条畸形消息，避免错配或越界。
	if (clients_names.size() != clients_addrs.size()) {
	  throw ceph::buffer::malformed_input(
	    "clients_names.size() != clients_addrs.size()");
	}
	auto cn = clients_names.begin();
	auto ca = clients_addrs.begin();
	// 两个迭代器同步推进，每个地址都保留一条记录。
	for(; cn != clients_names.end(); ++cn, ++ca) {
	  clients.emplace(*cn, *ca);
	}
      } else {
	// 第 10 版以空名保存所有地址，故障切换仍可按地址隔离。
	for (const auto& i : clients_addrs) {
	  clients.emplace("", i);
	}
      }
    }
  }
private:
  // 允许消息工厂构造由侵入式引用计数管理的心跳。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};


#endif
