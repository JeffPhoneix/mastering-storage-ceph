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

#ifndef CEPH_MMDSBEACON_H
#define CEPH_MMDSBEACON_H

#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "msg/Message.h"
#include "messages/PaxosServiceMessage.h"

#include "include/types.h"

#include "mds/MDSMap.h"



/**
 * Unique ID for each type of metric we can send to the mon, so that if the mon
 * knows about the IDs then it can implement special behaviour for certain
 * messages.
 */
enum mds_metric_t {
  MDS_HEALTH_NULL = 0,
  MDS_HEALTH_TRIM,
  MDS_HEALTH_CLIENT_RECALL,
  MDS_HEALTH_CLIENT_LATE_RELEASE,
  MDS_HEALTH_CLIENT_RECALL_MANY,
  MDS_HEALTH_CLIENT_LATE_RELEASE_MANY,
  MDS_HEALTH_CLIENT_OLDEST_TID,
  MDS_HEALTH_CLIENT_OLDEST_TID_MANY,
  MDS_HEALTH_DAMAGE,
  MDS_HEALTH_READ_ONLY,
  MDS_HEALTH_SLOW_REQUEST,
  MDS_HEALTH_CACHE_OVERSIZED,
  MDS_HEALTH_SLOW_METADATA_IO,
  MDS_HEALTH_CLIENTS_LAGGY,
  MDS_HEALTH_CLIENTS_LAGGY_MANY,
  MDS_HEALTH_CLIENTS_BROKEN_ROOTSQUASH,
  MDS_HEALTH_ESTIMATED_REPLAY_TIME,
  MDS_HEALTH_DUMMY, // not a real health warning, for testing
};

inline const char *mds_metric_name(mds_metric_t m)
{
  switch (m) {
  case MDS_HEALTH_TRIM: return "MDS_TRIM";
  case MDS_HEALTH_CLIENT_RECALL: return "MDS_CLIENT_RECALL";
  case MDS_HEALTH_CLIENT_LATE_RELEASE: return "MDS_CLIENT_LATE_RELEASE";
  case MDS_HEALTH_CLIENT_RECALL_MANY: return "MDS_CLIENT_RECALL_MANY";
  case MDS_HEALTH_CLIENT_LATE_RELEASE_MANY: return "MDS_CLIENT_LATE_RELEASE_MANY";
  case MDS_HEALTH_CLIENT_OLDEST_TID: return "MDS_CLIENT_OLDEST_TID";
  case MDS_HEALTH_CLIENT_OLDEST_TID_MANY: return "MDS_CLIENT_OLDEST_TID_MANY";
  case MDS_HEALTH_DAMAGE: return "MDS_DAMAGE";
  case MDS_HEALTH_READ_ONLY: return "MDS_READ_ONLY";
  case MDS_HEALTH_SLOW_REQUEST: return "MDS_SLOW_REQUEST";
  case MDS_HEALTH_CACHE_OVERSIZED: return "MDS_CACHE_OVERSIZED";
  case MDS_HEALTH_SLOW_METADATA_IO: return "MDS_SLOW_METADATA_IO";
  case MDS_HEALTH_CLIENTS_LAGGY: return "MDS_CLIENTS_LAGGY";
  case MDS_HEALTH_CLIENTS_LAGGY_MANY: return "MDS_CLIENTS_LAGGY_MANY";
  case MDS_HEALTH_CLIENTS_BROKEN_ROOTSQUASH: return "MDS_CLIENTS_BROKEN_ROOTSQUASH";
  case MDS_HEALTH_ESTIMATED_REPLAY_TIME: return "MDS_ESTIMATED_REPLAY_TIME";
  case MDS_HEALTH_DUMMY: return "MDS_DUMMY";
  default:
    return "???";
  }
}

inline const char *mds_metric_summary(mds_metric_t m)
{
  switch (m) {
  case MDS_HEALTH_TRIM:
    return "%num% MDSs behind on trimming";
  case MDS_HEALTH_CLIENT_RECALL:
    return "%num% clients failing to respond to cache pressure";
  case MDS_HEALTH_CLIENT_LATE_RELEASE:
    return "%num% clients failing to respond to capability release";
  case MDS_HEALTH_CLIENT_RECALL_MANY:
    return "%num% MDSs have many clients failing to respond to cache pressure";
  case MDS_HEALTH_CLIENT_LATE_RELEASE_MANY:
    return "%num% MDSs have many clients failing to respond to capability "
      "release";
  case MDS_HEALTH_CLIENT_OLDEST_TID:
    return "%num% clients failing to advance oldest client/flush tid";
  case MDS_HEALTH_CLIENT_OLDEST_TID_MANY:
    return "%num% MDSs have clients failing to advance oldest client/flush tid";
  case MDS_HEALTH_DAMAGE:
    return "%num% MDSs report damaged metadata";
  case MDS_HEALTH_READ_ONLY:
    return "%num% MDSs are read only";
  case MDS_HEALTH_SLOW_REQUEST:
    return "%num% MDSs report slow requests";
  case MDS_HEALTH_CACHE_OVERSIZED:
    return "%num% MDSs report oversized cache";
  case MDS_HEALTH_SLOW_METADATA_IO:
    return "%num% MDSs report slow metadata IOs";
  case MDS_HEALTH_CLIENTS_LAGGY:
    return "%num% client(s) laggy due to laggy OSDs";  
  case MDS_HEALTH_CLIENTS_BROKEN_ROOTSQUASH:
    return "%num% MDS report clients with broken root_squash implementation";
  case MDS_HEALTH_ESTIMATED_REPLAY_TIME:
    return "%num% estimated journal replay time";
  default:
    return "???";
  }
}

/**
 * This structure is designed to allow some flexibility in how we emit health
 * complaints, such that:
 * - The mon doesn't have to have foreknowledge of all possible metrics: we can
 *   implement new messages in the MDS and have the mon pass them through to the user
 *   (enables us to do complex checks inside the MDS, and allows mon to be older version
 *   than MDS)
 * - The mon has enough information to perform reductions on some types of metric, for
 *   example complaints about the same client from multiple MDSs where we might want
 *   to reduce three "client X is stale on MDS y" metrics into one "client X is stale
 *   on 3 MDSs" message.
 */
// 心跳携带的单条健康记录允许监视器按类型聚合，也保留发送方提供的描述。
struct MDSHealthMetric
{
  // 固定的类型编号供监视器识别同类事件。
  mds_metric_t type;
  // 严重程度与类型分别编码。
  health_status_t sev;
  // 即使对端不认识新增类型也能取得原始描述。
  std::string message;
  // 为按客户端等维度归并事件提供附加键值。
  std::map<std::string, std::string> metadata;

  // 健康记录单独设版本，枚举的传输宽度不依赖编译器。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 空类型只能用于初始化，发送前必须填入实际类型。
    ceph_assert(type != MDS_HEALTH_NULL);
    // 类型占十六位，严重程度占八位。
    encode((uint16_t)type, bl);
    encode((uint8_t)sev, bl);
    // 描述之后附上结构化信息。
    encode(message, bl);
    encode(metadata, bl);
    ENCODE_FINISH(bl);
  }

  // 按固定宽度取回枚举，再读取变长描述和元数据。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    uint16_t raw_type;
    decode(raw_type, bl);
    type = (mds_metric_t)raw_type;
    // 零类型不是有效报告，收到时触发断言。
    ceph_assert(type != MDS_HEALTH_NULL);
    uint8_t raw_sev;
    // 将线上单字节值恢复为健康级别。
    decode(raw_sev, bl);
    sev = (health_status_t)raw_sev;
    decode(message, bl);
    decode(metadata, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("type", mds_metric_name(type));
    f->dump_stream("sev") << sev;
    f->dump_string("message", message);
    f->open_object_section("metadata");
    for (auto& i : metadata) {
      f->dump_string(i.first.c_str(), i.second);
    }
    f->close_section();
  }

  static std::list<MDSHealthMetric> generate_test_instances() {
    std::list<MDSHealthMetric> ls;
    ls.push_back(MDSHealthMetric());
    ls.back().type = MDS_HEALTH_CACHE_OVERSIZED;
    ls.push_back(MDSHealthMetric(MDS_HEALTH_TRIM, HEALTH_WARN, "MDS is behind on trimming"));
    ls.back().metadata["mds"] = "a";
    ls.back().metadata["num"] = "1";
    return ls;
  }

  // 监视器比较健康变化时只看类型、级别和描述，单改元数据不会使此比较失败。
  bool operator==(MDSHealthMetric const &other) const
  {
    return (type == other.type && sev == other.sev && message == other.message);
  }

  // 先建立待填充的空记录，不能直接用于发送。
  MDSHealthMetric() : type(MDS_HEALTH_NULL), sev(HEALTH_OK) {}
  // 复制描述文本，避免心跳排队期间依赖原字符串视图。
  MDSHealthMetric(mds_metric_t type_, health_status_t sev_, std::string_view message_)
    : type(type_), sev(sev_), message(message_) {}
};
WRITE_CLASS_ENCODER(MDSHealthMetric)


/**
 * Health metrics send by the MDS to the mon, so that the mon can generate
 * user friendly warnings about undesirable states.
 */
// 一轮心跳可以同时报告多个健康事件。
struct MDSHealth
{
  // 保留报告顺序，集合比较也会受顺序变化影响。
  std::vector<MDSHealthMetric> metrics;

  // 将本轮记录列表封入独立版本结构。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(metrics, bl);
    ENCODE_FINISH(bl);
  }

  // 按列表边界读取全部记录，后续仍有心跳字段。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(metrics, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->open_array_section("metrics");
    for (auto& i : metrics) {
      f->open_object_section("metric");
      i.dump(f);
      f->close_section();
    }
    f->close_section();
  }

  static std::list<MDSHealth> generate_test_instances() {
    std::list<MDSHealth> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().metrics.push_back(MDSHealthMetric(MDS_HEALTH_TRIM, HEALTH_WARN,
             "MDS is behind on trimming"));
    return ls;
  }

  // 按向量比较本轮与已知健康状态，沿用单项比较的字段范围。
  bool operator==(MDSHealth const &other) const
  {
    return metrics == other.metrics;
  }
};
WRITE_CLASS_ENCODER(MDSHealth)


// MDS 借心跳报告期望状态，监视器校验地图和序号后决定是否采纳并回复。
class MMDSBeacon final : public PaxosServiceMessage {
private:

  // 第八版增加文件系统名称，兼容读取从第六版开始。
  static constexpr int HEAD_VERSION = 8;
  static constexpr int COMPAT_VERSION = 6;

  // 集群标识用于排除发往其他集群的心跳。
  uuid_d fsid;
  // 守护进程全局实例号，独立于它当前负责的 MDS 排名。
  mds_gid_t global_id = MDS_GID_NONE;
  // 该实例声明的守护进程名称。
  std::string name;

  // 发送端期望进入的状态，监视器可能只回复而不更新地图。
  MDSMap::DaemonState state = MDSMap::STATE_NULL;
  // 每轮心跳递增，MDS 用回送序号匹配发送时间。
  version_t seq = 0;

  // 声明该进程支持的文件系统兼容特性集合。
  CompatSet compat;

  // 发送时复制的本轮健康报告。
  MDSHealth health;

  // 启动注册时附带的主机及地址信息。
  std::map<std::string, std::string> sys_info;

  // 进程通告的特性位，与文件系统兼容集合分开传输。
  uint64_t mds_features = 0;

  // 配置希望加入的文件系统名称，空串未指定目标。
  std::string fs;

protected:
  // 为接收心跳初始化 Paxos 消息头。
  MMDSBeacon() : PaxosServiceMessage(MSG_MDS_BEACON, 0, HEAD_VERSION, COMPAT_VERSION)
  {
    // 心跳使用高优先级进入消息队列。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
  // 将进程身份、最近所见地图版本、期望状态和本轮序号一起发送。
  MMDSBeacon(const uuid_d &f, mds_gid_t g, const std::string& n, epoch_t les,
	     MDSMap::DaemonState st, version_t se, uint64_t feat) :
    // 最近所见的地图版本复用服务消息的版本字段。
    PaxosServiceMessage(MSG_MDS_BEACON, les, HEAD_VERSION, COMPAT_VERSION),
    fsid(f), global_id(g), name(n), state(st), seq(se),
    mds_features(feat) {
    // 发送与接收构造使用相同的心跳优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
  ~MMDSBeacon() final {}

public:
  // 提供监视器核验集群归属所需的标识。
  const uuid_d& get_fsid() const { return fsid; }
  // 监视器用实例号查找当前进程记录。
  mds_gid_t get_global_id() const { return global_id; }
  // 借用消息保存的守护进程名称。
  const std::string& get_name() const { return name; }
  // 所见地图版本与监视器计算的有效版本不同时，本次状态请求可被忽略。
  epoch_t get_last_epoch_seen() const { return version; }
  // 供监视器判定启动注册或后续状态转换。
  MDSMap::DaemonState get_state() const { return state; }
  // 监视器过滤旧序号，MDS 持有 Beacon 互斥锁时按回送序号清理在途时间记录。
  version_t get_seq() const { return seq; }
  std::string_view get_type_name() const override { return "mdsbeacon"; }
  // 返回进程所通告的协议特性位。
  uint64_t get_mds_features() const { return mds_features; }

  // 获取文件系统兼容性声明。
  CompatSet const& get_compat() const { return compat; }
  // 拷贝发送时的兼容集合。
  void set_compat(const CompatSet& c) { compat = c; }

  // 供监视器与上次健康报告逐项比较。
  MDSHealth const& get_health() const { return health; }
  // 将本轮报告保存在消息中，后续采集不改变它。
  void set_health(const MDSHealth &h) { health = h; }

  // 监视器按非空名称查找目标文件系统。
  const std::string& get_fs() const { return fs; }
  // 复制配置中的目标名称。
  void set_fs(std::string_view s) { fs = s; }

  // 向注册路径提供启动时收集的信息。
  const std::map<std::string, std::string>& get_sys_info() const { return sys_info; }
  // 保存启动信息，只有启动状态才将其写入正文。
  void set_sys_info(const std::map<std::string, std::string>& i) { sys_info = i; }

  void print(std::ostream& out) const override {
    out << "mdsbeacon(" << global_id << "/" << name
	<< " " << ceph_mds_state_name(state);
    if (fs.size()) {
      out << " fs=" << fs;
    }
    out << " seq=" << seq << " v" << version << ")";
  }

  // 服务消息前缀包含已见地图版本，后面按约定排列守护进程字段。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写 Paxos 服务头，供监视器恢复版本上下文。
    paxos_encode();
    // 集群和实例编号共同限定心跳来源。
    encode(fsid, payload);
    encode(global_id, payload);
    // 状态以三十二位传输，紧随其后的是心跳序号和进程名。
    encode((__u32)state, payload);
    encode(seq, payload);
    encode(name, payload);
    // 旧版指定备用排名和名称的位置仍用无效排名与空串占据。
    encode(MDS_RANK_NONE, payload);
    encode(std::string(), payload);
    // 兼容声明和健康报告在每轮心跳中都发送。
    encode(compat, payload);
    encode(health, payload);
    // 仅启动注册有系统信息段，接收方根据状态判断其存在。
    if (state == MDSMap::STATE_BOOT) {
      encode(sys_info, payload);
    }
    // 进程特性之后为旧版备用文件系统编号和回放开关保留位置。
    encode(mds_features, payload);
    encode(FS_CLUSTER_ID_NONE, payload);
    encode(false, payload);
    // 第八版在末尾写入希望加入的文件系统名称。
    encode(fs, payload);
  }
  // 按状态和消息版本解析心跳，同时消费废弃字段以保持后续偏移。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 服务头先恢复发信方已见的地图版本。
    paxos_decode(p);
    // 再读取集群与守护进程实例标识。
    decode(fsid, p);
    decode(global_id, p);
    __u32 raw_state;
    // 先从固定宽度数值还原状态，后续启动分支依赖它。
    decode(raw_state, p);
    state = (MDSMap::DaemonState)raw_state;
    // 取回用于匹配应答的序号和守护进程名称。
    decode(seq, p);
    decode(name, p);
    {
      // 旧备用排名和名称只读出丢弃，不能跳过它们占用的字节。
      mds_rank_t standby_for_rank;
      decode(standby_for_rank, p);
    }
    {
      std::string standby_for_name;
      decode(standby_for_name, p);
    }
    // 恢复兼容性和本轮健康记录。
    decode(compat, p);
    decode(health, p);
    // 普通心跳没有系统信息，下一字段直接是特性位。
    if (state == MDSMap::STATE_BOOT) {
      decode(sys_info, p);
    }
    decode(mds_features, p);
    {
      // 消费历史备用文件系统编号，不再用它选择目标。
      fs_cluster_id_t standby_for_fscid;
      decode(standby_for_fscid, p);
    }
    // 第七版起保留独立的备用回放布尔字段。
    if (header.version >= 7) {
      bool standby_replay;
      decode(standby_replay, p);
    }

    // 旧端通过请求回放状态表达意向，接收时将其归为普通备用状态。
    if (header.version < 7  && state == MDSMap::STATE_STANDBY_REPLAY) {
      // Old MDS daemons request the state, instead of explicitly
      // advertising that they are configured as a replay daemon.
      state = MDSMap::STATE_STANDBY;
    }
    // 第八版之前没有显式的目标文件系统名称。
    if (header.version >= 8) {
      decode(fs, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
