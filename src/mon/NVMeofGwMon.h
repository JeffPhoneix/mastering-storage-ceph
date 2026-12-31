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

#ifndef  MON_NVMEGWMONITOR_H_
#define  MON_NVMEGWMONITOR_H_

#include "PaxosService.h"
#include "NVMeofGwMap.h"

struct Subscription;

// 用网关名和所在组共同标识一次心跳跟踪，避免同名网关共用超时期限。
struct LastBeacon {
  // 对应信标中上报的网关标识。
  NvmeGwId gw_id;
  // 池名和组名共同限定网关的归属范围。
  NvmeGroupKey group_key;

  // Comparison operators to allow usage as a map key
  // 先按网关名排序，同名时再按组区分计时记录。
  bool operator<(const LastBeacon& other) const {
    if (gw_id != other.gw_id) return gw_id < other.gw_id;
    return group_key < other.group_key;
  }

  // 相等条件与有序表中同一键的判定保持一致。
  bool operator==(const LastBeacon& other) const {
    return gw_id == other.gw_id &&
      group_key == other.group_key;
  }
};

// 把命令和信标引起的网关状态变化交给 Paxos，并向订阅连接分发已提交的组视图。
class NVMeofGwMon: public PaxosService,
                   public md_config_obs_t
{
  // 订阅读取最近装载的提交版本，选举后还会重置其中的本地信标信息。
  NVMeofGwMap map;  //NVMeGWMap
  // 领导者在此合并下一版变更，编码前尚不能作为已提交版本发布。
  NVMeofGwMap pending_map;
  // 按网关记录本机单调时钟上的最近心跳时刻，选举后重新建立。
  std::map<LastBeacon, ceph::coarse_mono_clock::time_point> last_beacon;
  // 上次扫描时间用于识别监视器自身停顿，避免整批网关被误判超时。
  ceph::coarse_mono_clock::time_point last_beacon_check;

public:
  // 将服务绑定到所属监视器及其共用的 Paxos 实例。
  NVMeofGwMon(Monitor &mn, Paxos &p, const std::string& service_name)
    : PaxosService(mn, p, service_name) {
    // 复制到待提交映射后仍可通过此指针请求 OSD 服务隔离故障网关。
    map.mon = &mn;
  }
  // 服务退出无需在析构时另行提交待处理映射。
  ~NVMeofGwMon() override {}

  // config observer
  // 没有订阅配置键，超时参数由使用点读取。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {};
  }
  // 配置通知不会直接触发映射提案。
  void handle_conf_change(
    const ConfigProxy& conf, const std::set<std::string> &changed) override {};

  // 3 pure virtual methods of the paxosService
  // 初始映射不预置网关，成员由创建命令加入。
  void create_initial() override {};
  // 从已提交版本生成下一版并接回本机的心跳进度。
  void create_pending() override;
  // 将映射内容及版本指针写入调用方提供的事务。
  void encode_pending(MonitorDBStore::TransactionRef t) override;

  // 初始化钩子不负责从存储加载网关。
  void init() override;
  // 关闭钩子没有额外的网关写回动作。
  void on_shutdown() override;
  // 重新选举时丢弃旧的超时基准及待提交成员。
  void on_restart() override;
  // 按最新提交版本刷新映射并检查订阅。
  void update_from_paxos(bool *need_bootstrap) override;

  // 返回可裁剪的历史版本边界，零表示暂不裁剪。
  version_t get_trim_to() const override;

  // 返回真表示请求已在预处理阶段收尾。
  bool preprocess_query(MonOpRequestRef op) override;
  // 返回真时由 PaxosService 安排提案，命令应答可等到提交后再发。
  bool prepare_update(MonOpRequestRef op) override;

  // 读命令可直接应答，其余命令交给领导者准备更新。
  bool preprocess_command(MonOpRequestRef op);
  bool nvme_gw_show_command(ceph::Formatter* f,
       bufferlist &rdata, const std::string  &pool,
       const std::string &group);
  // 将管理命令作用于待提交映射并选择立即回复或等待提交。
  bool prepare_command(MonOpRequestRef op);

  // 每个版本都编码完整映射，无需再生成单独的全量副本。
  void encode_full(MonitorDBStore::TransactionRef t) override {}

  // 信标始终需要进入领导者的更新路径。
  bool preprocess_beacon(MonOpRequestRef op);
  // 根据启动状态和序列号合并信标，独立判断是否应答和是否提案。
  bool prepare_beacon(MonOpRequestRef op);

  // 周期扫描心跳、状态机期限及尚未完成的删除和接管。
  void tick() override;
  void print_summary(ceph::Formatter *f, std::ostream *ss) const;

  // 刷新后遍历网关订阅，当前实现不按布尔参数切换发送模式。
  void check_subs(bool type);
  // 按连接地址定位网关，只有组版本满足订阅起点才发送切片。
  void check_sub(Subscription *sub);
  // 兼容入口仅比较全局版本并发送整图。
  void check_sub_unconditional(Subscription *sub);
 
  // 只读访问当前映射，调用方不持有独立快照。
  const NVMeofGwMap& get_map() const { return map; }

  // 按组和网关记录进入删除态的墙钟时间，供删除超时检查使用。
  std::map<NvmeGroupKey, std::map<NvmeGwId, utime_t>> gws_deleting_time;

private:
  // 为已可用成员重建计时，并要求重新同步信标序列。
  void synchronize_last_beacon();
  // 从本地心跳表移除后再推进该网关的下线状态机。
  void process_gw_down(const NvmeGwId &gw_id,
     const NvmeGroupKey& group_key, bool &propose_pending);
  // 仅在返回真时使用输出的网关名和组键。
  bool get_gw_by_addr(const  entity_addr_t &sub_addr,
       NvmeGwId &gw_id, NvmeGroupKey& group_key);
  // 未登记网关回零，已登记网关优先回已提交的组版本。
  epoch_t get_ack_map_epoch(bool gw_created, const NvmeGroupKey& group_key);
  // 为缺少独立版本的组补上当前待提交版本。
  void recreate_gw_epoch();
  // 从覆盖前的副本恢复仍在组内的网关运行信息。
  void restore_pending_map_info(NVMeofGwMap & tmp_map);
  // 清除旧提案的成员、计时器与版本，阻止跨选举恢复旧心跳。
  void cleanup_pending_map();
  void get_gw_listeners(ceph::Formatter *f, std::pair<std::string, std::string>& group_key);
  // 返回值表示子系统内容是否变更，另用引用传出可用性和额外提案需求。
  int apply_beacon(const NvmeGwId &gw_id, int gw_version,
             const NvmeGroupKey& group_key, void *msg,
			 const BeaconSubsystems& sub, gw_availability_t &avail, bool &propose_pending);
  // 根据是否已登记、是否涉及网关变更以及序列检查结果构造即时应答。
  void do_send_map_ack(MonOpRequestRef op, bool gw_created, bool gw_propose,
       uint64_t stored_sequence, bool is_correct_sequence,
       const NvmeGroupKey& group_key, const NvmeGwId &gw_id);
  // 用同一单调时刻检查所有心跳，并合并延迟接管到期产生的变更。
  void check_beacon_timeout(ceph::coarse_mono_clock::time_point now,
       bool &propose_pending);
};

#endif /* MON_NVMEGWMONITOR_H_ */
