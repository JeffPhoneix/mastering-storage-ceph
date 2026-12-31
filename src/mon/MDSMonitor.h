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
 
/* Metadata Server Monitor
 */

#ifndef CEPH_MDSMONITOR_H
#define CEPH_MDSMONITOR_H

#include <map>
#include <set>
#include <vector>

#include "include/types.h"
#include "PaxosFSMap.h"
#include "PaxosService.h"
#include "mds/MDSMap.h"
#include "messages/MMDSBeacon.h"
#include "mon/mon_types.h" // for Metadata
#include "CommandHandler.h"

class Monitor;
class FileSystemCommandHandler;
struct Subscription;

// 通过 Paxos 维护全局 FSMap，并按会话和文件系统分发已提交的映射。
class MDSMonitor : public PaxosService, public PaxosFSMap, protected CommandHandler {
 public:
  // 旧格式刷新只需粗粒度单调时钟，避免受系统时间校正影响。
  using clock = ceph::coarse_mono_clock;
  // 保存同一时钟域的时间点，供下一轮计算刷新间隔。
  using time = ceph::coarse_mono_time;

  // 复用 Monitor 的 Paxos 实例，以服务名区分持久化版本。
  MDSMonitor(Monitor &mn, Paxos &p, std::string service_name);

  // service methods
  // 首版沿用已创建的空候选图，无需预置文件系统。
  void create_initial() override;
  // 枚举版本、实例元数据和健康记录所在的存储前缀。
  void get_store_prefixes(std::set<std::string>& s) const override;
  // 按服务提交版本刷新当前图并检查订阅，本服务不改写引导标志。
  void update_from_paxos(bool *need_bootstrap) override;
  // 初始化时尝试恢复按实例保存的元数据。
  void init() override;
  // 仅领导者从当前图派生下一版，供多项修改共用。
  void create_pending() override;
  // 将候选图及关联键写入调用方提供的待提交事务。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // we don't require full versions; don't encode any.
  // 每个普通版本已包含完整 FSMap，无需另存全量检查点。
  void encode_full(MonitorDBStore::TransactionRef t) override { }
  // 返回可裁剪到的版本边界，零表示本次不要求推进。
  version_t get_trim_to() const override;

  // 返回真表示请求已在预处理阶段消费，假则交给领导者继续。
  bool preprocess_query(MonOpRequestRef op) override;  // true if processed.
  // 返回真才由服务框架安排本次 FSMap 提案。
  bool prepare_update(MonOpRequestRef op) override;
  // 复用服务层的提案判断，延迟输出以秒计。
  bool should_propose(double& delay) override;
  // 按指标类型查缓存，省略实例编号时扫描所有上报者。
  bool has_health_warnings(const std::vector<mds_metric_t>& warnings,
			   const mds_gid_t& gid=MDS_GID_NONE);
  // 指定列表中任一实例命中所查指标即返回真。
  bool has_health_warnings(const std::vector<mds_metric_t>& warnings,
			   const std::vector<mds_gid_t>& gids);
  // 只检查是否存在非空指标列表，不按严重程度筛选。
  bool has_any_health_warning();

  bool should_print_status() const {
    auto& fs = get_fsmap();
    auto fs_count = fs.filesystem_count();
    auto standby_count = fs.get_num_standby();
    return fs_count > 0 || standby_count > 0;
  }

  // 服务进入活动状态即检查一次映射和心跳。
  void on_active() override;
  // 重新选举时丢弃上一任期的心跳观测。
  void on_restart() override;

  // 发布新图后遍历本服务负责的订阅类型。
  void check_subs();
  // 检查单个会话的可见版本，发送后可能删除一次性订阅。
  void check_sub(Subscription *sub);

  void dump_info(ceph::Formatter *f);
  int print_nodes(ceph::Formatter *f);

  // 调用方须确保 OSD 服务可写，返回值只反映是否安排了地址隔离。
  /**
   * Return true if a blocklist was done (i.e. OSD propose needed)
   */
  bool fail_mds_gid(FSMap &fsmap, mds_gid_t gid);

  // 由 Monitor 的选举结果决定是否可访问候选图。
  bool is_leader() const override;

 protected:
  // 同一实例记录携带身份、rank、状态及接管偏好。
  using mds_info_t = MDSMap::mds_info_t;

  // my helpers
  template<int dblV = 7>
  void print_map(const FSMap &m);

  // 常规心跳提案成功后按原请求状态选择确认消息。
  void _updated(MonOpRequestRef op);

  // 在本地记下心跳接收时间和发送端序号。
  void _note_beacon(class MMDSBeacon *m);
  // 检查来源、实例身份和可见版本，筛出需修改映射的心跳。
  bool preprocess_beacon(MonOpRequestRef op);
  // 在候选图上校验状态转换，并安排提案结束后的应答。
  bool prepare_beacon(MonOpRequestRef op);

  // 忽略无权限或导出目标未变的通知。
  bool preprocess_offload_targets(MonOpRequestRef op);
  // 只为候选图中持有 rank 的实例更新导出目标。
  bool prepare_offload_targets(MonOpRequestRef op);

  // 解析目标并移除实例，实际移除时通过输出参数保留旧记录。
  int fail_mds(FSMap &fsmap, std::ostream &ss,
      const std::string &arg, mds_info_t *failed_info);

  // 从已提交视图处理查询，未匹配的命令进入写路径。
  bool preprocess_command(MonOpRequestRef op);
  // 选择命令处理器，区分立即报错、等待重试和提交后回复。
  bool prepare_command(MonOpRequestRef op);

  // 在指定候选图上执行内建命令，未识别时返回负 ENOSYS。
  int filesystem_command(
      FSMap &fsmap,
      MonOpRequestRef op,
      std::string const &prefix,
      const cmdmap_t& cmdmap,
      std::stringstream &ss);

  // beacons
  // 单个实例在本任领导者上的心跳观测，不随 FSMap 编码。
  struct beacon_info_t {
    // 用本地单调时间计算静默时长，零为默认初值。
    ceph::mono_time stamp = ceph::mono_clock::zero();
    // 保存最近记录的消息序号，过滤旧状态另查图中的 state_seq。
    uint64_t seq = 0;
    // 首次按编号访问时允许先创建空记录再填写。
    beacon_info_t() {}
    // 接管监控时可用当前时间和零序号开始宽限期。
    beacon_info_t(ceph::mono_time stamp, uint64_t seq) : stamp(stamp), seq(seq) {}
  };
  // 以实例全局编号区分同名进程，移除实例时同步停止计时。
  std::map<mds_gid_t, beacon_info_t> last_beacon;

  // 按加载顺序匹配文件系统命令，首个接管者决定结果。
  std::list<std::shared_ptr<FileSystemCommandHandler> > handlers;

  // 优先补齐失败的 rank，再为可跟随的 rank 分配日志回放实例。
  bool maybe_promote_standby(FSMap& fsmap, const Filesystem& fs);
  // 对照已提交图和候选图，每次最多扩缩一个 rank。
  bool maybe_resize_cluster(FSMap &fsmap, const Filesystem& fs);
  // 替换者可为空，输出标志累计本轮是否还需提议 OSDMap。
  bool drop_mds(FSMap &fsmap, mds_gid_t gid, const mds_info_t* rep_info, bool* osd_propose);
  // 检查超时和接管偏好，分别报告两种映射的提案需求。
  bool check_health(FSMap &fsmap, bool* osd_propose);
  // 周期维护历史缓存，活动领导者另行推进故障处理和调度。
  void tick() override;     // check state, take actions

  int dump_metadata(const FSMap &fsmap, const std::string &who, ceph::Formatter *f,
		    std::ostream& err);

  // 将启动时非空的系统信息合入待提交的元数据快照。
  void update_metadata(mds_gid_t gid, const Metadata& metadata);
  // 按候选图清除已退出实例，并将变更写入同一事务。
  void remove_from_metadata(const FSMap &fsmap, MonitorDBStore::TransactionRef t);
  // 从存储恢复整张元数据表，读取失败时返回存储错误。
  int load_metadata(std::map<mds_gid_t, Metadata>& m);
  void count_metadata(const std::string& field, ceph::Formatter *f);

  // 为本轮变更的文件系统更新静默协调组及其领导者。
  void assign_quiesce_db_leader(FSMap &fsmap);

public:
  void print_fs_summary(std::ostream& out) {
    get_fsmap().print_fs_summary(out);
  }
  void count_metadata(const std::string& field, std::map<std::string,int> *out);
  void get_versions(std::map<std::string, std::list<std::string>> &versions);

protected:
  // MDS daemon GID to latest health state from that GID
  // 按全局编号缓存心跳携带的最新健康信息，供提案和命令检查。
  std::map<uint64_t, MDSHealth> pending_daemon_health;
  // 暂存需删除的健康键，删除操作写入事务后清空。
  std::set<uint64_t> pending_daemon_health_rm;

  // 以实例编号索引系统信息，所有实例共用一个持久化键。
  std::map<mds_gid_t, Metadata> pending_metadata;

  // 依次尝试角色、十进制编号和非数字名称，未找到返回空编号。
  mds_gid_t gid_from_arg(const FSMap &fsmap, const std::string &arg, std::ostream& err);

  // When did the mon last call into our tick() method?  Used for detecting
  // when the mon was not updating us for some period (e.g. during slow
  // election) to reset last_beacon timeouts
  // 上次领导者巡检的单调时间，初次检查用当前时间建立基准。
  ceph::mono_time last_tick = ceph::mono_clock::zero();

private:
  // 上次因旧编码请求推进版本的时间点，限制连续刷新频率。
  time last_fsmap_struct_flush = clock::zero();
  // 最早保留的图已采用新格式后停止周期探测。
  bool check_fsmap_struct_version = true;
  // 仅在线 rank 可借用图内地址，供选择回放实例时避让。
  boost::optional<const entity_addrvec_t&> get_rank_addrs(const Filesystem& fs,
                                                          mds_rank_t rank) const;
};

#endif
