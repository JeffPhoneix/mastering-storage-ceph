// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CEPH_MGRMONITOR_H
#define CEPH_MGRMONITOR_H

#include <map>
#include <set>

#include "include/Context.h"
#include "MgrMap.h"
#include "PaxosService.h"
#include "MonCommand.h"
#include "CommandHandler.h"

// 由监视器维护管理进程的主备身份、模块配置和映射订阅。
class MgrMonitor: public PaxosService, public CommandHandler
{
  // 读请求和订阅者看到的已提交映射。
  MgrMap map;
  // 领导者在此合并心跳和命令，提案前与已发布版本隔离。
  MgrMap pending_map;
  // 从存储恢复曾经选出主实例的标记，用于新集群告警判断。
  bool ever_had_active_mgr = false;

  // 按守护进程名称暂存编码后的元数据，同名重启可沿用存储键。
  std::map<std::string, ceph::buffer::list> pending_metadata;
  // 本轮要删除的名称，重新登记同名实例时须撤销删除。
  std::set<std::string> pending_metadata_rm;

  // 以不含实例名的完整配置键索引模块上报的选项定义。
  std::map<std::string,Option> mgr_module_options;
  // 为拼接后的关联选项名保留稳定的字符存储，随选项表一起重建。
  std::list<std::string> misc_option_strings;

  // 本机载入不可用映射时的墙钟时间，可用时清零。
  utime_t first_seen_inactive;

  // 按进程全局编号记录本机最后收到心跳的单调时刻，选举后失效。
  std::map<uint64_t, ceph::coarse_mono_clock::time_point> last_beacon;

  // 仅在主位空缺且允许接管时尝试提升备机，成功仍需等待其就绪。
  /**
   * If a standby is available, make it active, given that
   * there is currently no active daemon.
   *
   * @return true if a standby was promoted
   */
  bool promote_standby();

  // 调用方须确保 OSD 服务可写，并按返回值决定是否解除 Paxos 暂停。
  /**
   * Drop the active daemon from the MgrMap. No promotion is performed.
   *
   * @return whether PAXOS was plugged by this method
   */
  bool drop_active();

  // 提升时传入假值保留同名元数据，淘汰时默认一并删除。
  /**
   * Remove this gid from the list of standbys.  By default,
   * also remove metadata (i.e. forget the daemon entirely).
   *
   * Set `drop_meta` to false if you would like to keep
   * the daemon's metadata, for example if you're dropping
   * it as a standby before reinstating it as the active daemon.
   */
  void drop_standby(uint64_t gid, bool drop_meta=true);

  // 记录下一次摘要推送事件，空指针表示当前没有登记定时器。
  Context *digest_event = nullptr;
  // 撤销已登记事件并清除句柄，允许下一次订阅立即触发发送。
  void cancel_timer();

  // 按监视器的 Paxos 服务下标保存上次比较时的健康检查。
  std::vector<health_check_map_t> prev_health_checks;

  // 心跳必须来自有管理执行权限的会话且属于本集群。
  bool check_caps(MonOpRequestRef op, const uuid_d& fsid);

  // 结合集群年龄、OSD 数和不可用时长决定缺主告警等级。
  health_status_t should_warn_about_mgr_down();

  // Command descriptions we've learned from the active mgr
  // 已加载的管理命令表供监视器识别和转发命令。
  std::vector<MonCommand> command_descs;
  // 非空时随映射提案替换存储中的命令表。
  std::vector<MonCommand> pending_command_descs;

public:
  // 复用监视器的 Paxos 实例，以服务名区分映射版本空间。
  MgrMonitor(Monitor &mn, Paxos &p, const std::string& service_name)
    : PaxosService(mn, p, service_name)
  {}
  // 周期事件由关闭钩子撤销，析构阶段无额外清理。
  ~MgrMonitor() override {}

  // 初始化时尝试启动有订阅者的摘要推送。
  void init() override;
  // 关闭服务前停止定时回调。
  void on_shutdown() override;

  // 借用当前映射，统计服务据此校验报告发送者。
  const MgrMap &get_map() const { return map; }

  // 配置服务可枚举当前模块选项，刷新后须重新取引用。
  const std::map<std::string,Option>& get_mgr_module_options() {
    return mgr_module_options;
  }
  // 实例配置与模块配置共享定义，找不到时返回空指针。
  const Option *find_module_option(const std::string& name);

  // 首版映射存在即可使用该服务，无需等待主实例就绪。
  bool in_use() const { return map.epoch > 0; }

  // 给出历史映射的裁剪边界，零表示暂不裁剪。
  version_t get_trim_to() const override;

  // 将当前映射直接交给监视器内嵌的管理客户端。
  void prime_mgr_client();

  // 首次建图时填入初始模块、常驻模块和命令表。
  void create_initial() override;
  // 向同步范围登记映射及其配套的命令、元数据前缀。
  void get_store_prefixes(std::set<std::string>& s) const override;
  // 载入已提交版本并刷新订阅和配置引用。
  void update_from_paxos(bool *need_bootstrap) override;
  // 各服务刷新后检查是否需要提前推送健康摘要。
  void post_paxos_update() override;
  // 从当前映射派生下一个可写版本。
  void create_pending() override;
  // 将候选映射和关联键写进调用方提供的事务。
  void encode_pending(MonitorDBStore::TransactionRef t) override;

  // 返回真表示预处理已结束，假表示还需领导者处理。
  bool preprocess_query(MonOpRequestRef op) override;
  // 返回真才由服务框架继续调度提案。
  bool prepare_update(MonOpRequestRef op) override;

  // 读取已提交状态即可答复的命令在此结束。
  bool preprocess_command(MonOpRequestRef op);
  // 更改主备或模块配置的成功答复随提交回调发出。
  bool prepare_command(MonOpRequestRef op);

  // 每个版本已包含完整映射，无需另存全量快照。
  void encode_full(MonitorDBStore::TransactionRef t) override { }

  // 过滤无权或跨集群的心跳，合法心跳交给领导者。
  bool preprocess_beacon(MonOpRequestRef op);
  // 更新存活时间，只有映射变化才要求提案。
  bool prepare_beacon(MonOpRequestRef op);

  // 按订阅类型选择版本推送或周期摘要。
  void check_sub(Subscription *sub);
  // 映射刷新时检查所有管理映射订阅。
  void check_subs();
  // 向摘要订阅者发送健康和监视器状态并安排下次发送。
  void send_digests();

  // 服务激活时由领导者核对常驻模块表。
  void on_active() override;
  // 选举重启时丢弃上轮领导者的超时依据。
  void on_restart() override;

  // 定期淘汰超时进程并在允许时补选主实例。
  void tick() override;

  void print_summary(ceph::Formatter *f, std::ostream *ss) const;

  // 动态命令表为空时仍可取得编译时的命令集合。
  const std::vector<MonCommand> &get_command_descs() const;

  // 按名称读取已提交元数据，错误流可为空。
  int load_metadata(const std::string& name, std::map<std::string, std::string>& m,
		    std::ostream *err) const;
  int dump_metadata(const std::string& name, ceph::Formatter *f, std::ostream *err);
  void print_nodes(ceph::Formatter *f) const;
  void count_metadata(const std::string& field, ceph::Formatter *f);
  void count_metadata(const std::string& field, std::map<std::string,int> *out);
  void get_versions(std::map<std::string, std::list<std::string>> &versions);

  // When did the mon last call into our tick() method?  Used for detecting
  // when the mon was not updating us for some period (e.g. during slow
  // election) to reset last_beacon timeouts
  // 上次领导者巡检的单调时刻，用于识别监视器自身停顿。
  ceph::coarse_mono_clock::time_point last_tick;
};

#endif
