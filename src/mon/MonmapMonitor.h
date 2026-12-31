// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

/*
 * The Monmap Monitor is used to track the monitors in the cluster.
 */

#ifndef CEPH_MONMAPMONITOR_H
#define CEPH_MONMAPMONITOR_H

#include <iosfwd>
#include <set>
#include <string>

#include "include/buffer_fwd.h"

#include "PaxosService.h"
#include "MonMap.h"
#include "MonitorDBStore.h"

// 订阅记录由 Monitor 会话表持有，服务只在检查时借用。
struct Subscription;
// 校验跨站点配置时读取 OSD 服务提供的 CRUSH 视图。
class CrushWrapper;

// 通过共享 Paxos 复制 Monitor 成员、选举策略和兼容性要求。
class MonmapMonitor : public PaxosService {
 public:
  // 由 Monitor 注册服务，服务名同时确定本地版本记录的前缀。
  MonmapMonitor(Monitor &mn, Paxos &p, const std::string& service_name)
    : PaxosService(mn, p, service_name)
  {
  }
  // 保存下一版完整草稿，已生效的成员视图仍由 Monitor 持有。
  MonMap pending_map; //the pending map awaiting passage

  // 用启动时已有的成员图初始化选举相关状态。
  void init() override;

  // 首次激活且没有已提交版本时生成第一版成员图。
  void create_initial() override;

  // 加载较新的已提交图，可通过非空输出指针要求上层重新引导。
  void update_from_paxos(bool *need_bootstrap) override;

  // 从当前图派生下一版，供领导者准备写入。
  void create_pending() override;

  // 将草稿及版本标记加入共享事务，实际提交由 Paxos 驱动。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // we always encode the full map; we have no use for full versions
  // 各版本都已包含完整图，无需另存周期性全量副本。
  void encode_full(MonitorDBStore::TransactionRef t) override { }

  // 服务激活时记录加入历史并尝试应用本届 quorum 的共同能力。
  void on_active() override;
  // 只有全部成员都在 quorum 时才自动提升持久特性和最低发行版。
  void apply_mon_features(const mon_feature_t& features,
			  ceph_release_t min_mon_release);

  void dump_info(ceph::Formatter *f);

  // 返回真表示请求已在预处理阶段消费，返回假交由基类安排写路径。
  bool preprocess_query(MonOpRequestRef op) override;
  // 仅在需要基类发起提案时返回真，等待重试也返回假。
  bool prepare_update(MonOpRequestRef op) override;

  // 过滤无权限、重复或缺少必要位置的加入消息。
  bool preprocess_join(MonOpRequestRef op);
  // 协调名称与地址冲突后在草稿中登记加入者。
  bool prepare_join(MonOpRequestRef op);

  // 从已提交视图回答查询，必要时将跨服务命令转交 OSDMonitor。
  bool preprocess_command(MonOpRequestRef op);
  // 在可写阶段准备变更，并区分立即答复和提交后答复。
  bool prepare_command(MonOpRequestRef op);

  // 向空缓冲区读取最新已提交版本，供同步前选择可保留的成员图。
  int get_monmap(ceph::buffer::list &bl);

  /*
   * Since monitors are pretty
   * important, this implementation will just write 0.0.
   */
  // 将服务层等待时间设为零秒，避免连续写请求共用未决草稿。
  bool should_propose(double& delay) override;

  // 订阅达到目标版本时发送最新图，并移除一次性订阅或推进下次版本。
  void check_sub(Subscription *sub);

  // 活跃领导者周期性检查旧图是否需要补建创建时间。
  void tick() override;

  // 在可写草稿中推进认证版本，由认证服务协调后续提案。
  epoch_t bump_auth_epoch(epoch_t e);

private:
  // 遍历会话表中订阅成员图的请求。
  void check_subs();
  // 缓存刷新时从数据库取出的完整编码，下一次读取前清空。
  ceph::buffer::list monmap_bl;
  /**
   * Check validity of inputs and monitor state to
   * engage stretch mode. Designed to be used with
   * OSDMonitor::try_enable_stretch_mode() where we call both twice,
   * first with commit=false to validate.
   * @param ss: a stringstream to write errors into
   * @param okay: Filled to true if okay, false if validation fails
   * @param errcode: filled with -errno if there's a problem
   * @param commit: true if we should commit the change, false if just testing
   * @param tiebreaker_mon: the name of the monitor to declare tiebreaker (empty for auto-select)
   * @param dividing_bucket: the bucket type (eg 'dc') that divides the cluster
   * @param crush: the pending CrushWrapper for validating monitor locations against subtrees
   *
   * Note: CRUSH bucket type and subtree count validation is performed by
   * OSDMonitor::try_enable_stretch_mode() to avoid redundancy.
   */

public:
  // 按 commit 参数选择只校验或写入草稿，失败时由输出参数传回原因。
  void try_enable_stretch_mode(std::stringstream& ss, bool *okay,
			       int *errcode, bool commit,
			       std::string tiebreaker_mon,
			       const std::string& dividing_bucket,
			       const CrushWrapper& crush);

  /**
   * Static helper for validating and enabling stretch mode on a MonMap.
   * Extracted for testability - can be called from unit tests.
   * Parameters same as try_enable_stretch_mode above.
   * @param monmap: current committed monmap to validate against
   * @param pending_map: pending monmap to modify when commit=true
   */
  // 用已提交成员位置和待用的 CRUSH 拓扑核对两个数据区及仲裁节点。
  static void validate_and_enable_stretch_mode(
			       const MonMap& monmap,
			       MonMap& pending_map,
			       std::stringstream& ss, bool *okay,
			       int *errcode, bool commit,
			       std::string tiebreaker_mon,
			       const std::string& dividing_bucket,
			       const CrushWrapper& crush);

public:
  /**
   * Set us to degraded stretch mode. Put the dead_mons in
   * the MonMap.
   */
  // 将故障成员并入降级名单，随下一版成员图传播。
  void trigger_degraded_stretch_mode(const std::set<std::string>& dead_mons);
  /**
   * Set us to healthy stretch mode: clear out the
   * down list to allow any non-tiebreaker mon to be the leader again.
   */
  // 清除降级名单并提案，保留独立的领导者限制。
  void trigger_healthy_stretch_mode();
  /**
   * Clear per-pool stretch mode state from monmap.
   * Called by OSDMonitor when the last per-pool stretch mode pool is removed.
   * Only clears monmap state; OSDMonitor handles its own state cleanup.
   */
  // 最后一个跨站点池退出时，在 Paxos 暂缓发起提案期间清除成员图中的关联状态。
  void clear_stretch_mode_state();
};


#endif
