// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 John Spray <john.spray@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef CLUSTER_STATE_H_
#define CLUSTER_STATE_H_

#include "mds/FSMap.h"
#include "mon/MgrMap.h"
#include "common/ceph_mutex.h"

#include "osdc/Objecter.h"
#include "mon/MonClient.h"
#include "mon/PGMap.h"
#include "mgr/ServiceMap.h"

class MMgrDigest;
class MMonMgrReport;
class MPGStats;


// 活跃 Mgr 将同一份集群状态交给 DaemonServer 和 Python 模块使用。
/**
 * Cluster-scope state (things like cluster maps) as opposed
 * to daemon-level state (things like perf counters and smart)
 */
class ClusterState
{
protected:
  // 借用 MON 客户端，读取 MonMap 时由它提供当前版本。
  MonClient *monc;
  // 借用管理 OSDMap 的 Objecter，构造时可暂为空。
  Objecter *objecter;
  // 保存最近接收的文件系统地图，初始纪元为零。
  FSMap fsmap;
  // 缓存收到的服务地图，与 DaemonServer 尚待上报的修改分开。
  ServiceMap servicemap;
  // 保护本地地图、摘要及统计增量，持锁回调应避免重入同一把锁。
  mutable ceph::mutex lock = ceph::make_mutex("ClusterState");

  // 从激活时的地图起步，后续由活跃 Mgr 更新。
  MgrMap mgr_map;

  // 以池编号索引与 PGMap 同步的 PG 数，作为接收报告时的编号上界。
  std::map<int64_t,unsigned> existing_pools; ///< pools that exist, and pg_num, as of PGMap epoch
  // 已应用的统计视图，供摘要编码和 PG 数调节读取。
  PGMap pg_map;
  // 合并两次应用之间的报告，尚未计入上面的 PGMap。
  PGMap::Incremental pending_inc;

  // MON 随摘要发送的集群健康信息，供模块按原始 JSON 读取。
  bufferlist health_json;
  // 同一摘要携带的 MON 状态，独立于 MonMap。
  bufferlist mon_status_json;

  class ClusterSocketHook *asok_hook;

public:

  // 从消息移入健康信息和 MON 状态，调用方随后可释放消息。
  void load_digest(MMgrDigest *m);
  // 筛选并暂存 OSD 报告，返回时不保证 PGMap 已更新。
  void ingest_pgstats(ceph::ref_t<MPGStats> stats);

  // 调用者须持有状态锁，应用增量后即可读取本轮差值。
  void update_delta_stats();

  // 以当前 MgrMap 初始化本地状态，客户端的生命周期由外部管理。
  ClusterState(MonClient *monc_, Objecter *objecter_, const MgrMap& mgrmap);

  // 首次访问 OSDMap 前由 Mgr 完成绑定。
  void set_objecter(Objecter *objecter_);
  // 替换文件系统视图，启动等待方按纪元判断是否就绪。
  void set_fsmap(FSMap const &new_fsmap);
  // 保存无需重启即可接收的 MgrMap。
  void set_mgr_map(MgrMap const &new_mgrmap);
  // 发布已收到的服务快照供查询回调使用。
  void set_service_map(ServiceMap const &new_service_map);

  // 须在联合读取两张地图的回调中调用，同步池范围并应用增量。
  void notify_osdmap(const OSDMap &osd_map);

  // 启动阶段只需确认至少收到过一版有效的 FSMap。
  bool have_fsmap() const {
    // 与替换 FSMap 的路径互斥，检查完即释放锁。
    std::lock_guard l(lock);
    // 零纪元代表初始占位地图，等待方需继续等待。
    return fsmap.get_epoch() > 0;
  }

  // 在状态锁内向回调提供只读服务地图和调用者的附加参数。
  template<typename Callback, typename...Args>
  auto with_servicemap(Callback&& cb, Args&&...args) const
  {
    // 回调结束前阻止新服务地图替换当前副本。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(servicemap, std::forward<Args>(args)...);
  }

  // 模块在回调内读取文件系统和 MDS 信息。
  template<typename Callback, typename...Args>
  auto with_fsmap(Callback&& cb, Args&&...args) const
  {
    // 锁住 FSMap 副本直至回调返回，跨回调使用的数据需自行复制。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(fsmap, std::forward<Args>(args)...);
  }

  // 允许调用方从同一版 MgrMap 提取纪元或模块集合。
  template<typename Callback, typename...Args>
  auto with_mgrmap(Callback&& cb, Args&&...args) const
  {
    // 回调读取期间阻止活跃 Mgr 替换地图。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(mgr_map, std::forward<Args>(args)...);
  }

  // 只读访问已应用的 PGMap，不主动合并正在接收的报告。
  template<typename Callback, typename...Args>
  auto with_pgmap(Callback&& cb, Args&&...args) const ->
    decltype(cb(pg_map, std::forward<Args>(args)...))
  {
    // 固定统计视图，防止遍历期间增量改变 PG 索引。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(pg_map, std::forward<Args>(args)...);
  }

  // 允许报告生成方在一次回调中应用增量并编码结果。
  template<typename Callback, typename...Args>
  auto with_mutable_pgmap(Callback&& cb, Args&&...args) ->
    decltype(cb(pg_map, std::forward<Args>(args)...))
  {
    // 独占状态锁，直到回调完成才允许下一份报告写入增量。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(pg_map, std::forward<Args>(args)...);
  }

  // 将查询转交给持有 MonMap 的客户端。
  template<typename... Args>
  auto with_monmap(Args &&... args) const
  {
    // 先取得集群状态锁，再进入 MonClient 的地图访问接口。
    std::lock_guard l(lock);
    // 未绑定 MON 客户端属于调用前提错误。
    ceph_assert(monc != nullptr);
    return monc->with_monmap(std::forward<Args>(args)...);
  }

  // 单独读取 OSDMap 时只依赖 Objecter 的共享锁。
  template<typename... Args>
  auto with_osdmap(Args &&... args) const ->
    decltype(objecter->with_osdmap(std::forward<Args>(args)...))
  {
    // 调用前必须完成绑定，此处不会等待 Objecter 就绪。
    ceph_assert(objecter != nullptr);
    // 直接转发以便已持状态锁的统计路径也能读取 OSDMap。
    return objecter->with_osdmap(std::forward<Args>(args)...);
  }

  // call cb(osdmap, pg_map, ...args) with the appropriate locks
  // 联合访问保证回调期间两张地图稳定，二者的版本号各自推进。
  template <typename Callback, typename ...Args>
  auto with_osdmap_and_pgmap(Callback&& cb, Args&& ...args) const {
    // 缺少 Objecter 时无法提供放置视图。
    ceph_assert(objecter != nullptr);
    // 先固定 PGMap，再由 Objecter 取得 OSDMap 的共享锁。
    std::lock_guard l(lock);
    // 回调依次收到 OSDMap、PGMap 和额外参数，返回时按逆序解锁。
    return objecter->with_osdmap(
      std::forward<Callback>(cb),
      pg_map,
      std::forward<Args>(args)...);
  }

  // 向模块提供最近一次 MON 摘要中的健康信息。
  template<typename Callback, typename...Args>
  auto with_health(Callback&& cb, Args&&...args) const
  {
    // 回调消费缓冲区时阻止新摘要移入。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(health_json, std::forward<Args>(args)...);
  }

  // 读取 MON 状态时无需重新查询 MON。
  template<typename Callback, typename...Args>
  auto with_mon_status(Callback&& cb, Args&&...args) const
  {
    // 仅在本次回调内固定状态缓冲区，不跨调用保留锁。
    std::lock_guard l(lock);
    return std::forward<Callback>(cb)(mon_status_json, std::forward<Args>(args)...);
  }

  void final_init();
  bool asok_command(std::string_view admin_command,
		    const cmdmap_t& cmdmap,
		    Formatter *f,
		    std::ostream& ss);
};

#endif

