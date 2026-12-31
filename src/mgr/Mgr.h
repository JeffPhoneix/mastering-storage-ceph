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

#ifndef CEPH_MGR_H_
#define CEPH_MGR_H_

// Python.h comes first because otherwise it clobbers ceph's assert
#include <Python.h>

#include "auth/Auth.h"
#include "common/Finisher.h"
#include "mon/MgrMap.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"

#include "ClusterState.h"
#include "DaemonServer.h"
#include "DaemonState.h"
#include "PyModuleRegistry.h"

class MCommand;
class MMgrDigest;
class MLog;
class MServiceMap;
class Objecter;
class MFSMap;

// 由 MgrStandby 在本实例当选后创建，协调地图、报告服务和活动模块。
class Mgr : public AdminSocketHook {
protected:
  // 借用外层的监视器客户端发起订阅和元数据命令。
  MonClient *monc;
  // 通过共享的对象客户端等待并读取本地 OSDMap。
  Objecter  *objecter;
  // 客户端通信地址作为启动报告服务的地址依据。
  Messenger *client_messenger;

  // 串行化初始化阶段的状态切换与消息分派，等待新地图时须让出。
  mutable ceph::mutex lock = ceph::make_mutex("Mgr::lock");
  // 承接后台初始化和模块启动完成回调，避免阻塞消息分派线程。
  Finisher finisher;

  // Track receipt of initial data during startup
  // 首份文件系统地图到达后唤醒等待者，由集群状态提供谓词。
  ceph::condition_variable fs_map_cond;
  // 首次摘要写入后保持为真，防止提前到达的通知丢失。
  bool digest_received;
  // 供启动线程释放管理器锁并等待监视器摘要。
  ceph::condition_variable digest_cond;

  // 沿用外层已加载的模块注册表，接管时切入活动模式。
  PyModuleRegistry *py_module_registry;
  // 服务端与模块共享同一份进程和设备关联。
  DaemonStateIndex daemon_state;
  // 汇集地图、归置组统计及监视器摘要供模块读取。
  ClusterState cluster_state;

  // 接受守护进程连接、报告和管理命令。
  DaemonServer server;

  // 向活动模块传递集群日志通道。
  LogChannelRef clog;
  // 审计事件使用独立的日志通道。
  LogChannelRef audit_clog;

  // 活动模块构造时复制这份暂存表，之后到 initialized 置位前的更新仍写在这里。
  std::map<std::string, std::string> pre_init_store;

  // 批量读取三类进程资料，调用时持锁，等待命令时短暂解锁。
  void load_all_metadata();
  // 旧版监视器缺少键值订阅时按前缀取回设备和模块数据。
  std::map<std::string, std::string> load_store();
  // 后台建立服务和初始视图，模块启动完成另由回调确认。
  void init();

  // 供信标判断可用性，模块加载超时也会将其置真。
  bool initialized;
  // 在初始化排队前置位，完成回调或超时路径清除。
  bool initializing;
  // 从初始化排队前计时，正常完成不清零，信标看到 initialized 后会跳过超时检查。
  ceph::coarse_mono_time initialization_start_time;

public:
  // 接收当选时的管理器地图，并借用外层已运行的集群客户端。
  Mgr(MonClient *monc_, const MgrMap& mgrmap,
      PyModuleRegistry *py_module_registry_,
      Messenger *clientm_, Objecter *objecter_,
      LogChannelRef clog_, LogChannelRef audit_clog_);
  // 析构前由外层显式停止后台工作和服务。
  ~Mgr();
  // 等待已排队任务排空后停止执行线程和服务端。
  void shutdown();

  // 返回当前通告标志，不能据此推断每个模块均已就绪。
  bool is_initialized() const {return initialized;}
  // 检查加载期限，超限会主动切换可用标志。
  bool exceeded_initialization_expiration();
  // 返回守护进程客户端应连接的服务端地址。
  entity_addrvec_t get_server_addrs() const {
    return server.get_myaddrs();
  }

  // 缓存摘要并在首次收到时解除启动等待。
  void handle_mgr_digest(ceph::ref_t<MMgrDigest> m);
  // 根据文件系统地图维护元数据服务器名单与地址。
  void handle_fs_map(ceph::ref_t<MFSMap> m);
  // 从对象客户端读取已更新的地图，联动进程索引和归置组状态。
  void handle_osd_map();
  // 将日志消息拆成单条事件交给模块注册表。
  void handle_log(ceph::ref_t<MLog> m);
  // 保存服务地图再通知服务端同步实例。
  void handle_service_map(ceph::ref_t<MServiceMap> m);
  // 以监视器客户端当前持有的成员名单刷新进程资料。
  void handle_mon_map();

  // 返回真要求外层重新启动进程以切换模块集合。
  bool got_mgr_map(const MgrMap& m);

  // 接受外层转交的订阅消息，在管理器锁内更新本地视图。
  Dispatcher::dispatch_result_t ms_dispatch2(const ceph::ref_t<Message>& m);

  // 接管完成上下文，正常启动回调在释放管理器锁后通知外层。
  void background_init(Context *completion);

  // 为信标取得模块已发布的服务地址表。
  std::map<std::string, std::string> get_services() const;

  int call(
    std::string_view command,
    const cmdmap_t& cmdmap,
    const bufferlist& inbl,
    Formatter *f,
    std::ostream& errss,
    ceph::buffer::list& out) override;
};

/**
 * Context for completion of metadata mon commands: take
 * the result and stash it in DaemonStateIndex
 */
// 将单个监视器元数据查询的返回值合并到共享进程索引。
class MetadataUpdate : public Context
{

private:
  // 查询在途标记和最终进程状态都写入这个索引。
  DaemonStateIndex &daemon_state;
  // 在回调执行时读取当前拓扑，为 OSD 选择物理主机。
  ClusterState &cluster_state;
  // 保存请求时的类型与实例名，回包按该键定位。
  DaemonKey key;

  // 仅补齐返回对象中缺少的字段，兼容旧版进程。
  std::map<std::string, std::string> defaults;

public:
  // 监视器命令将结构化结果写入此缓冲区。
  bufferlist outbl;
  // 单独接收命令的文本说明，不参与元数据解析。
  std::string outs;

  // 创建即登记在途键，命令结束时由 finish 撤销。
  MetadataUpdate(DaemonStateIndex &daemon_state_, ClusterState &cluster_state_,
                 const DaemonKey &key_)
    : daemon_state(daemon_state_), cluster_state(cluster_state_), key(key_)
  {
      // 让后续地图处理有机会跳过尚未返回的查询。
      daemon_state.notify_updating(key);
  }

  // 在提交前提供缺省值，例如文件系统地图中的地址。
  void set_default(const std::string &k, const std::string &v)
  {
    defaults[k] = v;
  }

  // 无论命令结果如何先解除在途标记，成功后再校验并合并。
  void finish(int r) override;
};


#endif
