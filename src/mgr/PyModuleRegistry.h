// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


#pragma once

// First because it includes Python.h
#include "PyModule.h"

#include "common/LogClient.h"

#include "ActivePyModules.h"
#include "StandbyPyModules.h"

#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

class MgrSession;

/**
 * This class is responsible for setting up the python runtime environment
 * and importing the python modules.
 *
 * It is *not* responsible for constructing instances of their BaseMgrModule
 * subclasses: that is the job of ActiveMgrModule, which consumes the class
 * references that we load here.
 */
// 在主备角色之间复用已导入的模块定义，并按当前角色管理实例容器。
class PyModuleRegistry
{
private:
  // 串行化模块目录初始化、图替换、角色启动和客户端登记。
  mutable ceph::mutex lock = ceph::make_mutex("PyModuleRegistry::lock");
  // 汇总本机插件加载与启动问题到集群日志。
  LogChannelRef clog;

  // 按包名保留加载对象，失败项也参与后续查询。
  std::map<std::string, PyModuleRef> modules;
  // 同一客户端名可登记多组地址，信标读取整个副本。
  std::multimap<std::string, entity_addrvec_t> clients;

  // 升主后持有实例表和待启动集合。
  std::unique_ptr<ActivePyModules> active_modules;
  // 备角色按需创建，升主前先关闭并销毁。
  std::unique_ptr<StandbyPyModules> standby_modules;
  // 注册表拥有监控器，主模块容器只借用其指针。
  std::unique_ptr<ThreadMonitor> thread_monitor;

  // 初始化释放解释器锁时保存，供模块选择解释器时使用。
  PyThreadState *pMainThreadState;

  // We have our own copy of MgrMap, because we are constructed
  // before ClusterState exists.
  // 独立保存最近收到的图，初始版本零标识尚未设置启用位。
  MgrMap mgr_map;

  // 返回以冒号分隔的安装路径，调用时需要 Python 上下文。
  static std::string get_site_packages();
  /**
   * Discover python modules from local disk
   */
  // 只返回本地未禁用且含入口文件的子目录名。
  std::vector<std::string> probe_modules(const std::string &path) const;

  // 配置由注册表持有，主备容器均可访问。
  PyModuleConfig module_config;
  // 预留的 Python 对象指针初始为空。
  PyObject* process_obj = nullptr;

public:
  // 对完整选项名应用单项更新，空串移除该键。
  void handle_config(const std::string &k, const std::string &v);
  // 将配置变动通知已建立的主模块容器。
  void handle_config_notify();

  // 将监视器键值订阅的前缀、增量标记及可选值一起转交主容器。
  void update_kv_data(
    const std::string prefix,
    bool incremental,
    const std::map<std::string, std::optional<bufferlist>, std::less<>>& data) {
    // 调用方必须已完成主容器的安装。
    ceph_assert(active_modules);
    active_modules->update_kv_data(prefix, incremental, data);
  }

  /**
   * Look up a single mgr module config option by its full key ("mgr/<mod>/<opt>").
   * Returns true and sets *val if found.
   */
  // 按完整键读取单项，未命中时保持输出参数原值。
  bool get_module_option(const std::string& key, std::string *val) const {
    // 持配置锁完成查找和复制，避免更新路径同时移除该项。
    std::lock_guard l(module_config.lock);
    auto it = module_config.config.find(key);
    if (it == module_config.config.end()) {
      return false;
    }
    *val = it->second;
    return true;
  }

  /**
   * Return a snapshot of the entire module config map.
   */
  // 在配置锁内复制整张表，返回后不再依赖源表迭代器。
  std::map<std::string, std::string> get_module_config_snapshot() const {
    std::lock_guard l(module_config.lock);
    return module_config.config;
  }

  /**
   * Get references to all modules (whether they have loaded and/or
   * errored) or not.
   */
  // 获取包含失败项的共享引用列表，供信标逐个读取状态。
  auto get_modules() const
  {
    std::vector<PyModuleRef> modules_out;
    // 持锁复制引用，释放锁后模块对象仍由调用者持有。
    std::lock_guard l(lock);
    for (const auto &i : modules) {
      modules_out.push_back(i.second);
    }

    return modules_out;
  }

  // 构造时准备监控器，解释器和监控线程留到初始化阶段启动。
  explicit PyModuleRegistry(LogChannelRef clog_)
    : clog(clog_),
      thread_monitor(std::make_unique<ThreadMonitor>(g_ceph_context))
  { }

  // 在成员销毁前停止后台监控。
  ~PyModuleRegistry() {
    thread_monitor->stop_monitoring();
  }
  /**
   * @return true if the mgrmap has changed such that the service needs restart
   */
  // 首图返回假，后续返回影响模块选择的集合是否变化。
  bool handle_mgr_map(const MgrMap &mgr_map_);

  // 以容器是否存在判断备模式是否已经开启。
  bool have_standby_modules() const {
    return !!standby_modules;
  }

  // 建立嵌入式解释器并尝试加载本机候选包。
  void init();

  // 接口接收旧配置表和执行迁移命令所需的监视器客户端。
  void upgrade_config(
      MonClient *monc,
      const std::map<std::string, std::string> &old_config);

  // 以 Mgr 提供的集群状态和键值快照启动主模块。
  void active_start(
                DaemonStateIndex &ds, ClusterState &cs,
                const std::map<std::string, std::string> &kv_store,
		bool mon_provides_kv_sub,
                MonClient &mc, LogChannelRef clog_, LogChannelRef audit_clog_,
                Objecter &objecter_, Finisher &f,
                DaemonServer &server);
  // 备模式只需监视器客户端及用于构造实例的执行队列。
  void standby_start(MonClient &mc, Finisher &f);

  // 容器存在即可阻止重复启动，无需等每个备实例就绪。
  bool is_standby_running() const
  {
    return standby_modules != nullptr;
  }

  // 提供对外公布的命令描述和路由标志。
  std::vector<MonCommand> get_commands() const;
  // 提供保留目标模块名的内部命令描述。
  std::vector<ModuleCommand> get_py_commands() const;

  /**
   * Get the specified module. The module does not have to be
   * loaded or runnable.
   *
   * Returns an empty reference if it does not exist.
   */
  // 按包名查注册表，调用者另行判断加载和运行状态。
  PyModuleRef get_module(const std::string &module_name)
  {
    // 在锁内取得共享引用，未知名称不会创建空条目。
    std::lock_guard l(lock);
    auto module_iter = modules.find(module_name);
    if (module_iter == modules.end()) {
        return {};
    }
    return module_iter->second;
  }

  /**
   * Pass through command to the named module for execution.
   *
   * The command must exist in the COMMANDS reported by the module.  If it
   * doesn't then this will abort.
   *
   * If ActivePyModules has not been instantiated yet then this will
   * return EAGAIN.
   */
  // 将命令下发到主实例，数据输出与状态说明分别写入两个流。
  int handle_command(
    const ModuleCommand& module_command,
    const MgrSession& session,
    const cmdmap_t &cmdmap,
    const bufferlist &inbuf,
    std::stringstream *ds,
    std::stringstream *ss);

  /**
   * Pass through health checks reported by modules, and report any
   * modules that have failed (i.e. unhandled exceptions in serve())
   */
  // 汇总主实例自报的健康项及注册表发现的模块故障。
  void get_health_checks(health_check_map_t *checks);

  // 主容器不存在时保持调用方的进度集合不变。
  void get_progress_events(std::map<std::string,ProgressEvent> *events) {
    if (active_modules) {
      active_modules->get_progress_events(events);
    }
  }

  // FIXME: breaking interface so that I don't have to go rewrite all
  // the places that call into these (for now)
  // >>>
  // 按事件类型和标识分发更新，主容器建立前不暂存事件。
  void notify_all(const std::string &notify_type,
                  const std::string &notify_id)
  {
    if (active_modules) {
      active_modules->notify_all(notify_type, notify_id);
    }
  }

  // 集群日志走单独的分发入口，同样只发给主模块。
  void notify_all(const LogEntry &log_entry)
  {
    if (active_modules) {
      active_modules->notify_all(log_entry);
    }
  }

  // 调用方须传入已登记的模块名，再按其声明的事件集合过滤。
  bool should_notify(const std::string& name,
		     const std::string& notify_type) {
    return modules.at(name)->should_notify(notify_type);
  }

  // 从主容器取得模块发布的服务地址，供信标携带。
  std::map<std::string, std::string> get_services() const
  {
    ceph_assert(active_modules);
    return active_modules->get_services();
  }

  // 按名称追加客户端地址，替换模式会先删除该名称下的全部记录。
  void register_client(std::string_view name, entity_addrvec_t addrs, bool replace)
  {
    // 同一锁覆盖删除与插入，信标不会看到替换中间态。
    std::lock_guard l(lock);
    auto n = std::string(name);
    if (replace) {
      clients.erase(n);
    }
    clients.emplace(n, std::move(addrs));
  }
  // 仅注销名称和地址都匹配的一条记录。
  void unregister_client(std::string_view name, const entity_addrvec_t& addrs)
  {
    // 持锁限制查找范围，直到擦除或遍历完同名记录。
    std::lock_guard l(lock);
    auto itp = clients.equal_range(std::string(name));
    for (auto it = itp.first; it != itp.second; ++it) {
      // 找到第一组相同地址即返回，保留其他登记。
      if (it->second == addrs) {
        clients.erase(it);
        return;
      }
    }
  }

  // 在客户端登记锁内复制地址表，供锁外组装信标。
  auto get_clients() const
  {
    std::lock_guard l(lock);
    return clients;
  }

  // 检查目标是否已进入主实例表，单有类定义还不够。
  bool is_module_active(const std::string &name) {
    ceph_assert(active_modules);
    return active_modules->module_exists(name);
  }

  // 取得指定主实例执行命令和通知的专属队列。
  auto& get_active_module_finisher(const std::string &name) {
    ceph_assert(active_modules);
    return active_modules->get_module_finisher(name);
  }

  // Sends the "active" beacon right away if all mgr modules
  // have finished startup. If some modules are still pending
  // startup, the "active" beacon is scheduled to send later
  // after all modules are ready.
  // See "Mgr::background_init()".
  // 移交启动完成回调，所有构造尝试结束后才触发。
  void check_all_modules_started(Context *modules_start_complete);

  // Return set of active modules where class instances are not yet created.
  // Protected by const; we only want to view the contents- not modify anything.
  // 返回主容器内部集合的只读引用，内容会随启动进度变化。
  const std::set<std::string, std::less<>>& get_pending_modules() const {
    return active_modules->get_pending_modules();
  }

  // <<< (end of ActivePyModules cheeky call-throughs)
};
