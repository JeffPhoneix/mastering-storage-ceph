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

#pragma once

#include "ActivePyModule.h"

#include "common/Finisher.h"
#include "common/ceph_mutex.h"

#include "PyFormatter.h"

#include "osdc/Objecter.h"
#include "common/LogClient.h"
#include "mon/MgrMap.h"
#include "mon/MonCommand.h"
#include "mon/mon_types.h"
#include "mon/ConfigMap.h"
#include "mgr/MDSPerfMetricTypes.h"
#include "mgr/MgrMapCache.h"

#include "DaemonState.h"
#include "ClusterState.h"
#include "OSDPerfMetricTypes.h"

#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>

class health_check_map_t;
class DaemonServer;
class MgrSession;
class ModuleCommand;
class PyModuleRegistry;

// 注册表在接任活动角色后创建此集合，集中管理实例和它们访问的集群资源。
class ActivePyModules
{
  // module class instances not yet created
  // 记录已安排构造但尚未收尾的模块名，成功和失败都会移除。
  std::set<std::string, std::less<>> pending_modules;
  // This context is set during mgr initialization when
  // modules need more time to finish starting up.
  // See ActivePyModules::check_all_modules_started() and
  // ActivePyModules::start_one().
  // 只有一个延迟完成槽，最后一个构造任务把它移交给管理器队列。
  Context *recheck_modules_start = nullptr;
  // module class instances already created
  // 以注册名索引成功构造的实例，排队回调另持共享引用。
  std::map<std::string, std::shared_ptr<ActivePyModule>> modules;
  // 与注册表共用模块选项表，读写由选项表自己的锁协调。
  PyModuleConfig &module_config;
  // 启动时确认监视器支持键值订阅后，才可用本地配置推算其他实体的选项。
  bool have_local_config_map = false;
  // 按完整监视器键排序，支持按模块前缀扫描及按订阅范围替换。
  std::map<std::string, std::string> store_cache;
  // 从缓存的配置键派生实体匹配规则，供跨实体查询使用。
  ConfigMap config_map;  ///< derived from store_cache config/ keys
  // 借用管理器维护的守护进程、主机和设备索引。
  DaemonStateIndex &daemon_state;
  // 映射与 PG 统计由集群状态对象提供受保护的访问窗口。
  ClusterState &cluster_state;
  // 通过同一监视器客户端发起配置及键值命令。
  MonClient &monc;
  // 保留集群和审计日志通道，创建活动实例时传入集群通道。
  LogChannelRef clog, audit_clog;
  // 供模块命令桥接层向 OSD 发送请求。
  Objecter &objecter;
  // 借用管理器的工作队列串接实例构造和初始化完成通知。
  Finisher &finisher;
  // 可选监控器由外部持有，用来关联模块队列线程与服务线程。
  ThreadMonitor* m_thread_monitor = nullptr;
  // 按查询名称保存可复用结果和失效代次。
  MgrMapCache api_cache;
  // Internal C API producer; its new reference is immediately adopted by the
  // owning cacheable_get_python() interface.
  // 生成新的 Python 引用，缓存路径选择只读格式化器。
  PyObject* get_python(std::string_view what, bool use_cache);
public:
  // 单独承接 Python 主动发出的命令回执，避免占用模块命令处理队列。
  Finisher cmd_finisher;
private:
  // 借用守护进程服务端调度报告、读取就绪状态并注册指标查询。
  DaemonServer &server;
  // 从注册表查询定义、通知订阅和模块专属队列。
  PyModuleRegistry &py_module_registry;

  // 以事件标识保存尚未完成的进度项，供服务端报告复制。
  std::map<std::string,ProgressEvent> progress_events;

  // 协调启动登记、键值更新、健康与进度汇总，进入 Python 前须留意 GIL 顺序。
  mutable ceph::mutex lock = ceph::make_mutex("ActivePyModules::lock");

public:
  // 接收启动阶段积累的键值快照和管理器各子系统的引用。
  ActivePyModules(
    PyModuleConfig &module_config,
    std::map<std::string, std::string> store_data,
    bool mon_provides_kv_sub,
    DaemonStateIndex &ds, ClusterState &cs, MonClient &mc,
    LogChannelRef clog_, LogChannelRef audit_clog_, Objecter &objecter_,
    Finisher &f, DaemonServer &server, PyModuleRegistry &pmr, ThreadMonitor *monitor = nullptr);

  // 停止可选线程监控及本集合启动的命令回执队列。
  ~ActivePyModules();

  // FIXME: wrap for send_command?
  // 供命令桥接层复用管理器到监视器的连接。
  MonClient &get_monc() {return monc;}
  // 返回管理器已有的对象请求客户端，调用者不接管其寿命。
  Objecter  &get_objecter() {return objecter;}
  // 返回持有引用的查询结果，请求可变对象时绕开共享缓存。
  [[nodiscard]] PyObjectRef cacheable_get_python(std::string_view what,
    bool get_mutable = false);
  // 显式移除指定查询项，区分缓存不存在和不允许缓存。
  int ceph_cache_map_erase(std::string_view what);
  // 按主机名汇集该机服务及版本信息。
  PyObject *get_server_python(const std::string &hostname);
  // 按主机分组列出守护进程，返回 Python 列表。
  PyObject *list_servers_python();
  // 以服务类型和标识读取主机名及元数据，找不到时返回 None。
  PyObject *get_metadata_python(
    const std::string &svc_type, const std::string &svc_id);
  // 读取守护进程上报的服务状态，缺少实例时返回 None。
  PyObject *get_daemon_status_python(
    const std::string &svc_type, const std::string &svc_id);
  // 按完整路径取无标签计数器保留的历史样本。
  PyObject *get_unlabeled_counter_python(
    const std::string &svc_type,
    const std::string &svc_id,
    const std::string &path);
  // 只取指定无标签路径的最新样本。
  PyObject *get_latest_unlabeled_counter_python(
      const std::string &svc_type,
      const std::string &svc_id,
      const std::string &path);
  // 用主名、子名和标签组合定位单条最新样本。
  PyObject *get_latest_counter_python(
      const std::string &svc_type,
      const std::string &svc_id,
      std::string_view counter_name,
      std::string_view sub_counter_name,
      const std::vector<std::pair<std::string_view, std::string_view>> &labels);
  // 旧版描述按完整路径组织，跳过含标签的计数器。
  PyObject *get_unlabeled_perf_schema_python(
      const std::string &svc_type,
      const std::string &svc_id);
  // 按守护进程、主名和标签分组输出子计数器定义。
  PyObject *get_perf_schema_python(
      const std::string &svc_type,
      const std::string &svc_id);
  // 返回编译时采用的 RocksDB 版本字符串。
  PyObject *get_rocksdb_version();
  // 将进程全局上下文作为不负责销毁对象的胶囊交给 Python。
  PyObject *get_context();
  // 返回包装独立映射副本的 Python 对象，供模块进行映射计算。
  PyObject *get_osdmap();
  // 查到路径后在实例锁保护下调用提取函数，缺失时保留空数组。
  /// @note @c fct is not allowed to acquire locks when holding GIL
  PyObject *with_unlabled_perf_counters(
      std::function<void(
	  PerfCounterInstance &counter_instance,
	  PerfCounterType &counter_type,
	  PyFormatter &f)> fct,
      const std::string &svc_name,
      const std::string &svc_id,
      const std::string &path) const;
  // 将标签还原为内部路径，再在持有 GIL 的回调中提取样本。
  /// @note @c fct is not allowed to acquire locks when holding GIL
  PyObject *with_perf_counters(
      std::function<void(
	  PerfCounterInstance &counter_instance,
	  PerfCounterType &counter_type,
	  PyFormatter &f)> fct,
      const std::string &svc_name,
      const std::string &svc_id,
      std::string_view counter_name,
      std::string_view sub_counter_name,
      const std::vector<std::pair<std::string_view, std::string_view>> &labels)
      const;

  // 注册带可选限制的 OSD 指标查询，返回后续操作使用的编号。
  MetricQueryID add_osd_perf_query(
      const OSDPerfMetricQuery &query,
      const std::optional<OSDPerfMetricLimit> &limit);
  // 按编号撤销 OSD 查询，失败只记日志。
  void remove_osd_perf_query(MetricQueryID query_id);
  // 按编号提取 OSD 分组键和对应计数值，失败返回 None。
  PyObject *get_osd_perf_counters(MetricQueryID query_id);

  // 把 MDS 查询和可选限制交给服务端分配编号。
  MetricQueryID add_mds_perf_query(
      const MDSPerfMetricQuery &query,
      const std::optional<MDSPerfMetricLimit> &limit);
  // 按编号取消 MDS 查询，不向调用方返回错误码。
  void remove_mds_perf_query(MetricQueryID query_id);
  // 让服务端重新登记已有的 MDS 查询。
  void reregister_mds_perf_queries();
  // 除计数值外还返回延迟的 rank 和最近更新时间。
  PyObject *get_mds_perf_counters(MetricQueryID query_id);

  // 从模块私有键空间读取缓存值，未命中时不改写输出。
  bool get_store(const std::string &module_name,
      const std::string &key, std::string *val) const;
  // 返回匹配前缀的相对键及可解码的字符串值。
  PyObject *get_store_prefix(const std::string &module_name,
			      const std::string &prefix) const;
  // 有值时写入模块存储，缺省时删除，等待监视器应答。
  void set_store(const std::string &module_name,
      const std::string &key, const std::optional<std::string> &val);

  // 查找模块选项原始字符串，不在这里补默认值。
  bool get_config(const std::string &module_name,
      const std::string &key, std::string *val) const;
  // 设置或删除模块选项，返回监视器命令结果与错误说明。
  std::pair<int, std::string> set_config(const std::string &module_name,
      const std::string &key, const std::optional<std::string> &val);

  // 优先查带前缀的覆盖值，再按原选项名做类型转换。
  PyObject *get_typed_config(const std::string &module_name,
			     const std::string &key,
			     const std::string &prefix = "") const;
  // 查询目标实体的内建配置，本地规则不可信时改问监视器。
  PyObject *get_foreign_config(
    const std::string& who,
    const std::string& name);

  // 替换指定实例的检查集合，有变化时提前调度服务端报告。
  void set_health_checks(const std::string& module_name,
			 health_check_map_t&& checks);
  // 向上层提供的健康检查表中合并各实例的告警。
  void get_health_checks(health_check_map_t *checks);

  // 同一事件标识重复提交会更新描述、进度和摘要展示标志。
  void update_progress_event(const std::string& evid,
			     const std::string& desc,
			     float progress,
			     bool add_to_ceph_s);
  // 移除已完成的事件，重复移除不会新增记录。
  void complete_progress_event(const std::string& evid);
  // 清空所有模块共享的当前进度表。
  void clear_all_progress_events();
  // 为本轮报告复制完整进度快照。
  void get_progress_events(std::map<std::string,ProgressEvent>* events);

  // 按名称登记客户端地址，可选择先移除该名称下的旧记录。
  void register_client(std::string_view name, std::string addrs, bool replace);
  // 只撤销名称与地址向量都匹配的一项。
  void unregister_client(std::string_view name, std::string addrs);

  // 使配置缓存失效，并向每个已登记实例排队通知。
  void config_notify();

  // 为已登记模块设置后续信标使用的服务地址。
  void set_uri(const std::string& module_name, const std::string &uri);
  // 修改本地设备磨损信息后提交整份设备元数据。
  void set_device_wear_level(const std::string& devid, float wear_level);

  // 按命令所属模块路由，保持请求会话和两个应答流贯穿调用。
  int handle_command(
    const ModuleCommand& module_command,
    const MgrSession& session,
    const cmdmap_t &cmdmap,
    const bufferlist &inbuf,
    std::stringstream *ds,
    std::stringstream *ss);

  // 只复制提供了非空地址的模块，供活动管理器发布。
  std::map<std::string, std::string> get_services() const;

  // 按订阅前缀应用整批或增量更新，空的可选值表示删除。
  void update_kv_data(
    const std::string prefix,
    bool incremental,
    const std::map<std::string, std::optional<bufferlist>, std::less<>>& data);
  // 在构造期或持有集合锁时从现有键值重建配置规则。
  void _refresh_config_map();

  // Public so that MonCommandCompletion can use it
  // FIXME: for send_command completion notifications,
  // send it to only the module that sent the command, not everyone
  // 先失效同名查询缓存，再向订阅该类型的实例排队。
  void notify_all(const std::string &notify_type,
                  const std::string &notify_id);
  // 按日志订阅投递条目副本，不要求原消息存活至回调。
  void notify_all(const LogEntry &log_entry);

  // 仅供已确认实例存在的路径取队列，名称缺失时不会自动创建。
  auto& get_module_finisher(const std::string &name) {
    return modules.at(name)->finisher;
  }

  // 查询是否仍在等待构造收尾，不能据此单独判定成功。
  bool is_pending(std::string_view name) const {
    return pending_modules.count(name) > 0;
  }

  // Return set of active modules where class instances are not yet created
  // 返回待启动集合的借用引用，调用方不能把它当作固定快照。
  const std::set<std::string, std::less<>>& get_pending_modules() const {
    return pending_modules;
  }
  // 只检查实例是否登记，运行健康状态另由命令路径判断。
  bool module_exists(const std::string &name) const
  {
    return modules.count(name) > 0;
  }

  // 要求模块名已登记，由目标解释器检查属性能否取得。
  bool method_exists(
      const std::string &module_name,
      const std::string &method_name) const
  {
    return modules.at(module_name)->method_exists(method_name);
  }

  // 同步转交跨模块调用，参数字节由调用方保持至返回。
  std::optional<std::vector<std::byte>> dispatch_remote(
      const std::string &other_module,
      const std::string &method,
      std::span<std::byte const> pickled_args,
      std::span<std::byte const> pickled_kwargs,
      std::string *err,
      bool *crash_dump = nullptr);

  // 本接口仅见声明，活动实例的实际启动入口为 start_one。
  int init();

  // 先登记待启动项，再将类构造移交给管理器队列。
  void start_one(PyModuleRef py_module);

  // 把指定主机的服务集合写入调用方提供的格式化器。
  void dump_server(const std::string &hostname,
                   const DaemonStateCollection &dmc,
                   Formatter *f);

  // 通过监视器日志客户端按通道及优先级提交消息。
  void cluster_log(const std::string &channel, clog_type prio,
    const std::string &message);
  // 按守护进程标识汇集其上报的健康指标。
  PyObject* get_daemon_health_metrics();

  // 声明用于查询 Python 注入开关，本文件未给出实现。
  bool inject_python_on() const;
  // 声明用于更新缓存指标，查询命中路径由缓存对象维护。
  void update_cache_metrics();
  // 待启动集合清空后排队交还完成回调，构造失败也算已收尾。
  // Sends the "active" beacon right away if all mgr modules
  // have finished startup. If some modules are still pending
  // startup, the "active" beacon is scheduled to send later
  // only after all modules are ready.
  // See "PyModuleRegistry::check_all_modules_started()".
  void check_all_modules_started(Context *modules_start_complete);
};

