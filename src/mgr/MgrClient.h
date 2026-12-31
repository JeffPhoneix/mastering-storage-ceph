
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

#ifndef MGR_CLIENT_H_
#define MGR_CLIENT_H_

#include <boost/variant/static_visitor.hpp>

#include "msg/Connection.h"
#include "msg/Dispatcher.h"
#include "mon/MgrMap.h"
#include "mgr/DaemonHealthMetric.h"

#include "mgr/MetricTypes.h"

#include "common/Timer.h"
#include "common/CommandTable.h"

class MMgrMap;
class MMgrConfigure;
class MMgrClose;
class Messenger;
class MCommandReply;
class MPGStats;
class MonMap;

// 每次连接活动管理器都新建会话，计数器声明不能跨连接复用。
class MgrSessionState
{
  public:
  // Which performance counters have we already transmitted schema for?
  // 已向本次连接声明的路径，决定后续报告需增删哪些类型。
  std::set<std::string> declared;

  // Our connection to the mgr
  // 发送报告和命令的连接，重置通知也用它识别当前会话。
  ConnectionRef con;

  // When we last sent the mgr a keepalive on this connection
  // 用单调时间控制保活间隔，不依赖墙上时钟。
  ceph::mono_clock::time_point last_keepalive;
};

// 在通用命令记录上补充定向发送信息，供切换管理器后重发。
class MgrCommand : public CommandOp
{
  public:
  // 指定的管理器名称，空串允许跟随当前活动实例。
  std::string name;
  // 区分定向命令与普通命令，两者的消息类型和集群标识用法不同。
  bool tell = false;

  // 用事务号建立单目标命令记录。
  explicit MgrCommand(ceph_tid_t t) : CommandOp(t) {}
  // 命令表分配事务号时一并传入多目标编号，零表示单目标。
  explicit MgrCommand(ceph_tid_t t, ceph_tid_t multi_id) : CommandOp(t, multi_id) {}
  // 默认构造沿用基类的空输出与空完成指针。
  MgrCommand() : CommandOp() {}
};

// 跟随管理器地图建立会话，复用同一连接发送报告与命令。
class MgrClient : public Dispatcher
{
protected:
  // 读取本地配置和计数器集合的进程上下文。
  CephContext *cct;
  // 最近接收的地图提供活动实例、地址、可用标志与协议特性。
  MgrMap map;
  // 借用通信器建立连接，并据其实体类型判断是否需要登记。
  Messenger *msgr;
  // 定向命令使用监视器地图中的集群标识。
  MonMap *monmap;

  // 关闭开始后分派入口拒绝后到的消息。
  bool dead = false;

  // 重连时地图未标为可用或尚在等待重试，命令可留在表中而没有对应会话。
  std::unique_ptr<MgrSessionState> session;

  // 将连接切换、定时回调、报告打包和命令完成串行化。
  ceph::mutex lock = ceph::make_mutex("MgrClient::lock");
  // 注销路径限时等待的条件变量，关闭消息处理函数负责通知。
  ceph::condition_variable shutdown_cond;

  // 上报周期以秒计，零值使报告发送后不再续约。
  uint32_t stats_period = 0;
  // 只上报调整后优先级达到此阈值的计数器。
  uint32_t stats_threshold = 0;
  // 定时器默认持客户端锁调用报告和连接重试回调。
  SafeTimer timer;

  // 按事务号保存请求输入、输出指针和完成上下文，跨重连保留。
  CommandTable<MgrCommand> command_table;

  // 用单调时钟计算重试期限，避免系统时间调整影响间隔。
  using clock_t = ceph::mono_clock;
  // 最近一次实际尝试连接的时间，零值免去首次等待。
  clock_t::time_point last_connect_attempt;

  // 记录上次打包的配置版本，版本未变时报告可省略配置。
  uint64_t last_config_bl_version = 0;

  // 指向下次定时报告事件，切换会话时用于取消。
  Context *report_callback = nullptr;
  // 等待重试期间复用一个事件，防止重复安排连接。
  Context *connect_retry_callback = nullptr;

  // If provided, use this to compose an MPGStats to send with
  // our reports (hook for use by OSD)
  // 存储守护进程提供的归置组统计消息生成函数。
  std::function<MPGStats*()> pgstats_cb;
  // 接收管理器下发的性能查询配置。
  std::function<void(const ConfigPayload &)> set_perf_queries_cb;
  // 在组装报告时取得与查询对应的指标载荷。
  std::function<MetricPayload()> get_perf_report_cb;

  // for service registration and beacon
  // 注册服务后即使通信身份是客户端也要发送开启消息。
  bool service_daemon = false;
  // 标记下次报告需携带服务状态，打包后清除。
  bool daemon_dirty_status = false;
  // 任务状态单独跟踪，重连时也会重新置位。
  bool task_dirty_status = false;
  // 控制首次非空元数据的更新尝试，不能用来判断服务端已接收。
  bool need_metadata_update = true;
  // 服务类型和实例名共同确定上报身份。
  std::string service_name, daemon_name;
  // 注册时保存的进程属性，也供单独的更新消息使用。
  std::map<std::string,std::string> daemon_metadata;
  // 保留最近一次服务状态，以便重连后重新上报。
  std::map<std::string,std::string> daemon_status;
  // 保存最近一次任务状态，下一次报告按标记携带。
  std::map<std::string,std::string> task_status;
  // 等待移入报告的健康指标，新提交会覆盖未发送的批次。
  std::vector<DaemonHealthMetric> daemon_health_metrics;

  // 持锁撤销旧会话，依据最新地图重连并处理未完成命令。
  void reconnect();
  // 有连接时登记身份、运行配置及默认配置。
  void _send_open();
  // 在现有连接上尝试发送独立元数据更新。
  void _send_update();

  // In pre-luminous clusters, the ceph-mgr service is absent or optional,
  // so we must not block in start_command waiting for it.
  // 允许缺少管理器的集群在尚无地图时同步拒绝命令。
  bool mgr_optional = false;

public:
  // 借用外部通信资源，定时器在显式初始化时启动。
  MgrClient(CephContext *cct_, Messenger *msgr_, MonMap *monmap);
  // 调用方需在销毁前完成关闭和命令表清理。
  ~MgrClient();

  // 允许初始化前补入通信器，此赋值本身没有加锁。
  void set_messenger(Messenger *msgr_) { msgr = msgr_; }

  // 启用定时与消息处理，建立会话仍取决于地图。
  void init();
  // 停止重试，丢弃在途命令并在支持时尝试注销服务。
  void shutdown();

  // 由外层按集群兼容要求设置无地图时的提交策略。
  void set_mgr_optional(bool optional_) {mgr_optional = optional_;}

  // 在同一客户端锁内分流地图、配置、关闭和两种命令回包。
  Dispatcher::dispatch_result_t ms_dispatch2(const ceph::ref_t<Message>& m) override;
  // 只有重置的是当前连接才接管并触发重连。
  bool ms_handle_reset(Connection *con) override;
  // 远端重置通知在此没有额外动作。
  void ms_handle_remote_reset(Connection *con) override {}
  // 连接拒绝事件交回其他分派器。
  bool ms_handle_refused(Connection *con) override;

  // 缓存地图，并在会话缺失或对端地址改变时尝试连接。
  bool handle_mgr_map(ceph::ref_t<MMgrMap> m);
  // 根据服务端阈值、查询和周期调整后续报告。
  bool handle_mgr_configure(ceph::ref_t<MMgrConfigure> m);
  // 清除服务登记标记并唤醒正在等待注销的线程。
  bool handle_mgr_close(ceph::ref_t<MMgrClose> m);
  // 按事务号回填可选输出，再将结果码交给完成上下文。
  bool handle_command_reply(
    uint64_t tid,
    ceph::buffer::list& data,
    const std::string& rs,
    int r);

  // 一起安装查询下发与报告收集回调，供两种方向的指标消息使用。
  void set_perf_metric_query_cb(
    std::function<void(const ConfigPayload &)> cb_set,
    std::function<MetricPayload()> cb_get)
  {
      // 与配置接收和报告生成互斥地替换这对回调。
      std::lock_guard l(lock);
      set_perf_queries_cb = cb_set;
      get_perf_report_cb = cb_get;
  }

  // 允许外部在定时报告之外主动发送归置组统计。
  void send_pgstats();
  // 移交统计生成函数，真正发送时才采集消息。
  void set_pgstats_cb(std::function<MPGStats*()>&& cb_)
  {
    // 防止定时路径调用正在被替换的函数。
    std::lock_guard l(lock);
    pgstats_cb = std::move(cb_);
  }

  // 返回零只表示已登记，输出和回调须保持有效直至完成或关闭清表，清表不会通知等待者。
  int start_command(
    std::vector<std::string>&& cmd, ceph::buffer::list&& inbl,
    ceph::buffer::list *outbl, std::string *outs,
    Context *onfinish);
  // 记录目标名称的定向命令，重发时会复核活动实例。
  int start_tell_command(
    std::string&& name,
    std::vector<std::string>&& cmd, ceph::buffer::list&& inbl,
    ceph::buffer::list *outbl, std::string *outs,
    Context *onfinish);

  // 为非服务进程缓存身份，并尝试发送首份非空元数据。
  int update_daemon_metadata(
    const std::string& service,
    const std::string& name,
    const std::map<std::string,std::string>& metadata);
  // 登记一个服务身份，已注册时返回重复错误。
  int service_daemon_register(
    const std::string& service,
    const std::string& name,
    const std::map<std::string,std::string>& metadata);
  // 替换服务状态并标记下次报告携带。
  int service_daemon_update_status(
    std::map<std::string,std::string>&& status);
  // 任务状态单独更新，不要求同时更改服务状态。
  int service_daemon_update_task_status(
    std::map<std::string,std::string> &&task_status);
  // 暂存最新健康指标，发送时将其移入报告。
  void update_daemon_health(std::vector<DaemonHealthMetric>&& metrics);

  // 反映初始化标志，关闭路径未将它复位。
  bool is_initialized() const { return initialized; }

private:
  // 将存储守护进程查询载荷交给已安装的配置回调。
  void handle_config_payload(const OSDConfigPayload &payload) {
    // 没有注册处理函数时忽略此查询。
    if (set_perf_queries_cb) {
      set_perf_queries_cb(payload);
    }
  }

  // 元数据服务器的指标查询也复用统一配置回调。
  void handle_config_payload(const MDSConfigPayload &payload) {
    // 只有提供查询接收端才转交载荷。
    if (set_perf_queries_cb) {
      set_perf_queries_cb(payload);
    }
  }

  // 未知载荷进入中止路径，不能按空查询处理。
  void handle_config_payload(const UnknownConfigPayload &payload) {
    ceph_abort();
  }

  // 根据变体当前类型选择对应的查询处理重载。
  struct HandlePayloadVisitor : public boost::static_visitor<void> {
    // 借用正在分派配置的客户端，仅在访问载荷时使用。
    MgrClient *mgrc;

    // 绑定客户端，供同步访问变体时回调。
    HandlePayloadVisitor(MgrClient *mgrc)
      : mgrc(mgrc) {
    }

    // 将变体中选中的具体类型传给同名重载。
    template <typename ConfigPayload>
    inline void operator()(const ConfigPayload &payload) const {
      mgrc->handle_config_payload(payload);
    }
  };

  // 发送本轮报告和归置组统计，并按当前周期续排。
  void _send_stats();
  // 已持客户端锁时检查会话和统计回调后发送。
  void _send_pgstats();
  // 按当前会话声明打包计数器，附加状态、配置及指标。
  void _send_report();

  // 定时器启动后置真，不能用于判断连接是否可用。
  bool initialized = false;
};

#endif
