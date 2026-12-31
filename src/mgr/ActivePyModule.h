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


#pragma once

// Python.h comes first because otherwise it clobbers ceph's assert
#include "Python.h"

#include "common/cmdparse.h"
#include "common/LogEntry.h"
#include "common/Thread.h"
#include "common/Finisher.h"
#include "global/global_context.h" // for g_ceph_context
#include "mon/health_check.h"
#include "mgr/Gil.h"

#include "PyModuleRunner.h"
#include "PyModule.h"

#include <fmt/core.h>

#include <vector>
#include <string>


class ActivePyModule;
class ActivePyModules;
class MgrSession;
class ModuleCommand;

// 一个活动模块持有一个 Python 实例，服务线程和命令队列共用该实例。
class ActivePyModule : public PyModuleRunner
{
private:
  // 集合层持锁替换或汇总本模块最近提交的整组健康检查。
  health_check_map_t health_checks;

  // Optional, URI exposed by plugins that implement serve()
  // 空串表示本模块没有要随信标公布的服务地址。
  std::string uri;

  // 保存当前命令声明的权限字母，供 Python 按参数追加鉴权。
  std::string m_command_perms;
  // 仅在调用命令处理器期间借用请求会话，空指针时拒绝鉴权。
  const MgrSession* m_session = nullptr;
public:
  // 同一模块的命令和通知在这里排队，长期运行的 serve 另有线程。
  Finisher finisher; // per active module finisher to execute commands

public:
  // 复用注册阶段的模块定义，把日志通道和可选监控器交给运行基类。
  ActivePyModule(const PyModuleRef &py_module_,
      LogChannelRef clog_,
      ThreadMonitor* monitor_ = nullptr)
    : PyModuleRunner(py_module_, clog_, monitor_),
      // 每个队列用模块名区分，线程名最多取前十五个字节。
      finisher(g_ceph_context, thread_name, fmt::format("m-fin-{}", py_module->get_name()).substr(0,15))

  {
  }

  // 在所属解释器构造实例，返回零后集合层才可登记并启动线程。
  int load(ActivePyModules *py_modules);
  // 投递类型和字符串标识，接收方自行读取所需的集群状态。
  void notify(const std::string &notify_type, const std::string &notify_id);
  // 将日志条目作为结构化对象交给同一个 notify 接口。
  void notify_clog(const LogEntry &le);

  // 只探测实例属性能否取到，不验证它是否可调用。
  bool method_exists(const std::string &method) const;

  // 跨解释器调用用序列化字节往返，失败时写入错误文本并可选地反馈是否记录崩溃。
  std::optional<std::vector<std::byte>> dispatch_remote(
      const std::string &method,
      std::span<std::byte const> pickled_args,
      std::span<std::byte const> pickled_kwargs,
      std::string *err,
      bool *crash_dump = nullptr);

  // 借用会话执行一次命令，分别交回返回码、数据流和状态流。
  int handle_command(
    const ModuleCommand& module_command,
    const MgrSession& session,
    const cmdmap_t &cmdmap,
    const bufferlist &inbuf,
    std::stringstream *ds,
    std::stringstream *ss);


  // 接收完整快照，返回值只表示是否需要提前调度上报。
  bool set_health_checks(health_check_map_t&& c) {
    // when health checks change a report is immediately sent to the monitors.
    // currently modules have static health check details, but this equality
    // test could be made smarter if too much noise shows up in the future.
    // 移动前与旧快照比较，避免相同内容反复触发即时上报。
    bool changed = health_checks != c;
    // 整体替换也能撤销本轮未再提交的告警。
    health_checks = std::move(c);
    return changed;
  }
  // 把尚未关闭的实例所持检查合并到调用方的汇总表。
  void get_health_checks(health_check_map_t *checks);
  // 在模块队列上触发无参配置回调。
  void config_notify();

  // 更新后续服务汇总读取的地址，传空串可撤下该项。
  void set_uri(const std::string &str)
  {
    uri = str;
  }

  // 返回借用视图，集合层在解除保护前复制地址。
  std::string_view get_uri() const
  {
    return uri;
  }

  // 取命令队列线程名，用于区分模块的服务线程。
  std::string_view get_fin_thread_name() const
  {
    return finisher.get_thread_name();
  }

  // 按当前会话能力和模块提供的参数判断命令是否获准。
  bool is_authorized(const std::map<std::string, std::string>& arguments) const;

};


