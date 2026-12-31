// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2010-2011 Dreamhost
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/common_init.h"
#include "common/admin_socket.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/dout.h"
#include "common/hostname.h"
#include "common/strtol.h"
#include "common/valgrind.h"
#include "common/zipkin_trace.h"
#include "include/compat.h"
#include "log/Log.h"

#define dout_subsys ceph_subsys_

#ifndef WITH_CRIMSON
// 建立上下文并设置读取用户配置之前所需的实体身份和默认值。
CephContext *common_preinit(const CephInitParameters &iparams,
			    enum code_environment_t code_env, int flags)
{
  // set code environment
  // 竞态标注只供分析工具使用，下面的赋值仍写入进程共享变量。
  ANNOTATE_BENIGN_RACE_SIZED(&g_code_env, sizeof(g_code_env), "g_code_env");
  g_code_env = code_env;

  // Create a configuration object
  // 用模块类型区分实体职责，用运行环境选择配置默认值。
  CephContext *cct = new CephContext(iparams.module_type, code_env, flags);

  // 后续设置都写入新上下文拥有的配置代理。
  auto& conf = cct->_conf;
  // add config observers here

  // Set up our entity name.
  // 先确定实例名，后续才能按实例、实体类型和全局段查找配置。
  conf->name = iparams.name;

  // different default keyring locations for osd and mds.  this is
  // for backward compatibility.  moving forward, we want all keyrings
  // in these locations.  the mon already forces $mon_data/keyring.
  // 元数据服务的默认密钥环随其数据目录展开。
  if (conf->name.is_mds()) {
    conf.set_val_default("keyring", "$mds_data/keyring");
  // 对象存储服务使用自己的数据目录，其他类型保留原默认值。
  } else if (conf->name.is_osd()) {
    conf.set_val_default("keyring", "$osd_data/keyring");
  }

  // 非特权实例可能同名，路径模板同时包含进程号和上下文标识。
  if ((flags & CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS)) {
    // make this unique despite multiple instances by the same name.
    conf.set_val_default("admin_socket",
			  "$run_dir/$cluster-$name.$pid.$cctid.asok");
  }

  // 库和静默工具默认不向宿主的标准错误流写普通日志或错误日志。
  if (code_env == CODE_ENVIRONMENT_LIBRARY ||
      code_env == CODE_ENVIRONMENT_UTILITY_NODOUT) {
    conf.set_val_default("log_to_stderr", "false");
    conf.set_val_default("err_to_stderr", "false");
    // 这两类环境也不默认注册进程退出时的日志刷新。
    conf.set_val_default("log_flush_on_exit", "false");
  }

  // 传递早期参数，供全局初始化决定是否搜索默认配置文件。
  conf.set_val("no_config_file", iparams.no_config_file ? "true" : "false");

  // 仅在尚无主机名时取本机短名，供后续配置变量展开。
  if (conf->host.empty()) {
    conf.set_val("host", ceph_get_short_hostname());
  }
  // 返回初始引用，此时尚未完成配置加载和服务线程启动。
  return cct;
}
#endif	// #ifndef WITH_CRIMSON

// 把调用方收集的解析错误写到该上下文的错误日志。
void complain_about_parse_error(CephContext *cct,
				const std::string& parse_error)
{
  // 空文本表示没有待报告的详情，避免产生孤立的错误标题。
  if (parse_error.empty())
    return;
  lderr(cct) << "Errors while parsing config file!" << dendl;
  lderr(cct) << parse_error << dendl;
}

#ifndef WITH_CRIMSON

/* Please be sure that this can safely be called multiple times by the
 * same application. */
// 在允许创建线程的阶段完成一次上下文初始化。
void common_init_finish(CephContext *cct)
{
  // only do this once per cct
  // 该标志是普通布尔量，调用方须串行进入，重复调用不会重做后续步骤。
  if (cct->_finished) {
    return;
  }
  // 标志在启动各组件之前置位，不能用作跨线程的就绪信号。
  cct->_finished = true;
  // 记下本次加密初始化，析构时配对释放。
  cct->init_crypto();
  // 在最后一次派生进程之后初始化追踪设施。
  ZTracer::ztrace_init();

  // 派生后的全局启动流程可能已经重启日志线程，避免重复创建。
  if (!cct->_log->is_started()) {
    cct->_log->start();
  }

  // 使用当前上下文保存的标志决定是否启动后台服务。
  int flags = cct->get_init_flags();
  // 禁止守护进程动作时连同服务线程中的观察者重放和套接字初始化一起跳过。
  if (!(flags & CINIT_FLAG_NO_DAEMON_ACTIONS))
    cct->start_service_thread();

  // 延迟降权且已指定非零目标用户或组时，尝试调整套接字归属。
  if ((flags & CINIT_FLAG_DEFER_DROP_PRIVILEGES) &&
      (cct->get_set_uid() || cct->get_set_gid())) {
    // 套接字对象自行检查描述符是否有效，修改失败只记录错误。
    cct->get_admin_socket()->chown(cct->get_set_uid(), cct->get_set_gid());
  }

  const auto& conf = cct->_conf;

  // 路径和权限字符串都已配置时才尝试设置访问权限。
  if (!conf->admin_socket.empty() && !conf->admin_socket_mode.empty()) {
    int ret = 0;
    std::string err;

    // 按八进制严格解析，错误文本用于区分非法输入和合法的零权限。
    ret = strict_strtol(conf->admin_socket_mode.c_str(), 8, &err);
    if (err.empty()) {
      // 拒绝普通访问权限掩码之外的位，避免把额外模式位传入系统调用。
      if (!(ret & (~ACCESSPERMS))) {
        // 只有已打开的管理套接字才会实际修改权限。
        cct->get_admin_socket()->chmod(static_cast<mode_t>(ret));
      // 数字合法但含越界权限位时保留原权限。
      } else {
        lderr(cct) << "Invalid octal permissions string: "
            << conf->admin_socket_mode << dendl;
      }
    // 解析失败只记录原因，不回滚已经启动的服务。
    } else {
      lderr(cct) << "Invalid octal string: " << err << dendl;
    }
  }
}

#endif	// #ifndef WITH_CRIMSON
