// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_INIT_H
#define CEPH_COMMON_INIT_H

#include "include/common_fwd.h"
#include "common/code_environment.h"

#include <string>

// 各位可组合，分别影响默认值、全局启动步骤和上下文后台服务。
enum common_init_flags_t {
  // Set up defaults that make sense for an unprivileged daemon
  // 为同名实例的管理套接字加入进程和上下文标识。
  CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS = 0x1,

  // By default, don't read a configuration file OR contact mons
  // 跳过默认配置路径并在全局初始化时禁用监视器配置，显式路径另行处理。
  CINIT_FLAG_NO_DEFAULT_CONFIG_FILE = 0x2,

  // Don't close stderr (in daemonize)
  // 守护进程派生后保留标准错误描述符。
  CINIT_FLAG_NO_CLOSE_STDERR = 0x4,

  // don't do anything daemonish, like create /var/run/ceph, or print a banner
  // 完成初始化时跳过服务线程及其附带的管理套接字启动。
  CINIT_FLAG_NO_DAEMON_ACTIONS = 0x8,

  // don't drop privileges
  // 将切换身份留到后续阶段，已创建的文件可先交给目标用户。
  CINIT_FLAG_DEFER_DROP_PRIVILEGES = 0x10,

  // don't contact mons for config
  // 单独跳过从监视器获取配置的步骤，仍可加载本地文件。
  CINIT_FLAG_NO_MON_CONFIG = 0x20,

  // don't expose default cct perf counters
  // 允许服务线程运行，同时省略上下文默认计数器的创建和拆除。
  CINIT_FLAG_NO_CCT_PERF_COUNTERS = 0x40,
};

#ifndef WITH_CRIMSON
// 早期参数携带实体身份和是否跳过默认配置的选择。
class CephInitParameters;

/*
 * NOTE: If you are writing a Ceph daemon, ignore this function and call
 * global_init instead. It will call common_preinit for you.
 *
 * common_preinit creates the CephContext.
 *
 * After this function gives you a CephContext, you need to set up the
 * Ceph configuration, which lives inside the CephContext as md_config_t.
 * The initial settings are not very useful because they do not reflect what
 * the user asked for.
 *
 * This is usually done by something like this:
 * cct->_conf.parse_env();
 * cct->_conf.apply_changes();
 *
 * Your library may also supply functions to read a configuration file.
 */
// 返回带初始引用的上下文，调用方随后加载配置并负责归还引用。
CephContext *common_preinit(const CephInitParameters &iparams,
			    enum code_environment_t code_env, int flags);
#endif // #ifndef WITH_CRIMSON

/* Print out some parse error. */
// 仅报告非空的解析错误，不决定启动流程是否继续。
void complain_about_parse_error(CephContext *cct,
				const std::string& parse_error);

/* This function is called after you have done your last
 * fork. When you make this call, the system will initialize everything that
 * cannot be initialized before a fork.
 *
 * This includes things like starting threads, initializing libraries that
 * can't handle forking, and so forth.
 *
 * If you are writing a Ceph library, you can call this pretty much any time.
 * We do not allow our library users to fork and continue using the Ceph
 * libraries. The most obvious reason for this is that the threads started by
 * the Ceph libraries would be destroyed by a fork().
 */
// 最后一次派生进程后串行调用，同一上下文重复调用会提前返回。
void common_init_finish(CephContext *cct);

#endif
