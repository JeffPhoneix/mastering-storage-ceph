// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_GLOBAL_SIGNAL_HANDLER_H
#define CEPH_GLOBAL_SIGNAL_HANDLER_H

#include <signal.h>
#include "acconfig.h"
#include <map>
#include <string>

// 回调只收到信号编号，发送者信息不随参数交给业务代码。
typedef void (*signal_handler_t)(int);
namespace ceph {
struct BackTrace;
}

#if defined(HAVE_SIGDESCR_NP)
# define sig_str(signum) sigdescr_np(signum)
#elif defined(HAVE_REENTRANT_STRSIGNAL)
# define sig_str(signum) strsignal(signum)
#else
# define sig_str(signum) sys_siglist[signum]
#endif

// 在支持 POSIX 信号的平台直接安装处理函数，安装失败终止进程。
void install_sighandler(int signum, signal_handler_t handler, int flags);

// handles SIGHUP
// 向已运行的上下文服务线程请求重开日志。
void sighup_handler(int signum);

// Install the standard Ceph signal handlers
// 为致命信号安装直接处理入口，普通退出信号另行注册。
void install_standard_sighandlers(void);


/// initialize async signal handler framework
// 在注册前创建进程共享的分发线程，Windows 版本为空操作。
void init_async_signal_handler();

/// shutdown async signal handler framework
// 先逐项注销回调，再停止并等待分发线程退出。
void shutdown_async_signal_handler();

/// queue an async signal
// 向已注册的编号投递一次通知，返回时回调可能尚未执行。
void queue_async_signal(int signum);

/// install a safe, async, callback for the given signal
// 为小于 32 的有效信号安装持续回调，分发线程持锁调用它。
void register_async_signal_handler(int signum, signal_handler_t handler);
// 首次系统投递后恢复默认处置，仍须显式注销来回收管道。
void register_async_signal_handler_oneshot(int signum, signal_handler_t handler);

/// uninstall a safe async signal callback
// 传入原编号和同一函数指针，注销会等待持锁执行的回调结束。
void unregister_async_signal_handler(int signum, signal_handler_t handler);

void generate_crash_dump(char *base,
			 const ceph::BackTrace& bt,
			 std::map<std::string,std::string> *extra = 0);

#endif
