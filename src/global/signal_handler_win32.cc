// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2019 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "global/signal_handler.h"

// Windows 仅提供同名入口，不将回调绑定到系统信号。
void install_sighandler(int signum, signal_handler_t handler, int flags) {}
// 此平台调用挂断处理入口不会触发日志重开。
void sighup_handler(int signum) {}

// Install the standard Ceph signal handlers
// 公共初始化可调用此函数，但这里不改变异常处置。
void install_standard_sighandlers(void){}

/// initialize async signal handler framework
// 初始化不创建分发线程和通知管道。
void init_async_signal_handler(){}

/// shutdown async signal handler framework
// 没有分发线程需要唤醒或等待。
void shutdown_async_signal_handler(){}

/// queue an async signal
// 投递直接返回，不会触发对应业务回调。
void queue_async_signal(int signum){}

/// install a safe, async, callback for the given signal
// 常驻注册不保存函数指针。
void register_async_signal_handler(int signum, signal_handler_t handler){}
// 一次性注册也不改变系统的信号处置。
void register_async_signal_handler_oneshot(int signum, signal_handler_t handler){}

/// uninstall a safe async signal callback
// 注销无需查找或释放注册项。
void unregister_async_signal_handler(int signum, signal_handler_t handler){}
