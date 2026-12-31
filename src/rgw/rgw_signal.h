// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once


namespace rgw {
namespace signal {

// 为文件大小超限信号提供空回调，不触发网关退出。
void sig_handler_noop(int signum);
// 向已初始化的套接字对写入停机通知，由主线程执行清理。
void signal_shutdown();
// 主线程阻塞到读满一条通知或读取失败，两种情况都会返回。
void wait_shutdown();
// 注册退出回调前建立通知通道，失败时返回系统调用的负值。
int signal_fd_init();
// 停机回调注销后关闭两端，调用方负责避免重复关闭。
void signal_fd_finalize();
// 终止和中断信号请求停机，SIGUSR1 不写入通知。
void handle_sigterm(int signum);
// 此处重复声明的是同一个退出回调，不会额外注册处理函数。
void handle_sigterm(int signum);
// 收到挂起信号时请求重开操作日志和进程日志。
void sighup_handler(int signum);

} // namespace signal
} // namespace rgw
