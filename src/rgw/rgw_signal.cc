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

#include "rgw_signal.h"
#include "global/signal_handler.h"
#include "common/safe_io.h"
#include "common/errno.h"
#include "rgw_main.h"
#include "rgw_log.h"

#ifdef HAVE_SYS_PRCTL_H
#include <sys/prctl.h>
#endif

#define dout_subsys ceph_subsys_rgw
#define dout_context g_ceph_context


// 进程内约定零号端供回调写入，一号端由主线程等待，初值不能当作有效通道。
static int signal_fd[2] = {0, 0};

namespace rgw {
namespace signal {

// 主程序为 SIGXFSZ 注册空处理函数，收到它不会进入停机流程。
void sig_handler_noop(int signum) {
  /* NOP */
} /* sig_handler_noop */

// 异步信号线程收到 SIGHUP 后分别通知两套日志设施。
void sighup_handler(int signum) {
    // 仅在已配置操作日志文件时重开该文件。
    if (rgw::AppMain::ops_log_file != nullptr) {
        rgw::AppMain::ops_log_file->reopen();
    }
    // 即使未启用操作日志，也要通知全局上下文重开日志。
    g_ceph_context->reopen_logs();
} /* sighup_handler */

// 用固定长度的占位值唤醒主线程，信号编号无需传给清理逻辑。
void signal_shutdown()
{
  int val = 0;
  // 流套接字只写一次，读端以一个整数的字节数划分通知。
  int ret = write(signal_fd[0], (char *)&val, sizeof(val));
  // 写失败只记错，没有重试或短写补偿，等待方可能仍未读满。
  if (ret < 0) {
    derr << "ERROR: " << __func__ << ": write() returned "
         << cpp_strerror(errno) << dendl;
  }
} /* signal_shutdown */

// 主线程在此等待退出请求，返回后由主程序调用网关关闭流程。
void wait_shutdown()
{
  int val;
  // 按写端约定读满一个整数，值本身不参与判断。
  int r = safe_read_exact(signal_fd[1], &val, sizeof(val));
  // 读错也结束等待，调用方不会收到可供区分的错误码。
  if (r < 0) {
    derr << "safe_read_exact returned with error" << dendl;
  }
} /* wait_shutdown */

// 在注册终止信号前建立本地流套接字对，创建失败时主程序退出。
int signal_fd_init()
{
  return socketpair(AF_UNIX, SOCK_STREAM, 0, signal_fd);
} /* signal_fd_init */

// 主程序完成网关关闭和异步信号注销后才释放通知通道。
void signal_fd_finalize()
{
  // 先关通知发送端，再关主线程使用的接收端。
  close(signal_fd[0]);
  close(signal_fd[1]);
} /* signal_fd_finalize */

// 由异步信号处理线程通知主线程停机，并为清理超时设置进程闹钟。
void handle_sigterm(int signum)
{
  dout(1) << __func__ << dendl;

  // send a signal to make fcgi's accept(2) wake up.  unfortunately the
  // initial signal often isn't sufficient because we race with accept's
  // check of the flag wet by ShutdownPending() above.
  // 同一回调也注册给 SIGUSR1，该信号既不通知退出也不设置闹钟。
  if (signum != SIGUSR1) {
    // SIGTERM 或 SIGINT 先唤醒主线程，让它开始有序关闭。
    signal_shutdown();

    // safety net in case we get stuck doing an orderly shutdown.
    // 超时配置以秒计，零值跳过本次设闹钟的操作。
    uint64_t secs = g_ceph_context->_conf->rgw_exit_timeout_secs;
    if (secs)
      // 到期后主程序注册的 SIGALRM 处理函数会直接退出进程。
      alarm(secs);
    dout(1) << __func__ << " set alarm for " << secs << dendl;
  }
} /* handle_sigterm */

}} /* namespace rgw::signal */
