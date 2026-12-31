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

#ifndef CEPH_GLOBAL_CONTEXT_H
#define CEPH_GLOBAL_CONTEXT_H

#include <limits.h>

#include "common/config_fwd.h"
#include "include/common_fwd.h"

namespace TOPNSPC::global {
// 全局裸指针供进程内借用，持有初始化返回值的调用者负责维持上下文寿命。
extern CephContext *g_ceph_context;
// 普通进程须先建立上下文，Crimson 则访问当前分片的配置代理。
ConfigProxy& g_conf();

extern const char *g_assert_file;
extern int g_assert_line;
extern const char *g_assert_func;
extern const char *g_assert_condition;
extern unsigned long long g_assert_thread;
extern char g_assert_thread_name[4096];
extern char g_assert_msg[8096];
extern char g_process_name[NAME_MAX + 1];

// 致命信号处理器据此决定是否以 EIO 状态直接退出。
extern bool g_eio;
// 保存出错设备名的副本，末字节留给字符串终止符。
extern char g_eio_devname[1024];
// 保存设备路径，调用者的路径字符串无需延长寿命。
extern char g_eio_path[PATH_MAX];
// 保留底层完成结果中的原始错误码。
extern int g_eio_error;
// 操作码由提交异步请求的后端定义，可为零。
extern int g_eio_iotype;   // IOCB_CMD_* from libaio's aio_abh.io
// 请求在设备上的起始字节位置，零也可表示设备开头。
extern unsigned long long g_eio_offset;
// 失败请求的字节数，并非已经传输的数量。
extern unsigned long long g_eio_length;

// 记录即将触发中止的设备错误，返回零只表示记录函数已走完。
extern int note_io_error_event(
  const char *devname,
  const char *path,
  int error,
  int iotype,
  unsigned long long offset,
  unsigned long long length);

}
using namespace TOPNSPC::global;
#endif
