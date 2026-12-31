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

#include "global/global_context.h"

#include <string.h>
#include "common/ceph_context.h"
#ifdef WITH_CRIMSON
#include "crimson/common/config_proxy.h"
#endif

// Crimson 的两个弱定义仅返回零，未被覆盖时不会写入或移除配置。
#ifdef WITH_CRIMSON
namespace ceph::global {
int __attribute__((weak)) g_conf_set_val(const std::string& key, const std::string& s) {
  return 0;
}

int __attribute__((weak)) g_conf_rm_val(const std::string& key) {
  return 0;
}
}
#endif

/*
 * Global variables for use from process context.
 */
namespace TOPNSPC::global {
// 预初始化发布此地址，本身不额外持有上下文引用。
CephContext *g_ceph_context = NULL;
// 直接返回配置代理引用，普通构建在这里不检查空指针。
ConfigProxy& g_conf() {
#ifdef WITH_CRIMSON
  return crimson::common::local_conf();
#else
  return g_ceph_context->_conf;
#endif
}

// 普通构建在上下文存在时分别转交设置和移除操作，原样返回代理的结果。
// 上下文尚未建立时两者均返回零，早期请求不会留到初始化后重放。
#ifndef WITH_CRIMSON
int g_conf_set_val(const std::string& key, const std::string& s)
{
  if (g_ceph_context != NULL)
    return g_ceph_context->_conf.set_val(key, s);

  return 0;
}

int g_conf_rm_val(const std::string& key)
{
  if (g_ceph_context != NULL)
    return g_ceph_context->_conf.rm_val(key);

  return 0;
}
#endif

const char *g_assert_file = 0;
int g_assert_line = 0;
const char *g_assert_func = 0;
const char *g_assert_condition = 0;
unsigned long long g_assert_thread = 0;
char g_assert_thread_name[4096] = { 0 };
char g_assert_msg[8096] = { 0 };
char g_process_name[NAME_MAX + 1] = { 0 };

// 进程只保留一组错误字段，没有按设备或线程分配独立记录。
bool g_eio = false;
// 固定缓冲区初始为空，后续调用未提供设备名时保留原内容。
char g_eio_devname[1024] = { 0 };
// 路径同样独立保存，不借用发起请求时的字符串地址。
char g_eio_path[PATH_MAX] = { 0 };
// 错误码与退出状态分开保存，后者由致命信号处理器决定。
int g_eio_error = 0;    // usually -EIO...
// 实际写入的是后端传来的操作码，此处没有统一转换读写编号。
int g_eio_iotype = 0;   // 1 = read, 2 = write
// 偏移以字节计，保留大设备上的完整位置。
unsigned long long g_eio_offset = 0;
// 长度沿用原异步请求的字节单位。
unsigned long long g_eio_length = 0;

// KernelDevice 在决定中止进程后、触发中止前调用这里留下请求信息。
int note_io_error_event(
  const char *devname,
  const char *path,
  int error,
  int iotype,
  unsigned long long offset,
  unsigned long long length)
{
  // 标志先于字段写入，不能据此判断其他线程已复制完全部内容。
  g_eio = true;
  // 仅在提供设备名时覆盖，超长名称截断后显式补零。
  if (devname) {
    strncpy(g_eio_devname, devname, sizeof(g_eio_devname) - 1);
    g_eio_devname[sizeof(g_eio_devname) - 1] = '\0';
  }
  // 路径可单独缺省，复制上限为缓冲区容量减一。
  if (path) {
    strncpy(g_eio_path, path, sizeof(g_eio_path) - 1);
    g_eio_path[sizeof(g_eio_path) - 1] = '\0';
  }
  // 保留错误码和操作码，便于区分失败原因与请求类型。
  g_eio_error = error;
  g_eio_iotype = iotype;
  // 把失败范围按原值保存，不换算为扇区数。
  g_eio_offset = offset;
  g_eio_length = length;
  return 0;
}
}
