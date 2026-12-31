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
#include "include/compat.h"

#include "common/code_environment.h"

#include <iostream>

#include "acconfig.h"

#include <string.h>

// 预初始化会覆盖进程级默认环境，后续启动分支读取这一份状态。
code_environment_t g_code_env = CODE_ENVIRONMENT_UTILITY;

// 返回静态名称供调用方借用，枚举值与可打印名称并非一一对应。
extern "C" const char *code_environment_to_str(enum code_environment_t e)
{
  switch (e) {
    case CODE_ENVIRONMENT_UTILITY:
      return "CODE_ENVIRONMENT_UTILITY";
    case CODE_ENVIRONMENT_DAEMON:
      return "CODE_ENVIRONMENT_DAEMON";
    case CODE_ENVIRONMENT_LIBRARY:
      return "CODE_ENVIRONMENT_LIBRARY";
    // 静默工具也落入此分支，调用方不能假定所有合法值都有名称。
    default:
      return NULL;
  }
}

// 直接把环境名送入目标流，沿用转换函数对未知值的处理。
std::ostream &operator<<(std::ostream &oss, const enum code_environment_t e)
{
  oss << code_environment_to_str(e);
  return oss;
}

#if defined(HAVE_PTHREAD_GETNAME_NP) && !defined(_WIN32)

// 此平台用调用线程的名字标识进程，工作线程可能得到不同名称。
int get_process_name(char *buf, int len)
{
  // 容量必须超过十六字节，等于十六也按空间不足返回。
  if (len <= 16) {
    // The man page discourages using pthread_getname_np() with a buffer shorter
    // than 16 bytes. With a 16-byte buffer, it might not be null-terminated.
    return -ENAMETOOLONG;
  }
  // FIPS zeroization audit 20191115: this memset is not security related.
  // 先清空整个目标区，再把兼容层取得的线程名和状态交给调用方。
  memset(buf, 0, len);
  return ceph_pthread_getname(buf, len);
}

#elif defined(HAVE_GETPROGNAME)

// 从程序名接口复制到调用方缓冲区，空间有限时允许截断。
int get_process_name(char *buf, int len)
{
  // 至少要能写入结尾的零字节。
  if (len <= 0) {
    return -EINVAL;
  }

  const char *progname = getprogname();
  // 系统未提供有效名称时报告接口不可用。
  if (progname == nullptr || *progname == '\0') {
    return -ENOSYS;
  }

  // 预留最后一个字节并显式终止，即使截断也返回成功。
  strncpy(buf, progname, len - 1);
  buf[len - 1] = '\0';
  return 0;
}

#elif defined(_WIN32)

// 从当前可执行文件的完整路径中截取不带扩展名的文件名。
int get_process_name(char *buf, int len)
{
  // 非正容量连终止符也无法容纳。
  if (len <= 0) {
    return -EINVAL;
  }

  char full_path[MAX_PATH];
  // 传空模块句柄取得当前进程的可执行文件路径。
  int length = GetModuleFileNameA(nullptr, full_path, sizeof(full_path));
  // 系统未返回路径时不再尝试拆分文件名。
  if (length <= 0)
    return -ENOSYS;

  // 只在最后一个目录分隔符之后搜索文件名，缺少分隔符就失败。
  char* start = strrchr(full_path, '\\');
  if (!start)
    return -ENOSYS;
  start++;
  // 截止到首次出现的小写扩展名，找不到时也返回接口不可用。
  char* end = strstr(start, ".exe");
  if (!end)
    return -ENOSYS;
  // 文件名之外还须容纳终止符，空间不足时不复制前缀。
  if (len <= end - start) {
    return -ENAMETOOLONG;
  }

  // 仅复制文件名部分，另写一个零字节供字符串接口使用。
  memcpy(buf, start, end - start);
  buf[end - start] = '\0';
  return 0;
}

#else

// 缺少可用的平台接口时让上层选择替代名称。
int get_process_name(char *buf, int len)
{
  return -ENOSYS;
}

#endif

// 将各平台的返回约定收敛为一个自有字符串。
std::string get_process_name_cpp()
{
  // 固定提供三十二字节，平台返回非零时不读取缓冲区内容。
  char buf[32];
  if (get_process_name(buf, sizeof(buf))) {
    return "(unknown)";
  }
  // 在局部数组失效前复制已终止的名称。
  return std::string(buf);
}
