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

#include <cstdlib>
#include <sstream>
#include <string_view>

#include <sys/stat.h>
#include <sys/types.h>

#include <signal.h>

#include "common/BackTrace.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/signal.h"
#include "common/perf_counters.h"

#include "global/pidfile.h"

#include "include/compat.h"

using namespace std::literals;

#ifndef _WIN32
std::string signal_mask_to_str()
{
  sigset_t old_sigset;
  if (pthread_sigmask(SIG_SETMASK, NULL, &old_sigset)) {
    return "(pthread_signmask failed)";
  }

  std::ostringstream oss;
  oss << "show_signal_mask: { ";
  auto sep = ""s;
  for (int signum = 0; signum < NSIG; ++signum) {
    if (sigismember(&old_sigset, signum) == 1) {
      oss << sep << signum;
      sep = ", ";
    }
  }
  oss << " }";
  return oss.str();
}

/* Block the signals in 'siglist'. If siglist == NULL, block all signals. */
// 线程创建前临时扩大调用线程的屏蔽范围，使新线程从一开始就继承该掩码。
void block_signals(const int *siglist, sigset_t *old_sigset)
{
  sigset_t sigset;
  // 库模式创建线程时传空指针，尽量把信号留给宿主程序的其他线程处理。
  if (!siglist) {
    // 构造全集后仍由系统忽略无法屏蔽的信号，如 SIGKILL 和 SIGSTOP。
    sigfillset(&sigset);
  }
  else {
    int i = 0;
    // 显式列表只描述新增项，先清空临时集合以免引入列表外的信号。
    sigemptyset(&sigset);
    // 逐项读取到零哨兵为止，调用方须保证列表以零结尾。
    while (siglist[i]) {
      // 将当前信号并入集合，重复项不会增加解除屏蔽所需的次数。
      sigaddset(&sigset, siglist[i]);
      ++i;
    }
  }
  // 一次合并到当前掩码，传入非空输出指针时同时取回修改前的完整集合。
  int ret = pthread_sigmask(SIG_BLOCK, &sigset, old_sigset);
  // 设置失败即触发断言，调用方没有可据此继续创建线程的错误返回值。
  ceph_assert(ret == 0);
}

// pthread_create 返回后无论创建是否成功，创建者都用保存的快照恢复自身掩码。
void restore_sigset(const sigset_t *old_sigset)
{
  // 整体替换可保留原本就被屏蔽的信号，直接解除临时列表会误放行这些信号。
  int ret = pthread_sigmask(SIG_SETMASK, old_sigset, NULL);
  // 恢复失败时不能假定创建者已重新接收先前允许的信号。
  ceph_assert(ret == 0);
}

// 避免 execv 把当前线程为旧进程工作时设置的屏蔽掩码带入新程序。
void unblock_all_signals(sigset_t *old_sigset)
{
  sigset_t sigset;
  // 解除范围从全部信号构造，无需先查询当前掩码。
  sigfillset(&sigset);
  // 显式排除本就不可屏蔽的 SIGKILL。
  sigdelset(&sigset, SIGKILL);
  // 只移除集合中的屏蔽位，重启路径传空指针放弃旧掩码。
  int ret = pthread_sigmask(SIG_UNBLOCK, &sigset, old_sigset);
  // 系统调用失败时在执行新程序前触发断言。
  ceph_assert(ret == 0);
}

#ifdef PROCPREFIX
// 为守护进程重启解析当前可执行文件的路径，让 execv 按文件名打开升级后的版本。
ssize_t get_respawn_exe_path(char *path, size_t buff_length)
{
  // 只识别包含前导空格的完整内核标记，避免删去普通文件名中的同名片段。
  constexpr std::string_view deleted = " (deleted)";

  /* A result that fills the buffer may be truncated, and a truncated path is
   * worse than none: the caller falls back to argv[0]. */
  // readlink 不补字符串结尾，从调用方给出的非零容量中预留一个字节。
  ssize_t len = readlink(PROCPREFIX "/proc/self/exe", path, buff_length - 1);
  // 读满时无法区分恰好容纳和截断，两者都让调用方改用原始 argv[0]。
  if (len < 0 || (size_t)len == buff_length - 1) {
    return -1;
  }
  /* The kernel appends " (deleted)" once the executable is unlinked, which is
   * what replacing it does. */
  // 按实际读取字节借用缓冲区，此时不能按空字符查找路径末尾。
  std::string_view exe{path, (size_t)len};
  // 仅当标记前还有路径内容时，才从末尾去掉一次标记。
  if (exe.size() > deleted.size() && exe.ends_with(deleted)) {
    len -= deleted.size();
  }
  // 在修正后的边界写入终止符，返回给调用方的长度只计路径字节。
  path[len] = '\0';
  return len;
}
#else
// 没有进程映像链接可查的平台直接请求调用方使用备用路径。
ssize_t get_respawn_exe_path(char *, size_t)
{
  return -1;
}
#endif /* PROCPREFIX */
#else
std::string signal_mask_to_str()
{
  return "(unsupported signal)";
}

// Windows provides limited signal functionality.
// Windows 的三个兼容入口均不改掩码，也不写回旧集合。
void block_signals(const int *siglist, sigset_t *old_sigset) {}
void restore_sigset(const sigset_t *old_sigset) {}
void unblock_all_signals(sigset_t *old_sigset) {}
#endif /* _WIN32 */
