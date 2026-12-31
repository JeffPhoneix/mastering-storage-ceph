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

#include "common/errno.h"

#ifndef _WIN32
#include <sstream>
#include <stdarg.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>
#else
#include "common/SubProcess.h"
#endif /* _WIN32 */

using std::ostringstream;

#ifndef _WIN32
// 在父进程准备参数表，再派生子进程执行命令并等待结果。
std::string run_cmd(const char *cmd, ...)
{
  // 参数表只借用各字符串地址，首项同时作为程序名和第零个参数。
  std::vector <const char *> arr;
  va_list ap;
  va_start(ap, cmd);
  const char *c = cmd;
  // 顺序收集到空指针为止，参数中包含的空格不会在这里再拆分。
  do {
    arr.push_back(c);
    c = va_arg(ap, const char*);
  } while (c != NULL);
  va_end(ap);
  // 为执行接口补上参数表的结束标记。
  arr.push_back(NULL);

  // 参数准备完毕后再派生，子进程可以直接使用这份表。
  int fret = fork();
  // 派生失败时没有子进程要等待，先保存错误号再构造说明。
  if (fret == -1) {
    int err = errno;
    ostringstream oss;
    oss << "run_cmd(" << cmd << "): unable to fork(): " << cpp_strerror(err);
    return oss.str();
  }
  // 只有子进程进入替换程序映像的路径。
  else if (fret == 0) {
    // execvp doesn't modify its arguments, so the const-cast here is safe.
    // 关闭继承的三个标准描述符，父进程不会从这里收集命令输出。
    close(STDIN_FILENO);
    close(STDOUT_FILENO);
    close(STDERR_FILENO);
    // 直接以参数数组启动程序，成功后不会返回这段代码。
    execvp(cmd, (char * const*)&arr[0]);
    // 替换失败时立即退出，避免执行继承自父进程的退出清理。
    _exit(127);
  }
  int status;
  // 父进程只等待本次派生的子进程并回收其退出状态。
  while (waitpid(fret, &status, 0) == -1) {
    int err = errno;
    // 等待被信号打断时继续等同一进程，不重新启动命令。
    if (err == EINTR)
      continue;
    // 其他等待错误直接上报，此时不能解释退出状态。
    ostringstream oss;
    oss << "run_cmd(" << cmd << "): waitpid error: "
	 << cpp_strerror(err);
    return oss.str();
  }
  // 确认正常退出后才能提取程序返回的状态码。
  if (WIFEXITED(status)) {
    int wexitstatus = WEXITSTATUS(status);
    // 非零值报告给调用方，单凭 127 无法区分执行失败和程序主动返回该值。
    if (wexitstatus != 0) {
      ostringstream oss;
      oss << "run_cmd(" << cmd << "): exited with status " << wexitstatus;
      return oss.str();
    }
    // 只有正常退出且状态为零才向调用者返回空串。
    return "";
  }
  // 被信号终止单独报告，不能按普通退出码解释。
  else if (WIFSIGNALED(status)) {
    ostringstream oss;
    oss << "run_cmd(" << cmd << "): terminated by signal";
    return oss.str();
  }
  // 其余等待状态也按失败返回，避免误报成功。
  ostringstream oss;
  oss << "run_cmd(" << cmd << "): terminated by unknown mechanism";
  return oss.str();
}
#else
// 在 Windows 上交由子进程封装启动并汇总错误信息。
std::string run_cmd(const char *cmd, ...)
{
  // 关闭标准输入和错误流，标准输出设为管道但此处不读取内容。
  SubProcess p(cmd, SubProcess::CLOSE, SubProcess::PIPE, SubProcess::CLOSE);

  va_list ap;
  va_start(ap, cmd);
  const char *c = cmd;
  // 命令名已交给构造函数，从第一个附加参数开始读取。
  c = va_arg(ap, const char*);
  // 逐项添加参数，到空指针为止。
  while (c != NULL) {
    p.add_cmd_arg(c);
    c = va_arg(ap, const char*);
  }
  va_end(ap);

  // 仅启动成功时才等待，启动失败的原因已由封装记录。
  if (p.spawn() == 0) {
    // 等待路径会关闭管道并释放进程句柄，非零退出码也写入错误文本。
    p.join();
  }

  // 两条路径都返回封装积累的错误信息。
  return p.err();
}
#endif /* _WIN32 */
