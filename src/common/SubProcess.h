// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2015 Mirantis Inc
 *
 * Author: Mykola Golub <mgolub@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef SUB_PROCESS_H
#define SUB_PROCESS_H

#if defined(__FreeBSD__) || defined(__APPLE__)
#include <signal.h>
#endif

#ifndef _WIN32
#include <sys/wait.h>
#endif
#include <sstream>
#include <vector>

#include "include/compat.h"

/**
 * SubProcess:
 * A helper class to spawn a subprocess.
 *
 * Example:
 *
 *   SubProcess cat("cat", SubProcess::PIPE, SubProcess::PIPE);
 *   if (cat.spawn() != 0) {
 *     std::cerr << "cat failed: " << cat.err() << std::endl;
 *     return false;
 *   }
 *   write_to_fd(cat.get_stdout(), "hello world!\n");
 *   cat.close_stdout();
 *   read_from_fd(cat.get_stdin(), buf);
 *   if (cat.join() != 0) {
 *     std::cerr << cat.err() << std::endl;
 *     return false;
 *   }
 */

// 封装一次子进程启动、标准流交接及退出回收。
class SubProcess {
public:
  // 三个标准描述符可独立选择子进程中的去向。
  enum std_fd_op{
    // 保留从父进程继承的标准描述符。
    KEEP,
    // 在执行目标程序前关闭对应描述符。
    CLOSE,
    // 通过管道把相反方向的端点交给父进程。
    PIPE
  };
public:
  // 复制命令名，未指定的标准流默认关闭。
  SubProcess(const char *cmd,
             std_fd_op stdin_op = CLOSE,
             std_fd_op stdout_op = CLOSE,
             std_fd_op stderr_op = CLOSE);
  // 析构要求调用方已回收子进程并释放管道。
  virtual ~SubProcess();

  // 从首个有效参数开始追加，以空指针结束参数列表。
  void add_cmd_args(const char *arg, ...);
  // 复制一个完整参数，内部空格不再拆分。
  void add_cmd_arg(const char *arg);

  // 父侧返回成功时子进程已经创建，目标程序仍可能执行失败。
  virtual int spawn(); // Returns 0 on success or -errno on failure.
  // 关闭剩余管道再等待，所需输出应在调用前读完。
  virtual int join();  // Returns exit code (0 on success).

  // 正进程号表示尚未回收，不能据此断言子进程仍在执行。
  bool is_spawned() const { return pid > 0; }

  // 父侧向此端写数据供子进程读取。
  int get_stdin() const;
  // 父侧从此端读取子进程的标准输出。
  int get_stdout() const;
  // 父侧从此端读取子进程的标准错误。
  int get_stderr() const;

  // 结束输入，使子侧在所有写端关闭后可读到文件尾。
  void close_stdin();
  // 提前放弃读取标准输出。
  void close_stdout();
  // 提前放弃读取标准错误。
  void close_stderr();

  // 向已创建的直接子进程发送信号，仍需另行等待。
  void kill(int signo = SIGTERM) const;

  // 取得启动和等待过程中累计的错误说明。
  const std::string err() const;

protected:
  // 分叉时返回零的一侧负责切换程序。
  bool is_child() const { return pid == 0; }
  // 子侧完成标准流布置后进入此虚函数。
  virtual void exec();

  // 关闭有效描述符并把保存位置恢复为负一。
  void close(int &fd);

// 平台专用的句柄关闭接口与整数描述符分开管理。
#ifdef _WIN32
  void close_h(HANDLE &handle);
#endif

protected:
  // 保存可供执行函数查找的程序名或路径。
  std::string cmd;
  // 顺序保存程序名之后的参数，执行时再补终止指针。
  std::vector<std::string> cmd_args;
  // 决定是否为子进程输入建立管道。
  std_fd_op stdin_op;
  // 决定普通输出是否由父进程接收。
  std_fd_op stdout_op;
  // 错误输出可独立于普通输出重定向。
  std_fd_op stderr_op;
  // 父侧输入管道写端，负一表示未持有。
  int stdin_pipe_out_fd;
  // 父侧输出管道读端，关闭后置为负一。
  int stdout_pipe_in_fd;
  // 父侧错误管道读端，未选择管道时为负一。
  int stderr_pipe_in_fd;
  // 初始和回收后为负一，父侧用正值定位等待目标。
  int pid;
  // 保存封装层的错误文本，子程序标准错误另走描述符。
  std::ostringstream errstr;

// 平台专用的进程句柄独立于进程号保存。
#ifdef _WIN32
  HANDLE proc_handle = INVALID_HANDLE_VALUE;
#endif
};

// 启用超时时由中间进程监督目标程序并转交退出结果。
class SubProcessTimed : public SubProcess {
public:
  // 超时按秒配置，正值启用监督，到期默认向进程组发强制终止信号。
  SubProcessTimed(const char *cmd, std_fd_op stdin_op = CLOSE,
		  std_fd_op stdout_op = CLOSE, std_fd_op stderr_op = CLOSE,
		  int timeout = 0, int sigkill = SIGKILL);

// 部分平台单独覆写启动和等待入口。
#ifdef _WIN32
  int spawn() override;
  int join() override;
#endif

protected:
  // 在子侧按时限决定直接执行还是再分叉出目标进程。
  void exec() override;

private:
  // 非正秒数关闭定时监督。
  int timeout;
  // 到期时发送给目标进程组的信号编号。
  int sigkill;

// 平台专用等待线程由定时子进程对象保存。
#ifdef _WIN32
  std::thread waiter;
#endif
};

// 闹钟处理函数只置标记，监督循环另以同步方式接收信号。
void timeout_sighandler(int sig);

#endif
