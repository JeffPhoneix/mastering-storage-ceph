/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <stdarg.h>
#include <fcntl.h>
#include <unistd.h>
#include <iostream>
#include <iomanip>

#include "common/SubProcess.h"
#include "common/errno.h"
#include "common/win32/wstring.h"
#include "include/ceph_assert.h"
#include "include/compat.h"

// 构造时只保存命令和三路重定向策略，实际管道由 spawn 按需创建。
SubProcess::SubProcess(const char *cmd_, std_fd_op stdin_op_, std_fd_op stdout_op_, std_fd_op stderr_op_) :
  // 命令名复制到对象内，后续参数单独按追加顺序保存。
  cmd(cmd_),
  cmd_args(),
  // 三路各自选择沿用标准句柄、关闭或接入管道。
  stdin_op(stdin_op_),
  stdout_op(stdout_op_),
  stderr_op(stderr_op_),
  // 从父进程看，标准输入留写端，标准输出和错误各留读端，负一表示无描述符。
  stdin_pipe_out_fd(-1),
  stdout_pipe_in_fd(-1),
  stderr_pipe_in_fd(-1),
  // 进程号为零时 is_spawned 为假，错误流初始为空。
  pid(0),
  errstr() {
}

// 析构只核对回收结果，成功启动后调用方须先完成 join。
SubProcess::~SubProcess() {
  ceph_assert(!is_spawned());
  // 即使提前关闭过某一路，析构时三路也都应已失效。
  ceph_assert(stdin_pipe_out_fd == -1);
  ceph_assert(stdout_pipe_in_fd == -1);
  ceph_assert(stderr_pipe_in_fd == -1);
}

// 批量追加要求首项有效，后续参数以空指针结束。
void SubProcess::add_cmd_args(const char *arg, ...) {
  // 已启动时禁止改写本次命令的参数列表。
  ceph_assert(!is_spawned());

  va_list ap;
  va_start(ap, arg);
  const char *p = arg;
  // 首项来自具名参数，每轮复制当前字符串后再取下一项判断是否结束。
  do {
    add_cmd_arg(p);
    p = va_arg(ap, const char*);
  } while (p != NULL);
  // 结束变参遍历，参数副本随对象保留。
  va_end(ap);
}

// 启动前按值保存一个参数，调用方可随后复用原字符缓冲区。
void SubProcess::add_cmd_arg(const char *arg) {
  ceph_assert(!is_spawned());

  cmd_args.push_back(arg);
}

// 仅在已启动且输入接管道时借出父端写描述符，提前关闭后返回负一。
int SubProcess::get_stdin() const {
  ceph_assert(is_spawned());
  ceph_assert(stdin_op == PIPE);

  return stdin_pipe_out_fd;
}

// 已启动的输出管道由父进程读取，需要的内容应在 join 前读完。
int SubProcess::get_stdout() const {
  ceph_assert(is_spawned());
  ceph_assert(stdout_op == PIPE);

  return stdout_pipe_in_fd;
}

// 错误管道独立于标准输出，只有选择 PIPE 才可取其读端。
int SubProcess::get_stderr() const {
  ceph_assert(is_spawned());
  ceph_assert(stderr_op == PIPE);

  return stderr_pipe_in_fd;
}

// 按引用清空描述符，让提前关闭和统一收尾可以共用同一路径。
void SubProcess::close(int &fd) {
  // 未建管道或已经关闭的槽位无需再次交给运行库。
  if (fd == -1)
    return;

  // 即使关闭返回错误也会清空槽位，后续不会重试。
  ::close(fd);
  fd = -1;
}

// 在等待退出前主动关闭输入写端，所有写端关闭后子进程才能读到文件尾。
void SubProcess::close_stdin() {
  ceph_assert(is_spawned());
  ceph_assert(stdin_op == PIPE);

  close(stdin_pipe_out_fd);
}

// 放弃读取标准输出时只关闭父端，不等待子进程结束。
void SubProcess::close_stdout() {
  ceph_assert(is_spawned());
  ceph_assert(stdout_op == PIPE);

  close(stdout_pipe_in_fd);
}

// 提前释放错误管道读端，不影响对象自身记录的错误信息。
void SubProcess::close_stderr() {
  ceph_assert(is_spawned());
  ceph_assert(stderr_op == PIPE);

  close(stderr_pipe_in_fd);
}

// 返回启动和等待阶段累积的错误文本，子进程的标准错误另走指定句柄。
const std::string SubProcess::err() const {
  return errstr.str();
}

// 定时版本复用标准流策略，另存等待秒数和构造超时退出码用的信号值。
SubProcessTimed::SubProcessTimed(const char *cmd, std_fd_op stdin_op,
                 std_fd_op stdout_op, std_fd_op stderr_op,
                 int timeout_, int sigkill_) :
  SubProcess(cmd, stdin_op, stdout_op, stderr_op),
  timeout(timeout_),
  sigkill(sigkill_) {
}

// 超时标志由所有实例共享，等待线程和信号处理函数的写入没有按实例隔离。
static bool timedout = false;
// 此入口只置位，Windows 的定时等待路径自行请求终止进程。
void timeout_sighandler(int sig) {
  timedout = true;
}

// 只释放仍由本地持有的原生句柄，已移交的槽位用无效值跳过。
void SubProcess::close_h(HANDLE &handle) {
  if (handle == INVALID_HANDLE_VALUE)
    return;

  // 关闭后清除引用，避免收尾时再次按原句柄值关闭。
  CloseHandle(handle);
  handle = INVALID_HANDLE_VALUE;
}

// 回收已启动的子进程，返回退出码或等待、查询失败时的负错误码。
int SubProcess::join() {
  ceph_assert(is_spawned());

  // 等待前先关闭父端，未读取的输出不会由 join 代为收集。
  close(stdin_pipe_out_fd);
  close(stdout_pipe_in_fd);
  close(stderr_pipe_in_fd);

  int status = 0;

  // 进程句柄变为有信号后才查询退出状态，普通版本不设等待期限。
  if (WaitForSingleObject(proc_handle, INFINITE) != WAIT_FAILED) {
    // 等待成功也可能取不到退出码，此时保留系统错误并向调用者返回负的 ECHILD。
    if (!GetExitCodeProcess(proc_handle, (DWORD*)&status)) {
      errstr << cmd << ": Could not get exit code: " << pid
             << ". Error code: " << GetLastError();
      status = -ECHILD;
    } else if (status) {
      // 非零退出码保留原值，同时补充可供 err 读取的说明。
      errstr << cmd << ": exit status: " << status;
    }
  } else {
    // 等待失败无法确认子进程已退出，但仍会进入下面的句柄清理。
    errstr << cmd << ": Waiting for child process failed: " << pid
           << ". Error code: " << GetLastError();
    status = -ECHILD;
  }

  // 无论能否取得退出码，都释放进程句柄并清零进程号，无法再用本对象重等。
  close_h(proc_handle);
  pid = 0;
  return status;
}

// 此实现忽略传入信号，固定用 128 加 SIGTERM 请求终止，仍需 join 回收。
void SubProcess::kill(int signo) const {
  ceph_assert(is_spawned());
  ceph_assert(TerminateProcess(proc_handle, 128 + SIGTERM));
}

// 将命令行、标准流和可继承句柄准备好后创建 Windows 进程。
int SubProcess::spawn() {
  std::ostringstream cmdline;
  // 命令名原样写入，只有后续各参数经过引号和转义处理。
  cmdline << cmd;
  // 按调用者追加的顺序拼成一条命令行，参数之间用空格分隔。
  for (auto& arg : cmd_args) {
    cmdline << " " << std::quoted(arg);
  }
  // 把整条命令按 UTF-8 转成宽字符串，缓冲区保留到创建进程调用结束。
  std::wstring cmdline_w = to_wstring(cmdline.str());

  // 启动信息指定子进程标准流，进程信息接收新进程和主线程句柄。
  STARTUPINFOW si = {0};
  PROCESS_INFORMATION pi = {0};
  SECURITY_ATTRIBUTES sa = {0};

  // 管道两端初始都允许继承，再单独撤销父进程所用端的继承权。
  sa.nLength = sizeof(SECURITY_ATTRIBUTES);
  sa.bInheritHandle = TRUE;
  sa.lpSecurityDescriptor = NULL;

  // 六个端点先标为无效，未选管道的流不会占用管道句柄。
  HANDLE stdin_r = INVALID_HANDLE_VALUE, stdin_w = INVALID_HANDLE_VALUE,
         stdout_r = INVALID_HANDLE_VALUE, stdout_w = INVALID_HANDLE_VALUE,
         stderr_r = INVALID_HANDLE_VALUE, stderr_w = INVALID_HANDLE_VALUE;

  // 只为 PIPE 创建匿名管道，任一路失败都会短路后续创建。
  if ((stdin_op == PIPE && !CreatePipe(&stdin_r, &stdin_w, &sa, 0)) ||
      (stdout_op == PIPE && !CreatePipe(&stdout_r, &stdout_w, &sa, 0)) ||
      (stderr_op == PIPE && !CreatePipe(&stderr_r, &stderr_w, &sa, 0))) {
    errstr << cmd << ": CreatePipe failed: " << GetLastError();
    // 这里直接返回，若前面的流已建好管道，其句柄不会进入下方清理。
    return -1;
  }

  // The following handles will be used by the parent process and
  // must be marked as non-inheritable.
  // 禁止子进程持有父端副本，否则父端关闭后仍可能有写端阻止文件尾到达。
  if ((stdin_op == PIPE && !SetHandleInformation(stdin_w, HANDLE_FLAG_INHERIT, 0)) ||
      (stdout_op == PIPE && !SetHandleInformation(stdout_r, HANDLE_FLAG_INHERIT, 0)) ||
      (stderr_op == PIPE && !SetHandleInformation(stderr_r, HANDLE_FLAG_INHERIT, 0))) {
    errstr << cmd << ": SetHandleInformation failed: "
           << GetLastError();
    // 修改继承标志失败时还没有运行库描述符，收尾只需处理原生端点。
    goto fail;
  }

  si.cb = sizeof(STARTUPINFO);
  // KEEP 沿用现有标准句柄，PIPE 取子端，CLOSE 则留下无效句柄。
  si.hStdInput = stdin_op == KEEP ? GetStdHandle(STD_INPUT_HANDLE) : stdin_r;
  si.hStdOutput = stdout_op == KEEP ? GetStdHandle(STD_OUTPUT_HANDLE) : stdout_w;
  si.hStdError = stderr_op == KEEP ? GetStdHandle(STD_ERROR_HANDLE) : stderr_w;
  // 显式启用上面指定的三路句柄。
  si.dwFlags |= STARTF_USESTDHANDLES;

  // 把父端包装成运行库描述符，转换成功的端点随描述符关闭。
  stdin_pipe_out_fd = stdin_op == PIPE ? _open_osfhandle((intptr_t)stdin_w, 0) : -1;
  stdout_pipe_in_fd = stdout_op == PIPE ? _open_osfhandle((intptr_t)stdout_r, _O_RDONLY) : - 1;
  stderr_pipe_in_fd = stderr_op == PIPE ? _open_osfhandle((intptr_t)stderr_r, _O_RDONLY) : -1;

  // 只检查要求建管道的流，其他流的负一是预期值。
  if (stdin_op == PIPE && stdin_pipe_out_fd == -1 ||
      stdout_op == PIPE && stdout_pipe_in_fd == -1 ||
      stderr_op == PIPE && stderr_pipe_in_fd == -1) {
    errstr << cmd << ": _open_osfhandle failed: " << GetLastError();
    // 部分转换成功时尚未清除对应原生句柄，失败路径可能重复关闭同一端点。
    goto fail;
  }

  // We've transfered ownership from those handles.
  // 全部转换成功后撤销原生槽位的所有权，后续只通过描述符释放父端。
  stdin_w = stdout_r = stderr_r = INVALID_HANDLE_VALUE;

  // 从命令行确定程序，允许继承可继承句柄，并沿用父进程的环境和工作目录。
  if (!CreateProcessW(
      NULL, const_cast<wchar_t*>(cmdline_w.c_str()),
      NULL, NULL, /* No special security attributes */
      1, /* Inherit handles marked as inheritable */
      0, /* No special flags */
      NULL, /* Use the same environment variables */
      NULL, /* use the same cwd */
      &si, &pi)) {
    errstr << cmd << ": CreateProcess failed: " << GetLastError();
    // 创建失败时回收父端描述符以及尚未交给子进程的管道端点。
    goto fail;
  }

  // 保留进程句柄供等待和终止使用，进程号则用于判断是否已启动。
  proc_handle = pi.hProcess;
  pid = GetProcessId(proc_handle);
  // 此时进程已创建，取号失败跳转的清理段只处理管道，未回收进程和线程句柄。
  if (!pid) {
    errstr << cmd << ": Could not get child process id.";
    goto fail;
  }

  // The following are used by the subprocess.
  // 子进程已继承所需端点，父进程不再保留这些端点的副本。
  CloseHandle(stdin_r);
  CloseHandle(stdout_w);
  CloseHandle(stderr_w);
  // 无需单独等待主线程，释放线程句柄后即向调用方报告启动成功。
  CloseHandle(pi.hThread);
  return 0;

fail:
  // fd copies
  // 先释放已包装的父端描述符，未使用的槽位会被跳过。
  close(stdin_pipe_out_fd);
  close(stdout_pipe_in_fd);
  close(stderr_pipe_in_fd);

  // the original handles
  // 再逐个尝试关闭仍有原生句柄值的管道端点。
  close_h(stdin_r);
  close_h(stdin_w);
  close_h(stdout_r);
  close_h(stdout_w);
  close_h(stderr_r);
  close_h(stderr_w);

  // We may consider mapping some of the Windows errors.
  // 启动错误统一返回负一，具体失败阶段由 err 提供。
  return -1;
}

// Windows 在创建进程时载入程序，无需另走子进程执行入口。
void SubProcess::exec() {
}

// 成功启动后才按超时配置决定是否附加等待线程。
int SubProcessTimed::spawn() {
  if (auto ret = SubProcess::spawn(); ret < 0) {
    // 启动失败直接透传，避免在线程中等待无效句柄。
    return ret;
  }

  // 非正超时不创建线程，随后由基类无限等待。
  if (timeout > 0) {
    // 线程借用当前对象的成员，定时版 join 必须先等线程结束再释放句柄。
    waiter = std::thread([&](){
      // 配置按秒计，传给系统的等待时长按毫秒计。
      DWORD wait_status = WaitForSingleObject(proc_handle, timeout * 1000);
      // 等待失败触发断言，只有明确超时才走终止分支。
      ceph_assert(wait_status != WAIT_FAILED);
      if (wait_status == WAIT_TIMEOUT) {
        // 128 + sigkill is just the return code, which is expected by
        // the unit tests and possibly by other code. We can't pick a
        // termination signal unless we use window events.
        // 用约定退出码请求终止，实际退出仍由基类等待确认。
        ceph_assert(TerminateProcess(proc_handle, 128 + sigkill));
        // 共享标志不参与 join 的返回值计算。
        timedout = 1;
      }
    });
  }
  return 0;
}

// 先收回可能仍在访问进程句柄的等待线程，再执行普通回收。
int SubProcessTimed::join() {
  ceph_assert(is_spawned());

  // 有定时线程时，基类关闭管道的动作也会推迟到该线程结束之后。
  if (waiter.joinable()) {
    waiter.join();
  }

  // 即使超时也从进程取得退出码，不单独返回超时错误。
  return SubProcess::join();;
}

// 定时逻辑由父进程的等待线程承担，此入口没有额外动作。
void SubProcessTimed::exec() {
}
