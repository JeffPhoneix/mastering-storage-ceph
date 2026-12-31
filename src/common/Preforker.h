// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_COMMON_PREFORKER_H
#define CEPH_COMMON_PREFORKER_H

#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sstream>

#include "common/errno.h"
#include "common/safe_io.h"
#include "include/ceph_assert.h"
#include "include/compat.h"
#include "include/sock_compat.h"

/**
 * pre-fork fork/daemonize helper class
 *
 * Hide the details of letting a process fork early, do a bunch of
 * initialization work that may spam stdout or exit with an error, and
 * then daemonize.  The exit() method will either exit directly (if we
 * haven't forked) or pass a message to the parent with the error if
 * we have.
 */
// 让父进程等待子进程完成启动决策，子进程可继续后台运行或退出。
class Preforker {
  // 成功分叉后父侧保存子进程号，子侧为零。
  pid_t childpid;
  // 在调用 fork 前置位，仅凭此位不能判定分叉成功。
  bool forked;
  // 下标零供父侧读启动结果，下标一供子侧写本机整数。
  int fd[2];  // parent's, child's

public:
  // 初始状态允许直接退出，无需通知父进程。
  Preforker()
    : childpid(0),
      forked(false)
  {}

  // 成功后双方均返回零，调用者再依据进程号分流。
  int prefork(std::string &err) {
    // 同一实例只允许一次进入已分叉状态。
    ceph_assert(!forked);
    std::ostringstream oss;
    // 分叉前创建本地通信对，使双方继承同一组端点。
    int r = socketpair_cloexec(AF_UNIX, SOCK_STREAM, 0, fd);
    // 建立通道失败时保留原错误号并返回错误文本。
    if (r < 0) {
      int e = errno;
      oss << "[" << getpid() << "]: unable to create socketpair: " << cpp_strerror(e);
      err = oss.str();
      return (errno = e, -1);
    }

    struct sigaction sa;
    // 分叉前忽略挂断信号，使子进程继承该处置。
    sa.sa_handler = SIG_IGN;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    // 设置信号失败时尚未分叉，此分支未关闭已建端点。
    if (sigaction(SIGHUP, &sa, nullptr) != 0) {
      int e = errno;
      oss << "[" << getpid() << "]: unable to ignore SIGHUP: " << cpp_strerror(e);
      err = oss.str();
      return (errno = e, -1);
    }

    // 先标记已进入分叉流程，后面的失败路径不会回滚该位。
    forked = true;

    // 返回值同时标识父子角色和创建失败。
    childpid = fork();
    // 失败时调用方应先处理负返回值，不能继续按父子角色分流。
    if (childpid < 0) {
      int e = errno;
      oss << "[" << getpid() << "]: unable to fork: " << cpp_strerror(e);
      err = oss.str();
      return (errno = e, -1);
    }
    // 各自关闭对侧端点，避免本进程还持有对方的通信端。
    if (is_child()) {
      ::close(fd[0]);
    } else {
      ::close(fd[1]);
    }
    return 0;
  }

  // 供子侧取得通知端，未分叉时以零作占位值。
  int get_signal_fd() const {
    return forked ? fd[1] : 0;
  }

  // 初始进程号也是零，未分叉时退出路径也会进入此分支。
  bool is_child() {
    return childpid == 0;
  }

  // 成功分叉后只有父侧拿到非零子进程号。
  bool is_parent() {
    return childpid != 0;
  }

  // 父侧先读启动消息，普通退出还要回收子进程。
  int parent_wait(std::string &err_msg) {
    ceph_assert(forked);

    int r = -1;
    std::ostringstream oss;
    // 必须收齐一个本机整数才能识别后台运行标记。
    int err = safe_read_exact(fd[0], &r, sizeof(r));
    // 收到负一后父侧关闭标准描述符并返回，不等待后台进程退出。
    if (err == 0 && r == -1) {
      // daemonize
      ::close(0);
      ::close(1);
      ::close(2);
    // 未读满时返回负的 EDOM，其他读错误也不会把初始值负一当成后台标记。
    } else if (err) {
      oss << "[" << getpid() << "]: " << cpp_strerror(err);
    } else {
      // wait for child to exit
      int status;
      // 其他消息只提示子进程将退出，最终结果由等待状态决定。
      err = waitpid(childpid, &status, 0);
      // 等待调用失败保留其负返回值。
      if (err < 0) {
        oss << "[" << getpid() << "]" << " waitpid error: " << cpp_strerror(err);
      // 信号终止时记录原因，返回值仍是等待得到的进程号。
      } else if (WIFSIGNALED(status)) {
        oss << "[" << getpid() << "]" << " exited with a signal";
      // 其他异常状态也不读取正常退出码。
      } else if (!WIFEXITED(status)) {
        oss << "[" << getpid() << "]" << " did not exit normally";
      } else {
        // 正常退出才提取退出码，非零时附带错误说明。
        err = WEXITSTATUS(status);
        if (err != 0)
         oss << "[" << getpid() << "]" << " returned exit_status " << cpp_strerror(err);
      }
    }
    err_msg = oss.str();
    return err;
  }

  // 子进程发送退出意图，返回给调用者的仍是原始状态值。
  int signal_exit(int r) {
    // 未分叉时跳过尚未初始化的通信端。
    if (forked) {
      /* If we get an error here, it's too late to do anything reasonable about it. */
      // 通知写入失败也不改变本地退出流程。
      [[maybe_unused]] auto n = safe_write(fd[1], &r, sizeof(r));
    }
    return r;
  }
  // 先尝试通知父侧，再以指定状态终止当前进程。
  [[noreturn]] void exit(int r) {
    // 父侧不会向已经关闭的子端写入消息。
    if (is_child())
        signal_exit(r);
    ::exit(r);
  }

  // 子侧用一次负一通知让父侧结束等待，自己继续运行。
  void daemonize() {
    ceph_assert(forked);
    static int r = -1;
    // 直接写入后未核验是否写满，静态标记随后也会改变。
    int r2 = ::write(fd[1], &r, sizeof(r));
    r += r2;  // make the compiler shut up about the unused return code from ::write(2).
  }
  
};

#endif
