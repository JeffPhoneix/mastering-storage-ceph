#include "SubProcess.h"

#if defined(__FreeBSD__) || defined(__APPLE__)
#include <sys/types.h>
#include <signal.h>
#endif
#ifdef __linux__
#include <sys/syscall.h>
#endif
#include <stdarg.h>
#include <fcntl.h>
#include <unistd.h>
#include <iostream>

#include "common/errno.h"
#include "include/ceph_assert.h"
#include "include/compat.h"

// 复制命令与标准流策略，尚未持有进程或管道端点。
SubProcess::SubProcess(const char *cmd_, std_fd_op stdin_op_, std_fd_op stdout_op_, std_fd_op stderr_op_) :
  cmd(cmd_),
  cmd_args(),
  stdin_op(stdin_op_),
  stdout_op(stdout_op_),
  stderr_op(stderr_op_),
  stdin_pipe_out_fd(-1),
  stdout_pipe_in_fd(-1),
  stderr_pipe_in_fd(-1),
  pid(-1),
  errstr() {
}

// 析构只核验回收状态，不能代替调用方等待子进程。
SubProcess::~SubProcess() {
  ceph_assert(!is_spawned());
  // 三个父侧端点都必须已关闭，未启用的端点保持负一。
  ceph_assert(stdin_pipe_out_fd == -1);
  ceph_assert(stdout_pipe_in_fd == -1);
  ceph_assert(stderr_pipe_in_fd == -1);
}

// 启动前按顺序收集以空指针结尾的可变参数。
void SubProcess::add_cmd_args(const char *arg, ...) {
  ceph_assert(!is_spawned());

  va_list ap;
  va_start(ap, arg);
  const char *p = arg;
  // 首个参数必须有效，每次复制后才检查下一项是否为终止指针。
  do {
    add_cmd_arg(p);
    p = va_arg(ap, const char*);
  } while (p != NULL);
  va_end(ap);
}

// 单个参数按字符串复制，调用者无需保留原存储。
void SubProcess::add_cmd_arg(const char *arg) {
  // 禁止在子进程尚未回收时改写参数表。
  ceph_assert(!is_spawned());

  cmd_args.push_back(arg);
}

// 返回供父进程写入的端点，要求已启动且输入配置为管道。
int SubProcess::get_stdin() const {
  ceph_assert(is_spawned());
  ceph_assert(stdin_op == PIPE);

  return stdin_pipe_out_fd;
}

// 子侧标准输出接管道写端，父侧取对应读端。
int SubProcess::get_stdout() const {
  ceph_assert(is_spawned());
  ceph_assert(stdout_op == PIPE);

  return stdout_pipe_in_fd;
}

// 错误流单独检查管道策略，不能用普通输出的配置代替。
int SubProcess::get_stderr() const {
  ceph_assert(is_spawned());
  ceph_assert(stderr_op == PIPE);

  return stderr_pipe_in_fd;
}

// 统一回收可能仅创建了一部分的管道端点。
void SubProcess::close(int &fd) {
  // 负一表示没有待关闭的端点，允许重复清理。
  if (fd == -1)
    return;

  ::close(fd);
  // 清除原编号，避免下次清理误关复用该编号的文件。
  fd = -1;
}

// 在等待退出前可主动结束对子进程的输入。
void SubProcess::close_stdin() {
  ceph_assert(is_spawned());
  ceph_assert(stdin_op == PIPE);

  // 关闭父侧写端，让依赖输入结束的程序继续。
  close(stdin_pipe_out_fd);
}

// 显式关闭输出读端后，等待阶段会跳过该端点。
void SubProcess::close_stdout() {
  ceph_assert(is_spawned());
  ceph_assert(stdout_op == PIPE);

  close(stdout_pipe_in_fd);
}

// 单独释放错误读端，不改变普通输出的读取状态。
void SubProcess::close_stderr() {
  ceph_assert(is_spawned());
  ceph_assert(stderr_op == PIPE);

  close(stderr_pipe_in_fd);
}

// 向直接子进程发信号，定时模式下接收者可能是监督进程。
void SubProcess::kill(int signo) const {
  ceph_assert(is_spawned());

  // 这里只核验发送结果，进程退出由等待路径确认。
  int ret = ::kill(pid, signo);
  ceph_assert(ret == 0);
}

// 返回错误流当前内容的副本，不读取子进程管道。
const std::string SubProcess::err() const {
  return errstr.str();
}

// 让分叉后执行新程序前的流输出直接写到重定向后的描述符。
class fd_buf : public std::streambuf {
  // 仅借用标准描述符，关闭由子进程统一安排。
  int fd;
public:
  // 将流缓冲绑定到指定输出端。
  fd_buf (int fd) : fd(fd)
  {}
protected:
  // 单字符写入必须完整写出一字节才报告成功。
  int_type overflow (int_type c) override {
    // 文件尾标记不能当作普通字符写出。
    if (c == EOF) return EOF;
    char buf = c;
    // 短写或出错都向流报告失败。
    if (write (fd, &buf, 1) != 1) {
      return EOF;
    }
    return c;
  }
  // 批量写入直接返回系统调用结果，短写不在此重试。
  std::streamsize xsputn (const char* s, std::streamsize count) override {
    return write(fd, s, count);
  }
};

// 按标准流策略建管道，再由父子双方各自保留所需端点。
int SubProcess::spawn() {
  // 上一轮必须已经回收，避免覆盖仍需等待的进程号和端点。
  ceph_assert(!is_spawned());
  ceph_assert(stdin_pipe_out_fd == -1);
  ceph_assert(stdout_pipe_in_fd == -1);
  ceph_assert(stderr_pipe_in_fd == -1);

  // 管道下标零为读端，一为写端，方向相对于管道本身。
  enum { IN = 0, OUT = 1 };

  int ipipe[2], opipe[2], epipe[2];

  // 全部预置为无效值，使建管道中途失败也能共用清理路径。
  ipipe[0] = ipipe[1] = opipe[0] = opipe[1] = epipe[0] = epipe[1] = -1;

  int ret = 0;

  // 只为选择管道的流创建端点，任一失败即停止后续创建。
  if ((stdin_op == PIPE  && pipe_cloexec(ipipe, 0) == -1) ||
      (stdout_op == PIPE && pipe_cloexec(opipe, 0) == -1) ||
      (stderr_op == PIPE && pipe_cloexec(epipe, 0) == -1)) {
    // 先保存负错误码，后面的清理可能改变系统错误号。
    ret = -errno;
    errstr << "pipe failed: " << cpp_strerror(errno);
    goto fail;
  }

  // 分叉后双方各持有一份描述符，须分别关闭多余端点。
  pid = fork();

  // 父侧保留一个输入写端及两个输出读端，关闭对应的子侧副本。
  if (pid > 0) { // Parent
    stdin_pipe_out_fd = ipipe[OUT]; close(ipipe[IN ]);
    stdout_pipe_in_fd = opipe[IN ]; close(opipe[OUT]);
    stderr_pipe_in_fd = epipe[IN ]; close(epipe[OUT]);
    // 此时尚未得知子侧能否成功替换进程映像。
    return 0;
  }

  // 子侧先关掉父侧专用端点，避免多余引用延迟文件尾。
  if (pid == 0) { // Child
    close(ipipe[OUT]);
    close(opipe[IN ]);
    close(epipe[IN ]);

    // 仅在输入管道存在时改接标准输入。
    if (ipipe[IN] >= 0) {
      // 若读端已占标准输入编号，只需清除执行时关闭标志。
      if (ipipe[IN] == STDIN_FILENO) {
        ::fcntl(STDIN_FILENO, F_SETFD, 0); /* clear FD_CLOEXEC */
      } else {
        // 将读端复制到标准输入后关闭原编号。
        ::dup2(ipipe[IN], STDIN_FILENO);
        ::close(ipipe[IN]);
      }
    }
    // 输出管道把子侧写端接到标准输出。
    if (opipe[OUT] >= 0) {
      // 编号已相同就保留该端点跨越程序替换。
      if (opipe[OUT] == STDOUT_FILENO) {
        ::fcntl(STDOUT_FILENO, F_SETFD, 0); /* clear FD_CLOEXEC */
      } else {
        // 重定向后去掉多余写端引用。
        ::dup2(opipe[OUT], STDOUT_FILENO);
        ::close(opipe[OUT]);
        // 同步替换执行前使用的标准输出流缓冲。
        static fd_buf buf(STDOUT_FILENO);
        std::cout.rdbuf(&buf);
      }
    }
    // 独立布置错误管道，使执行失败消息也能被父进程读取。
    if (epipe[OUT] >= 0) {
      // 标准错误编号已匹配时不再复制和关闭原端点。
      if (epipe[OUT] == STDERR_FILENO) {
        ::fcntl(STDERR_FILENO, F_SETFD, 0); /* clear FD_CLOEXEC */
      } else {
        // 重定向后以新编号承接错误流写入。
        ::dup2(epipe[OUT], STDERR_FILENO);
        ::close(epipe[OUT]);
        static fd_buf buf(STDERR_FILENO);
        std::cerr.rdbuf(&buf);
      }
    }

    // 查询逐个关闭描述符时的扫描范围，查询失败使用固定上界。
    int maxfd = sysconf(_SC_OPEN_MAX);
    if (maxfd == -1)
      maxfd = 16384;

#if defined(__linux__) && defined(SYS_close_range)
    if (::syscall(SYS_close_range, STDERR_FILENO + 1, ~0U, 0) == 0)
      maxfd = STDERR_FILENO;
#endif

    // 若批量关闭成功则仅检查标准流，否则逐个清理继承来的描述符。
    for (int fd = 0; fd <= maxfd; fd++) {
      // 输入选择保留或管道时都应跨越程序替换。
      if (fd == STDIN_FILENO && stdin_op != CLOSE)
	continue;
      // 输出和错误分别按自己的策略决定是否跳过关闭。
      if (fd == STDOUT_FILENO && stdout_op != CLOSE)
	continue;
      if (fd == STDERR_FILENO && stderr_op != CLOSE)
	continue;
      // 其余继承来的描述符不交给目标程序。
      ::close(fd);
    }

    // 虚调用允许定时子类在执行前建立监督进程。
    exec();
    ceph_abort(); // Never reached
  }

  // 分叉失败没有子进程可等，记录错误后回收全部管道。
  ret = -errno;
  errstr << "fork failed: " << cpp_strerror(errno);

fail:
  // 管道创建和分叉失败共用此处，未创建的端点会被跳过。
  close(ipipe[0]);
  close(ipipe[1]);
  close(opipe[0]);
  close(opipe[1]);
  close(epipe[0]);
  close(epipe[1]);

  return ret;
}

// 子进程将保存的命令和参数组织成执行接口需要的指针数组。
void SubProcess::exec() {
  ceph_assert(is_child());

  std::vector<const char *> args;
  // 程序名作为第零项，后续指针借用各参数字符串。
  args.push_back(cmd.c_str());
  // 按追加次序保留参数边界，无需重新解析命令行。
  for (std::vector<std::string>::iterator i = cmd_args.begin();
       i != cmd_args.end();
       i++) {
    args.push_back(i->c_str());
  }
  // 用空指针标出参数数组末尾。
  args.push_back(NULL);

  // 成功时当前进程映像被替换，只有失败才返回。
  int ret = execvp(cmd.c_str(), (char * const *)&args[0]);
  ceph_assert(ret == -1);

  std::cerr << cmd << ": exec failed: " << cpp_strerror(errno) << "\n";
  // 直接以失败状态退出，避免执行继承自父进程的退出回调。
  _exit(EXIT_FAILURE);
}

// 父进程关闭管道并把等待状态转换成调用方可用的退出码。
int SubProcess::join() {
  ceph_assert(is_spawned());

  // 先结束输入并放弃未读输出，调用者应在此之前取走所需数据。
  close(stdin_pipe_out_fd);
  close(stdout_pipe_in_fd);
  close(stderr_pipe_in_fd);

  int status;

  // 只允许等待因信号中断而重试，其他错误触发断言。
  while (waitpid(pid, &status, 0) == -1)
    ceph_assert(errno == EINTR);

  // 子进程已回收，清除旧进程号以免再次等待。
  pid = -1;

  // 正常结束直接返回退出码，非零值还记入错误说明。
  if (WIFEXITED(status)) {
    if (WEXITSTATUS(status) != EXIT_SUCCESS)
      errstr << cmd << ": exit status: " << WEXITSTATUS(status);
    return WEXITSTATUS(status);
  }
  // 信号终止按一百二十八加信号编号映射为非零结果。
  if (WIFSIGNALED(status)) {
    errstr << cmd << ": got signal: " << WTERMSIG(status);
    return 128 + WTERMSIG(status);
  }
  // 无法识别的等待状态统一作为失败返回。
  errstr << cmd << ": waitpid: unknown status returned\n";
  return EXIT_FAILURE;
}

// 复用基础管道策略，另存监督时限和到期信号。
SubProcessTimed::SubProcessTimed(const char *cmd, std_fd_op stdin_op,
				 std_fd_op stdout_op, std_fd_op stderr_op,
				 int timeout_, int sigkill_) :
  SubProcess(cmd, stdin_op, stdout_op, stderr_op),
  timeout(timeout_),
  sigkill(sigkill_) {
}

// 此标记位于分叉后的进程地址空间，父进程不据此判断结果。
static bool timedout = false; // only used after fork
// 异步处理函数只置位，进程组信号由同步等待分支发送。
void timeout_sighandler(int sig) {
  timedout = true;
}
// 为子进程状态变化安装空处理函数，具体状态由监督循环读取。
static void dummy_sighandler(int sig) {}

// 在第一层子进程内选择直接执行或监督另一个进程。
void SubProcessTimed::exec() {
  ceph_assert(is_child());

  // 非正时限直接替换当前进程，不再创建监督层。
  if (timeout <= 0) {
    SubProcess::exec();
    ceph_abort(); // Never reached
  }

  sigset_t mask, oldmask;
  int pid;

  // Restore default action for SIGTERM in case the parent process decided
  // to ignore it.
  // 恢复终止信号默认处置，安装失败则以失败状态退出。
  if (signal(SIGTERM, SIG_DFL) == SIG_ERR) {
    std::cerr << cmd << ": signal failed: " << cpp_strerror(errno) << "\n";
    goto fail_exit;
  }
  // Because SIGCHLD is ignored by default, setup dummy handler for it,
  // so we can mask it.
  // 设置子进程通知的处置方式，供后续同步等待。
  if (signal(SIGCHLD, dummy_sighandler) == SIG_ERR) {
    std::cerr << cmd << ": signal failed: " << cpp_strerror(errno) << "\n";
    goto fail_exit;
  }
  // Setup timeout handler.
  // 闹钟处理函数安装失败时不继续启动目标。
  if (signal(SIGALRM, timeout_sighandler) == SIG_ERR) {
    std::cerr << cmd << ": signal failed: " << cpp_strerror(errno) << "\n";
    goto fail_exit;
  }
  // Block interesting signals.
  // 监督进程准备同步接收中断、终止、子进程变化和到期信号。
  sigemptyset(&mask);
  sigaddset(&mask, SIGINT);
  sigaddset(&mask, SIGTERM);
  sigaddset(&mask, SIGCHLD);
  sigaddset(&mask, SIGALRM);
  // 分叉前设置信号掩码，保存旧值供真正执行命令的一侧恢复。
  if (sigprocmask(SIG_SETMASK, &mask, &oldmask) == -1) {
    std::cerr << cmd << ": sigprocmask failed: " << cpp_strerror(errno) << "\n";
    goto fail_exit;
  }

  // 局部进程号指向目标程序，外层父进程仍只等待监督者。
  pid = fork();

  // 第二次分叉失败经监督进程退出码传回。
  if (pid == -1) {
    std::cerr << cmd << ": fork failed: " << cpp_strerror(errno) << "\n";
    goto fail_exit;
  }

  // 目标侧恢复原信号掩码，避免沿用监督者的阻塞集合。
  if (pid == 0) { // Child
    // Restore old sigmask.
    if (sigprocmask(SIG_SETMASK, &oldmask, NULL) == -1) {
      std::cerr << cmd << ": sigprocmask failed: " << cpp_strerror(errno) << "\n";
      goto fail_exit;
    }
    // 尝试以目标进程号建立独立进程组，供超时路径整组发信号。
    (void)setpgid(0, 0); // Become process group leader.
    // 直接进入基类执行路径，避免再次建立监督层。
    SubProcess::exec();
    ceph_abort(); // Never reached
  }

  // Parent
  // 监督侧按秒设置一次闹钟。
  (void)alarm(timeout);

  // 每轮同步取一个信号，转发后仍要等待目标退出。
  for (;;) {
    int signo;
    // 此处仅按负一判断等待失败。
    if (sigwait(&mask, &signo) == -1) {
      std::cerr << cmd << ": sigwait failed: " << cpp_strerror(errno) << "\n";
      goto fail_exit;
    }
    switch (signo) {
    // 收到子进程状态变化后尝试非阻塞回收目标。
    case SIGCHLD:
      int status;
      // 这里只排除负一，若非阻塞等待返回零，后续判断没有有效的退出状态。
      if (waitpid(pid, &status, WNOHANG) == -1) {
	std::cerr << cmd << ": waitpid failed: " << cpp_strerror(errno) << "\n";
	goto fail_exit;
      }
      // 正常退出码由监督者原样转交给外层父进程。
      if (WIFEXITED(status))
	_exit(WEXITSTATUS(status));
      // 信号终止转成退出码后再由外层等待取得。
      if (WIFSIGNALED(status))
	_exit(128 + WTERMSIG(status));
      std::cerr << cmd << ": unknown status returned\n";
      goto fail_exit;
    // 外部中断和终止都只转发给目标进程本身。
    case SIGINT:
    case SIGTERM:
      // Pass SIGINT and SIGTERM, which are usually used to terminate
      // a process, to the child.
      // 转发失败进入公共失败出口，成功后继续监督。
      if (::kill(pid, signo) == -1) {
	std::cerr << cmd << ": kill failed: " << cpp_strerror(errno) << "\n";
	goto fail_exit;
      }
      continue;
    // 到期时改向整个目标进程组发送配置的信号。
    case SIGALRM:
      std::cerr << cmd << ": timed out (" << timeout << " sec)\n";
      // 发送成功仍需等待子进程通知，未在这里直接返回超时码。
      if (::killpg(pid, sigkill) == -1) {
	std::cerr << cmd << ": kill failed: " << cpp_strerror(errno) << "\n";
	goto fail_exit;
      }
      continue;
    // 意料外的信号也使监督者以失败结束。
    default:
      std::cerr << cmd << ": sigwait: invalid signal: " << signo << "\n";
      goto fail_exit;
    }
  }

fail_exit:
  // 监督设置或运行失败时直接退出，此出口没有额外的目标回收步骤。
  _exit(EXIT_FAILURE);
}
