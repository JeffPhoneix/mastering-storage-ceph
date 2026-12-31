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

#include "signal_handler.h"

#include <sys/utsname.h>

#include "include/compat.h"
#include "pthread.h"

#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/BackTrace.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "common/version.h"

#include "include/uuid.h"
#include "global/pidfile.h"
#include "log/Log.h"

#include <poll.h>
#include <signal.h>
#include <sstream>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/types.h>
#include "common/errno.h"
#if defined(_AIX)
extern char *sys_siglist[]; 
#endif 

#define dout_context g_ceph_context

using std::ostringstream;
using std::string;

using ceph::BackTrace;
using ceph::JSONFormatter;

// 把直接处理函数交给系统，区别于后面由普通线程执行的异步回调。
void install_sighandler(int signum, signal_handler_t handler, int flags)
{
  int ret;
  struct sigaction oldact;
  struct sigaction act;
  // 先清空动作结构，避免未设置的字段携带旧值。
  memset(&act, 0, sizeof(act));

  act.sa_handler = handler;
  // 不额外屏蔽其他信号，同号能否重入取决于传入标志。
  sigemptyset(&act.sa_mask);
  act.sa_flags = flags;

  // 替换指定信号的处置，旧动作只保存在局部变量中。
  ret = sigaction(signum, &act, &oldact);
  // 安装失败时无法按预期处理后续信号，紧急输出后退出。
  if (ret != 0) {
    char buf[1024];
#if defined(__sun)
    char message[SIG2STR_MAX];
    sig2str(signum,message);
    snprintf(buf, sizeof(buf), "install_sighandler: sigaction returned "
	    "%d when trying to install a signal handler for %s\n",
	     ret, message);
#else
    snprintf(buf, sizeof(buf), "install_sighandler: sigaction returned "
	    "%d when trying to install a signal handler for %s\n",
	     ret, sig_str(signum));
#endif
    dout_emergency(buf);
    exit(1);
  }
}

// 在分发线程中请求服务线程重开日志，服务线程不存在时请求被忽略。
void sighup_handler(int signum)
{
  // 服务线程被唤醒后才实际重开文件，多次请求可合并为一次。
  g_ceph_context->reopen_logs();
}

// 恢复默认处置并重新触发原信号，让系统决定终止方式。
static void reraise_fatal(int signum)
{
  // Use default handler to dump core
  signal(signum, SIG_DFL);
  // 先恢复默认动作才能避免再次进入同一处理函数。
  int ret = raise(signum);

  // Normally, we won't get here. If we do, something is very weird.
  char buf[1024];
  if (ret) {
    snprintf(buf, sizeof(buf), "reraise_fatal: failed to re-raise "
	    "signal %d\n", signum);
    dout_emergency(buf);
  }
  else {
    snprintf(buf, sizeof(buf), "reraise_fatal: default handler for "
	    "signal %d didn't terminate the process?\n", signum);
    dout_emergency(buf);
  }
  // not exit(): runs atexit handlers; not abort(): re-enters this handler
  // 重新触发后若仍能继续执行，直接退出以免递归或运行退出回调。
  _exit(1);
}


// /etc/os-release looks like
//
//   NAME=Fedora
//   VERSION="28 (Server Edition)"
//   ID=fedora
//   VERSION_ID=28
//
// or
//
//   NAME="Ubuntu"
//   VERSION="16.04.3 LTS (Xenial Xerus)"
//   ID=ubuntu
//   ID_LIKE=debian
//
// get_from_os_release("FOO=bar\nTHIS=\"that\"\n", "FOO=", ...) will
// write "bar\0" to out buffer, which is assumed to be as large as the input
// file.
static int parse_from_os_release(
  const char *file, const char *key,
  char *out)
{
  const char *p = strstr(file, key);
  if (!p) {
    return -1;
  }
  const char *start = p + strlen(key);
  const char *end = strchr(start, '\n');
  if (!end) {
    return -1;
  }
  if (*start == '"' && *(end - 1) == '"') {
    ++start;
    --end;
  }
  if (start >= end) {
    return -1;
  }
  memcpy(out, start, end - start);
  out[end - start] = 0;
  return 0;
}


void generate_crash_dump(char *base,
			 const BackTrace& bt,
			 std::map<std::string,std::string> *extra)
{
  if (g_ceph_context &&
      g_ceph_context->_conf->crash_dir.size()) {

    // -- crash dump --
    // id
    ostringstream idss;
    utime_t now = ceph_clock_now();
    now.gmtime(idss);
    uuid_d uuid;
    uuid.generate_random();
    idss << "_" << uuid;
    string id = idss.str();
    std::replace(id.begin(), id.end(), ' ', '_');

    snprintf(base, PATH_MAX, "%s/%s",
	     g_ceph_context->_conf->crash_dir.c_str(),
	     id.c_str());
    int r = ::mkdir(base, 0700);
    if (r >= 0) {
      char fn[PATH_MAX*2];
      snprintf(fn, sizeof(fn)-1, "%s/meta", base);
      int fd = ::open(fn, O_CREAT|O_WRONLY|O_CLOEXEC, 0600);
      if (fd >= 0) {
	JSONFormatter jf(true);
	jf.open_object_section("crash");
	jf.dump_string("crash_id", id);
	now.gmtime(jf.dump_stream("timestamp"));
	jf.dump_string("process_name", g_process_name);
	jf.dump_string("entity_name", g_ceph_context->_conf->name.to_str());
	jf.dump_string("ceph_version", ceph_version_to_str());

	struct utsname u;
	r = uname(&u);
	if (r >= 0) {
	  jf.dump_string("utsname_hostname", u.nodename);
	  jf.dump_string("utsname_sysname", u.sysname);
	  jf.dump_string("utsname_release", u.release);
	  jf.dump_string("utsname_version", u.version);
	  jf.dump_string("utsname_machine", u.machine);
	}
#if defined(__linux__)
	// os-release
	int in = ::open("/etc/os-release", O_RDONLY|O_CLOEXEC);
	if (in >= 0) {
	  char buf[4096];
	  r = safe_read(in, buf, sizeof(buf)-1);
	  if (r >= 0) {
	    buf[r] = 0;
	    char v[4096];
	    if (parse_from_os_release(buf, "NAME=", v) >= 0) {
	      jf.dump_string("os_name", v);
	    }
	    if (parse_from_os_release(buf, "ID=", v) >= 0) {
	      jf.dump_string("os_id", v);
	    }
	    if (parse_from_os_release(buf, "VERSION_ID=", v) >= 0) {
	      jf.dump_string("os_version_id", v);
	    }
	    if (parse_from_os_release(buf, "VERSION=", v) >= 0) {
	      jf.dump_string("os_version", v);
	    }
	  }
	  ::close(in);
	}
#endif

	// assert?
	if (g_assert_condition) {
	  jf.dump_string("assert_condition", g_assert_condition);
	}
	if (g_assert_func) {
	  jf.dump_string("assert_func", g_assert_func);
	}
	if (g_assert_file) {
	  jf.dump_string("assert_file", g_assert_file);
	}
	if (g_assert_line) {
	  jf.dump_unsigned("assert_line", g_assert_line);
	}
	if (g_assert_thread_name[0]) {
	  jf.dump_string("assert_thread_name", g_assert_thread_name);
	}
	if (g_assert_msg[0]) {
	  jf.dump_string("assert_msg", g_assert_msg);
	}

	// eio?
	if (g_eio) {
	  jf.dump_bool("io_error", true);
	  if (g_eio_devname[0]) {
	    jf.dump_string("io_error_devname", g_eio_devname);
	  }
	  if (g_eio_path[0]) {
	    jf.dump_string("io_error_path", g_eio_path);
	  }
	  if (g_eio_error) {
	    jf.dump_int("io_error_code", g_eio_error);
	  }
	  if (g_eio_iotype) {
	    jf.dump_int("io_error_optype", g_eio_iotype);
	  }
	  if (g_eio_offset) {
	    jf.dump_unsigned("io_error_offset", g_eio_offset);
	  }
	  if (g_eio_length) {
	    jf.dump_unsigned("io_error_length", g_eio_length);
	  }
	}

	bt.dump(&jf);

	if (extra) {
	  for (auto& i : *extra) {
	    jf.dump_string(i.first, i.second);
	  }
	}

	jf.close_section();
	ostringstream oss;
	jf.flush(oss);
	string s = oss.str();
	r = safe_write(fd, s.c_str(), s.size());
	(void)r;
	::close(fd);
      }
      snprintf(fn, sizeof(fn)-1, "%s/done", base);
      #ifdef _WIN32
      ::creat(fn, _S_IREAD);
      #else
      ::creat(fn, 0444);
      #endif
    }
  }
}

// 让首个出错线程负责终止流程，其他线程不重复执行全局清理。
static void handle_oneshot_fatal_signal(int signum)
{
  // 零表示尚未有线程取得处理权。
  constexpr static pid_t NULL_TID{0};
  static std::atomic<pid_t> handler_tid{NULL_TID};
  // 仅首个把零替换为自身线程号的调用继续，竞争失败时读回当前处理者。
  if (auto expected{NULL_TID};
      !handler_tid.compare_exchange_strong(expected, ceph_gettid())) {
    // 同线程再次出错时恢复默认动作，避免继续递归处理。
    if (expected == ceph_gettid()) {
      // The handler code may itself trigger a SIGSEGV if the heap is corrupt.
      // In that case, SIG_DFL followed by return specifies that the default
      // signal handler -- presumably dump core -- will handle it.
      signal(signum, SIG_DFL);
    } else {
      // Huh, another thread got into troubles while we are handling the fault.
      // If this is i.e. SIGSEGV handler, returning means retrying the faulty
      // instruction one more time, and thus all those extra threads will run
      // into a busy-wait basically.
    }
    // 其他线程直接返回，若再次执行故障指令仍可能重新进入。
    return;
  }

  char buf[1024];
  char pthread_name[16] = {0}; //limited by 16B include terminating null byte.
  int r = ceph_pthread_getname(pthread_name, sizeof(pthread_name));
  (void)r;
#if defined(__sun)
  char message[SIG2STR_MAX];
  sig2str(signum,message);
  snprintf(buf, sizeof(buf), "*** Caught signal (%s) **\n "
	    "in thread %llx thread_name:%s\n", message, (unsigned long long)pthread_self(),
	    pthread_name);
#else
  snprintf(buf, sizeof(buf), "*** Caught signal (%s) **\n "
	    "in thread %llx thread_name:%s\n", sig_str(signum), (unsigned long long)pthread_self(),
	    pthread_name);
#endif
  dout_emergency(buf);
  // 异常终止可能绕过退出回调，先尝试移除本进程的进程号文件。
  pidfile_remove();

  // TODO: don't use an ostringstream here. It could call malloc(), which we
  // don't want inside a signal handler.
  // Also fix the backtrace code not to allocate memory.
  ClibBackTrace bt(1);
  ostringstream oss;
  bt.print(oss);
  dout_emergency(oss.str());

  char crash_base[PATH_MAX] = { 0 };
  
  generate_crash_dump(crash_base, bt);

  // avoid recursion back into logging code if that is where
  // we got the SEGV.
  if (g_ceph_context &&
      g_ceph_context->_log &&
      !g_ceph_context->_log->is_inside_log_lock()) {
    // dump to log.  this uses the heap extensively, but we're better
    // off trying than not.
    derr << buf << std::endl;
    bt.print(*_dout);
    *_dout << " NOTE: a copy of the executable, or `objdump -rdS <executable>` "
	   << "is needed to interpret this.\n"
	   << dendl;

    g_ceph_context->_log->dump_recent();

    if (crash_base[0]) {
      char fn[PATH_MAX*2];
      snprintf(fn, sizeof(fn)-1, "%s/log", crash_base);
      g_ceph_context->_log->set_log_file(fn);
      g_ceph_context->_log->reopen_log_file();
      g_ceph_context->_log->dump_recent();
    }
  }

  // 按错误记录标志分流，不要求底层返回值恰好等于负的 EIO。
  if (g_eio) {
    // if this was an EIO crash, we don't need to trigger a core dump,
    // since the problem is hardware, or some layer beneath us.
    // 已记录设备错误时以 EIO 为退出状态，跳过正常退出回调。
    _exit(EIO);
  } else {
    // 其余致命错误恢复系统默认处置并重新触发。
    reraise_fatal(signum);
  }
}

// 给这组致命信号共用同一处理入口和线程仲裁状态。
void install_standard_sighandlers(void)
{
  // 允许处理期间再次收到同号信号，重入由处理函数自身判断。
  install_sighandler(SIGSEGV, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGABRT, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGBUS, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGILL, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGFPE, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGXCPU, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGXFSZ, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGSYS, handle_oneshot_fatal_signal, SA_NODEFER);
}



/// --- safe handler ---

#include "common/Thread.h"
#include <errno.h>

#ifdef __APPLE__
#include <libproc.h>

string get_name_by_pid(pid_t pid)
{
  char buf[PROC_PIDPATHINFO_MAXSIZE];
  int ret = proc_pidpath(pid, buf, sizeof(buf));
  if (ret == 0) {
    derr << "Fail to proc_pidpath(" << pid << ")"
	 << " error = " << cpp_strerror(ret)
	 << dendl;
    return "<unknown>";
  }
  return string(buf, ret);
}
#else
string get_name_by_pid(pid_t pid)
{
  // If the PID is 0, its means the sender is the Kernel itself
  if (pid == 0) {
    return "Kernel";
  }
  char proc_pid_path[PATH_MAX] = {0};
  snprintf(proc_pid_path, PATH_MAX, PROCPREFIX "/proc/%d/cmdline", pid);
  int fd = open(proc_pid_path, O_RDONLY);

  if (fd < 0) {
    fd = -errno;
    derr << "Fail to open '" << proc_pid_path 
         << "' error = " << cpp_strerror(fd) 
         << dendl;
    return "<unknown>";
  }
  // assuming the cmdline length does not exceed PATH_MAX. if it
  // really does, it's fine to return a truncated version.
  char buf[PATH_MAX] = {0};
  int ret = read(fd, buf, sizeof(buf));
  close(fd);
  if (ret < 0) {
    ret = -errno;
    derr << "Fail to read '" << proc_pid_path
         << "' error = " << cpp_strerror(ret)
         << dendl;
    return "<unknown>";
  }
  std::replace(buf, buf + ret, '\0', ' ');
  return string(buf, ret);
}
#endif
 
/**
 * safe async signal handler / dispatcher
 *
 * This is an async unix signal handler based on the design from
 *
 *  http://evbergen.home.xs4all.nl/unix-signals.html
 *
 * Features:
 *   - no unsafe work is done in the signal handler itself
 *   - callbacks are called from a regular thread
 *   - signals are not lost, unless multiple instances of the same signal
 *     are sent twice in quick succession.
 */
// 系统信号入口只向对应管道投递通知，业务函数由这个线程串行执行。
struct SignalHandler : public Thread {
  /// to kick the thread, for shutdown, new handlers, etc.
  // 控制管道只负责唤醒等待者，字节本身不表示业务信号编号。
  int pipefd[2];  // write to [1], read from [0]

  /// to signal shutdown
  // 关闭方置位后唤醒等待线程，线程返回时不要求排空待处理通知。
  bool stop = false;

  /// for an individual signal
  // 一个信号编号对应一个注册项，独立管道使读端能区分通知来源。
  struct safe_handler {

    // 在取得管道和绑定函数前清空字段，主动投递也可能先于首次系统信号。
    safe_handler() {
      memset(pipefd, 0, sizeof(pipefd));
      memset(&handler, 0, sizeof(handler));
      memset(&info_t, 0, sizeof(info_t));    
    }

    // 同号通知共用一份来源信息，连续投递可能覆盖前一次的内容。
    siginfo_t info_t;
    // 写端每次送入一个字节，读端非阻塞，管道不存放来源结构。
    int pipefd[2];  // write to [1], read from [0]
    // 保存由注册者提供、在分发线程执行的函数指针。
    signal_handler_t handler;
  };

  /// all handlers
  // 按信号编号直接索引，空槽不加入等待集合。
  safe_handler *handlers[32] = {nullptr};

  /// to protect the handlers array
  // 注册、摘除和回调执行共用此锁，系统信号入口写管道时不取锁。
  ceph::mutex lock = ceph::make_mutex("SignalHandler::lock");

  // 先备好控制管道再启动线程，使空注册表也能等待关闭通知。
  SignalHandler() {
    // create signal pipe
    // 管道在执行新程序时关闭，创建失败无法建立唤醒机制。
    int r = pipe_cloexec(pipefd, 0);
    ceph_assert(r == 0);
    // 只把读端设为非阻塞，业务信号唤醒时控制管道可能为空。
    r = fcntl(pipefd[0], F_SETFL, O_NONBLOCK);
    ceph_assert(r == 0);

    // create thread
    // 线程从 entry 开始构造第一轮等待集合。
    create("signal_handler");
  }

  // 析构等待线程结束，注册项的管道由逐项注销负责关闭。
  ~SignalHandler() override {
    shutdown();
  }

  // 用单字节打断当前等待，使线程重新检查停止标志或注册表。
  void signal_thread() {
    int r = write(pipefd[1], "\0", 1);
    // 要求恰好写入一个字节，失败没有重试分支。
    ceph_assert(r == 1);
  }

  // 先发出停止请求再唤醒线程，最后等待其退出。
  void shutdown() {
    stop = true;
    signal_thread();
    // 若回调正在运行，需要等它返回才能完成回收。
    join();
  }

  // thread entry point
  // 每轮按当前注册表构造等待集合，唤醒后重新查表分发。
  void *entry() override {
    while (!stop) {
      // build fd list
      // 为控制管道预留一项，其余最多容纳三十二个信号读端。
      struct pollfd fds[33];

      // 构造快照期间阻止注册和注销修改槽位。
      lock.lock();
      int num_fds = 0;
      // 无论是否已有业务回调，都先监听控制管道。
      fds[num_fds].fd = pipefd[0];
      fds[num_fds].events = POLLIN | POLLERR;
      fds[num_fds].revents = 0;
      ++num_fds;
      // 按编号扫描全部槽位，只把已注册读端紧凑放入数组。
      for (unsigned i=0; i<32; i++) {
	if (handlers[i]) {
	  fds[num_fds].fd = handlers[i]->pipefd[0];
	  fds[num_fds].events = POLLIN | POLLERR;
	  fds[num_fds].revents = 0;
	  ++num_fds;
	}
      }
      // 等待前释放锁，使其他线程可以加入或摘除注册项。
      lock.unlock();

      // wait for data on any of those pipes
      // 无限等待任一管道事件，出错时跳过分发并从下一轮重建集合。
      int r = poll(fds, num_fds, -1);
      // 关闭请求优先于本轮就绪事件，不保证已写入的通知全部执行。
      if (stop)
	break;
      if (r > 0) {
	char v;

	// consume byte from signal socket, if any.
	// 尝试消费一个控制字节，只有业务管道就绪时也不会阻塞。
	TEMP_FAILURE_RETRY(read(pipefd[0], &v, 1));

	// 等待期间槽位可能已变化，重新持锁遍历现有注册项。
	lock.lock();
	// 按编号顺序每轮每个槽最多取一个字节，剩余通知留到下一轮。
	for (unsigned signum=0; signum<32; signum++) {
	  if (handlers[signum]) {
	    // 逐个试读当前管道，不使用旧快照中的下标定位回调。
	    r = read(handlers[signum]->pipefd[0], &v, 1);
	    // 只有读到完整通知字节才调用，空管道或读取错误均跳过。
	    if (r == 1) {
	      // 来源取自共享槽位，不能把它当作与该字节一一对应的快照。
	      siginfo_t * siginfo = &handlers[signum]->info_t;
              ostringstream message;
              message << "received  signal: " << sig_str(signum);
              switch (siginfo->si_code) {
                case SI_USER:
                  message << " from " << get_name_by_pid(siginfo->si_pid);
                  // If PID is undefined, it doesn't have a meaning to be displayed
                  if (siginfo->si_pid) {
                    message << " (PID: " << siginfo->si_pid << ")";
                  } else {
                    message << " ( Could be generated by pthread_kill(), raise(), abort(), alarm() )";
                  }
                  message << " UID: " << siginfo->si_uid;
                  break;
                default:
                  /* As we have a not expected signal, let's report the structure to help debugging */
                  message << ", si_code : " << siginfo->si_code;
                  message << ", si_value (int): " << siginfo->si_value.sival_int;
                  message << ", si_value (ptr): " << siginfo->si_value.sival_ptr;
                  message << ", si_errno: " << siginfo->si_errno;
                  message << ", si_pid : " << siginfo->si_pid;
                  message << ", si_uid : " << siginfo->si_uid;
                  message << ", si_addr" << siginfo->si_addr;
                  message << ", si_status" << siginfo->si_status;
                  break;
              }
              derr << message.str() << dendl;
              // 持锁调用业务函数，注销须等待它返回，回调自身应避免重入注册或注销。
              handlers[signum]->handler(signum);
	    }
	  }
	}
	// 整轮回调结束才允许其他线程更改注册表。
	lock.unlock();
      } 
    }
    return NULL;
  }

  // 供进程内部主动触发已注册的回调，不经过系统信号处置。
  void queue_signal(int signum) {
    // If this signal handler is registered, the callback must be
    // defined.  We can do this without the lock because we will never
    // have the signal handler defined without the handlers entry also
    // being filled in.
    // 直接按编号访问，调用者须保证编号有效且注册项仍存活。
    ceph_assert(handlers[signum]);
    // 写入只表示投递通知，不更新来源信息，也不等待业务完成。
    int r = write(handlers[signum]->pipefd[1], " ", 1);
    ceph_assert(r == 1);
  }

  // 系统入口在返回前复制来源信息，避免保留内核传入的临时地址。
  void queue_signal_info(int signum, siginfo_t *siginfo, void * content) {
    // If this signal handler is registered, the callback must be
    // defined.  We can do this without the lock because we will never
    // have the signal handler defined without the handlers entry also
    // being filled in.
    ceph_assert(handlers[signum]);
    // 先更新该编号唯一的来源记录，后续同号信号仍可覆盖它。
    memcpy(&handlers[signum]->info_t, siginfo, sizeof(siginfo_t));
    // 写端没有设置非阻塞，读端来不及消费而管道已满时写入可能等待。
    int r = write(handlers[signum]->pipefd[1], " ", 1);
    ceph_assert(r == 1);
  }

  // 按编号绑定回调，布尔值决定系统是否在首次递送后重置处置。
  void register_handler(int signum, signal_handler_t handler, bool oneshot);
  // 注销时核对函数身份，摘除槽位后释放对应管道。
  void unregister_handler(int signum, signal_handler_t handler);
};

// 进程共享一个分发器，系统钩子依赖它在注册期间持续有效。
static SignalHandler *g_signal_handler = NULL;

// 在系统信号上下文转交通知，业务回调留给等待管道的线程。
static void handler_signal_hook(int signum, siginfo_t * siginfo, void * content) {
  g_signal_handler->queue_signal_info(signum, siginfo, content);
}

// 先发布可用的管道和回调，再允许系统入口向该编号投递。
void SignalHandler::register_handler(int signum, signal_handler_t handler, bool oneshot)
{
  int r;

  // 固定数组只能容纳零到三十一的下标，实际信号还须由系统接受。
  ceph_assert(signum >= 0 && signum < 32);

  // 每次注册单独分配槽位对象，生命周期延续到显式注销。
  safe_handler *h = new safe_handler;

  // 为该编号建立专用管道，失败时断言终止。
  r = pipe_cloexec(h->pipefd, 0);
  ceph_assert(r == 0);
  // 只有读端改成非阻塞，分发线程才可遍历未就绪的槽位。
  r = fcntl(h->pipefd[0], F_SETFL, O_NONBLOCK);
  ceph_assert(r == 0);

  // 先填好回调再让分发线程看见此对象。
  h->handler = handler;
  // 与分发线程构造等待集合及调用回调互斥。
  lock.lock();
  // 直接覆盖槽位，重复注册不会自动回收旧对象和管道。
  handlers[signum] = h;
  lock.unlock();

  // signal thread so that it sees our new handler
  // 解锁后唤醒分发线程，将新读端加入下一轮等待。
  signal_thread();
  
  // install our handler
  struct sigaction oldact;
  struct sigaction act;
  memset(&act, 0, sizeof(act));

  // 系统入口统一指向转发钩子，真实业务函数保存在槽位中。
  act.sa_handler = (signal_handler_t)handler_signal_hook;
  // 执行钩子时在当前线程屏蔽可屏蔽信号。
  sigfillset(&act.sa_mask);  // mask all signals in the handler
  // 请求携带来源信息，一次性模式在系统递送时重置处置，无需等业务回调执行。
  act.sa_flags = SA_SIGINFO | (oneshot ? SA_RESETHAND : 0);
  // 安装失败触发断言，此处没有回滚已发布槽位的分支。
  int ret = sigaction(signum, &act, &oldact);
  ceph_assert(ret == 0);
}

// 先停止后续系统投递，再与分发线程协调摘除并释放注册项。
void SignalHandler::unregister_handler(int signum, signal_handler_t handler)
{
  ceph_assert(signum >= 0 && signum < 32);
  // 取槽和身份校验发生在加锁前，同号注册和注销需由调用方协调。
  safe_handler *h = handlers[signum];
  ceph_assert(h);
  // 要求传回原函数，防止用其他回调的身份注销该编号。
  ceph_assert(h->handler == handler);

  // restore to default
  // 恢复默认动作而非安装前的旧动作，这一步不会等待已进入的钩子返回。
  signal(signum, SIG_DFL);

  // _then_ remove our handlers entry
  // 等正在持锁执行的回调结束后再清空槽位。
  lock.lock();
  // 后续扫描会跳过此编号，管道内尚未消费的字节不再分发。
  handlers[signum] = NULL;
  lock.unlock();

  // this will wake up select() so that worker thread sees our handler is gone
  // 摘除后关闭两端并释放对象，调用者还需避免无锁投递与回收并发。
  close(h->pipefd[0]);
  close(h->pipefd[1]);
  delete h;
}


// -------

// 创建进程级分发器，重复初始化会触发断言。
void init_async_signal_handler()
{
  ceph_assert(!g_signal_handler);
  g_signal_handler = new SignalHandler;
}

// 调用方逐项注销后再销毁分发器，析构只负责停止并等待线程。
void shutdown_async_signal_handler()
{
  ceph_assert(g_signal_handler);
  delete g_signal_handler;
  // 线程退出后清空全局入口，后续使用须重新初始化。
  g_signal_handler = NULL;
}

// 向现有槽位主动投递，例如 OSD 借此把关闭工作移到另一线程。
void queue_async_signal(int signum)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->queue_signal(signum);
}

// 选择持续注册模式，适合可多次触发的日志重开请求。
void register_async_signal_handler(int signum, signal_handler_t handler)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->register_handler(signum, handler, false);
}

// 选择一次性系统处置，OSD 用它接收中断和终止信号。
void register_async_signal_handler_oneshot(int signum, signal_handler_t handler)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->register_handler(signum, handler, true);
}

// 在分发器仍然存在时按编号和函数指针撤销注册。
void unregister_async_signal_handler(int signum, signal_handler_t handler)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->unregister_handler(signum, handler);
}



