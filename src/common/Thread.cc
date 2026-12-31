// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <signal.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>   /* For SYS_xxx definitions */
#endif

#ifdef WITH_CRIMSON
#include "crimson/os/alienstore/alien_store.h"
#endif

#include "common/Thread.h"
#include "common/code_environment.h"
#include "common/debug.h"
#include "common/signal.h"

#ifdef HAVE_SCHED
#include <sched.h>
#endif


// Linux 直接读取当前内核线程号，其他平台以负值表示不支持。
pid_t ceph_gettid(void)
{
#ifdef __linux__
  return syscall(SYS_gettid);
#else
  return -ENOSYS;
#endif
}

// 支持调度接口且编号有效时仅绑定当前线程，失败返回负的系统错误号。
static int _set_affinity(int id)
{
// 单个处理器加入掩码后请求重新调度，编号越界或无接口时直接返回零。
#ifdef HAVE_SCHED
  if (id >= 0 && id < CPU_SETSIZE) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);

    CPU_SET(id, &cpuset);

    if (sched_setaffinity(0, sizeof(cpuset), &cpuset) < 0)
      return -errno;
    /* guaranteed to take effect immediately */
    sched_yield();
  }
#endif
  return 0;
}

// 用空句柄、未知线程号和未指定处理器初始化。
Thread::Thread()
  : thread_id(0),
    pid(0),
    cpuid(-1)
{
}

// 此处不自动汇合，派生类须在自身资源失效前安排退出。
Thread::~Thread()
{
}

// 适配线程库要求的静态入口并转交派生类返回值。
void *Thread::_entry_func(void *arg) {
  // 创建时传入的是对象地址，执行期间必须保持有效。
  void *r = ((Thread*)arg)->entry_wrapper();
  return r;
}

// 在工作线程内完成依赖当前线程身份的初始化。
void *Thread::entry_wrapper()
{
  // 读取实际运行入口的系统线程号。
  int p = ceph_gettid(); // may return -ENOSYS on other platforms
  // 只缓存正值，避免把平台错误码当成线程号。
  if (p > 0)
    pid = p;
  // 已知线程号且预设处理器时才尝试绑定，失败不阻止进入业务循环。
  if (pid && cpuid >= 0)
    _set_affinity(cpuid);

  // 使用创建方预先保存的名称设置当前线程名。
  ceph_pthread_setname(thread_name.c_str());
  // 调用派生类工作入口，返回值沿线程库传给汇合方。
  return entry();
}

// 借出内部线程句柄，调用者须自行协调并发创建和回收。
const pthread_t &Thread::get_thread_id() const
{
  return thread_id;
}

// 由句柄判断是否已创建且尚未清零。
bool Thread::is_started() const
{
  return thread_id != 0;
}

// 用线程库身份判断调用者是否正运行在该线程上。
bool Thread::am_self() const
{
  return (pthread_self() == thread_id);
}

// 将信号定向发送到已记录的线程。
int Thread::kill(int signal)
{
  // 有句柄时直接保留线程库返回值，包括正的错误号。
  if (thread_id)
    return pthread_kill(thread_id, signal);
  else
    // 缺少句柄时由封装层返回负的参数错误。
    return -EINVAL;
}

// 准备栈属性与信号继承环境，返回创建调用本身的状态。
int Thread::try_create(size_t stacksize)
{
  // 默认传空属性，让线程库选择栈大小。
  pthread_attr_t *thread_attr = NULL;
  pthread_attr_t thread_attr_loc;
  
  // 按页向下对齐字节数，不足一页会回到默认属性路径。
  stacksize &= CEPH_PAGE_MASK;  // must be multiple of page
  // 非零才需要初始化并在创建后销毁临时属性。
  if (stacksize) {
    thread_attr = &thread_attr_loc;
    // 先取得默认属性，再尝试覆盖线程栈大小。
    pthread_attr_init(thread_attr);
    // 此处未单独传播设置属性失败的状态。
    pthread_attr_setstacksize(thread_attr, stacksize);
  }

  int r;

  // The child thread will inherit our signal mask.  Set our signal mask to
  // the set of signals we want to block.  (It's ok to block signals more
  // signals than usual for a little while-- they will just be delivered to
  // another thread or delieverd to this thread later.)

  // 非 Windows 创建时让子线程继承临时信号掩码，库模式屏蔽全部可屏蔽信号，其他模式屏蔽管道破裂信号，随后恢复创建方掩码。
  #ifndef _WIN32
  sigset_t old_sigset;
  if (g_code_env == CODE_ENVIRONMENT_LIBRARY) {
    block_signals(NULL, &old_sigset);
  }
  else {
    int to_block[] = { SIGPIPE , 0 };
    block_signals(to_block, &old_sigset);
  }
  r = pthread_create(&thread_id, thread_attr, _entry_func, (void*)this);
  restore_sigset(&old_sigset);
  #else
  r = pthread_create(&thread_id, thread_attr, _entry_func, (void*)this);
  #endif

  // 只释放已初始化的临时属性，创建失败也走这条清理路径。
  if (thread_attr) {
    pthread_attr_destroy(thread_attr);	
  }

  // 保留线程库的错误号，由上层决定是否允许失败。
  return r;
}

// 创建具名线程，无法启动时中止而不留下看似可用的工作线程。
void Thread::create(const char *name, size_t stacksize)
{
  // 名称应为结尾空字符预留空间，最多使用十五字节。
  ceph_assert(strlen(name) < 16);
  // 在线程可能开始读取之前复制调用方的名称。
  thread_name = name;

  // 底层创建返回时工作入口可能已经运行。
  int ret = try_create(stacksize);
  // 非零状态走紧急报错和断言路径，不在此重试。
  if (ret != 0) {
    char buf[256];
    snprintf(buf, sizeof(buf), "Thread::try_create(): pthread_create "
	     "failed with error %d", ret);
    dout_emergency(buf);
    ceph_assert(ret == 0);
  }
}

// 等待线程结束并回收句柄，可将退出值写给调用方。
int Thread::join(void **prval)
{
  // 未创建或已经汇合的对象没有可等待的句柄。
  if (thread_id == 0) {
    ceph_abort_msg("join on thread that was never started");
    return -EINVAL;
  }

  // 空输出指针表示只等待退出，不接收入口返回值。
  int status = pthread_join(thread_id, prval);
  // 线程库拒绝汇合时报告错误并断言，不能按成功清除句柄。
  if (status != 0) {
    char buf[256];
    snprintf(buf, sizeof(buf), "Thread::join(): pthread_join "
             "failed with error %d\n", status);
    dout_emergency(buf);
    ceph_assert(status == 0);
  }

  // 成功汇合后清零句柄，缓存的系统线程号仍保留。
  thread_id = 0;
  return status;
}

// 将退出资源交由线程库回收，此操作不会清空成员句柄。
int Thread::detach()
{
  return pthread_detach(thread_id);
}

// 保存目标处理器，只有当前调用者就是目标线程时才立即应用。
int Thread::set_affinity(int id)
{
  int r = 0;
  // 启动前设置的编号由入口包装函数读取。
  cpuid = id;
  // 其他线程调用时只更新记录，不会在调用线程上误设亲和性。
  if (pid && ceph_gettid() == pid)
    r = _set_affinity(id);
  // 未实际尝试绑定时也返回零。
  return r;
}

// Functions for std::thread
// =========================

// 为标准线程提供按原生句柄发送信号的接口。
void kill(std::thread& t, int signal)
{
  // 借用已有句柄，线程的汇合责任仍归原拥有者。
  auto r = ceph_pthread_kill(t.native_handle(), signal);
  // 将发送失败的状态转换成调用方可捕获的异常。
  if (r != 0) {
    throw std::system_error(r, std::generic_category());
  }
}
