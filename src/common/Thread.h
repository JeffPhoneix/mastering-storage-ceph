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


#ifndef CEPH_THREAD_H
#define CEPH_THREAD_H

#include <functional>
#include <string>
#include <string_view>
#include <thread>
#include <cstring>

#include <pthread.h>
#include <sys/types.h>

#include "include/ceph_assert.h"
#include "include/compat.h"

// 查询当前系统线程号，平台不支持时返回负错误码。
extern pid_t ceph_gettid();

// 封装单个线程的创建与汇合，具体工作由派生类提供。
class Thread {
 private:
  // 保存线程库句柄，初始和成功汇合后为零。
  pthread_t thread_id;
  // 缓存工作线程取得的系统线程号，与线程库句柄分开。
  pid_t pid;
  // 记录期望绑定的处理器编号，负值表示启动时跳过绑定。
  int cpuid;
  // 保存名称副本，供新线程在进入业务入口前读取。
  std::string thread_name;

  // 在工作线程内部设置标识和亲和性后进入派生类。
  void *entry_wrapper();

 public:
  // 禁止复制或赋值，避免多个包装对象管理同一线程句柄。
  Thread(const Thread&) = delete;
  Thread& operator=(const Thread&) = delete;

  // 初始没有关联的工作线程。
  Thread();
  // 析构不等待退出，拥有者须安排好对象寿命。
  virtual ~Thread();

 protected:
  // 派生类返回的指针可由汇合方接收。
  virtual void *entry() = 0;

 private:
  // 将线程库传入的无类型指针还原为当前对象。
  static void *_entry_func(void *arg);

 public:
  // 返回内部句柄的引用，汇合会修改其内容。
  const pthread_t &get_thread_id() const;
  // 读取入口缓存的系统线程号，尚未写入时为零。
  pid_t get_pid() const { return pid; }
  // 判断是否保留非零句柄，无法据此确认入口仍在运行。
  bool is_started() const;
  // 判断调用线程与记录的线程句柄是否相同。
  bool am_self() const;
  // 向指定线程发信号，未持有句柄时返回负的参数错误。
  int kill(int signal);
  // 按字节指定栈大小，返回线程库创建状态供调用方判断。
  int try_create(size_t stacksize);
  // 复制短名称后启动，创建失败会触发断言。
  void create(const char *name, size_t stacksize = 0);
  // 阻塞回收可汇合线程，可选接收入口返回的指针。
  int join(void **prval = 0);
  // 分离后由线程库回收线程资源，调用方仍须保证对象存活。
  int detach();
  // 预设启动时的处理器，在线程自身调用时可立即尝试绑定。
  int set_affinity(int cpuid);
};

// Functions for with std::thread

// 向标准线程的原生句柄发信号，失败抛出系统异常。
void kill(std::thread& t, int signal);

// 创建在调用目标函数前自行设置名称的标准线程。
template<typename Fun, typename... Args>
std::thread make_named_thread(std::string_view n,
			      Fun&& fun,
			      Args&& ...args) {

  // 捕获名称副本，避免异步入口引用已失效的字符串视图。
  return std::thread([n = std::string(n)](auto&& fun, auto&& ...args) {
		       // 在线程自身的执行环境设置名称。
		       ceph_pthread_setname(n.data());
		       // 按模板参数转发目标及实参，调用结果不传回创建者。
		       std::invoke(std::forward<Fun>(fun),
				   std::forward<Args>(args)...);
		     }, std::forward<Fun>(fun), std::forward<Args>(args)...);
}
#endif
