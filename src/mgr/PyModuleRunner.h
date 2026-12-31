// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


#pragma once

#include "common/Thread.h"
#include "common/LogClient.h"
#include "mgr/Gil.h"

#include "PyModule.h"
#include "mgr/ThreadMonitor.h"
#include <future>

/**
 * Implement the pattern of calling serve() on a module in a thread,
 * until shutdown() is called.
 */
// 主备实例共用的运行器，封装服务线程和 Python 实例的生命周期。
class PyModuleRunner
{
public:
  // Info about the module we're going to run
  // 持有模块定义，保证调用期间可取得对应解释器和故障状态。
  PyModuleRef py_module;

protected:
  // Populated by descendent class
  // 派生类构造成功后交给运行器持有的实例引用。
  PyObject *pClassInstance = nullptr;

  // 服务异常的短消息经此送往集群日志。
  LogChannelRef clog;
  // 主模块执行队列的系统线程号，尚未登记时为零。
  pid_t m_native_tid = 0;
  // 借用注册表拥有的监控器，备实例可不传入。
  ThreadMonitor* m_thread_monitor = nullptr;
  // 每个实例使用独立线程执行可能长期阻塞的服务方法。
  class PyModuleRunnerThread : public Thread
  {
    // 回指所属运行器，线程退出前必须保持运行器存活。
    PyModuleRunner *mod;
    // 服务线程自行发布系统线程号，入口执行前读到零。
    std::atomic<pid_t> runner_tid{0};
  public:
    // 绑定运行器但暂不启动线程，等 Python 构造成功后再创建。
    explicit PyModuleRunnerThread(PyModuleRunner *mod_)
      : mod(mod_) {}

    // 线程入口只调用一次服务方法，循环由插件实现。
    void *entry() override;
    // 读取已发布的线程号，读取本身不等待线程就绪。
    pid_t get_tid() const { return runner_tid.load(); }
  };

  // 主实例用此标志跳过关闭后的回调。
  bool is_dead() const { return dead; }

  // 仅用于系统线程命名，命令路由仍用完整包名。
  std::string thread_name;

public:
  // 服务调用抛错时记录模块故障并返回负错误码。
  int serve();
  // 请求 Python 停止服务，线程汇合由容器负责。
  void shutdown();
  // 将模块已生成的记录写入宿主日志。
  void log(const std::string &record);

  // 返回运行器内部持有的短名称指针。
  const char *get_thread_name() const
  {
    return thread_name.c_str();
  }

  // 用共享定义和日志通道绑定运行器，监控器可省略。
  PyModuleRunner(
      const PyModuleRef &py_module_,
      LogChannelRef clog_,
      ThreadMonitor* monitor_ = nullptr)
    : 
      py_module(py_module_),
      clog(clog_),
      m_thread_monitor(monitor_),
      // 内嵌线程只借用当前对象。
      thread(this)
  {
    // Shortened name for use as thread name, because thread names
    // required to be <16 chars
    // 截取前十五个字节，为系统线程名的终止符留位。
    thread_name = py_module->get_name().substr(0, 15);

    ceph_assert(py_module != nullptr);
  }

  // 在对应解释器上下文中释放实例引用。
  ~PyModuleRunner();

  // 容器通过该成员启动和等待服务线程。
  PyModuleRunnerThread thread;

  // 对外使用未截断的模块标识。
  std::string const &get_name() const { return py_module->get_name(); }
  // 主模块执行队列启动后才写入其线程号。
  void set_native_tid(pid_t tid) { m_native_tid = tid; }
  // 与服务线程号分别提供给监控器。
  pid_t get_native_tid() const { return m_native_tid; }

private:
  // 初始允许回调，关闭路径执行完毕后置位。
  bool dead = false;
};


