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


// Python.h comes first because otherwise it clobbers ceph's assert
#include <Python.h>

#include "PyModule.h"

#include "common/debug.h"
#include "mgr/Gil.h"

#include "PyModuleRunner.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr


// 在实例所属解释器中归还运行器持有的引用。
PyModuleRunner::~PyModuleRunner()
{
  // 析构可能发生在加载线程之外，按模块解释器建立临时线程状态。
  Gil gil(py_module->pMyThreadState, true);

  // 构造失败的运行器没有可释放的实例。
  if (pClassInstance) {
    Py_XDECREF(pClassInstance);
    pClassInstance = nullptr;
  }
}

// 在独立服务线程上调用一次插件的长期运行入口。
int PyModuleRunner::serve()
{
  // 容器必须先完成 Python 实例构造。
  ceph_assert(pClassInstance != nullptr);

  // This method is called from a separate OS thread (i.e. a thread not
  // created by Python), so tell Gil to wrap this in a new thread state.
  // 为宿主创建的线程取得解释器锁，离开作用域时释放。
  Gil gil(py_module->pMyThreadState, true);
  // 计数器可能尚未安装，缺失时仍继续进入服务方法。
  if (py_module->perfcounter) {
    py_module->perfcounter->set(py_module->l_pym_alive, 1);
  }
  // 当前线程一直等到插件返回或抛出异常。
  auto pValue = PyObject_CallMethod(pClassInstance,
      const_cast<char*>("serve"), nullptr);

  int r = 0;
  // 正常返回的对象不参与服务结果判定，直接归还引用。
  if (pValue != NULL) {
    Py_DECREF(pValue);
  } else {
    // This is not a very informative log message because it's an
    // unknown/unexpected exception that we can't say much about.


    // Get short exception message for the cluster log, before
    // dumping the full backtrace to the local log.
    // 先取简述并恢复异常，留给下方生成完整回溯。
    std::string exc_msg = peek_pyerror();
    
    clog->error() << "Unhandled exception from module '" << get_name()
                  << "' while running on mgr." << g_conf()->name.get_id()
                  << ": " << exc_msg;
    derr << get_name() << ".serve:" << dendl;
    // 在当前线程仍持有解释器锁时消费原始异常。
    derr << handle_pyerror(true, get_name(), "PyModuleRunner::serve") << dendl;

    // 将短消息写入共享模块状态，后续命令和健康检查可读到故障。
    py_module->fail(exc_msg);

    // 异常分支直接退出，跳过正常返回时的存活计数清零。
    return -EINVAL;
  }

  // 正常结束时若已有计数器则标记服务停止。
  if (py_module->perfcounter) {
    py_module->perfcounter->set(py_module->l_pym_alive, 0);
  }

  return r;
}

// 调用插件的关闭钩子，让仍在运行的服务方法有机会退出。
void PyModuleRunner::shutdown()
{
  // 只有已构造的实例才可接收关闭请求。
  ceph_assert(pClassInstance != nullptr);

  // 关闭请求来自服务线程之外，单独取得对应解释器状态。
  Gil gil(py_module->pMyThreadState, true);

  // 在调用线程上执行关闭钩子，此处不等待服务线程汇合。
  auto pValue = PyObject_CallMethod(pClassInstance,
      const_cast<char*>("shutdown"), nullptr);

  // 成功时丢弃钩子返回值，失败时记录异常后继续收尾。
  if (pValue != NULL) {
    Py_DECREF(pValue);
  } else {
    derr << "Failed to invoke shutdown() on " << get_name() << dendl;
    derr << handle_pyerror(true, get_name(), "PyModuleRunner::shutdown") << dendl;
  }
  // 即使关闭钩子抛错也尝试清除存活状态。
  if (py_module->perfcounter) {
    py_module->perfcounter->set(py_module->l_pym_alive, 0);
  }
  // 阻止后续依赖此标志的回调，线程退出仍由调用方等待。
  dead = true;
}

void PyModuleRunner::log(const std::string &record)
{
#undef dout_prefix
#define dout_prefix *_dout
  dout(0) << record << dendl;
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "
}

// 服务线程启动后先发布线程号，再把执行权交给插件。
void* PyModuleRunner::PyModuleRunnerThread::entry()
{
  // No need to acquire the GIL here; the module does it.
  dout(4) << "Entering thread for " << mod->get_name() << dendl;
  // 原子写入当前系统线程号，供其他线程读取。
  runner_tid.store(ceph_gettid(), std::memory_order_release); 
  // 服务异常由运行器记录，入口不根据返回码重启插件。
  mod->serve();
  return nullptr;
}
