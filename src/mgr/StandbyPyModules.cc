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

#include "StandbyPyModules.h"

#include "common/Finisher.h"
#include "common/debug.h"
#include "common/errno.h"

#include "mgr/MgrContext.h"
#include "mgr/Gil.h"

// For ::mgr_store_prefix
#include "PyModuleRegistry.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "


// 用注册表的配置和宿主连接建立所有备实例共享的状态。
StandbyPyModules::StandbyPyModules(
    const MgrMap &mgr_map_,
    PyModuleConfig &module_config,
    LogChannelRef clog_,
    MonClient &monc_,
    Finisher &f)
    : state(module_config, monc_),
      clog(clog_),
      finisher(f)
{
  // 在任何构造任务入队之前安装首份服务地址表。
  state.set_mgr_map(mgr_map_);
}

// FIXME: completely identical to ActivePyModules
// 升主前分两轮关闭已登记的备实例。
void StandbyPyModules::shutdown()
{
  // 遍历和清空实例表时持锁，调用外部代码时手动让出该锁。
  std::lock_guard locker(lock);

  // Signal modules to drop out of serve() and/or tear down resources
  // 第一轮向各插件发送关闭请求，暂不等待某个服务线程退出。
  for (auto &i : modules) {
    auto module = i.second.get();
    const auto& name = i.first;
    dout(10) << "waiting for module " << name << " to shutdown" << dendl;
    // 释放容器锁后再进入 Python，避免持锁等待解释器。
    lock.unlock();
    module->shutdown();
    // 重新持锁后才继续使用容器迭代器。
    lock.lock();
    dout(10) << "module " << name << " shutdown" << dendl;
  }

  // For modules implementing serve(), finish the threads where we
  // were running that.
  // 第二轮等待服务方法实际返回，关闭钩子返回本身不足以证明退出。
  for (auto &i : modules) {
    // 等待期间允许其他路径取得实例表锁。
    lock.unlock();
    dout(10) << "joining thread for module " << i.first << dendl;
    // 当前线程在此等待对应的服务线程结束。
    i.second->thread.join();
    dout(10) << "joined thread for module " << i.first << dendl;
    // 恢复持锁状态后推进遍历。
    lock.lock();
  }

  // 清表释放运行器及其实例引用，此处没有显式排空待构造队列。
  modules.clear();
}

// 创建备运行器并把 Python 构造移交给宿主执行队列。
void StandbyPyModules::start_one(PyModuleRef py_module)
{
  // 提交与已登记实例的关闭遍历共用容器锁。
  std::lock_guard l(lock);
  const auto name = py_module->get_name();
  // 此时只有 C++ 包装对象，入表之前由回调负责处置。
  auto standby_module = new StandbyPyModule(state, py_module, clog);

  // Send all python calls down a Finisher to avoid blocking
  // C++ code, and avoid any potential lock cycles.
  // 回调按值保存名字和裸指针，执行期间依赖备容器继续存活。
  finisher.queue(new LambdaContext([this, standby_module, name](int) {
    // 在队列线程进入解释器构造备类，尚未持有入表用的锁。
    int r = standby_module->load();
    // 构造失败时没有服务线程需要等待。
    if (r != 0) {
      derr << "Failed to run module in standby mode ('" << name << "')"
           << dendl;
      // 释放未移交给实例表的运行器，本轮不重试。
      delete standby_module;
    } else {
      // 成功后持锁完成所有权转移和线程创建。
      std::lock_guard l(lock);
      // 同名实例只能登记一次，插入成功后由表内智能指针托管。
      auto em = modules.emplace(name, standby_module);
      ceph_assert(em.second); // actually inserted

      dout(4) << "Starting thread for " << name << dendl;
      // 表内已有运行器后才让服务线程访问它。
      standby_module->thread.create(standby_module->get_thread_name());
    }
  }));
}

// 将模块名与原生运行器指针传给备类构造函数。
int StandbyPyModule::load()
{
  // 队列线程使用该模块解释器中的独立线程状态。
  Gil gil(py_module->pMyThreadState, true);

  // We tell the module how we name it, so that it can be consistent
  // with us in logging etc.
  // 胶囊没有析构回调，运行器的所有权仍在 C++ 侧。
  auto pThisPtr = PyCapsule_New(this, nullptr, nullptr);
  ceph_assert(pThisPtr != nullptr);
  // 将完整名称作为 Python 构造参数，保持配置键前缀一致。
  auto pModuleName = PyUnicode_FromString(get_name().c_str());
  ceph_assert(pModuleName != nullptr);
  // 参数元组持有两个元素的引用，可释放本地临时引用。
  auto pArgs = PyTuple_Pack(2, pModuleName, pThisPtr);
  Py_DECREF(pThisPtr);
  Py_DECREF(pModuleName);

  // 调用探测阶段保存的备类并接收实例的新引用。
  pClassInstance = PyObject_CallObject(py_module->pStandbyClass, pArgs);
  // 无论构造是否抛错，调用结束后都释放参数元组。
  Py_DECREF(pArgs);
  // 空结果表示构造异常，提取错误后由排队回调销毁运行器。
  if (pClassInstance == nullptr) {
    derr << "Failed to construct class in '" << get_name() << "'" << dendl;
    derr << handle_pyerror(true, get_name(), "StandbyPyModule::load") << dendl;
    return -EINVAL;
  } else {
    dout(1) << "Constructed class from module: " << get_name() << dendl;
    // 返回零允许调用者登记实例并启动服务线程。
    return 0;
  }
}

// 读取选项缓存，只有命中时才改写输出。
bool StandbyPyModule::get_config(const std::string &key,
                                 std::string *value) const
{
  // 用本模块全名限定选项作用域。
  const std::string global_key = "mgr/" + get_name() + "/" + key;

  dout(4) << __func__ << " key: " << global_key << dendl;
 
  // 在备状态回调内完成查找和复制，避免将表内引用传出。
  return state.with_config([global_key, value](const PyModuleConfig &config){
    if (config.config.count(global_key)) {
      *value = config.config.at(global_key);
      return true;
    } else {
      // 带前缀的键未命中时，上层还可用无前缀的选项名再查一次。
      return false;
    }
  });
}

// 备模块直接向监视器读取存储值，不依赖主模块缓存。
bool StandbyPyModule::get_store(const std::string &key,
                                std::string *value) const
{

  // 沿用主模块存储的命名空间，使主备读取同一个键。
  const std::string global_key = PyModule::mgr_store_prefix
    + get_name() + "/" + key;

  dout(4) << __func__ << " key: " << global_key << dendl;

  // Active modules use a cache of store values (kept up to date
  // as writes pass through the active mgr), but standbys
  // fetch values synchronously to get an up to date value.
  // It's an acceptable cost because standby modules should not be
  // doing a lot.
  
  // 取出共享连接后再发起请求，等待期间不占用备状态锁。
  MonClient &monc = state.get_monc();

  std::ostringstream cmd_json;
  // 使用键值存储命令，与读取模块配置选项的路径分开。
  cmd_json << "{\"prefix\": \"config-key get\", \"key\": \""
           << global_key << "\"}";

  bufferlist outbl;
  std::string outs;
  C_SaferCond c;
  // 提交命令并把数据、说明和完成信号分别交给栈上对象接收。
  monc.start_mon_command(
      {cmd_json.str()},
      {},
      &outbl,
      &outs,
      &c);

  // 等待完成信号后才能读取结果并退出这些栈对象的作用域。
  int r = c.wait();
  // 缺键属于正常未命中，无需报告内部错误。
  if (r == -ENOENT) {
    return false;
  // 其他失败保留本地错误说明，对模块仍返回未命中。
  } else if (r != 0) {
    // This is some internal error, not meaningful to python modules,
    // so let them just see no value.
    derr << __func__ << " error fetching store key '" << global_key << "': "
         << cpp_strerror(r) << " " << outs << dendl;
    return false;
  } else {
    // 仅成功时复制应答数据，空内容也算命中。
    *value = outbl.to_str();
    return true;
  }
}

// 从最近一次转发的管理器图解析同名主服务地址。
std::string StandbyPyModule::get_active_uri() const
{
  std::string result;
  // 在备状态锁内复制地址，图更新后下一次调用即可看到新值。
  state.with_mgr_map([&result, this](const MgrMap &mgr_map){
    auto iter = mgr_map.services.find(get_name());
    // 未公布服务时保留初始空串。
    if (iter != mgr_map.services.end()) {
      result = iter->second;
    }
  });

  return result;
}

