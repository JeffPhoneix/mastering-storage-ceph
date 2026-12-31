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

#include <string>
#include <map>

#include <Python.h>

#include "common/Thread.h"
#include "common/ceph_mutex.h"

#include "mgr/Gil.h"
#include "mon/MonClient.h"
#include "mon/MgrMap.h"
#include "mgr/PyModuleRunner.h"

class Finisher;

/**
 * State that is read by all modules running in standby mode
 */
// 备实例共享最近的管理器图以及注册表提供的配置和监视器连接。
class StandbyPyModuleState
{
  // 串行化备状态回调与图替换，独立于配置表自身的锁。
  mutable ceph::mutex lock = ceph::make_mutex("StandbyPyModuleState::lock");

  // 保存备实例查询主服务地址时使用的图副本。
  MgrMap mgr_map;
  // 引用注册表中的实时选项表，避免按插件另存配置。
  PyModuleConfig &module_config;
  // 借用宿主连接，供备实例直接读取监视器键值。
  MonClient &monc;

public:

  
  // 绑定外部对象，初始图由备容器随后设置。
  StandbyPyModuleState(PyModuleConfig &module_config_, MonClient &monc_)
    : module_config(module_config_), monc(monc_)
  {}

  // 持备状态锁整体替换服务查询所依据的图。
  void set_mgr_map(const MgrMap &mgr_map_)
  {
    std::lock_guard l(lock);

    mgr_map = mgr_map_;
  }

  // MonClient does all its own locking so we're happy to hand out
  // references.
  // 返回客户端本身，发命令和等待应答无需持有图锁。
  MonClient &get_monc() {return monc;};

  // 在图副本稳定期间同步执行查询，结果应在回调内复制。
  template<typename Callback, typename...Args>
  void with_mgr_map(Callback&& cb, Args&&...args) const
  {
    // 防止回调读取服务表时另一线程替换整张图。
    std::lock_guard l(lock);
    std::forward<Callback>(cb)(mgr_map, std::forward<Args>(args)...);
  }

  // 把共享配置交给回调，并原样返回其查询结果。
  template<typename Callback, typename...Args>
  auto with_config(Callback&& cb, Args&&... args) const ->
    decltype(cb(module_config, std::forward<Args>(args)...)) {
    // 这里只取得备状态锁，未取得注册表写配置使用的配置锁。
    std::lock_guard l(lock);

    return std::forward<Callback>(cb)(module_config, std::forward<Args>(args)...);
  }
};


// 为单个备类提供运行器以及只读的集群访问入口。
class StandbyPyModule : public PyModuleRunner
{
  // 所有备实例借用同一容器中的状态。
  StandbyPyModuleState &state;

  public:

  // 先绑定共享模块定义，Python 实例由异步加载阶段创建。
  StandbyPyModule(
      StandbyPyModuleState &state_,
      const PyModuleRef &py_module_,
      LogChannelRef clog_)
    :
      PyModuleRunner(py_module_, clog_),
      state(state_)
  {
  }

  // 从共享选项表读取当前模块的配置，缺键返回假。
  bool get_config(const std::string &key, std::string *value) const;
  // 同步查询监视器的模块存储，缺键或命令失败均返回假。
  bool get_store(const std::string &key, std::string *value) const;
  // 查询同名主模块已公布的地址，未公布时返回空串。
  std::string get_active_uri() const;
  // 取本机客户端地址，区别于主模块的服务地址。
  entity_addrvec_t get_myaddrs() const {
    return state.get_monc().get_myaddrs();
  }

  // 构造备类实例，失败时不进入备实例表。
  int load();
};

// 管理备角色下异步构造的实例及其服务线程。
class StandbyPyModules
{
private:
  // 保护实例入表和关闭遍历，调用 Python 与等待线程时会暂时释放。
  mutable ceph::mutex lock = ceph::make_mutex("StandbyPyModules::lock");
  // 按模块名独占已成功构造的备运行器。
  std::map<std::string, std::unique_ptr<StandbyPyModule>> modules;

  // 图更新只需替换这份共享状态中的副本。
  StandbyPyModuleState state;

  // 向各运行器传递集群日志通道。
  LogChannelRef clog;

  // 借用宿主执行队列，承接可能阻塞的 Python 构造调用。
  Finisher &finisher;

public:

  // 以已经收到的管理器图建立备角色环境。
  StandbyPyModules(
      const MgrMap &mgr_map_,
      PyModuleConfig &module_config,
      LogChannelRef clog_,
      MonClient &monc,
      Finisher &f);

  // 只提交构造任务，返回时未必已登记实例。
  void start_one(PyModuleRef py_module);

  // 先通知表内实例停止，再逐个等待线程退出并清表。
  void shutdown();

  // 新图无需重建实例即可改变后续查询的主服务地址。
  void handle_mgr_map(const MgrMap &mgr_map)
  {
    state.set_mgr_map(mgr_map);
  }

};
