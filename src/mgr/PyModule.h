// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>
#include <boost/optional.hpp>
#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "common/perf_counters.h"
#include "Python.h"
#include "Gil.h"
#include "mon/MgrMap.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

class MonClient;

// 消费当前 Python 异常并返回格式化文本，可按模块和调用点记录故障。
std::string handle_pyerror(bool generate_crash_dump = false,
			   std::string module = {},
			   std::string caller = {});

// 暂取异常短消息后恢复原异常，供后续完整格式化。
std::string peek_pyerror();

// 借用 bytes 的只读存储，调用者须保持原对象存活。
std::span<std::byte const> py_bytes_as_span(PyObject*);
// 在当前解释器中复制参数字节并返回新引用。
PyObject *py_bytes_from_span(std::span<std::byte const>);

// 复制序列化结果，使其可在原 Python 对象释放后返回。
std::vector<std::byte> py_bytes_as_vec(PyObject*);
// 将跨模块调用带回的字节复制成调用方的 bytes。
PyObject *py_bytes_from_vec(const std::vector<std::byte> &);


/**
 * A Ceph CLI command description provided from a Python module
 */
// 把插件声明的命令语法、权限和处理模块绑定在一起。
class ModuleCommand {
public:
  // 包含命令前缀和参数描述，供服务端匹配。
  std::string cmdstring;
  // 随命令描述对外提供的帮助文字。
  std::string helpstring;
  // 服务端检查会话权限时使用的访问要求。
  std::string perm;
  // 为真时公布命令会附加轮询标志。
  bool polling;

  // Call the ActivePyModule of this name to handle the command
  // 记录完整包名，用于查找实际处理命令的主实例。
  std::string module_name;
};

// 保存一个插件的解释器状态、类和声明，主备实例分别构造。
class PyModule
{
  // 保护运行期失败信息和状态读取，首图启用位由注册表在启动前写入。
  mutable ceph::mutex lock = ceph::make_mutex("PyModule::lock");
private:
  // 目录名同时作为 Python 导入名和注册表键。
  const std::string module_name;
  // 在包命名空间中查找指定基类的首个派生类。
  int load_subclass_of(const char* class_name, PyObject** py_class);

  // Did the MgrMap identify this module as one that should run?
  // 首图中显式启用的模块置位。
  bool enabled = false;

  // Did the MgrMap flag this module as always on?
  // 常驻资格可独立满足启用条件。
  bool always_on = false;

  // Did we successfully import this python module and look up symbols?
  // (i.e. is it possible to instantiate a MgrModule subclass instance?)
  // 主类和必要声明解析完毕即置位，后续自检失败不会撤销。
  bool loaded = false;

  // Did the module identify itself as being able to run?
  // (i.e. should we expect instantiating and calling serve() to work?)
  // 记录类方法对运行依赖的判断，默认尚未通过。
  bool can_run = false;

  // Did the module encounter an unexpected error while running?
  // (e.g. throwing an exception from serve())
  // 运行器把未处理的服务异常记在共享定义上。
  bool failed = false;

  // Populated if loaded, can_run or failed indicates a problem
  // 加载、自检或运行失败可在此留下供外部读取的原因。
  std::string error_string;

  // Helper for loading MODULE_OPTIONS and COMMANDS members
  // 依序把类属性中的字典借给回调，首个非零结果终止遍历。
  int walk_dict_list(
      const std::string &attr_name,
      std::function<int(PyObject*)> fn);

  // 先调用 Python 注册钩子，再收集命令表。
  int load_commands();
  // 按声明次序保存命令，汇总时追加到调用方列表。
  std::vector<ModuleCommand> commands;

  // 为指定主类或备类补充通用选项。
  int register_options(PyObject *cls);
  // 将主类选项转换成可随管理器图传递的描述。
  int load_options();
  // 按选项短名保存类型与约束，区别于完整键对应的实时值。
  std::map<std::string, MgrMap::ModuleOption> options;

  // 读取可选的事件订阅列表。
  int load_notify_types();
  // 启动时建立去重集合，分发时按事件名查询。
  std::set<std::string> notify_types;

public:
  // 主实例启动后才可能拥有独立的性能计数器。
  std::unique_ptr<PerfCounters> perfcounter;
  // 模块键值存储的公共前缀，后接包名和模块内键。
  static std::string mgr_store_prefix;

  // 记录解释器及加载线程，其他线程调用时据此建立线程状态。
  SafeThreadState pMyThreadState;
  // 构造主实例所需的类，加载失败时可能为空。
  PyObject *pClass = nullptr;
  // 可选的备类，缺失时跳过备实例。
  PyObject *pStandbyClass = nullptr;
  // 当前解释器中用于跨模块参数和返回值序列化的模块。
  PyObject *pPickleModule = nullptr;

  // true unless module in mgr_subinterpreter_modules
  // 配置命中包名或通配符时改用独立子解释器。
  bool use_main_interpreter = true;

  // 先固定模块名，解释器绑定留到加载阶段。
  explicit PyModule(const std::string &module_name_);

  // 按已建立的线程状态清理 Python 引用。
  ~PyModule();

  // 检查选项是否已声明，不检查管理员是否设置了值。
  bool is_option(const std::string &option_name);
  // 返回启动期建立的选项定义表，供信标公布。
  const std::map<std::string,MgrMap::ModuleOption>& get_options() const {
    return options;
  }

  // 将文本按已声明类型转换，未知选项保留字符串。
  PyObject *get_typed_option_value(
    const std::string& option,
    const std::string& value);

  // 返回零表示完成主类加载，运行资格另读自检结果。
  int load(PyThreadState *pMainThreadState);
  // 为后台运行的解释器安装标准流接口。
  static PyObject* init_ceph_logger();
  // 创建供 Python 模块继承的内建扩展类型。
  static PyObject* init_ceph_module();

  // 注册表收到首图后写入显式启用位。
  void set_enabled(const bool enabled_)
  {
    enabled = enabled_;
  }

  // 启动前单独记下当前版本要求的常驻资格。
  void set_always_on(const bool always_on_) {
    always_on = always_on_;
  }

  /**
   * Extend `out` with the contents of `this->commands`
   */
  // 在模块锁内追加命令副本，保留其他插件已写入的内容。
  void get_commands(std::vector<ModuleCommand> *out) const
  {
    std::lock_guard l(lock);
    ceph_assert(out != nullptr);
    out->insert(out->end(), commands.begin(), commands.end());
  }


  /**
   * Mark the module as failed, recording the reason in the error
   * string.
   */
  // 将失败位与原因在同一临界区更新，供命令路径拒绝后续调用。
  void fail(const std::string &reason)
  {
    std::lock_guard l(lock);
    failed = true;
    error_string = reason;
  }

  // 显式启用或常驻均算启用，强制禁用由主启动路径另查。
  bool is_enabled() const {
    std::lock_guard l(lock);
    return enabled || always_on;
  }

  // 读取运行期故障标记，和加载结果相互独立。
  bool is_failed() const { std::lock_guard l(lock) ; return failed; }
  // 查询主类及必要声明是否已加载。
  bool is_loaded() const { std::lock_guard l(lock) ; return loaded; }
  // 提供常驻资格，供备启动路径汇总异常。
  bool is_always_on() const { std::lock_guard l(lock) ; return always_on; }

  // 订阅集合在加载期建立，空集合不匹配任何类型。
  bool should_notify(const std::string& notify_type) const {
    return notify_types.count(notify_type);
  }

  // 返回生命周期内不变的完整模块名。
  const std::string &get_name() const {
    return module_name;
  }
  // 在模块锁内复制原因，避免与服务线程写入交错。
  std::string get_error_string() const {
    std::lock_guard l(lock) ; return error_string;
  }
  // 查询依赖自检结果，备实例启动以此为门槛。
  bool get_can_run() const {
    std::lock_guard l(lock) ; return can_run;
  }

  enum PerfModuleCounters {
    l_pym_first = 10000,
    l_pym_notify_avg_usec,
    l_pym_cmd_avg_usec,
    l_pym_alive,
    l_pym_cpu_usage,
    l_pym_mem_rss_change,
    l_pym_mem_rss_current,
    l_pym_serve_cpu_usage,
    l_pym_last
  };

  int perf_counter_build(CephContext *cct);
};

// 注册表和运行器共同持有同一模块定义。
typedef std::shared_ptr<PyModule> PyModuleRef;

// 管理配置选项的文本缓存和发往监视器的写命令。
class PyModuleConfig {
public:
  // 串行化写命令成功后的回填与注册表配置更新。
  mutable ceph::mutex lock = ceph::make_mutex("PyModuleConfig::lock");
  // 完整配置名映射到文本值，类型由模块定义另行提供。
  std::map<std::string, std::string> config;

  // 从空缓存开始接收配置。
  PyModuleConfig();
  
  // 仅复制值表，调用方需保证复制期间源表稳定。
  PyModuleConfig(PyModuleConfig &mconfig);
  
  // 缓存销毁不向监视器发送删除命令。
  ~PyModuleConfig();

  // 有值时设置、无值时删除，返回监视器状态码和失败说明。
  std::pair<int, std::string> set_config(
    MonClient *monc,
    const std::string &module_name,
    const std::string &key, const std::optional<std::string>& val);

};
