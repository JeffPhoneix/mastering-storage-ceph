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

#include "BaseMgrModule.h"
#include "BaseMgrStandbyModule.h"
#include "PyOSDMap.h"
#include "MgrContext.h"
#include "PyUtil.h"

#include "PyModule.h"

#include "include/stringify.h"
#include "common/BackTrace.h"
#include "common/JSONFormatter.h"
#include "common/split.h"
#include "global/signal_handler.h"

#include "common/debug.h"
#include "common/errno.h"
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr

#undef dout_prefix
#define dout_prefix *_dout << "mgr[py] "

// definition for non-const static member
// 键值存储按此前缀和模块名隔离各插件的数据。
std::string PyModule::mgr_store_prefix = "mgr/";

// Courtesy of http://stackoverflow.com/questions/1418015/how-to-get-python-exception-text
#define BOOST_BIND_GLOBAL_PLACEHOLDERS
// Boost apparently can't be bothered to fix its own usage of its own
// deprecated features.

// Fix instances of "'BOOST_PP_ITERATION_02' was not declared in this scope; did
// you mean 'BOOST_PP_ITERATION_05'" and related macro error bullshit that spans
// 300 lines of errors
//
// Apparently you can't include boost/python stuff _and_ have this header
// defined
//
// Thanks to the ceph-aur folks for the fix at:
// https://github.com/bazaah/aur-ceph/commit/8c5cc7d8deec002f7596b6d0860859a0a718f12b 
#undef BOOST_MPL_CFG_NO_PREPROCESSED_HEADERS

#include <boost/python/extract.hpp>
#include <boost/python/import.hpp>
#include <boost/python/object.hpp>
#undef BOOST_BIND_GLOBAL_PLACEHOLDERS
#include <boost/algorithm/string/predicate.hpp>
#include "include/ceph_assert.h"  // boost clobbers this


using std::string;

// decode a Python exception into a string
// 在当前解释器中取走异常，生成可交给 C++ 调用方的错误文本。
std::string handle_pyerror(
  bool crash_dump,
  std::string module,
  std::string caller)
{
  using namespace boost::python;
  using namespace boost;

  PyObject *exc, *val, *tb;
  object formatted_list, formatted;
  // 取出异常三元组并清空当前线程的异常指示器。
  PyErr_Fetch(&exc, &val, &tb);
  // 将类型和值规范化为格式化接口所用的异常对象。
  PyErr_NormalizeException(&exc, &val, &tb);
  // 交由 Boost 管理取出的引用，允许异常值或回溯缺失。
  handle<> hexc(exc), hval(allow_null(val)), htb(allow_null(tb));

  // 从当前解释器导入标准异常格式化工具。
  object traceback(import("traceback"));
  // 没有回溯对象时只格式化异常类型和值。
  if (!tb) {
    object format_exception_only(traceback.attr("format_exception_only"));
    try {
      formatted_list = format_exception_only(hexc, hval);
    // 格式化自身抛错时尝试拼出原错误和二次错误，直接返回。
    } catch (error_already_set const &) {
      // error while processing exception object
      // returning only the exception string value
      PyObject *name_attr = PyObject_GetAttrString(exc, "__name__");
      std::stringstream ss;
      ss << PyUnicode_AsUTF8(name_attr) << ": " << PyUnicode_AsUTF8(val);
      Py_XDECREF(name_attr);
      // 读取此时挂起的异常，保留它供上层继续处理。
      ss << "\nError processing exception object: " << peek_pyerror();
      return ss.str();
    }
  } else {
    object format_exception(traceback.attr("format_exception"));
    try {
      // 带回溯的异常按调用栈顺序生成文本片段。
      formatted_list = format_exception(hexc, hval, htb);
    // 完整回溯格式化失败也走简短回退路径。
    } catch (error_already_set const &) {
      // error while processing exception object
      // returning only the exception string value
      PyObject *name_attr = PyObject_GetAttrString(exc, "__name__");
      std::stringstream ss;
      ss << PyUnicode_AsUTF8(name_attr) << ": " << PyUnicode_AsUTF8(val);
      Py_XDECREF(name_attr);
      ss << "\nError processing exception object: " << peek_pyerror();
      return ss.str();
    }
  }
  // 按原有换行拼接各片段，不额外插入分隔符。
  formatted = str("").join(formatted_list);

  if (crash_dump && !module.empty()) {
    std::list<std::string> bt_strings;
    std::map<std::string, std::string> extra;
    
    extra["mgr_module"] = module;
    extra["mgr_module_caller"] = caller;
    PyObject *name_attr = PyObject_GetAttrString(exc, "__name__");
    extra["mgr_python_exception"] = stringify(PyUnicode_AsUTF8(name_attr));
    Py_XDECREF(name_attr);

    PyObject *l = get_managed_object(formatted_list, boost::python::tag);
    if (PyList_Check(l)) {
      // skip first line, which is: "Traceback (most recent call last):\n"
      for (unsigned i = 1; i < PyList_Size(l); ++i) {
	PyObject *val = PyList_GET_ITEM(l, i);
	std::string s = PyUnicode_AsUTF8(val);
	s.resize(s.size() - 1);  // strip off newline character
	bt_strings.push_back(s);
      }
    }
    PyBackTrace bt(bt_strings);
    
    char crash_path[PATH_MAX];
    generate_crash_dump(crash_path, bt, &extra);
  }
  
  // 将文本复制到 C++ 字符串，局部 Python 句柄随后释放。
  return extract<std::string>(formatted);
}

/**
 * Get the single-line exception message, without clearing any
 * exception state.
 */
// 提取异常简述，调用者之后仍能消费同一份异常。
std::string peek_pyerror()
{
  PyObject *ptype, *pvalue, *ptraceback;
  // 临时移出异常，下面的断言要求类型和值都存在。
  PyErr_Fetch(&ptype, &pvalue, &ptraceback);
  ceph_assert(ptype);
  ceph_assert(pvalue);
  // 通过异常值的字符串表示获得短消息。
  PyObject *pvalue_str = PyObject_Str(pvalue);
  std::string exc_msg = PyUnicode_AsUTF8(pvalue_str);
  // 消息已复制，释放临时字符串并把三元组所有权交还解释器。
  Py_DECREF(pvalue_str);
  PyErr_Restore(ptype, pvalue, ptraceback);

  return exc_msg;
}

// 为跨模块分发借出序列化参数的连续字节区。
std::span<std::byte const> py_bytes_as_span(PyObject *bytes)
{
  assert(bytes);
  // 该路径只接受原生 bytes，调用方保留其引用。
  assert(PyBytes_CheckExact(bytes));
  Py_ssize_t length;
  char *buf;
  // 同时获取首地址和字节数，以保留数据中间的零字节。
  [[maybe_unused]] int r = PyBytes_AsStringAndSize(
    bytes, &buf, &length);
  assert(r == 0);
  // 视图本身不增加引用计数，只能在源对象有效期间使用。
  return std::span<std::byte const>((const std::byte*)buf, size_t(length));
}

// 在目标模块的解释器中重建供反序列化的参数。
PyObject *py_bytes_from_span(std::span<std::byte const> s)
{
  // 按视图的字节长度复制，返回对象不再依赖调用方缓冲区。
  auto ret = PyBytes_FromStringAndSize(
    reinterpret_cast<const char*>(s.data()), s.size_bytes());
  assert(ret);
  return ret;
}

// 把目标模块序列化的返回值复制到独立存储。
std::vector<std::byte> py_bytes_as_vec(PyObject *bytes)
{
  assert(bytes);
  // 验证返回值符合序列化接口的原生字节类型约定。
  assert(PyBytes_CheckExact(bytes));
  Py_ssize_t length;
  char *buf;
  // 按显式长度取出二进制内容，末尾附加的零不计入结果。
  [[maybe_unused]] int r = PyBytes_AsStringAndSize(
    bytes, &buf, &length);
  assert(r == 0);
  // 在目标解释器释放原对象前完成区间复制。
  return std::vector<std::byte>{
    reinterpret_cast<const std::byte*>(buf),
    reinterpret_cast<const std::byte*>(buf) + size_t(length)};
}

// 调用方恢复自身线程状态后用结果副本构造 bytes。
PyObject *py_bytes_from_vec(const std::vector<std::byte> &s)
{
  // 每个向量元素占一字节，可直接使用元素数作为长度。
  auto ret = PyBytes_FromStringAndSize(
    reinterpret_cast<const char *>(s.data()), s.size());
  assert(ret);
  return ret;
}


namespace {
  PyObject* log_write(PyObject*, PyObject* args) {
    char* m = nullptr;
    if (PyArg_ParseTuple(args, "s", &m)) {
      auto len = strlen(m);
      if (len && m[len-1] == '\n') {
	m[len-1] = '\0';
      }
      dout(4) << m << dendl;
    }
    Py_RETURN_NONE;
  }

  PyObject* log_flush(PyObject*, PyObject*){
    Py_RETURN_NONE;
  }

  static PyMethodDef log_methods[] = {
    {"write", log_write, METH_VARARGS, "write stdout and stderr"},
    {"flush", log_flush, METH_VARARGS, "flush"},
    {nullptr, nullptr, 0, nullptr}
  };

  static PyModuleDef ceph_logger_module = {
    PyModuleDef_HEAD_INIT,
    "ceph_logger",
    nullptr,
    -1,
    log_methods,
  };
}

// 默认构造的配置表尚未收到监视器下发的选项。
PyModuleConfig::PyModuleConfig() = default;  

// 复制配置内容并保留独立的锁，此处未锁住源表。
PyModuleConfig::PyModuleConfig(PyModuleConfig &mconfig)
  : config(mconfig.config)
{}

// 释放本地配置副本，集群配置不随对象销毁。
PyModuleConfig::~PyModuleConfig() = default;


// 先等待监视器确认配置写入，再更新进程内缓存。
std::pair<int, std::string> PyModuleConfig::set_config(
    MonClient *monc,
    const std::string &module_name,
    const std::string &key, const std::optional<std::string>& val)
{
  // 补全模块命名空间，使写命令和下发回调使用同一键。
  const std::string global_key = "mgr/" + module_name + "/" + key;
  Command set_cmd;
  {
    std::ostringstream cmd_json;
    JSONFormatter jf;
    jf.open_object_section("cmd");
    // 依据可选值是否存在选择命令，显式空字符串仍走设置分支。
    if (val) {
      jf.dump_string("prefix", "config set");
      jf.dump_string("value", *val);
    } else {
      // 未提供值时请求移除该配置覆盖项。
      jf.dump_string("prefix", "config rm");
    }
    // 将配置作用域限定到管理器，模块名已包含在选项键中。
    jf.dump_string("who", "mgr");
    jf.dump_string("name", global_key);
    jf.close_section();
    // 将完整命令序列化后交给监视器客户端。
    jf.flush(cmd_json);
    set_cmd.run(monc, cmd_json.str());
  }
  // 等待命令完成期间不占用配置锁，允许配置下发并行推进。
  set_cmd.wait();

  // 只有成功应答才由这条写路径修改缓存。
  if (set_cmd.r == 0) {
    // 回填与注册表更新使用同一把锁，锁只覆盖本地修改。
    std::lock_guard l(lock);
    // 按原始请求写入文本，删除请求则移除对应键。
    if (val) {
      config[global_key] = *val;
    } else {
      config.erase(global_key);
    }
    return {0, ""};
  } else {
    if (val) {
      dout(0) << "`config set mgr " << global_key << " " << val << "` failed: "
        << cpp_strerror(set_cmd.r) << dendl;
    } else {
      dout(0) << "`config rm mgr " << global_key << "` failed: "
        << cpp_strerror(set_cmd.r) << dendl;
    }
    dout(0) << "mon returned " << set_cmd.r << ": " << set_cmd.outs << dendl;
    // 本次写入失败时把原错误码和监视器说明返回调用方。
    return {set_cmd.r, set_cmd.outs};
  }
}

  // 保存探测到的包名，首图到达前保持未启用状态。
  PyModule::PyModule(const std::string &module_name_)
    : module_name(module_name_)
  { }

PyObject* PyModule::init_ceph_logger()
{
  auto py_logger = PyModule_Create(&ceph_logger_module);
  PySys_SetObject("stderr", py_logger);
  PySys_SetObject("stdout", py_logger);
  return py_logger;
}

// module-independent sink for the Python root-logger fallback; the Python
// side maps the record's level to a ceph debug level, so the usual
// subsystem gating applies per record
static PyObject*
ceph_mgr_log(PyObject *self, PyObject *args)
{
  int level = 0;
  char *record = nullptr;
  if (!PyArg_ParseTuple(args, "is:mgr_log", &level, &record)) {
    return nullptr;
  }
  if (level < 0) {
    level = 0;
  }
#undef dout_prefix
#define dout_prefix *_dout
  dout(ceph::dout::need_dynamic(level)) << record << dendl;
#undef dout_prefix
#define dout_prefix *_dout << "mgr[py] "
  Py_RETURN_NONE;
}

// 创建 Python 插件导入的内建扩展模块。
PyObject* PyModule::init_ceph_module()
{
  static PyMethodDef module_methods[] = {
    {"mgr_log", ceph_mgr_log, METH_VARARGS,
     "log a preformatted record to the mgr daemon log at a debug level"},
    {nullptr, nullptr, 0, nullptr}
  };
  static PyModuleDef ceph_module_def = {
    PyModuleDef_HEAD_INIT,
    "ceph_module",
    nullptr,
    -1,
    module_methods,
    nullptr,
    nullptr,
    nullptr,
    nullptr
  };
  // 模块对象是各包装类型的发布入口，创建失败会触发断言。
  PyObject *ceph_module = PyModule_Create(&ceph_module_def);
  ceph_assert(ceph_module != nullptr);
  // 将主备基类与地图类型一同暴露给 mgr_module。
  std::map<const char*, PyTypeObject*> classes{
    {{"BaseMgrModule", &BaseMgrModuleType},
     {"BaseMgrStandbyModule", &BaseMgrStandbyModuleType},
     {"BasePyOSDMap", &BasePyOSDMapType},
     {"BasePyOSDMapIncremental", &BasePyOSDMapIncrementalType},
     {"BasePyCRUSH", &BasePyCRUSHType}}
  };
  // 逐类安装通用对象分配器并准备类型描述。
  for (auto [name, type] : classes) {
    type->tp_new = PyType_GenericNew;
    // 基类无法就绪会中止进程，不能继续导入依赖它的插件。
    if (PyType_Ready(type) < 0) {
      ceph_abort();
    }
    // 成功加入模块时接口接管一个引用，先为此增加计数。
    Py_INCREF(type);

    PyModule_AddObject(ceph_module, name, (PyObject *)type);
  }
  return ceph_module;
}

// 选择解释器并加载插件声明，实例化留给角色启动阶段。
int PyModule::load(PyThreadState *pMainThreadState)
{
  // 解释器选择依赖注册表在释放全局锁时保存的主线程状态。
  ceph_assert(pMainThreadState != nullptr);

  // 读取要求隔离运行的包名列表。
  const auto subinterpreter_modules_opt = g_conf().get_val<std::string>(
    "mgr_subinterpreter_modules"
  );
  auto subinterpreter_modules = ceph::split(subinterpreter_modules_opt);
  // 只有通配符和本包名都未命中时才共享主解释器。
  use_main_interpreter = std::count(
    subinterpreter_modules.begin(), subinterpreter_modules.end(), "*"
  ) == 0 && std::count(
    subinterpreter_modules.begin(), subinterpreter_modules.end(), module_name
  ) == 0;

  if (use_main_interpreter) {
    // Use main interpreter
    derr << "Loading module " << module_name << " in main interpreter" << dendl;
    // 记录当前线程与主解释器状态的关联。
    pMyThreadState.set(pMainThreadState);
  } else {
    // Configure sub-interpreter
    derr << "Loading module " << module_name << " in sub-interpreter" << dendl;
    // 借主线程状态取解释器锁，创建子解释器后再退出此作用域。
    SafeThreadState sts(pMainThreadState);
    Gil gil(sts);

    // 新建解释器会切换当前 Python 线程状态。
    auto thread_state = Py_NewInterpreter();
    // 无法建立隔离环境时终止此包的加载，不回退到主解释器。
    if (thread_state == nullptr) {
      derr << "Failed to create python sub-interpreter for '" << module_name << '"' << dendl;
      return -EINVAL;
    } else {
      // 保存子解释器状态，后续导入和实例调用均以它为准。
      pMyThreadState.set(thread_state);
    }
  }

  // Environment is all good, import the external module
  {
    // 在所选解释器内持锁执行导入，提前返回也会退出该作用域。
    Gil gil(pMyThreadState);

    int r;

    // 跨模块调用依赖本解释器的序列化工具，导入失败即停止。
    pPickleModule = PyImport_ImportModule("pickle");
    if (!pPickleModule) {
      derr << "Unable to load pickle" << dendl;
      return -EINVAL;
    }

    // 主类是必需入口，即使只准备运行备实例也先查它。
    r = load_subclass_of("MgrModule", &pClass);
    // 将基类查找或插件导入的错误码原样交给注册表。
    if (r) {
      derr << "Class not found in module '" << module_name << "'" << dendl;
      return r;
    }

    // 命令表校验失败时直接退出，模块仍标为未加载。
    r = load_commands();
    if (r != 0) {
      derr << "Missing or invalid COMMANDS attribute in module '"
          << module_name << "'" << dendl;
      // 留下独立于 Python 异常状态的错误说明。
      error_string = "Missing or invalid COMMANDS attribute";
      return r;
    }

    // 先让基类补齐通用选项，再从主类读取完整定义。
    register_options(pClass);
    r = load_options();
    // 选项表无效时即使已有命令描述也不标为加载成功。
    if (r != 0) {
      derr << "Missing or invalid MODULE_OPTIONS attribute in module '"
          << module_name << "'" << dendl;
      error_string = "Missing or invalid MODULE_OPTIONS attribute";
      return r;
    }

    // 此处未检查订阅解析的返回码，解析错误不阻止后续加载。
    load_notify_types();

    // We've imported the module and found a MgrModule subclass, at this
    // point the module is considered loaded.  It might still not be
    // runnable though, can_run populated later...
    // 主类和必要声明已经可用，此时尚未执行依赖自检。
    loaded = true;

    // 备类是可选入口，缺失不撤销主类加载结果。
    r = load_subclass_of("MgrStandbyModule", &pStandbyClass);
    if (!r) {
      dout(4) << "Standby mode available in module '" << module_name
              << "'" << dendl;
      // 给备类也注册通用选项，主类的选项表已单独保存。
      register_options(pStandbyClass);
    } else {
      dout(4) << "Standby mode not provided by module '" << module_name
              << "'" << dendl;
    }

    // Populate can_run by interrogating the module's callback that
    // may check for dependencies etc
    // 直接调用主类方法检查依赖，无需先构造运行实例。
    PyObject *pCanRunTuple = PyObject_CallMethod(pClass,
      const_cast<char*>("can_run"), const_cast<char*>("()"));
    // 空指针表示调用抛错，与正常返回否定结果分开处理。
    if (pCanRunTuple != nullptr) {
      // 只接受由布尔值和原因文本组成的二元组。
      if (PyTuple_Check(pCanRunTuple) && PyTuple_Size(pCanRunTuple) == 2) {
        // 两个元素都是借用引用，读取期间须保留外层元组。
        PyObject *pCanRun = PyTuple_GetItem(pCanRunTuple, 0);
        PyObject *can_run_str = PyTuple_GetItem(pCanRunTuple, 1);
        // 元素类型错误时记录协议错误并按自检失败处理。
        if (!PyBool_Check(pCanRun) || !PyUnicode_Check(can_run_str)) {
          derr << "Module " << get_name()
               << " returned wrong type in can_run" << dendl;
          error_string = "wrong type returned from can_run";
          can_run = false;
        } else {
          // 按布尔单例判定，否定时复制模块提供的原因。
          can_run = (pCanRun == Py_True);
          if (!can_run) {
            error_string = PyUnicode_AsUTF8(can_run_str);
            dout(4) << "Module " << get_name()
                    << " reported that it cannot run: "
                    << error_string << dendl;
          }
        }
      } else {
        derr << "Module " << get_name()
             << " returned wrong type in can_run" << dendl;
        // 返回形状错误也只影响运行资格。
        error_string = "wrong type returned from can_run";
        can_run = false;
      }

      // 原因文本已复制，释放持有两个元素的元组。
      Py_DECREF(pCanRunTuple);
    } else {
      derr << "Exception calling can_run on " << get_name() << dendl;
      // 在退出解释器上下文前消费异常，此分支只把自检结果置假。
      derr << handle_pyerror(true, get_name(), "PyModule::load") << dendl;
      can_run = false;
    }
  }
  // 返回成功表示主类加载流程结束，不能据此推断服务已启动。
  return 0;
}

// 用统一的列表与字典校验遍历命令或选项声明。
int PyModule::walk_dict_list(
    const std::string &attr_name,
    std::function<int(PyObject*)> fn)
{
  // 按传入的属性名从主类取得列表的新引用。
  PyObject *command_list = PyObject_GetAttrString(pClass, attr_name.c_str());
  // 缺少必需声明时无法执行逐项转换。
  if (command_list == nullptr) {
    derr << "Module " << get_name() << " has missing " << attr_name
         << " member" << dendl;
    return -EINVAL;
  }
  // 拒绝用单个字典代替声明列表。
  if (!PyObject_TypeCheck(command_list, &PyList_Type)) {
    // Relatively easy mistake for human to make, e.g. defining COMMANDS
    // as a {} instead of a []
    derr << "Module " << get_name() << " has " << attr_name
         << " member of wrong type (should be a list)" << dendl;
    return -EINVAL;
  }

  // Invoke fn on each item in the list
  int r = 0;
  const size_t list_size = PyList_Size(command_list);
  // 按声明顺序遍历，当前元素的生命周期由列表维持。
  for (size_t i = 0; i < list_size; ++i) {
    PyObject *command = PyList_GetItem(command_list, i);
    ceph_assert(command != nullptr);

    // 非字典直接返回错误，之前已追加的条目不会回滚。
    if (!PyDict_Check(command)) {
      derr << "Module " << get_name() << " has non-dict entry "
           << "in " << attr_name << " list" << dendl;
      return -EINVAL;
    }

    // 由具体回调将借用的字典转换为 C++ 描述。
    r = fn(command);
    // 首次转换失败即停止，保留返回码并走列表释放路径。
    if (r != 0) {
      break;
    }
  }
  // 正常遍历和回调中断都在此释放列表引用。
  Py_DECREF(command_list);

  return r;
}

// 调用指定类的注册钩子补齐通用选项和默认值。
int PyModule::register_options(PyObject *cls)
{
  PyObject *pRegCmd = PyObject_CallMethod(
    cls,
    const_cast<char*>("_register_options"), const_cast<char*>("(s)"),
      module_name.c_str());
  // 钩子的副作用已写入类属性，无需保留返回对象。
  if (pRegCmd != nullptr) {
    Py_DECREF(pRegCmd);
  } else {
    derr << "Exception calling _register_options on " << get_name()
         << dendl;
    // 记录钩子异常后仍返回零，后续读取决定声明是否可用。
    derr << handle_pyerror(true, module_name, "PyModule::register_options") << dendl;
  }
  return 0;
}

// 从主类建立通知过滤集合，缺省时允许没有订阅。
int PyModule::load_notify_types()
{
  PyObject *ls = PyObject_GetAttrString(pClass, "NOTIFY_TYPES");
  // 区分缺少可选属性和读取属性期间发生的其他异常。
  if (ls == nullptr) {
    // NOTIFY_TYPES is optional - clear expected AttributeError
    // 清除预期的属性缺失异常，避免干扰后续 Python 调用。
    if (PyErr_ExceptionMatches(PyExc_AttributeError)) {
      PyErr_Clear();
      dout(10) << "Module " << get_name() << " has no NOTIFY_TYPES member" << dendl;
      return 0;
    }
    // Unexpected error - report it
    derr << "Error getting NOTIFY_TYPES from " << get_name() << ": "
         // 其他异常先转成文本，再向调用方返回解析失败。
         << handle_pyerror(true, module_name, "load_notify_types") << dendl;
    return -EINVAL;
  }
  // 订阅必须以列表给出，单个字符串也会被拒绝。
  if (!PyObject_TypeCheck(ls, &PyList_Type)) {
    // Relatively easy mistake for human to make, e.g. defining COMMANDS
    // as a {} instead of a []
    derr << "Module " << get_name() << " has NOTIFY_TYPES that is not a list" << dendl;
    return -EINVAL;
  }

  const size_t list_size = PyList_Size(ls);
  // 逐项检查事件名，集合只保存复制后的字符串。
  for (size_t i = 0; i < list_size; ++i) {
    PyObject *notify_type = PyList_GetItem(ls, i);
    ceph_assert(notify_type != nullptr);

    // 遇到非字符串立即退出，已插入的事件名仍然保留。
    if (!PyObject_TypeCheck(notify_type, &PyUnicode_Type)) {
      derr << "Module " << get_name() << " has non-string entry in NOTIFY_TYPES list"
	   << dendl;
      return -EINVAL;
    }

    // 重复事件名合并为一项，分发时只检查是否存在。
    notify_types.insert(PyUnicode_AsUTF8(notify_type));
  }
  // 完整遍历后释放属性引用。
  Py_DECREF(ls);
  dout(10) << "Module " << get_name() << " notify_types " << notify_types << dendl;

  return 0;
}

// 让 Python 收集命令，再转换为服务端可以匹配的描述。
int PyModule::load_commands()
{
  // 注册钩子接收包名，可将装饰器声明汇入类命令表。
  PyObject *pRegCmd = PyObject_CallMethod(pClass,
      const_cast<char*>("_register_commands"), const_cast<char*>("(s)"),
      module_name.c_str());
  // 只使用钩子对类的修改，成功时丢弃返回值。
  if (pRegCmd != nullptr) {
    Py_DECREF(pRegCmd);
  } else {
    derr << "Exception calling _register_commands on " << get_name()
         << dendl;
    // 钩子异常被记录后仍尝试读取已有命令表。
    derr << handle_pyerror(true, module_name, "PyModule::load_commands") << dendl;
  }

  // 每个字典生成一条内部命令，列表校验错误向加载层传播。
  int r = walk_dict_list("COMMANDS", [this](PyObject *pCommand) -> int {
    ModuleCommand command;

    // 命令语法是必填项，缺键触发断言。
    PyObject *pCmd = PyDict_GetItemString(pCommand, "cmd");
    ceph_assert(pCmd != nullptr);
    command.cmdstring = PyUnicode_AsUTF8(pCmd);

    dout(20) << "loaded command " << command.cmdstring << dendl;

    // 复制随命令公布的帮助文本，脱离 Python 字典的生命周期。
    PyObject *pDesc = PyDict_GetItemString(pCommand, "desc");
    ceph_assert(pDesc != nullptr);
    command.helpstring = PyUnicode_AsUTF8(pDesc);

    // 保留命令要求的权限，供服务端检查会话。
    PyObject *pPerm = PyDict_GetItemString(pCommand, "perm");
    ceph_assert(pPerm != nullptr);
    command.perm = PyUnicode_AsUTF8(pPerm);

    // 缺省不轮询，提供 poll 时按 Python 真值判断。
    command.polling = false;
    if (PyObject *pPoll = PyDict_GetItemString(pCommand, "poll");
	pPoll && PyObject_IsTrue(pPoll)) {
      command.polling = true;
    }

    // 将命令绑定到当前包，后续按此名称查找运行实例。
    command.module_name = module_name;

    // 保留声明顺序，后续条目失败不会清除已追加项。
    commands.push_back(std::move(command));

    return 0;
  });

  dout(10) << "loaded " << commands.size() << " commands" << dendl;

  return r;
}

// 解析选项声明并按短名保存供信标和类型转换使用。
int PyModule::load_options()
{
  // 对每个选项构造独立描述，避免跨项沿用可选字段。
  int r = walk_dict_list("MODULE_OPTIONS", [this](PyObject *pOption) -> int {
    MgrMap::ModuleOption option;
    PyObject *p;
    // 名称是必填键，也是最终写入选项表的索引。
    p = PyDict_GetItemString(pOption, "name");
    ceph_assert(p != nullptr);
    option.name = PyUnicode_AsUTF8(p);
    // 缺少类型或类型名无法识别时沿用字符串类型。
    option.type = Option::TYPE_STR;
    p = PyDict_GetItemString(pOption, "type");
    if (p && PyObject_TypeCheck(p, &PyUnicode_Type)) {
      std::string s = PyUnicode_AsUTF8(p);
      // 通过 Ceph 选项类型表解析，负值表示未匹配。
      int t = Option::str_to_type(s);
      if (t >= 0) {
	option.type = t;
      }
    }
    p = PyDict_GetItemString(pOption, "level");
    // 仅接受整数级别，其余情况使用高级选项级别。
    if (p && PyLong_Check(p)) {
      long v = PyLong_AsLong(p);
      option.level = static_cast<Option::level_t>(v);
    } else {
      option.level = Option::level_t::LEVEL_ADVANCED;
    }
    // 简介和长说明分别校验，只复制字符串字段。
    p = PyDict_GetItemString(pOption, "desc");
    if (p && PyObject_TypeCheck(p, &PyUnicode_Type)) {
      option.desc = PyUnicode_AsUTF8(p);
    }
    p = PyDict_GetItemString(pOption, "long_desc");
    if (p && PyObject_TypeCheck(p, &PyUnicode_Type)) {
      option.long_desc = PyUnicode_AsUTF8(p);
    }
    // 默认值先转成文本，使不同 Python 类型共用传输格式。
    p = PyDict_GetItemString(pOption, "default");
    if (p) {
      auto q = PyObject_Str(p);
      option.default_value = PyUnicode_AsUTF8(q);
      // 已复制默认值，释放字符串转换产生的新引用。
      Py_DECREF(q);
    }
    // 下界独立可选，此处只保存文本，不做范围检查。
    p = PyDict_GetItemString(pOption, "min");
    if (p) {
      auto q = PyObject_Str(p);
      option.min = PyUnicode_AsUTF8(q);
      Py_DECREF(q);
    }
    // 上界采用同样的文本表示，允许只声明单侧约束。
    p = PyDict_GetItemString(pOption, "max");
    if (p) {
      auto q = PyObject_Str(p);
      option.max = PyUnicode_AsUTF8(q);
      Py_DECREF(q);
    }
    p = PyDict_GetItemString(pOption, "enum_allowed");
    // 枚举候选必须装在列表内，逐项转成字符串。
    if (p && PyObject_TypeCheck(p, &PyList_Type)) {
      for (Py_ssize_t i = 0; i < PyList_Size(p); ++i) {
	auto q = PyList_GetItem(p, i);
	if (q) {
	  auto r = PyObject_Str(q);
	  // 用集合消除重复候选，随后释放转换结果。
	  option.enum_allowed.insert(PyUnicode_AsUTF8(r));
	  Py_DECREF(r);
	}
      }
    }
    p = PyDict_GetItemString(pOption, "see_also");
    // 遍历关联选项列表，只接受字符串名称。
    if (p && PyObject_TypeCheck(p, &PyList_Type)) {
      for (Py_ssize_t i = 0; i < PyList_Size(p); ++i) {
	auto q = PyList_GetItem(p, i);
	if (q && PyObject_TypeCheck(q, &PyUnicode_Type)) {
	  option.see_also.insert(PyUnicode_AsUTF8(q));
	}
      }
    }
    p = PyDict_GetItemString(pOption, "tags");
    // 标签也按字符串集合保存，忽略其他元素。
    if (p && PyObject_TypeCheck(p, &PyList_Type)) {
      for (Py_ssize_t i = 0; i < PyList_Size(p); ++i) {
	auto q = PyList_GetItem(p, i);
	if (q && PyObject_TypeCheck(q, &PyUnicode_Type)) {
	  option.tags.insert(PyUnicode_AsUTF8(q));
	}
      }
    }
    p = PyDict_GetItemString(pOption, "runtime");
    // 仅显式布尔值可以改写运行期可变标志。
    if (p && PyObject_TypeCheck(p, &PyBool_Type)) {
      // 真值允许动态调整，保留其余标志位。
      if (p == Py_True) {
	option.flags |= Option::FLAG_RUNTIME;
      }
      // 假值只清除运行期标志。
      if (p == Py_False) {
	option.flags &= ~Option::FLAG_RUNTIME;
      }
    }
    dout(20) << "loaded module option " << option.name << dendl;
    // 同名声明由后出现的描述覆盖。
    options[option.name] = std::move(option);
    return 0;
  });

  dout(10) << "loaded " << options.size() << " options" << dendl;

  return r;
}

// 在模块锁内检查选项定义是否存在，未设置值也可能命中。
bool PyModule::is_option(const std::string &option_name)
{
  std::lock_guard l(lock);
  return options.count(option_name) > 0;
}

// 根据启动时固定的类型声明恢复 Python 选项值。
PyObject *PyModule::get_typed_option_value(const std::string& name,
					   const std::string& value)
{
  // we don't need to hold a lock here because these MODULE_OPTIONS
  // are set up exactly once during startup.
  auto p = options.find(name);
  // 命中声明时由公共转换函数解释数值、布尔值或文本。
  if (p != options.end()) {
    return get_python_typed_option_value((Option::type_t)p->second.type, value);
  }
  // 未声明的名称缺少类型依据，按字符串返回。
  return PyUnicode_FromString(value.c_str());
}

// 从插件导出的符号中选取第一个符合指定基类的类型。
int PyModule::load_subclass_of(const char* base_class, PyObject** py_class)
{
  // load the base class
  // 先导入公共模块，确保两次查找都使用当前解释器中的基类。
  PyObject *mgr_module = PyImport_ImportModule("mgr_module");
  if (!mgr_module) {
    // 先保留短消息，再由完整异常处理取走回溯。
    error_string = peek_pyerror();
    derr << "Module not found: 'mgr_module'" << dendl;
    derr << handle_pyerror(true, module_name, "PyModule::load_subclass_of") << dendl;
    return -EINVAL;
  }
  // 按本次查找的主备角色取得基类引用。
  auto mgr_module_type = PyObject_GetAttrString(mgr_module, base_class);
  Py_DECREF(mgr_module);
  // 公共模块存在但未提供所需基类时返回参数错误。
  if (!mgr_module_type) {
    error_string = peek_pyerror();
    derr << "Unable to import MgrModule from mgr_module" << dendl;
    derr << handle_pyerror(true, module_name, "PyModule::load_subclass_of") << dendl;
    return -EINVAL;
  }

  // find the sub class
  // 用本机探测到的包名导入插件，执行包的初始化代码。
  PyObject *plugin_module = PyImport_ImportModule(module_name.c_str());
  if (!plugin_module) {
    // 插件导入异常统一映射为未找到，并保存原异常说明。
    error_string = peek_pyerror();
    derr << "Module not found: '" << module_name << "'" << dendl;
    derr << handle_pyerror(true, module_name, "PyModule::load_subclass_of") << dendl;
    // 导入失败时不再扫描符号，先归还基类引用。
    Py_DECREF(mgr_module_type);
    return -ENOENT;
  }
  // 借用模块命名空间，后续扫描依赖已导入模块继续存活。
  auto locals = PyModule_GetDict(plugin_module);
  Py_DECREF(plugin_module);
  PyObject *key, *value;
  Py_ssize_t pos = 0;
  // 每轮主备查找都从空结果开始。
  *py_class = nullptr;
  // 依字典迭代顺序扫描导出符号，无需约定具体子类名。
  while (PyDict_Next(locals, &pos, &key, &value)) {
    // 排除函数、常量等非类型对象。
    if (!PyType_Check(value)) {
      continue;
    }
    // 跳过不属于本轮主备继承体系的类型。
    if (!PyObject_IsSubclass(value, mgr_module_type)) {
      continue;
    }
    // 基类自身也满足子类检查，须另行排除。
    if (PyObject_RichCompareBool(value, mgr_module_type, Py_EQ)) {
      continue;
    }
    auto class_name = PyUnicode_AsUTF8(key);
    // 后续候选只记录冲突，保留首次匹配。
    if (*py_class) {
      derr << __func__ << ": ignoring '"
	   << module_name << "." << class_name << "'"
	   << ": only one '" << base_class
	   << "' class is loaded from each plugin" << dendl;
      continue;
    }
    // 保存字典迭代给出的借用指针，此处没有增加引用计数。
    *py_class = value;
    dout(4) << __func__ << ": found class: '"
	    << module_name << "." << class_name << "'" << dendl;
  }
  // 遍历完毕即可释放查找时取得的基类引用。
  Py_DECREF(mgr_module_type);

  // 未匹配时返回参数错误，由加载层区分必需主类和可选备类。
  return *py_class ? 0 : -EINVAL;
}

// 清理加载期间记录的 Python 对象和线程状态。
PyModule::~PyModule()
{
  // 创建线程状态前就失败的模块跳过解释器清理。
  if (pMyThreadState.ts != nullptr) {
    // 为执行析构的线程取得对应解释器的锁。
    Gil gil(pMyThreadState, true);
    // 逐个递减非空指针的引用计数，兼容只完成部分加载的情况。
    Py_XDECREF(pClass);
    Py_XDECREF(pStandbyClass);
    Py_XDECREF(pPickleModule);
    // 仅在使用主解释器的分支调用结束接口，子解释器分支会跳过该调用。
    if (use_main_interpreter) {
      Py_EndInterpreter(pMyThreadState.ts);
    }
    // 清空保存的线程状态指针。
    pMyThreadState.ts = nullptr;
  }
}

int PyModule::perf_counter_build(CephContext *cct) {
  ceph_assert(perfcounter == nullptr);
  PerfCountersBuilder pcb(cct, "mgr_module_" + get_name(), l_pym_first, l_pym_last);
  pcb.add_u64_avg(l_pym_notify_avg_usec, "notify_avg_usec", "Average time spent in notify calls", "nsec", 0);
  pcb.add_u64_avg(l_pym_cmd_avg_usec, "cmd_avg_usec", "Average time spent in command calls", "csec", 0);
  pcb.add_u64(l_pym_alive, "alive", "Is the module alive?", "aliv", 0, uint64_t(1));
  pcb.add_u64(l_pym_cpu_usage, "cpu_usage", "CPU usage in percent", "cpu", 0, uint64_t(100));
  pcb.add_u64(l_pym_mem_rss_change, "mem_rss_change", "Memory RSS change in bytes", "", 0);
  pcb.add_u64(l_pym_mem_rss_current, "mem_rss_current", "Memory RSS current in bytes", "", 0);
  pcb.add_u64(l_pym_serve_cpu_usage, "serve_cpu_usage", "Serve thread CPU usage in percent", "cpu", 0, uint64_t(100));
  perfcounter = std::unique_ptr<PerfCounters>(pcb.create_perf_counters());
  cct->get_perfcounters_collection()->add(perfcounter.get());

  return 0;
}