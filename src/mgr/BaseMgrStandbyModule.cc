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


#include "BaseMgrStandbyModule.h"

#include "StandbyPyModules.h"
#include "PyFormatter.h"
#include "common/debug.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr

using std::string;

// Python 备用实例只保存当前备用模块的入口，升主由注册表另建活动实例。
typedef struct {
  PyObject_HEAD
  // 借用 StandbyPyModule::load 封装的指针，生命周期由原生侧管理。
  StandbyPyModule *this_module;
} BaseMgrStandbyModule;

// 提供按子类大小分配实例的初始槽位，注册时会换成 PyType_GenericNew。
static PyObject *
BaseMgrStandbyModule_new(PyTypeObject *type, PyObject *args, PyObject *kwds)
{
    BaseMgrStandbyModule *self;

    // 仅分配固定大小的对象，模块指针留给初始化槽绑定。
    self = (BaseMgrStandbyModule *)type->tp_alloc(type, 0);

    return (PyObject *)self;
}

// 将备用模块传入的单个胶囊绑定到 Python 实例。
static int
BaseMgrStandbyModule_init(BaseMgrStandbyModule *self, PyObject *args, PyObject *kwds)
{
    PyObject *this_module_capsule = nullptr;
    static const char *kwlist[] = {"this_module", NULL};

    // 位置参数和关键字参数共用 this_module 名称，解析失败保留 Python 异常。
    if (! PyArg_ParseTupleAndKeywords(args, kwds, "O",
                                      const_cast<char**>(kwlist),
                                      &this_module_capsule)) {
        return -1;
    }

    // 按创建时的匿名胶囊约定取出指针，空值违反加载约定。
    self->this_module = static_cast<StandbyPyModule*>(PyCapsule_GetPointer(
        this_module_capsule, nullptr));
    ceph_assert(self->this_module);

    return 0;
}

// 返回本进程配置中的管理器标识，主用实例另由 MgrMap 指定。
static PyObject*
ceph_get_mgr_id(BaseMgrStandbyModule *self, PyObject *args)
{
  return PyUnicode_FromString(g_conf()->name.get_id().c_str());
}

// 从备用侧可见的模块配置中读取选项，允许实例级覆盖。
static PyObject*
ceph_get_module_option(BaseMgrStandbyModule *self, PyObject *args)
{
  char *what = nullptr;
  char *prefix = nullptr;
  // 只要求选项名，第二个字符串指定优先查询的前缀。
  if (!PyArg_ParseTuple(args, "s|s:ceph_get_module_option", &what, &prefix)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }
  // 查询共享配置前让出 GIL，避免持有解释器锁等待配置锁。
  PyThreadState *tstate = PyEval_SaveThread();
  std::string final_key;
  std::string value;
  bool found = false;
  // 只要传入前缀就先查组合键，底层还会补上模块命名空间。
  if (prefix) {
    final_key = std::string(prefix) + "/" + what;
    found = self->this_module->get_config(final_key, &value);
  }
  // 以是否找到键决定回退，显式配置的空串仍能覆盖通用值。
  if (!found) {
    final_key = what;
    found = self->this_module->get_config(final_key, &value);
  }
  // 恢复发起线程后才可转换类型或返回 Python 单例。
  PyEval_RestoreThread(tstate);
  // 命中时用原选项名匹配类型声明，前缀只影响取值。
  if (found) {
    dout(10) << __func__ << " " << final_key << " found: " << value
	     << dendl;
    return self->this_module->py_module->get_typed_option_value(what, value);
  } else {
    if (prefix) {
      dout(4) << __func__ << " [" << prefix << "/]" << what << " not found "
	      << dendl;
    } else {
      dout(4) << __func__ << " " << what << " not found " << dendl;
    }
    // 两级都未命中时留给 Python 层选择默认值。
    Py_RETURN_NONE;
  }
}

// 读取本机原生配置，备用接口直接返回字符串。
static PyObject*
ceph_option_get(BaseMgrStandbyModule *self, PyObject *args)
{
  char *what = nullptr;
  // 选项名无法解析时将参数异常传回调用方。
  if (!PyArg_ParseTuple(args, "s:ceph_option_get", &what)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  std::string value;
  // 从进程配置取值，不拼接模块路径。
  int r = g_conf().get_val(string(what), &value);
  // 成功时即使值为空也返回字符串。
  if (r >= 0) {
    dout(10) << "ceph_option_get " << what << " found: " << value << dendl;
    return PyUnicode_FromString(value.c_str());
  } else {
    dout(4) << "ceph_option_get " << what << " not found " << dendl;
    // 读取失败统一表现为 None。
    Py_RETURN_NONE;
  }
}

// 备用模块向 MON 同步读取本模块的持久键值。
static PyObject*
ceph_store_get(BaseMgrStandbyModule *self, PyObject *args)
{
  char *what = nullptr;
  // 只接受模块内的相对键名。
  if (!PyArg_ParseTuple(args, "s:ceph_store_get", &what)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // Drop GIL for blocking mon command execution
  // 等待 MON 回复期间允许其他模块线程执行 Python。
  PyThreadState *tstate = PyEval_SaveThread();

  std::string value;
  // 下层补齐模块前缀并等待 config-key get，缺键和其他命令错误均返回假。
  bool found = self->this_module->get_store(what, &value);

  // 无论是否命中，都先恢复调用线程再构造返回对象。
  PyEval_RestoreThread(tstate);

  // 成功读取的空串与查询失败返回的 None 可区分。
  if (found) {
    dout(10) << "ceph_store_get " << what << " found: " << value.c_str() << dendl;
    return PyUnicode_FromString(value.c_str());
  } else {
    dout(4) << "ceph_store_get " << what << " not found " << dendl;
    Py_RETURN_NONE;
  }
}

// 按模块名读取最近收到的 MgrMap.services，主用端尚未发布时返回空串。
static PyObject*
ceph_get_active_uri(BaseMgrStandbyModule *self, PyObject *args)
{
  return PyUnicode_FromString(self->this_module->get_active_uri().c_str());
}

static PyObject*
ceph_log(BaseMgrStandbyModule *self, PyObject *args)
{
  char *record = nullptr;
  if (!PyArg_ParseTuple(args, "s:log", &record)) {
    return nullptr;
  }

  ceph_assert(self->this_module);

  self->this_module->log(record);

  Py_RETURN_NONE;
}

// 备用状态接口只从本地 MonClient 提取地址。
static PyObject*
ceph_standby_state_get(BaseMgrStandbyModule *self, PyObject *args)
{
  char *whatc = NULL;
  // 接受与主用接口一致的可变标志，此处每次都新建结果。
  int get_mutable = 0;
  // 状态名必填，参数错误直接沿用解析器异常。
  if (!PyArg_ParseTuple(args, "s|i:ceph_state_get", &whatc, &get_mutable)) {
    return NULL;
  }
  std::string what(whatc);

  // 构造时就会分配 Python 字典，必须早于释放 GIL。
  PyFormatter f;

  // Drop the GIL, as most of the following blocks will block on
  // a mutex -- they are all responsible for re-taking the GIL before
  // touching the PyFormatter instance or returning from the function.
  // 先让出解释器锁再读取地址，退出时会在格式器析构前恢复。
  without_gil_t no_gil;

  // 仅 mgr_ips 有备用实现，不依赖主用端的 DaemonServer。
  if (what == "mgr_ips") {
    // 复制本机地址向量后再进入 Python 构造结果。
    entity_addrvec_t myaddrs = self->this_module->get_myaddrs();
    // 内层守卫临时恢复 GIL，覆盖容器创建和返回引用的获取。
    with_gil_t with_gil{no_gil};
    // 将地址列表放入根字典的 ips 字段。
    f.open_array_section("ips");
    std::set<std::string> did;
    // 按原地址顺序提取纯 IP，去掉端口等连接信息。
    for (auto& i : myaddrs.v) {
      std::string ip = i.ip_only_to_str();
      // 同一 IP 可能对应多种协议，只追加首次出现的值。
      if (auto [where, inserted] = did.insert(ip); inserted) {
	f.dump_string("ip", ip);
      }
    }
    // 退回根字典并为调用方保留独立引用。
    f.close_section();
    return f.get();
  } else {
    derr << "Python module requested unknown data '" << what << "'" << dendl;
    // 未知状态也要在持有 GIL 时返回 None。
    with_gil_t with_gil{no_gil};
    Py_RETURN_NONE;
  }
}


// 备用基类只注册有限的查询和日志入口，没有主用端的命令提交接口。
PyMethodDef BaseMgrStandbyModule_methods[] = {
  {"_ceph_get", (PyCFunction)ceph_standby_state_get, METH_VARARGS,
   "Get a cluster object (standby)"},

  {"_ceph_get_mgr_id", (PyCFunction)ceph_get_mgr_id, METH_NOARGS,
   "Get the name of the Mgr daemon where we are running"},

  {"_ceph_get_module_option", (PyCFunction)ceph_get_module_option, METH_VARARGS,
   "Get a module configuration option value"},

  {"_ceph_get_option", (PyCFunction)ceph_option_get, METH_VARARGS,
   "Get a native configuration option value"},

  {"_ceph_get_store", (PyCFunction)ceph_store_get, METH_VARARGS,
   "Get a KV store value"},

  {"_ceph_get_active_uri", (PyCFunction)ceph_get_active_uri, METH_NOARGS,
   "Get the URI of the active instance of this module, if any"},

  {"_ceph_log", (PyCFunction)ceph_log, METH_VARARGS,
   "Emit a log message"},

  {NULL, NULL, 0, NULL}
};

// 描述 ceph_module 导出的备用基类，实例空间包含原生模块指针。
PyTypeObject BaseMgrStandbyModuleType = {
  PyVarObject_HEAD_INIT(NULL, 0)
  "ceph_module.BaseMgrStandbyModule", /* tp_name */
  sizeof(BaseMgrStandbyModule),     /* tp_basicsize */
  0,                         /* tp_itemsize */
  0,                         /* tp_dealloc */
  0,                         /* tp_print */
  0,                         /* tp_getattr */
  0,                         /* tp_setattr */
  0,                         /* tp_compare */
  0,                         /* tp_repr */
  0,                         /* tp_as_number */
  0,                         /* tp_as_sequence */
  0,                         /* tp_as_mapping */
  0,                         /* tp_hash */
  0,                         /* tp_call */
  0,                         /* tp_str */
  0,                         /* tp_getattro */
  0,                         /* tp_setattro */
  0,                         /* tp_as_buffer */
  // 允许 Python 的 MgrStandbyModule 继续派生。
  Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,        /* tp_flags */
  "ceph-mgr Standby Python Plugin", /* tp_doc */
  0,                         /* tp_traverse */
  0,                         /* tp_clear */
  0,                         /* tp_richcompare */
  0,                         /* tp_weaklistoffset */
  0,                         /* tp_iter */
  0,                         /* tp_iternext */
  // 由类型初始化把备用方法表暴露给子类。
  BaseMgrStandbyModule_methods,     /* tp_methods */
  0,                         /* tp_members */
  0,                         /* tp_getset */
  0,                         /* tp_base */
  0,                         /* tp_dict */
  0,                         /* tp_descr_get */
  0,                         /* tp_descr_set */
  0,                         /* tp_dictoffset */
  // 分配完成后由此槽接收备用实例胶囊。
  (initproc)BaseMgrStandbyModule_init,                         /* tp_init */
  0,                         /* tp_alloc */
  BaseMgrStandbyModule_new,     /* tp_new */
};
