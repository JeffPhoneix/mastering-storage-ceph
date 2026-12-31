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

/**
 * The interface we present to python code that runs within
 * ceph-mgr.  This is implemented as a Python class from which
 * all modules must inherit -- access to the Ceph state is then
 * available as methods on that object.
 */

#include "Python.h"

#include "Mgr.h"

#include "mon/MonClient.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "common/version.h"
#include "mgr/Types.h"

#include "PyUtil.h"
#include "BaseMgrModule.h"
#include "Gil.h"

#include <algorithm>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr

#define PLACEHOLDER ""

using std::list;
using std::string;
using namespace std::literals;

// 主用模块的 Python 基类把实例方法连接到原生模块及其共享服务。
typedef struct {
  PyObject_HEAD
  // 借用主用模块集合，命令提交、状态查询和通知都经由它。
  ActivePyModules *py_modules;
  // 借用当前实例，用其模块名隔离存储、健康检查和服务地址。
  ActivePyModule *this_module;
} BaseMgrModule;

// 将原生命令的完成回调接到 Python 结果对象，再按标签通知订阅者。
class MonCommandCompletion : public Context
{
  // 借用活动模块集合，完成阶段仍需它分发通知。
  ActivePyModules *py_modules;
  // 在命令在途期间持有结果对象，置空表示已交还引用。
  PyObject *python_completion;
  // 复制通知标识，避免异步完成时继续引用 Python 参数中的字符地址。
  const std::string tag;
  // 保存提交线程的绑定，完成线程据此找到原解释器。
  SafeThreadState pThreadState;

public:
  // 接收命令的状态说明，作为 complete 的第三个参数。
  std::string outs;
  // 保存输出数据，直至回调将其转成 Python 字符串。
  bufferlist outbl;

  // 在提交线程仍持有 GIL 时固定结果对象和解释器来源。
  MonCommandCompletion(
      ActivePyModules *py_modules_, PyObject* ev,
      const std::string &tag_, PyThreadState *ts_)
    : py_modules(py_modules_), python_completion(ev),
      tag(tag_), pThreadState(ts_)
  {
    // 结果对象必须存在，解析参数所得的借用引用不足以跨越异步执行。
    ceph_assert(python_completion != nullptr);
    // 增持一次引用，由正常完成或提前销毁路径二选一释放。
    Py_INCREF(python_completion);
  }

  // 回收未执行 finish 就被删除的上下文，例如目标编号解析失败。
  ~MonCommandCompletion() override
  {
    // 正常完成已经清空指针，此时无需再进入解释器。
    if (python_completion) {
      // Usually do this in finish(): this path is only for if we're
      // being destroyed without completing.
      // 删除可能发生在已让出 GIL 的路径上，临时绑定同一解释器再减引用。
      Gil gil(pThreadState, true);
      Py_DECREF(python_completion);
      python_completion = nullptr;
    }
  }

  // 先交付命令结果，再安排订阅通知，返回后 Context::complete 会删除本对象。
  void finish(int r) override
  {
    // 同一上下文只能消费一次结果对象。
    ceph_assert(python_completion != nullptr);

    dout(10) << "MonCommandCompletion::finish()" << dendl;
    {
      // Scoped so the Gil is released before calling notify_all()
      // Create new thread state because this is called via the MonClient
      // Finisher, not the PyModules finisher.
      // 完成线程不能恢复提交线程的执行状态，只借用其解释器创建新状态。
      Gil gil(pThreadState, true);

      // 提交时只验证过方法，这里重新取出绑定到结果对象的 complete。
      auto set_fn = PyObject_GetAttrString(python_completion, "complete");
      ceph_assert(set_fn != nullptr);
      // 依次传入返回码、输出正文和状态说明，标准 CommandResult 会据此唤醒等待者。
      auto rtn = PyObject_CallFunction(set_fn, "(iss)", r, outbl.to_str().c_str(), outs.c_str());
      // 调用失败只打印 Python 异常，不重试 complete，也不跳过后续通知。
      if (rtn == nullptr) {
        PyErr_Print();
      } else {
        // 正常返回值不参与通知，释放调用产生的新引用。
        Py_DECREF(rtn);
      }
      // 在持锁范围内释放绑定方法和在途引用，防止析构时重复释放。
      Py_DECREF(set_fn);
      Py_DECREF(python_completion);
      python_completion = nullptr;
    }
    // 先释放 GIL 再进入模块集合锁，订阅者的 notify 会另行排队。
    py_modules->notify_all("command", tag);
  }
};


// 把 Python 命令按服务类型移交给 MonClient 或 Objecter。
static PyObject*
ceph_send_command(BaseMgrModule *self, PyObject *args, PyObject *kwargs)
{
  // Like mon, osd, mds
  char *type = nullptr;

  // Like "23" for an OSD or "myid" for an MDS
  char *name = nullptr;

  // JSON 描述命令，标签单独用于完成通知。
  char *cmd_json = nullptr;
  char *tag = nullptr;
  // 附加输入按字节计长，允许空指针表示未提供正文。
  char *inbuf_ptr = nullptr;
  Py_ssize_t inbuf_len = 0;
  bufferlist inbuf = {};

  // 参数顺序与 MgrModule.send_command 的原生调用对应。
  static const char * keywords[] {
    "result",
    "svc_type",
    "svc_id",
    "command",
    "tag",
    "inbuf",
    // --- kwargs star here
    "one_shot",   // whether to keep the command while we reestablish connection
    nullptr       // must be the last element
  };

  // 此入口解析 one_shot，但下面的 MON、OSD 和 PG 调用都未转交它。
  int one_shot = false;

  PyObject *completion = nullptr;
  // 输入可为 None，只有 one_shot 必须按关键字传递，解析失败保留异常。
  if (!PyArg_ParseTupleAndKeywords(args, kwargs, "Ossssz#|$p:ceph_send_command", const_cast<char**>(keywords),
        &completion, &type, &name, &cmd_json, &tag, &inbuf_ptr, &inbuf_len, &one_shot)) {
    return nullptr;
  }

  // 在让出 GIL 前按实际长度复制输入，后续可把缓冲区移交给客户端。
  if (inbuf_ptr) {
    inbuf.append(inbuf_ptr, (unsigned)inbuf_len);
  }

  // 先检查结果对象是否提供完成方法，避免异步提交后才发现接口缺失。
  auto set_fn = PyObject_GetAttrString(completion, "complete");
  // 缺少属性会直接中止进程，存在但不可调用也会触发断言。
  if (set_fn == nullptr) {
    ceph_abort();  // TODO raise python exception instead
  } else {
    ceph_assert(PyCallable_Check(set_fn));
  }
  // 检查只临时持有方法，命令上下文保留的是结果对象。
  Py_DECREF(set_fn);

  // 趁当前线程仍绑定解释器，记录线程状态并增持完成对象。
  MonCommandCompletion *command_c = new MonCommandCompletion(self->py_modules,
      completion, tag, PyThreadState_Get());

  // 提交和失败清理可能自行取锁，先分离调用线程，返回 Python 前再恢复。
  PyThreadState *tstate = PyEval_SaveThread();

  // MON 路径在命令应答和 Python 完成之间额外等待 OSDMap。
  if (std::string(type) == "mon") {

    // Wait for the latest OSDMap after each command we send to
    // the mons.  This is a heavy-handed hack to make life simpler
    // for python module authors, so that they know whenever they
    // run a command they've gt a fresh OSDMap afterwards.
    // TODO: enhance MCommand interface so that it returns
    // latest cluster map versions on completion, and callers
    // can wait for those.
    // 命令完成后由 cmd_finisher 执行此回调，保留 MON 的原始返回码。
    auto c = new LambdaContext([command_c, self](int command_r){
      // 即使命令失败也要向 MON 查询地图版本，Objecter 遇到 EAGAIN 会重查版本。
      self->py_modules->get_objecter().wait_for_latest_osdmap(
	[command_c, command_r](boost::system::error_code) {
	  // 地图追上目标版本或查询出错都能到达这里，忽略等待错误并保留命令返回码。
	  command_c->complete(command_r);
	});
    });

    // 由 MonClient 按目标名发送命令，输出直接写入在途上下文。
    self->py_modules->get_monc().start_mon_command(
        name,
        {cmd_json},
        std::move(inbuf),
        &command_c->outbl,
        &command_c->outs,
        // 用 C_OnFinisher 把后续工作和返回码转到命令队列。
        new C_OnFinisher(c, &self->py_modules->cmd_finisher));
  // OSD 命令由 Objecter 按十进制目标编号路由。
  } else if (std::string(type) == "osd") {
    std::string err;
    uint64_t osd_id = strict_strtoll(name, 10, &err);
    // 编号转换失败时尚未提交，直接析构上下文释放 Python 引用。
    if (!err.empty()) {
      delete command_c;
      string msg("invalid osd_id: ");
      msg.append("\"").append(name).append("\"");
      // 切回调用线程后设置 ValueError，调用方无需等待完成事件。
      PyEval_RestoreThread(tstate);
      PyErr_SetString(PyExc_ValueError, msg.c_str());
      return nullptr;
    }

    ceph_tid_t tid;
    // 事务号由 Objecter 填写，Python 侧通过结果对象和标签关联命令。
    self->py_modules->get_objecter().osd_command(
        osd_id,
        {cmd_json},
        std::move(inbuf),
        &tid,
	[command_c, f = &self->py_modules->cmd_finisher]
	(boost::system::error_code ec, std::string s, ceph::buffer::list bl) {
	  // 先移入两段输出，排队后完成线程即可消费并销毁上下文。
	  command_c->outs = std::move(s);
	  command_c->outbl = std::move(bl);
	  // 此处未转交 ec，Finisher 使用默认返回码零。
	  f->queue(command_c);
	});
  // Python 包装层通常改走 cephfs.mds_command2，直接调用本入口才会进入拒绝分支。
  } else if (std::string(type) == "mds") {
    string msg("cannot send command to mds via this interface: ");
    msg.append(cpp_strerror(-ENOSYS));
    // 恢复 GIL 后抛出运行时异常，此分支未提交也未删除已创建的上下文。
    PyEval_RestoreThread(tstate);
    PyErr_SetString(PyExc_RuntimeError, msg.c_str());
    return nullptr;
  // PG 路径使用完整的归置组标识定位目标。
  } else if (std::string(type) == "pg") {
    pg_t pgid;
    // 解析失败在本地撤销在途引用，不会产生异步通知。
    if (!pgid.parse(name)) {
      delete command_c;
      string msg("invalid pgid: ");
      msg.append("\"").append(name).append("\"");
      // 恢复原线程状态后才可把错误的标识报告给 Python。
      PyEval_RestoreThread(tstate);
      PyErr_SetString(PyExc_ValueError, msg.c_str());
      return nullptr;
    }

    ceph_tid_t tid;
    // 有效标识交由 Objecter 路由，完成时再将输出转给命令队列。
    self->py_modules->get_objecter().pg_command(
        pgid,
        {cmd_json},
        std::move(inbuf),
        &tid,
	[command_c, f = &self->py_modules->cmd_finisher]
	(boost::system::error_code ec, std::string s, ceph::buffer::list bl) {
	  // 移交缓冲区后才排队，此处同样未将 ec 传给 Finisher。
	  command_c->outs = std::move(s);
	  command_c->outbl = std::move(bl);
	  f->queue(command_c);
	});
    // 命令已经提交，此处却在恢复 GIL 后返回空指针，未显式设置 Python 异常。
    PyEval_RestoreThread(tstate);
    return nullptr;
  } else {
    // 未知服务没有接收方，必须自行删除上下文并报告参数错误。
    delete command_c;
    string msg("unknown service type: ");
    msg.append(type);
    // 回到原解释器后才能设置包含服务名的异常。
    PyEval_RestoreThread(tstate);
    PyErr_SetString(PyExc_ValueError, msg.c_str());
    return nullptr;
  }

  // MON 和 OSD 提交后即可返回 None，实际结果通过 complete 交付。
  PyEval_RestoreThread(tstate);
  Py_RETURN_NONE;
}

// 将模块提交的健康检查字典转换成整组替换的原生检查项。
static PyObject*
ceph_set_health_checks(BaseMgrModule *self, PyObject *args)
{
  PyObject *checks = NULL;
  // 先取单个 Python 对象，参数数量错误直接返回异常。
  if (!PyArg_ParseTuple(args, "O:ceph_set_health_checks", &checks)) {
    return NULL;
  }
  // 非字典输入直接返回，保留模块此前发布的检查。
  if (!PyDict_Check(checks)) {
    derr << __func__ << " arg not a dict" << dendl;
    Py_RETURN_NONE;
  }
  // 展开当前键值对，在本地组装新集合，空字典可清除旧检查。
  PyObject *checksls = PyDict_Items(checks);
  health_check_map_t out_checks;
  // 每个顶层键对应一个检查名，逐项收集严重度、摘要和明细。
  for (int i = 0; i < PyList_Size(checksls); ++i) {
    PyObject *kv = PyList_GET_ITEM(checksls, i);
    char *check_name = nullptr;
    PyObject *check_info = nullptr;
    // 检查名必须可解析为字符串，失败会跳过该项但未清除解析异常。
    if (!PyArg_ParseTuple(kv, "sO:pair", &check_name, &check_info)) {
      derr << __func__ << " dict item " << i
	   << " not a size 2 tuple" << dendl;
      continue;
    }
    // 缺少字段字典时无法构造这项检查，继续读取下一项。
    if (!PyDict_Check(check_info)) {
      derr << __func__ << " item " << i << " " << check_name
	   << " value not a dict" << dendl;
      continue;
    }
    // 各项独立初始化，未识别的严重度保持正常，计数默认为零。
    health_status_t severity = HEALTH_OK;
    string summary;
    list<string> detail;
    int64_t count = 0;
    // 展开本项字段，字段次序不影响最后的组装。
    PyObject *infols = PyDict_Items(check_info);
    // 逐个识别字段，未知名称只记日志。
    for (int j = 0; j < PyList_Size(infols); ++j) {
      PyObject *pair = PyList_GET_ITEM(infols, j);
      // 无法作为键值对读取的字段不参与本项汇总。
      if (!PyTuple_Check(pair)) {
	derr << __func__ << " item " << i << " pair " << j
	     << " not a tuple" << dendl;
	continue;
      }
      char *k = nullptr;
      PyObject *v = nullptr;
      // 键名解析失败只跳过当前字段，外层检查仍会继续组装。
      if (!PyArg_ParseTuple(pair, "sO:pair", &k, &v)) {
	derr << __func__ << " item " << i << " pair " << j
	     << " not a size 2 tuple" << dendl;
	continue;
      }
      string ks(k);
      // 仅字符串形式的 severity 能覆盖默认严重度。
      if (ks == "severity") {
	if (!PyUnicode_Check(v)) {
	  derr << __func__ << " check " << check_name
	       << " severity value not string" << dendl;
	  continue;
	}
	// warning 和 error 分别映射为告警和错误，其他拼写不改变初值。
	if (const string vs = PyUnicode_AsUTF8(v); vs == "warning") {
	  severity = HEALTH_WARN;
	} else if (vs == "error") {
	  severity = HEALTH_ERR;
	}
      // 摘要需要可转换为 UTF-8 的文本，类型不符时保留空摘要。
      } else if (ks == "summary") {
	if (!PyUnicode_Check(v)) {
	  derr << __func__ << " check " << check_name
	       << " summary value not [unicode] string" << dendl;
	  continue;
	} else {
	  summary = PyUnicode_AsUTF8(v);
	}
      // 计数由模块显式提供，不根据明细行数推算。
      } else if (ks == "count") {
	// 仅整数会写入计数，转换结果未经额外范围检查。
	if (PyLong_Check(v)) {
	  count = PyLong_AsLong(v);
	} else {
	  derr << __func__ << " check " << check_name
	       << " count value not int" << dendl;
	  continue;
	}
      // 明细必须是列表，单个字符串不会被拆成多条。
      } else if (ks == "detail") {
	if (!PyList_Check(v)) {
	  derr << __func__ << " check " << check_name
	       << " detail value not list" << dendl;
	  continue;
	}
	// 保留原列表顺序，逐条检查是否为文本。
	for (int k = 0; k < PyList_Size(v); ++k) {
	  PyObject *di = PyList_GET_ITEM(v, k);
	  // 非字符串只略过当前元素，其他有效明细仍会加入。
	  if (!PyUnicode_Check(di)) {
	    derr << __func__ << " check " << check_name
		 << " detail item " << k << " not a [unicode] string" << dendl;
	    continue;
	  } else {
	    // 将文本复制到原生列表，供脱离 GIL 后使用。
	    detail.push_back(PyUnicode_AsUTF8(di));
	  }
	}
      } else {
	derr << __func__ << " check " << check_name
	     << " unexpected key " << k << dendl;
      }
    }
    // 字段扫描完成才按检查名建立条目，并移交整份明细。
    auto& d = out_checks.add(check_name, severity, summary, count);
    d.detail.swap(detail);
  }

  JSONFormatter jf(true);
  dout(10) << "module " << self->this_module->get_name()
          << " health checks:\n";
  out_checks.dump(&jf);
  jf.flush(*_dout);
  *_dout << dendl;
  // 让出 GIL 后由活动模块集合加锁替换当前模块的检查。
  without_gil([&] {
    // 内容改变时下层解锁再调度 DaemonServer 上报，返回不代表 MON 已收到。
    self->py_modules->set_health_checks(self->this_module->get_name(),
					std::move(out_checks));
  });
  Py_RETURN_NONE;
}

// 允许模块主动触发与集群更新共用的通知分发路径。
static PyObject*
ceph_notify_all(BaseMgrModule *self, PyObject *args)
{
  char *type = nullptr;
  char *id = nullptr;
  // 事件类型决定缓存失效和订阅筛选，标识随通知传给模块。
  if (!PyArg_ParseTuple(args, "ss:ceph_notify_all", &type, &id)) {
    return nullptr;
  }

  // 放开 GIL 后下层持锁遍历模块，把匹配的回调排到各自的 Finisher。
  without_gil([&] {
    self->py_modules->notify_all(type, id);
  });
  // 已提交通知，但这里返回空指针且没有显式设置异常。
  return nullptr;
}

// 按状态名取得集群对象，调用方可明确要求独立的可变结果。
static PyObject*
ceph_state_get(BaseMgrModule *self, PyObject *args)
{
  char *what = NULL;
  int get_mutable = 0; // Default to False
  dout(10) << __func__ << " called" << dendl;
  // 省略第二个参数时允许尝试缓存，参数格式错误则终止查询。
  if (!PyArg_ParseTuple(args, "s|i:ceph_state_get", &what, &get_mutable)) {
    derr << __func__ << " Invalid args!" << dendl;
    return NULL;
  }
  dout(10) << __func__ << " what: " << what << " mutable: " << get_mutable << dendl;
  // 非零标志绕过缓存，缓存未命中时下层按代次决定能否回填并移交结果引用。
  return self->py_modules->cacheable_get_python(what, (bool)get_mutable).into_python();
}

// 按状态名删除本进程的 API 缓存条目。
static PyObject*
ceph_cache_map_erase(BaseMgrModule *self, PyObject *args)
{
  char *what = NULL;
  dout(10) << __func__ << " called" << dendl;
  // 参数错误分支返回假值，未显式清除解析器设置的异常。
  if (!PyArg_ParseTuple(args, "s:ceph_cache_map_erase", &what)) {
    derr << __func__ << " Invalid args!" << dendl;
    Py_RETURN_FALSE;
  }
  dout(10) << __func__ << " what: " << what << dendl;
  // 条目不存在或不可缓存均转为假，成功删除才返回真。
  if (self->py_modules->ceph_cache_map_erase(what) < 0) {
    dout(10) << __func__ << " failed to erase cache map entry: " << what << dendl;
    Py_RETURN_FALSE;
  }
  Py_RETURN_TRUE;
}


// 用同一接口查询单台主机或枚举全部主机。
static PyObject*
ceph_get_server(BaseMgrModule *self, PyObject *args)
{
  char *hostname = NULL;
  // 允许 Python 的 None 表示不限定主机。
  if (!PyArg_ParseTuple(args, "z:ceph_get_server", &hostname)) {
    return NULL;
  }

  // 非空指针走单机查询，传入空字符串也属于这一分支。
  if (hostname) {
    return self->py_modules->get_server_python(hostname);
  } else {
    // 只有省略过滤条件的 None 才触发全量枚举。
    return self->py_modules->list_servers_python();
  }
}

// 从本进程实体名提取管理器标识，区别于会话的全局编号。
static PyObject*
ceph_get_mgr_id(BaseMgrModule *self, PyObject *args)
{
  return PyUnicode_FromString(g_conf()->name.get_id().c_str());
}

// 按原生配置项声明的类型向主用模块返回当前值。
static PyObject*
ceph_option_get(BaseMgrModule *self, PyObject *args)
{
  char *what = nullptr;
  // 无法解析配置名时直接传播参数异常。
  if (!PyArg_ParseTuple(args, "s:ceph_option_get", &what)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // 先查配置定义，后续需要其类型把文本还原为 Python 值。
  const Option *opt = g_conf().find_option(string(what));
  if (opt) {
    std::string value;
    // 对已知选项读取当前值，分别翻译两种可处理的错误。
    switch (int r = g_conf().get_val(string(what), &value); r) {
    // 内存不足向 Python 报告 MemoryError。
    case -ENOMEM:
      PyErr_NoMemory();
      return nullptr;
    // 过长的值不能按正常配置返回，改报 ValueError。
    case -ENAMETOOLONG:
      PyErr_SetString(PyExc_ValueError, "value too long");
      return nullptr;
    default:
      // 除已处理错误外只接受成功，其他状态触发断言。
      ceph_assert(r == 0);
      break;
    }
    dout(10) << "ceph_option_get " << what << " found: " << value << dendl;
    // 以定义中的类型转换，避免把布尔值等一律交成文本。
    return get_python_typed_option_value(opt->type, value);
  } else {
    dout(4) << "ceph_option_get " << what << " not found " << dendl;
    // 没有配置定义时用 KeyError 指出未知名称。
    PyErr_Format(PyExc_KeyError, "option not found: %s", what);
    return nullptr;
  }
}

// 按目标实体查询原生配置，允许模块查看其他守护进程的选项。
static PyObject*
ceph_foreign_option_get(BaseMgrModule *self, PyObject *args)
{
  char *who = nullptr;
  char *what = nullptr;
  // 实体名和选项名缺一不可，解析失败不发起查询。
  if (!PyArg_ParseTuple(args, "ss:ceph_foreign_option_get", &who, &what)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }
  // 下层优先按本地配置图解析实体，缺少可用配置图时改向 MON 发出 config get。
  return self->py_modules->get_foreign_config(who, what);
}

// 查询指定模块的选项，可优先使用实例专属值。
static PyObject*
ceph_get_module_option(BaseMgrModule *self, PyObject *args)
{
  char *module = nullptr;
  char *key = nullptr;
  char *prefix = nullptr;
  // 模块名与键名必填，末尾可附加实例前缀。
  if (!PyArg_ParseTuple(args, "ss|s:ceph_get_module_option", &module, &key,
			&prefix)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }
  std::string str_prefix;
  // 未传前缀时保持空串，下层将直接查询通用键。
  if (prefix) {
    str_prefix = prefix;
  }
  // 当前实例应已绑定模块定义，目标模块则由下层按名称查找。
  assert(self->this_module->py_module);
  // 优先匹配非空前缀，未命中再查普通键，按目标模块声明转换类型。
  auto pResult = self->py_modules->get_typed_config(module, key, str_prefix);
  return pResult;
}

// 在本模块存储空间内枚举给定前缀下的键值。
static PyObject*
ceph_store_get_prefix(BaseMgrModule *self, PyObject *args)
{
  char *prefix = nullptr;
  // 必须提供字符串前缀，空串可遍历本模块全部键。
  if (!PyArg_ParseTuple(args, "s:ceph_store_get_prefix", &prefix)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // 下层按有序缓存的前缀范围扫描，返回键去掉模块公共路径。
  return self->py_modules->get_store_prefix(self->this_module->get_name(),
      prefix);
}

// 通过 MON 设置或移除指定模块的配置项。
static PyObject*
ceph_set_module_option(BaseMgrModule *self, PyObject *args)
{
  char *module = nullptr;
  char *key = nullptr;
  char *value = nullptr;
  // 允许值为 None，模块名和键名仍必须是字符串。
  if (!PyArg_ParseTuple(args, "ssz:ceph_set_module_option",
        &module, &key, &value)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }
  std::optional<string> val;
  // 空字符串仍代表设置，只有空指针让可选值保持未赋值。
  if (value) {
    val = value;
  }
  // 等待 config set 或 config rm 时释放 GIL，回到 Python 后再处理错误。
  auto [ret, msg] = without_gil([&] {
    // 下层在 MON 成功应答后才持配置锁更新或移除本地条目。
    return self->py_modules->set_config(module, key, val);
  });
  // 非零返回码转为带下层消息的 ValueError。
  if (ret) {
    PyErr_SetString(PyExc_ValueError, msg.c_str());
    return nullptr;
  }
  Py_RETURN_NONE;
}

// 从主用端共享的存储缓存读取当前模块的单个键。
static PyObject*
ceph_store_get(BaseMgrModule *self, PyObject *args)
{
  char *what = nullptr;
  // 缺少有效键名时不访问缓存。
  if (!PyArg_ParseTuple(args, "s:ceph_store_get", &what)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  std::string value;
  // 下层在释放 GIL 后持锁查找带模块前缀的键，缓存还会接收 MON 的键值更新。
  bool found = self->py_modules->get_store(self->this_module->get_name(),
      what, &value);
  // 通过命中标志区分空字符串与缺键，缺键返回 None。
  if (found) {
    dout(10) << "ceph_store_get " << what << " found: " << value.c_str() << dendl;
    return PyUnicode_FromString(value.c_str());
  } else {
    dout(4) << "ceph_store_get " << what << " not found " << dendl;
    Py_RETURN_NONE;
  }
}

// 更新模块持久键值，使用独立于模块配置的 config-key 命令。
static PyObject*
ceph_store_set(BaseMgrModule *self, PyObject *args)
{
  char *key = nullptr;
  char *value = nullptr;
  // 键必须是字符串，值允许用 None 请求删除。
  if (!PyArg_ParseTuple(args, "sz:ceph_store_set", &key, &value)) {
    return nullptr;
  }
  std::optional<string> val;
  // 有值即写入，包括长度为零的字符串。
  if (value) {
    val = value;
  }
  // 下层先持锁修改缓存再解锁等待 MON，命令失败仅记日志，此处仍返回 None。
  without_gil([&] {
    self->py_modules->set_store(self->this_module->get_name(), key, val);
  });
  Py_RETURN_NONE;
}

// 以服务类型和实例标识查找守护进程元数据。
static PyObject*
get_metadata(BaseMgrModule *self, PyObject *args)
{
  char *svc_name = NULL;
  char *svc_id = NULL;
  // 两部分共同确定守护进程，解析失败不查索引。
  if (!PyArg_ParseTuple(args, "ss:get_metadata", &svc_name, &svc_id)) {
    return nullptr;
  }
  // 下层找不到实例时返回 None，找到后持实例锁读取主机名和元数据。
  return self->py_modules->get_metadata_python(svc_name, svc_id);
}

// 读取守护进程动态上报的服务状态。
static PyObject*
get_daemon_status(BaseMgrModule *self, PyObject *args)
{
  char *svc_name = NULL;
  char *svc_id = NULL;
  // 解析服务类型和实例名，任一缺失都无法构造查询键。
  if (!PyArg_ParseTuple(args, "ss:get_daemon_status", &svc_name,
			&svc_id)) {
    return nullptr;
  }
  // 下层在实例锁保护下读取服务状态，找不到实例时返回 None。
  return self->py_modules->get_daemon_status_python(svc_name, svc_id);
}

static PyObject*
ceph_log(BaseMgrModule *self, PyObject *args)
{
  char *record = nullptr;
  if (!PyArg_ParseTuple(args, "s:log", &record)) {
    return nullptr;
  }

  ceph_assert(self->this_module);

  self->this_module->log(record);

  Py_RETURN_NONE;
}

static PyObject*
ceph_cluster_log(BaseMgrModule *self, PyObject *args)
{
  int prio = 0;
  char *channel = nullptr;
  char *message = nullptr;

  if (!PyArg_ParseTuple(args, "sis:ceph_cluster_log", &channel, &prio, &message)) {
    return nullptr;
  }
  without_gil([&] {
    self->py_modules->cluster_log(channel, (clog_type)prio, message);
  });
  Py_RETURN_NONE;
}

static PyObject *
ceph_get_version(BaseMgrModule *self, PyObject *args)
{
  return PyUnicode_FromString(pretty_version_to_str().c_str());
}

// 将本进程使用的配置路径提供给模块。
static PyObject *
ceph_get_ceph_conf_path(BaseMgrModule *self, PyObject *args)
{
  return PyUnicode_FromString(g_conf().get_conf_path().c_str());
}

// 返回当前构建的发行代号，供模块识别运行环境。
static PyObject *
ceph_get_release_name(BaseMgrModule *self, PyObject *args)
{
  return PyUnicode_FromString(ceph_release_to_str());
}

// 把给定主版本号映射为发行代号。
static PyObject *
ceph_lookup_release_name(BaseMgrModule *self, PyObject *args)
{
  int major = 0;
  // 仅接受可解析为 C 整数的版本号。
  if (!PyArg_ParseTuple(args, "i:ceph_lookup_release_name", &major)) {
    return nullptr;
  }
  return PyUnicode_FromString(ceph_release_name(major));
}

// 通过匿名胶囊借出全局 CephContext，供模块复用当前进程上下文。
static PyObject *
ceph_get_context(BaseMgrModule *self)
{
  return self->py_modules->get_context();
}

// 读取指定守护进程无标签计数器的历史样本。
static PyObject*
get_unlabeled_counter(BaseMgrModule *self, PyObject *args)
{
  char *svc_name = nullptr;
  char *svc_id = nullptr;
  char *counter_path = nullptr;
  // 服务类型和编号定位实例，路径定位该实例内的计数器。
  if (!PyArg_ParseTuple(args, "sss:get_unlabeled_counter", &svc_name,
                                                  &svc_id, &counter_path)) {
    return nullptr;
  }
  // 下层按样本类型输出时间和值，长时平均量则保留总和与计数。
  return self->py_modules->get_unlabeled_counter_python(
      svc_name, svc_id, counter_path);
}

// 按路径只提取无标签计数器的最近一个样本。
static PyObject*
get_latest_unlabeled_counter(BaseMgrModule *self, PyObject *args)
{
  char *svc_name = nullptr;
  char *svc_id = nullptr;
  char *counter_path = nullptr;
  // 三个字符串共同确定取样对象，解析失败直接传播异常。
  if (!PyArg_ParseTuple(args, "sss:get_latest_unlabeled_counter", &svc_name,
                                                  &svc_id, &counter_path)) {
    return nullptr;
  }
  // 最新值由管理器保存的样本取得，无需重新向守护进程请求。
  return self->py_modules->get_latest_unlabeled_counter_python(
      svc_name, svc_id, counter_path);
}

// 用标签组合定位计数器实例，再取指定子计数器的最新值。
static PyObject*
get_latest_counter(BaseMgrModule *self, PyObject *args)
{
  char *svc_name = nullptr;
  char *svc_id = nullptr;
  char *counter_name = nullptr;
  char *sub_counter_name = nullptr;
  PyObject *labels_list = nullptr; //labels = [("level", "deep"), ("pooltype", "ec")]
  // 除服务和计数器名称外，还需单独传入标签对象。
  if (!PyArg_ParseTuple(args, "ssssO:get_latest_counter", &svc_name,
                                                  &svc_id, &counter_name, &sub_counter_name,
                                                  &labels_list)) {
    return nullptr;
  }

  // 标签容器类型不符时返回 False，不尝试无标签查询。
  if (!PyList_Check(labels_list)) {
    derr << __func__ << " labels_list not a list" << dendl;
    Py_RETURN_FALSE;
  }

  // 字符串视图借用参数内存，仅供本次同步查询使用。
  std::vector<std::pair<std::string_view, std::string_view>> labels;
  // 按列表顺序拆出每个标签的键和值。
  for (int i = 0; i < PyList_Size(labels_list); ++i) {
    // Get the tuple element of labels list ("level", "deep")
    PyObject *label_key_value = PyList_GET_ITEM(labels_list, i);

    char *label_key = nullptr;
    char *label_value = nullptr;
    // 无法解析的标签对会被跳过，解析异常在这里没有清除。
    if (!PyArg_ParseTuple(label_key_value, "ss:label_pair", &label_key, &label_value)) {
      derr << fmt::format("{} list item {} not a size 2 tuple", __func__, i) << dendl;
      continue;
    }
    // 将有效视图交给下层拼成带标签的计数器键。
    labels.push_back(std::make_pair<std::string_view, std::string_view>(label_key, label_value));
  }

  // 由下层组合主名、标签和子名，再从实例样本中取值。
  return self->py_modules->get_latest_counter_python(
      svc_name, svc_id, counter_name, sub_counter_name, labels);
}

// 按服务范围列出无标签计数器的定义。
static PyObject*
get_unlabeled_perf_schema(BaseMgrModule *self, PyObject *args)
{
  char *type_str = nullptr;
  char *svc_id = nullptr;
  // 两个过滤参数都必须传字符串，空串表示放宽相应范围。
  if (!PyArg_ParseTuple(args, "ss:get_unlabeled_perf_schema", &type_str,
                                                    &svc_id)) {
    return nullptr;
  }

  // 空类型选全部守护进程，只有类型时选该服务的全部实例。
  return self->py_modules->get_unlabeled_perf_schema_python(type_str, svc_id);
}

// 查询包含标签信息的计数器定义，供调用方选择采样键。
static PyObject* get_perf_schema(BaseMgrModule *self, PyObject *args)
{
  char *type_str = nullptr;
  char *svc_id = nullptr;
  // 类型和编号沿用无标签接口的过滤规则。
  if (!PyArg_ParseTuple(args, "ss:get_perf_schema", &type_str, &svc_id)) {
    return nullptr;
  }

  // 下层整理计数器定义和标签，此处不读取时间序列。
  return self->py_modules->get_perf_schema_python(type_str, svc_id);
}

static PyObject*
ceph_get_rocksdb_version(BaseMgrModule *self)
{
  return self->py_modules->get_rocksdb_version();
}


// 在集群状态保护下复制 OSDMap，并返回包装该副本的 Python 对象。
static PyObject *
ceph_get_osdmap(BaseMgrModule *self, PyObject *args)
{
  return self->py_modules->get_osdmap();
}

// 发布本模块服务地址，供管理器后续通过信标汇报。
static PyObject*
ceph_set_uri(BaseMgrModule *self, PyObject *args)
{
  char *svc_str = nullptr;
  // 地址必须是字符串，空串会被下层收集服务列表时略过。
  if (!PyArg_ParseTuple(args, "s:ceph_advertize_service",
        &svc_str)) {
    return nullptr;
  }
  // We call down into PyModules even though we have a MgrPyModule
  // reference here, because MgrPyModule's fields are protected
  // by PyModules' lock.
  // 让出 GIL 后与 get_services 共用集合锁，更新本实例的地址。
  without_gil([&] {
    self->py_modules->set_uri(self->this_module->get_name(), svc_str);
  });
  Py_RETURN_NONE;
}

// 按设备标识写入磨损程度，并同步设备元数据到 MON。
static PyObject*
ceph_set_wear_level(BaseMgrModule *self, PyObject *args)
{
  char *devid = nullptr;
  float wear_level;
  // 磨损值按浮点数传递，负数表示未知并会移除对应元数据字段。
  if (!PyArg_ParseTuple(args, "sf:ceph_set_wear_level",
			&devid, &wear_level)) {
    return nullptr;
  }
  // 下层先更新设备状态再等待 config-key 命令，等待期间不占用 GIL。
  without_gil([&] {
    self->py_modules->set_device_wear_level(devid, wear_level);
  });
  Py_RETURN_NONE;
}

// 查询 MonClient 当前连接状态，结果只反映检查时刻。
static PyObject*
ceph_have_mon_connection(BaseMgrModule *self, PyObject *args)
{
  // 已连接返回真，后续命令仍可能遇到断连。
  if (self->py_modules->get_monc().is_connected()) {
    Py_RETURN_TRUE;
  } else {
    Py_RETURN_FALSE;
  }
}

// 新建或覆盖一个随管理器报告上送的进度事件。
static PyObject*
ceph_update_progress_event(BaseMgrModule *self, PyObject *args)
{
  char *evid = nullptr;
  char *desc = nullptr;
  float progress = 0.0;
  bool add_to_ceph_s = false;
  // 进度按浮点值原样转交，末项控制是否在 ceph -s 中展示。
  if (!PyArg_ParseTuple(args, "ssfb:ceph_update_progress_event",
			&evid, &desc, &progress, &add_to_ceph_s)) {
    return nullptr;
  }
  // 释放 GIL 后由模块集合持锁按事件标识更新，供报告线程复制。
  without_gil([&] {
    self->py_modules->update_progress_event(evid, desc, progress, add_to_ceph_s);
  });
  Py_RETURN_NONE;
}

// 从活动事件表移除已完成事件。
static PyObject*
ceph_complete_progress_event(BaseMgrModule *self, PyObject *args)
{
  char *evid = nullptr;
  // 必须给出与更新操作相同的事件标识。
  if (!PyArg_ParseTuple(args, "s:ceph_complete_progress_event",
			&evid)) {
    return nullptr;
  }
  // 下层持锁按键删除，重复完成不存在的事件也不报错。
  without_gil([&] {
    self->py_modules->complete_progress_event(evid);
  });
  Py_RETURN_NONE;
}

// 清空活动模块集合共享的进度表，作用范围覆盖所有事件标识。
static PyObject*
ceph_clear_all_progress_events(BaseMgrModule *self, PyObject *args)
{
  // 让出 GIL 后与报告读取互斥，清除不会逐条发送完成回调。
  without_gil([&] {
    self->py_modules->clear_all_progress_events();
  });
  Py_RETURN_NONE;
}



// 在同一管理器进程内调用另一模块的方法，通过序列化隔离解释器对象。
static PyObject *
ceph_dispatch_remote(BaseMgrModule *self, PyObject *args)
{
  // PyArgs_ParseTuple doesn't give us refcounts here
  char *other_module = nullptr;
  char *method = nullptr;
  PyObject *remote_args = nullptr;
  PyObject *remote_kwargs = nullptr;
  // 取出目标模块、方法名和两组借用参数，解析失败不切换解释器。
  if (!PyArg_ParseTuple(args, "ssOO:ceph_dispatch_remote",
        &other_module, &method, &remote_args, &remote_kwargs)) {
    return nullptr;
  }

  // Early error handling, because if the module doesn't exist then we
  // won't be able to use its thread state to set python error state
  // inside dispatch_remote().
  // 目标不存在时直接在调用方解释器设置 ImportError。
  if (!self->py_modules->module_exists(other_module)) {
    derr << "no module '" << other_module << "'" << dendl;
    PyErr_SetString(PyExc_ImportError, "Module not found");
    return nullptr;
  }

  // 使用调用方的 pickle 模块编码位置参数，避免把 Python 对象指针传到目标解释器。
  auto pmodule = self->this_module->py_module->pPickleModule;
  auto pickled_args = PyObject_CallMethod(pmodule, "dumps", "(O)", remote_args);
  // 编码失败时提取原异常并改报 RuntimeError，目标方法尚未执行。
  if (pickled_args == nullptr) {
    std::string caller = "ceph_dispatch_remote "s + " " + method;
    std::string err = handle_pyerror(true, other_module, caller);
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    derr << err << dendl;
    return nullptr;
  }
  // 字节视图借用序列化对象的存储，调用结束前必须保留该对象。
  std::span<std::byte const> pickled_args_span = py_bytes_as_span(pickled_args);

  // 单独编码关键字参数，使目标能分别还原两种实参。
  auto pickled_kwargs = PyObject_CallMethod(pmodule, "dumps", "(O)", remote_kwargs);
  // 第二次编码失败也在调用方解释器转换异常。
  if (pickled_kwargs == nullptr) {
    std::string caller = "ceph_dispatch_remote "s + " " + method;
    std::string err = handle_pyerror(true, other_module, caller);
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    derr << err << dendl;

    // 退出前还要释放先前已成功编码的位置参数。
    Py_DECREF(pickled_args);
    return nullptr;
  }
  // 两组视图均只在同步分发期间有效。
  std::span<std::byte const> pickled_kwargs_span =
    py_bytes_as_span(pickled_kwargs);

  // Drop GIL from calling python thread state, it will be taken
  // both for checking for method existence and for executing method.
  // 先分离当前线程状态，目标模块才能按自己的线程状态取得 GIL。
  PyThreadState *tstate = PyEval_SaveThread();

  // 方法不存在时恢复调用方状态，报告 NameError 并释放两组编码结果。
  if (!self->py_modules->method_exists(other_module, method)) {
    PyEval_RestoreThread(tstate);
    PyErr_SetString(PyExc_NameError, "Method not found");

    Py_DECREF(pickled_args);
    Py_DECREF(pickled_kwargs);
    return nullptr;
  }

  std::string err;
  // 默认记录目标故障，目标可对未实现的可选方法关闭故障记录。
  bool crash_dump = true;
  // 空的可选结果表示分发失败，正常返回的 Python None 也会编码成字节。
  std::optional<std::vector<std::byte>> maybe_pickled_ret =
    // 目标负责反序列化、执行和编码返回值，错误文本通过输出参数带回。
    self->py_modules->dispatch_remote(
      other_module,
      method,
      pickled_args_span,
      pickled_kwargs_span,
      &err,
      &crash_dump);

  // 恢复调用方的解释器后才能释放参数和重建返回对象。
  PyEval_RestoreThread(tstate);

  // we retain these references across the dispatch_remote call so that
  // we can pass string_view and avoid the copy
  // 两个视图不再使用，至此可释放其底层字节对象。
  Py_XDECREF(pickled_kwargs);
  Py_XDECREF(pickled_args);

  // 分发失败统一转成调用方的 RuntimeError。
  if (!maybe_pickled_ret) {
    std::stringstream ss;
    ss << "Remote method threw exception: " << err;
    PyErr_SetString(PyExc_RuntimeError, ss.str().c_str());
    // NotImplementedError is the documented way for a module to signal
    // that it doesn't implement an optional method (see dispatch_remote()
    // in ActivePyModule.cc); it isn't a fault, so don't log it as one.
    // 标志只影响故障日志级别，两个分支都向调用者返回异常。
    if (crash_dump) {
      derr << ss.str() << dendl;
    } else {
      dout(10) << ss.str() << dendl;
    }
    return nullptr;
  }

  // 把原生字节向量转回当前解释器中的 bytes 对象。
  auto pickled_ret_bytes = py_bytes_from_vec(*maybe_pickled_ret);
  // 在调用方环境中解码，得到属于调用方的 Python 值。
  auto ret = PyObject_CallMethod(pmodule, "loads", "(O)", pickled_ret_bytes);
  // 解码失败也会报告 RuntimeError，此时目标方法可能已经产生副作用。
  if (ret == nullptr) {
    std::string caller = "ceph_dispatch_remote "s + " " + method;
    std::string err = handle_pyerror(true, other_module, caller);
    PyErr_SetString(PyExc_RuntimeError, err.c_str());
    derr << err << dendl;
  }
  // 无论解码结果如何都释放临时 bytes，保留返回值或异常。
  Py_XDECREF(pickled_ret_bytes);
  return ret;
}

// 校验 OSD 聚合键、采集指标和可选排序限制，全部通过后再注册。
static PyObject*
ceph_add_osd_perf_query(BaseMgrModule *self, PyObject *args)
{
  // 顶层字段分别描述如何分组、采集哪些值以及是否限制组数。
  static const std::string NAME_KEY_DESCRIPTOR = "key_descriptor";
  static const std::string NAME_COUNTERS_DESCRIPTORS =
      "performance_counter_descriptors";
  static const std::string NAME_LIMIT = "limit";
  // 每个子键用类型选取来源，用正则捕获组提取分组内容。
  static const std::string NAME_SUB_KEY_TYPE = "type";
  static const std::string NAME_SUB_KEY_REGEX = "regex";
  // 限制项指定排序指标与最多保留的分组数。
  static const std::string NAME_LIMIT_ORDER_BY = "order_by";
  static const std::string NAME_LIMIT_MAX_COUNT = "max_count";
  // 将模块可用的分组名称限定在 OSD 支持的请求属性内。
  static const std::map<std::string, OSDPerfMetricSubKeyType> sub_key_types = {
    {"client_id", OSDPerfMetricSubKeyType::CLIENT_ID},
    {"client_address", OSDPerfMetricSubKeyType::CLIENT_ADDRESS},
    {"pool_id", OSDPerfMetricSubKeyType::POOL_ID},
    {"namespace", OSDPerfMetricSubKeyType::NAMESPACE},
    {"osd_id", OSDPerfMetricSubKeyType::OSD_ID},
    {"pg_id", OSDPerfMetricSubKeyType::PG_ID},
    {"object_name", OSDPerfMetricSubKeyType::OBJECT_NAME},
    {"snap_id", OSDPerfMetricSubKeyType::SNAP_ID},
  };
  // 采集字段与排序字段共用操作数、字节数和延迟的类型表。
  static const std::map<std::string, PerformanceCounterType> counter_types = {
    {"ops", PerformanceCounterType::OPS},
    {"write_ops", PerformanceCounterType::WRITE_OPS},
    {"read_ops", PerformanceCounterType::READ_OPS},
    {"bytes", PerformanceCounterType::BYTES},
    {"write_bytes", PerformanceCounterType::WRITE_BYTES},
    {"read_bytes", PerformanceCounterType::READ_BYTES},
    {"latency", PerformanceCounterType::LATENCY},
    {"write_latency", PerformanceCounterType::WRITE_LATENCY},
    {"read_latency", PerformanceCounterType::READ_LATENCY},
  };

  PyObject *py_query = nullptr;
  // 先提取单个查询对象，调用参数不匹配时保留 Python 异常。
  if (!PyArg_ParseTuple(args, "O:ceph_add_osd_perf_query", &py_query)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }
  // 非字典不进入采集器，返回 None 表示未生成编号。
  if (!PyDict_Check(py_query)) {
    derr << __func__ << " arg not a dict" << dendl;
    Py_RETURN_NONE;
  }

  // 暂存各字段，未提供 limit 时保持可选限制为空。
  PyObject *query_params = PyDict_Items(py_query);
  OSDPerfMetricQuery query;
  std::optional<OSDPerfMetricLimit> limit;

  // {
  //   'key_descriptor': [
  //     {'type': subkey_type, 'regex': regex_pattern},
  //     ...
  //   ],
  //   'performance_counter_descriptors': [
  //     list, of, descriptor, types
  //   ],
  //   'limit': {'order_by': performance_counter_type, 'max_count': n},
  // }

  // 逐项拼装查询，跨字段约束留到遍历结束后检查。
  for (int i = 0; i < PyList_Size(query_params); ++i) {
    PyObject *kv = PyList_GET_ITEM(query_params, i);
    char *query_param_name = nullptr;
    PyObject *query_param_val = nullptr;
    // 顶层键必须可解析为字符串，否则放弃整份查询。
    if (!PyArg_ParseTuple(kv, "sO:pair", &query_param_name, &query_param_val)) {
      derr << __func__ << " dict item " << i << " not a size 2 tuple" << dendl;
      Py_RETURN_NONE;
    }
    // 分组键由有序子键列表组成，列表次序决定结果键的层次。
    if (query_param_name == NAME_KEY_DESCRIPTOR) {
      // 拒绝单个字典等无法按子键序列解析的输入。
      if (!PyList_Check(query_param_val)) {
        derr << __func__ << " " << query_param_name << " not a list" << dendl;
        Py_RETURN_NONE;
      }
      // 每轮单独构造一个描述符，避免沿用前一项的正则或类型。
      for (int j = 0; j < PyList_Size(query_param_val); j++) {
        PyObject *sub_key = PyList_GET_ITEM(query_param_val, j);
        // 子键必须用字典同时描述来源和提取规则。
        if (!PyDict_Check(sub_key)) {
          derr << __func__ << " query " << query_param_name << " item " << j
               << " not a dict" << dendl;
          Py_RETURN_NONE;
        }
        OSDPerfMetricSubKeyDescriptor d;
        // 展开子键字段，允许类型和正则以任意顺序出现。
        PyObject *sub_key_params = PyDict_Items(sub_key);
        // 逐项填充当前描述符，任一非法字段都会取消注册。
        for (int k = 0; k < PyList_Size(sub_key_params); ++k) {
          PyObject *pair = PyList_GET_ITEM(sub_key_params, k);
          // 字段必须能按元组拆成参数名和值。
          if (!PyTuple_Check(pair)) {
            derr << __func__ << " query " << query_param_name << " item " << j
                 << " pair " << k << " not a tuple" << dendl;
            Py_RETURN_NONE;
          }
          char *param_name = nullptr;
          PyObject *param_value = nullptr;
          // 无法取得字符串字段名时没有可匹配的子键参数。
          if (!PyArg_ParseTuple(pair, "sO:pair", &param_name, &param_value)) {
            derr << __func__ << " query " << query_param_name << " item " << j
                 << " pair " << k << " not a size 2 tuple" << dendl;
            Py_RETURN_NONE;
          }
          // 类型字段决定从哪一项 OSD 请求属性提取分组值。
          if (param_name == NAME_SUB_KEY_TYPE) {
            // 类型名称只接受文本，不能直接传原生枚举编号。
            if (!PyUnicode_Check(param_value)) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid param " << param_name << dendl;
              Py_RETURN_NONE;
            }
            // 转为 UTF-8 后按名称表查找协议枚举。
            auto type = PyUnicode_AsUTF8(param_value);
            auto it = sub_key_types.find(type);
            // 未知来源不会降级为默认分组。
            if (it == sub_key_types.end()) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid type " << dendl;
              Py_RETURN_NONE;
            }
            // 保存查到的枚举，供后续下发查询。
            d.type = it->second;
          // 正则字段决定从输入文本中提取哪些片段。
          } else if (param_name == NAME_SUB_KEY_REGEX) {
            // 非字符串不能作为待编译的模式。
            if (!PyUnicode_Check(param_value)) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid param " << param_name << dendl;
              Py_RETURN_NONE;
            }
            // 同时保留原始模式文本和本地编译结果。
            d.regex_str = PyUnicode_AsUTF8(param_value);
            try {
              // 在注册前试编译，语法错误直接返回 None。
              d.regex = d.regex_str.c_str();
            } catch (const std::regex_error& e) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid regex " << d.regex_str << dendl;
              Py_RETURN_NONE;
            }
            // 模式即使能匹配也必须至少捕获一组，只有整体匹配无法提供子键。
            if (d.regex.mark_count() == 0) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " regex " << d.regex_str << ": no capturing groups"
                   << dendl;
              Py_RETURN_NONE;
            }
          // 拒绝 type 和 regex 之外的子键参数。
          } else {
            derr << __func__ << " query " << query_param_name << " item " << j
                 << " contains invalid param " << param_name << dendl;
            Py_RETURN_NONE;
          }
        }
        // 字段顺序不固定，遍历完再排除缺类型或空模式的描述符。
        if (d.type == static_cast<OSDPerfMetricSubKeyType>(-1) ||
            d.regex_str.empty()) {
          derr << __func__ << " query " << query_param_name << " item " << i
               << " invalid" << dendl;
          Py_RETURN_NONE;
        }
        // 只将完整的子键按输入次序加入复合键。
        query.key_descriptor.push_back(d);
      }
    // 计数器描述符确定每个分组要返回的指标序列。
    } else if (query_param_name == NAME_COUNTERS_DESCRIPTORS) {
      // 只接受列表，单个指标也需放入列表。
      if (!PyList_Check(query_param_val)) {
        derr << __func__ << " " << query_param_name << " not a list" << dendl;
        Py_RETURN_NONE;
      }
      // 逐个校验指标名，结果中的计数器沿用请求顺序。
      for (int j = 0; j < PyList_Size(query_param_val); j++) {
        PyObject *py_type = PyList_GET_ITEM(query_param_val, j);
        // 非文本项无法映射到性能计数器枚举。
        if (!PyUnicode_Check(py_type)) {
          derr << __func__ << " query " << query_param_name << " item " << j
               << " not a string" << dendl;
          Py_RETURN_NONE;
        }
        auto type = PyUnicode_AsUTF8(py_type);
        // 指标名必须出现在 OSD 计数器表中。
        auto it = counter_types.find(type);
        if (it == counter_types.end()) {
          derr << __func__ << " query " << query_param_name << " item " << type
               << " is not valid type" << dendl;
          Py_RETURN_NONE;
        }
        // 保留指标位置，供调用方对应返回数组中的各列。
        query.performance_counter_descriptors.push_back(it->second);
      }
    // 只有显式指定 limit 才构造分组限制。
    } else if (query_param_name == NAME_LIMIT) {
      // 限制项必须是字段字典，不能只传数量。
      if (!PyDict_Check(query_param_val)) {
        derr << __func__ << " query " << query_param_name << " not a dict"
             << dendl;
        Py_RETURN_NONE;
      }

      // 初始化限制对象，随后按实际给出的参数覆盖字段。
      limit = OSDPerfMetricLimit();
      PyObject *limit_params = PyDict_Items(query_param_val);

      // 逐项读取排序依据和组数上限。
      for (int j = 0; j < PyList_Size(limit_params); ++j) {
        PyObject *kv = PyList_GET_ITEM(limit_params, j);
        char *limit_param_name = nullptr;
        PyObject *limit_param_val = nullptr;
        // 无法拆成字符串键与值的限制项会使整个查询失效。
        if (!PyArg_ParseTuple(kv, "sO:pair", &limit_param_name,
                              &limit_param_val)) {
          derr << __func__ << " limit item " << j << " not a size 2 tuple"
               << dendl;
          Py_RETURN_NONE;
        }

        // 排序依据由指标名称指定。
        if (limit_param_name == NAME_LIMIT_ORDER_BY) {
          // 非字符串不能参与排序字段查找。
          if (!PyUnicode_Check(limit_param_val)) {
            derr << __func__ << " " << limit_param_name << " not a string"
                 << dendl;
            Py_RETURN_NONE;
          }
          // 先校验名称合法，稍后再检查本查询是否采集该指标。
          auto order_by = PyUnicode_AsUTF8(limit_param_val);
          auto it = counter_types.find(order_by);
          // 未知排序指标不能传入采集器。
          if (it == counter_types.end()) {
            derr << __func__ << " limit " << limit_param_name
                 << " not a valid counter type" << dendl;
            Py_RETURN_NONE;
          }
          // 记录排序枚举，供最终与已选指标比对。
          limit->order_by = it->second;
        // 上限按分组个数计，入口只检查整数类型。
        } else if (limit_param_name == NAME_LIMIT_MAX_COUNT) {
          if (!PyLong_Check(limit_param_val)) {
            derr << __func__ << " " << limit_param_name << " not an int"
                 << dendl;
            Py_RETURN_NONE;
          }
          // 转换后直接赋值，这里没有另行检查正负或溢出。
          limit->max_count = PyLong_AsLong(limit_param_val);
        // 未知限制字段会导致整次注册被拒绝。
        } else {
          derr << __func__ << " unknown limit param: " << limit_param_name
               << dendl;
          Py_RETURN_NONE;
        }
      }
    // 顶层只接受已列出的三类字段。
    } else {
      derr << __func__ << " unknown query param: " << query_param_name << dendl;
      Py_RETURN_NONE;
    }
  }

  // OSD 查询必须同时具备分组键和非空指标列表。
  if (query.key_descriptor.empty() ||
      query.performance_counter_descriptors.empty()) {
    derr << __func__ << " invalid query" << dendl;
    Py_RETURN_NONE;
  }

  // 有限制时还须确认排序需要的数据确实会被采集。
  if (limit) {
    auto &ds = query.performance_counter_descriptors;
    // 即使排序名称合法，未出现在本次指标序列中也不能注册。
    if (std::find(ds.begin(), ds.end(), limit->order_by) == ds.end()) {
      derr << __func__ << " limit order_by " << limit->order_by
           << " not in performance_counter_descriptors" << dendl;
      Py_RETURN_NONE;
    }
  }

  // 由 DaemonServer 的采集器分配查询编号，必要时通知连接更新配置。
  auto query_id = self->py_modules->add_osd_perf_query(query, limit);
  // 返回编号供读取和注销使用，此时未必已有样本。
  return PyLong_FromLong(query_id);
}

// 注销指定编号的 OSD 采集请求。
static PyObject*
ceph_remove_osd_perf_query(BaseMgrModule *self, PyObject *args)
{
  MetricQueryID query_id;
  // 需要注册时返回的整数编号，参数无效时不修改采集器。
  if (!PyArg_ParseTuple(args, "i:ceph_remove_osd_perf_query", &query_id)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // 下层删除失败只记日志，Python 侧仍收到 None。
  self->py_modules->remove_osd_perf_query(query_id);
  Py_RETURN_NONE;
}

// 取走指定 OSD 查询自上次读取以来积累的计数器。
static PyObject*
ceph_get_osd_perf_counters(BaseMgrModule *self, PyObject *args)
{
  MetricQueryID query_id;
  // 以查询编号区分相同查询描述下各自的累积结果。
  if (!PyArg_ParseTuple(args, "i:ceph_get_osd_perf_counters", &query_id)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // 采集器持锁移出并清空该编号的数据，未知编号返回 None。
  return self->py_modules->get_osd_perf_counters(query_id);
}

// MDS perf query interface -- mostly follows ceph_add_osd_perf_query()
// style

// 将模块提交的 MDS 查询转换成采集器使用的分组键和指标描述。
static PyObject*
ceph_add_mds_perf_query(BaseMgrModule *self, PyObject *args)
{
  // 顶层识别分组、指标和可选限制，具体枚举与 OSD 查询分开。
  static const std::string NAME_KEY_DESCRIPTOR = "key_descriptor";
  static const std::string NAME_COUNTERS_DESCRIPTORS =
      "performance_counter_descriptors";
  static const std::string NAME_LIMIT = "limit";
  // 子键字段分别指定匹配对象和提取模式。
  static const std::string NAME_SUB_KEY_TYPE = "type";
  static const std::string NAME_SUB_KEY_REGEX = "regex";
  // 限制由排序字段和组数上限组成，入口负责解析及校验。
  static const std::string NAME_LIMIT_ORDER_BY = "order_by";
  static const std::string NAME_LIMIT_MAX_COUNT = "max_count";
  // 分组来源限定为 MDS 秩、客户端标识或子卷路径。
  static const std::map<std::string, MDSPerfMetricSubKeyType> sub_key_types = {
    {"mds_rank", MDSPerfMetricSubKeyType::MDS_RANK},
    {"client_id", MDSPerfMetricSubKeyType::CLIENT_ID},
    {"subvolume_path", MDSPerfMetricSubKeyType::SUBVOLUME_PATH},
  };
  // 将客户端、元数据和子卷统计名称映射为 MDS 专用指标。
  static const std::map<std::string, MDSPerformanceCounterType> counter_types = {
    {"cap_hit", MDSPerformanceCounterType::CAP_HIT_METRIC},
    {"read_latency", MDSPerformanceCounterType::READ_LATENCY_METRIC},
    {"write_latency", MDSPerformanceCounterType::WRITE_LATENCY_METRIC},
    {"metadata_latency", MDSPerformanceCounterType::METADATA_LATENCY_METRIC},
    {"dentry_lease", MDSPerformanceCounterType::DENTRY_LEASE_METRIC},
    {"opened_files", MDSPerformanceCounterType::OPENED_FILES_METRIC},
    {"pinned_icaps", MDSPerformanceCounterType::PINNED_ICAPS_METRIC},
    {"opened_inodes", MDSPerformanceCounterType::OPENED_INODES_METRIC},
    {"read_io_sizes", MDSPerformanceCounterType::READ_IO_SIZES_METRIC},
    {"write_io_sizes", MDSPerformanceCounterType::WRITE_IO_SIZES_METRIC},
    {"avg_read_latency", MDSPerformanceCounterType::AVG_READ_LATENCY_METRIC},
    {"stdev_read_latency", MDSPerformanceCounterType::STDEV_READ_LATENCY_METRIC},
    {"avg_write_latency", MDSPerformanceCounterType::AVG_WRITE_LATENCY_METRIC},
    {"stdev_write_latency", MDSPerformanceCounterType::STDEV_WRITE_LATENCY_METRIC},
    {"avg_metadata_latency", MDSPerformanceCounterType::AVG_METADATA_LATENCY_METRIC},
    {"stdev_metadata_latency", MDSPerformanceCounterType::STDEV_METADATA_LATENCY_METRIC},
    {"subv_read_iops", MDSPerformanceCounterType::SUBV_READ_IOPS_METRIC},
    {"subv_write_iops", MDSPerformanceCounterType::SUBV_WRITE_IOPS_METRIC},
    {"subv_read_throughput", MDSPerformanceCounterType::SUBV_READ_THROUGHPUT_METRIC},
    {"subv_write_throughput", MDSPerformanceCounterType::SUBV_WRITE_THROUGHPUT_METRIC},
    {"subv_avg_read_latency", MDSPerformanceCounterType::SUBV_AVG_READ_LATENCY_METRIC},
    {"subv_avg_write_latency", MDSPerformanceCounterType::SUBV_AVG_WRITE_LATENCY_METRIC},
    {"subv_quota_bytes", MDSPerformanceCounterType::SUBV_QUOTA_BYTES_METRIC},
    {"subv_used_bytes", MDSPerformanceCounterType::SUBV_USED_BYTES_METRIC},
  };

  PyObject *py_query = nullptr;
  // 参数数量错误时直接返回解析异常，不尝试注册。
  if (!PyArg_ParseTuple(args, "O:ceph_add_mds_perf_query", &py_query)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }
  // 查询内容必须为字典，结构不符时返回 None。
  if (!PyDict_Check(py_query)) {
    derr << __func__ << " arg not a dict" << dendl;
    Py_RETURN_NONE;
  }

  // 先在本地积累描述符，限制对象只在遇到 limit 时创建。
  PyObject *query_params = PyDict_Items(py_query);
  MDSPerfMetricQuery query;
  std::optional<MDSPerfMetricLimit> limit;

  // {
  //   'key_descriptor': [
  //     {'type': subkey_type, 'regex': regex_pattern},
  //     ...
  //   ],
  //   'performance_counter_descriptors': [
  //     list, of, descriptor, types
  //   ],
  //   'limit': {'order_by': performance_counter_type, 'max_count': n},
  // }

  // 按字典提供的次序读取字段，最后再检查跨字段依赖。
  for (int i = 0; i < PyList_Size(query_params); ++i) {
    PyObject *kv = PyList_GET_ITEM(query_params, i);
    char *query_param_name = nullptr;
    PyObject *query_param_val = nullptr;
    // 顶层字段名必须能解析为字符串。
    if (!PyArg_ParseTuple(kv, "sO:pair", &query_param_name, &query_param_val)) {
      derr << __func__ << " dict item " << i << " not a size 2 tuple" << dendl;
      Py_RETURN_NONE;
    }
    // 复合键由一系列提取规则定义。
    if (query_param_name == NAME_KEY_DESCRIPTOR) {
      // 分组规则必须以列表给出，空列表会在最终检查中被拒绝。
      if (!PyList_Check(query_param_val)) {
        derr << __func__ << " " << query_param_name << " not a list" << dendl;
        Py_RETURN_NONE;
      }
      // 每轮新建一个 MDS 子键，按输入顺序保留各维度。
      for (int j = 0; j < PyList_Size(query_param_val); j++) {
        PyObject *sub_key = PyList_GET_ITEM(query_param_val, j);
        // 每项都需是包含类型和模式的字典。
        if (!PyDict_Check(sub_key)) {
          derr << __func__ << " query " << query_param_name << " item " << j
               << " not a dict" << dendl;
          Py_RETURN_NONE;
        }
        MDSPerfMetricSubKeyDescriptor d;
        // 展开当前维度的字段，类型和模式可先后任意给出。
        PyObject *sub_key_params = PyDict_Items(sub_key);
        // 逐个解析参数，当前维度无效会中止整份查询。
        for (int k = 0; k < PyList_Size(sub_key_params); ++k) {
          PyObject *pair = PyList_GET_ITEM(sub_key_params, k);
          // 只有元组才能交给后续的键值解析器。
          if (!PyTuple_Check(pair)) {
            derr << __func__ << " query " << query_param_name << " item " << j
                 << " pair " << k << " not a tuple" << dendl;
            Py_RETURN_NONE;
          }
          char *param_name = nullptr;
          PyObject *param_value = nullptr;
          // 无法提取字符串参数名时停止处理该查询。
          if (!PyArg_ParseTuple(pair, "sO:pair", &param_name, &param_value)) {
            derr << __func__ << " query " << query_param_name << " item " << j
                 << " pair " << k << " not a size 2 tuple" << dendl;
            Py_RETURN_NONE;
          }
          // 类型决定匹配的是秩、客户端还是路径。
          if (param_name == NAME_SUB_KEY_TYPE) {
            // 拒绝用整数枚举替代文本名称。
            if (!PyUnicode_Check(param_value)) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid param " << param_name << dendl;
              Py_RETURN_NONE;
            }
            auto type = PyUnicode_AsUTF8(param_value);
            // 在 MDS 分组类型表中查找，不能使用 OSD 专属字段。
            auto it = sub_key_types.find(type);
            // 无对应枚举时不再处理余下子键。
            if (it == sub_key_types.end()) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid type " << dendl;
              Py_RETURN_NONE;
            }
            // 保留原生类型供采集器识别分组来源。
            d.type = it->second;
          // 模式控制要保留的子键片段。
          } else if (param_name == NAME_SUB_KEY_REGEX) {
            // 正则必须是文本，入口不接收 Python 已编译对象。
            if (!PyUnicode_Check(param_value)) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid param " << param_name << dendl;
              Py_RETURN_NONE;
            }
            // 保存可传递的模式字符串，再检查本地是否能编译。
            d.regex_str = PyUnicode_AsUTF8(param_value);
            try {
              d.regex = d.regex_str.c_str();
            // 编译异常在注册前被截获，返回 None。
            } catch (const std::regex_error& e) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " contains invalid regex " << d.regex_str << dendl;
              Py_RETURN_NONE;
            }
            // 结果按捕获组构造，只有非捕获分组的模式也会被拒绝。
            if (d.regex.mark_count() == 0) {
              derr << __func__ << " query " << query_param_name << " item " << j
                   << " regex " << d.regex_str << ": no capturing groups"
                   << dendl;
              Py_RETURN_NONE;
            }
          // 不认识的子键选项不会被静默忽略。
          } else {
            derr << __func__ << " query " << query_param_name << " item " << j
                 << " contains invalid param " << param_name << dendl;
            Py_RETURN_NONE;
          }
        }
        // 扫描结束后再确认来源已指定且模式非空。
        if (d.type == static_cast<MDSPerfMetricSubKeyType>(-1) ||
            d.regex_str.empty()) {
          derr << __func__ << " query " << query_param_name << " item " << i
               << " invalid" << dendl;
          Py_RETURN_NONE;
        }
        // 将有效维度追加到复合键，结果按这个次序组织。
        query.key_descriptor.push_back(d);
      }
    // 显式提供指标时逐个转换为 MDS 计数器类型。
    } else if (query_param_name == NAME_COUNTERS_DESCRIPTORS) {
      // 列表可以为空，非列表则直接拒绝。
      if (!PyList_Check(query_param_val)) {
        derr << __func__ << " " << query_param_name << " not a list" << dendl;
        Py_RETURN_NONE;
      }
      // 遍历本次要求采集的字段，保留调用方的列顺序。
      for (int j = 0; j < PyList_Size(query_param_val); j++) {
        PyObject *py_type = PyList_GET_ITEM(query_param_val, j);
        // 列表元素必须是指标名称文本。
        if (!PyUnicode_Check(py_type)) {
          derr << __func__ << " query " << query_param_name << " item " << j
               << " not a string" << dendl;
          Py_RETURN_NONE;
        }
        auto type = PyUnicode_AsUTF8(py_type);
        // 在 MDS 专用表内解析，未知指标使整份查询失效。
        auto it = counter_types.find(type);
        if (it == counter_types.end()) {
          derr << __func__ << " query " << query_param_name << " item " << type
               << " is not valid type" << dendl;
          Py_RETURN_NONE;
        }
        // 将枚举按原位置写入描述符列表，供排序约束复核。
        query.performance_counter_descriptors.push_back(it->second);
      }
    // 此入口也解析 MDS 的可选限制，实际下发由采集器决定。
    } else if (query_param_name == NAME_LIMIT) {
      // 排序和数量需封装在同一个字典内。
      if (!PyDict_Check(query_param_val)) {
        derr << __func__ << " query " << query_param_name << " not a dict"
             << dendl;
        Py_RETURN_NONE;
      }

      // 仅进入此分支才把限制标为已提供。
      limit = MDSPerfMetricLimit();
      PyObject *limit_params = PyDict_Items(query_param_val);

      // 遍历限制字段，未指定的成员保留构造初值。
      for (int j = 0; j < PyList_Size(limit_params); ++j) {
        PyObject *kv = PyList_GET_ITEM(limit_params, j);
        char *limit_param_name = nullptr;
        PyObject *limit_param_val = nullptr;
        // 无法解析限制字段名时不提交部分查询。
        if (!PyArg_ParseTuple(kv, "sO:pair", &limit_param_name,
                              &limit_param_val)) {
          derr << __func__ << " limit item " << j << " not a size 2 tuple"
               << dendl;
          Py_RETURN_NONE;
        }

        // 先按名称识别排序指标，稍后再核对是否选中。
        if (limit_param_name == NAME_LIMIT_ORDER_BY) {
          // 排序字段只允许使用字符串名称。
          if (!PyUnicode_Check(limit_param_val)) {
            derr << __func__ << " " << limit_param_name << " not a string"
                 << dendl;
            Py_RETURN_NONE;
          }
          auto order_by = PyUnicode_AsUTF8(limit_param_val);
          // 与采集指标共用同一张 MDS 类型表。
          auto it = counter_types.find(order_by);
          // 没有匹配枚举时返回 None。
          if (it == counter_types.end()) {
            derr << __func__ << " limit " << limit_param_name
                 << " not a valid counter type" << dendl;
            Py_RETURN_NONE;
          }
          // 保存枚举以便在所有顶层字段处理完后检查。
          limit->order_by = it->second;
        // 最大分组数按整数读取，未在此检查范围。
        } else if (limit_param_name == NAME_LIMIT_MAX_COUNT) {
          if (!PyLong_Check(limit_param_val)) {
            derr << __func__ << " " << limit_param_name << " not an int"
                 << dendl;
            Py_RETURN_NONE;
          }
          // 直接采用转换值，不额外限制其正负。
          limit->max_count = PyLong_AsLong(limit_param_val);
        // 未定义的限制参数会使查询无效。
        } else {
          derr << __func__ << " unknown limit param: " << limit_param_name
               << dendl;
          Py_RETURN_NONE;
        }
      }
    // 未识别的顶层字段同样阻止注册。
    } else {
      derr << __func__ << " unknown query param: " << query_param_name << dendl;
      Py_RETURN_NONE;
    }
  }

  // MDS 这里只强制分组键非空，未设限制时允许指标列表为空。
  if (query.key_descriptor.empty()) {
    derr << __func__ << " invalid query" << dendl;
    Py_RETURN_NONE;
  }

  // 指定限制后必须能从指标列表中找到排序依据。
  if (limit) {
    auto &ds = query.performance_counter_descriptors;
    // 空指标列表在此必然无法满足排序条件。
    if (std::find(ds.begin(), ds.end(), limit->order_by) == ds.end()) {
      derr << __func__ << " limit order_by " << limit->order_by
           << " not in performance_counter_descriptors" << dendl;
      Py_RETURN_NONE;
    }
  }

  // 将完整请求交给 DaemonServer 的 MDS 采集器登记。
  auto query_id = self->py_modules->add_mds_perf_query(query, limit);
  // 编号用于后续取数和注销，不能据此判断各秩是否已上报。
  return PyLong_FromLong(query_id);
}

// 按编号移除已登记的 MDS 查询。
static PyObject*
ceph_remove_mds_perf_query(BaseMgrModule *self, PyObject *args)
{
  MetricQueryID query_id;
  // 参数必须是查询编号，不能用 MDS 秩代替。
  if (!PyArg_ParseTuple(args, "i:ceph_remove_mds_perf_query", &query_id)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // 下层仅记录删除失败，此接口不向模块返回错误码。
  self->py_modules->remove_mds_perf_query(query_id);
  Py_RETURN_NONE;
}

// 通知采集器重新发布现有 MDS 查询，不创建新的查询编号。
static PyObject*
ceph_reregister_mds_perf_queries(BaseMgrModule *self, PyObject *args)
{
  // 经 DaemonServer 触发查询更新监听器，模块无需重建描述符。
  self->py_modules->reregister_mds_perf_queries();
  Py_RETURN_NONE;
}

// 读取 MDS 累积值及延迟上报的秩和最近更新时间。
static PyObject*
ceph_get_mds_perf_counters(BaseMgrModule *self, PyObject *args)
{
  MetricQueryID query_id;
  // 解析失败时不消费任何编号的累积数据。
  if (!PyArg_ParseTuple(args, "i:ceph_get_mds_perf_counters", &query_id)) {
    derr << "Invalid args!" << dendl;
    return nullptr;
  }

  // 采集器持锁移出本轮计数并读取附加状态，编号不存在时返回 None。
  return self->py_modules->get_mds_perf_counters(query_id);
}

// 在当前模块命令的会话权限下复核模块自定义参数。
static PyObject*
ceph_is_authorized(BaseMgrModule *self, PyObject *args)
{
  PyObject *args_dict = NULL;
  // 先取得单个参数对象，解析失败保留 Python 异常。
  if (!PyArg_ParseTuple(args, "O:ceph_is_authorized", &args_dict)) {
    return nullptr;
  }

  // 非字典不能表达授权约束，直接返回假。
  if (!PyDict_Check(args_dict)) {
    derr << __func__ << " arg not a dict" << dendl;
    Py_RETURN_FALSE;
  }

  // 将参数复制为原生字符串映射，供释放 GIL 后检查。
  std::map<std::string, std::string> arguments;

  PyObject *args_list = PyDict_Items(args_dict);
  // 逐对提取权限规则需要的参数名和值。
  for (int i = 0; i < PyList_Size(args_list); ++i) {
    PyObject *kv = PyList_GET_ITEM(args_list, i);

    char *arg_key = nullptr;
    char *arg_value = nullptr;
    // 不符合双字符串约定的项被跳过，此处未清除解析异常。
    if (!PyArg_ParseTuple(kv, "ss:pair", &arg_key, &arg_value)) {
      derr << __func__ << " dict item " << i << " not a size 2 tuple" << dendl;
      continue;
    }

    // 只把成功解析的参数交给能力检查。
    arguments[arg_key] = arg_value;
  }

  // 让出 GIL 后按当前会话、模块名、命令权限及对端地址核验。
  bool r = without_gil([&] {
    return self->this_module->is_authorized(arguments);
  });

  // 下层没有活动命令会话时也返回假，只有明确通过才返回真。
  if (r) {
    Py_RETURN_TRUE;
  }
  Py_RETURN_FALSE;
}

// 登记模块使用的 RADOS 客户端地址，供后续需要时加入阻止列表。
static PyObject*
ceph_register_client(BaseMgrModule *self, PyObject *args)
{
  const char* _name = nullptr;
  char* addrs = nullptr;
  int replace = 0;
  // 名称允许为 None，地址字符串和是否替换的标志必须提供。
  if (!PyArg_ParseTuple(args, "zsp:ceph_register_client", &_name, &addrs, &replace)) {
    return nullptr;
  }
  // 只有 None 才回退到当前模块名，显式空串按原值保留。
  auto name = _name ? std::string(_name) : std::string(self->this_module->get_name());
  // 释放 GIL 后注册表持锁更新，替换时先删除同名记录，否则追加。
  without_gil([&] {
    self->py_modules->register_client(name, addrs, replace);
  });
  Py_RETURN_NONE;
}

// 移除名称和地址向量均匹配的一条客户端登记。
static PyObject*
ceph_unregister_client(BaseMgrModule *self, PyObject *args)
{
  const char* _name = nullptr;
  char* addrs = nullptr;
  // 注销也接受空名称指针，但仍需给出地址。
  if (!PyArg_ParseTuple(args, "zs:ceph_unregister_client", &_name, &addrs)) {
    return nullptr;
  }
  // 与登记路径采用相同的模块名回退规则。
  auto name = _name ? std::string(_name) : std::string(self->this_module->get_name());
  // 下层持注册表锁在同名范围内匹配地址，没有匹配项也直接返回。
  without_gil([&] {
    self->py_modules->unregister_client(name, addrs);
  });
  Py_RETURN_NONE;
}

// 汇集各守护进程上报的健康指标，下层逐实例加锁读取类型和值。
static PyObject*
ceph_get_daemon_health_metrics(BaseMgrModule *self, PyObject *args)
{
  return self->py_modules->get_daemon_health_metrics();
}

// 由模块请求终止整个管理器进程，退出方式决定是否执行常规清理。
static PyObject*
ceph_exit(BaseMgrModule *self, PyObject *args, PyObject *kwargs)
{
  int status = 0;
  int hard = 0;
  static const char *keywords[] = { "status", "hard", nullptr };

  // 状态码必填，省略 hard 时采用标准库退出路径。
  if (!PyArg_ParseTupleAndKeywords(args, kwargs, "i|p:ceph_exit",
        const_cast<char**>(keywords), &status, &hard)) {
    return nullptr;
  }


  // 强制退出保留 GIL 并绕过标准库退出处理程序。
  if (hard) {
    // Immediate OS-level termination via syscall exit_group or similar.
    // XXX DO NOT RELEASE THE GIL
    ::_exit(status);
  } else {
    // Standard C library exit (runs atexit handlers, flushes stdio)
    // It is good practice to release the GIL before abruptly terminating the C process.
    // 常规退出先释放 GIL，避免退出处理程序等待当前线程持有的解释器锁。
    PyThreadState *tstate = PyEval_SaveThread();
    std::exit(status);
    // 正常语义下 exit 不返回，后面的恢复和兜底代码不会执行。
    PyEval_RestoreThread(tstate);
  }
  ceph_abort();

  Py_RETURN_NONE;
}

// 将 Python 包装层使用的私有方法名绑定到主用实例的原生入口。
PyMethodDef BaseMgrModule_methods[] = {
  {"_ceph_exit", (PyCFunction)ceph_exit, METH_VARARGS | METH_KEYWORDS,
   "Exit the ceph-mgr process directly, bypassing Python's sys/os modules."},

  // 状态读取和显式失效共用活动模块集合的 API 缓存。
  {"_ceph_get", (PyCFunction)ceph_state_get, METH_VARARGS,
   "Get a cluster object"},

  {"_ceph_erase", (PyCFunction)ceph_cache_map_erase, METH_VARARGS,
   "Erase a cached python map"},

  {"_ceph_notify_all", (PyCFunction)ceph_notify_all, METH_VARARGS,
   "notify all modules"},

  {"_ceph_get_server", (PyCFunction)ceph_get_server, METH_VARARGS,
   "Get a server object"},

  {"_ceph_get_metadata", (PyCFunction)get_metadata, METH_VARARGS,
   "Get a service's metadata"},

  {"_ceph_get_daemon_status", (PyCFunction)get_daemon_status, METH_VARARGS,
   "Get a service's status"},

  // 允许关键字参数，具体目标由命令入口再次分流。
  {"_ceph_send_command", (PyCFunction)ceph_send_command, METH_VARARGS | METH_KEYWORDS,
   "Send a mon command"},

  {"_ceph_set_health_checks", (PyCFunction)ceph_set_health_checks, METH_VARARGS,
   "Set health checks for this module"},

  {"_ceph_get_mgr_id", (PyCFunction)ceph_get_mgr_id, METH_NOARGS,
   "Get the name of the Mgr daemon where we are running"},

  {"_ceph_get_ceph_conf_path", (PyCFunction)ceph_get_ceph_conf_path, METH_NOARGS,
   "Get path to ceph.conf"},

  // 区分本机配置、其他实体配置和按模块声明类型转换的选项。
  {"_ceph_get_option", (PyCFunction)ceph_option_get, METH_VARARGS,
   "Get a native configuration option value"},

  {"_ceph_get_foreign_option", (PyCFunction)ceph_foreign_option_get, METH_VARARGS,
   "Get a native configuration option value for another entity"},

  {"_ceph_get_module_option", (PyCFunction)ceph_get_module_option, METH_VARARGS,
   "Get a module configuration option value"},

  // 持久键值按调用模块隔离，模块配置接口则显式接收目标模块名。
  {"_ceph_get_store_prefix", (PyCFunction)ceph_store_get_prefix, METH_VARARGS,
   "Get all KV store values with a given prefix"},

  {"_ceph_set_module_option", (PyCFunction)ceph_set_module_option, METH_VARARGS,
   "Set a module configuration option value"},

  {"_ceph_get_store", (PyCFunction)ceph_store_get, METH_VARARGS,
   "Get a stored field"},

  {"_ceph_set_store", (PyCFunction)ceph_store_set, METH_VARARGS,
   "Set a stored field"},

  // 历史样本、最新样本和计数器定义各有独立入口。
  {"_ceph_get_unlabeled_counter", (PyCFunction)get_unlabeled_counter, METH_VARARGS,
   "Get a performance counter"},

  {"_ceph_get_latest_unlabeled_counter", (PyCFunction)get_latest_unlabeled_counter, METH_VARARGS,
   "Fetch (or get) the latest (or updated) value of an unlabeled counter"},

  {"_ceph_get_latest_counter", (PyCFunction)get_latest_counter, METH_VARARGS,
   "Fetch (or get) the latest (or updated) value of a performance counter"},

  {"_ceph_get_unlabeled_perf_schema", (PyCFunction)get_unlabeled_perf_schema, METH_VARARGS,
   "Get the unlabeled performance counter schema"},

  {"_ceph_get_perf_schema", (PyCFunction)get_perf_schema, METH_VARARGS,
   "Get the performance counter schema"},

  {"_ceph_get_rocksdb_version", (PyCFunction)ceph_get_rocksdb_version, METH_NOARGS,
    "Get the current RocksDB version number"},

  {"_ceph_log", (PyCFunction)ceph_log, METH_VARARGS,
   "Emit a (local) log message"},

  {"_ceph_cluster_log", (PyCFunction)ceph_cluster_log, METH_VARARGS,
   "Emit a cluster log message"},

  {"_ceph_get_version", (PyCFunction)ceph_get_version, METH_NOARGS,
   "Get the ceph version of this process"},

  {"_ceph_get_release_name", (PyCFunction)ceph_get_release_name, METH_NOARGS,
   "Get the ceph release name of this process"},

  {"_ceph_lookup_release_name", (PyCFunction)ceph_lookup_release_name, METH_VARARGS,
   "Get the ceph release name for a given major number"},

  // 上下文借用进程对象，OSDMap 接口则包装复制出的地图。
  {"_ceph_get_context", (PyCFunction)ceph_get_context, METH_NOARGS,
    "Get a CephContext* in a python capsule"},

  {"_ceph_get_osdmap", (PyCFunction)ceph_get_osdmap, METH_NOARGS,
    "Get an OSDMap* in a python capsule"},

  {"_ceph_set_uri", (PyCFunction)ceph_set_uri, METH_VARARGS,
    "Advertize a service URI served by this module"},

  {"_ceph_set_device_wear_level", (PyCFunction)ceph_set_wear_level, METH_VARARGS,
   "Set device wear_level value"},

  {"_ceph_have_mon_connection", (PyCFunction)ceph_have_mon_connection,
    METH_NOARGS, "Find out whether this mgr daemon currently has "
                 "a connection to a monitor"},

  // 进度接口共用事件表，单项完成与整体清空的作用域不同。
  {"_ceph_update_progress_event", (PyCFunction)ceph_update_progress_event,
   METH_VARARGS, "Update status of a progress event"},
  {"_ceph_complete_progress_event", (PyCFunction)ceph_complete_progress_event,
   METH_VARARGS, "Complete a progress event"},
  {"_ceph_clear_all_progress_events", (PyCFunction)ceph_clear_all_progress_events,
   METH_NOARGS, "Clear all progress events"},

  // 模块间调用由当前解释器先编码参数。
  {"_ceph_dispatch_remote", (PyCFunction)ceph_dispatch_remote,
    METH_VARARGS, "Dispatch a call to another module"},

  // OSD 和 MDS 各自维护查询编号，取数和注销须选择对应的采集器。
  {"_ceph_add_osd_perf_query", (PyCFunction)ceph_add_osd_perf_query,
    METH_VARARGS, "Add an osd perf query"},

  {"_ceph_remove_osd_perf_query", (PyCFunction)ceph_remove_osd_perf_query,
    METH_VARARGS, "Remove an osd perf query"},

  {"_ceph_get_osd_perf_counters", (PyCFunction)ceph_get_osd_perf_counters,
    METH_VARARGS, "Get osd perf counters"},

  {"_ceph_add_mds_perf_query", (PyCFunction)ceph_add_mds_perf_query,
    METH_VARARGS, "Add an mds perf query"},

  {"_ceph_remove_mds_perf_query", (PyCFunction)ceph_remove_mds_perf_query,
    METH_VARARGS, "Remove an mds perf query"},

  // 重发作用于现存查询集合，所以不需要传单个编号。
  {"_ceph_reregister_mds_perf_queries", (PyCFunction)ceph_reregister_mds_perf_queries,
    METH_NOARGS, "Re-register mds perf queries"},

  {"_ceph_get_mds_perf_counters", (PyCFunction)ceph_get_mds_perf_counters,
    METH_VARARGS, "Get mds perf counters"},

  // 授权依赖当前命令会话，客户端登记另由注册表维护。
  {"_ceph_is_authorized", (PyCFunction)ceph_is_authorized,
    METH_VARARGS, "Verify the current session caps are valid"},

  {"_ceph_register_client", (PyCFunction)ceph_register_client,
    METH_VARARGS, "Register RADOS instance for potential blocklisting"},

  {"_ceph_unregister_client", (PyCFunction)ceph_unregister_client,
    METH_VARARGS, "Unregister RADOS instance for potential blocklisting"},

  {"_ceph_get_daemon_health_metrics", (PyCFunction)ceph_get_daemon_health_metrics,
    METH_VARARGS, "Get health metrics for all daemons"},

  // 空名称标记方法表末尾，供 Python 初始化类型时停止扫描。
  {NULL, NULL, 0, NULL}
};


// 提供初始分配槽，ceph_module 注册时会用 PyType_GenericNew 覆盖它。
static PyObject *
BaseMgrModule_new(PyTypeObject *type, PyObject *args, PyObject *kwds)
{
    BaseMgrModule *self;

    // 按实际子类分配固定大小的对象，原生指针稍后在初始化槽绑定。
    self = (BaseMgrModule *)type->tp_alloc(type, 0);

    return (PyObject *)self;
}

// 接收 ActivePyModule::load 经 Python 构造函数传下来的两个胶囊。
static int
BaseMgrModule_init(BaseMgrModule *self, PyObject *args, PyObject *kwds)
{
    PyObject *py_modules_capsule = nullptr;
    PyObject *this_module_capsule = nullptr;
    // 位置参数先传共享集合再传当前实例，关键字也遵守这两个名称。
    static const char *kwlist[] = {"py_modules", "this_module", NULL};

    // 缺少任一胶囊都以初始化失败返回，保留参数异常。
    if (! PyArg_ParseTupleAndKeywords(args, kwds, "OO",
                                      const_cast<char**>(kwlist),
                                      &py_modules_capsule,
                                      &this_module_capsule)) {
        return -1;
    }

    // 从匿名胶囊借出活动模块集合，Python 实例不接管其生命周期。
    self->py_modules = static_cast<ActivePyModules*>(PyCapsule_GetPointer(
        py_modules_capsule, nullptr));
    // 加载方必须提供非空指针，解包失败会触发断言。
    ceph_assert(self->py_modules);
    // 另取当前模块实例，用于确定调用者身份和会话。
    self->this_module = static_cast<ActivePyModule*>(PyCapsule_GetPointer(
        this_module_capsule, nullptr));
    // 两个指针都有效才算完成基类初始化。
    ceph_assert(self->this_module);

    return 0;
}

// 定义导出到 ceph_module 的主用基类，注册时还会准备类型并添加到模块。
PyTypeObject BaseMgrModuleType = {
  PyVarObject_HEAD_INIT(NULL, 0)
  "ceph_module.BaseMgrModule", /* tp_name */
  // 为 Python 对象头和两个借用指针预留实例空间。
  sizeof(BaseMgrModule),     /* tp_basicsize */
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
  // 允许 Python 的 MgrModule 继承此扩展类型。
  Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,        /* tp_flags */
  "ceph-mgr Python Plugin", /* tp_doc */
  0,                         /* tp_traverse */
  0,                         /* tp_clear */
  0,                         /* tp_richcompare */
  0,                         /* tp_weaklistoffset */
  0,                         /* tp_iter */
  0,                         /* tp_iternext */
  // 类型就绪后子类可按方法表中的名称调用原生服务。
  BaseMgrModule_methods,     /* tp_methods */
  0,                         /* tp_members */
  0,                         /* tp_getset */
  0,                         /* tp_base */
  0,                         /* tp_dict */
  0,                         /* tp_descr_get */
  0,                         /* tp_descr_set */
  0,                         /* tp_dictoffset */
  // 由初始化槽绑定共享服务和实例，分配槽本身不负责绑定。
  (initproc)BaseMgrModule_init,                         /* tp_init */
  0,                         /* tp_alloc */
  BaseMgrModule_new,     /* tp_new */
};
