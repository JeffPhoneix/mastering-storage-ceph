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

#include "PyFormatter.h"

#include "common/debug.h"
#include "mon/MonCommand.h"

#include "ActivePyModule.h"
#include "MgrSession.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

using std::string;
using namespace std::literals;

// 注册阶段已找到活动类，这里为本次接任创建实际服务对象。
int ActivePyModule::load(ActivePyModules *py_modules)
{
  // 构造函数需要通过集合访问集群和其他模块，不能传空指针。
  ceph_assert(py_modules);
  // 加载任务运行在 C++ 工作线程上，为目标解释器临时建立线程状态并持有 GIL。
  Gil gil(py_module->pMyThreadState, true);

  // We tell the module how we name it, so that it can be consistent
  // with us in logging etc.
  // 胶囊只携带本实例的原生指针，没有负责销毁实例的回调。
  auto pThisPtr = PyCapsule_New(this, nullptr, nullptr);
  // 另传共享集合指针，供 Python 基类区分单模块操作和集群操作。
  auto pPyModules = PyCapsule_New(py_modules, nullptr, nullptr);
  // 使用注册名作为 Python 端标识，保持配置和存储命名空间一致。
  auto pModuleName = PyUnicode_FromString(get_name().c_str());
  // 构造参数依次为名称、集合和本实例，顺序与基类解包约定一致。
  auto pArgs = PyTuple_Pack(3, pModuleName, pPyModules, pThisPtr);

  // 保存类调用返回的新引用，稍后的服务线程和队列都通过它进入 Python。
  pClassInstance = PyObject_CallObject(py_module->pClass, pArgs);
  // 释放名称和参数元组的本地引用，构造结果单独保留。
  Py_DECREF(pModuleName);
  Py_DECREF(pArgs);
  // 构造异常时没有可登记的实例，向启动任务返回负错误码。
  if (pClassInstance == nullptr) {
    derr << "Failed to construct class in '" << get_name() << "'" << dendl;
    // 在离开目标解释器前提取异常及调用位置。
    derr << handle_pyerror(true, get_name(), "ActivePyModule::load") << dendl;
    return -EINVAL;
  } else {
    dout(1) << "Constructed class from module: " << get_name() << dendl;
  }

  // 此时仅完成构造，服务线程由 start_one 随后创建。
  return 0;
}

// 在模块自己的队列上执行已通过订阅筛选的普通通知。
void ActivePyModule::notify(const std::string &notify_type, const std::string &notify_id)
{
  // 从排队到执行期间可能发生关闭，看到关闭标记就丢弃本次通知。
  if (is_dead()) {
    dout(5) << "cancelling notify " << notify_type << " " << notify_id << dendl;
    return;
  }

  // 队列只应收到已成功构造实例的任务。
  ceph_assert(pClassInstance != nullptr);

  // 切入接收模块的解释器，等待 GIL 的时间不计入下面的回调耗时。
  Gil gil(py_module->pMyThreadState, true);

  // 用单调时钟测量调用区间，排除事件等待出队的时间。
  auto _start = ceph::mono_clock::now();
  // Execute
  // 第二个字符串是事件标识，映射更新可以传空串。
  auto pValue = PyObject_CallMethod(pClassInstance,
       const_cast<char*>("notify"), const_cast<char*>("(ss)"),
       notify_type.c_str(), notify_id.c_str());

  // 返回任何 Python 对象都算调用完成，通知方不使用其值。
  if (pValue != NULL) {
    Py_DECREF(pValue);
    // 仅在计数器已建立且调用正常返回时记录样本。
    if (py_module->perfcounter) {
      auto duration = ceph::mono_clock::now() - _start;
      // 统一换算为整数微秒后累计到模块通知耗时指标。
      auto usec = std::chrono::duration_cast<std::chrono::microseconds>(duration).count();
      py_module->perfcounter->inc(py_module->l_pym_notify_avg_usec, usec);
    }
  } else {
    derr << get_name() << ".notify:" << dendl;
    // 提取并记录异常，本次通知没有重试或卸载动作。
    derr << handle_pyerror(true, get_name(), "ActivePyModule::notify") << dendl;
    // FIXME: callers can't be expected to handle a python module
    // that has spontaneously broken, but Mgr() should provide
    // a hook to unload misbehaving modules when they have an
    // error somewhere like this
  }
}

// 日志通知需要在接收模块的解释器内构造日志对象。
void ActivePyModule::notify_clog(const LogEntry &log_entry)
{
  // 即使队列仍持有实例引用，已关闭的模块也不再接收日志。
  if (is_dead()) {
    dout(5) << "cancelling notify_clog" << dendl;
    return;
  }

  // 日志转换依赖已构造的接收方。
  ceph_assert(pClassInstance != nullptr);

  // 先获取目标解释器的 GIL，再创建格式化器及其 Python 容器。
  Gil gil(py_module->pMyThreadState, true);

  // Construct python-ized LogEntry
  PyFormatter f;
  // 将排队时复制的日志字段写入字典。
  log_entry.dump(&f);
  auto py_log_entry = f.get();
  
  // 从转换结束后开始计时，日志展开成本不计入通知指标。
  auto  _start = ceph::mono_clock::now();
  // Execute
  // 格式符 N 将日志对象引用交给参数构造过程，不能在这里再次释放。
  auto pValue = PyObject_CallMethod(pClassInstance,
       const_cast<char*>("notify"), const_cast<char*>("(sN)"),
       "clog", py_log_entry);

  // 成功时只释放回调返回值，日志本身已随参数移交。
  if (pValue != NULL) {
    Py_DECREF(pValue);
    // 有计数器时与普通通知共用同一微秒耗时指标。
    if (py_module->perfcounter) {
      auto duration = ceph::mono_clock::now() - _start;
      auto usec = std::chrono::duration_cast<std::chrono::microseconds>(duration).count();
      py_module->perfcounter->inc(py_module->l_pym_notify_avg_usec, usec);
    }
  } else {
    derr << get_name() << ".notify_clog:" << dendl;
    // 回调异常只在本次执行中记录，不把日志重新入队。
    derr << handle_pyerror(true, get_name(), "ActivePyModule::notify_clog") << dendl;
    // FIXME: callers can't be expected to handle a python module
    // that has spontaneously broken, but Mgr() should provide
    // a hook to unload misbehaving modules when they have an
    // error somewhere like this
  }
}

// 在调用方释放 GIL 后，到接收实例上探测指定名称。
bool ActivePyModule::method_exists(const std::string &method) const
{
  // 属性解析必须使用接收模块的线程状态。
  Gil gil(py_module->pMyThreadState, true);

  auto boundMethod = PyObject_GetAttrString(pClassInstance, method.c_str());
  // 属性查找失败统一交给调用端映射为名称错误。
  if (boundMethod == nullptr) {
    return false;
  } else {
    // 探测不保留绑定对象，真正执行时还要重新查找。
    Py_DECREF(boundMethod);
    return true;
  }
}

// 在接收解释器还原参数、同步调用，并把结果重新编码给调用方。
std::optional<std::vector<std::byte>> ActivePyModule::dispatch_remote(
    const std::string &method,
    std::span<std::byte const> pickled_args,
    std::span<std::byte const> pickled_kwargs,
    std::string *err,
    bool *crash_dump)
{
  // 所有失败出口都依赖错误字符串跨解释器传递异常信息。
  ceph_assert(err != nullptr);
  // 若调用方关心崩溃记录，先让编解码失败沿用默认故障策略。
  if (crash_dump != nullptr) {
    *crash_dump = true;
  }

  // deserialize arguments.

  // 调用方已释放自身的 GIL，这里临时切入被调模块。
  Gil gil(py_module->pMyThreadState, true);

  // 使用目标解释器持有的 pickle 模块，不跨解释器借用 Python 参数对象。
  auto pmodule = py_module->pPickleModule;
  // 把调用方保持有效的字节区间包装为本地 bytes。
  auto pickled_args_bytes = py_bytes_from_span(pickled_args);
  // 先还原位置参数，调用后即可释放中间字节对象。
  auto args = PyObject_CallMethod(pmodule, "loads", "(O)", pickled_args_bytes);
  Py_DECREF(pickled_args_bytes);
  // 位置参数解码失败时尚未进入目标方法。
  if (args == nullptr) {
    std::string caller = "ActivePyModule::dispatch_remote "s + method;
    // 在当前解释器提取错误，空结果通知调用方重新抛出异常。
    *err = handle_pyerror(true, get_name(), caller);
    derr << "Failed to deserialize (pickle.loads) args: " << *err << dendl;
    return std::nullopt;
  }

  // 关键字参数独立编码，须另行还原为调用所需的映射。
  auto pickled_kwargs_bytes = py_bytes_from_span(pickled_kwargs);
  auto kwargs = PyObject_CallMethod(pmodule, "loads", "(O)", pickled_kwargs_bytes);
  Py_DECREF(pickled_kwargs_bytes);
  // 第二次解码也可能失败，此时位置参数已经持有新引用。
  if (kwargs == nullptr) {
    std::string caller = "ActivePyModule::dispatch_remote "s + method;
    *err = handle_pyerror(true, get_name(), caller);
    derr << "Failed to deserialize (pickle.loads) kwargs: " << *err << dendl;

    // 失败退出前归还第一次解码得到的对象。
    Py_DECREF(args);
    return std::nullopt;
  }

  // Fire the receiving method
  // 在实际调用时重新绑定方法，不复用探测阶段的引用。
  auto boundMethod = PyObject_GetAttrString(pClassInstance, method.c_str());

  // Caller should have done method_exists check first!
  // 这里依赖预检后属性仍然存在，消失时触发断言。
  ceph_assert(boundMethod != nullptr);

  dout(20) << "Calling " << py_module->get_name()
           << "." << method << "..." << dendl;

  // 把两组已还原的参数同步交给目标实例。
  auto ret = PyObject_Call(boundMethod,
      args, kwargs);
  // 无论调用是否抛错，先释放绑定方法和两组临时参数。
  Py_DECREF(boundMethod);
  Py_DECREF(kwargs);
  Py_DECREF(args);
  // 空指针表示 Python 异常，正常返回的 None 仍需序列化。
  if (ret == nullptr) {
    // Because the caller is in a different context, we can't let this
    // exception bubble up, need to re-raise it from the caller's
    // context later.
    //
    // NotImplementedError is not a fault: it is how a module signals that
    // it does not implement an optional method of an interface it inherits
    // from. The orchestrator interface is built on exactly that - see
    // Orchestrator.get_feature_set() in the orchestrator module, whose
    // docstring tells callers to "ask for forgiveness" and catch
    // NotImplementedError. Recording a crash dump for it turns a documented,
    // expected signal into a health warning: on a Rook-managed cluster
    // mgr/prometheus calls the cephadm-only node_proxy_fullreport() once per
    // scrape, which pinned RECENT_MGR_MODULE_CRASH permanently and added
    // ~5,760 crash records per day. The exception is still reported to the
    // caller, it is just not treated as a crash.
    // 在提取异常前识别可选接口未实现的情形，只对它免记崩溃。
    const bool do_crash_dump = !PyErr_ExceptionMatches(PyExc_NotImplementedError);
    std::string caller = "ActivePyModule::dispatch_remote "s + method;
    // 即使免记崩溃也保留错误文本，调用端仍会抛出运行时错误。
    *err = handle_pyerror(do_crash_dump, get_name(), caller);
    // 有输出指针时同步告知调用方应采用的日志级别策略。
    if (crash_dump != nullptr) {
      *crash_dump = do_crash_dump;
    }
    return std::nullopt;
  }
  dout(20) << "Success calling '" << method << "'" << dendl;

  // 方法已经执行完毕，返回对象需要再经 pickle 才能跨解释器。
  auto pickled_ret = PyObject_CallMethod(pmodule, "dumps", "(O)", ret);
  Py_DECREF(ret);
  // 编码失败也返回空结果，此时方法已产生的副作用不会撤销。
  if (pickled_ret == nullptr) {
    std::string caller = "ActivePyModule::dispatch_remote "s + method;
    *err = handle_pyerror(true, get_name(), caller);
    derr << "Failed to serialize (pickle.dumps) ret: " << *err << dendl;
    return std::nullopt;
  }

  // 先复制到自有字节向量，再释放解释器中的临时结果。
  std::vector<std::byte> pickled_ret_str = py_bytes_as_vec(pickled_ret);
  Py_DECREF(pickled_ret);
  return pickled_ret_str;
}

// 配置变更走专用入口，模块自行重读所需选项。
void ActivePyModule::config_notify()
{
  // 关闭后跳过队列中尚未执行的配置通知。
  if (is_dead()) {
    dout(5) << "cancelling config_notify" << dendl;
    return;
  }

  // 在实例所属解释器调用配置钩子。
  Gil gil(py_module->pMyThreadState, true);
  dout(20) << "Calling " << py_module->get_name() << "._config_notify..."
	   << dendl;
  // 无参回调只提示配置已变更，不传递逐键差异。
  auto remoteResult = PyObject_CallMethod(pClassInstance,
					  const_cast<char*>("_config_notify"),
					  (char*)NULL);
  // 只回收非空返回值，此处没有向配置更新方返回异常的通道。
  if (remoteResult != nullptr) {
    Py_DECREF(remoteResult);
  }
}

// 将一次已路由的管理命令转换为 Python 调用和独立的应答字段。
int ActivePyModule::handle_command(
  const ModuleCommand& module_command,
  const MgrSession& session,
  const cmdmap_t &cmdmap,
  const bufferlist &inbuf,
  std::stringstream *ds,
  std::stringstream *ss)
{
  // 状态和数据均由上层提供输出流，失败路径也依赖状态流。
  ceph_assert(ss != nullptr);
  ceph_assert(ds != nullptr);

  // 缺少实例时直接给出状态说明，避免进入解释器调用空对象。
  if (pClassInstance == nullptr) {
    // Not the friendliest error string, but we could only
    // hit this in quite niche cases, if at all.
    *ss << "Module not instantiated";
    return -EINVAL;
  }

  // 命令队列线程在目标解释器内创建参数并读取结果。
  Gil gil(py_module->pMyThreadState, true);

  PyFormatter f;
  // 将解析过的命令字段转成 Python 字典，保留参数结构。
  TOPNSPC::common::cmdmap_dump(cmdmap, &f);
  PyObject *py_cmd = f.get();
  string instr;
  // 将分段输入按完整字节长度复制到连续字符串。
  inbuf.begin().copy(inbuf.length(), instr);

  // 同一实例不能重叠借用两个命令会话。
  ceph_assert(m_session == nullptr);
  // 把命令声明的权限与本次请求身份配对，供处理器回调鉴权。
  m_command_perms = module_command.perm;
  m_session = &session;
  // 仅从调用处理器前开始测量，不包含命令排队和参数转换。
  auto _start = ceph::mono_clock::now();
  // 用显式长度传输入正文，并将命令字典作为第二个参数。
  auto pResult = PyObject_CallMethod(pClassInstance,
      const_cast<char*>("_handle_command"), const_cast<char*>("s#O"),
      instr.c_str(), instr.length(), py_cmd);

  // 无论返回还是抛错都先撤销借用的鉴权上下文。
  m_command_perms.clear();
  m_session = nullptr;
  // 参数格式 O 未转移调用方的字典引用，在此释放。
  Py_DECREF(py_cmd);

  int r = 0;
  // 只要正常返回对象就计入调用统计，结果格式另行校验。
  if (pResult != NULL) {
    if (py_module->perfcounter) {
      auto duration = ceph::mono_clock::now() - _start;
      // 单调时钟差按整数微秒计入命令耗时。
      auto usec = std::chrono::duration_cast<std::chrono::microseconds>(duration).count();
      py_module->perfcounter->inc(py_module->l_pym_cmd_avg_usec, usec);
    }
    // 应答必须是三元组，长度不符时统一返回参数错误。
    if (PyTuple_Size(pResult) != 3) {
      derr << "module '" << py_module->get_name() << "' command handler "
              "returned wrong type!" << dendl;
      r = -EINVAL;
    } else {
      // 按约定依次取返回码、响应正文和状态说明，负返回码也原样传递。
      r = PyLong_AsLong(PyTuple_GetItem(pResult, 0));
      *ds << PyUnicode_AsUTF8(PyTuple_GetItem(pResult, 1));
      *ss << PyUnicode_AsUTF8(PyTuple_GetItem(pResult, 2));
    }

    // 各字段已经写入原生流，释放拥有这些元素的元组。
    Py_DECREF(pResult);
  } else {
    derr << "module '" << py_module->get_name() << "' command handler "
            "threw exception: " << peek_pyerror() << dendl;
    // 抛错时不追加业务数据，把异常文本写到状态流并返回负错误码。
    *ds << "";
    *ss << handle_pyerror();
    r = -EINVAL;
  }

  // DaemonServer 将数据流追加到回复正文，再用返回码和状态流应答。
  return r;
}

// 为本轮管理器报告贡献该模块最后提交的检查。
void ActivePyModule::get_health_checks(health_check_map_t *checks)
{
  // 已关闭实例不再贡献历史告警。
  if (is_dead()) {
    dout(5) << "cancelling get_health_checks" << dendl;
    return;
  }
  // 合并到已有检查集合，保留其他模块的结果。
  checks->merge(health_checks);
}

// 在命令处理期间按模块给出的业务参数补做能力检查。
bool ActivePyModule::is_authorized(
    const std::map<std::string, std::string>& arguments) const {
  // 没有借用中的请求会话就无法确认调用者身份，直接拒绝。
  if (m_session == nullptr) {
    return false;
  }

  // No need to pass command prefix here since that would have already been
  // tested before command invokation. Instead, only test for service/module
  // arguments as defined by the module itself.
  // 借用命令权限解析规则把声明拆为读、写、执行要求。
  MonCommand mon_command {"", "", "", m_command_perms};
  // 结合会话实体、来源地址、模块名与参数匹配 py 服务能力。
  return m_session->caps.is_capable(nullptr, m_session->entity_name, "py",
                                    py_module->get_name(), "", arguments,
                                    mon_command.requires_perm('r'),
                                    mon_command.requires_perm('w'),
                                    mon_command.requires_perm('x'),
                                    m_session->get_peer_addr());
}
