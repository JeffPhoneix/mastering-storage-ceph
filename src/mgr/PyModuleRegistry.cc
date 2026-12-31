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

#include "PyModuleRegistry.h"

#include <filesystem>
#include <iomanip>  // for std::quoted
#include <boost/scope_exit.hpp>

#include "include/stringify.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/split.h"

#include "BaseMgrModule.h"
#include "PyOSDMap.h"
#include "BaseMgrStandbyModule.h"
#include "Gil.h"
#include "MgrContext.h"
#include "mgr/mgr_commands.h"

#include "ActivePyModules.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr

#undef dout_prefix
#define dout_prefix *_dout << "mgr[py] "

namespace fs = std::filesystem;

// 旧版本遗留的常驻模块名无需再按缺失实例上报。
std::set<std::string> obsolete_modules = {
  "orchestrator_cli",
};

// 在获知主备身份前建立解释器和本地模块目录。
void PyModuleRegistry::init()
{
  // 初始化期间独占注册表，查询者只能看到整轮探测结束后的目录。
  std::lock_guard locker(lock);

  // Set up global python interpreter
  PyConfig py_config;
  // do not enable isolated mode, otherwise we would not be able to have access
  // to the site packages. since we cannot import any module before initializing
  // the interpreter, we would not be able to use "site" module for retrieving
  // the path to site packager. we import "site" module for retrieving
  // sitepackages in Python < 3.8 though, this does not apply to the
  // initialization with PyConfig.
  // 沿用普通 Python 搜索环境，使插件能导入已安装的依赖。
  PyConfig_InitPythonConfig(&py_config);
  // 退出初始化作用域时归还配置结构分配的字符串等资源。
  BOOST_SCOPE_EXIT_ALL(&py_config) {
    PyConfig_Clear(&py_config);
  };
#if PY_VERSION_HEX >= 0x030b0000
  py_config.safe_path = 0;
#endif
  // 保留宿主的参数、标准流和信号处理方式。
  py_config.parse_argv = 0;
  py_config.configure_c_stdio = 0;
  py_config.install_signal_handlers = 0;
  py_config.pathconfig_warnings = 0;

  PyStatus status;
  // 使用构建时指定的解释器路径推导运行环境，配置失败会触发断言。
  status = PyConfig_SetBytesString(&py_config, &py_config.program_name, MGR_PYTHON_EXECUTABLE);
  ceph_assertf(!PyStatus_Exception(status), "PyConfig_SetBytesString: %s:%s", status.func, status.err_msg);
  // Some python modules do not cope with an unpopulated argv, so lets
  // fake one.  This step also picks up site-packages into sys.path.
  const wchar_t* argv[] = {L"ceph-mgr"};
  // 给依赖 sys.argv[0] 的模块提供进程名。
  status = PyConfig_SetArgv(&py_config, 1, (wchar_t *const *)argv);
  ceph_assertf(!PyStatus_Exception(status), "PyConfig_SetArgv: %s:%s", status.func, status.err_msg);
  // Add more modules
  // 只有后台运行时才登记标准流重定向入口。
  if (g_conf().get_val<bool>("daemonize")) {
    PyImport_AppendInittab("ceph_logger", PyModule::init_ceph_logger);
  }
  // 在解释器启动前登记主备模块和地图包装类所在的内建模块。
  PyImport_AppendInittab("ceph_module", PyModule::init_ceph_module);
  // Configure sys.path to include mgr_module_path
  auto pythonpath_env = g_conf().get_val<std::string>("mgr_module_path");
  // 将已有搜索路径接在模块目录之后，优先查找本机插件。
  if (const char* pythonpath = getenv("PYTHONPATH")) {
    pythonpath_env += ":";
    pythonpath_env += pythonpath;
  }
  // 将合并结果交给本次嵌入式解释器配置。
  status = PyConfig_SetBytesString(&py_config, &py_config.pythonpath_env, pythonpath_env.data());
  ceph_assertf(!PyStatus_Exception(status), "PyConfig_SetBytesString: %s:%s", status.func, status.err_msg);
  dout(10) << "set PYTHONPATH to " << std::quoted(pythonpath_env) << dendl;
  // 全局初始化失败会中止进程，尚未进入可逐个跳过插件的阶段。
  status = Py_InitializeFromConfig(&py_config);
  ceph_assertf(!PyStatus_Exception(status), "Py_InitializeFromConfig: %s:%s", status.func, status.err_msg);

  // Drop the GIL and remember the main thread state (current
  // thread state becomes NULL)
  // 保存主线程状态并释放解释器锁，后续由各模块按需重新取得。
  pMainThreadState = PyEval_SaveThread();
  ceph_assert(pMainThreadState != nullptr);

  std::list<std::string> failed_modules;
  // 先启动监控，主模块实例创建后才登记各自线程。
  thread_monitor->start_monitoring();

  const std::string module_path = g_conf().get_val<std::string>("mgr_module_path");
  // 探测只检查目录布局和本地禁用名单。
  auto module_names = probe_modules(module_path);
  // Load python code
  // 逐包尝试导入，当前包失败不影响后面的包。
  for (const auto& module_name : module_names) {
    dout(1) << "Loading python module '" << module_name << "'" << dendl;

    // Everything starts disabled, set enabled flag on module
    // when we see first MgrMap
    auto mod = std::make_shared<PyModule>(module_name);
    // 在选定的解释器内解析类和元数据，此时还没有运行实例。
    int r = mod->load(pMainThreadState);
    // 离开模块的解释器上下文后只汇总返回码和模块名。
    if (r != 0) {
      // Don't use handle_pyerror() here; we don't have the GIL
      // or the right thread state (this is deliberate).
      derr << "Error loading module '" << module_name << "': "
        << cpp_strerror(r) << dendl;
      failed_modules.push_back(module_name);
      // Don't drop out here, load the other modules
    }
    // Record the module even if the load failed, so that we can
    // report its loading error
    // 保留失败对象，供信标和健康检查读取加载结果。
    modules[module_name] = std::move(mod);
  }
  if (module_names.empty()) {
    clog->error() << "No ceph-mgr modules found in " << module_path;
  }
  if (!failed_modules.empty()) {
    clog->error() << "Failed to load ceph-mgr modules: " << joinify(
        failed_modules.begin(), failed_modules.end(), std::string(", "));
  }
}

// 以首次收到的图确定启用状态，后续只向 MgrStandby 返回是否需要重启。
bool PyModuleRegistry::handle_mgr_map(const MgrMap &mgr_map_)
{
  // 比较旧图与替换快照共用注册表锁，避免启动路径读到半更新的状态。
  std::lock_guard l(lock);

  // 本地版本为零表示尚无比较基准。
  if (mgr_map.epoch == 0) {
    mgr_map = mgr_map_;

    // First time we see MgrMap, set the enabled flags on modules
    // This should always happen before someone calls standby_start
    // or active_start
    // 遍历本机已发现的包，图中独有的名字不会触发磁盘扫描。
    for (const auto &[module_name, module] : modules) {
      // 显式启用与常驻资格分别记录，查询时取并集。
      const bool enabled = (mgr_map.modules.count(module_name) > 0);
      module->set_enabled(enabled);
      // 常驻集合由当前图提供，强制禁用另在主实例启动时判断。
      const bool always_on = (mgr_map.get_always_on_modules().count(module_name) > 0);
      module->set_always_on(always_on);
    }

    // 首图只建立基准，允许调用者继续判断本机角色。
    return false;
  } else {
    // 只比较影响模块选择的三组名字，单纯版本递增无需重启。
    bool modules_changed = mgr_map_.modules != mgr_map.modules ||
      mgr_map_.get_always_on_modules() != mgr_map.get_always_on_modules() ||
      mgr_map_.force_disabled_modules != mgr_map.force_disabled_modules;
    // 即使三组名字未变，也要保存最新的主节点和服务地址。
    mgr_map = mgr_map_;

    // 已有备实例时同步它们读取的图副本。
    if (standby_modules != nullptr) {
      standby_modules->handle_mgr_map(mgr_map_);
    }

    // 由外层决定重启，当前进程不逐个改写启用位。
    return modules_changed;
  }
}



// 本机作为备节点时仅为提供备类的插件创建实例。
void PyModuleRegistry::standby_start(MonClient &mc, Finisher &f)
{
  // 将角色检查与备模块容器的安装串行化。
  std::lock_guard l(lock);
  ceph_assert(active_modules == nullptr);
  ceph_assert(standby_modules == nullptr);

  // Must have seen a MgrMap by this point, in order to know
  // which modules should be enabled
  // 只有首图已经设置启用位才可筛选插件。
  ceph_assert(mgr_map.epoch > 0);

  dout(4) << "Starting modules in standby mode" << dendl;

  // 传入当前图和共享配置，备实例据此查询主服务地址和选项。
  standby_modules.reset(new StandbyPyModules(
        mgr_map, module_config, clog, mc, f));

  std::set<std::string> failed_modules;
  // 每个候选都先检查图中资格和依赖自检结果。
  for (const auto &i : modules) {
    if (!(i.second->is_enabled() && i.second->get_can_run())) {
      // report always_on modules with a standby mode that won't run
      // 仅对声明了备类却无法启动的常驻模块汇总报错。
      if (i.second->is_always_on() && i.second->pStandbyClass) {
        failed_modules.insert(i.second->get_name());
      }
      continue;
    }

    // 没有备类的插件仍可在以后升主时启动。
    if (i.second->pStandbyClass) {
      dout(4) << "starting module " << i.second->get_name() << dendl;
      // 提交备实例构造任务，成功后才启动服务线程。
      standby_modules->start_one(i.second);
    } else {
      dout(4) << "skipping module '" << i.second->get_name() << "' because "
                 "it does not implement a standby mode" << dendl;
    }
  }

  if (!failed_modules.empty()) {
    clog->error() << "Failed to execute ceph-mgr module(s) in standby mode: "
        << joinify(failed_modules.begin(), failed_modules.end(),
                   std::string(", "));
  }
}

// Mgr 初始化时切换到主角色并提交各插件的启动任务。
void PyModuleRegistry::active_start(
            DaemonStateIndex &ds, ClusterState &cs,
            const std::map<std::string, std::string> &kv_store,
	    bool mon_provides_kv_sub,
            MonClient &mc, LogChannelRef clog_, LogChannelRef audit_clog_,
            Objecter &objecter_, Finisher &f,
            DaemonServer &server)
{
  // 在注册表锁内完成备容器退出与主容器安装。
  std::lock_guard locker(lock);

  dout(4) << "Starting modules in active mode" << dendl;

  // 同一进程只允许创建一次主模块容器。
  ceph_assert(active_modules == nullptr);

  // Must have seen a MgrMap by this point, in order to know
  // which modules should be enabled
  ceph_assert(mgr_map.epoch > 0);

  // 直接当选时可能从未运行备实例。
  if (standby_modules != nullptr) {
    // 等待备服务线程退出后再释放它们使用的容器。
    standby_modules->shutdown();
    standby_modules.reset();
  }

  // 把初始键值快照、订阅能力和 Mgr 持有的集群对象交给主模块。
  active_modules.reset(
    new ActivePyModules(
      module_config,
      kv_store, mon_provides_kv_sub,
      ds, cs, mc,
      clog_, audit_clog_, objecter_, f, server,
      *this, thread_monitor.get()));

  // 按模块目录逐个筛选，后续实例化由 Finisher 执行。
  for (const auto &i : modules) {
    // Anything we're skipping because of !can_run will be flagged
    // to the user separately via get_health_checks
    // 主路径要求已启用且加载成功，依赖自检为假仍可能进入启动队列。
    if (!(i.second->is_enabled() && i.second->is_loaded())) {
      dout(8) << __func__ << " Not starting module '" << i.first << "', it is "
	      << "not enabled and loaded"  << dendl;
      continue;
    }

    // These are always-on modules but user force-disabled them.
    // 强制禁用优先于常驻资格。
    if (mgr_map.force_disabled_modules.find(i.first) !=
	mgr_map.force_disabled_modules.end()) {
      dout(8) << __func__ << " Not starting module '" << i.first << "', it is "
	      << "force-disabled" << dendl;
      continue;
    }

    dout(4) << "Starting module '" << i.first << "'" << dendl;
    // start_one 先登记待启动项，返回时 Python 构造函数可能尚未执行。
    active_modules->start_one(i.second);
  }
}

// 提供从 Python 的 site 接口拼接搜索路径的辅助逻辑。
std::string PyModuleRegistry::get_site_packages()
{
  std::stringstream site_packages;

  // CPython doesn't auto-add site-packages dirs to sys.path for us,
  // but it does provide a module that we can ask for them.
  // 在当前解释器内查询安装目录。
  auto site_module = PyImport_ImportModule("site");
  ceph_assert(site_module);

  auto site_packages_fn = PyObject_GetAttrString(site_module, "getsitepackages");
  // 优先使用能直接返回目录列表的接口。
  if (site_packages_fn != nullptr) {
    auto site_packages_list = PyObject_CallObject(site_packages_fn, nullptr);
    ceph_assert(site_packages_list);

    auto n = PyList_Size(site_packages_list);
    // 保留目录顺序，只在相邻路径之间插入分隔符。
    for (Py_ssize_t i = 0; i < n; ++i) {
      if (i != 0) {
        site_packages << ":";
      }
      site_packages << PyUnicode_AsUTF8(PyList_GetItem(site_packages_list, i));
    }

    // 列表项由列表持有，这里只释放列表和函数引用。
    Py_DECREF(site_packages_list);
    Py_DECREF(site_packages_fn);
  } else {
    // Fall back to generating our own site-packages paths by imitating
    // what the standard site.py does.  This is annoying but it lets us
    // run inside virtualenvs :-/

    // 缺少直接查询接口时改用修改搜索路径的接口。
    auto site_packages_fn = PyObject_GetAttrString(site_module, "addsitepackages");
    ceph_assert(site_packages_fn);

    // 以空集合接收已知路径，再从 sys.path 获取实际结果。
    auto known_paths = PySet_New(nullptr);
    auto pArgs = PyTuple_Pack(1, known_paths);
    PyObject_CallObject(site_packages_fn, pArgs);
    Py_DECREF(pArgs);
    Py_DECREF(known_paths);
    Py_DECREF(site_packages_fn);

    auto sys_module = PyImport_ImportModule("sys");
    ceph_assert(sys_module);
    // 回退分支读取整个搜索路径，范围可能大于安装目录。
    auto sys_path = PyObject_GetAttrString(sys_module, "path");
    ceph_assert(sys_path);

    dout(1) << "sys.path:" << dendl;
    auto n = PyList_Size(sys_path);
    bool first = true;
    // 逐项复制路径，首项前不添加空路径段。
    for (Py_ssize_t i = 0; i < n; ++i) {
      dout(1) << "  " << PyUnicode_AsUTF8(PyList_GetItem(sys_path, i)) << dendl;
      if (first) {
        first = false;
      } else {
        site_packages << ":";
      }
      site_packages << PyUnicode_AsUTF8(PyList_GetItem(sys_path, i));
    }

    Py_DECREF(sys_path);
    Py_DECREF(sys_module);
  }

  // 路径已经复制到字符串流，可释放模块引用。
  Py_DECREF(site_module);

  return site_packages.str();
}

// 从配置目录的直接子项提取可尝试导入的包名。
std::vector<std::string> PyModuleRegistry::probe_modules(const std::string &path) const
{
  // 本地禁用名单在导入之前生效，与图中的强制禁用分开处理。
  const auto opt = g_conf().get_val<std::string>("mgr_disabled_modules");
  const auto disabled_modules = ceph::split(opt);

  std::vector<std::string> modules;
  for (const auto& entry: fs::directory_iterator(path)) {
    // 普通文件无法提供包内的 module.py。
    if (!fs::is_directory(entry)) {
      continue;
    }
    const std::string name = entry.path().filename();
    // 按目录名精确排除，跳过的包不会进入注册表。
    if (std::count(disabled_modules.begin(), disabled_modules.end(), name)) {
      dout(10) << "ignoring disabled module " << name << dendl;
      continue;
    }
    auto module_path = entry.path() / "module.py";
    // 入口文件存在只代表候选资格，类和依赖留给加载阶段检查。
    if (fs::exists(module_path)) {
      modules.push_back(name);
    }
  }
  return modules;
}

// 把命令描述、会话与输入原样交给主模块，返回码由命令服务应答。
int PyModuleRegistry::handle_command(
  const ModuleCommand& module_command,
  const MgrSession& session,
  const cmdmap_t &cmdmap,
  const bufferlist &inbuf,
  std::stringstream *ds,
  std::stringstream *ss)
{
  // 已建容器仍可能找不到目标实例，由下层返回对应错误。
  if (active_modules) {
    return active_modules->handle_command(module_command, session, cmdmap,
                                          inbuf, ds, ss);
  } else {
    // We do not expect to be called before active modules is up, but
    // it's straightfoward to handle this case so let's do it.
    // 主容器尚未建立时允许调用方稍后重试。
    return -EAGAIN;
  }
}

// 汇总带有模块名的命令描述供 DaemonServer 匹配。
std::vector<ModuleCommand> PyModuleRegistry::get_py_commands() const
{
  // 在注册表锁内遍历模块，再由各模块加锁追加命令。
  std::lock_guard l(lock);

  std::vector<ModuleCommand> result;
  // 此处不按运行状态筛选，命令可见性与实例可用性分开判断。
  for (const auto& i : modules) {
    i.second->get_commands(&result);
  }

  return result;
}

// 将内部命令描述转换为随信标公布的监视器命令格式。
std::vector<MonCommand> PyModuleRegistry::get_commands() const
{
  // 先取副本，后续转换无需继续占用注册表锁。
  std::vector<ModuleCommand> commands = get_py_commands();
  std::vector<MonCommand> result;
  for (auto &pyc: commands) {
    // 所有这些命令都路由到管理器。
    uint64_t flags = MonCommand::FLAG_MGR;
    // 仅声明轮询的命令额外携带轮询标志。
    if (pyc.polling) {
      flags |= MonCommand::FLAG_POLL;
    }
    result.push_back({pyc.cmdstring, pyc.helpstring, "mgr",
                        pyc.perm, flags});
  }
  return result;
}

// 把插件自报的健康项和注册表发现的故障合并到调用方结果中。
void PyModuleRegistry::get_health_checks(health_check_map_t *checks)
{
  // 固定本轮检查所用的模块目录和常驻名单。
  std::lock_guard l(lock);

  // Only the active mgr reports module issues
  // 备节点不代表主节点发布模块健康状态。
  if (active_modules) {
    // 先收集运行实例主动提交的检查项。
    active_modules->get_health_checks(checks);

    std::map<std::string, std::string> dependency_modules;
    std::map<std::string, std::string> failed_modules;

    /*
     * Break up broken modules into two categories:
     *  - can_run=false: the module is working fine but explicitly
     *    telling you that a dependency is missing.  Advise the user to
     *    read the message from the module and install what's missing.
     *  - failed=true or loaded=false: something unexpected is broken,
     *    either at runtime (from serve()) or at load time.  This indicates
     *    a bug and the user should be guided to inspect the mgr log
     *    to investigate and gather evidence.
     */

    // 按模块名分类，前面命中的分支决定本轮报告的原因。
    for (const auto &i : modules) {
      auto module = i.second;
      // 已启用且自检为假优先归入依赖告警，包括尚未完成自检的加载失败。
      if (module->is_enabled() && !module->get_can_run()) {
        dependency_modules[module->get_name()] = module->get_error_string();
      // 其余加载失败或通过自检后出现的运行故障归入错误。
      } else if ((module->is_enabled() && !module->is_loaded())
              || (module->is_failed() && module->get_can_run())) {
        // - Unloadable modules are only reported if they're enabled,
        //   to avoid spamming users about modules they don't have the
        //   dependencies installed for because they don't use it.
        // - Failed modules are only reported if they passed the can_run
        //   checks (to avoid outputting two health messages about a
        //   module that said can_run=false but we tried running it anyway)
        failed_modules[module->get_name()] = module->get_error_string();
      // 前两类都未命中时，仍在待启动集合的模块也记为初始化失败。
      } else if ((active_modules->is_pending(module->get_name()))) {
        failed_modules[module->get_name()] = "Module failed to initialize.";
      }
    }

    // report failed always_on modules as health errors
    // 再从图反查常驻模块，补上本机目录中完全缺失的名字。
    for (const auto& name : mgr_map.get_always_on_modules()) {
      // 忽略已淘汰的历史名称。
      if (obsolete_modules.count(name)) {
	continue;
      }
      // 仍在初始化的名字不再按实例缺失补报。
      if (active_modules->is_pending(name)) {
	continue;
      }
      // 仅在运行表中找不到实例时检查是否遗漏故障。
      if (!active_modules->module_exists(name)) {
        // 保留前面按模块分类时得到的具体原因，避免同一名字重复报告。
        if (failed_modules.find(name) == failed_modules.end() &&
            dependency_modules.find(name) == dependency_modules.end()) {
          failed_modules[name] = "Not found or unloadable";
        }
      }
    }

    // 依赖问题按模块计数并汇总为警告。
    if (!dependency_modules.empty()) {
      std::ostringstream ss;
      if (dependency_modules.size() == 1) {
        auto iter = dependency_modules.begin();
        ss << "Module '" << iter->first << "' has failed dependency: "
           << iter->second;
      } else if (dependency_modules.size() > 1) {
        ss << dependency_modules.size()
	   << " mgr modules have failed dependencies";
      }
      // 明细保留每个模块给出的依赖说明。
      auto& d = checks->add("MGR_MODULE_DEPENDENCY", HEALTH_WARN, ss.str(),
			    dependency_modules.size());
      for (auto& i : dependency_modules) {
	std::ostringstream ss;
        ss << "Module '" << i.first << "' has failed dependency: " << i.second;
	d.detail.push_back(ss.str());
      }
    }

    // 加载或运行故障独立汇总为错误级别。
    if (!failed_modules.empty()) {
      std::ostringstream ss;
      if (failed_modules.size() == 1) {
        auto iter = failed_modules.begin();
        ss << "Module '" << iter->first << "' has failed: " << iter->second;
      } else if (failed_modules.size() > 1) {
        ss << failed_modules.size() << " mgr modules have failed";
      }
      // 以模块数作为检查计数，并逐项附上失败原因。
      auto& d = checks->add("MGR_MODULE_ERROR", HEALTH_ERR, ss.str(),
			    failed_modules.size());
      for (auto& i : failed_modules) {
	std::ostringstream ss;
        ss << "Module '" << i.first << "' has failed: " << i.second;
	d.detail.push_back(ss.str());
      }
    }
  }
}

// 接收监视器下发的单个完整配置键及其新值。
void PyModuleRegistry::handle_config(const std::string &k, const std::string &v)
{
  // 与注册表的配置查询共用配置锁，备模块的状态锁与此锁不同。
  std::lock_guard l(module_config.lock);

  // 该回调把空串解释为删除，无法借此保留显式空值。
  if (!v.empty()) {
    // removing value to hide sensitive data going into mgr logs
    // leaving this for debugging purposes
    // dout(10) << "Loaded module_config entry " << k << ":" << v << dendl;
    dout(10) << "Loaded module_config entry " << k << ":" << dendl;
    module_config.config[k] = v;
  } else {
    // 删除本地覆盖值，后续查询可能回退到默认值。
    module_config.config.erase(k);
  }
}

// 配置项写入与通知分开，只有主实例接收配置变更回调。
void PyModuleRegistry::handle_config_notify()
{
  // 在注册表锁内检查主容器，避免与角色切换交错。
  std::lock_guard l(lock);
  if (active_modules) {
    // 由主模块层将通知分发到模块执行队列。
    active_modules->config_notify();
  }
}

// 将完成回调交给主容器，待启动集合清空后由 Finisher 执行。
void PyModuleRegistry::check_all_modules_started(Context *modules_start_complete) {
  active_modules->check_all_modules_started(modules_start_complete);
}
