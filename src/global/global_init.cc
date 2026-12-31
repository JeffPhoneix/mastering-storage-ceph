// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <filesystem>
#include <memory>
#include <sstream>
#include "acconfig.h"
#ifdef HAVE_BREAKPAD
#include <breakpad/client/linux/handler/exception_handler.h>
#include <breakpad/client/linux/handler/minidump_descriptor.h>
#include <breakpad/google_breakpad/common/minidump_format.h>
#endif
#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/code_environment.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/signal.h"
#include "common/version.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "global/pidfile.h"
#include "global/signal_handler.h"
#include "include/compat.h"
#include "include/str_list.h"
#include "log/Log.h"
#include "mon/MonClient.h"

#ifndef _WIN32
#include <pwd.h>
#include <grp.h>
#endif
#include <errno.h>

#ifdef HAVE_SYS_PRCTL_H
#include <sys/prctl.h>
#endif

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_

namespace fs = std::filesystem;

using std::cerr;
using std::string;

// 让后续全局配置访问和进程名查询指向本次初始化的进程环境。
static void global_init_set_globals(CephContext *cct)
{
  // 只发布借用地址，初始引用稍后由 global_init 的返回值接管。
  g_ceph_context = cct;
  // 把进程名写入固定大小的全局缓冲区。
  get_process_name(g_process_name, sizeof(g_process_name));
}

static void output_ceph_version()
{
  char buf[1024];
  snprintf(buf, sizeof(buf), "%s, process %s, pid %d",
	   pretty_version_to_str().c_str(),
	   get_process_name_cpp().c_str(), getpid());
  generic_dout(0) << buf << dendl;
}

// 把未指定的字符串转换为空指针，供配置搜索和路径检查区分缺省值。
static const char* c_str_or_null(const std::string &str)
{
  if (str.empty())
    return NULL;
  // 非空时借用原字符串存储，调用者须保持其有效。
  return str.c_str();
}

// 为延后降权的进程调整已创建路径的归属，调用处只依赖告警。
static int chown_path(const std::string &pathname, const uid_t owner, const gid_t group,
		      const std::string &uid_str, const std::string &gid_str)
{
  // Windows 直接返回成功，其他平台遇空路径也跳过，实际变更失败则返回负错误码。
  // 系统调用使用数值身份，用户名和组名仅供失败时显示。
  #ifdef _WIN32
  return 0;
  #else

  const char *pathname_cstr = c_str_or_null(pathname);

  if (!pathname_cstr) {
    return 0;
  }

  int r = ::chown(pathname_cstr, owner, group);

  if (r < 0) {
    r = -errno;
    cerr << "warning: unable to chown() " << pathname << " as "
	 << uid_str << ":" << gid_str << ": " << cpp_strerror(r) << std::endl;
  }

  return r;
  #endif
}

// 先完成无需连接 MON 的配置阶段，让调用者能据此选择后续启动标志。
void global_pre_init(
  const std::map<std::string,std::string> *defaults,
  std::vector < const char* >& args,
  uint32_t module_type, code_environment_t code_env,
  int flags)
{
  // 分别接收早期参数指定的配置搜索列表和集群名。
  std::string conf_file_list;
  std::string cluster = "";

  // ensure environment arguments are included in early processing
  // 提前合入环境参数，使其中的身份和配置路径也参与首次解析。
  env_to_vec(args);

  // 按模块类型解析实体身份，并从参数列表中取出早期选项。
  CephInitParameters iparams = ceph_argparse_early_args(
    args, module_type,
    &cluster, &conf_file_list);

  // 按进程环境和启动标志创建上下文，后续配置层都写入同一代理。
  CephContext *cct = common_preinit(iparams, code_env, flags);
  // 先写入集群名，配置搜索路径中的集群变量才能按目标集群展开。
  cct->_conf->cluster = cluster;
  // 发布上下文后普通构建才可通过 g_conf 访问它。
  global_init_set_globals(cct);
  auto& conf = cct->_conf;

  // 任一禁用标志都让后续启动跳过向 MON 获取配置。
  if (flags & (CINIT_FLAG_NO_DEFAULT_CONFIG_FILE|
	       CINIT_FLAG_NO_MON_CONFIG)) {
    conf->no_mon_config = true;
  }

  // alternate defaults
  // 调用者可不提供额外默认值，提供时逐项设置在文件配置之前。
  if (defaults) {
    for (auto& i : *defaults) {
      // 以默认值层级写入，允许后续显式配置覆盖。
      conf.set_val_default(i.first, i.second);
    }
  }

  // 此时才读到的禁用文件选项只修改本次解析的局部标志。
  if (conf.get_val<bool>("no_config_file")) {
    flags |= CINIT_FLAG_NO_DEFAULT_CONFIG_FILE;
  }

  // 空列表交给配置层选择候选路径，按顺序读入缓冲区并解析到首个成功文件。
  int ret = conf.parse_config_files(c_str_or_null(conf_file_list),
				    &cerr, flags);
  // 单独处理域错误，在直接退出前主动刷出日志。
  if (ret == -EDOM) {
    cct->_log->flush();
    cerr << "global_init: error parsing config file." << std::endl;
    _exit(1);
  }
  // 没有可用文件时还要区分显式搜索列表与默认搜索。
  else if (ret == -ENOENT) {
    // 已禁用默认文件时，缺失文件不会在这里中止启动。
    if (!(flags & CINIT_FLAG_NO_DEFAULT_CONFIG_FILE)) {
      // 要求搜索指定列表却全部落空时立即退出，避免带错配置启动。
      if (conf_file_list.length()) {
	cct->_log->flush();
	cerr << "global_init: unable to open config file from search list "
	     << conf_file_list << std::endl;
        _exit(1);
      } else {
	// 仅默认搜索落空时允许沿用已有默认值。
	cerr << "did not load config file, using default settings."
	     << std::endl;
      }
    }
  }
  // 其他读取或解析错误均带上配置层的错误详情退出。
  else if (ret) {
    cct->_log->flush();
    cerr << "global_init: error reading config file. "
         << conf.get_parse_error() << std::endl;
    _exit(1);
  }

  // environment variables override (CEPH_ARGS, CEPH_KEYRING)
  // 文件层之后再应用与模块有关的环境配置。
  conf.parse_env(cct->get_module_type());

  // command line (as passed by caller)
  // 解析剩余通用选项，留下守护进程自己的参数供入口继续处理。
  conf.parse_argv(args);

  // 即使只调用预初始化，也会在日志线程尚未启动时启动它。
  if (!cct->_log->is_started()) {
    cct->_log->start();
  }

  // do the --show-config[-val], if present in argv
  conf.do_argv_commands();

  // Now we're ready to complain about config file parse errors
  g_conf().complain_about_parse_error(g_ceph_context);
}

#ifdef HAVE_BREAKPAD
static bool dumpCallback(
    const google_breakpad::MinidumpDescriptor& descriptor, void* context,
    bool succeeded) {
  char buf[1024];
  if (succeeded) {
    snprintf(buf, sizeof(buf), "minidump created in path %s",
             descriptor.path());
  } else {
    snprintf(buf, sizeof(buf), "failed to create minidump in path %s",
             descriptor.path());
  }
  dout_emergency(buf);
  return succeeded;
}
#endif

// 完成一次进程级初始化，交回上下文后守护进程仍需决定是否派生子进程。
boost::intrusive_ptr<CephContext>
global_init(const std::map<std::string,std::string> *defaults,
	    std::vector < const char* >& args,
	    uint32_t module_type, code_environment_t code_env,
	    int flags, bool run_pre_init)
{
  // Ensure we're not calling the global init functions multiple times.
  // 静态标志用于发现重复调用，入口仍依赖启动阶段串行执行。
  static bool first_run = true;
  // 默认路径要求尚未发布上下文，由这里负责本地配置阶段。
  if (run_pre_init) {
    // We will run pre_init from here (default).
    ceph_assert(!g_ceph_context && first_run);
    global_pre_init(defaults, args, module_type, code_env, flags);
  } else {
    // Caller should have invoked pre_init manually.
    // 分阶段入口沿用已发布的上下文，避免重新消费参数。
    ceph_assert(g_ceph_context && first_run);
  }
  // 两条入口汇合后都禁止第二次完成初始化。
  first_run = false;

  // Verify flags have not changed if global_pre_init() has been called
  // manually. If they have, update them.
  // 例如 RGW 读出后端类型后可追加禁用 MON 的标志。
  if (g_ceph_context->get_init_flags() != flags) {
    // 同步上下文中的标志，后续派生和权限切换也会读取它们。
    g_ceph_context->set_init_flags(flags);
    // 这里只会追加禁用状态，移除标志不会主动清除已有的配置值。
    if (flags & (CINIT_FLAG_NO_DEFAULT_CONFIG_FILE|
		 CINIT_FLAG_NO_MON_CONFIG)) {
      g_conf()->no_mon_config = true;
    }
  }

  // 非 Windows 路径在当前线程屏蔽 SIGPIPE，之后创建的线程可继承该掩码。
  #ifndef _WIN32
  // signal stuff
  int siglist[] = { SIGPIPE, 0 };
  block_signals(siglist, NULL);
  #endif

  // 致命信号处理由配置独立控制，普通异步信号要由守护进程另行注册。
  if (g_conf()->fatal_signal_handlers) {
    install_standard_sighandlers();
  }

#ifdef HAVE_BREAKPAD
  if (g_conf()->breakpad) {
    google_breakpad::MinidumpDescriptor descriptor(g_conf()->crash_dir);
    g_ceph_context->_ex_handler.reset(
	new google_breakpad::ExceptionHandler(descriptor, nullptr, dumpCallback, nullptr, true, -1));
  }
#else
  if (g_conf()->breakpad) {
    cerr << "breakpad crash reporting requested, but disabled at build time"
         << std::endl;
  }
#endif

  ceph::register_assert_context(g_ceph_context);

  // 按配置登记退出刷日志的动作，直接调用 _exit 的路径仍须自行刷新。
  if (g_conf()->log_flush_on_exit)
    g_ceph_context->_log->set_flush_on_exit();

  // drop privileges?
  // 先暂存权限切换结果，等日志观察者完成配置后再输出。
  std::ostringstream priv_ss;

  // 非 Windows 路径按真实用户号判断权限，非特权用户指定的用户和组只触发警告。
  // 特权进程先解析用户，按用户名查询时同时采用其主组，显式组配置随后覆盖。
  // 数值用户号即使查不到用户记录也会保留，按名称查询用户或组失败则退出。
  // 匹配路径先展开再查询，查询失败退出，属主或属组不符则把两个目标编号都置零。
  // 目标身份先记入上下文，延后降权时留给后续阶段使用，否则先切组再切用户，任一步失败都退出。
  // 立即切换时会尝试更新 HOME，更新失败只告警。
  #ifndef _WIN32
  // consider --setuser root a no-op, even if we're not root
  if (getuid() != 0) {
    if (g_conf()->setuser.length()) {
      cerr << "ignoring --setuser " << g_conf()->setuser << " since I am not root"
	   << std::endl;
    }
    if (g_conf()->setgroup.length()) {
      cerr << "ignoring --setgroup " << g_conf()->setgroup
	   << " since I am not root" << std::endl;
    }
  } else if (g_conf()->setgroup.length() ||
             g_conf()->setuser.length()) {
    uid_t uid = 0;  // zero means no change; we can only drop privs here.
    gid_t gid = 0;
    std::string uid_string;
    std::string gid_string;
    std::string home_directory;
    if (g_conf()->setuser.length()) {
      char buf[4096];
      struct passwd pa;
      struct passwd *p = 0;

      uid = atoi(g_conf()->setuser.c_str());
      if (uid) {
        getpwuid_r(uid, &pa, buf, sizeof(buf), &p);
      } else {
	getpwnam_r(g_conf()->setuser.c_str(), &pa, buf, sizeof(buf), &p);
        if (!p) {
	  cerr << "unable to look up user '" << g_conf()->setuser << "'"
	       << std::endl;
	  exit(1);
        }

        uid = p->pw_uid;
        gid = p->pw_gid;
        uid_string = g_conf()->setuser;
      }

      if (p && p->pw_dir != nullptr) {
        home_directory = std::string(p->pw_dir);
      }
    }
    if (g_conf()->setgroup.length() > 0) {
      gid = atoi(g_conf()->setgroup.c_str());
      if (!gid) {
	// There's no actual well-defined max that I could find in
	// library documentation. If we're allocating on the heap,
	// 64KiB seems at least reasonable.
	static constexpr std::size_t size = 64 * 1024;
	auto buf = std::make_unique_for_overwrite<char[]>(size);
	struct group gr;
	struct group *g = 0;
	getgrnam_r(g_conf()->setgroup.c_str(), &gr, buf.get(), size, &g);
	if (!g) {
	  cerr << "unable to look up group '" << g_conf()->setgroup << "'"
	       << ": " << cpp_strerror(errno) << std::endl;
	  exit(1);
	}
	gid = g->gr_gid;
	gid_string = g_conf()->setgroup;
      }
    }
    if ((uid || gid) &&
	g_conf()->setuser_match_path.length()) {
      // induce early expansion of setuser_match_path config option
      string match_path = g_conf()->setuser_match_path;
      g_conf().early_expand_meta(match_path, &cerr);
      struct stat st;
      int r = ::stat(match_path.c_str(), &st);
      if (r < 0) {
	cerr << "unable to stat setuser_match_path "
	     << g_conf()->setuser_match_path
	     << ": " << cpp_strerror(errno) << std::endl;
	exit(1);
      }
      if ((uid && uid != st.st_uid) ||
	  (gid && gid != st.st_gid)) {
	cerr << "WARNING: will not setuid/gid: " << match_path
	     << " owned by " << st.st_uid << ":" << st.st_gid
	     << " and not requested " << uid << ":" << gid
	     << std::endl;
	uid = 0;
	gid = 0;
	uid_string.erase();
	gid_string.erase();
      } else {
	priv_ss << "setuser_match_path "
		<< match_path << " owned by "
		<< st.st_uid << ":" << st.st_gid << ". ";
      }
    }
    g_ceph_context->set_uid_gid(uid, gid);
    g_ceph_context->set_uid_gid_strings(uid_string, gid_string);
    if ((flags & CINIT_FLAG_DEFER_DROP_PRIVILEGES) == 0) {
      if (setgid(gid) != 0) {
	cerr << "unable to setgid " << gid << ": " << cpp_strerror(errno)
	     << std::endl;
	exit(1);
      }
#if defined(HAVE_SYS_PRCTL_H)
      if (g_conf().get_val<bool>("set_keepcaps")) {
	if (prctl(PR_SET_KEEPCAPS, 1) == -1) {
	  cerr << "warning: unable to set keepcaps flag: " << cpp_strerror(errno) << std::endl;
	}
      }
#endif
      if (setuid(uid) != 0) {
	cerr << "unable to setuid " << uid << ": " << cpp_strerror(errno)
	     << std::endl;
	exit(1);
      }
      if (setenv("HOME", home_directory.c_str(), 1) != 0) {
	cerr << "warning: unable to set HOME to " << home_directory << ": "
             << cpp_strerror(errno) << std::endl;
      }
      priv_ss << "set uid:gid to " << uid << ":" << gid << " (" << uid_string << ":" << gid_string << ")";
    } else {
      priv_ss << "deferred set uid:gid to " << uid << ":" << gid << " (" << uid_string << ":" << gid_string << ")";
    }
  }
  #endif /* _WIN32 */

#if defined(HAVE_SYS_PRCTL_H)
  if (prctl(PR_SET_DUMPABLE, 1) == -1) {
    cerr << "warning: unable to set dumpable flag: " << cpp_strerror(errno) << std::endl;
  }
#  if defined(PR_SET_THP_DISABLE)
  if (!g_conf().get_val<bool>("thp") && prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0) == -1) {
    cerr << "warning: unable to disable THP: " << cpp_strerror(errno) << std::endl;
  }
#  endif
#endif

  //
  // Utterly important to run first network connection after setuid().
  // In case of rdma transport uverbs kernel module starts returning
  // -EACCESS on each operation if credentials has been changed, see
  // callers of ib_safe_file_access() for details.
  //
  // fork() syscall also matters, so daemonization won't work in case
  // of rdma.
  //
  // 允许获取集群配置时才启动临时会话，禁用时直接应用本地结果。
  if (!g_conf()->no_mon_config) {
    // make sure our mini-session gets legacy values
    // 先刷新旧式配置字段，临时客户端建立连接时就要读取它们。
    g_conf().apply_changes(nullptr);

    // 临时会话只启动一个事件循环工作线程。
    ceph::async::io_context_pool cp(1);
    // 把线程池的事件循环借给临时客户端，作用域覆盖整个取配置过程。
    MonClient mc_bootstrap(g_ceph_context, cp);
    // 客户端负责认证、等待映射和配置并应用收到的值，旧版 MON 也可能无需下发配置。
    if (mc_bootstrap.get_monmap_and_config() < 0) {
      // 失败后先停止事件循环并等待工作线程退出，随后的直接退出不会执行局部析构。
      cp.stop();
      // 主动刷新日志后结束进程，不自动退回仅用本地配置的模式。
      g_ceph_context->_log->flush();
      cerr << "failed to fetch mon config (--no-mon-config to skip)"
	   << std::endl;
      _exit(1);
    }
    // 成功后也回收临时线程，后面的派生阶段不再需要这次会话。
    cp.stop();
  }

  // Expand metavariables. Invoke configuration observers. Open log file.
  // 两条路径在此统一展开配置变量，并向观察者交付变更。
  g_conf().apply_changes(nullptr);

  // 仅在配置了运行目录且允许执行守护进程动作时准备该目录。
  if (g_conf()->run_dir.length() &&
      code_env == CODE_ENVIRONMENT_DAEMON &&
      !(flags & CINIT_FLAG_NO_DAEMON_ACTIONS)) {

    // 已有目录保持原权限，缺失时只创建指定的这一层。
    if (!fs::exists(g_conf()->run_dir.c_str())) {
      std::error_code ec;
      // 创建未成功只打印警告，仍会继续尝试设置权限。
      if (!fs::create_directory(g_conf()->run_dir, ec)) {
       cerr << "warning: unable to create " << g_conf()->run_dir
            << ec.message() << std::endl;
      }
      // 将目录权限设为 0755，此重载出错时可抛出文件系统异常。
      fs::permissions(
        g_conf()->run_dir.c_str(),
        fs::perms::owner_all |
        fs::perms::group_read | fs::perms::group_exec |
        fs::perms::others_read | fs::perms::others_exec);
    }
  }

  // call all observers now.  this has the side-effect of configuring
  // and opening the log file immediately.
  // 即使配置值未改变也通知全部观察者，让日志等组件取得初始设置。
  g_conf().call_all_observers();

  if (priv_ss.str().length()) {
    dout(0) << priv_ss.str() << dendl;
  }

  // 只有延后降权且保存了非零目标身份时，才提前转交已创建的资源。
  if ((flags & CINIT_FLAG_DEFER_DROP_PRIVILEGES) &&
      (g_ceph_context->get_set_uid() || g_ceph_context->get_set_gid())) {
    // Fix ownership on log files and run directories if needed.
    // Admin socket files are chown()'d during the common init path _after_
    // the service thread has been started. This is sadly a bit of a hack :(
    // 运行目录使用配置中的路径，归属调整失败不会在这里终止启动。
    chown_path(g_conf()->run_dir,
	       g_ceph_context->get_set_uid(),
	       g_ceph_context->get_set_gid(),
	       g_ceph_context->get_set_uid_string(),
	       g_ceph_context->get_set_gid_string());
    // 日志文件由日志组件自行调整归属，管理套接字留到公共初始化后段。
    g_ceph_context->_log->chown_log_file(
      g_ceph_context->get_set_uid(),
      g_ceph_context->get_set_gid());
  }

  // Now we're ready to complain about config file parse errors
  g_conf().complain_about_parse_error(g_ceph_context);

  // test leak checking
  if (g_conf()->debug_deliberately_leak_memory) {
    derr << "deliberately leaking some memory" << dendl;
    char *s = new char[1234567];
    (void)s;
    // cppcheck-suppress memleak
  }

  if (code_env == CODE_ENVIRONMENT_DAEMON && !(flags & CINIT_FLAG_NO_DAEMON_ACTIONS))
    output_ceph_version();

  // 依次优先采用显式位置、位置钩子或默认主机位置，初始化失败则终止。
  if (g_ceph_context->crush_location.init_on_startup()) {
    cerr << " failed to init_on_startup : " << cpp_strerror(errno) << std::endl;
    exit(1);
  }

  // 传入 false 接管创建时已有的引用，避免为全局裸指针额外增加一次计数。
  return boost::intrusive_ptr<CephContext>{g_ceph_context, false};
}

void global_print_banner(void)
{
  output_ceph_version();
}

// 决定是否需要派生，前台运行时在这里直接完成进程号登记。
int global_init_prefork(CephContext *cct)
{
  // 非守护进程不写进程号文件，也不执行派生准备。
  if (g_code_env != CODE_ENVIRONMENT_DAEMON)
    return -1;

  const auto& conf = cct->_conf;
  // 前台模式下当前进程号就是最终服务进程号。
  if (!conf->daemonize) {

    // 配置了文件却无法取得写入资格或写入失败时终止启动。
    if (pidfile_write(conf->pid_file) < 0)
      exit(1);

    // 延后降权时将刚创建的文件交给最终运行身份。
    if ((cct->get_init_flags() & CINIT_FLAG_DEFER_DROP_PRIVILEGES) &&
	(cct->get_set_uid() || cct->get_set_gid())) {
      chown_path(conf->pid_file, cct->get_set_uid(), cct->get_set_gid(),
		 cct->get_set_uid_string(), cct->get_set_gid_string());
    }
    // 前台不会经过派生通知，直接移除临时通信栈的关联对象。
    cct->drop_temp_messenger_obj();
    // 负一通知调用者跳过派生，前台初始化仍可继续。
    return -1;
  }

  // 通知派生观察者并移除标记为不可跨派生保留的关联对象。
  cct->notify_pre_fork();
  // stop log thread
  // 先刷出已有日志再停线程，子进程随后单独重启日志。
  cct->_log->flush();
  cct->_log->stop();
  return 0;
}

// 为无需自行等待子进程就绪的入口串联派生前后步骤。
void global_init_daemonize(CephContext *cct)
{
  // 前台或非守护进程在此结束，不再执行子进程的重定向。
  if (global_init_prefork(cct) < 0)
    return;

// 支持的平台让 daemon 保留工作目录和标准描述符，失败即退出，成功后分两步恢复并重定向。
#if !defined(_AIX) && !defined(_WIN32)
  int ret = daemon(1, 1);
  if (ret) {
    ret = errno;
    derr << "global_init_daemonize: BUG: daemon error: "
	 << cpp_strerror(ret) << dendl;
    exit(1);
  }
 
  global_init_postfork_start(cct);
  global_init_postfork_finish(cct);
#else
# warning daemon not supported on aix
#endif
}

/* Make file descriptors 0, 1, and possibly 2 point to /dev/null.
 *
 * Instead of just closing fd, we redirect it to /dev/null with dup2().
 * We have to do this because otherwise some arbitrary call to open() later
 * in the program might get back one of these file descriptors. It's hard to
 * guarantee that nobody ever writes to stdout, even though they're not
 * supposed to.
 */
// 用空设备占住标准描述符编号，避免后续打开的业务文件接收标准流输出。
int reopen_as_null(CephContext *cct, int fd)
{
  // 临时描述符可读可写，同一函数可用于输入和输出。
  int newfd = open(DEV_NULL, O_RDWR | O_CLOEXEC);
  // 打开失败时原目标未改动，返回负一。
  if (newfd < 0) {
    int err = errno;
    lderr(cct) << __func__ << " failed to open /dev/null: " << cpp_strerror(err)
	       << dendl;
    return -1;
  }
  // atomically dup newfd to target fd.  target fd is implicitly closed if
  // open and atomically replaced; see man dup2
  // 原子替换目标编号，避免先关闭再复制之间被其他打开操作占用。
  int r = dup2(newfd, fd);
  // 复制失败直接返回，当前错误路径没有关闭临时描述符。
  if (r < 0) {
    int err = errno;
    lderr(cct) << __func__ << " failed to dup2 " << fd << ": "
	       << cpp_strerror(err) << dendl;
    return -1;
  }
  // close newfd (we cloned it to target fd)
  // 此处假定两个编号不同，若目标原本空闲且被 open 取到，关闭也会影响目标。
  VOID_TEMP_FAILURE_RETRY(close(newfd));
  // N.B. FD_CLOEXEC is cleared on fd (see dup2(2))
  return 0;
}

// 在子进程中恢复依赖线程和进程身份的资源，暂留输出通道。
void global_init_postfork_start(CephContext *cct)
{
  // reexpand the meta in child process
  // 刷新可能仍含父进程信息的配置项。
  cct->_conf.finalize_reexpand_meta();

  // restart log thread
  // 先恢复日志线程，再通知观察者执行派生后的工作。
  cct->_log->start();
  cct->notify_post_fork();

  // 先重定向标准输入，失败返回值在此未检查。
  reopen_as_null(cct, STDIN_FILENO);

  const auto& conf = cct->_conf;
  // 此时才写子进程号，失败则退出，父进程无需替它登记。
  if (pidfile_write(conf->pid_file) < 0)
    exit(1);

  // 和前台路径一样，延后降权时预先调整进程号文件归属。
  if ((cct->get_init_flags() & CINIT_FLAG_DEFER_DROP_PRIVILEGES) &&
      (cct->get_set_uid() || cct->get_set_gid())) {
    chown_path(conf->pid_file, cct->get_set_uid(), cct->get_set_gid(),
	       cct->get_set_uid_string(), cct->get_set_gid_string());
  }
}

// 由调用者决定何时结束可向启动终端输出消息的阶段。
void global_init_postfork_finish(CephContext *cct)
{
  /* We only close stdout+stderr once the caller decides the daemonization
   * process is finished.  This way we can allow error or other messages to be
   * propagated in a manner that the user is able to see.
   */
  // 保留标准错误的标志只控制这一支，不影响标准输出。
  if (!(cct->get_init_flags() & CINIT_FLAG_NO_CLOSE_STDERR)) {
    // 调用方检查非零结果，但当前封装没有向上传递重定向错误。
    int ret = global_init_shutdown_stderr(cct);
    if (ret) {
      derr << "global_init_daemonize: global_init_shutdown_stderr failed with "
	   << "error code " << ret << dendl;
      exit(1);
    }
  }

  // 无论标准错误是否保留，都尝试把标准输出转向空设备。
  reopen_as_null(cct, STDOUT_FILENO);

  ldout(cct, 1) << "finished global_init_daemonize" << dendl;
}


// 按配置切换进程工作目录，失败时仍在原目录继续。
void global_init_chdir(const CephContext *cct)
{
  const auto& conf = cct->_conf;
  // 未指定目录时保持启动时的路径解析基准。
  if (conf->chdir.empty())
    return;
  // 系统调用失败只记录原因，不改变调用者控制流。
  if (::chdir(conf->chdir.c_str())) {
    int err = errno;
    derr << "global_init_chdir: failed to chdir to directory: '"
	 << conf->chdir << "': " << cpp_strerror(err) << dendl;
  }
}

// 同时处理标准错误描述符和日志组件的标准错误输出级别。
int global_init_shutdown_stderr(CephContext *cct)
{
  // 忽略底层返回值，即使替换失败也继续关闭日志输出。
  reopen_as_null(cct, STDERR_FILENO);
  // 普通日志与崩溃日志的标准错误阈值均设为负数。
  cct->_log->set_stderr_level(-2, -2);
  return 0;
}

// 启动时预加载纠删码插件，让调用者能在使用编码器前发现加载错误。
int global_init_preload_erasure_code(const CephContext *cct)
{
  const auto& conf = cct->_conf;
  // 保留配置原文，后面的兼容性检查不改写实际加载列表。
  string plugins = conf->osd_erasure_code_plugins;

  // validate that this is a not a legacy plugin
  std::list<string> plugins_list;
  // 按与注册表相同的规则拆开插件名，逐个检查旧名称。
  get_str_list(plugins, plugins_list);
  for (auto i = plugins_list.begin(); i != plugins_list.end(); ++i) {
	string plugin_name = *i;
	// 每轮清空替代名称，防止上一个插件的建议沿用到下一项。
	string replacement = "";

	// 这些带实现后缀的旧名称统一建议改用 jerasure。
	if (plugin_name == "jerasure_generic" || 
	    plugin_name == "jerasure_sse3" ||
	    plugin_name == "jerasure_sse4" ||
	    plugin_name == "jerasure_neon") {
	  replacement = "jerasure";
	}
	// 同样识别旧的 shec 实现名称。
	else if (plugin_name == "shec_generic" ||
		 plugin_name == "shec_sse3" ||
		 plugin_name == "shec_sse4" ||
		 plugin_name == "shec_neon") {
	  replacement = "shec";
	}

	// 匹配旧名只告警，既不跳过也不自动替换。
	if (replacement != "") {
	  dout(0) << "WARNING: osd_erasure_code_plugins contains plugin "
		  << plugin_name << " that is now deprecated. Please modify the value "
		  << "for osd_erasure_code_plugins to use "  << replacement << " instead." << dendl;
	}
  }

  std::stringstream ss;
  // 注册表持锁按原列表在指定目录加载，首个失败会中断后续加载。
  int r = ceph::ErasureCodePluginRegistry::instance().preload(
    plugins,
    conf.get_val<std::string>("erasure_code_dir"),
    &ss);
  // 按结果选择日志级别，返回原错误码供 OSD 等调用者决定是否退出。
  if (r)
    derr << ss.str() << dendl;
  else
    dout(0) << ss.str() << dendl;
  return r;
}
