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

#include <Python.h>
#include <boost/algorithm/string/replace.hpp>

#include "common/debug.h"
#include "common/errno.h"
#include "common/signal.h"
#include "common/cmdparse.h"
#include "include/compat.h"
#include "include/str_list.h"
#include "perfglue/heap_profiler.h"

#include "include/stringify.h"
#include "include/util.h" // for collect_sys_info()
#include "global/global_context.h"
#include "global/signal_handler.h"

#include "mgr/MgrContext.h"
#include "mgr/mgr_commands.h"
#include "mgr/mgr_perf_counters.h"

#include "messages/MMgrBeacon.h"
#include "messages/MMgrMap.h"
#include "Mgr.h"

#include "MgrStandby.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

using std::map;
using std::string;
using std::vector;
using namespace std::literals;
using ceph::common::cmd_getval;

class MgrHook : public AdminSocketHook {
  MgrStandby* mgr;
public:
  explicit MgrHook(MgrStandby *m) : mgr(m) {}
  int call(std::string_view admin_command,
           const cmdmap_t& cmdmap,
           const bufferlist& inbl,
           Formatter *f,
           std::ostream& errss,
           bufferlist& outbl) override {
    int r = 0;
    try {
      r = mgr->asok_command(admin_command, cmdmap, f, errss, outbl);
    } catch (const TOPNSPC::common::bad_cmd_get& e) {
      errss << e.what();
      r = -EINVAL;
    }
    return r;
  }
};

// 先组装备选实例所需的客户端和模块注册表，主服务留待地图选中后创建。
MgrStandby::MgrStandby(int argc, const char **argv) :
  Dispatcher(g_ceph_context),
  // 监视器会话使用本进程的异步线程池。
  monc{g_ceph_context, poolctx},
  // 客户端优先采用公共网络传输配置，未指定时回退到通用类型。
  client_messenger(Messenger::create(
		     g_ceph_context,
		     cct->_conf.get_val<std::string>("ms_public_type").empty() ?
			cct->_conf.get_val<std::string>("ms_type") : cct->_conf.get_val<std::string>("ms_public_type"),
		     entity_name_t::MGR(),
		     "mgr",
		     Messenger::get_random_nonce())),
  // 对象请求与管理客户端共享通信端点和监视器信息。
  objecter{g_ceph_context, client_messenger.get(), &monc, poolctx},
  mgrc(g_ceph_context, client_messenger.get(), &monc.monmap),
  // 集群与审计通道共用一个日志客户端。
  log_client(g_ceph_context, client_messenger.get(), &monc.monmap, LogClient::NO_FLAGS),
  clog(log_client.create_channel(CLOG_CHANNEL_CLUSTER)),
  audit_clog(log_client.create_channel(CLOG_CHANNEL_AUDIT)),
  // 备用模块使用独立工作队列，定时器回调则在角色锁下执行。
  finisher(g_ceph_context, "MgrStandby", "mgrsb-fin"),
  timer(g_ceph_context, lock),
  // 注册表先于主实例存在，备用期间也要接收配置和地图。
  py_module_registry(clog),
  active_mgr(nullptr),
  // 保留原始启动参数，尚未收到地图对可用状态的确认。
  orig_argc(argc),
  orig_argv(argv),
  available_in_map(false)
{
}

// 正常析构时关闭已经创建的主服务。
MgrStandby::~MgrStandby() {
  // 即使尚未通告可用，只要已创建就调用关闭流程。
  if (active_mgr) {
    active_mgr->shutdown();
    // 完成关闭后释放本层持有的共享引用。
    active_mgr.reset();
  }
  if (asok_hook) {
    g_ceph_context->get_admin_socket()->unregister_commands(asok_hook.get());
    asok_hook.reset();
  }
}

// 将日志路由、主机身份和备用模块开关纳入配置观察范围。
std::vector<std::string> MgrStandby::get_tracked_keys() const noexcept
{
  return {
    // clog & admin clog
    "clog_to_monitors"s,
    "clog_to_syslog"s,
    "clog_to_syslog_facility"s,
    "clog_to_syslog_level"s,
    "clog_to_graylog"s,
    "clog_to_graylog_host"s,
    "clog_to_graylog_port"s,
    "mgr_standby_modules"s,
    "host"s,
    "fsid"s
  };
}

// 按变化的配置项分别决定刷新通道或重新启动备用实例。
void MgrStandby::handle_conf_change(
  const ConfigProxy& conf,
  const std::set <std::string> &changed)
{
  // 输出目的地或日志身份变化时，两条通道都要重新解析配置。
  if (changed.count("clog_to_monitors") ||
      changed.count("clog_to_syslog") ||
      changed.count("clog_to_syslog_level") ||
      changed.count("clog_to_syslog_facility") ||
      changed.count("clog_to_graylog") ||
      changed.count("clog_to_graylog_host") ||
      changed.count("clog_to_graylog_port") ||
      changed.count("host") ||
      changed.count("fsid")) {
    _update_log_config();
  }
  // 已接任的实例不因备用模块开关变化而重启。
  if (changed.count("mgr_standby_modules") && !active_mgr) {
    // 仅当期望开关与备用模块容器的实际存在状态不符时重新执行。
    if (g_conf().get_val<bool>("mgr_standby_modules") != py_module_registry.have_standby_modules()) {
      dout(1) << "mgr_standby_modules now "
	      << (int)g_conf().get_val<bool>("mgr_standby_modules")
	      << ", standby modules are "
	      << (py_module_registry.have_standby_modules() ? "":"not ")
	      << "active, respawning"
	      << dendl;
      // 让新进程按当前配置重新选择是否启动备用模块。
      respawn();
    }
  }
}

int MgrStandby::asok_command(std::string_view cmd, const cmdmap_t& cmdmap,
			     Formatter* f, std::ostream& errss,
			     ceph::buffer::list& outbl)
{
  dout(10) << __func__ << ": " << cmd << dendl;
  if (cmd == "status") {
    f->open_object_section("status");
    f->close_section();
    return 0;
  } else if (cmd == "heap") {
    if (!ceph_using_tcmalloc()) {
      errss << "could not issue heap profiler command -- not using tcmalloc!";
      return -EOPNOTSUPP;
    }
    std::string heapcmd;
    cmd_getval(cmdmap, "heapcmd", heapcmd);
    std::vector<std::string> cmd_vec;
    get_str_vec(heapcmd, cmd_vec);
    std::string val;
    if (cmd_getval(cmdmap, "value", val)) {
      cmd_vec.push_back(val);
    }
    std::ostringstream outss;
    ceph_heap_profiler_handle_command(cmd_vec, outss);
    outbl.append(outss.str());
    return 0;
  } else {
    return -ENOSYS;
  }
}

// 终止信号直接结束进程，不经过正常析构和主循环收尾。
static void handle_standby_mgr_signal(int signum)
{
  derr << " *** Got signal " << sig_str(signum) << " ***" << dendl;
  _exit(0);
}

// 在角色分派开始前完成认证并启动共享组件，负值交给入口处理。
int MgrStandby::init()
{
  // 先启动信号处理，再区分可重复的重载和一次性的终止请求。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);
  register_async_signal_handler_oneshot(SIGTERM, handle_standby_mgr_signal);
  register_async_signal_handler_oneshot(SIGINT, handle_standby_mgr_signal);
  // 注册配置观察者，使后续变化能够触发本实例的回调。
  cct->_conf.add_observer(this);

  // 初始化期间阻止地图分派和定时回调观察只启动了一部分的组件。
  std::lock_guard l(lock);

  // Start finisher
  // 先启动工作队列，使备用模块接到地图后即可安排任务。
  finisher.start();

  // Initialize Messenger
  // 本层排在尾部，让前置的对象请求分派器先认领自己的消息。
  client_messenger->add_dispatcher_tail(this);
  client_messenger->add_dispatcher_head(&objecter);
  // 分派器就位后启动通信，供后续监视器认证使用。
  client_messenger->start();

  AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
  asok_hook.reset(new MgrHook(this));
  {
    int r = admin_socket->register_command("status", asok_hook.get(), "show status");
    ceph_assert(r == 0);
    r = admin_socket->register_command(
      "heap " \
      "name=heapcmd,type=CephChoices,strings=" \
      "dump|start_profiler|stop_profiler|release|get_release_rate|set_release_rate|stats " \
      "name=value,type=CephString,req=false",
      asok_hook.get(),
      "show heap usage info (available only if compiled with tcmalloc)");
    ceph_assert(r == 0);
  }

  // 启动两个异步工作线程，供客户端推进网络请求。
  poolctx.start(2);

  // Initialize MonClient
  // 初始监视器地址表构造失败时无法继续认证。
  if (monc.build_initial_monmap() < 0) {
    // 先停止通信并等待退出，再以统一的负值报告此处失败。
    client_messenger->shutdown();
    client_messenger->wait();
    return -1;
  }

  // 从版本零请求管理地图，后续主备判断依赖该订阅。
  monc.sub_want("mgrmap", 0, 0);

  // 一次声明访问各类守护进程所需的服务票据。
  monc.set_want_keys(CEPH_ENTITY_TYPE_MON|CEPH_ENTITY_TYPE_OSD
      |CEPH_ENTITY_TYPE_MDS|CEPH_ENTITY_TYPE_MGR);
  // 将监视器会话绑定到已启动的客户端通信端点。
  monc.set_messenger(client_messenger.get());

  // We must register our config callback before calling init(), so
  // that we see the initial configuration message
  // 在首次配置到达前安装逐项回调，避免漏掉模块初值。
  monc.register_config_callback([this](const std::string &k, const std::string &v){
      // removing value to hide sensitive data going into mgr logs
      // leaving this for debugging purposes
      // dout(10) << "config_callback: " << k << " : " << v << dendl;
      dout(10) << "config_callback: " << k << " : " << dendl;
      // 只有管理模块命名空间下的键由注册表接管。
      if (k.substr(0, 4) == "mgr/") {
        // 保存该键的值并用真值告知客户端本项已处理。
        py_module_registry.handle_config(k, v);
	return true;
      }
      // 其余键留给常规配置路径。
      return false;
    });
  // 批次通知与逐键保存分开，让注册表在接收变更后通知模块。
  monc.register_config_notify_callback([this]() {
      py_module_registry.handle_config_notify();
    });
  dout(4) << "Registered monc callback" << dendl;

  // 配置回调齐备后再初始化监视器客户端。
  int r = monc.init();
  // 初始化失败时先关闭监视器客户端，再停止通信并返回原错误。
  if (r < 0) {
    monc.shutdown();
    client_messenger->shutdown();
    client_messenger->wait();
    return r;
  }
  // 管理客户端初始化后加入分派链，接收其自身的协议消息。
  mgrc.init();
  client_messenger->add_dispatcher_tail(&mgrc);

  // 完成认证后才有可与地图中主实例比较的全局编号。
  r = monc.authenticate();
  // 认证失败则关闭会话并等待通信退出，不启动信标定时器。
  if (r < 0) {
    derr << "Authentication failed, did you specify a mgr ID with a valid keyring?" << dendl;
    monc.shutdown();
    client_messenger->shutdown();
    client_messenger->wait();
    return r;
  }
  // only forward monmap updates after authentication finishes, otherwise
  // monc.authenticate() will be waiting for MgrStandy::ms_dispatch()
  // to acquire the lock forever, as it is already locked in the beginning of
  // this method.
  // 当前函数仍持角色锁，等认证结束再让监视器地图进入本层分派。
  monc.set_passthrough_monmap();

  // 将认证分配的编号写入通信身份，区分同名进程的不同会话。
  client_t whoami = monc.get_global_id();
  client_messenger->set_myname(entity_name_t::MGR(whoami.v));
  // 绑定日志转发并加载两个通道的初始配置。
  monc.set_log_client(&log_client);
  _update_log_config();
  // 设定对象客户端的初始代次后再初始化并启动它。
  objecter.set_client_incarnation(0);
  objecter.init();
  objecter.start();
  // 首次安排周期任务前启动共用角色锁的定时器。
  timer.init();

  // 加载本地模块，使首轮信标能携带模块能力。
  py_module_registry.init();
  // 在周期上报前建立管理进程性能计数器。
  mgr_perf_start(g_ceph_context);


  // 在初始化持锁期间直接发送首轮信标，无需先等一个周期。
  tick();

  dout(4) << "Complete." << dendl;
  return 0;
}

// 把当前角色、可用性和模块能力打包，供 Monitor 更新管理地图。
void MgrStandby::send_beacon()
{
  // 定时器和后台初始化完成回调都必须先取得角色锁。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));
  dout(20) << state_str() << dendl;

  // 读取本地已加载模块集合，备用实例也需要报告这些能力。
  auto modules = py_module_registry.get_modules();

  // Construct a list of the info about each loaded module
  // which we will transmit to the monitor.
  std::vector<MgrMap::ModuleInfo> module_info;
  // 逐个报告名称、运行条件、错误和选项，供 Monitor 判断模块可用性。
  for (const auto &module : modules) {
    MgrMap::ModuleInfo info;
    info.name = module->get_name();
    info.error_string = module->get_error_string();
    info.can_run = module->get_can_run();
    info.module_options = module->get_options();
    // 把本轮收集的描述移入消息所需的列表。
    module_info.push_back(std::move(info));
  }

  // 收集模块使用的 RADOS 客户端，供故障切换时识别需要隔离的客户端。
  auto clients = py_module_registry.get_clients();
  for (const auto& client : clients) {
    dout(15) << "noting RADOS client for blocklist: " << client << dendl;
  }

  // Whether I think I am available (request MgrMonitor to set me
  // as available in the map).
  //
  // The active mgr is marked available if:
  // 1. The mon has chosen a standby to be active
  // 2. The chosen active mgr has all of its modules initialized
  //
  // In extreme cases, if modules take very long to initialize (a buffer of extra time
  // is allowed; see "mgr_module_load_expiration"), we will proceed to mark the chosen
  // active mgr "available" to unblock other mgr functionality such as reporting PG
  // availability. If this happens, a health error will be issued indicating which
  // mgr modules got stuck initializing (See src/mgr/PyModuleRegistry.cc). This unblocks
  // the rest of the mgr's functionality while making it clear that some modules
  // are unusuable.
  bool available = false;
  // 备用实例不参与初始化超时判断，始终报告尚不可用。
  if (active_mgr != nullptr) {
    // 正常初始化未完成时才检查超时，超过期限会把主实例置为已初始化。
    available = active_mgr->is_initialized() || active_mgr->exceeded_initialization_expiration();
  }

  // 只有准备通告可用时才附上服务端地址，其他情况发送空地址集。
  auto addrs = available ? active_mgr->get_server_addrs() : entity_addrvec_t();
  dout(10) << "sending beacon as gid " << monc.get_global_id() << dendl;

  // 客户端地址和系统信息归入元数据，与接收命令的服务端地址分开。
  map<string,string> metadata;
  metadata["addr"] = client_messenger->get_myaddr_legacy().ip_only_to_str();
  metadata["addrs"] = stringify(client_messenger->get_myaddrs());
  // 补充本机系统信息，随本轮信标一起上报。
  collect_sys_info(&metadata, g_ceph_context);

  // 用集群标识、认证编号和配置名标识发送者，并移交本轮收集的数据。
  auto m = ceph::make_message<MMgrBeacon>(monc.get_fsid(),
				 monc.get_global_id(),
                                 g_conf()->name.get_id(),
                                 addrs,
                                 available,
				 std::move(module_info),
				 std::move(metadata),
                                 std::move(clients),
				 CEPH_FEATURES_ALL);

  // 尚未可用时不发布命令集和模块服务地址。
  if (available) {
    // 在订阅地图确认可用前，每次可用信标都重带命令描述。
    if (!available_in_map) {
      // We are informing the mon that we are done initializing: inform
      // it of our command set.  This has to happen after init() because
      // it needs the python modules to have loaded.
      // 从静态命令表复制一份，避免兼容性改写影响本地命令匹配。
      std::vector<MonCommand> commands = mgr_commands;
      // 取得模块注册的动态命令，与内建命令一起发布。
      std::vector<MonCommand> py_commands = py_module_registry.get_commands();
      commands.insert(commands.end(), py_commands.begin(), py_commands.end());
      // 最低监视器版本早于 Quincy 时需移除旧解析器不支持的参数属性。
      if (monc.monmap.min_mon_release < ceph_release_t::quincy) {
	dout(10) << " stripping out positional=false quincy-ism" << dendl;
	// 遍历合并后的描述，静态和模块命令使用相同兼容规则。
	for (auto& i : commands) {
	  boost::replace_all(i.cmdstring, ",positional=false", "");
	}
      }
      // 只把处理后的描述副本放入信标。
      m->set_command_descs(commands);
      dout(4) << "going active, including " << m->get_command_descs().size()
              << " commands in beacon" << dendl;
    }

    // 可用期间每轮都刷新模块服务地址，即使命令集已获确认。
    m->set_services(active_mgr->get_services());
  }

  // 消息交给监视器客户端后仍需等待后续地图确认可用状态。
  monc.send_mon_message(std::move(m));
}

// 首轮由初始化路径调用，后续由持有同一把锁的定时器接续。
void MgrStandby::tick()
{
  dout(10) << __func__ << dendl;
  // 先发送当前状态，再安排下一轮。
  send_beacon();

  // 每轮重新读取以秒为单位的间隔，回调执行后再续订。
  timer.add_event_after(
      g_conf().get_val<std::chrono::seconds>("mgr_tick_period").count(),
      new LambdaContext([this](int r){
          tick();
      }
  ));
}

// 角色丢失或模块集合改变时，用原启动参数重新进入进程入口。
void MgrStandby::respawn()
{
  // --- WARNING TO FUTURE COPY/PASTERS ---
  // You must also add a call like
  //
  //   ceph_pthread_setname(pthread_self(), "ceph-mgr");
  //
  // to main() so that /proc/$pid/stat field 2 contains "(ceph-mgr)"
  // instead of "(exe)", so that killall (and log rotation) will work.

  // 为原有参数外加一个终止指针，字符串仍借用原参数。
  char *new_argv[orig_argc+1];
  dout(1) << " e: '" << orig_argv[0] << "'" << dendl;
  // 逐项保留启动参数和原始顺序。
  for (int i=0; i<orig_argc; i++) {
    new_argv[i] = (char *)orig_argv[i];
    dout(1) << " " << i << ": '" << orig_argv[i] << "'" << dendl;
  }
  // 按执行接口约定以空指针结束参数数组。
  new_argv[orig_argc] = NULL;

  /* Determine the path to exec. Re-executing the image we are running would
   * pair it with libraries an upgrade has replaced.
   */
  char exe_path[PATH_MAX] = "";
  // 无法解析可执行文件路径时尝试原启动路径。
  if (get_respawn_exe_path(exe_path, sizeof(exe_path)) < 0) {
    /* Print CWD for the user's interest */
    char buf[PATH_MAX];
    char *cwd = getcwd(buf, sizeof(buf));
    ceph_assert(cwd);
    dout(1) << " cwd " << cwd << dendl;

    /* Fall back to a best-effort: just running in our CWD */
    // 回退路径若为相对路径，将由当前工作目录解析。
    strncpy(exe_path, orig_argv[0], PATH_MAX-1);
  }

  dout(1) << " exe_path " << exe_path << dendl;

  // 解除信号屏蔽，避免新进程映像继承当前线程的阻塞集合。
  unblock_all_signals(NULL);
  // 成功后从新映像入口启动，只有替换失败才会继续向下执行。
  execv(exe_path, new_argv);

  derr << "respawn execv " << exe_path
       << " failed with " << cpp_strerror(errno) << dendl;
  // 无法重建角色时中止，避免沿用已经失效的主实例。
  ceph_abort();
}

// 同步刷新集群和审计日志通道的输出设置。
void MgrStandby::_update_log_config()
{
  clog->parse_client_options(cct);
  audit_clog->parse_client_options(cct);
}

// 在同一次地图分派中先处理模块变化，再按主实例编号切换角色。
void MgrStandby::handle_mgr_map(ref_t<MMgrMap> mmap)
{
  auto &map = mmap->get_map();
  dout(4) << "received map epoch " << map.get_epoch() << dendl;
  // 以认证全局编号判定是否被选中，同名旧进程和新进程可能编号不同。
  const bool active_in_map = map.active_gid == monc.get_global_id();
  dout(4) << "active in map: " << active_in_map
          << " active is " << map.active_gid << dendl;

  // PyModuleRegistry may ask us to respawn if it sees that
  // this MgrMap is changing its set of enabled modules
  // 首张地图设置模块启用标志，后续还比较常驻和强制禁用集合。
  bool need_respawn = py_module_registry.handle_mgr_map(map);
  // 注册表要求重新执行时不再沿用现有模块继续切换角色。
  if (need_respawn) {
    dout(1) << "respawning because set of enabled modules changed!" << dendl;
    respawn();
  }

  // 只有本会话被选中才能创建或更新主实例。
  if (active_in_map) {
    // 首次接任只创建一次，初始化期间收到新地图也会复用该对象。
    if (!active_mgr) {
      dout(1) << "Activating!" << dendl;
      // 将本轮地图和共享客户端交给主实例，后续由它启动 DaemonServer。
      active_mgr.reset(new Mgr(&monc, map, &py_module_registry,
                               client_messenger.get(), &objecter,
			       clog, audit_clog));
      // 将初始化排到主实例的工作队列，分派线程无需等待模块全部启动。
      active_mgr->background_init(new LambdaContext(
            [this](int r){
              // Advertise our active-ness ASAP instead of waiting for
              // next tick.
              // 完成回调重新取得角色锁，与周期信标和地图更新串行。
              std::lock_guard l(lock);
              // 立即重新计算可用性并通告，地图确认仍由后续消息带回。
              send_beacon();
            }));
      dout(1) << "I am now activating" << dendl;
    } else {
      dout(10) << "I was already active" << dendl;
      // 已有主实例自行核对模块集合，并将可接受的新地图交给集群状态和服务端。
      bool need_respawn = active_mgr->got_mgr_map(map);
      // 主实例发现模块集合不一致时也要求重启。
      if (need_respawn) {
	respawn();
      }
    }

    // 只在本实例仍为主且首次看到可用标志时停止重复发布命令集。
    if (!available_in_map && map.get_available()) {
      dout(4) << "Map now says I am available" << dendl;
      available_in_map = true;
    }
  } else if (active_mgr != nullptr) {
    // 曾经接任却不再匹配主编号时直接重启，不在原进程内降级。
    derr << "I was active but no longer am" << dendl;
    respawn();
  } else {
    // 必须有其他名称的主实例才启动备用模块，排除无主和同名旧会话。
    if (map.active_gid != 0 && map.active_name != g_conf()->name.get_id()) {
      // I am the standby and someone else is active, start modules
      // in standby mode to do redirects if needed
      // 配置允许且尚未启动时才建立备用模块环境。
      if (!py_module_registry.is_standby_running() &&
	  g_conf().get_val<bool>("mgr_standby_modules")) {
        // 将监视器客户端和备用工作队列交给注册表，用于备用模块服务。
        py_module_registry.standby_start(monc, finisher);
      }
    }
  }
}

// 先在角色锁下处理管理地图，再决定是否转交主实例。
Dispatcher::dispatch_result_t MgrStandby::ms_dispatch2(const ref_t<Message>& m)
{
  // 与定时信标及初始化完成回调串行，确保选取一致的主实例。
  std::lock_guard l(lock);
  dout(10) << state_str() << " " << *m << dendl;

  Dispatcher::dispatch_result_t r;

  // 管理地图可能在本次分派内首次创建主实例。
  if (m->get_type() == MSG_MGR_MAP) {
    handle_mgr_map(ref_cast<MMgrMap>(m));
    // 先记录本层已接收，若继续转交则最终返回主实例的分派结果。
    r = Dispatcher::ACKNOWLEDGED();
  }
  // 这里独立判断，刚触发接任的同一条消息也可继续下传。
  if (active_mgr) {
    // 解锁前取得共享引用，使本次调用期间对象保持存活。
    auto am = active_mgr;
    // 调用主实例时让出角色锁，其他信标和地图处理无需等待整段分派。
    lock.unlock();
    r = am->ms_dispatch2(m);
    // 恢复入口的持锁状态，交由作用域守卫统一解锁。
    lock.lock();
  }
  return r;
}


// 连接被拒绝时本层不认领该事件，也不据此改变角色。
bool MgrStandby::ms_handle_refused(Connection *con)
{
  // do nothing for now
  return false;
}

// 正常路径等待通信线程退出，随后撤销进程级信号处理。
int MgrStandby::main(vector<const char *> args)
{
  // 消息和定时任务由各自线程推进，主线程在此等待。
  client_messenger->wait();

  // Disable signal handlers
  // 逐项撤销先前注册的处理函数，再停止异步信号机制。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  unregister_async_signal_handler(SIGTERM, handle_standby_mgr_signal);
  unregister_async_signal_handler(SIGINT, handle_standby_mgr_signal);
  shutdown_async_signal_handler();

  return 0;
}


std::string MgrStandby::state_str()
{
  if (active_mgr == nullptr) {
    return "standby";
  } else if (active_mgr->is_initialized()) {
    return "active";
  } else {
    return "active (starting)";
  }
}
