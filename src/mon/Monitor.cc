// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "Monitor.h"

#include <iomanip> // for std::setw()
#include <iterator>
#include <sstream>
#include <tuple>
#include <stdlib.h>
#include <signal.h>
#include <limits.h>
#include <cstring>
#include <boost/scope_exit.hpp>
#include <boost/algorithm/string/predicate.hpp>

#include "json_spirit/json_spirit_reader.h"
#include "json_spirit/json_spirit_writer.h"

#include "common/version.h"
#include "common/blkdev.h"
#include "common/cmdparse.h"
#include "common/signal.h"
#include "crush/CrushWrapper.h"

#include "osd/OSDMap.h"

#include "health_check.h"
#include "MonitorDBStore.h"
#include "MonMap.h"
#include "Paxos.h"
#include "MonitorBackup.h"

#include "messages/PaxosServiceMessage.h"
#include "messages/MMonCommand.h"
#include "messages/MMonMap.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MGenericMessage.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MMonSync.h"
#include "messages/MMonScrub.h"
#include "messages/MMonProbe.h"
#include "messages/MMonJoin.h"
#include "messages/MMonPaxos.h"
#include "messages/MRoute.h"
#include "messages/MForward.h"

#include "messages/MMonSubscribe.h"
#include "messages/MMonSubscribeAck.h"

#include "messages/MCommand.h"
#include "messages/MCommandReply.h"

#include "messages/MTimeCheck2.h"
#include "messages/MPing.h"

#include "msg/Messenger.h"

#include "common/strtol.h"
#include "common/ceph_argparse.h"
#include "common/Timer.h"
#include "common/Clock.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/admin_socket.h"
#include "global/signal_handler.h"
#include "common/Formatter.h"
#include "include/stringify.h"
#include "include/color.h"
#include "include/ceph_fs.h"
#include "include/str_list.h"
#include "include/util.h" // for collect_sys_info(), dump_services()

#include "OSDMonitor.h"
#include "MDSMonitor.h"
#include "MonmapMonitor.h"
#include "LogMonitor.h"
#include "AuthMonitor.h"
#include "MgrMonitor.h"
#include "MgrStatMonitor.h"
#include "ConfigMonitor.h"
#include "KVMonitor.h"
#include "NVMeofGwMon.h"
#include "mon/HealthMonitor.h"
#include "common/config.h"
#include "common/cmdparse.h"
#include "include/ceph_assert.h"
#include "include/compat.h"
#include "mgr/DaemonHealthMetric.h"
#include "perfglue/heap_profiler.h"

#include "auth/none/AuthNoneClientHandler.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)
using namespace TOPNSPC::common;
using namespace std::literals;

using std::cout;
using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::setfill;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;
using std::unique_ptr;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::ErasureCodeInterfaceRef;
using ceph::ErasureCodeProfile;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::make_message;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;


static ostream& _prefix(std::ostream *_dout, const Monitor *mon) {
  return *_dout << "mon." << mon->name << "@" << mon->rank
		<< "(" << mon->get_state_name() << ") e" << mon->monmap->get_epoch() << " ";
}

// 命令等待结束后按回调结果决定回复、取消或重新分派。
void Monitor::C_Command::_finish(int r) {
  auto m = op->get_req<MMonCommand>();
  // 非负值只表示等待结束，命令本身的返回码仍取保存的 rc。
  if (r >= 0) {
    std::ostringstream ss;
    // 等待期间连接和会话都可能先被清理，审计时分别检查。
    if (!op->get_req()->get_connection()) {
      ss << "connection dropped for command ";
    } else {
      MonSession *s = op->get_session();

      // if client drops we may not have a session to draw information from.
      if (s) {
	ss << "from='" << s->name << " " << s->addrs << "' "
	   << "entity='" << s->entity_name << "' ";
      } else {
	ss << "session dropped for command ";
      }
    }
    cmdmap_t cmdmap;
    std::ostringstream ds;
    std::string prefix;
    cmdmap_from_json(m->cmd, &cmdmap, ds);
    cmd_getval(cmdmap, "prefix", prefix);
    // 配置写入可能携带敏感值，完成日志省略这两类命令的参数。
    if (prefix != "config set" && prefix != "config-key set")
      ss << "cmd='" << m->cmd << "': finished";

    mon.audit_clog->info() << ss.str();
    // 用原请求寻找直连或代理回程，同时带回服务给出的版本。
    mon.reply_command(op, rc, rs, rdata, version);
  }
  // 收到显式取消时直接结束，不发送结果也不重新排队。
  else if (r == -ECANCELED)
    return;
  // C_MonOp 持有原请求，收到重试通知就直接重新分派，不能沿用旧提案的预存结果。
  else if (r == -EAGAIN)
    mon.dispatch_op(op);
  else
    ceph_abort_msg("bad C_Command return value");
}

// 本机选举轮次、兼容集等状态放在独立于服务日志的前缀中。
const string Monitor::MONITOR_NAME = "monitor";
// 选举收集的成员元数据随 Paxos 事务写入这个前缀。
const string Monitor::MONITOR_STORE_PREFIX = "monitor_store";


#undef FLAG
#undef COMMAND
#undef COMMAND_WITH_FLAG
#define FLAG(f) (MonCommand::FLAG_##f)
#define COMMAND(parsesig, helptext, modulename, req_perms)	\
  {parsesig, helptext, modulename, req_perms, FLAG(NONE)},
#define COMMAND_WITH_FLAG(parsesig, helptext, modulename, req_perms, flags) \
  {parsesig, helptext, modulename, req_perms, flags},
MonCommand mon_commands[] = {
#include <mon/MonCommands.h>
};
#undef COMMAND
#undef COMMAND_WITH_FLAG

// 把消息入口、选举器和各服务接到同一个 Monitor 实例。
Monitor::Monitor(CephContext* cct_, string nm, MonitorDBStore *s,
		 Messenger *m, Messenger *mgr_m, MonMap *map) :
  Dispatcher(cct_),
  KeyServer(cct, &keyring),
  AuthServer(cct_),
  name(nm),
  // 启动时没有有效席位，等 bootstrap 按监听地址查当前成员表。
  rank(-1), 
  messenger(m),
  // 回环连接用于识别本机消息，离线构造时可能没有信使。
  con_self(m ? m->get_loopback_connection() : NULL),
  // 定时回调与消息分派共用主锁，探测超时和迟到回复据此串行修改状态。
  timer(cct_, lock),
  // 在独立完成队列上运行异步通知，回调访问监视器状态时仍需取主锁。
  finisher(cct_, "mon_finisher", "fin"),
  cpu_tp(cct, "Monitor::cpu_tp", "cpu_tp", g_conf()->mon_cpu_threads),
  // 首次启动先按未入组处理，预初始化再从本地 joined 标记恢复。
  has_ever_joined(false),
  logger(NULL), cluster_logger(NULL), cluster_logger_registered(false),
  // 共享成员表决定本机席位、探测目标和选举规模。
  monmap(map),
  log_client(cct_, messenger, monmap, LogClient::FLAG_MON),
  auth_cluster_required(cct, cct->_conf.get_val<std::string>("auth_cluster_required")),
  auth_service_required(cct, cct->_conf.get_val<std::string>("auth_service_required")),
  mgr_messenger(mgr_m),
  mgr_client(cct_, mgr_m, monmap),
  gss_ktfile_client(cct->_conf.get_val<std::string>("gss_ktab_client_file")),
  // 选举轮次和 Paxos 日志共用本地库，各自由自己的键管理。
  store(s),
  
  // 选举策略取自初始成员表，后续变更由 notify_new_monmap 通知。
  elector(this, map->strategy),
  // 启动后根据磁盘格式和成员表重算对端必须支持的连接特性。
  required_features(0),
  // 只有形成 quorum 后才可把这个编号当作当前领导者。
  leader(0),
  // 连接共同能力要等胜选结果确定，不能提前用本机支持集替代。
  quorum_con_features(0),
  // scrub
  scrub_event(NULL),
  scrub_timeout_event(NULL),

  // sync state
  // 提供端用递增计数配合选举轮次区分并行同步请求。
  sync_provider_count(0),
  // 请求端以零表示还没有领到本次同步的凭据。
  sync_cookie(0),
  // 是否清库并在末块统一重放由本次选择的同步方式决定。
  sync_full(false),
  // 全量同步用起始版本界定复制期间还需重放的日志。
  sync_start_version(0),
  // 请求端至多维护一个超时事件，收到有效进展后替换它。
  sync_timeout_event(NULL),
  // 清库后仍需记住原提交进度，防止选中落后的同步源。
  sync_last_committed_floor(0),

  timecheck_round(0),
  timecheck_acks(0),
  timecheck_rounds_since_clean(0),
  timecheck_event(NULL),

  admin_hook(NULL),
  // 代理请求按本机分配的序号找回原连接和待重发消息。
  routed_request_tid(0),
  op_tracker(cct, g_conf().get_val<bool>("mon_enable_op_tracker"), 1)
{
  clog = log_client.create_channel(CLOG_CHANNEL_CLUSTER);
  audit_clog = log_client.create_channel(CLOG_CHANNEL_AUDIT);

  update_log_clients();

  if (!gss_ktfile_client.empty()) {
    // Assert we can export environment variable 
    /* 
        The default client keytab is used, if it is present and readable,
        to automatically obtain initial credentials for GSSAPI client
        applications. The principal name of the first entry in the client
        keytab is used by default when obtaining initial credentials.
        1. The KRB5_CLIENT_KTNAME environment variable.
        2. The default_client_keytab_name profile variable in [libdefaults].
        3. The hardcoded default, DEFCKTNAME.
    */
    const int32_t set_result(setenv("KRB5_CLIENT_KTNAME", 
                                    gss_ktfile_client.c_str(), 1));
    ceph_assert(set_result == 0);
  }

  op_tracker.set_complaint_and_threshold(
      g_conf().get_val<std::chrono::seconds>("mon_op_complaint_time").count(),
      g_conf().get_val<int64_t>("mon_op_log_threshold"));
  op_tracker.set_history_size_and_duration(
      g_conf().get_val<uint64_t>("mon_op_history_size"),
      g_conf().get_val<std::chrono::seconds>("mon_op_history_duration").count());
  op_tracker.set_history_slow_op_size_and_threshold(
      g_conf().get_val<uint64_t>("mon_op_history_slow_op_size"),
      g_conf().get_val<std::chrono::seconds>("mon_op_history_slow_op_threshold").count());

  // 所有服务共享一条 Paxos 日志，各服务再按自己的前缀维护版本。
  paxos = std::make_unique<Paxos>(*this, "paxos");

  // 数组下标决定消息分派目标，构造时把同一个共识实例传给各服务。
  paxos_service[PAXOS_MDSMAP].reset(new MDSMonitor(*this, *paxos, "mdsmap"));
  // 成员表服务负责把加入和席位变化纳入共享提案。
  paxos_service[PAXOS_MONMAP].reset(new MonmapMonitor(*this, *paxos, "monmap"));
  paxos_service[PAXOS_OSDMAP].reset(new OSDMonitor(cct, *this, *paxos, "osdmap"));
  paxos_service[PAXOS_LOG].reset(new LogMonitor(*this, *paxos, "logm"));
  paxos_service[PAXOS_AUTH].reset(new AuthMonitor(cct, *this, *paxos, "auth"));
  paxos_service[PAXOS_MGR].reset(new MgrMonitor(*this, *paxos, "mgr"));
  paxos_service[PAXOS_MGRSTAT].reset(new MgrStatMonitor(*this, *paxos, "mgrstat"));
  paxos_service[PAXOS_HEALTH].reset(new HealthMonitor(*this, *paxos, "health"));
  paxos_service[PAXOS_CONFIG].reset(new ConfigMonitor(*this, *paxos, "config"));
  // 通用配置键单独维护版本，写命令将在该服务登记提交回调。
  paxos_service[PAXOS_KV].reset(new KVMonitor(*this, *paxos, "kv"));
  paxos_service[PAXOS_NVMEGW].reset(new NVMeofGwMon(*this, *paxos, "nvmeofgw"));

  // 预先解析监视器间会话使用的完整权限。
  bool r = mon_caps.parse("allow *", NULL);
  ceph_assert(r);

  // 尚未进入任何法定集合，先以启动时刻计算离组时长。
  exited_quorum = ceph_clock_now();

  // prepare local commands
  // 缓存本机命令描述及其编码，供选举时交换能力。
  local_mon_commands.resize(std::size(mon_commands));
  for (unsigned i = 0; i < std::size(mon_commands); ++i) {
    local_mon_commands[i] = mon_commands[i];
  }
  MonCommand::encode_vector(local_mon_commands, local_mon_commands_bl);

  // 为旧成员另存兼容语法，避免覆盖本机命令表。
  prenautilus_local_mon_commands = local_mon_commands;
  for (auto& i : prenautilus_local_mon_commands) {
    std::string n = cmddesc_get_prenautilus_compat(i.cmdstring);
    if (n != i.cmdstring) {
      dout(20) << " pre-nautilus cmd " << i.cmdstring << " -> " << n << dendl;
      i.cmdstring = n;
    }
  }
  MonCommand::encode_vector(prenautilus_local_mon_commands, prenautilus_local_mon_commands_bl);

  // assume our commands until we have an election.  this only means
  // we won't reply with EINVAL before the election; any command that
  // actually matters will wait until we have quorum etc and then
  // retry (and revalidate).
  // 尚未收到胜选方的描述时先使用本机命令集。
  leader_mon_commands = local_mon_commands;
}

// 会话须在关闭阶段清空，析构时检查是否仍有遗留引用挂在表中。
Monitor::~Monitor()
{
  op_tracker.on_shutdown();
  delete logger;
  ceph_assert(session_map.sessions.empty());
}


class AdminHook : public AdminSocketHook {
  Monitor *mon;
public:
  explicit AdminHook(Monitor *m) : mon(m) {}
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    stringstream outss;
    int r = mon->do_admin_command(command, cmdmap, f, errss, outss);
    out.append(outss);
    return r;
  }
};

int Monitor::do_admin_command(
  std::string_view command,
  const cmdmap_t& cmdmap,
  Formatter *f,
  std::ostream& err,
  std::ostream& out)
{
  std::lock_guard l(lock);

  int r = 0;
  string args;
  for (auto p = cmdmap.begin();
       p != cmdmap.end(); ++p) {
    if (p->first == "prefix")
      continue;
    if (!args.empty())
      args += ", ";
    args += cmd_vartype_stringify(p->second);
  }
  args = "[" + args + "]";

  bool read_only = (command == "mon_status" ||
                    command == "mon metadata" ||
                    command == "quorum_status" ||
                    command == "ops" ||
                    command == "sessions");

  (read_only ? audit_clog->debug() : audit_clog->info())
    << "from='admin socket' entity='admin socket' "
    << "cmd='" << command << "' args=" << args << ": dispatch";

  if (command == "mon_status") {
    get_mon_status(f);
  } else if (command == "quorum_status") {
    _quorum_status(f, out);
  } else if (command == "sync_force") {
    bool validate = false;
    if (!cmd_getval(cmdmap, "yes_i_really_mean_it", validate)) {
      std::string v;
      if (cmd_getval(cmdmap, "validate", v) &&
	  v == "--yes-i-really-mean-it") {
	validate = true;
      }
    }
    if (!validate) {
      err << "are you SURE? this will mean the monitor store will be erased "
	"the next time the monitor is restarted.  pass "
	"'--yes-i-really-mean-it' if you really do.";
      r = -EPERM;
      goto abort;
    }
    sync_force(f);
  } else if (command.compare(0, 23, "add_bootstrap_peer_hint") == 0 ||
	     command.compare(0, 24, "add_bootstrap_peer_hintv") == 0) {
    if (!_add_bootstrap_peer_hint(command, cmdmap, out))
      goto abort;
  } else if (command == "quorum enter") {
    elector.start_participating();
    start_election();
    out << "started responding to quorum, initiated new election";
  } else if (command == "quorum exit") {
    start_election();
    elector.stop_participating();
    out << "stopped responding to quorum, initiated new election";
  } else if (command == "sessions") {
    f->open_array_section("sessions");
    for (auto p : session_map.sessions) {
      f->dump_object("session", *p);
    }
    f->close_section();
  } else if (command == "dump_ops_in_flight" ||
             command == "ops" ||
             command == "dump_historic_ops" ||
             command == "dump_historic_ops_by_duration" ||
             command == "dump_historic_slow_ops") {
    const string error_str = "op_tracker tracking is not enabled now, so no ops are tracked currently, \
even those get stuck. Please enable \"mon_enable_op_tracker\", and the tracker \
will start to track new ops received afterwards.";
    if (command == "dump_historic_ops") {
      if (!op_tracker.dump_historic_ops(f)) {
        err << error_str;
        r = -EINVAL;
        goto abort;
      }
    } else if (command == "dump_historic_ops_by_duration" ) {
      if (!op_tracker.dump_historic_ops(f, true)) {
        err << error_str;
        r = -EINVAL;
        goto abort;
      }
    } else if (command == "dump_historic_slow_ops") {
      if (!op_tracker.dump_historic_slow_ops(f, {})) {
        err << error_str;
        r = -EINVAL;
        goto abort;
      }
    } else if (command == "ops" ||
               command == "dump_ops_in_flight") {
      if (!op_tracker.dump_ops_in_flight(f)) {
        err << error_str;
        r = -EINVAL;
        goto abort;
      }
    }
  } else if (command == "quorum") {
    string quorumcmd;
    cmd_getval(cmdmap, "quorumcmd", quorumcmd);
    if (quorumcmd == "exit") {
      start_election();
      elector.stop_participating();
      out << "stopped responding to quorum, initiated new election" << std::endl;
    } else if (quorumcmd == "enter") {
      elector.start_participating();
      start_election();
      out << "started responding to quorum, initiated new election" << std::endl;
    } else {
      err << "needs a valid 'quorum' command" << std::endl;
    }
  } else if (command == "connection scores dump") {
    if (!get_quorum_mon_features().contains_all(
				   ceph::features::mon::FEATURE_PINGING)) {
      err << "Not all monitors support changing election strategies; \
              please upgrade them first!";
    }
    elector.dump_connection_scores(f);
  } else if (command == "connection scores reset") {
    if (!get_quorum_mon_features().contains_all(
				   ceph::features::mon::FEATURE_PINGING)) {
      err << "Not all monitors support changing election strategies; \
              please upgrade them first!";
    }
    elector.notify_clear_peer_state();
  } else if (command == "smart") {
    string want_devid;
    cmd_getval(cmdmap, "devid", want_devid);

    string devname = store->get_devname();
    if (devname.empty()) {
      err << "could not determine device name for " << store->get_path();
      r = -ENOENT;
      goto abort;
    }
    set<string> devnames;
    get_raw_devices(devname, &devnames);
    json_spirit::mObject json_map;
    uint64_t smart_timeout = cct->_conf.get_val<uint64_t>(
      "mon_smart_report_timeout");
    for (auto& devname : devnames) {
      string err;
      string devid = get_device_id(devname, &err);
      if (want_devid.size() && want_devid != devid) {
	derr << "get_device_id failed on " << devname << ": " << err << dendl;
	continue;
      }
      json_spirit::mValue smart_json;
      if (block_device_get_metrics(devname, smart_timeout,
				   &smart_json)) {
	dout(10) << "block_device_get_metrics failed for /dev/" << devname
		 << dendl;
	continue;
      }
      json_map[devid] = smart_json;
    }
    json_spirit::write(json_map, out, json_spirit::pretty_print);
  } else if (command == "heap") {
    if (!ceph_using_tcmalloc()) {
      err << "could not issue heap profiler command -- not using tcmalloc!";
      r = -EOPNOTSUPP;
      goto abort;
    }
    string cmd;
    if (!cmd_getval(cmdmap, "heapcmd", cmd)) {
      err << "unable to get value for command \"" << cmd << "\"";
      r = -EINVAL;
      goto abort;
    }
    std::vector<std::string> cmd_vec;
    get_str_vec(cmd, cmd_vec);
    string val;
    if (cmd_getval(cmdmap, "value", val)) {
      cmd_vec.push_back(val);
    }
    ceph_heap_profiler_handle_command(cmd_vec, out);
  } else if (command == "compact") {
    dout(1) << "triggering manual compaction" << dendl;
    auto start = ceph::coarse_mono_clock::now();
    store->compact_async();
    auto end = ceph::coarse_mono_clock::now();
    auto duration = ceph::to_seconds<double>(end - start);
    dout(1) << "finished manual compaction in "
	    << duration << " seconds" << dendl;
    out << "compacted " << g_conf().get_val<std::string>("mon_keyvaluedb")
	<< " in " << duration << " seconds";
  } else if (command == "backup") {
    r = perform_backup();
  } else if (command == "backup_cleanup") {
    r = cleanup_backup();
  } else {
    ceph_abort_msg("bad AdminSocket command binding");
  }
  (read_only ? audit_clog->debug() : audit_clog->info())
    << "from='admin socket' "
    << "entity='admin socket' "
    << "cmd=" << command << " "
    << "args=" << args << ": finished";
  return r;

abort:
  (read_only ? audit_clog->debug() : audit_clog->info())
    << "from='admin socket' "
    << "entity='admin socket' "
    << "cmd=" << command << " "
    << "args=" << args << ": aborted";
  return r;
}

int Monitor::perform_backup()
{
  std::string backup_path = g_conf().get_val<string>("mon_backup_path");
  dout(1) << "triggering backup" << dendl;
  if (backup_path.empty()) {
    derr << "backup failed: mon_backup_path is empty" << dendl;
    return -ENOTDIR;
  }
  if (!backup_manager) {
    derr << "backup failed: monitor still initializing" << dendl;
    return -EAGAIN;
  }
  uint64_t jobid = backup_manager->backup();
  dout(1) << "queued backup job id " << jobid << dendl;
  return 0;
}

int Monitor::cleanup_backup()
{
  std::string backup_path = g_conf().get_val<string>("mon_backup_path");
  dout(1) << "triggering backup_cleanup" << dendl;
  if (backup_path.empty()) {
    derr << "backup_cleanup failed: mon_backup_path is empty" << dendl;
    return -ENOTDIR;
  }
  if (!backup_manager) {
    derr << "backup_cleanup failed: monitor still initializing" << dendl;
    return -EAGAIN;
  }
  uint64_t jobid = backup_manager->cleanup();
  dout(1) << "queued backup cleanup job id " << jobid << dendl;
  return 0;
}

void Monitor::handle_signal(int signum)
{
  derr << "*** Got Signal " << sig_str(signum) << " ***" << dendl;
  if (signum == SIGHUP) {
    sighup_handler(signum);
    logmon()->reopen_logs();
  } else {
    ceph_assert(signum == SIGINT || signum == SIGTERM);
    shutdown();
  }
}

// 新库起步即要求基础格式和所有服务共用的单一 Paxos 日志。
CompatSet Monitor::get_initial_supported_features()
{
  CompatSet::FeatureSet ceph_mon_feature_compat;
  CompatSet::FeatureSet ceph_mon_feature_ro_compat;
  CompatSet::FeatureSet ceph_mon_feature_incompat;
  ceph_mon_feature_incompat.insert(CEPH_MON_FEATURE_INCOMPAT_BASE);
  ceph_mon_feature_incompat.insert(CEPH_MON_FEATURE_INCOMPAT_SINGLE_PAXOS);
  return CompatSet(ceph_mon_feature_compat, ceph_mon_feature_ro_compat,
		   ceph_mon_feature_incompat);
}

// 在新库最低要求上列出本版本还能读写的全部不兼容特性。
CompatSet Monitor::get_supported_features()
{
  CompatSet compat = get_initial_supported_features();
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_OSD_ERASURE_CODES);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_OSDMAP_ENC);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_ERASURE_CODE_PLUGINS_V2);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_ERASURE_CODE_PLUGINS_V3);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_KRAKEN);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_LUMINOUS);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_MIMIC);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_NAUTILUS);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_OCTOPUS);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_PACIFIC);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_QUINCY);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_REEF);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_SQUID);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_TENTACLE);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_UMBRELLA);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_VAMPIRE);

  // Release-independent features
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_CEPHX_AUTH_AES256K);
  compat.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_NVMEOF_BEACON_DIFF);
  return compat;
}

// 缺失兼容集的历史库只推断基础格式，不能假设已经升级。
CompatSet Monitor::get_legacy_features()
{
  CompatSet::FeatureSet ceph_mon_feature_compat;
  CompatSet::FeatureSet ceph_mon_feature_ro_compat;
  CompatSet::FeatureSet ceph_mon_feature_incompat;
  ceph_mon_feature_incompat.insert(CEPH_MON_FEATURE_INCOMPAT_BASE);
  return CompatSet(ceph_mon_feature_compat, ceph_mon_feature_ro_compat,
		   ceph_mon_feature_incompat);
}

// 开库前用当前程序的写能力核对已有数据格式。
int Monitor::check_features(MonitorDBStore *store)
{
  CompatSet required = get_supported_features();
  CompatSet ondisk;

  read_features_off_disk(store, &ondisk);

  // 发现无法安全写回的格式时返回权限错误，阻止继续启动。
  if (!required.writeable(ondisk)) {
    CompatSet diff = required.unsupported(ondisk);
    generic_derr << "ERROR: on disk data includes unsupported features: " << diff << dendl;
    return -EPERM;
  }

  return 0;
}

// 从本地监视器前缀读取兼容集，缺失时补写历史默认值。
void Monitor::read_features_off_disk(MonitorDBStore *store, CompatSet *features)
{
  bufferlist featuresbl;
  store->get(MONITOR_NAME, COMPAT_SET_LOC, featuresbl);
  if (featuresbl.length() == 0) {
    generic_dout(0) << "WARNING: mon fs missing feature list.\n"
            << "Assuming it is old-style and introducing one." << dendl;
    //we only want the baseline ~v.18 features assumed to be on disk.
    //If new features are introduced this code needs to disappear or
    //be made smarter.
    // 没有记录时只能确认基础特性，不能直接宣称支持当前全部格式。
    *features = get_legacy_features();

    // 把推断出的旧格式写回，后续启动可直接解码。
    features->encode(featuresbl);
    auto t(std::make_shared<MonitorDBStore::Transaction>());
    t->put(MONITOR_NAME, COMPAT_SET_LOC, featuresbl);
    store->apply_transaction(t);
  } else {
    auto it = featuresbl.cbegin();
    features->decode(it);
  }
}

// 恢复磁盘格式后立即更新探测和同步使用的能力要求。
void Monitor::read_features()
{
  read_features_off_disk(store, &features);
  dout(10) << "features " << features << dendl;

  calc_quorum_requirements();
  dout(10) << "required_features " << required_features << dendl;
}

// 只把兼容集加入调用方事务，由外层决定何时提交。
void Monitor::write_features(MonitorDBStore::TransactionRef t)
{
  bufferlist bl;
  features.encode(bl);
  t->put(MONITOR_NAME, COMPAT_SET_LOC, bl);
}

// 声明需要接收变更通知的选举、租约及服务配置项。
std::vector<std::string> Monitor::get_tracked_keys() const noexcept
{
  return {
    "crushtool"s, // helpful for testing
    "mon_election_timeout"s,
    "mon_lease"s,
    "mon_lease_renew_interval_factor"s,
    "mon_lease_ack_timeout_factor"s,
    "mon_accept_timeout_factor"s,
    // clog & admin clog
    "clog_to_monitors"s,
    "clog_to_syslog"s,
    "clog_to_syslog_facility"s,
    "clog_to_syslog_level"s,
    "clog_to_graylog"s,
    "clog_to_graylog_host"s,
    "clog_to_graylog_port"s,
    "mon_cluster_log_to_file"s,
    "host"s,
    "fsid"s,
    // periodic health to clog
    "mon_health_to_clog"s,
    "mon_health_to_clog_interval"s,
    "mon_health_to_clog_tick_interval"s,
    // scrub interval
    "mon_scrub_interval"s,
    "mon_allow_pool_delete"s,
    // osdmap pruning - observed, not handled.
    "mon_osdmap_full_prune_enabled"s,
    "mon_osdmap_full_prune_min"s,
    "mon_osdmap_full_prune_interval"s,
    "mon_osdmap_full_prune_txsize"s,
    // debug options - observed, not handled
    "mon_debug_extra_checks"s,
    "mon_debug_block_osdmap_trim"s,
    "mon_enable_op_tracker"s,
  };
}

// 配置热更新时重新检查租约参数，此处不向调用者传播校验结果。
void Monitor::handle_conf_change(const ConfigProxy& conf,
                                 const std::set<std::string> &changed)
{
  sanitize_options();

  dout(10) << __func__ << " " << changed << dendl;

  if (changed.count("clog_to_monitors") ||
      changed.count("clog_to_syslog") ||
      changed.count("clog_to_syslog_level") ||
      changed.count("clog_to_syslog_facility") ||
      changed.count("clog_to_graylog") ||
      changed.count("clog_to_graylog_host") ||
      changed.count("clog_to_graylog_port") ||
      changed.count("host") ||
      changed.count("fsid")) {
    update_log_clients();
  }

  if (changed.count("mon_health_to_clog") ||
      changed.count("mon_health_to_clog_interval") ||
      changed.count("mon_health_to_clog_tick_interval")) {
    finisher.queue(new C_MonContext{this, [this, changed](int) {
      std::lock_guard l{lock};
      health_to_clog_update_conf(changed);
    }});
  }

  if (changed.count("mon_scrub_interval")) {
    auto scrub_interval =
      conf.get_val<std::chrono::seconds>("mon_scrub_interval");
    finisher.queue(new C_MonContext{this, [this, scrub_interval](int) {
      std::lock_guard l{lock};
      scrub_update_interval(scrub_interval);
    }});
  }
  
  if (changed.count("mon_enable_op_tracker")) {
    op_tracker.set_tracking(conf.get_val<bool>("mon_enable_op_tracker"));
  }
}

void Monitor::update_log_clients()
{
  clog->parse_client_options(g_ceph_context);
  audit_clog->parse_client_options(g_ceph_context);
}

// 检查以租约时长为基数的续约间隔和应答超时倍数。
int Monitor::sanitize_options()
{
  int r = 0;

  // mon_lease must be greater than mon_lease_renewal; otherwise we
  // may incur in leases expiring before they are renewed.
  // 续约必须早于原租约到期，等到整段租期结束再发已太迟。
  if (g_conf()->mon_lease_renew_interval_factor >= 1.0) {
    clog->error() << "mon_lease_renew_interval_factor ("
		  << g_conf()->mon_lease_renew_interval_factor
		  << ") must be less than 1.0";
    r = -EINVAL;
  }

  // mon_lease_ack_timeout must be greater than mon_lease to make sure we've
  // got time to renew the lease and get an ack for it. Having both options
  // with the same value, for a given small vale, could mean timing out if
  // the monitors happened to be overloaded -- or even under normal load for
  // a small enough value.
  // 应答超时必须长于租期，等于一倍也按无效配置处理。
  if (g_conf()->mon_lease_ack_timeout_factor <= 1.0) {
    clog->error() << "mon_lease_ack_timeout_factor ("
		  << g_conf()->mon_lease_ack_timeout_factor
		  << ") must be greater than 1.0";
    r = -EINVAL;
  }

  return r;
}

// 在开放消息分派之前恢复本机身份、复制进度和服务视图。
int Monitor::preinit()
{
  // 持主锁初始化共享状态，注册管理命令期间会临时释放。
  std::unique_lock l(lock);

  dout(1) << "preinit fsid " << monmap->fsid << dendl;

  int r = sanitize_options();
  // 启动路径遇到无效租约配置直接把错误交回上层。
  if (r < 0) {
    derr << "option sanitization failed!" << dendl;
    return r;
  }

  ceph_assert(!logger);
  {
    PerfCountersBuilder pcb(g_ceph_context, "mon", l_mon_first, l_mon_last);
    pcb.add_u64(l_mon_num_sessions, "num_sessions", "Open sessions", "sess",
        PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_mon_session_add, "session_add", "Created sessions",
        "sadd", PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_session_rm, "session_rm", "Removed sessions",
        "srm", PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_session_trim, "session_trim", "Trimmed sessions",
        "strm", PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_mon_num_elections, "num_elections", "Elections participated in",
        "ecnt", PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_mon_election_call, "election_call", "Elections started",
        "estt", PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_election_win, "election_win", "Elections won",
        "ewon", PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_election_lose, "election_lose", "Elections lost",
        "elst", PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_backup_running, "backup_running", "Mon backup process is running",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_mon_backup_started, "backup_started", "Mon backups started",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_backup_success, "backup_success", "Mon backups finished successfully",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_mon_backup_failed, "backup_failed", "Mon backups failed",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_time_avg(l_mon_backup_duration, "backup_duration", "Mon backup duration",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_time(l_mon_backup_last_success, "backup_last_success", "Last successful mon backup",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64(l_mon_backup_last_success_id, "backup_last_success_id", "Last successful mon backup id",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_time(l_mon_backup_last_failed, "backup_last_failed", "Last failed mon backup",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64(l_mon_backup_last_size, "backup_last_size", "Last backup size",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_backup_last_files, "backup_last_files", "Last backup file numbers",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_backup_cleanup_started, "backup_cleanup_started", "Mon backup cleanup started",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_backup_cleanup_running, "backup_cleanup_running", "Mon backup cleanup is running",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_mon_backup_cleanup_success, "backup_cleanup_success", "Mon backup cleanup finished successfully",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_mon_backup_cleanup_failed, "backup_cleanup_failed", "Mon backup cleanup failed",
        nullptr, PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64(l_mon_backup_cleanup_size, "backup_cleanup_size", "Size of backups removed",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_backup_cleanup_kept, "backup_cleanup_kept", "Number of backups kept after cleanup",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_time_avg(l_mon_backup_cleanup_duration, "backup_cleanup_duration", "Mon backup cleanup duration",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_backup_cleanup_freed, "backup_cleanup_freed", "Mon backup cleanup freed size in bytes",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_backup_cleanup_deleted, "backup_cleanup_deleted", "Mon backup cleanup deleted backups",
        nullptr, PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64(l_mon_data_disk_total_bytes, "data_disk_total_bytes",
        "Total size of the filesystem hosting the monitor data directory",
        "dtot", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
    pcb.add_u64(l_mon_data_disk_avail_bytes, "data_disk_avail_bytes",
        "Available space on the filesystem hosting the monitor data directory",
        "davb", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
    pcb.add_u64(l_mon_data_disk_avail_percent, "data_disk_avail_percent",
        "Available space on the filesystem hosting the monitor data directory, as a percentage",
        "dpct", PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64(l_mon_db_total_bytes, "db_total_bytes",
        "Estimated on-disk size of the monitor key/value store",
        "dbsz", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
    logger = pcb.create_perf_counters();
    cct->get_perfcounters_collection()->add(logger);
  }

  ceph_assert(!cluster_logger);
  {
    PerfCountersBuilder pcb(g_ceph_context, "cluster", l_cluster_first, l_cluster_last);
    pcb.add_u64(l_cluster_num_mon, "num_mon", "Monitors");
    pcb.add_u64(l_cluster_num_mon_quorum, "num_mon_quorum", "Monitors in quorum");
    pcb.add_u64(l_cluster_num_osd, "num_osd", "OSDs");
    pcb.add_u64(l_cluster_num_osd_up, "num_osd_up", "OSDs that are up");
    pcb.add_u64(l_cluster_num_osd_in, "num_osd_in", "OSD in state \"in\" (they are in cluster)");
    pcb.add_u64(l_cluster_osd_epoch, "osd_epoch", "Current epoch of OSD map");
    pcb.add_u64(l_cluster_osd_bytes, "osd_bytes", "Total capacity of cluster", NULL, 0, unit_t(UNIT_BYTES));
    pcb.add_u64(l_cluster_osd_bytes_used, "osd_bytes_used", "Used space", NULL, 0, unit_t(UNIT_BYTES));
    pcb.add_u64(l_cluster_osd_bytes_avail, "osd_bytes_avail", "Available space", NULL, 0, unit_t(UNIT_BYTES));
    pcb.add_u64(l_cluster_num_pool, "num_pool", "Pools");
    pcb.add_u64(l_cluster_num_pg, "num_pg", "Placement groups");
    pcb.add_u64(l_cluster_num_pg_active_clean, "num_pg_active_clean", "Placement groups in active+clean state");
    pcb.add_u64(l_cluster_num_pg_active, "num_pg_active", "Placement groups in active state");
    pcb.add_u64(l_cluster_num_pg_peering, "num_pg_peering", "Placement groups in peering state");
    pcb.add_u64(l_cluster_num_object, "num_object", "Objects");
    pcb.add_u64(l_cluster_num_object_degraded, "num_object_degraded", "Degraded (missing replicas) objects");
    pcb.add_u64(l_cluster_num_object_misplaced, "num_object_misplaced", "Misplaced (wrong location in the cluster) objects");
    pcb.add_u64(l_cluster_num_object_unfound, "num_object_unfound", "Unfound objects");
    pcb.add_u64(l_cluster_num_bytes, "num_bytes", "Size of all objects", NULL, 0, unit_t(UNIT_BYTES));
    cluster_logger = pcb.create_perf_counters();
  }

  paxos->init_logger();

  // verify cluster_uuid
  {
    // 仅当库中缺少集群标识时补写，已有标识不匹配则拒绝启动。
    int r = check_fsid();
    if (r == -ENOENT)
      r = write_fsid();
    if (r < 0) {
      return r;
    }
  }

  // open compatset
  // 先确定本机格式要求，再决定能否与探测到的成员通信。
  read_features();

  // have we ever joined a quorum?
  // 这个持久标记区分从未入组的新节点和可能已被移除的旧节点。
  has_ever_joined = (store->get(MONITOR_NAME, "joined") != 0);
  dout(10) << "has_ever_joined = " << (int)has_ever_joined << dendl;

  if (!has_ever_joined) {
    // impose initial quorum restrictions?
    list<string> initial_members;
    get_str_list(g_conf()->mon_initial_members, initial_members);

    // 初始成员限制只作用于首次组建，额外地址仍可用于探测。
    if (!initial_members.empty()) {
      dout(1) << " initial_members " << initial_members << ", filtering seed monmap" << dendl;

      monmap->set_initial_members(
	g_ceph_context, initial_members, name, messenger->get_myaddrs(),
	&extra_probe_peers);

      dout(10) << " monmap is " << *monmap << dendl;
      dout(10) << " extra probe peers " << extra_probe_peers << dendl;
    }
  // 曾经入组却已不在表中时，默认拒绝自行重新加入。
  } else if (!monmap->contains(name)) {
    derr << "not in monmap and have been in a quorum before; "
         << "must have been removed" << dendl;
    if (g_conf()->mon_force_quorum_join) {
      dout(0) << "we should have died but "
              << "'mon_force_quorum_join' is set -- allowing boot" << dendl;
    } else {
      derr << "commit suicide!" << dendl;
      return -ENOENT;
    }
  }

  {
    // We have a potentially inconsistent store state in hands. Get rid of it
    // and start fresh.
    bool clear_store = false;
    // 上次全量同步若中断，库中可能只剩部分服务键。
    if (store->exists("mon_sync", "in_sync")) {
      dout(1) << __func__ << " clean up potentially inconsistent store state"
	      << dendl;
      clear_store = true;
    }

    // 强制重新同步与中断恢复共用清理路径。
    if (store->get("mon_sync", "force_sync") > 0) {
      dout(1) << __func__ << " force sync by clearing store state" << dendl;
      clear_store = true;
    }

    if (clear_store) {
      // 只清理共识和服务前缀，保留同步标记、版本下界及本机身份。
      set<string> sync_prefixes = get_sync_targets_names();
      store->clear(sync_prefixes);
    }
  }

  // 清库后不能用归零的本地版本代替原来的同步下界。
  sync_last_committed_floor = store->get("mon_sync", "last_committed_floor");
  dout(10) << "sync_last_committed_floor " << sync_last_committed_floor << dendl;

  // 在读取认证服务状态前，先让各服务从剩余数据恢复。
  init_paxos();

  // 集群或服务认证需要密钥环时，在开始对外认证前补齐本机材料。
  if (is_keyring_required()) {
    // we need to bootstrap authentication keys so we can form an
    // initial quorum.
    // 认证服务还没有提交版本时可从建库材料提取监视器密钥。
    if (authmon()->get_last_committed() == 0) {
      dout(10) << "loading initial keyring to bootstrap authentication for mkfs" << dendl;
      bufferlist bl;
      int err = store->get("mkfs", "keyring", bl);
      // 仅对存在且非空的建库记录尝试解码，随后仍要加载独立密钥环。
      if (err == 0 && bl.length() > 0) {
        // Attempt to decode and extract keyring only if it is found.
        KeyRing keyring;
        auto p = bl.cbegin();
        ::decode(keyring, p);
        extract_save_mon_key(keyring);
      }
    }

    string keyring_loc = g_conf()->mon_data + "/keyring";

    r = keyring.load(cct, keyring_loc);
    // 本地文件不可用时尝试从认证库补回，两个来源都失败才返回加载错误。
    if (r < 0) {
      EntityName mon_name;
      mon_name.set_type(CEPH_ENTITY_TYPE_MON);
      EntityAuth mon_key;
      // 若认证服务已有监视器条目，就在内存补齐并尝试重建本机文件。
      if (get_auth(mon_name, mon_key)) {
	dout(1) << "copying mon. key from old db to external keyring" << dendl;
	keyring.add(mon_name, mon_key);
	bufferlist bl;
	keyring.encode_plaintext(bl);
	write_default_keyring(bl);
      } else {
	derr << "unable to load initial keyring " << g_conf()->keyring << dendl;
	// 保留最初的加载错误，交由启动方决定如何退出。
	return r;
      }
    }
  }

  admin_hook = new AdminHook(this);
  AdminSocket* admin_socket = cct->get_admin_socket();

  // unlock while registering to avoid mon_lock -> admin socket lock dependency.
  l.unlock();
  // register tell/asock commands
  for (const auto& command : local_mon_commands) {
    if (!command.is_tell()) {
      continue;
    }
    const auto prefix = cmddesc_get_prefix(command.cmdstring);
    if (prefix == "injectargs" ||
	prefix == "version" ||
	prefix == "tell") {
      // not registerd by me
      continue;
    }
    r = admin_socket->register_command(command.cmdstring, admin_hook,
				       command.helpstring);
    ceph_assert(r == 0);
  }
  r = admin_socket->register_command("backup", admin_hook,
				     "create a backup of the mon database");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "backup_cleanup", admin_hook,
    "delete old mon database backups according to retention config");
  ceph_assert(r == 0);
  l.lock();

  // add ourselves as a conf observer
  // 配置通知从此可能异步到达，关闭时要先注销再排空执行队列。
  g_conf().add_observer(this);

  // 主信使同时发起和受理认证，管理器连接在这里注册客户端一侧。
  messenger->set_auth_client(this);
  messenger->set_auth_server(this);
  mgr_messenger->set_auth_client(this);

  auth_registry.refresh_config();

  return 0;
}

// 启动异步执行环境并进入首次成员发现。
int Monitor::init()
{
  dout(2) << "init" << dendl;
  // 从安装分派器到设置探测状态都持主锁，避免来信观察到半初始化状态。
  std::lock_guard l(lock);

  auto emergency_ciphers = cct->_conf.get_val<std::string>("mon_auth_emergency_allowed_ciphers");
  if (!emergency_ciphers.empty()) {
    std::vector<std::string> v;
    std::vector<int> ciphers;
    get_str_vec(emergency_ciphers, ", ", v);
    for (auto& cipher : v) {
      int c = CryptoManager::get_key_type(cipher);
      if (c < 0) {
        lderr(cct) << "init: invalid cipher: " << cipher << dendl;
        continue;
      }
      ciphers.push_back(c);
    }
    // 用独立互斥量一次替换认证线程读取的允许列表。
    std::lock_guard lock{cipher_mutex};
    my_allowed_ciphers = std::move(ciphers);
  }

  // 先启动回调队列和定时器，再安排依赖它们的周期任务。
  finisher.start();

  // start ticker
  timer.init();
  new_tick();

  cpu_tp.start();

  // i'm ready!
  // 从这里开始，主信使可把集群消息交给 Monitor 分派。
  messenger->add_dispatcher_tail(this);

  // kickstart pet mgrclient
  // 管理器客户端使用独立信使，监视器仍参与其认证回调。
  mgr_client.init();
  mgr_messenger->add_dispatcher_tail(&mgr_client);
  mgr_messenger->add_dispatcher_tail(this);  // for auth ms_* calls
  mgrmon()->prime_mgr_client();

  // 首次引导与掉出 quorum 后的重入共用探测流程。
  state = STATE_PROBING;

  bootstrap();

  // 一致性检查未通过时清除对端跟踪记录，后续重新积累连通性信息。
  if (!elector.peer_tracker_is_clean()){
    dout(10) << "peer_tracker looks inconsistent"
      << " previous bad logic, clearing ..." << dendl;
    elector.notify_clear_peer_state();
  }

  // add features of myself into feature_map
  session_map.feature_map.add_mon(con_self->get_features());

  backup_manager = std::make_unique<MonitorBackupManager>(cct, this);

  return 0;
}

// 冷启动和同步完成后都从本地库重新建立共识与服务视图。
void Monitor::init_paxos()
{
  dout(10) << __func__ << dendl;
  // 先恢复提案号和首尾提交版本，再让各服务读取自己的状态。
  paxos->init();

  // init services
  for (auto& svc : paxos_service) {
    svc->init();
  }

  // 初始化阶段不通过输出参数请求再次引导。
  refresh_from_paxos(NULL);
}

// 提交刷新分两轮进行，让跨服务操作看到同一轮更新后的视图。
void Monitor::refresh_from_paxos(bool *need_bootstrap)
{
  dout(10) << __func__ << dendl;

  bufferlist bl;
  int r = store->get(MONITOR_NAME, "cluster_fingerprint", bl);
  // 指纹存在才尝试解码，异常在本地记录后继续刷新服务。
  if (r >= 0) {
    try {
      auto p = bl.cbegin();
      ::decode(fingerprint, p);
    }
    catch (ceph::buffer::error& e) {
      dout(10) << __func__ << " failed to decode cluster_fingerprint" << dendl;
    }
  } else {
    dout(10) << __func__ << " no cluster_fingerprint" << dendl;
  }

  // 各服务可经共享输出参数报告成员表变化等需要重新引导的情况。
  for (auto& svc : paxos_service) {
    // 服务先更新缓存的版本区间，再把本轮变更读入自己的内存状态。
    svc->refresh(need_bootstrap);
  }
  // 等所有服务读完再回包，避免客户端已收到 OSD 变更确认，认证服务却还没更新密钥。
  for (auto& svc : paxos_service) {
    // 仅本服务版本前进才成功唤醒提交等待者，跟随者对剩余等待者返回重试。
    svc->post_refresh();
  }
  // 再读取已提交的成员元数据，供下次选举补齐缺席成员信息。
  load_metadata();
}

void Monitor::register_cluster_logger()
{
  if (!cluster_logger_registered) {
    dout(10) << "register_cluster_logger" << dendl;
    cluster_logger_registered = true;
    cct->get_perfcounters_collection()->add(cluster_logger);
  } else {
    dout(10) << "register_cluster_logger - already registered" << dendl;
  }
}

void Monitor::unregister_cluster_logger()
{
  if (cluster_logger_registered) {
    dout(10) << "unregister_cluster_logger" << dendl;
    cluster_logger_registered = false;
    cct->get_perfcounters_collection()->remove(cluster_logger);
  } else {
    dout(10) << "unregister_cluster_logger - not registered" << dendl;
  }
}

void Monitor::update_logger()
{
  cluster_logger->set(l_cluster_num_mon, monmap->size());
  cluster_logger->set(l_cluster_num_mon_quorum, quorum.size());
}

// 先停止产生新工作，再排空异步回调并拆除共识和会话。
void Monitor::shutdown()
{
  dout(1) << "shutdown" << dendl;

  lock.lock();

  // 等待已经排入本地库的提交回调，避免在角色销毁后推进版本。
  wait_for_paxos_write();

  {
    // 在主锁内再取认证锁，撤销按成员数和席位分配编号的依据。
    std::lock_guard l(auth_lock);
    authmon()->_set_mon_num_rank(0, 0);
  }

  // 先发布关闭状态，后续释放主锁时分派入口便能拒绝新请求。
  state = STATE_SHUTDOWN;

  // 注销观察者时让出主锁，避免阻塞仍在完成的配置通知。
  lock.unlock();
  g_conf().remove_observer(this);
  // 注销结束后重新取得主锁，继续拆除仍能访问共享状态的组件。
  lock.lock();

  if (admin_hook) {
    cct->get_admin_socket()->unregister_commands(admin_hook);
    delete admin_hook;
    admin_hook = NULL;
  }
  if (backup_manager) {
    backup_manager->stop();
  }

  // 取消选举计时，关闭期间不再因超时发起新一轮投票。
  elector.shutdown();

  mgr_client.shutdown();

  // 队列中的回调也可能获取主锁，必须在锁外等待它们退出。
  lock.unlock();
  finisher.wait_for_empty();
  finisher.stop();
  lock.lock();

  // clean up
  // 先停止共享 Paxos，再逐个释放依赖它的服务等待者。
  paxos->shutdown();
  // 服务关闭以 -EAGAIN 结束提交等待，重入 PaxosService::dispatch 时会因关闭而退出。
  for (auto& svc : paxos_service) {
    svc->shutdown();
  }

  // 两类等候入组的请求都以取消结束，不能按新一届已就绪重试。
  finish_contexts(g_ceph_context, waitfor_quorum, -ECANCELED);
  finish_contexts(g_ceph_context, maybe_wait_for_quorum, -ECANCELED);

  // 停止定时和工作线程后再移除会话及其代理请求。
  timer.shutdown();

  cpu_tp.stop();

  remove_all_sessions();

  log_client.shutdown();

  // unlock before msgr shutdown...
  // 在主锁外关闭信使，让仍在退出的分派线程有机会取得锁。
  lock.unlock();

  // shutdown messenger before removing logger from perfcounter collection, 
  // otherwise _ms_dispatch() will try to update deleted logger
  messenger->shutdown();
  mgr_messenger->shutdown();

  if (logger) {
    cct->get_perfcounters_collection()->remove(logger);
  }
  if (cluster_logger) {
    if (cluster_logger_registered)
      cct->get_perfcounters_collection()->remove(cluster_logger);
    delete cluster_logger;
    cluster_logger = NULL;
  }
}

// 在切换角色之前排空本机 Paxos 异步写队列。
void Monitor::wait_for_paxos_write()
{
  // 新提案和重提旧值都要等写完，回调先切到 REFRESH，避免重新引导时等待自身退出。
  if (paxos->is_writing() || paxos->is_writing_previous()) {
    dout(10) << __func__ << " flushing pending write" << dendl;
    // 提交完成回调也要获取主锁，持锁等待队列排空会相互阻塞。
    lock.unlock();
    // 等本机写队列完成后端同步提交和回调，无需等待其他成员应用提交。
    store->flush();
    // 重新取得主锁后才继续重置角色，释放期间完成回调可能已推进提交版本。
    lock.lock();
    dout(10) << __func__ << " flushed pending write" << dendl;
  }
}

// 地址变化需要重新绑定时用原启动参数替换当前进程。
void Monitor::respawn()
{
  // --- WARNING TO FUTURE COPY/PASTERS ---
  // You must also add a call like
  //
  //   ceph_pthread_setname(pthread_self(), "ceph-mon");
  //
  // to main() so that /proc/$pid/stat field 2 contains "(ceph-mon)"
  // instead of "(exe)", so that killall (and log rotation) will work.

  dout(0) << __func__ << dendl;

  char *new_argv[orig_argc+1];
  dout(1) << " e: '" << orig_argv[0] << "'" << dendl;
  // 逐个保留原参数，并在末尾补上执行接口要求的空指针。
  for (int i=0; i<orig_argc; i++) {
    new_argv[i] = (char *)orig_argv[i];
    dout(1) << " " << i << ": '" << orig_argv[i] << "'" << dendl;
  }
  new_argv[orig_argc] = NULL;

  /* Determine the path to exec. Re-executing the image we are running would
   * pair it with libraries an upgrade has replaced.
   */
  char exe_path[PATH_MAX] = "";
  // 无法定位新的可执行文件时退回原启动路径。
  if (get_respawn_exe_path(exe_path, sizeof(exe_path)) < 0) {
    /* Print CWD for the user's interest */
    char buf[PATH_MAX];
    char *cwd = getcwd(buf, sizeof(buf));
    ceph_assert(cwd);
    dout(1) << " cwd " << cwd << dendl;

    /* Fall back to a best-effort: just running in our CWD */
    strncpy(exe_path, orig_argv[0], PATH_MAX-1);
  }

  dout(1) << " exe_path " << exe_path << dendl;

  // 解除信号屏蔽后替换进程，成功时不会返回旧的引导流程。
  unblock_all_signals(NULL);
  execv(exe_path, new_argv);

  dout(0) << "respawn execv " << exe_path
	  << " failed with " << cpp_strerror(errno) << dendl;

  // We have to assert out here, because suicide() returns, and callers
  // to respawn expect it never to return.
  // 替换失败也不能带着不匹配的监听地址继续运行。
  ceph_abort();
}

// 重新核对本机席位，按当前成员表选择单机胜选或多机探测。
void Monitor::bootstrap()
{
  dout(10) << "bootstrap" << dendl;
  // 先收尾在途写入，再丢弃旧同步会话和探测计时。
  wait_for_paxos_write();

  sync_reset_requester();
  unregister_cluster_logger();
  cancel_probe_timeout();

  // 初始表尚无已提交的次序，先按旧规则计算席位。
  if (monmap->get_epoch() == 0) {
    dout(10) << "reverting to legacy ranks for seed monmap (epoch 0)" << dendl;
    monmap->calc_legacy_ranks();
  }
  dout(10) << "monmap " << *monmap << dendl;
  {
    auto from_release = monmap->min_mon_release;
    ostringstream err;
    // 最低版本不允许直接升级时退出，避免用不兼容的程序参选。
    if (!can_upgrade_from(from_release, "min_mon_release", err)) {
      derr << "current monmap has " << err.str() << " stopping." << dendl;
      exit(0);
    }
  }
  // note my rank
  // 以信使实际绑定地址查席位，成员表重排后原编号可能已经失效。
  int newrank = monmap->get_rank(messenger->get_myaddrs());
  if (newrank < 0 && rank >= 0) {
    // was i ever part of the quorum?
    // 曾入组且原有席位消失表示已被移除，不能继续用旧身份投票。
    if (has_ever_joined) {
      dout(0) << " removed from monmap, suicide." << dendl;
      exit(0);
    }
    // 尚未正式入组时仍可探测，但原席位的连通性记录已无效。
    elector.notify_clear_peer_state();
  }
  // 部分地址能定位成员却与整组绑定地址不符时，需要重启重新绑定。
  if (newrank >= 0 &&
      monmap->get_addrs(newrank) != messenger->get_myaddrs()) {
    dout(0) << " monmap addrs for rank " << newrank << " changed, i am "
	    << messenger->get_myaddrs()
	    << ", monmap is " << monmap->get_addrs(newrank) << ", respawning"
	    << dendl;

    // 已有正式版本的表先另存，重启时才能找回刚获知的地址。
    if (monmap->get_epoch()) {
      // store this map in temp mon_sync location so that we use it on
      // our next startup
      derr << " stashing newest monmap " << monmap->get_epoch()
	   << " for next startup" << dendl;
      bufferlist bl;
      monmap->encode(bl, -1);
      auto t(std::make_shared<MonitorDBStore::Transaction>());
      t->put("mon_sync", "temp_newer_monmap", bl);
      store->apply_transaction(t);
    }

    respawn();
  }
  // 席位变化要同时更新信使身份和选举器中的本机编号。
  if (newrank != rank) {
    dout(0) << " my rank is now " << newrank << " (was " << rank << ")" << dendl;
    messenger->set_myname(entity_name_t::MON(newrank));
    rank = newrank;
    elector.notify_rank_changed(rank);

    // reset all connections, or else our peers will think we are someone else.
    // 断开带旧编号的连接，迫使对端重新识别本机。
    messenger->mark_down_all();
  }

  // reset
  // 先退出原角色，再清空旧 quorum 及各服务的提案状态。
  state = STATE_PROBING;

  // 重置会撤销旧租约相关工作，保留本机已经提交到库中的状态。
  _reset();

  // sync store
  if (g_conf()->mon_compact_on_bootstrap) {
    dout(10) << "bootstrap -- triggering compaction" << dendl;
    store->compact();
    dout(10) << "bootstrap -- finished compaction" << dendl;
  }

  // stretch mode bits
  // 在探测前装入禁选名单，此时不因名单变化另起选举。
  set_elector_disallowed_leaders(false);

  // singleton monitor?
  // 只有表中唯一成员确实是本机时才能跳过网络投票。
  if (monmap->size() == 1 && rank == 0) {
    win_standalone_election();
    return;
  }

  // 为本轮发现设置期限，收不到足够回复时重新引导。
  reset_probe_timeout();

  // i'm outside the quorum
  // 只有本机名字在表内才计入尚未成组的候选集合。
  if (monmap->contains(name))
    outside_quorum.insert(name);

  // probe monitors
  dout(10) << "probing other monitors" << dendl;
  // 递增本地探测轮次，向表内除自己以外的席位发送身份及入组历史。
  ++probe_epoch;
  for (unsigned i = 0; i < monmap->size(); i++) {
    if ((int)i != rank)
      send_mon_message(
	new MMonProbe(monmap->fsid, MMonProbe::OP_PROBE, name, has_ever_joined,
		      ceph_release()),
	i);
  }
  // 表外地址仅用来发现同伴，不能直接计入选票。
  for (auto& av : extra_probe_peers) {
    if (av != messenger->get_myaddrs()) {
      messenger->send_to_mon(
	new MMonProbe(monmap->fsid, MMonProbe::OP_PROBE, name, has_ever_joined,
		      ceph_release()),
	av);
    }
  }
}

// 仅在尚未形成稳定角色时接收额外探测地址。
bool Monitor::_add_bootstrap_peer_hint(std::string_view cmd,
				       const cmdmap_t& cmdmap,
				       ostream& ss)
{
  // 已是领导者或跟随者时忽略提示，仍向调用者报告命令已处理。
  if (is_leader() || is_peon()) {
    ss << "mon already active; ignoring bootstrap hint";
    return true;
  }

  entity_addrvec_t addrs;
  string addrstr;
  if (cmd_getval(cmdmap, "addr", addrstr)) {
    dout(10) << "_add_bootstrap_peer_hint '" << cmd << "' addr '"
	     << addrstr << "'" << dendl;

    entity_addr_t addr;
    // 单地址先保留未指定的协议类型，解析失败不改探测集合。
    if (!addr.parse(addrstr, entity_addr_t::TYPE_ANY)) {
      ss << "failed to parse addrs '" << addrstr
	 << "'; syntax is 'add_bootstrap_peer_hint ip[:port]'";
      return false;
    }

    addrs.v.push_back(addr);
    // 端口为零时展开为两套默认协议和端口，便于发现不同版本的同伴。
    if (addr.get_port() == 0) {
      addrs.v[0].set_type(entity_addr_t::TYPE_MSGR2);
      addrs.v[0].set_port(CEPH_MON_PORT_IANA);
      addrs.v.push_back(addr);
      addrs.v[1].set_type(entity_addr_t::TYPE_LEGACY);
      addrs.v[1].set_port(CEPH_MON_PORT_LEGACY);
    // 给出端口但未指定协议时，仅旧默认端口按旧协议解释。
    } else if (addr.get_type() == entity_addr_t::TYPE_ANY) {
      if (addr.get_port() == CEPH_MON_PORT_LEGACY) {
	addrs.v[0].set_type(entity_addr_t::TYPE_LEGACY);
      } else {
	addrs.v[0].set_type(entity_addr_t::TYPE_MSGR2);
      }
    }
  // 显式地址向量直接按向量语法解析，不能用缺失参数代替。
  } else if (cmd_getval(cmdmap, "addrv", addrstr)) {
    dout(10) << "_add_bootstrap_peer_hintv '" << cmd << "' addrv '"
	     << addrstr << "'" << dendl;
    const char *end = 0;
    if (!addrs.parse(addrstr.c_str(), &end)) {
      ss << "failed to parse addrs '" << addrstr
	 << "'; syntax is 'add_bootstrap_peer_hintv v2:ip:port[,v1:ip:port]'";
      return false;
    }
  } else {
    ss << "no addr or addrv provided";
    return false;
  }

  // 这里只登记下轮探测目标，不直接改变成员表或法定人数。
  extra_probe_peers.insert(addrs);
  ss << "adding peer " << addrs << " to list: " << extra_probe_peers;
  return true;
}

// called by bootstrap(), or on leader|peon -> electing
// 撤销旧角色的运行状态，保留持久日志供下一轮恢复。
void Monitor::_reset()
{
  dout(10) << __func__ << dendl;

  // disable authentication
  {
    // 与认证分配路径互斥，暂时撤销旧席位对应的编号分配参数。
    std::lock_guard l(auth_lock);
    authmon()->_set_mon_num_rank(0, 0);
  }

  // 离开旧角色后取消其探测、时钟检查和周期事件。
  cancel_probe_timeout();
  timecheck_finish();
  health_events_cleanup();
  health_check_log_times.clear();
  scrub_event_cancel();

  leader_since = utime_t();
  quorum_since = {};
  // 只在实际离组时记录时间，重复探测不能把客户端宽限期向后推。
  if (!quorum.empty()) {
    exited_quorum = ceph_clock_now();
  }
  // 清空本轮成员、候选名字和协商特性，避免新旧集合混用。
  quorum.clear();
  outside_quorum.clear();
  quorum_feature_map.clear();

  scrub_reset();

  // 先让共享日志退出本轮，再让各服务放弃依赖旧角色的工作。
  paxos->restart();

  // 服务取消提案计时并让原提交等待者重试，未提交的内存变更随之丢弃。
  for (auto& svc : paxos_service) {
    svc->restart();
  }
}


// -----------------------------------------------------------
// sync

// 汇总全量复制与清库共用的前缀，避免只复制日志却漏掉服务状态。
set<string> Monitor::get_sync_targets_names()
{
  set<string> targets;
  targets.insert(paxos->get_name());
  // 每个服务自行补充它使用的所有键空间，包括附属前缀。
  for (auto& svc : paxos_service) {
    svc->get_store_prefixes(targets);
  }
  return targets;
}


// 同步停滞时退回探测，重新选择能提供所需版本的同伴。
void Monitor::sync_timeout()
{
  dout(10) << __func__ << dendl;
  ceph_assert(state == STATE_SYNCHRONIZING);
  bootstrap();
}

// 清库前从服务、上次备份和内存中挑出版本最高的成员表。
void Monitor::sync_obtain_latest_monmap(bufferlist &bl)
{
  dout(1) << __func__ << dendl;

  MonMap latest_monmap;

  // Grab latest monmap from MonmapMonitor
  bufferlist monmon_bl;
  int err = monmon()->get_monmap(monmon_bl);
  if (err < 0) {
    // 服务尚无记录可以继续比较，其余读取错误不能当成空表覆盖。
    if (err != -ENOENT) {
      derr << __func__
           << " something wrong happened while reading the store: "
           << cpp_strerror(err) << dendl;
      ceph_abort_msg("error reading the store");
    }
  } else {
    latest_monmap.decode(monmon_bl);
  }

  // Grab last backed up monmap (if any) and compare epochs
  // 上次同步中断时，备份可能比当前只恢复了一部分的库更新。
  if (store->exists("mon_sync", "latest_monmap")) {
    bufferlist backup_bl;
    int err = store->get("mon_sync", "latest_monmap", backup_bl);
    if (err < 0) {
      derr << __func__
           << " something wrong happened while reading the store: "
           << cpp_strerror(err) << dendl;
      ceph_abort_msg("error reading the store");
    }
    ceph_assert(backup_bl.length() > 0);

    MonMap backup_monmap;
    backup_monmap.decode(backup_bl);

    // 只用严格更新的备份替换已经取得的表。
    if (backup_monmap.epoch > latest_monmap.epoch)
      latest_monmap = backup_monmap;
  }

  // Check if our current monmap's epoch is greater than the one we've
  // got so far.
  // 探测刚学到的表可能尚未提交，也要纳入比较。
  if (monmap->epoch > latest_monmap.epoch)
    latest_monmap = *monmap;

  dout(1) << __func__ << " obtained monmap e" << latest_monmap.epoch << dendl;

  latest_monmap.encode(bl, CEPH_FEATURES_ALL);
}

// 撤销本机请求端的超时和凭据，保留跨轮次的提交下界。
void Monitor::sync_reset_requester()
{
  dout(10) << __func__ << dendl;

  // 取消旧事件并清空句柄，避免后续请求沿用原期限。
  if (sync_timeout_event) {
    timer.cancel_event(sync_timeout_event);
    sync_timeout_event = NULL;
  }

  // 地址和凭据一起失效，迟到的数据块无法匹配新会话。
  sync_provider = entity_addrvec_t();
  sync_cookie = 0;
  sync_full = false;
  sync_start_version = 0;
}

// 清除所有提供端游标，旧请求再取块时会收到凭据失效回复。
void Monitor::sync_reset_provider()
{
  dout(10) << __func__ << dendl;
  sync_providers.clear();
}

// 从探测切换成同步请求端，全量模式还要先保存清库恢复点。
void Monitor::sync_start(entity_addrvec_t &addrs, bool full)
{
  dout(10) << __func__ << " " << addrs << (full ? " full" : " recent") << dendl;

  // 只有探测或已有同步流程可以进入此状态，期间不参与正常 Paxos 分派。
  ceph_assert(state == STATE_PROBING ||
	 state == STATE_SYNCHRONIZING);
  state = STATE_SYNCHRONIZING;

  // make sure are not a provider for anyone!
  // 自己将要改写数据源，不能再按原游标给其他节点提供数据。
  sync_reset_provider();

  // 保留全量标记，接收数据块时据此决定逐块重放还是最后统一重放。
  sync_full = full;

  if (sync_full) {
    // stash key state, and mark that we are syncing
    auto t(std::make_shared<MonitorDBStore::Transaction>());
    // 把成员表备份和未完成标记放进清库前的同一事务。
    sync_stash_critical_state(t);
    t->put("mon_sync", "in_sync", 1);

    // 反复中断也只能抬高下界，不能让清空后的零版本覆盖旧进度。
    sync_last_committed_floor = std::max(sync_last_committed_floor, paxos->get_version());
    dout(10) << __func__ << " marking sync in progress, storing sync_last_committed_floor "
	     << sync_last_committed_floor << dendl;
    t->put("mon_sync", "last_committed_floor", sync_last_committed_floor);

    // 先写恢复信息，进程若在清库后退出，预初始化仍能识别半成品。
    store->apply_transaction(t);

    ceph_assert(g_conf()->mon_sync_requester_kill_at != 1);

    // clear the underlying store
    // 仅清除要重新复制的前缀，使 mon_sync 下的恢复信息留存。
    set<string> targets = get_sync_targets_names();
    dout(10) << __func__ << " clearing prefixes " << targets << dendl;
    // 清理发生在恢复事务之后，两个动作之间中断也能在启动时重新清理。
    store->clear(targets);

    // make sure paxos knows it has been reset.  this prevents a
    // bootstrap and then different probe reply order from possibly
    // deciding a partial or no sync is needed.
    // 重新读取清空后的日志边界，不能继续报告此前的提交版本。
    paxos->init();

    ceph_assert(g_conf()->mon_sync_requester_kill_at != 2);
  }

  // assume 'other' as the leader. We will update the leader once we receive
  // a reply to the sync start.
  // 固定本次提供端地址，后续凭据与数据块都要核对来源。
  sync_provider = addrs;

  // 等待凭据也受同步期限约束，不能等到收到第一块才开始计时。
  sync_reset_timeout();

  MMonSync *m = new MMonSync(sync_full ? MMonSync::OP_GET_COOKIE_FULL : MMonSync::OP_GET_COOKIE_RECENT);
  // 增量模式告诉对方本地已提交到哪里，全量模式由对方选起点。
  if (!sync_full)
    m->last_committed = paxos->get_version();
  // 请求发出后等待对方回送凭据，尚不能按版本直接取块。
  messenger->send_to_mon(m, sync_provider);
}

// 把最新可用成员表放进外层恢复事务，供中断后重新发现同伴。
void Monitor::sync_stash_critical_state(MonitorDBStore::TransactionRef t)
{
  dout(10) << __func__ << dendl;
  bufferlist backup_monmap;
  sync_obtain_latest_monmap(backup_monmap);
  ceph_assert(backup_monmap.length() > 0);
  t->put("mon_sync", "latest_monmap", backup_monmap);
}

// 每次取得进展都重新计算等待下一次应答的期限。
void Monitor::sync_reset_timeout()
{
  dout(10) << __func__ << dendl;
  if (sync_timeout_event)
    timer.cancel_event(sync_timeout_event);
  // 按配置的秒数安排回调，超时后由 bootstrap 清理本轮请求状态。
  sync_timeout_event = timer.add_event_after(
    g_conf()->mon_sync_timeout,
    new C_MonContext{this, [this](int) {
	sync_timeout();
      }});
}

// 收到末块后补齐服务状态，再撤销恢复标记并重新探测。
void Monitor::sync_finish(version_t last_committed)
{
  dout(10) << __func__ << " lc " << last_committed << " from " << sync_provider << dendl;

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 7);

  // 全量复制可能跨越多次提交，必须在键全部到齐后重放这段日志。
  if (sync_full) {
    // finalize the paxos commits
    auto tx(std::make_shared<MonitorDBStore::Transaction>());
    // 重放范围包含起始版本和末块版本，区别于增量模式从本地下一版开始。
    paxos->read_and_prepare_transactions(tx, sync_start_version,
					 last_committed);
    // 将服务变更和它们对应的提交上界一起写入本地事务。
    tx->put(paxos->get_name(), "last_committed", last_committed);

    dout(30) << __func__ << " final tx dump:\n";
    JSONFormatter f(true);
    tx->dump(&f);
    f.flush(*_dout);
    *_dout << dendl;

    // 同步写入重放结果后，才能把这次全量复制视为完整数据集。
    store->apply_transaction(tx);
  }

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 8);

  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 数据写入完成后才清除磁盘上的中断标记、强制同步请求和版本下界。
  t->erase("mon_sync", "in_sync");
  t->erase("mon_sync", "force_sync");
  t->erase("mon_sync", "last_committed_floor");
  // 删除的是持久记录，当前进程的内存下界不会因这次写入自动清零。
  store->apply_transaction(t);

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 9);

  // 从恢复后的库重载共识及各服务，随后仍需探测才能入组。
  init_paxos();

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 10);

  // 重新检查成员身份和剩余版本差距，收到末块本身不授予参选资格。
  bootstrap();
}

// 按操作码区分提供端收到的拉取请求与请求端收到的同步结果。
void Monitor::handle_sync(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSync>();
  dout(10) << __func__ << " " << *m << dendl;
  switch (m->op) {

    // provider ---------

  // 两种复制方式共用凭据分配，起始版本的来源不同。
  case MMonSync::OP_GET_COOKIE_FULL:
  case MMonSync::OP_GET_COOKIE_RECENT:
    handle_sync_get_cookie(op);
    break;
  // 后续请求按凭据续读上次留下的游标。
  case MMonSync::OP_GET_CHUNK:
    handle_sync_get_chunk(op);
    break;

    // client -----------

  case MMonSync::OP_COOKIE:
    handle_sync_cookie(op);
    break;

  // 普通块和末块都必须先写入本地库，再决定是否收尾。
  case MMonSync::OP_CHUNK:
  case MMonSync::OP_LAST_CHUNK:
    handle_sync_chunk(op);
    break;
  // 提供端无法继续当前会话时放弃这条同步路径。
  case MMonSync::OP_NO_COOKIE:
    handle_sync_no_cookie(op);
    break;

  default:
    dout(0) << __func__ << " unknown op " << m->op << dendl;
    ceph_abort_msg("unknown op");
  }
}

// leader

// 原样带回请求凭据，让对端知道本次拉取无法继续。
void Monitor::_sync_reply_no_cookie(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSync>();
  MMonSync *reply = new MMonSync(MMonSync::OP_NO_COOKIE, m->cookie);
  m->get_connection()->send_message(reply);
}

// 提供端为一次同步建立独立进度，并把起点返回给请求端。
void Monitor::handle_sync_get_cookie(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSync>();
  // 正在接收数据的节点不能成为他人的同步源。
  if (is_synchronizing()) {
    _sync_reply_no_cookie(op);
    return;
  }

  ceph_assert(g_conf()->mon_sync_provider_kill_at != 1);

  // make sure they can understand us.
  // 连接缺少任一必需特性时直接忽略请求，由请求端超时恢复。
  if ((required_features ^ m->get_connection()->get_features()) &
      required_features) {
    dout(5) << " ignoring peer mon." << m->get_source().num()
	    << " has features " << std::hex
	    << m->get_connection()->get_features()
	    << " but we require " << required_features << std::dec << dendl;
    return;
  }

  // make up a unique cookie.  include election epoch (which persists
  // across restarts for the whole cluster) and a counter for this
  // process instance.  there is no need to be unique *across*
  // monitors, though.
  // 把选举轮次左移二十四位再加本机计数，检查尚无同号活跃会话。
  uint64_t cookie = ((unsigned long long)elector.get_epoch() << 24) + ++sync_provider_count;
  ceph_assert(sync_providers.count(cookie) == 0);

  dout(10) << __func__ << " cookie " << cookie << " for " << m->get_source_inst() << dendl;

  SyncProvider& sp = sync_providers[cookie];
  sp.cookie = cookie;
  // 记住请求方地址，取块时实际按凭据查找游标。
  sp.addrs = m->get_source_addrs();
  // 提供端保留游标的期限取请求超时的两倍，给下一次拉取留出时间。
  sp.reset_timeout(g_ceph_context, g_conf()->mon_sync_timeout * 2);

  set<string> sync_targets;
  // 全量模式记录当前日志位置，并为各服务前缀创建遍历器。
  if (m->op == MMonSync::OP_GET_COOKIE_FULL) {
    // full scan
    sync_targets = get_sync_targets_names();
    sp.last_committed = paxos->get_version();
    sp.synchronizer = store->get_synchronizer(sp.last_key, sync_targets);
    sp.full = true;
    dout(10) << __func__ << " will sync prefixes " << sync_targets << dendl;
  } else {
    // just catch up paxos
    // 增量模式从请求方报出的版本接续，无需遍历整个库。
    sp.last_committed = m->last_committed;
  }
  dout(10) << __func__ << " will sync from version " << sp.last_committed << dendl;

  MMonSync *reply = new MMonSync(MMonSync::OP_COOKIE, sp.cookie);
  // 回复携带双方接下来使用的同一个日志起点。
  reply->last_committed = sp.last_committed;
  m->get_connection()->send_message(reply);
}

// 先补最新日志，再用剩余字节和键数额度复制全量数据。
void Monitor::handle_sync_get_chunk(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSync>();
  dout(10) << __func__ << " " << *m << dendl;

  // 会话已过期或已结束时不能重建原游标，要求对端重新探测。
  if (sync_providers.count(m->cookie) == 0) {
    dout(10) << __func__ << " no cookie " << m->cookie << dendl;
    _sync_reply_no_cookie(op);
    return;
  }

  ceph_assert(g_conf()->mon_sync_provider_kill_at != 2);

  SyncProvider& sp = sync_providers[m->cookie];
  // 每次有效拉取都延长该游标的存活时间。
  sp.reset_timeout(g_ceph_context, g_conf()->mon_sync_timeout * 2);

  // 首个保留版本已超过进度且大于一时，删除会话并拒绝继续传输。
  if (sp.last_committed < paxos->get_first_committed() &&
      paxos->get_first_committed() > 1) {
    dout(10) << __func__ << " sync requester fell behind paxos, their lc " << sp.last_committed
	     << " < our fc " << paxos->get_first_committed() << dendl;
    // 放弃被裁剪越过的游标，下一次同步要重新协商起点。
    sync_providers.erase(m->cookie);
    _sync_reply_no_cookie(op);
    return;
  }

  MMonSync *reply = new MMonSync(MMonSync::OP_CHUNK, sp.cookie);
  auto tx(std::make_shared<MonitorDBStore::Transaction>());

  // 两项额度都在取下一条前检查，最后一条完整日志可能超过字节预算。
  int bytes_left = g_conf()->mon_sync_max_payload_size;
  int keys_left = g_conf()->mon_sync_max_payload_keys;
  while (sp.last_committed < paxos->get_version() &&
	 bytes_left > 0 &&
	 keys_left > 0) {
    bufferlist bl;
    // 游标指向上次已发送的版本，先加一再取下一条日志。
    sp.last_committed++;

    int err = store->get(paxos->get_name(), sp.last_committed, bl);
    ceph_assert(err == 0);

    // 此处复制编码后的日志值，由请求端另行展开为服务变更。
    tx->put(paxos->get_name(), sp.last_committed, bl);
    bytes_left -= bl.length();
    --keys_left;
    dout(20) << __func__ << " including paxos state " << sp.last_committed
	     << dendl;
  }
  // 只报告本块实际装入的日志进度，不能直接使用不断前进的库尾。
  reply->last_committed = sp.last_committed;

  // 仅全量请求需要续扫服务键，日志耗尽任一额度就留到下一块。
  if (sp.full && bytes_left > 0 && keys_left > 0) {
    sp.synchronizer->get_chunk_tx(tx, bytes_left, keys_left);
    sp.last_key = sp.synchronizer->get_last_key();
    reply->last_key = sp.last_key;
  }

  // 键扫描或日志追赶仍有一项未完成，就继续保留会话。
  if ((sp.full && sp.synchronizer->has_next_chunk()) ||
      sp.last_committed < paxos->get_version()) {
    dout(10) << __func__ << " chunk, through version " << sp.last_committed
	     << " key " << sp.last_key << dendl;
  } else {
    dout(10) << __func__ << " last chunk, through version " << sp.last_committed
	     << " key " << sp.last_key << dendl;
    // 两路都追平才标记末块，发送前便释放提供端游标。
    reply->op = MMonSync::OP_LAST_CHUNK;

    ceph_assert(g_conf()->mon_sync_provider_kill_at != 3);

    // clean up our local state
    // 释放会话后若末块丢失，再用旧凭据请求会走失效处理。
    sync_providers.erase(sp.cookie);
  }

  // 将本块的写操作整体编码后沿请求连接返回。
  ::encode(*tx, reply->chunk_bl);

  m->get_connection()->send_message(reply);
}

// requester

// 请求端只接受选定提供端首次返回的同步凭据。
void Monitor::handle_sync_cookie(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSync>();
  dout(10) << __func__ << " " << *m << dendl;
  // 已开始拉块时忽略重复应答，避免重置重放起点。
  if (sync_cookie) {
    dout(10) << __func__ << " already have a cookie, ignoring" << dendl;
    return;
  }
  // 来自其他地址的旧应答不能接管当前同步。
  if (m->get_source_addrs() != sync_provider) {
    dout(10) << __func__ << " source does not match, discarding" << dendl;
    return;
  }
  sync_cookie = m->cookie;
  // 记住提供端指定的基准版本，后续各块只推进各自的末版本。
  sync_start_version = m->last_committed;

  // 续期后立即拉取第一块，提供端不会自行连续推送。
  sync_reset_timeout();
  sync_get_next_chunk();

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 3);
}

// 用当前凭据向固定提供端请求下一块数据。
void Monitor::sync_get_next_chunk()
{
  dout(20) << __func__ << " cookie " << sync_cookie << " provider " << sync_provider << dendl;
  if (g_conf()->mon_inject_sync_get_chunk_delay > 0) {
    dout(20) << __func__ << " injecting delay of " << g_conf()->mon_inject_sync_get_chunk_delay << dendl;
    usleep((long long)(g_conf()->mon_inject_sync_get_chunk_delay * 1000000.0));
  }
  MMonSync *r = new MMonSync(MMonSync::OP_GET_CHUNK, sync_cookie);
  messenger->send_to_mon(r, sync_provider);

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 4);
}

// 核对会话后先写入传输事务，增量同步逐块更新服务键，末块收尾时才统一刷新服务缓存。
void Monitor::handle_sync_chunk(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSync>();
  dout(10) << __func__ << " " << *m << dendl;

  // 旧凭据对应的块不能写进新一轮同步的数据集。
  if (m->cookie != sync_cookie) {
    dout(10) << __func__ << " cookie does not match, discarding" << dendl;
    return;
  }
  // 即使凭据一致也要核对提供端地址。
  if (m->get_source_addrs() != sync_provider) {
    dout(10) << __func__ << " source does not match, discarding" << dendl;
    return;
  }

  ceph_assert(state == STATE_SYNCHRONIZING);
  ceph_assert(g_conf()->mon_sync_requester_kill_at != 5);

  auto tx(std::make_shared<MonitorDBStore::Transaction>());
  // 将传输内容还原为本地键值操作，可能同时包含日志和服务键。
  tx->append_from_encoded(m->chunk_bl);

  dout(30) << __func__ << " tx dump:\n";
  JSONFormatter f(true);
  tx->dump(&f);
  f.flush(*_dout);
  *_dout << dendl;

  // 先写入日志原文，下一步才能从本地库按版本读回并重放。
  store->apply_transaction(tx);

  ceph_assert(g_conf()->mon_sync_requester_kill_at != 6);

  // 增量模式保留了完整基线，每块到达后都可立即应用新版本。
  if (!sync_full) {
    dout(10) << __func__ << " applying recent paxos transactions as we go" << dendl;
    auto tx(std::make_shared<MonitorDBStore::Transaction>());
    // 跳过已经提交的版本，只展开本块新增的闭区间。
    paxos->read_and_prepare_transactions(tx, paxos->get_version() + 1,
					 m->last_committed);
    // 服务键和提交位置同批更新，避免下一块重复应用已完成的范围。
    tx->put(paxos->get_name(), "last_committed", m->last_committed);

    dout(30) << __func__ << " tx dump:\n";
    JSONFormatter f(true);
    tx->dump(&f);
    f.flush(*_dout);
    *_dout << dendl;

    // 先把展开后的服务更新写入本地库，随后再更新内存中的日志位置。
    store->apply_transaction(tx);
    // 重新读取日志边界，下一块据此计算重放起点。
    paxos->init();  // to refresh what we just wrote
  }

  // 普通块完成后才续期并拉下一块，末块则直接进入收尾。
  if (m->op == MMonSync::OP_CHUNK) {
    sync_reset_timeout();
    sync_get_next_chunk();
  } else if (m->op == MMonSync::OP_LAST_CHUNK) {
    sync_finish(m->last_committed);
  }
}

// 收到无凭据应答即重新引导，这条路径没有再次比较来源和编号。
void Monitor::handle_sync_no_cookie(MonOpRequestRef op)
{
  dout(10) << __func__ << dendl;
  bootstrap();
}

// 周期性回收长时间未再拉取数据的提供端会话。
void Monitor::sync_trim_providers()
{
  dout(20) << __func__ << dendl;

  utime_t now = ceph_clock_now();
  map<uint64_t,SyncProvider>::iterator p = sync_providers.begin();
  while (p != sync_providers.end()) {
    // 截止时间已过才删除，先推进迭代器以继续检查下一项。
    if (now > p->second.timeout) {
      dout(10) << __func__ << " expiring cookie " << p->second.cookie
	       << " for " << p->second.addrs << dendl;
      sync_providers.erase(p++);
    } else {
      ++p;
    }
  }
}

// ---------------------------------------------------
// probe

// 取消尚未触发的探测事件并清除持有的句柄。
void Monitor::cancel_probe_timeout()
{
  if (probe_timeout_event) {
    dout(10) << "cancel_probe_timeout " << probe_timeout_event << dendl;
    timer.cancel_event(probe_timeout_event);
    probe_timeout_event = NULL;
  } else {
    dout(10) << "cancel_probe_timeout (none scheduled)" << dendl;
  }
}

// 每轮探测只保留一个有效计时器。
void Monitor::reset_probe_timeout()
{
  // 先撤销前一轮计时，避免并存的两个超时都触发重新引导。
  cancel_probe_timeout();
  probe_timeout_event = new C_MonContext{this, [this](int r) {
      probe_timeout(r);
    }};
  // 探测期限按秒配置，定时器拒绝注册时不能保留失效指针。
  double t = g_conf()->mon_probe_timeout;
  if (timer.add_event_after(t, probe_timeout_event)) {
    dout(10) << "reset_probe_timeout " << probe_timeout_event
	     << " after " << t << " seconds" << dendl;
  } else {
    probe_timeout_event = nullptr;
  }
}

// 探测到期后开启新一轮发现，允许回调在同步状态下触发。
void Monitor::probe_timeout(int r)
{
  dout(4) << "probe_timeout " << probe_timeout_event << dendl;
  ceph_assert(is_probing() || is_synchronizing());
  ceph_assert(probe_timeout_event);
  // 先清除正在执行的事件，避免引导流程再次取消它。
  probe_timeout_event = NULL;
  bootstrap();
}

// 在解释成员表或版本信息之前先隔离其他集群的探测消息。
void Monitor::handle_probe(MonOpRequestRef op)
{
  auto m = op->get_req<MMonProbe>();
  dout(10) << "handle_probe " << *m << dendl;

  // 集群标识不同直接丢弃，不能把对方当成本集群同步源。
  if (m->fsid != monmap->fsid) {
    dout(0) << "handle_probe ignoring fsid " << m->fsid << " != " << monmap->fsid << dendl;
    return;
  }

  switch (m->op) {
  case MMonProbe::OP_PROBE:
    handle_probe_probe(op);
    break;

  case MMonProbe::OP_REPLY:
    handle_probe_reply(op);
    break;

  // 缺少特性的反馈只报告不兼容情况，不进入正常回复处理。
  case MMonProbe::OP_MISSING_FEATURES:
    derr << __func__ << " require release " << (int)m->mon_release << " > "
	 << (int)ceph_release()
	 << ", or missing features (have " << CEPH_FEATURES_ALL
	 << ", required " << m->required_features
	 << ", missing " << (m->required_features & ~CEPH_FEATURES_ALL) << ")"
	 << dendl;
    break;
  }
}

// 回报当前成员集合与可供追赶的日志区间，同时学习对端地址。
void Monitor::handle_probe_probe(MonOpRequestRef op)
{
  auto m = op->get_req<MMonProbe>();

  dout(10) << "handle_probe_probe " << m->get_source_inst() << " " << *m
	   << " features " << m->get_connection()->get_features() << dendl;
  // 只检查本机必需而当前连接未协商出的位。
  uint64_t missing = required_features & ~m->get_connection()->get_features();
  // 对端声明了发行版才检查版本下限，未知版本仍要满足连接特性。
  if ((m->mon_release != ceph_release_t::unknown &&
       m->mon_release < monmap->min_mon_release) ||
      missing) {
    dout(1) << " peer " << m->get_source_addr()
	    << " release " << m->mon_release
	    << " < min_mon_release " << monmap->min_mon_release
	    << ", or missing features " << missing << dendl;
    // 回送本机最低发行版，拒绝分支不再发送普通成员表回复。
    MMonProbe *r = new MMonProbe(monmap->fsid, MMonProbe::OP_MISSING_FEATURES,
				 name, has_ever_joined, monmap->min_mon_release);
    // 此处写入的是收到的探测对象，实际发送的对象是下一行的 r。
    m->required_features = required_features;
    m->get_connection()->send_message(r);
    goto out;
  }

  // 已离开探测和同步阶段也可能从来信发现自己落后。
  if (!is_probing() && !is_synchronizing()) {
    // If the probing mon is way ahead of us, we need to re-bootstrap.
    // Normally we capture this case when we initially bootstrap, but
    // it is possible we pass those checks (we overlap with
    // quorum-to-be) but fail to join a quorum before it moves past
    // us.  We need to be kicked back to bootstrap so we can
    // synchonize, not keep calling elections.
    // 连本机下一条所需日志都早于对方保留范围时，放弃当前角色重新探测。
    if (paxos->get_version() + 1 < m->paxos_first_version) {
      dout(1) << " peer " << m->get_source_addr() << " has first_committed "
	      << "ahead of us, re-bootstrapping" << dendl;
      bootstrap();
      goto out;

    }
  }
  
  MMonProbe *r;
  r = new MMonProbe(monmap->fsid, MMonProbe::OP_REPLY, name, has_ever_joined,
		    ceph_release());
  r->name = name;
  // 把当前 quorum 和领导者一起告知对端，供其选择参选或申请加入。
  r->quorum = quorum;
  r->leader = leader;
  // 按连接特性编码成员表，再附上本机仍保存的首尾提交版本。
  monmap->encode(r->monmap_bl, m->get_connection()->get_features());
  // 起点表示仍保留的最早提交，终点表示本机已提交进度。
  r->paxos_first_version = paxos->get_first_committed();
  r->paxos_last_version = paxos->get_version();
  m->get_connection()->send_message(r);

  // did we discover a peer here?
  // 陌生地址留作额外探测目标，只有已知席位才能启动选举器的对端探活。
  if (!monmap->contains(m->get_source_addr())) {
    dout(1) << " adding peer " << m->get_source_addrs()
	    << " to list of hints" << dendl;
    extra_probe_peers.insert(m->get_source_addrs());
  } else {
    elector.begin_peer_ping(monmap->get_rank(m->get_source_addr()));
  }

 out:
  return;
}

// 先校正成员表，再按日志差距决定同步、申请加入或发起选举。
void Monitor::handle_probe_reply(MonOpRequestRef op)
{
  auto m = op->get_req<MMonProbe>();
  dout(10) << "handle_probe_reply " << m->get_source_inst()
	   << " " << *m << dendl;
  dout(10) << " monmap is " << *monmap << dendl;

  // discover name and addrs during probing or electing states.
  // 选举期间仍可学习成员表，进入稳定角色后不再接受迟到的探测回复。
  if (!is_probing() && !is_electing()) {
    return;
  }

  // newer map, or they've joined a quorum and we haven't?
  bufferlist mybl;
  // 使用与对端相同的连接特性编码，避免把编码差异当作成员变化。
  monmap->encode(mybl, m->get_connection()->get_features());
  // make sure it's actually different; the checks below err toward
  // taking the other guy's map, which could cause us to loop.
  if (!mybl.contents_equal(m->monmap_bl)) {
    MonMap *newmap = new MonMap;
    newmap->decode(m->monmap_bl);
    // 只采信曾入组的同伴，本机从未入组时也允许用其表替换初始猜测。
    if (m->has_ever_joined && (newmap->get_epoch() > monmap->get_epoch() ||
			       !has_ever_joined)) {
      dout(10) << " got newer/committed monmap epoch " << newmap->get_epoch()
	       << ", mine was " << monmap->get_epoch() << dendl;
      int epoch_diff = newmap->get_epoch() - monmap->get_epoch();
      dout(20) << " new monmap is " << *newmap  << dendl;
      delete newmap;
      // 就地更新共享成员表，使已持有该对象的服务也能看到新内容。
      monmap->decode(m->monmap_bl);
      dout(20) << "has_ever_joined: " << has_ever_joined << dendl;
      // 已入组且只前进一版时可按相邻变更调整席位跟踪。
      if (epoch_diff == 1 && has_ever_joined) {
        notify_new_monmap(false);
      } else {
        // 跨版或首次学习无法逐席还原变化，直接清空旧的对端跟踪信息。
        notify_new_monmap(false, false);
        elector.notify_clear_peer_state();
      }
      // 新表可能改变本机编号和多数门槛，必须从头引导。
      bootstrap();
      return;
    }
    delete newmap;
  }

  // rename peer?
  string peer_name = monmap->get_name(m->get_source_addr());
  // 仅初始表允许根据实际回复把临时名替换为成员自报名称。
  if (monmap->get_epoch() == 0 && peer_name.compare(0, 7, "noname-") == 0) {
    dout(10) << " renaming peer " << m->get_source_addr() << " "
	     << peer_name << " -> " << m->name << " in my monmap"
	     << dendl;
    monmap->rename(peer_name, m->name);

    // 选举中途修正身份需要重新建立候选集合。
    if (is_electing()) {
      bootstrap();
      return;
    }
  } else if (peer_name.size()) {
    dout(10) << " peer name is " << peer_name << dendl;
  } else {
    dout(10) << " peer " << m->get_source_addr() << " not in map" << dendl;
  }

  // new initial peer?
  // 初始表只有名字而地址为空时，用来信地址补齐后重新探测。
  if (monmap->get_epoch() == 0 &&
      monmap->contains(m->name) &&
      monmap->get_addrs(m->name).front().is_blank_ip()) {
    dout(1) << " learned initial mon " << m->name
	    << " addrs " << m->get_source_addrs() << dendl;
    monmap->set_addrvec(m->name, m->get_source_addrs());

    bootstrap();
    return;
  }

  // end discover phase
  // 选举中只允许前面的表修正，不能再由这条回复启动同步或重复参选。
  if (!is_probing()) {
    return;
  }

  ceph_assert(paxos != NULL);

  if (is_synchronizing()) {
    dout(10) << " currently syncing" << dendl;
    return;
  }

  entity_addrvec_t other = m->get_source_addrs();

  // 低于清库前下界的同伴不能作为同步源，后面的成员判断仍会执行。
  if (m->paxos_last_version < sync_last_committed_floor) {
    dout(10) << " peer paxos versions [" << m->paxos_first_version
	     << "," << m->paxos_last_version << "] < my sync_last_committed_floor "
	     << sync_last_committed_floor << ", ignoring"
	     << dendl;
  } else {
    // 本地进度早于对端保留起点且起点大于一时选全量复制。
    if (paxos->get_version() < m->paxos_first_version &&
	m->paxos_first_version > 1) {  // no need to sync if we're 0 and they start at 1.
      dout(10) << " peer paxos first versions [" << m->paxos_first_version
	       << "," << m->paxos_last_version << "]"
	       << " vs my version " << paxos->get_version()
	       << " (too far ahead)"
	       << dendl;
      // 把超时控制交给同步流程，避免探测计时器打断复制。
      cancel_probe_timeout();
      // 全量模式先保留恢复信息再清空目标前缀。
      sync_start(other, true);
      return;
    }
    // 差距严格超过允许直接入组的版本数时先走增量追赶。
    if (paxos->get_version() + g_conf()->paxos_max_join_drift < m->paxos_last_version) {
      dout(10) << " peer paxos last version " << m->paxos_last_version
	       << " vs my version " << paxos->get_version()
	       << " (too far ahead)"
	       << dendl;
      cancel_probe_timeout();
      // 增量模式复用本地服务状态，只拉取尚未提交到本机的后续日志。
      sync_start(other, false);
      return;
    }
  }

  // did the existing cluster complete upgrade to luminous?
  // 已有 OSDMap 时还要确认旧版本升级所需的状态已经建立。
  if (osdmon()->osdmap.get_epoch()) {
    if (osdmon()->osdmap.require_osd_release < ceph_release_t::luminous) {
      derr << __func__ << " existing cluster has not completed upgrade to"
	   << " luminous; 'ceph osd require_osd_release luminous' before"
	   << " upgrading" << dendl;
      exit(0);
    }
    if (!osdmon()->osdmap.test_flag(CEPH_OSDMAP_PURGED_SNAPDIRS) ||
	!osdmon()->osdmap.test_flag(CEPH_OSDMAP_RECOVERY_DELETES)) {
      derr << __func__ << " existing cluster has not completed a full luminous"
	   << " scrub to purge legacy snapdir objects; please scrub before"
	   << " upgrading beyond luminous." << dendl;
      exit(0);
    }
  }

  // is there an existing quorum?
  // 对方已有 quorum 时，优先核对自己能否直接参与下一轮选举。
  if (m->quorum.size()) {
    dout(10) << " existing quorum " << m->quorum << dendl;

    dout(10) << " peer paxos version " << m->paxos_last_version
             << " vs my version " << paxos->get_version()
             << " (ok)"
             << dendl;
    bool in_map = false;
    const auto my_info = monmap->mon_info.find(name);
    const map<string,string> *map_crush_loc{nullptr};
    if (my_info != monmap->mon_info.end()) {
      in_map = true;
      map_crush_loc = &my_info->second.crush_loc;
    }
    // 已登记、地址有效且所需位置一致才直接参选。
    if (in_map &&
	!monmap->get_addrs(name).front().is_blank_ip() &&
	(!need_set_crush_loc || (*map_crush_loc == crush_loc))) {
      // i'm part of the cluster; just initiate a new election
      start_election();
    } else {
      dout(10) << " ready to join, but i'm not in the monmap/"
	"my addr is blank/location is wrong, trying to join" << dendl;
      // 缺少成员身份或位置待修正时，请对方报告的领导者先更新成员表。
      send_mon_message(new MMonJoin(monmap->fsid, name,
				    messenger->get_myaddrs(), crush_loc,
				    need_set_crush_loc),
		       m->leader);
    }
  } else {
    // 没有现成 quorum 时只按表内名字去重累计可联系的同伴。
    if (monmap->contains(m->name)) {
      dout(10) << " mon." << m->name << " is outside the quorum" << dendl;
      // 同一个名字的重复回复只能贡献一个候选成员。
      outside_quorum.insert(m->name);
    } else {
      dout(10) << " mostly ignoring mon." << m->name << ", not part of monmap" << dendl;
      return;
    }

    // 探测数量只决定能否发起选举，真实胜选还要由选举器统计应答。
    unsigned need = monmap->min_quorum_size();
    dout(10) << " outside_quorum now " << outside_quorum << ", need " << need << dendl;
    if (outside_quorum.size() >= need) {
      // 即使看到足够多同伴，本机也必须是候选集合的一员。
      if (outside_quorum.count(name)) {
        dout(10) << " that's enough to form a new quorum, calling election" << dendl;
        start_election();
      } else {
        dout(10) << " that's enough to form a new quorum, but it does not include me; waiting" << dendl;
      }
    } else {
      dout(10) << " that's not yet enough for a new quorum, waiting" << dendl;
    }
  }
}

// 选举器把轮次和连通性评分写入本地库后回调这里，此时尚未确定新角色。
void Monitor::join_election()
{
  dout(10) << __func__ << dendl;
  // 在清理服务之前让上一轮已排队的本机提交完成。
  wait_for_paxos_write();
  _reset();
  // 此处只跟随轮次变化，主动广播由发起选举的路径负责。
  state = STATE_ELECTING;

  logger->inc(l_mon_num_elections);
}

// 本机主动发起选举，先停止沿用旧 quorum 的服务状态。
void Monitor::start_election()
{
  dout(10) << "start_election" << dendl;
  // 确认前一轮已排队的提交回调结束，才能丢弃旧服务状态。
  wait_for_paxos_write();
  _reset();
  // 在调用选举器前发布选举状态，后续胜选回调会检查这一前提。
  state = STATE_ELECTING;

  logger->inc(l_mon_num_elections);
  logger->inc(l_mon_election_call);

  clog->info() << "mon." << name << " calling monitor election";
  // 自荐时先计入本机，收齐全表可提前胜选，期满仍在自荐则要求支持者超过全表一半。
  elector.call_election();
}

// 单成员也要推进选举轮次，并走统一的领导者初始化流程。
void Monitor::win_standalone_election()
{
  dout(1) << "win_standalone_election" << dendl;

  // bump election epoch, in case the previous epoch included other
  // monitors; we need to be able to make the distinction.
  // 选举器持久化新轮次并经 join_election 切到选举态。
  elector.declare_standalone_victory();

  rank = monmap->get_rank(name);
  ceph_assert(rank == 0);
  set<int> q;
  // 唯一席位同时构成完整 quorum，协商能力直接取本机支持集。
  q.insert(rank);

  map<int,Metadata> metadata;
  // 单机没有远端应答，直接填入唯一席位的元数据。
  collect_metadata(&metadata[0]);

  // 沿用普通胜选入口，使服务初始化和等待者唤醒顺序保持一致。
  win_election(elector.get_epoch(), q,
               CEPH_FEATURES_ALL,
               ceph::features::mon::get_supported(),
	       ceph_release(),
	       metadata);
}

// 仅领导者可读取本届任职起点。
const utime_t& Monitor::get_leader_since() const
{
  ceph_assert(state == STATE_LEADER);
  return leader_since;
}

// 返回选举器维护的轮次，和服务提交版本、成员表版本各自独立。
epoch_t Monitor::get_epoch()
{
  return elector.get_epoch();
}

// 无法定集合时不能把残留的领导者编号解析成有效名字。
std::string Monitor::get_leader_name() {
  return quorum.empty() ? std::string() : monmap->get_name(leader);
}

// 将本届成员的席位按当前表转换为名字。
std::list<std::string> Monitor::get_quorum_names() {
  std::list<std::string> q;
  for (auto p = quorum.begin(); p != quorum.end(); ++p)
    q.push_back(monmap->get_name(*p));
  return q;
}

// 从成员表取得监视器协议要求，连接特性另由 required_features 表示。
mon_feature_t Monitor::get_required_mon_features() const {
  return monmap->get_required_features();
}

// 将确定的角色通知各服务，服务仍需等共享 Paxos 可用。
void Monitor::_finish_svc_election()
{
  ceph_assert(state == STATE_LEADER || state == STATE_PEON);

  for (auto& svc : paxos_service) {
    // we already called election_finished() on monmon(); avoid callig twice
    // 领导者已优先通知成员表服务，跟随者则在这里统一通知。
    if (state == STATE_LEADER && svc.get() == monmon())
      continue;
    // 服务用重试结果结束旧提案等待，并在共识恢复后尝试激活。
    svc->election_finished();
  }
}

// 接收选举器确定的成员和共同能力，开始本届领导者的共识恢复。
void Monitor::win_election(epoch_t epoch, const set<int>& active, uint64_t features,
                           const mon_feature_t& mon_features,
			   ceph_release_t min_mon_release,
			   const map<int,Metadata>& metadata)
{
  dout(10) << __func__ << " epoch " << epoch << " quorum " << active
	   << " features " << features
           << " mon_features " << mon_features
	   << " min_mon_release " << min_mon_release
           << dendl;
  // 必须先经历选举态，不能在已有稳定角色上直接覆盖 quorum。
  ceph_assert(is_electing());
  state = STATE_LEADER;
  // 任职起点取墙钟，计算在组时长则另记单调时钟。
  leader_since = ceph_clock_now();
  quorum_since = mono_clock::now();
  leader = rank;
  // 胜选时的支持者（含本机）构成本届 quorum，多成员提案要等接受集合与它相等才启动提交。
  quorum = active;
  // 保存本届共同连接特性、监视器特性及最低发行版，约束后续编码。
  quorum_con_features = features;
  quorum_mon_features = mon_features;
  quorum_min_mon_release = min_mon_release;
  // 暂存参选者报告的元数据，尚未写入已提交视图。
  pending_metadata = metadata;
  // 已有正式集合后不再沿用探测阶段积累的候选数量。
  outside_quorum.clear();

  clog->info() << "mon." << name << " is new leader, mons " << get_quorum_names()
      << " in quorum (ranks " << quorum << ")";

  // 按共同能力选命令描述，让跟随者能按领导者支持的语法转发。
  set_leader_commands(get_local_commands(mon_features));

  // 单成员直接激活，多成员等本届全员报告历史，若学到下一版未提交值就先重提它。
  paxos->leader_init();
  // NOTE: tell monmap monitor first.  This is important for the
  // bootstrap case to ensure that the very first paxos proposal
  // codifies the monmap.  Otherwise any manner of chaos can ensue
  // when monitors are call elections or participating in a paxos
  // round without agreeing on who the participants are.
  // 首次建组要让成员表优先进入提案，其他服务随后才能按该表工作。
  monmon()->election_finished();
  // 其余服务统一收到换届通知，共识恢复期间会先等待激活。
  _finish_svc_election();

  logger->inc(l_mon_election_win);

  // inject new metadata in first transaction.
  {
    // include previous metadata for missing mons (that aren't part of
    // the current quorum).
    map<int,Metadata> m = metadata;
    // 按当前表遍历，用上次记录补齐本轮缺席但仍在表中的成员。
    for (unsigned rank = 0; rank < monmap->size(); ++rank) {
      if (m.count(rank) == 0 &&
	  mon_metadata.count(rank)) {
	m[rank] = mon_metadata[rank];
      }
    }

    // FIXME: This is a bit sloppy because we aren't guaranteed to submit
    // a new transaction immediately after the election finishes.  We should
    // do that anyway for other reasons, though.
    // 这里只把汇总结果附到共享事务，选举结束并不保证立即发起这笔提案。
    MonitorDBStore::TransactionRef t = paxos->get_pending_transaction();
    bufferlist bl;
    ::encode(m, bl);
    // 写入的是整份按席位合并的记录，刷新时由 load_metadata 读回。
    t->put(MONITOR_STORE_PREFIX, "last_metadata", bl);
  }
  // 先处理选举期间积压的探活，再唤醒依赖新角色的请求。
  elector.process_pending_pings();
  finish_election();
  // 正式多成员集群才由领导者启动这些周期性检查。
  if (monmap->size() > 1 &&
      monmap->get_epoch() > 0) {
    timecheck_start();
    health_tick_start();

    // Freshen the health status before doing health_to_clog in case
    // our just-completed election changed the health
    healthmon()->wait_for_active_ctx(new LambdaContext([this](int r){
      dout(20) << "healthmon now active" << dendl;
      healthmon()->tick();
      if (healthmon()->is_proposing()) {
        dout(20) << __func__ << " healthmon proposing, waiting" << dendl;
        healthmon()->wait_for_finished_proposal(nullptr, new C_MonContext{this,
              [this](int r){
                ceph_assert(ceph_mutex_is_locked_by_me(lock));
                do_health_to_clog_interval();
              }});

      } else {
        do_health_to_clog_interval();
      }
    }));

    scrub_event_start();
  }
}

// 接受胜选方公布的集合和能力，转入跟随者恢复路径。
void Monitor::lose_election(epoch_t epoch, set<int> &q, int l,
                            uint64_t features,
                            const mon_feature_t& mon_features,
			    ceph_release_t min_mon_release)
{
  state = STATE_PEON;
  // 清除本机任职时间，重新记录加入本届集合的单调时间。
  leader_since = utime_t();
  quorum_since = mono_clock::now();
  // 以后写请求按胜选方给出的编号转发，不能继续用旧领导者。
  leader = l;
  quorum = q;
  outside_quorum.clear();
  // 跟随者沿用胜选方宣布的交集，不能按本机单独支持的能力发包。
  quorum_con_features = features;
  quorum_mon_features = mon_features;
  quorum_min_mon_release = min_mon_release;
  dout(10) << "lose_election, epoch " << epoch << " leader is mon" << leader
	   << " quorum is " << quorum << " features are " << quorum_con_features
           << " mon_features are " << quorum_mon_features
	   << " min_mon_release " << min_mon_release
           << dendl;

  // 跟随者撤销旧租约并等待新领导者授予租约，旧写等待者得到重试通知。
  paxos->peon_init();
  // 跟随者也要让每个服务重新检查激活条件。
  _finish_svc_election();

  logger->inc(l_mon_election_lose);
  // 在角色和服务均已收到通知后处理积压的对端探活。
  elector.process_pending_pings();
  // 两种角色共用入组收尾，代理请求按新领导者重新路由。
  finish_election();
}

namespace {
std::string collect_compression_algorithms()
{
  ostringstream os;
  bool printed = false;
  for (auto [name, key] : Compressor::compression_algorithms) {
    if (printed) {
      os << ", ";
    } else {
      printed = true;
    }
    std::ignore = key;
    os << name;
  }
  return os.str();
}
}

// 为选举应答收集本机身份及能力，胜选方按席位合并这些记录。
void Monitor::collect_metadata(Metadata *m)
{
  collect_sys_info(m, g_ceph_context);
  (*m)["addrs"] = stringify(messenger->get_myaddrs());
  (*m)["compression_algorithms"] = collect_compression_algorithms();

  // infer storage device
  string devname = store->get_devname();
  set<string> devnames;
  get_raw_devices(devname, &devnames);
  map<string,string> errs;
  get_device_metadata(devnames, m, &errs);
  for (auto& i : errs) {
    dout(1) << __func__ << " " << i.first << ": " << i.second << dendl;
  }

  string ceph_version_when_created;
  int r = store->read_meta("ceph_version_when_created", &ceph_version_when_created);
  // 缺失建库版本时使用空字段，不能拿当前进程版本冒充。
  if (r < 0 || ceph_version_when_created.empty()) {
    ceph_version_when_created = "";
  }
  (*m)["ceph_version_when_created"] = ceph_version_when_created;
  string created_at;
  r = store->read_meta("created_at", &created_at);
  if (r < 0 || created_at.empty()) {
    created_at = "";
  }
  (*m)["created_at"] = created_at;
}

// 完成本机入组并重新调度等待的请求，各服务仍独立检查读写条件。
void Monitor::finish_election()
{
  // 先将本届连接能力与成员表持久要求分别反映到本地兼容集。
  apply_quorum_to_compatset_features();
  apply_monmap_to_compatset_features();
  timecheck_finish();
  // 清除离组时间后再执行等待回调，避免重入时仍按离组处理。
  exited_quorum = utime_t();
  // 此时角色已定，Paxos 可能仍在恢复，重试的版本查询还要检查服务是否可读。
  finish_contexts(g_ceph_context, waitfor_quorum);
  // 短期保留的请求也可由周期回调提前唤醒，因此这里只处理剩余项。
  finish_contexts(g_ceph_context, maybe_wait_for_quorum);
  // 旧领导者没有回送结果的代理请求要按新角色重发或本地重试。
  resend_routed_requests();
  update_logger();
  register_cluster_logger();

  // enable authentication
  {
    // 在认证锁内一并恢复全表大小和席位，编号分配不能使用本届出席数。
    std::lock_guard l(auth_lock);
    // 认证服务按全表大小取模并叠加本机席位，分配彼此错开的全局编号。
    authmon()->_set_mon_num_rank(monmap->size(), rank);
  }

  // am i named and located properly?
  // 用实际绑定地址反查成员名，再核对是否需要把位置变更写回表中。
  string cur_name = monmap->get_name(messenger->get_myaddrs());
  const auto my_infop = monmap->mon_info.find(cur_name);
  const map<string,string>& map_crush_loc = my_infop->second.crush_loc;
  
  // 名字或指定位置不符时先向领导者申请修正，本轮跳过后续拉伸模式判断。
  if (cur_name != name ||
      (need_set_crush_loc && map_crush_loc != crush_loc)) {
    dout(10) << " renaming/moving myself from " << cur_name << "/"
	     << map_crush_loc <<" -> " << name << "/" << crush_loc << dendl;
    send_mon_message(new MMonJoin(monmap->fsid, name, messenger->get_myaddrs(),
				  crush_loc, need_set_crush_loc),
		     leader);
    return;
  }
  // 成员身份已经匹配后再按本届拓扑判断站点状态。
  do_stretch_mode_election_work();
}

// 兼容集变化时写回本地库，并同步更新下一次连接的能力门槛。
void Monitor::_apply_compatset_features(CompatSet &new_features)
{
  // 集合相同就省去重复写入和重算。
  if (new_features.compare(features) != 0) {
    CompatSet diff = features.unsupported(new_features);
    dout(1) << __func__ << " enabling new quorum features: " << diff << dendl;
    features = new_features;

    auto t = std::make_shared<MonitorDBStore::Transaction>();
    // 在本机事务中记录新的磁盘格式要求，随后重新推导连接特性。
    write_features(t);
    store->apply_transaction(t);

    calc_quorum_requirements();
  }
}

// 在已有要求上追加本届共同支持的存储格式。
void Monitor::apply_quorum_to_compatset_features()
{
  CompatSet new_features(features);
  new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_OSD_ERASURE_CODES);
  // 只有连接特性交集包含新编码时才把它列为磁盘要求。
  if (quorum_con_features & CEPH_FEATURE_OSDMAP_ENC) {
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_OSDMAP_ENC);
  }
  new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_ERASURE_CODE_PLUGINS_V2);
  new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_ERASURE_CODE_PLUGINS_V3);
  dout(5) << __func__ << dendl;
  _apply_compatset_features(new_features);
}

// 把成员表中已确立的持久特性映射为本机不可忽略的格式要求。
void Monitor::apply_monmap_to_compatset_features()
{
  CompatSet new_features(features);
  mon_feature_t monmap_features = monmap->get_required_features();

  /* persistent monmap features may go into the compatset.
   * optional monmap features may not - why?
   *   because optional monmap features may be set/unset by the admin,
   *   and possibly by other means that haven't yet been thought out,
   *   so we can't make the monitor enforce them on start - because they
   *   may go away.
   *   this, of course, does not invalidate setting a compatset feature
   *   for an optional feature - as long as you make sure to clean it up
   *   once you unset it.
   */
  // 各发行版逐项检查持久属性和本届连接能力，允许多个版本要求并存。
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_KRAKEN)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_KRAKEN));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_KRAKEN));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_KRAKEN);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_LUMINOUS)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_LUMINOUS));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_LUMINOUS));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_LUMINOUS);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_MIMIC)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_MIMIC));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_MIMIC));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_MIMIC);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_NAUTILUS)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_NAUTILUS));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_NAUTILUS));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_NAUTILUS);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_OCTOPUS)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_OCTOPUS));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_OCTOPUS));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_OCTOPUS);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_PACIFIC)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_PACIFIC));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_PACIFIC));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_PACIFIC);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_QUINCY)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_QUINCY));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_QUINCY));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_QUINCY);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_REEF)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_REEF));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_REEF));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_REEF);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_SQUID)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_SQUID));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_SQUID));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_SQUID);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_TENTACLE)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_TENTACLE));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_TENTACLE));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_TENTACLE);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_UMBRELLA)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_UMBRELLA));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_UMBRELLA));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_UMBRELLA);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_VAMPIRE)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_VAMPIRE));
    // this feature should only ever be set if the quorum supports it.
    ceph_assert(HAVE_FEATURE(quorum_con_features, SERVER_VAMPIRE));
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_VAMPIRE);
  }


  // Release-independent features
  // 与发行版独立的特性单独落到兼容集，不能仅从版本号推断。
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(
           ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF));
    // this feature should only ever be set if the quorum supports it.
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_NVMEOF_BEACON_DIFF);
  }
  if (monmap_features.contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K)) {
    ceph_assert(ceph::features::mon::get_persistent().contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K));
    // this feature should only ever be set if the quorum supports it.
    new_features.incompat.insert(CEPH_MON_FEATURE_INCOMPAT_CEPHX_AUTH_AES256K);
  }

  dout(5) << __func__ << dendl;
  // 汇总全部要求后一次比较写回，避免逐项改变本地门槛。
  _apply_compatset_features(new_features);
}

// 从磁盘兼容集和成员表重新推导对端连接必须满足的位掩码。
void Monitor::calc_quorum_requirements()
{
  // 从空集合累加两类约束，避免保留上一次计算的临时结果。
  required_features = 0;

  // compatset
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_OSDMAP_ENC)) {
    required_features |= CEPH_FEATURE_OSDMAP_ENC;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_KRAKEN)) {
    required_features |= CEPH_FEATUREMASK_SERVER_KRAKEN;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_LUMINOUS)) {
    required_features |= CEPH_FEATUREMASK_SERVER_LUMINOUS;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_MIMIC)) {
    required_features |= CEPH_FEATUREMASK_SERVER_MIMIC;
  }
  // Nautilus 对应的连接还必须支持第二版 CephX 协议。
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_NAUTILUS)) {
    required_features |= CEPH_FEATUREMASK_SERVER_NAUTILUS |
      CEPH_FEATUREMASK_CEPHX_V2;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_OCTOPUS)) {
    required_features |= CEPH_FEATUREMASK_SERVER_OCTOPUS;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_PACIFIC)) {
    required_features |= CEPH_FEATUREMASK_SERVER_PACIFIC;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_QUINCY)) {
    required_features |= CEPH_FEATUREMASK_SERVER_QUINCY;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_REEF)) {
    required_features |= CEPH_FEATUREMASK_SERVER_REEF;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_SQUID)) {
    required_features |= CEPH_FEATUREMASK_SERVER_SQUID;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_TENTACLE)) {
    required_features |= CEPH_FEATUREMASK_SERVER_TENTACLE;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_UMBRELLA)) {
    required_features |= CEPH_FEATUREMASK_SERVER_UMBRELLA;
  }
  if (features.incompat.contains(CEPH_MON_FEATURE_INCOMPAT_VAMPIRE)) {
    required_features |= CEPH_FEATUREMASK_SERVER_VAMPIRE;
  }

  // monmap
  // 已学到的成员表也会增加连接要求，即使本机兼容集尚未写入相应位。
  if (monmap->get_required_features().contains_all(
	ceph::features::mon::FEATURE_KRAKEN)) {
    required_features |= CEPH_FEATUREMASK_SERVER_KRAKEN;
  }
  if (monmap->get_required_features().contains_all(
	ceph::features::mon::FEATURE_LUMINOUS)) {
    required_features |= CEPH_FEATUREMASK_SERVER_LUMINOUS;
  }
  if (monmap->get_required_features().contains_all(
	ceph::features::mon::FEATURE_MIMIC)) {
    required_features |= CEPH_FEATUREMASK_SERVER_MIMIC;
  }
  if (monmap->get_required_features().contains_all(
	ceph::features::mon::FEATURE_NAUTILUS)) {
    required_features |= CEPH_FEATUREMASK_SERVER_NAUTILUS |
      CEPH_FEATUREMASK_CEPHX_V2;
  }

  dout(10) << __func__ << " required_features " << required_features << dendl;
}

void Monitor::get_combined_feature_map(FeatureMap *fm)
{
  *fm += session_map.feature_map;
  for (auto id : quorum) {
    if (id != rank) {
      *fm += quorum_feature_map[id];
    }
  }
}

// 持久化下次启动需要同步的标记，本次调用不立即清库。
void Monitor::sync_force(Formatter *f)
{
  auto tx(std::make_shared<MonitorDBStore::Transaction>());
  // 把可用于重新发现成员的表和强制标记放在同一事务中。
  sync_stash_critical_state(tx);
  tx->put("mon_sync", "force_sync", 1);
  store->apply_transaction(tx);

  f->open_object_section("sync_force");
  f->dump_int("ret", 0);
  f->dump_stream("msg") << "forcing store sync the next time the monitor starts";
  f->close_section(); // sync_force
}

void Monitor::_quorum_status(Formatter *f, ostream& ss)
{
  bool free_formatter = false;

  if (!f) {
    // louzy/lazy hack: default to json if no formatter has been defined
    f = new JSONFormatter();
    free_formatter = true;
  }
  f->open_object_section("quorum_status");
  f->dump_int("election_epoch", get_epoch());

  f->open_array_section("quorum");
  for (set<int>::iterator p = quorum.begin(); p != quorum.end(); ++p)
    f->dump_int("mon", *p);
  f->close_section(); // quorum

  list<string> quorum_names = get_quorum_names();
  f->open_array_section("quorum_names");
  for (list<string>::iterator p = quorum_names.begin(); p != quorum_names.end(); ++p)
    f->dump_string("mon", *p);
  f->close_section(); // quorum_names

  f->dump_string("quorum_leader_name", quorum.empty() ? string() : monmap->get_name(leader));

  if (!quorum.empty()) {
    f->dump_int(
      "quorum_age",
      quorum_age());
  }

  f->open_object_section("features");
  f->dump_stream("quorum_con") << quorum_con_features;
  quorum_mon_features.dump(f, "quorum_mon");
  f->close_section();

  f->open_object_section("monmap");
  monmap->dump(f);
  f->close_section(); // monmap

  f->close_section(); // quorum_status
  f->flush(ss);
  if (free_formatter)
    delete f;
}

void Monitor::get_mon_status(Formatter *f)
{
  f->open_object_section("mon_status");
  f->dump_string("name", name);
  f->dump_int("rank", rank);
  f->dump_string("state", get_state_name());
  f->dump_int("election_epoch", get_epoch());
  f->dump_int("uptime", get_uptime().count());

  f->open_array_section("quorum");
  for (set<int>::iterator p = quorum.begin(); p != quorum.end(); ++p) {
    f->dump_int("mon", *p);
  }
  f->close_section(); // quorum

  if (!quorum.empty()) {
    f->dump_int(
      "quorum_age",
      quorum_age());
  }

  f->open_object_section("features");
  f->dump_stream("required_con") << required_features;
  mon_feature_t req_mon_features = get_required_mon_features();
  req_mon_features.dump(f, "required_mon");
  f->dump_stream("quorum_con") << quorum_con_features;
  quorum_mon_features.dump(f, "quorum_mon");
  f->close_section(); // features

  f->open_array_section("outside_quorum");
  for (set<string>::iterator p = outside_quorum.begin(); p != outside_quorum.end(); ++p)
    f->dump_string("mon", *p);
  f->close_section(); // outside_quorum

  f->open_array_section("extra_probe_peers");
  for (set<entity_addrvec_t>::iterator p = extra_probe_peers.begin();
       p != extra_probe_peers.end();
       ++p) {
    f->dump_object("peer", *p);
  }
  f->close_section(); // extra_probe_peers

  f->open_array_section("sync_provider");
  for (map<uint64_t,SyncProvider>::const_iterator p = sync_providers.begin();
       p != sync_providers.end();
       ++p) {
    f->dump_unsigned("cookie", p->second.cookie);
    f->dump_object("addrs", p->second.addrs);
    f->dump_stream("timeout") << p->second.timeout;
    f->dump_unsigned("last_committed", p->second.last_committed);
    f->dump_stream("last_key") << p->second.last_key;
  }
  f->close_section();

  if (is_synchronizing()) {
    f->open_object_section("sync");
    f->dump_stream("sync_provider") << sync_provider;
    f->dump_unsigned("sync_cookie", sync_cookie);
    f->dump_unsigned("sync_start_version", sync_start_version);
    f->close_section();
  }

  if (g_conf()->mon_sync_provider_kill_at > 0)
    f->dump_int("provider_kill_at", g_conf()->mon_sync_provider_kill_at);
  if (g_conf()->mon_sync_requester_kill_at > 0)
    f->dump_int("requester_kill_at", g_conf()->mon_sync_requester_kill_at);

  f->open_object_section("monmap");
  monmap->dump(f);
  f->close_section();

  f->dump_object("feature_map", session_map.feature_map);
  f->dump_bool("stretch_mode", stretch_mode_engaged);
  f->close_section(); // mon_status
}


// health status to clog

void Monitor::health_tick_start()
{
  if (!cct->_conf->mon_health_to_clog ||
      cct->_conf->mon_health_to_clog_tick_interval <= 0)
    return;

  dout(15) << __func__ << dendl;

  health_tick_stop();
  health_tick_event = timer.add_event_after(
    cct->_conf->mon_health_to_clog_tick_interval,
    new C_MonContext{this, [this](int r) {
	if (r < 0)
	  return;
	health_tick_start();
      }});
}

void Monitor::health_tick_stop()
{
  dout(15) << __func__ << dendl;

  if (health_tick_event) {
    timer.cancel_event(health_tick_event);
    health_tick_event = NULL;
  }
}

ceph::real_clock::time_point Monitor::health_interval_calc_next_update()
{
  auto now = ceph::real_clock::now();

  auto secs = std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch());
  int remainder = secs.count() % cct->_conf->mon_health_to_clog_interval;
  int adjustment = cct->_conf->mon_health_to_clog_interval - remainder;
  auto next = secs + std::chrono::seconds(adjustment);

  dout(20) << __func__
    << " now: " << now << ","
    << " next: " << next << ","
    << " interval: " << cct->_conf->mon_health_to_clog_interval
    << dendl;

  return ceph::real_clock::time_point{next};
}

void Monitor::health_interval_start()
{
  dout(15) << __func__ << dendl;

  if (!cct->_conf->mon_health_to_clog ||
      cct->_conf->mon_health_to_clog_interval <= 0) {
    return;
  }

  health_interval_stop();
  auto next = health_interval_calc_next_update();
  health_interval_event = new C_MonContext{this, [this](int r) {
      if (r < 0)
        return;
      do_health_to_clog_interval();
    }};
  if (!timer.add_event_at(next, health_interval_event)) {
    health_interval_event = nullptr;
  }
}

void Monitor::health_interval_stop()
{
  dout(15) << __func__ << dendl;
  if (health_interval_event) {
    timer.cancel_event(health_interval_event);
  }
  health_interval_event = NULL;
}

void Monitor::health_events_cleanup()
{
  health_tick_stop();
  health_interval_stop();
  health_status_cache.reset();
}

void Monitor::health_to_clog_update_conf(const std::set<std::string> &changed)
{
  dout(20) << __func__ << dendl;

  if (changed.count("mon_health_to_clog")) {
    if (!cct->_conf->mon_health_to_clog) {
      health_events_cleanup();
      return;
    } else {
      if (!health_tick_event) {
        health_tick_start();
      }
      if (!health_interval_event) {
        health_interval_start();
      }
    }
  }

  if (changed.count("mon_health_to_clog_interval")) {
    if (cct->_conf->mon_health_to_clog_interval <= 0) {
      health_interval_stop();
    } else {
      health_interval_start();
    }
  }

  if (changed.count("mon_health_to_clog_tick_interval")) {
    if (cct->_conf->mon_health_to_clog_tick_interval <= 0) {
      health_tick_stop();
    } else {
      health_tick_start();
    }
  }
}

void Monitor::do_health_to_clog_interval()
{
  // outputting to clog may have been disabled in the conf
  // since we were scheduled.
  if (!cct->_conf->mon_health_to_clog ||
      cct->_conf->mon_health_to_clog_interval <= 0)
    return;

  dout(10) << __func__ << dendl;

  // do we have a cached value for next_clog_update?  if not,
  // do we know when the last update was?

  do_health_to_clog(true);
  health_interval_start();
}

void Monitor::do_health_to_clog(bool force)
{
  // outputting to clog may have been disabled in the conf
  // since we were scheduled.
  if (!cct->_conf->mon_health_to_clog ||
      cct->_conf->mon_health_to_clog_interval <= 0)
    return;

  dout(10) << __func__ << (force ? " (force)" : "") << dendl;

  string summary;
  health_status_t level = healthmon()->get_health_status(false, nullptr, &summary);
  if (!force &&
      summary == health_status_cache.summary &&
      level == health_status_cache.overall)
    return;

  if (g_conf()->mon_health_detail_to_clog &&
      summary != health_status_cache.summary &&
      level != HEALTH_OK) {
    string details;
    level = healthmon()->get_health_status(true, nullptr, &details);
    clog->health(level) << "Health detail: " << details;
  } else {
    clog->health(level) << "overall " << summary;
  }
  health_status_cache.summary = summary;
  health_status_cache.overall = level;
}

void Monitor::log_health(
  const health_check_map_t& updated,
  const health_check_map_t& previous,
  MonitorDBStore::TransactionRef t)
{
  if (!g_conf()->mon_health_to_clog) {
    return;
  }

  const utime_t now = ceph_clock_now();

  // FIXME: log atomically as part of @t instead of using clog.
  dout(10) << __func__ << " updated " << updated.checks.size()
	   << " previous " << previous.checks.size()
	   << dendl;
  const auto min_log_period = g_conf().get_val<int64_t>(
      "mon_health_log_update_period");
  for (auto& p : updated.checks) {
    if (healthmon()->is_muted(p.first)) {
      continue;
    }

    auto q = previous.checks.find(p.first);
    bool logged = false;
    if (q == previous.checks.end()) {
      // new
      ostringstream ss;
      ss << "Health check failed: " << p.second.summary << " ("
         << p.first << ")";
      clog->health(p.second.severity) << ss.str();

      logged = true;
    } else {
      if (p.second.summary != q->second.summary ||
	  p.second.severity != q->second.severity) {

        auto status_iter = health_check_log_times.find(p.first);
        if (status_iter != health_check_log_times.end()) {
          if (p.second.severity == q->second.severity &&
              now - status_iter->second.updated_at < min_log_period) {
            // We already logged this recently and the severity is unchanged,
            // so skip emitting an update of the summary string.
            // We'll get an update out of tick() later if the check
            // is still failing.
            continue;
          }
        }

        // summary or severity changed (ignore detail changes at this level)
        ostringstream ss;
        ss << "Health check update: " << p.second.summary << " (" << p.first << ")";
        clog->health(p.second.severity) << ss.str();

        logged = true;
      }
    }
    // Record the time at which we last logged, so that we can check this
    // when considering whether/when to print update messages.
    if (logged) {
      auto iter = health_check_log_times.find(p.first);
      if (iter == health_check_log_times.end()) {
        health_check_log_times.emplace(p.first, HealthCheckLogStatus(
          p.second.severity, p.second.summary, now));
      } else {
        iter->second = HealthCheckLogStatus(
          p.second.severity, p.second.summary, now);
      }
    }
  }
  for (auto& p : previous.checks) {
    if (!updated.checks.count(p.first)) {
      // cleared
      ostringstream ss;
      if (p.first == "DEGRADED_OBJECTS") {
        clog->info() << "All degraded objects recovered";
      } else if (p.first == "OSD_FLAGS") {
        clog->info() << "OSD flags cleared";
      } else {
        clog->info() << "Health check cleared: " << p.first << " (was: "
                     << p.second.summary << ")";
      }

      if (health_check_log_times.count(p.first)) {
        health_check_log_times.erase(p.first);
      }
    }
  }

  if (previous.checks.size() && updated.checks.size() == 0) {
    // We might be going into a fully healthy state, check
    // other subsystems
    bool any_checks = false;
    for (auto& svc : paxos_service) {
      if (&(svc->get_health_checks()) == &(previous)) {
        // Ignore the ones we're clearing right now
        continue;
      }

      if (svc->get_health_checks().checks.size() > 0) {
        any_checks = true;
        break;
      }
    }
    if (!any_checks) {
      clog->info() << "Cluster is now healthy";
    }
  }
}

// 本机版本与已记录版本不同时向管理器报告更新后的元数据。
void Monitor::update_pending_metadata()
{
  Metadata metadata;
  collect_metadata(&metadata);
  size_t version_size = mon_metadata[rank]["ceph_version_short"].size();
  const std::string current_version = mon_metadata[rank]["ceph_version_short"];
  const std::string pending_version = metadata["ceph_version_short"];

  if (current_version.compare(0, version_size, pending_version) != 0) {
    mgr_client.update_daemon_metadata("mon", name, metadata);
  }
}

void Monitor::get_cluster_status(stringstream &ss, Formatter *f,
				 MonSession *session)
{
  if (f)
    f->open_object_section("status");

  const auto&& fs_names = session->get_allowed_fs_names();

  if (f) {
    f->dump_stream("fsid") << monmap->get_fsid();
    healthmon()->get_health_status(false, f, nullptr);
    f->dump_unsigned("election_epoch", get_epoch());
    {
      f->open_array_section("quorum");
      for (set<int>::iterator p = quorum.begin(); p != quorum.end(); ++p)
	f->dump_int("rank", *p);
      f->close_section();
      f->open_array_section("quorum_names");
      for (set<int>::iterator p = quorum.begin(); p != quorum.end(); ++p)
	f->dump_string("id", monmap->get_name(*p));
      f->close_section();
      f->dump_int(
	"quorum_age",
        quorum_age());
    }
    f->open_object_section("monmap");
    monmap->dump_summary(f);
    f->close_section();
    f->open_object_section("osdmap");
    osdmon()->osdmap.print_summary(f, cout, string(12, ' '));
    f->close_section();
    f->open_object_section("pgmap");
    mgrstatmon()->print_summary(f, NULL);
    f->close_section();
    f->open_object_section("fsmap");

    FSMap fsmap_copy = mdsmon()->get_fsmap();
    if (!fs_names.empty()) {
      fsmap_copy.filter(fs_names);
    }
    const FSMap *fsmapp = &fsmap_copy;

    fsmapp->print_summary(f, NULL);
    f->close_section();
    f->open_object_section("mgrmap");
    mgrmon()->get_map().print_summary(f, nullptr);
    f->close_section();

    f->dump_object("servicemap", mgrstatmon()->get_service_map());

    f->open_object_section("progress_events");
    for (auto& i : mgrstatmon()->get_progress_events()) {
      f->dump_object(i.first.c_str(), i.second);
    }
    f->close_section();

    f->close_section();
  } else {
    ss << "  cluster:\n";
    ss << "    id:     " << monmap->get_fsid() << "\n";
    string health;
    healthmon()->get_health_status(false, nullptr, &health,
				   "\n            ", "\n            ");
    ss << "    health: " << health << "\n";

    ss << "\n \n  services:\n";
    {
      size_t maxlen = 3;
      auto& service_map = mgrstatmon()->get_service_map();
      for (auto& p : service_map.services) {
	maxlen = std::max(maxlen, p.first.size());
      }
      string spacing(maxlen - 3, ' ');
      const auto quorum_names = get_quorum_names();
      const auto mon_count = monmap->mon_info.size();
      auto mnow = ceph::mono_clock::now();
      ss << "    mon: " << spacing << mon_count << " daemons, quorum "
	 << quorum_names << " (age " << timespan_str(mnow - quorum_since) << ")"
   << " [leader: " << get_leader_name() << "]";
      if (quorum_names.size() != mon_count) {
	std::list<std::string> out_of_q;
	for (size_t i = 0; i < monmap->ranks.size(); ++i) {
	  if (quorum.count(i) == 0) {
	    out_of_q.push_back(monmap->ranks[i]);
	  }
	}
	ss << ", out of quorum: " << joinify(out_of_q.begin(),
					     out_of_q.end(), std::string(", "));
      }
      ss << "\n";
      if (mgrmon()->in_use()) {
	ss << "    mgr: " << spacing;
	mgrmon()->get_map().print_summary(nullptr, &ss);
	ss << "\n";
      }

      FSMap fsmap_copy = mdsmon()->get_fsmap();
      if (!fs_names.empty()) {
	fsmap_copy.filter(fs_names);
      }
      const FSMap *fsmapp = &fsmap_copy;

      if (fsmapp->filesystem_count() > 0 and mdsmon()->should_print_status()){
        ss << "    mds: " << spacing;
	fsmapp->print_daemon_summary(ss);
	ss << "\n";
      }

      ss << "    osd: " << spacing;
      osdmon()->osdmap.print_summary(NULL, ss, string(maxlen + 6, ' '));
      ss << "\n";
      for (auto& p : service_map.services) {
        const std::string &service = p.first;
        // filter out normal ceph entity types
        if (ServiceMap::is_normal_ceph_entity(service)) {
          continue;
        }
	ss << "    " << p.first << ": " << string(maxlen - p.first.size(), ' ')
	   << p.second.get_summary() << "\n";
      }
    }

    if (auto& service_map = mgrstatmon()->get_service_map();
        std::any_of(service_map.services.begin(),
                    service_map.services.end(),
                    [](auto& service) {
                      return service.second.has_running_tasks();
                    })) {
      ss << "\n \n  task status:\n";
      for (auto& [name, service] : service_map.services) {
	ss << service.get_task_summary(name);
      }
    }

    ss << "\n \n  data:\n";
    mdsmon()->print_fs_summary(ss);
    mgrstatmon()->print_summary(NULL, &ss);

    auto& pem = mgrstatmon()->get_progress_events();
    if (!pem.empty()) {
      ss << "\n \n  progress:\n";
      for (auto& i : pem) {
	if (i.second.add_to_ceph_s){
	ss << "    " << i.second.message << "\n";
	}
      }
    }
    ss << "\n ";
  }
}

// 把命令参数整理成权限规则可逐项匹配的字符串。
void Monitor::_generate_command_map(cmdmap_t& cmdmap,
                                    map<string,string> &param_str_map)
{
  for (auto p = cmdmap.begin(); p != cmdmap.end(); ++p) {
    // 前缀作为独立参数参与鉴权，不再放进参数表。
    if (p->first == "prefix")
      continue;
    if (p->first == "caps") {
      vector<string> cv;
      // 权限列表成对出现时按子系统拆出键值，否则沿用普通字符串表示。
      if (cmd_getval(cmdmap, "caps", cv) &&
	  cv.size() % 2 == 0) {
	for (unsigned i = 0; i < cv.size(); i += 2) {
	  string k = string("caps_") + cv[i];
	  param_str_map[k] = cv[i + 1];
	}
	continue;
      }
    }
    param_str_map[p->first] = cmd_vartype_stringify(p->second);
  }
}

// 在给定命令集中返回首个以请求前缀开头的描述。
const MonCommand *Monitor::_get_moncommand(
  const string &cmd_prefix,
  const vector<MonCommand>& cmds)
{
  for (auto& c : cmds) {
    if (c.cmdstring.compare(0, cmd_prefix.size(), cmd_prefix) == 0) {
      return &c;
    }
  }
  return nullptr;
}

// 按命令声明的读写执行要求检查原会话身份、参数和来源地址。
bool Monitor::_allowed_command(MonSession *s, const string &module,
			       const string &prefix, const cmdmap_t& cmdmap,
                               const map<string,string>& param_str_map,
                               const MonCommand *this_cmd) {

  bool cmd_r = this_cmd->requires_perm('r');
  bool cmd_w = this_cmd->requires_perm('w');
  bool cmd_x = this_cmd->requires_perm('x');

  // 代理请求也用原客户端的权限和地址，不能借转发方的权限执行。
  bool capable = s->caps.is_capable(
    g_ceph_context,
    s->entity_name,
    module, prefix, param_str_map,
    cmd_r, cmd_w, cmd_x,
    s->get_peer_socket_addr());

  dout(10) << __func__ << " " << (capable ? "" : "not ") << "capable" << dendl;
  return capable;
}

void Monitor::format_command_descriptions(const std::vector<MonCommand> &commands,
					  Formatter *f,
					  uint64_t features,
					  bufferlist *rdata)
{
  int cmdnum = 0;
  f->open_object_section("command_descriptions");
  for (const auto &cmd : commands) {
    unsigned flags = cmd.flags;
    ostringstream secname;
    secname << "cmd" << setfill('0') << std::setw(3) << cmdnum;
    dump_cmddesc_to_json(f, features, secname.str(),
			 cmd.cmdstring, cmd.helpstring, cmd.module,
			 cmd.req_perms, flags);
    cmdnum++;
  }
  f->close_section();	// command_descriptions

  f->flush(*rdata);
}

// 集群或服务任一侧启用需要密钥环的认证方式就加载本机材料。
bool Monitor::is_keyring_required()
{
  return auth_cluster_required.is_supported_auth(CEPH_AUTH_CEPHX) || 
         auth_service_required.is_supported_auth(CEPH_AUTH_CEPHX) || 
         auth_cluster_required.is_supported_auth(CEPH_AUTH_GSS)   || 
         auth_service_required.is_supported_auth(CEPH_AUTH_GSS);
}

// 管理器命令的异步回调持有原请求和本次占用的字节额度。
struct C_MgrProxyCommand : public Context {
  Monitor *mon;
  MonOpRequestRef op;
  uint64_t size;
  // 输出缓冲区留在回调对象内，供管理器客户端完成前写入。
  bufferlist outbl;
  string outs;
  C_MgrProxyCommand(Monitor *mon, MonOpRequestRef op, uint64_t s)
    : mon(mon), op(op), size(s) { }
  // 管理器返回后在主锁内归还额度，再沿原请求回送结果。
  void finish(int r) {
    // 在主锁内与接收新命令的额度检查串行，避免并发覆盖在途字节数。
    std::lock_guard l(mon->lock);
    mon->mgr_proxy_bytes -= size;
    mon->reply_command(op, r, outs, outbl, 0);
  }
};

void Monitor::handle_tell_command(MonOpRequestRef op)
{
  ceph_assert(op->is_type_command());
  MCommand *m = static_cast<MCommand*>(op->get_req());
  if (m->fsid != monmap->fsid) {
    dout(0) << "handle_command on fsid " << m->fsid << " != " << monmap->fsid << dendl;
    return reply_tell_command(op, -EACCES, "wrong fsid");
  }
  MonSession *session = op->get_session();
  if (!session) {
    dout(5) << __func__ << " dropping stray message " << *m << dendl;
    return;
  }
  cmdmap_t cmdmap;
  if (stringstream ss; !cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    return reply_tell_command(op, -EINVAL, ss.str());
  }
  map<string,string> param_str_map;
  _generate_command_map(cmdmap, param_str_map);
  string prefix;
  if (!cmd_getval(cmdmap, "prefix", prefix)) {
    return reply_tell_command(op, -EINVAL, "no prefix");
  }
  if (auto cmd = _get_moncommand(prefix,
				 get_local_commands(quorum_mon_features));
      cmd) {
    if (cmd->is_obsolete() ||
	(cct->_conf->mon_debug_deprecated_as_obsolete &&
	 cmd->is_deprecated())) {
      return reply_tell_command(op, -ENOTSUP,
				"command is obsolete; "
				"please check usage and/or man page");
    }
  }
  // see if command is allowed
  if (!session->caps.is_capable(
      g_ceph_context,
      session->entity_name,
      "mon", prefix, param_str_map,
      true, true, true,
      session->get_peer_socket_addr())) {
    return reply_tell_command(op, -EACCES, "insufficient caps");
  }
  // pass it to asok
  cct->get_admin_socket()->queue_tell_command(m);
}

// 核对命令身份和版本兼容性，再交由目标服务决定读写与提案。
void Monitor::handle_command(MonOpRequestRef op)
{
  ceph_assert(op->is_type_command());
  auto m = op->get_req<MMonCommand>();
  // 集群标识不符直接拒绝，避免跨集群执行同名命令。
  if (m->fsid != monmap->fsid) {
    dout(0) << "handle_command on fsid " << m->fsid << " != " << monmap->fsid
	    << dendl;
    reply_command(op, -EPERM, "wrong fsid", 0);
    return;
  }

  MonSession *session = op->get_session();
  // 会话已消失时无法验证权限，也没有可靠的回复路径。
  if (!session) {
    dout(5) << __func__ << " dropping stray message " << *m << dendl;
    return;
  }

  // 没有命令内容时直接返回参数错误。
  if (m->cmd.empty()) {
    reply_command(op, -EINVAL, "no command specified", 0);
    return;
  }

  string prefix;
  vector<string> fullcmd;
  cmdmap_t cmdmap;
  stringstream ss, ds;
  bufferlist rdata;
  string rs;
  int r = -EINVAL;
  rs = "unrecognized command";

  // 解析失败时保留解析器原因，监视器之间的命令不走这里的错误回包。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    // ss has reason for failure
    r = -EINVAL;
    rs = ss.str();
    if (!m->get_source().is_mon())  // don't reply to mon->mon commands
      reply_command(op, r, rs, 0);
    return;
  }

  // check return value. If no prefix parameter provided,
  // return value will be false, then return error info.
  // 前缀缺失和显式空串分别报错，二者都不能进入描述匹配。
  if (!cmd_getval(cmdmap, "prefix", prefix)) {
    reply_command(op, -EINVAL, "command prefix not found", 0);
    return;
  }

  // check prefix is empty
  if (prefix.empty()) {
    reply_command(op, -EINVAL, "command prefix must not be empty", 0);
    return;
  }

  if (prefix == "get_command_descriptions") {
    bufferlist rdata;
    Formatter *f = Formatter::create("json");

    std::vector<MonCommand> commands = static_cast<MgrMonitor*>(
        paxos_service[PAXOS_MGR].get())->get_command_descs();

    for (auto& c : leader_mon_commands) {
      commands.push_back(c);
    }

    auto features = m->get_connection()->get_features();
    format_command_descriptions(commands, f, features, &rdata);
    delete f;
    reply_command(op, 0, "", rdata, 0);
    return;
  }

  dout(0) << "handle_command " << *m << dendl;

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  get_str_vec(prefix, fullcmd);

  // make sure fullcmd is not empty.
  // invalid prefix will cause empty vector fullcmd.
  // such as, prefix=";,,;"
  // 只含空白的前缀拆分后没有模块名，不能访问首个词。
  if (fullcmd.empty()) {
    reply_command(op, -EINVAL, "command requires a prefix to be valid", 0);
    return;
  }

  std::string_view module = fullcmd[0];

  // validate command is in leader map

  const MonCommand *leader_cmd;
  const auto& mgr_cmds = mgrmon()->get_command_descs();
  const MonCommand *mgr_cmd = nullptr;
  if (!mgr_cmds.empty()) {
    mgr_cmd = _get_moncommand(prefix, mgr_cmds);
  }
  // 以本届领导者公布的命令集为准，未命中再尝试管理器命令。
  leader_cmd = _get_moncommand(prefix, leader_mon_commands);
  if (!leader_cmd) {
    leader_cmd = mgr_cmd;
    if (!leader_cmd) {
      reply_command(op, -EINVAL, "command not known", 0);
      return;
    }
  }
  // validate command is in our map & matches, or forward if it is allowed
  // 本机语法按本届特性选择，混合版本时可能与领导者不同。
  const MonCommand *mon_cmd = _get_moncommand(
    prefix,
    get_local_commands(quorum_mon_features));
  if (!mon_cmd) {
    mon_cmd = mgr_cmd;
  }
  if (!is_leader()) {
    // 本机无法解释的命令只有在领导者允许转发时才交给它。
    if (!mon_cmd) {
      if (leader_cmd->is_noforward()) {
	reply_command(op, -EINVAL,
		      "command not locally supported and not allowed to forward",
		      0);
	return;
      }
      dout(10) << "Command not locally supported, forwarding request "
	       << m << dendl;
      forward_request_leader(op);
      return;
    // 两边都认识但描述不兼容时，也要避免按本机语义执行。
    } else if (!mon_cmd->is_compat(leader_cmd)) {
      if (mon_cmd->is_noforward()) {
	reply_command(op, -EINVAL,
		      "command not compatible with leader and not allowed to forward",
		      0);
	return;
      }
      dout(10) << "Command not compatible with leader, forwarding request "
	       << m << dendl;
      forward_request_leader(op);
      return;
    }
  }

  // 已废弃到不再支持的命令在进入服务前返回不支持错误。
  if (mon_cmd->is_obsolete() ||
      (cct->_conf->mon_debug_deprecated_as_obsolete
       && mon_cmd->is_deprecated())) {
    reply_command(op, -ENOTSUP,
                  "command is obsolete; please check usage and/or man page",
                  0);
    return;
  }

  // 接收端再次拒绝禁止转发的命令，防止代理绕过本地执行限制。
  if (session->proxy_con && mon_cmd->is_noforward()) {
    dout(10) << "Got forward for noforward command " << m << dendl;
    reply_command(op, -EINVAL, "forward for noforward command", rdata, 0);
    return;
  }

  /* what we perceive as being the service the command falls under */
  string service(mon_cmd->module);

  dout(25) << __func__ << " prefix='" << prefix
           << "' module='" << module
           << "' service='" << service << "'" << dendl;

  bool cmd_is_rw =
    (mon_cmd->requires_perm('w') || mon_cmd->requires_perm('x'));

  // validate user's permissions for requested command
  map<string,string> param_str_map;

  // Catch bad_cmd_get exception if _generate_command_map() throws it
  // 先展开权限匹配需要的参数，类型错误直接回复参数无效。
  try {
    _generate_command_map(cmdmap, param_str_map);
  } catch (const bad_cmd_get& e) {
    reply_command(op, -EINVAL, e.what(), 0);
    return;
  }

  // 通过命令描述确定权限要求，失败时不触碰服务的待提交状态。
  if (!_allowed_command(session, service, prefix, cmdmap,
                        param_str_map, mon_cmd)) {
    dout(1) << __func__ << " access denied" << dendl;
    if (prefix != "config set" && prefix != "config-key set")
      (cmd_is_rw ? audit_clog->info() : audit_clog->debug())
        << "from='" << session->name << " " << session->addrs << "' "
        << "entity='" << session->entity_name << "' "
        << "cmd=" << m->cmd << ":  access denied";
    reply_command(op, -EACCES, "access denied", 0);
    return;
  }

  if (prefix != "config set" && prefix != "config-key set")
    (cmd_is_rw ? audit_clog->info() : audit_clog->debug())
        << "from='" << session->name << " " << session->addrs << "' "
        << "entity='" << session->entity_name << "' "
        << "cmd=" << m->cmd << ": dispatch";

  // compat kludge for legacy clients trying to tell commands that are
  // new.  see bottom of MonCommands.h.  we need to handle both (1)
  // pre-octopus clients and (2) octopus clients with a mix of pre-octopus
  // and octopus mons.
  if ((!HAVE_FEATURE(m->get_connection()->get_features(), SERVER_OCTOPUS) ||
       monmap->min_mon_release < ceph_release_t::octopus) &&
      (prefix == "injectargs" ||
       prefix == "smart" ||
       prefix == "mon_status" ||
       prefix == "heap")) {
    if (m->get_connection()->get_messenger() == 0) {
      // Prior to octopus, monitors might forward these messages
      // around. that was broken at baseline, and if we try to process
      // this message now, it will assert out when we try to send a
      // message in reply from the asok/tell worker (see
      // AnonConnection).  Just reply with an error.
      dout(5) << __func__ << " failing forwarded command from a (presumably) "
	      << "pre-octopus peer" << dendl;
      reply_command(
	op, -EBUSY,
	"failing forwarded tell command in mixed-version mon cluster", 0);
      return;
    }
    dout(5) << __func__ << " passing command to tell/asok" << dendl;
    cct->get_admin_socket()->queue_tell_command(m);
    return;
  }

  // 管理器命令另走异步代理，按消息三段总字节数限制在途占用。
  if (mon_cmd->is_mgr()) {
    const auto& hdr = m->get_header();
    uint64_t size = hdr.front_len + hdr.middle_len + hdr.data_len;
    uint64_t max = g_conf().get_val<Option::size_t>("mon_client_bytes")
                 * g_conf().get_val<double>("mon_mgr_proxy_client_bytes_ratio");
    // 超出代理额度时返回可重试错误，本次不计入在途字节。
    if (mgr_proxy_bytes + size > max) {
      dout(10) << __func__ << " current mgr proxy bytes " << mgr_proxy_bytes
	       << " + " << size << " > max " << max << dendl;
      reply_command(op, -EAGAIN, "hit limit on proxied mgr commands", rdata, 0);
      return;
    }
    // 先记账再移交命令和数据，完成时由回调在主锁内扣回。
    mgr_proxy_bytes += size;
    dout(10) << __func__ << " proxying mgr command (+" << size
	     << " -> " << mgr_proxy_bytes << ")" << dendl;
    C_MgrProxyCommand *fin = new C_MgrProxyCommand(this, op, size);
    // 管理器写入回调持有的输出区，完成通知转到本机执行队列。
    mgr_client.start_command(std::move(m->cmd),
			     std::move(m->get_data()),
			     &fin->outbl,
			     &fin->outs,
			     new C_OnFinisher(fin, &finisher));
    return;
  }

  // 文件系统授权由认证服务接收，其余文件系统命令交给元数据服务。
  if ((module == "mds" || module == "fs")  &&
      prefix != "fs authorize") {
    mdsmon()->dispatch(op);
    return;
  }
  // 存储池默认值属于配置项，不能按首词直接路由到 OSDMap 服务。
  if (prefix == "osd pool default set" || prefix == "osd pool default get") {
    // the pool creation defaults are configuration options
    configmon()->dispatch(op);
    return;
  }
  // 涉及放置组映射的命令也由维护 OSDMap 的服务判定可读写性。
  if ((module == "osd" ||
       prefix == "pg map" ||
       prefix == "pg repeer") &&
      prefix != "osd last-stat-seq") {
    osdmon()->dispatch(op);
    return;
  }
  // 集群配置走配置服务，与后面的通用键值空间分开。
  if (module == "config") {
    configmon()->dispatch(op);
    return;
  }

  // 成员表相关命令交给 MonmapMonitor，本地检查类命令留在外层。
  if (module == "mon" &&
      /* Let the Monitor class handle the following commands:
       *  'mon scrub'
       */
      prefix != "mon scrub" &&
      prefix != "mon metadata" &&
      prefix != "mon versions" &&
      prefix != "mon count-metadata" &&
      prefix != "mon ok-to-stop" &&
      prefix != "mon ok-to-add-offline" &&
      prefix != "mon ok-to-rm") {
    // 成员表变更经服务准备并提交后，再由换表通知调整选举器。
    monmon()->dispatch(op);
    return;
  }
  if (module == "health" && prefix != "health") {
    healthmon()->dispatch(op);
    return;
  }
  // 文件系统授权最终修改的是认证库中的权限记录。
  if (module == "auth" || prefix == "fs authorize") {
    authmon()->dispatch(op);
    return;
  }
  if (module == "log") {
    logmon()->dispatch(op);
    return;
  }

  // 配置键查询可在预处理阶段回复，写请求由服务检查领导者身份和可写性。
  if (module == "config-key") {
    // 有待写入的变更时，KVMonitor 将原请求和下一服务版本号封装为 C_Command，排队等提交。
    kvmon()->dispatch(op);
    return;
  }

  if (module == "mgr") {
    mgrmon()->dispatch(op);
    return;
  }
  if (module == "nvme-gw"){
      nvmegwmon()->dispatch(op);
      return;
  }
  if (prefix == "fsid") {
    if (f) {
      f->open_object_section("fsid");
      f->dump_stream("fsid") << monmap->fsid;
      f->close_section();
      f->flush(rdata);
    } else {
      ds << monmap->fsid;
      rdata.append(ds);
    }
    reply_command(op, 0, "", rdata, 0);
    return;
  }

  if (prefix == "mon scrub") {
    wait_for_paxos_write();
    if (is_leader()) {
      int r = scrub_start();
      reply_command(op, r, "", rdata, 0);
    } else if (is_peon()) {
      forward_request_leader(op);
    } else {
      reply_command(op, -EAGAIN, "no quorum", rdata, 0);
    }
    return;
  }

  if (prefix == "time-sync-status") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    f->open_object_section("time_sync");
    if (!timecheck_skews.empty()) {
      f->open_object_section("time_skew_status");
      for (auto& i : timecheck_skews) {
	double skew = i.second;
	double latency = timecheck_latencies[i.first];
	string name = monmap->get_name(i.first);
	ostringstream tcss;
	health_status_t tcstatus = timecheck_status(tcss, skew, latency);
	f->open_object_section(name.c_str());
	f->dump_float("skew", skew);
	f->dump_float("latency", latency);
	f->dump_stream("health") << tcstatus;
	if (tcstatus != HEALTH_OK) {
	  f->dump_stream("details") << tcss.str();
	}
	f->close_section();
      }
      f->close_section();
    }
    f->open_object_section("timechecks");
    f->dump_unsigned("epoch", get_epoch());
    f->dump_int("round", timecheck_round);
    f->dump_stream("round_status") << ((timecheck_round%2) ?
				       "on-going" : "finished");
    f->close_section();
    f->close_section();
    f->flush(rdata);
    r = 0;
    rs = "";
  } else if (prefix == "status" ||
	     prefix == "health" ||
	     prefix == "df") {
    string detail;
    cmd_getval(cmdmap, "detail", detail);

    if (prefix == "status") {
      // get_cluster_status handles f == NULL
      get_cluster_status(ds, f.get(), session);

      if (f) {
        f->flush(ds);
        ds << '\n';
      }
      rdata.append(ds);
    } else if (prefix == "health") {
      string plain;
      healthmon()->get_health_status(detail == "detail", f.get(), f ? nullptr : &plain);
      if (f) {
	f->flush(ds);
	rdata.append(ds);
      } else {
	rdata.append(plain);
      }
    } else if (prefix == "df") {
      bool verbose = (detail == "detail");
      if (f)
        f->open_object_section("stats");

      mgrstatmon()->dump_cluster_stats(&ds, f.get(), verbose);
      if (!f) {
	ds << "\n \n";
      }
      mgrstatmon()->dump_pool_stats(osdmon()->osdmap, &ds, f.get(), verbose);

      if (f) {
        f->close_section();
        f->flush(ds);
        ds << '\n';
      }
    } else {
      ceph_abort_msg("We should never get here!");
      return;
    }
    rdata.append(ds);
    rs = "";
    r = 0;
  } else if (prefix == "report") {
    // some of the report data is only known by leader, e.g. osdmap_clean_epochs
    if (!is_leader() && !is_peon()) {
      dout(10) << " waiting for quorum" << dendl;
      waitfor_quorum.push_back(new C_RetryMessage(this, op));
      return;
    }
    if (!is_leader()) {
      forward_request_leader(op);
      return;
    }
    // this must be formatted, in its current form
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    f->open_object_section("report");
    f->dump_stream("cluster_fingerprint") << fingerprint;
    f->dump_string("version", ceph_version_to_str());
    f->dump_string("commit", git_version_to_str());
    f->dump_stream("timestamp") << ceph_clock_now();

    vector<string> tagsvec;
    cmd_getval(cmdmap, "tags", tagsvec);
    string tagstr = str_join(tagsvec, " ");
    if (!tagstr.empty())
      tagstr = tagstr.substr(0, tagstr.find_last_of(' '));
    f->dump_string("tag", tagstr);

    healthmon()->get_health_status(true, f.get(), nullptr);

    monmon()->dump_info(f.get());
    osdmon()->dump_info(f.get());
    mdsmon()->dump_info(f.get());
    authmon()->dump_info(f.get());
    mgrstatmon()->dump_info(f.get());
    logmon()->dump_info(f.get());

    paxos->dump_info(f.get());

    f->close_section();
    f->flush(rdata);

    ostringstream ss2;
    ss2 << "report " << rdata.crc32c(CEPH_MON_PORT_LEGACY);
    rs = ss2.str();
    r = 0;
  } else if (prefix == "osd last-stat-seq") {
    int64_t osd = 0;
    cmd_getval(cmdmap, "id", osd);
    uint64_t seq = mgrstatmon()->get_last_osd_stat_seq(osd);
    if (f) {
      f->dump_unsigned("seq", seq);
      f->flush(ds);
    } else {
      ds << seq;
      rdata.append(ds);
    }
    rs = "";
    r = 0;
  } else if (prefix == "node ls") {
    string node_type("all");
    cmd_getval(cmdmap, "type", node_type);
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    if (node_type == "all") {
      f->open_object_section("nodes");
      print_nodes(f.get(), ds);
      osdmon()->print_nodes(f.get());
      mdsmon()->print_nodes(f.get());
      mgrmon()->print_nodes(f.get());
      f->close_section();
    } else if (node_type == "mon") {
      print_nodes(f.get(), ds);
    } else if (node_type == "osd") {
      osdmon()->print_nodes(f.get());
    } else if (node_type == "mds") {
      mdsmon()->print_nodes(f.get());
    } else if (node_type == "mgr") {
      mgrmon()->print_nodes(f.get());
    }
    f->flush(ds);
    rdata.append(ds);
    rs = "";
    r = 0;
  } else if (prefix == "features") {
    if (!is_leader() && !is_peon()) {
      dout(10) << " waiting for quorum" << dendl;
      waitfor_quorum.push_back(new C_RetryMessage(this, op));
      return;
    }
    if (!is_leader()) {
      forward_request_leader(op);
      return;
    }
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    FeatureMap fm;
    get_combined_feature_map(&fm);
    f->dump_object("features", fm);
    f->flush(rdata);
    rs = "";
    r = 0;
  } else if (prefix == "mon metadata") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));

    string name;
    bool all = !cmd_getval(cmdmap, "id", name);
    if (!all) {
      // Dump a single mon's metadata
      int mon = monmap->get_rank(name);
      if (mon < 0) {
        rs = "requested mon not found";
        r = -ENOENT;
        goto out;
      }
      f->open_object_section("mon_metadata");
      r = get_mon_metadata(mon, f.get(), ds);
      f->close_section();
    } else {
      // Dump all mons' metadata
      r = 0;
      f->open_array_section("mon_metadata");
      for (unsigned int rank = 0; rank < monmap->size(); ++rank) {
        std::ostringstream get_err;
        f->open_object_section("mon");
        f->dump_string("name", monmap->get_name(rank));
        r = get_mon_metadata(rank, f.get(), get_err);
        f->close_section();
        if (r == -ENOENT || r == -EINVAL) {
          dout(1) << get_err.str() << dendl;
          // Drop error, list what metadata we do have
          r = 0;
        } else if (r != 0) {
          derr << "Unexpected error from get_mon_metadata: "
               << cpp_strerror(r) << dendl;
          ds << get_err.str();
          break;
        }
      }
      f->close_section();
    }

    f->flush(ds);
    rdata.append(ds);
    rs = "";
  } else if (prefix == "mon versions") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    count_metadata("ceph_version", f.get());
    f->flush(ds);
    rdata.append(ds);
    rs = "";
    r = 0;
  } else if (prefix == "mon count-metadata") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    string field;
    cmd_getval(cmdmap, "property", field);
    count_metadata(field, f.get());
    f->flush(ds);
    rdata.append(ds);
    rs = "";
    r = 0;
  } else if (prefix == "quorum_status") {
    // make sure our map is readable and up to date
    if (!is_leader() && !is_peon()) {
      dout(10) << " waiting for quorum" << dendl;
      waitfor_quorum.push_back(new C_RetryMessage(this, op));
      return;
    }
    _quorum_status(f.get(), ds);
    rdata.append(ds);
    rs = "";
    r = 0;
  } else if (prefix == "mon ok-to-stop") {
    vector<string> ids, invalid_ids;
    if (!cmd_getval(cmdmap, "ids", ids)) {
      r = -EINVAL;
      goto out;
    }
    set<string> wouldbe;
    for (auto rank : quorum) {
      wouldbe.insert(monmap->get_name(rank));
    }
    for (auto& n : ids) {
      if (monmap->contains(n)) {
	wouldbe.erase(n);
      } else {
        invalid_ids.push_back(n);
      }
    }
    if (!invalid_ids.empty()) {
      r = 0;
      rs = "invalid mon(s) specified: " + stringify(invalid_ids);
      goto out;
    }

    if (wouldbe.size() < monmap->min_quorum_size()) {
      r = -EBUSY;
      rs = "not enough monitors would be available (" + stringify(wouldbe) +
	") after stopping mons " + stringify(ids);
      goto out;
    }
    r = 0;
    rs = "quorum should be preserved (" + stringify(wouldbe) +
      ") after stopping " + stringify(ids);
  } else if (prefix == "mon ok-to-add-offline") {
    if (quorum.size() < monmap->min_quorum_size(monmap->size() + 1)) {
      rs = "adding a monitor may break quorum (until that monitor starts)";
      r = -EBUSY;
      goto out;
    }
    rs = "adding another mon that is not yet online will not break quorum";
    r = 0;
  } else if (prefix == "mon ok-to-rm") {
    string id;
    if (!cmd_getval(cmdmap, "id", id)) {
      r = -EINVAL;
      rs = "must specify a monitor id";
      goto out;
    }
    if (!monmap->contains(id)) {
      r = 0;
      rs = "mon." + id + " does not exist";
      goto out;
    }
    int rank = monmap->get_rank(id);
    if (quorum.count(rank) &&
	quorum.size() - 1 < monmap->min_quorum_size(monmap->size() - 1)) {
      r = -EBUSY;
      rs = "removing mon." + id + " would break quorum";
      goto out;
    }
    r = 0;
    rs = "safe to remove mon." + id;
  } else if (prefix == "version") {
    if (f) {
      f->open_object_section("version");
      f->dump_string("version", pretty_version_to_str());
      f->close_section();
      f->flush(ds);
    } else {
      ds << pretty_version_to_str();
    }
    rdata.append(ds);
    rs = "";
    r = 0;
  } else if (prefix == "versions") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    map<string,int> overall;
    f->open_object_section("version");
    map<string,int> mon, mgr, osd, mds;

    count_metadata("ceph_version", &mon);
    f->open_object_section("mon");
    for (auto& p : mon) {
      f->dump_int(p.first.c_str(), p.second);
      overall[p.first] += p.second;
    }
    f->close_section();

    mgrmon()->count_metadata("ceph_version", &mgr);
    if (!mgr.empty()) {
      f->open_object_section("mgr");
      for (auto& p : mgr) {
        f->dump_int(p.first.c_str(), p.second);
        overall[p.first] += p.second;
      }
      f->close_section();
    }

    osdmon()->count_metadata("ceph_version", &osd);
    if (!osd.empty()) {
      f->open_object_section("osd");
      for (auto& p : osd) {
        f->dump_int(p.first.c_str(), p.second);
        overall[p.first] += p.second;
      }
      f->close_section();
    }

    mdsmon()->count_metadata("ceph_version", &mds);
    if (!mds.empty()) {
      f->open_object_section("mds");
      for (auto& p : mds) {
        f->dump_int(p.first.c_str(), p.second);
        overall[p.first] += p.second;
      }
      f->close_section();
    }

    for (auto& p : mgrstatmon()->get_service_map().services) {
      auto &service = p.first;
      if (ServiceMap::is_normal_ceph_entity(service) || service == "nvmeof") {
        continue;
      }
      f->open_object_section(service.c_str());
      map<string,int> m;
      p.second.count_metadata("ceph_version", &m);
      for (auto& q : m) {
	f->dump_int(q.first.c_str(), q.second);
	overall[q.first] += q.second;
      }
      f->close_section();
    }

    f->open_object_section("overall");
    for (auto& p : overall) {
      f->dump_int(p.first.c_str(), p.second);
    }
    f->close_section();
    f->close_section();
    f->flush(rdata);
    rs = "";
    r = 0;
  }

 out:
  if (!m->get_source().is_mon())  // don't reply to mon->mon commands
    reply_command(op, r, rs, rdata, 0);
}

// 无附加数据的命令沿用相同的确认消息格式。
void Monitor::reply_command(MonOpRequestRef op, int rc, const string &rs, version_t version)
{
  bufferlist rdata;
  reply_command(op, rc, rs, rdata, version);
}

// 把服务结果和版本封装成命令应答，保留原客户端事务号。
void Monitor::reply_command(MonOpRequestRef op, int rc, const string &rs,
                            bufferlist& rdata, version_t version)
{
  auto m = op->get_req<MMonCommand>();
  ceph_assert(m->get_type() == MSG_MON_COMMAND);
  MMonCommandAck *reply = new MMonCommandAck(m->cmd, rc, rs, version);
  // 客户端事务号与监视器之间用于代理的序号分属两层。
  reply->set_tid(m->get_tid());
  reply->set_data(rdata);
  // 统一交给会话回程逻辑选择直接发送或经原监视器转送。
  send_reply(op, reply);
}

void Monitor::reply_tell_command(
  MonOpRequestRef op, int rc, const string &rs)
{
  MCommand *m = static_cast<MCommand*>(op->get_req());
  ceph_assert(m->get_type() == MSG_COMMAND);
  MCommandReply *reply = new MCommandReply(rc, rs);
  reply->set_tid(m->get_tid());
  m->get_connection()->send_message(reply);
}


// ------------------------
// request/reply routing
//
// a client/mds/osd will connect to a random monitor.  we need to forward any
// messages requiring state updates to the leader, and then route any replies
// back via the correct monitor and back to them.  (the monitor will not
// initiate any connections.)

// 跟随者保存原请求和回程信息，便于领导者换届后重发。
void Monitor::forward_request_leader(MonOpRequestRef op)
{
  op->mark_event(__func__);

  int mon = get_leader();
  MonSession *session = op->get_session();
  PaxosServiceMessage *req = op->get_req<PaxosServiceMessage>();
  
  // 其他监视器自身发来的请求不再代转，已有代理连接的请求也不转第二次。
  if (req->get_source().is_mon() && req->get_source_addrs() != messenger->get_myaddrs()) {
    dout(10) << "forward_request won't forward (non-local) mon request " << *req << dendl;
  } else if (session->proxy_con) {
    dout(10) << "forward_request won't double fwd request " << *req << dendl;
  // 只有仍存活的会话才能承担后续回程。
  } else if (!session->closed) {
    RoutedRequest *rr = new RoutedRequest;
    // 本机序号用于匹配路由回复，原连接特性决定客户端能解析的编码。
    rr->tid = ++routed_request_tid;
    rr->con = req->get_connection();
    rr->con_features = rr->con->get_features();
    // 留一份供本机重解码的完整消息，换届重发无需依赖已发出的对象。
    encode_message(req, CEPH_FEATURES_ALL, rr->request_bl);   // for my use only; use all features
    // 持有会话和操作引用，直到回包、会话清理或本机接管请求。
    rr->session = static_cast<MonSession *>(session->get());
    rr->op = op;
    // 同时按序号和会话建立索引，断连时可撤销该会话全部在途项。
    routed_requests[rr->tid] = rr;
    session->routed_request_tids.insert(rr->tid);
    
    dout(10) << "forward_request " << rr->tid << " request " << *req
	     << " features " << rr->con_features << dendl;

    // 连同原连接能力和权限转交，领导者据此重建代理会话。
    MForward *forward = new MForward(rr->tid,
                                     req,
				     rr->con_features,
				     rr->session->caps);
    forward->set_priority(req->get_priority());
    // 有认证处理器时传递已认证实体，本机监视器请求可直接标明实体类型。
    if (session->auth_handler) {
      forward->entity_name = session->entity_name;
    } else if (req->get_source().is_mon()) {
      forward->entity_name.set_type(CEPH_ENTITY_TYPE_MON);
    }
    // 投递只表示开始等待回程，不能在这里删除重发记录。
    send_mon_message(forward, mon);
    op->mark_forwarded();
    ceph_assert(op->get_req()->get_type() != 0);
  } else {
    dout(10) << "forward_request no session for request " << *req << dendl;
  }
}

// fake connection attached to forwarded messages
// 匿名连接只承载转发请求的客户端属性，没有可直接收发消息的信使。
struct AnonConnection : public Connection {
  // 保存原客户端套接字地址供权限规则匹配。
  entity_addr_t socket_addr;

  void send_keepalive() override {
    ceph_abort_msg("send_keepalive on anonymous connection");
  }
  void mark_down() override {
    // silently ignore
  }
  void shutdown() override {
    // silengtly ignore
  }
  void mark_disposable() override {
    // silengtly ignore
  }
  // 对外报告未连接，服务分派通过空信使识别这种代理对象。
  bool is_connected() override { return false; }
  entity_addr_t get_peer_socket_addr() const override {
    return socket_addr;
  }

protected:
  // 回包必须经代理会话返回，向匿名连接直接发送属于调用错误。
  int send_msg(MessageRef&& m) override {
    ceph_abort_msg("send_message on anonymous connection");
  }

private:
  FRIEND_MAKE_REF(AnonConnection);
  explicit AnonConnection(CephContext *cct, const entity_addr_t& sa)
    : Connection(cct, nullptr),
      socket_addr(sa) {}
};

//extract the original message and put it into the regular dispatch function
// 接收转发封装，恢复原请求的身份与回程后复用普通分派流程。
void Monitor::handle_forward(MonOpRequestRef op)
{
  auto m = op->get_req<MForward>();
  dout(10) << "received forwarded message from "
	   << ceph_entity_type_name(m->client_type)
	   << " " << m->client_addrs
	   << " via " << m->get_source_inst() << dendl;
  MonSession *session = op->get_session();
  ceph_assert(session);

  // 只有具备监视器执行权限的会话才可代传客户端身份。
  if (!session->is_capable("mon", MON_CAP_X)) {
    dout(0) << "forward from entity with insufficient caps! " 
	    << session->caps << dendl;
  } else {
    // see PaxosService::dispatch(); we rely on this being anon
    // (c->msgr == NULL)
    // 从外层消息取走内层请求，后续由分派路径接管。
    PaxosServiceMessage *req = m->claim_message();
    ceph_assert(req != NULL);

    // 临时连接承载客户端属性，实际可发送的监视器连接另存。
    auto c = ceph::make_ref<AnonConnection>(cct, m->client_socket_addr);
    MonSession *s = new MonSession(static_cast<Connection*>(c.get()));
    s->_ident(req->get_source(),
	      req->get_source_addrs());
    // 建立连接到会话的引用，使普通请求入口能找到代理身份。
    c->set_priv(RefCountedPtr{s, false});
    c->set_peer_addrs(m->client_addrs);
    c->set_peer_type(m->client_type);
    // 恢复原连接协商的特性，服务不能按监视器间连接能力处理客户端数据。
    c->set_features(m->con_features);

    // 认证结果来自转发方，服务授权仍受原客户端权限限制。
    s->authenticated = true;
    s->caps = m->client_caps;
    dout(10) << " caps are " << s->caps << dendl;
    s->entity_name = m->entity_name;
    dout(10) << " entity name '" << s->entity_name << "' type "
             << s->entity_name.get_type() << dendl;
    // 回程由转发连接和发送方分配的序号共同确定。
    s->proxy_con = m->get_connection();
    s->proxy_tid = m->tid;

    req->set_connection(c);

    // not super accurate, but better than nothing.
    // 用外层到达时间近似内层接收时间，供等待期限判断。
    req->set_recv_stamp(m->get_recv_stamp());

    /*
     * note which election epoch this is; we will drop the message if
     * there is a future election since our peers will resend routed
     * requests in that case.
     */
    // 标记接收时的选举轮次，服务重试时可丢弃已由原节点重发的旧副本。
    req->rx_election_epoch = get_epoch();

    dout(10) << " mesg " << req << " from " << m->get_source_addr() << dendl;
    // 当前分派已经持有主锁，直接进入不重复取锁的内部入口。
    _ms_dispatch(req);

    // break the session <-> con ref loop by removing the con->session
    // reference, which is no longer needed once the MonOpRequest is
    // set up.
    // 操作已取得会话引用，解除反向引用以免临时连接和会话互相持有。
    c->set_priv(NULL);
  }
}

// 根据原会话的存活状态和代理信息决定应答去向。
void Monitor::send_reply(MonOpRequestRef op, Message *reply)
{
  op->mark_event(__func__);

  MonSession *session = op->get_session();
  ceph_assert(session);
  Message *req = op->get_req();
  ConnectionRef con = op->get_connection();

  reply->set_cct(g_ceph_context);
  dout(2) << __func__ << " " << op << " " << reply << " " << *reply << dendl;

  // 请求已经没有连接时释放应答，无法再交给信使接管。
  if (!con) {
    dout(2) << "send_reply no connection, dropping reply " << *reply
	    << " to " << req << " " << *req << dendl;
    reply->put();
    op->mark_event("reply: no connection");
    return;
  }

  // 操作仍持有连接引用也可能遇到会话已拆除，必须另查实际回程。
  if (!session->con && !session->proxy_con) {
    dout(2) << "send_reply no connection, dropping reply " << *reply
	    << " to " << req << " " << *req << dendl;
    reply->put();
    op->mark_event("reply: no connection");
    return;
  }

  // 代理会话用外层序号封装结果，由接入节点查找真实客户端连接。
  if (session->proxy_con) {
    dout(15) << "send_reply routing reply to " << con->get_peer_addr()
	     << " via " << session->proxy_con->get_peer_addr()
	     << " for request " << *req << dendl;
    session->proxy_con->send_message(new MRoute(session->proxy_tid, reply));
    op->mark_event("reply: send routed request");
  } else {
    // 直连会话将应答所有权直接移交信使。
    session->con->send_message(reply);
    op->mark_event("reply: send");
  }
}

// 无客户端应答的操作也要通知代理节点撤掉重发记录。
void Monitor::no_reply(MonOpRequestRef op)
{
  MonSession *session = op->get_session();
  Message *req = op->get_req();

  if (session->proxy_con) {
    dout(10) << "no_reply to " << req->get_source_inst()
	     << " via " << session->proxy_con->get_peer_addr()
	     << " for request " << *req << dendl;
    // 空载荷路由消息只结束代理等待，不产生客户端回包。
    session->proxy_con->send_message(new MRoute(session->proxy_tid, NULL));
    op->mark_event("no_reply: send routed request");
  } else {
    dout(10) << "no_reply to " << req->get_source_inst()
             << " " << *req << dendl;
    op->mark_event("no_reply");
  }
}

// 接入节点用代理序号取回原连接，处理完结果后撤销双向索引。
void Monitor::handle_route(MonOpRequestRef op)
{
  auto m = op->get_req<MRoute>();
  MonSession *session = op->get_session();
  //check privileges
  // 未获监视器执行权限的来信不能结束其他客户端的待办请求。
  if (!session->is_capable("mon", MON_CAP_X)) {
    dout(0) << "MRoute received from entity without appropriate perms! "
	    << dendl;
    return;
  }
  if (m->msg)
    dout(10) << "handle_route tid " << m->session_mon_tid << " " << *m->msg
	     << dendl;
  else
    dout(10) << "handle_route tid " << m->session_mon_tid << " null" << dendl;
  
  // look it up
  // 零序号没有可匹配的本机路由记录。
  if (!m->session_mon_tid) {
    dout(10) << " not a routed request, ignoring" << dendl;
    return;
  }
  auto found = routed_requests.find(m->session_mon_tid);
  // 会话已清理或结果已处理时忽略迟到的回程。
  if (found == routed_requests.end()) {
    dout(10) << " don't have routed request tid " << m->session_mon_tid << dendl;
    return;
  }
  // 由局部智能指针接管记录，索引移除后自动释放持有的引用。
  std::unique_ptr<RoutedRequest> rr{found->second};
  // reset payload, in case encoding is dependent on target features
  if (m->msg) {
    // 清除既有编码，让客户端连接按自己的特性重新编码。
    m->msg->clear_payload();
    rr->con->send_message(m->msg);
    // 消息已移交客户端连接，外层路由对象不能再次释放它。
    m->msg = NULL;
  }
  // 若还指定了起始版本，由接入节点向原会话补发增量映射。
  if (m->send_osdmap_first) {
    dout(10) << " sending osdmaps from " << m->send_osdmap_first << dendl;
    osdmon()->send_incremental(m->send_osdmap_first, rr->session,
			       true, MonOpRequestRef());
  }
  ceph_assert(rr->tid == m->session_mon_tid && rr->session->routed_request_tids.count(m->session_mon_tid));
  // 同时撤销全局和会话索引，换届时不再重发已完成请求。
  routed_requests.erase(found);
  rr->session->routed_request_tids.erase(m->session_mon_tid);
}

// 入组后按新领导者位置恢复所有尚未收到路由结果的请求。
void Monitor::resend_routed_requests()
{
  dout(10) << "resend_routed_requests" << dendl;
  int mon = get_leader();
  list<Context*> retry;
  // 遍历期间只收集本地重试回调，避免重入分派修改正在遍历的表。
  for (map<uint64_t, RoutedRequest*>::iterator p = routed_requests.begin();
       p != routed_requests.end();
       ++p) {
    RoutedRequest *rr = p->second;

    // 本机当选时改为本地处理，先解除会话对旧代理序号的跟踪。
    if (mon == rank) {
      dout(10) << " requeue for self tid " << rr->tid << dendl;
      rr->op->mark_event("retry routed request");
      // 先让重试上下文持有原操作，再销毁代理记录以免请求提前释放。
      retry.push_back(new C_RetryMessage(this, rr->op));
      if (rr->session) {
        ceph_assert(rr->session->routed_request_tids.count(p->first));
        rr->session->routed_request_tids.erase(p->first);
      }
      delete rr;
    } else {
      // 仍是跟随者时从保存的完整编码恢复请求，沿用原代理序号。
      auto q = rr->request_bl.cbegin();
      PaxosServiceMessage *req =
	(PaxosServiceMessage *)decode_message(cct, 0, q);
      rr->op->mark_event("resend forwarded message to leader");
      dout(10) << " resend to mon." << mon << " tid " << rr->tid << " " << *req
	       << dendl;
      MForward *forward = new MForward(rr->tid,
				       req,
				       rr->con_features,
				       rr->session->caps);
      // 外层消息已经持有请求，释放本次解码得到的引用后仍能读取优先级。
      req->put();  // forward takes its own ref; drop ours.
      // 重发时从原连接补齐客户端属性，解码后的消息没有这些连接信息。
      forward->client_type = rr->con->get_peer_type();
      forward->client_addrs = rr->con->get_peer_addrs();
      forward->client_socket_addr = rr->con->get_peer_socket_addr();
      forward->set_priority(req->get_priority());
      send_mon_message(forward, mon);
    }
  }
  if (mon == rank) {
    // 清空已释放记录的索引之后才能执行本地重试回调。
    routed_requests.clear();
    finish_contexts(g_ceph_context, retry);
  }
}

// 移除会话时同步销毁它名下的代理请求，迟到回复将查不到序号。
void Monitor::remove_session(MonSession *s)
{
  dout(10) << "remove_session " << s << " " << s->name << " " << s->addrs
	   << " features 0x" << std::hex << s->con_features << std::dec << dendl;
  ceph_assert(s->con);
  ceph_assert(!s->closed);
  // 按会话反向索引逐个释放全局表中持有原请求的记录。
  for (set<uint64_t>::iterator p = s->routed_request_tids.begin();
       p != s->routed_request_tids.end();
       ++p) {
    ceph_assert(routed_requests.count(*p));
    RoutedRequest *rr = routed_requests[*p];
    dout(10) << " dropping routed request " << rr->tid << dendl;
    delete rr;
    routed_requests.erase(*p);
  }
  s->routed_request_tids.clear();
  // 先断开连接对会话的引用，再从会话表撤销登记。
  s->con->set_priv(nullptr);
  session_map.remove_session(s);
  logger->set(l_mon_num_sessions, session_map.get_size());
  logger->inc(l_mon_session_rm);
}

// 关闭时持会话表锁逐个移除，避免与信使接入路径同时改表。
void Monitor::remove_all_sessions()
{
  std::lock_guard l(session_map_lock);
  while (!session_map.sessions.empty()) {
    MonSession *s = session_map.sessions.front();
    remove_session(s);
    logger->inc(l_mon_session_rm);
  }
  if (logger)
    logger->set(l_mon_num_sessions, session_map.get_size());
}

// 每次发送时用当前成员表把目标席位转换为地址组。
void Monitor::send_mon_message(Message *m, int rank)
{
  messenger->send_to_mon(m, monmap->get_addrs(rank));
}

// 暂时无法服务客户端时，只短暂保留新近且仍连接的请求。
void Monitor::waitlist_or_zap_client(MonOpRequestRef op)
{
  /**
   * Wait list the new session until we're in the quorum, assuming it's
   * sufficiently new.
   * tick() will periodically send them back through so we can send
   * the client elsewhere if we don't think we're getting back in.
   *
   * But we allow a few sorts of messages:
   * 1) Monitors can talk to us at any time, of course.
   * 2) auth messages. It's unlikely to go through much faster, but
   * it's possible we've just lost our quorum status and we want to take...
   * 3) command messages. We want to accept these under all possible
   * circumstances.
   */
  Message *m = op->get_req();
  MonSession *s = op->get_session();
  ConnectionRef con = op->get_connection();
  // 用当前墙钟减去一个租期得到接收时间下限。
  utime_t too_old = ceph_clock_now();
  too_old -= g_ceph_context->_conf->mon_lease;
  // 严格晚于下限且连接仍在才排队，入组或下次周期回调时重新分派。
  if (m->get_recv_stamp() > too_old &&
      con->is_connected()) {
    dout(5) << "waitlisting message " << *m << dendl;
    // 短期队列保存原操作，回调直接进入 dispatch_op，不会重走收包建会话步骤。
    maybe_wait_for_quorum.push_back(new C_RetryMessage(this, op));
    op->mark_wait_for_quorum();
  } else {
    dout(5) << "discarding message " << *m << " and sending client elsewhere" << dendl;
    // 过旧或已断开的请求不再排队，让客户端重新选择接入节点。
    con->mark_down();
    // proxied sessions aren't registered and don't have a con; don't remove
    // those.
    // 代理会话不在普通会话表内，只有直连会话需要持锁摘除。
    if (!s->proxy_con) {
      std::lock_guard l(session_map_lock);
      remove_session(s);
    }
    op->mark_zap();
  }
}

// 在主锁保护下把来信关联到会话，普通收包与代理重入共用此入口。
void Monitor::_ms_dispatch(Message *m)
{
  // 关闭后尚未创建请求包装，直接释放来信引用。
  if (is_shutdown()) {
    m->put();
    return;
  }

  // 操作对象保留消息和会话，异步等待时可继续使用原请求。
  MonOpRequestRef op = op_tracker.create_request<MonOpRequest>(m);
  bool src_is_mon = op->is_src_mon();
  op->mark_event("mon:_ms_dispatch");
  MonSession *s = op->get_session();
  // 已关闭的会话不能因迟到消息重新进入分派。
  if (s && s->closed) {
    return;
  }

  if (src_is_mon && s) {
    ConnectionRef con = m->get_connection();
    // 真实监视器连接重新协商了特性时，旧会话缓存的能力已经失效。
    if (con->get_messenger() && con->get_features() != s->con_features) {
      // only update features if this is a non-anonymous connection
      dout(10) << __func__ << " feature change for " << m->get_source_inst()
               << " (was " << s->con_features
               << ", now " << con->get_features() << ")" << dendl;
      // connection features changed - recreate session.
      // 旧会话若指向另一条连接，先断开旧连接再重建会话。
      if (s->con && s->con != con) {
        dout(10) << __func__ << " connection for " << m->get_source_inst()
                 << " changed from session; mark down and replace" << dendl;
        s->con->mark_down();
      }
      // 只有仍挂在会话表中的对象才需要在表锁下移除。
      if (s->item.is_on_list()) {
        // forwarded messages' sessions are not in the sessions map and
        // exist only while the op is being handled.
        std::lock_guard l(session_map_lock);
        remove_session(s);
      }
      s = nullptr;
    }
  }

  if (!s) {
    // if the sender is not a monitor, make sure their first message for a
    // session is an MAuth.  If it is not, assume it's a stray message,
    // and considering that we are creating a new session it is safe to
    // assume that the sender hasn't authenticated yet, so we have no way
    // of assessing whether we should handle it or not.
    // 无会话的普通来源仅允许认证、取成员表或探活消息进入建会话流程。
    if (!src_is_mon && (m->get_type() != CEPH_MSG_AUTH &&
			m->get_type() != CEPH_MSG_MON_GET_MAP &&
			m->get_type() != CEPH_MSG_PING)) {
      dout(1) << __func__ << " dropping stray message " << *m
	      << " from " << m->get_source_inst() << dendl;
      return;
    }

    ConnectionRef con = m->get_connection();
    {
      // 在表锁内建立索引，与快速认证和连接重置路径互斥。
      std::lock_guard l(session_map_lock);
      s = session_map.new_session(m->get_source(),
				  m->get_source_addrs(),
				  con.get());
    }
    ceph_assert(s);
    // 将新会话同时关联到连接和当前操作，后者后续可能独立等待。
    con->set_priv(RefCountedPtr{s, false});
    dout(10) << __func__ << " new session " << s << " " << *s
	     << " features 0x" << std::hex
	     << s->con_features << std::dec << dendl;
    op->set_session(s);

    logger->set(l_mon_num_sessions, session_map.get_size());
    logger->inc(l_mon_session_add);

    // 监视器连接在信使层完成身份验证，这里补齐监视器会话权限。
    if (src_is_mon) {
      // give it monitor caps; the peer type has been authenticated
      dout(5) << __func__ << " setting monitor caps on this connection" << dendl;
      if (!s->caps.is_allow_all()) // but no need to repeatedly copy
        s->caps = mon_caps;
      s->authenticated = true;
    }
  } else {
    dout(20) << __func__ << " existing session " << s << " for " << s->name
	     << dendl;
  }

  ceph_assert(s);

  // 每次有效来信按配置的会话时长顺延到期时间。
  s->session_timeout = ceph_clock_now();
  s->session_timeout += g_conf()->mon_session_timeout;

  // 从认证处理器同步实体及全局编号状态，后面的权限检查使用这份记录。
  if (s->auth_handler) {
    s->entity_name = s->auth_handler->get_entity_name();
    s->global_id = s->auth_handler->get_global_id();
    s->global_id_status = s->auth_handler->get_global_id_status();
  }
  dout(20) << " entity_name " << s->entity_name
	   << " global_id " << s->global_id
	   << " (" << s->global_id_status
	   << ") caps " << s->caps.get_str() << dendl;

  // 跨站点策略可能已断开并移除会话，失败时不能再继续分派。
  if (!session_stretch_allowed(s, op)) {
    return;
  }
  // 同步时暂缓普通客户端，离组时还要暂缓未认证客户端，监视器和探活除外。
  if ((is_synchronizing() ||
       (!s->authenticated && !exited_quorum.is_zero())) &&
      !src_is_mon &&
      m->get_type() != CEPH_MSG_PING) {
    waitlist_or_zap_client(op);
  } else {
    dispatch_op(op);
  }
  return;
}

// 新请求和等待回调都从这里按消息类别进入对应协议。
void Monitor::dispatch_op(MonOpRequestRef op)
{
  op->mark_event("mon:dispatch_op");

  MonSession *s = op->get_session();
  ceph_assert(s);
  // 等待期间可能已断连，重试时必须再次检查会话是否关闭。
  if (s->closed) {
    dout(10) << " session closed, dropping " << op->get_req() << dendl;
    return;
  }

  /* we will consider the default type as being 'monitor' until proven wrong */
  op->set_type_monitor();
  /* deal with all messages that do not necessarily need caps */
  switch (op->get_req()->get_type()) {
    // auth
    // 认证本身要在普通认证门槛之前分派，编号和密钥更新也由认证服务协调。
    case MSG_MON_GLOBAL_ID:
    case MSG_MON_USED_PENDING_KEYS:
    case CEPH_MSG_AUTH:
      op->set_type_service();
      /* no need to check caps here */
      // 认证服务也受共识可读写条件约束，不能因分派较早就绕过版本检查。
      paxos_service[PAXOS_AUTH]->dispatch(op);
      return;

    case CEPH_MSG_PING:
      handle_ping(op);
      return;
    case MSG_COMMAND:
      op->set_type_command();
      handle_tell_command(op);
      return;
  }

  // 其余请求需要已有认证结果，单纯建立会话还不够。
  if (!op->get_session()->authenticated) {
    dout(5) << __func__ << " " << op->get_req()->get_source_inst()
            << " is not authenticated, dropping " << *(op->get_req())
            << dendl;
    return;
  }

  // global_id_status == NONE: all sessions for auth_none and krb,
  // mon <-> mon sessions (including proxied sessions) for cephx
  ceph_assert(s->global_id_status == global_id_status_t::NONE ||
              s->global_id_status == global_id_status_t::NEW_OK ||
              s->global_id_status == global_id_status_t::NEW_NOT_EXPOSED ||
              s->global_id_status == global_id_status_t::RECLAIM_OK ||
              s->global_id_status == global_id_status_t::RECLAIM_INSECURE);

  // let mon_getmap through for "ping" (which doesn't reconnect)
  // and "tell" (which reconnects but doesn't attempt to preserve
  // its global_id and stays in NEW_NOT_EXPOSED, retrying until
  // ->send_attempts reaches 0)
  // 按配置要求新客户端重连以检查编号回收能力，先允许它取得成员表。
  if (cct->_conf->auth_expose_insecure_global_id_reclaim &&
      s->global_id_status == global_id_status_t::NEW_NOT_EXPOSED &&
      op->get_req()->get_type() != CEPH_MSG_MON_GET_MAP) {
    dout(5) << __func__ << " " << op->get_req()->get_source_inst()
            << " may omit old_ticket on reconnects, discarding "
            << *op->get_req() << " and forcing reconnect" << dendl;
    ceph_assert(s->con && !s->proxy_con);
    s->con->mark_down();
    {
      // 断开后在表锁内清理会话，阻止该请求继续执行。
      std::lock_guard l(session_map_lock);
      remove_session(s);
    }
    op->mark_zap();
    return;
  }

  switch (op->get_req()->get_type()) {
    case CEPH_MSG_MON_GET_MAP:
      handle_mon_get_map(op);
      return;

    case MSG_GET_CONFIG:
      configmon()->handle_get_config(op);
      return;

    case CEPH_MSG_MON_SUBSCRIBE:
      /* FIXME: check what's being subscribed, filter accordingly */
      handle_subscribe(op);
      return;
  }

  /* well, maybe the op belongs to a service... */
  // 服务消息交给各自的 PaxosService 检查版本、可读性和写入角色。
  op->set_type_service();
  /* deal with all messages which caps should be checked somewhere else */
  switch (op->get_req()->get_type()) {

    // OSDs
    case CEPH_MSG_MON_GET_OSDMAP:
    case CEPH_MSG_POOLOP:
    case MSG_OSD_BEACON:
    case MSG_OSD_MARK_ME_DOWN:
    case MSG_OSD_MARK_ME_DEAD:
    case MSG_OSD_FULL:
    case MSG_OSD_FAILURE:
    case MSG_OSD_BOOT:
    case MSG_OSD_ALIVE:
    case MSG_OSD_PGTEMP:
    case MSG_OSD_PG_CREATED:
    case MSG_REMOVE_SNAPS:
    case MSG_MON_GET_PURGED_SNAPS:
    case MSG_OSD_PG_READY_TO_MERGE:
    case MSG_OSD_PG_STOP_MERGE:
    case MSG_OSD_PG_MIGRATED_POOL:
      // OSD 状态和放置组变化汇入同一映射服务，由它区分查询与更新。
      paxos_service[PAXOS_OSDMAP]->dispatch(op);
      return;

    // MDSs
    case MSG_MDS_BEACON:
    case MSG_MDS_OFFLOAD_TARGETS:
      paxos_service[PAXOS_MDSMAP]->dispatch(op);
      return;

    // Mgrs
    case MSG_MGR_BEACON:
      paxos_service[PAXOS_MGR]->dispatch(op);
      return;

    case MSG_MNVMEOF_GW_BEACON:
       paxos_service[PAXOS_NVMEGW]->dispatch(op);
       return;


    // MgrStat
    case MSG_MON_MGR_REPORT:
    case CEPH_MSG_STATFS:
    case MSG_GETPOOLSTATS:
      paxos_service[PAXOS_MGRSTAT]->dispatch(op);
      return;

      // log
    case MSG_LOG:
      paxos_service[PAXOS_LOG]->dispatch(op);
      return;

    // handle_command() does its own caps checking
    // 命令先解析模块和权限，不能直接把所有命令视为共识写入。
    case MSG_MON_COMMAND:
      op->set_type_command();
      handle_command(op);
      return;
  }

  /* nop, looks like it's not a service message; revert back to monitor */
  op->set_type_monitor();

  /* messages we, the Monitor class, need to deal with
   * but may be sent by clients. */

  // 后续版本查询和监视器内部消息至少需要监视器读权限。
  if (!op->get_session()->is_capable("mon", MON_CAP_R)) {
    dout(5) << __func__ << " " << op->get_req()->get_source_inst()
            << " not enough caps for " << *(op->get_req()) << " -- dropping"
            << dendl;
    return;
  }

  switch (op->get_req()->get_type()) {
    // misc
    case CEPH_MSG_MON_GET_VERSION:
      handle_get_version(op);
      return;
  }

  // 在开放内部协议分派前还要确认消息来源确实是监视器。
  if (!op->is_src_mon()) {
    dout(1) << __func__ << " unexpected monitor message from"
            << " non-monitor entity " << op->get_req()->get_source_inst()
            << " " << *(op->get_req()) << " -- dropping" << dendl;
    return;
  }

  /* messages that should only be sent by another monitor */
  switch (op->get_req()->get_type()) {

    case MSG_ROUTE:
      handle_route(op);
      return;

    case MSG_MON_PROBE:
      // 探测可在入组前交换成员表和日志范围。
      handle_probe(op);
      return;

    // Sync (i.e., the new slurp, but on steroids)
    case MSG_MON_SYNC:
      // 同步按凭据拉取数据块，独立于正常提案消息。
      handle_sync(op);
      return;
    case MSG_MON_SCRUB:
      handle_scrub(op);
      return;

    /* log acks are sent from a monitor we sent the MLog to, and are
       never sent by clients to us. */
    case MSG_LOGACK:
      log_client.handle_log_ack((MLogAck*)op->get_req());
      return;

    // monmap
    case MSG_MON_JOIN:
      op->set_type_service();
      // 入组申请要经过成员表服务的读写判断，收到申请本身不会增加席位。
      paxos_service[PAXOS_MONMAP]->dispatch(op);
      return;

    // paxos
    case MSG_MON_PAXOS:
      {
        op->set_type_paxos();
        auto pm = op->get_req<MMonPaxos>();
        // 推进共识还需监视器执行权限，不能仅凭来源类型接受。
        if (!op->get_session()->is_capable("mon", MON_CAP_X)) {
          //can't send these!
          return;
        }

        // 复制期间本地日志可能不完整，不能同时接收普通共识更新。
        if (state == STATE_SYNCHRONIZING) {
          // we are synchronizing. These messages would do us no
          // good, thus just drop them and ignore them.
          dout(10) << __func__ << " ignore paxos msg from "
            << pm->get_source_inst() << dendl;
          return;
        }

        // sanitize
        // 更高轮次说明本机错过选举，重新探测而不直接采纳来信中的值。
        if (pm->epoch > get_epoch()) {
          bootstrap();
          return;
        }
        // 排除较新轮次后，剩下不匹配的都是过期消息。
        if (pm->epoch != get_epoch()) {
          return;
        }

        // 同轮消息仍需角色已定，Paxos 会丢弃选举中的来信，跟随者还要求来源是本届领导者。
        paxos->dispatch(op);
      }
      return;

    // elector messages
    // 选举报文直接交给选举器判断轮次，不套用 Paxos 消息的同轮限制。
    case MSG_MON_ELECTION:
      op->set_type_election_or_ping();
      //check privileges here for simplicity
      // 选举报文与共识报文一样要求监视器执行权限。
      if (!op->get_session()->is_capable("mon", MON_CAP_X)) {
        dout(0) << "MMonElection received from entity without enough caps!"
          << op->get_session()->caps << dendl;
        return;;
      }
      // 探测或复制期间不处理投票，其余状态由选举器解释消息。
      if (!is_probing() && !is_synchronizing()) {
        elector.dispatch(op);
      }
      return;

    case MSG_MON_PING:
      op->set_type_election_or_ping();
      // 连通性探活另行分派，不经过上面投票消息的状态限制。
      elector.dispatch(op);
      return;

    case MSG_FORWARD:
      // 转发消息先重建代理会话，不能直接把外层身份交给服务。
      handle_forward(op);
      return;

    case MSG_TIMECHECK:
      dout(5) << __func__ << " ignoring " << op << dendl;
      return;
    case MSG_TIMECHECK2:
      handle_timecheck(op);
      return;

    case MSG_MON_HEALTH:
      dout(5) << __func__ << " dropping deprecated message: "
	      << *op->get_req() << dendl;
      break;
    case MSG_MON_HEALTH_CHECKS:
      op->set_type_service();
      paxos_service[PAXOS_HEALTH]->dispatch(op);
      return;
  }
  dout(1) << "dropping unexpected " << *(op->get_req()) << dendl;
  return;
}

void Monitor::handle_ping(MonOpRequestRef op)
{
  auto m = op->get_req<MPing>();
  dout(10) << __func__ << " " << *m << dendl;
  MPing *reply = new MPing;
  bufferlist payload;
  boost::scoped_ptr<Formatter> f(new JSONFormatter(true));
  f->open_object_section("pong");

  healthmon()->get_health_status(false, f.get(), nullptr);
  get_mon_status(f.get());

  f->close_section();
  stringstream ss;
  f->flush(ss);
  ::encode(ss.str(), payload);
  reply->set_payload(payload);
  dout(10) << __func__ << " reply payload len " << reply->get_payload().length() << dendl;
  m->get_connection()->send_message(reply);
}

void Monitor::timecheck_start()
{
  dout(10) << __func__ << dendl;
  timecheck_cleanup();
  if (get_quorum_mon_features().contains_all(
	ceph::features::mon::FEATURE_NAUTILUS)) {
    timecheck_start_round();
  }
}

void Monitor::timecheck_finish()
{
  dout(10) << __func__ << dendl;
  timecheck_cleanup();
}

void Monitor::timecheck_start_round()
{
  dout(10) << __func__ << " curr " << timecheck_round << dendl;
  ceph_assert(is_leader());

  if (monmap->size() == 1) {
    ceph_abort_msg("We are alone; this shouldn't have been scheduled!");
    return;
  }

  if (timecheck_round % 2) {
    dout(10) << __func__ << " there's a timecheck going on" << dendl;
    utime_t curr_time = ceph_clock_now();
    double max = g_conf()->mon_timecheck_interval*3;
    if (curr_time - timecheck_round_start < max) {
      dout(10) << __func__ << " keep current round going" << dendl;
      goto out;
    } else {
      dout(10) << __func__
               << " finish current timecheck and start new" << dendl;
      timecheck_cancel_round();
    }
  }

  ceph_assert(timecheck_round % 2 == 0);
  timecheck_acks = 0;
  timecheck_round ++;
  timecheck_round_start = ceph_clock_now();
  dout(10) << __func__ << " new " << timecheck_round << dendl;

  timecheck();
out:
  dout(10) << __func__ << " setting up next event" << dendl;
  timecheck_reset_event();
}

void Monitor::timecheck_finish_round(bool success)
{
  dout(10) << __func__ << " curr " << timecheck_round << dendl;
  ceph_assert(timecheck_round % 2);
  timecheck_round ++;
  timecheck_round_start = utime_t();

  if (success) {
    ceph_assert(timecheck_waiting.empty());
    ceph_assert(timecheck_acks == quorum.size());
    timecheck_report();
    timecheck_check_skews();
    return;
  }

  dout(10) << __func__ << " " << timecheck_waiting.size()
           << " peers still waiting:";
  for (auto& p : timecheck_waiting) {
    *_dout << " mon." << p.first;
  }
  *_dout << dendl;
  timecheck_waiting.clear();

  dout(10) << __func__ << " finished to " << timecheck_round << dendl;
}

void Monitor::timecheck_cancel_round()
{
  timecheck_finish_round(false);
}

void Monitor::timecheck_cleanup()
{
  timecheck_round = 0;
  timecheck_acks = 0;
  timecheck_round_start = utime_t();

  if (timecheck_event) {
    timer.cancel_event(timecheck_event);
    timecheck_event = NULL;
  }
  timecheck_waiting.clear();
  timecheck_skews.clear();
  timecheck_latencies.clear();

  timecheck_rounds_since_clean = 0;
}

void Monitor::timecheck_reset_event()
{
  if (timecheck_event) {
    timer.cancel_event(timecheck_event);
    timecheck_event = NULL;
  }

  double delay =
    cct->_conf->mon_timecheck_skew_interval * timecheck_rounds_since_clean;

  if (delay <= 0 || delay > cct->_conf->mon_timecheck_interval) {
    delay = cct->_conf->mon_timecheck_interval;
  }

  dout(10) << __func__ << " delay " << delay
           << " rounds_since_clean " << timecheck_rounds_since_clean
           << dendl;

  timecheck_event = timer.add_event_after(
    delay,
    new C_MonContext{this, [this](int) {
	timecheck_start_round();
      }});
}

void Monitor::timecheck_check_skews()
{
  dout(10) << __func__ << dendl;
  ceph_assert(is_leader());
  ceph_assert((timecheck_round % 2) == 0);
  if (monmap->size() == 1) {
    ceph_abort_msg("We are alone; we shouldn't have gotten here!");
    return;
  }
  ceph_assert(timecheck_latencies.size() == timecheck_skews.size());

  bool found_skew = false;
  for (auto& p : timecheck_skews) {
    double abs_skew;
    if (timecheck_has_skew(p.second, &abs_skew)) {
      dout(10) << __func__
               << " " << p.first << " skew " << abs_skew << dendl;
      found_skew = true;
    }
  }

  if (found_skew) {
    ++timecheck_rounds_since_clean;
    timecheck_reset_event();
  } else if (timecheck_rounds_since_clean > 0) {
    dout(1) << __func__
      << " no clock skews found after " << timecheck_rounds_since_clean
      << " rounds" << dendl;
    // make sure the skews are really gone and not just a transient success
    // this will run just once if not in the presence of skews again.
    timecheck_rounds_since_clean = 1;
    timecheck_reset_event();
    timecheck_rounds_since_clean = 0;
  }

}

void Monitor::timecheck_report()
{
  dout(10) << __func__ << dendl;
  ceph_assert(is_leader());
  ceph_assert((timecheck_round % 2) == 0);
  if (monmap->size() == 1) {
    ceph_abort_msg("We are alone; we shouldn't have gotten here!");
    return;
  }

  ceph_assert(timecheck_latencies.size() == timecheck_skews.size());
  bool do_output = true; // only output report once
  for (set<int>::iterator q = quorum.begin(); q != quorum.end(); ++q) {
    if (monmap->get_name(*q) == name)
      continue;

    MTimeCheck2 *m = new MTimeCheck2(MTimeCheck2::OP_REPORT);
    m->epoch = get_epoch();
    m->round = timecheck_round;

    for (auto& it : timecheck_skews) {
      double skew = it.second;
      double latency = timecheck_latencies[it.first];

      m->skews[it.first] = skew;
      m->latencies[it.first] = latency;

      if (do_output) {
        dout(25) << __func__ << " mon." << it.first
                 << " latency " << latency
                 << " skew " << skew << dendl;
      }
    }
    do_output = false;
    dout(10) << __func__ << " send report to mon." << *q << dendl;
    send_mon_message(m, *q);
  }
}

void Monitor::timecheck()
{
  dout(10) << __func__ << dendl;
  ceph_assert(is_leader());
  if (monmap->size() == 1) {
    ceph_abort_msg("We are alone; we shouldn't have gotten here!");
    return;
  }
  ceph_assert(timecheck_round % 2 != 0);

  timecheck_acks = 1; // we ack ourselves

  dout(10) << __func__ << " start timecheck epoch " << get_epoch()
           << " round " << timecheck_round << dendl;

  // we are at the eye of the storm; the point of reference
  timecheck_skews[rank] = 0.0;
  timecheck_latencies[rank] = 0.0;

  for (set<int>::iterator it = quorum.begin(); it != quorum.end(); ++it) {
    if (monmap->get_name(*it) == name)
      continue;

    utime_t curr_time = ceph_clock_now();
    timecheck_waiting[*it] = curr_time;
    MTimeCheck2 *m = new MTimeCheck2(MTimeCheck2::OP_PING);
    m->epoch = get_epoch();
    m->round = timecheck_round;
    dout(10) << __func__ << " send " << *m << " to mon." << *it << dendl;
    send_mon_message(m, *it);
  }
}

health_status_t Monitor::timecheck_status(ostringstream &ss,
                                          const double skew_bound,
                                          const double latency)
{
  health_status_t status = HEALTH_OK;
  ceph_assert(latency >= 0);

  double abs_skew;
  if (timecheck_has_skew(skew_bound, &abs_skew)) {
    status = HEALTH_WARN;
    ss << "clock skew " << abs_skew << "s"
       << " > max " << g_conf()->mon_clock_drift_allowed << "s";
  }

  return status;
}

void Monitor::handle_timecheck_leader(MonOpRequestRef op)
{
  auto m = op->get_req<MTimeCheck2>();
  dout(10) << __func__ << " " << *m << dendl;
  /* handles PONG's */
  ceph_assert(m->op == MTimeCheck2::OP_PONG);

  int other = m->get_source().num();
  if (m->epoch < get_epoch()) {
    dout(1) << __func__ << " got old timecheck epoch " << m->epoch
            << " from " << other
            << " curr " << get_epoch()
            << " -- severely lagged? discard" << dendl;
    return;
  }
  ceph_assert(m->epoch == get_epoch());

  if (m->round < timecheck_round) {
    dout(1) << __func__ << " got old round " << m->round
            << " from " << other
            << " curr " << timecheck_round << " -- discard" << dendl;
    return;
  }

  utime_t curr_time = ceph_clock_now();

  ceph_assert(timecheck_waiting.count(other) > 0);
  utime_t timecheck_sent = timecheck_waiting[other];
  timecheck_waiting.erase(other);
  if (curr_time < timecheck_sent) {
    // our clock was readjusted -- drop everything until it all makes sense.
    dout(1) << __func__ << " our clock was readjusted --"
            << " bump round and drop current check"
            << dendl;
    timecheck_cancel_round();
    return;
  }

  /* update peer latencies */
  double latency = (double)(curr_time - timecheck_sent);

  if (timecheck_latencies.count(other) == 0)
    timecheck_latencies[other] = latency;
  else {
    double avg_latency = ((timecheck_latencies[other]*0.8)+(latency*0.2));
    timecheck_latencies[other] = avg_latency;
  }

  /*
   * update skews
   *
   * some nasty thing goes on if we were to do 'a - b' between two utime_t,
   * and 'a' happens to be lower than 'b'; so we use double instead.
   *
   * latency is always expected to be >= 0.
   *
   * delta, the difference between theirs timestamp and ours, may either be
   * lower or higher than 0; will hardly ever be 0.
   *
   * The absolute skew is the absolute delta minus the latency, which is
   * taken as a whole instead of an rtt given that there is some queueing
   * and dispatch times involved and it's hard to assess how long exactly
   * it took for the message to travel to the other side and be handled. So
   * we call it a bounded skew, the worst case scenario.
   *
   * Now, to math!
   *
   * Given that the latency is always positive, we can establish that the
   * bounded skew will be:
   *
   *  1. positive if the absolute delta is higher than the latency and
   *     delta is positive
   *  2. negative if the absolute delta is higher than the latency and
   *     delta is negative.
   *  3. zero if the absolute delta is lower than the latency.
   *
   * On 3. we make a judgement call and treat the skew as non-existent.
   * This is because that, if the absolute delta is lower than the
   * latency, then the apparently existing skew is nothing more than a
   * side-effect of the high latency at work.
   *
   * This may not be entirely true though, as a severely skewed clock
   * may be masked by an even higher latency, but with high latencies
   * we probably have worse issues to deal with than just skewed clocks.
   */
  ceph_assert(latency >= 0);

  double delta = ((double) m->timestamp) - ((double) curr_time);
  double abs_delta = (delta > 0 ? delta : -delta);
  double skew_bound = abs_delta - latency;
  if (skew_bound < 0)
    skew_bound = 0;
  else if (delta < 0)
    skew_bound = -skew_bound;

  ostringstream ss;
  health_status_t status = timecheck_status(ss, skew_bound, latency);
  if (status != HEALTH_OK) {
    clog->health(status) << other << " " << ss.str();
  }

  dout(10) << __func__ << " from " << other << " ts " << m->timestamp
	   << " delta " << delta << " skew_bound " << skew_bound
	   << " latency " << latency << dendl;

  timecheck_skews[other] = skew_bound;

  timecheck_acks++;
  if (timecheck_acks == quorum.size()) {
    dout(10) << __func__ << " got pongs from everybody ("
             << timecheck_acks << " total)" << dendl;
    ceph_assert(timecheck_skews.size() == timecheck_acks);
    ceph_assert(timecheck_waiting.empty());
    // everyone has acked, so bump the round to finish it.
    timecheck_finish_round();
  }
}

void Monitor::handle_timecheck_peon(MonOpRequestRef op)
{
  auto m = op->get_req<MTimeCheck2>();
  dout(10) << __func__ << " " << *m << dendl;

  ceph_assert(is_peon());
  ceph_assert(m->op == MTimeCheck2::OP_PING || m->op == MTimeCheck2::OP_REPORT);

  if (m->epoch != get_epoch()) {
    dout(1) << __func__ << " got wrong epoch "
            << "(ours " << get_epoch()
            << " theirs: " << m->epoch << ") -- discarding" << dendl;
    return;
  }

  if (m->round < timecheck_round) {
    dout(1) << __func__ << " got old round " << m->round
            << " current " << timecheck_round
            << " (epoch " << get_epoch() << ") -- discarding" << dendl;
    return;
  }

  timecheck_round = m->round;

  if (m->op == MTimeCheck2::OP_REPORT) {
    ceph_assert((timecheck_round % 2) == 0);
    timecheck_latencies.swap(m->latencies);
    timecheck_skews.swap(m->skews);
    return;
  }

  ceph_assert((timecheck_round % 2) != 0);
  MTimeCheck2 *reply = new MTimeCheck2(MTimeCheck2::OP_PONG);
  utime_t curr_time = ceph_clock_now();
  reply->timestamp = curr_time;
  reply->epoch = m->epoch;
  reply->round = m->round;
  dout(10) << __func__ << " send " << *m
           << " to " << m->get_source_inst() << dendl;
  m->get_connection()->send_message(reply);
}

void Monitor::handle_timecheck(MonOpRequestRef op)
{
  auto m = op->get_req<MTimeCheck2>();
  dout(10) << __func__ << " " << *m << dendl;

  if (is_leader()) {
    if (m->op != MTimeCheck2::OP_PONG) {
      dout(1) << __func__ << " drop unexpected msg (not pong)" << dendl;
    } else {
      handle_timecheck_leader(op);
    }
  } else if (is_peon()) {
    if (m->op != MTimeCheck2::OP_PING && m->op != MTimeCheck2::OP_REPORT) {
      dout(1) << __func__ << " drop unexpected msg (not ping or report)" << dendl;
    } else {
      handle_timecheck_peon(op);
    }
  } else {
    dout(1) << __func__ << " drop unexpected msg" << dendl;
  }
}

// 逐项登记客户端订阅，并让对应服务检查是否已有可发送的版本。
void Monitor::handle_subscribe(MonOpRequestRef op)
{
  auto m = op->get_req<MMonSubscribe>();
  dout(10) << "handle_subscribe " << *m << dendl;
  
  bool reply = false;

  MonSession *s = op->get_session();
  ceph_assert(s);

  if (m->hostname.size()) {
    s->remote_host = m->hostname;
  }

  // 每项独立鉴权，拒绝其中一项不影响同一消息中的其他订阅。
  for (map<string,ceph_mon_subscribe_item>::iterator p = m->what.begin();
       p != m->what.end();
       ++p) {
    // 成员表和配置在这里无需额外模块权限，其他映射按所属服务检查。
    if (p->first == "monmap" || p->first == "config") {
      // these require no caps
    } else if (p->first.starts_with("mdsmap") || p->first.starts_with("fsmap")) {
      if (!s->is_capable("mds", MON_CAP_R)) {
        dout(5) << __func__ << " " << op->get_req()->get_source_inst()
                << " not enough caps for " << p->first << " -- dropping"
                << dendl;
        continue;
      }
    } else if (p->first == "osdmap") {
      if (!s->is_capable("osd", MON_CAP_R)) {
        dout(5) << __func__ << " " << op->get_req()->get_source_inst()
                << " not enough caps for " << p->first << " -- dropping"
                << dendl;
        continue;
      }
    // 订阅创建放置组的指令需要写权限，普通映射读取权限不够。
    } else if (p->first == "osd_pg_creates") {
      if (!s->is_capable("osd", MON_CAP_W)) {
        dout(5) << __func__ << " " << op->get_req()->get_source_inst()
                << " not enough caps for " << p->first << " -- dropping"
                << dendl;
        continue;
      }
    // 键值前缀订阅单独检查配置键读取权限。
    } else if (p->first.starts_with("kv:")) {
      if (!s->is_capable("config-key", MON_CAP_R)) {
        dout(5) << __func__ << " " << op->get_req()->get_source_inst()
                << " not enough caps for " << p->first << " -- dropping"
                << dendl;
        continue;
      }
    } else if (!s->is_capable("mon", MON_CAP_R)) {
      dout(5) << __func__ << " " << op->get_req()->get_source_inst()
	      << " not enough caps for " << *(op->get_req()) << " -- dropping"
	      << dendl;
      continue;
    }

    // if there are any non-onetime subscriptions, we need to reply to start the resubscribe timer
    // 只要有一项需要持续订阅，就要考虑向旧客户端回复续订期限。
    if ((p->second.flags & CEPH_SUBSCRIBE_ONETIME) == 0)
      reply = true;

    // remove conflicting subscribes
    // 日志订阅切换类别时先清除同一会话中的其他日志类别。
    if (logmon()->sub_name_to_id(p->first) >= 0) {
      for (map<string, Subscription*>::iterator it = s->sub_map.begin();
	   it != s->sub_map.end(); ) {
	if (it->first != p->first && logmon()->sub_name_to_id(it->first) >= 0) {
	  // 在会话表锁内移除旧订阅，先推进迭代器再删除当前项。
	  std::lock_guard l(session_map_lock);
	  session_map.remove_sub((it++)->second);
	} else {
	  ++it;
	}
      }
    }

    {
      // 在表锁内登记起始版本、一次性标记和增量映射能力。
      std::lock_guard l(session_map_lock);
      session_map.add_update_sub(s, p->first, p->second.start,
				 p->second.flags & CEPH_SUBSCRIBE_ONETIME,
				 m->get_connection()->has_feature(CEPH_FEATURE_INCSUBOSDMAP));
    }

    // 释放表锁后调用各服务检查订阅，当前版本若已满足就能立即推送。
    if (p->first.starts_with("mdsmap") || p->first.starts_with("fsmap")) {
      dout(10) << __func__ << ": MDS sub '" << p->first << "'" << dendl;
      Subscription *sub = s->sub_map[p->first];
      ceph_assert(sub != nullptr);
      mdsmon()->check_sub(sub);
    } else if (p->first == "osdmap") {
      // 请求回退到更早版本时清空已发送进度，避免跳过客户端需要的映射。
      if (s->osd_epoch > p->second.start) {
        // client needs earlier osdmaps on purpose, so reset the sent epoch
        s->osd_epoch = 0;
      }
      osdmon()->check_osdmap_sub(s->sub_map["osdmap"]);
    } else if (p->first == "osd_pg_creates") {
      osdmon()->check_pg_creates_sub(s->sub_map["osd_pg_creates"]);
    } else if (p->first == "monmap") {
      // 成员表订阅由 MonmapMonitor 对照已知版本决定是否发送。
      monmon()->check_sub(s->sub_map[p->first]);
    } else if (logmon()->sub_name_to_id(p->first) >= 0) {
      logmon()->check_sub(s->sub_map[p->first]);
    } else if (p->first == "mgrmap" || p->first == "mgrdigest") {
      mgrmon()->check_sub(s->sub_map[p->first]);
    } else if (p->first == "servicemap") {
      mgrstatmon()->check_sub(s->sub_map[p->first]);
    } else if (p->first == "config") {
      configmon()->check_sub(s);
    } else if (p->first.starts_with("kv:")) {
      kvmon()->check_sub(s->sub_map[p->first]);
    }
    else if (p->first == "NVMeofGw") {
        nvmegwmon()->check_sub(s->sub_map[p->first]);
    }
  }

  if (reply) {
    // we only need to reply if the client is old enough to think it
    // has to send renewals.
    ConnectionRef con = m->get_connection();
    // 支持有状态订阅的连接不需要这种定期续订确认。
    if (!con->has_feature(CEPH_FEATURE_MON_STATEFUL_SUB))
      m->get_connection()->send_message(new MMonSubscribeAck(
	monmap->get_fsid(), (int)g_conf()->mon_subscribe_interval));
  }

}

// 版本查询先等入组，再等目标服务可读，最后返回该服务的版本区间。
void Monitor::handle_get_version(MonOpRequestRef op)
{
  auto m = op->get_req<MMonGetVersion>();
  dout(10) << "handle_get_version " << *m << dendl;
  PaxosService *svc = NULL;

  MonSession *s = op->get_session();
  ceph_assert(s);

  // 角色未定时挂到确定等待入组的队列，选举结束后重试原请求。
  if (!is_leader() && !is_peon()) {
    dout(10) << " waiting for quorum" << dendl;
    waitfor_quorum.push_back(new C_RetryMessage(this, op));
    goto out;
  }

  // 两种文件系统映射共用元数据服务的版本，其他映射各有自己的进度。
  if (m->what == "mdsmap") {
    svc = mdsmon();
  } else if (m->what == "fsmap") {
    svc = mdsmon();
  } else if (m->what == "osdmap") {
    svc = osdmon();
  } else if (m->what == "monmap") {
    // 查询成员表时取成员表服务的提交版本，独立于当前选举轮次。
    svc = monmon();
  } else {
    derr << "invalid map type " << m->what << dendl;
  }

  // 未知映射没有目标服务，此处不会构造版本回复。
  if (svc) {
    // 服务正在提案或尚无提交时等服务提案结束，否则等共享 Paxos 可读后重查。
    if (!svc->is_readable()) {
      svc->wait_for_readable(op, new C_RetryMessage(this, op));
      goto out;
    }

    MMonGetVersionReply *reply = new MMonGetVersionReply();
    reply->handle = m->handle;
    // 回复的是服务已提交的最新和最早保留版本，不能用共享日志序号代替。
    reply->version = svc->get_last_committed();
    reply->oldest_version = svc->get_first_committed();
    reply->set_tid(m->get_tid());

    m->get_connection()->send_message(reply);
  }
 out:
  return;
}

// 客户端连接重置时拆除会话，监视器间连接留给其他路径处理。
bool Monitor::ms_handle_reset(Connection *con)
{
  dout(10) << "ms_handle_reset " << con << " " << con->get_peer_addr() << dendl;

  // ignore lossless monitor sessions
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON)
    return false;

  // 先保留私有对象引用，解除连接绑定后仍可安全检查会话。
  auto priv = con->get_priv();
  auto s = static_cast<MonSession*>(priv.get());
  if (!s)
    return false;

  // break any con <-> session ref cycle
  s->con->set_priv(nullptr);

  // 关闭阶段由统一清理流程回收会话，无需再次摘表。
  if (is_shutdown())
    return false;

  // 取得主锁后复查会话是否仍挂在表中，期间周期清理可能已先移除它。
  std::lock_guard l(lock);

  dout(10) << "reset/close on session " << s->name << " " << s->addrs << dendl;
  if (!s->closed && s->item.is_on_list()) {
    // 按主锁再会话表锁的顺序清除会话和代理索引。
    std::lock_guard l(session_map_lock);
    remove_session(s);
  }
  return true;
}

bool Monitor::ms_handle_refused(Connection *con)
{
  // just log for now...
  dout(10) << "ms_handle_refused " << con << " " << con->get_peer_addr() << dendl;
  return false;
}

// -----

// 按目标连接协商的能力编码当前成员表。
void Monitor::send_latest_monmap(Connection *con)
{
  bufferlist bl;
  monmap->encode(bl, con->get_features());
  con->send_message(new MMonMap(bl));
}

// 直接取表请求沿原连接回复，不需要建立持续订阅。
void Monitor::handle_mon_get_map(MonOpRequestRef op)
{
  auto m = op->get_req<MMonGetMap>();
  dout(10) << "handle_mon_get_map" << dendl;
  send_latest_monmap(m->get_connection().get());
}

// 从已提交事务写入的键恢复上次汇总的监视器元数据。
int Monitor::load_metadata()
{
  bufferlist bl;
  // 这个键由领导者在胜选后的待提交事务中准备。
  int r = store->get(MONITOR_STORE_PREFIX, "last_metadata", bl);
  // 读取失败直接返回错误，保留现有内存记录。
  if (r)
    return r;
  auto it = bl.cbegin();
  ::decode(mon_metadata, it);

  // 以解码结果重置待更新副本，下一轮选举可据此补齐信息。
  pending_metadata = mon_metadata;
  return 0;
}

int Monitor::get_mon_metadata(int mon, Formatter *f, ostream& err)
{
  ceph_assert(f);
  if (!mon_metadata.count(mon)) {
    err << "mon." << mon << " not found";
    return -EINVAL;
  }
  const Metadata& m = mon_metadata[mon];
  for (Metadata::const_iterator p = m.begin(); p != m.end(); ++p) {
    f->dump_string(p->first.c_str(), p->second);
  }
  return 0;
}

void Monitor::count_metadata(const string& field, map<string,int> *out)
{
  for (auto& p : mon_metadata) {
    auto q = p.second.find(field);
    if (q == p.second.end()) {
      (*out)["unknown"]++;
    } else {
      (*out)[q->second]++;
    }
  }
}

void Monitor::count_metadata(const string& field, Formatter *f)
{
  map<string,int> by_val;
  count_metadata(field, &by_val);
  f->open_object_section(field.c_str());
  for (auto& p : by_val) {
    f->dump_int(p.first.c_str(), p.second);
  }
  f->close_section();
}

void Monitor::get_all_versions(std::map<string, list<string> > &versions)
{
  // mon
  get_versions(versions);
  // osd
  osdmon()->get_versions(versions);
  // mgr
  mgrmon()->get_versions(versions);
  // mds
  mdsmon()->get_versions(versions);
  dout(20) << __func__ << " all versions=" << versions << dendl;
}

void Monitor::get_versions(std::map<string, list<string> > &versions)
{
  for (auto& [rank, metadata] : mon_metadata) {
    auto q = metadata.find("ceph_version_short");
    if (q == metadata.end()) {
      // not likely
      continue;
    }
    versions[q->second].push_back(string("mon.") + monmap->get_name(rank));
  }
}

int Monitor::print_nodes(Formatter *f, ostream& err)
{
  map<string, list<string> > mons;	// hostname => mon
  for (map<int, Metadata>::iterator it = mon_metadata.begin();
       it != mon_metadata.end(); ++it) {
    const Metadata& m = it->second;
    Metadata::const_iterator hostname = m.find("hostname");
    if (hostname == m.end()) {
      // not likely though
      continue;
    }
    mons[hostname->second].push_back(monmap->get_name(it->first));
  }

  dump_services(f, mons, "mon");
  return 0;
}

// ----------------------------------------------
// scrub

int Monitor::scrub_start()
{
  dout(10) << __func__ << dendl;
  ceph_assert(is_leader());

  if (boost::shared_ptr<ScrubContext> local_ctx = scrub_ctx.load(); local_ctx) {
    if (!local_ctx->scrub_result.empty()) {
      clog->info() << "scrub already in progress";
      return -EBUSY;
    }
    local_ctx->scrub_result.clear();
  }

  scrub_event_cancel();
  scrub_ctx.store(boost::make_shared<ScrubContext>());

  scrub();
  return 0;
}

int Monitor::scrub()
{
  ceph_assert(is_leader());

  scrub_cancel_timeout();
  wait_for_paxos_write();

  boost::shared_ptr<ScrubContext> local_ctx = scrub_ctx.load();
  if (!local_ctx)
    return -1; // scrub aborted

  local_ctx->scrub_version = paxos->get_version();

  // scrub all keys if we're the only monitor in the quorum
  int32_t num_keys =
    (quorum.size() == 1 ? -1 : cct->_conf->mon_scrub_max_keys);

  for (set<int>::iterator p = quorum.begin();
       p != quorum.end();
       ++p) {
    if (*p == rank)
      continue;
    MMonScrub *r = new MMonScrub(MMonScrub::OP_SCRUB, local_ctx->scrub_version,
                                 num_keys);
    r->key = local_ctx->scrub_state.last_key;
    send_mon_message(r, *p);
  }

  // scrub my keys
  bool r = _scrub(&local_ctx->scrub_result[rank],
                  &local_ctx->scrub_state.last_key,
                  &num_keys);

  local_ctx->scrub_state.finished = !r;

  // only after we got our scrub results do we really care whether the
  // other monitors are late on their results.  Also, this way we avoid
  // triggering the timeout if we end up getting stuck in _scrub() for
  // longer than the duration of the timeout.
  scrub_reset_timeout();

  if (quorum.size() == 1) {
    ceph_assert(local_ctx->scrub_state.finished == true);
    scrub_finish();
  }
  return 0;
}

void Monitor::handle_scrub(MonOpRequestRef op)
{
  auto m = op->get_req<MMonScrub>();
  dout(10) << __func__ << " " << *m << dendl;
  switch (m->op) {
  case MMonScrub::OP_SCRUB:
    {
      if (!is_peon())
	break;

      wait_for_paxos_write();

      if (m->version != paxos->get_version())
	break;

      MMonScrub *reply = new MMonScrub(MMonScrub::OP_RESULT,
                                       m->version,
                                       m->num_keys);

      reply->key = m->key;
      _scrub(&reply->result, &reply->key, &reply->num_keys);
      m->get_connection()->send_message(reply);
    }
    break;

  case MMonScrub::OP_RESULT:
    {
      if (!is_leader())
	break;

      boost::shared_ptr<ScrubContext> local_ctx = scrub_ctx.load();
      if (!local_ctx)
        break; // scrub aborted

      if (m->version != local_ctx->scrub_version)
	break;
      // reset the timeout each time we get a result
      scrub_reset_timeout();

      int from = m->get_source().num();
      ceph_assert(local_ctx->scrub_result.count(from) == 0);
      local_ctx->scrub_result[from] = m->result;

      if (local_ctx->scrub_result.size() == quorum.size()) {
        scrub_check_results();
        local_ctx->scrub_result.clear();
        if (local_ctx->scrub_state.finished) {
          const utime_t lat = ceph_clock_now() - local_ctx->scrub_state.start;
          dout(10) << __func__ << " mon scrub latency: " << lat << dendl;
          scrub_finish();
        } else {
          scrub();
        }
      }
      break;
    }
  }
}

bool Monitor::_scrub(ScrubResult *r,
                     pair<string,string> *start,
                     int *num_keys)
{
  ceph_assert(r != NULL);
  ceph_assert(start != NULL);
  ceph_assert(num_keys != NULL);

  set<string> prefixes = get_sync_targets_names();
  prefixes.erase("paxos");  // exclude paxos, as this one may have extra states for proposals, etc.

  dout(10) << __func__ << " start (" << *start << ")"
           << " num_keys " << *num_keys << dendl;

  MonitorDBStore::Synchronizer it = store->get_synchronizer(*start, prefixes);

  int scrubbed_keys = 0;
  pair<string,string> last_key;

  while (it->has_next_chunk()) {

    if (*num_keys > 0 && scrubbed_keys == *num_keys)
      break;

    pair<string,string> k = it->get_next_key();
    if (prefixes.count(k.first) == 0)
      continue;

    if (cct->_conf->mon_scrub_inject_missing_keys > 0.0 &&
        (rand() % 10000 < cct->_conf->mon_scrub_inject_missing_keys*10000.0)) {
      dout(10) << __func__ << " inject missing key, skipping (" << k << ")"
               << dendl;
      continue;
    }

    bufferlist bl;
    int err = store->get(k.first, k.second, bl);
    if (err != 0) {
      derr << __func__ << " store got: " << cpp_strerror(err)
                       << " prefix: " << k.first << " key: " << k.second
                       << dendl;
      ceph_abort();
    }
    
    uint32_t key_crc = bl.crc32c(0);
    dout(30) << __func__ << " " << k << " bl " << bl.length() << " bytes"
                                     << " crc " << key_crc << dendl;
    r->prefix_keys[k.first]++;
    if (r->prefix_crc.count(k.first) == 0) {
      r->prefix_crc[k.first] = 0;
    }
    r->prefix_crc[k.first] = bl.crc32c(r->prefix_crc[k.first]);

    if (cct->_conf->mon_scrub_inject_crc_mismatch > 0.0 &&
        (rand() % 10000 < cct->_conf->mon_scrub_inject_crc_mismatch*10000.0)) {
      dout(10) << __func__ << " inject failure at (" << k << ")" << dendl;
      r->prefix_crc[k.first] += 1;
    }

    ++scrubbed_keys;
    last_key = k;
  }

  dout(20) << __func__ << " last_key (" << last_key << ")"
                       << " scrubbed_keys " << scrubbed_keys
                       << " has_next " << it->has_next_chunk() << dendl;

  *start = last_key;
  *num_keys = scrubbed_keys;

  return it->has_next_chunk();
}

void Monitor::scrub_check_results()
{
  dout(10) << __func__ << dendl;

  // compare
  int errors = 0;

  boost::shared_ptr<ScrubContext> local_ctx = scrub_ctx.load();
  ScrubResult& mine = local_ctx->scrub_result[rank];
  for (map<int,ScrubResult>::iterator p = local_ctx->scrub_result.begin();
       p != local_ctx->scrub_result.end();
       ++p) {
    if (p->first == rank)
      continue;
    if (p->second != mine) {
      ++errors;
      clog->error() << "scrub mismatch";
      clog->error() << " mon." << rank << " " << mine;
      clog->error() << " mon." << p->first << " " << p->second;
    }
  }
  if (!errors)
    clog->debug() << "scrub ok on " << quorum << ": " << mine;
}

inline void Monitor::scrub_timeout()
{
  dout(1) << __func__ << " restarting scrub" << dendl;
  scrub_reset();
  scrub_start();
}

void Monitor::scrub_finish()
{
  dout(10) << __func__ << dendl;
  scrub_reset();
  scrub_event_start();
}

void Monitor::scrub_reset()
{
  dout(10) << __func__ << dendl;
  scrub_cancel_timeout();
  scrub_ctx.store(nullptr);
}

inline void Monitor::scrub_update_interval(ceph::timespan interval)
{
  // we don't care about changes if we are not the leader.
  // changes will be visible if we become the leader.
  if (!is_leader())
    return;

  dout(1) << __func__ << " new interval = " << interval << dendl;

  // if scrub already in progress, all changes will already be visible during
  // the next round.  Nothing to do.
  boost::shared_ptr<ScrubContext> local_ctx = scrub_ctx.load();
  if (local_ctx)
    return;

  scrub_event_cancel();
  scrub_event_start();
}

void Monitor::scrub_event_start()
{
  dout(10) << __func__ << dendl;

  if (scrub_event)
    scrub_event_cancel();

  auto scrub_interval =
    cct->_conf.get_val<std::chrono::seconds>("mon_scrub_interval");
  if (scrub_interval == std::chrono::seconds::zero()) {
    dout(1) << __func__ << " scrub event is disabled"
            << " (mon_scrub_interval = " << scrub_interval
            << ")" << dendl;
    return;
  }

  scrub_event = timer.add_event_after(
    scrub_interval,
    new C_MonContext{this, [this](int) {
      scrub_start();
      }});
}

void Monitor::scrub_event_cancel()
{
  dout(10) << __func__ << dendl;
  if (scrub_event) {
    timer.cancel_event(scrub_event);
    scrub_event = NULL;
  }
}

inline void Monitor::scrub_cancel_timeout()
{
  if (scrub_timeout_event) {
    timer.cancel_event(scrub_timeout_event);
    scrub_timeout_event = NULL;
  }
}

void Monitor::scrub_reset_timeout()
{
  dout(15) << __func__ << " reset timeout event" << dendl;
  scrub_cancel_timeout();
  scrub_timeout_event = timer.add_event_after(
    g_conf()->mon_scrub_timeout,
    new C_MonContext{this, [this](int) {
      scrub_timeout();
    }});
}

/************ TICK ***************/
// 在主锁关联的定时器上安排下一次周期回调。
void Monitor::new_tick()
{
  timer.add_event_after(g_conf()->mon_tick_interval, new C_MonContext{this, [this](int) {
	tick();
      }});
}

// 周期推进各服务，回收失效会话并重试短暂等待入组的请求。
void Monitor::tick()
{
  // ok go.
  dout(11) << "tick" << dendl;
  const utime_t now = ceph_clock_now();
  
  // Check if we need to emit any delayed health check updated messages
  if (is_leader()) {
    const auto min_period = g_conf().get_val<int64_t>(
                              "mon_health_log_update_period");
    for (auto& svc : paxos_service) {
      auto health = svc->get_health_checks();

      for (const auto &i : health.checks) {
        const std::string &code = i.first;

        if (healthmon()->is_muted(code)) {
          continue;
        }

        const std::string &summary = i.second.summary;
        const health_status_t severity = i.second.severity;

        auto status_iter = health_check_log_times.find(code);
        if (status_iter == health_check_log_times.end()) {
          continue;
        }

        auto &log_status = status_iter->second;
        bool const changed = log_status.last_message != summary
                             || log_status.severity != severity;

        if (changed && now - log_status.updated_at > min_period) {
          log_status.last_message = summary;
          log_status.updated_at = now;
          log_status.severity = severity;

          ostringstream ss;
          ss << "Health check update: " << summary << " (" << code << ")";
          clog->health(severity) << ss.str();
        }
      }
    }
  }


  // 每个服务先执行自己的周期工作，再按保留策略判断能否裁剪历史。
  for (auto& svc : paxos_service) {
    svc->tick();
    svc->maybe_trim();
  }
  
  // trim sessions
  {
    // 遍历和删除共用会话表锁，避免与信使新增会话同时修改链表。
    std::lock_guard l(session_map_lock);
    auto p = session_map.sessions.begin();

    // 离组超过两个租期后，即使连接还有保活也要让普通客户端重新选点。
    bool out_for_too_long = (!exited_quorum.is_zero() &&
			     now > (exited_quorum + 2*g_conf()->mon_lease));

    while (!p.end()) {
      MonSession *s = *p;
      // 当前会话可能被移除，先把迭代器移到下一项。
      ++p;
    
      // don't trim monitors
      // 监视器之间的连接不能套用客户端空闲淘汰规则。
      if (s->name.is_mon())
	continue;

      // 消息活动期限已过时还要按连接最后保活时间重新计算。
      if (s->session_timeout < now && s->con) {
	// check keepalive, too
	s->session_timeout = s->con->get_last_keepalive();
	s->session_timeout += g_conf()->mon_session_timeout;
      }
      // 会话自身超时或本机长时间离组，任一条件成立都要断开。
      if (s->session_timeout < now) {
	dout(10) << " trimming session " << s->con << " " << s->name
		 << " " << s->addrs
		 << " (timeout " << s->session_timeout
		 << " < now " << now << ")" << dendl;
      } else if (out_for_too_long) {
	// boot the client Session because we've taken too long getting back in
	dout(10) << " trimming session " << s->con << " " << s->name
		 << " because we've been out of quorum too long" << dendl;
      } else {
	continue;
      }

      // 通知连接关闭并同步撤销会话持有的代理请求。
      s->con->mark_down();
      remove_session(s);
      logger->inc(l_mon_session_trim);
    }
  }
  // 清理长期无人续取的同步游标，释放相关遍历器。
  sync_trim_providers();

  // 短期等待队列即使尚未入组也会被唤醒，与明确等待选举完成的队列不同。
  if (!maybe_wait_for_quorum.empty()) {
    finish_contexts(g_ceph_context, maybe_wait_for_quorum);
  }

  // 只有共识已激活的领导者才为尚无指纹的集群提出新值。
  if (is_leader() && paxos->is_active() && fingerprint.is_zero()) {
    // this is only necessary on upgraded clusters.
    // 把随机值加入待提交事务，再触发提案，内存指纹由后续刷新读取。
    MonitorDBStore::TransactionRef t = paxos->get_pending_transaction();
    prepare_new_fingerprint(t);
    // 这里只请求发起提案，是否立即开始还取决于 Paxos 是否暂停提案。
    paxos->trigger_propose();
  }
  backup_manager->tick();

  g_ceph_context->check_debug_level_guard();
  mgr_client.update_daemon_health(get_health_metrics());
  // 本轮工作完成后再安排下次执行。
  new_tick();
}

vector<DaemonHealthMetric> Monitor::get_health_metrics() 
{
  vector<DaemonHealthMetric> metrics;

  utime_t oldest_secs;
  const utime_t now = ceph_clock_now();
  auto too_old = now;
  too_old -= g_conf().get_val<std::chrono::seconds>("mon_op_complaint_time").count();
  int slow = 0;
  TrackedOpRef oldest_op;
  auto count_slow_ops = [&](TrackedOp& op) {
    if (op.get_initiated() < too_old) {
      slow++;
      if (!oldest_op || op.get_initiated() < oldest_op->get_initiated()) {
	oldest_op = &op;
      }
      return true;
    } else {
      return false;
    }
  };
  if (op_tracker.visit_ops_in_flight(&oldest_secs, count_slow_ops)) {
    if (slow) {
      derr << __func__ << " reporting " << slow << " slow ops, oldest is "
	   << oldest_op->get_desc() << dendl;
    }
    metrics.emplace_back(daemon_metric::SLOW_OPS, slow, oldest_secs);
  } else {
    metrics.emplace_back(daemon_metric::SLOW_OPS, 0, 0);
  }
  {
    auto threshold = g_conf().get_val<int64_t>("high_debug_level_threshold");
    auto [count, max_level] = DebugLevelGuard::count_elevated(
      g_conf()->subsys, threshold);
    metrics.emplace_back(daemon_metric::HIGH_DEBUG_LEVEL, count, max_level);
  }
  return metrics;
}

bool Monitor::is_mon_down() const {
  int max = monmap->size();
  int actual = get_quorum().size();
  auto now = ceph::real_clock::now();
  return actual < max && now > monmap->created.to_real_time();
}

// 生成候选指纹并写入调用者的事务，不提前发布到内存视图。
void Monitor::prepare_new_fingerprint(MonitorDBStore::TransactionRef t)
{
  uuid_d nf;
  nf.generate_random();
  dout(10) << __func__ << " proposing cluster_fingerprint " << nf << dendl;

  bufferlist bl;
  ::encode(nf, bl);
  t->put(MONITOR_NAME, "cluster_fingerprint", bl);
}

// 核对磁盘集群标识，区分键缺失、内容非法和属于其他集群。
int Monitor::check_fsid()
{
  bufferlist ebl;
  int r = store->get(MONITOR_NAME, "cluster_uuid", ebl);
  // 只有缺失允许上层补写，其他读取失败不按新库处理。
  if (r == -ENOENT)
    return r;
  ceph_assert(r == 0);

  string es(ebl.c_str(), ebl.length());

  // only keep the first line
  // 写入格式带换行，解析标识前只保留第一行。
  size_t pos = es.find_first_of('\n');
  if (pos != string::npos)
    es.resize(pos);

  dout(10) << "check_fsid cluster_uuid contains '" << es << "'" << dendl;
  uuid_d ondisk;
  // 格式错误返回参数无效，不能用当前成员表覆盖损坏的记录。
  if (!ondisk.parse(es.c_str())) {
    derr << "error: unable to parse uuid" << dendl;
    return -EINVAL;
  }

  // 合法但与成员表不同的标识表示库已有其他归属。
  if (monmap->get_fsid() != ondisk) {
    derr << "error: cluster_uuid file exists with value " << ondisk
	 << ", != our uuid " << monmap->get_fsid() << dendl;
    return -EEXIST;
  }

  return 0;
}

// 独立补写集群标识时由本层提交并返回本地写入结果。
int Monitor::write_fsid()
{
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  write_fsid(t);
  int r = store->apply_transaction(t);
  return r;
}

// 将成员表中的集群标识按带换行的文本格式加入现有事务。
int Monitor::write_fsid(MonitorDBStore::TransactionRef t)
{
  ostringstream ss;
  ss << monmap->get_fsid() << "\n";
  string us = ss.str();

  bufferlist b;
  b.append(us);

  t->put(MONITOR_NAME, "cluster_uuid", b);
  return 0;
}

/*
 * this is the closest thing to a traditional 'mkfs' for ceph.
 * initialize the monitor state machines to their initial values.
 */
int Monitor::mkfs(bufferlist& osdmapbl)
{
  auto t(std::make_shared<MonitorDBStore::Transaction>());

  // verify cluster fsid
  int r = check_fsid();
  if (r < 0 && r != -ENOENT)
    return r;

  bufferlist magicbl;
  magicbl.append(CEPH_MON_ONDISK_MAGIC);
  magicbl.append("\n");
  t->put(MONITOR_NAME, "magic", magicbl);


  features = get_initial_supported_features();
  write_features(t);

  // save monmap, osdmap, keyring.
  bufferlist monmapbl;
  monmap->encode(monmapbl, CEPH_FEATURES_ALL);
  monmap->set_epoch(0);     // must be 0 to avoid confusing first MonmapMonitor::update_from_paxos()
  t->put("mkfs", "monmap", monmapbl);

  if (osdmapbl.length()) {
    // make sure it's a valid osdmap
    try {
      OSDMap om;
      om.decode(osdmapbl);
    }
    catch (ceph::buffer::error& e) {
      derr << "error decoding provided osdmap: " << e.what() << dendl;
      return -EINVAL;
    }
    t->put("mkfs", "osdmap", osdmapbl);
  }

  if (is_keyring_required()) {
    KeyRing keyring;
    string keyring_filename;

    r = ceph_resolve_file_search(g_conf()->keyring, keyring_filename);
    if (r) {
      if (g_conf()->key != "") {
	string keyring_plaintext = "[mon.]\n\tkey = " + g_conf()->key +
	  "\n\tcaps mon = \"allow *\"\n";
	bufferlist bl;
	bl.append(keyring_plaintext);
	try {
	  auto i = bl.cbegin();
	  keyring.decode(i);
	}
	catch (const ceph::buffer::error& e) {
	  derr << "error decoding keyring " << keyring_plaintext
	       << ": " << e.what() << dendl;
	  return -EINVAL;
	}
      } else {
	derr << "unable to find a keyring on " << g_conf()->keyring
	     << ": " << cpp_strerror(r) << dendl;
	return r;
      }
    } else {
      r = keyring.load(g_ceph_context, keyring_filename);
      if (r < 0) {
	derr << "unable to load initial keyring " << g_conf()->keyring << dendl;
	return r;
      }
    }

    // put mon. key in external keyring; seed with everything else.
    extract_save_mon_key(keyring);

    bufferlist keyringbl;
    keyring.encode_plaintext(keyringbl);
    t->put("mkfs", "keyring", keyringbl);
  }
  write_fsid(t);
  store->apply_transaction(t);

  return 0;
}

// 将本机认证材料写到监视器数据目录中的独立密钥环。
int Monitor::write_default_keyring(bufferlist& bl)
{
  ostringstream os;
  os << g_conf()->mon_data << "/keyring";

  int err = 0;
  // 创建时只授予属主读写权限，打开失败返回负错误码。
  int fd = ::open(os.str().c_str(), O_WRONLY|O_CREAT|O_CLOEXEC, 0600);
  if (fd < 0) {
    err = -errno;
    dout(0) << __func__ << " failed to open " << os.str() 
	    << ": " << cpp_strerror(err) << dendl;
    return err;
  }

  err = bl.write_fd(fd);
  // 写入成功才请求同步，返回值仍来自写操作，未单独传播同步错误。
  if (!err)
    ::fsync(fd);
  VOID_TEMP_FAILURE_RETRY(::close(fd));

  return err;
}

// 从初始密钥环分离监视器自身的条目，供共识服务可用前认证。
void Monitor::extract_save_mon_key(KeyRing& keyring)
{
  EntityName mon_name;
  mon_name.set_type(CEPH_ENTITY_TYPE_MON);
  EntityAuth mon_key;
  if (keyring.get_auth(mon_name, mon_key)) {
    dout(10) << "extract_save_mon_key moving mon. key to separate keyring" << dendl;
    KeyRing pkey;
    pkey.add(mon_name, mon_key);
    bufferlist bl;
    pkey.encode_plaintext(bl);
    // 此处没有检查文件写入结果，随后会直接移除输入中的监视器条目。
    write_default_keyring(bl);
    keyring.remove(mon_name);
  }
}

// AuthClient methods -- for mon <-> mon communication
// 为主动连接到监视器或管理器的请求准备认证材料和连接模式。
int Monitor::get_auth_request(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  uint32_t *method,
  vector<uint32_t> *preferred_modes,
  bufferlist *out)
{
  // 认证锁保护认证状态，避免与选举重置时的认证参数更新交错。
  std::scoped_lock l(auth_lock);
  if (con->get_peer_type() != CEPH_ENTITY_TYPE_MON &&
      con->get_peer_type() != CEPH_ENTITY_TYPE_MGR) {
    return -EACCES;
  }
  AuthAuthorizer *auth;
  // 无法生成对应服务的认证对象时拒绝建立连接。
  if (!get_authorizer(con->get_peer_type(), &auth)) {
    return -EACCES;
  }
  // 由连接元数据接管认证对象，后续挑战和最终验证复用同一实例。
  auth_meta->authorizer.reset(auth);
  auth_registry.get_supported_modes(con->get_peer_type(),
				    auth->protocol,
				    preferred_modes);
  *method = auth->protocol;
  *out = auth->bl;
  return 0;
}

// 认证需要继续交互时，用当前连接保存的认证对象响应挑战。
int Monitor::handle_auth_reply_more(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  const bufferlist& bl,
  bufferlist *reply)
{
  std::scoped_lock l(auth_lock);
  // 首轮没有留下认证对象就无法继续本轮握手。
  if (!auth_meta->authorizer) {
    derr << __func__ << " no authorizer?" << dendl;
    return -EACCES;
  }
  auth_meta->authorizer->add_challenge(cct, bl);
  *reply = auth_meta->authorizer->bl;
  return 0;
}

// 只有最终回复验证通过才把会话密钥写入连接元数据。
int Monitor::handle_auth_done(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  uint64_t global_id,
  uint32_t con_mode,
  const bufferlist& bl,
  CryptoKey *session_key,
  std::string *connection_secret)
{
  std::scoped_lock l(auth_lock);
  // verify authorizer reply
  auto p = bl.begin();
  // 验证失败立即返回拒绝，不能发布尚未确认的会话状态。
  if (!auth_meta->authorizer->verify_reply(p, connection_secret)) {
    dout(0) << __func__ << " failed verifying authorizer reply" << dendl;
    return -EACCES;
  }
  auth_meta->session_key = auth_meta->authorizer->session_key;
  return 0;
}

// 对端拒绝认证方法时结束本次尝试，为监视器重连记录探测轮次。
int Monitor::handle_auth_bad_method(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  uint32_t old_auth_method,
  int result,
  const std::vector<uint32_t>& allowed_methods,
  const std::vector<uint32_t>& allowed_modes)
{
  derr << __func__ << " hmm, they didn't like " << old_auth_method
       << " result " << cpp_strerror(result) << dendl;
  // 仅监视器之间的失败影响后续选择，管理器连接不修改此记录。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    /* this is hacky but the least invasive way to cycle secrets: */
    cycle_mon_secret = probe_epoch;
  }
  return -EACCES;
}

// 根据目标服务和集群认证要求生成出站认证对象。
bool Monitor::get_authorizer(int service_id, AuthAuthorizer **authorizer)
{
  dout(10) << "get_authorizer for " << ceph_entity_type_name(service_id)
	   << dendl;

  // 已经关闭或目标不属于支持的内部服务时不再生成认证材料。
  if (is_shutdown())
    return false;

  // we only connect to other monitors and mgr; every else connects to us.
  if (service_id != CEPH_ENTITY_TYPE_MON &&
      service_id != CEPH_ENTITY_TYPE_MGR)
    return false;

  // 集群未要求支持 CephX 时走无认证处理器分支。
  if (!auth_cluster_required.is_supported_auth(CEPH_AUTH_CEPHX)) {
    // auth_none
    dout(20) << __func__ << " building auth_none authorizer" << dendl;
    AuthNoneClientHandler handler{g_ceph_context};
    handler.set_global_id(0);
    *authorizer = handler.build_authorizer(service_id);
    return true;
  }

  CephXServiceTicketInfo auth_ticket_info;
  CephXSessionAuthInfo info;
  int ret;

  EntityName name;
  name.set_type(CEPH_ENTITY_TYPE_MON);
  auth_ticket_info.ticket.name = name;
  auth_ticket_info.ticket.global_id = 0;

  // 监视器之间可从密钥服务和本机密钥环取得认证材料。
  if (service_id == CEPH_ENTITY_TYPE_MON) {
    // mon to mon authentication uses the private monitor shared key and not the
    // rotating key
    CryptoKey key_server_secret;
    CryptoKey keyring_secret;

    bool ksb = get_secret(name, key_server_secret);
    if (ksb) {
      dout(30) << __func__ << ": keyserver found secret=" << key_server_secret << dendl;
    }
    bool krb = keyring.get_secret(name, keyring_secret);
    if (krb) {
      dout(30) << __func__ << ": keyring found secret=" << keyring_secret << dendl;
    }
    // 两个来源都缺失时终止本次连接准备。
    if (!ksb && !krb) {
      dout(0) << " couldn't get secret for mon service from keyring or keyserver"
	      << dendl;
      stringstream ss, ds;
      int err = list_secrets(ds);
      if (err < 0)
	ss << "no installed auth entries!";
      else
	ss << "installed auth entries:";
      dout(0) << ss.str() << "\n" << ds.str() << dendl;
      return false;
    }

    CryptoKey secret;
    dout(30) << __func__ << ": cycle_mon_secret=" << cycle_mon_secret << dendl;
    // 两个来源都可用时根据记录的探测轮次奇偶选择，只有一个则使用可用项。
    if ((((cycle_mon_secret & 1) == 0) && ksb) || !krb) {
      /* Use KeyServer if present (it should be because Monitor::key_server's
       * extra_secrets **is** the Monitor::keyring.
       */
      dout(15) << __func__ << ": using key_server secret" << dendl;
      secret = key_server_secret;
    } else {
      dout(15) << __func__ << ": using keyring secret" << dendl;
      secret = keyring_secret;
    }

    ret = build_session_auth_info(
      service_id, auth_ticket_info.ticket, secret, (uint64_t)-1, secret.get_type(), info);
    if (ret < 0) {
      dout(0) << __func__ << " failed to build mon session_auth_info "
	      << cpp_strerror(ret) << dendl;
      return false;
    }
  // 管理器使用独立的服务票据构造路径，失败同样阻止建立连接。
  } else if (service_id == CEPH_ENTITY_TYPE_MGR) {
    // mgr
    ret = build_session_auth_info(
      service_id, auth_ticket_info.ticket, std::nullopt, info);
    if (ret < 0) {
      derr << __func__ << " failed to build mgr service session_auth_info "
	   << cpp_strerror(ret) << dendl;
      return false;
    }
  } else {
    ceph_abort();  // see check at top of fn
  }

  CephXTicketBlob blob;
  // 服务票据无法编码时不向调用者交付认证对象。
  if (!cephx_build_service_ticket_blob(cct, info, blob)) {
    dout(0) << "get_authorizer failed to build service ticket" << dendl;
    return false;
  }
  bufferlist ticket_data;
  ::encode(blob, ticket_data);

  auto iter = ticket_data.cbegin();
  CephXTicketHandler handler(g_ceph_context, service_id);
  ::decode(handler.ticket, iter);

  handler.session_key = info.session_key;

  *authorizer = handler.build_authorizer(0);
  
  return true;
}

// 在认证锁下推进接入握手，正值表示完成，零表示还要交互，负值表示失败。
int Monitor::handle_auth_request(
  Connection *con,
  AuthConnectionMeta *auth_meta,
  bool more,
  uint32_t auth_method,
  const bufferlist &payload,
  bufferlist *reply)
{
  std::scoped_lock l(auth_lock);

  // NOTE: be careful, the Connection hasn't fully negotiated yet, so
  // e.g., peer_features, peer_addrs, and others are still unknown.

  dout(10) << __func__ << " con " << con << (more ? " (more)":" (start)")
	   << " method " << auth_method
	   << " payload " << payload.length()
	   << dendl;
  // 只有旧协议的非监视器连接可把空认证材料留给后续认证消息处理。
  if (!payload.length()) {
    if (!con->is_msgr2() &&
	con->get_peer_type() != CEPH_ENTITY_TYPE_MON) {
      // for v1 connections, we tolerate no authorizer (from
      // non-monitors), because authentication happens via MAuth
      // messages.
      return 1;
    }
    return -EACCES;
  }
  // 仅首轮读取认证模式，续轮沿用连接保存的选择。
  if (!more) {
    auth_meta->auth_mode = payload[0];
  }

  // 携带服务票据的连接先按服务类型和认证方法选择验证器。
  if (auth_meta->auth_mode >= AUTH_MODE_AUTHORIZER &&
      auth_meta->auth_mode <= AUTH_MODE_AUTHORIZER_MAX) {
    AuthAuthorizeHandler *ah = get_auth_authorize_handler(con->get_peer_type(),
							  auth_method);
    // 缺少对应验证器时报告方法不受支持，不能转入另一种握手模式。
    if (!ah) {
      lderr(cct) << __func__ << " no AuthAuthorizeHandler found for auth method "
		 << auth_method << dendl;
      return -EOPNOTSUPP;
    }
    bool was_challenge = (bool)auth_meta->authorizer_challenge;
    dout(20) << __func__ << ": verify authorizer was_challenge=" << was_challenge << dendl;
    // 验证结果写入连接身份、权限和会话材料，供快速认证建立会话。
    bool isvalid = ah->verify_authorizer(
      cct,
      use_mon_keyring ? static_cast<KeyStore&>(keyring) : static_cast<KeyStore&>(*this),
      payload,
      auth_meta->get_connection_secret_length(),
      reply,
      &con->peer_name,
      &con->peer_global_id,
      &con->peer_caps_info,
      &auth_meta->session_key,
      &auth_meta->connection_secret,
      &auth_meta->authorizer_challenge);
    // 票据验证通过后仍须成功安装会话权限才能报告握手完成。
    if (isvalid) {
      if (!ms_handle_fast_authentication(con)) {
        return -EACCES;
      }
      return 1;
    }
    // 只有首轮新产生挑战时才等待下一条应答，其他验证失败直接拒绝。
    if (!more && !was_challenge && auth_meta->authorizer_challenge) {
      return 0;
    }
    dout(10) << __func__ << " bad authorizer on " << con << dendl;
    return -EACCES;
  } else if (auth_meta->auth_mode < AUTH_MODE_MON ||
	     auth_meta->auth_mode > AUTH_MODE_MON_MAX) {
    derr << __func__ << " unrecognized auth mode " << auth_meta->auth_mode
	 << dendl;
    return -EACCES;
  }

  // wait until we've formed an initial quorum on mkfs so that we have
  // the initial keys (e.g., client.admin).
  // 监视器认证服务还没有初始提交时返回忙，等待认证库恢复。
  if (authmon()->get_last_committed() == 0) {
    dout(10) << __func__ << " haven't formed initial quorum, EBUSY" << dendl;
    return -EBUSY;
  }

  RefCountedPtr priv;
  MonSession *s;
  int32_t r = 0;
  auto p = payload.begin();
  // 初次握手要求连接上没有旧会话，续轮则必须能找回首轮状态。
  if (!more) {
    if (con->get_priv()) {
      return -EACCES; // wtf
    }

    // handler?
    unique_ptr<AuthServiceHandler> auth_handler{get_auth_service_handler(
      auth_method, g_ceph_context, this)};
    if (!auth_handler) {
      dout(1) << __func__ << " auth_method " << auth_method << " not supported"
	      << dendl;
      return -EOPNOTSUPP;
    }

    uint8_t mode;
    EntityName entity_name;

    // 解码首轮声明的模式、实体和全局编号，损坏的输入按拒绝处理。
    try {
      ::decode(mode, p);
      if (mode < AUTH_MODE_MON ||
	  mode > AUTH_MODE_MON_MAX) {
	dout(1) << __func__ << " invalid mode " << (int)mode << dendl;
	return -EACCES;
      }
      ceph_assert(mode >= AUTH_MODE_MON && mode <= AUTH_MODE_MON_MAX);
      ::decode(entity_name, p);
      ::decode(con->peer_global_id, p);
    } catch (ceph::buffer::error& e) {
      dout(1) << __func__ << " failed to decode, " << e.what() << dendl;
      return -EACCES;
    }
    dout(15) << __func__ << ": decoded"
            << " mode=" << mode
            << " entity_name=" << entity_name
            << " con->peer_global_id=" << con->peer_global_id
            << dendl;

    // supported method?
    // 集群守护进程和普通客户端分别按各自的配置检查认证方法。
    if (entity_name.get_type() == CEPH_ENTITY_TYPE_MON ||
	entity_name.get_type() == CEPH_ENTITY_TYPE_OSD ||
	entity_name.get_type() == CEPH_ENTITY_TYPE_MDS ||
	entity_name.get_type() == CEPH_ENTITY_TYPE_MGR) {
      if (!auth_cluster_required.is_supported_auth(auth_method)) {
	dout(10) << __func__ << " entity " << entity_name << " method "
		 << auth_method << " not among supported "
		 << auth_cluster_required.get_supported_set() << dendl;
	return -EOPNOTSUPP;
      }
    } else {
      if (!auth_service_required.is_supported_auth(auth_method)) {
	dout(10) << __func__ << " entity " << entity_name << " method "
		 << auth_method << " not among supported "
		 << auth_cluster_required.get_supported_set() << dendl;
	return -EOPNOTSUPP;
      }
    }

    // for msgr1 we would do some weirdness here to ensure signatures
    // are supported by the client if we require it.  for msgr2 that
    // is not necessary.

    bool is_new_global_id = false;
    // 零编号表示申请新身份，旧编号留给认证处理器核实回收资格。
    if (!con->peer_global_id) {
      con->peer_global_id = authmon()->_assign_global_id();
      // 当前无法分配编号时返回忙，不创建缺少有效编号的会话。
      if (!con->peer_global_id) {
	dout(1) << __func__ << " failed to assign global_id" << dendl;
	return -EBUSY;
      }
      is_new_global_id = true;
    }

    // set up partial session
    // 把认证处理器移交会话，并在连接上保存续轮所需的引用。
    s = new MonSession(con);
    s->auth_handler = auth_handler.release();
    con->set_priv(RefCountedPtr{s, false});

    dout(20) << __func__ << ": starting session: " << *s << dendl;

    // 首轮明确区分新分配和重新声明的编号，让认证协议选择相应流程。
    r = s->auth_handler->start_session(
      entity_name,
      con->peer_global_id,
      is_new_global_id,
      reply,
      &con->peer_caps_info);
  } else {
    priv = con->get_priv();
    // 续轮找不到原会话时不能从中间一条消息重建握手。
    if (!priv) {
      // this can happen if the async ms_handle_reset event races with
      // the unlocked call into handle_auth_request
      return -EACCES;
    }
    s = static_cast<MonSession*>(priv.get());
    r = s->auth_handler->handle_request(
      p,
      auth_meta->get_connection_secret_length(),
      reply,
      &con->peer_caps_info,
      &auth_meta->session_key,
      &auth_meta->connection_secret);
  }
  // 认证完成且尚未安装权限时执行快速认证，失败仍要拒绝连接。
  if (r > 0 &&
      !s->authenticated) {
    if (!ms_handle_fast_authentication(con)) {
      return -EACCES;
    }
  }

  dout(30) << " r " << r << " reply:\n";
  reply->hexdump(*_dout);
  *_dout << dendl;
  return r;
}

// 连接协商完成后用最终对端身份补登记握手阶段建立的会话。
void Monitor::ms_handle_accept(Connection *con)
{
  auto priv = con->get_priv();
  MonSession *s = static_cast<MonSession*>(priv.get());
  // 部分连接尚未创建会话，留待消息入口按类型建立。
  if (!s) {
    // legacy protocol v1?
    dout(10) << __func__ << " con " << con << " no session" << dendl;
    return;
  }

  // 快速认证可能已将会话加入表中，不能重复登记。
  if (s->item.is_on_list()) {
    dout(10) << __func__ << " con " << con << " session " << s
	     << " already on list" << dendl;
  } else {
    // 与会话清理共用表锁，关闭期间到达的连接直接断开。
    std::lock_guard l(session_map_lock);
    if (state == STATE_SHUTDOWN) {
      dout(10) << __func__ << " ignoring new con " << con << " (shutdown)" << dendl;
      con->mark_down();
      return;
    }
    dout(10) << __func__ << " con " << con << " session " << s
	     << " registering session for "
	     << con->get_peer_addrs() << dendl;
    // 此时才能用协商完成的编号和地址替换握手期信息。
    s->_ident(entity_name_t(con->get_peer_type(), con->get_peer_id()),
	      con->get_peer_addrs());
    session_map.add_session(s);
  }
}

// 将信使验证得到的权限安装到会话，供后续消息分派检查。
bool Monitor::ms_handle_fast_authentication(Connection *con)
{
  // 监视器间的会话由消息入口按需创建，避免在握手期形成引用环。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
    // mon <-> mon connections need no Session, and setting one up
    // creates an awkward ref cycle between Session and Connection.
    return true;
  }

  auto priv = con->get_priv();
  MonSession *s = static_cast<MonSession*>(priv.get());
  // 没有既有会话时在表锁内建立临时身份，关闭状态下拒绝新增。
  if (!s) {
    std::lock_guard l(session_map_lock);
    // must be msgr2, otherwise dispatch would have set up the session.
    if (state == STATE_SHUTDOWN) {
      dout(10) << __func__ << " ignoring new con " << con << " (shutdown)" << dendl;
      con->mark_down();
      return false;
    }
    s = session_map.new_session(
      entity_name_t(con->get_peer_type(), -1),  // we don't know yet
      con->get_peer_addrs(),
      con);
    ceph_assert(s);
    dout(10) << __func__ << " adding session " << s << " to con " << con
	     << dendl;
    con->set_priv(s);
    logger->set(l_mon_num_sessions, session_map.get_size());
    logger->inc(l_mon_session_add);
  }
  dout(10) << __func__ << " session " << s << " con " << con
	   << " addr " << s->con->get_peer_addr()
	   << " " << *s << dendl;

  auto& caps_info = con->get_peer_caps_info();
  // 全权限标记可直接完成认证，其余会话必须提供可解析的权限数据。
  if (caps_info.allow_all) {
    s->caps.set_allow_all();
    s->authenticated = true;
    return true;
  } else if (caps_info.caps.length()) {
    bufferlist::const_iterator p = caps_info.caps.cbegin();
    string str;
    // 权限编码损坏时不设置认证完成标记。
    try {
      ::decode(str, p);
    } catch (const ceph::buffer::error &err) {
      derr << __func__ << " corrupt cap data for " << con->get_peer_entity_name()
	   << " in auth db" << dendl;
      return false;
    }
    // 只有权限语法解析成功才允许普通请求通过分派检查。
    if (s->caps.parse(str, NULL)) {
      s->authenticated = true;
      return true;
    } else {
      derr << __func__ << " unparseable caps '" << str << "' for "
           << con->get_peer_entity_name() << dendl;
      return false;
    }
  } else {
    return false;
  }
}

// 保存显式指定的本机位置，等待成员表确认后再清除更新请求。
void Monitor::set_mon_crush_location(const string& loc)
{
  if (loc.empty()) {
    return;
  }
  vector<string> loc_vec;
  loc_vec.push_back(loc);
  CrushWrapper::parse_loc_map(loc_vec, &crush_loc);
  need_set_crush_loc = true;
}

// 成员表更新后校正选举器的策略、席位和领导者候选范围。
void Monitor::notify_new_monmap(bool can_change_external_state, bool remove_rank_elector)
{
  dout(20) << __func__
           << ": can_change_external_state=" << can_change_external_state
           << " remove_rank_elector=" << remove_rank_elector << dendl;
  // 只有已提交或新学到的表确实包含目标位置时才停止请求修正。
  if (need_set_crush_loc) {
    auto my_info_i = monmap->mon_info.find(name);
    if (my_info_i != monmap->mon_info.end() &&
	my_info_i->second.crush_loc == crush_loc) {
      need_set_crush_loc = false;
    }
  }
  // 即使没有删除成员，选举策略本身也可能已经变化。
  elector.notify_strategy_maybe_changed(monmap->strategy);
  // 调用者能按相邻版本解释席位变化时才逐项通知删除。
  if (remove_rank_elector){
    dout(10) << __func__ << " we have " << monmap->ranks.size()<< " ranks" << dendl;
    dout(10) << __func__ << " we have " << monmap->removed_ranks.size() << " removed ranks" << dendl;
    // 按编号从大到小移除，避免先删低位导致其余待删编号移动。
    for (auto i = monmap->removed_ranks.rbegin();
        i != monmap->removed_ranks.rend(); ++i) {
      int remove_rank = *i;
      dout(10) << __func__ << " removing rank " << remove_rank << dendl;
      // 删除的是本机原席位时不在这里按普通对端更新。
      if (rank == remove_rank) {
        dout(5) << "We are removing our own rank, probably we"
          << " are removed from monmap before we shutdown ... dropping." << dendl;
        continue;
      }
      // 按本机地址重新求编号，已不在表中就没有可交给跟踪器的新席位。
      int new_rank = monmap->get_rank(messenger->get_myaddrs());
      if (new_rank == -1) {
        dout(5) << "We no longer exists in the monmap! ... dropping." << dendl;
        continue;
      }
      // 同时告知被删除的旧席位和本机的新席位，供连通性记录重新编号。
      elector.notify_rank_removed(remove_rank, new_rank);
    }
  }

  // 成员表给出切换方向，实际启停还要等 OSDMap 的状态一致。
  if (monmap->stretch_mode_enabled) {
    try_engage_stretch_mode();
  } else {
    try_disable_stretch_mode();
  }

  if (is_stretch_mode()) {
    // 新表仍带有失联成员时恢复本地降级标记。
    if (!monmap->stretch_marked_down_mons.empty()) {
      dout(20) << __func__ << " stretch_marked_down_mons: " << monmap->stretch_marked_down_mons << dendl;
      set_degraded_stretch_mode();
    }
  }
  // 学习外部成员表时可以只更新禁选名单，由调用者决定能否触发选举。
  set_elector_disallowed_leaders(can_change_external_state);

  {
    // 在认证读取使用的独立锁内更新服务算法和允许列表。
    std::lock_guard lock{cipher_mutex};
    my_service_cipher = monmap->auth_service_cipher;
    dout(20) << __func__ << ": my_service_cipher now " << my_service_cipher << dendl;
    auto emergency_ciphers = cct->_conf.get_val<std::string>("mon_auth_emergency_allowed_ciphers");
    // 显式应急配置存在时保留本机列表，不用成员表的默认列表覆盖。
    if (emergency_ciphers.empty()) {
      my_allowed_ciphers = monmap->auth_allowed_ciphers;
      dout(20) << __func__ << ": auth_allowed_ciphers now " << my_allowed_ciphers << dendl;
    } else {
      dout(20) << __func__
               << ": mon_auth_emergency_allowed_ciphers (" << my_allowed_ciphers
               << ") overrides MonMap::auth_allowed_ciphers (" << monmap->auth_allowed_ciphers << ")"
               << dendl;
    }
  }
}

// 合并显式禁选成员、拉伸模式失联成员和仲裁成员的当前席位。
void Monitor::set_elector_disallowed_leaders(bool allow_election)
{
  set<int> dl;
  // inherit dl from monmap
  // 禁选配置按名字持久化，每次换表都要重新解析席位。
  for (auto name : monmap->disallowed_leaders) {
    dl.insert(monmap->get_rank(name));
  } // unconditionally add stretch_marked_down_mons to the new dl copy
  for (auto name : monmap->stretch_marked_down_mons) {
    dl.insert(monmap->get_rank(name));
  } // add the tiebreaker_mon incase it is not in monmap->disallowed_leaders
  // 表内仲裁成员即使未显式列出，也要补入选举器的禁选集合。
  if (!monmap->tiebreaker_mon.empty() &&
      monmap->contains(monmap->tiebreaker_mon)) {
      dl.insert(monmap->get_rank(monmap->tiebreaker_mon));
  }

  bool disallowed_changed = elector.set_disallowed_leaders(dl);
  // 只有名单实际改变且当前允许改变外部状态时才请求新选举。
  if (disallowed_changed && allow_election) {
    elector.call_election();
  }
}

// 等待 OSDMap 可读后重新核对拉伸模式启用条件。
struct CMonEnableStretchMode : public Context {
  Monitor *m;
  CMonEnableStretchMode(Monitor *mon) : m(mon) {}
  // 回调只重新进入检查入口，不能凭等待结束直接切换模式。
  void finish(int r) {
    m->try_engage_stretch_mode();
  }
};
// 成员表和 OSDMap 都启用拉伸模式后才建立本机站点约束。
void Monitor::try_engage_stretch_mode()
{
  dout(20) << __func__ << dendl;
  // 已启用时无需重复检查并断开存量会话。
  if (stretch_mode_engaged) return;
  // 映射尚不可读时登记回调，避免从旧拓扑提取站点边界。
  if (!osdmon()->is_readable()) {
    dout(20) << "osdmon is not readable" << dendl;
    osdmon()->wait_for_readable_ctx(new CMonEnableStretchMode(this));
    return;
  }
  if (osdmon()->osdmap.stretch_mode_enabled &&
    monmap->stretch_mode_enabled) {
    dout(10) << "Engaging stretch mode!" << dendl;
    stretch_mode_engaged = true;
    // 把 OSDMap 指定的桶类型编号解析为成员位置使用的层级名。
    int32_t stretch_divider_id = osdmon()->osdmap.stretch_mode_bucket;
    stretch_bucket_divider = osdmon()->osdmap.
      crush->get_type_name(stretch_divider_id);
    // 新限制也要覆盖启用前已经建立的连接。
    disconnect_disallowed_stretch_sessions();
    // a zone lost while stretch mode was off was not looked for, and the
    // buckets found dead before it went off are stale
    // 清空旧故障记录后立即用当前选举结果重算站点状态。
    dead_mon_buckets.clear();
    do_stretch_mode_election_work();
  }
}
// 等待映射可读后重试停用，避免两张表更新不同步时提前撤销限制。
struct CMonDisableStretchMode : public Context {
  Monitor *m;
  CMonDisableStretchMode(Monitor *mon) : m(mon) {}
  void finish(int r) {
    m->try_disable_stretch_mode();
  }
};
// 确认两张表均关闭拉伸模式后清除本地拓扑与恢复标记。
void Monitor::try_disable_stretch_mode()
{
  dout(20) << __func__ << dendl;
  if (!stretch_mode_engaged) return;
  // 读不到 OSDMap 时保持原状态，交给可读回调重查。
  if (!osdmon()->is_readable()) {
    dout(20) << "osdmon is not readable" << dendl;
    osdmon()->wait_for_readable_ctx(new CMonDisableStretchMode(this));
    return;
  }
  if (!osdmon()->osdmap.stretch_mode_enabled &&
      !monmap->stretch_mode_enabled) {
    dout(10) << "Disabling stretch mode!" << dendl;
    stretch_mode_engaged = false;
    stretch_bucket_divider.clear();
    degraded_stretch_mode = false;
    recovering_stretch_mode = false;
  }

}

// 领导者按本届 quorum 的分布找出没有任何在组监视器的站点。
void Monitor::do_stretch_mode_election_work()
{
  dout(20) << __func__ << dendl;
  // 只有仍启用拉伸模式的领导者才可据此发起跨服务变更。
  if (!is_stretch_mode() ||
      !is_leader()) return;
  if (!monmap->stretch_mode_enabled) return;
  dout(20) << "checking for degraded stretch mode" << dendl;
  map<string, set<string>> old_dead_buckets;
  // 留下上轮故障集合用于比较，本轮重新统计所有站点。
  old_dead_buckets.swap(dead_mon_buckets);
  up_mon_buckets.clear();
  // identify if we've lost a CRUSH bucket, request OSDMonitor check for death
  map<string,set<string>> down_mon_buckets;
  // 遍历全表，以配置的 CRUSH 层级把成员归入站点。
  for (unsigned i = 0; i < monmap->size(); ++i) {
    const auto &mi = monmap->mon_info[monmap->get_name(i)];
    auto ci = mi.crush_loc.find(stretch_bucket_divider);
    ceph_assert(ci != mi.crush_loc.end());
    // 在组成员表明站点仍可见，缺席者先按站点收集名字。
    if (quorum.count(i)) {
      up_mon_buckets.insert(ci->second);
    } else {
      down_mon_buckets[ci->second].insert(mi.name);
    }
  }
  dout(20) << "prior dead_mon_buckets: " << old_dead_buckets
	   << "; down_mon_buckets: " << down_mon_buckets
	   << "; up_mon_buckets: " << up_mon_buckets << dendl;
  for (const auto& di : down_mon_buckets) {
    // 同一站点只要还有一名成员在组，就不能把整个站点判作失联。
    if (!up_mon_buckets.count(di.first)) {
      dead_mon_buckets[di.first] = di.second;
    }
  }
  dout(20) << "new dead_mon_buckets " << dead_mon_buckets << dendl;

  // 故障集合变化且数量没有减少时才重新评估降级，同数量换站点也算变化。
  if (dead_mon_buckets != old_dead_buckets &&
      dead_mon_buckets.size() >= old_dead_buckets.size()) {
    maybe_go_degraded_stretch_mode();
  }
}

// 等待回调不区分成功和重试，每次都从头核实降级前提。
struct CMonGoDegraded : public Context {
  Monitor *m;
  CMonGoDegraded(Monitor *mon) : m(mon) {}
  void finish(int r) {
    m->maybe_go_degraded_stretch_mode();
  }
};

// 延后执行的恢复请求需要重新检查当前领导者和故障集合。
struct CMonGoRecovery : public Context {
  Monitor *m;
  CMonGoRecovery(Monitor *mon) : m(mon) {}
  void finish(int r) {
    m->go_recovery_stretch_mode();
  }
};
// 从降级进入恢复前核对当前表、待提交表及两地可见性。
void Monitor::go_recovery_stretch_mode()
{
  dout(20) << __func__ << dendl;
  if (!is_stretch_mode()) return;
  if (!monmap->stretch_mode_enabled) return;
  // 待提交成员表正在关闭该模式时停止恢复流程。
  if (!monmon()->pending_map.stretch_mode_enabled) {
    dout(10) << __func__ << " aborting: stretch mode is pending disable" << dendl;
    return;
  }
  dout(20) << "is_leader(): " << is_leader() << dendl;
  // 等待期间可能换届，只有仍是领导者且处于降级而未恢复时才能继续。
  if (!is_leader()) return;
  dout(20) << "is_degraded_stretch_mode(): " << is_degraded_stretch_mode() << dendl;
  if (!is_degraded_stretch_mode()) return;
  dout(20) << "is_recovering_stretch_mode(): " << is_recovering_stretch_mode() << dendl;
  if (is_recovering_stretch_mode()) return;
  dout(20) << "dead_mon_buckets.size(): " << dead_mon_buckets.size() << dendl;
  dout(20) << "dead_mon_buckets: " << dead_mon_buckets << dendl;
  // 还有整站监视器失联时进入恢复违反调用前提。
  if (dead_mon_buckets.size()) {
    ceph_assert( 0 == "how did we try and do stretch recovery while we have dead monitor buckets?");
    // we can't recover if we are missing monitors in a zone!
    return;
  }
  
  // 先等映射可读，再等能提交恢复变更，每次唤醒都会重新检查上述条件。
  if (!osdmon()->is_readable()) {
    dout(20) << "osdmon is not readable" << dendl;
    osdmon()->wait_for_readable_ctx(new CMonGoRecovery(this));
    return;
  }

  if (!osdmon()->is_writeable()) {
    dout(20) << "osdmon is not writeable" << dendl;
    osdmon()->wait_for_writeable_ctx(new CMonGoRecovery(this));
    return;
  }
  // 将恢复提案交给维护数据放置状态的 OSDMonitor。
  osdmon()->trigger_recovery_stretch_mode();
}

// 恢复期间仍保留降级标记，直到健康转换完成。
void Monitor::set_recovery_stretch_mode()
{
  if (!is_stretch_mode()) return;
  degraded_stretch_mode = true;
  recovering_stretch_mode = true;
  osdmon()->set_recovery_stretch_mode();
}

// 把监视器失联站点与数据侧故障域交叉核对后再决定降级。
void Monitor::maybe_go_degraded_stretch_mode()
{
  dout(20) << __func__ << dendl;
  if (!is_stretch_mode()) return;
  if (!monmap->stretch_mode_enabled) return;
  // 已降级、角色已变或故障集合已清空时无需发起新变更。
  if (is_degraded_stretch_mode()) return;
  if (!is_leader()) return;
  if (dead_mon_buckets.empty()) return;
  // a new leader runs this before it has a pending MonMap
  // 先等成员表服务可写，再检查待提交表是否仍启用该模式。
  if (!monmon()->is_writeable()) {
    monmon()->wait_for_writeable_ctx(new CMonGoDegraded(this));
    return;
  }
  if (!monmon()->pending_map.stretch_mode_enabled) {
    dout(10) << __func__ << " aborting: stretch mode is pending disable" << dendl;
    return;
  }
  // 需要可读的 OSDMap 才能核对数据侧失联范围。
  if (!osdmon()->is_readable()) {
    osdmon()->wait_for_readable_ctx(new CMonGoDegraded(this));
    return;
  }
  ceph_assert(monmap->contains(monmap->tiebreaker_mon));
  // filter out the tiebreaker zone and check if remaining sites are down by OSDs too
  const auto &mi = monmap->mon_info[monmap->tiebreaker_mon];
  auto ci = mi.crush_loc.find(stretch_bucket_divider);
  map<string, set<string>> filtered_dead_buckets = dead_mon_buckets;
  // 排除仲裁站点，单独失去仲裁成员不能据此认定数据站点故障。
  filtered_dead_buckets.erase(ci->second);

  set<int> matched_down_buckets;
  set<string> matched_down_mons;
  // 由数据侧核实故障域，并返回匹配的桶编号和监视器名字。
  bool dead = osdmon()->check_for_dead_crush_zones(filtered_dead_buckets,
						   &matched_down_buckets,
						   &matched_down_mons);
  if (dead) {
    // 匹配后还要等两个服务都可写，回调重新计算而不沿用旧匹配结果。
    if (!osdmon()->is_writeable()) {
      dout(20) << "osdmon is not writeable" << dendl;
      osdmon()->wait_for_writeable_ctx(new CMonGoDegraded(this));
      return;
    }
    if (!monmon()->is_writeable()) {
      dout(20) << "monmon is not writeable" << dendl;
      monmon()->wait_for_writeable_ctx(new CMonGoDegraded(this));
      return;
    }
    // 只有两侧检查都通过才同时准备映射和成员表变更。
    trigger_degraded_stretch_mode(matched_down_mons, matched_down_buckets);
  }
}

// 协调两个可写服务发起降级，并同步本地运行状态。
void Monitor::trigger_degraded_stretch_mode(const set<string>& dead_mons,
					    const set<int>& dead_buckets)
{
  dout(20) << __func__ << dendl;
  if (!is_stretch_mode()) return;
  ceph_assert(osdmon()->is_writeable());
  ceph_assert(monmon()->is_writeable());

  // figure out which OSD zone(s) remains alive by removing
  // tiebreaker mon from up_mon_buckets
  set<string> live_zones = up_mon_buckets;
  ceph_assert(monmap->contains(monmap->tiebreaker_mon));
  const auto &mi = monmap->mon_info[monmap->tiebreaker_mon];
  auto ci = mi.crush_loc.find(stretch_bucket_divider);
  // 去掉仲裁站点后必须只剩一个存活数据站点，这是双站点实现的前提。
  live_zones.erase(ci->second);
  ceph_assert(live_zones.size() == 1); // only support 2 zones right now
  
  // 数据侧按桶调整放置，成员表侧按名称记录失联监视器。
  osdmon()->trigger_degraded_stretch_mode(dead_buckets, live_zones);
  monmon()->trigger_degraded_stretch_mode(dead_mons);
  set_degraded_stretch_mode();
}

// 本机进入降级时清除恢复中标记并通知数据侧服务。
void Monitor::set_degraded_stretch_mode()
{
  dout(20) << __func__ << dendl;
  if (!is_stretch_mode()) return;
  degraded_stretch_mode = true;
  recovering_stretch_mode = false;
  osdmon()->set_degraded_stretch_mode();
}

// 由可写通知重新触发健康转换的完整条件检查。
struct CMonGoHealthy : public Context {
  Monitor *m;
  CMonGoHealthy(Monitor *mon) : m(mon) {}
  void finish(int r) {
    m->trigger_healthy_stretch_mode();
  }
};


// 领导者在恢复阶段结束时协调两张表退出降级。
void Monitor::trigger_healthy_stretch_mode()
{
  dout(20) << __func__ << dendl;
  if (!is_stretch_mode()) return;
  if (!monmap->stretch_mode_enabled) return;
  // 待提交表若已准备关闭拉伸模式，就不再叠加健康变更。
  if (!monmon()->pending_map.stretch_mode_enabled) {
    dout(10) << __func__ << " aborting: stretch mode is pending disable" << dendl;
    return;
  }
  if (!is_degraded_stretch_mode()) return;
  if (!is_leader()) return;
  // 每次只在首个不可写的服务上登记等待，唤醒后重新核对角色和两边的可写性。
  if (!osdmon()->is_writeable()) {
    dout(20) << "osdmon is not writeable" << dendl;
    osdmon()->wait_for_writeable_ctx(new CMonGoHealthy(this));
    return;
  }
  if (!monmon()->is_writeable()) {
    dout(20) << "monmon is not writeable" << dendl;
    monmon()->wait_for_writeable_ctx(new CMonGoHealthy(this));
    return;
  }

  // 确认数据侧已经进入恢复阶段，才分别发起恢复健康的变更。
  ceph_assert(osdmon()->osdmap.recovering_stretch_mode);
  osdmon()->trigger_healthy_stretch_mode();
  monmon()->trigger_healthy_stretch_mode();
}

// 清除降级和恢复标记，使本机与数据侧回到正常模式。
void Monitor::set_healthy_stretch_mode()
{
  if (!is_stretch_mode()) return;
  degraded_stretch_mode = false;
  recovering_stretch_mode = false;
  osdmon()->set_healthy_stretch_mode();
}

// 对拉伸模式下的直连 OSD 会话检查是否与本机处于同一站点。
bool Monitor::session_stretch_allowed(MonSession *s, MonOpRequestRef& op)
{
  if (!is_stretch_mode()) return true;
  // 代理请求已由接入端检查，已验证或没有直连对象的会话也跳过。
  if (s->proxy_con) return true;
  if (s->validated_stretch_connection) return true;
  if (!s->con) return true;
  if (s->con->peer_is_osd()) {
    dout(20) << __func__ << "checking OSD session" << s << dendl;
    // okay, check the crush location
    int barrier_id = [&] {
      // 先把站点层级名解析为 CRUSH 类型，再沿 OSD 父链定位对应桶。
      auto type_id = osdmon()->osdmap.crush->get_validated_type_id(
	stretch_bucket_divider);
      ceph_assert(type_id.has_value());
      return *type_id;
    }();
    int osd_bucket_id = osdmon()->osdmap.crush->get_parent_of_type(s->con->peer_id,
								   barrier_id);
    // 从成员表取得本机在同一层级的位置，转为可直接比较的桶编号。
    const auto &mi = monmap->mon_info.find(name);
    ceph_assert(mi != monmap->mon_info.end());
    auto ci = mi->second.crush_loc.find(stretch_bucket_divider);
    ceph_assert(ci != mi->second.crush_loc.end());
    int mon_bucket_id = osdmon()->osdmap.crush->get_item_id(ci->second);
    
    // 跨站点连接必须断开，并在会话表锁内移除其代理记录和会话。
    if (osd_bucket_id != mon_bucket_id) {
      dout(5) << "discarding session " << *s
	      << " and sending OSD to matched zone" << dendl;
      s->con->mark_down();
      std::lock_guard l(session_map_lock);
      remove_session(s);
      // 清理存量会话时没有对应消息，仅在有当前操作时记录丢弃。
      if (op) {
	op->mark_zap();
      }
      return false;
    }
  }

  // 缓存通过检查的结果，后续来信不必重复查询拓扑。
  s->validated_stretch_connection = true;
  return true;
}

// 启用站点限制后遍历已有会话，主动断开不再允许的连接。
void Monitor::disconnect_disallowed_stretch_sessions()
{
  dout(20) << __func__ << dendl;
  MonOpRequestRef blank;
  auto i = session_map.sessions.begin();
  while (i != session_map.sessions.end()) {
    auto j = i;
    // 检查可能移除当前项，先保存下一项的位置再调用。
    ++i;
    session_stretch_allowed(*j, blank);
  }
}

// 在与换表更新共用的锁内取得当前服务算法编号。
int Monitor::get_service_cipher() const
{
  dout(30) << __func__ << dendl;
  int cipher;
  {
    std::lock_guard lock{cipher_mutex};
    cipher = my_service_cipher;
  }
  dout(30) << __func__ << ": = " << cipher << dendl;
  return cipher;
}

// 在允许列表更新所用的锁内完成查找，避免迭代器跨越列表替换。
bool Monitor::is_cipher_allowed(int cipher) const
{
  dout(30) << __func__ << ": " << CryptoManager::get_key_type_name(cipher) << dendl;
  bool found;
  {
    std::lock_guard lock{cipher_mutex};
    auto it = std::find(my_allowed_ciphers.begin(), my_allowed_ciphers.end(), cipher);
    found = (it != my_allowed_ciphers.end());
  }
  dout(30) << __func__ << ": = " << found << dendl;
  return found;
}

// 在锁内复制允许列表，调用者离开锁后仍持有独立快照。
std::vector<int> Monitor::get_ciphers_allowed() const
{
  dout(30) << __func__ << dendl;
  std::vector<int> ciphers;
  {
    std::lock_guard lock{cipher_mutex};
    ciphers = my_allowed_ciphers;
  }
  dout(30) << __func__ << ": = " << ciphers << dendl;
  return ciphers;
}
