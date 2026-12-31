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

#include "MDSDaemon.h"

#include <unistd.h>

#include "include/compat.h"
#include "include/Context.h"
#include "include/types.h"
#include "include/str_list.h"
#include "include/util.h"

#include "common/Clock.h"
#include "common/HeartbeatMap.h"
#include "common/Timer.h"
#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/entity_name.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/signal.h"
#include "common/version.h"

#include "global/signal_handler.h"
#include "log/Log.h"

#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MGenericMessage.h"
#include "messages/MMDSMap.h"
#include "messages/MMonCommand.h"
#include "messages/MRemoveSnaps.h"

#include "msg/Messenger.h"
#include "mon/MonClient.h"

#include "osdc/Objecter.h"

#include "MDSMap.h"
#include "MDSRank.h"

#include "Server.h"
#include "Locker.h"

#include "SnapServer.h"
#include "SnapClient.h"

#include "events/ESession.h"
#include "events/ESubtreeMap.h"

#include "auth/AuthAuthorizeHandler.h"
#include "auth/RotatingKeyRing.h"
#include "auth/KeyRing.h"

#include "messages/MRemoveSnaps.h"

#include "perfglue/cpu_profiler.h"
#include "perfglue/heap_profiler.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << name << ' '

using std::string;
using std::vector;
using TOPNSPC::common::cmd_getval;

// cons/des
// 先建立进程级通信和定时环境，等地图指定编号后才构造 rank。
MDSDaemon::MDSDaemon(std::string_view n, Messenger *m, MonClient *mc,
		     boost::asio::io_context& ioctx) :
  Dispatcher(m->cct),
  // 定时器持全局锁执行事件，使周期任务与地图更新互斥。
  timer(m->cct, mds_lock),
  gss_ktfile_client(m->cct->_conf.get_val<std::string>("gss_ktab_client_file")),
  // 信标在没有 rank 时也能用守护进程名向监视器报到。
  beacon(m->cct, mc, n),
  name(n),
  messenger(m),
  monc(mc),
  ioctx(ioctx),
  // 管理器客户端和日志客户端沿用监视器客户端维护的监视器地图。
  mgrc(m->cct, m, &mc->monmap),
  log_client(m->cct, messenger, &mc->monmap, LogClient::NO_FLAGS),
  starttime(mono_clock::now())
{
  // 原始启动参数由主程序在构造后、调用初始化前填入。
  orig_argc = 0;
  orig_argv = NULL;

  // 建立供守护进程及后续 rank 共用的日志通道。
  clog = log_client.create_channel();
  // 未配置路径时保留进程原有的密钥表查找方式。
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
    // 允许覆盖已有环境变量，确保后续客户端认证使用配置指定的文件。
    const int32_t set_result(setenv("KRB5_CLIENT_KTNAME", 
                                    gss_ktfile_client.c_str(), 1));
    // 设置失败时中止启动，避免默默沿用其他身份配置。
    ceph_assert(set_result == 0);
  }

  // 首份地图到来前也要给信标和版本比较提供有效的空图。
  mdsmap.reset(new MDSMap);
}

// 主程序判定可以显式清理后，在全局锁下释放本进程创建的 rank。
MDSDaemon::~MDSDaemon() {
  std::lock_guard lock(mds_lock);

  // 从未获分 rank 的待命进程在这里持有空指针。
  delete mds_rank;
  mds_rank = NULL;
}

// 把管理套接字收到的命令转交给守护进程，允许 rank 在稍后答复。
class MDSSocketHook : public AdminSocketHook {
  // 钩子借用守护进程，注销命令后由守护进程销毁钩子。
  MDSDaemon *mds;
public:
  // 注册时绑定当前实例，所有命令共用这个入口。
  explicit MDSSocketHook(MDSDaemon *m) : mds(m) {}
  // 同步入口无法承接延迟答复，误走此路径会直接中止。
  int call(
    std::string_view command,
    const cmdmap_t& cmdmap,
    const bufferlist&,
    Formatter *f,
    std::ostream& errss,
    ceph::buffer::list& out) override {
    ceph_abort("should go to call_async");
  }
  // 将输入缓冲区和完成回调一起交给命令分派器。
  void call_async(
    std::string_view command,
    const cmdmap_t& cmdmap,
    Formatter *f,
    const bufferlist& inbl,
    asok_finisher on_finish) override {
    // 由实际处理命令的一方决定何时调用完成回调。
    mds->asok_command(command, cmdmap, f, inbl, on_finish);
  }
};

// 先识别进程自身的命令，剩余命令交给已建立的 rank。
void MDSDaemon::asok_command(
  std::string_view command,
  const cmdmap_t& cmdmap,
  Formatter *f,
  const bufferlist& inbl,
  asok_finisher on_finish)
{
  dout(1) << "asok_command: " << command << " " << cmdmap
	  << " (starting...)" << dendl;

  // 未找到可接手的 rank 时保留此错误码交给完成回调。
  int r = -ENOSYS;
  bufferlist outbl;
  CachedStackStringStream css;
  auto& ss = *css;
  if (command == "status") {
    dump_status(f);
    r = 0;
  } else if (command == "lockup") {
    int64_t millisecs{};
    if (cmd_getval(cmdmap, "millisecs", millisecs)) {
      derr << "(lockup) sleeping with mds_lock for " << millisecs << dendl;
      std::lock_guard l(mds_lock);
      std::this_thread::sleep_for(std::chrono::milliseconds(millisecs));
      r = 0;
    } else {
      ss << "millisecs setting not found";
      r = -EINVAL;
    }
  } else if (command == "exit") {
    outbl.append("Exiting...\n");
    r = 0;
    std::thread t([this](){
		    // Wait a little to improve chances of caller getting
		    // our response before seeing us disappear from mdsmap
		    sleep(1);
		    std::lock_guard l(mds_lock);
                    derr << "Exiting due to admin socket command" << dendl;
		    suicide();
		  });
    t.detach();
  } else if (command == "respawn") {
    outbl.append("Respawning...\n");
    r = 0;
    std::thread t([this](){
		    // Wait a little to improve chances of caller getting
		    // our response before seeing us disappear from mdsmap
		    sleep(1);
		    std::lock_guard l(mds_lock);
		    respawn();
		  });
    t.detach();
  } else if (command == "heap") {
    if (!ceph_using_tcmalloc()) {
      ss << "not using tcmalloc";
      r = -EOPNOTSUPP;
    } else {
      string heapcmd;
      cmd_getval(cmdmap, "heapcmd", heapcmd);
      vector<string> heapcmd_vec;
      get_str_vec(heapcmd, heapcmd_vec);
      string value;
      if (cmd_getval(cmdmap, "value", value)) {
	heapcmd_vec.push_back(value);
      }
      std::stringstream outss;
      ceph_heap_profiler_handle_command(heapcmd_vec, outss);
      outbl.append(outss);
      r = 0;
    }
  } else if (command == "cpu_profiler") {
    string arg;
    cmd_getval(cmdmap, "arg", arg);
    vector<string> argvec;
    get_str_vec(arg, argvec);
    cpu_profiler_handle_command(argvec, ss);
    r = 0;
  } else {
    // 没有 rank 时只填写错误详情，末尾仍以初始的未实现错误答复。
    if (mds_rank == NULL) {
      dout(1) << "Can't run that command on an inactive MDS!" << dendl;
      f->dump_string("error", "mds_not_active");
    } else {
      try {
	// 导出、静默和隔离各自决定答复时点，转交后本层不能再次调用回调。
	mds_rank->handle_asok_command(command, cmdmap, f, inbl, on_finish);
	return;
      // 获取命令参数时抛出的类型错误在本层转为参数无效。
      } catch (const TOPNSPC::common::bad_cmd_get& e) {
	ss << e.what();
	r = -EINVAL;
      }
    }
  }
  // 只有本层处理完毕或转交失败的命令才走统一答复。
  on_finish(r, ss.str(), outbl);
}

void MDSDaemon::dump_status(Formatter *f)
{
  f->open_object_section("status");
  f->dump_stream("cluster_fsid") << monc->get_fsid();
  {
    // mdsmap is swapped out by handle_mds_map() and mds_rank is
    // created/destroyed, both under mds_lock -- hold it while
    // reading either of them.
    std::lock_guard l(mds_lock);
    if (mds_rank) {
      f->dump_int("whoami", mds_rank->get_nodeid());
    } else {
      f->dump_int("whoami", MDS_RANK_NONE);
    }

    f->dump_int("id", monc->get_global_id());
    f->dump_string("want_state", ceph_mds_state_name(beacon.get_want_state()));
    f->dump_string("state", ceph_mds_state_name(mdsmap->get_state_gid(mds_gid_t(
	      monc->get_global_id()))));
    if (mds_rank) {
      mds_rank->dump_status(f);
    }

    f->dump_unsigned("mdsmap_epoch", mdsmap->get_epoch());
    if (mds_rank) {
      f->dump_unsigned("osdmap_epoch", mds_rank->get_osd_epoch());
      f->dump_unsigned("osdmap_epoch_barrier", mds_rank->get_osd_epoch_barrier());
    } else {
      f->dump_unsigned("osdmap_epoch", 0);
      f->dump_unsigned("osdmap_epoch_barrier", 0);
    }
  }

  f->dump_float("uptime", get_uptime().count());

  {
    std::map<std::string, std::string> sysinfo;
    collect_sys_info(&sysinfo, cct);
    f->open_object_section("sysinfo");
    for (auto& [k, v] : sysinfo) {
      f->dump_string(k, v);
    }
    f->close_section();
  }

  if constexpr (std::endian::native == std::endian::little) {
    f->dump_string("endian", "little");
  } else if constexpr (std::endian::native == std::endian::big) {
    f->dump_string("endian", "big");
  } else {
    f->dump_string("endian", "mixed");
  }

  f->close_section(); // status
}

// 在全局锁外将命令绑定到同一个异步钩子。
void MDSDaemon::set_up_admin_socket()
{
  int r;
  AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
  // 重复安装会破坏按钩子统一注销的前提。
  ceph_assert(asok_hook == nullptr);
  asok_hook = new MDSSocketHook(this);
  r = admin_socket->register_command("status", asok_hook,
				     "high-level status of MDS");
  ceph_assert(r == 0);
  r = admin_socket->register_command("lockup "
				     "name=millisecs,type=CephInt,req=true,range=0"
                                     , asok_hook
				     , "sleep with mds_lock held (dev)");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_ops_in_flight", asok_hook,
				     "show the ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("ops "
				     "name=flags,type=CephChoices,strings=locks,n=N,req=false "
				     "name=path,type=CephString,req=false "
                                     ,asok_hook
				     ,"show the ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("op kill "
                                     "name=id,type=CephString,req=true",
				     asok_hook,
				     "kill op");
  ceph_assert(r == 0);
  r = admin_socket->register_command("op get "
				     "name=flags,type=CephChoices,strings=locks,n=N,req=false "
                                     "name=id,type=CephString,req=true",
				     asok_hook,
				     "get op");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocked_ops",
      asok_hook,
      "show the blocked ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_blocked_ops_count", 
      asok_hook,
      "show the count of blocked ops currently in flight");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_ops",
				     asok_hook,
				     "show recent ops");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_historic_ops_by_duration",
				     asok_hook,
				     "show recent ops, sorted by op duration");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump_export_states",
				     asok_hook,
				     "dump export states");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub_path name=path,type=CephString "
				     "name=scrubops,type=CephChoices,"
				     "strings=force|recursive|repair,n=N,req=false "
				     "name=tag,type=CephString,req=false",
                                     asok_hook,
                                     "scrub an inode and output results");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub start "
				     "name=path,type=CephString "
				     "name=scrubops,type=CephChoices,strings=force|recursive|repair|scrub_mdsdir,n=N,req=false "
				     "name=tag,type=CephString,req=false",
				     asok_hook,
				     "scrub and inode and output results");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub abort",
                                     asok_hook,
                                     "Abort in progress scrub operations(s)");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub pause",
                                     asok_hook,
                                     "Pause in progress scrub operations(s)");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub resume",
                                     asok_hook,
                                     "Resume paused scrub operations(s)");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub status",
                                     asok_hook,
                                     "Status of scrub operations(s)");
  ceph_assert(r == 0);
  r = admin_socket->register_command("scrub purge_status "
				     "name=tag,type=CephString,req=true",
                                     asok_hook,
                                     "Purge status of scrub tag|all");
  ceph_assert(r == 0);
  r = admin_socket->register_command("tag path name=path,type=CephString"
                                     " name=tag,type=CephString",
                                     asok_hook,
                                     "Apply scrub tag recursively");
   ceph_assert(r == 0);
  r = admin_socket->register_command("flush_path name=path,type=CephString",
                                     asok_hook,
                                     "flush an inode (and its dirfrags)");
  ceph_assert(r == 0);
  // rank 校验路径和目标后调用迁移器，即使只读缓存使迁移器提前返回，命令结果中的返回码也可为零。
  r = admin_socket->register_command("export dir "
                                     "name=path,type=CephString "
                                     "name=rank,type=CephInt",
                                     asok_hook,
                                     "migrate a subtree to named MDS");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump cache "
				     "name=path,type=CephString,req=false "
				     "name=timeout,type=CephInt,range=0,req=false",
                                     asok_hook,
                                     "dump metadata cache (optionally to a file)");
  ceph_assert(r == 0);
  r = admin_socket->register_command("cache drop "
				     "name=timeout,type=CephInt,range=0,req=false",
				     asok_hook,
				     "trim cache and optionally request client to release all caps and flush the journal");
  ceph_assert(r == 0);
  r = admin_socket->register_command("lock path"
                                     " name=path,type=CephString,req=true"
                                     " name=locks,type=CephString,n=N,req=false"
                                     " name=ap_dont_block,type=CephBool,req=false"
                                     " name=ap_freeze,type=CephBool,req=false"
                                     " name=await,type=CephBool,req=false"
                                     " name=lifetime,type=CephFloat,req=false"
				     ,asok_hook
				     ,"lock a path");
  ceph_assert(r == 0);
  r = admin_socket->register_command("cache status",
                                     asok_hook,
                                     "show cache status");
  ceph_assert(r == 0);
  // 默认允许先返回当前进度，指定等待时由静默操作的完成回调答复。
  r = admin_socket->register_command("quiesce path"
                                     " name=path,type=CephString,req=true"
                                     " name=await,type=CephBool,req=false"
				     ,asok_hook
				     ,"quiesce a subtree");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump tree "
				     "name=root,type=CephString,req=true "
				     "name=depth,type=CephInt,req=false "
				     "name=path,type=CephString,req=false ",
				     asok_hook,
				     "dump metadata cache for subtree");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump loads "
                                     "name=depth,type=CephInt,range=0,req=false",
                                     asok_hook,
                                     "dump metadata loads");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump phase times",
                                     asok_hook,
                                     "dump time spent in each upkeep phase, "
                                     "and mds_lock utilization");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump snaps name=server,type=CephChoices,strings=--server,req=false",
                                     asok_hook,
                                     "dump snapshots");
  ceph_assert(r == 0);
  r = admin_socket->register_command("session ls "
				     "name=cap_dump,type=CephBool,req=false "
		                     "name=filters,type=CephString,n=N,req=false ",
				     asok_hook,
				     "List client sessions based on a filter");
  ceph_assert(r == 0);
  r = admin_socket->register_command("client ls "
				     "name=cap_dump,type=CephBool,req=false "
		                     "name=filters,type=CephString,n=N,req=false ",
				     asok_hook,
				     "List client sessions based on a filter");
  ceph_assert(r == 0);
  r = admin_socket->register_command("session evict name=filters,type=CephString,n=N,req=true",
				     asok_hook,
				     "Evict client session(s) based on a filter");
  ceph_assert(r == 0);
  r = admin_socket->register_command("client evict name=filters,type=CephString,n=N,req=true",
				     asok_hook,
				     "Evict client session(s) based on a filter");
  ceph_assert(r == 0);
  r = admin_socket->register_command("session kill name=client_id,type=CephString",
				     asok_hook,
				     "Evict a client session by id");
  ceph_assert(r == 0);
  r = admin_socket->register_command("session config "
				     "name=client_id,type=CephInt,req=true "
				     "name=option,type=CephString,req=true "
				     "name=value,type=CephString,req=false ",
				     asok_hook,
				     "Config a CephFS client session");
  ceph_assert(r == 0);
  r = admin_socket->register_command("client config "
				     "name=client_id,type=CephInt,req=true "
				     "name=option,type=CephString,req=true "
				     "name=value,type=CephString,req=false ",
				     asok_hook,
				     "Config a CephFS client session");
  ceph_assert(r == 0);
  r = admin_socket->register_command("damage ls",
				     asok_hook,
				     "List detected metadata damage");
  ceph_assert(r == 0);
  r = admin_socket->register_command("damage rm "
				     "name=damage_id,type=CephInt",
				     asok_hook,
				     "Remove a damage table entry");
  ceph_assert(r == 0);
  r = admin_socket->register_command("osdmap barrier name=target_epoch,type=CephInt",
				     asok_hook,
				     "Wait until the MDS has this OSD map epoch");
  ceph_assert(r == 0);
  r = admin_socket->register_command("flush journal",
				     asok_hook,
				     "Flush the journal to the backing store");
  ceph_assert(r == 0);
  r = admin_socket->register_command("force_readonly",
				     asok_hook,
				     "Force MDS to read-only mode");
  ceph_assert(r == 0);
  r = admin_socket->register_command("get subtrees",
				     asok_hook,
				     "Return the subtree map");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dirfrag split "
                                     "name=path,type=CephString,req=true "
                                     "name=frag,type=CephString,req=true "
                                     "name=bits,type=CephInt,req=true ",
				     asok_hook,
				     "Fragment directory by path");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dirfrag merge "
                                     "name=path,type=CephString,req=true "
                                     "name=frag,type=CephString,req=true",
				     asok_hook,
				     "De-fragment directory by path");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dirfrag ls "
                                     "name=path,type=CephString,req=true",
				     asok_hook,
				     "List fragments in directory");
  ceph_assert(r == 0);
  r = admin_socket->register_command("openfiles ls",
                                     asok_hook,
                                     "List the opening files and their caps");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump inode "
                                     "name=number,type=CephInt,req=true",
				     asok_hook,
				     "dump inode by inode number");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump dir "
				     "name=path,type=CephString,req=true "
				     "name=dentry_dump,type=CephBool,req=false",
				     asok_hook,
				     "dump directory by path");
  ceph_assert(r == 0);
  r = admin_socket->register_command("exit",
				     asok_hook,
				     "Terminate this MDS");
  r = admin_socket->register_command("respawn",
				     asok_hook,
				     "Respawn this MDS");
  ceph_assert(r == 0);
  // 静默集合的操作互斥性和版本条件由 rank 与本地静默数据库处理。
  r = admin_socket->register_command("quiesce db "
                                     "name=roots,type=CephString,n=N,req=false "
                                     "-- "
                                     "name=set_id,type=CephString,req=false "
                                     "name=timeout,type=CephFloat,range=0,req=false "
                                     "name=expiration,type=CephFloat,range=0,req=false "
                                     "name=await_for,type=CephFloat,range=0,req=false "
                                     "name=await,type=CephBool,req=false "
                                     "name=if_version,type=CephInt,range=0,req=false "
                                     "name=include,type=CephBool,req=false "
                                     "name=exclude,type=CephBool,req=false "
                                     "name=reset,type=CephBool,req=false "
                                     "name=release,type=CephBool,req=false "
                                     "name=query,type=CephBool,req=false "
                                     "name=all,type=CephBool,req=false "
                                     "name=cancel,type=CephBool,req=false",
      asok_hook,
      "submit queries to the local QuiesceDbManager");
  ceph_assert(r == 0);
  // 启用隔离会发起内部目录请求，rank 通过跟踪器汇总副本答复。
  r = admin_socket->register_command("quarantine enable "
                                     "name=path,type=CephString,req=true",
                                     asok_hook,
                                     "submit queries to the QuarantineManager");
  ceph_assert(r == 0);
  // 解除隔离沿用相同的完成回调路径，但向内部请求传入删除操作。
  r = admin_socket->register_command("quarantine disable "
                                     "name=path,type=CephString,req=true",
                                     asok_hook,
                                     "submit queries to the QuarantineManager");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "heap " \
    "name=heapcmd,type=CephChoices,strings="				\
    "dump|start_profiler|stop_profiler|release|get_release_rate|set_release_rate|stats " \
    "name=value,type=CephString,req=false",
    asok_hook,
    "show heap usage info (available only if compiled with tcmalloc)");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "cpu_profiler " \
    "name=arg,type=CephChoices,strings=status|flush",
    asok_hook,
    "run cpu profiling on daemon");
  ceph_assert(r == 0);
  r = admin_socket->register_command(
    "dump stray",
    asok_hook,
    "dump stray folder content");
  ceph_assert(r == 0);
  r = admin_socket->register_command("dump qos",
                                     asok_hook,
                                     "dump qos info");
  ceph_assert(r == 0);
  r = admin_socket->register_command("qos set "
                                     "name=path,type=CephString,req=true "
                                     "name=reservation,type=CephInt,req=true "
                                     "name=weight,type=CephInt,req=true "
                                     "name=limit,type=CephInt,req=true",
                                     asok_hook,
                                     "set qos info");
  ceph_assert(r == 0);
  r = admin_socket->register_command("qos rm "
                                     "name=path,type=CephString,req=true",
                                     asok_hook,
                                     "rm qos info");
  ceph_assert(r == 0);
  r = admin_socket->register_command("qos get "
                                     "name=path,type=CephString,req=true",
                                     asok_hook,
                                     "get qos info");
  ceph_assert(r == 0);
}

// 停机时先撤销命令入口，再释放注册时借给套接字的钩子。
void MDSDaemon::clean_up_admin_socket()
{
  g_ceph_context->get_admin_socket()->unregister_commands(asok_hook);
  delete asok_hook;
  asok_hook = NULL;
}

// 认证成功后订阅集群地图并启动周期任务，实际角色由后续地图决定。
int MDSDaemon::init()
{
#ifdef _WIN32
  // Some file related flags and types are stubbed on Windows. In order to avoid
  // incorrect behavior, we're going to prevent the MDS from running on Windows
  // until those limitations are addressed. MDS clients, however, are allowed
  // to run on Windows.
  derr << "The Ceph MDS does not support running on Windows at the moment."
       << dendl;
  return -ENOSYS;
#endif // _WIN32

  dout(10) << "Dumping misc struct sizes:" << dendl;
  dout(10) << sizeof(MDSCacheObject) << "\tMDSCacheObject" << dendl;
  dout(10) << sizeof(CInode) << "\tCInode" << dendl;
  dout(10) << sizeof(elist<void*>::item) << "\telist<>::item" << dendl;
  dout(10) << sizeof(CInode::mempool_inode) << "\tinode" << dendl;
  dout(10) << sizeof(CInode::mempool_old_inode) << "\told_inode" << dendl;
  dout(10) << sizeof(nest_info_t) << "\tnest_info_t" << dendl;
  dout(10) << sizeof(frag_info_t) << "\tfrag_info_t" << dendl;
  dout(10) << sizeof(SimpleLock) << "\tSimpleLock" << dendl;
  dout(10) << sizeof(ScatterLock) << "\tScatterLock" << dendl;
  dout(10) << sizeof(CDentry) << "\tCDentry" << dendl;
  dout(10) << sizeof(elist<void*>::item) << "\telist<>::item" << dendl;
  dout(10) << sizeof(SimpleLock) << "\tSimpleLock" << dendl;
  dout(10) << sizeof(CDir) << "\tCDir" << dendl;
  dout(10) << sizeof(elist<void*>::item) << "\telist<>::item" << dendl;
  dout(10) << sizeof(fnode_t) << "\tfnode_t" << dendl;
  dout(10) << sizeof(nest_info_t) << "\tnest_info_t" << dendl;
  dout(10) << sizeof(frag_info_t) << "\tfrag_info_t" << dendl;
  dout(10) << sizeof(Capability) << "\tCapability" << dendl;
  dout(10) << sizeof(xlist<void*>::item) << "\txlist<>::item" << dendl;

  // Ensure beacons are processed ahead of most other dispatchers.
  // 让信标应答优先于需要等待全局锁的业务消息进入分派。
  messenger->add_dispatcher_head(&beacon, Dispatcher::PRIORITY_HIGH);
  // order last as MDSDaemon::ms_dispatch2 first acquires the mds_lock
  // 常规消息进入本分派器前，优先级更高的处理方有机会先消费它们。
  messenger->add_dispatcher_head(this, Dispatcher::PRIORITY_LOW);

  // init monc
  // 监视器会话复用主程序提供的通信对象。
  monc->set_messenger(messenger);

  // 声明后续需要与哪些类型的服务建立认证连接。
  monc->set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD |
                      CEPH_ENTITY_TYPE_MDS | CEPH_ENTITY_TYPE_MGR);
  int r = 0;
  // 先启动监视器客户端，再用它处理通信层的双向认证。
  r = monc->init();
  // 初始化失败也可能已有分派入口，持锁执行统一停机并保留原错误码。
  if (r < 0) {
    derr << "ERROR: failed to init monc: " << cpp_strerror(-r) << dendl;
    mds_lock.lock();
    suicide();
    mds_lock.unlock();
    return r;
  }

  // 出站和入站认证都由监视器客户端提供支持。
  messenger->set_auth_client(monc);
  messenger->set_auth_server(monc);
  // 将对端权限的快速校验交回本守护进程。
  monc->set_handle_authentication_dispatcher(this);

  // tell monc about log_client so it will know about mon session resets
  monc->set_log_client(&log_client);

  // 先完成监视器认证，后续才能按获配的全局标识在地图中查找自己。
  r = monc->authenticate();
  // 认证失败时在全局锁下关闭已启动的组件，不再申请地图订阅。
  if (r < 0) {
    derr << "ERROR: failed to authenticate: " << cpp_strerror(-r) << dendl;
    mds_lock.lock();
    suicide();
    mds_lock.unlock();
    return r;
  }

  // 计数器记录等待失败的次数，超时配置按秒用于每次等待。
  int rotating_auth_attempts = 0;
  auto rotating_auth_timeout =
    g_conf().get_val<int64_t>("rotating_keys_bootstrap_timeout");
  // 需要轮换密钥时等待其就绪，无需轮换的认证方式可直接通过。
  while (monc->wait_auth_rotating(rotating_auth_timeout) < 0) {
    // 每次失败先计数，未超过允许的重试次数就重新等待。
    if (++rotating_auth_attempts <= g_conf()->max_rotating_auth_attempts) {
      derr << "unable to obtain rotating service keys; retrying" << dendl;
      continue;
    }
    derr << "ERROR: failed to refresh rotating keys, "
         << "maximum retry time reached."
	 << " Maybe I have a clock skew against the monitors?" << dendl;
    // 重试耗尽后持锁停机，向主程序统一报告等待超时。
    std::lock_guard locker{mds_lock};
    suicide();
    return -ETIMEDOUT;
  }

  // 认证等待期间信号回调可能已停机，取锁后再判断能否订阅。
  mds_lock.lock();
  // 已请求退出时释放锁并正常结束初始化，避免重新启动后台工作。
  if (beacon.get_want_state() == CEPH_MDS_STATE_DNE) {
    dout(4) << __func__ << ": terminated already, dropping out" << dendl;
    mds_lock.unlock();
    return 0;
  }

  // 从版本零请求持续订阅，由监视器客户端发出更新后的订阅集合。
  monc->sub_want("mdsmap", 0, 0);
  monc->renew_subs();

  // 注册套接字命令前释放全局锁，避免与命令回调的取锁顺序相反。
  mds_lock.unlock();

  // Set up admin socket before taking mds_lock, so that ordering
  // is consistent (later we take mds_lock within asok callbacks)
  set_up_admin_socket();
  // 注册期间全局锁曾释放，启动定时器前必须再次查看期望状态。
  std::lock_guard locker{mds_lock};
  // 此处若已是退出状态则进入停机路径，不再启动信标。
  if (beacon.get_want_state() == MDSMap::STATE_DNE) {
    suicide();  // we could do something more graceful here
    dout(4) << __func__ << ": terminated already, dropping out" << dendl;
    return 0; 
  }

  // 启动定时线程后再安排首次周期任务。
  timer.init();

  // 信标从当前地图取得初始版本，通信身份先使用未分配编号。
  beacon.init(*mdsmap);
  messenger->set_myname(entity_name_t::MDS(MDS_RANK_NONE));

  // schedule tick
  // 即使暂时没有 rank 也要维持周期调度。
  reset_tick();
  return 0;
}

// 用单个事件句柄维护下一轮定时任务，调用方须持有全局锁。
void MDSDaemon::reset_tick()
{
  // cancel old
  // 尝试取消先前安排的事件，避免重新排期后留下两条周期任务链。
  if (tick_event) timer.cancel_event(tick_event);

  // schedule
  // 按配置的秒数从本次安排时刻起算，由定时器接管回调对象。
  tick_event = timer.add_event_after(
    g_conf()->mds_tick_interval,
    new LambdaContext([this](int) {
	// 回调直接读取 rank 指针，依赖定时器已取得全局锁。
	ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));
	tick();
      }));
}

// 待命和持有 rank 的进程共用这条周期回调。
void MDSDaemon::tick()
{
  // reschedule
  // 先排下一轮，使本轮无 rank 时也能继续等待角色变化。
  reset_tick();

  // Call through to subsystems' tick functions
  // 只有已创建的 rank 才有需要推进的缓存和迁移等后台工作。
  if (mds_rank) {
    mds_rank->tick();
  }
}

// 在消息分派锁内检查远端命令，只有校验失败才在这里直接回包。
void MDSDaemon::handle_command(const cref_t<MCommand> &m)
{
  // 暂持连接私有对象的引用，从中取出接收连接时绑定的会话。
  auto priv = m->get_connection()->get_priv();
  auto session = static_cast<Session *>(priv.get());
  // 重置通知可能抢先清掉会话，此时丢弃旧连接上排队的命令。
  if (!session) {
    // A closed tell session is cleared by ms_handle_reset() when the
    // socket faults. That reset is dispatched ahead of an MCommand
    // already queued on the connection, so priv is gone by the time
    // we run. The connection is already marked down, so a reply could
    // not be delivered anyway: drop the command. Clients abort one-shot
    // commands on the reset (-EPIPE) and resend the others on the new
    // session.
    dout(1) << __func__ << " no session on "
            << m->get_connection()->get_peer_socket_addr()
            << ", dropping command tid " << m->get_tid()
            << " after connection reset" << dendl;
    return;
  }

  int r = 0;
  cmdmap_t cmdmap;
  CachedStackStringStream css;
  auto& ss = *css;
  bufferlist outbl;

  // If someone is using a closed session for sending commands (e.g.
  // the ceph CLI) then we should feel free to clean up this connection
  // as soon as we've sent them a response.
  // 既要有会话状态变更记录，也要能在当前 rank 的会话表中查到同名项。
  const bool live_session =
    session->get_state_seq() > 0 &&
    mds_rank &&
    mds_rank->sessionmap.get_session(session->info.inst.name);

  // 不满足上述条件的连接只用于命令，不能按已打开的文件系统会话保留。
  if (!live_session) {
    // This session only existed to issue commands, so terminate it
    // as soon as we can.
    ceph_assert(session->is_closed());
    // 标记为可丢弃，让通信层在故障时无需为此命令维持可靠重连。
    session->get_connection()->mark_disposable();
  }
  // 释放临时引用，后续访问依赖连接仍持有会话且重置回调受同一把锁保护。
  priv.reset();

  // 即使尚未分配 rank，远端命令也必须通过全权授权检查。
  if (!session->auth_caps.allow_all()) {
    dout(1) << __func__
      << ": received command from client without `tell` capability: "
      << *m->get_connection()->peer_addrs << dendl;

    ss << "permission denied";
    r = -EACCES;
  // 已获授权但没有命令内容时直接返回参数错误。
  } else if (m->cmd.empty()) {
    r = -EINVAL;
    ss << "no command given";
  // 入队前校验命令格式，解析失败的说明随错误码一起发回。
  } else if (!TOPNSPC::common::cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    r = -EINVAL;
  } else {
    // 入队的是原始消息，后续执行和答复由管理套接字接管。
    cct->get_admin_socket()->queue_tell_command(m);
    return;
  }

  // 本地拒绝的命令沿原连接答复，用原事务编号关联请求。
  auto reply = make_message<MCommandReply>(r, ss.str());
  reply->set_tid(m->get_tid());
  reply->set_data(outbl);
  // 将应答所有权交给通信层，此处不等待对端确认。
  m->get_connection()->send_message2(std::move(reply));
}

// 在全局锁内替换地图，先处理进程身份变化，再交给对应的 rank 推进状态。
void MDSDaemon::handle_mds_map(const cref_t<MMDSMap> &m)
{
  version_t epoch = m->get_epoch();

  // is it new?
  // 只接纳严格递增的版本，避免迟到的旧图撤销已处理的角色变化。
  if (epoch <= mdsmap->get_epoch()) {
    dout(5) << "handle_mds_map old map epoch " << epoch << " <= "
            << mdsmap->get_epoch() << ", discarding" << dendl;
    return;
  }

  dout(1) << "Updating MDS map to version " << epoch << " from " << m->get_source() << dendl;

  // keep old map, for a moment
  std::unique_ptr<MDSMap> oldmap;
  // 旧图由局部指针保活，直到 rank 比较完两版中的成员和实例变化。
  oldmap.swap(mdsmap);

  // decode and process
  // rank 引用的是成员智能指针，后续分派从这里读取新图。
  mdsmap.reset(new MDSMap);
  mdsmap->decode(m->get_encoded());

  // 推进客户端的订阅版本，这一步还没有验证本进程能否按新图写入。
  monc->sub_got("mdsmap", mdsmap->get_epoch());

  // verify compatset
  // 用当前二进制支持的完整特性集检查新图要求。
  CompatSet mdsmap_compat(MDSMap::get_compat_set_all());
  dout(10) << "     my compat " << mdsmap_compat << dendl;
  dout(10) << " mdsmap compat " << mdsmap->compat << dendl;
  // 缺少写入所需的兼容特性时直接停机，不能再用旧图执行业务。
  if (!mdsmap_compat.writeable(mdsmap->compat)) {
    dout(0) << "handle_mds_map mdsmap compatset " << mdsmap->compat
	    << " not writeable with daemon features " << mdsmap_compat
	    << ", killing myself" << dendl;
    suicide();
    return;
  }

  // Calculate my effective rank (either my owned rank or the rank I'm following if STATE_STANDBY_REPLAY
  const auto addrs = messenger->get_myaddrs();
  // 两版地图都以本次认证的全局标识查找，避免把同编号的其他实例当成自己。
  const auto myid = monc->get_global_id();
  const auto mygid = mds_gid_t(myid);
  // 跟随回放的待命实例也能得到编号，不能据此判定它已接管服务。
  const auto whoami = mdsmap->get_rank_gid(mygid);
  // 查不到该实例时状态为 NULL，结合前一版才能区分尚未加入和刚被移除。
  const auto old_state = oldmap->get_state_gid(mygid);
  const auto new_state = mdsmap->get_state_gid(mygid);
  const auto incarnation = mdsmap->get_inc_gid(mygid);
  dout(10) << "my gid is " << myid << dendl;
  dout(10) << "map says I am mds." << whoami << "." << incarnation
	   << " state " << ceph_mds_state_name(new_state) << dendl;
  dout(10) << "msgr says I am " << addrs << dendl;

  // If we're removed from the MDSMap, stop all processing.
  using DS = MDSMap::DaemonState;
  // 曾在图中而现在消失时重启进程，禁止沿用已失效的实例身份。
  if (old_state != DS::STATE_NULL && new_state == DS::STATE_NULL) {
    const auto& oldinfo = oldmap->get_info_gid(mygid);
    dout(1) << "Map removed me " << oldinfo
            << " from cluster; respawning! See cluster/monitor logs for details." << dendl;
    respawn();
  }

  // 首次入图即可初始化管理器客户端，无需等到成为活跃 rank。
  if (old_state == DS::STATE_NULL && new_state != DS::STATE_NULL) {
    /* The MDS has been added to the FSMap, now we can init the MgrClient */
    mgrc.init();
    // 先接入消息分派，再订阅驱动管理器连接的地图。
    messenger->add_dispatcher_tail(&mgrc);
    monc->sub_want("mgrmap", 0, 0);
    monc->renew_subs(); /* MgrMap receipt drives connection to ceph-mgr */
  }

  // mark down any failed peers
  // 逐个检查旧图中的实例，即使编号已被复用也能按全局标识发现旧实例退出。
  for (const auto& [gid, info] : oldmap->get_mds_info()) {
    if (mdsmap->get_mds_info().count(gid) == 0) {
      dout(10) << " peer mds gid " << gid << " removed from map" << dendl;
      // 用旧图保存的地址断开连接，迁移中的请求由 rank 另行判定如何收尾。
      messenger->mark_down_addrs(info.addrs);
    }
  }

  // 没有编号时只维护进程的待命状态，不创建缓存和迁移器。
  if (whoami == MDS_RANK_NONE) {
    // We do not hold a rank:
    dout(10) <<  __func__ << ": handling map in rankless mode" << dendl;

    // 普通待命可以持续多个版本，首次获此状态时才切换信标。
    if (new_state == DS::STATE_STANDBY) {
      /* Note: STATE_BOOT is never an actual state in the FSMap. The Monitors
       * generally mark a new MDS as STANDBY (although it's possible to
       * immediately be assigned a rank).
       */
      // 从未入图转为待命后，后续信标按监视器分配的状态报告。
      if (old_state == DS::STATE_NULL) {
        dout(1) << "Monitors have assigned me to become a standby" << dendl;
        beacon.set_want_state(*mdsmap, new_state);
      } else if (old_state == DS::STATE_STANDBY) {
        dout(5) << "I am still standby" << dendl;
      }
    // 两版都没有本实例时继续以启动状态等待，不能当成被移除。
    } else if (new_state == DS::STATE_NULL) {
      /* We are not in the MDSMap yet! Keep waiting: */
      ceph_assert(beacon.get_want_state() == DS::STATE_BOOT);
      dout(10) << "not in map yet" << dendl;
    } else {
      /* We moved to standby somehow from another state */
      // 无编号却处于其他状态违反了此分支的角色约束。
      ceph_abort("invalid transition to standby");
    }
  } else {
    // Did we already hold a different rank?  MDSMonitor shouldn't try
    // to change that out from under me!
    // 已建 rank 的缓存和日志绑定原编号，编号突变时只能重启。
    if (mds_rank && whoami != mds_rank->get_nodeid()) {
      derr << "Invalid rank transition " << mds_rank->get_nodeid() << "->"
           << whoami << dendl;
      respawn();
    }

    // Did I previously not hold a rank?  Initialize!
    // 首次收到带编号的地图才创建分派器，同编号后续更新复用原有状态。
    if (mds_rank == NULL) {
      // 共享全局锁、定时器和地图指针，让 rank 在同一临界区读取本轮更新。
      mds_rank = new MDSRankDispatcher(whoami, mds_lock, clog,
          timer, beacon, mdsmap, messenger, monc, &mgrc,
          // 分别交给 rank 重启和停机回调，前者不返回，后者关闭子系统后返回。
          new LambdaContext([this](int r){respawn();}),
          new LambdaContext([this](int r){suicide();}),
	  ioctx);
      dout(10) <<  __func__ << ": initializing MDS rank "
               << mds_rank->get_nodeid() << dendl;
      // 先启动 rank 的后台处理设施，再让它消费触发创建的这份地图。
      mds_rank->init();
    }

    // MDSRank is active: let him process the map, we have no say.
    dout(10) <<  __func__ << ": handling map as rank "
             << mds_rank->get_nodeid() << dendl;
    // rank 对照旧图识别故障，导出方失效时迁移器会保留已进入确认阶段的导入，等待判定权威归属。
    // 同一次地图处理还会更新静默集合的成员视图，集群降级时静默数据库的领导者会发起全部取消请求。
    mds_rank->handle_mds_map(m, *oldmap);
  }

  // 将已处理的版本同步给信标，供后续报告使用。
  beacon.notify_mdsmap(*mdsmap);
}

// 中断和终止信号都通过同一条持锁停机路径收尾。
void MDSDaemon::handle_signal(int signum)
{
  ceph_assert(signum == SIGINT || signum == SIGTERM);
  derr << "*** got signal " << sig_str(signum) << " ***" << dendl;
  {
    // 与消息分派串行检查停机标志，防止在等待信标应答期间重复拆除。
    std::lock_guard l(mds_lock);
    if (stopping) {
      return;
    }
    // 进入停机时和返回时都持锁，由外层守卫最终释放。
    suicide();
  }
}

// 先封住新业务，再通知监视器并按有无 rank 选择清理路径。
void MDSDaemon::suicide()
{
  ceph_assert(ceph_mutex_is_locked(mds_lock));
  
  // make sure we don't suicide twice
  // 重复进入会二次关闭子系统，必须先在锁内标记正在停止。
  ceph_assert(stopping == false);
  stopping = true;

  dout(1) << "suicide! Wanted state "
          << ceph_mds_state_name(beacon.get_want_state()) << dendl;

  // 早期启动失败可能还没有周期事件，有事件时先取消以免再次排期。
  if (tick_event) {
    timer.cancel_event(tick_event);
    tick_event = 0;
  }

  // 撤销命令入口，停止接收新的管理请求。
  clean_up_admin_socket();

  // Notify the Monitors (MDSMonitor) that we're dying, so that it doesn't have
  // to wait for us to go laggy. Only do this if we're actually in the MDSMap,
  // because otherwise the MDSMonitor will drop our message.
  // 先把期望状态改为退出，随后发出的信标才携带这一状态。
  beacon.set_want_state(*mdsmap, MDSMap::STATE_DNE);

  /* Unlock the mds_lock while waiting for beacon ACK to avoid a
   * deadlock with the dispatcher thread which may try to acquire
   * mds_lock, preventing it from receiving the beacon ACK.
   */
  // 等待期间允许分派线程通过全局锁，普通消息会看到已设置的停机标志。
  mds_lock.unlock();

  // 只有当前地图仍包含本实例时才主动报告退出。
  if (!mdsmap->is_dne_gid(mds_gid_t(monc->get_global_id()))) {
    // 等待预算为一秒，未收到确认也继续关闭，不能无限依赖监视器。
    beacon.send_and_wait(1);
  }
  // 结束信标发送后再拆除它使用的通信设施。
  beacon.shutdown();

  // 尚未入图的进程可能从未启动管理器客户端。
  if (mgrc.is_initialized())
    mgrc.shutdown();

  // 恢复调用方的持锁约定，再访问 rank 并关闭剩余组件。
  mds_lock.lock();

  if (mds_rank) {
    // rank 负责关闭日志、缓存、静默代理及共享的定时和通信组件。
    mds_rank->shutdown();
  } else {
    // 无 rank 代管时自行停止定时器，再关闭监视器客户端和消息传输。
    timer.shutdown();

    monc->shutdown();
    messenger->shutdown();
  }
}

// 用原始启动参数替换当前进程映像，旧实例的调用栈不能继续执行。
void MDSDaemon::respawn()
{
  // --- WARNING TO FUTURE COPY/PASTERS ---
  // You must also add a call like
  //
  //   ceph_pthread_setname(pthread_self(), "ceph-mds");
  //
  // to main() so that /proc/$pid/stat field 2 contains "(ceph-mds)"
  // instead of "(exe)", so that killall (and log rotation) will work.

  dout(1) << "respawn!" << dendl;

  /* Dump recent in case the MDS was stuck doing something which caused it to
   * be removed from the MDSMap leading to respawn. */
  g_ceph_context->_log->dump_recent();

  /* valgrind can't handle execve; just exit and let QA infra restart */
  if (g_conf().get_val<bool>("mds_valgrind_exit")) {
    _exit(0);
  }

  // 为原有参数和末尾空指针预留空间。
  char *new_argv[orig_argc+1];
  dout(1) << " e: '" << orig_argv[0] << "'" << dendl;
  // 逐项借用主程序保留的字符串，维持原始顺序和程序名。
  for (int i=0; i<orig_argc; i++) {
    new_argv[i] = (char *)orig_argv[i];
    dout(1) << " " << i << ": '" << orig_argv[i] << "'" << dendl;
  }
  // 显式终止参数数组，供后面的进程替换调用读取。
  new_argv[orig_argc] = NULL;

  /* Determine the path to exec. Re-executing the image we are running would
   * pair it with libraries an upgrade has replaced.
   */
  char exe_path[PATH_MAX] = "";
  // 优先定位当前安装的可执行文件，以便与升级后的库配套。
  if (get_respawn_exe_path(exe_path, sizeof(exe_path)) < 0) {
    /* Print CWD for the user's interest */
    char buf[PATH_MAX];
    char *cwd = getcwd(buf, sizeof(buf));
    ceph_assert(cwd);
    dout(1) << " cwd " << cwd << dendl;

    /* Fall back to a best-effort: just running in our CWD */
    // 路径解析失败时沿用启动时的程序名，相对路径将按当前工作目录解释。
    strncpy(exe_path, orig_argv[0], PATH_MAX-1);
  }

  dout(1) << " exe_path " << exe_path << dendl;

  // 执行新程序前解除信号屏蔽，避免新实例继承调用线程的屏蔽设置。
  unblock_all_signals(NULL);
  // 成功时从新程序入口重新启动，只有失败才会执行下面的错误处理。
  execv(exe_path, new_argv);

  dout(0) << "respawn execv " << exe_path
	  << " failed with " << cpp_strerror(errno) << dendl;

  // We have to assert out here, because suicide() returns, and callers
  // to respawn expect it never to return.
  // 无法替换进程时直接中止，避免回到已经失效的 rank。
  ceph_abort();
}



// 所有进入守护进程的普通消息先在同一把锁下检查停机和角色状态。
Dispatcher::dispatch_result_t MDSDaemon::ms_dispatch2(const ref_t<Message> &m)
{
  dout(25) << __func__ << ": processing " << m << dendl;
  // 将检查、取用 rank 和实际分派放在同一临界区，避免跨越地图切换。
  std::lock_guard l(mds_lock);
  // 停机已开始时返回未接手，让分派链有机会继续检查。
  if (stopping) {
    return false;
  }

  // Drop out early if shutting down
  // 若到达此处时信标已要求退出，则将消息当作已消费并丢弃。
  if (beacon.get_want_state() == CEPH_MDS_STATE_DNE) {
    dout(10) << " stopping, discarding " << *m << dendl;
    return true;
  }

  // First see if it's a daemon message
  // 优先处理地图和命令等进程级消息，首份地图本身就可能创建 rank。
  const bool handled_core = handle_core_message(m);
  if (handled_core) {
    return true;
  }

  // Not core, try it as a rank message
  // 迁移协议和静默协作消息由 rank 继续按类型分派。
  if (mds_rank) {
    return mds_rank->ms_dispatch(m);
  } else {
    // 尚无 rank 时不在此处缓存或重放未识别的消息。
    return false;
  }
}

/*
 * high priority messages we always process
 */

// 有连接但对端类型不匹配时直接返回已消费，避免越过过滤后再下交 rank。
#define ALLOW_MESSAGES_FROM(peers)                                      \
  do {                                                                  \
    if (m->get_connection() && (m->get_connection()->get_peer_type() & (peers)) == 0) { \
      dout(0) << __FILE__ << "." << __LINE__ << ": filtered out request, peer=" \
              << m->get_connection()->get_peer_type() << " allowing="   \
              << #peers << " message=" << *m << dendl;                  \
      return true;                                                      \
    }                                                                   \
  } while (0)

// 按消息类型选择允许的来源和处理者，只有未匹配的类型才交回外层分派。
bool MDSDaemon::handle_core_message(const cref_t<Message> &m)
{
  switch (m->get_type()) {
  case CEPH_MSG_MON_MAP:
    // 监视器地图只核对来源，本层无需再更新文件系统角色。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MON);
    break;

    // MDS
  case CEPH_MSG_MDS_MAP:
    // 既允许监视器直接下发，也允许其他元数据服务器转送地图。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_MDS);
    handle_mds_map(ref_cast<MMDSMap>(m));
    break;

  case MSG_REMOVE_SNAPS:
    // 快照移除回报只接受监视器来源。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MON);
    // 这里依赖已有 rank，快照服务仅将仍待清理且获确认的条目提交表日志，日志回调再更新表。
    mds_rank->snapserver->handle_remove_snaps(ref_cast<MRemoveSnaps>(m));
    break;

    // OSD
  case MSG_COMMAND:
    // 远端命令依靠连接会话的权限检查决定是否入队。
    handle_command(ref_cast<MCommand>(m));
    break;
  case CEPH_MSG_OSD_MAP:
    // 存储集群地图可来自监视器或存储节点。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);

    // 尚无 rank 时只消费通知，rank 初始化时会主动检查存储集群地图。
    if (mds_rank) {
      // 活跃的表服务会检查快照清理进度，客户端封禁则还受回放阶段约束。
      mds_rank->handle_osd_map();
    }
    break;

  case MSG_MON_COMMAND:
    // 旧版监视器转送的命令即便来源正确也只记录并丢弃。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MON);
    clog->warn() << "dropping `mds tell` command from legacy monitor";
    break;

  default:
    // 未识别的消息保留给 rank 或其他分派器。
    return false;
  }
  return true;
}

// 主动连出时无需像接收入站连接那样绑定客户端会话。
void MDSDaemon::ms_handle_connect(Connection *con)
{
}

// 本地连接故障时清除已关闭会话的绑定，保留仍在使用的会话。
bool MDSDaemon::ms_handle_reset(Connection *con)
{
  // 其他类型的对端不走客户端会话回收路径。
  if (con->get_peer_type() != CEPH_ENTITY_TYPE_CLIENT)
    return false;

  // 与接收连接和取用命令会话的路径互斥，取锁后先排除停机。
  std::lock_guard l(mds_lock);
  if (stopping) {
    return false;
  }
  dout(5) << "ms_handle_reset on " << con->get_peer_socket_addr() << dendl;
  // 信标已要求退出时不再操作连接。
  if (beacon.get_want_state() == CEPH_MDS_STATE_DNE)
    return false;

  // 暂持会话引用，避免清空连接私有指针时对象提前释放。
  auto priv = con->get_priv();
  if (auto session = static_cast<Session *>(priv.get()); session) {
    // 仅关闭态会话可以随故障连接一起丢弃。
    if (session->is_closed()) {
      dout(3) << "ms_handle_reset closing connection for session " << session->info.inst << dendl;
      // 先停用连接再解绑，排队的命令随后会发现会话已消失。
      con->mark_down();
      con->set_priv(nullptr);
    }
  } else {
    // 本地故障即使发生在绑定会话之前也要停用连接。
    con->mark_down();
  }
  // 清理了本层引用仍返回未接管，允许其他分派器处理重置。
  return false;
}


// 对端重置时只清理明确关联了关闭态会话的客户端连接。
void MDSDaemon::ms_handle_remote_reset(Connection *con)
{
  // 非客户端连接无需在这里查找会话。
  if (con->get_peer_type() != CEPH_ENTITY_TYPE_CLIENT)
    return;

  // 持锁读取会话状态，避免与新连接绑定和停机交错。
  std::lock_guard l(mds_lock);
  if (stopping) {
    return;
  }

  dout(5) << "ms_handle_remote_reset on " << con->get_peer_socket_addr() << dendl;
  // 已经准备退出时跳过对端重置通知。
  if (beacon.get_want_state() == CEPH_MDS_STATE_DNE)
    return;

  auto priv = con->get_priv();
  // 没有会话绑定时直接结束，此路径不会主动停用空连接。
  if (auto session = static_cast<Session *>(priv.get()); session) {
    // 保留未关闭的会话，只拆除已关闭会话与旧连接的关联。
    if (session->is_closed()) {
      dout(3) << "ms_handle_remote_reset closing connection for session " << session->info.inst << dendl;
      con->mark_down();
      // 解除连接对会话的引用，局部引用在离开作用域时释放。
      con->set_priv(nullptr);
    }
  }
}

// 对端拒绝建连时交回通信层继续分派。
bool MDSDaemon::ms_handle_refused(Connection *con)
{
  // do nothing for now
  return false;
}

// 将认证结果转换为会话可用的权限规则，分别检查编码和规则语法。
bool MDSDaemon::parse_caps(const AuthCapsInfo& info, MDSAuthCaps& caps)
{
  // 复用已有会话时先清空上次授权，避免解码失败仍继承旧权限。
  caps.clear();
  // 全权标志可直接构造无限制权限，无需解码规则字符串。
  if (info.allow_all) {
    caps.set_allow_all();
    return true;
  } else {
    auto it = info.caps.begin();
    string auth_cap_str;
    try {
      // 先从二进制缓冲区取出权限文本，编码损坏时向认证调用方返回失败。
      decode(auth_cap_str, it);
    } catch (const buffer::error& e) {
      dout(1) << __func__ << ": cannot decode auth caps buffer of length " << info.caps.length() << dendl;
      return false;
    }

    dout(10) << __func__ << ": parsing auth_cap_str='" << auth_cap_str << "'" << dendl;
    CachedStackStringStream cs;
    // 文本解码成功仍需通过规则解析，语法错误同样不能通过快速认证。
    if (caps.parse(auth_cap_str, cs.get())) {
      return true;
    } else {
      dout(1) << __func__ << ": auth cap parse error: " << cs->strv() << " parsing '" << auth_cap_str << "'" << dendl;
      return false;
    }
  }
}

// 快速认证只在栈上试解析权限，无需持全局锁或修改共享会话。
bool MDSDaemon::ms_handle_fast_authentication(Connection *con)
{
  /* N.B. without mds_lock! */
  MDSAuthCaps caps;
  return parse_caps(con->get_peer_caps_info(), caps);
}

// 接收连接时建立双向关联，重连还要将会话积压的消息转到新连接。
void MDSDaemon::ms_handle_accept(Connection *con)
{
  // 按对端类型与全局标识组合查找键，地址变化不影响会话匹配。
  entity_name_t n(con->get_peer_type(), con->get_peer_global_id());
  // 锁住会话查找和换绑过程，停机后不再为新连接分配对象。
  std::lock_guard l(mds_lock);
  if (stopping) {
    return;
  }

  // We allow connections and assign Session instances to connections
  // even if we have not been assigned a rank, because clients with
  // "allow *" are allowed to connect and do 'tell' operations before
  // we have a rank.
  Session *s = NULL;
  // 已有 rank 才能从会话表识别重连，否则仍可接受全权命令连接。
  if (mds_rank) {
    // If we do hold a rank, see if this is an existing client establishing
    // a new connection, rather than a new client
    s = mds_rank->sessionmap.get_session(n);
  }

  // Wire up a Session* to this connection
  // It doesn't go into a SessionMap instance until it sends an explicit
  // request to open a session (initial state of Session is `closed`)
  // 未匹配到会话时先创建关闭态对象，显式打开请求到来后才进入会话表。
  if (!s) {
    s = new Session(con);
    dout(10) << " new session " << s << " for " << s->info.inst
	     << " con " << con << dendl;
    // 将新对象的初始引用交给连接，构造引用指针时不再额外增加计数。
    con->set_priv(RefCountedPtr{s, false});
    if (mds_rank) {
      // 有 rank 时唤醒只要求任一客户端连接就绪的等待者。
      mds_rank->kick_waiters_for_any_client_connection();
    }
  } else {
    dout(10) << " existing session " << s << " for " << s->info.inst
	     << " existing con " << s->get_connection()
	     << ", new/authorizing con " << con << dendl;
    // 复用表中会话时为新连接另取一份引用。
    con->set_priv(RefCountedPtr{s});
  }

  // 用本次认证结果重新填充会话权限，快速认证阶段的临时对象没有保留。
  parse_caps(con->get_peer_caps_info(), s->auth_caps);

  dout(10) << "ms_handle_accept " << con->get_peer_socket_addr() << " con " << con << " session " << s << dendl;
  if (s) {
    // 只有会话记录的连接发生变化时才需要换绑并发送积压消息。
    if (s->get_connection() != con) {
      dout(10) << " session connection " << s->get_connection()
	       << " -> " << con << dendl;
      // 先更新会话的发送目标，后续发送才能沿新连接进行。
      s->set_connection(con);

      // send out any queued messages
      // 按排队顺序逐条移交给通信层，出队只表示已交付发送接口。
      while (!s->preopen_out_queue.empty()) {
	con->send_message2(std::move(s->preopen_out_queue.front()));
	s->preopen_out_queue.pop_front();
      }
    }
  }
}

// 主程序等停机路径离开全局锁后，据此判断能否显式释放对象。
bool MDSDaemon::is_clean_shutdown()
{
  if (mds_rank) {
    // 曾建立 rank 时要求其已进入停止状态，仅设置进程停机标志并不充分。
    return mds_rank->is_stopped();
  } else {
    // 没有 rank 就没有需要等待其停止的元数据子系统。
    return true;
  }
}
