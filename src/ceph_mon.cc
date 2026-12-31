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

#include <sys/types.h>
#include <sys/stat.h>
#include <dirent.h>
#include <fcntl.h>

#include <iostream>
#include <optional>
#include <sstream>
#include <string>

#include "common/config.h"
#include "include/ceph_features.h"
#include "include/util.h" // for ceph_data_stats_t

#include "mon/MonMap.h"
#include "mon/Monitor.h"
#include "mon/MonitorDBStore.h"
#include "mon/MonClient.h"

#include "msg/Messenger.h"

#include "include/CompatSet.h"

#include "common/ceph_argparse.h"
#include "common/debug.h"
#include "common/pick_address.h"
#include "common/JSONFormatter.h"
#include "common/Throttle.h"
#include "common/Timer.h"
#include "common/errno.h"
#include "common/strtol.h"
#include "common/Preforker.h"

#include "global/global_init.h"
#include "global/signal_handler.h"

#include "perfglue/heap_profiler.h"

#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_mon

using std::cerr;
using std::cout;
using std::list;
using std::map;
using std::ostringstream;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::JSONFormatter;

// 异步信号回调借用主流程创建的实例，销毁前须先停掉信号处理线程。
Monitor *mon = NULL;


// 将重开日志和停机请求转交给持有服务状态的 Monitor。
void handle_mon_signal(int signum)
{
  // 尚未构造实例时没有可接收信号的对象。
  if (mon)
    // SIGHUP 重开日志，SIGINT 和 SIGTERM 进入 shutdown。
    mon->handle_signal(signum);
}


// 从本地库选出启动探测用的成员图编码，选中暂存图不会推进提交版本。
int obtain_monmap(MonitorDBStore &store, bufferlist &bl)
{
  dout(10) << __func__ << dendl;
  /*
   * the monmap may be in one of three places:
   *  'mon_sync:temp_newer_monmap' - stashed newer map for bootstrap
   *  'monmap:<latest_version_no>' - the monmap we'd really like to have
   *  'mon_sync:latest_monmap'     - last monmap backed up for the last sync
   *  'mkfs:monmap'                - a monmap resulting from mkfs
   */

  // 先找成员图服务自己的提交指针，不能拿共享 Paxos 日志版本来索引。
  if (store.exists("monmap", "last_committed")) {
    version_t latest_ver = store.get("monmap", "last_committed");
    // 指针尚在而对应版本缺失时也要走下面的恢复路径。
    if (store.exists("monmap", latest_ver)) {
      // 直接把已提交版本读入输出，暂存图必须更新才会替换它。
      int err = store.get("monmap", latest_ver, bl);
      // 已确认存在的键必须能读出非空内容，违反约束会断言失败。
      ceph_assert(err == 0);
      ceph_assert(bl.length() > 0);
      dout(10) << __func__ << " read last committed monmap ver "
               << latest_ver << dendl;

      // see if there is stashed newer map (see bootstrap())
      if (store.exists("mon_sync", "temp_newer_monmap")) {
	// 单独读取 bootstrap 暂存的图，比较前保留已提交的原始编码。
	bufferlist bl2;
	int err = store.get("mon_sync", "temp_newer_monmap", bl2);
	// 暂存键存在时同样要求读取成功且数据非空。
	ceph_assert(err == 0);
	ceph_assert(bl2.length() > 0);
	MonMap b;
	// 这里为取 epoch 提前解码，异常发生在 main 的解码保护范围之外。
	b.decode(bl2);
	// 同版本仍以已提交内容为准，避免旧暂存图覆盖当前成员信息。
	if (b.get_epoch() > latest_ver) {
	  dout(10) << __func__ << " using stashed monmap " << b.get_epoch()
		   << " instead" << dendl;
	  // 交给调用者的是整份暂存编码，本地两个键都保持原样。
	  bl = std::move(bl2);
	} else {
	  dout(10) << __func__ << " ignoring stashed monmap " << b.get_epoch()
		   << dendl;
	}
      }
      // 一旦找到提交版本的实体，就不再与同步备份比较。
      return 0;
    }
  }

  // 提交图不可用时，只有同步中断或强制同步的标记才允许采用同步备份。
  if (store.exists("mon_sync", "in_sync")
      || store.exists("mon_sync", "force_sync")) {
    dout(10) << __func__ << " detected aborted sync" << dendl;
    // 同步前保留的成员信息能在服务数据被清除后提供探测目标。
    if (store.exists("mon_sync", "latest_monmap")) {
      int err = store.get("mon_sync", "latest_monmap", bl);
      // 命中备份却读不到内容属于内部错误，不能静默改用种子图。
      ceph_assert(err == 0);
      ceph_assert(bl.length() > 0);
      dout(10) << __func__ << " read backup monmap" << dendl;
      return 0;
    }
  }

  // 没有可用的提交图或同步备份时，暂存图可单独作为启动依据。
  if (store.exists("mon_sync", "temp_newer_monmap")) {
    dout(10) << __func__ << " found temp_newer_monmap" << dendl;
    int err = store.get("mon_sync", "temp_newer_monmap", bl);
    // 此处没有提交版本可比较，只检查读出的编码非空且读取成功。
    ceph_assert(err == 0);
    ceph_assert(bl.length() > 0);
    return 0;
  }

  // 首次启动可能还没有服务提交记录，最后尝试建库时写入的种子图。
  if (store.exists("mkfs", "monmap")) {
    dout(10) << __func__ << " found mkfs monmap" << dendl;
    int err = store.get("mkfs", "monmap", bl);
    // 找到种子键也必须交出非空编码，具体格式由调用者解码验证。
    ceph_assert(err == 0);
    ceph_assert(bl.length() > 0);
    return 0;
  }

  derr << __func__ << " unable to find a monmap" << dendl;
  // 所有来源均落空，交由入口继续尝试从配置确定本机地址。
  return -ENOENT;
}

// 仅检查数据路径能否取得元数据，是否可作目录还要由后续打开操作判断。
int check_mon_data_exists()
{
  string mon_data = g_conf()->mon_data;
  struct stat buf;
  if (::stat(mon_data.c_str(), &buf)) {
    // 路径缺失在建库时可以补建，其他查询错误在此保留现场信息。
    if (errno != ENOENT) {
      derr << "stat(" << mon_data << ") " << cpp_strerror(errno) << dendl;
    }
    // 调用方依靠负错误码区分路径不存在和访问失败。
    return -errno;
  }
  return 0;
}

/** Check whether **mon data** is empty.
 *
 * Being empty means mkfs has not been run and there's no monitor setup
 * at **g_conf()->mon_data**.
 *
 * If the directory g_conf()->mon_data is not empty we will return -ENOTEMPTY.
 * Otherwise we will return 0.  Any other negative returns will represent
 * a failure to be handled by the caller.
 *
 * @return **0** on success, -ENOTEMPTY if not empty or **-errno** otherwise.
 */
int check_mon_data_empty()
{
  // 同一检查供两条路径使用，非空会阻止建库，却是正常启动的必要条件。
  string mon_data = g_conf()->mon_data;

  // 建库和正常启动都需要区分空目录与无法枚举的目录。
  DIR *dir = ::opendir(mon_data.c_str());
  if (!dir) {
    derr << "opendir(" << mon_data << ") " << cpp_strerror(errno) << dendl;
    return -errno;
  }
  // 只有遍历正常结束且未发现有效条目，才保留空目录结果。
  int code = 0;
  struct dirent *de = nullptr;
  // readdir 到达末尾和失败都返回空指针，先清除旧错误以便区分。
  errno = 0;
  while ((de = ::readdir(dir))) {
    // 跳过目录自身、父目录和后端选择文件，单有 kv_backend 仍视为空。
    if (string(".") != de->d_name &&
	string("..") != de->d_name &&
	string("kv_backend") != de->d_name) {
      // 任意其他条目就足以阻止重复建库，尚不能据此认定数据库有效。
      code = -ENOTEMPTY;
      break;
    }
  }
  // 主动停止时 de 仍指向条目，只有读取返回空指针才检查错误。
  if (!de && errno) {
    derr << "readdir(" << mon_data << ") " << cpp_strerror(errno) << dendl;
    code = -errno;
  }

  // 正常读完、提前命中和读取失败共用关闭路径，返回已保存的检查结果。
  ::closedir(dir);

  return code;
}

static void usage()
{
  cout << "usage: ceph-mon -i <ID> [flags]\n"
       << "  --debug_mon n\n"
       << "        debug monitor level (e.g. 10)\n"
       << "  --mkfs\n"
       << "        build fresh monitor fs\n"
       << "  --force-sync\n"
       << "        force a sync from another mon by wiping local data (BE CAREFUL)\n"
       << "  --yes-i-really-mean-it\n"
       << "        mandatory safeguard for --force-sync and --restore-backup\n"
       << "  --compact\n"
       << "        compact the monitor store\n"
       << "  --osdmap <filename>\n"
       << "        only used when --mkfs is provided: load the osdmap from <filename>\n"
       << "  --inject-monmap <filename>\n"
       << "        write the <filename> monmap to the local monitor store and exit\n"
       << "  --extract-monmap <filename>\n"
       << "        extract the monmap from the local monitor store and exit\n"
       << "  --use-mon-keyring\n"
       << "        use the mon keyring as authoritative for the mon. secret\n"
       << "  --mon-data <directory>\n"
       << "        where the mon store and keyring are located\n"
       << "  --set-crush-location <bucket>=<foo>\n"
       << "        sets monitor's crush bucket location (only for stretch mode)\n"
       << "  --restore-backup <directory>\n"
       << "        restore the backup from location and exit (requires --yes-i-really-mean-it)\n"
       << "  --backup-version <version>\n"
       << "        BackupEngine version ID (uint32); defaults to the latest backup when omitted\n"
       << "  --list-backups <directory>\n"
       << "        list available backups\n"
       << std::endl;
  generic_server_usage();
}

// 把单个地址展开为 Monitor 的协议端点，按值修改以保留调用方的配置。
entity_addrvec_t make_mon_addrs(entity_addr_t a)
{
  entity_addrvec_t addrs;
  // 未指定端口时同时提供两种协议，先放入使用标准端口的 v2 地址。
  if (a.get_port() == 0) {
    a.set_type(entity_addr_t::TYPE_MSGR2);
    a.set_port(CEPH_MON_PORT_IANA);
    addrs.v.push_back(a);
    // 向量已保存第一份地址，可复用同一 IP 构造旧协议端点。
    a.set_type(entity_addr_t::TYPE_LEGACY);
    a.set_port(CEPH_MON_PORT_LEGACY);
    addrs.v.push_back(a);
  } else if (a.get_port() == CEPH_MON_PORT_LEGACY) {
    // 指定旧协议标准端口时强制使用 v1，且只返回一个端点。
    a.set_type(entity_addr_t::TYPE_LEGACY);
    addrs.v.push_back(a);
  } else if (a.get_type() == entity_addr_t::TYPE_ANY) {
    // 其他显式端口只在协议未定时默认选 v2。
    a.set_type(entity_addr_t::TYPE_MSGR2);
    addrs.v.push_back(a);
  } else {
    // 其余明确指定的协议和端口组合原样保留。
    addrs.v.push_back(a);
  }
  dout(5) << __func__ << ": " << addrs << dendl;
  return addrs;
}

// 正常启动时先恢复本地成员信息并建立通信，再由 Monitor 探测集群和决定是否参选。
int main(int argc, const char **argv)
{
  // reset our process name, in case we did a respawn, so that it's not
  // left as "exe".
  ceph_pthread_setname("ceph-mon");

  int err;

  bool mkfs = false;
  bool compact = false;
  // 强制同步会清理同步目标前缀，必须另有显式确认才能继续。
  bool force_sync = false;
  bool yes_really = false;
  // 默认让 Monitor 提供认证密钥，可在启动时切换为本地密钥环。
  bool use_mon_keyring = false;
  std::string osdmapfn, inject_monmap, extract_monmap, crush_loc;
  std::string restore_backup_location, list_backup_location;
  std::optional<uint32_t> restore_backup_version;

  // 参数解析会移除已识别项，保留原始 argv 供进程重新执行时使用。
  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // We need to specify some default values that may be overridden by the
  // user, that are specific to the monitor.  The options we are overriding
  // are also used on the OSD, so changing the global defaults is not an option.
  // This is not the prettiest way of doing this, especially since it has us
  // having a different place defining default values, but it's not horribly
  // wrong enough to prevent us from doing it :)
  //
  // NOTE: user-defined options will take precedence over ours.

  // 仅为 Monitor 设置数据目录下的默认密钥环路径，用户配置仍可覆盖。
  map<string,string> defaults = {
    { "keyring", "$mon_data/keyring" },
  };

  int flags = 0;
  {
    // 先在副本上识别无需守护进程动作的模式，避免提前消耗正式参数。
    vector<const char*> args_copy = args;
    std::string val;
    for (std::vector<const char*>::iterator i = args_copy.begin();
	 i != args_copy.end(); ) {
      if (ceph_argparse_double_dash(args_copy, i)) {
	break;
      } else if (ceph_argparse_flag(args_copy, i, "--mkfs", (char*)NULL)) {
	flags |= CINIT_FLAG_NO_DAEMON_ACTIONS;
      } else if (ceph_argparse_witharg(args_copy, i, &val, "--inject_monmap", (char*)NULL)) {
	flags |= CINIT_FLAG_NO_DAEMON_ACTIONS;
      } else if (ceph_argparse_witharg(args_copy, i, &val, "--extract-monmap", (char*)NULL)) {
	flags |= CINIT_FLAG_NO_DAEMON_ACTIONS;
      } else {
	++i;
      }
    }
  }

  // don't try to get config from mon cluster during startup
  // 本进程可能正要组建首个 quorum，启动配置不能依赖已有 Monitor 在线。
  flags |= CINIT_FLAG_NO_MON_CONFIG;

  // 按 Monitor 身份加载通用配置，剩余参数再由本入口解析。
  auto cct = global_init(&defaults, args,
			 CEPH_ENTITY_TYPE_MON, CODE_ENVIRONMENT_DAEMON,
			 flags);
  ceph_heap_profiler_init();

  std::string val;
  // 匹配成功时解析器负责推进迭代器，未识别项保留到循环后统一拒绝。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    if (ceph_argparse_double_dash(args, i)) {
      break;
    } else if (ceph_argparse_flag(args, i, "--mkfs", (char*)NULL)) {
      mkfs = true;
    } else if (ceph_argparse_flag(args, i, "--compact", (char*)NULL)) {
      compact = true;
    } else if (ceph_argparse_flag(args, i, "--force-sync", (char*)NULL)) {
      // 先记下意图，等本地成员图读出后再写强制同步标记。
      force_sync = true;
    } else if (ceph_argparse_flag(args, i, "--yes-i-really-mean-it", (char*)NULL)) {
      yes_really = true;
    } else if (ceph_argparse_flag(args, i, "--use-mon-keyring", (char*)NULL)) {
      use_mon_keyring = true;
    } else if (ceph_argparse_witharg(args, i, &val, "--osdmap", (char*)NULL)) {
      osdmapfn = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--inject_monmap", (char*)NULL)) {
      inject_monmap = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--extract-monmap", (char*)NULL)) {
      extract_monmap = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--set-crush-location", (char*)NULL)) {
      // 保存本机期望的位置，探测已有集群时会与图中的记录比较。
      crush_loc = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--list-backups", (char*)NULL)) {
      list_backup_location = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--restore-backup", (char*)NULL)) {
      restore_backup_location = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--backup-version", (char*)NULL)) {
      std::string parse_err;
      long long v = strict_strtoll(val.c_str(), 10, &parse_err);
      if (!parse_err.empty() || v < 0 || v > UINT32_MAX) {
        cerr << "invalid --backup-version '" << val << "'" << std::endl;
        exit(1);
      }
      restore_backup_version = static_cast<uint32_t>(v);
    } else {
      ++i;
    }
  }
  // 通用和专用解析都未消费的参数会使启动失败。
  if (!args.empty()) {
    cerr << "too many arguments: " << args << std::endl;
    exit(1);
  }

  // 在打开数据库之前拒绝未确认的清理请求。
  if (force_sync && !yes_really) {
    cerr << "are you SURE you want to force a sync?  this will erase local data and may\n"
	 << "break your mon cluster.  pass --yes-i-really-mean-it if you do." << std::endl;
    exit(1);
  }

  // 本地库和启动密钥都依赖明确的数据目录。
  if (g_conf()->mon_data.empty()) {
    cerr << "must specify '--mon-data=foo' data path" << std::endl;
    exit(1);
  }

  // 成员图按 Monitor 名称查地址和序号，缺少实例名就无法定位本机。
  if (g_conf()->name.get_id().empty()) {
    cerr << "must specify id (--id <id> or --name mon.<id>)" << std::endl;
    exit(1);
  }

  // -- list backups --
  if (!list_backup_location.empty()) {
    cout << "list backup from location '" << list_backup_location << "'" << std::endl << std::endl;
    auto backup_infos = MonitorDBStore::list_backups(
      cct.get(), g_conf()->mon_data, list_backup_location);
    if (!backup_infos) {
      cerr << "failed to enumerate backups at '" << list_backup_location
           << "' (see log for details)" << std::endl;
      exit(1);
    }
    if (backup_infos->empty()) {
      cout << "no backups found at '" << list_backup_location << "'" << std::endl;
      exit(0);
    }
    cout << "ID:\tTime:\t\t\t\tSize:" << std::endl;
    for (const KeyValueDB::BackupStats& bi : *backup_infos) {
      cout << bi.id << "\t";
      bi.timestamp.asctime(cout);
      cout << "\t" << byte_u_t(bi.size) << std::endl;
    }
    exit(0);
  }

  // -- restore backup --
  if (!restore_backup_location.empty()) {
    if (!yes_really) {
      cerr << "restoring will overwrite the monitor store at '" << g_conf()->mon_data
           << "'. Pass --yes-i-really-mean-it to proceed." << std::endl;
      exit(1);
    }
    cerr << "restoring backup from location '" << restore_backup_location << "' to '"
         << g_conf()->mon_data << "'" << std::endl;
    if (MonitorDBStore::restore_backup(cct.get(), g_conf()->mon_data, restore_backup_location, restore_backup_version)) {
        cout << "successfully restored backup. Start ceph-mon normally" << std::endl;
        exit(0);
    }
    cerr << "restore failed. Check the backup path and version (use --list-backups to enumerate)." << std::endl;
    exit(1);
  }

  if (restore_backup_version.has_value()) {
    cerr << "--backup-version requires --restore-backup" << std::endl;
    exit(1);
  }

  // 这里仅构造存储对象，后台运行时要等进程分叉完成后才打开已有库。
  MonitorDBStore store(g_conf()->mon_data);

  // -- mkfs --
  if (mkfs) {

    int err = check_mon_data_exists();
    if (err == -ENOENT) {
      if (::mkdir(g_conf()->mon_data.c_str(), 0755)) {
	derr << "mkdir(" << g_conf()->mon_data << ") : "
	     << cpp_strerror(errno) << dendl;
	exit(1);
      }
    } else if (err < 0) {
      derr << "error opening '" << g_conf()->mon_data << "': "
           << cpp_strerror(-err) << dendl;
      exit(-err);
    }

    err = check_mon_data_empty();
    if (err == -ENOTEMPTY) {
      // Mon may exist.  Let the user know and exit gracefully.
      derr << "'" << g_conf()->mon_data << "' already exists and is not empty"
           << ": monitor may already exist" << dendl;
      exit(0);
    } else if (err < 0) {
      derr << "error checking if '" << g_conf()->mon_data << "' is empty: "
           << cpp_strerror(-err) << dendl;
      exit(-err);
    }

    // resolve public_network -> public_addr
    pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC);

    dout(10) << "public_network " << g_conf()->public_network << dendl;
    dout(10) << "public_addr " << g_conf()->public_addr << dendl;
    dout(10) << "public_addrv " << g_conf()->public_addrv << dendl;

    common_init_finish(g_ceph_context);

    bufferlist monmapbl, osdmapbl;
    std::string error;
    MonMap monmap;

    // load or generate monmap
    const auto monmap_fn = g_conf().get_val<string>("monmap");
    if (monmap_fn.length()) {
      int err = monmapbl.read_file(monmap_fn.c_str(), &error);
      if (err < 0) {
	derr << argv[0] << ": error reading " << monmap_fn << ": " << error << dendl;
	exit(1);
      }
      try {
	monmap.decode(monmapbl);

	// always mark seed/mkfs monmap as epoch 0
	monmap.set_epoch(0);
      } catch (const ceph::buffer::error& e) {
	derr << argv[0] << ": error decoding monmap " << monmap_fn << ": " << e.what() << dendl;
	exit(1);
      }

      dout(1) << "imported monmap:\n";
      monmap.print(*_dout);
      *_dout << dendl;
      
    } else {
      ostringstream oss;
      int err = monmap.build_initial(g_ceph_context, true, oss);
      if (oss.tellp())
        derr << oss.str() << dendl;
      if (err < 0) {
	derr << argv[0] << ": warning: no initial monitors; must use admin socket to feed hints" << dendl;
      }

      dout(1) << "initial generated monmap:\n";
      monmap.print(*_dout);
      *_dout << dendl;

      // am i part of the initial quorum?
      if (monmap.contains(g_conf()->name.get_id())) {
	// hmm, make sure the ip listed exists on the current host?
	// maybe later.
      } else if (!g_conf()->public_addrv.empty()) {
	entity_addrvec_t av = g_conf()->public_addrv;
	string name;
	if (monmap.contains(av, &name)) {
	  monmap.rename(name, g_conf()->name.get_id());
	  dout(0) << argv[0] << ": renaming mon." << name << " " << av
		  << " to mon." << g_conf()->name.get_id() << dendl;
	}
      } else if (!g_conf()->public_addr.is_blank_ip()) {
	entity_addrvec_t av = make_mon_addrs(g_conf()->public_addr);
	string name;
	if (monmap.contains(av, &name)) {
	  monmap.rename(name, g_conf()->name.get_id());
	  dout(0) << argv[0] << ": renaming mon." << name << " " << av
		  << " to mon." << g_conf()->name.get_id() << dendl;
	}
      } else {
	// is a local address listed without a name?  if so, name myself.
	list<entity_addr_t> ls;
	monmap.list_addrs(ls);
	dout(0) << " monmap addrs are " << ls << ", checking if any are local"
		<< dendl;

	entity_addr_t local;
	if (have_local_addr(g_ceph_context, ls, &local)) {
	  dout(0) << " have local addr " << local << dendl;
	  string name;
	  local.set_type(entity_addr_t::TYPE_MSGR2);
	  if (!monmap.get_addr_name(local, name)) {
	    local.set_type(entity_addr_t::TYPE_LEGACY);
	    if (!monmap.get_addr_name(local, name)) {
	      dout(0) << "no local addresses appear in bootstrap monmap"
		      << dendl;
	    }
	  }
	  if (name.compare(0, 7, "noname-") == 0) {
	    dout(0) << argv[0] << ": mon." << name << " " << local
		    << " is local, renaming to mon." << g_conf()->name.get_id()
		    << dendl;
	    monmap.rename(name, g_conf()->name.get_id());
	  } else if (name.size()) {
	    dout(0) << argv[0] << ": mon." << name << " " << local
		    << " is local, but not 'noname-' + something; "
		    << "not assuming it's me" << dendl;
	  }
	} else {
	  dout(0) << " no local addrs match monmap" << dendl;
	}
      }
    }

    const auto fsid = g_conf().get_val<uuid_d>("fsid");
    if (!fsid.is_zero()) {
      monmap.fsid = fsid;
      dout(0) << argv[0] << ": set fsid to " << fsid << dendl;
    }
    
    if (monmap.fsid.is_zero()) {
      derr << argv[0] << ": generated monmap has no fsid; use '--fsid <uuid>'" << dendl;
      exit(10);
    }

    //monmap.print(cout);

    // osdmap
    if (osdmapfn.length()) {
      err = osdmapbl.read_file(osdmapfn.c_str(), &error);
      if (err < 0) {
	derr << argv[0] << ": error reading " << osdmapfn << ": "
	     << error << dendl;
	exit(1);
      }
    }

    // go
    ostringstream oss;
    int r = store.create_and_open(oss);
    if (oss.tellp())
      derr << oss.str() << dendl;
    if (r < 0) {
      derr << argv[0] << ": error opening mon data directory at '"
           << g_conf()->mon_data << "': " << cpp_strerror(r) << dendl;
      exit(1);
    }
    ceph_assert(r == 0);

    Monitor mon(g_ceph_context, g_conf()->name.get_id(), &store, 0, 0, &monmap);
    r = mon.mkfs(osdmapbl);
    if (r < 0) {
      derr << argv[0] << ": error creating monfs: " << cpp_strerror(r) << dendl;
      exit(1);
    }
    store.close();
    dout(0) << argv[0] << ": created monfs at " << g_conf()->mon_data
	    << " for " << g_conf()->name << dendl;
    return 0;
  }

  // 正常启动不补建目录，路径缺失时明确提示先初始化。
  err = check_mon_data_exists();
  if (err < 0 && err == -ENOENT) {
    derr << "monitor data directory at '" << g_conf()->mon_data << "'"
         << " does not exist: have you run 'mkfs'?" << dendl;
    exit(1);
  } else if (err < 0) {
    // 其他访问错误也必须停止，不能当成尚未初始化。
    derr << "error accessing monitor data directory at '"
         << g_conf()->mon_data << "': " << cpp_strerror(-err) << dendl;
    exit(1);
  }

  // 即使路径存在，只留下后端选择文件也没有可恢复的库。
  err = check_mon_data_empty();
  if (err == 0) {
    derr << "monitor data directory at '" << g_conf()->mon_data
      << "' is empty: have you run 'mkfs'?" << dendl;
    exit(1);
  } else if (err < 0 && err != -ENOTEMPTY) {
    // 只有表示目录非空的负值允许继续，枚举错误不能放行。
    // we don't want an empty data dir by now
    derr << "error accessing '" << g_conf()->mon_data << "': "
         << cpp_strerror(-err) << dendl;
    exit(1);
  }

  {
    // check fs stats. don't start if it's critically close to full.
    ceph_data_stats_t stats;
    // 检查数据库所在文件系统的剩余空间，后续接受提案需要本地写入。
    int err = get_fs_stats(stats, g_conf()->mon_data.c_str());
    if (err < 0) {
      // 无法取得容量时按查询错误退出，避免使用未填充的统计值。
      derr << "error checking monitor data's fs stats: " << cpp_strerror(err)
           << dendl;
      exit(-err);
    }
    // 阈值按可用百分比比较，恰好等于临界值也以 ENOSPC 拒绝启动。
    if (stats.avail_percent <= g_conf()->mon_data_avail_crit) {
      derr << "error: monitor data filesystem reached concerning levels of"
           << " available storage space (available: "
           << stats.avail_percent << "% " << byte_u_t(stats.byte_avail)
           << ")\nyou may adjust 'mon data avail crit' to a lower value"
           << " to make this go away (default: " << g_conf()->mon_data_avail_crit
           << "%)\n" << dendl;
      exit(ENOSPC);
    }
  }

  // 分叉时通过管道向父进程区分后台启动通知和子进程退出状态。
  Preforker prefork;
  if (!(flags & CINIT_FLAG_NO_DAEMON_ACTIONS)) {
    // 前台运行返回负值并跳过分叉，后台运行先停日志线程再复制进程。
    if (global_init_prefork(g_ceph_context) >= 0) {
      string err_msg;
      // 在打开数据库和启动消息线程之前建立父子进程与通知管道。
      err = prefork.prefork(err_msg);
      if (err < 0) {
        // 分叉准备失败时没有可继续承载服务的子进程。
        derr << err_msg << dendl;
        prefork.exit(err);
      }
      if (prefork.is_parent()) {
        // 父进程只等后台化通知或子进程退出，不参与打开存储和选举。
        err = prefork.parent_wait(err_msg);
        if (err < 0)
          derr << err_msg << dendl;
        prefork.exit(err);
      }
      // 子进程脱离原会话，再恢复日志线程并写入自己的进程号。
      setsid();
      global_init_postfork_start(g_ceph_context);
    }
    // 前台进程和后台子进程在这里完成公共运行环境初始化。
    common_init_finish(g_ceph_context);
    // 后续相对路径按配置指定的工作目录解析。
    global_init_chdir(g_ceph_context);
    // 预加载纠删码插件失败时通过同一退出路径报告启动失败。
    if (global_init_preload_erasure_code(g_ceph_context) < 0)
      prefork.exit(1);
  }

  // set up signal handlers, now that we've daemonized/forked.
  // 在最终进程中启动异步信号处理，实例就绪后再注册具体回调。
  init_async_signal_handler();

  // make sure we aren't upgrading too fast
  {
    string val;
    // 在打开数据库前先从目录元数据读取集群要求的最低 Monitor 版本。
    int r = store.read_meta("min_mon_release", &val);
    // 只有读到非空版本名才检查升级跨度，缺失时仍要做后面的磁盘兼容检查。
    if (r >= 0 && val.size()) {
      ceph_release_t from_release = ceph_release_from_name(val);
      ostringstream err;
      // 不支持从该版本直接升级时停止，避免让新进程继续打开旧库。
      if (!can_upgrade_from(from_release, "min_mon_release", err)) {
	derr << err.str() << dendl;
	prefork.exit(1);
      }
    }
  }

  {
    ostringstream oss;
    // 目录非空只是前置条件，实际后端仍可能打开失败。
    err = store.open(oss);
    if (oss.tellp())
      derr << oss.str() << dendl;
    if (err < 0) {
      derr << "error opening mon data directory at '"
           << g_conf()->mon_data << "': " << cpp_strerror(err) << dendl;
      prefork.exit(1);
    }
  }

  bufferlist magicbl;
  // 读出建库时写入的格式标识，排除误指向其他数据库的情况。
  err = store.get(Monitor::MONITOR_NAME, "magic", magicbl);
  // 缺失或空值都不能继续，下面截掉末尾换行要求长度至少为一。
  if (err || !magicbl.length()) {
    derr << "unable to read magic from mon data" << dendl;
    prefork.exit(1);
  }
  string magic(magicbl.c_str(), magicbl.length()-1);  // ignore trailing \n
  // 去掉末字节后的标识必须与当前 Monitor 磁盘格式一致。
  if (strcmp(magic.c_str(), CEPH_MON_ONDISK_MAGIC)) {
    derr << "mon fs magic '" << magic << "' != current '" << CEPH_MON_ONDISK_MAGIC << "'" << dendl;
    prefork.exit(1);
  }

  // 格式标识匹配后还要核对本程序能否写入磁盘特性集所要求的格式。
  err = Monitor::check_features(&store);
  if (err < 0) {
    // 存在不支持的写入特性时禁止继续恢复服务状态。
    derr << "error checking features: " << cpp_strerror(err) << dendl;
    prefork.exit(1);
  }

  // inject new monmap?
  if (!inject_monmap.empty()) {
    bufferlist bl;
    std::string error;
    int r = bl.read_file(inject_monmap.c_str(), &error);
    if (r) {
      derr << "unable to read monmap from " << inject_monmap << ": "
	   << error << dendl;
      prefork.exit(1);
    }

    // get next version
    version_t v = store.get("monmap", "last_committed");
    dout(0) << "last committed monmap epoch is " << v << ", injected map will be " << (v+1)
            << dendl;
    v++;

    // set the version
    MonMap tmp;
    tmp.decode(bl);
    if (tmp.get_epoch() != v) {
      dout(0) << "changing monmap epoch from " << tmp.get_epoch()
           << " to " << v << dendl;
      tmp.set_epoch(v);
    }
    bufferlist mapbl;
    tmp.encode(mapbl, CEPH_FEATURES_ALL);
    bufferlist final;
    encode(v, final);
    encode(mapbl, final);

    auto t(std::make_shared<MonitorDBStore::Transaction>());
    // save it
    t->put("monmap", v, mapbl);
    t->put("monmap", "latest", final);
    t->put("monmap", "last_committed", v);
    store.apply_transaction(t);

    dout(0) << "done." << dendl;
    prefork.exit(0);
  }

  // monmap?
  // 保留这份成员图直到 Monitor 销毁，后续构造函数接收它的地址。
  MonMap monmap;
  {
    // note that even if we don't find a viable monmap, we should go ahead
    // and try to build it up in the next if-else block.
    bufferlist mapbl;
    // 先按本地恢复顺序选图，再据图确定对外地址和初始身份。
    int err = obtain_monmap(store, mapbl);
    if (err >= 0) {
      try {
        // 取到字节只代表找到了来源，解码后才能按名称查成员。
        monmap.decode(mapbl);
      } catch (const ceph::buffer::error& e) {
        // 此处记录解码失败后继续，不会回到选图函数重试低优先级来源。
        derr << "can't decode monmap: " << e.what() << dendl;
      }
    } else {
      // 缺图时仍可尝试从本地配置找地址，后续预初始化还会核验成员资格。
      derr << "unable to obtain a monmap: " << cpp_strerror(err) << dendl;
    }

    dout(10) << __func__ << " monmap:\n";
    JSONFormatter jf(true);
    jf.dump_object("monmap", monmap);
    jf.flush(*_dout);
    *_dout << dendl;

    if (!extract_monmap.empty()) {
      int r = mapbl.write_file(extract_monmap.c_str());
      if (r < 0) {
	r = -errno;
	derr << "error writing monmap to " << extract_monmap << ": " << cpp_strerror(r) << dendl;
	prefork.exit(1);
      }
      derr << "wrote monmap to " << extract_monmap << dendl;
      prefork.exit(0);
    }
  }

  // this is what i will bind to
  // 先确定对端应使用的地址，实际监听地址可在稍后单独覆盖。
  entity_addrvec_t ipaddrs;

  // 已在图中的实例沿用成员记录，避免本地配置悄悄改变其他节点认识的端点。
  if (monmap.contains(g_conf()->name.get_id())) {
    ipaddrs = monmap.get_addrs(g_conf()->name.get_id());

    // print helpful warning if the conf file doesn't match
    std::vector<std::string> my_sections = g_conf().get_my_sections();
    std::string mon_addr_str;
    if (g_conf().get_val_from_conf_file(my_sections, "mon addr",
				       mon_addr_str, true) == 0) {
      entity_addr_t conf_addr;
      if (conf_addr.parse(mon_addr_str)) {
	entity_addrvec_t conf_addrs = make_mon_addrs(conf_addr);
        if (ipaddrs != conf_addrs) {
	  derr << "WARNING: 'mon addr' config option " << conf_addrs
	       << " does not match monmap file" << std::endl
	       << "         continuing with monmap configuration" << dendl;
        }
      } else
	derr << "WARNING: invalid 'mon addr' config option" << std::endl
	     << "         continuing with monmap configuration" << dendl;
    }
  } else {
    dout(0) << g_conf()->name << " does not exist in monmap, will attempt to join an existing cluster" << dendl;

    // 找不到本机成员记录时，先按公网配置和本机接口选择候选地址。
    pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC);
    // 显式地址向量优先，保留其中各端点的协议与顺序。
    if (!g_conf()->public_addrv.empty()) {
      ipaddrs = g_conf()->public_addrv;
      dout(0) << "using public_addrv " << ipaddrs << dendl;
    } else if (!g_conf()->public_addr.is_blank_ip()) {
      // 只有单个公网地址时按端口规则补齐协议端点。
      ipaddrs = make_mon_addrs(g_conf()->public_addr);
      dout(0) << "using public_addr " << g_conf()->public_addr << " -> "
	      << ipaddrs << dendl;
    } else {
      // 临时图仅用于查找本机地址，不把配置中的成员列表当成已提交的图。
      MonMap tmpmap;
      ostringstream oss;
      int err = tmpmap.build_initial(g_ceph_context, true, oss);
      if (oss.tellp())
        derr << oss.str() << dendl;
      if (err < 0) {
	// 已无显式地址可用，最后的配置建图失败就无法启动通信。
	derr << argv[0] << ": error generating initial monmap: "
             << cpp_strerror(err) << dendl;
	prefork.exit(1);
      }
      // 配置能生成成员图也未必列出本机，只有名称匹配才能借用地址。
      if (tmpmap.contains(g_conf()->name.get_id())) {
	ipaddrs = tmpmap.get_addrs(g_conf()->name.get_id());
      } else {
	// 仅知道其他节点的地址不足以确定本机监听端点。
	derr << "no public_addr or public_network specified, and "
	     << g_conf()->name << " not present in monmap or ceph.conf" << dendl;
	prefork.exit(1);
      }
    }
  }

  // bind
  // 初始序号取自原图，未列名时为 -1，bootstrap 还会按通信地址重新核对。
  int rank = monmap.get_rank(g_conf()->name.get_id());
  // 公网未单独指定消息后端时，两套通信实例都使用通用后端。
  std::string public_msgr_type = g_conf()->ms_public_type.empty() ? g_conf().get_val<std::string>("ms_type") : g_conf()->ms_public_type;
  // 主通信实例以 Monitor 身份承接节点间协议和客户端请求。
  Messenger *msgr = Messenger::create(g_ceph_context, public_msgr_type,
				      entity_name_t::MON(rank), "mon", 0);
  // 主通信实例创建失败时直接退出，无法继续配置连接策略。
  if (!msgr)
    exit(1);
  // 为同类节点间连接指定 Monitor 协议版本。
  msgr->set_cluster_protocol(CEPH_MON_PROTOCOL);
  // 未单独指定优先级的出站消息按高优先级调度。
  msgr->set_default_send_priority(CEPH_MSG_PRIO_HIGH);

  // 未专门配置的对端使用无状态服务端策略，不额外要求特性位。
  msgr->set_default_policy(Messenger::Policy::stateless_server(0));
  // Monitor 之间使用可复用的无损对等连接，要求对端具备 Luminous 特性位。
  msgr->set_policy(entity_name_t::TYPE_MON,
                   Messenger::Policy::lossless_peer_reuse(
		     CEPH_FEATURE_SERVER_LUMINOUS));
  // OSD 也须具备该特性位，但连接按无状态服务端策略管理。
  msgr->set_policy(entity_name_t::TYPE_OSD,
                   Messenger::Policy::stateless_server(
		     CEPH_FEATURE_SERVER_LUMINOUS));
  // 客户端和 MDS 都使用无额外特性要求的无状态策略，后面分别绑定流量额度。
  msgr->set_policy(entity_name_t::TYPE_CLIENT,
                   Messenger::Policy::stateless_server(0));
  msgr->set_policy(entity_name_t::TYPE_MDS,
                   Messenger::Policy::stateless_server(0));

  // throttle client traffic
  // 客户端入站消息单独按字节限流，栈上的计数器要保留到主通信实例释放后。
  Throttle client_throttler(g_ceph_context, "mon_client_bytes",
                            g_conf()->mon_client_bytes);
  // 第二个限流器留空，表示这里不另设消息条数上限。
  msgr->set_policy_throttlers(entity_name_t::TYPE_CLIENT,
                              &client_throttler, NULL);

  // throttle daemon traffic
  // NOTE: actual usage on the leader may multiply by the number of
  // monitors if they forward large update messages from daemons.
  // OSD 和 MDS 共享同一份字节额度，Monitor 间转发流量未绑定此计数器。
  Throttle daemon_throttler(g_ceph_context, "mon_daemon_bytes",
                            g_conf()->mon_daemon_bytes);
  msgr->set_policy_throttlers(entity_name_t::TYPE_OSD, &daemon_throttler,
                              NULL);
  msgr->set_policy_throttlers(entity_name_t::TYPE_MDS, &daemon_throttler,
                              NULL);

  // 默认在对外公布的端点监听，保留两份地址以支持分离配置。
  entity_addrvec_t bind_addrs = ipaddrs;
  entity_addrvec_t public_addrs = ipaddrs;

  // check if the public_bind_addr option is set
  if (!g_conf()->public_bind_addr.is_blank_ip()) {
    // 只替换本地绑定端点，其他节点仍使用原来的公网地址联系本机。
    bind_addrs = make_mon_addrs(g_conf()->public_bind_addr);
  }

  dout(0) << "starting " << g_conf()->name << " rank " << rank
	  << " at public addrs " << public_addrs
	  << " at bind addrs " << bind_addrs
	  << " mon_data " << g_conf()->mon_data
	  << " fsid " << monmap.get_fsid()
	  << dendl;

  // 内置管理器客户端使用独立通信实例，以随机 nonce 区分同一序号下的连接身份。
  Messenger *mgr_msgr = Messenger::create(g_ceph_context, public_msgr_type,
					  entity_name_t::MON(rank), "mon-mgrc",
					  Messenger::get_random_nonce());
  if (!mgr_msgr) {
    // 缺少管理器客户端所需的通信实例时，在构造 Monitor 前报告失败。
    derr << "unable to create mgr_msgr" << dendl;
    prefork.exit(1);
  }

  // 将本地库、两套通信实例和成员图交给同一 Monitor 使用，入口负责最终释放。
  mon = new Monitor(g_ceph_context, g_conf()->name.get_id(), &store,
		    msgr, mgr_msgr, &monmap);

  // bootstrap 发现本机端点改变时，respawn 需要原始参数重新执行进程。
  mon->orig_argc = argc;
  mon->orig_argv = argv;

  // 此时已取得启动图，必须在 preinit 检查同步标记之前记录强制同步请求。
  if (force_sync) {
    derr << "flagging a forced sync ..." << dendl;
    ostringstream oss;
    JSONFormatter jf(true);
    // 同一事务保存恢复所需的成员图等状态并置位，preinit 读到标记后才清理同步目标。
    mon->sync_force(&jf);
    derr << "out:\n";
    jf.flush(*_dout);
    *_dout << dendl;
  }

  if (use_mon_keyring) {
    // 指定验证授权凭据时使用本地密钥环作为密钥来源。
    mon->use_keyring_as_authoritative();
  }

  // preinit 在 Monitor 锁下核验成员历史、清理中断同步的数据并加载 Paxos 和各服务状态。
  err = mon->preinit();
  if (err < 0) {
    // 例如曾加入过 quorum 却已被移出成员图的节点，默认不能靠配置地址重新加入。
    derr << "failed to initialize" << dendl;
    prefork.exit(1);
  }

  if (compact || g_conf()->mon_compact_on_start) {
    derr << "compacting monitor store ..." << dendl;
    mon->store->compact();
    derr << "done compacting" << dendl;
  }

  // bind
  // 同时传入监听和公布地址，异步网络栈尚未就绪时可把绑定推迟到启动阶段。
  err = msgr->bindv(bind_addrs, public_addrs);
  if (err < 0) {
    // 已知绑定失败时先报告错误，不能向父进程发送后台化通知。
    derr << "unable to bind monitor to " << bind_addrs << dendl;
    prefork.exit(1);
  }

  if (g_conf()->daemonize) {
    // 完成子进程的后台环境设置后再通知等待中的父进程。
    global_init_postfork_finish(g_ceph_context);
    // 此时消息线程尚未启动，父进程收到通知并不表示已形成 quorum。
    prefork.daemonize();
  }

  // 先启动主通信和管理器客户端通信，再由 init 注册各自的消息分发器。
  msgr->start();
  mgr_msgr->start();

  // 非空位置会参与探测回复后的加入判断，需在首次 bootstrap 前设置。
  mon->set_mon_crush_location(crush_loc);
  // init 持有 Monitor 锁进入探测，单成员且序号为零时直接胜选，多成员先发探测消息。
  // 多成员胜选后还要恢复 Paxos，不能把 init 返回当作服务已可提交提案的信号。
  mon->init();

  // 两种停机信号各自只触发一次，shutdown 等待在途写入时会释放 Monitor 锁供提交回调取得。
  register_async_signal_handler_oneshot(SIGINT, handle_mon_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_mon_signal);
  // 重开日志允许重复触发，不结束主循环。
  register_async_signal_handler(SIGHUP, handle_mon_signal);

  if (g_conf()->inject_early_sigterm)
    kill(getpid(), SIGTERM);

  // 主线程依次等两套通信实例停止，期间保留分发器和信号回调引用的对象。
  msgr->wait();
  mgr_msgr->wait();

  // 先撤销指向全局 mon 的回调，再停止信号处理线程，避免销毁后仍有回调访问它。
  unregister_async_signal_handler(SIGHUP, handle_mon_signal);
  unregister_async_signal_handler(SIGINT, handle_mon_signal);
  unregister_async_signal_handler(SIGTERM, handle_mon_signal);
  shutdown_async_signal_handler();

  // Destroy the Monitor (and its iterators) before closing the store.
  // 服务持有的迭代器依赖已打开的后端，必须让 Monitor 先析构。
  delete mon;
  store.close();

  // 分发器已销毁且通信已经停止，此时可释放两个通信实例。
  delete msgr;
  delete mgr_msgr;

  // cd on exit, so that gmon.out (if any) goes into a separate directory for each node.
  char s[20];
  snprintf(s, sizeof(s), "gmon/%d", getpid());
  if ((mkdir(s, 0755) == 0) && (chdir(s) == 0)) {
    dout(0) << "ceph-mon: gmon.out should be in " << s << dendl;
  }

  // 完成清理后通过分叉管道报告正常退出，未分叉时无需写管道。
  prefork.signal_exit(0);
  return 0;
}
