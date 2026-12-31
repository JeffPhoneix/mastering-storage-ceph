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
#include <fcntl.h>
#include <boost/scoped_ptr.hpp>

#include <iostream>
#include <sstream>
#include <string>

#include "auth/KeyRing.h"
#include "osd/OSD.h"
#include "os/ObjectStore.h"
#include "mon/MonClient.h"
#include "include/ceph_features.h"
#include "common/config.h"

#include "mon/MonMap.h"

#include "msg/Messenger.h"

#include "common/Throttle.h"
#include "common/Timer.h"
#include "common/TracepointProvider.h"
#include "common/ceph_argparse.h"
#include "common/numa.h"

#include "global/global_init.h"
#include "global/signal_handler.h"

#include "include/color.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/pick_address.h"

#include "log/Log.h"
#include "perfglue/heap_profiler.h"

#include "include/ceph_assert.h"

#include "common/Preforker.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd

using std::cerr;
using std::cout;
using std::map;
using std::ostringstream;
using std::string;
using std::vector;

using ceph::bufferlist;

namespace {

TracepointProvider::Traits osd_tracepoint_traits("libosd_tp.so",
                                                 "osd_tracing");
TracepointProvider::Traits os_tracepoint_traits("libos_tp.so",
                                                "osd_objectstore_tracing");
TracepointProvider::Traits bluestore_tracepoint_traits("libbluestore_tp.so",
						       "bluestore_tracing");
#ifdef WITH_OSD_INSTRUMENT_FUNCTIONS
TracepointProvider::Traits cyg_profile_traits("libcyg_profile_tp.so",
                                                 "osd_function_tracing");
#endif

} // anonymous namespace

// 主线程持有实例，退出前先撤销信号回调再销毁它。
OSD *osdptr = nullptr;

// 异步信号线程把中断或终止请求交给 OSD 自己执行停机流程。
void handle_osd_signal(int signum)
{
  // 空指针时没有可停的实例，实例寿命由注册和注销顺序保证。
  if (osdptr)
    osdptr->handle_signal(signum);
}

static void usage()
{
  cout << "usage: ceph-osd -i <ID> [flags]\n"
       << "  --osd-data PATH data directory\n"
       << "  --osd-journal PATH\n"
       << "                    journal file or block device\n"
       << "  --mkfs            create a [new] data directory\n"
       << "  --mkkey           generate a new secret key. This is normally used in combination with --mkfs\n"
       << "  --monmap          specify the path to the monitor map. This is normally used in combination with --mkfs\n"
       << "  --osd-uuid        specify the OSD's fsid. This is normally used in combination with --mkfs\n"
       << "  --keyring         specify a path to the osd keyring. This is normally used in combination with --mkfs\n"
       << "  --convert-filestore\n"
       << "                    run any pending upgrade operations\n"
       << "  --flush-journal   flush all data out of journal\n"
       << "  --osdspec-affinity\n"
       << "                    set affinity to an osdspec\n"
       << "  --dump-journal    dump all data of journal\n"
       << "  --mkjournal       initialize a new journal\n"
       << "  --check-wants-journal\n"
       << "                    check whether a journal is desired\n"
       << "  --check-allows-journal\n"
       << "                    check whether a journal is allowed\n"
       << "  --check-needs-journal\n"
       << "                    check whether a journal is required\n"
       << "  --debug_osd <N>   set debug level (e.g. 10)\n"
       << "  --get-device-fsid PATH\n"
       << "                    get OSD fsid for the given block device\n"
       << "  --run-benchmark   run a throughput benchmark test against the OSD and dump the result\n"
       << std::endl;
  generic_server_usage();
}

// 核对本地存储身份，接通各路消息分发，等 OSD 停机后回收通信资源。
int main(int argc, const char **argv)
{
  // 去掉程序名，通用解析器和 OSD 专用解析器依次消费同一份参数。
  auto args = argv_to_vec(argc, argv);
  // 空参数按启动错误退出，显式请求帮助才返回成功。
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 按 OSD 守护进程身份加载配置，后续从实体名取出本机编号。
  auto cct = global_init(
    nullptr,
    args, CEPH_ENTITY_TYPE_OSD,
    CODE_ENVIRONMENT_DAEMON, 0);
  ceph_heap_profiler_init();

  // 后台子进程调用 forker.exit 时先通过管道报告结果，前台调用则直接退出。
  Preforker forker;

  // osd specific args
  bool mkfs = false;
  bool mkjournal = false;
  bool check_wants_journal = false;
  bool check_allows_journal = false;
  bool check_needs_journal = false;
  bool mkkey = false;
  bool flushjournal = false;
  bool dump_journal = false;
  bool convertfilestore = false;
  bool get_osd_fsid = false;
  bool get_cluster_fsid = false;
  bool get_journal_fsid = false;
  bool get_device_fsid = false;
  bool run_benchmark = false;
  string device_path;
  std::string dump_pg_log;
  std::string osdspec_affinity;

  std::string val;
  // 匹配成功会擦除选项并更新迭代器，未匹配项留给循环后的统一检查。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    // 分隔符本身会被移除，其后若还有参数也会被判为未识别。
    if (ceph_argparse_double_dash(args, i)) {
      break;
    } else if (ceph_argparse_flag(args, i, "--mkfs", (char*)NULL)) {
      mkfs = true;
    } else if (ceph_argparse_witharg(args, i, &val, "--osdspec-affinity", (char*)NULL)) {
     osdspec_affinity = val;
    } else if (ceph_argparse_flag(args, i, "--mkjournal", (char*)NULL)) {
      mkjournal = true;
    } else if (ceph_argparse_flag(args, i, "--check-allows-journal", (char*)NULL)) {
      check_allows_journal = true;
    } else if (ceph_argparse_flag(args, i, "--check-wants-journal", (char*)NULL)) {
      check_wants_journal = true;
    } else if (ceph_argparse_flag(args, i, "--check-needs-journal", (char*)NULL)) {
      check_needs_journal = true;
    } else if (ceph_argparse_flag(args, i, "--mkkey", (char*)NULL)) {
      mkkey = true;
    } else if (ceph_argparse_flag(args, i, "--flush-journal", (char*)NULL)) {
      flushjournal = true;
    } else if (ceph_argparse_flag(args, i, "--convert-filestore", (char*)NULL)) {
      convertfilestore = true;
    } else if (ceph_argparse_witharg(args, i, &val, "--dump-pg-log", (char*)NULL)) {
      dump_pg_log = val;
    } else if (ceph_argparse_flag(args, i, "--dump-journal", (char*)NULL)) {
      dump_journal = true;
    } else if (ceph_argparse_flag(args, i, "--get-cluster-fsid", (char*)NULL)) {
      get_cluster_fsid = true;
    } else if (ceph_argparse_flag(args, i, "--get-osd-fsid", "--get-osd-uuid", (char*)NULL)) {
      get_osd_fsid = true;
    } else if (ceph_argparse_flag(args, i, "--get-journal-fsid", "--get-journal-uuid", (char*)NULL)) {
      get_journal_fsid = true;
    } else if (ceph_argparse_witharg(args, i, &device_path,
				     "--get-device-fsid", (char*)NULL)) {
      get_device_fsid = true;
    } else if (ceph_argparse_flag(args, i, "--run-benchmark", (char*)NULL)) {
      run_benchmark = true;
    } else {
      ++i;
    }
  }
  // 在创建子进程或打开存储前拒绝剩余参数。
  if (!args.empty()) {
    cerr << "unrecognized arg " << args[0] << std::endl;
    exit(1);
  }

  // 前台运行时返回负值并继续初始化，后台运行时先停日志线程再分叉。
  if (global_init_prefork(g_ceph_context) >= 0) {
    std::string err;
    // 建立父子通知管道并分叉，失败时尚无子进程可等。
    int r = forker.prefork(err);
    if (r < 0) {
      cerr << err << std::endl;
      return r;
    }
    // 父进程只恢复自己的日志线程并等待通知，不参与存储挂载。
    if (forker.is_parent()) {
      g_ceph_context->_log->start();
      // 子进程可报告已转入后台或提前退出，父进程把非零等待结果统一转为 -ENXIO。
      if (forker.parent_wait(err) != 0) {
        return -ENXIO;
      }
      return 0;
    }
    // 子进程脱离原会话，再按新进程号展开配置、重启日志并写入进程号文件。
    setsid();
    global_init_postfork_start(g_ceph_context);
  }
  // 前台进程和后台子进程在此汇合，每个上下文只初始化一次公共服务线程。
  common_init_finish(g_ceph_context);
  // 尝试切到配置的工作目录，切换失败只记日志，后续相对路径仍从原目录解析。
  global_init_chdir(g_ceph_context);

  if (get_journal_fsid) {
    device_path = g_conf().get_val<std::string>("osd_journal");
    get_device_fsid = true;
  }
  if (get_device_fsid) {
    uuid_d uuid;
    int r = ObjectStore::probe_block_device_fsid(g_ceph_context, device_path,
						 &uuid);
    if (r < 0) {
      cerr << "failed to get device fsid for " << device_path
	   << ": " << cpp_strerror(r) << std::endl;
      forker.exit(1);
    }
    cout << uuid << std::endl;
    forker.exit(0);
  }

  if (!dump_pg_log.empty()) {
    common_init_finish(g_ceph_context);
    bufferlist bl;
    std::string error;

    if (bl.read_file(dump_pg_log.c_str(), &error) >= 0) {
      pg_log_entry_t e;
      auto p = bl.cbegin();
      while (!p.end()) {
	uint64_t pos = p.get_off();
	try {
	  decode(e, p);
	}
	catch (const ceph::buffer::error &e) {
	  derr << "failed to decode LogEntry at offset " << pos << dendl;
	  forker.exit(1);
	}
	derr << pos << ":\t" << e << dendl;
      }
    } else {
      derr << "unable to open " << dump_pg_log << ": " << error << dendl;
    }
    forker.exit(0);
  }

  // whoami
  char *end;
  // 从实体名取十进制编号，后面用它同时核对磁盘身份和声明通信身份。
  const char *id = g_conf()->name.get_id().c_str();
  int whoami = strtol(id, &end, 10);
  std::string data_path = g_conf().get_val<std::string>("osd_data");
  // 拒绝数字后有残留、没有读到数字或转换结果为负的编号。
  if (*end || end == id || whoami < 0) {
    derr << "must specify '-i #' where # is the osd number" << dendl;
    forker.exit(1);
  }

  // 后端类型和身份元数据都从数据目录查找，空路径不能继续。
  if (data_path.empty()) {
    derr << "must specify '--osd-data=foo' data path" << dendl;
    forker.exit(1);
  }

  // the store
  std::string store_type;
  {
    char fn[PATH_MAX];
    // 优先采用数据目录记录的后端类型，避免配置变更后用错存储实现。
    snprintf(fn, sizeof(fn), "%s/type", data_path.c_str());
    int fd = ::open(fn, O_RDONLY|O_CLOEXEC);
    // 只有打开失败才进入类型推断，文件打开后读不到内容会留下空类型。
    if (fd >= 0) {
      bufferlist bl;
      // 最多读入 64 字节，有内容时按末字节为换行符的约定截取类型名。
      bl.read_fd(fd, 64);
      if (bl.length()) {
	store_type = string(bl.c_str(), bl.length() - 1);  // drop \n
	dout(5) << "object store type is " << store_type << dendl;
      }
      // 类型名已复制到独立字符串，空文件也要关闭描述符。
      ::close(fd);
    } else if (mkfs) {
      store_type = g_conf().get_val<std::string>("osd_objectstore");
    } else {
      // hrm, infer the type
      // current 子目录可识别旧 FileStore 布局，但当前工厂会拒绝该类型。
      snprintf(fn, sizeof(fn), "%s/current", data_path.c_str());
      struct stat st;
      if (::stat(fn, &st) == 0 &&
	  S_ISDIR(st.st_mode)) {
	derr << "missing 'type' file, inferring filestore from current/ dir"
	     << dendl;
	store_type = "filestore";
      } else {
	// 这里用 stat 跟随符号链接，普通 block 链接返回的是目标类型，通常无法通过链接判断。
	snprintf(fn, sizeof(fn), "%s/block", data_path.c_str());
	if (::stat(fn, &st) == 0 &&
	    S_ISLNK(st.st_mode)) {
	  derr << "missing 'type' file, inferring bluestore from block symlink"
	       << dendl;
	  store_type = "bluestore";
	} else {
	  // 无法确定已有数据的布局时退出，避免按新建存储的默认类型启动。
	  derr << "missing 'type' file and unable to infer osd type" << dendl;
	  forker.exit(1);
	}
      }
    }
  }

  // 旧工厂接口仍接收日志路径和收窄为 32 位的标志，转调新接口时只保留类型和数据目录。
  std::string journal_path = g_conf().get_val<std::string>("osd_journal");
  uint32_t flags = g_conf().get_val<uint64_t>("osd_os_flags");
  // 工厂只创建后端对象，常驻服务路径到 OSD::init 才真正挂载。
  std::unique_ptr<ObjectStore> store = ObjectStore::create(g_ceph_context,
							   store_type,
							   data_path,
							   journal_path,
							   flags);
  // 工厂没有返回可用实现时以 -ENODEV 退出，不能继续读取元数据。
  if (!store) {
    derr << "unable to create object store" << dendl;
    forker.exit(-ENODEV);
  }


  if (mkkey) {
    common_init_finish(g_ceph_context);
    KeyRing keyring;

    EntityName ename{g_conf()->name};
    EntityAuth eauth;

    std::string keyring_path = g_conf().get_val<std::string>("keyring");
    int ret = keyring.load(g_ceph_context, keyring_path);
    if (ret == 0 &&
	keyring.get_auth(ename, eauth)) {
      derr << "already have key in keyring " << keyring_path << dendl;
    } else {
      eauth.key.create(g_ceph_context, CEPH_CRYPTO_AES256KRB5);
      keyring.add(ename, eauth);
      bufferlist bl;
      keyring.encode_plaintext(bl);
      int r = bl.write_file(keyring_path.c_str(), 0600);
      if (r)
	derr << TEXT_RED << " ** ERROR: writing new keyring to "
             << keyring_path << ": " << cpp_strerror(r) << TEXT_NORMAL
             << dendl;
      else
	derr << "created new key in keyring " << keyring_path << dendl;
    }
  }

  if (mkfs) {
    common_init_finish(g_ceph_context);

    if (g_conf().get_val<uuid_d>("fsid").is_zero()) {
      derr << "must specify cluster fsid" << dendl;
      forker.exit(-EINVAL);
    }

    int err = OSD::mkfs(g_ceph_context, std::move(store), g_conf().get_val<uuid_d>("fsid"),
                        whoami, osdspec_affinity);
    if (err < 0) {
      derr << TEXT_RED << " ** ERROR: error creating empty object store in "
	   << data_path << ": " << cpp_strerror(-err) << TEXT_NORMAL << dendl;
      forker.exit(1);
    }
    dout(0) << "created object store " << data_path
	    << " for osd." << whoami
	    << " fsid " << g_conf().get_val<uuid_d>("fsid")
	    << dendl;
    forker.exit(0);
  }
  if (mkkey) {
    forker.exit(0);
  }
  // Run a benchmark if specified
  if (run_benchmark) {
    store->mount();
    tl::expected<std::string, int> res =
      OSD::run_osd_bench(g_ceph_context, store.get());
    if (!res.has_value()) {
      int ret = res.error();
      derr << TEXT_RED << " ** ERROR: error running benchmark: "
           << cpp_strerror(ret) << TEXT_NORMAL << dendl;
      cerr << " ** ERROR: error running benchmark: "
           << cpp_strerror(ret) << std::endl;
      forker.exit(ret);
    }
    cout << res.value() << std::endl;
    store->umount();
    forker.exit(0);
  }
  if (mkjournal) {
    common_init_finish(g_ceph_context);
    int err = store->mkjournal();
    if (err < 0) {
      derr << TEXT_RED << " ** ERROR: error creating fresh journal "
           << journal_path << " for object store " << data_path << ": "
           << cpp_strerror(-err) << TEXT_NORMAL << dendl;
      forker.exit(1);
    }
    derr << "created new journal " << journal_path
	 << " for object store " << data_path << dendl;
    forker.exit(0);
  }
  if (check_wants_journal) {
    if (store->wants_journal()) {
      cout << "wants journal: yes" << std::endl;
      forker.exit(0);
    } else {
      cout << "wants journal: no" << std::endl;
      forker.exit(1);
    }
  }
  if (check_allows_journal) {
    if (store->allows_journal()) {
      cout << "allows journal: yes" << std::endl;
      forker.exit(0);
    } else {
      cout << "allows journal: no" << std::endl;
      forker.exit(1);
    }
  }
  if (check_needs_journal) {
    if (store->needs_journal()) {
      cout << "needs journal: yes" << std::endl;
      forker.exit(0);
    } else {
      cout << "needs journal: no" << std::endl;
      forker.exit(1);
    }
  }
  if (flushjournal) {
    common_init_finish(g_ceph_context);
    int err = store->mount();
    if (err < 0) {
      derr << TEXT_RED << " ** ERROR: error flushing journal " << journal_path
	   << " for object store " << data_path
	   << ": " << cpp_strerror(-err) << TEXT_NORMAL << dendl;
      goto flushjournal_out;
    }
    store->umount();
    derr << "flushed journal " << journal_path
	 << " for object store " << data_path
	 << dendl;
flushjournal_out:
    store.reset();
    forker.exit(err < 0 ? 1 : 0);
  }
  if (dump_journal) {
    common_init_finish(g_ceph_context);
    int err = store->dump_journal(cout);
    if (err < 0) {
      derr << TEXT_RED << " ** ERROR: error dumping journal " << journal_path
	   << " for object store " << data_path
	   << ": " << cpp_strerror(-err) << TEXT_NORMAL << dendl;
      forker.exit(1);
    }
    derr << "dumped journal " << journal_path
	 << " for object store " << data_path
	 << dendl;
    forker.exit(0);
  }

  if (convertfilestore) {
    int err = store->mount();
    if (err < 0) {
      derr << TEXT_RED << " ** ERROR: error mounting store " << data_path
	   << ": " << cpp_strerror(-err) << TEXT_NORMAL << dendl;
      forker.exit(1);
    }
    err = store->upgrade();
    store->umount();
    if (err < 0) {
      derr << TEXT_RED << " ** ERROR: error converting store " << data_path
	   << ": " << cpp_strerror(-err) << TEXT_NORMAL << dendl;
      forker.exit(1);
    }
    forker.exit(0);
  }

  // 下面核对磁盘格式和身份，集群 UUID 与单个 OSD 的 UUID 分开保存。
  string magic;
  uuid_d cluster_fsid, osd_fsid;
  // 旧存储可能没有版本记录，读取不到时保留未知值。
  ceph_release_t require_osd_release = ceph_release_t::unknown;
  int w;
  // 借用尚未挂载的后端读取元数据，磁盘上的编号写入 w，保留启动参数供比对。
  int r = OSD::peek_meta(store.get(), &magic, &cluster_fsid, &osd_fsid, &w,
			 &require_osd_release);
  // 必需字段读取失败或 UUID 解析失败都终止启动，操作不受支持时额外提示检查扩展属性。
  if (r < 0) {
    derr << TEXT_RED << " ** ERROR: unable to open OSD superblock on "
	 << data_path << ": " << cpp_strerror(-r)
	 << TEXT_NORMAL << dendl;
    if (r == -ENOTSUP) {
      derr << TEXT_RED << " **        please verify that underlying storage "
	   << "supports xattrs" << TEXT_NORMAL << dendl;
    }
    forker.exit(1);
  }
  // 防止用另一个 OSD 的数据目录对外声明当前编号。
  if (w != whoami) {
    derr << "OSD id " << w << " != my id " << whoami << dendl;
    forker.exit(1);
  }
  // 编号相同仍须匹配磁盘格式标记。
  if (strcmp(magic.c_str(), CEPH_OSD_ONDISK_MAGIC)) {
    derr << "OSD magic " << magic << " != my " << CEPH_OSD_ONDISK_MAGIC
	 << dendl;
    forker.exit(1);
  }

  if (get_cluster_fsid) {
    cout << cluster_fsid << std::endl;
    forker.exit(0);
  }
  if (get_osd_fsid) {
    cout << osd_fsid << std::endl;
    forker.exit(0);
  }

  {
    ostringstream err;
    // 已知版本比当前程序落后超过两个发行版时拒绝直接升级，未知版本放行。
    if (!can_upgrade_from(require_osd_release, "require_osd_release", err)) {
      derr << err.str() << dendl;
      forker.exit(1);
    }
  }

  // consider objectstore numa node
  // 只查询存储所在的 NUMA 节点，未得到有效编号时仍可继续选址。
  int os_numa_node = -1;
  r = store->get_numa_node(&os_numa_node, nullptr, nullptr);
  if (r >= 0 && os_numa_node >= 0) {
    dout(1) << " objectstore numa_node " << os_numa_node << dendl;
  }
  // 默认不偏向任何节点，开启选项后才把存储位置作为网卡选择偏好。
  int iface_preferred_numa_node = -1;
  if (g_conf().get_val<bool>("osd_numa_prefer_iface")) {
    iface_preferred_numa_node = os_numa_node;
  }

  // messengers
  // 两张网可分别指定通信实现，未指定的一侧独立回退到通用配置。
  std::string msg_type = g_conf().get_val<std::string>("ms_type");
  std::string public_msg_type =
    g_conf().get_val<std::string>("ms_public_type");
  std::string cluster_msg_type =
    g_conf().get_val<std::string>("ms_cluster_type");

  public_msg_type = public_msg_type.empty() ? msg_type : public_msg_type;
  cluster_msg_type = cluster_msg_type.empty() ? msg_type : cluster_msg_type;
  // 同一次启动的各条通道共用随机标识，便于区分同一编号的不同进程实例。
  uint64_t nonce = Messenger::get_random_nonce();
  // 公网通道承接客户端请求，后续作为 OSD 的 client_messenger 注册分发器。
  Messenger *ms_public = Messenger::create(g_ceph_context, public_msg_type,
					   entity_name_t::OSD(whoami), "client", nonce);
  // 集群通道承接 OSD 之间的复制、恢复和对等协商消息。
  Messenger *ms_cluster = Messenger::create(g_ceph_context, cluster_msg_type,
					    entity_name_t::OSD(whoami), "cluster", nonce);
  // 两个心跳客户端分别经集群网和公网向邻居发起探测。
  Messenger *ms_hb_back_client = Messenger::create(g_ceph_context, cluster_msg_type,
					     entity_name_t::OSD(whoami), "hb_back_client", nonce);
  Messenger *ms_hb_front_client = Messenger::create(g_ceph_context, public_msg_type,
					     entity_name_t::OSD(whoami), "hb_front_client", nonce);
  // 两侧各有独立的心跳监听端，收到的探测交给心跳分发器。
  Messenger *ms_hb_back_server = Messenger::create(g_ceph_context, cluster_msg_type,
						   entity_name_t::OSD(whoami), "hb_back_server", nonce);
  Messenger *ms_hb_front_server = Messenger::create(g_ceph_context, public_msg_type,
						    entity_name_t::OSD(whoami), "hb_front_server", nonce);
  // 内部 Objecter 主动发出对象请求，用单独的公网通道接收回复。
  Messenger *ms_objecter = Messenger::create(g_ceph_context, public_msg_type,
					     entity_name_t::OSD(whoami), "ms_objecter", nonce);
  // 构造 OSD 需要全部七个实例，任何一条通道缺失都在设置策略前退出。
  if (!ms_public || !ms_cluster || !ms_hb_front_client || !ms_hb_back_client || !ms_hb_back_server || !ms_hb_front_server || !ms_objecter)
    forker.exit(1);
  // 集群通信和四条心跳通道均按 OSD 间协议协商版本。
  ms_cluster->set_cluster_protocol(CEPH_OSD_PROTOCOL);
  ms_hb_front_client->set_cluster_protocol(CEPH_OSD_PROTOCOL);
  ms_hb_back_client->set_cluster_protocol(CEPH_OSD_PROTOCOL);
  ms_hb_back_server->set_cluster_protocol(CEPH_OSD_PROTOCOL);
  ms_hb_front_server->set_cluster_protocol(CEPH_OSD_PROTOCOL);

  dout(0) << "starting osd." << whoami
          << " osd_data " << data_path
          << " " << ((journal_path.empty()) ?
		    "(no journal)" : journal_path)
          << dendl;

  // 以字节计量公网客户端消息占用的总空间，零值关闭这一维度的等待。
  uint64_t message_size =
    g_conf().get_val<Option::size_t>("osd_client_message_size_cap");
  boost::scoped_ptr<Throttle> client_byte_throttler(
    new Throttle(g_ceph_context, "osd_client_bytes", message_size));
  // 另按消息条数限流，避免大量小请求只占少量字节却积压过多消息。
  uint64_t message_cap = g_conf().get_val<uint64_t>("osd_client_message_cap");
  boost::scoped_ptr<Throttle> client_msg_throttler(
    new Throttle(g_ceph_context, "osd_client_messages", message_cap));

  // All feature bits 0 - 34 should be present from dumpling v0.67 forward
  // 只有下方显式传入此掩码的连接策略才要求对端具备这三项能力。
  uint64_t osd_required =
    CEPH_FEATURE_UID |
    CEPH_FEATURE_PGID64 |
    CEPH_FEATURE_OSDENC;

  // 公网默认按无状态服务端接入，同时登记客户端连接。
  ms_public->set_default_policy(Messenger::Policy::stateless_registered_server(0));
  // 仅公网客户端共享这两份配额，操作从调度器出队时仍可能持有消息。
  // OpRequest 注销时清空数据和载荷并交还消息名额，消息析构也会归还剩余额度。
  ms_public->set_policy_throttlers(entity_name_t::TYPE_CLIENT,
				   client_byte_throttler.get(),
				   client_msg_throttler.get());
  // 对监视器和管理器则由本端主动连接，允许断线丢消息并要求上述特性。
  ms_public->set_policy(entity_name_t::TYPE_MON,
                        Messenger::Policy::lossy_client(osd_required));
  ms_public->set_policy(entity_name_t::TYPE_MGR,
                        Messenger::Policy::lossy_client(osd_required));

  // 集群网默认无状态接入，对监视器单独采用可丢消息的客户端策略。
  ms_cluster->set_default_policy(Messenger::Policy::stateless_server(0));
  ms_cluster->set_policy(entity_name_t::TYPE_MON, Messenger::Policy::lossy_client(0));
  // OSD 对等连接采用无损策略，客户端连接仍按无状态服务端处理。
  ms_cluster->set_policy(entity_name_t::TYPE_OSD,
			 Messenger::Policy::lossless_peer(osd_required));
  ms_cluster->set_policy(entity_name_t::TYPE_CLIENT,
			 Messenger::Policy::stateless_server(0));

  // 两侧心跳探测都允许丢失，接收端无需维护无损重传状态。
  ms_hb_front_client->set_policy(entity_name_t::TYPE_OSD,
			  Messenger::Policy::lossy_client(0));
  ms_hb_back_client->set_policy(entity_name_t::TYPE_OSD,
			  Messenger::Policy::lossy_client(0));
  ms_hb_back_server->set_policy(entity_name_t::TYPE_OSD,
				Messenger::Policy::stateless_server(0));
  ms_hb_front_server->set_policy(entity_name_t::TYPE_OSD,
				 Messenger::Policy::stateless_server(0));

  // 内部对象客户端要求对端支持 OSD 回复复用。
  ms_objecter->set_default_policy(Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));

  entity_addrvec_t public_addrs, public_bind_addrs, cluster_addrs;
  // 先选对外公布的公网地址，选址失败时无法建立客户端入口。
  r = pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC, &public_addrs,
		     iface_preferred_numa_node);
  if (r < 0) {
    derr << "Failed to pick public address." << dendl;
    forker.exit(1);
  } else {
    dout(10) << "picked public_addrs " << public_addrs << dendl;
  }
  // 本地监听地址允许与公布地址不同，单独读取绑定配置。
  r = pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC_BIND,
		     &public_bind_addrs, iface_preferred_numa_node);
  // 仅未配置绑定地址时沿用公布地址，其他选址错误直接终止启动。
  if (r == -ENOENT) {
    dout(10) << "there is no public_bind_addrs, defaulting to public_addrs"
	     << dendl;
    public_bind_addrs = public_addrs;
  } else if (r < 0) {
    derr << "Failed to pick public bind address." << dendl;
    forker.exit(1);
  } else {
    dout(10) << "picked public_bind_addrs " << public_bind_addrs << dendl;
  }
  // 集群通信和后端心跳共用这组网络地址，选址失败不能只启动公网服务。
  r = pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_CLUSTER, &cluster_addrs,
		     iface_preferred_numa_node);
  if (r < 0) {
    derr << "Failed to pick cluster address." << dendl;
    forker.exit(1);
  }

  // 同时提交监听地址和公布地址，异步网络栈尚未就绪时可推迟实际绑定。
  if (ms_public->bindv(public_bind_addrs, public_addrs) < 0) {
    derr << "Failed to bind to " << public_bind_addrs << dendl;
    forker.exit(1);
  }

  // 集群通道只提交一组地址，绑定报错和公网通道一样直接退出。
  if (ms_cluster->bindv(cluster_addrs) < 0)
    forker.exit(1);

  // 低延迟选项只调整四条心跳通道的套接字优先级，不改变 PG 操作的调度优先级。
  bool is_delay = g_conf().get_val<bool>("osd_heartbeat_use_min_delay_socket");
  if (is_delay) {
    ms_hb_front_client->set_socket_priority(SOCKET_PRIORITY_MIN_DELAY);
    ms_hb_back_client->set_socket_priority(SOCKET_PRIORITY_MIN_DELAY);
    ms_hb_back_server->set_socket_priority(SOCKET_PRIORITY_MIN_DELAY);
    ms_hb_front_server->set_socket_priority(SOCKET_PRIORITY_MIN_DELAY);
  }

  // 复制实际监听地址并逐个清零端口，让前端心跳另选端口而不改公网业务地址。
  entity_addrvec_t hb_front_addrs = public_bind_addrs;
  for (auto& a : hb_front_addrs.v) {
    a.set_port(0);
  }
  // 服务端使用整组地址，客户端只传首地址供启用连接前绑定时使用。
  if (ms_hb_front_server->bindv(hb_front_addrs) < 0)
    forker.exit(1);
  if (ms_hb_front_client->client_bind(hb_front_addrs.front()) < 0)
    forker.exit(1);

  // 后端心跳沿用集群网接口，同样清除业务端口以独立监听。
  entity_addrvec_t hb_back_addrs = cluster_addrs;
  for (auto& a : hb_back_addrs.v) {
    a.set_port(0);
  }
  // 后端监听或客户端源地址设置任一报错时退出，避免缺少一侧探测通道。
  if (ms_hb_back_server->bindv(hb_back_addrs) < 0)
    forker.exit(1);
  if (ms_hb_back_client->client_bind(hb_back_addrs.front()) < 0)
    forker.exit(1);

  // install signal handlers
  // 先启动异步信号处理线程，此时挂起信号只触发重新打开日志。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);

  TracepointProvider::initialize<osd_tracepoint_traits>(g_ceph_context);
  TracepointProvider::initialize<os_tracepoint_traits>(g_ceph_context);
  TracepointProvider::initialize<bluestore_tracepoint_traits>(g_ceph_context);
#ifdef WITH_OSD_INSTRUMENT_FUNCTIONS
  TracepointProvider::initialize<cyg_profile_traits>(g_ceph_context);
#endif

  srand(time(NULL) + getpid());

  // 按配置的线程数启动共享异步执行池，PG 操作另由 OSD 的分片工作线程处理。
  ceph::async::io_context_pool poolctx(
    cct->_conf.get_val<std::uint64_t>("osd_asio_thread_count"));

  // 监视器客户端借用该线程池，生存期覆盖后面创建的 OSD。
  MonClient mc(g_ceph_context, poolctx);
  // 先取得联系监视器的初始地址，建图失败直接返回，认证留到 OSD::init。
  if (mc.build_initial_monmap() < 0)
    return -1;
  // 构造初始监视器列表后再次按当前配置尝试切换工作目录。
  global_init_chdir(g_ceph_context);

  // 加载本地 PG 前先检查并预载配置的纠删码插件，失败时不再构造 OSD。
  if (global_init_preload_erasure_code(g_ceph_context) < 0) {
    forker.exit(1);
  }

  // 存储所有权移入 OSD，七个通信实例、监视器客户端和线程池由主函数保留。
  // 构造函数先接收集群通道再接收公网通道，心跳参数则按发起端和监听端分组。
  osdptr = new OSD(g_ceph_context,
		   std::move(store),
		   whoami,
		   ms_cluster,
		   ms_public,
		   ms_hb_front_client,
		   ms_hb_back_client,
		   ms_hb_front_server,
		   ms_hb_back_server,
		   ms_objecter,
		   &mc,
		   data_path,
		   journal_path,
		   poolctx);

  // 在 OSD 锁下检查存储是否已被占用并登记配置观察者，此时尚未挂载。
  int err = osdptr->pre_init();
  // 例如存储已被占用会返回 -EBUSY，在启动消息通道前报告失败。
  if (err < 0) {
    derr << TEXT_RED << " ** ERROR: osd pre_init failed: " << cpp_strerror(-err)
	 << TEXT_NORMAL << dendl;
    forker.exit(1);
  }

  // 先启动通信实例，公网通道要等 init 注册分发器后才能把请求交给 OSD。
  ms_public->start();
  // 前后端的收发通道都交给独立的心跳分发器。
  ms_hb_front_client->start();
  ms_hb_back_client->start();
  ms_hb_front_server->start();
  ms_hb_back_server->start();
  // 集群消息交给 OSD，内部对象请求的回复交给 Objecter。
  ms_cluster->start();
  ms_objecter->start();

  // start osd
  // init 挂载存储、载入 PG，在公网和集群通道注册 OSD，并启动分片操作线程池。
  // ms_fast_dispatch 可直接按目标分片入队，需重新定位的请求在会话锁下按序检查最低映射版本。
  // 工作线程持 PG 锁调用 do_request，映射落后时按来源暂存，激活新图后把队首达标的整组请求重新入队。
  err = osdptr->init();
  // 初始化返回负值时退出，后台子进程还会向父进程报告失败。
  if (err < 0) {
    derr << TEXT_RED << " ** ERROR: osd init failed: " << cpp_strerror(-err)
         << TEXT_NORMAL << dendl;
    forker.exit(1);
  }

  // -- daemonize --

  // 初始化期间保留标准输出和错误流，后台子进程到这里才完成重定向。
  if (g_conf()->daemonize) {
    global_init_postfork_finish(g_ceph_context);
    // 解除父进程的等待，此时启动流程仍可能在等健康检查或监视器返回映射版本。
    forker.daemonize();
  }


  // 两种终止信号各注册一次性回调，由 OSD::shutdown 判断是否已在停机。
  register_async_signal_handler_oneshot(SIGINT, handle_osd_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_osd_signal);

  osdptr->final_init();

  if (g_conf().get_val<bool>("inject_early_sigterm"))
    kill(getpid(), SIGTERM);

  // 常规停机由 OSD::shutdown 关闭各通道，主线程在此等待退出，快速停机可直接结束进程。
  ms_public->wait();
  // 等两侧心跳收发通道停止后，还要等集群通信和内部对象客户端退出。
  ms_hb_front_client->wait();
  ms_hb_back_client->wait();
  ms_hb_front_server->wait();
  ms_hb_back_server->wait();
  ms_cluster->wait();
  ms_objecter->wait();

  // 先撤销日志和停机回调，再结束信号线程，避免回调访问已销毁的 OSD。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  unregister_async_signal_handler(SIGINT, handle_osd_signal);
  unregister_async_signal_handler(SIGTERM, handle_osd_signal);
  shutdown_async_signal_handler();

  // done
  // 停止异步上下文并等待线程退出，随后才能销毁回调可能引用的 OSD。
  poolctx.stop();
  delete osdptr;
  // OSD 已不再使用这些借入的通信实例，由主线程逐一释放。
  delete ms_public;
  delete ms_hb_front_client;
  delete ms_hb_back_client;
  delete ms_hb_front_server;
  delete ms_hb_back_server;
  delete ms_cluster;
  delete ms_objecter;

  // 公网策略只保存限流器指针，等通信实例销毁后再释放字节和条数限流器。
  client_byte_throttler.reset();
  client_msg_throttler.reset();

  // cd on exit, so that gmon.out (if any) goes into a separate directory for each node.
  char s[20];
  snprintf(s, sizeof(s), "gmon/%d", getpid());
  if ((mkdir(s, 0755) == 0) && (chdir(s) == 0)) {
    dout(0) << "ceph-osd: gmon.out should be in " << s << dendl;
  }

  return 0;
}
