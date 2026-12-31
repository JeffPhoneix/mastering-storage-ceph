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
#include <pthread.h>

#include <iostream>
#include <string>

#include "common/async/context_pool.h"
#include "include/ceph_features.h"
#include "include/compat.h"
#include "include/random.h"

#include "common/config.h"
#include "common/debug.h"
#include "common/strtol.h"
#include "common/numa.h"

#include "mon/MonMap.h"
#include "mds/MDSDaemon.h"

#include "msg/Messenger.h"

#include "common/Timer.h"
#include "common/ceph_argparse.h"
#include "common/pick_address.h"
#include "common/Preforker.h"

#include "global/global_init.h"
#include "global/signal_handler.h"
#include "global/pidfile.h"

#include "mon/MonClient.h"

#include "auth/KeyRing.h"

#include "perfglue/heap_profiler.h"

#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds

using std::cerr;
using std::cout;
using std::vector;

static void usage()
{
  cout << "usage: ceph-mds -i <ID> [flags]\n"
       << "  -m monitorip:port\n"
       << "        connect to monitor at given address\n"
       << "  --debug_mds n\n"
       << "        debug MDS level (e.g. 10)\n"
       << std::endl;
  generic_server_usage();
}


// 主线程构造守护进程后发布此指针，供异步信号回调定位同一个实例。
MDSDaemon *mds = NULL;


// 将中断和终止信号交给守护进程，由它在 mds_lock 下判断是否已开始关闭。
static void handle_mds_signal(int signum)
{
  // 没有实例时无法发起关闭。
  if (mds)
    mds->handle_signal(signum);
}

// 建立 MDS 的通信和监视器连接，把消息分发交给守护进程，主线程等待停机。
int main(int argc, const char **argv)
{
  ceph_pthread_setname("ceph-mds");

  // 在参数副本上逐项移除已识别的选项，保留原始 argv 供进程重启。
  auto args = argv_to_vec(argc, argv);
  // 无参数视为启动错误，显式请求帮助则打印用法并正常退出。
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 按 MDS 守护进程身份解析通用选项并装入配置，后续从中读取实例名和网络设置。
  auto cct = global_init(NULL, args,
			 CEPH_ENTITY_TYPE_MDS, CODE_ENVIRONMENT_DAEMON, 0);
  ceph_heap_profiler_init();

  // 节点编号从零开始，负值让进程沿用现有的 CPU 亲和性。
  int numa_node = g_conf().get_val<int64_t>("mds_numa_node");
  // 保存节点 CPU 列表解析出的编号上界和位图，稀疏编号下上界不等于 CPU 数量。
  size_t numa_cpu_set_size = 0;
  cpu_set_t numa_cpu_set;
  if (numa_node >= 0) {
    // 先查出该节点对应的逻辑 CPU，查询失败时跳过绑定并继续启动。
    int r = get_numa_node_cpu_set(numa_node, &numa_cpu_set_size, &numa_cpu_set);
    if (r < 0) {
      dout(1) << __func__ << " unable to determine mds numa node " << numa_node
              << " CPUs" << dendl;
      numa_node = -1;
    } else {
      // 对已有线程逐一设置亲和性，失败只记录错误，不回滚已生效的设置。
      r = set_cpu_affinity_all_threads(numa_cpu_set_size, &numa_cpu_set);
      if (r < 0) {
        derr << __func__ << " failed to set numa affinity: " << cpp_strerror(r)
        << dendl;
      }
    }
  } else {
    dout(1) << __func__ << " not setting numa affinity" << dendl;
  }
  std::string val, action;
  // 遍历通用解析器剩下的参数，匹配成功时解析函数自行推进迭代器。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    // 双横线结束选项解析，其后的内容不再按 MDS 选项检查。
    if (ceph_argparse_double_dash(args, i)) {
      break;
    }
    // 兼容旧命令行并消费选项值，备机角色仍由 MDSMap 决定。
    else if (ceph_argparse_witharg(args, i, &val, "--hot-standby", (char*)NULL)) {
      dout(0) << "--hot-standby is obsolete and has no effect" << dendl;
    }
    // 其余未识别参数在创建子进程前报错退出。
    else {
      derr << "Error: can't understand argument: " << *i << "\n" << dendl;
      exit(1);
    }
  }

  // 后台启动时通过父子进程间的套接字对报告早期失败或通知父进程退出。
  Preforker forker;

  entity_addrvec_t addrs;
  // 选出公共网络的候选地址，入口未检查选址返回值，稍后单独检查绑定结果。
  pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC, &addrs);

  // Normal startup
  // 要求显式指定守护进程的实例名，此时监视器还没有为它分配服务编号。
  if (g_conf()->name.has_default_id()) {
    derr << "must specify '-i name' with the ceph-mds instance name" << dendl;
    exit(1);
  }

  // 先排除空串再读取首字符，首位是数字的名字也不能用作 MDS 标识。
  if (g_conf()->name.get_id().empty() ||
      (g_conf()->name.get_id()[0] >= '0' && g_conf()->name.get_id()[0] <= '9')) {
    derr << "MDS id '" << g_conf()->name << "' is invalid. "
      "MDS names may not start with a numeric digit." << dendl;
    exit(1);
  }

  // 前台模式写好 PID 文件后返回负值，只有后台模式才暂停日志线程并进入派生流程。
  if (global_init_prefork(g_ceph_context) >= 0) {
    std::string err;
    // 建立通知通道并派生子进程，失败时直接返回准备阶段的错误码。
    int r = forker.prefork(err);
    if (r < 0) {
      cerr << err << std::endl;
      return r;
    }
    // 父进程等待后台化通知或子进程退出，等待结果非零时统一返回 -ENXIO。
    if (forker.is_parent()) {
      if (forker.parent_wait(err) != 0) {
        return -ENXIO;
      }
      return 0;
    }
    // 子进程恢复日志线程，用自己的进程号写入 PID 文件。
    global_init_postfork_start(g_ceph_context);
  }
  // 前台进程和后台子进程在这里汇合，启动公共服务线程。
  common_init_finish(g_ceph_context);
  // 配置了工作目录时尝试切换，切换失败只记日志并继续启动。
  global_init_chdir(g_ceph_context);

  // 公共网络未单独指定通信实现时沿用全局类型。
  std::string public_msgr_type = g_conf()->ms_public_type.empty() ? g_conf().get_val<std::string>("ms_type") : g_conf()->ms_public_type;
  // 先用 -1 占位尚未确定的 MDS 编号，随机 nonce 用于区分不同启动实例。
  Messenger *msgr = Messenger::create(g_ceph_context, public_msgr_type,
				      entity_name_t::MDS(-1), "mds",
				      Messenger::get_random_nonce());
  // 创建失败时后台子进程先通知父进程，前台进程直接以状态码 1 退出。
  if (!msgr)
    forker.exit(1);
  // 与同类 MDS 建连时使用 MDS 的集群协议版本。
  msgr->set_cluster_protocol(CEPH_MDS_PROTOCOL);

  cout << "starting " << g_conf()->name << " at " << msgr->get_myaddrs()
       << std::endl;
  // 默认要求对端支持 OSD 应答复用，下面按对端类型指定的策略各自声明所需特性。
  uint64_t required =
    CEPH_FEATURE_OSDREPLYMUX;

  // 对未单列的对端采用有损客户端策略，连接断开时允许丢弃消息。
  msgr->set_default_policy(Messenger::Policy::lossy_client(required));
  // 连接监视器时要求 UID 和 64 位 PG 标识支持。
  msgr->set_policy(entity_name_t::TYPE_MON,
                   Messenger::Policy::lossy_client(CEPH_FEATURE_UID |
                                                   CEPH_FEATURE_PGID64));
  // MDS 之间用无损对等连接，断线重连时保留待重发的消息。
  msgr->set_policy(entity_name_t::TYPE_MDS,
                   Messenger::Policy::lossless_peer(CEPH_FEATURE_UID));
  // 面向文件系统客户端保留连接状态，零表示此策略没有额外必需的特性位。
  msgr->set_policy(entity_name_t::TYPE_CLIENT,
                   Messenger::Policy::stateful_server(0));

  // 在启动消息线程前绑定公共地址，绑定失败就走早期退出通道。
  int r = msgr->bindv(addrs);
  if (r < 0)
    forker.exit(1);

  // set up signal handlers, now that we've daemonized/forked.
  // 在最终运行的进程中启动异步信号处理线程，先接收重新打开日志的请求。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);
  
  // get monmap
  // 启动两个工作线程，监视器客户端和 MDS 守护进程共用这个异步执行环境。
  ceph::async::io_context_pool ctxpool(2);
  MonClient mc(g_ceph_context, ctxpool);
  // 先建立联系监视器所需的初始地址表，失败就退出，认证和订阅在守护进程初始化时进行。
  if (mc.build_initial_monmap() < 0)
    forker.exit(1);
  // 构造初始监视器映射后再次按配置尝试切换工作目录。
  global_init_chdir(g_ceph_context);

  // 先启动通信线程，稍后由 MDSDaemon::init 注册消息分发器。
  msgr->start();

  // start mds
  // 以实例名创建守护进程，收到分配了 rank 的 MDSMap 后才创建对应的请求分发对象。
  mds = new MDSDaemon(g_conf()->name.get_id().c_str(), msgr, &mc, ctxpool);

  // in case we have to respawn...
  // respawn 会用原始参数重建启动命令，不能传入已消费通用选项的 args。
  mds->orig_argc = argc;
  mds->orig_argv = argv;

  if (g_conf()->daemonize) {
    // 早期启动信息输出完毕，子进程重定向标准输出，并按配置决定是否关闭标准错误。
    global_init_postfork_finish(g_ceph_context);
    // 此时即通知父进程可以退出，监视器认证仍可能在下一步失败。
    forker.daemonize();
  }

  // 注册信标和守护进程分发器，向监视器认证并订阅决定本实例职责的 MDSMap。
  r = mds->init();
  if (r < 0) {
    // 认证等失败路径已发起停机，等通信线程退出后跳到公共清理段，跳过下方信号注销。
    msgr->wait();
    goto shutdown;
  }

  // init 返回非负值后为两种退出信号各注册一次性回调，守护进程用 stopping 防止重复关闭。
  register_async_signal_handler_oneshot(SIGINT, handle_mds_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_mds_signal);

  if (g_conf()->inject_early_sigterm)
    kill(getpid(), SIGTERM);

  // 主线程等待通信层关闭，运行期间由分发线程在 mds_lock 下把非核心消息交给已有的 rank。
  msgr->wait();

  // 先撤销各信号的回调，再停止信号处理线程，避免销毁实例后回调仍访问全局指针。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  unregister_async_signal_handler(SIGINT, handle_mds_signal);
  unregister_async_signal_handler(SIGTERM, handle_mds_signal);
  shutdown_async_signal_handler();

 shutdown:
  // 停止共享事件循环并等待工作线程退出，随后才能回收它们使用的对象。
  ctxpool.stop();
  // yuck: grab the mds lock, so we can be sure that whoever in *mds
  // called shutdown finishes what they were doing.
  // 发起通信关闭的线程可能还在锁内收尾，主线程取得同一把锁后才算等过这段临界区。
  mds->mds_lock.lock();
  // 这里只需等前一个持锁者退出，后续析构不持有实例自身的锁。
  mds->mds_lock.unlock();

  // 无论是否满足完整析构条件，都在退出前移除 PID 文件。
  pidfile_remove();

  // only delete if it was a clean shutdown (to aid memory leak
  // detection, etc.).  don't bother if it was a suicide.
  // 未创建 rank 或 rank 已处于停止状态时，先析构守护进程，再释放它引用的通信对象。
  if (mds->is_clean_shutdown()) {
    delete mds;
    delete msgr;
  }

  // cd on exit, so that gmon.out (if any) goes into a separate directory for each node.
  char s[20];
  snprintf(s, sizeof(s), "gmon/%d", getpid());
  if ((mkdir(s, 0755) == 0) && (chdir(s) == 0)) {
    cerr << "ceph-mds: gmon.out should be in " << s << std::endl;
  }

  // 初始化失败若经 shutdown 到达这里，也不会把 init 的负错误码作为进程退出状态返回。
  return 0;
}
