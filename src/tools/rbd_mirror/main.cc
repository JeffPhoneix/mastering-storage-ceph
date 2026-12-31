// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "Mirror.h"
#include "Types.h"

#include <vector>

// 异步信号处理入口通过此指针找到当前守护进程实例。
rbd::mirror::Mirror *mirror = nullptr;
PerfCounters *g_journal_perf_counters = nullptr;
PerfCounters *g_snapshot_perf_counters = nullptr;

void usage() {
  std::cout << "usage: rbd-mirror [options...]" << std::endl;
  std::cout << "options:\n";
  std::cout << "  -m monaddress[:port]      connect to specified monitor\n";
  std::cout << "  --keyring=<path>          path to keyring for local cluster\n";
  std::cout << "  --log-file=<logfile>       file to log debug output\n";
  std::cout << "  --debug-rbd-mirror=<log-level>/<memory-level>  set rbd-mirror debug level\n";
  generic_server_usage();
}

// 将已注册的信号转交给镜像主循环所属对象。
static void handle_signal(int signum)
{
  // 信号处理先于实例创建启用，实例尚未就绪时跳过转发。
  if (mirror)
    // 挂起信号触发日志重开，中断和终止信号请求主循环退出。
    mirror->handle_signal(signum);
}

// 初始化本地镜像服务，进入池配置刷新循环并在退出时统一清理。
int main(int argc, const char **argv)
{
  // 将命令行转换为公共初始化流程可消费的参数列表。
  auto args = argv_to_vec(argc, argv);
  // 缺少参数时以失败退出，尚未建立集群连接。
  if (args.empty()) {
    std::cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  // 显式请求帮助时正常退出，不启动守护进程。
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 以客户端身份访问集群，同时采用非特权守护进程的默认配置。
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_DAEMON,
			 CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);

  // 仅在配置要求后台运行时执行守护进程化。
  if (g_conf()->daemonize) {
    global_init_daemonize(g_ceph_context);
  }

  // 完成进程级公共初始化后再启用异步信号分发。
  common_init_finish(g_ceph_context);

  // 先建立异步处理机制，后续信号由注册的入口转发。
  init_async_signal_handler();
  // 日志可被多次重开，因此持续接收挂起信号。
  register_async_signal_handler(SIGHUP, handle_signal);
  // 两个退出信号各自只注册一次性处理器。
  register_async_signal_handler_oneshot(SIGINT, handle_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_signal);

  // 从原始命令行重新取参，供池重放器初始化连接时解析。
  auto cmd_args = argv_to_vec(argc, argv);

  // disable unnecessary librbd cache
  // 在创建镜像客户端前禁用本进程不需要的 librbd 缓存。
  g_ceph_context->_conf.set_val_or_die("rbd_cache", "false");

  auto prio =
      g_ceph_context->_conf.get_val<int64_t>("rbd_mirror_perf_stats_prio");
  {
    PerfCountersBuilder plb(g_ceph_context, "rbd_mirror_journal",
                            rbd::mirror::l_rbd_mirror_journal_first,
                            rbd::mirror::l_rbd_mirror_journal_last);
    plb.add_u64_counter(rbd::mirror::l_rbd_mirror_journal_entries, "entries",
                        "Number of entries replayed", nullptr, prio);
    plb.add_u64_counter(rbd::mirror::l_rbd_mirror_journal_replay_bytes,
                        "replay_bytes", "Total bytes replayed", nullptr, prio,
                        unit_t(UNIT_BYTES));
    plb.add_time_avg(rbd::mirror::l_rbd_mirror_journal_replay_latency,
                     "replay_latency", "Replay latency", nullptr, prio);
    g_journal_perf_counters = plb.create_perf_counters();
  }
  {
    PerfCountersBuilder plb(
        g_ceph_context, "rbd_mirror_snapshot",
        rbd::mirror::l_rbd_mirror_snapshot_first,
        rbd::mirror::l_rbd_mirror_snapshot_remote_timestamp);
    plb.add_u64_counter(rbd::mirror::l_rbd_mirror_snapshot_snapshots,
                        "snapshots", "Number of snapshots synced", nullptr,
                        prio);
    plb.add_time_avg(rbd::mirror::l_rbd_mirror_snapshot_sync_time, "sync_time",
                     "Average sync time", nullptr, prio);
    plb.add_u64_counter(rbd::mirror::l_rbd_mirror_snapshot_sync_bytes,
                        "sync_bytes", "Total bytes synced", nullptr, prio,
                        unit_t(UNIT_BYTES));
    g_snapshot_perf_counters = plb.create_perf_counters();
  }
  g_ceph_context->get_perfcounters_collection()->add(g_journal_perf_counters);
  g_ceph_context->get_perfcounters_collection()->add(g_snapshot_perf_counters);

  // 将进程上下文和原始参数交给管理各池重放器的主对象。
  mirror = new rbd::mirror::Mirror(g_ceph_context, cmd_args);
  // 连接本地集群，取得共享线程资源并注册镜像服务。
  int r = mirror->init();
  // 初始化失败时跳过主循环，仍经公共出口清理已创建的资源。
  if (r < 0) {
    std::cerr << "failed to initialize: " << cpp_strerror(r) << std::endl;
    goto cleanup;
  }

  // 周期刷新池及对等端配置，收到停止请求后通知各池停止。
  mirror->run();

 cleanup:
  // 销毁主对象前先逐个撤销能访问它的信号入口。
  unregister_async_signal_handler(SIGHUP, handle_signal);
  unregister_async_signal_handler(SIGINT, handle_signal);
  unregister_async_signal_handler(SIGTERM, handle_signal);
  // 关闭异步信号分发，避免后续回调访问已释放的实例。
  shutdown_async_signal_handler();

  g_ceph_context->get_perfcounters_collection()->remove(g_journal_perf_counters);
  g_ceph_context->get_perfcounters_collection()->remove(g_snapshot_perf_counters);

  // 释放镜像主对象及其管理的池重放资源。
  delete mirror;
  delete g_journal_perf_counters;
  delete g_snapshot_perf_counters;

  // 进程退出码由初始化结果决定，单个池的重试不直接改变它。
  return r < 0 ? EXIT_FAILURE : EXIT_SUCCESS;
}
