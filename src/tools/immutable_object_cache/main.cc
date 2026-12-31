// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "CacheController.h"

#include <vector>

// 主线程持有控制器，异步信号处理入口借此找到当前实例。
ceph::immutable_obj_cache::CacheController *cachectl = nullptr;

void usage() {
  std::cout << "usage: ceph-immutable-object-cache [options...]" << std::endl;
  std::cout << "options:\n";
  std::cout << "  -m monaddress[:port]      connect to specified monitor\n";
  std::cout << "  --keyring=<path>          path to keyring for local "
            << "cluster\n";
  std::cout << "  --log-file=<logfile>       file to log debug output\n";
  std::cout << "  --debug-immutable-obj-cache=<log-level>/<memory-level>  "
            << "set debug level\n";
  generic_server_usage();
}

// 控制器创建后才转交退出信号。
static void handle_signal(int signum) {
  if (cachectl)
    cachectl->handle_signal(signum);
}

// 初始化缓存守护进程并在主线程驱动本地请求服务。
int main(int argc, const char **argv) {
  // 合并命令行与环境参数供全局初始化使用。
  auto args = argv_to_vec(argc, argv);
  env_to_vec(args);

  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 以客户端身份访问集群，采用非特权守护进程默认配置。
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_DAEMON,
                         CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);

  // 按配置决定是否转入后台，再完成公共运行环境初始化。
  if (g_conf()->daemonize) {
    global_init_daemonize(g_ceph_context);
  }

  // 完成公共初始化并切换到配置的工作目录。
  common_init_finish(g_ceph_context);
  global_init_chdir(g_ceph_context);

  // 先建立异步信号处理机制，再注册各信号的处理入口。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);
  // 两种退出信号都只注册一次，转由控制器停止服务。
  register_async_signal_handler_oneshot(SIGINT, handle_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_signal);

  // 从原始参数重新生成控制器保存的列表。
  auto cmd_args = argv_to_vec(argc, argv);


  // 在进入事件循环前创建控制器并准备缓存存储。
  cachectl = new ceph::immutable_obj_cache::CacheController(g_ceph_context,
                                                            cmd_args);
  int r = cachectl->init();
  // 初始化失败跳到共享清理路径，不再监听客户端。
  if (r < 0) {
    std::cerr << "failed to initialize: " << cpp_strerror(r) << std::endl;
    goto cleanup;
  }

  // 主线程在服务端事件循环中等待退出。
  r = cachectl->run();
  // 保留运行错误码，交由统一退出路径转换。
  if (r < 0) {
    goto cleanup;
  }

 cleanup:
  // 先撤销信号入口并停止信号处理，再销毁其引用的控制器。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  unregister_async_signal_handler(SIGINT, handle_signal);
  unregister_async_signal_handler(SIGTERM, handle_signal);
  shutdown_async_signal_handler();

  // 析构依次释放监听服务与缓存存储。
  delete cachectl;

  // 将初始化或运行阶段的负值映射为进程失败状态。
  return r < 0 ? EXIT_FAILURE : EXIT_SUCCESS;
}
