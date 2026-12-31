// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/async/context_pool.h"
#include "common/Preforker.h"
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "log/Log.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "Mirror.h"

#include <vector>

using namespace std;

void usage() {
  std::cout << "usage: cephfs-mirror [options...]" << std::endl;
  std::cout << "options:\n";
  std::cout << "  --mon-host monaddress[:port]  connect to specified monitor\n";
  std::cout << "  --keyring=<path>              path to keyring for local cluster\n";
  std::cout << "  --log-file=<logfile>          file to log debug output\n";
  std::cout << "  --debug-cephfs-mirror=<log-level>/<memory-level>  set cephfs-mirror debug level\n";
  generic_server_usage();
}

// 异步信号入口通过此指针找到主流程创建的镜像控制器。
cephfs::mirror::Mirror *mirror = nullptr;

// 将进程信号交给控制器区分日志重开与停止请求。
static void handle_signal(int signum) {
  // 信号处理器先于控制器安装，构造前收到的信号会被忽略。
  if (mirror) {
    mirror->handle_signal(signum);
  }
}

// 建立监视器通信和镜像控制器，运行到停止请求触发收尾。
int main(int argc, const char **argv) {
  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    ::exit(1);
  }

  if (ceph_argparse_need_usage(args)) {
    usage();
    ::exit(0);
  }

  // 以客户端身份初始化守护进程，后续本地连接复用此上下文。
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_DAEMON,
                         CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);

  Preforker forker;
  if (global_init_prefork(g_ceph_context) >= 0) {
    std::string err;
    int r = forker.prefork(err);
    if (r < 0) {
      cerr << err << std::endl;
      return r;
    }
    if (forker.is_parent()) {
      g_ceph_context->_log->start();
      if (forker.parent_wait(err) != 0) {
        return -ENXIO;
      }
      return 0;
    }
    global_init_postfork_start(g_ceph_context);
  }

  // 完成公共运行环境初始化，再启动镜像服务的通信组件。
  common_init_finish(g_ceph_context);

  bool daemonize = g_conf().get_val<bool>("daemonize");
  if (daemonize) {
    global_init_postfork_finish(g_ceph_context);
    forker.daemonize();
  }

  // 启动异步信号处理，避免直接在系统信号入口执行镜像逻辑。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, handle_signal);
  // 中断和终止信号各自只注册一次停止通知。
  register_async_signal_handler_oneshot(SIGINT, handle_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_signal);

  // 重新从原始参数构造列表，供每个本地文件系统建立独立连接。
  auto cmd_args = argv_to_vec(argc, argv);

  // 创建与监视器通信并接收集群映射的客户端消息器。
  Messenger *msgr = Messenger::create_client_messenger(g_ceph_context, "client");
  // 使用允许连接中断时丢弃消息的客户端策略。
  msgr->set_default_policy(Messenger::Policy::lossy_client(0));

  std::string reason;
  // 为监视器客户端提供单线程异步执行环境。
  ceph::async::io_context_pool ctxpool(1);
  // 监视器客户端由主流程持有，镜像控制器借用它。
  MonClient monc(MonClient(g_ceph_context, ctxpool));
  // 在启动通信前先确定初始监视器地址。
  int r = monc.build_initial_monmap();
  // 构造初始映射失败时跳过尚未启动的镜像流程。
  if (r < 0) {
    cerr << "failed to generate initial monmap" << std::endl;
    goto cleanup_messenger;
  }

  // 开始处理消息，供控制器随后初始化监视器会话。
  msgr->start();

  // 传入原始参数和通信对象，供控制器建立本地服务和映射监听。
  mirror = new cephfs::mirror::Mirror(g_ceph_context, cmd_args, &monc, msgr);
  // 连接本地集群、注册服务并初始化监视器客户端。
  r = mirror->init(reason);
  // 初始化失败时直接进入通信清理，跳过运行和下方的显式删除。
  if (r < 0) {
    std::cerr << "failed to initialize cephfs-mirror: " << reason << std::endl;
    goto cleanup;
  }

  // 订阅文件系统变化，收到停止请求后等待各文件系统镜像收尾。
  mirror->run();
  // 正常返回后先销毁控制器，再关闭它借用的通信组件。
  delete mirror;

cleanup:
  // 先关闭监视器客户端，随后停止底层消息器。
  monc.shutdown();
cleanup_messenger:
  // 初始映射失败也会进入这条消息器清理路径。
  msgr->shutdown();
  // 等待消息器停止后才能释放对象。
  msgr->wait();
  delete msgr;

  // 逐个撤销信号入口，再关闭异步信号处理设施。
  unregister_async_signal_handler(SIGHUP, handle_signal);
  unregister_async_signal_handler(SIGINT, handle_signal);
  unregister_async_signal_handler(SIGTERM, handle_signal);
  shutdown_async_signal_handler();

  // 将初始化错误或正常退出结果交给进程启动方。
  return forker.signal_exit(r);
}
