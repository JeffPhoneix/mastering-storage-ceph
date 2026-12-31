// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat Inc
 *
 * Author: John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <Python.h>

#include <pthread.h>

#include "include/types.h"
#include "include/compat.h"
#include "common/config.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "common/pick_address.h"
#include "global/global_init.h"

#include "mgr/MgrStandby.h"

static void usage()
{
  std::cout << "usage: ceph-mgr -i <ID> [flags]\n"
	    << std::endl;
  generic_server_usage();
}

/**
 * A short main() which just instantiates a MgrStandby and
 * hands over control to that.
 */
// 先以 MgrStandby 接入集群，收到 MON 下发的 MgrMap 后才判断本进程是否要启动主服务。
int main(int argc, const char **argv)
{
  ceph_pthread_setname("ceph-mgr");

  // 跳过程序名，给通用参数解析器一份可删减的列表，保留原始 argv 供进程重启。
  auto args = argv_to_vec(argc, argv);
  // 无参数也会命中下面的帮助判断，先单独拦截才能以失败状态退出。
  if (args.empty()) {
    std::cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  // 显式请求帮助时正常退出，无需读取集群配置或连接 MON。
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 默认从本实例的数据目录读取认证密钥，显式配置的 keyring 路径仍可覆盖它。
  std::map<std::string,std::string> defaults = {
    { "keyring", "$mgr_data/keyring" }
  };
  // 按 MGR 守护进程身份解析配置和通用参数，持有返回的上下文直到 mgr 析构完毕。
  auto cct = global_init(&defaults, args, CEPH_ENTITY_TYPE_MGR,
			 CODE_ENVIRONMENT_DAEMON, 0);

  // 仅在 public_addr 未指定 IP 且配置了 public_network 时，从匹配的本机接口补选地址。
  pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC);

  // 按 daemonize 配置决定是否转入后台，在启动公共服务线程前完成进程切换。
  global_init_daemonize(g_ceph_context);
  // 仅在配置了工作目录时切换，切换失败会记录错误并沿用当前目录。
  global_init_chdir(g_ceph_context);
  // 初始化认证所需的加密设施并启动上下文服务线程，随后才能使用管理套接字注册命令。
  common_init_finish(g_ceph_context);

  // 失去主角色或模块启用集合改变时，respawn 会用包含程序名的原始参数重新执行本进程。
  MgrStandby mgr(argc, argv);
  // init 持锁订阅 mgrmap、向 MON 认证并加载模块，消息分发要等这把锁释放后才能判定主备。
  int rc = mgr.init();
  // 构建初始 monmap、初始化 MonClient 或认证失败时，init 已请求关闭客户端 Messenger 并等待其停止。
  if (rc != 0) {
      std::cerr << "Error in initialization: " << cpp_strerror(rc) << std::endl;
      // 保留初始化返回码，跳过正常运行时的消息器等待。
      return rc;
  }

  // 分发线程发现 active_gid 匹配本机全局编号且尚无 Mgr 时，才在后台初始化 DaemonServer 和主模块。
  // 主线程在此等待客户端消息器停止，注销异步信号处理器后返回，离开作用域时再清理仍在运行的 Mgr。
  return mgr.main(args);
}

