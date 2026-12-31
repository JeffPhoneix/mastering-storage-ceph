// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM Inc
 *
 * Author: Alexander Indenbaum <aindenba@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <pthread.h>

#include "include/types.h"
#include "include/compat.h"
#include "common/config.h"
#include "common/ceph_argparse.h"
#include "common/errno.h"
#include "common/pick_address.h"
#include "global/global_init.h"

#include "nvmeof/NVMeofGwMonitorClient.h"

// 列出网关身份、所属池和组，以及网关和监控组各自的连接地址。
static void usage()
{
  std::cout << "usage: ceph-nvmeof-monitor-client\n"
               "        --gateway-name <GW_NAME>\n"
               "        --gateway-address <GW_ADDRESS>\n"
               "        --gateway-pool <CEPH_POOL>\n"
               "        --gateway-group <GW_GROUP>\n"
               "        --monitor-group-address <MONITOR_GROUP_ADDRESS>\n"
               "        [flags]\n"
	    << std::endl;
  // 网关专用参数之后再列出 Ceph 通用启动选项。
  generic_server_usage();
}

// 先完成进程级初始化，再把网关映射订阅和心跳交给常驻客户端。
/**
 * A short main() which just instantiates a Nvme and
 * hands over control to that.
 */
int main(int argc, const char **argv)
{
  ceph_pthread_setname("ceph-nvmeof-monitor-client");

  // 跳过程序名，保留原始 argv 供网关客户端重新解析专用参数。
  auto args = argv_to_vec(argc, argv);
  // 空参数也会命中后面的帮助判断，先单独以状态码 1 报告缺少参数。
  if (args.empty()) {
    std::cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  // 显式请求帮助时正常退出，无需加载集群配置或连接监视器。
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 以客户端身份解析通用参数，允许缺少默认配置文件，并持有全局上下文直到客户端析构。
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY, // maybe later use CODE_ENVIRONMENT_DAEMON,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);

  // 公共地址留空且指定了公共网段时，从本机接口选址，网关的 gRPC 地址另由参数提供。
  pick_addresses(g_ceph_context, CEPH_PICK_ADDRESS_PUBLIC);

  // 上面选择了工具运行环境，后台化检查会直接返回，进程继续在前台运行。
  global_init_daemonize(g_ceph_context);
  // 按配置切换工作目录，切换失败会记录错误并沿用原目录。
  global_init_chdir(g_ceph_context);
  // 在创建通信组件之前初始化加密设施并启动上下文服务线程。
  common_init_finish(g_ceph_context);

  // 构造时保存原始参数，MonClient 和 Objecter 将共用客户端的消息传输器。
  NVMeofGwMonitorClient gw_monitor_client(argc, argv);
  // 先用初始监视器映射定位集群，登记从版本 0 开始的持续 NVMeofGw 订阅，再认证并安排心跳。
  int rc = gw_monitor_client.init();
  // 初始监视器映射构建失败或 MonClient 初始化、认证失败时，内部已停掉消息传输器。
  if (rc != 0) {
      std::cerr << "Error in initialization: " << cpp_strerror(rc) << std::endl;
      // 原样返回初始化错误，入口不重试，也不进入正常等待路径。
      return rc;
  }

  // 初始化成功时首份网关映射可能尚未到达，分发线程负责接收，主线程等待通信结束后清理信号处理器。
  return gw_monitor_client.main(args);
}

