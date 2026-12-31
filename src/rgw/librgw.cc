// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <sys/types.h>
#include <string.h>
#include <chrono>

#include "include/rados/librgw.h"

#include "include/str_list.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"

#include "rgw_lib.h"

#include <errno.h>
#include <thread>
#include <string>
#include <mutex>

#define dout_subsys ceph_subsys_rgw

namespace rgw {

// 库入口定义的进程级停止标记，下面的关闭流程直接调用 stop。
bool global_stop = false;
// 串行化创建方对全局上下文的检查和初始化，关闭路径不取这把锁。
static std::mutex librgw_mtx;
// 所有库句柄共用这一份网关实例。
static RGWLib rgwlib;

} // namespace rgw

extern "C" {

// 为嵌入式前端建立网关，返回码报告初始化结果，输出参数接收上下文引用。
int librgw_create(librgw_t* rgw, int argc, char **argv)
{
  using namespace rgw;

  // 先发布静态实例地址，供库请求通过全局入口取得存储驱动。
  g_rgwlib = &rgwlib;

  // 锁一直持有到返回，后来的创建者只能在本次初始化结束后检查上下文。
  std::lock_guard<std::mutex> lg(librgw_mtx);
  // 已有全局上下文就拒绝重复初始化，不向调用方借出已有实例。
  if (g_ceph_context) {
    // 清空输出句柄，使重复创建的失败路径不增加引用。
    *rgw = nullptr;
    return -EINVAL;
  }

  std::vector<std::string> spl_args;
  // last non-0 argument will be split and consumed
  // 只有程序名之外还有参数时，才把末项当成一串选项。
  if (argc > 1) {
    // 先缩短传给常规转换的参数范围，避免末项被消费两次。
    const std::string spl_arg{argv[(--argc)]};
    // 按空格和制表符拆分，字符串由本地容器保存到初始化结束。
    get_str_vec(spl_arg, " \t", spl_args);
  }
  // 保留末项之前的常规命令行参数。
  auto args = argv_to_vec(argc, argv);
  // append split args, if any
  // 按原顺序补上拆出的选项，指针借用上面容器的存储。
  for (const auto& elt : spl_args) {
    args.push_back(elt.c_str());
  }
  int rc = 0;
  // 仅程序名精确匹配该虚拟文件系统模块时选择 SMB。
  if (strcmp(argv[0], "vfs_ceph_rgw") == 0) {
      // 将协议类型交给库前端初始化，具体请求稍后才做权限检查。
      rc = rgwlib.init(args, ProtocolType::SMB);
  } else {
      // 其他调用方统一走 NFS 库前端。
      rc = rgwlib.init(args, ProtocolType::NFS);
  }

  // 此处未按初始化返回码分支，取得上下文引用并不代表前端启动成功。
  *rgw = g_ceph_context->get();

  // 原样返回存储驱动或前端的初始化结果。
  return rc;
}

// 调用方须传入有效句柄，并自行协调与创建及其他关闭操作的时序。
void librgw_shutdown(librgw_t rgw)
{
  using namespace rgw;

  // 句柄指向创建时增持的上下文，网关实例另由静态对象持有。
  CephContext* cct = static_cast<CephContext*>(rgw);
  // 先关闭共享网关及其异步信号处理，此时仍保留调用方的上下文引用。
  rgwlib.stop();

  dout(1) << "final shutdown" << dendl;

  // 配对释放创建时取得的引用，之后不能继续借用该句柄。
  cct->put();
}

} /* extern "C" */
