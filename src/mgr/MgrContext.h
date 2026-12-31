// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef MGR_CONTEXT_H_
#define MGR_CONTEXT_H_

#include <memory>

#include "common/Cond.h"
#include "mon/MonClient.h"

// 将一次异步 Monitor 命令的输出和等待条件保存在同一对象内。
class Command
{
protected:
  // MonClient 写完输出后用完成码唤醒等待者。
  C_SaferCond cond;
public:
  // 接收二进制响应，派生类可在等待结束后解析。
  ceph::buffer::list outbl;
  // 保存状态说明，包括失败原因。
  std::string outs;
  // 仅在 wait 返回后读取，提交时尚无结果。
  int r;

  // 无输入负载时只提交命令字符串。
  void run(MonClient *monc, const std::string &command)
  {
    // 成员地址交给异步回调，返回时请求可能仍在途。
    monc->start_mon_command({command}, {},
        &outbl, &outs, &cond);
  }

  // 带负载的命令另行移交输入缓冲区。
  void run(MonClient *monc, const std::string &command, ceph::buffer::list &&inbl)
  {
    // 输入随请求转移，输出仍由当前对象持有。
    monc->start_mon_command({command}, std::move(inbl),
        &outbl, &outs, &cond);
  }

  // 派生类可在取得完成码后继续解码响应。
  virtual void wait()
  {
    // 即使通知先于等待到达，也能取回保存的结果。
    r = cond.wait();
  }

  // 析构不取消在途请求，调用方须保留对象直到完成。
  virtual ~Command() {}
};

#endif

