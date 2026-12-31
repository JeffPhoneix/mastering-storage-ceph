// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/debug.h"
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds

#include "BatchOp.h"

// MDCache 已取出批次，转发时无需再从目录项或 inode 查找批头。
void BatchOp::forward(mds_rank_t target)
{
  dout(20) << __func__ << ": forwarding batch ops to " << target << ": ";
  print(*_dout);
  *_dout << dendl;
  // 先通知批头客户端向目标重发，再为未取消的跟随请求分别执行转发和清理。
  _forward(target);
}

// Server 取出批次后从这里分发查询结果。
void BatchOp::respond(int r)
{
  dout(20) << __func__ << ": responding to batch ops with result=" << r << ": ";
  print(*_dout);
  *_dout << dendl;
  // 查询批次把应答所需的 inode 和目录项传给跟随请求，最后应答批头。
  _respond(r);
}
