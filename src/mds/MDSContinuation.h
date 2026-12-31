// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
 
#include "common/Continuation.h"
#include "mds/MDSContext.h" // for MDSIOContextWrapper
#include "mds/Mutation.h"
#include "mds/Server.h"

#include "MDSContext.h"
 
// 各阶段共享同一个续体，按唤醒方是否已持有秩锁选择回调包装。
class MDSContinuation : public Continuation {
protected:
  // 借用服务端对象定位各阶段共同使用的秩。
  Server *server;
  // 为已在秩锁内完成的等待操作生成下一阶段入口。
  MDSInternalContext *get_internal_callback(int stage) {
    // 登记待执行阶段，收到结果时由普通回调按阶段号恢复执行。
    return new MDSInternalContextWrapper(server->mds, get_callback(stage));
  }
  // 为从外部线程返回的操作生成需要先取秩锁的阶段入口。
  MDSIOContextBase *get_io_callback(int stage) {
    // 外层负责取锁和处理特殊错误，内层才把结果送到指定阶段。
    return new MDSIOContextWrapper(server->mds, get_callback(stage));
  }
public:
  // 基类未收到最终回调，派生类须覆盖结束钩子自行通知等待者。
  MDSContinuation(Server *s) :
    Continuation(NULL), server(s) {}
};
