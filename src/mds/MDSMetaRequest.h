// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MDS_META_REQUEST_H
#define CEPH_MDS_META_REQUEST_H

#include "include/types.h"
#include "include/cephfs/types.h"

// MDS 以客户端身份发出内部请求时，按事务号保留这份记录直到应答或放弃等待。
struct MDSMetaRequest {
private:
  // 保存发出时的操作码，迁移 stray 目录项时使用重命名操作。
  int op;
  // 与内部请求表的键一致，Server 用应答携带的事务号匹配记录。
  ceph_tid_t tid;
  // 记录发往哪个 MDS，目标无法应答时可按其编号筛出待清理的请求。
  mds_rank_t target;
public:
  // 由发起方提供操作码、事务号和目标，派生类另行保存业务对象。
  explicit MDSMetaRequest(int o, ceph_tid_t t, mds_rank_t to) :
    op(o), tid(t), target(to) { }
  // 从内部请求表删除基类指针时，派生类析构可清除目录项上的事务号并归还引用。
  virtual ~MDSMetaRequest() { }

  // 读取发起时登记的操作类型。
  int get_op() { return op; }
  // 取回这次内部操作的事务号。
  ceph_tid_t get_tid() { return tid; }
  // StrayManager 据此只清理发给指定目标的记录，已延迟发送的请求仍可能执行。
  mds_rank_t get_target() { return target; }
};

#endif // !CEPH_MDS_META_REQUEST_H
