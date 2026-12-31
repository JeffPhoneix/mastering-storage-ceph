// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef MDS_BATCHOP_H
#define MDS_BATCHOP_H

#include <iosfwd>

#include "common/ref.h"
#include "include/cephfs/types.h" // for mds_rank_t

// 同一缓存对象按属性掩码分批，批头执行查询，跟随请求保留各自的应答上下文。
class BatchOp {
public:
  // 批次从对象的表中移出后，由持有基类指针的一方销毁具体批次。
  virtual ~BatchOp() {}

  // 加入已有批次后，调用者停止本次分派，等待批头转发或应答。
  virtual void add_request(const ceph::ref_t<class MDRequestImpl>& mdr) = 0;
  // 批头被取消时选出接替者，返回空引用表示可以删除整批记录。
  virtual ceph::ref_t<class MDRequestImpl> find_new_head() = 0;

  virtual void print(std::ostream&) const = 0;

  // 为批头和未取消的跟随请求指定同一个重发目标 MDS。
  void forward(mds_rank_t target);
  // 用批头的结果码逐个应答，负错误码也沿这条路径传递。
  void respond(int r);

protected:
  // 批头由外层清理，跟随请求各自进入 MDCache 的转发收尾路径。
  virtual void _forward(mds_rank_t) = 0;
  // 虽然形参类型写作 mds_rank_t，这里传入的是查询结果码。
  virtual void _respond(mds_rank_t) = 0;
};

#endif
