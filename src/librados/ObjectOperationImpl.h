// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "common/ceph_time.h"
#include "osdc/Objecter.h"

namespace librados {

// Wraps Objecter's ObjectOperation with storage for an optional mtime argument.
// 把调用方逐项构建的复合操作和可选修改时间一起传给提交接口。
struct ObjectOperationImpl {
  // Objecter 构造复合请求时移走子操作和输出绑定，调用方提供的输出地址须保留到完成。
  ::ObjectOperation o;
  // 保存从外部时间格式转换出的值，避免引用调用者的临时时间变量。
  ceph::real_time rt;
  // 显式指定时间时指向上面的成员，留空则由写提交路径取当前时间。
  ceph::real_time *prt = nullptr;
};

} // namespace librados
