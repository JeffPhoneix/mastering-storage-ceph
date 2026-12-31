/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once
#include "include/rados/cls_traits.hpp"
namespace cls::cephfs {
// 供客户端构造类调用和服务端注册方法共用的类标识。
struct ClassId {
  // 该名称也对应列举过滤器全名中点号前的部分。
  static constexpr auto name = "cephfs";
};
namespace method {
// 累积方法既读旧属性又可能写新值，客户端需将它放入写操作。
constexpr auto accumulate_inode_metadata = ClsMethod<RdWrTag, ClassId>("accumulate_inode_metadata");
}
}