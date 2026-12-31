// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <string>
#include <boost/container/flat_map.hpp>
#include "include/rados.h" // CEPH_OSD_CMPXATTR_*
#include "include/encoding.h"

namespace cls::cmpomap {

// 整批键共用一个单字节模式码，取值沿用扩展属性比较协议。
/// comparison operand type
enum class Mode : uint8_t {
  // 直接比较两侧缓冲区的字节内容。
  String = CEPH_OSD_CMPXATTR_MODE_STRING,
  // 把两侧按无符号整数解释，只有右侧允许用空缓冲区表示零。
  U64    = CEPH_OSD_CMPXATTR_MODE_U64,
};

// 关系码同样占一个字节，方向由请求值相对于当前值或默认值决定。
/// comparison operation, where the left-hand operand is the input value and
/// the right-hand operand is the stored value (or the optional default)
enum class Op : uint8_t {
  // 相等时命中，条件写仍使用参与比较的输入值。
  EQ  = CEPH_OSD_CMPXATTR_OP_EQ,
  // 两侧不等时命中。
  NE  = CEPH_OSD_CMPXATTR_OP_NE,
  // 仅接受严格更大的输入，例如更新错误记录的时间戳。
  GT  = CEPH_OSD_CMPXATTR_OP_GT,
  // 相等也命中，允许清理与本次重试时间戳相同的记录。
  GTE = CEPH_OSD_CMPXATTR_OP_GTE,
  // 输入小于右值时命中。
  LT  = CEPH_OSD_CMPXATTR_OP_LT,
  // 输入不超过右值时命中。
  LTE = CEPH_OSD_CMPXATTR_OP_LTE,
};

// 每个键只对应一个输入缓冲区，按键排序使服务端可与有序读回结果同步遍历。
/// mapping of omap keys to value comparisons
using ComparisonMap = boost::container::flat_map<std::string, ceph::bufferlist>;

} // namespace cls::cmpomap
