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

#include <optional>
#include "include/rados/librados_fwd.hpp"
#include "types.h"

namespace cls::cmpomap {

// 上限按单次调用中的不同键计，超过 1000 个键时客户端不追加该子操作。
/// requests with too many key comparisons will be rejected with -E2BIG
static constexpr uint32_t max_keys = 1000;

// 把全键比较追加到读或写操作，返回零只表示组装成功，执行时缺键且无默认值也会取消操作。
/// process each of the omap value comparisons according to the same rules as
/// cmpxattr(), and return -ECANCELED if a comparison is unsuccessful. for
/// comparisons with Mode::U64, failure to decode an input value is reported
/// as -EINVAL, an empty stored value is compared as 0, and failure to decode
/// a stored value is reported as -EIO
[[nodiscard]] int cmp_vals(librados::ObjectOperation& op,
                           Mode mode, Op comparison, ComparisonMap values,
                           std::optional<ceph::bufferlist> default_value);

// 逐键用输入值与旧值比较，通过才写入该输入值，缺键时只有提供默认值才有机会插入。
/// process each of the omap value comparisons according to the same rules as
/// cmpxattr(). any key/value pairs that compare successfully are overwritten
/// with the corresponding input value. for comparisons with Mode::U64, failure
/// to decode an input value is reported as -EINVAL. an empty stored value is
/// compared as 0, while decode failure of a stored value is treated as an
/// unsuccessful comparison and is not reported as an error
///
/// NOTE: This function cannot be used to set different values when Op::EQ
/// is used. To accomplish this, one may utilize the transactional operation
/// with librados::ObjectWriteOperation in combination with cmp_vals(). For example,
///
///   librados::ObjectWriteOperation op;
///   // cmp_vals() fails the operation with -ECANCELED if any comparison fails
///   cls::cmpomap::cmp_vals(op, mode, comparison, cmp_values, std::nullopt);
///   // write new values on success
///   op.omap_set(set_values);
[[nodiscard]] int cmp_set_vals(librados::ObjectWriteOperation& writeop,
                               Mode mode, Op comparison, ComparisonMap values,
                               std::optional<ceph::bufferlist> default_value);

// 只对已存在的键尝试条件删除，执行成功时也可能一个键都没有删除。
/// process each of the omap value comparisons according to the same rules as
/// cmpxattr(). any key/value pairs that compare successfully are removed. for
/// comparisons with Mode::U64, failure to decode an input value is reported as
/// -EINVAL. an empty stored value is compared as 0, while decode failure of a
/// stored value is treated as an unsuccessful comparison and is not reported
/// as an error
[[nodiscard]] int cmp_rm_keys(librados::ObjectWriteOperation& writeop,
                              Mode mode, Op comparison, ComparisonMap values);


// bufferlist factories for comparison values
// 构造字符串模式的操作数，保留视图长度范围内的全部字节。
inline ceph::bufferlist string_buffer(std::string_view value) {
  ceph::bufferlist bl;
  // 直接追加内容，避免把字符串长度前缀也带入比较。
  bl.append(value);
  return bl;
}
// 构造与服务端整数解码配对的八字节操作数。
inline ceph::bufferlist u64_buffer(uint64_t value) {
  ceph::bufferlist bl;
  using ceph::encode;
  // 即使数值为零也要编码，空输入无法解出左操作数。
  encode(value, bl);
  return bl;
}

} // namespace cls::cmpomap
