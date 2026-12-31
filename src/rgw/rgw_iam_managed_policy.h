// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <optional>
#include <string>
#include <boost/container/flat_set.hpp>
#include "common/ceph_context.h"
#include "include/buffer_fwd.h"

namespace rgw::IAM {

// 这里只声明查询结果类型，解析策略正文需要完整定义。
struct Policy;

// 按完整 ARN 查找内置策略，未收录时由调用方决定如何处理。
/// Return a managed policy by ARN.
auto get_managed_policy(CephContext* cct, std::string_view arn)
    -> std::optional<Policy>;

// 用户或组的附加策略属性只保存引用，读取时再解析正文。
/// A serializable container for managed policy ARNs.
struct ManagedPolicies {
  // 同一 ARN 只保留一次，按集合顺序编码。
  boost::container::flat_set<std::string> arns;
};
// 将带版本的 ARN 集合追加到属性缓冲区。
void encode(const ManagedPolicies&, bufferlist&, uint64_t f=0);
// 从当前位置恢复集合并推进迭代器，解码异常交给上层。
void decode(ManagedPolicies&, bufferlist::const_iterator&);

} // namespace rgw::IAM
