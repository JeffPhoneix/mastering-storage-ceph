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

#include <list>
#include <string>
#include "include/rados/librados_fwd.hpp"
#include "include/encoding.h"
#include "rgw_sal_fwd.h"

namespace ceph { class Formatter; }
class DoutPrefixProvider;
class optional_yield;
struct rgw_raw_obj;
struct RGWGroupInfo;


namespace rgwrados::groups {

// 以组名登记资源，排他模式拒绝同名项，数量上限只限制新增。
/// Add the given group to the list.
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const RGWGroupInfo& info,
        bool exclusive, uint32_t limit);

// 按名称移除账户目录项，组主记录由调用方另行处理。
/// Remove the given group from the list.
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name);

// 按路径前缀筛选后追加组 ID，空续列标记表示本次扫描已结束。
/// Return a paginated listing of group ids.
int list(const DoutPrefixProvider* dpp,
         optional_yield y,
         librados::Rados& rados,
         const rgw_raw_obj& obj,
         std::string_view marker,
         std::string_view path_prefix,
         uint32_t max_items,
         std::vector<std::string>& ids,
         std::string& next_marker);

// group-specific metadata for cls_user_account_resource
// 账户资源的通用字段只含名称和路径，另存组主键供回查。
struct resource_metadata {
  // 保存稳定的组 ID，不能用可变名称替代。
  std::string group_id;

  // 按第一版格式把组标识写入资源的附加数据。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(group_id, bl);
    ENCODE_FINISH(bl);
  }
  // 按版本边界读取组标识，格式错误由列组路径捕获。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(group_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<resource_metadata> generate_test_instances();
};
WRITE_CLASS_ENCODER(resource_metadata);

} // namespace rgwrados::groups
