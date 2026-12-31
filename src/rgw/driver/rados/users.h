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
struct RGWUserInfo;


namespace rgwrados::users {

// 将用户加入账户或组的成员表，独占标志控制同名覆盖，上限按成员条数计算。
/// Add the given user to the list.
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const RGWUserInfo& user,
        bool exclusive, uint32_t limit);

// 按显示名取得用户 ID 分量，租户由调用方提供。
/// Look up a user's id by name in the list.
int get(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        std::string_view name,
        std::string& user_id);

// 删除指定成员表中的显示名索引，不删除用户主体。
/// Remove the given user from the list.
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name);

// 追加路径匹配的用户 ID，使用返回的表键继续扫描。
/// Return a paginated listing of user ids.
int list(const DoutPrefixProvider* dpp,
         optional_yield y,
         librados::Rados& rados,
         const rgw_raw_obj& obj,
         std::string_view marker,
         std::string_view path_prefix,
         uint32_t max_items,
         std::vector<std::string>& ids,
         std::string& next_marker);

// user-specific metadata for cls_user_account_resource
// 描述账户和组成员表共用的用户附加数据。
struct resource_metadata {
  // 只存用户标识的 ID 部分，未拼入租户或命名空间。
  std::string user_id;

  // 将用户 ID 写入带版本边界的资源元数据缓冲区。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(user_id, bl);
    ENCODE_FINISH(bl);
  }
  // 从第一版封装中还原用户 ID，异常由读取端统一处理。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(user_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<resource_metadata> generate_test_instances();
};
// 为资源表的通用编解码入口接入用户附加数据类型。
WRITE_CLASS_ENCODER(resource_metadata);

} // namespace rgwrados::users
