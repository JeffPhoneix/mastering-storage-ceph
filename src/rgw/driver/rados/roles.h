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
struct RGWRoleInfo;


namespace rgwrados::roles {

// 向账户角色表写入名称、路径和 ID，独占模式拒绝同名项，条数上限只约束新增。
/// Add the given role to the list.
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const RGWRoleInfo& role,
        bool exclusive, uint32_t limit);

// 在指定账户列表中按名解析 ID，调用方仍需按 ID 读取完整角色。
/// Look up a role's id by name in the list.
int get(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        std::string_view name,
        std::string& role_id);

// 按名删除账户表项，缺少该项时返回不存在错误。
/// Remove the given role from the list.
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name);

// 追加路径匹配的角色 ID，续查标记对应扫描位置，过滤后空页也可能有后续页。
/// Return a paginated listing of role ids.
int list(const DoutPrefixProvider* dpp,
         optional_yield y,
         librados::Rados& rados,
         const rgw_raw_obj& obj,
         std::string_view marker,
         std::string_view path_prefix,
         uint32_t max_items,
         std::vector<std::string>& ids,
         std::string& next_marker);

// role-specific metadata for cls_user_account_resource
// 将角色专有字段封装在通用账户资源记录的元数据中。
struct resource_metadata {
  // 主记录使用的全局 ID，独立于表键中的角色名。
  std::string role_id;

  // 以第一版格式封装角色 ID，供资源表作为不透明数据保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(role_id, bl);
    ENCODE_FINISH(bl);
  }
  // 按版本边界恢复角色 ID，格式错误由查询或列举端转为读错误。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(role_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<resource_metadata> generate_test_instances();
};
// 让通用编解码调用使用上述角色元数据格式。
WRITE_CLASS_ENCODER(resource_metadata);

} // namespace rgwrados::roles
