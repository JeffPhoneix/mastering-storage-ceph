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

#include <memory>
#include <string>
#include <vector>
#include "include/rados/librados_fwd.hpp"
#include "common/ceph_time.h"

class DoutPrefixProvider;
class optional_yield;
struct rgw_account_id;
struct rgw_cache_entry_info;
class RGWMetadataHandler;
class RGWObjVersionTracker;
struct RGWRoleInfo;
class RGWSI_MDLog;
class RGWSI_SysObj;
class RGWZoneParams;

namespace rgwrados::role {

// 按全局角色 ID 取主记录，可同时取得修改时间、版本和缓存依赖。
/// Read role info by id.
int read_by_id(const DoutPrefixProvider* dpp, optional_yield y,
               RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
               std::string_view role_id, RGWRoleInfo& info,
               ceph::real_time* pmtime = nullptr,
               RGWObjVersionTracker* pobjv = nullptr,
               rgw_cache_entry_info* pcache_info = nullptr);

// 先在账户或租户内解析名称，输出的版本和时间来自随后读取的主记录。
/// Read role info by name.
int read_by_name(const DoutPrefixProvider* dpp, optional_yield y,
                 RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
                 std::string_view tenant, const rgw_account_id& account,
                 std::string_view name, RGWRoleInfo& info,
                 ceph::real_time* pmtime = nullptr,
                 RGWObjVersionTracker* pobjv = nullptr,
                 rgw_cache_entry_info* pcache_info = nullptr);

// 独占写拒绝已有主对象，允许覆盖时还会比较旧记录以决定索引增删。
/// Write or overwrite role info and update its name/path objects.
int write(const DoutPrefixProvider* dpp, optional_yield y,
          librados::Rados& rados, RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
          const RGWZoneParams& zone, const RGWRoleInfo& info,
          RGWObjVersionTracker& objv, ceph::real_time mtime,
          bool exclusive);

// 按名称解析 ID 后删除主记录，关联索引的清理失败不会撤销删除。
/// Remove a role by name, including its name/path objects.
int remove(const DoutPrefixProvider* dpp, optional_yield y,
           librados::Rados& rados, RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
           const RGWZoneParams& zone, std::string_view tenant,
           const rgw_account_id& account, std::string_view name);

// 按租户路径扫描一页并追加可读角色，仅在截断时写入续查标记。
/// Return a paginated listing of roles for the given tenant.
int list_tenant(const DoutPrefixProvider* dpp, optional_yield y,
                RGWSI_SysObj& sysobj, const RGWZoneParams& zone,
                std::string_view tenant, const std::string& marker,
                int max_items, std::string_view path_prefix,
                std::vector<RGWRoleInfo>& roles, std::string& next_marker);

// 为元数据服务创建以角色 ID 为键的处理器，依赖的区域服务由外部持有。
/// Role metadata handler factory.
auto create_metadata_handler(librados::Rados& rados,
                             RGWSI_SysObj& sysobj,
                             RGWSI_MDLog& mdlog,
                             const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>;

} // rgwrados::role
