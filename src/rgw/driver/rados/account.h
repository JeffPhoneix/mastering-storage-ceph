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
#include <map>
#include <memory>
#include <string>
#include "include/encoding.h"
#include "include/rados/librados_fwd.hpp"
#include "common/async/yield_context.h"

namespace ceph { class Formatter; }
class DoutPrefixProvider;
class JSONObj;
struct rgw_raw_obj;
class RGWAccountInfo;
struct RGWBucketInfo;
class RGWMetadataHandler;
class RGWObjVersionTracker;
class RGWSI_SysObj;
class RGWStorageStats;
class RGWZoneParams;

namespace rgwrados::account {

// 返回由调用方持有的处理器，所引用的服务和区域参数须保持有效。
/// Account metadata handler factory
auto create_metadata_handler(RGWSI_SysObj& sysobj, const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>;

// 取得账户的桶目录位置，供列桶和统计使用。
/// Return the rados object that tracks the given account's buckets. This
/// can be used with the cls_user interface in namespace rgwrados::buckets.
rgw_raw_obj get_buckets_obj(const RGWZoneParams& zone,
                            std::string_view account_id);

// 向量桶单独列举，不与普通桶共享目录对象。
/// Return the rados object that tracks the given account's vector buckets. This
/// can be used with the cls_user interface in namespace rgwrados::buckets.
rgw_raw_obj get_vector_buckets_obj(const RGWZoneParams& zone,
                            std::string_view account_id);

// 返回该账户用户资源的枚举与计数入口。
/// Return the rados object that tracks the given account's users. This
/// can be used with the cls_user interface in namespace rgwrados::users.
rgw_raw_obj get_users_obj(const RGWZoneParams& zone,
                          std::string_view account_id);

// 取得组名到组资源条目的目录，组详情还需按 ID 读取。
/// Return the rados object that tracks the given account's groups. This
/// can be used with the cls_user interface in namespace rgwrados::groups.
rgw_raw_obj get_groups_obj(const RGWZoneParams& zone,
                           std::string_view account_id);

// 角色列表和数量查询共用此对象。
/// Return the rados object that tracks the given account's roles. This
/// can be used with the cls_user interface in namespace rgwrados::roles.
rgw_raw_obj get_roles_obj(const RGWZoneParams& zone,
                          std::string_view account_id);

// 按账户定位主题目录，无须知道单个主题名称。
/// Return the rados object that tracks the given account's topics. This
/// can be used with the cls_user interface in namespace rgwrados::topics.
rgw_raw_obj get_topics_obj(const RGWZoneParams& zone,
                           std::string_view account_id);

// 返回账户池中的网址目录，提供商配置另存于 OIDC 池。
/// Return the rados object that tracks the given account's OIDC providers. This
/// can be used with the cls_user interface in namespace rgwrados::oidcs.
rgw_raw_obj get_oidcs_obj(
    const RGWZoneParams& zone,
    std::string_view account_id);


// 成功时返回经 ID 校验的账户信息及其属性、修改时间和版本。
/// Read account info by id
int read(const DoutPrefixProvider* dpp,
         optional_yield y,
         RGWSI_SysObj& sysobj,
         const RGWZoneParams& zone,
         std::string_view account_id,
         RGWAccountInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv);

// 名称按租户区分，返回版本属于解析出的账户主记录。
/// Read account info by name
int read_by_name(const DoutPrefixProvider* dpp,
                 optional_yield y,
                 RGWSI_SysObj& sysobj,
                 const RGWZoneParams& zone,
                 std::string_view tenant,
                 std::string_view name,
                 RGWAccountInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv);

// 邮箱忽略大小写，命中用户标识时返回账户不存在。
/// Read account info by email
int read_by_email(const DoutPrefixProvider* dpp,
                  optional_yield y,
                  RGWSI_SysObj& sysobj,
                  const RGWZoneParams& zone,
                  std::string_view email,
                  RGWAccountInfo& info,
                  std::map<std::string, ceph::buffer::list>& attrs,
                  RGWObjVersionTracker& objv);

// 创建可不传旧快照，更新依赖旧值清理映射，主写成功不保证反查成功。
/// Write account info and update name/email indices
int write(const DoutPrefixProvider* dpp,
          optional_yield y,
          RGWSI_SysObj& sysobj,
          const RGWZoneParams& zone,
          const RGWAccountInfo& info,
          const RGWAccountInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv);

// 主对象删除失败会返回错误，辅助对象只做尽力清理。
/// Remove account info and name/email indices
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           RGWSI_SysObj& sysobj,
           const RGWZoneParams& zone,
           const RGWAccountInfo& info,
           RGWObjVersionTracker& objv);


// 输出单位为资源条目数，目录不存在或头部为空时返回零。
/// Read the resource count from an account index object.
int resource_count(const DoutPrefixProvider* dpp,
                   optional_yield y,
                   librados::Rados& rados,
                   const rgw_raw_obj& obj,
                   uint32_t& count);

} // namespace rgwrados::account
