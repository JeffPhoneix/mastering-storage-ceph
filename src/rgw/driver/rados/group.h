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

#include <map>
#include <memory>
#include <string>
#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "common/async/yield_context.h"
#include "common/ceph_time.h"

class DoutPrefixProvider;
struct rgw_raw_obj;
class RGWGroupInfo;
class RGWMetadataHandler;
class RGWObjVersionTracker;
class RGWSI_SysObj;
class RGWZoneParams;

namespace rgwrados::group {

// 处理器借用系统对象服务读写组信息，并用 RADOS 客户端更新账户目录。
/// Group metadata handler factory
auto create_metadata_handler(RGWSI_SysObj& sysobj, librados::Rados& rados,
                             const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>;

// 这里定位组内成员目录，账户下的组列表另有对象。
/// Return the rados object that tracks the given group's users
rgw_raw_obj get_users_obj(const RGWZoneParams& zone,
                          std::string_view group_id);


// 按稳定 ID 获取组快照和可供条件写入的版本。
/// Read group info by id
int read(const DoutPrefixProvider* dpp,
         optional_yield y,
         RGWSI_SysObj& sysobj,
         const RGWZoneParams& zone,
         std::string_view id,
         RGWGroupInfo& info,
         std::map<std::string, ceph::buffer::list>& attrs,
         ceph::real_time& mtime,
         RGWObjVersionTracker& objv);

// 组名在账户内忽略大小写，返回的是组主记录的版本。
/// Read group info by name
int read_by_name(const DoutPrefixProvider* dpp,
                 optional_yield y,
                 RGWSI_SysObj& sysobj,
                 const RGWZoneParams& zone,
                 std::string_view account_id,
                 std::string_view name,
                 RGWGroupInfo& info,
                 std::map<std::string, ceph::buffer::list>& attrs,
                 RGWObjVersionTracker& objv);

// 更新时传入旧快照用于调整名称和账户目录，创建时可传空指针。
/// Write group info and update name index
int write(const DoutPrefixProvider* dpp,
          optional_yield y,
          RGWSI_SysObj& sysobj,
          librados::Rados& rados,
          const RGWZoneParams& zone,
          const RGWGroupInfo& info,
          const RGWGroupInfo* old_info,
          const std::map<std::string, ceph::buffer::list>& attrs,
          ceph::real_time mtime,
          bool exclusive,
          RGWObjVersionTracker& objv);

// 删除以主记录为准，名称、成员目录与账户条目的清理可能部分失败。
/// Remove group info and name index
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           RGWSI_SysObj& sysobj,
           librados::Rados& rados,
           const RGWZoneParams& zone,
           const RGWGroupInfo& info,
           RGWObjVersionTracker& objv);

} // namespace rgwrados::group
