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
class RGWMetadataHandler;
class RGWObjVersionTracker;
struct RGWOIDCProviderInfo;
class RGWSI_MDLog;
class RGWSI_SysObj;
class RGWZoneParams;

namespace rgwrados::oidc {

// 按存储键中的网址读取配置，修改时间和版本输出都可省略。
/// Read OIDC provider info by URL.
int read(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::string_view url,
    RGWOIDCProviderInfo& info,
    ceph::real_time* pmtime = nullptr,
    RGWObjVersionTracker* pobjv = nullptr);

// 主写成功后尽力维护账户目录，传入日志服务时还会返回记日志的结果。
/// Write or overwrite OIDC provider info.
int write(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    RGWSI_MDLog* mdlog,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    const RGWOIDCProviderInfo& info,
    ceph::real_time mtime,
    bool exclusive,
    RGWObjVersionTracker* objv = nullptr);

// 网址须与对象键一致，日志失败时主记录可能已经删除。
/// Remove an OIDC provider by URL.
int remove(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    RGWSI_MDLog* mdlog,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::string_view url,
    RGWObjVersionTracker* objv = nullptr);

// 账户走资源目录，普通租户按对象名前缀扫描，结果追加到调用方容器。
/// List all OIDC providers for a given tenant.
int list(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view tenant,
    std::vector<RGWOIDCProviderInfo>& providers);

// 按账户分页追加网址，续列标记来自底层目录键。
/// List OIDC provider URLs for an account (paginated).
int list_oidc_urls(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view account_id,
    std::string_view marker,
    uint32_t max_items,
    std::vector<std::string>& urls,
    std::string& next_marker);

// 逐页回查提供商详情，跳过目录中已找不到主记录的网址。
/// List all OIDC providers for an account using optimized account index.
int list_account_oidcs(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    RGWSI_SysObj& sysobj,
    librados::Rados& rados,
    const RGWZoneParams& zone,
    std::string_view account_id,
    std::vector<RGWOIDCProviderInfo>& providers);

// 调用方持有处理器，并须保证其引用的存储与日志服务有效。
/// OIDC provider metadata handler factory.
auto create_metadata_handler(
    librados::Rados& rados,
    RGWSI_SysObj& sysobj,
    RGWSI_MDLog& mdlog,
    const RGWZoneParams& zone)
  -> std::unique_ptr<RGWMetadataHandler>;

// 将租户与存储用网址组成日志和元数据管理器共用的条目键。
/// Construct the metadata key "{tenant}${url}" from tenant and URL.
std::string get_oidc_metadata_key(
    std::string_view tenant,
    std::string_view url);

// 只按首个分隔符拆分，无分隔符时按空租户解释。
/// Parse the metadata key "{tenant}${url}" into tenant and URL.
void parse_oidc_metadata_key(
    const std::string& key,
    std::string& tenant,
    std::string& url);

} // rgwrados::oidc

