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

#include <cstdint>
#include <optional>
#include <string>

#include "include/common_fwd.h"

#include "rgw_sal_fwd.h"

class DoutPrefixProvider;
class RGWFormatterFlusher;
class optional_yield;

namespace rgw { class ARN; }

namespace rgw::account {

// 为未指定标识的创建请求生成候选值，唯一性由存储层判定。
/// generate a randomized account id in a specific format
std::string generate_id(CephContext* cct);

// 只识别账号标识格式，调用者可省略错误说明缓冲区。
/// validate that an account id matches the generated format
bool validate_id(std::string_view id, std::string* err_msg = nullptr);

// 校验显式给出的名称，是否允许省略由上层决定。
/// check an account name for any invalid characters
bool validate_name(std::string_view name, std::string* err_msg = nullptr);

// 用账号标识构造无区域的 IAM 根主体资源名。
/// construct the account root arn
ARN root_arn(std::string account_id);


// 管理入口把定位条件和可选更新项放在同一份操作参数中。
struct AdminOpState {
  // 创建时留空可自动生成，查询和修改时优先按此键定位。
  std::string account_id;
  // 名称索引所属的租户，账号创建后不能迁移。
  std::string tenant;
  // 既可在租户内查找账号，也可配合标识指定新名称。
  std::string account_name;
  // 未给标识和名称时部分接口支持按邮箱查找。
  std::string email;
  // 账号用户数上限，未提供时沿用默认值或原值。
  std::optional<int32_t> max_users;
  // 此账号可拥有的角色数上限。
  std::optional<int32_t> max_roles;
  // 此账号可拥有的用户组数上限。
  std::optional<int32_t> max_groups;
  // 限制账号内每个用户的访问密钥数量。
  std::optional<int32_t> max_access_keys;
  // 限制账号拥有的桶数，显式零值也会写入。
  std::optional<int32_t> max_buckets;
  // 修改时用 account 或 bucket 选择一组配额。
  std::string quota_scope;
  // 容量上限以字节计，原值直接交给配额结构。
  std::optional<int64_t> quota_max_size;
  // 所选范围内的对象数上限。
  std::optional<int64_t> quota_max_objects;
  // 空值保留开关，显式传入假值则关闭配额。
  std::optional<bool> quota_enabled;
  // 默认遇到依赖就停止，开启后逐项删除从属资源。
  bool purge_data = false;
};

// 排他创建，成功时通过输出器返回含最终标识的账号信息。
/// create an account
int create(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
           AdminOpState& op_state, std::string& err_msg,
           RGWFormatterFlusher& flusher, optional_yield y);

// 读取现有账号后按所给字段更新，存储失败返回负错误码。
/// modify an existing account
int modify(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
           AdminOpState& op_state, std::string& err_msg,
           RGWFormatterFlusher& flusher, optional_yield y);

// 清理过程中出错即返回，已删除的资源不会自动恢复。
/// remove an existing account
int remove(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
           AdminOpState& op_state, std::string& err_msg,
           RGWFormatterFlusher& flusher, optional_yield y);

// 按标识、租户内名称或邮箱读取并输出账号。
/// dump RGWAccountInfo
int info(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
         AdminOpState& op_state, std::string& err_msg,
         RGWFormatterFlusher& flusher, optional_yield y);

// 同步和重置同时请求时优先同步，随后读取统计。
/// dump account storage stats
int stats(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
          AdminOpState& op_state, bool sync_stats,
          bool reset_stats, std::string& err_msg,
          RGWFormatterFlusher& flusher, optional_yield y);

// 按路径和游标分页读取，根用户筛选发生在每页取回之后。
/// list account users
int list_users(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
               AdminOpState& op_state, const std::string& path_prefix,
               const std::string& marker, bool max_entries_specified,
               int max_entries, bool root_only, std::string& err_msg,
               RGWFormatterFlusher& flusher, optional_yield y);

} // namespace rgw::account
