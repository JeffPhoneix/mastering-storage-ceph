// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_rest_account.h"
#include "rgw_account.h"
#include "rgw_process_env.h"

// 管理端创建操作将账户属性和数量限制交给账户服务。
class RGWOp_Account_Create : public RGWRESTOp {
public:
  // 基类权限检查在执行前传入请求用户的能力集合。
  int check_caps(const RGWUserCaps& caps) override {
    // 创建账户要求具备账户管理写能力。
    return caps.check_cap("accounts", RGW_CAP_WRITE);
  }

  // 执行时传递请求的可选协程上下文。
  void execute(optional_yield y) override;

  // 以创建操作名标记请求追踪。
  const char* name() const override { return "create_account"; }
};

// 解析新账户的初始状态，并让各区使用同一账户编号。
void RGWOp_Account_Create::execute(optional_yield y)
{
  // 每次请求独立收集参数，未提供的数量限制保持未设置。
  rgw::account::AdminOpState op_state;
  // 允许省略编号，由执行创建的主区生成。
  RESTArgs::get_string(s, "id", "", &op_state.account_id);
  // 租户限定账户所属空间，名称与邮箱作为账户属性传下去。
  RESTArgs::get_string(s, "tenant", "", &op_state.tenant);
  RESTArgs::get_string(s, "name", "", &op_state.account_name);
  RESTArgs::get_string(s, "email", "", &op_state.email);

  int32_t max_users = 0;
  bool has_max_users = false;
  // 参数存在标志在数值转换前设置，这里未单独检查解析返回码。
  RESTArgs::get_int32(s, "max-users", 0, &max_users, &has_max_users);
  // 只有提供了用户上限才覆盖账户默认值，包括显式的零。
  if (has_max_users) {
    op_state.max_users = max_users;
  }

  int32_t max_roles = 0;
  bool has_max_roles = false;
  // 角色数上限独立于用户数，按有符号整数读取。
  RESTArgs::get_int32(s, "max-roles", 0, &max_roles, &has_max_roles);
  // 省略时保留角色默认上限。
  if (has_max_roles) {
    op_state.max_roles = max_roles;
  }

  int32_t max_groups = 0;
  bool has_max_groups = false;
  // 提取账户可容纳的组数。
  RESTArgs::get_int32(s, "max-groups", 0, &max_groups, &has_max_groups);
  // 出现组数参数时才设置对应可选值。
  if (has_max_groups) {
    op_state.max_groups = max_groups;
  }

  int32_t max_access_keys = 0;
  bool has_max_access_keys = false;
  // 此限制针对每个用户的访问密钥数。
  RESTArgs::get_int32(s, "max-access-keys", 0, &max_access_keys, &has_max_access_keys);
  // 允许显式传零，不用上限数值判断参数是否存在。
  if (has_max_access_keys) {
    op_state.max_access_keys = max_access_keys;
  }

  int32_t max_buckets = 0;
  bool has_max_buckets = false;
  // 桶数量上限与桶容量配额分开传递。
  RESTArgs::get_int32(s, "max-buckets", 0, &max_buckets, &has_max_buckets);
  // 未指定桶数时不覆盖新账户初值。
  if (has_max_buckets) {
    op_state.max_buckets = max_buckets;
  }

  // 非元数据主区必须先取得主区的创建结果。
  if (!driver->is_meta_master()) {
    bufferlist data;
    JSONParser parser;
    // 以当前请求用户和站点信息转发，保留主区 JSON 以取得最终编号。
    op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                           &data, &parser, s->info, s->err, y);
    // 转发失败时保留错误状态并停止本地创建。
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
      return;
    }

    // the master zone may have generated its own account id, use the same
    std::string meta_master_id;
    // 从主区响应读取实际使用的编号，即使客户端没有指定编号也可复用。
    JSONDecoder::decode_json("id", meta_master_id, &parser);
    // 空编号会导致本地另行生成，故在此拒绝继续。
    if (meta_master_id.empty()) {
      ldpp_dout(this, 4) << "forward_request_to_master returned empty account id" << dendl;
      op_ret = -EINVAL;
      return;
    }
    // 以主区返回值覆盖请求值，确保本地按同一编号创建。
    op_state.account_id = meta_master_id;
  }

  // 校验属性并独占写入本地账户，成功时账户层通过 flusher 输出结果。
  op_ret = rgw::account::create(this, driver, op_state,
                                s->err.message, flusher, y);
  // 本地失败没有在此撤销先前的主区写入。
  if (op_ret < 0) {
    // 仅把已存在冲突改为账户专用错误，保留其他错误码。
    if (op_ret == -EEXIST) {
      op_ret = -ERR_ACCOUNT_EXISTS;
    }
  }
}

// 普通账户更新与配额更新共享底层修改接口。
class RGWOp_Account_Modify : public RGWRESTOp {
public:
  // 修改前由管理操作基类调用能力检查。
  int check_caps(const RGWUserCaps& caps) override {
    // 更新账户属性需要账户管理写能力。
    return caps.check_cap("accounts", RGW_CAP_WRITE);
  }

  // 将请求中出现的变更交给账户服务。
  void execute(optional_yield y) override;

  // 让请求日志区分普通更新与配额设置。
  const char* name() const override { return "modify_account"; }
};

// 先完成必要的跨区转发，再按请求参数更新本区账户。
void RGWOp_Account_Modify::execute(optional_yield y)
{
  bufferlist data;
  // 转发助手在单区或主区直接返回，其他区等待主区结果。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         &data, nullptr, s->info, s->err, y);
  // 主区未成功时停止，不继续修改本地副本。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  rgw::account::AdminOpState op_state;
  // 下层优先按编号定位，缺省时可按租户和名称或邮箱查找。
  RESTArgs::get_string(s, "id", "", &op_state.account_id);
  // 传入租户供下层核对，已有账户不能迁移租户。
  RESTArgs::get_string(s, "tenant", "", &op_state.tenant);
  // 非空名称与邮箱还会作为待更新属性。
  RESTArgs::get_string(s, "name", "", &op_state.account_name);
  RESTArgs::get_string(s, "email", "", &op_state.email);

  int32_t max_users = 0;
  bool has_max_users = false;
  // 读取用户上限并另取是否出现，转换返回码未单独处理。
  RESTArgs::get_int32(s, "max-users", 0, &max_users, &has_max_users);
  // 未出现时不覆盖原用户数限制。
  if (has_max_users) {
    op_state.max_users = max_users;
  }

  int32_t max_roles = 0;
  bool has_max_roles = false;
  // 从本次请求读取新的角色数量限制。
  RESTArgs::get_int32(s, "max-roles", 0, &max_roles, &has_max_roles);
  // 只有显式提供时才替换原角色上限。
  if (has_max_roles) {
    op_state.max_roles = max_roles;
  }

  int32_t max_groups = 0;
  bool has_max_groups = false;
  // 组数量可单独调整，无需同时修改用户上限。
  RESTArgs::get_int32(s, "max-groups", 0, &max_groups, &has_max_groups);
  // 按存在标志保留显式零值。
  if (has_max_groups) {
    op_state.max_groups = max_groups;
  }

  int32_t max_access_keys = 0;
  bool has_max_access_keys = false;
  // 提取每个用户可拥有的访问密钥数。
  RESTArgs::get_int32(s, "max-access-keys", 0, &max_access_keys, &has_max_access_keys);
  // 参数省略时保留账户已有密钥上限。
  if (has_max_access_keys) {
    op_state.max_access_keys = max_access_keys;
  }

  int32_t max_buckets = 0;
  bool has_max_buckets = false;
  // 读取桶数量，独立于配额接口中的字节和对象数。
  RESTArgs::get_int32(s, "max-buckets", 0, &max_buckets, &has_max_buckets);
  // 仅本次提供的桶数会参与合并。
  if (has_max_buckets) {
    op_state.max_buckets = max_buckets;
  }

  // 账户层加载旧记录并合并更新，错误说明写入当前请求。
  op_ret = rgw::account::modify(this, driver, op_state,
                                s->err.message, flusher, y);
  // 将本地写入冲突映射为账户已存在。
  if (op_ret == -EEXIST) {
    op_ret = -ERR_ACCOUNT_EXISTS;
  }
}


// 管理端按指定条件读取单个账户。
class RGWOp_Account_Get : public RGWRESTOp {
public:
  // 查询走独立的只读能力检查。
  int check_caps(const RGWUserCaps& caps) override {
    // 仅要求账户管理读能力。
    return caps.check_cap("accounts", RGW_CAP_READ);
  }

  // 将查找和结果输出交给账户层。
  void execute(optional_yield y) override;

  // 为查询请求提供操作名。
  const char* name() const override { return "get_account"; }
};

// 从当前区加载账户信息，不需要向主区转发写请求。
void RGWOp_Account_Get::execute(optional_yield y)
{
  rgw::account::AdminOpState op_state;
  // 优先按编号查找，缺少编号时可用租户内的名称。
  RESTArgs::get_string(s, "id", "", &op_state.account_id);
  RESTArgs::get_string(s, "tenant", "", &op_state.tenant);
  RESTArgs::get_string(s, "name", "", &op_state.account_name);

  // 下层通过 flusher 输出账户，失败码留给响应阶段。
  op_ret = rgw::account::info(this, driver, op_state,
                              s->err.message, flusher, y);
}

// 删除操作由账户层检查是否还持有资源。
class RGWOp_Account_Delete : public RGWRESTOp {
public:
  // 删除与修改使用同类管理权限。
  int check_caps(const RGWUserCaps& caps) override {
    // 请求用户需有账户管理写能力。
    return caps.check_cap("accounts", RGW_CAP_WRITE);
  }

  // 执行跨区协调和本地删除。
  void execute(optional_yield y) override;

  // 用独立名称记录删除请求。
  const char* name() const override { return "delete_account"; }
};

// 主区处理成功后才尝试删除本地账户。
void RGWOp_Account_Delete::execute(optional_yield y)
{
  bufferlist data;
  // 只需要转发状态，无需解析主区生成的账户属性。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         &data, nullptr, s->info, s->err, y);
  // 转发错误直接终止本次本地删除。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  rgw::account::AdminOpState op_state;
  // 用编号或租户内名称定位待删除的账户。
  RESTArgs::get_string(s, "id", "", &op_state.account_id);
  RESTArgs::get_string(s, "tenant", "", &op_state.tenant);
  RESTArgs::get_string(s, "name", "", &op_state.account_name);

  // 下层检查账户是否为空后再删除，失败详情留在请求中。
  op_ret = rgw::account::remove(this, driver, op_state,
                                s->err.message, flusher, y);
}

// 配额子资源只更新目标范围内的配额字段。
class RGWOp_Account_Quota_Set : public RGWRESTOp {
public:
  // 配额修改复用账户管理的能力检查入口。
  int check_caps(const RGWUserCaps& caps) override {
    // 调整配额要求账户写能力。
    return caps.check_cap("accounts", RGW_CAP_WRITE);
  }

  // 执行时核对配额范围并合并可选变更。
  void execute(optional_yield y) override;

  // 区分配额设置与普通账户属性修改。
  const char* name() const override { return "set_account_quota_info"; }
};

/**
 * @brief Sets quota limits for an RGW account
 *
 * @param y Optional yield context for coroutine-based async operations
 *
 * REST Endpoint:
 *   PUT /admin/account
 *
 * Query Parameters:
 *   - quota: (required) Subresource to trigger the put account quota operation
 *   - id: (required) Account ID to set quota for
 *   - quota-type (required): Type of quota to set - "account" or "bucket"
 *   - max-size: (optional) Maximum storage size in bytes
 *   - max-objects: (optional) Maximum number of objects (-1 for unlimited)
 *   - enabled: (optional) Enable/disable quota enforcement (true/false)
 *
 * Example Usage:
 *   PUT /admin/account?quota&id=RGW123&quota-type=account&max-size=1073741824&enabled=true
 *
 */

// 按请求指定的范围更新账户总配额或桶配额。
void RGWOp_Account_Quota_Set::execute(optional_yield y)
{
  bufferlist data;
  // 本地参数检查之前先让转发助手处理跨区请求。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->user->get_id(),
                                         &data, nullptr, s->info, s->err, y);
  // 主区出错时不再执行本区配额更新。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  rgw::account::AdminOpState op_state;
  bool has_account_id = false;
  // 单独记录编号参数是否存在，这一步不检查字符串是否为空。
  RESTArgs::get_string(s, "id", "", &op_state.account_id, &has_account_id);
  bool has_quota_scope = false;
  // 配额类型决定下层修改账户总配额还是桶配额。
  RESTArgs::get_string(s, "quota-type", "", &op_state.quota_scope, &has_quota_scope);

  // 缺少任一必需参数或范围不在两个允许值中时返回参数错误。
  if (!has_account_id || !has_quota_scope || (op_state.quota_scope != "account" && op_state.quota_scope != "bucket")) {
    op_ret = -EINVAL;
    return;
  }

  int64_t quota_max_size = 0;
  bool has_quota_max_size = false;
  // 按字节读取有符号的容量上限，存在标志不代表转换成功。
  RESTArgs::get_int64(s, "max-size", 0, &quota_max_size, &has_quota_max_size);
  // 未提供容量时保留旧值，显式零仍参与修改。
  if (has_quota_max_size) {
    op_state.quota_max_size = quota_max_size;
  }

  int64_t quota_max_objects = 0;
  bool has_quota_max_objects = false;
  // 对象数单独计量，负一表示不限制数量。
  RESTArgs::get_int64(s, "max-objects", 0, &quota_max_objects, &has_quota_max_objects);
  // 仅在请求中出现时覆盖对象数限制。
  if (has_quota_max_objects) {
    op_state.quota_max_objects = quota_max_objects;
  }

  bool quota_enabled = false;
  bool has_quota_enabled = false;
  // 空值表示开启，无效文本会返回错误并置默认假值，此处未检查返回码。
  RESTArgs::get_bool(s, "enabled", false, &quota_enabled, &has_quota_enabled);
  // 按是否出现判断，显式关闭也必须写入。
  if (has_quota_enabled) {
    op_state.quota_enabled = quota_enabled;
  }

  // 复用账户修改流程，只合并选中范围内已设置的配额项。
  op_ret = rgw::account::modify(this, driver, op_state,
                                s->err.message, flusher, y);
}

// 管理端 POST 选择创建操作。
RGWOp* RGWHandler_Account::op_post()
{
  return new RGWOp_Account_Create;
}

// 管理端 PUT 按子资源决定更新目标。
RGWOp* RGWHandler_Account::op_put()
{
  // 只检查是否带有 quota 子资源，范围由操作执行时验证。
  if (s->info.args.sub_resource_exists("quota"))
    return new RGWOp_Account_Quota_Set;
  // 未指定配额子资源时走普通修改。
  return new RGWOp_Account_Modify;
}

// 管理端 GET 选择账户详情查询。
RGWOp* RGWHandler_Account::op_get()
{
  return new RGWOp_Account_Get;
}

// 管理端 DELETE 选择账户删除。
RGWOp* RGWHandler_Account::op_delete()
{
  return new RGWOp_Account_Delete;
}
