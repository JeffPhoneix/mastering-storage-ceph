// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#include "rgw_keystone_scope.h"
#include "rgw_keystone.h"
#include "common/ceph_context.h"
#include "common/Formatter.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::keystone {

// 将已裁剪的范围快照写入当前操作日志的格式化器。
void ScopeInfo::dump(ceph::Formatter *f) const
{
  // 用独立对象隔开 Keystone 信息与日志中的其他用户字段。
  f->open_object_section("keystone_scope");

  // Project
  // 项目总是输出，未采集的名称仍以空字符串出现。
  f->open_object_section("project");
  f->dump_string("id", project.id);
  f->dump_string("name", project.name);
  // 项目域嵌在项目下，避免与用户域混淆。
  f->open_object_section("domain");
  f->dump_string("id", project.domain.id);
  f->dump_string("name", project.domain.name);
  f->close_section(); // domain
  f->close_section(); // project

  // User (optional based on config)
  // 未采集用户信息时连同整个用户节点一起省略。
  if (user.has_value()) {
    f->open_object_section("user");
    f->dump_string("id", user->id);
    f->dump_string("name", user->name);
    // 用户域直接取自用户快照，不借用项目域。
    f->open_object_section("domain");
    f->dump_string("id", user->domain.id);
    f->dump_string("name", user->domain.name);
    f->close_section(); // domain
    f->close_section(); // user
  }

  // Roles (may be empty based on config)
  // 关闭角色采集与令牌本身没有角色都会省略数组。
  if (!roles.empty()) {
    f->open_array_section("roles");
    // 每个数组元素只输出角色名，不暴露内部权限档位。
    for (const auto& role : roles) {
      f->dump_string("role", role);
    }
    f->close_section(); // roles
  }

  // Application credential (optional, present only for app cred auth)
  // 凭据独立于用户节点输出，名称可能为空。
  if (app_cred.has_value()) {
    f->open_object_section("application_credential");
    f->dump_string("id", app_cred->id);
    f->dump_string("name", app_cred->name);
    // 限制标志保持布尔类型，便于日志消费者区分真假。
    f->dump_bool("restricted", app_cred->restricted);
    f->close_section(); // application_credential
  }

  f->close_section(); // keystone_scope
}

// 按当前配置从已解码令牌构造操作日志需要的副本。
std::optional<ScopeInfo> build_scope_info(
    CephContext* cct,
    const TokenEnvelope& token)
{
  // Check if scope logging is enabled
  // 总开关关闭时不分配范围数据，认证方仍可使用原令牌。
  if (!cct->_conf->rgw_keystone_scope_enabled) {
    return std::nullopt;
  }

  ScopeInfo scope;
  // 同一开关控制用户对象以及项目、域和应用凭据的名称。
  bool include_names = cct->_conf->rgw_keystone_scope_include_user;

  // Project/tenant scope - IDs always included, names only if include_user=true
  // 先保存项目及其域的编号，关闭名称记录也可据此关联请求。
  scope.project.id = token.get_project_id();
  scope.project.domain.id = token.project.domain.id;
  // 未启用用户信息时保留两个名称的默认空值。
  if (include_names) {
    scope.project.name = token.get_project_name();
    scope.project.domain.name = token.project.domain.name;
  }

  // User identity (controlled by include_user flag - both field and names)
  // 只有允许记录用户时才复制其编号、名称和所属域。
  if (include_names) {
    ScopeInfo::user_t user;
    user.id = token.get_user_id();
    user.name = token.get_user_name();
    // 取用户自身的域，以保留和项目分属不同域的情况。
    user.domain.id = token.user.domain.id;
    user.domain.name = token.user.domain.name;
    // 完成全部字段填充后再令可选用户有值。
    scope.user = std::move(user);
  }

  // Roles (controlled by include_roles flag)
  // 角色使用独立开关，关闭用户信息也可记录角色。
  if (cct->_conf->rgw_keystone_scope_include_roles) {
    // 遍历令牌给出的全部角色，不按本地准入结果筛选。
    for (const auto& role : token.roles) {
      scope.roles.push_back(role.name);
    }
  }

  // Application credential (if present in token) - ID always, name only if include_user=true
  // 没有应用凭据的令牌不创建凭据对象。
  if (token.app_cred.has_value()) {
    ScopeInfo::app_cred_t app_cred;
    // 编号始终保留，名称受用户信息开关控制。
    app_cred.id = token.app_cred->id;
    if (include_names) {
      app_cred.name = token.app_cred->name;
    }
    // 限制标志独立于名称采集，随凭据一起移入快照。
    app_cred.restricted = token.app_cred->restricted;
    scope.app_cred = std::move(app_cred);
  }

  // 返回自有副本，后续写日志无需持有原始令牌。
  return scope;
}

} // namespace rgw::keystone
