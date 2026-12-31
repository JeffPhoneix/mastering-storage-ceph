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

#include "roles.h"

#include "include/rados/librados.hpp"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "cls/user/cls_user_client.h"
#include "rgw_role.h"
#include "rgw_sal.h"

namespace rgwrados::roles {

// 在指定账户的角色表中登记一项，主记录由角色写入流程另存。
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const RGWRoleInfo& role,
        bool exclusive, uint32_t limit)
{
  resource_metadata meta;
  // 以全局 ID 关联角色主对象，列举后可直接按 ID 回读。
  meta.role_id = role.id;

  cls_user_account_resource resource;
  // 对象类将名称转小写作为表键，值中保留原始拼写。
  resource.name = role.name;
  // 路径保存在值中，供列表按前缀筛选。
  resource.path = role.path;
  // 把角色专用的 ID 编入通用资源条目。
  encode(meta, resource.metadata);

  rgw_rados_ref ref;
  // 将账户角色表地址解析为可执行对象操作的引用。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 解析失败时尚未提交表项变更。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类在同一表上检查重名和新增数量，独占冲突返回已存在。
  ::cls_user_account_resource_add(op, resource, exclusive, limit);
  // 提交角色表更新，调用方依据返回结果决定能否继续写角色主体。
  return ref.operate(dpp, std::move(op), y);
}

// 从账户资源表按名称取角色 ID，此接口不读取独立的名称映射对象。
int get(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        std::string_view name,
        std::string& role_id)
{
  cls_user_account_resource resource;

  rgw_rados_ref ref;
  // 将查询限定在调用者指定的角色表中。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 无法取得表引用时保留底层错误。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  int ret = 0;
  // 注册按名查询和结果回调，回调填充通用条目及其解码状态。
  ::cls_user_account_resource_get(op, name, resource, &ret);

  // 等待读操作完成后才能使用回调写入的局部变量。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 优先传播对象读取本身的失败。
  if (r < 0) {
    return r;
  }
  // 操作成功后仍需检查对象类结果及回包解码错误。
  if (ret < 0) {
    return ret;
  }

  resource_metadata meta;
  try {
    auto p = resource.metadata.cbegin();
    // 从通用条目的附加数据中恢复角色专有字段。
    decode(meta, p);
  } catch (const buffer::error&) {
    // 条目存在但 ID 数据损坏时返回读错误。
    return -EIO;
  }
  // 完整解码后才替换调用方的输出 ID。
  role_id = std::move(meta.role_id);
  return 0;
}

// 按名称移除一个账户角色列表项，不触及角色主记录。
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name)
{
  rgw_rados_ref ref;
  // 取到账户表引用后才能提交单键删除。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位失败时没有可执行删除的对象。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类先确认名称存在，再删除条目并调整资源计数。
  ::cls_user_account_resource_rm(op, name);
  // 将缺失等结果交给上层决定清理失败是否致命。
  return ref.operate(dpp, std::move(op), y);
}

// 分页获取符合路径前缀的账户角色 ID，供存储驱动逐一加载。
int list(const DoutPrefixProvider* dpp,
         optional_yield y,
         librados::Rados& rados,
         const rgw_raw_obj& obj,
         std::string_view marker,
         std::string_view path_prefix,
         uint32_t max_items,
         std::vector<std::string>& ids,
         std::string& next_marker)
{
  rgw_rados_ref ref;
  // 复用调用方选定的账户列表对象作为分页范围。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位错误与后面读到空表的情况分开返回。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  std::vector<cls_user_account_resource> entries;
  bool truncated = false;
  int ret = 0;
  // 对象类先按键扫描至多一千项再过滤路径，回调返回扫描末键和截断标志。
  ::cls_user_account_resource_list(op, marker, path_prefix, max_items,
                                   entries, &truncated, &next_marker, &ret);

  // 等待列表回调填充本页条目及续查位置。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 账户尚无列表对象时按空页处理。
  if (r == -ENOENT) {
    // 清除旧标记，避免调用者重复请求不存在的列表。
    next_marker.clear();
    return 0;
  }
  // 除对象缺失外的读取错误不能折算成空列表。
  if (r < 0) {
    return r;
  }
  // 回包解码失败时不能消费条目或依赖续查位置。
  if (ret < 0) {
    return ret;
  }

  // 依次解出匹配项的 ID，保留对象类给出的顺序。
  for (auto& resource : entries) {
    resource_metadata meta;
    try {
      auto p = resource.metadata.cbegin();
      // 用角色专有格式解释当前资源的附加数据。
      decode(meta, p);
    } catch (const buffer::error&) {
      // 中途遇到坏条目就报错，先前追加的 ID 仍留在输出中。
      return -EIO;
    }
    // 只向上层交付主记录的查找键。
    ids.push_back(std::move(meta.role_id));
  }

  // 以底层是否截断判断末页，不能看路径过滤后的条数。
  if (!truncated) {
    // 末页即使收到了扫描末键也不再提供续查标记。
    next_marker.clear();
  }
  return 0;
}


void resource_metadata::dump(ceph::Formatter* f) const
{
  encode_json("role_id", role_id, f);
}

std::list<resource_metadata> resource_metadata::generate_test_instances()
{
  std::list<resource_metadata> o;
  o.emplace_back();
  resource_metadata m;
  m.role_id = "id";
  o.push_back(std::move(m));
  return o;
}

} // namespace rgwrados::roles
