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

#include "users.h"

#include "include/rados/librados.hpp"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "cls/user/cls_user_client.h"
#include "rgw_common.h"
#include "rgw_sal.h"

namespace rgwrados::users {

// 在调用方选定的账户或组成员表内建立显示名到用户 ID 的关联。
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const RGWUserInfo& user,
        bool exclusive, uint32_t limit)
{
  resource_metadata meta;
  // 成员记录只携带 ID 分量，加载账户用户时另补租户。
  meta.user_id = user.user_id.id;

  cls_user_account_resource resource;
  // 以显示名作为查询依据，对象类将其转小写生成键。
  resource.name = user.display_name;
  // 记录用户路径，使列举时可以过滤成员。
  resource.path = user.path;
  // 用户 ID 按专有格式放入通用资源的附加数据区。
  encode(meta, resource.metadata);

  rgw_rados_ref ref;
  // 表对象决定本次关联属于账户还是某个组。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 未取得引用时直接返回，尚未写入成员关系。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类仅对新成员检查数量上限，已有键在独占模式下拒绝覆盖。
  ::cls_user_account_resource_add(op, resource, exclusive, limit);
  // 等待成员表更新完成，用户服务据此决定是否继续建立其他关联。
  return ref.operate(dpp, std::move(op), y);
}

// 由成员表中的显示名取得用户 ID，供上层构造用户标识。
int get(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        std::string_view name,
        std::string& user_id)
{
  cls_user_account_resource resource;

  rgw_rados_ref ref;
  // 先定位传入的成员表，避免跨账户查找同名用户。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 表引用获取失败时无法发起成员查询。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  int ret = 0;
  // 将按名读取和填充资源条目的回调加入读操作。
  ::cls_user_account_resource_get(op, name, resource, &ret);

  // 等待操作返回后检查对象读取和回调两个结果。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 表或成员不存在等读取错误直接返回。
  if (r < 0) {
    return r;
  }
  // 回调报告错误时不能继续解释用户附加数据。
  if (ret < 0) {
    return ret;
  }

  resource_metadata meta;
  try {
    auto p = resource.metadata.cbegin();
    // 在通用资源解码完成后取出内层用户 ID。
    decode(meta, p);
  } catch (const buffer::error&) {
    // 用户附加数据损坏与找不到成员分别报告。
    return -EIO;
  }
  // 成功时只交回 ID，用户资料仍由调用方加载。
  user_id = std::move(meta.user_id);
  return 0;
}

// 移除一条账户或组成员关系，其他成员表需要分别更新。
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name)
{
  rgw_rados_ref ref;
  // 用传入的对象选择本次解除关联的范围。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 无法访问成员表时保留原始错误。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类检查名称存在后删除该键，并在计数非零时递减。
  ::cls_user_account_resource_rm(op, name);
  // 返回该表的操作结果，不连带删除用户主记录。
  return ref.operate(dpp, std::move(op), y);
}

// 按成员名称键分页扫描，路径筛选后输出用户 ID。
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
  // 从账户或组对象取得本次枚举的表引用。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 取得引用失败不能按没有成员处理。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  std::vector<cls_user_account_resource> entries;
  bool truncated = false;
  int ret = 0;
  // 服务端每次最多扫描一千条再匹配路径，回调交回扫描末键。
  ::cls_user_account_resource_list(op, marker, path_prefix, max_items,
                                   entries, &truncated, &next_marker, &ret);

  // 读操作完成后才能遍历回调填充的成员向量。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 尚未建立的成员表等价于没有成员。
  if (r == -ENOENT) {
    // 清空续查位置，已收集的 ID 保留。
    next_marker.clear();
    return 0;
  }
  // 其他对象读取错误需让上层停止列举。
  if (r < 0) {
    return r;
  }
  // 检查列表回调是否成功解析通用资源记录。
  if (ret < 0) {
    return ret;
  }

  // 只遍历对象类已按路径筛出的成员。
  for (auto& resource : entries) {
    resource_metadata meta;
    try {
      auto p = resource.metadata.cbegin();
      // 对每个成员单独解码其用户 ID。
      decode(meta, p);
    } catch (const buffer::error&) {
      // 格式错误会中止本页，已经追加的部分不会撤销。
      return -EIO;
    }
    // 将 ID 追加给调用方以便按租户加载用户。
    ids.push_back(std::move(meta.user_id));
  }

  // 过滤后无成员仍可能截断，此时必须保留扫描末键。
  if (!truncated) {
    // 到达表尾时清除回调返回的最后一个键。
    next_marker.clear();
  }
  return 0;
}


void resource_metadata::dump(ceph::Formatter* f) const
{
  encode_json("user_id", user_id, f);
}

std::list<resource_metadata> resource_metadata::generate_test_instances()
{
  std::list<resource_metadata> o;
  o.emplace_back();
  resource_metadata m;;
  m.user_id = "uid";
  o.push_back(std::move(m));
  return o;
}

} // namespace rgwrados::users
