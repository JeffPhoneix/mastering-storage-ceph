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

#include "groups.h"

#include "include/rados/librados.hpp"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "cls/user/cls_user_client.h"
#include "rgw_sal.h"

namespace rgwrados::groups {

// 将组登记到账户的资源目录，使列组能从名称回查主键。
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const RGWGroupInfo& group,
        bool exclusive, uint32_t limit)
{
  resource_metadata meta;
  // 保留稳定 ID，避免列举后还需依赖名称映射。
  meta.group_id = group.id;

  cls_user_account_resource resource;
  // 资源保留原名，对象类另用小写名称作为目录键。
  resource.name = group.name;
  // 路径直接写进条目，后续路径筛选使用这里保存的值。
  resource.path = group.path;
  // 将组专用标识编码到通用资源的附加字段。
  encode(meta, resource.metadata);

  rgw_rados_ref ref;
  // 打开账户组目录，失败时还没有提交条目变更。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 让对象类检查同名冲突和新增上限，并在新增时递增头部计数。
  ::cls_user_account_resource_add(op, resource, exclusive, limit);
  // 提交单个目录对象的写操作并把结果交给组写入路径。
  return ref.operate(dpp, std::move(op), y);
}

// 从账户目录解绑组，不删除组主记录或成员目录。
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name)
{
  rgw_rados_ref ref;
  // 用调用方指定的账户对象定位要修改的目录。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类先核对名称键存在，再删除条目并更新非零计数。
  ::cls_user_account_resource_rm(op, name);
  // 缺项等错误原样交还，由上层决定是否继续清理。
  return ref.operate(dpp, std::move(op), y);
}

// 分页读取账户目录，把匹配路径的条目转换成组 ID。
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
  // 无法取得目录引用时直接返回，不能推断账户没有组。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  std::vector<cls_user_account_resource> entries;
  // 截断标志描述原始目录扫描，即使路径过滤后没有匹配项也可能有下一页。
  bool truncated = false;
  int ret = 0;
  // 对象类先从游标后读取至多一千项，再按条目保存的路径筛选。
  ::cls_user_account_resource_list(op, marker, path_prefix, max_items,
                                   entries, &truncated, &next_marker, &ret);

  // 等待读操作及结果解码，回调会填充本页条目、游标和子操作状态。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 尚无目录视为空页，只清除续列标记，不清空调用方已有的组 ID。
  if (r == -ENOENT) {
    next_marker.clear();
    return 0;
  }
  // 整体读取失败时不消费回调输出。
  if (r < 0) {
    return r;
  }
  // 即使操作本身成功，响应解码仍可能单独报错。
  if (ret < 0) {
    return ret;
  }

  // 依次解析筛选后的资源，具体组信息由 SAL 随后按 ID 加载。
  for (auto& resource : entries) {
    resource_metadata meta;
    try {
      auto p = resource.metadata.cbegin();
      // 从附加字段恢复组主键，不能使用目录的名称键替代。
      decode(meta, p);
    } catch (const buffer::error&) {
      // 遇到损坏条目立即失败，之前追加的 ID 不会撤回。
      return -EIO;
    }
    // 追加到调用方容器，保持目录扫描顺序。
    ids.push_back(std::move(meta.group_id));
  }

  // 未截断时丢弃最后一个键，防止调用方继续请求空页。
  if (!truncated) {
    next_marker.clear();
  }
  return 0;
}


void resource_metadata::dump(ceph::Formatter* f) const
{
  encode_json("group_id", group_id, f);
}

std::list<resource_metadata> resource_metadata::generate_test_instances()
{
  std::list<resource_metadata> o;
  o.emplace_back();
  resource_metadata m;
  m.group_id = "id";
  o.push_back(std::move(m));
  return o;
}

} // namespace rgwrados::groups
