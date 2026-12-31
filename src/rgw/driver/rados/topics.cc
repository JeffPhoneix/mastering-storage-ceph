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

#include "topics.h"

#include "include/rados/librados.hpp"
#include "common/dout.h"
#include "cls/user/cls_user_client.h"
#include "rgw_pubsub.h"
#include "rgw_sal.h"

namespace rgwrados::topics {

// 将主题登记到所属账户的资源表，供按账户列举。
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const rgw_pubsub_topic& topic,
        bool exclusive, uint32_t limit)
{
  cls_user_account_resource resource;
  // 只保存原始主题名，列表无需携带投递端点和策略。
  resource.name = topic.name;

  rgw_rados_ref ref;
  // 解析账户的主题列表对象，与单个主题的系统对象分开访问。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 解析失败时由主题写入方决定如何处理缺少的列表项。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类按小写名称查重，只有新键才检查条数限制并增加计数。
  ::cls_user_account_resource_add(op, resource, exclusive, limit);
  // 返回列表更新结果，此操作不改写主题配置。
  return ref.operate(dpp, std::move(op), y);
}

// 按主题名从账户列表解绑一个资源。
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           std::string_view name)
{
  rgw_rados_ref ref;
  // 定位共享的账户主题表，避免删除整个列表对象。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 无法取得表引用时不提交删除。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类检查同名键是否存在，删除后更新资源计数。
  ::cls_user_account_resource_rm(op, name);
  // 将删除结果交给主题清理流程处理。
  return ref.operate(dpp, std::move(op), y);
}

// 读取一页账户主题名，无需回读各主题的配置对象。
int list(const DoutPrefixProvider* dpp,
         optional_yield y,
         librados::Rados& rados,
         const rgw_raw_obj& obj,
         std::string_view marker,
         uint32_t max_items,
         std::vector<std::string>& names,
         std::string& next_marker)
{
  rgw_rados_ref ref;
  // 使用账户对应的表作为游标作用范围。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位失败与列表对象尚未建立分开处理。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  // 主题没有路径层级，空前缀允许所有记录通过。
  const std::string path_prefix; // unused
  std::vector<cls_user_account_resource> entries;
  bool truncated = false;
  int ret = 0;
  // 按标记之后的键取页，服务端每页至多扫描一千条。
  ::cls_user_account_resource_list(op, marker, path_prefix, max_items,
                                   entries, &truncated, &next_marker, &ret);

  // 等待回调填充条目、截断标志、续查键和解码状态。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 没有主题列表对象时按空列表返回。
  if (r == -ENOENT) {
    // 清除上页留下的标记以结束枚举。
    next_marker.clear();
    return 0;
  }
  // 其他读取错误不能当作无主题。
  if (r < 0) {
    return r;
  }
  // 即使读操作成功，列表响应仍可能解码失败。
  if (ret < 0) {
    return ret;
  }

  // 逐项追加值中保留的主题名，保留其原有大小写。
  for (auto& resource : entries) {
    names.push_back(std::move(resource.name));
  }

  // 截断时保留对象类返回的表键，不能改用最后一个原始名称。
  if (!truncated) {
    // 到达末页时清空标记。
    next_marker.clear();
  }
  return 0;
}

} // namespace rgwrados::topics
