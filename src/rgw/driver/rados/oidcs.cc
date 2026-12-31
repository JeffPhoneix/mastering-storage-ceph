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

#include "oidcs.h"

#include "include/rados/librados.hpp"
#include "cls/user/cls_user_client.h"
#include "rgw_common.h"
#include "rgw_oidc_provider.h"
#include "rgw_sal.h"

namespace rgwrados::oidcs {

// 把提供商登记为账户下可按网址回查的资源。
int
add(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    librados::Rados& rados,
    const rgw_raw_obj& obj,
    const RGWOIDCProviderInfo& info,
    bool exclusive,
    uint32_t limit)
{
  cls_user_account_resource resource;
  // 与主记录生成对象名时使用同一去前缀规则，目录不保存完整配置。
  resource.name = url_remove_prefix(info.provider_url);

  rgw_rados_ref ref;
  // 先取得账户目录引用，失败时不提交资源写操作。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 由对象类按小写键判断覆盖或新增，新增才检查上限并递增计数。
  ::cls_user_account_resource_add(op, resource, exclusive, limit);
  // 返回目录写结果，提供商写入路径另行决定是否上报。
  return ref.operate(dpp, std::move(op), y);
}

// 从账户目录移除网址条目，主记录的删除由上层完成。
int
remove(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    librados::Rados& rados,
    const rgw_raw_obj& obj,
    std::string_view provider_url)
{
  rgw_rados_ref ref;
  // 解绑操作定位到账户池内的提供商目录。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 原样传入网址，对象类会折叠大小写并在删除时维护计数。
  ::cls_user_account_resource_rm(op, provider_url);
  // 目录项不存在也会返回错误，由上层决定如何收尾。
  return ref.operate(dpp, std::move(op), y);
}

// 读取账户提供商目录的一页名称，供上层逐个回查配置。
int
list(
    const DoutPrefixProvider* dpp,
    optional_yield y,
    librados::Rados& rados,
    const rgw_raw_obj& obj,
    std::string_view marker,
    uint32_t max_items,
    std::vector<std::string>& provider_urls,
    std::string& next_marker)
{
  rgw_rados_ref ref;
  // 引用初始化错误直接传出，不按空目录处理。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  // 提供商没有组路径筛选条件，空前缀接受所有条目。
  const std::string path_prefix; // unused
  std::vector<cls_user_account_resource> entries;
  bool truncated = false;
  int ret = 0;
  // 从上次扫描键之后取页，由完成回调写回资源、截断状态和末键。
  ::cls_user_account_resource_list(
      op, marker, path_prefix, max_items,
      entries, &truncated, &next_marker, &ret);

  // 等待整体操作返回后才能检查解码结果。
  r = ref.operate(dpp, std::move(op), nullptr, y);
  // 目录尚不存在时终止续列，保留调用方已收集的网址。
  if (r == -ENOENT) {
    next_marker.clear();
    return 0;
  }
  // 先传播底层操作错误，不使用可能无效的输出。
  if (r < 0) {
    return r;
  }
  // 响应格式损坏等回调错误通过单独的返回值传递。
  if (ret < 0) {
    return ret;
  }

  // 取条目中保留的网址原文，不能用转成小写的扫描键回查。
  for (auto& resource : entries) {
    provider_urls.push_back(std::move(resource.name));
  }

  // 这里不按截断状态清空末键，非空末页之后可能还要取一次空页。
  return 0;
}

} // namespace rgwrados::oidcs


