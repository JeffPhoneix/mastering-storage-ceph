// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_zone.h"
#include "driver/rados/config/store.h"

#include "impl.h"

namespace rgw::rados {

// period config oids
// 阶段配置单独存放，前缀将它与各版阶段正文区分开。
constexpr std::string_view period_config_prefix = "period_config.";
// 没有领域 ID 的配置共用这个固定键名。
constexpr std::string_view period_config_realm_default = "default";

// 按领域构造配置对象名，同一领域的不同阶段共用这一份本地配置。
std::string period_config_oid(std::string_view realm_id)
{
  // 空 ID 直接映射到字面值 default，无需先解析默认领域对象。
  if (realm_id.empty()) {
    realm_id = period_config_realm_default;
  }
  // 有明确领域 ID 时直接拼接，不附加阶段 ID 或 epoch。
  return string_cat_reserve(period_config_prefix, realm_id);
}

// 组装阶段时从本地配置读入配额和各类限速参数。
int RadosConfigStore::read_period_config(const DoutPrefixProvider* dpp,
                                         optional_yield y,
                                         std::string_view realm_id,
                                         RGWPeriodConfig& info)
{
  // 配置保存在阶段池中，按领域键查找。
  const auto& pool = impl->period_pool;
  const auto oid = period_config_oid(realm_id);
  // 不请求写入凭据，缺失与解码错误交给上层分别处理。
  return impl->read(dpp, y, pool, oid, info, nullptr);
}

// 将阶段携带的配额和限速参数整体写回领域配置。
int RadosConfigStore::write_period_config(const DoutPrefixProvider* dpp,
                                          optional_yield y, bool exclusive,
                                          std::string_view realm_id,
                                          const RGWPeriodConfig& info)
{
  const auto& pool = impl->period_pool;
  // 与读取路径共用空领域的命名规则。
  const auto oid = period_config_oid(realm_id);
  // 独占写只允许首次建立，reflect_period 传入非独占以覆盖本地配置。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;
  // 不比较旧对象版本，此次写入与随后更新各区域组分开完成。
  return impl->write(dpp, y, pool, oid, create, info, nullptr);
}

} // namespace rgw::rados
