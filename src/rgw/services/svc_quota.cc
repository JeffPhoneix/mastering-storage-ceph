// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_quota.h"
#include "svc_zone.h"

#include "rgw_zone.h"

// 读取周期配置中的桶级配额，具体桶的用量检查由调用方处理。
const RGWQuotaInfo& RGWSI_Quota::get_bucket_quota() const
{
  // 每次从区域服务取得当前周期，避免在配额服务内另存配置副本。
  return zone_svc->get_current_period().get_config().quota.bucket_quota;
}

// 读取用户级配额，供驱动与桶级配置一起返回。
const RGWQuotaInfo& RGWSI_Quota::get_user_quota() const
{
  // 返回值引用周期中的用户配置，服务本身不累计用户用量。
  return zone_svc->get_current_period().get_config().quota.user_quota;
}

