// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_service.h"


// 向存储驱动提供当前周期配置中的两类配额。
class RGWSI_Quota : public RGWServiceInstance
{
  // 借用区域服务访问生效中的周期，初始化前尚未绑定。
  RGWSI_Zone *zone_svc{nullptr};

public:
  // 先构造服务，区域配置由后续初始化接入。
  RGWSI_Quota(CephContext *cct): RGWServiceInstance(cct) {}

  // 在查询配额前绑定周期配置的提供者。
  void init(RGWSI_Zone *_zone_svc) {
    zone_svc = _zone_svc;
  }

  // 返回当前周期的桶级配额引用，不在此统计用量。
  const RGWQuotaInfo& get_bucket_quota() const;
  // 返回当前周期的用户级配额引用，供驱动复制。
  const RGWQuotaInfo& get_user_quota() const;
};
