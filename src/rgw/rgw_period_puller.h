// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_period_history.h"
#include "include/common_fwd.h"
#include "rgw/services/svc_sys_obj.h"

class RGWPeriod;

// 为历史补链提供先查本地、必要时再访问主站点的实现。
class RGWPeriodPuller : public RGWPeriodHistory::Puller {
  // 借用站点服务所在的运行上下文。
  CephContext *cct;

  // 聚合外部服务指针，拉取器不接管服务寿命。
  struct {
    // 提供主站点身份、连接和当前领域信息。
    RGWSI_Zone *zone;
    // 保存系统对象服务引用，本实现的周期读写经配置存储完成。
    RGWSI_SysObj *sysobj;
  } svc;

 public:
  // 绑定站点服务及系统对象服务。
  explicit RGWPeriodPuller(RGWSI_Zone *zone_svc, RGWSI_SysObj *sysobj_svc);

  // 成功时输出所请求周期，远端补取还可能更新本地周期记录和配置。
  int pull(const DoutPrefixProvider *dpp, const std::string& period_id, RGWPeriod& period, optional_yield y, rgw::sal::ConfigStore* cfgstore) override;
};
