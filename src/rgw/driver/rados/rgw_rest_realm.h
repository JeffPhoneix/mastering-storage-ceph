// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"

// 管理 realm 根资源，并把 period 子路径交给独立的资源管理器。
class RGWRESTMgr_Realm : public RGWRESTMgr {
public:
  // 注册子资源，使 period 请求在选择 realm 查询操作前就能分流。
  RGWRESTMgr_Realm();

  // 为根路径创建使用所给认证策略的处理器，请求结束后由 REST 框架回收。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override;
};
