// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"

class RGWElasticSyncModuleInstance;

// 搜索模块为对象存储协议的请求安装此管理器。
class RGWRESTMgr_MDSearch_S3 : public RGWRESTMgr {
public:
  explicit RGWRESTMgr_MDSearch_S3() {}

  // 仅接受能完成请求头初始化且未指定对象的请求，其他情况返回空指针。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;
};
