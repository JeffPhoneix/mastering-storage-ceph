// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"


// 使用 S3 认证接入用量记录的查询和清理接口。
class RGWHandler_Usage : public RGWHandler_Auth_S3 {
protected:
  // 为查询请求创建只读的用量操作。
  RGWOp *op_get() override;
  // 为删除请求创建按范围清理记录的操作。
  RGWOp *op_delete() override;
public:
  // 继承认证策略注册表的传入方式。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 请求结束时不保留本次用量筛选条件。
  ~RGWHandler_Usage() override = default;

  // 不按普通对象读取 ACL，用量操作单独检查管理能力。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
};

// 将用量管理资源映射到按 HTTP 方法分发的处理器。
class RGWRESTMgr_Usage : public RGWRESTMgr {
public:
  // 资源管理器不持有具体用户或桶。
  RGWRESTMgr_Usage() = default;
  // 处理器与单次操作各自管理请求期资源。
  ~RGWRESTMgr_Usage() override = default;

  // 为当前请求选择使用 S3 身份认证的用量处理器。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 将注册表传给新实例，读写能力留给各操作检查。
    return new RGWHandler_Usage(auth_registry);
  }
};
