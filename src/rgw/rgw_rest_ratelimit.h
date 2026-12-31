// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"

// 限流管理接口复用 S3 身份认证，按 HTTP 方法区分读写。
class RGWHandler_Ratelimit : public RGWHandler_Auth_S3 {
protected:
  // GET 查询特定用户、桶或全局限额。
  RGWOp *op_get() override;
  // POST 更新配置，实际写入位置由作用域决定。
  RGWOp *op_post() override;
public:
  // 通过基类接收认证策略表引用。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 操作对象由 REST 分派框架单独回收。
  ~RGWHandler_Ratelimit() override = default;

  // 无需预读目标桶 ACL，管理能力由读写操作分别检查。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
};

// RADOS 驱动在管理资源下注册 ratelimit 路由。
class RGWRESTMgr_Ratelimit : public RGWRESTMgr {
public:
  // 路由注册时尚未选择限流作用域。
  RGWRESTMgr_Ratelimit() = default;
  // 管理器不持有请求中的用户或桶句柄。
  ~RGWRESTMgr_Ratelimit() override = default;

  // 资源匹配只决定处理器类型，方法分派在其后进行。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 为本次管理请求绑定网关的认证策略表。
    return new RGWHandler_Ratelimit(auth_registry);
  }
};
