// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"


// 管理入口的 info 资源通过 S3 策略识别请求者。
class RGWHandler_Info : public RGWHandler_Auth_S3 {
protected:
  // GET 创建读取当前存储后端信息的操作。
  RGWOp *op_get() override;
public:
  // 继承的构造函数借用网关认证策略表。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 处理器销毁时无需释放共享驱动。
  ~RGWHandler_Info() override = default;

  // 跳过桶和对象 ACL 加载，保留操作级的 info 能力检查。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
};

// 管理 API 启用时由网关直接注册此资源。
class RGWRESTMgr_Info : public RGWRESTMgr {
public:
  // 注册阶段不保存单次查询的上下文。
  RGWRESTMgr_Info() = default;
  // 资源管理器的生命周期与单次 GET 分离。
  ~RGWRESTMgr_Info() override = default;

  // 每次匹配都生成独立处理器，驱动和请求稍后注入。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 让处理器使用当前网关的 S3 认证策略。
    return new RGWHandler_Info(auth_registry);
  }
};
