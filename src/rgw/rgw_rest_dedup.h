// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"

// 使用 S3 认证接入 RADOS 去重管理接口。
class RGWHandler_Dedup : public RGWHandler_Auth_S3 {
protected:
  // 根据查询动作选择只读操作。
  RGWOp *op_get() override;
  // 将扫描、运行控制和限速修改分派给不同操作。
  RGWOp *op_post() override;
public:
  // 继承认证处理器的策略注册表构造参数。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 处理器销毁不改变集群中已启动的扫描。
  ~RGWHandler_Dedup() override = default;

  // 跳过对象权限读取，由操作检查去重管理能力。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
};

// 为去重管理资源创建请求级处理器。
class RGWRESTMgr_Dedup : public RGWRESTMgr {
public:
  // 管理器无需保存具体扫描的状态。
  RGWRESTMgr_Dedup() = default;
  // 管理器不持有后台去重任务。
  ~RGWRESTMgr_Dedup() override = default;

  // 路径匹配后将认证策略交给去重请求处理器。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 每次请求独立解析动作，避免跨请求沿用控制参数。
    return new RGWHandler_Dedup(auth_registry);
  }
};
