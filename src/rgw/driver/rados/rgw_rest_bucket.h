// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"


// 管理端的 bucket 资源沿用 S3 身份认证，再由各操作检查管理权限。
class RGWHandler_Bucket : public RGWHandler_Auth_S3 {
protected:
  // 按已登记的子资源选择策略读取、索引检查或桶信息查询。
  RGWOp *op_get() override;
  // 配额和同步各有入口，其余 PUT 用于关联已有桶。
  RGWOp *op_put() override;
  // POST 解除所有者与桶的关联，保留桶本身。
  RGWOp *op_post() override;
  // 由 object 子资源区分单对象删除和整桶删除。
  RGWOp *op_delete() override;
public:
  // 继承接收认证策略注册表的构造函数，供资源管理器创建请求处理器。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 请求结束时由基类负责清理处理器持有的状态。
  ~RGWHandler_Bucket() override = default;

  // 跳过常规桶和对象权限预读，后续仍由 RGWRESTOp 检查调用者的能力。
  int read_permissions(RGWOp*, optional_yield y) override {
    return 0;
  }
};

// RADOS 驱动将此管理器注册到管理接口的 bucket 路径。
class RGWRESTMgr_Bucket : public RGWRESTMgr {
public:
  // 注册资源时无需绑定某个桶，请求参数随后才确定目标。
  RGWRESTMgr_Bucket() = default;
  // 管理器没有需要单独释放的桶句柄。
  ~RGWRESTMgr_Bucket() override = default;

  // 为每个请求创建独立处理器，具体操作由 HTTP 方法和子资源决定。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 传入认证策略，驱动和请求状态由框架在初始化阶段绑定。
    return new RGWHandler_Bucket(auth_registry);
  }
};
