// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"


// 用户管理端点复用 S3 认证，具体操作再检查调用者的管理权限。
class RGWHandler_User : public RGWHandler_Auth_S3 {
protected:
  // GET 按子资源选择配额、用户列表或单个用户信息。
  RGWOp *op_get() override;
  // PUT 可创建用户、子用户和密钥，也可授予管理权限或设置配额。
  RGWOp *op_put() override;
  // POST 只区分修改子用户和修改用户两条路径。
  RGWOp *op_post() override;
  // DELETE 优先移除指定的子资源，未匹配时删除用户。
  RGWOp *op_delete() override;
public:
  // 由管理器传入认证策略注册表，供基类选择认证方式。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 处理器没有额外持有的资源，沿基类析构链释放。
  ~RGWHandler_User() override = default;

  // 管理操作无需预读桶和对象的 ACL，后续仍由操作的 check_caps 鉴权。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
};

// RADOS 驱动在管理接口的 user 路径注册此工厂。
class RGWRESTMgr_User : public RGWRESTMgr {
public:
  // 注册时无需绑定具体请求的身份。
  RGWRESTMgr_User() = default;
  // 工厂本身不保存各次请求的处理器。
  ~RGWRESTMgr_User() override = default;

  // 每次匹配路径都创建独立处理器，具体操作留到解析 HTTP 方法时选择。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 将认证策略交给处理器，返回的实例由请求框架管理。
    return new RGWHandler_User(auth_registry);
  }
};
