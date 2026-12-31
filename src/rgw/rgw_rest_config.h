// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_auth_s3.h"
#include "rgw_rest.h"
#include "rgw_zone.h"

// 区域配置查询把取值放在回包阶段，操作本身只负责校验管理权限。
class RGWOp_ZoneConfig_Get : public RGWRESTOp {
  // 类内保留的参数对象与回包函数从区域服务借用的同名引用不同。
  RGWZoneParams zone_params;
public:
  // 创建操作后由分派框架绑定当前请求和驱动。
  RGWOp_ZoneConfig_Get() {}

  // 查询区域参数要求 zone 的读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("zone", RGW_CAP_READ);
  }
  // 从当前请求用户取能力集，返回值交由公共权限流程裁决。
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_caps());
  }
  // 驱动已持有区域配置，执行阶段无需额外读取。
  void execute(optional_yield) override {} /* driver already has the info we need, just need to send response */
  // 完成阶段按编译时可用的区域服务选择应答。
  void send_response() override ;
  // 为操作日志提供稳定名称。
  const char* name() const override {
    return "get_zone_config";
  }
};

// 配置资源沿用 S3 身份认证，只实现 GET 分派。
class RGWHandler_Config : public RGWHandler_Auth_S3 {
protected:
  // 由查询参数决定是否有可执行的配置操作。
  RGWOp *op_get() override;

  // 此处无需加载对象 ACL，区域能力检查仍由操作完成。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
public:
  // 沿用基类构造函数保存认证策略注册表引用。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 处理器随请求释放，不持有区域服务。
  ~RGWHandler_Config() override = default;
};


// RADOS 驱动将此管理器挂到管理入口下的 config 资源。
class RGWRESTMgr_Config : public RGWRESTMgr {
public:
  // 注册时无需绑定某个请求的用户。
  RGWRESTMgr_Config() = default;
  // 每次请求的处理器由分派框架另行回收。
  ~RGWRESTMgr_Config() override = default;

  // 路由命中时创建处理器，后续初始化再绑定请求状态。
  RGWHandler_REST* get_handler(rgw::sal::Driver* ,
			       req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 把共享策略表交给 S3 认证基类。
    return new RGWHandler_Config(auth_registry);
  }
};
