// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"

// 管理端账户资源沿用 S3 请求认证，再由具体操作检查管理能力。
class RGWHandler_Account : public RGWHandler_Auth_S3 {
 protected:
  // 查询单个账户的元数据。
  RGWOp *op_get() override;
  // 按配额子资源区分两种账户更新。
  RGWOp *op_put() override;
  // 为新账户分配创建操作。
  RGWOp *op_post() override;
  // 选择需要检查账户是否为空的删除操作。
  RGWOp *op_delete() override;
 public:
  // 沿用基类构造函数接收已注册的认证策略。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 处理器随请求释放，认证注册表由外部管理。
  ~RGWHandler_Account() override = default;

  // 账户管理无需读取桶权限，操作级能力检查仍由请求流程执行。
  int read_permissions(RGWOp*, optional_yield y) override {
    return 0;
  }
};

// 将管理端注册的账户路径连接到按方法分派的处理器。
class RGWRESTMgr_Account : public RGWRESTMgr {
 public:
  // 管理器不需要预先绑定某个账户。
  RGWRESTMgr_Account() = default;
  // 管理器本身不保存每次请求的操作状态。
  ~RGWRESTMgr_Account() override = default;

  // 为当前请求创建处理器，状态和驱动由后续初始化阶段绑定。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver, struct req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 将认证注册表传给 S3 认证基类。
    return new RGWHandler_Account(auth_registry);
  }
};
