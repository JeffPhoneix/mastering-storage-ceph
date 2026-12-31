// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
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

// 管理端恢复查询沿用 S3 认证，具体读能力由操作检查。
class RGWHandler_Restore : public RGWHandler_Auth_S3 {
 protected:
  // 按对象子资源选择单对象状态或整桶列表。
  RGWOp *op_get() override;
 public:
  // 复用基类构造函数接收认证策略。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 通过基类接口销毁请求处理器。
  ~RGWHandler_Restore() override = default;

  // 此处跳过资源权限读取，两个操作另查桶管理读能力。
  int read_permissions(RGWOp*, optional_yield y) override {
    return 0;
  }
};

// 管理资源树中的恢复查询入口。
class RGWRESTMgr_Restore : public RGWRESTMgr {
 public:
  // 管理器无需保存每次请求的查询参数。
  RGWRESTMgr_Restore() = default;
  // 管理器本身不持有后台恢复线程。
  ~RGWRESTMgr_Restore() override = default;

  // 为命中该资源的请求创建独立处理器。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver, struct req_state*,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string&) override {
    // 将认证策略交给处理器，查询对象由后续操作解析。
    return new RGWHandler_Restore(auth_registry);
  }
};