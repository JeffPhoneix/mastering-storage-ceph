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

// Serves the s3control api under the path /v20180820
// 主路由启用控制接口且账号头与版本路径匹配时才交出剩余路径。
class RGWRESTMgr_S3Control : public RGWRESTMgr {
  // 允许主路由从版本前缀之后继续查找资源。
  friend class RGWRESTMgr_S3; // for protected get_resource_mgr()
 public:
  // 构造时挂接账号级公共访问阻止配置的两层路径。
  RGWRESTMgr_S3Control();
};
