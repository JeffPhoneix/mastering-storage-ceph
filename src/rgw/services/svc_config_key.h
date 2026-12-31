

// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */


#pragma once

#include "driver/rados/rgw_service.h"

// 向网关提供按名称读取集群配置键的接口，RADOS 后端向监视器发起查询。
class RGWSI_ConfigKey : public RGWServiceInstance
{
public:
  // 沿用网关上下文，具体后端另行绑定集群连接。
  RGWSI_ConfigKey(CephContext *cct) : RGWServiceInstance(cct) {}
  // 通过服务接口释放派生后端持有的资源。
  virtual ~RGWSI_ConfigKey() {}

  // 成功时把值写入结果缓冲区，RADOS 后端对敏感读取仅在连接可能不安全时告警一次，不据此拒绝读取。
  virtual int get(const std::string& key, bool secure, bufferlist *result) = 0;
};

