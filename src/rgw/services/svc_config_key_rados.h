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

#include <atomic>

#include "driver/rados/rgw_service.h"

#include "svc_config_key.h"

// 通过集群监视器读取 RGW 使用的配置项。
class RGWSI_ConfigKey_RADOS : public RGWSI_ConfigKey
{
  // 启动时记录配置是否可能允许非安全连接，默认尚未发现风险。
  bool maybe_insecure_mon_conn{false};
  // 多个读取线程共用一次告警机会，初始标志未置位。
  std::atomic_flag warned_insecure = ATOMIC_FLAG_INIT;

  // 检查监视器连接配置，允许服务带着风险标记启动。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;

  // 首次成功读取敏感值时按需报告连接风险。
  void warn_if_insecure();

public:
  // 借用集群连接发送监视器命令和集群告警。
  librados::Rados* rados{nullptr};

  // 读取配置项前由服务框架注入连接。
  void init(librados::Rados* rados_) {
    rados = rados_;
  }

  // 基类保存检查认证配置所需的进程上下文。
  RGWSI_ConfigKey_RADOS(CephContext *cct) : RGWSI_ConfigKey(cct) {}

  // 析构时连接仍由外部服务管理。
  virtual ~RGWSI_ConfigKey_RADOS() override;

  // 将配置值写入结果缓冲，敏感标志只控制成功后的告警检查。
  int get(const std::string& key, bool secure, bufferlist *result) override;
};
