// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "include/utime.h"
#include "common/config_fwd.h"
#include "common/lru_map.h"

#include "rgw/rgw_quota_types.h"
#include "rgw/rgw_user_types.h"
#include "common/async/yield_context.h"
#include "rgw_sal_fwd.h"

struct rgw_bucket;

// 配额处理器分开执行写前估算和写后记账，两次调用之间没有预留额度。
class RGWQuotaHandler {
public:
  // 基类不持有统计，具体缓存由驱动创建的实现管理。
  RGWQuotaHandler() {}
  // 通过基类指针释放时也要停掉派生类的同步线程。
  virtual ~RGWQuotaHandler() {
  }
  // 按桶和桶所有者检查拟新增的对象数与字节数，负值区分读取失败和超额。
  virtual int check_quota(const DoutPrefixProvider *dpp, const rgw_owner& bucket_owner,
                          const rgw_bucket& bucket, const RGWQuota& quota,
			  uint64_t num_objs, uint64_t size, optional_yield y) = 0;

  // 对象数传有符号净变化，新旧计费字节分开传以便分别取整。
  virtual void update_stats(const rgw_owner& bucket_owner, rgw_bucket& bucket, int obj_delta, uint64_t added_bytes, uint64_t removed_bytes) = 0;

  // 返回由调用方管理的处理器，开关控制后台统计同步线程。
  static RGWQuotaHandler *generate_handler(rgw::sal::Driver* driver, bool quota_threads);
  // 释放处理器时可能等待尚未返回的统计回调。
  static void free_handler(RGWQuotaHandler *handler);
};

// apply default quotas from configuration
// 将非负的单桶默认上限写入给定配额。
void rgw_apply_default_bucket_quota(RGWQuotaInfo& quota, const ConfigProxy& conf);
// 从用户配置取得跨桶累计上限。
void rgw_apply_default_user_quota(RGWQuotaInfo& quota, const ConfigProxy& conf);
// 从账户配置取得该账户所有桶共用的上限。
void rgw_apply_default_account_quota(RGWQuotaInfo& quota, const ConfigProxy& conf);
