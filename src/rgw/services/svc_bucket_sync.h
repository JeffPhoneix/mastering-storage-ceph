
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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

#include "driver/rados/rgw_service.h" // FIXME: subclass dependency

// 策略处理器负责把区域约束与桶级规则组合成同步关系。
class RGWBucketSyncPolicyHandler;
// 缓存和调用者共享处理器，移除缓存项不会撤销已取出的引用。
using RGWBucketSyncPolicyHandlerRef = std::shared_ptr<RGWBucketSyncPolicyHandler>;


// 桶同步服务把实例元数据变化与候选对端查询连接起来。
class RGWSI_Bucket_Sync : public RGWServiceInstance
{
public:
  // 框架提供上下文，具体存储依赖由实现装配。
  RGWSI_Bucket_Sync(CephContext *cct) : RGWServiceInstance(cct) {}

  // 省略桶时查询区域策略，未知区域可能成功返回空指针，指定桶却找不到父策略时返回 -ENOENT。
  virtual int get_policy_handler(std::optional<rgw_zone_id> zone,
                                 std::optional<rgw_bucket> bucket,
                                 RGWBucketSyncPolicyHandlerRef *handler,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp) = 0;

  // 实例写入后更新关联提示，新建时原实例信息可以为空。
  virtual int handle_bi_update(const DoutPrefixProvider *dpp, 
                               RGWBucketInfo& bucket_info,
                               RGWBucketInfo *orig_bucket_info,
                               optional_yield y) = 0;
  // 根据被删实例的策略撤销它贡献的提示，返回清理结果。
  virtual int handle_bi_removal(const DoutPrefixProvider *dpp, 
                                const RGWBucketInfo& bucket_info,
                                optional_yield y) = 0;

  // 分别向非空输出集合追加候选源桶和目标桶，实际管道仍需策略确认。
  virtual int get_bucket_sync_hints(const DoutPrefixProvider *dpp,
                                    const rgw_bucket& bucket,
                                    std::set<rgw_bucket> *sources,
                                    std::set<rgw_bucket> *dests,
                                    optional_yield y) = 0;
};


