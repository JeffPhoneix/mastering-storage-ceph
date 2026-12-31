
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

#include "driver/rados/rgw_service.h"

#include "svc_bucket_sync.h"

// 区域服务提供本地区域标识和父策略。
class RGWSI_Zone;
// 系统对象缓存负责通知关联的策略缓存失效。
class RGWSI_SysObj_Cache;
// 桶元数据服务用于把桶名解析为实例。
class RGWSI_Bucket_SObj;

// 链式缓存把派生结果关联到读取过的底层缓存项。
template <class T>
class RGWChainedCacheImpl;

// 索引管理器维护候选关系的两个方向。
class RGWSI_Bucket_Sync_SObj_HintIndexManager;

// 同步实体将区域和桶组合成管道端点。
struct rgw_sync_bucket_entity;

// 通过系统对象保存关系提示，并从实例元数据派生桶策略。
class RGWSI_Bucket_Sync_SObj : public RGWSI_Bucket_Sync
{
  // 每个缓存键对应特定区域视角下的一个桶实例。
  struct bucket_sync_policy_cache_entry {
    // 共享处理器供缓存命中和递归解析复用。
    std::shared_ptr<RGWBucketSyncPolicyHandler> handler;
  };

  // 本服务独占缓存容器，缓存项跟随底层实例数据失效。
  std::unique_ptr<RGWChainedCacheImpl<bucket_sync_policy_cache_entry> > sync_policy_cache;

  // 由服务持有，负责构造提示对象名及更新反向关系。
  std::unique_ptr<RGWSI_Bucket_Sync_SObj_HintIndexManager> hint_index_mgr;

  // 启动时将策略缓存接入系统对象缓存。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;

  // 单次递归查询用区域与桶的组合识别已构造的处理器。
  struct optional_zone_bucket {
    // 保留未指定区域这一状态，参与临时表比较。
    std::optional<rgw_zone_id> zone;
    // 桶可缺省，实例标识也参与桶键排序。
    std::optional<rgw_bucket> bucket;

    // 复制可选值，避免临时表键依赖调用参数的寿命。
    optional_zone_bucket(const std::optional<rgw_zone_id>& _zone,
                         const std::optional<rgw_bucket>& _bucket) : zone(_zone), bucket(_bucket) {}

    // 先按区域再按桶排序，供有序映射查重。
    bool operator<(const optional_zone_bucket& ozb) const {
      // 较小的区域键先于对方，不必比较桶。
      if (zone < ozb.zone) {
        return true;
      }
      // 较大时立即返回，防止桶顺序覆盖区域顺序。
      if (zone > ozb.zone) {
        return false;
      }
      // 区域相同时才按可选桶区分端点。
      return bucket < ozb.bucket;
    }
  };

  // 把可读桶实例与允许的区域配对，合并到候选集合。
  void get_hint_entities(const std::set<rgw_zone_id>& zone_names,
                         const std::set<rgw_bucket>& buckets,
                         std::set<rgw_sync_bucket_entity> *hint_entities,
                         optional_yield y, const DoutPrefixProvider *);
  // 查询对端策略并转换方向，补齐当前桶的管道集合。
  int resolve_policy_hints(rgw_sync_bucket_entity& self_entity,
                           RGWBucketSyncPolicyHandlerRef& handler,
                           RGWBucketSyncPolicyHandlerRef& zone_policy_handler,
                           std::map<optional_zone_bucket, RGWBucketSyncPolicyHandlerRef>& temp_map,
                           optional_yield y,
                           const DoutPrefixProvider *dpp);
  // 在一次遍历内共享临时表，处理相互引用的策略。
  int do_get_policy_handler(std::optional<rgw_zone_id> zone,
                            std::optional<rgw_bucket> _bucket,
                            std::map<optional_zone_bucket, RGWBucketSyncPolicyHandlerRef>& temp_map,
                            RGWBucketSyncPolicyHandlerRef *handler,
                            optional_yield y,
                            const DoutPrefixProvider *dpp);
public:
  // 以下服务由外部装配，本对象只借用指针。
  struct Svc {
    // 获取区域策略以及默认区域标识。
    RGWSI_Zone *zone{nullptr};
    // 读写日志池内的关系提示对象。
    RGWSI_SysObj *sysobj{nullptr};
    // 提供派生缓存所依赖的底层缓存项。
    RGWSI_SysObj_Cache *cache{nullptr};
    // 读取入口、实例详情和构造策略所需的属性。
    RGWSI_Bucket_SObj *bucket_sobj{nullptr};
  } svc;

  // 构造时仅初始化服务基类。
  RGWSI_Bucket_Sync_SObj(CephContext *cct);
  // 随服务释放缓存容器和索引管理器。
  ~RGWSI_Bucket_Sync_SObj();

  // 注入各项依赖后即可创建索引管理器。
  void init(RGWSI_Zone *_zone_svc,
            RGWSI_SysObj *_sysobj_svc,
            RGWSI_SysObj_Cache *_cache_svc,
            RGWSI_Bucket_SObj *_bucket_sobj_svc);


  // 每次顶层查询独立维护递归过程中访问过的端点。
  int get_policy_handler(std::optional<rgw_zone_id> zone,
                         std::optional<rgw_bucket> bucket,
                         RGWBucketSyncPolicyHandlerRef *handler,
                         optional_yield y,
                         const DoutPrefixProvider *dpp);

  // 比较新旧策略并向关联桶传播当前实例的提示版本。
  int handle_bi_update(const DoutPrefixProvider *dpp, 
                       RGWBucketInfo& bucket_info,
                       RGWBucketInfo *orig_bucket_info,
                       optional_yield y) override;
  // 用旧策略列出的关系移除本实例贡献的提示。
  int handle_bi_removal(const DoutPrefixProvider *dpp, 
                        const RGWBucketInfo& bucket_info,
                        optional_yield y) override;

  // 按需读取两个方向，合并实例级和未指定实例的候选桶。
  int get_bucket_sync_hints(const DoutPrefixProvider *dpp,
                            const rgw_bucket& bucket,
                            std::set<rgw_bucket> *sources,
                            std::set<rgw_bucket> *dests,
                            optional_yield y) override;
};

