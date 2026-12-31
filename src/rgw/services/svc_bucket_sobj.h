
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

#include "svc_bucket.h"
#include "svc_bucket_sync.h"

class RGWSI_Zone;
class RGWSI_SysObj;
class RGWSI_SysObj_Cache;
class RGWSI_MDLog;
class RGWSI_SyncModules;

struct rgw_cache_entry_info;

template <class T>
class RGWChainedCacheImpl;

// 用系统对象持久化桶入口和实例，并缓存解码后的桶配置。
class RGWSI_Bucket_SObj : public RGWSI_Bucket
{
  // 返回实例对象共用的名称前缀。
  const std::string& instance_oid_prefix() const;
  // 将对外的租户分隔符转换为池内对象名格式。
  std::string instance_meta_key_to_oid(const std::string& metadata_key) const;
  // 入口池按桶类型选择，允许派生服务分隔同名入口。
  virtual const rgw_pool& get_entrypoint_pool() const;
  // 各类桶实例按实例号区分，共用实例池。
  const rgw_pool& get_instance_pool() const;
  // 由具体桶服务决定是否记录本次元数据变更。
  virtual int complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv);

  // 把一次实例读取的配置、时间和属性作为一个缓存单元。
  struct bucket_info_cache_entry {
    // 桶信息携带索引布局及实例对象的读取版本。
    RGWBucketInfo info;
    // 保存与该配置一起读出的修改时间。
    real_time mtime;
    // 保留属性副本，供后续命中时按需返回。
    std::map<std::string, bufferlist> attrs;
  };

  // 将解析后的桶配置绑定到系统对象缓存的失效机制。
  using RGWChainedCacheImpl_bucket_info_cache_entry = RGWChainedCacheImpl<bucket_info_cache_entry>;
  // 服务独占这张缓存表，入口查询与实例查询使用不同键前缀。
  std::unique_ptr<RGWChainedCacheImpl_bucket_info_cache_entry> binfo_cache;

  // 启动时创建并注册桶信息缓存。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;

  // 绕过已解码的桶信息缓存，从系统对象层读取实例。
  int do_read_bucket_instance_info(const std::string& key,
                                   RGWBucketInfo *info,
                                   real_time *pmtime,
                                   std::map<std::string, bufferlist> *pattrs,
                                   rgw_cache_entry_info *cache_info,
                                   boost::optional<obj_version> refresh_version,
                                   optional_yield y,
                                   const DoutPrefixProvider *dpp);

  // 已知桶布局时直接向索引服务请求统计。
  int read_bucket_stats(const RGWBucketInfo& bucket_info,
                        RGWBucketEnt *ent,
                        optional_yield y,
                        const DoutPrefixProvider *dpp);

public:
  // 保存服务框架注入的非拥有型依赖。
  struct Svc {
    // 指回当前桶服务实例。
    RGWSI_Bucket_SObj *bucket{nullptr};
    // 提供目录统计和覆盖前的同步开关处理。
    RGWSI_BucketIndex *bi{nullptr};
    // 从本区配置解析入口池和实例池。
    RGWSI_Zone *zone{nullptr};
    // 执行元数据对象的读写和池枚举。
    RGWSI_SysObj *sysobj{nullptr};
    // 提供底层缓存依赖，使派生的桶信息可随源对象失效。
    RGWSI_SysObj_Cache *cache{nullptr};
    // 接收普通桶元数据变更的完成记录。
    RGWSI_MDLog *mdlog{nullptr};
    // 保留初始化时传入的同步模块服务。
    RGWSI_SyncModules *sync_modules{nullptr};
    // 实例变更后维护桶同步关系提示。
    RGWSI_Bucket_Sync *bucket_sync{nullptr};
  } svc;

  // 构造时只建立桶服务基类，缓存延迟到启动时创建。
  RGWSI_Bucket_SObj(CephContext *cct);
  // 析构时由成员释放本服务拥有的缓存。
  ~RGWSI_Bucket_SObj() override;

  // 将实例列举返回的物理对象名还原成元数据键。
  std::string instance_oid_to_meta_key(const std::string& oid) const;
  // 在启动前接入区域、系统对象、索引和同步服务。
  void init(RGWSI_Zone *_zone_svc,
            RGWSI_SysObj *_sysobj_svc,
	    RGWSI_SysObj_Cache *_cache_svc,
            RGWSI_BucketIndex *_bi,
            RGWSI_MDLog *mdlog_svc,
	    RGWSI_SyncModules *_sync_modules_svc,
	    RGWSI_Bucket_Sync *_bucket_sync_svc);

  // 枚举入口时过滤点号开头的内部对象。
  int create_entrypoint_lister(const DoutPrefixProvider* dpp,
                               const std::string& marker,
                               std::unique_ptr<RGWMetadataLister>& lister) override;

  // 限定实例前缀枚举，再将对象名转成外部键。
  int create_instance_lister(const DoutPrefixProvider* dpp,
                             const std::string& marker,
                             std::unique_ptr<RGWMetadataLister>& lister) override;

  // 从入口池解码映射，也支持内嵌桶信息的旧格式。
  int read_bucket_entrypoint_info(const std::string& key,
                                  RGWBucketEntryPoint *entry_point,
                                  RGWObjVersionTracker *objv_tracker,
                                  real_time *pmtime,
                                  std::map<std::string, bufferlist> *pattrs,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp,
                                  rgw_cache_entry_info *cache_info = nullptr,
                                  boost::optional<obj_version> refresh_version = boost::none) override;

  // 保存入口并按桶类型决定是否记录元数据日志。
  int store_bucket_entrypoint_info(const std::string& key,
                                   RGWBucketEntryPoint& info,
                                   bool exclusive,
                                   real_time mtime,
                                   const std::map<std::string, bufferlist> *pattrs,
                                   RGWObjVersionTracker *objv_tracker,
                                   optional_yield y,
                                   const DoutPrefixProvider *dpp) override;

  // 删除入口成功后才调用日志完成接口。
  int remove_bucket_entrypoint_info(const std::string& key,
                                    RGWObjVersionTracker *objv_tracker,
                                    optional_yield y,
                                    const DoutPrefixProvider *dpp) override;

  // 优先按实例键查询缓存，可要求重读指定版本。
  int read_bucket_instance_info(const std::string& key,
                                RGWBucketInfo *info,
                                real_time *pmtime,
                                std::map<std::string, bufferlist> *pattrs,
                                optional_yield y,
                                const DoutPrefixProvider *dpp,
                                rgw_cache_entry_info *cache_info = nullptr,
                                boost::optional<obj_version> refresh_version = boost::none) override;

  // 通过入口读到的实例配置同时依赖入口与实例对象。
  int read_bucket_info(const rgw_bucket& bucket,
                       RGWBucketInfo *info,
                       real_time *pmtime,
                       std::map<std::string, bufferlist> *pattrs,
                       boost::optional<obj_version> refresh_version,
                       optional_yield y,
                       const DoutPrefixProvider *dpp) override;

  // 覆盖前处理旧配置，写成功后再维护元数据日志和同步提示。
  int store_bucket_instance_info(const std::string& key,
                                 RGWBucketInfo& info,
                                 std::optional<RGWBucketInfo *> orig_info, /* nullopt: orig_info was not fetched,
                                                                              nullptr: orig_info was not found (new bucket instance */
                                 bool exclusive,
                                 real_time mtime,
                                 const std::map<std::string, bufferlist> *pattrs,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp) override;

  // 删除实例时允许对象已不存在，普通桶仍尝试清理同步提示。
  int remove_bucket_instance_info(const std::string& key,
                                  const RGWBucketInfo& bucket_info,
                                  RGWObjVersionTracker *objv_tracker,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp) override;

  // 按桶标识解析实例并填充修改时间与用量。
  int read_bucket_stats(const rgw_bucket& bucket,
                        RGWBucketEnt *ent,
                        optional_yield y,
                        const DoutPrefixProvider *dpp) override;

  // 顺序填充各桶统计，首个失败会中止后续读取。
  int read_buckets_stats(std::vector<RGWBucketEnt>& buckets,
                         optional_yield y,
                         const DoutPrefixProvider *dpp) override;
};

// 向量桶复用实例存储，单独选择入口池并跳过跨区元数据日志。
class RGWSI_VectorBucket_SObj : public RGWSI_Bucket_SObj
{
  // 使用向量桶专用池隔离同名入口。
  const rgw_pool& get_entrypoint_pool() const override;
  // 本地变更直接完成，不提交元数据日志。
  int complete_entry(const DoutPrefixProvider* dpp, optional_yield y,
                     const std::string& section, const std::string& key,
                     const RGWObjVersionTracker* objv) override;
public:
  // 沿用普通桶的系统对象服务初始化流程。
  RGWSI_VectorBucket_SObj(CephContext *cct) : RGWSI_Bucket_SObj(cct) {}
  // 缓存生命周期交由基类管理。
  ~RGWSI_VectorBucket_SObj() override = default;
};

