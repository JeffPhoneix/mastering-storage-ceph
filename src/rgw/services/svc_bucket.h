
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

#include <memory>
#include "driver/rados/rgw_service.h"

class RGWMetadataLister;

// 分开管理按桶名找到的入口和按实例号保存的桶配置。
class RGWSI_Bucket : public RGWServiceInstance
{
public:
  // 桶服务与其他 RGW 服务共用进程配置上下文。
  RGWSI_Bucket(CephContext *cct) : RGWServiceInstance(cct) {}
  // 允许通过服务基类释放具体后端。
  virtual ~RGWSI_Bucket() {}

  // 为同名桶的不同实例生成共同的入口键。
  static std::string get_entrypoint_meta_key(const rgw_bucket& bucket);
  // 生成保留实例号的桶实例元数据键。
  static std::string get_bi_meta_key(const rgw_bucket& bucket);

  // 从给定游标开始枚举桶入口，成功后移交列举器。
  virtual int create_entrypoint_lister(const DoutPrefixProvider* dpp,
                                       const std::string& marker,
                                       std::unique_ptr<RGWMetadataLister>& lister) = 0;
  // 枚举桶实例元数据键，结果与桶内对象列表无关。
  virtual int create_instance_lister(const DoutPrefixProvider* dpp,
                                     const std::string& marker,
                                     std::unique_ptr<RGWMetadataLister>& lister) = 0;

  // 读取入口及其版本，可同时请求修改时间、属性和缓存依赖。
  virtual int read_bucket_entrypoint_info(const std::string& key,
                                          RGWBucketEntryPoint *entry_point,
                                          RGWObjVersionTracker *objv_tracker,
                                          real_time *pmtime,
                                          std::map<std::string, bufferlist> *pattrs,
                                          optional_yield y,
                                          const DoutPrefixProvider *dpp,
                                          rgw_cache_entry_info *cache_info = nullptr,
                                          boost::optional<obj_version> refresh_version = boost::none) = 0;

  // 写入桶名到实例的映射，排他模式禁止覆盖已有入口。
  virtual int store_bucket_entrypoint_info(const std::string& key,
                                   RGWBucketEntryPoint& info,
                                   bool exclusive,
                                   real_time mtime,
                                   const std::map<std::string, bufferlist> *pattrs,
                                   RGWObjVersionTracker *objv_tracker,
                                   optional_yield y,
                                   const DoutPrefixProvider *dpp) = 0;

  // 按版本条件删除入口，实例对象另行管理。
  virtual int remove_bucket_entrypoint_info(const std::string& key,
                                    RGWObjVersionTracker *objv_tracker,
                                    optional_yield y,
                                    const DoutPrefixProvider *dpp) = 0;

  // 按完整实例键读取配置，刷新参数用于绕过指定版本的缓存。
  virtual int read_bucket_instance_info(const std::string& key,
                                RGWBucketInfo *info,
                                real_time *pmtime,
                                std::map<std::string, bufferlist> *pattrs,
                                optional_yield y,
                                const DoutPrefixProvider *dpp,
                                rgw_cache_entry_info *cache_info = nullptr,
                                boost::optional<obj_version> refresh_version = boost::none) = 0;

  // 有实例号时直接读实例，否则由入口解析当前实例。
  virtual int read_bucket_info(const rgw_bucket& bucket,
                       RGWBucketInfo *info,
                       real_time *pmtime,
                       std::map<std::string, bufferlist> *pattrs,
                       boost::optional<obj_version> refresh_version,
                       optional_yield y,
                       const DoutPrefixProvider *dpp) = 0;

  // 写入实例配置，区分未查询旧值、已确认不存在和已有旧值。
  virtual int store_bucket_instance_info(const std::string& key,
                                 RGWBucketInfo& info,
                                 std::optional<RGWBucketInfo *> orig_info, /* nullopt: orig_info was not fetched,
                                                                              nullptr: orig_info was not found (new bucket instance */
                                 bool exclusive,
                                 real_time mtime,
                                 const std::map<std::string, bufferlist> *pattrs,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp) = 0;

  // 删除指定实例元数据，并向后端提供同步清理所需的桶信息。
  virtual int remove_bucket_instance_info(const std::string& key,
				  const RGWBucketInfo& bucket_info,
                                  RGWObjVersionTracker *objv_tracker,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp) = 0;

  // 先确定桶布局，再读取该桶的索引统计。
  virtual int read_bucket_stats(const rgw_bucket& bucket,
                        RGWBucketEnt *ent,
                        optional_yield y,
                        const DoutPrefixProvider *dpp) = 0;

  // 将统计原位填入桶列表，调用者需区分错误码和成功处理的数量。
  virtual int read_buckets_stats(std::vector<RGWBucketEnt>& buckets,
                                 optional_yield y,
                                 const DoutPrefixProvider *dpp) = 0;
};

