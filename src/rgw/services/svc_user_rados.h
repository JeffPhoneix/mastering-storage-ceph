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

#include "svc_user.h"

#include "driver/rados/rgw_bucket.h" // FIXME: subclass dependency

class RGWSI_MDLog;
class RGWSI_Zone;
class RGWSI_SysObj;
class RGWSI_SysObj_Cache;
class RGWSI_SyncModules;

struct rgw_cache_entry_info;

class RGWGetUserHeader_CB;

template <class T>
class RGWChainedCacheImpl;

// 用系统对象保存用户主记录和反向索引，用账户及组目录维护成员关系。
class RGWSI_User_RADOS : public RGWSI_User
{
  friend class PutOperation;

  // 保存一次通过索引解析到的用户结果，供同一索引键再次查询。
  struct user_info_cache_entry {
    // 从用户主记录解码出的用户资料。
    RGWUserInfo info;
    // 主记录读取时的版本，用于后续条件修改。
    RGWObjVersionTracker objv_tracker;
    // 主记录携带的扩展属性，命中时可直接交给调用方。
    std::map<std::string, bufferlist> attrs;
    // 保存反向索引对象的修改时间，主记录读取没有请求时间。
    real_time mtime;
  };

  // 将通用派生缓存限定为完整的用户查询结果。
  using RGWChainedCacheImpl_user_info_cache_entry = RGWChainedCacheImpl<user_info_cache_entry>;
  // 服务独占按索引池和索引键组织的缓存，失效依赖来自用户主记录。
  std::unique_ptr<RGWChainedCacheImpl_user_info_cache_entry> uinfo_cache;

  // 取得用户普通桶目录所在的系统对象地址。
  rgw_raw_obj get_buckets_obj(const rgw_user& user_id) const override;

  // 取得与普通桶目录分开存储的向量桶目录地址。
  rgw_raw_obj get_vector_buckets_obj(const rgw_user& user_id) const override;

  // 由索引键解析用户标识，再以该标识读取用户资料。
  int get_user_info_from_index(const std::string& key,
                               const rgw_pool& pool,
                               RGWUserInfo *info,
                               RGWObjVersionTracker * const objv_tracker,
                               std::map<std::string, bufferlist>* pattrs,
                               real_time * const pmtime,
                               optional_yield y,
                               const DoutPrefixProvider *dpp);

  // 按可选版本删除主记录，实际删除成功才请求记录元数据日志。
  int remove_uid_index(const RGWUserInfo& user_info, RGWObjVersionTracker *objv_tracker,
                       optional_yield y, const DoutPrefixProvider *dpp);

  // 根据访问密钥标识删除对应的反向映射。
  int remove_key_index(const DoutPrefixProvider *dpp, const RGWAccessKey& access_key, optional_yield y);
  // 将邮箱转成小写后删除映射，空邮箱无需访问存储。
  int remove_email_index(const DoutPrefixProvider *dpp, const std::string& email, optional_yield y);
  // 在独立的 Swift 索引池按用户名删除映射。
  int remove_swift_name_index(const DoutPrefixProvider *dpp, const std::string& swift_name, optional_yield y);

  // 创建用户查询缓存并接入可用的系统对象缓存。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;
public:
  // 借用驱动连接直接访问账户和组的成员目录。
  librados::Rados* rados{nullptr};

  // 汇集一次用户写入各阶段共用的服务引用。
  struct Svc {
    // 回指当前用户服务供写入操作复用查询和删除接口。
    RGWSI_User_RADOS *user{nullptr};
    // 从当前区域取得各类用户索引的存储池。
    RGWSI_Zone *zone{nullptr};
    // 接收用户主记录变更的完成日志。
    RGWSI_MDLog *mdlog{nullptr};
    // 通过系统对象门面统一访问用户主记录和各反向映射。
    RGWSI_SysObj *sysobj{nullptr};
    // 可选的源对象缓存，负责通知用户查询结果失效。
    RGWSI_SysObj_Cache *cache{nullptr};
  } svc;

  // 构造时仅绑定进程上下文，依赖随后注入。
  RGWSI_User_RADOS(CephContext *cct);
  // 随服务释放用户派生缓存并解除其注册。
  ~RGWSI_User_RADOS();

  // 由服务装配方传入本区域共享的连接和依赖。
  void init(librados::Rados* rados_,
            RGWSI_Zone *_zone_svc,
            RGWSI_MDLog *mdlog_svc,
            RGWSI_SysObj *_sysobj_svc,
            RGWSI_SysObj_Cache *_cache_svc);

  // 从池游标创建用户元数据枚举器，成功后交出所有权。
  int create_lister(const DoutPrefixProvider* dpp,
                    const std::string& marker,
                    std::unique_ptr<RGWMetadataLister>& lister) override;

  // 按用户标识读取主记录，可同时取得其版本、时间、缓存定位和属性。
  int read_user_info(const rgw_user& user,
                     RGWUserInfo *info,
                     RGWObjVersionTracker * const objv_tracker,
                     real_time * const pmtime,
                     rgw_cache_entry_info * const cache_info,
                     std::map<std::string, bufferlist> * const pattrs,
                     optional_yield y,
                     const DoutPrefixProvider *dpp) override;

  // 先写主记录再维护各索引，旧资料用于判断增删范围。
  int store_user_info(const RGWUserInfo& info,
                      RGWUserInfo *old_info,
                      RGWObjVersionTracker *objv_tracker,
                      const real_time& mtime,
                      bool exclusive,
                      std::map<std::string, bufferlist> *attrs,
                      optional_yield y,
                      const DoutPrefixProvider *dpp) override;

  // 先清除关联索引，最后尝试按所给版本删除主记录。
  int remove_user_info(const RGWUserInfo& info,
                       RGWObjVersionTracker *objv_tracker,
                       optional_yield y,
                       const DoutPrefixProvider *dpp) override;

  // 邮箱查询忽略大小写，返回的修改时间取自邮箱映射。
  int get_user_info_by_email(const std::string& email, RGWUserInfo *info,
                             RGWObjVersionTracker *objv_tracker,
                             std::map<std::string, bufferlist>* pattrs,
                             real_time *pmtime,
                             optional_yield y,
                             const DoutPrefixProvider *dpp) override;
  // 按 Swift 名称查找映射指向的用户资料。
  int get_user_info_by_swift(const std::string& swift_name,
                             RGWUserInfo *info,        /* out */
                             RGWObjVersionTracker * const objv_tracker,
                             std::map<std::string, bufferlist>* pattrs,
                             real_time * const pmtime,
                             optional_yield y,
                             const DoutPrefixProvider *dpp) override;
  // 按访问密钥标识取得用户资料，供认证层继续校验。
  int get_user_info_by_access_key(const std::string& access_key,
                                  RGWUserInfo *info,
                                  RGWObjVersionTracker* objv_tracker,
                                  std::map<std::string, bufferlist>* pattrs,
                                  real_time *pmtime,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp) override;

  // 仅读邮箱映射中的标识，允许调用方自行区分账户与用户。
  int read_email_index(const DoutPrefixProvider* dpp, optional_yield y,
                       std::string_view email, RGWUID& uid) override;
};
