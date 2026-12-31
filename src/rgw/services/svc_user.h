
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
#include "rgw_sal_fwd.h"

class RGWMetadataLister;
struct RGWUID;

// 为用户控制层提供主记录和二级索引访问，认证引擎再用查到的用户资料核验请求。
class RGWSI_User : public RGWServiceInstance
{
public:
  // 建立共享服务上下文，单次查询的用户标识由调用方传入。
  RGWSI_User(CephContext *cct);
  // 支持通过接口指针销毁具体后端。
  virtual ~RGWSI_User();

  // 主记录以用户标识的完整字符串为键，保留租户等限定信息。
  static std::string get_meta_key(const rgw_user& user) {
    return user.to_str();
  }

  // 枚举或同步取得的元数据键按相同的用户标识格式解析。
  static rgw_user user_from_meta_key(const std::string& key) {
    return rgw_user(key);
  }

  /* base svc_user interfaces */

  // 定位用户的普通桶目录对象，后续列桶从这里读取归属关系。
  virtual rgw_raw_obj get_buckets_obj(const rgw_user& user_id) const = 0;

  // 向量桶目录使用独立的对象名后缀，与普通桶目录分开维护。
  virtual rgw_raw_obj get_vector_buckets_obj(const rgw_user& user_id) const = 0;

  // 从给定游标初始化用户元数据枚举器，成功后由调用方独占该枚举器。
  virtual int create_lister(const DoutPrefixProvider* dpp,
                            const std::string& marker,
                            std::unique_ptr<RGWMetadataLister>& lister) = 0;

  // 按用户标识读取主记录，RADOS 后端对匿名用户直接返回不存在。
  virtual int read_user_info(const rgw_user& user,
                             RGWUserInfo *info,
                             // 按需取回版本、修改时间、缓存依赖和扩展属性，供条件更新或关联缓存使用。
                             RGWObjVersionTracker * const objv_tracker,
                             real_time * const pmtime,
                             rgw_cache_entry_info * const cache_info,
                             std::map<std::string, bufferlist> * const pattrs,
                             optional_yield y,
                             const DoutPrefixProvider *dpp) = 0;

  // 先检查索引冲突，再写用户主记录并更新关联索引，后续失败时主记录可能已经改变。
  virtual int store_user_info(const RGWUserInfo& info,
                              // 旧资料用于识别改名、密钥变更和待清理的旧索引，新增用户时可为空。
                              RGWUserInfo *old_info,
                              RGWObjVersionTracker *objv_tracker,
                              const real_time& mtime,
                              // 独占写要求目标不存在，避免创建请求覆盖已有记录。
                              bool exclusive,
                              std::map<std::string, bufferlist> *attrs,
                              optional_yield y,
                              const DoutPrefixProvider *dpp) = 0;

  // 依据用户资料逐项移除有效密钥和邮箱等索引，再删除主记录，中途失败可能只完成部分清理。
  virtual int remove_user_info(const RGWUserInfo& info,
                               RGWObjVersionTracker *objv_tracker,
                               optional_yield y,
                               const DoutPrefixProvider *dpp) = 0;

  // RADOS 后端以小写邮箱查缓存，未命中时读邮箱索引，若指向账户则返回用户不存在。
  virtual int get_user_info_by_email(const std::string& email, RGWUserInfo *info,
                             RGWObjVersionTracker *objv_tracker,
                             std::map<std::string, bufferlist>* pattrs,
                             real_time *pmtime,
                             optional_yield y,
                             const DoutPrefixProvider *dpp) = 0;
  // 以 Swift 用户名查所属用户，返回的是用户主记录及按需读取的属性。
  virtual int get_user_info_by_swift(const std::string& swift_name,
                             RGWUserInfo *info,        /* out */
                             RGWObjVersionTracker * const objv_tracker,
                             std::map<std::string, bufferlist>* pattrs,
                             real_time * const pmtime,
                             optional_yield y,
                             const DoutPrefixProvider *dpp) = 0;
  // 按访问密钥 ID 找到用户，S3 本地认证仍需在主记录中匹配密钥并按请求类型验签。
  // 按索引查询时版本及属性来自用户主记录，修改时间取自索引对象。
  virtual int get_user_info_by_access_key(const std::string& access_key,
                                  RGWUserInfo *info,
                                  RGWObjVersionTracker* objv_tracker,
                                  std::map<std::string, bufferlist>* pattrs,
                                  real_time *pmtime,
                                  optional_yield y,
                                  const DoutPrefixProvider *dpp) = 0;
  // 只读取邮箱到用户标识的映射，调用方无需为此加载用户资料。
  virtual int read_email_index(const DoutPrefixProvider* dpp, optional_yield y,
                               std::string_view email, RGWUID& uid) = 0;
};

