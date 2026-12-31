// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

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

#include <memory>
#include <set>
#include <string>
#include "include/rados/librados_fwd.hpp"
#include "common/ceph_time.h"
#include "rgw_pubsub.h"

class DoutPrefixProvider;
class optional_yield;
class RGWMetadataHandler;
class RGWObjVersionTracker;
class RGWSI_MDLog;
class RGWSI_SysObj;
class RGWSI_SysObj_Cache;
class RGWZoneParams;

template <typename T> class RGWChainedCacheImpl;

// Rados interface for v2 topic metadata
namespace rgwrados::topic {

// 链式缓存保存一次主题读取的完整快照，依赖底层系统对象缓存失效。
struct cache_entry {
  // 已解码的投递配置和主题属性。
  rgw_pubsub_topic info;
  // 与该快照对应的对象版本，可交给后续条件更新或删除。
  RGWObjVersionTracker objv;
  // 主题主对象的修改时间，独立于缓存的过期时间。
  ceph::real_time mtime;
};

// 按包含租户或账户的元数据键读取主题，按需返回修改时间和版本。
/// Read topic info by metadata key.
int read(const DoutPrefixProvider* dpp, optional_yield y,
         RGWSI_SysObj& sysobj, RGWSI_SysObj_Cache* cache_svc,
         const RGWZoneParams& zone, const std::string& topic_key,
         rgw_pubsub_topic& info, RGWChainedCacheImpl<cache_entry>& cache,
         ceph::real_time* pmtime = nullptr,
         RGWObjVersionTracker* pobjv = nullptr);

// 写入主题主对象并尝试登记账户列表，独占模式用于保护已有配置。
/// Write or overwrite topic info.
int write(const DoutPrefixProvider* dpp, optional_yield y,
          RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
          librados::Rados& rados, const RGWZoneParams& zone,
          const rgw_pubsub_topic& info, RGWObjVersionTracker& objv,
          ceph::real_time mtime, bool exclusive);

// 按所属范围和名称删除主题，再尽力清理关联桶表和账户列表项。
/// Remove a topic by metadata key.
int remove(const DoutPrefixProvider* dpp, optional_yield y,
           RGWSI_SysObj& sysobj, RGWSI_MDLog* mdlog,
           librados::Rados& rados, const RGWZoneParams& zone,
           const std::string& tenant, const std::string& name,
           RGWObjVersionTracker& objv);


// 在主题反向映射中登记桶键，不写桶自身的通知属性。
/// Add a bucket key to the topic's list of buckets.
int link_bucket(const DoutPrefixProvider* dpp, optional_yield y,
                librados::Rados& rados, const RGWZoneParams& zone,
                const std::string& topic_key,
                const std::string& bucket_key);

// 仅从该主题的反向映射移除指定桶键。
/// Remove a bucket key from the topic's list of buckets.
int unlink_bucket(const DoutPrefixProvider* dpp, optional_yield y,
                  librados::Rados& rados, const RGWZoneParams& zone,
                  const std::string& topic_key,
                  const std::string& bucket_key);

// 从标记之后取一页桶键并合入集合，映射对象缺失时直接成功且不改输出。
/// List the bucket keys associated with a given topic.
int list_buckets(const DoutPrefixProvider* dpp, optional_yield y,
                 librados::Rados& rados, const RGWZoneParams& zone,
                 const std::string& topic_key,
                 const std::string& marker, int max_items,
                 std::set<std::string>& bucket_keys,
                 std::string& next_marker);


// 为元数据服务创建共用主题缓存的处理器，依赖对象须在使用期间有效。
/// Topic metadata handler factory.
auto create_metadata_handler(RGWSI_SysObj& sysobj,
                             RGWSI_SysObj_Cache* cache_svc,
                             RGWSI_MDLog& mdlog, librados::Rados& rados,
                             const RGWZoneParams& zone,
                             RGWChainedCacheImpl<cache_entry>& cache)
    -> std::unique_ptr<RGWMetadataHandler>;

} // rgwrados::topic
