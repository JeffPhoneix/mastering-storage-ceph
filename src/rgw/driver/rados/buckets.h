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

#include <cstdint>
#include <string>
#include <boost/intrusive_ptr.hpp>
#include "include/rados/librados_fwd.hpp"
#include "common/ceph_time.h"
#include "rgw_sal_fwd.h"

class DoutPrefixProvider;
class optional_yield;
struct rgw_bucket;
struct rgw_raw_obj;
struct RGWBucketEnt;
struct RGWStorageStats;

// 由调用方按用户或账户选定目录对象，目录键是桶名，桶内对象名由另一套索引维护。
/// Interface for bucket owners (users or accounts) to manage
/// their list of buckets and storage stats with cls_user.
namespace rgwrados::buckets {

// 关联桶实例，创建时间为零时使用本次登记时间。
/// Add the given bucket to the list.
int add(const DoutPrefixProvider* dpp,
        optional_yield y,
        librados::Rados& rados,
        const rgw_raw_obj& obj,
        const rgw_bucket& bucket,
        ceph::real_time creation_time);

// 按桶名解除目录关联，缺少该条目也算成功。
/// Remove the given bucket from the list.
int remove(const DoutPrefixProvider* dpp,
           optional_yield y,
           librados::Rados& rados,
           const rgw_raw_obj& obj,
           const rgw_bucket& bucket);

// 从起始键之后列到非空结束键之前，成功时用空续列标记表示已到末尾。
/// Return a paginated list of buckets.
int list(const DoutPrefixProvider* dpp,
         optional_yield y,
         librados::Rados& rados,
         const rgw_raw_obj& obj,
         const std::string& tenant,
         const std::string& marker,
         const std::string& end_marker,
         uint64_t max,
         rgw::sal::BucketList& buckets);

// 仅刷新已有桶的用量，解除关联后到达的统计不会重新挂桶。
/// Update usage stats for the given bucket.
int write_stats(const DoutPrefixProvider* dpp,
                optional_yield y,
                librados::Rados& rados,
                const rgw_raw_obj& obj,
                const RGWBucketEnt& bucket);

// 从目录头取汇总值，两个时间输出可各自传空。
/// Read the total usage stats of all buckets.
int read_stats(const DoutPrefixProvider* dpp,
               optional_yield y,
               librados::Rados& rados,
               const rgw_raw_obj& obj,
               RGWStorageStats& stats,
               ceph::real_time* last_synced,
               ceph::real_time* last_updated);

// 返回值表示读请求能否提交，统计值由回调接收。
/// Read the total usage stats of all buckets asynchronously.
int read_stats_async(const DoutPrefixProvider* dpp,
                     librados::Rados& rados,
                     const rgw_raw_obj& obj,
                     boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb);

// 分页调用对象类重算目录头，调用方只取得执行状态。
/// Recalculate the sum of bucket usage.
int reset_stats(const DoutPrefixProvider* dpp,
                optional_yield y,
                librados::Rados& rados,
                const rgw_raw_obj& obj);

// 标记一轮用量同步结束，桶条目的统计需事先另行写入。
/// Update the last_synced timestamp.
int complete_flush_stats(const DoutPrefixProvider* dpp,
                         optional_yield y,
                         librados::Rados& rados,
                         const rgw_raw_obj& obj);

} // namespace rgwrados::buckets
