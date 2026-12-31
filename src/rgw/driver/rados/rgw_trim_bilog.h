// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * Author: Casey Bodley <cbodley@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <memory>
#include <string_view>

#include "include/common_fwd.h"
#include "include/encoding.h"
#include "common/async/yield_context.h"
#include "common/ceph_time.h"
#include "common/dout.h"
#include "rgw_common.h"

class RGWCoroutine;
class RGWHTTPManager;

namespace rgw {

namespace sal {
  class RadosStore;
}

/// Interface to inform the trim process about which buckets are most active
// 数据日志路径通过观察者报告桶活动，具体选桶由管理器负责。
struct BucketChangeObserver {
  virtual ~BucketChangeObserver() = default;

  // 参数是桶实例元数据键，回调如需长期保存必须复制。
  virtual void on_bucket_changed(const std::string_view& bucket_instance) = 0;
};

/// Configuration for BucketTrimManager
// 管理器在构造时复制整套配置，轮询和单轮任务借用这份副本。
struct BucketTrimConfig {
  /// time interval in seconds between bucket trim attempts
  // 同一秒数用于轮询等待和分布式锁租期。
  uint32_t trim_interval_sec{0};
  /// maximum number of buckets to track with BucketChangeObserver
  // 限制本机计数和跨网关合并时能保留的实例数。
  size_t counter_size{0};
  /// maximum number of buckets to process each trim interval
  // 本轮冷热桶合计预算，为零时跳过选桶。
  uint32_t buckets_per_interval{0};
  /// minimum number of buckets to choose from the global bucket instance list
  // 从热点配额扣除这部分，为全局枚举预留名额。
  uint32_t min_cold_buckets_per_interval{0};
  /// maximum number of buckets to process in parallel
  // 限制在途桶任务，单桶内部另有分片调度逻辑。
  uint32_t concurrent_buckets{0};
  /// timeout in ms for bucket trim notify replies
  // 等待区域内网关应答的超时以毫秒传递。
  uint64_t notify_timeout_ms{0};
  /// maximum number of recently trimmed buckets to remember (should be small
  /// enough for a linear search)
  // 本机环形队列满时先淘汰最早记录。
  size_t recent_size{0};
  /// maximum duration to consider a trim as 'recent' (should be some multiple
  /// of the trim interval, at least)
  // 完成通知触发过期检查，查询时不单独计算年龄。
  ceph::timespan recent_duration{0};
};

/// fill out the BucketTrimConfig from the ceph context
// 从上下文读取轮询与选桶参数，并补齐本地计数和通知限制。
void configure_bucket_trim(CephContext *cct, BucketTrimConfig& config);

/// Determines the buckets on which to focus trim activity, using two sources of
/// input: the frequency of entries read from the data changes log, and a global
/// listing of the bucket.instance metadata. This allows us to trim active
/// buckets quickly, while also ensuring that all buckets will eventually trim
// 汇集本机桶活动并提供跨网关协调的后台裁剪入口。
class BucketTrimManager : public BucketChangeObserver, public DoutPrefixProvider {
  class Impl;
  // 独占管理计数、近期记录和监听器的实现对象。
  std::unique_ptr<Impl> impl;
 public:
  // 驱动需在管理器和借用它的任务运行期间保持可用。
  BucketTrimManager(sal::RadosStore *store, const BucketTrimConfig& config);
  // 随实现对象销毁撤销监听。
  ~BucketTrimManager();

  // 在共享状态对象注册监听，失败时返回底层错误。
  int init();

  /// increment a counter for the given bucket instance
  // 仅对近期列表之外的桶实例累计活动。
  void on_bucket_changed(const std::string_view& bucket_instance) override;

  /// create a coroutine to run the bucket trim process every trim interval
  // 返回长期轮询协程，调用方需维持管理器和网络管理器的生命周期。
  RGWCoroutine* create_bucket_trim_cr(RGWHTTPManager *http);

  /// create a coroutine to trim buckets directly via radosgw-admin
  // 单次裁剪直接进入选桶流程，绕过周期等待和取锁。
  RGWCoroutine* create_admin_bucket_trim_cr(RGWHTTPManager *http);

  CephContext *get_cct() const override;
  unsigned get_subsys() const;
  std::ostream& gen_prefix(std::ostream& out) const;
};

/// provides persistent storage for the trim manager's current position in the
/// list of bucket instance metadata
// 保存全局桶实例枚举的位置，分片同步进度另从对端读取。
struct BucketTrimStatus {
  // 空串从头枚举，读取到特殊值“MAX”时也从头开始。
  std::string marker; //< metadata key of current bucket instance

  // 在版本化记录中持久化枚举游标。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }
  // 按对应编码版本还原下次选桶起点。
  void decode(bufferlist::const_iterator& p) {
    DECODE_START(1, p);
    decode(marker, p);
    DECODE_FINISH(p);
  }

  // 日志池中的同一对象还用于裁剪锁和网关间通知。
  static const std::string oid;
};

} // namespace rgw

WRITE_CLASS_ENCODER(rgw::BucketTrimStatus);

// 按调用方指定的日志代、分片和起止位置裁剪，找不到该代时返回对象不存在。
int bilog_trim(const DoutPrefixProvider* p, optional_yield y,
	       rgw::sal::RadosStore* store,
	       RGWBucketInfo& bucket_info, uint64_t gen, int shard_id,
	       std::string_view start_marker, std::string_view end_marker);
