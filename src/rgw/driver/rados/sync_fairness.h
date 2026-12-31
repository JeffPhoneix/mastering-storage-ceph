// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <memory>

namespace rgw::sal { class RadosStore; }
struct rgw_raw_obj;
class RGWCoroutine;

/// watch/notify protocol to coordinate the sharing of sync locks
///
/// each gateway generates a set of random bids, and broadcasts them regularly
/// to other active gateways. in response, the peer gateways send their own set
/// of bids
///
/// sync will only lock and process log shards where it holds the highest bid
// 同一控制对象上的网关交换各分片的出价，分片租约仍由同步协程申请。
namespace rgw::sync_fairness {

// 同步环境借用该接口，持有者须让管理器覆盖通知和分片检查的使用期。
class BidManager {
 public:
  // 允许通过接口销毁实现并撤销其注册的监听。
  virtual ~BidManager() {}

  /// establish a watch, creating the control object if necessary
  // 调用方应在启动同步前检查返回值，负值表示未能建立监听。
  virtual int start() = 0;

  /// returns true if we're the highest bidder on the given shard index
  // 分片下标须在各方出价数组内，并列最高也可尝试取锁。
  virtual bool is_highest_bidder(std::size_t index) = 0;

  /// return a coroutine that broadcasts our current bids and records the
  /// bids from other peers that respond
  // 每次调用新建一轮广播，调用方负责调度并等待结果。
  virtual RGWCoroutine* notify_cr() = 0;
};

// rados BidManager factory
// 返回尚未启动的管理器，控制对象划定参与范围，分片数决定每次交换的向量长度。
auto create_rados_bid_manager(sal::RadosStore* store,
                              const rgw_raw_obj& watch_obj,
                              std::size_t num_shards)
  -> std::unique_ptr<BidManager>;

} // namespace rgw::sync_fairness
