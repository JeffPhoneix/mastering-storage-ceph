// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 Clyso GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <sys/stat.h>

#include <boost/asio/executor.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <chrono>
#include <future>
#include <thread>
#include <variant>

#include "common/async/call_once.h"
#include "common/async/yield_context.h"
#include "common/dout.h"
#include "common/keyring.h"
#include "common/web_cache.h"
#include "include/expected.hpp"

namespace rgw::kms {

// Cache RGW KMS Secrets
//
// Manages a WebCache instance plus TTL reaper. Adds cache stampede
// mitigation when fetching new values using (async) call once.
// 按密钥来源和标识共享取回结果，定期回收过期记录。
class KMSCache {
  // 借用进程上下文读取容量、各类有效期及缓存开关。
  CephContext* cct;

 public:
  // 多个调用者共享密钥环条目的句柄，各自读取所需内容。
  using SharedSecret = std::shared_ptr<KeyringSecret>;
  // 取回结果同时支持成功句柄和可缓存的负错误码。
  using CacheResult = tl::expected<SharedSecret, int>;
  // 同一记录上的并发请求共用一次初始化及其完成结果。
  using CacheValue = ceph::async::once_result<CacheResult>;
  // 按字符串键保存带有效期的初始化状态。
  using KMSSecretCache = webcache::WebCache<std::string, CacheValue>;
  // 回源函数将密钥写入输出字符串，负返回值表示失败。
  using FetchFn = std::function<int(std::string&)>;

 protected:
  // 独占缓存容器，已取得的共享记录可在容器移除条目后继续使用。
  std::unique_ptr<KMSSecretCache> cache;
  // 接管调用方提供的密钥环，用于保存回源得到的密钥。
  std::unique_ptr<Keyring> keyring;

  // The TTL Reaper is either a service thread we own or async running
  // on an executor elsewhere (where we keep a strand and cancellation
  // signal).
  // 异步清理任务的取消和完成状态由缓存实例保管。
  struct AsyncState {
    // 串行执行清理协程及其取消通知，业务查询另由缓存内部锁保护。
    boost::asio::strand<boost::asio::io_context::executor_type> strand;
    // 停止时向清理协程绑定的槽发送终止信号。
    boost::asio::cancellation_signal cancel_signal;
    // 用于等待协程结束，发出取消信号后仍需等待。
    std::future<void> done;
    // 根据外部执行器创建本任务专用的串行执行环境。
    explicit AsyncState(boost::asio::io_context::executor_type ex)
        : strand(boost::asio::make_strand(ex)) {}
  };
  // 空状态表示未启动，其余两种状态分别管理专用线程或异步协程。
  std::variant<std::monostate, std::jthread, AsyncState> reaper_state;

 public:
  // 要求显式提供上下文和密钥环，禁止复制或移动持有后台任务的实例。
  KMSCache() = delete;
  KMSCache(const KMSCache&) = delete;
  KMSCache(KMSCache&&) = delete;
  KMSCache& operator=(const KMSCache&) = delete;
  KMSCache& operator=(KMSCache&&) = delete;
  // 构造缓存并检查密钥环支持情况，后台清理另行启动。
  KMSCache(CephContext* _cct, std::unique_ptr<Keyring> _keyring);
  // 销毁成员前先停止借用缓存的任务。
  virtual ~KMSCache();

  // Initialize a TTL reaper. Either threaded or async depending on
  // the executor parameter
  // 传入执行器时复用事件循环，缺省时创建专用线程。
  void initialize_ttl_reaper(
      std::optional<boost::asio::io_context::executor_type> executor);

  // Stop any type of TTL reaper running
  // 等待清理任务退出，异步模式下外部执行器仍需能够推进任务。
  void stop_ttl_reaper();

  // 只检查是否持有清理状态，不探测任务此刻是否在执行。
  [[nodiscard]] bool reaper_initialized() const noexcept {
    return !std::holds_alternative<std::monostate>(reaper_state);
  }

  // 返回可请求停止的线程，所借缓存需存活至线程结束。
  static std::jthread make_ttl_reaper_thread(
      CephContext* cct, KMSSecretCache& cache, std::chrono::seconds ttl);

  // 启动周期清理协程，返回代表整个协程结束的完成凭据。
  static std::future<void> make_ttl_reaper_async(CephContext* cct,
      KMSSecretCache& cache, std::chrono::seconds ttl,
      const boost::asio::strand<boost::asio::io_context::executor_type>& strand,
      boost::asio::cancellation_signal& cancel_signal);

  // 清除容器中的记录，不停止后台清理或撤销在途调用持有的引用。
  void clear_cache() const;

  // Retrieve a cached KMS secret or fetch, cache, and return a KMS
  // secret.
  //
  // The secret is returned via actual_key and it is up to the caller
  // to properly clear the secret from memory. The cache may be shared
  // between SSE-KMS and SSE-S3, where key_kms_prefix is available to
  // partition the key namespace.
  // 命中与回源共用密钥环读取步骤，最终输出的密钥由调用方负责清理。
  int do_cache(
      const DoutPrefixProvider* dpp, const std::string& key_kms_prefix,
      const std::string& key_id, const FetchFn& fetch, std::string& actual_key,
      optional_yield y);

  // 关闭后续调用的缓存入口，本次错误仍要返回调用方。
  void disable_cache() { cct->_conf->rgw_crypt_s3_kms_cache_enabled = false; }
};
}  // namespace rgw::kms
