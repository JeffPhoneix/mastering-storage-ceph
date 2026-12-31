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

#include "rgw_kms_cache.h"

#include <boost/asio/associated_executor.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <utility>
#include <variant>

#include "common/async/yield_context.h"
#include "common/dout.h"
#include "common/dout_fmt.h"
#include "common/keyring.h"
#include "include/ceph_assert.h"
#include "include/function2.hpp"
#include "rgw_perf_counters.h"
#include "rgw_string.h"

#define dout_context g_ceph_context
#define dout_subsys  ceph_subsys_rgw

namespace rgw::kms {

// 在无外部执行器时启动专用线程，按给定秒数周期清除过期记录。
std::jthread KMSCache::make_ttl_reaper_thread(
    CephContext* cct, KMSSecretCache& cache, std::chrono::seconds ttl) {
  // 按引用借用缓存，返回的线程对象负责停止和等待退出。
  return std::jthread([cct, &cache, ttl](std::stop_token stop) {
    const std::string thread_name = fmt::format("{}-ttl-reaper", cache.name());
    ceph_pthread_setname(thread_name.c_str());
    // 这把局部锁只配合条件变量等待，缓存内容由容器自己的锁保护。
    std::mutex mutex;
    std::condition_variable cond;
    // 停止请求唤醒等待者，回调在条件变量销毁前解除登记。
    std::stop_callback on_stop(stop, [&cond]() { cond.notify_all(); });
    ldout(cct, 10) << "KMS Cache: Starting TTL reaper thread " << thread_name
                   << "/" << std::hex << std::this_thread::get_id() << std::dec
                   << ", running every " << ttl << dendl;
    // 每轮先检查停止标志，避免收到请求后继续安排下一轮等待。
    while (!stop.stop_requested()) {
      // 等待期间释放局部互斥锁，返回时重新持有。
      std::unique_lock<std::mutex> lock(mutex);
      // 谓词成立表示请求停止，超时才继续扫描缓存。
      if (cond.wait_for(lock, ttl, [&stop] { return stop.stop_requested(); })) {
        break;
      }
      // 由缓存容器在自身锁内删除过期项，外部持有的共享值仍可存活。
      const auto expired_count = cache.expire_erase();
      ldout(cct, 20) << "KMS Cache: TTL reaper thread expired " << expired_count
                     << " entries" << dendl;
    }
    ldout(cct, 10) << "KMS Cache: Stopping TTL reaper thread " << thread_name
                   << "/" << std::hex << std::this_thread::get_id() << std::dec
                   << dendl;
  });
}

// 在外部事件循环上启动清理协程，以完成凭据对接同步停止流程。
std::future<void> KMSCache::make_ttl_reaper_async(
    CephContext* cct, KMSSecretCache& cache, std::chrono::seconds ttl,
    const boost::asio::strand<boost::asio::io_context::executor_type>& strand,
    boost::asio::cancellation_signal& cancel_signal) {
  // 协程通过串行执行器运行，捕获的缓存引用一直使用到任务退出。
  return boost::asio::spawn(
      strand,
      [cct, &cache, ttl](const boost::asio::yield_context& yield) {
        ldout(cct, 10) << "KMS Cache: Starting async TTL reaper, running every "
                       << ttl << dendl;
        // 定时器跟随协程执行器，以稳定时钟计算等待间隔。
        boost::asio::steady_timer timer(yield.get_executor());
        while (true) {
          // 每次扫描后重新设置相对期限，扫描耗时也会影响下轮开始时间。
          timer.expires_after(ttl);
          boost::system::error_code ec;
          // 挂起当前协程等待定时器，错误通过输出参数返回。
          timer.async_wait(yield[ec]);
          // 等待被中止或协程已收到取消信号时退出，不再访问缓存。
          if (ec == boost::asio::error::operation_aborted ||
              !!yield.get_cancellation_state().cancelled()) {
            ldout(cct, 10) << "KMS Cache: Stopping async TTL reaper" << dendl;
            break;
          }
          // 未走取消分支时依据记录各自的到期时间清理。
          const auto expired_count = cache.expire_erase();
          ldout(cct, 20) << "KMS Cache: Async TTL reaper expired "
                         << expired_count << " entries" << dendl;
        }
      },
      // 绑定外部取消槽，并让调用方通过返回的异步结果等待协程结束。
      boost::asio::bind_cancellation_slot(
          cancel_signal.slot(),
          boost::asio::bind_executor(strand, boost::asio::use_future)));
}

// 接管密钥环，建立按条目数限容且默认使用成功有效期的缓存。
KMSCache::KMSCache(CephContext* _cct, std::unique_ptr<Keyring> _keyring)
    : cct(_cct), keyring(std::move(_keyring)) {
  ldout(cct, 10) << fmt::format(
                        "KMS Cache: Initializing size:{} TTL pos:{} "
                        "neg:{} err:{}",
                        cct->_conf->rgw_crypt_s3_kms_cache_max_size,
                        cct->_conf->rgw_crypt_s3_kms_cache_positive_ttl,
                        cct->_conf->rgw_crypt_s3_kms_cache_negative_ttl,
                        cct->_conf->rgw_crypt_s3_kms_cache_transient_error_ttl)
                 << dendl;
  // 默认有效期按秒传入，失败记录会在回源结束时单独调整。
  cache = std::make_unique<KMSSecretCache>(
      cct, "kms-cache", cct->_conf->rgw_crypt_s3_kms_cache_max_size,
      std::chrono::seconds(cct->_conf->rgw_crypt_s3_kms_cache_positive_ttl));

  std::error_code ec;
  // 当前密钥环不受支持时，后续调用应绕开缓存直接回源。
  if (!keyring->supported(&ec)) {
    ldout(cct, 1) << "KMS Cache: " << keyring->name() << " unsupported ("
                  << ec.message() << "). Disabling Cache." << dendl;
    // 修改共享配置开关，已创建的缓存容器仍由本实例管理。
    cct->_conf->rgw_crypt_s3_kms_cache_enabled = false;
  }
}

// 成员释放前先等借用缓存的后台任务退出。
KMSCache::~KMSCache() {
  stop_ttl_reaper();
}

// 为已构造的缓存选择一种过期清理方式。
void KMSCache::initialize_ttl_reaper(
    std::optional<boost::asio::io_context::executor_type> executor) {
  // 后台任务必须有可借用的缓存容器。
  ceph_assert(cache);
  // 已持有清理状态时不再启动第二个任务。
  if (reaper_initialized()) {
    return;
  }
  // 取成功、不存在及暂时错误三种秒数的最小值作为扫描周期。
  const auto min_ttl_secs = std::min(
      {cct->_conf->rgw_crypt_s3_kms_cache_positive_ttl,
       cct->_conf->rgw_crypt_s3_kms_cache_negative_ttl,
       cct->_conf->rgw_crypt_s3_kms_cache_transient_error_ttl});
  // 提供执行器时先就地保存串行执行器和取消信号。
  if (executor.has_value()) {
    auto& state = reaper_state.emplace<AsyncState>(executor.value());
    // 在状态对象中保留完成凭据，停止时用它等待协程退出。
    state.done = make_ttl_reaper_async(
        cct, *cache, std::chrono::seconds(min_ttl_secs),
        state.strand, state.cancel_signal);
  } else {
    // 没有事件循环可复用时由变体直接持有清理线程。
    reaper_state.emplace<std::jthread>(make_ttl_reaper_thread(
        cct, *cache, std::chrono::seconds(min_ttl_secs)));
  }
}

// 按当前清理方式停止任务，最后恢复为可重新启动的空状态。
void KMSCache::stop_ttl_reaper() {
  ceph_assert(cache);
  // 按变体区分尚未启动、异步协程和专用线程。
  std::visit(
      fu2::overload(
          // 未启动或已停止时无需发出取消。
          [](const std::monostate&) {},
          [](AsyncState& async_state) {
            // 在同一串行执行器上发出取消，避免与协程注册等待时并发访问取消槽。
            boost::asio::dispatch(
                async_state.strand,
                [&signal = async_state.cancel_signal]() {
                  // 终止信号用于中断定时等待，发出信号本身不代表任务已经完成。
                  signal.emit(boost::asio::cancellation_type::terminal);
            });
            try {
              // 阻塞到完成状态就绪，期间外部事件循环仍需运行。
              async_state.done.wait();
            } catch (const std::future_error& e) {
              // 仅容忍未关联共享状态的完成凭据，其他等待错误继续抛出。
              if (e.code() != std::future_errc::no_state) throw;
            }
          },
          // 专用线程依靠下方销毁线程对象来请求停止并等待退出。
          [](const std::jthread&) {}),
      reaper_state);
  // 替换变体会销毁原状态，此后重复停止走空状态分支。
  reaper_state.emplace<std::monostate>();
}

// 清空缓存索引，已取得记录的请求仍可用共享引用完成读取。
void KMSCache::clear_cache() const {
  cache->clear();
}

// 共享同一缓存记录的回源结果，再为本次调用从密钥环读出密钥。
int KMSCache::do_cache(
    const DoutPrefixProvider* dpp, const std::string& key_prefix_kms,
    const std::string& key_id, const FetchFn& fetch, std::string& actual_key,
    optional_yield y) {
  static std::string_view key_prefix("rgw_sse_");
  // 以来源前缀隔离不同加密场景下的同名密钥。
  const std::string cache_key =
      string_cat_reserve(key_prefix, key_prefix_kms, "_", key_id);
  // 容器先共享查找，未命中再独占插入或复用其他线程抢先插入的记录。
  std::shared_ptr<KMSCache::CacheValue> value =
      cache->lookup_or(cache_key, std::make_shared<KMSCache::CacheValue>());
  // 每条记录仅由首个调用者执行回源，其余调用者按协程上下文等待或复用结果。
  auto result = call_once(
      *value, y,
      [&dpp, &fetch, &cache_key, &value, &key_prefix_kms, &key_id,
       this]() -> KMSCache::CacheResult {
        std::string secret;
        // 初始化状态已转为等待并放开内部锁，再调用可能阻塞的取回函数。
        const int ret = fetch(secret);
        ldpp_dout(dpp, 20) << "KMS Cache: " << cache_key
                           << " call_once fetched with ret " << ret << dendl;

        // 密钥不存在时缓存该错误，避免每次查询都访问远端。
        if (ret == -ENOENT) {  // key does not exists, treat as permanent error
          ldpp_dout(dpp, 15)
              << "KMS Cache: " << cache_key
              << " key does not exists. treating as permanent error " << dendl;
          // 仅当键仍指向本次记录才从现在起设置负缓存秒数，避免覆盖并发替换的新值。
          cache->update_ttl_if(
              cache_key, value,
              std::chrono::seconds(
                  dpp->get_cct()->_conf->rgw_crypt_s3_kms_cache_negative_ttl));
          perfcounter->inc(l_rgw_kms_error_permanent);
          // 将错误作为共享结果交给等待者，有效期内再次访问可直接返回。
          return tl::unexpected(ret);
        // 其余负返回值按暂时错误处理，不与密钥不存在共用有效期。
        } else if (ret < 0) {  // treat other errors as transient
          ldpp_dout(dpp, 15)
              << "KMS Cache: " << cache_key << " fetch error (" << ret << ") "
              << std::strerror(ret) << " treating as transient error " << dendl;
          // 只调整当前记录的有效期，过期或被逐出后新查询可重新回源。
          cache->update_ttl_if(
              cache_key, value,
              std::chrono::seconds(
                  dpp->get_cct()
                      ->_conf->rgw_crypt_s3_kms_cache_transient_error_ttl));
          perfcounter->inc(l_rgw_kms_error_transient);
          // 保留原始错误码，等待者无需各自重试。
          return tl::unexpected(ret);
        }

        // This function might be in flight for the same key_id more than
        // once. The keyring key must, however, be unique to not refer
        // (and remove) the same key twice.
        // 同名记录过期后旧请求可能仍在途，用随机后缀隔离各次写入的密钥环条目。
        uuid_d uuid;
        uuid.generate_random();
        const std::string keyring_key = string_cat_reserve(
            key_prefix, key_prefix_kms, "_", key_id, "_v", uuid.to_string());
        // 把密钥交给密钥环，缓存中只需持有返回的句柄。
        auto keyring_secret = keyring->add(keyring_key, secret);
        // 无论存入是否成功，都先擦除本次回源使用的临时明文。
        ceph::crypto::zeroize_for_security(secret.data(), secret.length());
        // 存储失败时没有可共享的有效句柄。
        if (!keyring_secret) {
          ldpp_dout(dpp, 5)
              << "KMS Cache: " << cache_key << " keyring add error ("
              << keyring_secret.error().message()
              << "). removing from cache. disabling cache." << dendl;
          // 条件删除避免误删同键的新记录，随后关闭后续请求的缓存入口。
          cache->remove_if(cache_key, value);
          disable_cache();
          perfcounter->inc(l_rgw_kms_error_secret_store);
          // 本轮返回内部错误，不在这里再次回源。
          return tl::unexpected(-ERR_INTERNAL_ERROR);
        }
        // 共享成功句柄，实际密钥由各个调用者分别读出。
        return std::move(keyring_secret.value());
      });

  ldpp_dout_fmt(
      dpp, 20, "KMS Cache: {} -> {}/{}", cache_key,
      result && result.has_value() ? fmt::format("{}", *result.value()) : "-",
      !result ? result.error() : 0);

  // 成功结果代表取得句柄，仍需检查密钥环读取是否成功。
  if (result) {
    // 将明文写入调用方提供的字符串，读取错误与回源错误分开处理。
    if (auto ret = result.value()->read(actual_key); ret.value() != 0) {
      ldpp_dout(dpp, 5) << "KMS Cache: " << cache_key << " keyring "
                        << *result.value() << " read error ("
                        << ret.message()
                        << "). removing from cache. disabling cache." << dendl;
      // 只移除产生读取错误的那条记录，并让后续请求绕过缓存。
      cache->remove_if(cache_key, value);
      disable_cache();
      perfcounter->inc(l_rgw_kms_error_secret_store);
      // 当前调用报告内部错误，由外层决定如何收尾。
      return -ERR_INTERNAL_ERROR;
    }
    // 只有密钥环读取成功才向调用者报告成功。
    return 0;
  } else {
    // 共享结果已经是回源错误时直接透传，不再访问密钥环。
    return result.error();
  }
}

}  // namespace rgw::kms
