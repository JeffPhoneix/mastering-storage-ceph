// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#pragma once

#include <memory>
#include <mutex>
#include <shared_mutex>
#include <chrono>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/error.hpp>
#include <boost/system/error_code.hpp>
#include <condition_variable>
#include <atomic>
#include <unordered_map>
#include <vector>
#include <string>
#include "rgw_common.h"
#include "rgw_sal.h"

namespace rgw::restore {

// 等待项归还时通过弱引用寻找所属注册表。
class RestoreWaiterRegistry;

// Represents a single GET request waiting for restore completion
// 每个读穿请求有独立结果，同一对象可同时挂接多个请求。
struct RestoreWaiter {
  // the blocking wait uses std::condition_variable::wait_for(), which uses the
  // std::chrono::steady_clock. use that clock for async waits as well
  // 两条等待路径都按单调时钟计时，避免系统时间调整改变等待长度。
  using Clock = std::chrono::steady_clock;
  // 协程在自身执行器上等待这个定时器。
  using Timer = boost::asio::basic_waitable_timer<Clock>;

  // 阻塞线程用此锁进入条件等待，完成标记本身通过原子操作发布。
  std::mutex mtx;
  // 完成和停机都可唤醒阻塞读者。
  std::condition_variable cv;
  // 串行访问定时器弱引用，不覆盖整个异步等待期。
  std::mutex timer_mtx;
  // 强引用留在等待协程中，通知方只在取消时临时持有。
  std::weak_ptr<Timer> active_timer;
  // 读到真后才可按本轮结果判断成功或失败。
  std::atomic<bool> completed{false};
  // 停机取消和恢复失败都会置位。
  std::atomic<bool> failed{false};
  // 保存窄化后的返回码，失败时由读请求取出。
  std::atomic<int16_t> result{0};  // Error codes fit in int16_t
  // 注销沿用登记时的键，无需再访问请求对象。
  std::string cached_key;  // Cached registry key to avoid recomputation in unregister
  // 归还时记录粗粒度实时时间，供下次借用时淘汰。
  ceph::coarse_real_time last_used;  // Timestamp for pool eviction

  // Wait for completion for up to 'timeout'. Uses cv for blocking callers and
  // a timer for coroutine callers so we don't block the frontend coroutine.
  // 超时单位为毫秒，返回真表示收到终态，仍需检查失败位。
  bool wait_for(std::chrono::milliseconds timeout, optional_yield y);
  // Mark completion and wake any waiting callers.
  // 先发布结果再唤醒阻塞线程和协程。
  void complete(bool success, int result_code);
  // Reset state before reuse.
  // 仅在从空闲池独占取出后清除前一次请求的状态。
  void reset();
};

// Object pool for RestoreWaiter to avoid repeated allocations
// 只缓存最后一个共享引用已释放的等待项。
class RestoreWaiterPool {
private:
  friend class RestoreWaiterRegistry;
  // 借出、归还和淘汰共同修改空闲列表。
  std::mutex pool_mtx;
  // 池独占闲置项，借出后改由请求与注册表共享。
  std::vector<std::unique_ptr<RestoreWaiter>> free_list;
  // 限制缓存数量，在途读请求数不受此值限制。
  static constexpr size_t MAX_POOL_SIZE = 256;
  // 空闲超过五分钟的项在后续借用时清理。
  static constexpr std::chrono::seconds EVICTION_TIME{300};  // 5 minutes

public:
  // 删除器弱引用宿主，避免等待项反向保活注册表。
  std::shared_ptr<RestoreWaiter> acquire(std::weak_ptr<RestoreWaiterRegistry> owner);

private:
  // 接管裸指针，满池时直接销毁。
  void release(RestoreWaiter* waiter);
  // 调用者须持有池锁，避免与归还并发修改容器。
  void evict_old_waiters();
};

// Registry mapping object keys to waiting GET requests
// 每个恢复服务维护自己的等待表，其他进程的完成要靠读请求轮询属性发现。
class RestoreWaiterRegistry : public std::enable_shared_from_this<RestoreWaiterRegistry> {
private:
  // 登记、摘取和清空均独占此锁，唤醒在释放锁后执行。
  mutable std::shared_mutex registry_mtx;
  // 同一键下的请求共享一次完成通知，各自独立超时。
  std::unordered_map<std::string, std::vector<std::shared_ptr<RestoreWaiter>>> waiters;
  // 回收池随注册表销毁，借出的项仍可独立存活。
  RestoreWaiterPool waiter_pool;
  // 关闭时先置位，登记路径在入表前再次核对。
  std::atomic<bool> shutting_down{false};
  friend class RestoreWaiterPool;

  // 登记和完成使用相同的桶键、对象名和可选版本拼接规则。
  static std::string make_key(const rgw_bucket& bucket, const rgw_obj_key& obj_key);
  // 供最后一个共享引用的删除器把等待项交还给池。
  void release_waiter(RestoreWaiter* waiter);

public:
  // Register a waiter for an object restore
  // 关闭期间可返回空指针，调用方不能假定已入表。
  std::shared_ptr<RestoreWaiter> register_waiter(const rgw_bucket& bucket,
                                                   const rgw_obj_key& obj_key);

  // Unregister a waiter (called on timeout or completion)
  // 只移除指定请求，已被通知方摘走时无需操作。
  void unregister_waiter(std::shared_ptr<RestoreWaiter> waiter);

  // Signal all waiters for an object (called by restore worker)
  // 只通知本次摘取到的请求，不为以后登记的请求缓存结果。
  void notify_completion(const rgw_bucket& bucket,
                         const rgw_obj_key& obj_key,
                         bool success,
                         int result);

  // Cancel all waiters and prevent new registrations
  // 拒绝后续登记并对仍在表内的请求发布取消结果。
  void shutdown();
};

// RAII guard for automatic waiter unregistration
// 让读穿路径的错误返回与正常退出都能撤销登记。
struct WaiterGuard {
  // 持有注册表直到析构时完成注销。
  std::shared_ptr<RestoreWaiterRegistry> registry;
  // 保留具体请求的身份，避免注销同键的其他等待项。
  std::shared_ptr<RestoreWaiter> waiter;

  // 接管两个共享引用，覆盖发起恢复和等待阶段。
  WaiterGuard(std::shared_ptr<RestoreWaiterRegistry> reg, std::shared_ptr<RestoreWaiter> w)
    : registry(std::move(reg)), waiter(std::move(w)) {}

  // 退出作用域时无需区分超时和已通知。
  ~WaiterGuard() {
    // 登记失败时允许空守卫直接析构。
    if (registry && waiter) {
      registry->unregister_waiter(waiter);
    }
  }

  // 禁止复制，避免副本提前注销仍在等待的请求。
  WaiterGuard(const WaiterGuard&) = delete;
  // 禁止赋值覆盖尚未注销的登记。
  WaiterGuard& operator=(const WaiterGuard&) = delete;
};

} // namespace rgw::restore
