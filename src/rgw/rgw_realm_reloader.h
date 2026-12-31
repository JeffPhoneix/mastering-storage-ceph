// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/asio/io_context.hpp>

#include "rgw_realm_watcher.h"
#include "common/Cond.h"
#include "common/Timer.h"
#include "rgw_sal_fwd.h"

struct RGWProcessEnv;
namespace rgw::auth { class ImplicitTenants; }

/**
 * RGWRealmReloader responds to new period notifications by recreating RGWRados
 * with the updated realm configuration.
 */
// 把控制对象上的重载标记转为定时器任务，在网关进程内切换驱动。
class RGWRealmReloader : public RGWRealmWatcher::Watcher {
 public:
  /**
   * Pauser is an interface to pause/resume frontends. Frontend cooperation
   * is required to ensure that they stop issuing requests on the old
   * RGWRados instance, and restart with the updated configuration.
   *
   * This abstraction avoids a dependency on class RGWFrontend.
   */
  // 重载器通过此接口协调前端和依赖当前驱动的后台组件。
  class Pauser {
   public:
    // 允许组合暂停器经接口析构，各参与者的生命周期由主程序管理。
    virtual ~Pauser() = default;

    /// pause all frontends while realm reconfiguration is in progress
    // 在关闭旧驱动前通知参与者暂停使用它。
    virtual void pause() = 0;
    /// resume all frontends with the given RGWRados instance
    // 驱动及相关服务就绪后，把新实例传给各参与者。
    virtual void resume(rgw::sal::Driver* driver) = 0;
  };

  // 借用进程环境和暂停器，调用方须保证它们在定时器退出前有效。
  RGWRealmReloader(RGWProcessEnv& env,
                   const rgw::auth::ImplicitTenants& implicit_tenants,
                   std::map<std::string, std::string>& service_map_meta,
                   Pauser* frontends, boost::asio::io_context& io_context);
  // 关闭定时器并等待执行中的回调退出后才能销毁暂停器。
  ~RGWRealmReloader() override;

  /// respond to realm notifications by scheduling a reload()
  // 重载事件没有附加载荷，已有待执行任务时合并通知。
  void handle_notify(RGWRealmNotify type, bufferlist::const_iterator& p) override;

 private:
  /// pause frontends and replace the RGWRados instance
  // 在定时器线程重建站点和驱动，接受本轮结果后才恢复前端。
  void reload();

  // 用一次性回调把定时器到期事件转入重载流程。
  class C_Reload; //< Context that calls reload()

  // 共享进程环境中的驱动及认证、脚本组件会随重载更新。
  RGWProcessEnv& env;
  // 沿用进程的隐式租户规则创建新认证策略。
  const rgw::auth::ImplicitTenants& implicit_tenants;
  // 复用网关注册信息，让新驱动重新登记服务。
  std::map<std::string, std::string>& service_map_meta;
  // 借用组合暂停器，覆盖前端、周期推送器及已注册的后台组件。
  Pauser *const frontends;
  // 为替换后的驱动沿用进程的异步执行上下文。
  boost::asio::io_context& io_context;

  /// reload() takes a significant amount of time, so we don't want to run
  /// it in the handle_notify() thread. we choose a timer thread instead of a
  /// Finisher because it allows us to cancel events that were scheduled while
  /// reload() is still running
  // 单个定时器线程执行耗时重载，回调期间允许通知线程排入新事件。
  SafeTimer timer;
  // 保护事件队列和待调度指针，驱动的检查和重建并未全程持此锁。
  ceph::mutex mutex; //< protects access to timer and reload_scheduled
  // 重建失败时等待待调度指针变为非空，没有超时重试。
  ceph::condition_variable cond; //< to signal reload() after an invalid realm config
  // 指向交给定时器的回调，清空后当前重载仍可能在执行。
  C_Reload* reload_scheduled; //< reload() context if scheduled
};
