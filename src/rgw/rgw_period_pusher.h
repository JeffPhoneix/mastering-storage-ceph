// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <mutex>
#include <vector>

#include "common/async/yield_context.h"
#include "include/types.h" // for epoch_t
#include "rgw_realm_reloader.h"
#include "rgw_sal_fwd.h"

class RGWPeriod;

// RGWRealmNotify payload for push coordination
// 消息直接携带周期快照，暂停期间也可完整保存而无需访问驱动。
using RGWZonesNeedPeriod = RGWPeriod;

/**
 * RGWPeriodPusher coordinates with other nodes via the realm watcher to manage
 * the responsibility for pushing period updates to other zones or zonegroups.
 */
// 同一实例既接收周期通知，也参与重载期间的暂停和恢复。
class RGWPeriodPusher final : public RGWRealmWatcher::Watcher,
                              public RGWRealmReloader::Pauser {
 public:
  // 借用驱动定位本站点，经配置存储读出当前周期并尝试首次推送。
  explicit RGWPeriodPusher(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, rgw::sal::ConfigStore* cfgsore,
                           optional_yield y);
  // 销毁时随线程所有者停止尚未完成的重试。
  ~RGWPeriodPusher() override;

  /// respond to realm notifications by pushing new periods to other zones
  // 从共享游标取出一个周期，暂停时先入队，运行时立即筛选。
  void handle_notify(RGWRealmNotify type, bufferlist::const_iterator& p) override;

  /// avoid accessing RGWRados while dynamic reconfiguration is in progress.
  /// notifications will be enqueued until resume()
  // 阻止后续通知借用旧驱动构造连接，已启动的批次仍可运行。
  void pause() override;

  /// continue processing notifications with a new RGWRados instance
  // 接入新驱动后按入队顺序重新判断每个周期的推送资格。
  void resume(rgw::sal::Driver* driver) override;

 private:
  // 调用方持锁且驱动可用时，才可比较版本并替换发送线程。
  void handle_notify(RGWZonesNeedPeriod&& period);

  // 保留进程上下文，暂停时解码失败仍可使用它记录错误。
  CephContext *const cct;
  // 借用当前驱动，空指针表示新通知只能排队。
  rgw::sal::Driver* driver;

  // 串行化通知筛选、批次替换与暂停恢复，防止换驱动时漏掉入队的周期。
  std::mutex mutex;
  // 从零开始记录已选中推送的领域代次，不代表对端确认进度。
  epoch_t realm_epoch{0}; //< the current realm epoch being sent
  // 初值为零，仅在领域代次相同时比较周期内的版本号。
  epoch_t period_epoch{0}; //< the current period epoch being sent

  /// while paused for reconfiguration, we need to queue up notifications
  // 按取得锁的顺序保存已解码的快照，恢复后统一清空。
  std::vector<RGWZonesNeedPeriod> pending_periods;

  // 把单批次的协程调度、网络请求和线程退出收在同一对象中。
  class CRThread; //< contains thread, coroutine manager, http manager
  // 独占当前批次，替换时旧批次即使仍在退避也会被要求停止。
  std::unique_ptr<CRThread> cr_thread; //< thread to run the push coroutines
};
