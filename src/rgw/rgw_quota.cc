// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include "include/function2.hpp"
#include "include/utime.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/intrusive_lru.h"
#include "common/RefCountedObj.h"
#include "common/Thread.h"
#include "common/ceph_mutex.h"
#include "common/async/blocked_completion.h"

#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_quota.h"
#include "rgw_bucket.h"
#include "driver/rados/rgw_user.h"
#include "yield_completion.h"

#include "services/svc_sys_obj.h"

#include <atomic>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// RQCS: abbreviation of RGWQuotaCacheStats
// 让侵入式 LRU 直接从统计项取键，桶与所有者共用同一套查找逻辑。
template <typename RQCS, typename Key>
struct rqcs_to_key {
  // 索引键类型随缓存实例确定。
  using type = Key;
  // 按引用返回条目内的键，查找时无需复制桶信息。
  const Key &operator()(const RQCS &rqcs) {
    return rqcs.key;
  }
};

// 等待者只接收唤醒信号，统计值仍从缓存读取。
using WaitHandler = boost::asio::any_completion_handler<void()>;
// 同一键的统计快照、刷新时刻和等待队列随缓存项一起管理。
template <typename Key>
struct RGWQuotaCacheStats
  : public ceph::common::intrusive_lru_base<
      ceph::common::intrusive_lru_config<
        Key,
        RGWQuotaCacheStats<Key>,
        rqcs_to_key<RGWQuotaCacheStats<Key>, Key>>> {
  // 此键用于在 LRU 中定位同一个桶或所有者。
  Key key;
  // 同时保存原始字节、取整字节和对象数，供不同配额口径复用。
  RGWStorageStats stats;
  // 到达此时刻后，遇到在途刷新才会转入等待。
  utime_t expiration;
  // 秒字段为零表示首次读取或刷新尚未发布结果。
  utime_t async_refresh_time;
  // 条目锁串行化等待登记和队列摘取，统计内容另由缓存锁保护。
  ceph::mutex lock;
  // 保存已经交出执行权、等待本条目更新的完成处理器。
  std::vector<WaitHandler> wakeups;
  // 新条目先记下查找键，首次取数后才设置两个时间点。
  explicit RGWQuotaCacheStats(const Key &key)
    : key(key), lock(ceph::make_mutex("RGWQuotaCacheStats")) {}

  // 在真正登记时复查刷新标记，处理调用方决定等待后刷新已结束的情况。
  template <typename CompletionToken>
  auto wait(CompletionToken &&token) {
    // 用同一个无参数完成接口适配协程和阻塞等待。
    return boost::asio::async_initiate<CompletionToken, void()>(
      [this](auto handler) {
        bool no_wait = false;
        {
          // 在条目锁内决定是否入队，避免通知在判定与插入之间摘走队列。
          std::lock_guard l(lock);
          // 若仍见零标记，把处理器所有权交给等待队列。
          if (async_refresh_time.sec() == 0) {
            wakeups.emplace_back(std::move(handler));
          } else {
            // 已看到非零刷新时刻，无须等下一轮通知。
            no_wait = true;
          }
        }

        // 退出临界区后才恢复执行，防止内联回调重新取锁。
        if (no_wait) {
          // 使用等待者关联的执行器，允许在合适的上下文直接完成。
          auto ex = boost::asio::get_associated_executor(handler);
          boost::asio::dispatch(ex, std::move(handler));
        }
      },
      token
    );
  }

  // 取走当前一批等待者，在条目锁外逐个恢复。
  void notify() {
    std::vector<WaitHandler> w;
    {
      // 与登记方共用条目锁，移交期间不能插入新处理器。
      std::lock_guard l(lock);
      // 将每个只可移动的处理器转给本次通知持有。
      for (auto &wakeup : wakeups) {
        w.emplace_back(std::move(wakeup));
      }
      // 清掉已移走的槽位，后来的登记由下一次通知处理。
      wakeups.clear();
    }
    // 逐个取得执行器后再移走处理器，避免从空对象查询执行上下文。
    for (auto &wakeup : w) {
      auto ex = boost::asio::get_associated_executor(wakeup);
      // 闭包持有处理器直到执行器调用它，派发返回时等待方未必已运行。
      boost::asio::dispatch(
        ex,
        [h=std::move(wakeup)]() mutable {
          std::move(h)();
        });
    }
  }
};
// 请求用侵入式引用跨越解锁和挂起，持有引用期间条目不参与淘汰。
template <typename Key>
using RGWQuotaCacheStatsRef = RGWQuotaCacheStats<Key>::Ref;

// 将键、条目类型和取键方法绑定到同一份 LRU 配置。
template <typename Key>
using RGWQuotaCacheStatsConfig =
  ceph::common::intrusive_lru_config<
    Key,
    RGWQuotaCacheStats<Key>,
    rqcs_to_key<RGWQuotaCacheStats<Key>, Key>>;

// 用首次读取、提前刷新和本地增减量共同维护一类配额统计。
template<class T>
class RGWQuotaCache {
protected:
  // 借用存储驱动读取统计和配置，缓存不负责释放驱动。
  rgw::sal::Driver* driver;
  // 串行化索引访问、快照替换和本地增减，存储读取在锁外进行。
  ceph::mutex stats_lock;
  // 按键复用统计项，超过目标容量时从无引用条目中淘汰。
  ceph::common::intrusive_lru<RGWQuotaCacheStatsConfig<T>> stats_set;
  // 统计回调持有额外引用，析构方据此等待在途请求结束。
  RefCountedWaitObject *async_refcount;

  // 更新函数接收可修改的单项统计并返回布尔结果。
  using stats_update_func_t = std::function<bool (RGWQuotaCacheStats<T>&)>;
  // 首次未命中时由具体缓存按键从后端读取基准用量。
  virtual int fetch_stats_from_storage(
    const T& key,
    RGWStorageStats& stats,
    optional_yield y,
    const DoutPrefixProvider *dpp) = 0;
  // 此辅助函数体只有加锁，实际查找和创建在 get_stats 中直接完成。
  std::pair<RGWQuotaCacheStatsRef<T>, bool>
  get_or_create_stats(const T& key) {
    std::lock_guard l(stats_lock);
  }
  // 桶缓存沿用空实现，所有者缓存用此钩子登记待同步桶。
  virtual void data_modified(const rgw_owner& owner, const rgw_bucket &bucket) {}
  // 在已有快照上合并对象数净变化和新旧对象的计费字节。
  bool update(
    RGWQuotaCacheStats<T> &entry,
    int objs_delta,
    uint64_t added_bytes,
    uint64_t removed_bytes);

public:
  // 每个缓存单独设置条目容量和异步请求等待对象。
  RGWQuotaCache(rgw::sal::Driver* _driver, int size)
    : driver(_driver),
      stats_lock(ceph::make_mutex("RGWQuotaCache::stats_lock"))
  {
    // 配置值是目标条目数，有引用的项不能为满足目标而淘汰。
    stats_set.set_target_size(size);
    // 初始引用留给析构路径，发起刷新时再为回调增持引用。
    async_refcount = new RefCountedWaitObject;
  }
  // 释放自身引用并等最后一个异步持有者退出后才销毁缓存成员。
  virtual ~RGWQuotaCache() {
    async_refcount->put_wait(); /* wait for all pending async requests to complete */
  }

  // 取回当前可用的快照，必要时由调用者读取或等待同键请求。
  int get_stats(
    const T& key,
    RGWStorageStats& stats,
    optional_yield y,
    const DoutPrefixProvider* dpp);
  // 只修正已缓存的用量，未命中时仍传递桶变更通知。
  void adjust_stats(
    const rgw_owner &owner,
    const rgw_bucket &bucket,
    int objs_delta,
    uint64_t added_bytes,
    uint64_t removed_bytes);
  // 调用者持缓存锁，用整份结果重设统计及两个时间点。
  void set_stats(
    const T& key,
    RGWQuotaCacheStats<T>& qs,
    const RGWStorageStats& stats);
  // 成功回调负责发布统计并通知同键等待者。
  void async_refresh_response(
    const T& key,
    const RGWStorageStats& stats,
    RGWQuotaCacheStats<T> &qs);
  // 失败回调只记录事件，不替等待者返回存储错误。
  void async_refresh_fail(const T& key);

  /// start an async refresh that will eventually call async_refresh_response or
  /// async_refresh_fail. hold a reference to the waiter until completion
  // 向具体后端移交等待对象引用，返回值只反映发起阶段。
  virtual int init_refresh(
    const T& key,
    boost::intrusive_ptr<RefCountedWaitObject> waiter,
    RGWQuotaCacheStats<T> &) = 0;
};

// 异步失败保留旧快照，此处既未恢复刷新时刻也未唤醒等待者。
template<class T>
void RGWQuotaCache<T>::async_refresh_fail(const T& key)
{
  ldout(driver->ctx(), 20) << "async stats refresh response for bucket=" << key << dendl;
}

// 先在缓存锁内替换快照，再让已等待的请求读取结果。
template<class T>
void RGWQuotaCache<T>::async_refresh_response(
  const T& key,
  const RGWStorageStats& stats,
  RGWQuotaCacheStats<T> &qs)
{
  ldout(driver->ctx(), 20) << "async stats refresh response for bucket="
    << key << dendl;
  {
    // 与写后增减共用一把锁，后到的整份快照会覆盖先前的本地修正。
    std::lock_guard l(stats_lock);
    set_stats(key, qs, stats);
  }
  // 解锁后派发通知，恢复的请求可以立即重取缓存锁。
  qs.notify();
}

// 以发布时刻为起点计算提前刷新和到期时间。
template<class T>
void RGWQuotaCache<T>::set_stats(
  const T& key,
  RGWQuotaCacheStats<T>& qs,
  const RGWStorageStats& stats)
{
  // 用读取结果整体替换，不能把后端累计值当成增量再相加。
  qs.stats = stats;
  // 两个时刻取自同一次读钟，避免各自引入时间偏差。
  qs.expiration = ceph_clock_now();
  qs.async_refresh_time = qs.expiration;
  // 完整有效期按配置秒数计算，桶与所有者共用这项配置。
  qs.expiration += driver->ctx()->_conf->rgw_bucket_quota_ttl;
  // 半个有效期后由访问者触发刷新，没有定时器主动发起读取。
  qs.async_refresh_time += driver->ctx()->_conf->rgw_bucket_quota_ttl / 2;
}

// 在锁内选定同键请求的职责，锁外执行等待或存储访问。
template<class T>
int RGWQuotaCache<T>::get_stats(
  const T& key,
  RGWStorageStats& stats,
  optional_yield y,
  const DoutPrefixProvider* dpp)
{
  // 三个标志分别对应提前刷新、首次取数和等待，均为假时直接读缓存。
  bool do_async_refresh = false;
  bool do_fetch_stats = false;
  bool do_wait_refresh = false;
  RGWQuotaCacheStatsRef<T> rqcs_ref;
  {
    // 将查找和认领刷新放在同一临界区，避免多个访问者同时发起读取。
    std::lock_guard l(stats_lock);
    // 返回值中的布尔量表示此前已有条目，新创建时为假。
    auto [qs_ref, found] = stats_set.get_or_create(key);
    auto now = ceph_clock_now();
    // 保留一份引用，离开临界区后仍可访问该项。
    rqcs_ref = qs_ref;
    auto &qs = *qs_ref;
    // 只有创建条目的请求负责首次读取。
    do_fetch_stats = !found;
    // 已有条目到达非零刷新时刻即可发起刷新，即使此时已经过期。
    do_async_refresh =
      (found) &&
      qs.async_refresh_time.sec() > 0 &&
      now >= qs.async_refresh_time;
    // 同键已有读取在途且快照到期才等，未到期的并发访问仍可读旧值。
    do_wait_refresh =
      (found) &&
      qs.async_refresh_time.sec() == 0 &&
      qs.expiration <= now;
    // 在释放缓存锁前清零，后续命中者据此跳过重复刷新。
    if (do_async_refresh) {
      qs.async_refresh_time = utime_t{0, 0};
    }
  }

  // 等待期间不能持有缓存锁，发布结果的路径也要取得它。
  if (do_wait_refresh) {
    ceph_assert(!do_async_refresh && !do_fetch_stats);
    ldout(driver->ctx(), 20)
      << "waiting for existing stats fetching/refreshing for "
      << rqcs_ref->key << dendl;

    boost::system::error_code ec;
    // 有协程上下文时挂起当前协程，把执行机会交还执行器。
    if (y) {
      ldout(driver->ctx(), 20) << "asio coroutine wait" << dendl;
      auto yield = y.get_yield_context();
      // 登记时若已有结果，等待接口会直接派发完成。
      rqcs_ref->wait(yield[ec]);
    } else {
      // 没有协程时通过阻塞完成令牌等待同一个通知。
      rqcs_ref->wait(rgw::maybe_yield(dpp, y, ec));
    }
    // 等待机制报错时转换为 Ceph 返回码，通知本身不携带后端读错误。
    if (ec) {
      return ceph::from_error_code(ec);
    }
    ldout(driver->ctx(), 20)
      << "done waiting for " << rqcs_ref->key << dendl;
    {
      // 恢复后重新加锁复制当前值，不依赖发起等待前的快照。
      std::lock_guard l(stats_lock);
      stats = rqcs_ref->stats;
    }
    return 0;
  }

  // 领到刷新任务的请求只负责发起读取，本次不等回调。
  if (do_async_refresh) {
    ldout(driver->ctx(), 20) << "refreshing stats for "
      << rqcs_ref->key << dendl;
    ceph_assert(!do_wait_refresh && !do_fetch_stats);
    // 将在途引用传入具体缓存，离开缓存锁后才调用驱动。
    int r = init_refresh(key, async_refcount, *rqcs_ref);
    // 发起失败只记录错误并继续读缓存，这里没有撤销零标记。
    if (r < 0) {
      ldpp_dout(dpp, 0)
        << "ERROR: quota async refresh returned ret="
        << r << dendl;
      /* continue processing, might be a transient error,
       * async refresh is just optimization */
    }
  }

  // 未命中时必须先建立基准，不能只从最近一次写入推断总量。
  if (do_fetch_stats) {
    ldout(driver->ctx(), 20) << "fetching stats for " << rqcs_ref->key << dendl;
    ceph_assert(!do_wait_refresh && !do_async_refresh);
    // 将请求的让出上下文传给存储读取，其他键可同时访问缓存。
    int ret = fetch_stats_from_storage(key, stats, y, dpp);
    // 记录不存在时沿用输出值，其余错误直接返回且不会通知已登记的等待者。
    if (ret < 0 && ret != -ENOENT)
      return ret;

    {
      // 重取缓存锁，一起发布首次读取结果和后续刷新时刻。
      std::lock_guard l(stats_lock);
      set_stats(key, *rqcs_ref, stats);
    }
    // 发布完毕再唤醒等待首次取数的请求。
    rqcs_ref->notify();
    ldout(driver->ctx(), 20) << "fetched stats for " << rqcs_ref->key << dendl;
    return 0;
  }

  ldout(driver->ctx(), 20) << "cached stats for "
    << rqcs_ref->key << " still valid" << dendl;
  {
    // 普通命中和刷新发起方都在这里取值，回调尚未完成时读到旧快照。
    std::lock_guard l(stats_lock);
    stats = rqcs_ref->stats;
  }
  return 0;
}

// 按三种统计口径分别合并变化，负结果截为零以免无符号计数回绕。
template <typename T>
bool RGWQuotaCache<T>::update(
  RGWQuotaCacheStats<T> &entry,
  int objs_delta,
  uint64_t added_bytes,
  uint64_t removed_bytes)
{
  // 新旧大小分别向上取整，覆盖时不能先求字节差再取整。
  const uint64_t rounded_added = rgw_rounded_objsize(added_bytes);
  const uint64_t rounded_removed = rgw_rounded_objsize(removed_bytes);

  // 用有符号结果检查原始字节数能否扣除旧对象。
  if (auto s = ((int64_t)(entry.stats.size + added_bytes - removed_bytes));
      s >= 0) {
    entry.stats.size += added_bytes - removed_bytes;
  } else {
    // 缓存小于本次净扣减时只扣到零。
    entry.stats.size = 0;
  }

  // 取整总量独立判断，例如一字节改为两字节时这项不变。
  if (auto s =((int64_t)(entry.stats.size_rounded + rounded_added - rounded_removed));
      s >= 0) {
    entry.stats.size_rounded += rounded_added - rounded_removed;
  } else {
    // 取整后的扣减也不能留下负用量。
    entry.stats.size_rounded = 0;
  }

  // 删除可传负数，覆盖已有对象时数量增量可以为零。
  if (((int64_t)(entry.stats.num_objects + objs_delta)) >= 0) {
    entry.stats.num_objects += objs_delta;
  } else {
    // 数量不足时同样归零，后续整份刷新可重新校准。
    entry.stats.num_objects = 0;
  }

  // 截断负值也视为已应用本地修正。
  return true;
}

// 根据缓存的键类型定位已有条目，完成本地修正后再通知后台同步。
template<class T>
void RGWQuotaCache<T>::adjust_stats(
  const rgw_owner &owner,
  const rgw_bucket &bucket,
  int objs_delta,
  uint64_t added_bytes,
  uint64_t removed_bytes)
{
  {
    // 在同一把缓存锁内查找和修改，避免与整体刷新交错写入。
    std::lock_guard l(stats_lock);
    RGWQuotaCacheStatsRef<T> rqcs_ref;
    // 桶缓存只修改目标桶这一项。
    if constexpr (std::is_same_v<T, rgw_bucket>) {
      rqcs_ref = stats_set.get(bucket);
    } else {
      // 所有者缓存把不同桶的变化归到同一个用户或账户。
      static_assert(std::is_same_v<T, rgw_owner>);
      rqcs_ref = stats_set.get(owner);
    }

    // 缺少基准时不创建只含本次变化的条目。
    if (rqcs_ref) {
      // 新旧大小分别传入，以兼顾原始与取整两种统计。
      update(*rqcs_ref, objs_delta, added_bytes, removed_bytes);
    }
  }
  // 即使没有缓存命中也要登记变更，先释放缓存锁再进入待同步表。
  data_modified(owner, bucket);
}

// 桶级缓存按当前索引布局读取该桶各对象类别的用量。
class RGWBucketStatsCache : public RGWQuotaCache<rgw_bucket> {
protected:
  // 首次获取时返回桶内各类别的合计统计。
  int fetch_stats_from_storage(
    const rgw_bucket& bucket,
    RGWStorageStats& stats,
    optional_yield y,
    const DoutPrefixProvider *dpp) override;

public:
  // 从驱动配置读取可保留的桶统计条目数。
  explicit RGWBucketStatsCache(rgw::sal::Driver* _driver)
    : RGWQuotaCache<rgw_bucket>(
        _driver,
        _driver->ctx()->_conf->rgw_bucket_quota_cache_size) {}

  // 提前刷新时将桶统计读取交给异步接口。
  int init_refresh(
    const rgw_bucket& bucket,
    boost::intrusive_ptr<RefCountedWaitObject> waiter,
    RGWQuotaCacheStats<rgw_bucket> &qs) override;
};

// 加载桶元数据，再从当前索引取得整桶统计。
int RGWBucketStatsCache::fetch_stats_from_storage(
  const rgw_bucket& _b,
  RGWStorageStats& stats,
  optional_yield y,
  const DoutPrefixProvider *dpp)
{
  std::unique_ptr<rgw::sal::Bucket> bucket;

  // 按桶键加载当前布局，不能仅凭桶名推断索引分片。
  int r = driver->load_bucket(dpp, _b, &bucket, y);
  // 加载失败交给上层识别记录不存在等情况。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "could not get bucket info for bucket=" << _b << " r=" << r << dendl;
    return r;
  }

  // 从零开始累加，无索引布局也使用这份空统计。
  stats = RGWStorageStats();

  // 选择当前使用的索引代次，避免混入其他代次的数据。
  const auto& index = bucket->get_info().get_current_index();
  // 无索引时没有分片统计可读，直接返回零用量。
  if (is_layout_indexless(index)) {
    return 0;
  }

  // 接收接口附带的版本信息，配额计算只消费分类统计。
  string bucket_ver;
  string master_ver;

  // 每个对象类别都有独立的容量与数量计数。
  map<RGWObjCategory, RGWStorageStats> bucket_stats;
  // 不限定单个分片，要求驱动汇集当前索引的分类用量。
  r = bucket->read_stats(dpp, y, index, RGW_NO_SHARD, &bucket_ver,
			 &master_ver, bucket_stats, nullptr);
  // 读取失败时不把部分分类结果作为完整桶统计。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "could not get bucket stats for bucket="
                           << _b.name << dendl;
    return r;
  }

  // 遍历返回的全部类别，分别累计两种字节数和对象数。
  for (const auto& pair : bucket_stats) {
    const RGWStorageStats& s = pair.second;

    // 保留后端逐对象取整的总和，不能对全桶原始大小只取整一次。
    stats.size += s.size;
    stats.size_rounded += s.size_rounded;
    stats.num_objects += s.num_objects;
  }

  return 0;
}

// 桶统计回调保留发起请求时的桶键和目标条目。
class BucketAsyncRefreshHandler : public rgw::sal::ReadStatsCB {
  // 借用缓存以调用统一的成功或失败处理。
  RGWBucketStatsCache* cache;
  // 回调对象释放前持有等待引用，使缓存析构能等到回调退出。
  boost::intrusive_ptr<RefCountedWaitObject> waiter;
  // 复制桶键，避免依赖发起函数的参数寿命。
  rgw_bucket bucket;
  // 这里借用条目引用，等待对象本身并不持有该条目的 LRU 引用。
  RGWQuotaCacheStats<rgw_bucket> &qs;
public:
  // 接收在途引用并绑定本次要回填的条目。
  BucketAsyncRefreshHandler(RGWBucketStatsCache* cache,
                            boost::intrusive_ptr<RefCountedWaitObject> waiter,
                            const rgw_bucket& bucket,
                            RGWQuotaCacheStats<rgw_bucket> &qs)
    : cache(cache),
      waiter(std::move(waiter)),
      bucket(bucket),
      qs(qs) {}

  // 后端给出最终读取结果后才决定是否替换快照。
  void handle_response(int r, const RGWStorageStats& stats) override {
    // 读取失败不使用返回的统计，也不进入成功通知路径。
    if (r < 0) {
      cache->async_refresh_fail(bucket);
      return;
    }

    // 由共享缓存逻辑负责更新时间和派发通知。
    cache->async_refresh_response(bucket, stats, qs);
  }
};


// 先同步确定索引布局，再按该布局提交异步统计请求。
int RGWBucketStatsCache::init_refresh(
  const rgw_bucket& bucket,
  boost::intrusive_ptr<RefCountedWaitObject> waiter,
  RGWQuotaCacheStats<rgw_bucket> &qs)
{
  std::unique_ptr<rgw::sal::Bucket> rbucket;

  const DoutPrefix dp(driver->ctx(), dout_subsys, "rgw bucket async refresh handler: ");
  // 此处没有沿用请求协程，加载桶信息仍在发起路径完成。
  int r = driver->load_bucket(&dp, bucket, &rbucket, null_yield);
  // 桶加载失败时还没有建立统计回调。
  if (r < 0) {
    ldpp_dout(&dp, 0) << "could not get bucket info for bucket=" << bucket << " r=" << r << dendl;
    return r;
  }

  ldpp_dout(&dp, 20) << "initiating async quota refresh for bucket=" << bucket << dendl;

  // 每次刷新重新选择当前代次，以适应桶索引布局变化。
  const auto& index = rbucket->get_info().get_current_index();
  // 无索引时直接返回成功，未提交读取，也不会经此路径通知等待者。
  if (is_layout_indexless(index)) {
    return 0;
  }

  // 把等待引用移入处理器，局部桶句柄无需由处理器持有。
  boost::intrusive_ptr handler = new BucketAsyncRefreshHandler(
      this, std::move(waiter), bucket, qs);

  // 将处理器移交给整桶异步读取，真正的回填发生在 handle_response。
  r = rbucket->read_stats_async(&dp, index, RGW_NO_SHARD, std::move(handler));
  // 提交错误返回给发起方，与稍后回调报告的读错误分开处理。
  if (r < 0) {
    ldpp_dout(&dp, 0) << "could not get bucket stats for bucket=" << bucket.name << dendl;
    return r;
  }

  return 0;
}

// 所有者缓存既维护请求使用的快照，也驱动桶变更同步和周期性全量核对。
class RGWOwnerStatsCache : public RGWQuotaCache<rgw_owner> {
  // 三个后台线程共用退出标志，条件变量只负责打断休眠。
  std::atomic<bool> down_flag = { false };
  // 共享锁用于查重，独占锁用于登记、换出以及停止桶同步线程。
  ceph::shared_mutex mutex = ceph::make_shared_mutex("RGWOwnerStatsCache");
  // 按桶合并多次写入，只保留同步所需的桶与所有者关系。
  map<rgw_bucket, rgw_owner> modified_buckets;

  /* thread, sync recent modified buckets info */
  // 周期性取走本进程记录的变更桶，逐桶更新所有者统计。
  class BucketsSyncThread : public Thread {
    // 从进程上下文读取同步间隔。
    CephContext *cct;
    // 借用所属缓存来交换批次、同步单桶并判断退出。
    RGWOwnerStatsCache *stats;

    // 这把锁只协调线程休眠和停止通知，不保护变更表。
    ceph::mutex lock = ceph::make_mutex("RGWOwnerStatsCache::BucketsSyncThread");
    // 等待超时或停止方唤醒，普通写入不会触发此条件变量。
    ceph::condition_variable cond;
  public:

    // 后台线程与创建它的所有者缓存共用驱动上下文。
    BucketsSyncThread(CephContext *_cct, RGWOwnerStatsCache *_s) : cct(_cct), stats(_s) {}

    // 进入线程后先处理一批变更，再按间隔休眠。
    void *entry() override {
      ldout(cct, 20) << "BucketsSyncThread: start" << dendl;

      // rgw_reshard_debug_interval is a DEV level configuration
      // option, so we can assume it won't change while the RGW server
      // is running, so we'll handle it once before we loop
      double sync_interval_factor = 1.0;
      const int64_t debug_interval = cct->_conf->rgw_reshard_debug_interval;
      if (debug_interval >= 1) {
	  constexpr double secs_per_day = 60 * 60 * 24;
	  sync_interval_factor = debug_interval / secs_per_day;

	  ldout(cct, 0) << "DEBUG: since the rgw_reshard_debug_interval is set at " <<
	    debug_interval << " the rgw_user_quota_bucket_sync_interval will be "
	    "multiplied by a factor of " << sync_interval_factor << dendl;
      }

      // 每轮使用新的空表接收变更，后续写入进入下一批。
      do {
        map<rgw_bucket, rgw_owner> buckets;

        // 锁内只交换容器，耗时的存储访问留到锁外。
        stats->swap_modified_buckets(buckets);

        // 每个桶在当前批次最多同步一次。
        for (const auto& [bucket, owner] : buckets) {
          ldout(cct, 20) << "BucketsSyncThread: sync owner=" << owner << " bucket=" << bucket << dendl;
          const DoutPrefix dp(cct, dout_subsys, "rgw bucket sync thread: ");
          // 后台线程不用请求协程，直接等待单桶同步结果。
          int r = stats->sync_bucket(owner, bucket, null_yield, &dp);
          // 失败只记日志并继续，本轮没有把失败桶重新放回变更表。
          if (r < 0) {
            ldout(cct, 0) << "WARNING: sync_bucket() returned r=" << r << dendl;
          }
        }

        // 处理完已取走的批次后再响应退出，跳过下一次休眠。
        if (stats->going_down()) {
          break;
	}

	// 每轮重新读取秒数，缩放后的等待时间至少为一秒。
	uint64_t wait_secs = cct->_conf->rgw_user_quota_bucket_sync_interval;
	wait_secs = std::max(uint64_t(1),
			     uint64_t(wait_secs * sync_interval_factor));

	// note: this will likely wait for the intended period of
	// time, but could wait for less
	// 等待时释放休眠锁，返回后再检查所属缓存的退出标志。
	std::unique_lock locker{lock};
	cond.wait_for(locker, std::chrono::seconds(wait_secs));
      } while (!stats->going_down());

      ldout(cct, 20) << "BucketsSyncThread: done" << dendl;

      return NULL;
    }

    // 唤醒可能正在休眠的线程，退出标志由缓存统一设置。
    void stop() {
      // 与等待方使用同一把锁，通知本身不会中断正在执行的桶同步。
      std::lock_guard l{lock};
      cond.notify_all();
    }
  };

  /*
   * thread, full sync all users stats periodically
   *
   * only sync non idle users or ones that never got synced before, this is needed so that
   * users that didn't have quota turned on before (or existed before the user objclass
   * tracked stats) need to get their backend stats up to date.
   */
  // 同一种线程分别扫描用户和账户元数据，逐个判断是否需要全量同步。
  class OwnerSyncThread : public Thread {
    // 周期间隔来自所属进程配置。
    CephContext *cct;
    // 线程借用缓存，停止时由缓存等待线程返回。
    RGWOwnerStatsCache *stats;
    // 固定本线程扫描的元数据段，避免用户与账户共用枚举游标。
    const std::string metadata_section;

    // 每个扫描线程独立协调休眠与唤醒。
    ceph::mutex lock = ceph::make_mutex("RGWOwnerStatsCache::OwnerSyncThread");
    // 用定时等待控制下一轮扫描，也允许停止时提前返回。
    ceph::condition_variable cond;
  public:

    // 构造时复制段名，整个线程生命周期都扫描同一类所有者。
    OwnerSyncThread(CephContext *_cct, RGWOwnerStatsCache *_s,
                    const std::string& metadata_section)
      : cct(_cct), stats(_s), metadata_section(metadata_section)
    {}

    // 启动即扫描一次，后续轮次之间按配置等待。
    void *entry() override {
      ldout(cct, 20) << "OwnerSyncThread: start" << dendl;
      do {
        const DoutPrefix dp(cct, dout_subsys, "rgw user sync thread: ");
        // 枚举整个元数据段，逐个所有者的错误由枚举函数内部消化。
        int ret = stats->sync_all_owners(&dp, metadata_section);
        // 本轮枚举失败不会终止线程，下一轮重新开始扫描。
        if (ret < 0) {
          ldout(cct, 5) << "ERROR: sync_all_owners() returned ret=" << ret << dendl;
        }

        // 已要求停止时不再进入定时等待。
        if (stats->going_down())
          break;

	// 等待期间让出休眠锁，停止方可取得它并通知本线程。
	std::unique_lock l{lock};
        // 全量扫描间隔以秒为单位，与单个所有者的最短重同步间隔分开。
        cond.wait_for(l, std::chrono::seconds(cct->_conf->rgw_user_quota_sync_interval));
      } while (!stats->going_down());
      ldout(cct, 20) << "OwnerSyncThread: done" << dendl;

      return NULL;
    }

    // 唤醒本段的扫描线程，运行中的枚举仍需自行检查退出状态。
    void stop() {
      // 通知只作用于本线程自己的条件变量。
      std::lock_guard l{lock};
      cond.notify_all();
    }
  };

  // TODO: AccountSyncThread and sync_all_accounts()

  // 负责最近变更桶的增量同步，未启用后台线程时为空。
  BucketsSyncThread* buckets_sync_thread = nullptr;
  // 独立扫描用户元数据段。
  OwnerSyncThread* user_sync_thread = nullptr;
  // 账户段复用所有者扫描实现，拥有独立线程。
  OwnerSyncThread* account_sync_thread = nullptr;
protected:
  // 读取已汇总的所有者统计作为配额检查的基准。
  int fetch_stats_from_storage(
    const rgw_owner& owner,
    RGWStorageStats& stats,
    optional_yield y,
    const DoutPrefixProvider *dpp) override;
  // 将单桶统计同步给所有者，再检查分片数量是否合适。
  int sync_bucket(
    const rgw_owner& owner,
    const rgw_bucket& bucket,
    optional_yield y,
    const DoutPrefixProvider *dpp);
  // 按活跃情况和上次全量同步时间决定是否遍历名下各桶。
  int sync_owner(
    const DoutPrefixProvider *dpp,
    const rgw_owner& owner,
    optional_yield y);
  // 分页访问指定元数据段的所有者键。
  int sync_all_owners(const DoutPrefixProvider *dpp,
                      const std::string& metadata_section);

  // 写后按桶去重登记，供最近变更同步线程消费。
  void data_modified(const rgw_owner& owner, const rgw_bucket &bucket) override;

  // 用调用方的空表接替当前变更表，交出整个待处理批次。
  void swap_modified_buckets(map<rgw_bucket, rgw_owner>& out) {
    // 独占期间阻止并发查重和插入，交换后新写入留待下一轮。
    std::unique_lock lock{mutex};
    modified_buckets.swap(out);
  }

  // 统一回收两类线程，具体类型提供各自的唤醒方法。
  template<class T> /* easier doing it as a template, Thread doesn't have ->stop() */
  void stop_thread(T **pthr) {
    T *thread = *pthr;
    // 未创建或已经回收的线程无需再次停止。
    if (!thread)
      return;

    // 先打断休眠，再等待线程结束，最后释放线程对象并清空指针。
    thread->stop();
    thread->join();
    delete thread;
    *pthr = NULL;
  }

public:
  // 复用桶缓存容量配置，后台同步是否开启由创建者指定。
  RGWOwnerStatsCache(rgw::sal::Driver* _driver, bool quota_threads)
    : RGWQuotaCache<rgw_owner>(_driver, _driver->ctx()->_conf->rgw_bucket_quota_cache_size)
  {
    // 关闭后台线程仍可按请求读取和修正缓存。
    if (quota_threads) {
      // 首先启动只处理变更桶的线程。
      buckets_sync_thread = new BucketsSyncThread(driver->ctx(), this);
      buckets_sync_thread->create("rgw_buck_st_syn");
      // 用户全量扫描使用用户元数据段。
      user_sync_thread = new OwnerSyncThread(driver->ctx(), this, "user");
      user_sync_thread->create("rgw_user_st_syn");
      // 账户全量扫描独立推进，不与用户共用扫描周期状态。
      account_sync_thread = new OwnerSyncThread(driver->ctx(), this, "account");
      account_sync_thread->create("rgw_acct_st_syn");
    }
  }
  // 在成员销毁前停止所有借用此缓存的后台线程。
  ~RGWOwnerStatsCache() override {
    stop();
  }

  // 把所有者汇总统计的异步读取交给驱动。
  int init_refresh(
    const rgw_owner& owner,
    boost::intrusive_ptr<RefCountedWaitObject> waiter,
    RGWQuotaCacheStats<rgw_owner> &qs) override;

  // 在批次边界和逐个处理所有者时读取原子退出标志。
  bool going_down() {
    return down_flag;
  }

  // 先发布退出请求，再逐一唤醒并等待三个线程结束。
  void stop() {
    // 各线程从等待中返回后依靠此标志退出循环。
    down_flag = true;
    {
      // 此处持有变更表独占锁直到桶线程退出，桶线程换出批次也需要此锁。
      std::unique_lock lock{mutex};
      stop_thread(&buckets_sync_thread);
    }
    // 离开变更表临界区后再等待用户和账户扫描线程。
    stop_thread(&user_sync_thread);
    stop_thread(&account_sync_thread);
  }
};

// 所有者异步回调把驱动返回的汇总值送回原缓存。
class OwnerAsyncRefreshHandler : public rgw::sal::ReadStatsCB {
  // 借用发起读取的所有者缓存。
  RGWOwnerStatsCache* cache;
  // 回调持有析构等待引用，释放时减少在途计数。
  boost::intrusive_ptr<RefCountedWaitObject> waiter;
  // 保存用户或账户键，完成时不依赖调用方栈上的对象。
  rgw_owner owner;
  // 目标条目是普通引用，和缓存的析构等待引用用途不同。
  RGWQuotaCacheStats<rgw_owner> &qs;
 public:
  // 移入等待引用并保留本次刷新的所有者和目标。
  OwnerAsyncRefreshHandler(RGWOwnerStatsCache* cache,
                           boost::intrusive_ptr<RefCountedWaitObject> waiter,
                           const rgw_owner& owner,
                          RGWQuotaCacheStats<rgw_owner> &qs)
      : cache(cache), waiter(std::move(waiter)), owner(owner), qs(qs)
  {}

  // 回调依据最终状态选择失败记录或成功发布。
  void handle_response(int r, const RGWStorageStats& stats) override;
};

// 构造所有者回调并提交汇总统计读取。
int RGWOwnerStatsCache::init_refresh(
  const rgw_owner& owner,
  boost::intrusive_ptr<RefCountedWaitObject> waiter,
  RGWQuotaCacheStats<rgw_owner> &qs)
{
  // 将在途引用转交给回调对象，避免提交函数返回后过早释放。
  boost::intrusive_ptr cb = new OwnerAsyncRefreshHandler(
      this, std::move(waiter), owner, qs);

  const DoutPrefix dp(driver->ctx(), dout_subsys, "rgw owner async refresh handler: ");
  ldpp_dout(&dp, 20) << "initiating async quota refresh for owner=" << owner << dendl;

  // 驱动接管回调，提交成功时缓存可能仍是旧值。
  int r = driver->load_stats_async(&dp, owner, std::move(cb));
  // 同步提交错误交回 get_stats，当前调用仍可走缓存读取路径。
  if (r < 0) {
    ldpp_dout(&dp, 0) << "could not read stats for owner=" << owner << dendl;
    return r;
  }

  return 0;
}

// 在驱动回调中区分读取失败和可发布的统计。
void OwnerAsyncRefreshHandler::handle_response(int r, const RGWStorageStats& stats)
{
  // 失败只调用记录钩子，未向等待者发送错误或完成信号。
  if (r < 0) {
    cache->async_refresh_fail(owner);
    return;
  }

  // 成功后按共享流程重置有效期并通知等待者。
  cache->async_refresh_response(owner, stats, qs);
}

// 首次检查直接读取所有者汇总，不在请求内遍历名下所有桶。
int RGWOwnerStatsCache::fetch_stats_from_storage(
  const rgw_owner& owner,
  RGWStorageStats& stats,
  optional_yield y,
  const DoutPrefixProvider *dpp)
{
  // 此处只消费统计值，两个时间戳留给后台全量同步判断。
  ceph::real_time synced; // ignored
  ceph::real_time updated; // ignored
  // 通过所有者键区分用户与账户，传递当前请求的让出上下文。
  int r = driver->load_stats(dpp, y, owner, stats, synced, updated);
  // 读取错误原样交回缓存层，由它单独处理记录不存在。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "could not read stats for owner " << owner << dendl;
    return r;
  }

  return 0;
}

// 同步变更桶的当前统计，随后按同步取得的对象数检查分片。
int RGWOwnerStatsCache::sync_bucket(const rgw_owner& owner, const rgw_bucket& b,
                                    optional_yield y, const DoutPrefixProvider *dpp)
{
  std::unique_ptr<rgw::sal::Bucket> bucket;

  // 用桶键重新加载元数据，实际同步由加载出的桶对象执行。
  int r = driver->load_bucket(dpp, b, &bucket, y);
  // 无法加载桶时跳过统计写入和分片检查。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "could not get bucket info for bucket=" << b << " r=" << r << dendl;
    return r;
  }

  // 保存同步得到的桶条目，供后续分片检查使用。
  RGWBucketEnt ent;
  // 将该桶用量同步到所有者统计，避免用进程内的估计值覆盖后端。
  r = bucket->sync_owner_stats(dpp, y, &ent);
  // 同步失败时不能用未填好的对象数判断是否调整分片。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: sync_owner_stats() for bucket=" << bucket << " returned " << r << dendl;
    return r;
  }

  // 分片检查错误也会传给线程，但不会回滚已完成的统计同步。
  return bucket->check_bucket_shards(dpp, ent.count, y);
}

// for account owners, we need to look up the tenant name by account id
// 全量列桶前先从所有者身份解析租户。
static int get_owner_tenant(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            rgw::sal::Driver* driver,
                            const rgw_owner& owner,
                            std::string& tenant)
{
  // 按所有者变体选择直接读取或查询账户元数据。
  return std::visit(fu2::overload(
      [&] (const rgw_user& user) {
        // 用户标识已经携带租户，无需额外读取。
        tenant = user.tenant;
        return 0;
      },
      [&] (const rgw_account_id& account) {
        // 账户标识只有编号，加载接口还要求接收属性和对象版本。
        RGWAccountInfo info;
        rgw::sal::Attrs attrs;
        RGWObjVersionTracker objv;
        // 按账户编号查询所属租户，不能把编号当作租户名。
        int ret = driver->load_account_by_id(dpp, y, account, info, attrs, objv);
        // 仅在查询成功后移交租户字符串，失败码由调用方处理。
        if (ret >= 0) {
          tenant = std::move(info.tenant);
        }
        return ret;
      }), owner);
}

// 对单个所有者检查是否需要重新汇总所有桶。
int RGWOwnerStatsCache::sync_owner(const DoutPrefixProvider *dpp,
                                   const rgw_owner& owner, optional_yield y)
{
  RGWStorageStats stats;
  // 分别记录全量同步和统计更新的时间，二者用于判断空闲状态。
  ceph::real_time last_stats_sync;
  ceph::real_time last_stats_update;

  // 同一次读取取得汇总值及时间戳，本次决策只使用时间戳。
  int ret = driver->load_stats(dpp, y, owner, stats, last_stats_sync, last_stats_update);
  // 没有可靠的同步时间就终止本次处理。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "ERROR: can't read owner stats: ret=" << ret << dendl;
    return ret;
  }

  // 禁止同步空闲所有者时，仅更新严格早于上次同步才跳过，相等仍继续判断。
  if (!driver->ctx()->_conf->rgw_user_quota_sync_idle_users &&
      last_stats_update < last_stats_sync) {
    ldpp_dout(dpp, 20) << "owner is idle, not doing a full sync (owner=" << owner << ")" << dendl;
    return 0;
  }

  // 以下次允许同步的最早时刻限制同一所有者的扫描频率。
  real_time when_need_full_sync = last_stats_sync;
  // 等待秒数从上次全量同步算起，不从最近一次对象写入算起。
  when_need_full_sync += make_timespan(driver->ctx()->_conf->rgw_user_quota_sync_wait_time);
  
  // check if enough time passed since last full sync
  // 尚未到期视为正常跳过，到达边界即可继续。
  if (when_need_full_sync > ceph::real_clock::now()) {
    return 0;
  }

  std::string tenant;
  // 取得列桶所需的租户范围，账户可能需要额外查询。
  ret = get_owner_tenant(dpp, y, driver, owner, tenant);
  // 解析失败直接上交，避免在错误租户范围内枚举。
  if (ret < 0) {
    return ret;
  }

  // 分页列桶并同步各桶统计，遍历完成后由该函数调用驱动结束汇总。
  ret = rgw_sync_all_stats(dpp, y, driver, owner, tenant);
  // 将全量同步错误交给外层扫描，已同步的桶不在这里回滚。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed user stats sync, ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 遍历一个元数据段，分开处理枚举错误和单个所有者的同步错误。
int RGWOwnerStatsCache::sync_all_owners(const DoutPrefixProvider *dpp,
                                        const std::string& metadata_section)
{
  void *handle;
  // 从空标记开始枚举，成功取得的句柄由本函数负责关闭。
  int ret = driver->meta_list_keys_init(dpp, metadata_section, string(), &handle);
  // 初始化失败没有可继续使用的枚举句柄。
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "ERROR: can't get key: ret=" << ret << dendl;
    return ret;
  }

  bool truncated;
  // 每页最多请求一千个所有者键。
  int max = 1000;

  // 每页使用新列表，进度保留在枚举句柄中。
  do {
    list<string> keys;
    // 读取下批键并让驱动指示是否还有后续页。
    ret = driver->meta_list_keys_next(dpp, handle, max, keys, &truncated);
    // 取页失败跳出循环，仍执行统一的句柄清理。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: lists_keys_next(): ret=" << ret << dendl;
      break;
    }
    // 停止标志只截断页内处理，外层是否继续取页仍由截断标志决定。
    for (list<string>::iterator iter = keys.begin();
         iter != keys.end() && !going_down(); 
         ++iter) {
      // 将元数据键解析为用户或账户身份。
      const rgw_owner owner = parse_owner(*iter);
      ldpp_dout(dpp, 20) << "RGWOwnerStatsCache: sync owner=" << owner << dendl;
      // 后台逐个检查是否需要同步，未到期也会返回成功。
      int r = sync_owner(dpp, owner, null_yield);
      // 单个所有者失败不覆盖分页返回值，继续检查本页其余键。
      if (r < 0) {
        ldpp_dout(dpp, 5) << "ERROR: sync_owner() failed, owner=" << owner
            << " ret=" << r << dendl;
        /* continuing to next owner */
        continue;
      }
    }
  } while (truncated);

  // 正常读完或中途取页失败都要释放枚举资源。
  driver->meta_list_keys_complete(handle);
  // 返回枚举结果，不汇总各所有者的同步错误。
  return ret;
}

// 按桶合并重复变更，同一批无需为每次写入都访问后端。
void RGWOwnerStatsCache::data_modified(const rgw_owner& owner, const rgw_bucket& bucket)
{
  /* racy, but it's ok */
  // 先在共享锁下查询，已登记的热点桶可避免独占写锁。
  mutex.lock_shared();
  bool need_update = modified_buckets.find(bucket) == modified_buckets.end();
  // 释放读锁后同步线程可能换出整批，此次判断只反映查询瞬间。
  mutex.unlock_shared();

  // 仅观察到缺项时再取独占锁。
  if (need_update) {
    std::unique_lock lock{mutex};
    // 不再复查，竞争登记同一桶时后一次赋值覆盖原映射。
    modified_buckets[bucket] = owner;
  }
}


// 无状态比较策略只判断单项是否超限，启用开关由处理器检查。
class RGWQuotaInfoApplier {
  /* NOTE: no non-static field allowed as instances are supposed to live in
   * the static memory only. */
protected:
  // 仅由具体比较策略构造基类。
  RGWQuotaInfoApplier() = default;

public:
  // 策略通过公共基类提供虚析构接口。
  virtual ~RGWQuotaInfoApplier() {}

  // 用与当前统计一致的字节口径判断写入后的预计总量。
  virtual bool is_size_exceeded(const DoutPrefixProvider *dpp,
                                const char * const entity,
                                const RGWQuotaInfo& qinfo,
                                const RGWStorageStats& stats,
                                const uint64_t size) const = 0;

  // 对象数按预计新增数量判断，与字节是否取整无关。
  virtual bool is_num_objs_exceeded(const DoutPrefixProvider *dpp,
                                    const char * const entity,
                                    const RGWQuotaInfo& qinfo,
                                    const RGWStorageStats& stats,
                                    const uint64_t num_objs) const = 0;

  // 按当前配额的比较口径返回共享实例。
  static const RGWQuotaInfoApplier& get_instance(const RGWQuotaInfo& qinfo);
};

// 默认策略以逐对象向上取整后的容量计费。
class RGWQuotaInfoDefApplier : public RGWQuotaInfoApplier {
public:
  // 将待写对象取整后与已有取整总量相加。
  bool is_size_exceeded(const DoutPrefixProvider *dpp, const char * const entity,
                                const RGWQuotaInfo& qinfo,
                                const RGWStorageStats& stats,
                                const uint64_t size) const override;

  // 只在预计数量严格超过上限时拒绝。
  bool is_num_objs_exceeded(const DoutPrefixProvider *dpp, const char * const entity,
                                    const RGWQuotaInfo& qinfo,
                                    const RGWStorageStats& stats,
                                    const uint64_t num_objs) const override;
};

// 原始大小策略直接按未取整的计费字节比较。
class RGWQuotaInfoRawApplier : public RGWQuotaInfoApplier {
public:
  // 新增字节与已有原始字节使用相同单位。
  bool is_size_exceeded(const DoutPrefixProvider *dpp, const char * const entity,
                                const RGWQuotaInfo& qinfo,
                                const RGWStorageStats& stats,
                                const uint64_t size) const override;

  // 切换容量口径不改变数量上限的含义。
  bool is_num_objs_exceeded(const DoutPrefixProvider *dpp, const char * const entity,
                                    const RGWQuotaInfo& qinfo,
                                    const RGWStorageStats& stats,
                                    const uint64_t num_objs) const override;
};


// 默认容量检查以每个对象的 4 KiB 取整值为单位累加字节。
bool RGWQuotaInfoDefApplier::is_size_exceeded(const DoutPrefixProvider *dpp,
                                              const char * const entity,
                                              const RGWQuotaInfo& qinfo,
                                              const RGWStorageStats& stats,
                                              const uint64_t size) const
{
  // 负上限跳过容量检查，零上限仍参与比较。
  if (qinfo.max_size < 0) {
    /* The limit is not enabled. */
    return false;
  }

  // 已有用量取逐对象取整后的合计值。
  const uint64_t cur_size = stats.size_rounded;
  // 本次大小单独向上取整，例如一字节计为 4096 字节。
  const uint64_t new_size = rgw_rounded_objsize(size);

  // 预计总量恰好等于上限仍通过，只有严格超出才拒绝。
  if (std::cmp_greater(cur_size + new_size, qinfo.max_size)) {
    ldpp_dout(dpp, 10) << "quota exceeded: stats.size_rounded=" << stats.size_rounded
             << " size=" << new_size << " "
             << entity << "_quota.max_size=" << qinfo.max_size << dendl;
    return true;
  }

  return false;
}

// 默认策略在当前对象数上加调用方预计新增的个数。
bool RGWQuotaInfoDefApplier::is_num_objs_exceeded(const DoutPrefixProvider *dpp,
                                                  const char * const entity,
                                                  const RGWQuotaInfo& qinfo,
                                                  const RGWStorageStats& stats,
                                                  const uint64_t num_objs) const
{
  // 数量上限为负时仍可由容量上限约束写入。
  if (qinfo.max_objects < 0) {
    /* The limit is not enabled. */
    return false;
  }

  // 新增数为零时仍会发现已有数量超过上限的情况。
  if (std::cmp_greater(stats.num_objects + num_objs, qinfo.max_objects)) {
    ldpp_dout(dpp, 10) << "quota exceeded: stats.num_objects=" << stats.num_objects
             << " " << entity << "_quota.max_objects=" << qinfo.max_objects
             << dendl;
    return true;
  }

  return false;
}

// 原始口径不为小对象补齐至 4 KiB。
bool RGWQuotaInfoRawApplier::is_size_exceeded(const DoutPrefixProvider *dpp,
                                              const char * const entity,
                                              const RGWQuotaInfo& qinfo,
                                              const RGWStorageStats& stats,
                                              const uint64_t size) const
{
  // 负容量上限直接放行这一项。
  if (qinfo.max_size < 0) {
    /* The limit is not enabled. */
    return false;
  }

  // 选择未取整的累计字节以匹配传入大小。
  const uint64_t cur_size = stats.size;

  // 本次计费字节直接相加，达到上限仍允许通过。
  if (std::cmp_greater(cur_size + size, qinfo.max_size)) {
    ldpp_dout(dpp, 10) << "quota exceeded: stats.size=" << stats.size
             << " size=" << size << " "
             << entity << "_quota.max_size=" << qinfo.max_size << dendl;
    return true;
  }

  return false;
}

// 原始口径同样按对象个数判断，不从对象大小推算数量。
bool RGWQuotaInfoRawApplier::is_num_objs_exceeded(const DoutPrefixProvider *dpp,
                                                  const char * const entity,
                                                  const RGWQuotaInfo& qinfo,
                                                  const RGWStorageStats& stats,
                                                  const uint64_t num_objs) const
{
  // 负数解除数量限制，零不表示关闭。
  if (qinfo.max_objects < 0) {
    /* The limit is not enabled. */
    return false;
  }

  // 预计总数超过上限才报告超额。
  if (std::cmp_greater(stats.num_objects + num_objs, qinfo.max_objects)) {
    ldpp_dout(dpp, 10) << "quota exceeded: stats.num_objects=" << stats.num_objects
             << " " << entity << "_quota.max_objects=" << qinfo.max_objects
             << dendl;
    return true;
  }

  return false;
}

// 为每份配额独立选取比较方式，桶和所有者可使用不同口径。
const RGWQuotaInfoApplier& RGWQuotaInfoApplier::get_instance(
  const RGWQuotaInfo& qinfo)
{
  // 两个静态实例不保存请求数据，可由并发检查复用。
  static RGWQuotaInfoDefApplier default_qapplier;
  static RGWQuotaInfoRawApplier raw_qapplier;

  // 显式要求原始大小时才绕过默认的逐对象取整。
  if (qinfo.check_on_raw) {
    return raw_qapplier;
  } else {
    return default_qapplier;
  }
}


// 把桶与所有者两套缓存接入写前检查和写后修正。
class RGWQuotaHandlerImpl : public RGWQuotaHandler {
  // 借用驱动访问当前网关配置和上下文。
  rgw::sal::Driver* driver;
  // 单桶统计按桶键隔离。
  RGWBucketStatsCache bucket_stats_cache;
  // 所有者统计跨桶累计，同时管理后台同步线程。
  RGWOwnerStatsCache owner_stats_cache;

  // 在给定快照上依次判断数量与容量，范围名称只用于日志。
  int check_quota(const DoutPrefixProvider *dpp,
                  const char * const entity,
                  const RGWQuotaInfo& quota,
                  const RGWStorageStats& stats,
                  const uint64_t num_objs,
                  const uint64_t size) {
    // 本层配额关闭时忽略其残留的上限值。
    if (!quota.enabled) {
      return 0;
    }

    // 同一范围内的两项判断共用选定的比较策略。
    const auto& quota_applier = RGWQuotaInfoApplier::get_instance(quota);

    ldpp_dout(dpp, 20) << entity
                            << " quota: max_objects=" << quota.max_objects
                            << " max_size=" << quota.max_size << dendl;


    // 数量先超限时直接返回配额错误，不再计算新增容量。
    if (quota_applier.is_num_objs_exceeded(dpp, entity, quota, stats, num_objs)) {
      return -ERR_QUOTA_EXCEEDED;
    }

    // 容量超限与数量超限向调用方返回同一错误码。
    if (quota_applier.is_size_exceeded(dpp, entity, quota, stats, size)) {
      return -ERR_QUOTA_EXCEEDED;
    }

    ldpp_dout(dpp, 20) << entity << " quota OK:"
                            << " stats.num_objects=" << stats.num_objects
                            << " stats.size=" << stats.size << dendl;
    return 0;
  }
public:
  // 两套缓存共用驱动，线程开关只交给所有者缓存。
  RGWQuotaHandlerImpl(rgw::sal::Driver* _driver, bool quota_threads) : driver(_driver),
                                    bucket_stats_cache(_driver),
                                    owner_stats_cache(_driver, quota_threads) {}

  // 依次检查启用的桶和所有者配额，成功不会为后续写入预扣额度。
  int check_quota(const DoutPrefixProvider *dpp,
                  const rgw_owner& owner,
                  const rgw_bucket& bucket,
                  const RGWQuota& quota,
                  uint64_t num_objs,
                  uint64_t size, optional_yield y) override {

    // 两层均关闭时无需访问缓存或后端。
    if (!quota.bucket_quota.enabled && !quota.user_quota.enabled) {
      return 0;
    }

    /*
     * we need to fetch bucket stats if the user quota is enabled, because
     * the whole system relies on us periodically updating the user's bucket
     * stats in the user's header, this happens in get_stats() if we actually
     * fetch that info and not rely on cached data
     */

    const DoutPrefix dp(driver->ctx(), dout_subsys, "rgw quota handler: ");
    // 此处只在桶配额开启时取桶统计，单独开启所有者配额会跳过这一段。
    if (quota.bucket_quota.enabled) {
      RGWStorageStats bucket_stats;
      // 用桶键取得当前快照，未命中可能需要读取桶索引。
      int ret = bucket_stats_cache.get_stats(bucket, bucket_stats, y, &dp);
      // 统计读取失败按原错误返回，不能等同于超额。
      if (ret < 0) {
        return ret;
      }
      // 先按桶上限判断预计增量，失败时省去所有者查询。
      ret = check_quota(dpp, "bucket", quota.bucket_quota, bucket_stats, num_objs, size);
      // 桶已超额时无需再检查第二层。
      if (ret < 0) {
        return ret;
      }
    }

    // 所有者配额独立启用，用户和账户都走这一分支。
    if (quota.user_quota.enabled) {
      RGWStorageStats owner_stats;
      // 按桶所有者取得跨桶用量，不能用请求发起人的身份代替。
      int ret = owner_stats_cache.get_stats(owner, owner_stats, y, &dp);
      // 无法取得汇总统计时中止本次准入判断。
      if (ret < 0) {
        return ret;
      }
      // 将同一笔增量与所有者上限比较，日志中的 user 也可能指账户。
      ret = check_quota(dpp, "user", quota.user_quota, owner_stats, num_objs, size);
      // 即使桶有余量，所有者超额仍会拒绝本次请求。
      if (ret < 0) {
        return ret;
      }
    }
    return 0;
  }

  // 用驱动报告的实际变化依次修正两套缓存，两次更新各自加锁。
  void update_stats(const rgw_owner& owner, rgw_bucket& bucket, int obj_delta, uint64_t added_bytes, uint64_t removed_bytes) override {
    // 先更新桶快照，覆盖写可能只改变字节数。
    bucket_stats_cache.adjust_stats(owner, bucket, obj_delta, added_bytes, removed_bytes);
    // 再修正跨桶总量并登记待同步桶，这一步不负责发布对象索引。
    owner_stats_cache.adjust_stats(owner, bucket, obj_delta, added_bytes, removed_bytes);
  }
}; // class RGWQuotaHandlerImpl


// 为驱动创建配额处理器，由调用方决定是否启用周期同步。
RGWQuotaHandler *RGWQuotaHandler::generate_handler(rgw::sal::Driver* driver, bool quota_threads)
{
  return new RGWQuotaHandlerImpl(driver, quota_threads);
}

// 经虚析构释放实现，等待线程和在途统计回调收尾。
void RGWQuotaHandler::free_handler(RGWQuotaHandler *handler)
{
  delete handler;
}


// 应用单桶默认值，配置为负的项保留传入值。
void rgw_apply_default_bucket_quota(RGWQuotaInfo& quota, const ConfigProxy& conf)
{
  // 非负对象上限会开启配额，即使允许的对象数为零。
  if (conf->rgw_bucket_default_quota_max_objects >= 0) {
    quota.max_objects = conf->rgw_bucket_default_quota_max_objects;
    quota.enabled = true;
  }
  // 容量独立按字节配置，不依赖数量上限是否存在。
  if (conf->rgw_bucket_default_quota_max_size >= 0) {
    quota.max_size = conf->rgw_bucket_default_quota_max_size;
    quota.enabled = true;
  }
}

// 从用户默认配置填入跨桶限制，未配置的项不重置。
void rgw_apply_default_user_quota(RGWQuotaInfo& quota, const ConfigProxy& conf)
{
  // 有效的用户对象总数上限会同时开启检查。
  if (conf->rgw_user_default_quota_max_objects >= 0) {
    quota.max_objects = conf->rgw_user_default_quota_max_objects;
    quota.enabled = true;
  }
  // 用户容量上限按字节直接写入，零也会启用检查。
  if (conf->rgw_user_default_quota_max_size >= 0) {
    quota.max_size = conf->rgw_user_default_quota_max_size;
    quota.enabled = true;
  }
}

// 账户使用单独的默认上限，沿用同一份配额结构。
void rgw_apply_default_account_quota(RGWQuotaInfo& quota, const ConfigProxy& conf)
{
  // 仅非负配置覆盖账户对象数并开启检查。
  if (conf->rgw_account_default_quota_max_objects >= 0) {
    quota.max_objects = conf->rgw_account_default_quota_max_objects;
    quota.enabled = true;
  }
  // 账户字节上限可单独启用，负值不关闭已有检查。
  if (conf->rgw_account_default_quota_max_size >= 0) {
    quota.max_size = conf->rgw_account_default_quota_max_size;
    quota.enabled = true;
  }
}

void RGWQuotaInfo::dump(Formatter *f) const
{
  f->dump_bool("enabled", enabled);
  f->dump_bool("check_on_raw", check_on_raw);

  f->dump_int("max_size", max_size);
  f->dump_int("max_size_kb", rgw_rounded_kb(max_size));
  f->dump_int("max_objects", max_objects);
}

std::list<RGWQuotaInfo> RGWQuotaInfo::generate_test_instances()
{
  std::list<RGWQuotaInfo> o;
  o.emplace_back();
  o.emplace_back();
  o.back().enabled = true;
  o.back().check_on_raw = true;
  o.back().max_size = 1024;
  o.back().max_objects = 1;
  return o;
}

// 解析 JSON 配额时优先采用精确字节字段，兼容旧版容量表示。
void RGWQuotaInfo::decode_json(JSONObj *obj)
{
  // 只有缺少字节字段时才尝试旧单位，避免重复换算。
  if (false == JSONDecoder::decode_json("max_size", max_size, obj)) {
    /* We're parsing an older version of the struct. */
    int64_t max_size_kb = 0;

    // 旧字段以 KiB 表示，换算为内部字节值后再参与比较。
    JSONDecoder::decode_json("max_size_kb", max_size_kb, obj);
    max_size = max_size_kb * 1024;
  }
  // 对象数量无需按容量单位换算。
  JSONDecoder::decode_json("max_objects", max_objects, obj);

  // 分别读取容量比较口径和整份配额的启用开关。
  JSONDecoder::decode_json("check_on_raw", check_on_raw, obj);
  JSONDecoder::decode_json("enabled", enabled, obj);
}

