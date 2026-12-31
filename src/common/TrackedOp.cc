// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 * Copyright 2013 Inktank
 */

#include "TrackedOp.h"
#include "common/debug.h"
#include "common/histogram.h"
#include "common/Formatter.h"
#include "common/perf_counters.h" // for class PerfCountersBuilder
#include "common/StackStringStream.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#include <shared_mutex> // for std::shared_lock
#include <sstream>

#define dout_context cct
#define dout_subsys ceph_subsys_optracker
#undef dout_prefix
#define dout_prefix _prefix(_dout)

using std::list;
using std::make_pair;
using std::ostream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;

using ceph::Formatter;

static ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "-- op tracker -- ";
}

// 停止取批并放弃仍在共享队列中的历史请求。
void OpHistoryServiceThread::break_thread() {
  // 用与入队和交换相同的自旋锁串行化停机操作。
  queue_spinlock.lock();
  // 清空时归还队列持有的强引用，已取走的批次不在其中。
  _external_queue.clear();
  // 在释放锁前发布退出标志，供下一轮取批检查。
  _break_thread = true;
  queue_spinlock.unlock();
}

// 单个后台线程轮询接收队列，在锁外建立历史索引。
void* OpHistoryServiceThread::entry() {
  // 空闲退避以微秒计，初始等待一毫秒。
  int sleep_time = 1000;
  // 本地队列独占已取出的批次，生产者继续向共享队列追加。
  list<pair<utime_t, TrackedOpRef>> internal_queue;
  while (1) {
    // 每轮先持锁检查停机，再决定是否接管新批次。
    queue_spinlock.lock();
    // 看到退出标志先解锁再结束，不再交换队列。
    if (_break_thread) {
      queue_spinlock.unlock();
      break;
    }
    // 交换链表即可整批接管引用，无需在自旋锁内逐项复制。
    internal_queue.swap(_external_queue);
    queue_spinlock.unlock();
    // 空批次在锁外休眠，生产者入队不主动唤醒此线程。
    if (internal_queue.empty()) {
      usleep(sleep_time);
      // 先比较再乘四，六万四千微秒还会增长到二十五万六千微秒。
      if (sleep_time < 128000) {
        sleep_time <<= 2;
      }
    } else {
      // 一旦取到请求就把下次空闲等待恢复到一毫秒。
      sleep_time = 1000;
    }

    // 按本地队列顺序逐项登记，处理完再检查下一批。
    while (!internal_queue.empty()) {
      pair<utime_t, TrackedOpRef> op = internal_queue.front();
      // 使用移交时记录的时间清理历史，后台排队延迟不计入该时间点。
      _ophistory->_insert_delayed(op.first, op.second);
      // 插入返回后释放队首引用，已保留的索引各自持有引用。
      internal_queue.pop_front();
    }
  }
  return nullptr;
}

// 在消费线程启动前备齐历史对象及其计数器。
OpHistory::OpHistory(CephContext *c) : cct(c), opsvc(this) {
  PerfCountersBuilder b(cct, "trackedop",
                             l_trackedop_slow_op_first, l_trackedop_slow_op_last);
  b.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  b.add_u64_counter(l_trackedop_slow_op_count, "slow_ops_count",
					       "Number of operations taking over ten seconds");

  // 由历史对象拥有计数器并向上下文登记借用指针。
  logger.reset(b.create_perf_counters());
  cct->get_perfcounters_collection()->add(logger.get());

  // 线程从这里开始可能回调当前对象。
  opsvc.create("OpHistorySvc");
}

// 析构要求历史引用已经清空，再注销计数器。
OpHistory::~OpHistory() {
  ceph_assert(arrived.empty());
  ceph_assert(duration.empty());
  ceph_assert(slow_op.empty());
  // 必须先从上下文集合移除指针，随后才能销毁计数器对象。
  if(logger) {
    cct->get_perfcounters_collection()->remove(logger.get());
    logger.reset();
  }
}

// 关闭历史接收并回收后台线程及各索引的强引用。
void OpHistory::on_shutdown()
{
  // 原子交换只让首个调用者继续，重复调用不再等待线程。
  if (shutdown.exchange(true)) {   // idempotent; join is reached exactly once
    return;
  }
  // 通知线程停止取批并释放共享队列中尚未处理的引用。
  opsvc.break_thread();
  // 先等待已启动线程返回，再拿历史锁，避免阻塞其最后一次插入。
  if (opsvc.is_started()) {
    opsvc.join();
  }
  // 在同一临界区清空三个索引，各自释放所持的请求引用。
  std::lock_guard history_lock(ops_history_lock);
  arrived.clear();
  duration.clear();
  slow_op.clear();
}

// 后台消费者将一条完成请求纳入多个排序索引。
void OpHistory::_insert_delayed(const utime_t& now, TrackedOpRef op)
{
  // 一把锁覆盖建索引和淘汰，防止读取方看到只更新了一部分的历史。
  std::lock_guard history_lock(ops_history_lock);
  // 请求取到本地批次后仍可能遇到停机，此时放弃登记。
  if (shutdown)
    return;
  // 完成事件固定耗时，后面可用同一耗时和引用组合删除索引项。
  double opduration = op->get_duration();
  // 普通历史同时按耗时和开始时刻排序。
  duration.insert(make_pair(opduration, op));
  arrived.insert(make_pair(op->get_initiated(), op));
  // 达到秒数门槛时另持一份引用并累计慢请求次数。
  if (opduration >= history_slow_op_threshold.load()) {
    slow_op.insert(make_pair(op->get_initiated(), op));
    logger->inc(l_trackedop_slow_op_count);
  }
  // 每次登记都按传入的移交时刻和当前容量执行淘汰。
  cleanup(now);
}

// 调用方持有历史锁，普通历史的两个索引必须成对删除。
void OpHistory::cleanup(utime_t now)
{
  // 从最早开始的请求查起，年龄严格超过保留秒数才过期。
  while (arrived.size() &&
	 (now - arrived.begin()->first >
	  (double)(history_duration.load()))) {
    // 先借仍有效的起始索引项构造耗时键。
    duration.erase(make_pair(
	arrived.begin()->second->get_duration(),
	arrived.begin()->second));
    // 对应耗时项已移除，再释放起始索引所持的引用。
    arrived.erase(arrived.begin());
  }

  // 普通历史超量时优先淘汰耗时最短者，与按时间过期的顺序不同。
  while (duration.size() > history_size.load()) {
    // 以同一请求的发起时间查删另一索引，再移除耗时项。
    arrived.erase(make_pair(
	duration.begin()->second->get_initiated(),
	duration.begin()->second));
    duration.erase(duration.begin());
  }

  // 慢请求独立按容量淘汰最早项，不随普通历史过期而删除。
  while (slow_op.size() > history_slow_op_size.load()) {
    slow_op.erase(make_pair(
	slow_op.begin()->second->get_initiated(),
	slow_op.begin()->second));
  }
}

void OpHistory::dump_ops(utime_t now, Formatter *f, set<string> filters, bool by_duration)
{
  std::lock_guard history_lock(ops_history_lock);
  cleanup(now);
  f->open_object_section("op_history");
  f->dump_int("size", history_size.load());
  f->dump_int("duration", history_duration.load());
  {
    f->open_array_section("ops");
    auto dump_fn = [&f, &now, &filters](auto begin_iter, auto end_iter) {
      for (auto i=begin_iter; i!=end_iter; ++i) {
	if (!i->second->filter_out(filters))
	  continue;
	f->open_object_section("op");
	i->second->dump(now, f, OpTracker::default_dumper);
	f->close_section();
      }
    };

    if (by_duration) {
      dump_fn(duration.rbegin(), duration.rend());
    } else {
      dump_fn(arrived.begin(), arrived.end());
    }
    f->close_section();
  }
  f->close_section();
}

// 每个分片独立维护链表与便于跨分片汇总的计数。
struct ShardedTrackingData {
  // 互斥保护节点链接、摘除和遍历取引用。
  ceph::mutex ops_in_flight_lock_sharded;
  // 链表借用请求内嵌节点，不持有额外强引用。
  TrackedOp::tracked_op_list_t ops_in_flight_sharded;
  // 原子计数允许汇总时不遍历链表，也不取得各分片锁。
  std::atomic<uint64_t> ops_in_flight_count{0};
  // 为每个分片构造独立命名的互斥锁。
  explicit ShardedTrackingData(const char* lock_name)
    : ops_in_flight_lock_sharded(ceph::make_mutex(lock_name)) {}
};

// 构造固定数量的分片，历史对象随跟踪器一同初始化。
OpTracker::OpTracker(CephContext *cct_, bool tracking, uint32_t num_shards):
  seq(0),
  history(cct_),
  num_optracker_shards(num_shards),
  complaint_time(0), log_threshold(0),
  tracking_enabled(tracking),
  cct(cct_) {
    // 按下标依次分配，注册与注销都以同一取模规则查表。
    for (uint32_t i = 0; i < num_optracker_shards; i++) {
      char lock_name[34] = {0};
      snprintf(lock_name, sizeof(lock_name), "%s:%" PRIu32, "OpTracker::ShardedLock", i);
      // 每个分片单独分配，指针所有权交由跟踪器保存。
      ShardedTrackingData* one_shard = new ShardedTrackingData(lock_name);
      sharded_in_flight_list.push_back(one_shard);
    }
}

// 析构先结束历史工作，再释放仅用于挂链的分片。
OpTracker::~OpTracker() {
  // NOTE: on_shutdown() must be called before OpTracker destruction.
  // This ensures the OpHistory service thread is stopped and all tracked
  // operations are properly cleared before the OpTracker is destroyed.
  // See usages in OSD::shutdown(), Monitor::shutdown(), MDSRank::~MDSRank(),
  // and DaemonServer::~DaemonServer() for examples. This addition is a failsafe
  // 再次调用可覆盖未显式关闭的情况，已停机时直接返回。
  history.on_shutdown();

  // 从末尾逐片销毁，此时外部应已停止并发访问。
  while (!sharded_in_flight_list.empty()) {
    ShardedTrackingData* sdata = sharded_in_flight_list.back();
    ceph_assert(NULL != sdata);
    // 残留节点只需脱链，链表本身没有业务引用可归还。
    while (!sdata->ops_in_flight_sharded.empty()) {
      {
        // 在对应分片锁下修改侵入式链表链接。
        std::lock_guard locker(sdata->ops_in_flight_lock_sharded);
        sdata->ops_in_flight_sharded.pop_back();
      }
    }
    // 确认已无挂链节点后删除分片，再移除指针槽。
    ceph_assert((sharded_in_flight_list.back())->ops_in_flight_sharded.empty());
    delete sharded_in_flight_list.back();
    sharded_in_flight_list.pop_back();
  }
}

bool OpTracker::dump_historic_ops(Formatter *f, bool by_duration, set<string> filters)
{
  if (!tracking_enabled)
    return false;

  std::shared_lock l{lock};
  utime_t now = ceph_clock_now();
  history.dump_ops(now, f, filters, by_duration);
  return true;
}

void OpHistory::dump_slow_ops(utime_t now, Formatter *f, set<string> filters)
{
  std::lock_guard history_lock(ops_history_lock);
  cleanup(now);
  f->open_object_section("OpHistory slow ops");
  f->dump_int("num to keep", history_slow_op_size.load());
  f->dump_float("threshold to keep", history_slow_op_threshold.load());
  {
    f->open_array_section("Ops");
    for ([[maybe_unused]] const auto& [t, op] : slow_op) {
      if (!op->filter_out(filters))
        continue;
      f->open_object_section("Op");
      op->dump(now, f, OpTracker::default_dumper);
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
}

bool OpTracker::dump_historic_slow_ops(Formatter *f, set<string> filters)
{
  if (!tracking_enabled)
    return false;

  std::shared_lock l{lock};
  utime_t now = ceph_clock_now();
  history.dump_slow_ops(now, f, filters);
  return true;
}

bool OpTracker::dump_ops_in_flight(Formatter *f, bool print_only_blocked, set<string> filters, bool count_only, dumper lambda)
{
  if (!tracking_enabled)
    return false;

  std::shared_lock l{lock};
  f->open_object_section("ops_in_flight"); // overall dump
  uint64_t total_ops_in_flight = 0;

  if (!count_only) {
    f->open_array_section("ops"); // list of TrackedOps
  }

  utime_t now = ceph_clock_now();
  for (uint32_t i = 0; i < num_optracker_shards; i++) {
    ShardedTrackingData* sdata = sharded_in_flight_list[i];
    ceph_assert(NULL != sdata); 
    std::lock_guard locker(sdata->ops_in_flight_lock_sharded);
    for (auto& op : sdata->ops_in_flight_sharded) {
      if (print_only_blocked && (now - op.get_initiated() <= complaint_time))
        break;
      if (!op.filter_out(filters))
        continue;
      
      if (!count_only) {
        f->open_object_section("op");
        op.dump(now, f, lambda);
        f->close_section(); // this TrackedOp
      }

      total_ops_in_flight++;
    }
  }

  if (!count_only) {
    f->close_section(); // list of TrackedOps
  }

  if (print_only_blocked) {
    f->dump_float("complaint_time", complaint_time);
    f->dump_int("num_blocked_ops", total_ops_in_flight);
  } else {
    f->dump_int("num_ops", total_ops_in_flight);
  }
  f->close_section(); // overall dump
  return true;
}

// 汇总各分片在途数量，结果不代表同一时刻的全局快照。
uint64_t OpTracker::get_num_ops_in_flight()
{
  // 跟踪关闭时直接返回零，即使旧请求还在退出。
  if (!tracking_enabled)
    return 0;

  // 共享锁允许其他注册者并行进入。
  std::shared_lock l{lock};
  uint64_t total_ops_in_flight = 0;
  // 每个分片只读取计数，无需遍历请求对象。
  for (uint32_t i = 0; i < num_optracker_shards; ++i) {
    ShardedTrackingData* sdata = sharded_in_flight_list[i];
    ceph_assert(nullptr != sdata);
    // 宽松读取只用于求和，不据此读取链表内容。
    total_ops_in_flight += sdata->ops_in_flight_count.load(std::memory_order_relaxed);
  }
  return total_ops_in_flight;
}

// 为新请求分配序号并挂到唯一的在途分片。
bool OpTracker::register_inflight_op(TrackedOp *i)
{
  // 开关关闭时不分配序号，调用方保留未跟踪状态。
  if (!tracking_enabled)
    return false;

  // 先取得跟踪器共享锁，再取得目标分片互斥锁。
  std::shared_lock l{lock};
  // 原子递增让并行注册者取得各自的序号。
  uint64_t current_seq = ++seq;
  // 按固定分片数轮转分配，分片数不能为零。
  uint32_t shard_index = current_seq % num_optracker_shards;
  ShardedTrackingData* sdata = sharded_in_flight_list[shard_index];
  ceph_assert(NULL != sdata);
  {
    // 锁内完成挂链、记下序号和增加计数，避免遍历者看到中间步骤。
    std::lock_guard locker(sdata->ops_in_flight_lock_sharded);
    sdata->ops_in_flight_sharded.push_back(*i);
    // 请求保存原序号，注销时无需搜索所有分片。
    i->seq = current_seq;
    // 链表访问由分片锁同步，计数只需原子加一。
    sdata->ops_in_flight_count.fetch_add(1, std::memory_order_relaxed);
  }
  return true;
}

// 即使全局跟踪已关，曾经挂链的请求也必须按原分片摘除。
void OpTracker::unregister_inflight_op(TrackedOp* const i)
{
  // caller checks;
  // 调用者已按请求状态分流，未跟踪对象没有有效挂链节点。
  ceph_assert(i->state);

  // 复用注册时保存的序号定位分片。
  uint32_t shard_index = i->seq % num_optracker_shards;
  ShardedTrackingData* sdata = sharded_in_flight_list[shard_index];
  ceph_assert(NULL != sdata);
  {
    // 只锁目标分片，与遍历取引用和新请求挂链互斥。
    std::lock_guard locker(sdata->ops_in_flight_lock_sharded);
    // 通过嵌入节点直接定位，摘链不释放业务引用。
    auto p = sdata->ops_in_flight_sharded.iterator_to(*i);
    sdata->ops_in_flight_sharded.erase(p);
    // 在同一临界区扣回注册时增加的计数。
    sdata->ops_in_flight_count.fetch_sub(1, std::memory_order_relaxed);
  }
}

// 将历史阶段的强引用及移交时间送入后台接收路径。
void OpTracker::record_history_op(TrackedOpRef&& i)
{
  // 共享锁只覆盖此次移交，入队另有自旋锁保护。
  std::shared_lock l{lock};
  // 当前时间供清理时判断年龄，实际请求耗时从事件计算。
  history.insert(ceph_clock_now(), std::move(i));
}

// 先在各分片内取得强引用，再释放锁执行外部访问者。
bool OpTracker::visit_ops_in_flight(utime_t* oldest_secs,
				    std::function<bool(TrackedOp&)>&& visit)
{
  // 禁用跟踪时不收集快照，也不写出年龄。
  if (!tracking_enabled)
    return false;

  // 固定本轮计算年龄使用的时间基准。
  const utime_t now = ceph_clock_now();
  utime_t oldest_op = now;
  // single representation of all inflight operations reunified
  // from OpTracker's shards. TrackedOpRef extends the lifetime
  // to carry the ops outside of the critical section, and thus
  // allows to call the visitor without any lock being held.
  // This simplifies the contract on API at the price of plenty
  // additional moves and atomic ref-counting. This seems OK as
  // `visit_ops_in_flight()` is definitely not intended for any
  // hot path.
  std::vector<TrackedOpRef> ops_in_flight;

  // 持跟踪器共享锁，逐片短暂取得互斥锁。
  std::shared_lock l{lock};
  for (const auto sdata : sharded_in_flight_list) {
    ceph_assert(sdata);
    // 分片锁防止复制引用期间节点被摘除。
    std::lock_guard locker(sdata->ops_in_flight_lock_sharded);
    // 每片只用首个符合条件的起始时间估计最早请求。
    for (auto& op : sdata->ops_in_flight_sharded) {
      // 免告警和持续请求跳过年龄筛选，但仍进入后面的引用数组。
      if (!op.warn_interval_multiplier || op.is_continuous())
	continue;

      utime_t oldest_op_tmp = op.get_initiated();
      // 保留各片候选起点中最早的一项。
      if (oldest_op_tmp < oldest_op) {
        oldest_op = oldest_op_tmp;
      }
      break;
    }
    // 将该片全部对象转为强引用，供锁外访问期间保活。
    std::transform(std::begin(sdata->ops_in_flight_sharded),
                   std::end(sdata->ops_in_flight_sharded),
                   std::back_inserter(ops_in_flight),
                   [] (TrackedOp& op) { return TrackedOpRef(&op); });
  }
  // 没有请求时返回假，不写入输出参数。
  if (ops_in_flight.empty())
    return false;
  // 以秒表示本轮候选请求已持续的时间。
  *oldest_secs = now - oldest_op;
  dout(10) << "ops_in_flight.size: " << ops_in_flight.size()
           << "; oldest is " << *oldest_secs
           << " seconds old" << dendl;

  // 年龄不足时不进入访问回调。
  if (*oldest_secs < complaint_time)
    return false;

  // 主动释放共享锁，防止回调或引用收尾再次进入跟踪器时发生锁冲突。
  l.unlock();
  // 按分片收集顺序访问，数组没有全局时间排序。
  for (auto& op : ops_in_flight) {
    // `lock` neither `ops_in_flight_lock_sharded` should be held when
    // calling the visitor. Otherwise `OSD::get_health_metrics()` can
    // dead-lock due to the `~TrackedOp()` calling `record_history_op()`
    // or `unregister_inflight_op()`.
    // 回调返回假只中止后续遍历，函数仍返回真。
    if (!visit(*op))
      break;
  }
  return true;
}

bool OpTracker::with_slow_ops_in_flight(utime_t* oldest_secs,
					int* num_slow_ops,
					int* num_warned_ops,
					std::function<void(TrackedOp&)>&& on_warn)
{
  const utime_t now = ceph_clock_now();
  auto too_old = now;
  too_old -= complaint_time;
  int slow = 0;
  int warned = 0;
  auto check = [&](TrackedOp& op) {
    if (op.get_initiated() >= too_old) {
      // no more slow ops in flight
      return false;
    }
    if (op.is_continuous()) {
      return true; /* skip reporting */
    }
    if (!op.warn_interval_multiplier)
      return true;
    slow++;
    if (warned >= log_threshold) {
      // enough samples of slow ops
      return true;
    }
    auto time_to_complain = (op.get_initiated() +
			     complaint_time * op.warn_interval_multiplier);
    if (time_to_complain >= now) {
      // complain later if the op is still in flight
      return true;
    }
    // will warn, increase counter
    warned++;
    on_warn(op);
    return true;
  };
  if (visit_ops_in_flight(oldest_secs, check)) {
    if (num_slow_ops) {
      *num_slow_ops = slow;
      *num_warned_ops = warned;
    }
    return true;
  } else {
    return false;
  }
}

bool OpTracker::check_ops_in_flight(std::string* summary,
				    std::vector<string> &warnings,
				    int *num_slow_ops)
{
  const utime_t now = ceph_clock_now();
  auto too_old = now;
  too_old -= complaint_time;
  int warned = 0;
  utime_t oldest_secs;
  auto warn_on_slow_op = [&](TrackedOp& op) {
    stringstream ss;
    utime_t age = now - op.get_initiated();
    ss << "slow request " << age << " seconds old, received at "
       << op.get_initiated() << ": " << op.get_desc()
       << " currently "
       << op.state_string();
    warnings.push_back(ss.str());
    // only those that have been shown will backoff
    op.warn_interval_multiplier *= 2;
  };
  int slow = 0;
  if (with_slow_ops_in_flight(&oldest_secs, &slow, &warned, warn_on_slow_op) &&
      slow > 0) {
    stringstream ss;
    ss << slow << " slow requests, "
       << warned << " included below; oldest blocked for > "
       << oldest_secs << " secs";
    *summary = ss.str();
    if (num_slow_ops) {
      *num_slow_ops = slow;
    }
    return true;
  } else {
    return false;
  }
}

void OpTracker::get_age_ms_histogram(pow2_hist_t *h)
{
  h->clear();
  utime_t now = ceph_clock_now();

  for (uint32_t iter = 0; iter < num_optracker_shards; iter++) {
    ShardedTrackingData* sdata = sharded_in_flight_list[iter];
    ceph_assert(NULL != sdata);
    std::lock_guard locker(sdata->ops_in_flight_lock_sharded);

    for (auto& i : sdata->ops_in_flight_sharded) {
      utime_t age = now - i.get_initiated();
      uint32_t ms = (long)(age * 1000.0);
      h->add(ms);
    }
  }
}


#undef dout_context
#define dout_context tracker->cct

void TrackedOp::Event::dump(ceph::Formatter *f) const {
  f->dump_stream("time") << stamp;
  f->dump_string("event", str);
}

// 归还一次侵入式引用，最后一个持有者按请求状态决定去向。
void TrackedOp::put() {
  again:
    // 每次重试都重新读取引用数，不能沿用竞争前的判断。
    auto nref_snap = nref.load();
  // 计数为一时保留这份引用，活跃对象可能需要直接移交给历史。
  if (nref_snap == 1) {
    switch (state.load()) {
    // 未登记对象无须摘链，但派生类仍有机会释放消息资源。
    case STATE_UNTRACKED:
      _unregistered();
      delete this;
      break;

    // 活跃对象先记录完成，再从在途列表移除。
    case STATE_LIVE:
      // 完成时间供后续历史索引计算固定耗时。
      mark_event("done");
      // 先摘链，使新的分片遍历不再取得此请求。
      tracker->unregister_inflight_op(this);
      // 派生类可在进入历史前释放负载、限流额度和连接引用。
      _unregistered();
      // 结束时跟踪已关闭则直接销毁，无须保留历史。
      if (!tracker->is_tracking()) {
	delete this;
      } else {
	// 先切换状态，保证移交后即使立即释放也不再重复注销。
	state = TrackedOp::STATE_HISTORY;
	// 用不增计数的指针接管当前引用，后续由队列或拒收路径归还。
	tracker->record_history_op(
	  TrackedOpRef(this, /* add_ref = */ false));
      }
      break;

    // 历史阶段已经执行过派生清理，最后一次释放直接析构。
    case STATE_HISTORY:
      delete this;
      break;

    // 未知状态没有合法的引用移交路径。
    default:
      ceph_abort();
    }
  // 多引用时尝试原子减一，竞争或弱交换失败都回到起点重判。
  } else if (!nref.compare_exchange_weak(nref_snap, nref_snap - 1)) {
    goto again;
  }
}

std::string TrackedOp::get_desc() const {
  std::string ret;
  {
    std::lock_guard l(desc_lock);
    ret = desc;
  }
  if (ret.size() == 0 || want_new_desc.load()) {
    CachedStackStringStream css;
    std::scoped_lock l(lock, desc_lock);
    if (desc.size() && !want_new_desc.load()) {
      return desc;
    }
    _dump_op_descriptor(*css);
    desc = css->strv();
    want_new_desc = false;
    return desc;
  } else {
    return ret;
  }
}

// 将带时间的事件追加到已登记请求，随后通知派生实现。
void TrackedOp::mark_event(std::string_view event, utime_t stamp)
{
  // 未跟踪状态跳过事件存储和派生回调。
  if (!state)
    return;

  {
    // 持请求锁复制事件名称和时间，与末项读取互斥。
    std::lock_guard l(lock);
    events.emplace_back(stamp, event);
  }
  dout(6) << " seq: " << seq
	  << ", time: " << stamp
	  << ", event: " << event
	  << ", op: " << get_desc()
	  << dendl;
  // 事件已可见且请求锁已释放，派生钩子可继续读取请求状态。
  _event_marked();
}

void TrackedOp::dump(utime_t now, Formatter *f, OpTracker::dumper lambda) const
{
  // Ignore if still in the constructor
  if (!state)
    return;
  f->dump_string("description", get_desc());
  f->dump_stream("initiated_at") << get_initiated();
  f->dump_float("age", now - get_initiated());
  f->dump_float("duration", get_duration());
  f->dump_bool("continuous", is_continuous());
  {
    f->open_object_section("type_data");
    lambda(*this, f);
    f->close_section();
  }
}
