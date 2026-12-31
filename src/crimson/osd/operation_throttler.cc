// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd_operation.h"

#include <algorithm>
#include <numeric>
#include "common/Formatter.h"
#include "crimson/common/log.h"

using namespace std::string_literals;
SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

using namespace crimson::osd::scheduler;
namespace crimson::osd {

// 启动本分片的准入循环，由它统一从调度队列取出可运行的操作。
void OperationThrottler::start()
{
  LOG_PREFIX(OperationThrottler::start);
  // 重复启动直接返回，避免两个消费者同时管理同一组名额。
  if (started) {
    DEBUG("OperationThrottler background task is already started, skipping.");
    return;
  }

  // 先发布运行状态，后台协程一开始就能检查停止标志。
  started = true;
  stopped = false;

  INFO("Starting OperationThrottler background task");
  // 保存循环的完成凭据，停机时要等它退出才能清理队列。
  bg_future.emplace(background_task());
}

void OperationThrottler::register_metrics(const std::string &sched_type) {
  namespace sm = seastar::metrics;

  LOG_PREFIX(OperationThrottler::register_metrics);
  INFO("registering metrics for scheduler {}", sched_type);
  const std::string group_name =
    (sched_type == "mclock_scheduler") ? "osd_mclock" : "osd_wpq";

  for (auto& [op_class, name] : {
    std::pair{SchedulerClass::background_recovery,    "background_recovery"},
    std::pair{SchedulerClass::background_best_effort, "background_best_effort"},
    std::pair{SchedulerClass::client,                 "client"},
    std::pair{SchedulerClass::repop,                  "repop"},
    std::pair{SchedulerClass::immediate,              "immediate"},
  }) {
    auto label = sm::label("op_class")(name);
    metrics.add_group(group_name, {
      sm::make_counter("throttled_ops",
        [this, op_class] { return throttled_ops[op_class]; },
        sm::description("ops delayed by mClock scheduler"), {label}),
      sm::make_counter("total_wait_ms",
        [this, op_class] { return total_wait_ms[op_class]; },
        sm::description("total ms spent waiting in mClock"), {label}),
      sm::make_gauge("max_wait_ms",
        [this, op_class] { return max_wait_ms[op_class]; },
        sm::description("max wait ms in mClock by op class"), {label}),
      sm::make_histogram("throttle_wait_latency",
        [this, op_class]() -> seastar::metrics::histogram& {
          return wait_hist[op_class]; },
        sm::description("mClock throttle wait distribution"), {label}),
    });
  }
}


// 为当前分片注册配置观察者，使运行中的并发上限可以调整。
OperationThrottler::OperationThrottler(ConfigProxy &conf)
{
  // 后续配置通知通过 handle_conf_change 重新计算上限。
  conf.add_observer(this);
  for (auto op_class : {SchedulerClass::background_recovery,
                        SchedulerClass::background_best_effort,
                        SchedulerClass::client,
                        SchedulerClass::repop,
                        SchedulerClass::immediate}) {
    wait_hist[op_class].buckets = {
      {0, 1},
      {0, 5},
      {0, 10},
      {0, 50},
      {0, 100},
      {0, 500},
      {0, 1000},
    };
  }
  register_metrics(conf.get_val<std::string>("osd_op_queue"));

}

// 在已知 OSD 身份和设备类型后，为本分片建立独立调度器。
void OperationThrottler::initialize_scheduler(CephContext *cct, ConfigProxy &conf, bool is_rotational, int whoami)
{
  // 工厂按配置选择队列，向 mClock 提供分片总数、当前分片编号、旋转介质标志并开启性能计数。
  scheduler = crimson::osd::scheduler::make_scheduler(cct, conf, whoami, seastar::this_smp_shard_count(),
            seastar::this_shard_id(), is_rotational, true);
  // 首次接纳操作前先应用当前并发限制。
  update_from_config(conf);
}

// 从指定依赖层起累计到最高层，起点等于层数时结果为零。
uint64_t OperationThrottler::count_from(const level_counts_t &counts, size_t level)
{
  return std::accumulate(counts.begin() + level, counts.end(), uint64_t{0});
}

// 判断新增一个指定层的操作后，是否仍给它可能依赖的低层工作留有容量。
bool OperationThrottler::available(throttle_level_t level) const
{
  // 零表示不限制并发，操作仍由调度器决定出队顺序。
  if (!max_in_progress) {
    return true;
  }
  // An admission counts against its own level and every level below it.
  // 从叶子层的总量约束逐层检查到申请层，前台请求要通过全部检查。
  for (size_t l = 0; l <= std::to_underlying(level); ++l) {
    // A lower live limit must still leave room for the dependencies of
    // running higher-level operations. Their own level stays capped, so
    // new work cannot replace them until they have drained.
    // 正常上限逐层扣除预留量，在线调低时还要为已运行的高层操作保留依赖名额。
    const auto limit = std::max(max_in_progress - reserved_per_level * l,
      count_from(in_progress, l + 1) + reserved_per_level);
    // 当前层及以上的在途数已达界限时，拒绝会突破该层限制的新操作。
    if (count_from(in_progress, l) >= limit) {
      return false;
    }
  }
  // 所有适用层都有余量才允许调度器选取这一层。
  return true;
}

// 在分片上持续分配名额，区分可立即运行、等待时间标签和等待状态变化三种结果。
seastar::future<> OperationThrottler::background_task()
{
  LOG_PREFIX(OperationThrottler::background_task);
  // 每次被唤醒或主动让出执行权后都重新检查停止请求。
  while (!stopped) {
    // 叶子层也没有余量时，任何更高层都不能获准运行。
    if (!scheduler->empty() && available(throttle_level_t::leaf)) {
      // Eligibility is a prefix of the levels: if a level has room, all
      // its dependencies do too. Let QoS choose within that prefix.
      // 从前台向恢复、叶子逐级寻找可接纳的最高层。
      auto level = throttle_level_t::foreground;
      while (!available(level)) {
        // 外层已确认叶子可用，向下查找不会越过最低层。
        level = static_cast<throttle_level_t>(std::to_underlying(level) - 1);
      }
      // 只限定可选层的上界，具体先放行谁仍由调度策略决定。
      auto work = scheduler->dequeue(level);
      // 拿到实际队项才分配名额，出队已解除该项的取消订阅。
      if (auto item = std::get_if<item_t>(&work)) {
        // 按实际选中的层记账，它可能低于传给调度器的上界。
        const auto index = std::to_underlying(item->level);
        // 校验调度器未越过准入限制，且本层确有待处理操作。
        ceph_assert(available(item->level) && pending[index] > 0);
        // 唤醒请求前先将其从排队数转入在途数，下一轮检查才会计入它。
        ++in_progress[index];
        --pending[index];
        DEBUG("Waking up a work item at level {}: in_progress={}, pending={}",
              index, count_from(in_progress), count_from(pending));
        // 兑现准入承诺，等待方随后取得负责归还名额的守卫。
        item->wake.set_value();
        // 连续放行时按需让出反应器，让其他就绪任务也能推进。
        co_await seastar::maybe_yield();
        continue;
      }
      // 浮点返回值是调度器给出的下次可运行绝对时间，单位为秒。
      if (auto when_ready = std::get_if<double>(&work)) {
        // 用同一实时时钟扣除当前时间，得到条件变量需要等待的时长。
        const auto delay = ceph::real_clock::from_double(*when_ready) -
                           ceph::real_clock::now();
        // 到期时间已过就立即重新选取，无需安装定时等待。
        if (delay > decltype(delay)::zero()) {
          try {
            // 新工作、名额归还或停机信号都可能提前结束本轮等待。
            co_await cv.wait(delay);
          // 超时只说明应重查调度标签，不向排队请求返回超时错误。
          } catch (const seastar::condition_variable_timed_out&) {
            // Retry when the next mClock tag becomes due.
          }
        }
        continue;
      }
    }
    // No admissible work. Enqueue, release, config changes and stop all
    // signal this wait; a nonempty queue alone must not make it spin.
    // 空队列、名额耗尽或没有合资格队项时，等待外部变化再检查。
    co_await cv.wait();
  }

  DEBUG("Background task exiting cleanly");
}

// 通知后台循环重新评估队列，发信号本身不会授予名额。
void OperationThrottler::wake() {
  // Attempt to wakeup pending operation if resources are available.
  // The mclock scheduler might return delay if item is not ready
  // to process
  cv.signal();
}

// 准入守卫析构时按原申请层归还一个名额，异常退出也走这条路径。
void OperationThrottler::release_throttle(throttle_level_t level)
{
  LOG_PREFIX(OperationThrottler::release_throttle);
  const auto index = std::to_underlying(level);
  // 该层必须仍有在途操作，防止无符号计数下溢。
  ceph_assert(in_progress[index] > 0);
  // 先减少在途数，下一轮检查会按新计数重算各层可用容量。
  --in_progress[index];
  DEBUG("Updated counters during release_throttle: level={}, in_progress={}, pending={}",
        static_cast<int>(level), count_from(in_progress), count_from(pending));
  // 让等待中的循环重新判断此前被容量挡住的操作。
  wake();
}

// 将调度参数和依赖层一起入队，返回只表示准入结果的异步通知。
seastar::future<> OperationThrottler::acquire_throttle(
  crimson::osd::scheduler::params_t params,
  throttle_level_t level, seastar::abort_source *abort)
{
  // 停机开始后直接返回关闭异常，避免新请求进入即将清空的队列。
  if (stopped) {
    return seastar::make_exception_future<>(
      crimson::common::system_shutdown_exception{});
  }
  // 已取消的请求沿用取消源携带的异常，不计入排队数。
  if (abort && abort->abort_requested()) {
    return seastar::make_exception_future<>(
      abort->abort_requested_exception_ptr());
  }
  // 每个队项自带独立承诺，用于向申请者交付名额或异常。
  crimson::osd::scheduler::item_t item{params, level, seastar::promise<>()};
  // 借用请求的取消源，空指针表示无需订阅单项取消。
  item.abort = abort;
  // 只有支持取消的队项才需要在排队期间单独撤销记账。
  if (abort) {
    item.on_cancel = [this, level]() noexcept {
      // 取消时还没占用在途名额，只扣除对应层的排队数。
      --pending[std::to_underlying(level)];
      // 队首变化可能使其他操作可选，通知循环重新调度。
      wake();
    };
  }
  // 调度器将接管队项，移动前先取出留给调用方的等待端。
  auto fut = item.wake.get_future();
  // 入队可能立即触发取消回调，因此必须先登记排队计数。
  ++pending[std::to_underlying(level)];
  // 队列负责持有承诺和取消订阅，直到出队或移除。
  scheduler->enqueue(std::move(item));
  // 唤醒空闲或正按旧时间标签等待的后台循环。
  wake();
  // 调用者要等承诺兑现后才持有名额。
  return fut;
}

// 停止分配新名额并使排队者收到关闭异常，已获准的操作仍由各自守卫收尾。
seastar::future<> OperationThrottler::stop()
{
  // 再次调用时直接返回，不重复消费后台任务的完成凭据。
  if (stopped) {
    co_return;
  }

  // 先拒绝新申请并设置循环退出条件，再唤醒可能休眠的消费者。
  stopped = true;
  cv.broadcast();

  // 未启动过循环时没有可等待的任务，仍需检查调度器。
  if (bg_future) {
    // 等待消费者退出后再批量撤销队项，避免清理期间继续放行。
    co_await std::move(*bg_future);
  }

  // 释放已消费的任务状态，允许之后重新启动。
  bg_future.reset();
  // 初始化尚未创建队列时跳过批量取消。
  if (scheduler) {
    // 用同一个关闭异常结束剩余等待者，无需逐项触发请求取消源。
    scheduler->abort(std::make_exception_ptr(
      crimson::common::system_shutdown_exception{}));
  }
  // 批量清队后统一清零排队数，保留尚未归还的在途计数。
  pending = {};
  started = false;
}

void OperationThrottler::record_throttle_wait(
  SchedulerClass op_class, uint64_t wait_ms)
{
  if (wait_ms == 0) {
    return;
  }
  throttled_ops[op_class]++;
  total_wait_ms[op_class] += wait_ms;
  max_wait_ms[op_class] = std::max(max_wait_ms[op_class], wait_ms);

  auto& h = wait_hist[op_class];
  h.sample_count++;
  h.sample_sum += wait_ms;
  for (auto& bucket : h.buckets) {
    if (wait_ms <= bucket.upper_bound) {
      bucket.count++;
    }
  }
}

void OperationThrottler::dump_detail(Formatter *f) const
{
  f->dump_unsigned("max_in_progress", max_in_progress);
  f->dump_unsigned("in_progress", count_from(in_progress));
  f->open_array_section("levels");
  for (size_t l = 0; l < num_levels; ++l) {
    f->open_object_section("level");
    f->dump_unsigned("level", l);
    f->dump_unsigned("in_progress", in_progress[l]);
    f->dump_unsigned("pending", pending[l]);
    f->close_section();
  }
  f->close_section();
  f->dump_unsigned("pending", count_from(pending));
  f->dump_unsigned("background_task started", started);
  f->dump_unsigned("background_task stopped", stopped);

  f->open_object_section("scheduler");
  {
    scheduler->dump(*f);
  }
  f->close_section();
}

// 校正本分片的并发上限，为前台操作及其依赖分别留出名额。
void OperationThrottler::update_from_config(const ConfigProxy &conf)
{
  // 读取的是可同时持有名额的操作数，不是排队长度或调度权重。
  max_in_progress = conf.get_val<uint64_t>("crimson_osd_scheduler_concurrency");
  // 非零上限至少容纳一个前台操作以及恢复层、叶子层各一个预留名额。
  if (max_in_progress && max_in_progress < min_in_progress) {
    logger().warn("crimson_osd_scheduler_concurrency={} leaves no slot for "
                  "foreground operations, using {}",
                  max_in_progress, min_in_progress);
    // 过小的正数提升到最低可用值，零仍表示不限量。
    max_in_progress = min_in_progress;
  }
  // 配置变化后立即重查等待队列，调低上限不会撤销已有守卫。
  wake();
}

// 观察者只订阅并发数变化，切换队列类型不由此回调处理。
std::vector<std::string> OperationThrottler::get_tracked_keys() const noexcept
{
  return {"crimson_osd_scheduler_concurrency"s};
}

// 收到所订阅配置的变化后，从当前配置重新读取并校正限制。
void OperationThrottler::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string> &changed)
{
  update_from_config(conf);
}

}
