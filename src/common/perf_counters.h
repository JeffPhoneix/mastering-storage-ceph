// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 * Copyright (C) 2017 OVH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_COMMON_PERF_COUNTERS_H
#define CEPH_COMMON_PERF_COUNTERS_H

#include <functional>
#include <map>
#include <set>
#include <string>
#include <vector>
#include <tuple>
#include <memory>
#include <atomic>
#include <cstdint>

#include "common/perf_histogram.h"
#include "include/common_fwd.h"
#include "common/ceph_mutex.h"
#include "common/ceph_time.h"

// 时间接口按值接收或返回 utime_t，内部槽位统一存纳秒。
class utime_t;

namespace TOPNSPC::common {
  class CephContext;
  class PerfCountersBuilder;
  class PerfCounters;
}

// 类型位组合决定写入规则和读取布局，每项至少选择一种基础数值类型。
enum perfcounter_type_d : uint8_t
{
  // 未填充的槽位保留零标志，交付前必须全部补齐。
  PERFCOUNTER_NONE = 0,
  // 内部以整数纳秒保存，格式化时换算为秒。
  PERFCOUNTER_TIME = 0x1,       // float (measuring seconds)
  // 整数接口按此位决定是否接受读写。
  PERFCOUNTER_U64 = 0x2,        // integer (note: either TIME or U64 *must* be set)
  // 同时维护总量和样本数，供消费者计算平均值。
  PERFCOUNTER_LONGRUNAVG = 0x4, // paired counter + sum (time)
  // 区分累计计数与可升降的当前值。
  PERFCOUNTER_COUNTER = 0x8,    // counter (vs gauge)
  // 实际样本数分布在独立桶数组中。
  PERFCOUNTER_HISTOGRAM = 0x10, // histogram (vector) of values
};

// 单位是指标元数据，不参与写入时的数值换算。
enum unit_t : uint8_t
{
  // 向消费者标明该数值按字节解释。
  UNIT_BYTES,
  // 不额外标注计量单位。
  UNIT_NONE
};

// 输出模式决定标签的分组方式和无标签项的呈现形式。
/// Used to specify whether to dump the labeled counters
enum class select_labeled_t {
  // 按基础名称分组，无标签组也可输出空标签对象。
  labeled,
  // 只保留没有可解析标签对的组。
  unlabeled
};

/* Class for constructing a PerfCounters object.
 *
 * This class performs some validation that the parameters we have supplied are
 * correct in create_perf_counters().
 *
 * In the future, we will probably get rid of the first/last arguments, since
 * PerfCountersBuilder can deduce them itself.
 */
namespace TOPNSPC::common {
// 先按编号区间建表，填满并验证所有槽位后再交出所有权。
class PerfCountersBuilder
{
public:
  // 首尾编号都是哨兵，调用方只在开区间内分配编号。
  PerfCountersBuilder(CephContext *cct, const std::string &name,
		    int first, int last);
  // 若尚未交付，析构时销毁构建中的整组数据。
  ~PerfCountersBuilder();

  // 组内优先级越大越容易达到管理端上报阈值。
  // prio values: higher is better, and higher values get included in
  // 'ceph daemonperf' (and similar) results.
  // Use of priorities enables us to add large numbers of counters
  // internally without necessarily overwhelming consumers.
  enum {
    PRIO_CRITICAL = 10,
    // 'interesting' is the default threshold for `daemonperf` output
    PRIO_INTERESTING = 8,
    // `useful` is the default threshold for transmission to ceph-mgr
    // and inclusion in prometheus/influxdb plugin output
    PRIO_USEFUL = 5,
    PRIO_UNINTERESTING = 2,
    PRIO_DEBUGONLY = 0,
  };
  // 登记普通整数当前值，整组重置时保留此类值。
  void add_u64(int key, const char *name,
	       const char *description=nullptr, const char *nick = nullptr,
	       int prio=0, int unit=UNIT_NONE);
  // 登记可随整组重置清零的整数累计量。
  void add_u64_counter(int key, const char *name,
		       const char *description=nullptr,
		       const char *nick = nullptr,
		       int prio=PRIO_DEBUGONLY, int unit=UNIT_NONE);
  // 登记整数总量与样本数，平均值由消费者计算。
  void add_u64_avg(int key, const char *name,
		   const char *description=nullptr,
		   const char *nick = nullptr,
		   int prio=0, int unit=UNIT_NONE);
  // 登记可直接设置的纳秒时间项。
  void add_time(int key, const char *name,
		const char *description=nullptr,
		const char *nick = nullptr,
		int prio=0);
  // 登记按样本累加的耗时，禁止用 tset 覆盖。
  void add_time_avg(int key, const char *name,
		    const char *description=nullptr,
		    const char *nick = nullptr,
		    int prio=PRIO_DEBUGONLY);
  // 登记二维桶数组，采样坐标顺序须与两轴配置相同。
  void add_u64_counter_histogram(
    int key, const char* name,
    PerfHistogramCommon::axis_config_d x_axis_config,
    PerfHistogramCommon::axis_config_d y_axis_config,
    const char *description=nullptr,
    const char* nick = nullptr,
    int prio=0, int unit=UNIT_NONE);

  // 只影响随后登记且传入优先级为零的项。
  void set_prio_default(int prio_)
  {
    prio_default = prio_;
  }

  // 逐槽验证后转交裸指针，接收方另行负责注册和释放。
  PerfCounters* create_perf_counters();
private:
  // 构建器独占未交付的组，不提供复制或赋值实现。
  PerfCountersBuilder(const PerfCountersBuilder &rhs);
  PerfCountersBuilder& operator=(const PerfCountersBuilder &rhs);
  // 统一填入类型、借用文本和单位，可移入一张独占直方图。
  void add_impl(int idx, const char *name,
                const char *description, const char *nick, int prio, int ty, int unit=UNIT_NONE,
                std::unique_ptr<PerfHistogram<>> histogram = nullptr);

  // 交付前由构建器持有，交付后清空以免二次释放。
  PerfCounters *m_perf_counters;

  // 显式优先级为零时取此值，初始也为零。
  int prio_default = 0;
};

/*
 * A PerfCounters object is usually associated with a single subsystem.
 * It contains counters which we modify to track performance and throughput
 * over time. 
 *
 * PerfCounters can track several different types of values:
 * 1) integer values & counters
 * 2) floating-point values & counters
 * 3) floating-point averages
 * 4) 2D histograms of quantized value pairs
 *
 * The difference between values, counters and histograms is in how they are initialized
 * and accessed. For a counter, use the inc(counter, amount) function (note
 * that amount defaults to 1 if you don't set it). For a value, use the
 * set(index, value) function. For histogram use the hinc(value1, value2) function.
 * (For time, use the tinc and tset variants.)
 *
 * If for some reason you would like to reset your counters, you can do so using
 * the set functions even if they are counters, and you can also
 * increment your values if for some reason you wish to.
 *
 * For the time average, it returns the current value and
 * the "avgcount" member when read off. avgcount is incremented when you call
 * tinc. Calling tset on an average is an error and will assert out.
 */
// 一组指标共用名称和固定下标区间，业务线程直接更新各槽的原子数据。
class PerfCounters
{
public:
  // 每个槽位同时保存注册元数据和该类型的运行时统计。
  /** Represents a PerfCounters data element. */
  struct perf_counter_data_any_d {
    // 初始空槽没有名称或有效类型，等待构建器填充。
    perf_counter_data_any_d()
      : name(nullptr),
        description(nullptr),
        nick(nullptr),
	 type(PERFCOUNTER_NONE),
	 unit(UNIT_NONE)
    {}
    // 复制时借用原文本，优先级保持成员默认值，桶数据另行复制。
    perf_counter_data_any_d(const perf_counter_data_any_d& other)
      : name(other.name),
        description(other.description),
        nick(other.nick),
	 type(other.type),
	 unit(other.unit) {
      // 读取总量、次数和峰值后，让副本的前后计数从相同值起步。
      std::tie(u64, avgcount, max_u64_inc) = other.read_avg_ex();
      avgcount2 = avgcount.load();

      // 仅为带直方图的源项分配独立桶数组。
      if (other.histogram) {
        histogram.reset(new PerfHistogram<>(*other.histogram));
      }
    }

    // 指标短名参与路径拼接，原字符存储需覆盖注册期。
    const char *name;
    // 可空的说明指针，由提供方保持文本有效。
    const char *description;
    // 可空的显示简称，登记时限制为四字节以内。
    const char *nick;
    // 组级调整前的优先级，管理端按调整后的值筛选。
    uint8_t prio = 0;
    // 基础类型和统计方式共用位标志。
    enum perfcounter_type_d type;
    // 用于上报的单位标记，默认无额外单位。
    enum unit_t unit;
    // 存当前值或样本总量，时间类型按纳秒解释。
    std::atomic<uint64_t> u64 = { 0 };
    // 带峰值的平均项记录最大单次增量，零表示尚无非零峰值。
    std::atomic<uint64_t> max_u64_inc = { 0 };
    // 平均项写入前递增，记录已经开始的样本数。
    std::atomic<uint64_t> avgcount = { 0 };
    // 样本总量及可选峰值更新后才递增，供读者核对。
    std::atomic<uint64_t> avgcount2 = { 0 };
    // 仅直方图项持有桶数组，随槽位释放。
    std::unique_ptr<PerfHistogram<>> histogram;

    // 按精确类型决定重置范围，多个原子字段依次清零。
    void reset()
    {
      // 只有纯 U64 当前值保留，带累计或平均标志的整数项仍清零。
      if (type != PERFCOUNTER_U64) {
	    u64 = 0;
	    max_u64_inc = 0;
	    avgcount = 0;
	    avgcount2 = 0;
      }
      // 桶数组另有独立计数，清空标量不会清掉桶内样本。
      if (histogram) {
        histogram->reset();
      }
    }

    // 按总量、次数的顺序返回，依赖写端用前后计数包住一次更新。
    // read <sum, count> safely by making sure the post- and pre-count
    // are identical; in other words the whole loop needs to be run
    // without any intervening calls to inc, set, or tinc.
    std::pair<uint64_t,uint64_t> read_avg() const {
      uint64_t sum, count;
      do {
	// 先读完成数再取总量，最后与开始数比较，不一致就重读。
	count = avgcount2;
	sum = u64;
      } while (avgcount != count);
      return { sum, count };
    }
    // 把峰值也放在两次计数读取之间，供复制和格式化使用。
    std::tuple<uint64_t,uint64_t, uint64_t> read_avg_ex() const {
      uint64_t _sum, _count, _max;
      do {
	// 若写者已开始但尚未完成，循环会重新采集全部三个值。
	_count = avgcount2;
	_sum = u64;
	_max = max_u64_inc;
      } while (avgcount != _count);
      return { _sum, _count, _max };
    }
  };

  // 用相邻两次累计读数之差求区间均值，输入顺序为次数、总量。
  template <typename T>
  struct avg_tracker {
    // 上一轮的累计次数和总量。
    std::pair<uint64_t, T> last;
    // 本轮读数，要求与前一轮处于同一累计周期。
    std::pair<uint64_t, T> cur;
    // 初始基线为零，首次采样覆盖此前的全部累计值。
    avg_tracker() : last(0, 0), cur(0, 0) {}
    // 只计算两次采样之间新增样本的平均值。
    T current_avg() const {
      // 次数无变化时没有新样本，直接返回零以避免除零。
      if (cur.first == last.first)
        return 0;
      // 分子取新增总量，分母取新增次数，重置后应另建基线。
      return (cur.second - last.second) / (cur.first - last.first);
    }
    // 先保留旧读数，再接纳本轮累计值。
    void consume_next(const std::pair<uint64_t, T> &next) {
      last = cur;
      cur = next;
    }
  };

  // 释放槽位及其直方图，已注册的组须先从集合撤下。
  ~PerfCounters();

  // 向整数槽累加，平均项每次调用记一个样本。
  void inc(int idx, uint64_t v = 1);
  // 整数平均项额外追踪单次增量峰值。
  void inc_with_max(int idx, uint64_t v = 1);
  // 扣减非平均整数项，不提供下溢保护。
  void dec(int idx, uint64_t v = 1);
  // 覆盖整数槽，整数平均项同时增加一次样本计数。
  void set(int idx, uint64_t v);
  // 用原子比较交换提高非平均整数项的当前值。
  /// Atomically raise a U64 counter to at least v (lock-free high-water mark).
  void set_max(int idx, uint64_t v);
  // 返回整数原值，平均项读到的是总量。
  uint64_t get(int idx) const;
  // 忽略零样本，首次写入非零值后只接受更小的值，时间参数按纳秒传入。
  /// Atomically lower a gauge to v if v is less than its current value, or
  /// if the gauge is still at its initial 0 ("unset"); a v of 0 is ignored.
  /// Accepts a plain u64 gauge or a (non-avg) time gauge, whose value is
  /// nanoseconds (see tset()); not valid on LONGRUNAVG counters.
  void set_min_nonzero(int idx, uint64_t v);

  // 把秒和纳秒合成总纳秒数，覆盖普通时间项。
  void tset(int idx, utime_t v);
  // 直接以时长的纳秒计数覆盖普通时间项。
  void tset(int idx, ceph::timespan v);
  // 将一次 utime_t 样本折算成纳秒后累计。
  void tinc(int idx, utime_t v);
  // 按 timespan 的纳秒计数累加一次样本。
  void tinc(int idx, ceph::timespan v);
  // 对时间平均项同时记录单次最长耗时。
  void tinc_with_max(int idx, utime_t v);
  // 用纳秒时长更新总量、次数和可选峰值。
  void tinc_with_max(int idx, ceph::timespan v);
  // 拆分为秒和纳秒返回，平均项也返回累计时长。
  utime_t tget(int idx) const;

  // 按两轴的原始单位传入坐标，更新一个二维桶。
  void hinc(int idx, int64_t x, int64_t y);

  // 逐项执行各自的重置规则，保留普通整数当前值。
  void reset();
  // 选择非直方图项，可按指标名过滤。
  void dump_formatted(
      ceph::Formatter *f,
      bool schema,
      select_labeled_t dump_labeled,
      const std::string &counter = "") const {
    dump_formatted_generic(f, schema, false, dump_labeled, counter);
  }
  // 通过无标签模式只输出直方图定义或桶值。
  void dump_formatted_histograms(
      ceph::Formatter *f,
      bool schema,
      const std::string &counter = "") const {
    dump_formatted_generic(f, schema, true, select_labeled_t::unlabeled, counter);
  }
  // 按累计纳秒数、样本次数返回，调用方自行求平均。
  std::pair<uint64_t, uint64_t> get_tavg_ns(int idx) const;

  // 借用完整组名，其中可能包含零字节分隔的标签。
  const std::string& get_name() const;
  // 集合解决重名时在插入前改名，入表后改名会破坏索引。
  void set_name(std::string s) {
    m_name = s;
  }

  // 设置整组优先级偏移，不改写每个槽位的原始优先级。
  /// adjust priority values by some value
  void set_prio_adjust(int p) {
    prio_adjust = p;
  }

  // 把偏移后的结果限制在零至最高优先级之间。
  int get_adjusted_priority(int p) const {
    return std::max(std::min(p + prio_adjust,
                             (int)PerfCountersBuilder::PRIO_CRITICAL),
                    0);
  }

private:
  // 由构建器按两个哨兵之间的编号一次确定容量。
  PerfCounters(CephContext *cct, const std::string &name,
	     int lower_bound, int upper_bound);
  // 组内有原子槽位和外部路径引用，接口不提供整组复制。
  PerfCounters(const PerfCounters &rhs);
  PerfCounters& operator=(const PerfCounters &rhs);
  // 共用筛选逻辑，按类型选择元数据或采样结果。
  void dump_formatted_generic(ceph::Formatter *f, bool schema, bool histograms,
                              select_labeled_t dump_labeled,
                              const std::string &counter = "") const;

  // 连续槽位使外部编号能直接换算为数组偏移。
  typedef std::vector<perf_counter_data_any_d> perf_counter_data_vec_t;

  // 借用上下文以读取普通守护进程的性能统计开关。
  CephContext *m_cct;
  // 下界本身不占槽位，首个有效编号比它大一。
  int m_lower_bound;
  // 上界也是排除在外的哨兵。
  int m_upper_bound;
  // 完整组键由本对象保存，作为集合排序和路径拼接依据。
  std::string m_name;

  // 默认不改变组内各项的上报优先级。
  int prio_adjust = 0;

  // 非 Crimson 构建保存锁名和组锁，数值更新路径直接使用槽内原子操作。
#ifndef WITH_CRIMSON
  const std::string m_lock_name;
  /** Protects m_data */
  ceph::mutex m_lock;
#endif

  // 构建时固定大小，注册后路径索引直接借用元素地址。
  perf_counter_data_vec_t m_data;

  // 构建器负责填槽，集合实现负责把槽地址登记到路径表。
  friend class PerfCountersBuilder;
  friend class PerfCountersCollectionImpl;
};

// 按完整组键排序，使同名不同标签的组在集合中相邻。
struct SortPerfCountersByName {
  // 允许直接用字符串视图查找，无需临时构造计数器组。
  using is_transparent = void;
  // 两个组按名称内容比较，指针地址不参与排序。
  bool operator()(const PerfCounters* lhs, const PerfCounters* rhs) const {
    return lhs->get_name() < rhs->get_name();
  }
  // 查找键在左侧时也按完整字节序比较。
  bool operator()(std::string_view lhs, const PerfCounters* rhs) const {
    return lhs < rhs->get_name();
  }
  // 反向比较沿用相同顺序，支持异构查找。
  bool operator()(const PerfCounters* lhs, std::string_view rhs) const {
    return lhs->get_name() < rhs;
  }
};

// 集合保存组指针，名称相等即被视为同一键。
typedef std::set <PerfCounters*, SortPerfCountersByName> perf_counters_set_t;

/*
 * PerfCountersCollectionImp manages PerfCounters objects for a Ceph process.
 */
// 实现层同时维护组名和指标路径，普通进程由外层集合提供互斥。
class PerfCountersCollectionImpl
{
public:
  // 初始没有已注册组和路径。
  PerfCountersCollectionImpl();
  // 析构时删除仍然注册的组。
  ~PerfCountersCollectionImpl();
  // 解决重名后把所有槽位登记到路径表。
  void add(PerfCounters *l);
  // 移除两类索引，组内存仍由持有方负责。
  void remove(PerfCounters *l);
  // 删除仍在集合中的对象并清空路径。
  void clear();
  // 指定名称不存在时返回假，特殊名 all 总是成功。
  // a parameter of "all" resets all counters
  bool reset(std::string_view name);

  // 普通指标可按标签模式分组或按名称筛选。
  void dump_formatted(
      ceph::Formatter *f,
      bool schema,
      select_labeled_t dump_labeled,
      const std::string &logger = "",
      const std::string &counter = "") const {
    dump_formatted_generic(
	f, schema, false, dump_labeled, logger, counter);
  }

  // 直方图入口固定选用无标签模式。
  void dump_formatted_histograms(
      ceph::Formatter *f,
      bool schema,
      const std::string &logger = "",
      const std::string &counter = "") const {
    dump_formatted_generic(
	f, schema, true, select_labeled_t::unlabeled, logger, counter);
  }

  // 路径读者既要访问槽位，也要从所属组取得优先级修正值。
  // A reference to a perf_counter_data_any_d, with an accompanying
  // pointer to the enclosing PerfCounters, in order that the consumer
  // can see the prio_adjust
  class PerfCounterRef
  {
    public:
    // 借用固定向量中的槽地址，注销后不能继续依赖此引用。
    PerfCounters::perf_counter_data_any_d *data;
    // 借用所属组指针，不增加引用计数。
    PerfCounters *perf_counters;
  };
  // 以完整组名、点号和指标名组成查找路径。
  typedef std::map<std::string,
          PerfCounterRef> CounterMap;

  // 同步调用读者，路径表的有效访问期由外层集合控制。
  void with_counters(std::function<void(const CounterMap &)>) const;

private:
  // 统一处理按组筛选与按基础名称汇集标签的两种输出方式。
  void dump_formatted_generic(
      Formatter *f,
      bool schema,
      bool histograms,
      select_labeled_t dump_labeled,
      const std::string &logger,
      const std::string &counter) const;

  // 按名称组织所有已注册的组。
  perf_counters_set_t m_loggers;

  // 供管理端上报遍历的路径索引，注销时与组集合一起更新。
  CounterMap by_path; 
};


// 以作用域生命周期记录一次耗时，提前返回也会执行析构记账。
class PerfGuard {
  // 构造时读取实时时钟，时钟调整可能影响差值。
  const ceph::real_clock::time_point start;
  // 借用目标组，调用方需保证其存活到守卫析构。
  PerfCounters* const counters;
  // 目标时间槽编号，必须位于组的有效区间。
  const int event;

public:
  // 进入被测作用域时固定起点和目标。
  PerfGuard(PerfCounters* const counters,
            const int event)
  : start(ceph::real_clock::now()),
    counters(counters),
    event(event) {
  }

  // 离开作用域时取时间差，交给时间计数器累计一次。
  ~PerfGuard() {
    counters->tinc(event, ceph::real_clock::now() - start);
  }
};

}
#endif
