#ifndef CPUTRACE_H
#define CPUTRACE_H

/*
 * CpuTrace: lightweight hardware performance counter profiling
 *
 * See detailed documentation and usage examples in:
 *   doc/dev/cputrace.rst
 *
 * This header provides the public interface for CpuTrace,
 * including profiling helpers (HW_profile, HW_guard),
 * measurement structures, and low-level initialization routines.
 */

#include <pthread.h>
#include <stdint.h>
#include <string>
#include <unordered_map>
#include <mutex>
#include <sstream>
#include <atomic>

#include "common/Formatter.h"
#include "include/ceph_assert.h"
#include "ceph_mutex.h"

#define CPUTRACE_MAX_ANCHORS 10
#define CPUTRACE_MAX_THREADS 64

// 计数位可以组合，线程作用域路径同时请求五类事件。
enum cputrace_flags {
  // 统计线程上下文切换次数。
  HW_PROFILE_SWI   = (1ULL << 0),
  // 统计处理器周期数，不能直接当作时间单位。
  HW_PROFILE_CYC   = (1ULL << 1),
  // 统计缓存未命中次数。
  HW_PROFILE_CMISS = (1ULL << 2),
  // 统计分支预测失败次数。
  HW_PROFILE_BMISS = (1ULL << 3),
  // 统计执行的指令数。
  HW_PROFILE_INS   = (1ULL << 4),
};

// 合并采样需求，保留枚举类型供初始化接口使用。
inline cputrace_flags operator|(cputrace_flags a, cputrace_flags b) {
  return static_cast<cputrace_flags>(
    static_cast<uint64_t>(a) | static_cast<uint64_t>(b));
}

// 筛出请求的事件位，供打开计数器前判断。
inline cputrace_flags operator&(cputrace_flags a, cputrace_flags b) {
  return static_cast<cputrace_flags>(
    static_cast<uint64_t>(a) & static_cast<uint64_t>(b));
}

int register_anchor(const char* name);

#define HWProfileFunctionF(var, name, flags) \
  static int var##_id = register_anchor(name); \
  HW_profile var(name, var##_id, flags)

// 同一结构既保存内核累计读数，也保存两次读取之间的增量。
struct sample_t {
  // 切换计数为零也可能是该事件未读到。
  uint64_t swi  = 0;
  // 当前线程消耗的周期数。
  uint64_t cyc  = 0;
  // 与缓存事件编号对应的累计值或差值。
  uint64_t cmiss = 0;
  // 分支预测失败事件的读数。
  uint64_t bmiss = 0;
  // 指令事件的读数，和周期数分开累计。
  uint64_t ins  = 0;

  // 复制全部事件，使各字段保留同一个采样边界。
  void operator=(const sample_t& other) {
    swi = other.swi;
    cyc = other.cyc;
    cmiss = other.cmiss;
    bmiss = other.bmiss;
    ins = other.ins;
  }

  // 逐项用结束读数减起始读数，要求两次采样来自同一组计数器。
  sample_t operator-(const sample_t& other) const {
    sample_t result;
    result.swi = swi - other.swi;
    result.cyc = cyc - other.cyc;
    result.cmiss = cmiss - other.cmiss;
    result.bmiss = bmiss - other.bmiss;
    result.ins = ins - other.ins;
    return result;
  }
  // 原地扣掉本线程已经记入内层作用域的增量。
  sample_t& operator-=(const sample_t& other) {
    swi   -= other.swi;
    cyc   -= other.cyc;
    cmiss -= other.cmiss;
    bmiss -= other.bmiss;
    ins   -= other.ins;
    return *this;
  }

  // 把刚结束的作用域增量并入线程累计排除量。
  sample_t& operator+=(const sample_t& other) {
    swi   += other.swi;
    cyc   += other.cyc;
    cmiss += other.cmiss;
    bmiss += other.bmiss;
    ins   += other.ins;
    return *this;
  }
};

// 跨调用汇总事件差值，多线程共享时由采样入口在外部加锁。
struct measurement_t {
  // 独立记录调用次数，直接提交样本不会递增此字段。
  uint64_t call_count = 0;
  // 每次提交增量记一个样本，包括全零样本。
  uint64_t sample_count = 0;
  // 五项总数按相同事件分别累加，单位沿用原始计数。
  uint64_t sum_swi = 0, sum_cyc = 0, sum_cmiss = 0, sum_bmiss = 0, sum_ins = 0;
  // 至少发生一次切换的样本数，区别于切换总次数。
  uint64_t non_zero_swi_count = 0;
  // 切换差值为零的样本数。
  uint64_t zero_swi_count = 0;

  // 把一个作用域的差值合并到已有统计。
  void sample(const sample_t& s) {
    // 先计入样本总数，零值也参与平均值的分母。
    sample_count += 1;
    // 非零时同时记录切换总次数和受影响的样本数。
    if (s.swi > 0) {
      sum_swi += s.swi;
      non_zero_swi_count += 1;
    }
    // 一次都未切换的样本归入另一组。
    if (s.swi == 0) {
      zero_swi_count += 1;
    }
    // 无论是否切换，其他四类事件都计入各自总数。
    sum_cyc += s.cyc;
    sum_cmiss += s.cmiss;
    sum_bmiss += s.bmiss;
    sum_ins += s.ins;
  }

  void reset() {
    call_count = 0;
    sample_count = 0;
    non_zero_swi_count = 0;
    zero_swi_count = 0;
    sum_swi = sum_cyc = sum_cmiss = sum_bmiss = sum_ins = 0;
  }

  void dump(ceph::Formatter* f, cputrace_flags flags, const std::string& counter = "") const {
    f->dump_unsigned("sample_count", sample_count);
    if (flags & HW_PROFILE_SWI) {
      f->open_object_section("context_switches");
      f->dump_unsigned("non_zero_count", non_zero_swi_count);
      f->dump_unsigned("zero_count", zero_swi_count);
      f->dump_unsigned("total", sum_swi);
      if (sample_count) {
        f->dump_float("avg", (double)sum_swi / sample_count);
      }
      f->close_section();
    }

    auto dump_counter = [&](const std::string& name, uint64_t sum) {
      f->open_object_section(name.c_str());
      f->dump_unsigned("total", sum);
      if (sample_count) {
        f->dump_float("avg", static_cast<double>(sum) / sample_count);
      }
      f->close_section();
    };

    if (flags & HW_PROFILE_CYC && (counter.empty() || counter == "cpu_cycles"))
      dump_counter("cpu_cycles", sum_cyc);

    if (flags & HW_PROFILE_CMISS && (counter.empty() || counter == "cache_misses"))
      dump_counter("cache_misses", sum_cmiss);

    if (flags & HW_PROFILE_BMISS && (counter.empty() || counter == "branch_misses"))
      dump_counter("branch_misses", sum_bmiss);

    if (flags & HW_PROFILE_INS && (counter.empty() || counter == "instructions"))
      dump_counter("instructions", sum_ins);
  }

  void dump_to_stringstream(std::stringstream& ss, cputrace_flags flags) const {
    ss << "sample_count: " << sample_count << "\n";
    if (flags & HW_PROFILE_SWI) {
      ss << "\ncontext_switches:\n";
      ss << "    non_zero_count: " << non_zero_swi_count << "\n";
      ss << "    zero_count: " << zero_swi_count << "\n";
      ss << "    total: " << sum_swi << "\n";
      if (sample_count) {
        ss << "    avg  : " << (double)sum_swi / sample_count << "\n";
      }
    }

    auto dump_counter = [&](const std::string& name, uint64_t sum) {
      ss << name << ":\n";
      ss << "    total: " << sum << "\n";
      if (sample_count) {
        ss << "    avg  : " << (double)sum / sample_count << "\n";
      }
    };

    if (flags & HW_PROFILE_CYC)
      dump_counter("cpu_cycles", sum_cyc);

    if (flags & HW_PROFILE_CMISS)
      dump_counter("cache_misses", sum_cmiss);

    if (flags & HW_PROFILE_BMISS)
      dump_counter("branch_misses", sum_bmiss);

    if (flags & HW_PROFILE_INS)
      dump_counter("instructions", sum_ins);
  }
};

// 一组线程事件的描述符和内核编号，读取时由编号匹配各项。
struct HW_ctx {
  // 组长描述符与下方某个成员共用，负一表示无法整组读取。
  int parent_fd = -1;
  // 上下文切换事件，线程作用域路径优先选它作组长。
  int fd_swi = -1;
  // 周期事件描述符，打开失败时保留负一。
  int fd_cyc = -1;
  // 缓存未命中事件的独立描述符。
  int fd_cmiss = -1;
  // 分支预测失败事件的独立描述符。
  int fd_bmiss = -1;
  // 指令事件的独立描述符。
  int fd_ins = -1;
  // 用内核返回的切换事件编号识别读数，以下编号与各描述符对应。
  uint64_t id_swi = 0;
  // 周期读数的匹配编号。
  uint64_t id_cyc = 0;
  // 缓存未命中读数的匹配编号。
  uint64_t id_cmiss = 0;
  // 分支预测失败读数的匹配编号。
  uint64_t id_bmiss = 0;
  // 指令读数的匹配编号。
  uint64_t id_ins = 0;
};

extern HW_ctx HW_ctx_empty;

struct cputrace_anchor {
  const char* name = nullptr;
  pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
  measurement_t global_results{};
  cputrace_flags flags = static_cast<cputrace_flags>(0);
  HW_ctx per_thread_ctx[CPUTRACE_MAX_THREADS] {};
  HW_ctx* active_contexts[CPUTRACE_MAX_THREADS] = {nullptr};
  sample_t start[CPUTRACE_MAX_THREADS] {};
  sample_t end[CPUTRACE_MAX_THREADS] {};
  bool is_capturing[CPUTRACE_MAX_THREADS] = {false};
  uint32_t nest_level[CPUTRACE_MAX_THREADS] = {0};
};

struct cputrace_profiler {
  cputrace_anchor* anchors = nullptr;
  std::atomic<bool> profiling{false};
};

class HW_profile {
public:
  HW_profile(const char* function, uint64_t index, cputrace_flags flags);
  ~HW_profile();

private:
  const char* function;
  uint64_t index;
  cputrace_flags flags;
  struct HW_ctx* ctx;
};

// 在调用线程上按请求位创建并启用事件组。
void HW_init(HW_ctx* ctx, cputrace_flags flags);
// 成组读取累计值，缺失事件保留目标结构原值。
void HW_read(HW_ctx* ctx, sample_t* measure);
// 停用并关闭各事件，组长别名不再单独关闭。
void HW_clean(HW_ctx* ctx);

class HW_guard {
public:
  HW_guard(HW_ctx* ctx, measurement_t* out_measurement)
    : ctx(ctx), meas(out_measurement) {
    if (ctx && meas) {
      HW_read(ctx, &start);
    }
  }
  ~HW_guard() {
    if (ctx && meas) {
      HW_read(ctx, &end);
      sample_t elapsed = end - start;
      meas->sample(elapsed);
    }
  }
private:
  HW_ctx* ctx{nullptr};
  measurement_t* meas{nullptr};
  sample_t start{}, end{};
};

class HW_named_guard {
public:
  HW_named_guard(const char* name, HW_ctx* ctx = nullptr);
  ~HW_named_guard();

private:
  const char* name = nullptr;
  HW_guard guard;
};

measurement_t* get_named_measurement(const std::string& name);

void cputrace_start(ceph::Formatter* f = nullptr);
void cputrace_stop(ceph::Formatter* f = nullptr);
void cputrace_reset(ceph::Formatter* f = nullptr);
void cputrace_dump(ceph::Formatter* f, const std::string& logger = "", const std::string& counter = "");
void cputrace_print_to_stringstream(std::stringstream& ss);

// 每线程共享一个事件组和嵌套扣减量，供事务处理中的多个计数点复用。
struct hw_per_thread_ctx {
private:
  // 线程首次使用时一次性申请全部事件，无需每个事务重新打开。
  hw_per_thread_ctx()
  {
    HW_init(
        &ctx, HW_PROFILE_SWI | HW_PROFILE_CYC | HW_PROFILE_CMISS |
                  HW_PROFILE_BMISS | HW_PROFILE_INS);
  };

  // 线程退出时归还本线程打开的事件描述符。
  ~hw_per_thread_ctx() { HW_clean(&ctx); };

  // 保存当前线程专用的内核事件组。
  HW_ctx ctx;
  // The idea for stats excluded is related to cases when second sample block
  // is started when we are still inside current block.
  // stats_excluded allows to exlude inner block. Otherwise, we would be measuring
  // some stats twice.
  // 自线程开始采样以来已单独记账的累计增量。
  sample_t stats_excluded;

public:
  // 返回当前线程的实例，作用域必须在同一线程完成。
  static hw_per_thread_ctx* get_thread_local();

  // 读取扣除已记账增量后的累计值，入口和出口使用同一口径。
  sample_t read()
  {
    // 初始各项为零，未返回的事件不会带入上一次栈变量的值。
    sample_t s;
    // 从组长一次读出当前线程各事件的累计计数。
    HW_read(&ctx, &s);
    // 两次读数相减时，只有区间内新增的排除量会影响结果。
    s -= stats_excluded;
    return s;
  };

  // 内层退出后立即累计它的净增量，避免外层再次记入。
  void exclude_stats(const sample_t& exclude)
  {
    stats_excluded += exclude;
  }

  // 将线程私有差值汇入调用点共享的统计对象。
  static void sample(
    const sample_t& elapsed,
    measurement_t& mmt,
    ceph::mutex& lock)
  {
    // 同一计数点的线程共用这把锁，读取硬件计数时无需持有它。
    std::lock_guard _(lock);
    // 在一个临界区内一起更新样本数和各项总量。
    mmt.sample(elapsed);
  }
};

// 按业务组件登记计数点，组只保存对统计对象的引用。
struct cpucounter_group {
  // 组名由创建者提供，须比注册记录活得久。
  const char* name;
  // 每个名称关联调用点静态对象中的累计量。
  std::vector<std::pair<const char*, measurement_t&>> counters;
  // 创建组件级计数组时登记自身地址。
  cpucounter_group(const char* name)
  : name(name) {
    // 注册表不接管对象所有权，调用方须维持组的寿命。
    register_group(this);
  }
  // 将组加入进程共享列表，供后续遍历。
  void register_group(cpucounter_group* group);
};

// 每次进入业务作用域取起始值，离开时只提交扣除嵌套后的增量。
struct measure_scope {
  // 绑定该调用点的累计量和配套互斥锁。
  measure_scope(
    measurement_t& measure,
    ceph::mutex& mutex)
  : measure(measure), mutex(mutex)
  {
    // 获取执行当前业务代码的线程所拥有的事件组。
    tl_ctx = hw_per_thread_ctx::get_thread_local();
    // 在进入时扣除历史排除量，作为本次差分的基线。
    start = tl_ctx->read();
  }
  // 提前返回也经析构结算当前作用域。
  ~measure_scope() {
    // 结束读数已经扣掉区间内单独结算的内层开销。
    sample_t elapsed = tl_ctx->read() - start;
    // 先从外层的后续读数中排除本次净增量。
    tl_ctx->exclude_stats(elapsed);
    // 再将净增量提交到共享统计，锁等待发生在结束采样之后。
    tl_ctx->sample(elapsed, measure, mutex);
  }
  private:
  // 借用静态计数点中的结果对象。
  measurement_t& measure;
  // 同一计数点的并发提交由这把锁串行化。
  ceph::mutex&   mutex;
  // 借用本线程实例，作用域不负责关闭事件。
  hw_per_thread_ctx* tl_ctx;
  // 每次调用独立保存入口基线，嵌套不会覆盖外层值。
  sample_t       start;
};

// 每个宏调用位置只创建一份注册记录，所有执行线程共享它。
struct register_trace_scope {
  // 持有组内引用所指向的实际统计数据。
  measurement_t val;
  // 只保护该点的样本合并，不覆盖整个计数组。
  ceph::mutex mutex;
  // 用业务名称创建锁，并建立组内名称到统计对象的关联。
  register_trace_scope(cpucounter_group& group, const char* name)
  : mutex(ceph::make_mutex(name)) {
    // 这里追加的是引用，后续采样直接更新同一个对象。
    group.counters.emplace_back(name, val);
  }
};

// 静态对象只登记一次，自动对象则在每次进入和退出时取样。
#define MEASURE_SCOPE(x, y) \
  static register_trace_scope _##y##_(x, #y); \
  measure_scope _(_##y##_.val, _##y##_.mutex)

#endif
