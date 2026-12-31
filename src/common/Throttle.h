// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_THROTTLE_H
#define CEPH_THROTTLE_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iosfwd>
#include <list>
#include <map>

#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "common/ThrottleInterface.h"
#include "common/Timer.h"
#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

/**
 * @class Throttle
 * Throttles the maximum number of active requests.
 *
 * This class defines the maximum number of slots currently taken away. The
 * excessive requests for more of them are delayed, until some slots are put
 * back, so @p get_current() drops below the limit after fulfills the requests.
 */
// 按请求数或字节等统一单位限制在途量，等待者按入队顺序获准。
class Throttle final : public ThrottleInterface {
  // 借用运行环境，初始化时读取统计配置。
  CephContext *cct;
  // 区分不同资源对应的限流实例。
  const std::string name;
  PerfCountersRef logger;
  // 分别记录已占数量和限额，限额为零时不阻塞。
  std::atomic<int64_t> count = { 0 }, max = { 0 };
  // 串行化等待队列、限额调整和常规申请的检查与记账。
  std::mutex lock;
  // 每个等待者独占一个稳定的链表节点，只有队首有资格通过。
  std::list<std::condition_variable> conds;
  // 构造时决定是否启用可选统计路径。
  const bool use_perf;

public:
  // 初始限额须非负，默认零允许请求直接通过。
  Throttle(CephContext *cct, const std::string& n, int64_t m = 0, bool _use_perf = true);
  // 销毁前调用方须确保不存在排队线程。
  ~Throttle() override;

private:
  // 由持锁方更新限额并提示队首重算条件。
  void _reset_max(int64_t m);
  // 判断新增数量是否触发容量等待，排队顺序由外层另查。
  bool _should_wait(int64_t c) const {
    // 在一次判定内复用同一个限额读数。
    int64_t m = max;
    // 取当前已占量，强制占用路径也可修改此原子值。
    int64_t cur = count;
    // 等于上限的申请要等到空闲，严格大于上限的申请只在已有占用超限时等待。
    return
      m &&
      ((c <= m && cur + c > m) || // normally stay under max
       (c >= m && cur > m));     // except for large c
  }

  // 等待容量与队首资格，返回是否经过等待路径，调用方随后记账。
  bool _wait(int64_t c, std::unique_lock<std::mutex>& l);

public:
  /**
   * gets the number of currently taken slots
   * @returns the number of taken slots
   */
  // 读取已占数快照，不预留后续可用额度。
  int64_t get_current() const {
    return count;
  }

  /**
   * get the max number of slots
   * @returns the max number of slots
   */
  // 读取当前配置的上限，零表示不做容量等待。
  int64_t get_max() const { return max; }

  /**
   * return true if past midpoint
   */
  // 按整数除法截断后的半数比较，零上限且零占用也返回真。
  bool past_midpoint() const {
    return count >= max / 2;
  }

  /**
   * set the new max number, and wait until the number of taken slots drains
   * and drops below this limit.
   *
   * @param m the new max number
   * @returns true if this method is blocked, false it it returns immediately
   */
  // 可先调整非零限额，再以零新增量等待，已有占用等于上限即可通过。
  bool wait(int64_t m = 0);

  /**
   * take the specified number of slots from the stock regardless the throttling
   * @param c number of slots to take
   * @returns the total number of taken slots
   */
  // 绕过排队强制占用，零上限时直接返回零且不增加计数。
  int64_t take(int64_t c = 1) override;

  /**
   * get the specified amount of slots from the stock, but will wait if the
   * total number taken by consumer would exceed the maximum number.
   * @param c number of slots to get
   * @param m new maximum number to set, ignored if it is 0
   * @returns true if this request is blocked due to the throttling, false 
   * otherwise
   */
  // 取得额度后返回是否曾等待，返回假也可能已经成功计入占用。
  bool get(int64_t c = 1, int64_t m = 0);

  /**
   * the unblocked version of @p get()
   * @returns true if it successfully got the requested amount,
   * or false if it would block.
   */
  // 非阻塞申请，返回真才表示已经取得额度。
  bool get_or_fail(int64_t c = 1);

  /**
   * put slots back to the stock
   * @param c number of slots to return
   * @returns number of requests being hold after this
   */
  // 按原单位归还，零上限时仍扣计数但固定返回零。
  int64_t put(int64_t c = 1) override;
   /**
   * reset the zero to the stock
   */
  // 清零占用并提醒队首，调用者须避免再归还已清掉的旧额度。
  void reset();

  // 单独调整限额，可传零解除容量限制。
  void reset_max(int64_t m) {
    // 与等待者检查队首条件共用同一把锁。
    std::lock_guard l(lock);
    // 仅更新并通知，不等待已有占用降到新限额。
    _reset_max(m);
  }
};

/**
 * BackoffThrottle
 *
 * Creates a throttle which gradually induces delays when get() is called
 * based on params low_threshold, high_threshold, expected_throughput,
 * high_multiple, and max_multiple.
 *
 * In [0, low_threshold), we want no delay.
 *
 * In [low_threshold, high_threshold), delays should be injected based
 * on a line from 0 at low_threshold to
 * high_multiple * (1/expected_throughput) at high_threshold.
 *
 * In [high_threshold, 1), we want delays injected based on a line from
 * (high_multiple * (1/expected_throughput)) at high_threshold to
 * (high_multiple * (1/expected_throughput)) +
 * (max_multiple * (1/expected_throughput)) at 1.
 *
 * Let the current throttle ratio (current/max) be r, low_threshold be l,
 * high_threshold be h, high_delay (high_multiple / expected_throughput) be e,
 * and max_delay (max_multiple / expected_throughput) be m.
 *
 * delay = 0, r \in [0, l)
 * delay = (r - l) * (e / (h - l)), r \in [l, h)
 * delay = e + (r - h)((m - e)/(1 - h))
 */
// 在硬容量限制之外，依据已有占用比例逐段增加每单位等待时长。
class BackoffThrottle {
  // 标识这组退避参数对应的资源。
  const std::string name;
  PerfCountersRef logger;

  // 同时保护退避曲线、占用量和等待次序。
  std::mutex lock;
  // 条件等待期间允许暂时释放互斥量。
  using locker = std::unique_lock<std::mutex>;

  // 下一个等待者要复用的条件变量下标。
  unsigned next_cond = 0;

  /// allocated once to avoid constantly allocating new ones
  // 固定长度的条件变量池，可能有多个排队者共用一个条件变量。
  std::vector<std::condition_variable> conds;

  // 是否尝试为本实例启用统计。
  const bool use_perf;

  /// pointers into conds
  // 链表节点代表排队位置，指针相同的等待者仍可区分先后。
  std::list<std::condition_variable*> waiters;

  // 在队尾登记等待者，返回标识本次排队的迭代器。
  std::list<std::condition_variable*>::iterator _push_waiter() {
    // 先取本轮下标，条件变量池必须至少有一个元素。
    unsigned next = next_cond++;
    // 到达池尾后从零开始复用，池大小不限制实际排队数。
    if (next_cond == conds.size())
      next_cond = 0;
    // 迭代器在其他等待者插入或离队时仍指向本节点。
    return waiters.insert(waiters.end(), &(conds[next]));
  }

  // 提醒当前队首重新检查容量与延时。
  void _kick_waiters() {
    // 有排队者才访问首节点，共用条件变量时要广播以免只唤醒后继。
    if (!waiters.empty())
      waiters.front()->notify_all();
  }

  /// see above, values are in [0, 1].
  // 低于该占用比例时不附加延时。
  double low_threshold = 0;
  // 达到该比例时切换到第二段斜率。
  double high_threshold = 1;

  /// see above, values are in seconds
  // 高阈值对应的每单位延时，单位为秒。
  double high_delay_per_count = 0;
  // 满载目标对应的每单位延时，单位为秒。
  double max_delay_per_count = 0;

  /// Filled in in set_params
  // 从低阈值向高阈值增长的斜率，区间为空时置零。
  double s0 = 0; ///< e / (h - l), l != h, 0 otherwise
  // 从高阈值向满载增长的斜率，高阈值为一时置零。
  double s1 = 0; ///< (m - e)/(1 - h), 1 != h, 0 otherwise

  /// max
  // 计算负载比例与容量等待共用的上限，零关闭两种限制。
  uint64_t max = 0;
  // 已占资源总量，含跳过等待直接计入的部分。
  uint64_t current = 0;

  // 根据本次申请量和申请前的占用比例计算目标延时。
  ceph::timespan _get_delay(uint64_t c) const;

public:
  /**
   * set_params
   *
   * Sets params.  If the params are invalid, returns false
   * and populates errstream (if non-null) with a user comprehensible
   * explanation.
   */
  // 校验阈值与倍率后成组更新，吞吐量按每秒可处理的资源单位传入。
  bool set_params(
    double _low_threshold,
    double _high_threshold,
    double expected_throughput,
    double high_multiple,
    double max_multiple,
    uint64_t throttle_max,
    std::ostream *errstream);

  // 等到允许占用后返回队首阶段耗时，快速通过返回零。
  ceph::timespan get(uint64_t c = 1);
  // 零增量也要遵守已有等待次序与容量条件。
  ceph::timespan wait() {
    return get(0);
  }
  // 扣除已归还的数量并通知队首重新计算。
  uint64_t put(uint64_t c = 1);
  // 忽略容量和延时直接增加占用。
  uint64_t take(uint64_t c = 1);
  // 持锁读取当前占用量。
  uint64_t get_current();
  // 持锁读取退避计算使用的上限。
  uint64_t get_max();

  // 按预期并发数分配可循环复用的条件变量，发生排队时要求池非空。
  BackoffThrottle(CephContext *cct, const std::string& n,
    unsigned expected_concurrency, ///< [in] determines size of conds
    bool _use_perf = true);
  // 销毁前所有等待者必须已经离队。
  ~BackoffThrottle();
};


/**
 * @class SimpleThrottle
 * This is a simple way to bound the number of concurrent operations.
 *
 * It tracks the first error encountered, and makes it available
 * when all requests are complete. wait_for_ret() should be called
 * before the instance is destroyed.
 *
 * Re-using the same instance isn't safe if you want to check each set
 * of operations for errors, since the return value is not reset.
 */
// 为一批并发操作限制数量，保留首个未忽略的负结果。
class SimpleThrottle {
public:
  // 上限须允许至少一项启动，可选择忽略对象不存在的错误。
  SimpleThrottle(uint64_t max, bool ignore_enoent);
  // 析构前调用方需排空操作和等待线程。
  ~SimpleThrottle();
  // 等待空位并登记一项在途操作。
  void start_op();
  // 交回一个名额，成功与失败都要调用。
  void end_op(int r);
  // 查询是否已保存错误，不等待其他操作结束。
  bool pending_error() const;
  // 等到在途数为零，读取结果后仍保留错误记录。
  int wait_for_ret();
private:
  // 保护名额、等待人数及首错选择，查询错误也需取锁。
  mutable std::mutex m_lock;
  // 名额等待和整批排空共用，醒来各自检查条件。
  std::condition_variable m_cond;
  // 同时允许启动的操作数，零会阻止首次启动。
  uint64_t m_max;
  // 已启动但尚未归还名额的操作数。
  uint64_t m_current = 0;
  // 初始零表示尚未遇到需上报的错误。
  int m_ret = 0;
  // 为真时跳过负的对象不存在错误，仍释放相应名额。
  bool m_ignore_enoent;
  // 记录处于两种条件等待调用中的线程数，供析构核验。
  uint32_t waiters = 0;
};


// 前置声明供异步回调保存所属限流器指针。
class OrderedThrottle;

// 将异步返回值关联到提交序号，交由限流器按序交付。
class C_OrderedThrottle : public Context {
public:
  // 保存启动时分配的序号，即使底层逆序完成也能定位结果。
  C_OrderedThrottle(OrderedThrottle *ordered_throttle, uint64_t tid)
    : m_ordered_throttle(ordered_throttle), m_tid(tid) {
  }

protected:
  // 只发布结果，最终业务回调负责归还名额。
  void finish(int r) override;

private:
  // 借用限流器，所有异步通知完成前不能销毁它。
  OrderedThrottle *m_ordered_throttle;
  // 本次申请在结果表中的唯一键。
  uint64_t m_tid;
};

/**
 * @class OrderedThrottle
 * Throttles the maximum number of active requests and completes them in order
 *
 * Operations can complete out-of-order but their associated Context callback
 * will completed in-order during invocation of start_op() and wait_for_ret()
 */
// 允许底层并行完成，由启动方或排空方驱动业务回调顺序执行。
class OrderedThrottle {
public:
  // 设置并发名额和对象不存在错误的过滤策略。
  OrderedThrottle(uint64_t max, bool ignore_enoent);
  // 销毁前需自行驱动并排空有序回调。
  ~OrderedThrottle();

  // 保存业务回调，返回应交给底层异步操作的中间回调。
  C_OrderedThrottle *start_op(Context *on_finish);
  // 在业务处理结束后归还名额并报告最终结果。
  void end_op(int r);

  // 仅查询已由业务方上报的错误，尚未交付的结果不在其中。
  bool pending_error() const;
  // 驱动连续就绪的回调并等待所有已占名额归还。
  int wait_for_ret();

protected:
  // 允许中间回调按序号发布底层完成结果。
  friend class C_OrderedThrottle;

  // 记录异步结果并唤醒负责按序交付的线程。
  void finish_op(uint64_t tid, int r);

private:
  // 每个提交序号有独立的完成标志、返回码和业务接收者。
  struct Result {
    // 区分未完成与结果恰为零的成功操作。
    bool finished;
    // 保存底层返回值，业务处理后的结果可与之不同。
    int ret_val;
    // 轮到该序号时由交付线程调用的非空回调。
    Context *on_finish;

    // 新建结果槽时先保存接收者，等待异步方填值。
    Result(Context *_on_finish = NULL)
      : finished(false), ret_val(0), on_finish(_on_finish) {
    }
  };

  // 以提交序号排序，最小键决定能否继续交付。
  typedef std::map<uint64_t, Result> TidResult;

  // 保护序号、结果表和名额，调用外部回调期间暂时释放。
  mutable std::mutex m_lock;
  // 结果就绪与名额归还都可能推动等待线程继续。
  std::condition_variable m_cond;
  // 正在占用名额的操作数上限，不能用零表示无限制。
  uint64_t m_max;
  // 名额从启动获准保持到业务方调用结束接口。
  uint64_t m_current = 0;
  // 保存首个需传播的业务错误，等待返回不自动清除。
  int m_ret_val = 0;
  // 仅影响最终错误汇总，不过滤递交给业务回调的结果。
  bool m_ignore_enoent;

  // 下一次登记申请时分配的序号。
  uint64_t m_next_tid = 0;
  // 下一项应交付的序号，当前回调返回后才推进。
  uint64_t m_complete_tid = 0;

  // 也保存已完成但仍在等待前序的结果。
  TidResult m_tid_result;

  // 持锁摘取连续就绪项，逐个解锁调用外部代码。
  void complete_pending_ops(std::unique_lock<std::mutex>& l);
  // 统计条件等待者，析构时应为零。
  uint32_t waiters = 0;
};


// 用周期补充的令牌限制速率，缺额请求依次等待异步通知。
class TokenBucketThrottle {
  // 将累计库存与本轮可立即消耗的额度分开维护。
  struct Bucket {
    // 借用所属限流器传入的运行环境。
    CephContext *cct;
    // 按所属限流器名称区分令牌桶。
    const std::string name;

    // 尚未消耗的总库存，允许跨周期累积。
    uint64_t remain;
    // 即时可用令牌的上限，来自突发速率或默认平均速率。
    uint64_t max;
    // 库存上限由即时上限乘允许突发的秒数得到。
    uint64_t capacity;
    // 当前可取的令牌数，消耗时同时扣减总库存。
    uint64_t available;

    // 初始库存和可用量都按传入的突发值设置。
    Bucket(CephContext *cct, const std::string &name, uint64_t m)
      : cct(cct), name(name), remain(m), max(m), capacity(m), available(m) {}

    // 允许部分取得，返回实际扣除量。
    uint64_t get(uint64_t c);
    // 按平均量增加库存，按突发倍率恢复可用额度。
    uint64_t put(uint64_t tokens, double burst_ratio);
    // 调整库存容量并按新上限裁剪可用额度。
    void set_max(uint64_t max, uint64_t burst_seconds);
  };

  // 为每个未放行请求保留剩余欠额和恢复入口。
  struct Blocker {
    // 仅记录已经扣除部分之外仍需取得的令牌数。
    uint64_t tokens_requested;
    // 待足额或解除限制时执行一次的恢复回调。
    Context *ctx;

    // 将缺额与本次请求的通知绑定到同一队列节点。
    Blocker(uint64_t _tokens_requested, Context* _ctx)
      : tokens_requested(_tokens_requested), ctx(_ctx) {}
  };

  // 外部服务提供的运行上下文。
  CephContext *m_cct;
  // 标识具体速率维度，例如镜像每秒读字节数。
  const std::string m_name;
  // 内嵌令牌桶，所有申请与补充共用其库存。
  Bucket m_throttle;
  // 配置的突发速率，零表示采用平均速率作为桶上限。
  uint64_t m_burst = 0;
  // 每秒平均令牌数，零表示解除该项限流。
  uint64_t m_avg = 0;
  // 借用外部定时器，生命周期须覆盖最后一次取消。
  SafeTimer *m_timer;
  // 定时事件的登记和撤销使用定时器所属的锁。
  ceph::mutex *m_timer_lock;
  // 最近一次登记的定时回调指针，用作取消事件的键。
  Context *m_token_ctx = nullptr;
  // 未满足请求按到达顺序排列，后继不能先取零散令牌。
  std::list<Blocker> m_blockers;
  // 保护库存、限额参数和等待队列，执行恢复回调前释放。
  ceph::mutex m_lock;

  // minimum of the filling period.
  // 补充间隔下限以毫秒计，避免高速率下过于频繁地调度。
  uint64_t m_tick_min = 50;
  // tokens filling period, its unit is millisecond.
  // 由平均速率推算并按下限修正的毫秒间隔。
  uint64_t m_tick = 0;
  /**
   * These variables are used to calculate how many tokens need to be put into
   * the bucket within each tick.
   *
   * In actual use, the tokens to be put per tick(m_avg / m_ticks_per_second)
   * may be a floating point number, but we need an 'uint64_t' to put into the
   * bucket.
   *
   * For example, we set the value of rate to be 950, means 950 iops(or bps).
   *
   * In this case, the filling period(m_tick) should be 1000 / 950 = 1.052,
   * which is too small for the SafeTimer. So we should set the period(m_tick)
   * to be 50(m_tick_min), and 20 ticks in one second(m_ticks_per_second).
   * The tokens filled in bucket per tick is 950 / 20 = 47.5, not an integer.
   *
   * To resolve this, we use a method called tokens_filled(m_current_tick) to
   * calculate how many tokens will be put so far(until m_current_tick):
   *
   *   tokens_filled = m_current_tick / m_ticks_per_second * m_avg
   *
   * And the difference between two ticks will be the result we expect.
   *   tokens in tick 0: (1 / 20 * 950) - (0 / 20 * 950) =  47 -   0 = 47
   *   tokens in tick 1: (2 / 20 * 950) - (1 / 20 * 950) =  95 -  47 = 48
   *   tokens in tick 2: (3 / 20 * 950) - (2 / 20 * 950) = 142 -  95 = 47
   *
   * As a result, the tokens filled in one second will shown as this:
   *   tick    | 1| 2| 3| 4| 5| 6| 7| 8| 9|10|11|12|13|14|15|16|17|18|19|20|
   *   tokens  |47|48|47|48|47|48|47|48|47|48|47|48|47|48|47|48|47|48|47|48|
   */
  // 用整数除法计算每组补充次数，作为累计令牌公式的分母。
  uint64_t m_ticks_per_second = 0;
  // 记录本组已补充的周期数，达到组长后重新计数。
  uint64_t m_current_tick = 0;

  // period for the bucket filling tokens, its unit is seconds.
  // 传给定时器的秒数，由毫秒间隔换算得到。
  double m_schedule_tick = 1.0;

public:
  // 绑定外部定时设施，首次调度由设置限额触发。
  TokenBucketThrottle(CephContext *cct, const std::string &name,
                      uint64_t burst, uint64_t avg,
                      SafeTimer *timer, ceph::mutex *timer_lock);

  // 取消后续定时事件，并通知仍在排队的请求继续。
  ~TokenBucketThrottle();

  // 返回实例持有的名称引用，供配置方标识对应的速率维度。
  const std::string &get_name() {
    return m_name;
  }

  // 在持有桶锁时封装恢复入口并把欠额追加到队尾。
  template <typename T, typename MF, typename I>
  void add_blocker(uint64_t c, T&& t, MF&& mf, I&& item, uint64_t flag) {
    // 延长请求参数的保存时间，接收对象本身仍须由调用方保证存活。
    auto ctx = new LambdaContext(
      [t, mf, item=std::forward<I>(item), flag](int) mutable {
        // 恢复时把请求和本限流维度的标志传回原成员函数。
        (t->*mf)(std::forward<I>(item), flag);
      });
    // 队列接手回调，调用者无需另行安排重试。
    m_blockers.emplace_back(c, ctx);
  }

  // 返回真表示请求已排队，假表示此限流维度可立即通过。
  template <typename T, typename MF, typename I>
  bool get(uint64_t c, T&& t, MF&& mf, I&& item, uint64_t flag) {
    bool wait = false;
    uint64_t got = 0;
    // 把检查队列、扣减库存和登记欠额串行化。
    std::lock_guard lock(m_lock);
    // 有前驱时不尝试消耗令牌，整个申请量都需排队。
    if (!m_blockers.empty()) {
      // Keep the order of requests, add item after previous blocked requests.
      wait = true;
    } else {
      // 没有积压且关闭限流时直接放行，不创建回调。
      if (0 == m_throttle.max || 0 == m_avg)
        return false;

      // 尽量先取得现有令牌，允许一次请求跨多个周期满足。
      got = m_throttle.get(c);
      // 部分取得的额度已实际扣除，后续只等差额。
      if (got < c) {
        // Not enough tokens, add a blocker for it.
        wait = true;
      }
    }

    // 仅等待路径需要保留调用方提供的恢复参数。
    if (wait) {
      // 传入剩余欠额，防止下次补充时重复扣费。
      add_blocker(c - got, std::forward<T>(t), std::forward<MF>(mf),
                  std::forward<I>(item), flag);
    }

    // 调用方据此决定立即标记就绪还是等待回调。
    return wait;
  }

  // 按每秒速率和突发秒数配置，突发非零且低于平均值时拒绝。
  int set_limit(uint64_t average, uint64_t burst, uint64_t burst_seconds);
  // 修改毫秒下限，下一次计算调度周期时生效。
  void set_schedule_tick_min(uint64_t tick);

private:
  // 计算本组截至指定周期应补充的整数令牌总数。
  uint64_t tokens_filled(double tick);
  // 用相邻累计量的差分配本周期令牌。
  uint64_t tokens_this_tick();
  // 补充库存并按队首顺序移交已经满足的请求。
  void add_tokens();
  // 登记下一次定时事件并立即执行本轮补充。
  void schedule_timer();
  // 在定时器锁下撤销最近登记的回调。
  void cancel_timer();
};

#endif
