// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Throttle.h"

#include "include/scope_guard.h"

#include "common/ceph_time.h"
#include "common/perf_counters.h"


// re-include our assert to clobber the system one; fix dout:
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_throttle

#undef dout_prefix
#define dout_prefix *_dout << "throttle(" << name << " " << (void*)this << ") "

using std::list;
using std::ostream;
using std::string;

using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan;

enum {
  l_throttle_first = 532430,
  l_throttle_val,
  l_throttle_max,
  l_throttle_get_started,
  l_throttle_get,
  l_throttle_get_sum,
  l_throttle_get_or_fail_fail,
  l_throttle_get_or_fail_success,
  l_throttle_take,
  l_throttle_take_sum,
  l_throttle_put,
  l_throttle_put_sum,
  l_throttle_wait,
  l_throttle_last,
};

// 用调用方选定的资源单位设置初始限额，统计开关不改变限流条件。
Throttle::Throttle(CephContext *cct, const std::string& n, int64_t m,
		   bool _use_perf)
  : cct(cct), name(n), max(m),
    use_perf(_use_perf)
{
  // 拒绝负上限，零表示申请时不做容量等待。
  ceph_assert(m >= 0);

  if (!use_perf)
    return;

  if (cct->_conf->throttler_perf_counter) {
    PerfCountersBuilder b(cct, string("throttle-") + name, l_throttle_first, l_throttle_last);
    b.add_u64(l_throttle_val, "val", "Currently taken slots");
    b.add_u64(l_throttle_max, "max", "Max value for throttle");
    b.add_u64_counter(l_throttle_get_started, "get_started", "Number of get calls, increased before wait");
    b.add_u64_counter(l_throttle_get, "get", "Gets");
    b.add_u64_counter(l_throttle_get_sum, "get_sum", "Got data");
    b.add_u64_counter(l_throttle_get_or_fail_fail, "get_or_fail_fail", "Get blocked during get_or_fail");
    b.add_u64_counter(l_throttle_get_or_fail_success, "get_or_fail_success", "Successful get during get_or_fail");
    b.add_u64_counter(l_throttle_take, "take", "Takes");
    b.add_u64_counter(l_throttle_take_sum, "take_sum", "Taken data");
    b.add_u64_counter(l_throttle_put, "put", "Puts");
    b.add_u64_counter(l_throttle_put_sum, "put_sum", "Put data");
    b.add_time_avg(l_throttle_wait, "wait", "Waiting latency");

    logger = { b.create_perf_counters(), cct };
    cct->get_perfcounters_collection()->add(logger.get());
    logger->set(l_throttle_max, max);
  }
}

// 销毁时要求所有条件等待节点均已退出。
Throttle::~Throttle()
{
  // 与等待节点的插入和清理互斥检查。
  std::lock_guard l(lock);
  // 条件变量随链表销毁，不能仍有线程在其上睡眠。
  ceph_assert(conds.empty());
}

// 持锁更新容量，已排队请求在重新取得锁后按新值判断。
void Throttle::_reset_max(int64_t m)
{
  // lock must be held.
  // 上限相同时不触发额外唤醒。
  if (max == m)
    return;
  // 只通知当前有资格通过的队首，其他请求由前驱离队时传递通知。
  if (!conds.empty())
    conds.front().notify_one();
  if (logger)
    logger->set(l_throttle_max, m);
  // 通知虽先发出，等待者必须在本次解锁后才能复查上限。
  max = m;
}

// 同时等待容量可用和轮到本请求，返回时仍持有调用方的锁。
bool Throttle::_wait(int64_t c, std::unique_lock<std::mutex>& l)
{
  mono_time start;
  // 默认快速通过，仅排队路径会报告等待。
  bool waited = false;
  // 即使小请求能够放下，也不能越过已经排队的大请求。
  if (_should_wait(c) || !conds.empty()) { // always wait behind other waiters.
    {
      // 为本线程在队尾建立独立的等待条件。
      auto cv = conds.emplace(conds.end());
      // 将节点清理限定在内层作用域，确保通知后继前已移除自己。
      auto w = make_scope_guard([this, cv]() {
	  // 等待结束并重新持锁后删除本节点，队首位置随之移动。
	  conds.erase(cv);
	});
      // 记录走过排队路径，返回值不代表是否成功占用。
      waited = true;
      ldout(cct, 2) << "_wait waiting..." << dendl;
      if (logger)
	start = mono_clock::now();

      // 睡眠时释放互斥量，醒来必须同时满足容量约束和队首身份。
      cv->wait(l, [this, c, cv]() { return (!_should_wait(c) &&
					    cv == conds.begin()); });
      ldout(cct, 2) << "_wait finished waiting" << dendl;
      if (logger) {
	logger->tinc(l_throttle_wait, mono_clock::now() - start);
      }
    }
    // wake up the next guy
    // 此时原队首节点已删除，若仍有空间就让新队首继续判断。
    if (!conds.empty())
      conds.front().notify_one();
  }
  // 调用方仍需在释放锁前记入本次占用。
  return waited;
}

// 可调整上限并等待现有占用不再超限，本次不额外取用资源。
bool Throttle::wait(int64_t m)
{
  // 当前无限制且没有指定新上限时无需进入等待队列。
  if (0 == max && 0 == m) {
    return false;
  }

  // 把可选的上限更新与随后检查放在同一临界区。
  std::unique_lock l(lock);
  // 非零参数表示替换上限，零沿用现有配置。
  if (m) {
    ceph_assert(m > 0);
    // 新上限也适用于已经排队的其他请求。
    _reset_max(m);
  }
  ldout(cct, 10) << "wait" << dendl;
  // 新增量为零，等到当前用量等于上限就可能通过。
  return _wait(0, l);
}

// 强制记入已经发生的占用，不检查容量也不等待前驱。
int64_t Throttle::take(int64_t c)
{
  // 禁用时此入口不增加计数，与普通获取的快速路径不同。
  if (0 == max) {
    return 0;
  }
  // 强制占用也必须用非负数量表示。
  ceph_assert(c >= 0);
  ldout(cct, 10) << "take " << c << dendl;
  // 原子累加可使占用超过上限，后续常规申请会看到压力。
  count += c;
  if (logger) {
    logger->inc(l_throttle_take);
    logger->inc(l_throttle_take_sum, c);
    logger->set(l_throttle_val, count);
  }
  // 再次读取总量，期间可能已有其他线程归还。
  return count;
}

// 取得指定额度并报告是否排队，返回假时也已记账。
bool Throttle::get(int64_t c, int64_t m)
{
  // 未开启限流且不要求设置上限时跳过队列锁。
  if (0 == max && 0 == m) {
    // 仍累加实际占用，便于配对归还和后续启用限流。
    count += c;
    return false;
  }

  // 限流路径要求申请数量非负。
  ceph_assert(c >= 0);
  ldout(cct, 10) << "get " << c << " (" << count.load() << " -> " << (count.load() + c) << ")" << dendl;
  if (logger) {
    logger->inc(l_throttle_get_started);
  }
  bool waited = false;
  {
    // 与其他常规申请串行检查并占用，睡眠期间允许归还方进入。
    std::unique_lock l(lock);
    // 指定新限额时先校验，再按新值决定本次是否等待。
    if (m) {
      ceph_assert(m > 0);
      // 同一次调用可能因调低限额而进入等待。
      _reset_max(m);
    }
    // 等到队首且容量允许，返回时已经重新取得锁。
    waited = _wait(c, l);
    // 在后继能检查容量之前先扣掉本次所需额度。
    count += c;
  }
  if (logger) {
    logger->inc(l_throttle_get);
    logger->inc(l_throttle_get_sum, c);
    logger->set(l_throttle_val, count);
  }
  // 调用方只能据此判断是否经过等待路径。
  return waited;
}

/* Returns true if it successfully got the requested amount,
 * or false if it would block.
 */
// 尝试一次立即申请，不能通过时不排队也不占用资源。
bool Throttle::get_or_fail(int64_t c)
{
  // 无限额时直接计入占用并报告成功。
  if (0 == max) {
    count += c;
    return true;
  }

  // 启用限流后只接受非负申请量。
  assert (c >= 0);
  bool result = false;
  {
    // 持锁检查队列顺序，避免与前驱入队或其他常规申请交错。
    std::lock_guard l(lock);
    // 容量不足或已有排队者都立即失败，重试由调用方安排。
    if (_should_wait(c) || !conds.empty()) {
      ldout(cct, 10) << "get_or_fail " << c << " failed" << dendl;
      result = false;
    } else {
      ldout(cct, 10) << "get_or_fail " << c << " success (" << count.load()
	<< " -> " << (count.load() + c) << ")" << dendl;
      // 仅在通过两项检查时计入占用。
      count += c;
      result = true;
    }
  }

  if (logger) {
    if (result) {
      logger->inc(l_throttle_get_or_fail_success);
      logger->inc(l_throttle_get);
      logger->inc(l_throttle_get_sum, c);
      logger->set(l_throttle_val, count);
    } else {
      logger->inc(l_throttle_get_or_fail_fail);
    }
  }
  // 返回真时调用者后续须按同一数量归还。
  return result;
}

// 按实际释放量归还额度，允许队首重新判断容量。
int64_t Throttle::put(int64_t c)
{
  // 无限额时仍抵消普通申请的计数，固定返回零。
  if (0 == max) {
    count -= c;
    return 0;
  }

  // 拒绝用负的归还量隐式增加占用。
  ceph_assert(c >= 0);
  ldout(cct, 10) << "put " << c << " (" << count.load() << " -> "
		 << (count.load()-c) << ")" << dendl;
  int64_t new_count;
  {
    // 与队首检查共用互斥量，使唤醒后的线程看到扣减结果。
    std::lock_guard l(lock);
    // 零数量时保留本次读到的占用值。
    new_count = count;
    // 只有实际释放资源才需要唤醒队首。
    if (c) {
      // 队首重新取锁前，本线程会先完成扣减。
      if (!conds.empty())
	conds.front().notify_one();
      // if count goes negative, we failed somewhere!
      // 防止多还额度把计数减成负数。
      ceph_assert(count >= c);
      // 保存原子扣减得到的新值，供解锁后返回。
      new_count = count -= c;
    }
  }
  if (logger) {
    logger->inc(l_throttle_put);
    logger->inc(l_throttle_put_sum, c);
    logger->set(l_throttle_val, count);
  }

  // 返回本轮记账结果，不重新采样后续并发修改。
  return new_count;
}

// 丢弃全部已有占用记录，保持配置上限不变。
void Throttle::reset()
{
  // 清零与队列检查串行，调用方还需协调旧请求的归还。
  std::lock_guard l(lock);
  // 提醒当前队首在清零后重新检查条件。
  if (!conds.empty())
    conds.front().notify_one();
  // 直接清空占用，不逐项触发业务完成。
  count = 0;
  if (logger) {
    logger->set(l_throttle_val, 0);
  }
}

enum {
  l_backoff_throttle_first = l_throttle_last + 1,
  l_backoff_throttle_val,
  l_backoff_throttle_max,
  l_backoff_throttle_get,
  l_backoff_throttle_get_sum,
  l_backoff_throttle_take,
  l_backoff_throttle_take_sum,
  l_backoff_throttle_put,
  l_backoff_throttle_put_sum,
  l_backoff_throttle_wait,
  l_backoff_throttle_last,
};

// 构造时一次性分配等待条件池，排队时按下标循环使用。
BackoffThrottle::BackoffThrottle(CephContext *cct, const std::string& n,
				 unsigned expected_concurrency, bool _use_perf)
  : name(n),
    conds(expected_concurrency),///< [in] determines size of conds
    use_perf(_use_perf)
{
  if (!use_perf)
    return;

  if (cct->_conf->throttler_perf_counter) {
    PerfCountersBuilder b(cct, string("throttle-") + name,
			  l_backoff_throttle_first, l_backoff_throttle_last);
    b.add_u64(l_backoff_throttle_val, "val", "Currently available throttle");
    b.add_u64(l_backoff_throttle_max, "max", "Max value for throttle");
    b.add_u64_counter(l_backoff_throttle_get, "get", "Gets");
    b.add_u64_counter(l_backoff_throttle_get_sum, "get_sum", "Got data");
    b.add_u64_counter(l_backoff_throttle_take, "take", "Takes");
    b.add_u64_counter(l_backoff_throttle_take_sum, "take_sum", "Taken data");
    b.add_u64_counter(l_backoff_throttle_put, "put", "Puts");
    b.add_u64_counter(l_backoff_throttle_put_sum, "put_sum", "Put data");
    b.add_time_avg(l_backoff_throttle_wait, "wait", "Waiting latency");

    logger = { b.create_perf_counters(), cct };
    cct->get_perfcounters_collection()->add(logger.get());
    logger->set(l_backoff_throttle_max, max);
  }
}

// 条件池销毁前必须已没有排队线程。
BackoffThrottle::~BackoffThrottle()
{
  // 在保护等待链表的锁下核验生命周期约束。
  std::lock_guard l(lock);
  // 避免销毁仍被队列节点引用的条件变量。
  ceph_assert(waiters.empty());
}

// 先汇总配置错误，通过校验后才整体替换退避曲线。
bool BackoffThrottle::set_params(
  double _low_threshold,
  double _high_threshold,
  double _expected_throughput,
  double _high_multiple,
  double _max_multiple,
  uint64_t _throttle_max,
  ostream *errstream)
{
  // 各项独立检查，提供输出流时可一次报告多个问题。
  bool valid = true;
  // 低阈值不得越过高阈值，相等表示中间区间为空。
  if (_low_threshold > _high_threshold) {
    valid = false;
    if (errstream) {
      *errstream << "low_threshold (" << _low_threshold
		 << ") > high_threshold (" << _high_threshold
		 << ")" << std::endl;
    }
  }

  // 满载的延时倍率不能低于进入高负载区时的倍率。
  if (_high_multiple > _max_multiple) {
    valid = false;
    if (errstream) {
      *errstream << "_high_multiple (" << _high_multiple
		 << ") > _max_multiple (" << _max_multiple
		 << ")" << std::endl;
    }
  }

  // 低阈值按占用比例传入，只允许零到一。
  if (_low_threshold > 1 || _low_threshold < 0) {
    valid = false;
    if (errstream) {
      *errstream << "invalid low_threshold (" << _low_threshold << ")"
		 << std::endl;
    }
  }

  // 高阈值也用比例表示，一表示高负载区没有剩余宽度。
  if (_high_threshold > 1 || _high_threshold < 0) {
    valid = false;
    if (errstream) {
      *errstream << "invalid high_threshold (" << _high_threshold << ")"
		 << std::endl;
    }
  }

  // 满载倍率为负会产生无效等待时长。
  if (_max_multiple < 0) {
    valid = false;
    if (errstream) {
      *errstream << "invalid _max_multiple ("
		 << _max_multiple << ")"
		 << std::endl;
    }
  }

  // 高阈值处的倍率同样不能为负。
  if (_high_multiple < 0) {
    valid = false;
    if (errstream) {
      *errstream << "invalid _high_multiple ("
		 << _high_multiple << ")"
		 << std::endl;
    }
  }

  // 此处只拒绝负吞吐量，零仍会进入后续浮点除法。
  if (_expected_throughput < 0) {
    valid = false;
    if (errstream) {
      *errstream << "invalid _expected_throughput("
		 << _expected_throughput << ")"
		 << std::endl;
    }
  }

  // 任何一项失败都保持当前限额和所有曲线参数不变。
  if (!valid)
    return false;

  // 与取用方互斥更新阈值、容量和两个斜率。
  locker l(lock);
  // 保存两个分段边界，后续按申请前的负载选择区间。
  low_threshold = _low_threshold;
  high_threshold = _high_threshold;
  // 用倍率除以每秒吞吐量，得到高阈值处每单位要等待的秒数。
  high_delay_per_count = _high_multiple / _expected_throughput;
  // 同样换算满载时的单位延时，供第二段插值。
  max_delay_per_count = _max_multiple / _expected_throughput;
  // 采用新的容量作为占用比例的分母，零会跳过延时计算。
  max = _throttle_max;

  if (logger)
    logger->set(l_backoff_throttle_max, max);

  // 两阈值分离时按区间宽度计算第一段增长率。
  if (high_threshold - low_threshold > 0) {
    s0 = high_delay_per_count / (high_threshold - low_threshold);
  } else {
    // 阈值重合时没有中间区间，将斜率置零以避开零分母。
    low_threshold = high_threshold;
    s0 = 0;
  }

  // 高阈值小于一时才存在向满载延伸的区间。
  if (1 - high_threshold > 0) {
    // 只对两个目标延时之差插值，高阈值处已有基础延时。
    s1 = (max_delay_per_count - high_delay_per_count)
      / (1 - high_threshold);
  } else {
    // 高阈值达到一时不再增加第二段延时。
    high_threshold = 1;
    s1 = 0;
  }

  // 配置变更可能缩短等待或释放容量，提醒队首按新曲线重算。
  _kick_waiters();
  return true;
}

// 按当前占用率求每单位延时，再按本次申请量放大。
ceph::timespan BackoffThrottle::_get_delay(uint64_t c) const
{
  // 容量为零时关闭退避，也避免用零计算占用比例。
  if (max == 0)
    return ceph::timespan(0);

  // 以已有占用为基数，本次申请尚未记入。
  double r = ((double)current) / ((double)max);
  // 低负载区不主动延迟。
  if (r < low_threshold) {
    return ceph::timespan(0);
  // 中间区间从低阈值处的零延时线性增长。
  } else if (r < high_threshold) {
    // 先将每单位秒数转换为内部时长，再乘申请量。
    return c * ceph::make_timespan(
      (r - low_threshold) * s0);
  } else {
    // 高负载区以高阈值延时为起点，按第二段斜率继续增长。
    return c * ceph::make_timespan(
      high_delay_per_count + ((r - high_threshold) * s1));
  }
}

// 先按到达顺序排队，再由队首同时满足容量和退避要求。
ceph::timespan BackoffThrottle::get(uint64_t c)
{
  // 持锁读取当前负载和曲线，等待期间才允许其他线程改变它们。
  locker l(lock);
  // 用申请前的占用计算是否需要进入慢路径。
  auto delay = _get_delay(c);

  if (logger) {
    logger->inc(l_backoff_throttle_get);
    logger->inc(l_backoff_throttle_get_sum, c);
  }

  // fast path
  // 零延时且无前驱时才可快速通过，空闲桶允许单笔超过上限。
  if (delay.count() == 0 &&
      waiters.empty() &&
      ((max == 0) || (current == 0) || ((current + c) <= max))) {
    // 直接记账，下一位申请者将按更新后的负载计算。
    current += c;

    if (logger) {
      logger->set(l_backoff_throttle_val, current);
    }

    // 快速路径不报告锁竞争或函数本身的耗时。
    return ceph::make_timespan(0);
  }

  // 保存独立的排队位置，避免共享条件变量的线程互相越过。
  auto ticket = _push_waiter();
  // 从入队起计时，包括尚未成为队首的时间。
  auto wait_from = mono_clock::now();
  bool waited = false;

  // 只有本节点成为队首才开始计算自己的退避时间。
  while (waiters.begin() != ticket) {
    // 共用条件变量可能导致提前醒来，重新持锁后复查位置。
    (*ticket)->wait(l);
    waited = true;
  }

  // 返回耗时从成为队首算起，不含前面排队的时间。
  auto start = mono_clock::now();
  // 等待前驱期间占用可能已改变，因此重新求目标延时。
  delay = _get_delay(c);
  // 每次醒来都重新检查硬容量，即便退避时长已经满足。
  while (true) {
    // 有占用且会超限时先等实际归还，空闲时允许超大单笔通过。
    if (max != 0 && current != 0 && (current + c) > max) {
      // 容量限制没有固定到期时间，等待归还或配置变化通知。
      (*ticket)->wait(l);
      waited = true;
    // 容量允许但仍需退避时仅等待剩余时长。
    } else if (delay.count() > 0) {
      // 可因负载改变提前醒来，无需一直睡到旧目标时间。
      (*ticket)->wait_for(l, delay);
      waited = true;
    } else {
      // 两项条件均满足才退出等待循环。
      break;
    }
    // 本线程等待期间后继不能移走当前队首。
    ceph_assert(ticket == waiters.begin());
    // 依据醒来后的占用量和新参数重算完整目标。
    delay = _get_delay(c);
    // 从成为队首时起累计已等时长，容量等待也计入。
    auto elapsed = mono_clock::now() - start;
    // 已等够时将剩余时长归零，避免负值。
    if (delay <= elapsed) {
      delay = timespan::zero();
    } else {
      // 只补足新目标与已等时长之差，避免反复从头计时。
      delay -= elapsed;
    }
  }
  // 持锁移除本节点，将排队资格交给新队首。
  waiters.pop_front();
  // 后继须等本线程完成记账并释放锁后才能复查。
  _kick_waiters();

  // 计入获准的全部申请量，后续应按相同单位归还。
  current += c;

  if (logger) {
    logger->set(l_backoff_throttle_val, current);
    if (waited) {
      logger->tinc(l_backoff_throttle_wait, mono_clock::now() - wait_from);
    }
  }

  // 返回队首阶段的实际耗时，与从入队起的统计口径不同。
  return mono_clock::now() - start;
}

// 归还额度后重新评估队首的容量等待和延时。
uint64_t BackoffThrottle::put(uint64_t c)
{
  // 将减计数与提示队首放在同一临界区。
  locker l(lock);
  // 先确认未多还，防止无符号减法下溢。
  ceph_assert(current >= c);
  // 占用下降也可能使目标退避时长变短。
  current -= c;
  // 通知队首按较低的占用重新判断。
  _kick_waiters();

  if (logger) {
    logger->inc(l_backoff_throttle_put);
    logger->inc(l_backoff_throttle_put_sum, c);
    logger->set(l_backoff_throttle_val, current);
  }

  // 返回本次扣减后的占用量。
  return current;
}

// 无视排队次序和延时，直接登记新增占用。
uint64_t BackoffThrottle::take(uint64_t c)
{
  // 与正在计算负载的申请者串行更新。
  locker l(lock);
  // 即便禁用退避也保留当前资源使用量。
  current += c;

  if (logger) {
    logger->inc(l_backoff_throttle_take);
    logger->inc(l_backoff_throttle_take_sum, c);
    logger->set(l_backoff_throttle_val, current);
  }

  // 返回更新后的总占用，可能已超过配置上限。
  return current;
}

// 读取当前已取得且未释放的资源总数。
uint64_t BackoffThrottle::get_current()
{
  // 与申请和归还共用锁，避免读到更新中间值。
  locker l(lock);
  return current;
}

// 查询当前用于容量检查的配置上限。
uint64_t BackoffThrottle::get_max()
{
  // 与整组参数替换互斥读取。
  locker l(lock);
  return max;
}

// 为一批操作固定并发数和忽略对象不存在错误的策略。
SimpleThrottle::SimpleThrottle(uint64_t max, bool ignore_enoent)
  : m_max(max), m_ignore_enoent(ignore_enoent) {}

// 要求操作和所有等待调用都已结束后才销毁。
SimpleThrottle::~SimpleThrottle()
{
  // 持锁同时检查在途量和等待人数。
  std::lock_guard l(m_lock);
  // 仍有在途操作意味着后续还会有人回调结束接口。
  ceph_assert(m_current == 0);
  // 在途量为零时也可能还有被唤醒但未返回的等待者。
  ceph_assert(waiters == 0);
}

// 等待一个并发名额，取得后由调用方负责配对结束。
void SimpleThrottle::start_op()
{
  // 将容量检查与占位串行化，防止两个启动者拿走同一空位。
  std::unique_lock l(m_lock);
  // 在条件等待可能释放锁之前登记等待者。
  waiters++;
  // 满额则让出锁等待归还，零上限会使首次申请一直等待。
  m_cond.wait(l, [this]() { return m_max != m_current; });
  // 重新持锁并获准后退出等待者计数。
  waiters--;
  // 释放锁前登记一项在途工作。
  ++m_current;
}

// 结束一项工作并保存第一个未被过滤的失败。
void SimpleThrottle::end_op(int r)
{
  // 以取得锁的顺序决定哪个并发错误先被保留。
  std::lock_guard l(m_lock);
  // 无论成功、失败还是忽略错误都要归还一次名额。
  --m_current;
  // 只在尚无错误时接收负值，并按策略跳过对象不存在。
  if (r < 0 && !m_ret && !(r == -ENOENT && m_ignore_enoent))
    m_ret = r;
  // 同时唤醒等空位和等排空的线程，各自复查条件。
  m_cond.notify_all();
}

// 提供提交下一项前的早期错误检查。
bool SimpleThrottle::pending_error() const
{
  // 与完成方写入首错互斥，快照不涵盖未来结果。
  std::lock_guard l(m_lock);
  return (m_ret < 0);
}

// 等待当前操作全部结束后取出累计结果。
int SimpleThrottle::wait_for_ret()
{
  // 以同一把锁衔接最后一次归还与结果读取。
  std::unique_lock l(m_lock);
  // 排空等待者也受析构前等待人数检查保护。
  waiters++;
  // 仅在所有已启动操作归还后通过，调用方应另行停止新提交。
  m_cond.wait(l, [this]() { return m_current == 0; });
  // 在返回前解除对等待设施的使用登记。
  waiters--;
  // 结果继续保留，重复使用该实例不会自动开始新的错误周期。
  return m_ret;
}

// 底层异步完成时只向对应序号发布结果。
void C_OrderedThrottle::finish(int r) {
  // 即便后提交的请求先结束，也由限流器决定交付时机。
  m_ordered_throttle->finish_op(m_tid, r);
}

// 初始化有序并发窗口和最终错误过滤策略。
OrderedThrottle::OrderedThrottle(uint64_t max, bool ignore_enoent)
  : m_max(max), m_ignore_enoent(ignore_enoent) {}

// 析构只核验等待人数，调用方还须保证中间回调都已结束。
OrderedThrottle::~OrderedThrottle() {
  // 与条件等待登记使用同一把锁。
  std::lock_guard l(m_lock);
  // 没有等待线程并不能单独证明结果表已清空。
  ceph_assert(waiters == 0);
}

// 先保留提交顺序，再驱动已有回调以腾出执行名额。
C_OrderedThrottle *OrderedThrottle::start_op(Context *on_finish) {
  // 每个序号都必须有最终接收方，交付时会直接解引用。
  ceph_assert(on_finish);

  // 串行分配序号并建立对应的结果槽。
  std::unique_lock l(m_lock);
  // 在可能阻塞之前确定本次请求的交付顺序。
  uint64_t tid = m_next_tid++;
  // 保存原始回调，底层只会获得中间回调。
  m_tid_result[tid] = Result(on_finish);
  // 在取得名额前由局部智能指针管理中间对象。
  auto ctx = std::make_unique<C_OrderedThrottle>(this, tid);

  // 先交付已就绪的连续结果，业务方可能在其中归还名额。
  complete_pending_ops(l);
  // 满额时等待结果就绪或已有操作结束。
  while (m_max == m_current) {
    // 在放开锁前登记等待，供析构阶段检查。
    ++waiters;
    // 睡眠期间允许异步完成者写入结果。
    m_cond.wait(l);
    // 醒来后已重新持锁，本轮等待结束。
    --waiters;
    // 唤醒可能仅表示有结果可交付，仍须执行回调后再检查名额。
    complete_pending_ops(l);
  }
  // 取得名额后才把请求交回启动方。
  ++m_current;

  // 调用方须让异步路径完成这个中间回调，包括提交失败的情况。
  return ctx.release();
}

// 由业务回调上报最终结果并归还在途名额。
void OrderedThrottle::end_op(int r) {
  // 将首错记录和名额释放作为同一次状态变更。
  std::lock_guard l(m_lock);
  // 每次结束都应有对应的成功启动。
  ceph_assert(m_current > 0);

  // 只保留第一个未忽略的负值，业务方可传入处理后的结果。
  if (r < 0 && m_ret_val == 0 && (r != -ENOENT || !m_ignore_enoent)) {
    m_ret_val = r;
  }
  // 底层完成时尚未归还的名额在此释放。
  --m_current;
  // 让等待容量或整批结果的线程重新检查。
  m_cond.notify_all();
}

// 记录底层结果，不在异步完成线程直接执行最终业务回调。
void OrderedThrottle::finish_op(uint64_t tid, int r) {
  // 与交付线程摘取结果互斥，防止读到未写完的返回码。
  std::lock_guard l(m_lock);

  // 按提交序号定位结果，允许任意完成顺序。
  auto it = m_tid_result.find(tid);
  // 未登记或已被摘走的序号不能再次发布。
  ceph_assert(it != m_tid_result.end());

  // 在同一把锁下设置就绪标记并保存实际结果。
  it->second.finished = true;
  it->second.ret_val = r;
  // 通知驱动线程尝试交付，前序未完成时仍需等待。
  m_cond.notify_all();
}

// 查询已由结束接口确认的业务错误。
bool OrderedThrottle::pending_error() const {
  // 与最终错误的首次写入互斥。
  std::lock_guard l(m_lock);
  return (m_ret_val < 0);
}

// 在等待名额全部归还的过程中持续驱动按序交付。
int OrderedThrottle::wait_for_ret() {
  // 取得结果表锁，交付期间由辅助函数临时释放。
  std::unique_lock l(m_lock);
  // 先处理已到达的结果，避免在没有后续通知时睡眠。
  complete_pending_ops(l);

  // 仍有在途操作时需要等待底层结果或业务结束通知。
  while (m_current > 0) {
    // 将本次阻塞计入等待人数。
    ++waiters;
    // 释放锁使异步线程能发布结果并发送通知。
    m_cond.wait(l);
    // 取回锁后结束本轮等待登记。
    --waiters;
    // 每次醒来都尝试连续交付，跨过已经补齐的序号缺口。
    complete_pending_ops(l);
  }
  // 各操作归还后返回首个未过滤的业务错误。
  return m_ret_val;
}

// 从最小未交付序号开始，连续执行已经就绪的回调。
void OrderedThrottle::complete_pending_ops(std::unique_lock<std::mutex>& l) {
  // 每次回调返回后重新查表，期间可能加入更多结果。
  while (true) {
    // 有序表首项是目前仍留在表中的最早请求。
    auto it = m_tid_result.begin();
    // 空表、前序仍在回调中或首项未完成时都必须停止，不能越序。
    if (it == m_tid_result.end() || it->first != m_complete_tid ||
        !it->second.finished) {
      break;
    }

    // 先保存回调和结果，解除表项与即将执行对象的关联。
    Result result = it->second;
    // 解锁前摘除该项，防止其他驱动线程重复交付。
    m_tid_result.erase(it);

    // 外部回调可能同步归还名额，需要能重新取得这把锁。
    l.unlock();
    // 将原始异步结果交给业务方，由其报告最终处理状态。
    result.on_finish->complete(result.ret_val);
    // 重新持锁后才能更新交付序号和访问结果表。
    l.lock();

    // 回调返回后才允许下一项进入，保持业务处理的先后顺序。
    ++m_complete_tid;
  }
}

#undef dout_prefix
#define dout_prefix *_dout << "TokenBucketThrottle(" << m_name << " " \
                           << (void*)this << ") "

// 按当前可用余额尽量扣取令牌，允许只满足一部分。
uint64_t TokenBucketThrottle::Bucket::get(uint64_t c) {
  // 上限为零时桶本身不给令牌，外层负责免限流放行。
  if (0 == max) {
    return 0;
  }

  uint64_t got = 0;
  // 可用量足够时一次扣清请求量。
  if (available >= c) {
    // There is enough token in bucket, take c.
    got = c;
    // 即时额度与总库存必须同时反映这笔消耗。
    available -= c;
    remain -= c;
  } else {
    // There is not enough, take all available.
    // 额度不足时取走全部可用量，剩余需求由队首保存。
    got = available;
    // 总库存只扣本次实际交出的数量。
    remain -= available;
    // 即时额度耗尽，后继须等待下一轮补充。
    available = 0;
  }
  // 返回实际取得量，供外层计算未满足的差额。
  return got;
}

// 按平均速率补总库存，再按突发倍率恢复可立即使用的份额。
uint64_t TokenBucketThrottle::Bucket::put(uint64_t tokens, double burst_ratio) {
  // 桶上限为零时跳过本轮补充。
  if (0 == max) {
    return 0;
  }

  // 本轮没有整数令牌时两种余额都保持原状。
  if (tokens) {
    // put tokens into bucket
    uint64_t current = remain;
    // 库存未超容量时保留本轮全部新增令牌。
    if ((current + tokens) <= capacity) {
      remain += tokens;
    } else {
      // 多出的累计令牌被丢弃，空闲再久也受容量约束。
      remain = capacity;
    }

    // available tokens increase at burst speed
    // 默认即时可用量与总库存以相同速度增加。
    uint64_t available_inc = tokens;
    // 突发速率更高时可加快动用已积累的库存。
    if (burst_ratio > 1) {
      // 放大后的即时增量按整数截断，不额外增加总库存。
      available_inc = (uint64_t)(tokens * burst_ratio);
    }
    // 即时可用量既不能超过总库存，也不能超过单次上限。
    uint64_t inc_upper_limit = remain > max ? max : remain;
    // 只在两项约束都满足时完整加入本轮增量。
    if ((available + available_inc) <= inc_upper_limit ){
      available += available_inc;
    }else{
      // 触及任一约束时将可用量截到较小的上限。
      available = inc_upper_limit;
    }
    
  }
  // 返回累计库存，实际可立即消费的量可能更少。
  return remain;
}

// 依据突发时长调整总容量，并限制即时余额。
void TokenBucketThrottle::Bucket::set_max(uint64_t max, uint64_t burst_seconds) {
  // the capacity of bucket should not be less than max
  // 突发时长不足一秒时按一秒计算。
  if (burst_seconds < 1){
    burst_seconds = 1;
  }
  // 每秒上限乘秒数得到可累计的令牌总数。
  uint64_t new_capacity = max*burst_seconds;
  // 仅容量改变时将总库存重新填满。
  if (capacity != new_capacity){
    capacity = new_capacity;
    remain = capacity;
  }
  // 缩小限额时裁掉多余可用量，提高限额不会在这里同步填满它。
  if (available > max || 0 == max) {
    available = max;
  }
  // 保存新的即时上限供后续取用和补充判断。
  this->max = max;
}

// 初始化令牌桶并借用定时器与其互斥量，构造时尚未登记事件。
TokenBucketThrottle::TokenBucketThrottle(
    CephContext *cct,
    const std::string &name,
    uint64_t burst,
    uint64_t avg,
    SafeTimer *timer,
    ceph::mutex *timer_lock)
  : m_cct(cct), m_name(name),
    // 初始桶容量取自突发参数，后续设置限额时再应用默认值和时长。
    m_throttle(m_cct, name + "_bucket", burst),
    m_burst(burst), m_avg(avg), m_timer(timer), m_timer_lock(timer_lock),
    m_lock(ceph::make_mutex(name + "_lock"))
{}

// 停止后续补充，并让尚未满足的请求退出等待。
TokenBucketThrottle::~TokenBucketThrottle() {
  // cancel the timer events.
  {
    // 先与定时回调串行，防止它在撤销期间再次安排补充。
    std::lock_guard timer_locker(*m_timer_lock);
    // 取消当前登记的下一次事件，避免继续引用即将销毁的桶。
    cancel_timer();
  }

  // 用局部列表接管仍需通知的等待者。
  list<Blocker> tmp_blockers;
  {
    // 单独取得桶锁，移动队列时禁止其他路径同时取走节点。
    std::lock_guard blockers_lock(m_lock);
    // 整批转移而不复制回调对象，原队列变空。
    tmp_blockers.splice(tmp_blockers.begin(), m_blockers, m_blockers.begin(), m_blockers.end());
  }

  // 两把锁都已释放，依次交付剩余通知。
  for (auto b : tmp_blockers) {
    // 析构时按零结果放行，即使请求尚未取得全部令牌。
    b.ctx->complete(0);
  }
}

// 重新配置速率并切换定时周期，成功时立即执行一次补充。
int TokenBucketThrottle::set_limit(uint64_t average, uint64_t burst, uint64_t burst_seconds) {
  {
    // 在桶锁内一次更新速率、容量及周期计算参数。
    std::lock_guard lock{m_lock};

    // 非零突发上限不得低于平均速率，零表示采用默认值。
    if (0 < burst && burst < average) {
      // the burst should never less than the average.
      // 保留旧参数和旧定时事件，调用方可改用默认突发值重试。
      return -EINVAL;
    }

    // 平均速率控制库存补充，突发速率控制即时可用量。
    m_avg = average;
    m_burst = burst;

    // 平均值为零时关闭限流，后续补充路径会释放积压请求。
    if (0 == average) {
      // The limit is not set, and no tokens will be put into the bucket.
      // So, we can schedule the timer slowly, or even cancel it.
      // 关闭时仍以一秒为间隔安排事件。
      m_tick = 1000;
    } else {
      // calculate the tick(ms), don't less than the minimum.
      // 按每秒平均量估算单个令牌的毫秒间隔，整数除法会截断。
      m_tick = 1000 / average;
      // 速率过高时改用最小周期，每轮可以补充多个令牌。
      if (m_tick < m_tick_min) {
        m_tick = m_tick_min;
      }

      // this is for the number(avg) can not be divisible.
      // 按整数周期数分摊平均量，周期需不超过一秒才能得到非零分母。
      m_ticks_per_second = 1000 / m_tick;
      // 从新一组的首个周期重新计算累计量。
      m_current_tick = 0;

      // for the default configuration of burst.
      // 未指定突发速率时以平均速率为上限，再按突发秒数扩展容量。
      m_throttle.set_max(0 == burst ? average : burst, burst_seconds);
    }
    // turn millisecond to second
    // 定时接口按秒接收参数，保留毫秒的小数部分。
    m_schedule_tick = m_tick / 1000.0;
  }

  // The schedule period will be changed when the average rate is set.
  {
    // 先放开桶锁再取得定时器锁，避免与定时补充路径反向嵌套。
    std::lock_guard timer_locker{*m_timer_lock};
    // 撤销按旧周期登记的事件，避免两条补充链同时推进。
    cancel_timer();
    // 以新周期安排后继事件，本轮也会检查等待队列。
    schedule_timer();
  }
  // 零表示限额配置通过，未逐项等待业务请求结束。
  return 0;
}

// 更新补充间隔的毫秒下限，本次不重排已有事件。
void TokenBucketThrottle::set_schedule_tick_min(uint64_t tick) {
  // 与重新设置速率时读取下限的过程互斥。
  std::lock_guard lock(m_lock);
  // 零值被忽略，避免把高速率下的周期压到零。
  if (tick != 0) {
    m_tick_min = tick;
  }
}

// 求一组周期中截至指定位置应累计补入的整数令牌量。
uint64_t TokenBucketThrottle::tokens_filled(double tick) {
  // 禁用限流时不做除法，启用时先按浮点比例计算再截断。
  return (0 == m_avg) ? 0 : (tick / m_ticks_per_second * m_avg);
}

// 按累计量差值计算本轮应增加的整数令牌数。
uint64_t TokenBucketThrottle::tokens_this_tick() {
  // 关闭限流时既不增加库存也不推进周期编号。
  if (0 == m_avg) {
    return 0;
  }
  // 上一组已结束时从零开始下一组，避免编号持续累积。
  if (m_current_tick >= m_ticks_per_second) {
    m_current_tick = 0;
  }
  // 先推进到本轮终点，首轮比较第一周期与零周期。
  m_current_tick++;

  // 先分别取整再相减，使前一轮不足一个令牌的部分能在后续补齐。
  return tokens_filled(m_current_tick) - tokens_filled(m_current_tick - 1);
}

// 在桶锁内补充并选取可恢复的请求，锁外按顺序通知。
void TokenBucketThrottle::add_tokens() {
  // 临时列表只保存本轮已经获准继续的请求。
  list<Blocker> tmp_blockers;
  {
    // 与新申请共用同一把锁，防止新请求抢走队首所需令牌。
    std::lock_guard lock(m_lock);
    // put tokens into bucket.
    // 未配置更高突发速率时按平均速率恢复即时额度。
    double burst_ratio = 1.0;
    // 只有平均速率非零且桶上限更高时才计算放大倍率。
    if (m_throttle.max > m_avg && m_avg > 0){
      burst_ratio = (double)m_throttle.max/m_avg;
    }
    // 总库存按本轮差额补充，突发倍率只影响即时额度。
    m_throttle.put(tokens_this_tick(), burst_ratio);
    // 任一限制为零时直接放行全部积压请求，无需逐个扣费。
    if (0 == m_avg || 0 == m_throttle.max)
      tmp_blockers.swap(m_blockers);
    // check the m_blockers from head to tail, if blocker can get
    // enough tokens, let it go.
    // 依次满足队首，遇到第一个仍有欠额的请求就停止。
    while (!m_blockers.empty()) {
      // 只操作最早的未完成请求，避免小请求绕过大请求。
      Blocker &blocker = m_blockers.front();
      // 每轮只申请尚未取得的差额。
      uint64_t got = m_throttle.get(blocker.tokens_requested);
      // 本次足额时才从等待队列中移除该请求。
      if (got == blocker.tokens_requested) {
        // got enough tokens for front.
        // 把完整节点移到通知列表尾部，保留原到达顺序。
        tmp_blockers.splice(tmp_blockers.end(), m_blockers, m_blockers.begin());
      } else {
        // there is no more tokens.
        // 已取部分立即生效，只把剩余欠额留到下一次补充。
        blocker.tokens_requested -= got;
        // 当前可用令牌已耗尽，后继不能越过这个请求。
        break;
      }
    }
  }

  // 此时已释放桶锁，定时补充路径仍可能持有定时器锁。
  for (auto b : tmp_blockers) {
    // 回调只表示这一限流维度就绪，镜像调度还会汇总其他维度。
    b.ctx->complete(0);
  }
}

// 在定时器锁保护下续订下一次事件，并立即处理当前周期。
void TokenBucketThrottle::schedule_timer() {
  // 当前对象被回调借用，销毁前必须撤销尚未触发的事件。
  m_token_ctx = new LambdaContext(
      [this](int r) {
        // 事件触发后重新登记下一次补充，形成单次事件的连续调度。
        schedule_timer();
      });
  // 按秒数登记新事件，保存的回调指针供改配置或析构时取消。
  m_timer->add_event_after(m_schedule_tick, m_token_ctx);

  // 登记后就补一次令牌，无需等到首个周期结束。
  add_tokens();
}

// 调用方持有定时器锁，按保存的回调地址查找事件。
void TokenBucketThrottle::cancel_timer() {
  // 定时器命中时负责删除回调，未找到时返回假，此处无需再次释放。
  m_timer->cancel_event(m_token_ctx);
}
