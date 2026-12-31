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

#include "common/perf_counters.h"
#include "common/perf_counters_key.h"
#include "common/dout.h"
#include "common/valgrind.h"
#include "include/common_fwd.h"
#include "include/utime.h"

#include <sstream>

using std::ostringstream;
using std::make_pair;
using std::pair;

using namespace std::literals;

namespace TOPNSPC::common {
// 名称集合和路径表均从空状态开始，结构互斥由外层提供。
PerfCountersCollectionImpl::PerfCountersCollectionImpl()
{
}

// 销毁实现对象时回收仍登记的组。
PerfCountersCollectionImpl::~PerfCountersCollectionImpl()
{
  // 外层若已清理过，此时两张索引为空。
  clear();
}

// 把一组已完成构建的指标登记到名称集合和路径表。
void PerfCountersCollectionImpl::add(PerfCounters *l)
{
  // make sure the name is unique
  // 集合按名称判重，遇到冲突就给待插入名称追加地址并重新检查。
  while (m_loggers.contains(l)) {
    l->set_name(fmt::format("{}-{:p}", l->get_name(), (void *)l));
  }

  // 名称确定后再插入，后续索引必须沿用这个最终名称。
  m_loggers.insert(l);

  // 借用完整组键，保留其中的标签字节。
  const auto& rc_name = l->get_name();
  std::string path;
  // +1 for the dot, +64 for the counter name (48 is the current
  // max length)
  // 为组名、点号和常见指标名预留容量，超过估计时字符串仍可扩展。
  const auto reserve_size = rc_name.size() + 1 + 64;
  // 逐槽创建独立路径，供上报方按路径遍历。
  for (auto& dt : l->m_data) {
    std::string path;
    path.reserve(reserve_size);
    // 按字符串长度复制组名，避免内嵌零字节截断标签。
    path.assign(rc_name);
    path += '.';
    path += dt.name;
    // 同路径覆盖旧引用，保存槽位和所属组以便读取修正后的优先级。
    by_path.insert_or_assign(std::move(path), PerfCounterRef{&dt, l});
  }
}

// 撤销两套索引中的登记，保留对象本身供持有方释放。
void PerfCountersCollectionImpl::remove(PerfCounters *l)
{
  // 按注册时最终使用的组名还原路径。
  const auto rc_name = l->get_name();
  // 逐项移除借用槽位地址的记录，再从名称集合摘除整组。
  for (const auto& dt: l->m_data) {
    const auto path = rc_name + "." + dt.name;
    by_path.erase(path);
  }

  // 注销要求组仍在集合内，重复移除会使删除数量不符。
  [[maybe_unused]] const auto rm_cnt = m_loggers.erase(l);
  ceph_assert(rm_cnt == 1);
}

// 批量清理会删除仍登记的对象，外部独立所有者应先注销。
void PerfCountersCollectionImpl::clear()
{
  // 逐个释放组及其持有的直方图，期间不得并发访问路径表。
  for (auto& l : m_loggers) {
    delete l;
  }
  // 删除完成后清除两张表中的失效指针。
  m_loggers.clear();
  by_path.clear();
}

// 按完整组名重置，返回值指示是否匹配目标。
bool PerfCountersCollectionImpl::reset(std::string_view name)
{
  // 保留字 all 走全量路径，空集合也返回成功。
  if (name == "all"sv) {
    // 逐组执行槽位自己的清零规则，注册关系不变。
    for (auto& dt: m_loggers) {
      dt->reset();
    }
    return true;
  }

  // 用字符串视图直接查找目标，不创建缺失的组。
  auto dt = m_loggers.find(name);
  // 未找到时返回失败，其余组不受影响。
  if (dt == m_loggers.end()) {
    return false;
  }

  // 只重置命中的这一组。
  (*dt)->reset();
  return true;
}


// 按输出模式决定是否汇集同名标签组，再委托组内代码选择指标。
/**
 * Serialize current values of performance counters.  Optionally
 * output the schema instead, or filter output to a particular
 * PerfCounters or particular named counter.
 *
 * @param logger name of subsystem logger, e.g. "mds_cache", may be empty
 * @param counter name of counter within subsystem, e.g. "num_strays",
 *                may be empty.
 * @param schema if true, output schema instead of current data.
 * @param histograms if true, dump histogram values,
 *                   if false dump all non-histogram counters
 */
void PerfCountersCollectionImpl::dump_formatted_generic(
    Formatter *f,
    bool schema,
    bool histograms,
    select_labeled_t dump_labeled,
    const std::string &logger,
    const std::string &counter) const
{
  // 作用域结束时由对象自动关闭集合层。
  Formatter::ObjectSection collection_section(*f, "perfcounter_collection"sv);

  // 标签模式遍历全部组，此分支不使用传入的组名和指标名过滤器。
  if (dump_labeled == select_labeled_t::labeled) {
    // dump all counters (labeled and unlabeled), using the "labeled format"
    // 可选数组跨相邻组复用，切换组名时由析构关闭前一数组。
    std::optional<Formatter::ArraySection> array_section;
    std::string prev_key_name;
    // 按完整键有序遍历，使相同基础名称的标签组合连续出现。
    for (auto l = m_loggers.begin(); l != m_loggers.end(); ++l) {
      // 只取首个零字节前的组名作为数组名。
      std::string_view key_name = ceph::perf_counters::key_name((*l)->get_name());
      // 基础名称改变才切换数组，同组不同标签各占一个元素。
      if (key_name != prev_key_name) {
        // close previous set of counters before dumping new one
        array_section.emplace(*f, key_name);
        prev_key_name = key_name;
        // 空指标名让该组输出所有符合类型选择的槽位。
        (*l)->dump_formatted_generic(f, schema, histograms, select_labeled_t::labeled, ""s);
      } else {
        // 相同基础名沿用当前数组，继续追加另一组标签和值。
        (*l)->dump_formatted_generic(f, schema, histograms, select_labeled_t::labeled, ""s);
      }
    }
  } else {
    // unlabeled (only unlabeled, and using the "unlabeled format")
    // 无标签模式下，空组名表示遍历全部候选组。
    if (logger.empty()) {
      // dump all loggers
      // 逐组传递指标名过滤器，由组内判断是否含标签。
      for (auto& l : m_loggers) {
        l->dump_formatted_generic(f, schema, histograms,
                                  select_labeled_t::unlabeled, counter);
      }
    } else {
      // dump only specified logger
      // 指定组名时按完整键查找，缺失时不产生组内容。
      auto l = m_loggers.find(logger);
      if (l != m_loggers.end()) {
        (*l)->dump_formatted_generic(f, schema, histograms,
                                     select_labeled_t::unlabeled, counter);
      }
    }
  }
}

// 在外层提供的访问期内同步借出路径表。
void PerfCountersCollectionImpl::with_counters(std::function<void(
      const PerfCountersCollectionImpl::CounterMap &)> fn) const
{
  // 直接回调而不复制槽位，回调结束后不再保证指针有效。
  fn(by_path);
}

// ---------------------------

// 槽向量及各槽独占的桶数组由成员析构自动释放。
PerfCounters::~PerfCounters()
{
}

// 累加整数项，非 Crimson 构建在关闭 perf 时跳过编号检查和更新。
void PerfCounters::inc(int idx, uint64_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 首尾都是哨兵，只有开区间内的编号可以映射到槽位。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  // 减掉下界和一个哨兵，首个有效编号对应下标零。
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 非整数项不能按整数增量更新，直接忽略。
  if (!(data.type & PERFCOUNTER_U64))
    return;
  // 平均项先登记样本开始，再累加总量，最后发布完成数。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    data.avgcount++;
    data.u64 += amt;
    // 读者可用完成数和开始数识别更新中途的读数。
    data.avgcount2++;
  } else {
    // 普通整数项只需原子累加，无需维护次数。
    data.u64 += amt;
  }
}

// 统计开启时累加整数样本，平均项额外保留单次最大增量。
void PerfCounters::inc_with_max(int idx, uint64_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 在定位槽位前排除两端哨兵。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 没有整数类型位时不更新任何字段。
  if (!(data.type & PERFCOUNTER_U64))
    return;
  // 把总量和峰值的变化都放进前后样本计数之间。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    data.avgcount++;
    data.u64 += amt;
    uint64_t m;
    // 只在本次增量更大时尝试替换峰值，交换失败重新读取再比较。
    do {
      m = data.max_u64_inc.load();
    } while(amt > m && !data.max_u64_inc.compare_exchange_weak(m, amt));
    // 峰值处理结束后才把该样本标记为完成。
    data.avgcount2++;
  } else {
    // 普通项仅累加，不维护最大增量。
    data.u64 += amt;
  }
}

// 从非平均整数项扣减，普通构建关闭统计时跳过。
void PerfCounters::dec(int idx, uint64_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 先确保编号在本组为业务项预留的范围内。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 扣减无法表达平均样本撤销，遇到平均项直接断言。
  ceph_assert(!(data.type & PERFCOUNTER_LONGRUNAVG));
  // 其余非整数项不接受扣减。
  if (!(data.type & PERFCOUNTER_U64))
    return;
  // 无符号减法不检查余额，调用方须避免下溢。
  data.u64 -= amt;
}

// 用传入值覆盖整数槽，普通构建关闭统计时不写入。
void PerfCounters::set(int idx, uint64_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 校验编号后才换算成向量下标。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 时间项不能通过整数入口设置。
  if (!(data.type & PERFCOUNTER_U64))
    return;

  ANNOTATE_BENIGN_RACE_SIZED(&data.u64, sizeof(data.u64),
                             "perf counter atomic");
  // 对整数平均项，覆盖总量仍算一次样本，原次数不会清零。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    data.avgcount++;
    // 赋值替换此前总量，随后递增完成数。
    data.u64 = amt;
    data.avgcount2++;
  } else {
    // 普通项只替换当前数值。
    data.u64 = amt;
  }
}

// 在统计启用时原子抬高整数槽本身，区别于记录单次增量峰值。
void PerfCounters::set_max(int idx, uint64_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 排除越界编号后取得目标原子槽。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 非整数项不参与此更新。
  if (!(data.type & PERFCOUNTER_U64))
    return;
  // 直接抬高总量会破坏平均统计，故拒绝平均项。
  ceph_assert(!(data.type & PERFCOUNTER_LONGRUNAVG));

  // 从一次原子读数开始，只有候选值更大时才尝试写入。
  uint64_t cur = data.u64.load();
  // 交换失败会刷新 cur，重新比较可避免覆盖其他线程刚写入的更大值。
  while (amt > cur && !data.u64.compare_exchange_weak(cur, amt)) {
  }
}

// 读取整数原值，普通构建关闭统计时直接返回零。
uint64_t PerfCounters::get(int idx) const
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return 0;
#endif

  // 在访问固定向量前验证业务编号。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  const perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 类型不匹配也返回零，调用者无法仅凭零值区分原因。
  if (!(data.type & PERFCOUNTER_U64))
    return 0;
  // 平均项在这里只返回总量，不读取次数。
  return data.u64;
}

// 记录最小非零值，普通构建关闭统计时不采样。
void PerfCounters::set_min_nonzero(int idx, uint64_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 先校验范围，随后对整数和纳秒时间共用同一原子槽。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // A plain u64 gauge or a (non-avg) time gauge -- both keep the value in
  // data.u64 (a time gauge as nanoseconds, see: tset()/tget()).
  // 只有整数或时间类型才提供可比较的标量。
  if (!(data.type & (PERFCOUNTER_U64 | PERFCOUNTER_TIME)))
    return;
  // 平均项的累计值不能用单个较小样本替换。
  ceph_assert(!(data.type & PERFCOUNTER_LONGRUNAVG));

  // Ignore a 0 argument. This gauge starts at 0, and the loop below reads a
  // current value of 0 as "no sample yet" so the first real sample always
  // lands. A 0 argument can't be told apart from that unset state, and
  // (since 0 < any real minimum) would silently reset an already-populated
  // min back to 0 - so drop it here.
  // 零兼作尚无样本的标记，写入零会丢失已有最小值。
  if (amt == 0)
    return;

  // There is no built-in running *min*, and a caller-side get()+compare+set()
  // min is not atomic as a whole - two callers can race and lose an update.
  // This is the missing min: a single compare-exchange loop, in the same style
  // as inc_with_max()'s. A current value of 0 counts as "unset" so the first
  // sample always lands, after which it only moves downward.
  uint64_t cur;
  // 首次非零样本可替换初值，随后仅向下更新，竞争失败后重新取值。
  do {
    cur = data.u64.load();
  } while ((cur == 0 || amt < cur) && !data.u64.compare_exchange_weak(cur, amt));
}

// 将 utime_t 样本加入时间槽，普通构建禁用统计时跳过。
void PerfCounters::tinc(int idx, utime_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 确认时间项编号处于组内有效区间。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 忽略不带时间标志的槽位，避免混入不同单位。
  if (!(data.type & PERFCOUNTER_TIME))
    return;
  // 平均项用前后两次计数包住本次纳秒累加。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    data.avgcount++;
    // 将秒和纳秒部分统一折算为总纳秒数。
    data.u64 += amt.to_nsec();
    data.avgcount2++;
  } else {
    // 非平均时间项仅累计时长，不记录样本数。
    data.u64 += amt.to_nsec();
  }
}

// 在统计开启时累计耗时，并为平均项保留最长单次时长。
void PerfCounters::tinc_with_max(int idx, utime_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 排除哨兵后再按相对下标取槽。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 非时间槽不接受时长样本。
  if (!(data.type & PERFCOUNTER_TIME))
    return;
  // 平均项将同一个纳秒值用于总量和峰值，避免单位不一致。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    uint64_t new_m = amt.to_nsec();
    // 先登记开始，读者可据此识别尚未更新完峰值的样本。
    data.avgcount++;
    data.u64 += new_m;
    uint64_t m;
    // 如果其他线程先写入更大峰值，重新比较后保留该值。
    do {
      m = data.max_u64_inc.load();
    } while(new_m > m && !data.max_u64_inc.compare_exchange_weak(m, new_m));
    // 峰值比较结束后才发布完成数。
    data.avgcount2++;
  } else {
    // 没有平均标志时只做一次纳秒累加。
    data.u64 += amt.to_nsec();
  }
}

// 接收以纳秒为周期的 timespan，普通构建关闭统计时跳过。
void PerfCounters::tinc(int idx, ceph::timespan amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 先确认编号有效，避免相对偏移越界。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 没有时间类型位则不消费该样本。
  if (!(data.type & PERFCOUNTER_TIME))
    return;
  // 平均项先增加开始数，再累加原始纳秒计数并发布完成数。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    data.avgcount++;
    data.u64 += amt.count();
    data.avgcount2++;
  } else {
    // 普通时间槽直接累加纳秒，无需再换算秒数。
    data.u64 += amt.count();
  }
}

// 累计纳秒时间间隔，并按槽类型决定是否追踪峰值。
void PerfCounters::tinc_with_max(int idx, ceph::timespan amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 统计开启后才验证编号并取得目标槽。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 非时间项保持原值。
  if (!(data.type & PERFCOUNTER_TIME))
    return;
  // 只有时间平均项同时维护样本次数和最大时长。
  if (data.type & PERFCOUNTER_LONGRUNAVG) {
    // 取一次纳秒计数，作为本次累加量和峰值候选。
    uint64_t new_m = amt.count();
    data.avgcount++;
    data.u64 += new_m;
    uint64_t m;
    // 循环比较最大单次时长，弱交换失败后重读以应对并发更新。
    do {
      m = data.max_u64_inc.load();
    } while(new_m > m && !data.max_u64_inc.compare_exchange_weak(m, new_m));
    // 总量与峰值都已处理，才允许读者把样本算入完成数。
    data.avgcount2++;
  } else {
    // 普通时间项不维护单次最大值。
    data.u64 += amt.count();
  }
}

// 覆盖普通时间项，普通构建关闭统计时提前返回。
void PerfCounters::tset(int idx, utime_t amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 校验业务编号，首尾两个编号均不对应实际槽位。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 类型不匹配时忽略设置。
  if (!(data.type & PERFCOUNTER_TIME))
    return;
  // 先折算成纳秒并写入，随后才检查禁止覆盖的平均类型。
  data.u64 = amt.to_nsec();
  // 时间平均项必须用累加接口维护次数，误用会中止进程。
  if (data.type & PERFCOUNTER_LONGRUNAVG)
    ceph_abort();
}

// 把 timespan 的纳秒计数写入普通时间项。
void PerfCounters::tset(int idx, ceph::timespan amt)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 通过统计开关后检查目标编号是否落在开区间内。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 只允许向时间槽写入时长。
  if (!(data.type & PERFCOUNTER_TIME))
    return;
  // 赋值在平均标志检查之前，违反契约会中止，无法作为可恢复错误处理。
  data.u64 = amt.count();
  if (data.type & PERFCOUNTER_LONGRUNAVG)
    ceph_abort();
}

// 读取累计时间，普通构建关闭统计时返回默认时间对象。
utime_t PerfCounters::tget(int idx) const
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return utime_t();
#endif

  // 读取前校验编号并定位只读槽。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  const perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 非时间项也返回默认时间值。
  if (!(data.type & PERFCOUNTER_TIME))
    return utime_t();
  // 只取一次原子读数，保证拆出的秒和纳秒来自同一个值。
  uint64_t v = data.u64;
  // 每十亿纳秒取一整秒，余数作为秒内偏移。
  return utime_t(v / 1000000000ull, v % 1000000000ull);
}

// 统计开启时把一对原始坐标记入二维直方图。
void PerfCounters::hinc(int idx, int64_t x, int64_t y)
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return;
#endif

  // 校验业务编号，避免索引到其他槽位。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);

  perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 直方图要求完整类型组合且已分配桶数组，误用会触发断言。
  ceph_assert(data.type == (PERFCOUNTER_HISTOGRAM | PERFCOUNTER_COUNTER | PERFCOUNTER_U64));
  ceph_assert(data.histogram);

  // 按构建时的轴顺序量化，例如 OSD 读请求传入耗时纳秒和输出字节数。
  data.histogram->inc(x, y);
}

// 按总纳秒数、次数返回时间平均项读数，禁用时返回两个零。
pair<uint64_t, uint64_t> PerfCounters::get_tavg_ns(int idx) const
{
#ifndef WITH_CRIMSON
  if (!m_cct->_conf->perf)
    return make_pair(0, 0);
#endif

  // 确认编号有效后分别检查基础类型和统计方式。
  ceph_assert(idx > m_lower_bound);
  ceph_assert(idx < m_upper_bound);
  const perf_counter_data_any_d& data(m_data[idx - m_lower_bound - 1]);
  // 整数项的总量不能解释成纳秒。
  if (!(data.type & PERFCOUNTER_TIME))
    return make_pair(0, 0);
  // 普通时间项没有样本计数，不能构造平均项读数。
  if (!(data.type & PERFCOUNTER_LONGRUNAVG))
    return make_pair(0, 0);
  // 交给双计数读取循环核对总量与次数，除法留给消费者。
  return data.read_avg();
}

// 逐槽重置整组，既不改变编号也不重建索引。
void PerfCounters::reset()
{
  perf_counter_data_vec_t::iterator d = m_data.begin();
  perf_counter_data_vec_t::iterator d_end = m_data.end();

  // 每次让一个槽按类型决定保留当前值还是清空统计。
  while (d != d_end) {
    d->reset();
    ++d;
  }
}


// 输出一组指标，先选标签布局，再按名称、类型和是否请求定义分流。
/* Note:
 * This function dumps one counter. The dump format depends on
 * the dump request. Specifically - if the dump_labeled parameter
 * is set - even un-labeled counters are dumped using the "labeled
 * counter format".
 */
void PerfCounters::dump_formatted_generic(Formatter *f, bool schema,
    bool histograms, select_labeled_t dump_labeled,
    const std::string &counter) const
{
  // 'labeled_2nd_lvl_section' is only used in the context of dumping
  // labeled counters
  // 可选对象把外层标签记录保持到整组指标输出结束。
  std::optional<Formatter::ObjectSection> labeled_2nd_lvl_section;

  // the 'counters_section' is used for both labeled and unlabeled - but
  // have different text in the two cases.
  // 后构造的计数器区先关闭，保持嵌套顺序。
  std::optional<Formatter::ObjectSection> counters_section;

  // 标签模式为每组创建一条记录，无标签时仍会生成空标签对象。
  if (dump_labeled == select_labeled_t::labeled) {
    // we are allowed to open an object section here, as - for
    // labeled counters format - the caller has opened an array section
    labeled_2nd_lvl_section.emplace(*f, "");
    // 借用组键逐对解析，循环结束时自动关闭标签区。
    for (Formatter::ObjectSection labels_section{*f, "labels"};
	 const auto& label : ceph::perf_counters::key_labels(m_name)) {
      // don't dump labels with empty label names
      // 只跳过无名标签，空值仍能输出。
      if (!label.first.empty()) {
	f->dump_string(label.first, label.second);
      }
    }
    // 在同一条记录中另开数值区，避免标签名与指标名混用。
    counters_section.emplace(*f, "counters");
  } else {
    // 旧布局只接纳没有完整标签对的组。
    auto labels = ceph::perf_counters::key_labels(m_name);
    // do not dump counters when counter instance is labeled and dump_labeled is not set
    // 一旦发现标签就跳过整组，避免不同标签共用同一个名称。
    if (labels.begin() != labels.end()) {
      return;
    }

    counters_section.emplace(*f, m_name);
  }

  // 按构建时固定的槽位顺序遍历。
  for (perf_counter_data_vec_t::const_iterator d = m_data.begin();
       d != m_data.end(); ++d) {
    // 空过滤串选全部指标，否则要求短名精确匹配。
    if (!counter.empty() && counter != d->name) {
      // Optionally filter on counter name
      continue;
    }

    // Switch between normal and histogram view
    // 直方图与普通指标分开输出，本次只保留指定的一类。
    bool is_histogram = (d->type & PERFCOUNTER_HISTOGRAM) != 0;
    if (is_histogram != histograms) {
      continue;
    }

    // 请求定义时只解释类型和展示属性，不读取样本。
    if (schema) {
      Formatter::ObjectSection schedma_section{*f, d->name};
      // we probably should not have exposed this raw field (with bit
      // values), but existing plugins rely on it so we're stuck with
      // it.
      f->dump_int("type", d->type);

      // 累计标志决定消费者按计数器还是当前值解释。
      if (d->type & PERFCOUNTER_COUNTER) {
	f->dump_string("metric_type", "counter");
      } else {
	f->dump_string("metric_type", "gauge");
      }

      // 平均项以总量和次数组成一对，时间总量以实数秒表示。
      if (d->type & PERFCOUNTER_LONGRUNAVG) {
	if (d->type & PERFCOUNTER_TIME) {
	  f->dump_string("value_type", "real-integer-pair");
	} else {
	  f->dump_string("value_type", "integer-integer-pair");
	}
      // 直方图定义还要标明二维坐标对应的数值类型。
      } else if (d->type & PERFCOUNTER_HISTOGRAM) {
	if (d->type & PERFCOUNTER_TIME) {
	  f->dump_string("value_type", "real-2d-histogram");
	} else {
	  f->dump_string("value_type", "integer-2d-histogram");
	}
      } else {
	// 单值时间对外按实数解释，其余普通值按整数解释。
	if (d->type & PERFCOUNTER_TIME) {
	  f->dump_string("value_type", "real");
	} else {
	  f->dump_string("value_type", "integer");
	}
      }

      // 缺失的说明和简称用空串表示，保留输出字段。
      f->dump_string("description", d->description ? d->description : "");
      if (d->nick != NULL) {
        f->dump_string("nick", d->nick);
      } else {
        f->dump_string("nick", "");
      }
      // 优先级应用整组偏移，与管理端上报筛选口径一致。
      f->dump_int("priority", get_adjusted_priority(d->prio));

      // 单位只影响元数据，字节数不会在这里缩放。
      if (d->unit == UNIT_NONE) {
	f->dump_string("units", "none"); 
      } else if (d->unit == UNIT_BYTES) {
	f->dump_string("units", "bytes");
      }
    } else {
      // 数值模式先处理需联合读取总量和次数的平均项。
      if (d->type & PERFCOUNTER_LONGRUNAVG) {
        Formatter::ObjectSection longrunavg_section{*f, d->name};
	// 在前后样本计数一致时取出总量、次数和峰值。
	std::tuple<uint64_t,uint64_t,uint64_t> a = d->read_avg_ex();
	// 整数平均项原样给出总量和次数，消费者可自行相除。
	if (d->type & PERFCOUNTER_U64) {
	  f->dump_unsigned("sum", std::get<0>(a));
	  f->dump_unsigned("avgcount", std::get<1>(a));
          uint64_t max = std::get<2>(a);
          // 峰值为零时省略该字段，不能仅凭缺失判断从未采样。
          if (max != 0) {
	    f->dump_unsigned("max_inc", std::get<2>(a));
          }
	// 时间平均项内部均为纳秒，对外统一换成带九位小数的秒。
	} else if (d->type & PERFCOUNTER_TIME) {
          uint64_t sum_ns = std::get<0>(a);
          uint64_t count = std::get<1>(a);
	  f->dump_unsigned("avgcount", count);
	  // 整除取秒，余数按九位补零，避免经浮点转换损失精度。
	  f->dump_format_unquoted("sum", "%" PRId64 ".%09" PRId64,
				  sum_ns / 1000000000ull,
				  sum_ns % 1000000000ull);
          uint64_t max_ns = std::get<2>(a);
          // 非零最大耗时沿用与总时长相同的秒表示。
          if (max_ns != 0) {
	    f->dump_format_unquoted("max_inc", "%" PRId64 ".%09" PRId64,
				    max_ns / 1000000000ull,
				    max_ns % 1000000000ull);
          }
          // 先在纳秒单位做整数除法，再按秒输出平均时长。
          if (count) {
            uint64_t avg_ns = sum_ns / count;
            f->dump_format_unquoted("avgtime", "%" PRId64 ".%09" PRId64,
                                    avg_ns / 1000000000ull,
                                    avg_ns % 1000000000ull);
          } else {
            // 没有样本时把均值写成零，避免除零。
            f->dump_format_unquoted("avgtime", "%" PRId64 ".%09" PRId64, 0, 0);
          }
	} else {
	  // 平均项缺少可识别的基础类型，无法继续解释总量。
	  ceph_abort();
	}
      // 直方图从独立桶数组取值，不使用同槽的标量。
      } else if (d->type & PERFCOUNTER_HISTOGRAM) {
        // 确认类型和数组与构建器约定一致。
        ceph_assert(d->type == (PERFCOUNTER_HISTOGRAM | PERFCOUNTER_COUNTER | PERFCOUNTER_U64));
        ceph_assert(d->histogram);
        Formatter::ObjectSection histogram_section{*f, d->name};
        // 由直方图按轴顺序输出边界及桶计数。
        d->histogram->dump_formatted(f);
      } else {
	// 普通项只读一次原子值，时间拆分也复用这次读数。
	uint64_t v = d->u64;
	// 整数当前值和累计量都按无符号值输出。
	if (d->type & PERFCOUNTER_U64) {
	  f->dump_unsigned(d->name, v);
	// 时间单值同样将纳秒拆为整秒和小数部分。
	} else if (d->type & PERFCOUNTER_TIME) {
	  f->dump_format_unquoted(d->name, "%" PRId64 ".%09" PRId64,
				  v / 1000000000ull,
				  v % 1000000000ull);
	} else {
	  // 无法识别基础类型时中止，避免按错误单位输出。
	  ceph_abort();
	}
      }
    }
  }
}

// 返回完整组键的引用，调用者须在组存活期间使用。
const std::string &PerfCounters::get_name() const
{
  return m_name;
}

// 保存上下文、两端哨兵和完整组名，按有效编号数分配槽位。
PerfCounters::PerfCounters(CephContext *cct, const std::string &name,
	   int lower_bound, int upper_bound)
  : m_cct(cct),
    m_lower_bound(lower_bound),
    m_upper_bound(upper_bound),
    m_name(name)
  // 非 Crimson 构建从组名的首段构造锁名，实际组键仍保留全部标签。
#ifndef WITH_CRIMSON
    ,
    m_lock_name(std::string("PerfCounters::") + name.c_str()),
    m_lock(ceph::make_mutex(m_lock_name))
#endif
{
  // 扣除两端哨兵后一次定长，注册时可直接引用各槽地址。
  m_data.resize(upper_bound - lower_bound - 1);
}

// 先取得未交付组的所有权，后续登记都写入同一张表。
PerfCountersBuilder::PerfCountersBuilder(CephContext *cct, const std::string &name,
                  int first, int last)
  : m_perf_counters(new PerfCounters(cct, name, first, last))
{
}

// 构建器离开作用域时回收尚未转交的对象。
PerfCountersBuilder::~PerfCountersBuilder()
{
  // 成功交付后指针已清空，避免删除接收方仍在使用的组。
  if (m_perf_counters)
    delete m_perf_counters;
  m_perf_counters = NULL;
}

// 用整数与累计标志登记可清零的累计值。
void PerfCountersBuilder::add_u64_counter(
  int idx, const char *name,
  const char *description, const char *nick, int prio, int unit)
{
  add_impl(idx, name, description, nick, prio,
	   PERFCOUNTER_U64 | PERFCOUNTER_COUNTER, unit);
}

// 只设整数基础位，使整组重置时保留当前值。
void PerfCountersBuilder::add_u64(
  int idx, const char *name,
  const char *description, const char *nick, int prio, int unit)
{
  add_impl(idx, name, description, nick, prio, PERFCOUNTER_U64, unit);
}

// 为整数项启用前后样本计数，供读取总量和次数。
void PerfCountersBuilder::add_u64_avg(
  int idx, const char *name,
  const char *description, const char *nick, int prio, int unit)
{
  add_impl(idx, name, description, nick, prio,
	   PERFCOUNTER_U64 | PERFCOUNTER_LONGRUNAVG, unit);
}

// 登记普通时间项，允许直接写入纳秒值。
void PerfCountersBuilder::add_time(
  int idx, const char *name,
  const char *description, const char *nick, int prio)
{
  add_impl(idx, name, description, nick, prio, PERFCOUNTER_TIME);
}

// 为耗时项附加平均标志，每次累加同时记录一个样本。
void PerfCountersBuilder::add_time_avg(
  int idx, const char *name,
  const char *description, const char *nick, int prio)
{
  add_impl(idx, name, description, nick, prio,
	   PERFCOUNTER_TIME | PERFCOUNTER_LONGRUNAVG);
}

// 创建两轴直方图并把桶数组的所有权交给对应槽位。
void PerfCountersBuilder::add_u64_counter_histogram(
  int idx, const char *name,
  PerfHistogramCommon::axis_config_d x_axis_config,
  PerfHistogramCommon::axis_config_d y_axis_config,
  const char *description, const char *nick, int prio, int unit)
{
  // 类型组合要与 hinc 的断言一致，横轴配置先于纵轴。
  add_impl(idx, name, description, nick, prio,
	   PERFCOUNTER_U64 | PERFCOUNTER_HISTOGRAM | PERFCOUNTER_COUNTER, unit,
           std::unique_ptr<PerfHistogram<>>{new PerfHistogram<>{x_axis_config, y_axis_config}});
}

// 各类登记共用编号校验、元数据填充和可选直方图移交。
void PerfCountersBuilder::add_impl(
  int idx, const char *name,
  const char *description, const char *nick, int prio, int ty, int unit,
  std::unique_ptr<PerfHistogram<>> histogram)
{
  // 两端编号是边界标记，不能被任何指标占用。
  ceph_assert(idx > m_perf_counters->m_lower_bound);
  ceph_assert(idx < m_perf_counters->m_upper_bound);
  // 使用与运行期读写相同的偏移规则定位槽位。
  PerfCounters::perf_counter_data_vec_t &vec(m_perf_counters->m_data);
  PerfCounters::perf_counter_data_any_d
    &data(vec[idx - m_perf_counters->m_lower_bound - 1]);
  // 类型必须仍为空，重复登记同一编号会触发断言。
  ceph_assert(data.type == PERFCOUNTER_NONE);
  // 直接借用文本指针，提供方必须保持其存储有效。
  data.name = name;
  data.description = description;
  // nick must be <= 4 chars
  // 简称可以缺省，提供时按字节限制为四以内。
  if (nick) {
    ceph_assert(strlen(nick) <= 4);
  }
  data.nick = nick;
  // 零优先级表示沿用组默认值，无法在此覆盖非零默认值为零。
  data.prio = prio ? prio : prio_default;
  // 保存类型组合和单位，供写入分流与上报使用。
  data.type = (enum perfcounter_type_d)ty;
  data.unit = (enum unit_t) unit;
  // 移入独占指针，非直方图项保持空指针。
  data.histogram = std::move(histogram);
}

// 验证整段编号都已填充后才把对象交给调用方。
PerfCounters *PerfCountersBuilder::create_perf_counters()
{
  PerfCounters::perf_counter_data_vec_t::const_iterator d = m_perf_counters->m_data.begin();
  PerfCounters::perf_counter_data_vec_t::const_iterator d_end = m_perf_counters->m_data.end();
  // 逐槽查漏，既不能保留空槽，也不能只有统计标志而无基础类型。
  for (; d != d_end; ++d) {
    ceph_assert(d->type != PERFCOUNTER_NONE);
    ceph_assert(d->type & (PERFCOUNTER_U64 | PERFCOUNTER_TIME));
  }

  // 先保存待返回地址，再解除构建器的删除责任。
  PerfCounters *ret = m_perf_counters;
  m_perf_counters = NULL;
  // 交付不自动注册，接收方负责将该组加入对应集合。
  return ret;
}

}
