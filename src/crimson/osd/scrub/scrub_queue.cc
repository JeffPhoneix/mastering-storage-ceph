// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string_view>
#include <algorithm>

#include "osd/scrubber_common.h"
#include "scrub_queue.h"
#include "crimson/common/log.h"
#include "crimson/osd/scrub/pg_scrubber.h"

SET_SUBSYS(osd);

using namespace ::std::chrono;
using namespace ::std::chrono_literals;
using namespace ::std::literals;

using must_scrub_t = crimson::osd::scrub::must_scrub_t;
using OSDRestrictions = crimson::osd::scrub::OSDRestrictions;
using ScrubJob = crimson::osd::scrub::ScrubJob;
using SchedEntry = crimson::osd::scrub::SchedEntry;


namespace crimson::osd::scrub {
// ////////////////////////////////////////////////////////////////////////// //
// ScrubQueue

/*
 * Remove the scrub job from the OSD scrub queue.
 * Caller should mark the Scrubber-owned job as 'not_registered'.
 */
// PG 退出调度时同时撤销深浅两类排期。
void ScrubQueue::remove_from_osd_queue(spg_t pgid)
{
  LOG_PREFIX(ScrubQueue::remove_from_osd_queue);
  DEBUG("removing pg[{}] from OSD scrub queue", pgid);
  // 按分片 PG 标识移除整个类别，原任务的登记标志由调用方维护。
  to_scrub.remove_by_class<spg_t>(pgid);
}

// 丢弃该队列内的全部调度记录。
void ScrubQueue::clear_queue()
{
  LOG_PREFIX(ScrubQueue::clear_queue);
  DEBUG("clearing all entries from scrub queue");
  // 仅清理容器，独立的阻塞计数不随此调用归零。
  to_scrub.clear();
}


// 登记完整任务时把两种深度拆成独立候选。
void ScrubQueue::enqueue_scrub_job(const ScrubJob& sjob)
{
  LOG_PREFIX(ScrubQueue::enqueue_scrub_job);
  DEBUG("enqueuing scrub job {}", sjob);
  // 浅扫使用自己的最早可运行时间。
  to_scrub.enqueue(sjob.shallow_target.queued_element());
  // 深扫单独排队，后续可按层级撤销或延期。
  to_scrub.enqueue(sjob.deep_target.queued_element());
}

// 只为一个目标加入新的排期副本。
void ScrubQueue::enqueue_target(const SchedTarget& trgt)
{
  LOG_PREFIX(ScrubQueue::enqueue_target);
  DEBUG("enqueuing scrub target {}",trgt);
  // 复制排队所需的字段，后续修改原目标不会同步改变此项。
  to_scrub.enqueue(trgt.queued_element());
}


// 局部重排时保留同一 PG 的另一种深度。
void ScrubQueue::dequeue_target(spg_t pgid, scrub_level_t s_or_d)
{
  // 先按层级构造过滤条件，避免误删另一项。
  auto same_lvl = [s_or_d](const SchedEntry& e) { return e.level == s_or_d; };
  // 在指定分片 PG 内最多删除一个匹配项。
  to_scrub.remove_if_by_class<spg_t, decltype(same_lvl)>(
      pgid, std::move(same_lvl), 1);
}


// 调度器每次从已到期集合中提取一个满足环境限制的目标。
std::optional<SchedEntry> ScrubQueue::pop_ready_entry(
    EligibilityPred eligibility_pred,
    OSDRestrictions restrictions,
    utime_t time_now)
{
  LOG_PREFIX(ScrubQueue::pop_ready_entry);
  DEBUG("popping ready entry at time {}", time_now);
  // 固定当轮限制，底层同步查找时所有候选共用同一时刻。
  auto eligible_filtr = [&, rst = restrictions](
				  const SchedEntry& e) -> bool {
      // 再按候选紧急程度判断哪些限制必须遵守。
      return eligibility_pred(e, rst, time_now);
  };

  // 时间倒退时底层保持原分界，仍按传入时刻复查候选。
  if (!to_scrub.advance_time(time_now)) {
    // the clock was not advanced
    DEBUG(
       ": time now ({}) is earlier than the previous not-before "
       "cut-off time",
       time_now);
    // we still try to dequeue, mainly to handle possible corner cases
  }
  // 仅移除有序集合中首个通过者，被跳过的条目留待下次。
  return to_scrub.dequeue_by_pred(eligible_filtr);
}


/**
 * the set of all PGs named by the entries in the queue (but only those
 * entries that satisfy the predicate)
 */
// 为配置变更等调用收集符合条件的 PG 快照。
std::set<spg_t> ScrubQueue::get_pgs(const ScrubQueue::EntryPred& pred) const
{
  // 同一 PG 的深浅两项只产生一个通知目标。
  using acc_t = std::set<spg_t>;
  // 遍历时同时把条目和其是否已到期交给调用方判断。
  auto extract_pg =
      [pred](acc_t&& acc, const SchedEntry& se, bool is_eligible) {
	// 仅将通过外部条件的条目标识加入集合。
	if (pred(se, is_eligible)) {
	  acc.insert(se.pgid);
	}
	// 将已收集的集合交给下一次迭代。
	return std::move(acc);
      };

  // 先遍历已到期队列，再遍历仍需等待的队列。
  return to_scrub.accumulate<acc_t, decltype(extract_pg)>(
      std::move(extract_pg));
}


void ScrubQueue::for_each_job(
    std::function<void(const SchedEntry&)> fn,
    int max_jobs) const
{
  auto fn_call = [fn](const SchedEntry& e, bool) -> void { fn(e); };
  to_scrub.for_each_n<decltype(fn_call)>(std::move(fn_call), max_jobs);
}


void ScrubQueue::dump_scrubs(ceph::Formatter* f) const
{
  ceph_assert(f != nullptr);
  const auto query_time = ceph_clock_now();
  Formatter::ArraySection all_scrubs_section{*f, "scrubs"};
  for_each_job(
      [&f, query_time](const SchedEntry& e) {
        Formatter::ObjectSection job_section{*f, "scrub"};
	f->dump_stream("pgid") << e.pgid;
	f->dump_stream("sched_time") << e.schedule.not_before;
	f->dump_stream("orig_sched_time") << e.schedule.scheduled_at;
	f->dump_bool(
	    "forced",
	    e.schedule.scheduled_at == PGScrubber::scrub_must_stamp());

        f->dump_stream("level") << (e.level == scrub_level_t::shallow
                                       ? "shallow"
                                       : "deep");
        f->dump_stream("urgency") << fmt::format("{}", e.urgency);
        f->dump_bool("eligible", e.schedule.not_before <= query_time);
        f->dump_stream("last_issue") << fmt::format("{}", e.last_issue);
      },
      std::numeric_limits<int>::max());
}

// ////////////////////////////////////////////////////////////////////////// //
// ScrubQueue - maintaining the 'blocked on a locked object' count 
// fix it according to BlockT
// 对应一次先前的阻塞登记，解除时扣减总数。
void ScrubQueue::clear_pg_scrub_blocked(spg_t blocked_pg)
{
  LOG_PREFIX(ScrubQueue::clear_pg_scrub_blocked);
  DEBUG("clearing blocked state for pg {}", blocked_pg);
  // 这里没有按 PG 查表去重，标识仅用于日志。
  --blocked_scrubs_cnt;
  // 计数变负表示解除次数超过登记次数。
  ceph_assert(blocked_scrubs_cnt >= 0);
}

// 记录巡检因对象被占用而等待的次数。
void ScrubQueue::mark_pg_scrub_blocked(spg_t blocked_pg)
{
  LOG_PREFIX(ScrubQueue::mark_pg_scrub_blocked);
  DEBUG("marking pg {} as blocked", blocked_pg);
  // 单次调用只增加总数，不改变候选的调度时间。
  ++blocked_scrubs_cnt;
}

// 读取当前阻塞总数，不遍历调度条目。
int ScrubQueue::get_blocked_pgs_count() const
{
  return blocked_scrubs_cnt;
}
}