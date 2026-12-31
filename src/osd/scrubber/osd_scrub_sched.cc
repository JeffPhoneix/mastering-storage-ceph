// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./osd_scrub_sched.h"

#include <string_view>
#include "osd/OSD.h"

#include "pg_scrubber.h"
#include "common/debug.h"

using namespace ::std::chrono;
using namespace ::std::chrono_literals;
using namespace ::std::literals;

using must_scrub_t = Scrub::must_scrub_t;
using sched_params_t = Scrub::sched_params_t;
using OSDRestrictions = Scrub::OSDRestrictions;
using ScrubJob = Scrub::ScrubJob;
using SchedEntry = ::Scrub::SchedEntry;



// ////////////////////////////////////////////////////////////////////////// //
// ScrubQueue

#define dout_subsys ceph_subsys_osd
#undef dout_context
#define dout_context (cct)
#undef dout_prefix
#define dout_prefix _prefix_fn(_dout, this, __func__)

template <class T>
static std::ostream& _prefix_fn(std::ostream* _dout, T* t, std::string fn = "")
{
  return t->gen_prefix(*_dout, fn);
}

// 保存所属 OSD 的上下文与服务引用，等待各 PG 主动登记巡检目标。
ScrubQueue::ScrubQueue(CephContext* cct, Scrub::ScrubSchedListener& osds)
    : cct{cct}
    , osd_service{osds}
{}

std::ostream& ScrubQueue::gen_prefix(std::ostream& out, std::string_view fn)
    const
{
  return out << fmt::format(
	     "osd.{} scrub-queue:{}: ", osd_service.get_nodeid(), fn);
}

/*
 * Remove the scrub job from the OSD scrub queue.
 * Caller should mark the Scrubber-owned job as 'not_registered'.
 */
// 整个 PG 退出候选队列时按 PG 分组删除，无需分别定位两个级别。
void ScrubQueue::remove_from_osd_queue(spg_t pgid)
{
  dout(10) << fmt::format(
		  "removing pg[{}] from OSD scrub queue", pgid)
	   << dendl;
  // 与入队和调度取出互斥，防止只撤掉同一作业的部分候选。
  std::unique_lock lck{jobs_lock};
  to_scrub.remove_by_class<spg_t>(pgid);
}


// 在同一临界区登记深浅计划，使调度线程看到完整的一对候选。
void ScrubQueue::enqueue_scrub_job(const Scrub::ScrubJob& sjob)
{
  // 持锁直到两个调度副本都已放入容器。
  std::unique_lock lck{jobs_lock};
  // 浅巡检和深巡检各有自己的最早执行时间，分别进入相应队列。
  to_scrub.enqueue(sjob.shallow_target.queued_element());
  to_scrub.enqueue(sjob.deep_target.queued_element());
}

// 只复制一个目标的当前调度信息，供延期重排或单独更新时使用。
void ScrubQueue::enqueue_target(const Scrub::SchedTarget& trgt)
{
  // 与并发弹出串行化，原目标的 queued 标记仍由 PG 端维护。
  std::unique_lock lck{jobs_lock};
  to_scrub.enqueue(trgt.queued_element());
}


// 单级撤销允许目标已不在队列，调用者无需根据删除结果重试。
void ScrubQueue::dequeue_target(spg_t pgid, scrub_level_t s_or_d)
{
  // 由外层取得队列锁，内部删除函数不再重复加锁。
  std::unique_lock lck{jobs_lock};
  remove_entry_unlocked(pgid, s_or_d);
}


// 在同一轮采样条件下推进到期队列并取出首个满足限制的候选。
std::optional<Scrub::SchedEntry> ScrubQueue::pop_ready_entry(
    EligibilityPred eligibility_pred,
    OSDRestrictions restrictions,
    utime_t time_now)
{
  // 固定本轮限制，逐项筛选时沿用同一时刻，避免时间边界在遍历中变化。
  auto eligible_filtr = [&, rst = restrictions](
				  const SchedEntry& e) -> bool {
      return eligibility_pred(e, rst, time_now);
  };

  // 将到期迁移与选中删除放入同一临界区，防止并发重排插入两步之间。
  std::unique_lock lck{jobs_lock};
  // 时间回拨时容器保留旧分界，谓词仍按传入时刻复核最早执行时间。
  if (!to_scrub.advance_time(time_now)) {
    // the clock was not advanced
    dout(5) << fmt::format(
		   ": time now ({}) is earlier than the previous not-before "
		   "cut-off time",
		   time_now)
	    << dendl;
    // we still try to dequeue, mainly to handle possible corner cases
  }
  // 只移除首个命中项，返回时释放队列锁，随后调度器才能取 PG 锁。
  return to_scrub.dequeue_by_pred(eligible_filtr);
}


/**
 * the set of all PGs named by the entries in the queue (but only those
 * entries that satisfy the predicate)
 */
// 为配置变更收集待通知的 PG，两个级别同时命中也只通知一次。
std::set<spg_t> ScrubQueue::get_pgs(const ScrubQueue::EntryPred& pred) const
{
  // 锁住两组候选直到遍历完成，避免重排期间漏读迁移中的项。
  std::lock_guard lck(jobs_lock);

  using acc_t = std::set<spg_t>;
  // 累积器保留前面已选的 PG，并将到期状态交给调用方谓词。
  auto extract_pg =
      [pred](acc_t&& acc, const SchedEntry& se, bool is_eligible) {
	// 仅将命中项的 PG 标识加入集合，不带出容器内部引用。
	if (pred(se, is_eligible)) {
	  acc.insert(se.pgid);
	}
	return std::move(acc);
      };

  // 依次遍历已到期和未到期两部分，返回独立集合后即可释放锁。
  return to_scrub.accumulate<acc_t, decltype(extract_pg)>(
      std::move(extract_pg));
}


void ScrubQueue::for_each_job(
    std::function<void(const Scrub::SchedEntry&)> fn,
    int max_jobs) const
{
  auto fn_call = [fn](const SchedEntry& e, bool) -> void { fn(e); };
  std::lock_guard lck(jobs_lock);
  to_scrub.for_each_n<decltype(fn_call)>(std::move(fn_call), max_jobs);
}


// 在已持锁的前提下限定 PG 分组和巡检级别，最多移除一项。
bool ScrubQueue::remove_entry_unlocked(spg_t pgid, scrub_level_t s_or_d)
{
  // 同一 PG 的另一级别可能仍须按原时间执行。
  auto same_lvl = [s_or_d](const SchedEntry& e) { return e.level == s_or_d; };
  // 最后一个参数限制删除数量，未找到匹配项时返回假。
  return to_scrub.remove_if_by_class<spg_t, decltype(same_lvl)>(
      pgid, std::move(same_lvl), 1);
}


void ScrubQueue::dump_queued_scrub_targets(ceph::Formatter& f) const
{
  const auto query_time = ceph_clock_now();
  for_each_job(
      [&f, query_time](const Scrub::SchedEntry& e) {
        Formatter::ObjectSection job_section{f, "scrub"sv};
        e.dump(f);
        f.dump_bool("eligible", e.schedule.not_before <= query_time);
        f.dump_bool("queued", true);
        f.dump_bool("active", false);  // queued, i.e. not being scrubbed
      },
      std::numeric_limits<int>::max());
}


// ////////////////////////////////////////////////////////////////////////// //
// ScrubQueue - maintaining the 'blocked on a locked object' count

// PG 清除阻塞标记时核销一次登记，调用方负责保证同一 PG 不重复清除。
void ScrubQueue::clear_pg_scrub_blocked(spg_t blocked_pg)
{
  dout(5) << fmt::format(": pg {} is unblocked", blocked_pg) << dendl;
  // 这里只维护原子总数，负数意味着解除次数超过登记次数。
  --blocked_scrubs_cnt;
  ceph_assert(blocked_scrubs_cnt >= 0);
}

// PG 等待对象锁而被标记阻塞时增加计数，仍保留原有巡检资源。
void ScrubQueue::mark_pg_scrub_blocked(spg_t blocked_pg)
{
  dout(5) << fmt::format(": pg {} is blocked on an object", blocked_pg)
	  << dendl;
  // 不按 PG 标识去重，重复登记由 PG 自己的 blocked 状态防止。
  ++blocked_scrubs_cnt;
}

// 读取这一时刻的原子计数，不需要锁住候选队列。
int ScrubQueue::get_blocked_pgs_count() const
{
  return blocked_scrubs_cnt;
}
