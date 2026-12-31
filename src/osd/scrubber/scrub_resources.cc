// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./scrub_resources.h"

#include <fmt/format.h>
#include <fmt/ranges.h>
#ifdef WITH_CRIMSON
#include "crimson/common/log.h"
SET_SUBSYS(osd);
using namespace crimson::osd::scrub;
#else
#include "common/debug.h"
#endif
#include "include/ceph_assert.h"
#include "osd/osd_types_fmt.h"


using ScrubResources = Scrub::ScrubResources;
using LocalResourceWrapper = Scrub::LocalResourceWrapper;

// 传统 OSD 构造时保存日志回调和配置引用，预查与实际申请都从配置读取并发上限。
// can_inc_scrubs 在资源锁内查看余量，返回时即解锁，其他 PG 仍可能先取得最后一个名额。
#ifndef WITH_CRIMSON
ScrubResources::ScrubResources(
    log_upwards_t log_access,
    const ceph::common::ConfigProxy& config)
    : log_upwards{log_access}
    , conf{config}
{}

// ------------------------- scrubbing as primary on this OSD -----------------

// can we increase the number of concurrent scrubs performed by Primaries
// on this OSD? note that counted separately from the number of scrubs
// performed by replicas.
bool ScrubResources::can_inc_scrubs() const
{
  std::lock_guard lck{resource_lock};
  return can_inc_local_scrubs_unlocked();

}
#endif
// Crimson 先由各分片的 get_scrubs_local 提供计数，调用者汇总后将 scrubs_total 传回申请入口。
// 普通申请要求汇总值严格小于上限，高优先级可跳过比较，成功后只给本分片加一并交出凭据。
// 传统 OSD 将复查余量、递增计数和按 PG 登记目标放在同一把锁内，避免多个 PG 同时抢到最后的名额。
// 同一 PG 再申请前须先销毁旧凭据，否则旧凭据析构会删掉 insert_or_assign 刚写入的新目标。
// 普通申请达到上限时两条路径都返回空指针，不增加计数，也不产生需要归还的凭据。
// 传统 OSD 读取活动表时持同一把锁逐项复制，返回后其他 PG 可以继续申请或归还名额。
// can_inc_local_scrubs_unlocked 由持锁的预查或申请路径调用，计数等于或高于上限时都拒绝普通申请。
#ifdef WITH_CRIMSON
int ScrubResources::get_scrubs_local() const
{
  return scrubs_local;
}

std::unique_ptr<LocalResourceWrapper> ScrubResources::inc_scrubs_local(
    bool is_high_priority, int scrubs_total)
{
  LOG_PREFIX(ScrubResources::inc_scrubs_local);
  if (is_high_priority || scrubs_total < crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs")) {
    ++scrubs_local;
    DEBUG(
          "{} -> {} (max {})", (scrubs_local - 1),
          scrubs_local,
          crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
    return std::make_unique<LocalResourceWrapper>(*this);
  } else {
    DEBUG(
          "Cannot add local scrubs. Current counter ({}) >= max ({})",
          scrubs_total,
          crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
    return nullptr;
  }
}
#else
std::unique_ptr<LocalResourceWrapper> ScrubResources::inc_scrubs_local(
    bool is_high_priority,
    const SchedEntry& active_target)
{

  std::lock_guard lck{resource_lock};
  if (is_high_priority || can_inc_local_scrubs_unlocked()) {
    ++scrubs_local;
    active_scrubs.insert_or_assign(active_target.pgid, active_target);
    log_upwards(fmt::format(
	"{}: {} -> {} (max {})", __func__, (scrubs_local - 1), scrubs_local,
	conf->osd_max_scrubs));

    return std::make_unique<LocalResourceWrapper>(*this, active_target.pgid);
  }
  return nullptr;
}

std::vector<Scrub::SchedEntry> ScrubResources::get_active_scrubs() const
{
  std::vector<SchedEntry> active;
  std::lock_guard lck{resource_lock};
  active.reserve(active_scrubs.size());
  for (const auto& [pgid, entry] : active_scrubs) {
    active.push_back(entry);
  }
  return active;
}

bool ScrubResources::can_inc_local_scrubs_unlocked() const
{
  if (scrubs_local < conf->osd_max_scrubs) {
    return true;
  }
  log_upwards(fmt::format(
      "{}: Cannot add local scrubs. Current counter ({}) >= max ({})", __func__,
      scrubs_local, conf->osd_max_scrubs));

  return false;
}
#endif
// 归还时传统 OSD 还要按凭据中的 PG 标识撤销活动记录，Crimson 只需更新分片计数。
#ifdef WITH_CRIMSON
void ScrubResources::dec_scrubs_local()
#else
void ScrubResources::dec_scrubs_local(spg_t pgid)
#endif
{
#ifndef WITH_CRIMSON
   std::lock_guard lck{resource_lock};
   active_scrubs.erase(pgid);
   log_upwards(fmt::format(
       "{}:  {} -> {} (max {})", __func__, scrubs_local, (scrubs_local - 1),
       conf->osd_max_scrubs));
#else
  LOG_PREFIX(ScrubResources::dec_scrubs_local);
  DEBUG(
      "{} -> {} (max {})", scrubs_local,
      (scrubs_local - 1),
      crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
#endif
  // 传统 OSD 的锁此时仍在作用域内，其他申请者看到的计数和活动表会一起更新。
  --scrubs_local;
  // 每份凭据只对应一次成功申请，负数说明归还次数超过发放次数。
  ceph_assert(scrubs_local >= 0);
}


void ScrubResources::dump_scrub_reservations(ceph::Formatter* f) const
{
#ifndef WITH_CRIMSON
  std::lock_guard lck{resource_lock};
#endif
  f->dump_int("scrubs_local", scrubs_local);
#ifdef WITH_CRIMSON
f->dump_int("osd_max_scrubs", crimson::common::local_conf().get_val<int64_t>("osd_max_scrubs"));
#else
  f->dump_int("osd_max_scrubs", conf->osd_max_scrubs);
#endif
}

// --------------- LocalResourceWrapper

// 两种构造都只保存归还所需的信息，申请入口已增加计数，这里无需再次占用名额。
// 析构时调用原管理器的扣减接口，传统 OSD 还传回登记时保存的 PG 键以移除活动目标。
#ifdef WITH_CRIMSON
Scrub::LocalResourceWrapper::LocalResourceWrapper(
    ScrubResources& resource_bookkeeper)
    : m_resource_bookkeeper{resource_bookkeeper}
{}

Scrub::LocalResourceWrapper::~LocalResourceWrapper()
{
  m_resource_bookkeeper.dec_scrubs_local();
}
#else
Scrub::LocalResourceWrapper::LocalResourceWrapper(
    ScrubResources& resource_bookkeeper,
    spg_t pgid)
    : m_resource_bookkeeper{resource_bookkeeper}
    , m_pgid{pgid}
{}

Scrub::LocalResourceWrapper::~LocalResourceWrapper()
{
  m_resource_bookkeeper.dec_scrubs_local(m_pgid);
}
#endif

