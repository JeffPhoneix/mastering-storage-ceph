// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <map>
#include <string>
#include <vector>

#ifndef WITH_CRIMSON
#include "common/ceph_mutex.h"
#include "common/config_proxy.h"
#endif
#include "common/Formatter.h"
#include "osd/osd_types.h"
#include "osd/scrubber/scrub_queue_entry.h"

namespace Scrub {
/**
 * an interface allowing the ScrubResources to log directly into its
 * owner's log. This way, we do not need the full dout() mechanism
 * (prefix func, OSD id, etc.)
 */
// 传统 OSD 通过调度器传入的回调记录名额变化。
#ifndef WITH_CRIMSON
using log_upwards_t = std::function<void(std::string msg)>;
#endif
// 申请成功后由 PG 持有的本地名额凭据。
class LocalResourceWrapper;

/**
 * The number of concurrent scrub operations performed on an OSD is limited
 * by a configuration parameter. The 'ScrubResources' class is responsible for
 * maintaining a count of the number of scrubs currently performed by primary
 * PGs on this OSD, and for enforcing the limit.
 *
 * As the 'local resource' is held by a PG for exactly as long as it is
 * scrubbing as a Primary, the bookkeeper is also where the set of active
 * scrubs is maintained (Classic OSD only): each granted resource is recorded
 * with the scrub target (the SchedEntry) it was granted for, and that
 * record is removed when the resource is released. This allows listing
 * the active scrubs (see OsdScrub::dump_scrubs()) without locking any PG,
 * and without any extra locking on the scrub-session start/end paths:
 * the set is only accessed under the resource lock, which those paths are
 * already taking.
 */
// 为本机担任主分片的巡检分配名额，副本接受远端预留另行计数。
class ScrubResources {
  // 凭据在析构时回到发放它的资源管理器归还名额。
  friend class LocalResourceWrapper;

  /**
   * the number of concurrent scrubs performed by Primaries on this OSD.
   *
   * Note that, as high priority scrubs are always allowed to proceed, this
   * counter may exceed the configured limit. When in this state - no new
   * regular scrubs will be allowed to start.
   */
  // 从零开始统计已发放且尚未归还的名额，高优先级任务即使越过上限也要计入。
  int scrubs_local{0};
  // 传统 OSD 的 active_scrubs 以带分片号的 PG 标识为键，保存申请时的调度目标副本。
  // resource_lock 同时保护计数与活动表，持锁后才能调用 can_inc_local_scrubs_unlocked。
  // conf 引用提供当前并发上限，log_upwards 将满额和计数变化交给调度器记录。
#ifndef WITH_CRIMSON
  /// the scrub targets now being scrubbed by Primaries on this OSD.
  std::map<spg_t, SchedEntry> active_scrubs;

  mutable ceph::mutex resource_lock =
      ceph::make_mutex("ScrubQueue::resource_lock");

  log_upwards_t log_upwards;  ///< access into the owner's dout()

  const ceph::common::ConfigProxy& conf;

  /// an aux used to check available local scrubs. Must be called with
  /// the resource lock held.

  bool can_inc_local_scrubs_unlocked() const;
#endif
 public:
  // Crimson 按调用者汇总的跨分片总数判断余量，成功时只增加当前分片的计数。
  // 传统 OSD 的 can_inc_scrubs 仅预查余量，inc_scrubs_local 在锁内重新判断并登记目标。
  // 两种实现都允许高优先级申请越过上限，普通申请满额时返回空指针供调度器稍后重试。
  // 传统 OSD 的 get_active_scrubs 返回锁内复制的快照，归还名额时按 PG 标识删除对应记录。
#ifdef WITH_CRIMSON
   ScrubResources() = default;
   std::unique_ptr<LocalResourceWrapper> inc_scrubs_local(bool is_high_priority, int scrubs_total);
#else
  explicit ScrubResources(
      log_upwards_t log_access,
      const ceph::common::ConfigProxy& config);

  /**
   * \returns true if the number of concurrent scrubs is
   *  below osd_max_scrubs
   */
  bool can_inc_scrubs() const;

  /**
   * increments the number of scrubs acting as a Primary.
   * If the resource is granted, 'active_target' (the scheduling target
   * about to be scrubbed) is recorded as an active scrub, until the
   * returned wrapper is destroyed.
   */
  std::unique_ptr<LocalResourceWrapper> inc_scrubs_local(
      bool is_high_priority,
      const SchedEntry& active_target);

  /// a copy of the set of scrub targets now being scrubbed
  std::vector<SchedEntry> get_active_scrubs() const;

  /**
   * decrements the number of scrubs acting as a Primary, and removes
   * the PG from the set of active scrubs.
   */
  void dec_scrubs_local(spg_t pgid);
#endif
  // Crimson 的 get_scrubs_local 供跨分片求和，dec_scrubs_local 只扣减本分片持有量。
#ifdef WITH_CRIMSON
  /// decrements the number of scrubs acting as a Primary
  void dec_scrubs_local();
  int get_scrubs_local() const;
#endif

  void dump_scrub_reservations(ceph::Formatter* f) const;
};


/**
 * a wrapper around a "local scrub resource". The resources bookkeeper
 * is handing these out to the PGs that acquired the local OSD's scrub
 * resources. The PGs use these to release the resources when they are
 * done scrubbing.
 */
// 将一次本地名额的持有期绑定到凭据寿命，预留失败退出时也会归还。
class LocalResourceWrapper {
  // 借用发放名额的管理器，管理器须比凭据存活得更久。
  ScrubResources& m_resource_bookkeeper;

  // 传统 OSD 额外保存申请时的 PG 键，确保析构能删除同一条活动记录。
#ifndef WITH_CRIMSON
  /// the PG recorded as an 'active scrub' when the resource was granted.
  /// To be removed from that set when the resource is released.
  spg_t m_pgid;
#endif

 public:
  // 构造时接管已经计入的名额，传统 OSD 还需传入登记活动目标时使用的分片标识。
#ifdef WITH_CRIMSON
  explicit LocalResourceWrapper(ScrubResources& resource_bookkeeper);
#else
  LocalResourceWrapper(ScrubResources& resource_bookkeeper, spg_t pgid);
#endif
  // PG 重置持有凭据的唯一指针时同步归还一个本地名额。
  ~LocalResourceWrapper();
};

}  // namespace Scrub

#ifdef WITH_CRIMSON
namespace crimson::osd::scrub {
using namespace ::Scrub;
}
#endif
