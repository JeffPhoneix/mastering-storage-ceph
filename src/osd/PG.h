// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_PG_H
#define CEPH_PG_H

#include "common/admin_finisher.h" // for asok_finisher
#include "common/Formatter.h"
#include "include/ceph_assert.h" 
#include "include/common_fwd.h"

#include "include/types.h"
#include "osd_types.h"
#include "include/xlist.h"
#include "SnapMapper.h"
#include "Session.h"
#include "common/Timer.h"

#include "PGLog.h"
#include "OSDMap.h"
#include "include/str_list.h"
#include "PGBackend.h"
#include "PGPeeringEvent.h"
#include "PeeringState.h"
#include "recovery_types.h"
#include "MissingLoc.h"
#include "scrubber_common.h"

#include "mgr/OSDPerfMetricTypes.h"

#include <atomic>
#include <list>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

//#define DEBUG_RECOVERY_OIDS   // track std::set of recovering oids explicitly, to find counting bugs
//#define PG_DEBUG_REFS    // track provenance of pg refs, helpful for finding leaks

class OSD;
class OSDService;
struct OSDShard;
struct OSDShardPGSlot;

class PG;
struct OpRequest;
// 等待队列持有请求引用，使请求能跨地图推进和异步恢复继续执行。
typedef OpRequest::Ref OpRequestRef;
class DynamicPerfStats;
class PgScrubber;
class ScrubBackend;

namespace Scrub {
  class Store;
  class ReplicaReservations;
  class ReservedByRemotePrimary;
  enum class schedule_result_t;
}

// 普通 PGRef 通过侵入式钩子增减引用，调试配置另用编号跟踪持有者。
#ifdef PG_DEBUG_REFS
#include "common/tracked_int_ptr.hpp"
  uint64_t get_with_id(PG *pg);
  void put_with_id(PG *pg, uint64_t id);
  typedef TrackedIntPtr<PG> PGRef;
#else
#include <boost/intrusive_ptr.hpp>
  typedef boost::intrusive_ptr<PG> PGRef;
#endif

class PGRecoveryStats {
  struct per_state_info {
    uint64_t enter, exit;     // enter/exit counts
    uint64_t events;
    utime_t event_time;       // time spent processing events
    utime_t total_time;       // total time in state
    utime_t min_time, max_time;

    // cppcheck-suppress unreachableCode
    per_state_info() : enter(0), exit(0), events(0) {}
  };
  std::map<const char *,per_state_info> info;
  ceph::mutex lock = ceph::make_mutex("PGRecoverStats::lock");

  public:
  PGRecoveryStats() = default;

  void reset() {
    std::lock_guard l(lock);
    info.clear();
  }
  void dump(ostream& out) {
    std::lock_guard l(lock);
    for (std::map<const char *,per_state_info>::iterator p = info.begin(); p != info.end(); ++p) {
      per_state_info& i = p->second;
      out << i.enter << "\t" << i.exit << "\t"
	  << i.events << "\t" << i.event_time << "\t"
	  << i.total_time << "\t"
	  << i.min_time << "\t" << i.max_time << "\t"
	  << p->first << "\n";
    }
  }

  void dump_formatted(ceph::Formatter *f) {
    std::lock_guard l(lock);
    f->open_array_section("pg_recovery_stats");
    for (std::map<const char *,per_state_info>::iterator p = info.begin();
	 p != info.end(); ++p) {
      per_state_info& i = p->second;
      f->open_object_section("recovery_state");
      f->dump_int("enter", i.enter);
      f->dump_int("exit", i.exit);
      f->dump_int("events", i.events);
      f->dump_stream("event_time") << i.event_time;
      f->dump_stream("total_time") << i.total_time;
      f->dump_stream("min_time") << i.min_time;
      f->dump_stream("max_time") << i.max_time;
      std::vector<std::string> states;
      get_str_vec(p->first, "/", states);
      f->open_array_section("nested_states");
      for (std::vector<std::string>::iterator st = states.begin();
	   st != states.end(); ++st) {
	f->dump_string("state", *st);
      }
      f->close_section();
      f->close_section();
    }
    f->close_section();
  }

  void log_enter(const char *s) {
    std::lock_guard l(lock);
    info[s].enter++;
  }
  void log_exit(const char *s, utime_t dur, uint64_t events, utime_t event_dur) {
    std::lock_guard l(lock);
    per_state_info &i = info[s];
    i.exit++;
    i.total_time += dur;
    if (dur > i.max_time)
      i.max_time = dur;
    if (dur < i.min_time || i.min_time == utime_t())
      i.min_time = dur;
    i.events += events;
    i.event_time += event_dur;
  }
};

/** PG - Replica Placement Group
 *
 */

// 每个本地 PG 分片把对等状态机的决定落实为存储事务、消息和调度工作。
class PG : public DoutPrefixProvider,
	   public PeeringState::PeeringListener,
	   public Scrub::PgScrubBeListener {
  friend struct NamedState;
  friend class PeeringState;
  friend class PgScrubber;
  friend class ScrubBackend;

public:
  // 本机 OSD 编号与分片号组合用于和主分片身份比较。
  const pg_shard_t pg_whoami;
  // 调度与集合定位使用包含分片号的 PG 标识。
  const spg_t pg_id;

  /// the 'scrubber'. Will be allocated in the derivative (PrimaryLogPG) ctor,
  /// and be removed only in the PrimaryLogPG destructor.
  // 派生类创建并拥有本 PG 的巡检器，回调经此接口进入会话。
  std::unique_ptr<ScrubPgIF> m_scrubber;

  /// scrubbing state for both Primary & replicas
  // 主、副两端都通过巡检器判断会话是否正在执行。
  bool is_scrub_active() const { return m_scrubber->is_scrub_active(); }

  /// set when the scrub request is queued, and reset after scrubbing fully
  /// cleaned up.
  // 排队后到清理完毕前都视为已占用，避免重复安排巡检。
  bool is_scrub_queued_or_active() const { return m_scrubber->is_queued_or_active(); }

public:
  // -- members --
  // 本地集合的稳定标识用于事务内寻址。
  const coll_t coll;

  // 当前打开的集合句柄，删除与合并竞争时可能换成新句柄。
  ObjectStore::CollectionHandle ch;

  // -- methods --
  std::ostream& gen_prefix(std::ostream& out) const override;
  CephContext *get_cct() const override {
    return cct;
  }
  unsigned get_subsys() const override {
    return ceph_subsys_osd;
  }

  const char* const get_current_state() const {
    return recovery_state.get_current_state();
  }

  // 借用 PG 已采用的地图，持锁期间才能依赖该引用不被替换。
  const OSDMapRef& get_osdmap() const {
    ceph_assert(is_locked());
    return recovery_state.get_osdmap();
  }

  // 事件盖戳以本 PG 的进度为准，可能落后于 OSD 已收到的地图。
  epoch_t get_osdmap_epoch() const override final {
    return recovery_state.get_osdmap()->get_epoch();
  }

  PerfCounters &get_peering_perf() override;
  PerfCounters &get_perf_logger() override;
  void log_state_enter(const char *state) override;
  void log_state_exit(
    const char *state_name, utime_t enter_time,
    uint64_t events, utime_t event_dur) override;

  // 进入单个 PG 的临界区，参数仅在支持锁依赖检查的配置中生效。
  void lock(bool no_lockdep = false) const;
  // 释放锁前须把状态机脏项编入事务。
  void unlock() const;
  // 供要求调用方已持锁的入口检查前提。
  bool is_locked() const;

  // 返回带分片的稳定身份，无须从可变映射反查。
  const spg_t& get_pgid() const {
    return pg_id;
  }

  // 池配置随状态机推进地图而更新，返回的是借用视图。
  const PGPool& get_pgpool() const final {
    return pool;
  }
  // 客户端可见版本独立于日志使用的地图版本和序号组合。
  uint64_t get_last_user_version() const {
    return info.last_user_version;
  }
  // 提供主节点连续期、区间起点等历史边界。
  const pg_history_t& get_history() const {
    return info.history;
  }
  // 本机 up_thru 落后于当前区间起点时，OSD 据此向监视器请求推进。
  bool get_need_up_thru() const {
    return recovery_state.get_need_up_thru();
  }
  // 返回当前映射区间开始的地图版本。
  epoch_t get_same_interval_since() const {
    return info.history.same_interval_since;
  }

  // 通过对象等待表判断是否已有请求因对象不可读而暂停。
  bool is_waiting_for_unreadable_object() const final
  {
    return !waiting_for_unreadable_object.empty();
  }

  // 只有优化 EC 按布局区分这类分片，不能用本机是否担任 PG 主端来判断。
  bool get_is_nonprimary_shard(const pg_shard_t &shard) const final
  {
    return get_pgbackend()->get_is_nonprimary_shard(shard.shard);
  }

  // 旧式 EC 后端需要对象哈希信息，复制和优化 EC 后端均返回假。
  bool get_is_hinfo_required() const final
  {
    return get_pgbackend()->get_is_hinfo_required();
  }

  // 查询后端是否采用优化的纠删码处理方式。
  bool get_is_ec_optimized() const final {
    return get_pgbackend()->get_is_ec_optimized();
  }

  // 普通巡检时间要同时反映在持久历史和对外统计里。
  static void set_last_scrub_stamp(
    utime_t t, pg_history_t &history, pg_stat_t &stats) {
    stats.last_scrub_stamp = t;
    history.last_scrub_stamp = t;
  }

  // 更新巡检记录后通知调度器重新计算下次执行时间。
  void set_last_scrub_stamp(utime_t t) {
    recovery_state.update_stats(
      [t](auto &history, auto &stats) {
	set_last_scrub_stamp(t, history, stats);
	// 返回真请求状态机发布修改后的统计。
	return true;
      });
    on_scrub_schedule_input_change();
  }

  // 深度巡检的独立时间戳也须在两份记录中保持一致。
  static void set_last_deep_scrub_stamp(
    utime_t t, pg_history_t &history, pg_stat_t &stats) {
    stats.last_deep_scrub_stamp = t;
    history.last_deep_scrub_stamp = t;
  }

  // 完成深度巡检同时满足一次普通巡检的时间要求。
  void set_last_deep_scrub_stamp(utime_t t) {
    recovery_state.update_stats(
      [t](auto &history, auto &stats) {
	set_last_deep_scrub_stamp(t, history, stats);
	// 两种时间戳共用同一次统计更新，避免发布中间状态。
	set_last_scrub_stamp(t, history, stats);
	return true;
      });
    // 更新结束后才重新评估调度输入。
    on_scrub_schedule_input_change();
  }

  // 按本批实际检查的对象个数累加进度。
  static void add_objects_scrubbed_count(
    int64_t count, pg_stat_t &stats) {
    stats.objects_scrubbed += count;
  }

  // 通过状态机修改当前统计并请求发布。
  void add_objects_scrubbed_count(int64_t count) {
    recovery_state.update_stats(
      [count](auto &history, auto &stats) {
	add_objects_scrubbed_count(count, stats);
	return true;
      });
  }

  // 清零指定统计记录中的本轮巡检对象数。
  static void reset_objects_scrubbed(pg_stat_t &stats) {
    stats.objects_scrubbed = 0;
  }

  // 重置当前 PG 的计数并让发布路径看见新值。
  void reset_objects_scrubbed()
  {
    recovery_state.update_stats([](auto& history, auto& stats) {
      reset_objects_scrubbed(stats);
      return true;
    });
  }

  // 删除进行中仍可能持有集合和待提交事务。
  bool is_deleting() const {
    return recovery_state.is_deleting();
  }
  // 删除完成后旧异步回调不得继续驱动本 PG。
  bool is_deleted() const {
    return recovery_state.is_deleted();
  }
  // 本机必须在服务集合中且并非主分片，集合外节点不算副本。
  bool is_nonprimary() const {
    return recovery_state.is_nonprimary();
  }
  // 按完整分片身份判断主角色，不能只看向量首项。
  bool is_primary() const {
    return recovery_state.is_primary();
  }
  // 持锁检查 PG 是否已删除或在给定版本之后重置过对等状态。
  bool pg_has_reset_since(epoch_t e) {
    ceph_assert(is_locked());
    return recovery_state.pg_has_reset_since(e);
  }

  // 查询该池是否以纠删码分片组织对象。
  bool is_ec_pg() const {
    return recovery_state.is_ec_pg();
  }
  // 返回本机在实际服务集合中的角色序号，负值表示不在其中。
  int get_role() const {
    return recovery_state.get_role();
  }
  // 按位置复制实际服务的 OSD 列表，保留分片顺序。
  const std::vector<int> get_acting() const {
    return recovery_state.get_acting();
  }
  // 获取按分片身份组织的实际成员集合，供成员查找。
  const std::set<pg_shard_t> &get_actingset() const {
    return recovery_state.get_actingset();
  }
  // 返回实际主节点的 OSD 编号。
  int get_acting_primary() const {
    return recovery_state.get_acting_primary();
  }
  // 需要区分同一 OSD 上不同分片时使用完整主分片标识。
  pg_shard_t get_primary() const final {
    return recovery_state.get_primary();
  }
  // 获取地图期望的有序成员，临时映射可能使其不同于实际集合。
  const std::vector<int> get_up() const {
    return recovery_state.get_up();
  }
  // 返回目标映射指定的主节点编号。
  int get_up_primary() const {
    return recovery_state.get_up_primary();
  }
  // 过去的区间用于判断哪些历史参与者可能仍有有效更新。
  const PastIntervals& get_past_intervals() const {
    return recovery_state.get_past_intervals();
  }
  // 检查分片是否参与实际服务、恢复或回填工作。
  bool is_acting_recovery_backfill(pg_shard_t osd) const {
    return recovery_state.is_acting_recovery_backfill(osd);
  }
  // 取得包含回填目标在内的协作分片集合。
  const std::set<pg_shard_t> &get_acting_recovery_backfill() const {
    return recovery_state.get_acting_recovery_backfill();
  }
  // 仅需纠删码位置时取得协作成员对应的分片编号集。
  const shard_id_set &get_acting_recovery_backfill_shard_id_set() const {
    return recovery_state.get_acting_recovery_backfill_shard_id_set();
  }
  // 以实际服务集合检查成员资格。
  bool is_acting(pg_shard_t osd) const {
    return recovery_state.is_acting(osd);
  }
  // 判断是否属于目标集合，与单个 OSD 的在线标志含义不同。
  bool is_up(pg_shard_t osd) const {
    return recovery_state.is_up(osd);
  }
  // 复制池按成员匹配，纠删码还需按分片位置核对。
  static bool has_shard(bool ec, const std::vector<int>& v, pg_shard_t osd) {
    return PeeringState::has_shard(ec, v, osd);
  }

  /// initialize created PG
  // 新建 PG 时提供初始角色、映射与已有历史，修改归入传入事务。
  void init(
    int role,
    const std::vector<int>& up,
    int up_primary,
    const std::vector<int>& acting,
    int acting_primary,
    const pg_history_t& history,
    const PastIntervals& pim,
    ObjectStore::Transaction &t);

  /// read existing pg state off disk
  // 已有集合从磁盘恢复信息、日志和缺失集合并初始化状态机。
  void read_state(ObjectStore *store);
  // 只读格式与地图版本，成功才写入输出指针。
  static int peek_map_epoch(ObjectStore *store, spg_t pgid, epoch_t *pepoch);

  // 供写入方选择当前磁盘结构版本。
  static int get_latest_struct_v() {
    return pg_latest_struct_v;
  }
  // 低于此布局版本的 PG 不能直接加载。
  static int get_compat_struct_v() {
    return pg_compat_struct_v;
  }
  // 解码元数据及可选增量，日志另由 PGLog 读取。
  static int read_info(
    ObjectStore *store, spg_t pgid, const coll_t &coll,
    pg_info_t &info, PastIntervals &past_intervals,
    __u8 &);
  // 供集合加载时识别此前留下的删除标记。
  static bool _has_removal_flag(ObjectStore *store, spg_t pgid);

  // 会话侧持有退避项锁时调用，允许记录已被范围释放路径摘除。
  void rm_backoff(const ceph::ref_t<Backoff>& b);

  // 拆分改变对象哈希范围后同步快照映射器。
  void update_snap_mapper_bits(uint32_t bits) {
    snap_mapper.update_bits(bits);
  }
  // 为子 PG 分配各自的对象统计份额。
  void start_split_stats(const std::set<spg_t>& childpgs, std::vector<object_stat_sum_t> *v);
  // 后端按划分位数和种子把物理集合拆分操作加入事务。
  virtual void split_colls(
    spg_t child,
    int split_bits,
    int seed,
    const pg_pool_t *pool,
    ObjectStore::Transaction &t) = 0;
  // 在已有子 PG 上拆分状态机数据和运行时队列。
  void split_into(pg_t child_pgid, PG *child, unsigned split_bits);
  // 来源 PG 引用覆盖整个合并过程，存储操作写入对等上下文。
  void merge_from(std::map<spg_t,PGRef>& sources, PeeringCtx &rctx,
		  unsigned split_bits,
		  const pg_merge_meta_t& last_pg_merge_meta);
  // 将拆分后属于本 PG 的统计编入事务。
  void finish_split_stats(const object_stat_sum_t& stats,
			  ObjectStore::Transaction &t);

  // 普通巡检任务保留最初入队版本供会话校验。
  void scrub(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    // a new scrub
    forward_scrub_event(&ScrubPgIF::initiate_regular_scrub, queued, "StartScrub");
  }

  // 副本启动同时携带版本与活动令牌，区分同一区间内的会话。
  void replica_scrub(epoch_t queued,
		     Scrub::act_token_t act_token,
		     ThreadPool::TPHandle& handle);

  // 副本重排沿用原活动令牌，不能借重排切换会话。
  void replica_scrub_resched(epoch_t queued,
			     Scrub::act_token_t act_token,
			     ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_sched_replica, queued, act_token,
			"SchedReplica");
  }

  // 请求巡检状态机继续调度当前任务。
  void scrub_send_scrub_resched(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_scrub_resched, queued, "InternalSchedScrub");
  }

  // 在途推送变化后让巡检器重新判断能否扫描。
  void scrub_send_pushes_update(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::active_pushes_notification, queued,
			"ActivePushesUpd");
  }

  // 本地更新应用后通知等待稳定视图的巡检流程。
  void scrub_send_applied_update(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::update_applied_notification, queued,
			"UpdatesApplied");
  }

  // 阻塞条件解除时将唤醒信号送回巡检会话。
  void scrub_send_unblocking(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_scrub_unblock, queued, "Unblocked");
  }

  // 对象摘要更新后通知巡检器继续核对。
  void scrub_send_digest_update(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::digest_update_notification, queued, "DigestUpdate");
  }

  // 副本巡检结果到齐后由状态机决定下一步比较。
  void scrub_send_replmaps_ready(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_replica_maps_ready, queued, "GotReplicas");
  }

  // 副本侧推送进度变化使用独立的巡检事件。
  void scrub_send_replica_pushes(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_replica_pushes_upd, queued,
			"ReplicaPushesUpd");
  }

  // 让巡检器按当前进度选择下一段对象范围。
  void scrub_send_get_next_chunk(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_get_next_chunk, queued, "NextChunk");
  }

  // 把完成信号交还会话统一收尾。
  void scrub_send_scrub_is_finished(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_scrub_is_finished, queued, "ScrubFinished");
  }

  // 所选区间可用时通知巡检器继续构建检查结果。
  void scrub_send_chunk_free(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_chunk_free, queued, "SelectedChunkFree");
  }

  // 区间仍忙时由会话决定何时重新选择。
  void scrub_send_chunk_busy(epoch_t queued, ThreadPool::TPHandle& handle)
  {
    forward_scrub_event(&ScrubPgIF::send_chunk_busy, queued, "ChunkIsBusy");
  }

  // 请求临时调整服务集合，生效仍依赖后续地图。
  void queue_want_pg_temp(const std::vector<int> &wanted) override;
  // 撤销尚待上报的临时映射意向。
  void clear_want_pg_temp() override;

  // 报告源 PG 对目标池的迁移进度。
  void send_pg_migrated_pool() override;

  // 新区间开始时撤销旧投影版本及恢复工作。
  void on_new_interval() override;

  // 角色变化让等待协商的请求重新接受检查。
  void on_role_change() override;
  // 具体实现清除不再适用于新角色的命中记录。
  virtual void plpg_on_role_change() = 0;

  // 把池级选项传给已打开的本地集合。
  void init_collection_pool_opts();
  // 状态机通知池变化时同步集合和派生类配置。
  void on_pool_change() override;
  // 由派生类重评缓存等待者、命中集合及代理模式。
  virtual void plpg_on_pool_change() = 0;

  /**
   * on_scrub_schedule_input_change
   *
   * To be called when inputs to scrub scheduling may have changed.
   * - OSD config params related to scrub such as  osd_scrub_min_interval,
   *   osd_scrub_max_interval
   * - Pool params related to scrub such as osd_scrub_min_interval,
   *   osd_scrub_max_interval
   * - pg stat scrub timestamps
   * - etc
   */
  // 配置和时间戳变化后只重排尚未启动的合格主端任务。
  void on_scrub_schedule_input_change();

  // 将巡检深度和请求类型传给当前会话管理器。
  void scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type) override;

  // 返回待清理的快照编号数，连续区间可包含多个编号。
  uint64_t get_snap_trimq_size() const override {
    return snap_trimq.size();
  }

  // 按已裁剪对象数累加进度，单位与待裁剪快照数不同。
  static void add_objects_trimmed_count(
    int64_t count, pg_stat_t &stats) {
    stats.objects_trimmed += count;
  }

  // 更新裁剪进度时不触发新的巡检调度。
  void add_objects_trimmed_count(int64_t count) {
    recovery_state.update_stats_wo_resched(
      [count](auto &history, auto &stats) {
        add_objects_trimmed_count(count, stats);
      });
  }

  // 清零给定记录中累计的裁剪对象数。
  static void reset_objects_trimmed(pg_stat_t &stats) {
    stats.objects_trimmed = 0;
  }

  // 经状态机重置本 PG 的裁剪计数。
  void reset_objects_trimmed() {
    recovery_state.update_stats_wo_resched(
      [](auto &history, auto &stats) {
        reset_objects_trimmed(stats);
      });
  }

  // 保存本轮裁剪开始的墙上时钟时间。
  utime_t snaptrim_begin_stamp;

  // 在开始处理本轮快照时记录耗时起点。
  void set_snaptrim_begin_stamp() {
    snaptrim_begin_stamp = ceph_clock_now();
  }

  // 以当前时间减去起点，按秒写入裁剪耗时。
  void set_snaptrim_duration() {
    utime_t cur_stamp = ceph_clock_now();
    utime_t duration = cur_stamp - snaptrim_begin_stamp;
    recovery_state.update_stats_wo_resched(
      [duration](auto &history, auto &stats) {
        // 浮点秒保留不足一秒的部分。
        stats.snaptrim_duration = double(duration);
    });
  }

  // 获取 OSD 为本 PG 设定的日志目标条数。
  unsigned get_target_pg_log_entries() const override;

  // 失去发布资格后撤回缓存快照。
  void clear_publish_stats() override;
  // 清空依赖旧主角色的投影、裁剪和退避状态。
  void clear_primary_state() override;

  // 取得集群地图可裁剪范围的下界版本。
  epoch_t cluster_osdmap_trim_lower_bound() override;
  OstreamTemp get_clog_error() override;
  OstreamTemp get_clog_info() override;
  OstreamTemp get_clog_debug() override;

  // 延迟秒数只控制再次入队时间，事件仍携带原轮次。
  void schedule_event_after(
    PGPeeringEventRef event,
    float delay) override;
  // 申请本地后台额度，授权和抢占事件都可为空。
  void request_local_background_io_reservation(
    unsigned priority,
    PGPeeringEventURef on_grant,
    PGPeeringEventURef on_preempt) override;
  // 更新原预约优先级，无须重新绑定事件。
  void update_local_background_io_priority(
    unsigned priority) override;
  // 取消本分片的本地后台工作预约。
  void cancel_local_background_io_reservation() override;

  // 为远端发起的恢复在本机预约额度。
  void request_remote_recovery_reservation(
    unsigned priority,
    PGPeeringEventURef on_grant,
    PGPeeringEventURef on_preempt) override;
  // 撤销远端恢复占用或排队请求。
  void cancel_remote_recovery_reservation() override;

  // 提交完成后才把指定事件交回对等队列。
  void schedule_event_on_commit(
    ObjectStore::Transaction &t,
    PGPeeringEventRef on_commit) override;

  // 退出活跃状态时停止本轮代理工作。
  void on_active_exit() override;

  // 进入 Clean 时交回提交回调，实际能否清理多余副本由回调复查。
  Context *on_clean() override;

  // 激活时接收待裁剪集合并重建投影版本基线。
  void on_activate(interval_set<snapid_t> snaps) override;

  // 副本激活通知巡检器同步角色。
  void on_replica_activate() override;

  // 地图激活后重新检查裁剪及恢复调度条件。
  void on_active_actmap() override;
  // 逐张应用地图中新增的快照删除和清理区间。
  void on_active_advmap(const OSDMapRef &osdmap) override;

  // 只在活跃主端登记重复清理的快照。
  void queue_snap_retrim(snapid_t snap);

  // 回填额度就绪后允许恢复队列推进。
  void on_backfill_reserved() override;
  // 暂停时撤销旧扫描的等待记录和对应占用。
  void on_backfill_suspended() override;
  // 该取消通知没有附加动作，区间清理另有入口。
  void on_recovery_cancelled() override {}
  // 恢复获准后排队等待工作线程执行。
  void on_recovery_reserved() override;
  // 暂停源池迁移时撤下执行中标志。
  void on_pool_migration_source_suspended() override;
  // 源端获准后从等待切换到迁移调度。
  void on_pool_migration_source_reserved() override;

  // 判断恢复或回填是否被要求优先执行。
  bool is_forced_recovery_or_backfill() const {
    return recovery_state.is_forced_recovery_or_backfill();
  }

  // 为一次日志合并创建操作适配器，借用当前 PG 和事务。
  PGLog::LogEntryHandlerRef get_log_handler(
    ObjectStore::Transaction &t) override {
    // 状态机取得该适配器后，日志合并产生的回滚和对象清理可与缺失记录一起提交。
    return std::make_unique<PG::PGLogEntryHandler>(this, &t);
  }

  // 返回下一枚举位置及是否仍需推进删除。
  std::pair<ghobject_t, bool> do_delete_work(ObjectStore::Transaction &t,
    ghobject_t _next) override;

  // 撤回本 PG 的合并准备记录。
  void clear_ready_to_merge() override;
  // 目标端记录仍未就绪的具体来源。
  void set_not_ready_to_merge_target(pg_t pgid, pg_t src) override;
  // 源端单独撤回自身的就绪状态。
  void set_not_ready_to_merge_source(pg_t pgid) override;
  // 目标端以最新更新版本、启动和清洁历史登记就绪。
  void set_ready_to_merge_target(eversion_t lu, epoch_t les, epoch_t lec) override;
  // 源端以最新更新位置登记就绪。
  void set_ready_to_merge_source(eversion_t lu) override;

  // 向 OSD 递交新 PG 创建通知。
  void send_pg_created(pg_t pgid) override;

  // 为租约判断提供单调时间读数。
  ceph::signedspan get_mnow() const override;
  // 读取指定对端的心跳时戳样本。
  HeartbeatStampsRef get_hb_stamps(int peer) override;
  // 续租任务携带发起时的对等重置版本。
  void schedule_renew_lease(epoch_t lpr, ceph::timespan delay) override;
  // 延时检查租约是否允许重新开放读取。
  void queue_check_readable(epoch_t lpr, ceph::timespan delay) override;

  // 以本地对象状态重建同时追踪删除的缺失集合。
  void rebuild_missing_set_with_deletes(PGLog &pglog) override;

  // 入队时过滤已经过期的请求或回复，防止定时器把旧轮次事件带回队列。
  void queue_peering_event(PGPeeringEventRef evt);
  // 出队后再次检查版本并将事件副作用写入上下文。
  void do_peering_event(PGPeeringEventRef evt, PeeringCtx &rcx);
  // 通过空事件触发调度，保留发送和请求两个版本。
  void queue_null(epoch_t msg_epoch, epoch_t query_epoch);
  // 此处仅声明冲刷通知，实际异步屏障使用 IntervalFlush 事件。
  void queue_flushed(epoch_t started_at);
  // 每次推进提供相邻地图与新映射，状态机据此判断是否重置区间。
  void handle_advance_map(
    OSDMapRef osdmap, OSDMapRef lastmap,
    std::vector<int>& newup, int up_primary,
    std::vector<int>& newacting, int acting_primary,
    PeeringCtx &rctx);

  /**
   *  \note: handle_activate_map() is not guaranteed to be called for
   *  each epoch in sequence. Thus we supply it with the full range of
   *  epochs that were skipped.
   */
  // 激活可能合并多个版本，起始版本用于检查期间的池变更。
  void handle_activate_map(PeeringCtx &rctx, epoch_t range_starts_at);

  // 向刚建立的状态机投入初始化事件。
  void handle_initialize(PeeringCtx &rxcx);
  void handle_query_state(ceph::Formatter *f);

  /**
   * @param ops_begun returns how many recovery ops the function started
   * @returns true if any useful work was accomplished; false otherwise
   */
  // ops_begun 返回启动数，返回真要求 OSD 调用 find_unfound，即使本轮未启动任何操作。
  virtual bool start_recovery_ops(
    uint64_t max,
    ThreadPool::TPHandle &handle,
    uint64_t *ops_begun) = 0;

  // more work after the above, but with a PeeringCtx
  // 无法继续恢复时查询潜在来源，保留工作排队版本供失败事件使用。
  void find_unfound(epoch_t queued, PeeringCtx &rctx);

  virtual void get_watchers(std::list<obj_watch_item_t> *ls) = 0;

  void dump_pgstate_history(ceph::Formatter *f);
  void dump_missing(ceph::Formatter *f);

  // 在发布锁内把统计快照及其有效清洁版本传给消费者。
  void with_pg_stats(ceph::coarse_real_clock::time_point now_is,
		     std::function<void(const pg_stat_t&, epoch_t lec)>&& f);
  // 持成员锁遍历两类心跳目标，跨集合可能重复。
  void with_heartbeat_peers(std::function<void(int)>&& f);

  // 先冲刷集合，再停止状态机和派生类工作。
  void shutdown();
  // 派生类释放自身持有的请求、代理和后端资源。
  virtual void on_shutdown() = 0;

  // 调度器持有 PG 锁时尝试启动候选巡检会话。
  Scrub::schedule_result_t start_scrubbing(
    const Scrub::SchedEntry& candidate,
    Scrub::OSDRestrictions osd_restrictions);

  // 在请求的优先级类别之外允许传入建议调度值。
  unsigned int scrub_requeue_priority(
      Scrub::scrub_prio_t with_priority,
      unsigned int suggested_priority) const;
  /// the version that refers to flags_.priority
  // 未提供建议值时由巡检器自行选取。
  unsigned int scrub_requeue_priority(Scrub::scrub_prio_t with_priority) const;

private:
  // 普通巡检事件只携带入队地图版本。
  using ScrubAPI = void (ScrubPgIF::*)(epoch_t epoch_queued);
  // 仅在 PG 活跃时转发给指定巡检成员函数。
  void forward_scrub_event(ScrubAPI fn, epoch_t epoch_queued, std::string_view desc);
  // and for events that carry a meaningful 'activation token'
  // 副本任务用活动令牌进一步区分会话。
  using ScrubSafeAPI = void (ScrubPgIF::*)(epoch_t epoch_queued,
					   Scrub::act_token_t act_token);
  // 转发时同时保留原版本和活动令牌。
  void forward_scrub_event(ScrubSafeAPI fn,
			   epoch_t epoch_queued,
			   Scrub::act_token_t act_token,
			   std::string_view desc);

public:
  // 派生类按消息类型决定执行、等待、重排或丢弃。
  virtual void do_request(
    OpRequestRef& op,
    ThreadPool::TPHandle &handle
  ) = 0;
  // 由具体实现释放对象缓存内容。
  virtual void clear_cache() = 0;
  // 返回当前缓存的对象个数。
  virtual int get_cache_obj_count() = 0;

  // 以任务排队版本检查是否还能继续本轮快照清理。
  virtual void snap_trimmer(epoch_t epoch_queued) = 0;
  virtual void do_command(
    std::string_view prefix,
    const cmdmap_t& cmdmap,
    const ceph::buffer::list& idata,
    asok_finisher on_finish) = 0;

  // 在指定工作量上限内执行缓存代理任务。
  virtual bool agent_work(int max) = 0;
  // 额外限定本轮可发起的缓存刷写量。
  virtual bool agent_work(int max, int agent_flush_quota) = 0;
  // 退出活跃状态时停止代理调度。
  virtual void agent_stop() = 0;
  // 暂缓本 PG 的缓存处理。
  virtual void agent_delay() = 0;
  // 丢弃依赖旧主角色的代理状态。
  virtual void agent_clear() = 0;
  // 重选缓存工作模式并恢复调度。
  virtual void agent_choose_mode_restart() = 0;

  // 一批对象删除提交后，用原轮次和批量信息安排后续工作。
  struct C_DeleteMore : public Context {
    // 持有 PG 直到回调完成并解锁。
    PGRef pg;
    // 记录本批提交前的地图版本，用于拒绝重置后的续调。
    epoch_t epoch;
    // 已删除的对象数作为下一批排队的成本依据。
    int64_t num_objects;
    // 构造时把裸指针转成强引用，跨越事务等待。
    C_DeleteMore(PG *p, epoch_t e, int64_t num) : pg(p), epoch(e),
	                                          num_objects(num){}
    // 自行实现 complete 接管释放过程，不能走默认 finish 路径。
    void finish(int r) override {
      ceph_abort();
    }
    // 在锁内验证轮次，解锁后自行销毁回调。
    void complete(int r) override;
  };

  virtual void set_dynamic_perf_stats_queries(
    const std::list<OSDPerfMetricQuery> &queries) {
  }
  virtual void get_dynamic_perf_stats(DynamicPerfStats *stats) {
  }

  // 返回底层存储的最小分配字节数。
  uint64_t get_min_alloc_size() const;

  // reference counting
#ifdef PG_DEBUG_REFS
  uint64_t get_with_id();
  void put_with_id(uint64_t);
  void dump_live_ids();
#endif
  // 为跨线程或异步持有增加引用，标签与释放端配对。
  void get(const char* tag);
  // 普通 put 仅在原子减计数得到零时销毁 PG。
  void put(const char* tag);
  // 当前计数只是瞬时读数，不能替代取得强引用。
  int get_num_ref() {
    return ref;
  }

  // ctor
  // 绑定 OSD 服务和初始地图，具体分片身份终身不变。
  PG(OSDService *o, OSDMapRef curmap,
     const PGPool &pool, spg_t p);
  // 通过基类释放最后引用时也会执行派生类析构。
  ~PG() override;

  // prevent copying
  // 禁止复制携带锁、回调与集合身份的 PG 实例。
  explicit PG(const PG& rhs) = delete;
  // 已注册的 PG 也不能被另一实例整体覆盖。
  PG& operator=(const PG& rhs) = delete;

protected:
  // -------------
  // protected
  // 借用宿主服务访问存储、定时器、消息和全局预约器。
  OSDService *osd;
public:
  // 由所属调度分片管理 PG 槽的地图进度。
  OSDShard *osd_shard = nullptr;
  // 挂接调度器后指向本 PG 的槽，初始尚未绑定。
  OSDShardPGSlot *pg_slot = nullptr;
protected:
  // 使用宿主上下文读取 OSD 配置。
  CephContext *cct;

  // locking and reference counting.
  // I destroy myself when the reference count hits zero.
  // lock() should be called before doing anything.
  // get() should be called on pointer copy (to another thread, etc.).
  // put() should be called on destruction of some previously copied pointer.
  // unlock() when done with the current pointer (_most common_).
  // 串行化地图推进、对等事件和请求状态变更，引用计数另行维护。
  mutable ceph::mutex _lock = ceph::make_mutex("PG::_lock");
#ifndef CEPH_DEBUG_MUTEX
  mutable std::thread::id locked_by;
#endif
  // 普通持有和异步回调共享原子计数，初始尚无持有者。
  std::atomic<unsigned int> ref{0};

#ifdef PG_DEBUG_REFS
  ceph::mutex _ref_id_lock = ceph::make_mutex("PG::_ref_id_lock");
  std::map<uint64_t, std::string> _live_ids;
  std::map<std::string, uint64_t> _tag_counts;
  uint64_t _ref_id = 0;

  friend uint64_t get_with_id(PG *pg) { return pg->get_with_id(); }
  friend void put_with_id(PG *pg, uint64_t id) { return pg->put_with_id(id); }
#endif

private:
  // 普通 PGRef 构造或复制时通过此钩子保活 PG。
  friend void intrusive_ptr_add_ref(PG *pg) {
    pg->get("intptr");
  }
  // 指针释放使用与增持相同的标签配对。
  friend void intrusive_ptr_release(PG *pg) {
    pg->put("intptr");
  }


  // =====================

protected:
  // 把快照映射操作接到 ObjectStore 的元数据事务。
  OSDriver osdriver;
  // 按池、哈希范围和分片维护快照到克隆对象的反查。
  SnapMapper snap_mapper;

  // 日志回滚等需要产生对象变更时取得具体存储后端。
  virtual PGBackend *get_pgbackend() = 0;
  // 只读路径查询分片布局和能力时无需可写后端。
  virtual const PGBackend* get_pgbackend() const = 0;

protected:
  // 地图激活时按来源检查队首允许的最低版本。
  void requeue_map_waiters();

protected:

  ZTracer::Endpoint trace_endpoint;


protected:
  // 从磁盘加载的元数据格式号，零表示尚未读取。
  __u8 info_struct_v = 0;
  // 需要升级时重写状态并等待对应提交完成。
  void upgrade(ObjectStore *store);

protected:
  // 集合内承载信息、日志及缺失记录的元数据对象。
  ghobject_t    pgmeta_oid;

  // ------------------
  // 压缩存放尚待本 PG 清理的快照编号区间。
  interval_set<snapid_t> snap_trimq;
  // 记录其中因复查等原因需要再次裁剪的编号。
  std::set<snapid_t> snap_trimq_repeat;

  /* You should not use these items without taking their respective queue locks
   * (if they have one) */
  // 侵入式队列节点让统计队列能直接定位本 PG。
  xlist<PG*>::item stat_queue_item;
  // 已请求调度的标记，与实际执行中的恢复操作数分开。
  bool recovery_queued;

  // 已开始而未结算的恢复工作数，整批扫描也可占用一次。
  int recovery_ops_active;
  // 等待扫描摘要的分片集合，最后一项移除时归还整批扫描占用，暂停时也只归还一次。
  std::set<pg_shard_t> waiting_on_backfill;
#ifdef DEBUG_RECOVERY_OIDS
  multiset<hobject_t> recovering_oids;
#endif

public:
  // 创建历史的版本为零时视为该 PG 尚不存在。
  bool dne() { return info.dne(); }

  // 向指定 OSD 发送集群消息，可选择先检查是否需要分享地图。
  void send_cluster_message(
    int osd, MessageRef m, epoch_t epoch, bool share_map_update) override;

protected:
  // 异步任务判断所属对等轮次的版本下界。
  epoch_t get_last_peering_reset() const {
    return recovery_state.get_last_peering_reset();
  }

  /* heartbeat peers */
  // 用对等探测候选替换临时心跳目标。
  void set_probe_targets(const std::set<pg_shard_t> &probe_set) override;
  // 清除临时探测目标，保留常规成员。
  void clear_probe_targets() override;

  // 保护下面两组成员的替换和遍历，心跳读取无须遍历状态机。
  ceph::mutex heartbeat_peer_lock =
    ceph::make_mutex("PG::heartbeat_peer_lock");
  // 常规心跳对端以 OSD 编号去重。
  std::set<int> heartbeat_peers;
  // 临时历史探测分片也折叠到 OSD 编号。
  std::set<int> probe_targets;

protected:
  // 主端扫描所得的对象范围与版本摘要。
  PrimaryBackfillInterval backfill_info;
  // 按目标分片分别缓存回填扫描结果。
  std::map<pg_shard_t, ReplicaBackfillInterval> peer_backfill_info;
  // 表示仍在申请回填资格，获准或退出活跃时清除。
  bool backfill_reserving;

  // 池迁移独立维护扫描进度，不能借用回填游标。
  PoolMigrationInterval pool_migration_info;

  // The size this PG's shard will reach and its current size, while space
  // is reserved for incoming data: on a backfill target (never the primary)
  // and on every shard of a pool migration target, primary included.
  // Both of these are adjusted for EC to reflect the on-disk bytes
  // 预约完成后预计达到的分片字节数，零表示没有正目标。
  std::atomic<int64_t> primary_num_bytes = 0;
  // 已有分片字节估值，随接收数据或重算统计而变化。
  std::atomic<int64_t> local_num_bytes = 0;
  // The reservation is for pool migration rather than backfill
  // 区分迁移写入与普通回填，影响主端是否参与容量扣减。
  std::atomic<bool> pool_migration_reserved = false;

  // The on-disk bytes of this PG's shard for num_bytes and num_objects of
  // logical data
  // 从逻辑字节和对象个数估算单个分片所需的存储字节。
  int64_t shard_num_bytes(int64_t num_bytes, int64_t num_objects);

public:
  // Space reserved for backfill is primary_num_bytes - local_num_bytes
  // Don't care that difference itself isn't atomic
  // 分别采样目标和当前占用，计算尚需预留的非负字节数。
  uint64_t get_reserved_num_bytes() {
    int64_t primary = primary_num_bytes.load();
    int64_t local = local_num_bytes.load();
    // 只有目标更大才做减法，防止负差转换成巨大的无符号数。
    if (primary > local)
      return primary - local;
    else
      return 0;
  }

  // Backfill only: pool migration data arrives as ordinary writes, not
  // pushes, and is tracked by update_pool_migration_local_bytes()
  // 只有正目标且并非池迁移才按回填推送更新本地进度。
  bool is_remote_backfilling() {
    return primary_num_bytes.load() > 0 && !pool_migration_reserved.load();
  }

  // 在全局容量锁内检查并登记预约，迁移按新增量计算目标。
  bool try_reserve_recovery_space(int64_t primary,
				  int64_t local,
				  int64_t num_objects,
				  bool pool_migration) override;
  // 清除本 PG 的空间预约，不涉及恢复并发额度。
  void unreserve_recovery_space() override;
  // 迁移写入后以 PG 当前统计重算已占用分片字节。
  void update_pool_migration_local_bytes();

  // If num_bytes are inconsistent and local_num- goes negative
  // it's ok, because it would then be ignored.

  // The value of num_bytes could be negative,
  // but we don't let local_num_bytes go negative.
  // 按有符号字节变化量修正本地占用，允许传入负增量。
  void add_local_num_bytes(int64_t num_bytes) {
    // 零增量不参与原子更新竞争。
    if (num_bytes) {
      int64_t prev_bytes = local_num_bytes.load();
      int64_t new_bytes;
      // 比较交换失败会刷新旧值，必须据此重新计算增量结果。
      do {
        new_bytes = prev_bytes + num_bytes;
        // 估值偏差不能把已用量扣到零以下。
        if (new_bytes < 0)
          new_bytes = 0;
      } while(!local_num_bytes.compare_exchange_weak(prev_bytes, new_bytes));
    }
  }
  // 从预约进度中扣除明确的非负字节数。
  void sub_local_num_bytes(int64_t num_bytes) {
    // 拒绝负参数，避免减法意外增加占用。
    ceph_assert(num_bytes >= 0);
    if (num_bytes) {
      int64_t prev_bytes = local_num_bytes.load();
      int64_t new_bytes;
      // 并发更新改变基线时重新计算扣减后的值。
      do {
        new_bytes = prev_bytes - num_bytes;
        // 本地估值不足时按零计，后续只预留目标本身。
        if (new_bytes < 0)
          new_bytes = 0;
      } while(!local_num_bytes.compare_exchange_weak(prev_bytes, new_bytes));
    }
  }
  // The value of num_bytes could be negative,
  // but we don't let info.stats.stats.sum.num_bytes go negative.
  // 调整 PG 逻辑数据量，与预约用的分片占用分开。
  void add_num_bytes(int64_t num_bytes) {
    // 调用方须已持有 PG 锁，避免与日志更新同时修改统计。
    ceph_assert(ceph_mutex_is_locked_by_me(_lock));
    if (num_bytes) {
      // 只在非零变化时进入状态机的统计修改路径。
      recovery_state.update_stats(
	[num_bytes](auto &history, auto &stats) {
	  stats.stats.sum.num_bytes += num_bytes;
	  // 允许负增量，但汇总字节数不能为负。
	  if (stats.stats.sum.num_bytes < 0) {
	    stats.stats.sum.num_bytes = 0;
	  }
	  // 本次变更不要求立即发布统计。
	  return false;
	});
    }
  }
  // 持 PG 锁按非负字节数扣减逻辑总量。
  void sub_num_bytes(int64_t num_bytes) {
    ceph_assert(ceph_mutex_is_locked_by_me(_lock));
    // 扣减接口与允许负增量的相加接口采用不同参数约束。
    ceph_assert(num_bytes >= 0);
    if (num_bytes) {
      // 非零时直接修改状态机持有的统计记录。
      recovery_state.update_stats(
	[num_bytes](auto &history, auto &stats) {
	  stats.stats.sum.num_bytes -= num_bytes;
	  // 历史估值小于扣减量时把结果限制为零。
	  if (stats.stats.sum.num_bytes < 0) {
	    stats.stats.sum.num_bytes = 0;
	  }
	  // 返回假仅抑制立即发布，前面的修改仍然保留。
	  return false;
	});
    }
  }

  // Only used in testing so not worried about needing the PG lock here
  // 从当前统计估算本地分片大小，函数内部自行取得 PG 锁。
  int64_t get_stats_num_bytes() {
    // 保持逻辑字节数、对象数与池布局来自同一次读取。
    std::lock_guard l{_lock};
    // 中间值使用 int，最终返回类型较宽并不会扩大中间计算范围。
    int num_bytes = info.stats.stats.sum.num_bytes;
    // 纠删码先按数据块数分摊，再按对象数补上条带块余量。
    if (pool.info.is_erasure()) {
      num_bytes /= (int)get_pgbackend()->get_ec_data_chunk_count();
      // Round up each object by a stripe
      num_bytes +=  get_pgbackend()->get_ec_stripe_chunk_size() * info.stats.stats.sum.num_objects;
    }
    int64_t lnb = local_num_bytes.load();
    if (lnb && lnb != num_bytes) {
      lgeneric_dout(cct, 0) << this << " " << info.pgid << " num_bytes mismatch "
			    << lnb << " vs stats "
                            << info.stats.stats.sum.num_bytes << " / chunk "
                            << get_pgbackend()->get_ec_data_chunk_count()
                            << dendl;
    }
    // 返回按统计计算的结果，即使预约进度与它不同。
    return num_bytes;
  }

  // 恢复调度使用按对象计算的平均字节成本。
  uint64_t get_average_object_size() {
    // 持锁同时读取分子与分母，避免使用不同批次的统计。
    ceph_assert(ceph_mutex_is_locked_by_me(_lock));
    // 在转为无符号数前先排除负的字节估值。
    auto num_bytes = static_cast<uint64_t>(
      std::max<int64_t>(
        0, // ensure bytes is non-negative
        info.stats.stats.sum.num_bytes));
    // 对象数最少按一计算，空 PG 也不会除零。
    auto num_objects = static_cast<uint64_t>(
      std::max<int64_t>(
        1, // ensure objects is non-negative and non-zero
        info.stats.stats.sum.num_objects));
    // 整除结果不足一字节时仍计一个成本单位。
    return std::max<uint64_t>(num_bytes / num_objects, 1);
  }

protected:

  /*
   * blocked request wait hierarchy
   *
   * In order to preserve request ordering we need to be careful about the
   * order in which blocked requests get requeued.  Generally speaking, we
   * push the requests back up to the op_wq in reverse order (most recent
   * request first) so that they come back out again in the original order.
   * However, because there are multiple wait queues, we need to requeue
   * waitlists in order.  Generally speaking, we requeue the wait lists
   * that are checked first.
   *
   * Here are the various wait lists, in the order they are used during
   * request processing, with notes:
   *
   *  - waiting_for_map
   *    - may start or stop blocking at any time (depending on client epoch)
   *  - waiting_for_peered
   *    - !is_peered()
   *    - only starts blocking on interval change; never restarts
   *  - waiting_for_flush
   *    - flushes_in_progress
   *    - waiting for final flush during activate
   *  - waiting_for_active
   *    - !is_active()
   *    - only starts blocking on interval change; never restarts
   *  - waiting_for_readable
   *    - now > readable_until
   *    - unblocks when we get fresh(er) osd_pings
   *  - waiting_for_coro_op
   *    - coro_op_in_flight
   *    - may start or stop blocking at any time
   *  - waiting_for_scrub
   *    - starts and stops blocking for varying intervals during scrub
   *  - waiting_for_unreadable_object
   *    - never restarts once object is readable (* except for EIO?)
   *  - waiting_for_degraded_object
   *    - never restarts once object is writeable (* except for EIO?)
   *  - waiting_for_blocked_object
   *    - starts and stops based on proxied op activity
   *  - obc rwlocks
   *    - starts and stops based on read/write activity
   *
   * Notes:
   *
   *  1. During and interval change, we requeue *everything* in the above order.
   *
   *  2. When an obc rwlock is released, we check for a scrub block and requeue
   *     the op there if it applies.  We ignore the unreadable/degraded/blocked
   *     queues because we assume they cannot apply at that time (this is
   *     probably mostly true).
   *
   *  3. The requeue_ops helper will push ops onto the waiting_for_map std::list if
   *     it is non-empty.
   *
   * These three behaviors are generally sufficient to maintain ordering, with
   * the possible exception of cases where we make an object degraded or
   * unreadable that was previously okay, e.g. when scrub or op processing
   * encounter an unexpected error.  FIXME.
   */

  /**
   * Waiting lists along the request processing pipeline, in pipeline order.
   * Used by requeue_op/requeue_ops to decide whether a requeued op should
   * be pushed to the front or back of a waiting list to maintain op ordering.
   */
  // 枚举顺序参与重排比较，越靠后的阶段表示请求已通过更多检查。
  enum class OpWaitingList : uint8_t {
    // 等待本地地图满足请求的最低版本。
    MAP, // First waiting list
    // 等待主副本间完成对等协商。
    PEERED,
    // 等待激活前的存储屏障解除。
    FLUSH,
    // 等待 PG 具备活跃服务条件。
    ACTIVE,
    // 等待租约允许继续读取。
    READABLE,
    // 等待在途协程操作退出。
    CORO,
    // 等待巡检释放当前对象范围。
    SCRUB,
    // 等待获得可读的对象版本。
    UNREADABLE_OBJECT,
    // 等待降级对象恢复到操作所需状态。
    DEGRADED_OBJECT,
    // 等待对象上的其他阻塞工作结束。
    BLOCKED_OBJECT,
    // 等待池迁移操作提交。
    POOL_MIGRATION_COMMIT,
    // 等待缓存池重新具备可用空间。
    CACHE_NOT_FULL,
    // 等待对象上下文的读写锁。
    OBJECT_LOCK,
    // 等待 PG 清洁后重试主端修复相关操作。
    PRIMARY_REPAIR, // Last waiting list
    // 已在执行的请求重排时视为通过了全部等待阶段。
    IN_PROGRESS, // Not on a waiting list. Op was being processed
  };

  // ops with newer maps than our (or blocked behind them)
  // track these by client, since inter-request ordering doesn't otherwise
  // matter.
  // 同一来源的后续请求不能越过等待更高地图版本的队首。
  std::unordered_map<entity_name_t,std::list<OpRequestRef>> waiting_for_map;

  // ops waiting on peered
  // 角色变化时重新检查这些尚未通过协商阶段的请求。
  std::list<OpRequestRef>            waiting_for_peered;

  /// ops waiting on readble
  // 可读性受限时，重试请求也须尊重这里已有的顺序。
  std::list<OpRequestRef>            waiting_for_readable;

  /// ops waiting for the in-flight EC coroutine op to complete
  // 在途纠删码协程结束前暂存需要串行执行的请求。
  std::list<OpRequestRef>            waiting_for_coro_op;
  // 标记是否已有协程占用本 PG 的相应执行机会。
  bool coro_op_in_flight = false;

  // ops waiting on active (require peered as well)
  // 已通过协商但尚不能按活跃状态执行的请求留在这里。
  std::list<OpRequestRef>            waiting_for_active;
  // 最后一项冲刷结束后由 on_flushed 重新排队。
  std::list<OpRequestRef>            waiting_for_flush;
  // 非空时巡检正在阻塞请求，可提高巡检重排优先级。
  std::list<OpRequestRef>            waiting_for_scrub;

  // 缓存满时等待释放空间或池模式变化。
  std::list<OpRequestRef>            waiting_for_cache_not_full;
  // 进入清洁状态时释放等待主端修复条件的请求。
  std::list<OpRequestRef>            waiting_for_clean_to_primary_repair;
  // 以对象标识归集尚未取得可读数据的请求。
  std::map<hobject_t, std::list<OpRequestRef>> waiting_for_unreadable_object,
			     // 按降级对象等待需要更完整副本的操作。
			     waiting_for_degraded_object,
			     // 记录被代理等对象级操作阻塞的请求。
			     waiting_for_blocked_object;

  // 索引因缓存已满而无法继续的对象。
  std::set<hobject_t> objects_blocked_on_cache_full;
  // 以头对象定位使其受阻的降级克隆编号。
  std::map<hobject_t,snapid_t> objects_blocked_on_degraded_snap;
  // 记录头对象依赖的不可读快照编号。
  std::map<hobject_t,snapid_t> objects_blocked_on_unreadable_snap;
  // 按头对象保存正在提升的快照上下文，使并发操作能等待提升完成。
  std::map<hobject_t,ObjectContextRef> objects_blocked_on_snap_promotion;

  // Callbacks should assume pg (and nothing else) is locked
  // 按对象保存降级解除后待执行的回调，回调只能假定持有 PG 锁。
  std::map<hobject_t, std::list<Context*>> callbacks_for_degraded_object;

  // 按日志版本暂存重复请求及原结果，提交后应答，原写被重排时这些请求也跟着重排。
  std::map<eversion_t,
      std::list<
	std::tuple<OpRequestRef, version_t, int,
		   std::vector<pg_log_op_return_item_t>>>> waiting_for_ondisk;

  // 批量移交对象等待者后清空原对象索引。
  void requeue_object_waiters(
    std::map<hobject_t, std::list<OpRequestRef>>& m,
    OpWaitingList prev_queue);
  // 根据原等待阶段决定进入现有队列的头部还是尾部。
  void requeue_op(
    OpRequestRef op, OpWaitingList prev_queue);
  // 先换出队列再逆序重排，避免迭代时再次插入同一队列。
  void requeue_ops(
    std::list<OpRequestRef> &l,
    OpWaitingList prev_queue);

  // stats that persist lazily
  // 尚未并入信息记录的统计增量，生成发布快照时也须计入。
  object_stat_collection_t unstable_stats;

  // publish stats
  // 保护统计快照的替换、清除和对外读取。
  ceph::mutex pg_stats_publish_lock =
    ceph::make_mutex("PG::pg_stats_publish_lock");
  // 无值时 OSD 不应从本 PG 采集待发布统计。
  std::optional<pg_stat_t> pg_stats_publish;

  friend class TestOpsSocketHook;
  // 主端生成快照，必要时为新增脏状态安排写入。
  void publish_stats_to_osd() override;

  // 由状态机检查本地和协作分片是否仍需恢复。
  bool needs_recovery() const {
    return recovery_state.needs_recovery();
  }
  // 判断是否还需要按对象范围扫描并回填。
  bool needs_backfill() const {
    return recovery_state.needs_backfill();
  }
  // 查询跨池迁移是否仍有工作。
  bool needs_pool_migration() const {
    return recovery_state.needs_pool_migration();
  }

  // 此处仅有声明，实际未找到对象的查询进度由状态机维护。
  bool all_unfound_are_queried_or_lost(const OSDMapRef osdmap) const;

  // PGLog 处理分歧时通过此接口调整本地对象，缺失集合仍由日志层维护。
  struct PGLogEntryHandler : public PGLog::LogEntryHandler {
    // 通过所属 PG 选择复制或纠删码后端。
    PG *pg;
    // 事务由上层持有，适配器只追加操作而不提交。
    ObjectStore::Transaction *t;
    // 绑定本次日志处理的 PG 与事务，不延长两者寿命。
    PGLogEntryHandler(PG *pg, ObjectStore::Transaction *t) : pg(pg), t(t) {}

    // LogEntryHandler
    // 日志判定本地对象应移除时让后端安排删除。
    void remove(const hobject_t &hoid) override {
      pg->get_pgbackend()->remove(hoid, t);
    }
    // 尝试把当前对象重命名为指定版本的回滚副本。
    void try_stash(const hobject_t &hoid, version_t v) override {
      pg->get_pgbackend()->try_stash(hoid, v, t);
    }
    // 只有条目仍保有回滚能力时才允许后端逆转其修改。
    void rollback(const pg_log_entry_t &entry) override {
      // 不可回滚的分歧不能强行逆转，调用此接口前日志层必须先选好处理方式。
      ceph_assert(entry.can_rollback());
      // 逆操作加入日志合并所用的同一事务。
      pg->get_pgbackend()->rollback(entry, t);
    }
    // 已决定保留更新时由后端推进对应的回滚清理。
    void rollforward(const pg_log_entry_t &entry) override {
      pg->get_pgbackend()->rollforward(entry, t);
    }
    // 日志裁剪时让后端处理条目附带的恢复资源。
    void trim(const pg_log_entry_t &entry) override {
      pg->get_pgbackend()->trim(entry, t);
    }
    // 对象已经删除时采用专门的裁剪路径。
    void trim_after_remove(const pg_log_entry_t &entry) override {
      pg->get_pgbackend()->trim_after_remove(entry, t);
    }
    // 部分写可能跳过某些分片，后端用前一版本和本次版本记录跳过的范围。
    void partial_write(pg_info_t *info, eversion_t previous_version,
                       const pg_log_entry_t &entry
      ) override {
      // 非主分片只看到涉及自身的写入，后端在这类分片上跳过进度维护。
      pg->get_pgbackend()->partial_write(info, previous_version, entry);
    }
  };

  // 用当前完整快照集合替换克隆的反向映射。
  void update_object_snap_mapping(
    ObjectStore::Transaction *t, const hobject_t &soid,
    const std::set<snapid_t> &snaps);
  // 从同一对象事务内撤销已有快照索引。
  void clear_object_snap_mapping(
    ObjectStore::Transaction *t, const hobject_t &soid);
  // 同步安排本地对象和对应索引的删除。
  void remove_snap_mapped_object(
    ObjectStore::Transaction& t, const hobject_t& soid);

  // 判断是否存在尚不能定位可用来源的缺失对象。
  bool have_unfound() const { 
    return recovery_state.have_unfound();
  }
  // 未找到来源的数量不等同于本地缺失记录总数。
  uint64_t get_num_unfound() const {
    return recovery_state.get_num_unfound();
  }

  // 具体实现检查本地最新更新没有落后于保留日志的尾界。
  virtual void check_local() = 0;

  // 此处只声明接口，恢复收尾直接调用状态机的同名方法。
  void purge_strays();

  // 替换常规心跳目标，成员有变化才通知 OSD。
  void update_heartbeat_peers(std::set<int> peers) override;

  // 仅记录当前有效回调的身份，清零不会取消事务已持有的回调。
  Context *finish_sync_event;

  // 核对完整进度并创建交给 Clean 事务的回调。
  Context *finish_recovery();
  // 提交后重新加锁判断是否仍允许清理多余副本。
  void _finish_recovery(Context *c);
  // 持有 PG 直到进入清洁状态的事务提交回调执行完毕。
  struct C_PG_FinishRecovery : public Context {
    // 即使原调度任务退出，也要保活提交回调的接收者。
    PGRef pg;
    // 从调用方的裸指针取得独立强引用。
    explicit C_PG_FinishRecovery(PG *p) : pg(p) {}
    // 将回调自身地址交给 PG 区分新旧恢复轮次。
    void finish(int r) override {
      pg->_finish_recovery(this);
    }
  };
  // 取消时复用恢复清理流程，不安排正常收尾通知。
  void cancel_recovery();
  // 归还每项恢复占用并撤销回填进度和旧回调身份。
  void clear_recovery_state();
  // 后端和对象级的恢复资源由派生类释放。
  virtual void _clear_recovery_state() = 0;
  // 同时增加 PG 计数和 OSD 全局恢复占用。
  void start_recovery_op(const hobject_t& soid);
  // 默认完成后继续调度，批量撤销时传真以抑制重排。
  void finish_recovery_op(const hobject_t& soid, bool dequeue=false);

  // 在状态机拆分之后执行派生类约束检查。
  virtual void _split_into(pg_t child_pgid, PG *child, unsigned split_bits) = 0;

  friend class C_OSD_RepModify_Commit;
  friend struct C_DeleteMore;

  // -- backoff --
  // 保护起点索引，与单项锁嵌套时先持有单项锁。
  ceph::mutex backoff_lock = // orders inside Backoff::lock
    ceph::make_mutex("PG::backoff_lock");
  // 同一起点可以对应不同会话的多份退避记录。
  std::map<hobject_t,std::set<ceph::ref_t<Backoff>>> backoffs;

  // 在会话和 PG 中登记同一记录后发送阻塞通知。
  void add_backoff(const ceph::ref_t<Session>& s, const hobject_t& begin, const hobject_t& end);
  // 批量摘除匹配范围的退避并通知仍连接的客户端。
  void release_backoffs(const hobject_t& begin, const hobject_t& end);
  // 起止相同表示解除单个对象，不能按空区间忽略。
  void release_backoffs(const hobject_t& o) {
    release_backoffs(o, o);
  }
  // 清空本地退避关联，此接口不发送解除消息。
  void clear_backoffs();

  // 按当前池的 PG 数推算本 PG 负责的对象区间。
  void add_pg_backoff(const ceph::ref_t<Session>& s) {
    hobject_t begin = info.pgid.pgid.get_hobj_start();
    // 范围右边界随拆分或合并改变，不能缓存旧值。
    hobject_t end = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
    add_backoff(s, begin, end);
  }
public:
  // 对当前 PG 范围调用批量解除路径。
  void release_pg_backoffs() {
    hobject_t begin = info.pgid.pgid.get_hobj_start();
    hobject_t end = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
    release_backoffs(begin, end);
  }

  // -- scrub --
protected:
  // 在途对象推送影响巡检能否取得稳定视图。
  int active_pushes;

  // 检查是否已有业务请求排在巡检之后。
  [[nodiscard]] bool ops_blocked_by_scrub() const;
  // 根据等待请求的存在与否选取巡检优先级类别。
  [[nodiscard]] Scrub::scrub_prio_t is_scrub_blocking_ops() const;


  /**
   * Scan the given list of rollback objects for obsolete entries.
   * If found - the obsolete entries are removed.
   *
   * @return 'true' if a transaction was issued.
   */
  // 扫描过期回滚代次，返回真表示清理事务已排队。
  bool _scan_rollback_obs(const std::vector<ghobject_t> &rollback_obs);

  /**
   * returns true if [begin, end) is good to scrub at this time
   * a false return value obliges the implementer to requeue scrub when the
   * condition preventing scrub clears
   */
  // 检查左闭右开区间，若暂不可用则由实现负责条件解除后的重排。
  virtual bool _range_available_for_scrub(
    const hobject_t &begin, const hobject_t &end) = 0;

  /**
   * Initiate the process that will create our scrub map for the Primary.
   * (triggered by MSG_OSD_REP_SCRUB)
   */
  // 处理主端发来的巡检请求，安排生成本地副本视图。
  void replica_scrub(OpRequestRef op, ThreadPool::TPHandle &handle);

  // -- recovery state --

  // 把定时器、预约和提交回调统一转回 PG 事件队列。
  struct QueuePeeringEvt : Context {
    // 保活事件目标直到回调退出，不能据此推断原轮次仍有效。
    PGRef pg;
    // 保存事件本身及最初的发送和查询版本。
    PGPeeringEventRef evt;

    // 本地产生的事件以同一版本填写两个过期判断字段。
    template <class EVT>
    QueuePeeringEvt(PG *pg, epoch_t epoch, EVT evt) :
      pg(pg), evt(std::make_shared<PGPeeringEvent>(epoch, epoch, evt)) {}

    // 已封装的事件保留原始版本，不以回调执行时的地图重新盖戳。
    QueuePeeringEvt(PG *pg, PGPeeringEventRef evt) :
      pg(pg), evt(std::move(evt)) {}

    // 回调不直接驱动状态机，只在 PG 锁下移交事件。
    void finish(int r) override {
      // 锁住 PG 以便和区间重置串行检查过期条件。
      pg->lock();
      // 队列接收原事件，若排队期间再度重置，执行端仍会丢弃它。
      pg->queue_peering_event(std::move(evt));
      // 释放锁后才允许后续工作进入 PG 临界区。
      pg->unlock();
    }
  };


public:
  // 用未兑现的分片空间预约修正可用容量，返回是否进行了扣减。
  int pg_stat_adjust(osd_stat_t *new_stat);
  // 降级状态会影响禁止再平衡时能否继续恢复。
  bool is_degraded() const { return recovery_state.is_degraded(); }
protected:
  // 首批删除不休眠，执行一批后可由定时器推迟下轮。
  bool delete_needs_sleep = false;

protected:
  // 从状态机读取指定的 PG 状态掩码。
  bool state_test(uint64_t m) const { return recovery_state.state_test(m); }
  // 通过状态机登记新增状态位。
  void state_set(uint64_t m) { recovery_state.state_set(m); }
  // 仅撤销指定掩码对应的状态位。
  void state_clear(uint64_t m) { recovery_state.state_clear(m); }

  // 本地完整版本追平最新更新才满足完整条件，不能据此推断所有副本都已恢复。
  bool is_complete() const {
    return recovery_state.is_complete();
  }
  // 查询当前轮次是否需要发出对等通知。
  bool should_send_notify() const {
    return recovery_state.should_send_notify();
  }

  // 活跃表示进入服务状态，仍可能有对象等待恢复。
  bool is_active() const { return recovery_state.is_active(); }
  // 正在激活时还不能据此认为已经活跃。
  bool is_activating() const { return recovery_state.is_activating(); }
  // 表示正在核对参与者和历史。
  bool is_peering() const { return recovery_state.is_peering(); }
  // 查询 PG 的停用状态，不能用单个 OSD 的上下线代替。
  bool is_down() const { return recovery_state.is_down(); }
  // 普通恢复因找不到对象来源而受阻。
  bool is_recovery_unfound() const { return recovery_state.is_recovery_unfound(); }
  // 回填因找不到对象来源而受阻。
  bool is_backfill_unfound() const { return recovery_state.is_backfill_unfound(); }
  // 池迁移独立记录无法定位对象的状态。
  bool is_migration_unfound() const { return recovery_state.is_migration_unfound(); }
  // 读取对等状态机标记的历史不完整状态。
  bool is_incomplete() const { return recovery_state.is_incomplete(); }
  // 清洁标志用于提交回调判断是否仍可清理多余副本。
  bool is_clean() const { return recovery_state.is_clean(); }
  // 表示当前副本或分片规模不足。
  bool is_undersized() const { return recovery_state.is_undersized(); }
  // 主端状态位与副本巡检器自己的会话状态分开。
  bool is_scrubbing() const { return state_test(PG_STATE_SCRUBBING); } // Primary only
  // 标识实际映射偏离目标映射的状态。
  bool is_remapped() const { return recovery_state.is_remapped(); }
  // 活跃或仅完成对等协商均返回真，后者仍可能无法服务客户端。
  bool is_peered() const { return recovery_state.is_peered(); }
  // 正在恢复与仅有工作排队是两个独立条件。
  bool is_recovering() const { return recovery_state.is_recovering(); }
  // 判断是否处于合并前的准备阶段。
  bool is_premerge() const { return recovery_state.is_premerge(); }
  // 读取修复状态，完成回调会在清洁条件下清除此位。
  bool is_repair() const { return recovery_state.is_repair(); }
  // 查询读取租约进展落后所对应的状态位。
  bool is_laggy() const { return state_test(PG_STATE_LAGGY); }
  // 查询是否仍在等待先前可读期限结束。
  bool is_wait() const { return state_test(PG_STATE_WAIT); }

  // 最新更新版本为零时视为空历史，与当前对象数无直接等价关系。
  bool is_empty() const { return recovery_state.is_empty(); }

  // pg on-disk state
  // 此处仅声明待冲刷入口，激活屏障通过下面的事务回调实现。
  void do_pending_flush();

public:
  // 状态机提供当前信息、上次写入基线及脏标志，由 PG 组织元数据事务。
  void prepare_write(
    pg_info_t &info,
    pg_info_t &last_written_info,
    PastIntervals &past_intervals,
    PGLog &pglog,
    bool dirty_info,
    bool dirty_big_info,
    bool need_write_epoch,
    ObjectStore::Transaction &t) override;

  // 将脏项合并到正在分派的对等上下文，避免独立提交抢先执行。
  void write_if_dirty(PeeringCtx &rctx) {
    write_if_dirty(rctx.transaction);
  }
protected:
  // 状态机回调 prepare_write 填充事务，再更新写入基线与脏标志。
  void write_if_dirty(ObjectStore::Transaction& t) {
    // PGLog 在编码后即可清除自己的脏标记，事务是否提交须另看存储回调。
    recovery_state.write_if_dirty(t);
  }

  // 主端提交前登记的日志索引，供请求去重及回填扫描补看在途更新。
  PGLog::IndexedLog projected_log;
  // 命中时输出原操作版本和结果，能否立即应答仍需检查提交进度。
  bool check_in_progress_op(
    const osd_reqid_t &r,
    eversion_t *version,
    version_t *user_version,
    int *return_code,
    std::vector<pg_log_op_return_item_t> *op_returns) const;
  // 已投影的最新更新可领先状态机日志头，分配新版本时必须越过它。
  eversion_t projected_last_update;
  // 生成候选版本，本函数本身不会推进投影基线。
  eversion_t get_next_version() const {
    // 组合本 PG 当前地图版本与下一投影序号。
    eversion_t at_version(
      get_osdmap_epoch(),
      projected_last_update.version+1);
    // 新版本需同时晚于已知更新、日志头和已投影的操作。
    ceph_assert(at_version > info.last_update);
    ceph_assert(at_version > recovery_state.get_pg_log().get_head());
    ceph_assert(at_version > projected_last_update);
    return at_version;
  }

  bool check_log_for_corruption(ObjectStore *store);

  std::string get_corrupt_pg_log_name() const;

  // 从日志条目同步实际快照克隆的反向映射。
  void update_snap_map(
    const std::vector<pg_log_entry_t> &log_entries,
    ObjectStore::Transaction& t);

  // 从输入快照列表剔除待裁剪和已清理的编号。
  void filter_snapc(std::vector<snapid_t> &snaps);

  // 由派生类在满足条件时推进快照裁剪。
  virtual void kick_snap_trim() = 0;
  // 巡检结束后通知可能因此暂停的裁剪任务。
  virtual void snap_trimmer_scrub_complete() = 0;

  // 仅已完成协商的主端能申请恢复调度，重复申请合并。
  void queue_recovery();
  // 池未配置正优先级时采用 OSD 默认值。
  unsigned int get_scrub_priority();

  // 真表示同步完成，假表示等待异步区间冲刷事件。
  bool try_flush_or_schedule_async() override;
  // 让应用和提交回调共同决定本事务何时完成冲刷。
  void start_flush_on_transaction(
    ObjectStore::Transaction &t) override;

  // 合并新历史并由状态机维护过去区间与先前可读期限。
  void update_history(const pg_history_t& history) {
    recovery_state.update_history(history);
  }

  // OpRequest queueing
  // 客户端请求按主节点连续期及其支持的重发边界检查。
  bool can_discard_op(OpRequestRef& op);
  // 扫描回复的查询版本也必须在最近重置点之内。
  bool can_discard_scan(OpRequestRef op);
  // 回填进度同时受发送和原始请求版本约束。
  bool can_discard_backfill(OpRequestRef op);
  // 返回真表示可丢弃，返回假仍须经过正常请求检查。
  bool can_discard_request(OpRequestRef& op);

  // 复制消息通过具体类型取得发送方和地图版本。
  template<typename T, int MSGTYPE>
  bool can_discard_replica_op(OpRequestRef& op);

  // 例如重置版本为 12 时，版本 13 的回复若对应版本 11 的查询仍须丢弃。
  bool old_peering_msg(epoch_t reply_epoch, epoch_t query_epoch);
  // 即使回复来自新地图，原查询早于重置点也要丢弃。
  bool old_peering_evt(PGPeeringEventRef evt) {
    return old_peering_msg(evt->get_epoch_sent(), evt->get_epoch_requested());
  }
  // 检查地图是否已追上事件，独立于事件是否因重置过期。
  bool have_same_or_newer_map(epoch_t e) {
    return e <= get_osdmap_epoch();
  }

  // 客户端请求需按对象、操作类型及会话能力核对权限。
  bool op_has_sufficient_caps(OpRequestRef& op);

  // abstract bits
  // 允许共享冲刷状态在最后一次释放时通知内部状态机。
  friend struct FlushState;

  friend ostream& operator<<(ostream& out, const PG& pg);

protected:
  // 状态机选择可采信的历史，用 PGLog 维护本地日志与缺失项，另行跟踪候选恢复来源。
  PeeringState recovery_state;

  // ref to recovery_state.pool
  // 借用状态机持有的池配置，随地图变化观察同一份状态。
  const PGPool &pool;

  // ref to recovery_state.info
  // 只读别名直接反映日志合并和统计更新后的本地信息。
  const pg_info_t &info;


// ScrubberPasskey getters/misc:
public:
 // 通过巡检访问凭证借用 PG 信息，避免复制完整历史。
 const pg_info_t& get_pg_info(ScrubberPasskey) const final { return info; }

 // 巡检器经受限入口取得宿主 OSD 服务。
 OSDService* get_pg_osd(ScrubberPasskey) const { return osd; }

 // 巡检确认副本损坏后，按对象和所需版本强制登记缺失。
 void force_object_missing(ScrubberPasskey,
                           const std::set<pg_shard_t>& peer,
                           const hobject_t& oid,
                           eversion_t version) final
 {
   // 状态机区分主端日志缺失和对端缺失表，并重建该对象的来源信息。
   recovery_state.force_object_missing(peer, oid, version);
 }

 // 复制后端直接返回逻辑长度，旧式 EC 对齐到块边界，优化 EC 还要区分旧对象和目标分片。
 uint64_t logical_to_ondisk_size(uint64_t logical_size,
                                 shard_id_t shard_id,
                                 bool object_is_legacy_ec) const final {
   return get_pgbackend()->be_get_ondisk_size(logical_size, shard_id_t(shard_id), object_is_legacy_ec);
 }

 // 由编码后端判断现存分片组合是否足以解码。
 bool ec_can_decode(const shard_id_set &available_shards) const final {
   return get_pgbackend()->ec_can_decode(available_shards);
 }

 // 按实际服务分片布局把输入数据编码为各分片缓冲区。
 shard_id_map<bufferlist> ec_encode_acting_set(
     const bufferlist &in_bl) const final {
   return get_pgbackend()->ec_encode_acting_set(in_bl);
 }

 // 以分片编号和块大小为依据恢复所需的分片数据。
 shard_id_map<bufferlist> ec_decode_acting_set(
     const shard_id_map<bufferlist> &shard_map, int chunk_size) const final {
   return get_pgbackend()->ec_decode_acting_set(shard_map, chunk_size);
 }

 // 查询后端能否对校验值执行编码和解码。
 bool get_ec_supports_crc_encode_decode() const final {
   return get_pgbackend()->get_ec_supports_crc_encode_decode();
 }

 // 向巡检器提供该池的纠删码条带布局。
 ECUtil::stripe_info_t get_ec_sinfo() const final {
   return get_pgbackend()->ec_get_sinfo();
 }
};

/**
 * Initialized with a locked PG. That PG is unlocked in the
 * destructor.
 * Used by OsdScrub when initiating a scrub.
 */
// 包装已持锁的 PG，把退出作用域时的解锁责任交给对象。
class PGLockWrapper {
 public:
  // 构造时只接管引用，调用方必须已经加锁。
  template <typename A_PG_REF>
  explicit PGLockWrapper(A_PG_REF&& locked_pg)
      : m_pg{std::forward<A_PG_REF>(locked_pg)}
  {}
  // 返回强引用副本，解锁责任仍属于包装对象。
  PGRef pg() { return m_pg; }
  // 析构时若仍持有 PG 则释放其锁。
  ~PGLockWrapper();
  // 移动时转交唯一的解锁责任。
  PGLockWrapper(PGLockWrapper&& rhs) noexcept : m_pg(std::move(rhs.m_pg)) {
    // 源对象显式置空，析构时不再操作该锁。
    rhs.m_pg = nullptr;
  }
  // 禁止复制以免两个析构函数释放同一把锁。
  PGLockWrapper(const PGLockWrapper& rhs) = delete;
 private:
  // 强引用使 PG 至少存活到包装对象完成解锁。
  PGRef m_pg;
};

#endif
