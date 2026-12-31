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

#include "PG.h"
#include "messages/MOSDRepScrub.h"

#include "common/debug.h"
#include "common/errno.h"
#include "common/ceph_releases.h"
#include "common/Cond.h"
#include "common/config.h"
#include "OSD.h"
#include "OpRequest.h"
#include "osd/scrubber/ScrubStore.h"
#include "osd/scrubber/pg_scrubber.h"
#include "osd/scheduler/OpSchedulerItem.h"
#include "Session.h"

#include "common/Timer.h"
#include "common/perf_counters.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MBackfillReserve.h"
#include "messages/MRecoveryReserve.h"
#include "messages/MPoolMigrationReserve.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGPull.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDScrubReserve.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDRepScrubMap.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"

#include "common/BackTrace.h"
#include "common/EventTrace.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/pg.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

#include <sstream>

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

using std::list;
using std::map;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::unique_ptr;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;

using namespace ceph::osd::scheduler;

template <class T>
static ostream& _prefix(std::ostream *_dout, T *t)
{
  return t->gen_prefix(*_dout);
}

// 普通侵入式指针和显式持有者共用引用计数，标签仅用于跟踪来源。
void PG::get(const char* tag)
{
  // 先增加强引用，持有期间即使 PG 从调度槽移除也不能析构。
  int after = ++ref;
  lgeneric_subdout(cct, refs, 5) << "PG::get " << this << " "
				 << "tag " << (tag ? tag : "(none") << " "
				 << (after - 1) << " -> " << after << dendl;
#ifdef PG_DEBUG_REFS
  std::lock_guard l(_ref_id_lock);
  _tag_counts[tag]++;
#endif
}

// 释放一次持有，调用方随后不能再依赖这份引用访问 PG。
void PG::put(const char* tag)
{
#ifdef PG_DEBUG_REFS
  {
    std::lock_guard l(_ref_id_lock);
    auto tag_counts_entry = _tag_counts.find(tag);
    ceph_assert(tag_counts_entry != _tag_counts.end());
    --tag_counts_entry->second;
    if (tag_counts_entry->second == 0) {
      _tag_counts.erase(tag_counts_entry);
    }
  }
#endif
  // 预先保存日志上下文，减计数后其他线程也可能释放最后一份引用。
  auto local_cct = cct;
  // 原子减计数后只使用返回值和已保存的上下文判断本次释放结果。
  int after = --ref;
  lgeneric_subdout(local_cct, refs, 5) << "PG::put " << this << " "
				       << "tag " << (tag ? tag : "(none") << " "
				       << (after + 1) << " -> " << after
				       << dendl;
  // 只有把计数减到零的线程负责销毁对象。
  if (after == 0)
    delete this;
}

#ifdef PG_DEBUG_REFS
uint64_t PG::get_with_id()
{
  ref++;
  std::lock_guard l(_ref_id_lock);
  uint64_t id = ++_ref_id;
  ClibBackTrace bt(0);
  stringstream ss;
  bt.print(ss);
  lgeneric_subdout(cct, refs, 5) << "PG::get " << this << " " << info.pgid
				 << " got id " << id << " "
				 << (ref - 1) << " -> " << ref
				 << dendl;
  ceph_assert(!_live_ids.count(id));
  _live_ids.insert(make_pair(id, ss.str()));
  return id;
}

void PG::put_with_id(uint64_t id)
{
  int newref = --ref;
  lgeneric_subdout(cct, refs, 5) << "PG::put " << this << " " << info.pgid
				 << " put id " << id << " "
				 << (newref + 1) << " -> " << newref
				 << dendl;
  {
    std::lock_guard l(_ref_id_lock);
    ceph_assert(_live_ids.count(id));
    _live_ids.erase(id);
  }
  if (newref)
    delete this;
}

void PG::dump_live_ids()
{
  std::lock_guard l(_ref_id_lock);
  dout(0) << "\t" << __func__ << ": " << info.pgid << " live ids:" << dendl;
  for (map<uint64_t, string>::iterator i = _live_ids.begin();
       i != _live_ids.end();
       ++i) {
    dout(0) << "\t\tid: " << *i << dendl;
  }
  dout(0) << "\t" << __func__ << ": " << info.pgid << " live tags:" << dendl;
  for (map<string, uint64_t>::iterator i = _tag_counts.begin();
       i != _tag_counts.end();
       ++i) {
    dout(0) << "\t\tid: " << *i << dendl;
  }
}
#endif

// 把本地分片、对象集合和状态机绑定到同一个 PG 身份。
PG::PG(OSDService *o, OSDMapRef curmap,
       const PGPool &_pool, spg_t p) :
  pg_whoami(o->whoami, p.shard),
  pg_id(p),
  coll(p),
  osd(o),
  cct(o->cct),
  // 快照反查表通过独立的元数据对象访问，写入时仍可共用对象事务。
  osdriver(osd->store, coll_t(), OSD::make_snapmapper_oid()),
  snap_mapper(
    cct,
    &osdriver,
    // 用池内种子、当前划分位数和分片号限定快照扫描范围。
    p.ps(),
    p.get_split_bits(_pool.info.get_pg_num()),
    _pool.id,
    p.shard),
  trace_endpoint("0.0.0.0", 0, "PG"),
  // 零表示尚未从磁盘读取结构版本。
  info_struct_v(0),
  pgmeta_oid(p.make_pgmeta_oid()),
  stat_queue_item(this),
  // 初建时没有排队任务、在途恢复或待确认的收尾回调。
  recovery_queued(false),
  recovery_ops_active(0),
  backfill_reserving(false),
  finish_sync_event(NULL),
  active_pushes(0),
  // 状态机持有地图与历史，借助本 PG 提供的监听接口访问存储和调度器。
  recovery_state(
    o->cct,
    pg_whoami,
    p,
    _pool,
    curmap,
    PG_FEATURE_CLASSIC_ALL,
    this,
    this),
  // 两个引用直接观察状态机持有的池配置与 PG 信息。
  pool(recovery_state.get_pgpool()),
  info(recovery_state.get_info())
{
#ifdef PG_DEBUG_REFS
  osd->add_pgid(p, this);
#endif
#ifdef WITH_BLKIN
  std::stringstream ss;
  ss << "PG " << info.pgid;
  trace_endpoint.copy_name(ss.str());
#endif
}

// 最后一份引用释放后才进入析构，停机流程另由 shutdown 驱动。
PG::~PG()
{
#ifdef PG_DEBUG_REFS
  osd->remove_pgid(info.pgid, this);
#endif
}

// 按 PG 串行化请求、地图推进和异步回调，普通锁配置还记录持锁线程。
void PG::lock(bool no_lockdep) const
{
#ifdef CEPH_DEBUG_MUTEX
  _lock.lock(no_lockdep);
#else
  _lock.lock();
  locked_by = std::this_thread::get_id();
#endif
  // if we have unrecorded dirty state with the lock dropped, there is a bug
  // 上一次离开临界区前应已把脏状态交给事务。
  ceph_assert(!recovery_state.debug_has_dirty_state());

  dout(30) << "lock" << dendl;
}

// 提供互斥量状态检查，调用本身不会取得锁。
bool PG::is_locked() const
{
  return ceph_mutex_is_locked(_lock);
}

// 解锁前检查状态机没有遗留尚未编入事务的修改。
void PG::unlock() const
{
  //generic_dout(0) << this << " " << info.pgid << " unlock" << dendl;
  ceph_assert(!recovery_state.debug_has_dirty_state());
#ifndef CEPH_DEBUG_MUTEX
  locked_by = {};
#endif
  // 从这里起下一次地图推进就可能改变角色和有效区间。
  _lock.unlock();
}

std::ostream& PG::gen_prefix(std::ostream& out) const
{
  OSDMapRef mapref = recovery_state.get_osdmap();
#ifdef CEPH_DEBUG_MUTEX
  if (_lock.is_locked_by_me()) {
#else
  if (locked_by == std::this_thread::get_id()) {
#endif
    out << "osd." << osd->whoami
	<< " pg_epoch: " << (mapref ? mapref->get_epoch():0)
	<< " " << *this << " ";
  } else {
    out << "osd." << osd->whoami
	<< " pg_epoch: " << (mapref ? mapref->get_epoch():0)
	<< " pg[" << pg_id.pgid << "(unlocked)] ";
  }
  return out;
}

PerfCounters &PG::get_peering_perf() {
  return *(osd->recoverystate_perf);
}

PerfCounters &PG::get_perf_logger() {
  return *(osd->logger);
}

void PG::log_state_enter(const char *state) {
  osd->pg_recovery_stats.log_enter(state);
}

void PG::log_state_exit(
  const char *state_name, utime_t enter_time,
  uint64_t events, utime_t event_dur) {
  osd->pg_recovery_stats.log_exit(
    state_name, ceph_clock_now() - enter_time, events, event_dur);
}

/********* PG **********/

// 将本地分片的对象删除和快照索引清理放在同一事务。
void PG::remove_snap_mapped_object(
  ObjectStore::Transaction &t, const hobject_t &soid)
{
  // 选择当前对象代次，保留其他代次的回滚副本。
  t.remove(
    coll,
    ghobject_t(soid, ghobject_t::NO_GEN, pg_whoami.shard));
  clear_object_snap_mapping(&t, soid);
}

// 从反向索引移除克隆，允许重复清理已经不存在的映射。
void PG::clear_object_snap_mapping(
  ObjectStore::Transaction *t, const hobject_t &soid)
{
  // 适配已有事务，避免索引操作独立于对象变更提交。
  OSDriver::OSTransaction _t(osdriver.get_transaction(t));
  // 头对象等特殊快照编号不参与克隆索引。
  if (soid.snap < CEPH_MAXSNAP) {
    int r = snap_mapper.remove_oid(
      soid,
      &_t);
    // 除映射不存在外的错误会使索引状态不确定，直接中止。
    if (!(r == 0 || r == -ENOENT)) {
      derr << __func__ << ": remove_oid returned " << cpp_strerror(r) << dendl;
      ceph_abort();
    }
  }
}

// 以调用方给出的完整快照集合替换克隆原来的映射。
void PG::update_object_snap_mapping(
  ObjectStore::Transaction *t, const hobject_t &soid, const set<snapid_t> &snaps)
{
  OSDriver::OSTransaction _t(osdriver.get_transaction(t));
  // 只允许为实际快照克隆建立索引。
  ceph_assert(soid.snap < CEPH_MAXSNAP);
  // 先删旧集合，防止已脱离该克隆的快照仍能查到它。
  int r = snap_mapper.remove_oid(
    soid,
    &_t);
  // 首次建立映射时允许查无旧记录，其他错误不能继续覆盖。
  if (!(r == 0 || r == -ENOENT)) {
    derr << __func__ << ": remove_oid returned " << cpp_strerror(r) << dendl;
    ceph_abort();
  }
  // 在原事务内重新登记仍引用该克隆的快照。
  snap_mapper.add_oid(
    soid,
    snaps,
    &_t);
}

/******* PG ***********/
// 失去原主分片上下文时撤销依赖旧历史的临时状态。
void PG::clear_primary_state()
{
  dout(20) << __func__ << dendl;

  // 丢弃尚在投影日志中的请求索引，后续去重改用重新对齐的历史。
  projected_log = PGLog::IndexedLog();

  // 普通裁剪和重复裁剪均须以新主激活时得到的集合为准。
  snap_trimq.clear();
  snap_trimq_repeat.clear();
  // 使已经注册的旧回调无法通过身份检查，回调仍由事务持有。
  finish_sync_event = 0;  // so that _finish_recovery doesn't go off in another thread
  // 通知原先因整个 PG 被阻塞的客户端重新尝试。
  release_pg_backoffs();

  // 初始化早期可能还没有巡检器，已创建时才重置会话。
  if (m_scrubber) {
    m_scrubber->on_new_interval();
  }

  // 清空依赖旧主角色的缓存分层代理状态。
  agent_clear();
}


// 对客户端对象操作按会话授权范围检查本次实际需要的权限。
bool PG::op_has_sufficient_caps(OpRequestRef& op)
{
  // only check MOSDOp
  // 复制等内部消息不走这里的客户端能力检查。
  if (op->get_req()->get_type() != CEPH_MSG_OSD_OP)
    return true;

  auto req = op->get_req<MOSDOp>();
  // 临时持有连接私有数据以取得会话。
  auto priv = req->get_connection()->get_priv();
  auto session = static_cast<Session*>(priv.get());
  // 连接已失去会话时无法确认权限，拒绝请求。
  if (!session) {
    dout(0) << "op_has_sufficient_caps: no session for op " << *req << dendl;
    return false;
  }
  OSDCap& caps = session->caps;
  priv.reset();

  // 没有显式定位键时按对象名匹配授权前缀。
  const string &key = req->get_hobj().get_key().empty() ?
    req->get_oid().name :
    req->get_hobj().get_key();

  // 同时核对池、命名空间、应用元数据、读写和类方法权限及来源地址。
  bool cap = caps.is_capable(pool.name, req->get_hobj().nspace,
			     pool.info.application_metadata,
			     key,
			     op->need_read_cap(),
			     op->need_write_cap(),
			     op->classes(),
			     session->get_peer_socket_addr());

  dout(20) << "op_has_sufficient_caps "
           << "session=" << session
           << " pool=" << pool.id << " (" << pool.name
           << " " << req->get_hobj().nspace
	   << ")"
	   << " pool_app_metadata=" << pool.info.application_metadata
	   << " need_read_cap=" << op->need_read_cap()
	   << " need_write_cap=" << op->need_write_cap()
	   << " classes=" << op->classes()
	   << " -> " << (cap ? "yes" : "NO")
	   << dendl;
  return cap;
}

// 每个已完成对等协商的主分片至多挂一份待调度恢复工作。
void PG::queue_recovery()
{
  // 角色不符或尚未完成协商时不允许遗留排队标记。
  if (!is_primary() || !is_peered()) {
    dout(10) << "queue_recovery -- not primary or not peered " << dendl;
    ceph_assert(!recovery_queued);
  // 已排队的工作会检查当前缺失情况，无须重复提交。
  } else if (recovery_queued) {
    dout(10) << "queue_recovery -- already queued" << dendl;
  } else {
    dout(10) << "queue_recovery -- queuing" << dendl;
    // 先占用排队标记，使后续触发合并到本次调度。
    recovery_queued = true;
    // Let cost per object be the average object size
    // 用每对象平均字节数估算调度成本，空 PG 也有正成本。
    uint64_t cost_per_object = get_average_object_size();
    // OSD 出队时先排除已删除或重置的 PG，再由 start_recovery_ops 选择对象。
    osd->queue_for_recovery(
      this, cost_per_object, recovery_state.get_recovery_op_priority()
    );
  }
}


// 池级巡检优先级只有为正时才覆盖 OSD 默认值。
unsigned PG::get_scrub_priority()
{
  // a higher value -> a higher priority
  int64_t pool_scrub_priority =
    pool.info.opts.value_or(pool_opts_t::SCRUB_PRIORITY, (int64_t)0);
  return pool_scrub_priority > 0 ? pool_scrub_priority : cct->_conf->osd_scrub_priority;
}

// 为进入 Clean 的事务创建提交后处理，调用方负责注册。
Context *PG::finish_recovery()
{
  dout(10) << "finish_recovery" << dendl;
  // 本地完整版本必须追平最新更新，不能跳过未恢复的日志项。
  ceph_assert(info.last_complete == info.last_update);

  // 先结清在途恢复计数并撤销旧回调身份。
  clear_recovery_state();

  /*
   * sync all this before purging strays.  but don't block!
   */
  // 保存新回调地址，以便提交时区分后来启动的恢复轮次。
  finish_sync_event = new C_PG_FinishRecovery(this);
  return finish_sync_event;
}

// 提交回调重新取得 PG 锁后才决定是否可以清理多余副本。
void PG::_finish_recovery(Context* c)
{
  dout(15) << __func__ << " finish_sync_event? " << finish_sync_event << " clean? "
		 << is_clean() << dendl;

  // 等待提交期间可能已开始删除或重新降级。
  std::scoped_lock locker{*this};
  // 即使进入过 Clean，acting 成员数不足时也可能从未置位 CLEAN。
  if (recovery_state.is_deleting() || !is_clean()) {
    dout(10) << __func__ << " raced with delete or repair" << dendl;
    return;
  }
  // When recovery is initiated by a repair, that flag is left on
  // 通过删除和清洁状态检查后就清除修复位，随后才核对回调身份。
  state_clear(PG_STATE_REPAIR);
  // 只有当前登记的回调能触发清理和巡检通知。
  if (c == finish_sync_event) {
    dout(15) << fmt::format("{}: scrub_after_recovery: {}", __func__,
      m_scrubber->is_after_repair_required()) << dendl;
    // 先撤销本次身份，避免后续收尾再次使用它。
    finish_sync_event = 0;
    // 由状态机按当前副本关系清理多余副本。
    recovery_state.purge_strays();

    // 发布收尾后的 PG 状态供 OSD 取得。
    publish_stats_to_osd();

    // notify the scrubber that recovery is done. This may trigger a scrub.
    // 让巡检器决定修复后是否还需要复查。
    m_scrubber->recovery_completed();
  } else {
    dout(10) << "_finish_recovery -- stale" << dendl;
  }
}

// 为一次恢复工作同时登记 PG 内计数和 OSD 级占用。
void PG::start_recovery_op(const hobject_t& soid)
{
  dout(10) << "start_recovery_op " << soid
#ifdef DEBUG_RECOVERY_OIDS
	   << " (" << recovering_oids << ")"
#endif
	   << dendl;
  // 本地计数与完成路径逐次配对，不能从负值开始。
  ceph_assert(recovery_ops_active >= 0);
  recovery_ops_active++;
#ifdef DEBUG_RECOVERY_OIDS
  recovering_oids.insert(soid);
#endif
  // 通知 OSD 本次工作已实际启动。
  osd->start_recovery_op(this, soid);
}

// 归还一次恢复占用，批量撤销时可禁止重新排队。
void PG::finish_recovery_op(const hobject_t& soid, bool dequeue)
{
  dout(10) << "finish_recovery_op " << soid
#ifdef DEBUG_RECOVERY_OIDS
	   << " (" << recovering_oids << ")"
#endif
	   << dendl;
  // 防止重复完成造成计数下溢。
  ceph_assert(recovery_ops_active > 0);
  recovery_ops_active--;
#ifdef DEBUG_RECOVERY_OIDS
  ceph_assert(recovering_oids.count(soid));
  recovering_oids.erase(recovering_oids.find(soid));
#endif
  // OSD 在恢复锁内归还全局占用并检查可调度工作，本 PG 是否重排由下方判断。
  osd->finish_recovery_op(this, soid, dequeue);

  // 正常完成释放了并发额度，继续尝试调度剩余工作。
  if (!dequeue) {
    queue_recovery();
  }
}

// 将父 PG 的恢复历史和运行时状态按新划分交给子 PG。
void PG::split_into(pg_t child_pgid, PG *child, unsigned split_bits)
{
  dout(10) << __func__ << " split_bits " << split_bits << dendl;

  // 由状态机拆分日志和缺失记录，使对象归属与新种子一致。
  recovery_state.split_into(child_pgid, &child->recovery_state, split_bits);

  // 同步子 PG 的快照索引匹配位数。
  child->update_snap_mapper_bits(split_bits);

  // 两个分区都可能还含有待裁剪快照的克隆。
  child->snap_trimq = snap_trimq;
  child->snap_trimq_repeat = snap_trimq_repeat;

  // 调用派生类拆分钩子，PrimaryLogPG 在此要求复制操作队列已清空。
  _split_into(child_pgid, child, split_bits);

  // release all backoffs for simplicity
  // 旧范围可能覆盖子 PG，解除全部旧阻塞让客户端重新定位。
  release_backoffs(hobject_t(), hobject_t::get_max());
}

// 在拆分前由状态机为各子 PG 准备统计份额。
void PG::start_split_stats(const set<spg_t>& childpgs, vector<object_stat_sum_t> *out)
{
  recovery_state.start_split_stats(childpgs, out);
}

// 把分配给当前 PG 的统计写入拆分事务。
void PG::finish_split_stats(const object_stat_sum_t& stats, ObjectStore::Transaction &t)
{
  recovery_state.finish_split_stats(stats, t);
}

// 汇合来源 PG 的历史后，在同一上下文中合并底层集合。
void PG::merge_from(map<spg_t,PGRef>& sources, PeeringCtx &rctx,
		    unsigned split_bits,
		    const pg_merge_meta_t& last_pg_merge_meta)
{
  dout(10) << __func__ << " from " << sources << " split_bits " << split_bits
	   << dendl;
  // 来源引用在调用期间保活各状态机，按分片标识建立借用视图。
  map<spg_t, PeeringState*> source_ps;
  for (auto &&source : sources) {
    source_ps.emplace(source.first, &source.second->recovery_state);
  }
  // 先整合恢复状态，随后才能移除各来源的独立元数据。
  recovery_state.merge_from(source_ps, rctx, split_bits, last_pg_merge_meta);

  // 每个来源集合只把剩余对象并入当前集合。
  for (auto& i : sources) {
    auto& source = i.second;
    // wipe out source's pgmeta
    // 避免把来源的 PG 元数据当作普通对象并入目标。
    rctx.transaction.remove(source->coll, source->pgmeta_oid);

    // merge (and destroy source collection)
    // 使用合并后的哈希位数迁移集合内容。
    rctx.transaction.merge_collection(source->coll, coll, split_bits);
  }

  // merge_collection does this, but maybe all of our sources were missing.
  // 目标集合和快照索引须按相同位数识别扩大后的范围。
  rctx.transaction.collection_set_bits(coll, split_bits);

  snap_mapper.update_bits(split_bits);
}

// 创建客户端退避记录，在发送阻塞消息前建立双向索引。
void PG::add_backoff(const ceph::ref_t<Session>& s, const hobject_t& begin, const hobject_t& end)
{
  // 保存连接引用，连接重置已清空会话连接时放弃本次通知。
  auto con = s->con;
  if (!con)   // OSD::ms_handle_reset clears s->con without a lock
    return;
  // 同一会话在该起点已有退避时不能再发第二个编号。
  auto b = s->have_backoff(info.pgid, begin);
  if (b) {
    derr << __func__ << " already have backoff for " << s << " begin " << begin
	 << " " << *b << dendl;
    ceph_abort();
  }
  // 锁住 PG 侧范围表，避免与会话清理并发修改同一桶。
  std::lock_guard l(backoff_lock);
  // 以会话内递增编号关联后续确认和解除消息。
  b = ceph::make_ref<Backoff>(info.pgid, this, s, ++s->backoff_seq, begin, end);
  // 同一起点可对应多个会话，双方均须能找到这份记录。
  backoffs[begin].insert(b);
  s->add_backoff(b);
  dout(10) << __func__ << " session " << s << " added " << *b << dendl;
  // 带上当前地图版本和原始端点，客户端据此暂停相应范围。
  con->send_message(
    new MOSDBackoff(
      info.pgid,
      get_osdmap_epoch(),
      CEPH_OSD_BACKOFF_OP_BLOCK,
      b->id,
      begin,
      end));
}

// 先在范围表中摘除匹配项，再逐项与会话端协调解除。
void PG::release_backoffs(const hobject_t& begin, const hobject_t& end)
{
  dout(10) << __func__ << " [" << begin << "," << end << ")" << dendl;
  vector<ceph::ref_t<Backoff>> bv;
  {
    // 持表锁只筛选并保留强引用，避免在表锁内反向等待单项锁。
    std::lock_guard l(backoff_lock);
    // 起点有序，跳过所有早于目标范围的桶。
    auto p = backoffs.lower_bound(begin);
    while (p != backoffs.end()) {
      int r = cmp(p->first, end);
      dout(20) << __func__ << " ? " << r << " " << p->first
	       << " " << p->second << dendl;
      // note: must still examine begin=end=p->first case
      // 普通区间排除右端点，起止相等时还要处理该点本身。
      if (r > 0 || (r == 0 && begin < end)) {
	break;
      }
      dout(20) << __func__ << " checking " << p->first
	       << " " << p->second << dendl;
      auto q = p->second.begin();
      // 同一桶内各记录的结束位置可能不同。
      while (q != p->second.end()) {
	dout(20) << __func__ << " checking  " << *q << dendl;
	int rr = cmp((*q)->begin, begin);
	// 起点相同直接匹配，起点更大时还要求终点严格落在范围内。
	if (rr == 0 || (rr > 0 && (*q)->end < end)) {
	  // 先保活再擦除，解表锁后仍能安全访问该记录。
	  bv.push_back(*q);
	  q = p->second.erase(q);
	} else {
	  ++q;
	}
      }
      // 最后一项移除后同时清掉空桶并取得下一位置。
      if (p->second.empty()) {
	p = backoffs.erase(p);
      } else {
	++p;
      }
    }
  }
  // 逐项加锁，与会话重置或客户端确认串行。
  for (auto b : bv) {
    std::lock_guard l(b->lock);
    dout(10) << __func__ << " " << *b << dendl;
    // 会话可能已在两次取锁之间解除关联。
    if (b->session) {
      ceph_assert(b->pg == this);
      ConnectionRef con = b->session->con;
      // 连接尚在才发送解除通知，断连仍要做本地收尾。
      if (con) {   // OSD::ms_handle_reset clears s->con without a lock
	con->send_message(
	  new MOSDBackoff(
	    info.pgid,
	    get_osdmap_epoch(),
	    CEPH_OSD_BACKOFF_OP_UNBLOCK,
	    b->id,
	    b->begin,
	    b->end));
      }
      // 阻塞确认尚未到达时保留会话记录，让迟到的确认完成删除。
      if (b->is_new()) {
	b->state = Backoff::STATE_DELETING;
      } else {
	// 已确认的记录可以立即从会话索引移除。
	b->session->rm_backoff(b);
	b->session.reset();
      }
      // 两条路径都不再需要这条退避持有 PG。
      b->pg.reset();
    }
  }
}

// 批量断开退避关联，此路径不向客户端发送解除消息。
void PG::clear_backoffs()
{
  dout(10) << __func__ << " " << dendl;
  map<hobject_t,set<ceph::ref_t<Backoff>>> ls;
  {
    // 在表锁内整体换出，逐项加锁时不再持有表锁。
    std::lock_guard l(backoff_lock);
    ls.swap(backoffs);
  }
  // 遍历旧表的所有起点及各会话记录。
  for (auto& p : ls) {
    for (auto& b : p.second) {
      std::lock_guard l(b->lock);
      dout(10) << __func__ << " " << *b << dendl;
      // 已由会话清掉的记录无需重复解绑。
      if (b->session) {
	ceph_assert(b->pg == this);
	// 未确认记录留给确认路径处理，已确认记录立即从会话移除。
	if (b->is_new()) {
	  b->state = Backoff::STATE_DELETING;
	} else {
	  b->session->rm_backoff(b);
	  b->session.reset();
	}
	// 解除记录对 PG 的强引用，避免清理后仍相互持有。
	b->pg.reset();
      }
    }
  }
}

// called by Session::clear_backoffs()
// 会话侧已持单项锁，按单项锁再到表锁的顺序移除索引。
void PG::rm_backoff(const ceph::ref_t<Backoff>& b)
{
  dout(10) << __func__ << " " << *b << dendl;
  std::lock_guard l(backoff_lock);
  ceph_assert(ceph_mutex_is_locked_by_me(b->lock));
  ceph_assert(b->pg == this);
  // 范围释放可能已摘走整个桶或其中这一项。
  auto p = backoffs.find(b->begin);
  // may race with release_backoffs()
  if (p != backoffs.end()) {
    auto q = p->second.find(b);
    // 只删除指定记录，保留同起点的其他会话。
    if (q != p->second.end()) {
      p->second.erase(q);
      // 空桶不再参与后续范围查找。
      if (p->second.empty()) {
	backoffs.erase(p);
      }
    }
  }
}

// 终止旧恢复轮次并清理所有依赖旧扫描位置的数据。
void PG::clear_recovery_state()
{
  dout(10) << "clear_recovery_state" << dendl;

  // 即使事务稍后提交，也不能凭旧回调清理新一轮副本。
  finish_sync_event = 0;

  hobject_t soid;
  // 每个在途计数都要同步归还 OSD 额度。
  while (recovery_ops_active > 0) {
#ifdef DEBUG_RECOVERY_OIDS
    soid = *recovering_oids.begin();
#endif
    // 传入撤队标志，避免清理过程中再次调度本 PG。
    finish_recovery_op(soid, true);
  }

  // 主端扫描区间、各对端摘要及待答集合必须一起失效。
  backfill_info.clear();
  peer_backfill_info.clear();
  waiting_on_backfill.clear();
  // 派生类释放恢复读锁和后端状态，仍有回调的迁移操作留待排空。
  _clear_recovery_state();  // pg impl specific hook
}

// 区间切换也沿用恢复收尾时的计数清理路径。
void PG::cancel_recovery()
{
  dout(10) << "cancel_recovery" << dendl;
  clear_recovery_state();
}

// 将状态机给出的分片探测目标折叠为心跳所需的 OSD 编号。
void PG::set_probe_targets(const set<pg_shard_t> &probe_set)
{
  // 与心跳遍历共用锁，读者只能看到替换前或替换后的集合。
  std::lock_guard l(heartbeat_peer_lock);
  probe_targets.clear();
  // 多个分片指向同一 OSD 时由集合去重。
  for (set<pg_shard_t>::iterator i = probe_set.begin();
       i != probe_set.end();
       ++i) {
    probe_targets.insert(i->osd);
  }
}

// 根据 PG 当前地图查找集群连接，可在业务消息前分享地图。
void PG::send_cluster_message(
  int target, MessageRef m,
  epoch_t epoch, bool share_map_update)
{
  // 查连接实际使用当前 PG 的 epoch，未采用传入的 epoch。
  ConnectionRef con = osd->get_con_osd_cluster(
    target, get_osdmap_epoch());
  // 找不到可用连接就返回，此处没有发送重试队列。
  if (!con) {
    return;
  }

  // 只有调用方请求时才检查对方是否需要地图更新。
  if (share_map_update) {
    osd->maybe_share_map(con.get(), get_osdmap());
  }
  // 交给集群连接发送，此处不等待对端处理。
  osd->send_message_osd_cluster(m, con.get());
}

// 在心跳遍历锁下只清空临时探测目标。
void PG::clear_probe_targets()
{
  std::lock_guard l(heartbeat_peer_lock);
  probe_targets.clear();
}

// 只在常规心跳成员变化时请求 OSD 重算连接。
void PG::update_heartbeat_peers(set<int> new_peers)
{
  bool need_update = false;
  // 在同一临界区比较和替换，避免读者看到部分更新。
  heartbeat_peer_lock.lock();
  if (new_peers == heartbeat_peers) {
    dout(10) << "update_heartbeat_peers " << heartbeat_peers << " unchanged" << dendl;
  } else {
    dout(10) << "update_heartbeat_peers " << heartbeat_peers << " -> " << new_peers << dendl;
    // 交换后旧集合随局部参数释放。
    heartbeat_peers.swap(new_peers);
    need_update = true;
  }
  heartbeat_peer_lock.unlock();

  // 释放成员锁后通知 OSD，避免把锁带入全局更新路径。
  if (need_update)
    osd->need_heartbeat_peer_update();
}


// 按请求标识找回先前执行结果，供重发请求决定是否等待提交。
bool PG::check_in_progress_op(
  const osd_reqid_t &r,
  eversion_t *version,
  version_t *user_version,
  int *return_code,
  vector<pg_log_op_return_item_t> *op_returns
  ) const
{
  return (
    // 先查主端提交前建立的投影索引，避免重发请求重复执行同一笔写。
    projected_log.get_request(r, version, user_version, return_code,
			      op_returns) ||
    // 投影未命中再查状态机日志，调用方还须检查版本是否已提交，必要时挂入等待表。
    recovery_state.get_pg_log().get_log().get_request(
      r, version, user_version, return_code, op_returns));
}

// 为主分片生成可供 OSD 读取的统计快照，并处理新增的持久化需求。
void PG::publish_stats_to_osd()
{
  // 非主分片不替当前主发布 PG 统计。
  if (!is_primary())
    return;

  ceph_assert(m_scrubber);
  // 先填入巡检调度状态，避免在更新统计时递归触发发布。
  recovery_state.update_stats_wo_resched(
    [scrubber = m_scrubber.get()](pg_history_t& hist,
                                  pg_stat_t& info) mutable -> void {
      info.scrub_sched_status = scrubber->get_schedule();
    });

  // 与读取和撤销快照共用一把锁。
  std::lock_guard l{pg_stats_publish_lock};
  // 记录进入发布前的脏状态，以区分本次新产生的变更。
  const bool was_dirty = recovery_state.debug_has_dirty_state();
  auto stats =
    // 生成候选快照时计入尚未并入持久统计的增量。
    recovery_state.prepare_stats_for_publish(pg_stats_publish, unstable_stats);
  // 没有新快照时保留上一次可发布的值。
  if (stats) {
    pg_stats_publish = std::move(stats);
  }

  // 原先已脏的状态由原路径写出，这里只接手从干净变脏的情况。
  if (was_dirty || !recovery_state.debug_has_dirty_state()) {
    return;
  }

  // 事件分发结束会写入现有事务，另起事务可能抢在集合创建之前。
  if (recovery_state.is_dispatching_peering_event()) {
    // The peering-event dispatch currently in progress
    // (do_peering_event()/advance_map()/activate_map()) already calls
    // write_if_dirty(rctx.transaction) right after it finishes, so this
    // transition will be flushed through that transaction. A brand-new
    // PG's own collection-creation transaction can still be pending in
    // rctx at this point (OSD::handle_pg_create_info() dispatches
    // activate_map() before submitting it), so issuing a second,
    // standalone transaction here could reach the store before that
    // one and hit a collection that doesn't exist yet.
    dout(15) << __func__ << " deferring a new vulnerability/rebuild "
             << "latch transition to the current peering event "
             << "dispatch's own write_if_dirty()" << dendl;
    return;
  }

  // Not every caller of publish_stats_to_osd() has a transaction in
  // flight to carry this write. An op/repop-completion callback, for
  // instance, runs after its own transaction has already committed.
  // So don't rely on one coming along later; write it now.
  dout(15) << __func__ << " forcing an immediate write for a new "
           << "vulnerability/rebuild latch transition" << dendl;
  // 在提交后回调等没有外层事务的路径中自行承接新增修改。
  ObjectStore::Transaction t;
  recovery_state.write_if_dirty(t);
  // 只有实际生成存储操作才移交事务，入队不表示提交完成。
  if (!t.empty()) {
    osd->store->queue_transaction(ch, std::move(t), nullptr);
  }
}

// 日志保留目标取自 OSD 服务，单位为条目数。
unsigned PG::get_target_pg_log_entries() const
{
  return osd->get_target_pg_log_entries();
}

// 撤销发布快照，使后续读取者跳过已经失效的统计。
void PG::clear_publish_stats()
{
  dout(15) << "clear_stats" << dendl;
  std::lock_guard l{pg_stats_publish_lock};
  pg_stats_publish.reset();
}

/**
 * initialize a newly instantiated pg
 *
 * Initialize PG state, as when a PG is initially created, or when it
 * is first instantiated on the current node.
 *
 * @param role our role/rank
 * @param newup up set
 * @param newacting acting set
 * @param history pg history
 * @param pi past_intervals
 * @param backfill true if info should be marked as backfill
 * @param t transaction to write out our new state in
 */
// 用初始角色、两组映射和过去区间建立新 PG 的状态与事务。
void PG::init(
  int role,
  const vector<int>& newup, int new_up_primary,
  const vector<int>& newacting, int new_acting_primary,
  const pg_history_t& history,
  const PastIntervals& pi,
  ObjectStore::Transaction &t)
{
  recovery_state.init(
    role, newup, new_up_primary, newacting,
    new_acting_primary, history, pi, t);
}

// 先冲刷集合再持锁停机，避免持 PG 锁等待需要该锁的回调。
void PG::shutdown()
{
  ch->flush();
  std::scoped_lock l{*this};
  // 先停止对等状态机，再让派生类清理其余运行时资源。
  recovery_state.shutdown();
  on_shutdown();
}

#pragma GCC diagnostic ignored "-Wpragmas"
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

// 升级路径要求输入版本为 10，当前兼容版本与最新版本均为 10。
void PG::upgrade(ObjectStore *store)
{
  dout(0) << __func__ << " " << info_struct_v << " -> " << pg_latest_struct_v
	  << dendl;
  ceph_assert(info_struct_v <= 10);
  ObjectStore::Transaction t;

  // <do upgrade steps here>

  // finished upgrade!
  ceph_assert(info_struct_v == 10);

  // update infover_key
  // 只有目标版本更高才把新格式号写进元数据键。
  if (info_struct_v < pg_latest_struct_v) {
    map<string,bufferlist> v;
    __u8 ver = pg_latest_struct_v;
    encode(ver, v[string(infover_key)]);
    t.omap_setkeys(coll, pgmeta_oid, v);
  }

  // 强制重写状态，使格式标记和对应内容随同一事务更新。
  recovery_state.force_write_state(t);

  // 重新打开目标集合，将升级事务交给存储层。
  ObjectStore::CollectionHandle ch = store->open_collection(coll);
  int r = store->queue_transaction(ch, std::move(t));
  // 入队失败时不能以升级完成的假设继续加载。
  if (r != 0) {
    derr << __func__ << ": queue_transaction returned "
	 << cpp_strerror(r) << dendl;
    ceph_abort();
  }
  ceph_assert(r == 0);

  C_SaferCond waiter;
  // 若尚有提交未完成，等待存储层唤醒本地条件对象。
  if (!ch->flush_commit(&waiter)) {
    waiter.wait();
  }
}

#pragma GCC diagnostic pop
#pragma GCC diagnostic warning "-Wpragmas"

// 将状态机的元数据、日志和缺失集合变更编入调用方事务。
void PG::prepare_write(
  pg_info_t &info,
  pg_info_t &last_written_info,
  PastIntervals &past_intervals,
  PGLog &pglog,
  bool dirty_info,
  bool dirty_big_info,
  bool need_write_epoch,
  ObjectStore::Transaction &t)
{
  // 先并入尚未归集的统计增量，随后清空以免下次重复累计。
  info.stats.stats.add(unstable_stats);
  unstable_stats.clear();
  map<string,bufferlist> km;
  string key_to_remove;
  // 普通信息或大字段有变动时才准备信息键。
  if (dirty_big_info || dirty_info) {
    // 对照上次写入的基线选择完整或快速信息，并返回待移除的旧键。
    int ret = prepare_info_keymap(
      cct,
      &km,
      &key_to_remove,
      // 需要记录地图进度时使用本 PG 已经推进到的版本。
      get_osdmap_epoch(),
      info,
      last_written_info,
      past_intervals,
      dirty_big_info,
      need_write_epoch,
      cct->_conf->osd_fast_info,
      osd->logger,
      this);
    // 信息编码失败时不能继续构造只含日志的更新。
    ceph_assert(ret == 0);
  }
  // PGLog 自行检查日志和缺失集合的脏范围，即使信息键未变也可能需要写入。
  pglog.write_log_and_missing(
    // 纠删码池还要保存可回滚到的版本及回滚信息已裁剪到的版本。
    t, &km, coll, pgmeta_oid, pool.info.require_rollback());
  // 合并写入同一元数据对象，实际提交由外层负责。
  if (!km.empty())
    t.omap_setkeys(coll, pgmeta_oid, km);
  // 同步移除编码路径判定已失效的键，避免重启时叠加旧信息。
  if (!key_to_remove.empty())
    t.omap_rmkey(coll, pgmeta_oid, key_to_remove);
}

#pragma GCC diagnostic ignored "-Wpragmas"
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

// 启动扫描通过元数据删除标记识别中途退出的删除流程。
bool PG::_has_removal_flag(ObjectStore *store,
			   spg_t pgid)
{
  coll_t coll(pgid);
  ghobject_t pgmeta_oid(pgid.make_pgmeta_oid());

  // first try new way
  set<string> keys;
  // 只查删除键，存在性就足以判断，无须解析内容。
  keys.insert("_remove");
  map<string,bufferlist> values;
  auto ch = store->open_collection(coll);
  ceph_assert(ch);
  // 读取失败或没有该键都返回假，调用方从布尔值无法区分两者。
  if (store->omap_get_values(ch, pgmeta_oid, keys, &values) == 0 &&
      values.size() == 1)
    return true;

  return false;
}

// 完整加载前先取得 PG 记录的地图版本，供选择启动地图。
int PG::peek_map_epoch(ObjectStore *store,
		       spg_t pgid,
		       epoch_t *pepoch)
{
  coll_t coll(pgid);
  ghobject_t pgmeta_oid(pgid.make_pgmeta_oid());
  epoch_t cur_epoch = 0;

  // validate collection name
  // 只有 PG 集合使用这里的元数据布局。
  ceph_assert(coll.is_pg());

  // try for v8
  set<string> keys;
  // 一次读取格式号和地图版本以解释磁盘记录。
  keys.insert(string(infover_key));
  keys.insert(string(epoch_key));
  map<string,bufferlist> values;
  auto ch = store->open_collection(coll);
  ceph_assert(ch);
  int r = store->omap_get_values(ch, pgmeta_oid, keys, &values);
  if (r == 0) {
    // 查询成功却缺少任一键视为元数据不完整。
    ceph_assert(values.size() == 2);

    // sanity check version
    auto bp = values[string(infover_key)].cbegin();
    __u8 struct_v = 0;
    decode(struct_v, bp);
    // 这里能识别的格式下限与完整加载的兼容下限不同。
    ceph_assert(struct_v >= 8);

    // get epoch
    bp = values[string(epoch_key)].begin();
    decode(cur_epoch, bp);
  } else {
    // probably bug 10617; see OSD::load_pgs()
    // 读取失败统一返回负一，不改写调用方输出。
    return -1;
  }

  // 解码完成后再交出地图版本。
  *pepoch = cur_epoch;
  return 0;
}

#pragma GCC diagnostic pop
#pragma GCC diagnostic warning "-Wpragmas"

bool PG::check_log_for_corruption(ObjectStore *store)
{
  /// TODO: this method needs to work with the omap log
  return true;
}

//! Get the name we're going to save our corrupt page log as
std::string PG::get_corrupt_pg_log_name() const
{
  const int MAX_BUF = 512;
  char buf[MAX_BUF];
  struct tm tm_buf;
  time_t my_time(time(NULL));
  const struct tm *t = localtime_r(&my_time, &tm_buf);
  int ret = strftime(buf, sizeof(buf), "corrupt_log_%Y-%m-%d_%k:%M_", t);
  if (ret == 0) {
    dout(0) << "strftime failed" << dendl;
    return "corrupt_log_unknown_time";
  }
  string out(buf);
  out += stringify(info.pgid);
  return out;
}

// 从元数据对象还原基础信息、历史区间及可选的快速更新。
int PG::read_info(
  ObjectStore *store, spg_t pgid, const coll_t &coll,
  pg_info_t &info, PastIntervals &past_intervals,
  __u8 &struct_v)
{
  set<string> keys;
  // 前三个键构成基础记录，快速信息键可以缺省。
  keys.insert(string(infover_key));
  keys.insert(string(info_key));
  keys.insert(string(biginfo_key));
  keys.insert(string(fastinfo_key));
  ghobject_t pgmeta_oid(pgid.make_pgmeta_oid());
  map<string,bufferlist> values;
  auto ch = store->open_collection(coll);
  ceph_assert(ch);
  // 集合和元数据读取均须成功，缺少基础结构无法初始化状态机。
  int r = store->omap_get_values(ch, pgmeta_oid, keys, &values);
  ceph_assert(r == 0);
  ceph_assert(values.size() == 3 ||
	 values.size() == 4);

  auto p = values[string(infover_key)].cbegin();
  decode(struct_v, p);
  // 完整解码要求至少使用版本 10 的布局。
  ceph_assert(struct_v >= 10);

  p = values[string(info_key)].begin();
  // 先建立完整基线，后续增量依赖其中的版本。
  decode(info, p);

  p = values[string(biginfo_key)].begin();
  // 大字段按编码顺序依次存放历史区间和本地已清理快照。
  decode(past_intervals, p);
  decode(info.purged_snaps, p);

  p = values[string(fastinfo_key)].begin();
  // 快速记录非空才尝试覆盖基线，由版本比较决定是否适用。
  if (!p.end()) {
    pg_fast_info_t fast;
    decode(fast, p);
    fast.try_apply_to(&info);
  }
  return 0;
}

// 启动时从同一集合重建 PG 历史、日志和缺失集合，再进入状态机。
void PG::read_state(ObjectStore *store)
{
  PastIntervals past_intervals_from_disk;
  pg_info_t info_from_disk;
  // 暂存磁盘信息，确认兼容性之后再交给状态机持有。
  int r = read_info(
    store,
    pg_id,
    coll,
    info_from_disk,
    past_intervals_from_disk,
    info_struct_v);
  ceph_assert(r >= 0);

  // 版本低于可直接加载的下限时终止，避免按新布局误读旧状态。
  if (info_struct_v < pg_compat_struct_v) {
    derr << "PG needs upgrade, but on-disk data is too old; upgrade to"
	 << " an older version first." << dendl;
    ceph_abort_msg("PG too old to upgrade");
  }

  // 状态机先接收磁盘信息，再把内部日志交给读取回调填充。
  recovery_state.init_from_disk_state(
    std::move(info_from_disk),
    std::move(past_intervals_from_disk),
    [this, store] (PGLog &pglog) {
      ostringstream oss;
      // 以刚恢复的版本边界读取日志和缺失项，同时传入池的纠删码策略。
      pglog.read_log_and_missing(
	store,
	ch,
	pgmeta_oid,
	// 这里引用的是状态机已接收的磁盘信息，不能再依赖已移走的局部变量。
	info,
	oss,
	cct->_conf->osd_ignore_stale_divergent_priors,
	pool.info.allows_ecoptimizations(),
        cct->_conf->osd_debug_verify_missing_on_start,
        &pool.info);

      // 读取器积累的说明送往集群日志，回调仍按零返回。
      if (oss.tellp())
	osd->clog->error() << oss.str();
      return 0;
    });

  // 仅兼容且落后于最新格式的版本才走升级分支。
  if (info_struct_v < pg_latest_struct_v) {
    upgrade(store);
  }

  // initialize current mapping
  {
    int primary, up_primary;
    vector<int> acting, up;
    // 根据当前采用的地图重新计算目标集合和实际服务集合。
    get_osdmap()->pg_to_up_acting_osds(
      pg_id.pgid, &up, &up_primary, &acting, &primary);
    // 先设置两组成员及各自主节点，再确定本地分片在实际集合中的角色。
    recovery_state.init_primary_up_acting(
      up,
      acting,
      up_primary,
      primary);
    recovery_state.set_role(OSDMap::calc_pg_role(pg_whoami, acting));
  }

  // init pool options
  // 将池选项应用到已经打开的集合句柄。
  store->set_collection_opts(ch, pool.info.opts);

  PeeringCtx rctx;
  // Initialize 事件可继续修改刚载入的状态。
  handle_initialize(rctx);
  // note: we don't activate here because we know the OSD will advance maps
  // during boot.
  // 把初始化产生的脏项写入同一上下文后异步提交。
  write_if_dirty(rctx.transaction);
  store->queue_transaction(ch, std::move(rctx.transaction));
}

// 按日志顺序把快照克隆变动同步到反向索引。
void PG::update_snap_map(
  const vector<pg_log_entry_t> &log_entries,
  ObjectStore::Transaction &t)
{
  for (const auto& entry : log_entries) {
    // 复用调用方事务，索引变动随对应日志一起生效。
    OSDriver::OSTransaction _t(osdriver.get_transaction(&t));
    // 特殊的头对象编号无需建立克隆映射。
    if (entry.soid.snap < CEPH_MAXSNAP) {
      snap_mapper.update_snap_map(entry, &_t);
    }
  }
}

/**
 * filter trimming|trimmed snaps out of snapcontext
 */
// 从快照上下文排除待裁剪和已经清理的编号，保留其余编号的相对顺序。
void PG::filter_snapc(vector<snapid_t> &snaps)
{
  // nothing needs to trim, we can return immediately
  // 两个排除集合都为空时无需复制输入。
  if (snap_trimq.empty() && info.purged_snaps.empty())
    return;

  bool filtering = false;
  vector<snapid_t> newsnaps;
  // 依次检查输入中的快照，首次剔除前保留原向量。
  for (vector<snapid_t>::iterator p = snaps.begin();
       p != snaps.end();
       ++p) {
    // 排队待删和本地已删的快照都不能再参与克隆。
    if (snap_trimq.contains(*p) || info.purged_snaps.contains(*p)) {
      if (!filtering) {
	// start building a new vector with what we've seen so far
	dout(10) << "filter_snapc filtering " << snaps << dendl;
	// 首次命中时一次性复制此前全部有效前缀。
	newsnaps.insert(newsnaps.begin(), snaps.begin(), p);
	filtering = true;
      }
      dout(20) << "filter_snapc  removing trimq|purged snap " << *p << dendl;
    } else {
      // 开始过滤后只追加未被排除的编号。
      if (filtering)
	newsnaps.push_back(*p);  // continue building new vector
    }
  }
  // 没有命中过滤条件时保留原向量及其存储。
  if (filtering) {
    snaps.swap(newsnaps);
    dout(10) << "filter_snapc  result " << snaps << dendl;
  }
}

// 按对象移交各自的等待队列，原索引在移交后清空。
void PG::requeue_object_waiters(
  map<hobject_t, list<OpRequestRef>>& m,
  OpWaitingList prev_queue)
{
  // 保留原等待阶段，让重排逻辑决定应该插到哪个位置。
  for (auto it = m.begin(); it != m.end(); ++it)
    requeue_ops(it->second, prev_queue);
  m.clear();
}

// 重试前重新检查可能再次阻塞的阶段，避免越过同来源的先前请求。
void PG::requeue_op(OpRequestRef op, OpWaitingList prev_queue)
{
  // 地图等待按来源隔离，其他客户端的高版本要求不阻塞本请求。
  auto p = waiting_for_map.find(op->get_source());
  if (p != waiting_for_map.end()) {
    dout(20) << __func__ << " " << *op->get_req()
             << " (waiting_for_map " << p->first << ")"
             << dendl;
    // MAP 排在所有已定义阶段之首，因此这些阶段重排到此队列时均前插。
    if (prev_queue < OpWaitingList::MAP) {
      p->second.push_back(op);
    } else {
      p->second.push_front(op);
    }
  // 没有同来源地图等待时仍须尊重已有的可读性等待队列。
  } else if (!waiting_for_readable.empty()) {
    dout(20) << __func__ << " " << *op->get_req()
             << " (waiting_for_readable)" << dendl;
    op->mark_delayed("waiting for readable");
    // 来自更早阶段的请求排尾，已通过该阶段的请求回到队首。
    if (prev_queue < OpWaitingList::READABLE) {
      waiting_for_readable.push_back(op);
    } else {
      waiting_for_readable.push_front(op);
    }
  // 协程尚在执行时不能让重试请求抢先进入对象处理。
  } else if (coro_op_in_flight) {
    dout(20) << __func__ << " " << *op->get_req()
             << " (waiting_for_coro_op)" << dendl;
    // 以原阶段相对协程检查的位置决定插入方向。
    if (prev_queue < OpWaitingList::CORO) {
      waiting_for_coro_op.push_back(op);
    } else {
      waiting_for_coro_op.push_front(op);
    }
  } else {
    dout(20) << __func__ << " " << *op->get_req() << dendl;
    // 无上述阻塞才回到 OSD 队首，沿用原请求成本、优先级和接收时间。
    osd->enqueue_front(
      OpSchedulerItem(
        unique_ptr<OpSchedulerItem::OpQueueable>(new PGOpItem(info.pgid, op)),
	op->get_req()->get_cost(),
	op->get_req()->get_priority(),
	op->get_req()->get_recv_stamp(),
	op->get_req()->get_source().num(),
	// 重排任务带上当前地图版本，仍需在执行时复核条件。
	get_osdmap_epoch()));
  }
}

// 批量重试先脱离原队列，再逆序投递以配合队首插入。
void PG::requeue_ops(list<OpRequestRef> &ls, OpWaitingList prev_queue)
{
  list<OpRequestRef> to_requeue;
  // 重排期间同一等待队列可能再次接收请求。
  to_requeue.swap(ls);

  // 从最后到达的请求开始，连续前插后恢复原先顺序。
  for (list<OpRequestRef>::reverse_iterator i = to_requeue.rbegin();
       i != to_requeue.rend();
       ++i) {
    requeue_op(*i, prev_queue);
  }
}

// 地图激活后逐来源检查队首要求，满足时整组送回调度器。
void PG::requeue_map_waiters()
{
  epoch_t epoch = get_osdmap_epoch();
  auto p = waiting_for_map.begin();
  while (p != waiting_for_map.end()) {
    // 队首要求更高版本时不能单独放行同来源的后继请求。
    if (epoch < p->second.front()->min_epoch) {
      dout(20) << __func__ << " " << p->first << " front op "
	       << p->second.front() << " must still wait, doing nothing"
	       << dendl;
      ++p;
    } else {
      dout(20) << __func__ << " " << p->first << " " << p->second << dendl;
      // 逆序前插整组请求，后续请求仍会重新检查自己的最低版本。
      for (auto q = p->second.rbegin(); q != p->second.rend(); ++q) {
	auto req = *q;
	osd->enqueue_front(OpSchedulerItem(
          unique_ptr<OpSchedulerItem::OpQueueable>(new PGOpItem(info.pgid, req)),
	  req->get_req()->get_cost(),
	  req->get_req()->get_priority(),
	  req->get_req()->get_recv_stamp(),
	  req->get_req()->get_source().num(),
	  epoch));
      }
      // 全组移交后才移除来源索引。
      p = waiting_for_map.erase(p);
    }
  }
}

// 让巡检器按当前会话决定重排优先级。
unsigned int PG::scrub_requeue_priority(Scrub::scrub_prio_t with_priority) const
{
  return m_scrubber->scrub_requeue_priority(with_priority);
}

// 提供建议值时仍由巡检器结合阻塞情况选择优先级。
unsigned int PG::scrub_requeue_priority(Scrub::scrub_prio_t with_priority, unsigned int suggested_priority) const
{
  return m_scrubber->scrub_requeue_priority(with_priority, suggested_priority);
}

// ==========================================================================================
// SCRUB


// 在 PG 锁下汇集池和集群限制，由巡检器裁决本轮是否启动。
Scrub::schedule_result_t PG::start_scrubbing(
    const Scrub::SchedEntry& candidate,
    Scrub::OSDRestrictions osd_restrictions)
{
  dout(10) << fmt::format(
		  "{}: scrubbing {}. {}+{} (env restrictions:{})", __func__,
		  candidate, (is_active() ? "<active>" : "<not-active>"),
		  (is_clean() ? "<clean>" : "<not-clean>"), osd_restrictions)
	   << dendl;
  // 保持角色、地图标志和巡检器状态在决策期间一致。
  ceph_assert(ceph_mutex_is_locked(_lock));
  ceph_assert(m_scrubber);

  Scrub::ScrubPGPreconds pg_cond{};
  // 任一层禁止普通巡检就撤销浅巡检许可。
  pg_cond.allow_shallow =
      !(get_osdmap()->test_flag(CEPH_OSDMAP_NOSCRUB) ||
	pool.info.has_flag(pg_pool_t::FLAG_NOSCRUB));
  // 深度巡检使用独立的禁用标志。
  pg_cond.allow_deep =
      !(get_osdmap()->test_flag(CEPH_OSDMAP_NODEEP_SCRUB) ||
	pool.info.has_flag(pg_pool_t::FLAG_NODEEP_SCRUB));
  // 自动修复同时要求配置开启和后端支持。
  pg_cond.can_autorepair =
      (cct->_conf->osd_scrub_auto_repair &&
       get_pgbackend()->auto_repair_supported());

  // 返回会话调度结果，成功启动不代表已经完成检查。
  return m_scrubber->start_scrub_session(
      candidate.level, osd_restrictions, pg_cond);
}

// 只为当前可调度的主 PG 刷新下一次巡检任务。
void PG::on_scrub_schedule_input_change()
{
  // 已排队或执行中的会话不在这里重复创建。
  if (is_active() && is_primary() && !is_scrub_queued_or_active()) {
    dout(10) << fmt::format("{}: active/primary", __func__) << dendl;
    ceph_assert(m_scrubber);
    m_scrubber->update_scrub_job();
  } else {
    dout(10) << fmt::format(
		    "{}: inactive, non-primary - or already scrubbing",
		    __func__)
	     << dendl;
  }
}

// 将指定深度和类型交给巡检器，本通知接口不传播返回值。
void PG::scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type)
{
  ceph_assert(m_scrubber);
  std::ignore = m_scrubber->scrub_requested(scrub_level, scrub_type);
}

// 撤销 OSD 记录的合并就绪状态。
void PG::clear_ready_to_merge() {
  osd->clear_ready_to_merge(this);
}

// 请求 OSD 代报临时服务集合，实际变化仍需等待地图。
void PG::queue_want_pg_temp(const vector<int> &wanted) {
  osd->queue_want_pg_temp(get_pgid().pgid, wanted);
}

// 从待报集合中移除该 PG 的临时映射请求。
void PG::clear_want_pg_temp() {
  osd->remove_want_pg_temp(get_pgid().pgid);
}

// 按迁移目标池及源 PG 标识报告迁移进度。
void PG::send_pg_migrated_pool() {
  osd->send_pg_migrated_pool(pool.info.migration_target, get_pgid().pgid);
}

// 角色变化后让等待对等协商的请求按新角色重新判定。
void PG::on_role_change() {
  requeue_ops(waiting_for_peered, OpWaitingList::PEERED);
  // PrimaryLogPG 在角色序号不为零时清除已有的访问命中集合。
  plpg_on_role_change();
}

// 新区间不能沿用上轮主分片分配的版本或在途恢复。
void PG::on_new_interval()
{
  // 清空投影版本，激活时再以对齐后的最新更新为基线。
  projected_last_update = eversion_t();
  // 撤销旧恢复计数及等待中的回填摘要。
  cancel_recovery();
  // 让巡检器放弃旧区间的会话状态。
  m_scrubber->on_new_interval();
}

// 从 OSD 超级块获取集群地图裁剪下界。
epoch_t PG::cluster_osdmap_trim_lower_bound() {
  return osd->get_superblock().cluster_osdmap_trim_lower_bound;
}

OstreamTemp PG::get_clog_info() {
  return osd->clog->info();
}

OstreamTemp PG::get_clog_debug() {
  return osd->clog->debug();
}

OstreamTemp PG::get_clog_error() {
  return osd->clog->error();
}

// 在恢复定时器到期时重新排入事件，保留事件原有版本。
void PG::schedule_event_after(
  PGPeeringEventRef event,
  float delay) {
  // 定时器与其他恢复请求共用锁，延迟参数按秒解释。
  std::lock_guard lock(osd->recovery_request_lock);
  osd->recovery_request_timer.add_event_after(
    delay,
    // 回调持有 PG 和事件，触发时仍要检查是否过期。
    new QueuePeeringEvt(
      this,
      std::move(event)));
}

// 按分片 PG 标识申请本机后台工作额度。
void PG::request_local_background_io_reservation(
  unsigned priority,
  PGPeeringEventURef on_grant,
  PGPeeringEventURef on_preempt) {
  // 将授权及抢占分别包装为可选回调，预约本身不启动恢复。
  osd->local_reserver.request_reservation(
    pg_id,
    on_grant ? new QueuePeeringEvt(
      this, std::move(on_grant)) : nullptr,
    priority,
    on_preempt ? new QueuePeeringEvt(
      this, std::move(on_preempt)) : nullptr);
}

// 调整已有本地预约的优先级，沿用原回调。
void PG::update_local_background_io_priority(
  unsigned priority) {
  osd->local_reserver.update_priority(
    pg_id,
    priority);
}

// 以同一个分片标识取消本地排队或已获额度。
void PG::cancel_local_background_io_reservation() {
  osd->local_reserver.cancel_reservation(
    pg_id);
}

// 向本机管理远端恢复请求的预约器登记授权和抢占事件。
void PG::request_remote_recovery_reservation(
  unsigned priority,
  PGPeeringEventURef on_grant,
  PGPeeringEventURef on_preempt) {
  // 未提供的事件对应空回调，提供的事件转交给预约器。
  osd->remote_reserver.request_reservation(
    pg_id,
    on_grant ? new QueuePeeringEvt(
      this, std::move(on_grant)) : nullptr,
    priority,
    on_preempt ? new QueuePeeringEvt(
      this, std::move(on_preempt)) : nullptr);
}

// 释放为远端恢复请求保留的名额。
void PG::cancel_remote_recovery_reservation() {
  osd->remote_reserver.cancel_reservation(
    pg_id);
}

// 将事件绑定到事务提交点，避免仅应用时就继续对等协商。
void PG::schedule_event_on_commit(
  ObjectStore::Transaction &t,
  PGPeeringEventRef on_commit)
{
  // 存储回调持有事件，提交后经过期检查重新排队，状态机稍后处理。
  t.register_on_commit(new QueuePeeringEvt(this, on_commit));
}

// 激活时接管待裁剪快照并重新确定主端版本起点。
void PG::on_activate(interval_set<snapid_t> snaps)
{
  // 旧巡检和降级对象回调必须已清空，不能带入新一轮激活。
  ceph_assert(!m_scrubber->are_callbacks_pending());
  ceph_assert(callbacks_for_degraded_object.empty());
  // 以本次激活提供的完整集合替换原队列。
  snap_trimq = snaps;
  // 解除 PG 范围的退避，让客户端重新尝试访问。
  release_pg_backoffs();
  // 下一笔操作从对齐后的最新更新版本继续编号。
  projected_last_update = info.last_update;
}

// 副本激活只通知巡检器进入相应角色。
void PG::on_replica_activate()
{
  m_scrubber->on_replica_activate();
}

// 退出活跃状态时停止等待回填预约并停下缓存代理。
void PG::on_active_exit()
{
  backfill_reserving = false;
  agent_stop();
}

// 进入清洁状态后唤醒可继续的工作，并交回提交后回调。
Context* PG::on_clean()
{
  // 只有已激活时才尝试推进快照裁剪。
  if (is_active()) {
    kick_snap_trim();
  }
  // 进入 Clean 就通知巡检器，提交后能否清理多余副本还要复查 CLEAN 位。
  m_scrubber->on_primary_active_clean();
  // 让等待主分片修复条件的操作重新检查当前状态。
  requeue_ops(waiting_for_clean_to_primary_repair,
              OpWaitingList::PRIMARY_REPAIR);
  // 状态机把返回的回调注册到本次事务提交点。
  return finish_recovery();
}

// 活跃 PG 按地图增量更新待裁剪和本地已清理的快照区间。
void PG::on_active_advmap(const OSDMapRef &osdmap)
{
  const auto& new_removed_snaps = osdmap->get_new_removed_snaps();
  // 仅消费本池本轮新增的删除范围。
  auto i = new_removed_snaps.find(get_pgid().pool());
  if (i != new_removed_snaps.end()) {
    bool bad = false;
    // 每个区间由起始编号和长度表示。
    for (auto j : i->second) {
      // 已有重叠时先计算交集，不能直接按互斥区间插入。
      if (snap_trimq.intersects(j.first, j.second)) {
	decltype(snap_trimq) added, overlap;
	added.insert(j.first, j.second);
	overlap.intersection_of(snap_trimq, added);
	derr << __func__ << " removed_snaps already contains "
	     << overlap << dendl;
	bad = true;
	// 取并集保留尚未排队的部分，避免重复编号。
	snap_trimq.union_of(added);
      } else {
	// 互不重叠的区间可以直接加入裁剪队列。
	snap_trimq.insert(j.first, j.second);
      }
    }
    dout(10) << __func__ << " new removed_snaps " << i->second
	     << ", snap_trimq now " << snap_trimq << dendl;
    // 开启缓存核验时将重复删除视为不满足约束。
    ceph_assert(!bad || !cct->_conf->osd_debug_verify_cached_snaps);
  }

  // 集群已经确认清理的快照无需再留在本地已清理记录中。
  const auto& new_purged_snaps = osdmap->get_new_purged_snaps();
  auto j = new_purged_snaps.find(get_pgid().pgid.pool());
  if (j != new_purged_snaps.end()) {
    bool bad = false;
    // 逐段扣除本池已获全局确认的范围。
    for (auto k : j->second) {
      // 主分片切换可能使本地记录不全，此时只扣除确实存在的交集。
      if (!recovery_state.get_info().purged_snaps.contains(k.first, k.second)) {
	interval_set<snapid_t> rm, overlap;
	rm.insert(k.first, k.second);
	overlap.intersection_of(recovery_state.get_info().purged_snaps, rm);
	derr << __func__ << " purged_snaps does not contain "
	     << rm << ", only " << overlap << dendl;
	// 通过状态机修改大字段，使变动进入后续元数据写入。
	recovery_state.adjust_purged_snaps(
	  [&overlap](auto &purged_snaps) {
	    purged_snaps.subtract(overlap);
	  });
	// This can currently happen in the normal (if unlikely) course of
	// events.  Because adding snaps to purged_snaps does not increase
	// the pg version or add a pg log entry, we don't reliably propagate
	// purged_snaps additions to other OSDs.
	// One example:
	//  - purge S
	//  - primary and replicas update purged_snaps
	//  - no object updates
	//  - pg mapping changes, new primary on different node
	//  - new primary pg version == eversion_t(), so info is not
	//    propagated.
	//bad = true;
      } else {
	// 本地包含完整区间时直接按起点和长度删除。
	recovery_state.adjust_purged_snaps(
	  [&k](auto &purged_snaps) {
	    purged_snaps.erase(k.first, k.second);
	  });
      }
    }
    dout(10) << __func__ << " new purged_snaps " << j->second
	     << ", now " << recovery_state.get_info().purged_snaps << dendl;
    ceph_assert(!bad || !cct->_conf->osd_debug_verify_cached_snaps);
  }
}

// 将需要再次清理的快照登记到普通队列及重复裁剪集合。
void PG::queue_snap_retrim(snapid_t snap)
{
  // 非主端或尚未激活时忽略本次重复裁剪请求。
  if (!is_active() ||
      !is_primary()) {
    dout(10) << __func__ << " snap " << snap << " - not active and primary"
	     << dendl;
    return;
  }
  // 已在队列中的编号不重复登记或触发。
  if (!snap_trimq.contains(snap)) {
    snap_trimq.insert(snap);
    snap_trimq_repeat.insert(snap);
    dout(20) << __func__ << " snap " << snap
	     << ", trimq now " << snap_trimq
	     << ", repeat " << snap_trimq_repeat << dendl;
    // 新增工作后唤醒裁剪流程。
    kick_snap_trim();
  } else {
    dout(20) << __func__ << " snap " << snap
	     << " already in trimq " << snap_trimq << dendl;
  }
}

// 地图激活后重新判断曾受地图策略限制的后台任务。
void PG::on_active_actmap()
{
  if (cct->_conf->osd_check_for_log_corruption)
    check_log_for_corruption(osd->store);


  // 活跃时才推动本地快照裁剪。
  if (recovery_state.is_active()) {
    dout(10) << "Active: kicking snap trim" << dendl;
    kick_snap_trim();
  }

  // 已协商且未清洁时仍受禁止回填标志约束，降级只可越过禁止再平衡标志。
  if (recovery_state.is_peered() &&
      !recovery_state.is_clean() &&
      !recovery_state.get_osdmap()->test_flag(CEPH_OSDMAP_NOBACKFILL) &&
      (!recovery_state.get_osdmap()->test_flag(CEPH_OSDMAP_NOREBALANCE) ||
       recovery_state.is_degraded())) {
    queue_recovery();
  }
}

// 获得回填额度后结束预约等待并交给恢复队列调度。
void PG::on_backfill_reserved()
{
  backfill_reserving = false;
  queue_recovery();
}

// 暂停回填时撤销本批等待，迟到的摘要仍可更新缓存。
void PG::on_backfill_suspended()
{
  // Scan replies asked before suspending this backfill should be ignored.
  // See PrimaryLogPG::do_scan -  case MOSDPGScan::OP_SCAN_DIGEST.
  // `waiting_on_backfill` will be re-refilled after the suspended backfill
  // is resumed/restarted.
  // 多个对端共用一次扫描占用，等待集合为空时收到摘要不会再次归还占用。
  if (!waiting_on_backfill.empty()) {
    waiting_on_backfill.clear();
    // 最大对象标识代表这批扫描，恢复调度可继续检查其他工作。
    finish_recovery_op(hobject_t::get_max());
  }
}

// 获得恢复额度后才把实际工作交给调度器。
void PG::on_recovery_reserved()
{
  queue_recovery();
}

// 源端获准迁移时撤销空间不足及等待标记，再调度数据搬运。
void PG::on_pool_migration_source_reserved()
{
  state_set(PG_STATE_MIGRATING);
  state_clear(PG_STATE_MIGRATION_TOOFULL);
  state_clear(PG_STATE_MIGRATION_WAIT);
  queue_recovery();
}

// 暂停只清除正在迁移的状态位。
void PG::on_pool_migration_source_suspended()
{
  state_clear(PG_STATE_MIGRATING);
}

// 通知 OSD 指定来源尚不能并入目标 PG。
void PG::set_not_ready_to_merge_target(pg_t pgid, pg_t src)
{
  osd->set_not_ready_to_merge_target(pgid, src);
}

// 撤销来源 PG 自身的合并就绪记录。
void PG::set_not_ready_to_merge_source(pg_t pgid)
{
  osd->set_not_ready_to_merge_source(pgid);
}

// 目标端同时报告最新更新、最近启动和最近清洁的地图版本。
void PG::set_ready_to_merge_target(eversion_t lu, epoch_t les, epoch_t lec)
{
  osd->set_ready_to_merge_target(this, lu, les, lec);
}

// 来源端按最新更新版本登记合并就绪。
void PG::set_ready_to_merge_source(eversion_t lu)
{
  osd->set_ready_to_merge_source(this, lu);
}

// 将 PG 创建通知交给 OSD 汇总发送。
void PG::send_pg_created(pg_t pgid)
{
  osd->send_pg_created(pgid);
}

// 读取 OSD 单调时间基准，供租约期限计算。
ceph::signedspan PG::get_mnow() const
{
  return osd->get_mnow();
}

// 按对端 OSD 获取共享的心跳时间样本。
HeartbeatStampsRef PG::get_hb_stamps(int peer)
{
  return osd->get_hb_stamps(peer);
}

// 延时续租只捕获服务、分片标识和上次重置版本。
void PG::schedule_renew_lease(epoch_t lpr, ceph::timespan delay)
{
  auto spgid = info.pgid;
  auto o = osd;
  // 使用单调定时器，避免墙上时钟调整改变等待时长。
  osd->mono_timer.add_event(
    delay,
    [o, lpr, spgid]() {
      // 到期交由 OSD 排队，保留原轮次以识别过期任务。
      o->queue_renew_lease(lpr, spgid);
    });
}

// 将可读性复查与触发时的对等重置版本一起交给 OSD。
void PG::queue_check_readable(epoch_t lpr, ceph::timespan delay)
{
  osd->queue_check_readable(info.pgid, lpr, delay);
}

// 以当前集合和本地信息为依据，要求日志重建包含删除操作的缺失集合。
void PG::rebuild_missing_set_with_deletes(PGLog &pglog)
{
  // PGLog 会保留日志外的缺失项，并从日志头回查完整版本之后每个对象的最新有效记录。
  pglog.rebuild_missing_set_with_deletes(
    osd->store,
    ch,
    // 只回查 last_complete 之后且未越过 last_backfill 的对象，日志外的缺失项另行保留。
    recovery_state.get_info());
}

// Compute pending backfill data
// 已占用的本地字节抵扣回填目标，超出部分不能产生负预约。
static int64_t pending_backfill(CephContext *cct, int64_t bf_bytes, int64_t local_bytes)
{
  lgeneric_dout(cct, 20) << __func__ << " Adjust local usage "
			 << (local_bytes >> 10) << "KiB"
			 << " primary usage " << (bf_bytes >> 10)
			 << "KiB" << dendl;

  return std::max((int64_t)0, bf_bytes - local_bytes);
}


// We can zero the value of primary num_bytes as just an atomic.
// However, setting above zero reserves space for backfill and requires
// the OSDService::stat_lock which protects all OSD usage
// 在 OSD 容量检查与预约登记之间维持同一统计锁。
bool PG::try_reserve_recovery_space(
  int64_t primary_bytes, int64_t local_bytes, int64_t num_objects,
  bool pool_migration) {
  // Use tentative_bacfill_full() to make sure enough
  // space is available to handle target bytes from primary.

  // TODO: If we passed num_objects from primary we could account for
  // an estimate of the metadata overhead.

  // TODO: If we had compressed_allocated and compressed_original from primary
  // we could compute compression ratio and adjust accordingly.

  // XXX: There is no way to get omap overhead and this would only apply
  // to whatever possibly different partition that is storing the database.

  // update_osd_stat() from heartbeat will do this on a new
  // statfs using ps->primary_bytes.
  uint64_t pending_adjustment = 0;
  // 未提供目标字节数时没有可估算的新增空间。
  if (primary_bytes) {
    // 迁移写入叠加在当前分片已有内容之上。
    if (pool_migration) {
      // what the source will copy in, on top of the shard's current size;
      // see update_pool_migration_local_bytes()
      // 按目标现有对象数估算本地基线，再加上迁入数据的分片开销。
      local_bytes = shard_num_bytes(info.stats.stats.sum.num_bytes,
				    info.stats.stats.sum.num_objects);
      primary_bytes = local_bytes + shard_num_bytes(primary_bytes, num_objects);
    } else {
      // backfill: the primary's size and this shard's current size, both
      // rounded up for this shard's number of objects
      // 普通回填缺少对象数时用本地对象数估算对齐开销。
      if (!num_objects) {
	num_objects = info.stats.stats.sum.num_objects;
      }
      // 将主端目标和本地已有数据换算为同口径的分片字节。
      primary_bytes = shard_num_bytes(primary_bytes, num_objects);
      local_bytes = shard_num_bytes(local_bytes, num_objects);
    }
    // 只把尚待写入的正差额计入本次容量检查。
    pending_adjustment = pending_backfill(
      cct,
      primary_bytes,
      local_bytes);
    dout(10) << __func__ << " primary_bytes " << (primary_bytes >> 10)
	     << "KiB"
	     << " local " << (local_bytes >> 10) << "KiB"
	     << " pending_adjustments " << (pending_adjustment >> 10) << "KiB"
	     << dendl;
  }

  // This lock protects not only the stats OSDService but also setting the
  // pg primary_bytes.  That's why we don't immediately unlock
  // 与 OSD 更新空间统计互斥，避免并发预约同时使用同一份空闲量。
  std::lock_guard l{osd->stat_lock};
  osd_stat_t cur_stat = osd->osd_stat;
  if (cct->_conf->osd_debug_reject_backfill_probability > 0 &&
      (rand()%1000 < (cct->_conf->osd_debug_reject_backfill_probability*1000.0))) {
    dout(10) << "backfill reservation rejected: failure injection"
	     << dendl;
    return false;
  // 计入新增占用后将触及回填限制时拒绝预约。
  } else if (!cct->_conf->osd_debug_skip_full_check_in_backfill_reservation &&
      osd->tentative_backfill_full(this, pending_adjustment, cur_stat)) {
    dout(10) << "backfill reservation rejected: backfill full"
	     << dendl;
    return false;
  } else {
    // Don't reserve space if skipped reservation check, this is used
    // to test the other backfill full check AND in case a corruption
    // of num_bytes requires ignoring that value and trying the
    // backfill anyway.
    // 只有目标可估算且启用空间检查时才保留后续统计所需的基线。
    if (primary_bytes &&
	!cct->_conf->osd_debug_skip_full_check_in_backfill_reservation) {
      // 标记预约类型，迁移目标的主分片也要扣减可用空间。
      pool_migration_reserved.store(pool_migration);
      primary_num_bytes.store(primary_bytes);
      local_num_bytes.store(local_bytes);
    } else {
      // 无需持续扣减时清除可能遗留的旧预约。
      unreserve_recovery_space();
    }
    return true;
  }
}

// 清零目标、本地估值和迁移标志，后续统计不再扣减。
void PG::unreserve_recovery_space() {
  primary_num_bytes.store(0);
  local_num_bytes.store(0);
  pool_migration_reserved.store(false);
}

// For an erasure coded pool overestimate by a full stripe per object
// because we don't know how each object rounded to the nearest stripe
// 估算单分片占用，输入为逻辑字节及对象个数。
int64_t PG::shard_num_bytes(int64_t num_bytes, int64_t num_objects)
{
  // 复制池每份副本承载完整逻辑数据。
  if (!pool.info.is_erasure()) {
    return num_bytes;
  }
  // 纠删码按数据块数平分，再为每个对象预留一个条带块的余量。
  return num_bytes / (int)get_pgbackend()->get_ec_data_chunk_count() +
    get_pgbackend()->get_ec_stripe_chunk_size() * num_objects;
}

// Migrated objects arrive as writes, which update the PG stats but not
// local_num_bytes: follow the stats, so the reservation shrinks as the data
// lands.
// 迁移经普通写入推进，按当前统计重算已落到目标分片的估值。
void PG::update_pool_migration_local_bytes()
{
  // 持 PG 锁读取同一时点的字节数与对象数。
  ceph_assert(ceph_mutex_is_locked_by_me(_lock));
  // 已解除预约或普通回填路径均无需重算迁移进度。
  if (!pool_migration_reserved.load() || primary_num_bytes.load() == 0) {
    return;
  }
  local_num_bytes.store(shard_num_bytes(info.stats.stats.sum.num_bytes,
					info.stats.stats.sum.num_objects));
}

// 清除早于已应用裁剪边界的回滚对象。
bool PG::_scan_rollback_obs(const vector<ghobject_t> &rollback_obs)
{
  ObjectStore::Transaction t;
  // 使用已应用的位置，避免按尚未生效的裁剪计划提前删除。
  eversion_t trimmed_to = recovery_state.get_last_rollback_info_trimmed_to_applied();
  for (vector<ghobject_t>::const_iterator i = rollback_obs.begin();
       i != rollback_obs.end();
       ++i) {
    // 严格小于边界才删除，边界代次本身仍保留。
    if (i->generation < trimmed_to.version) {
      dout(10) << __func__ << "osd." << osd->whoami
	       << " pg " << info.pgid
	       << " found obsolete rollback obj "
	       << *i << " generation < trimmed_to "
	       << trimmed_to
	       << "...repaired" << dendl;
      t.remove(coll, *i);
    }
  }
  // 空批次不发事务，返回真仅说明清理已排队。
  if (!t.empty()) {
    derr << __func__ << ": queueing trans to clean up obsolete rollback objs"
	 << dendl;
    osd->store->queue_transaction(ch, std::move(t), NULL);
    return true; // a transaction was queued
  }
  return false;
}


// 巡检任务出队后先检查 PG 仍活跃，再传入排队时的地图版本。
void PG::forward_scrub_event(ScrubAPI fn, epoch_t epoch_queued, std::string_view desc)
{
  dout(20) << __func__ << ": " << desc << " queued at: " << epoch_queued << dendl;
  ceph_assert(m_scrubber);
  // 不活跃时不向巡检会话派发旧任务。
  if (is_active()) {
    ((*m_scrubber).*fn)(epoch_queued);
  } else {
    // pg might be in the process of being deleted
    dout(5) << __func__ << " refusing to forward. " << (is_clean() ? "(clean) " : "(not clean) ") <<
	      (is_active() ? "(active) " : "(not active) ") <<  dendl;
  }
}

// 带活动令牌的任务还要保留会话身份供巡检器复核。
void PG::forward_scrub_event(ScrubSafeAPI fn,
			     epoch_t epoch_queued,
			     Scrub::act_token_t act_token,
			     std::string_view desc)
{
  dout(20) << __func__ << ": " << desc << " queued: " << epoch_queued
	   << " token: " << act_token << dendl;
  ceph_assert(m_scrubber);
  // 活跃检查通过后把原版本和令牌一起转交，供巡检器识别会话。
  if (is_active()) {
    ((*m_scrubber).*fn)(epoch_queued, act_token);
  } else {
    // pg might be in the process of being deleted
    dout(5) << __func__ << " refusing to forward. "
	    << (is_clean() ? "(clean) " : "(not clean) ")
	    << (is_active() ? "(active) " : "(not active) ") << dendl;
  }
}

// 网络请求携带副本巡检参数，由巡检器接管请求引用。
void PG::replica_scrub(OpRequestRef op, ThreadPool::TPHandle& handle)
{
  dout(10) << __func__ << " (op)" << dendl;
  ceph_assert(m_scrubber);
  m_scrubber->replica_scrub_op(op);
}

// 排队后的副本启动通知沿用调度时的版本与活动令牌。
void PG::replica_scrub(epoch_t epoch_queued,
		       Scrub::act_token_t act_token,
		       [[maybe_unused]] ThreadPool::TPHandle& handle)
{
  dout(10) << __func__ << " queued at: " << epoch_queued
	   << (is_primary() ? " (primary)" : " (replica)") << dendl;
  forward_scrub_event(&ScrubPgIF::send_start_replica, epoch_queued, act_token,
		      "StartReplica/nw");
}

// 以实际等待请求判断巡检是否正在阻塞业务。
bool PG::ops_blocked_by_scrub() const
{
  return !waiting_for_scrub.empty();
}

// 有请求被阻塞时提高巡检调度优先级以尽早释放等待者。
Scrub::scrub_prio_t PG::is_scrub_blocking_ops() const
{
  return waiting_for_scrub.empty() ? Scrub::scrub_prio_t::low_priority
				   : Scrub::scrub_prio_t::high_priority;
}

// 发送和请求版本都必须不早于最近一次对等重置。
bool PG::old_peering_msg(epoch_t reply_epoch, epoch_t query_epoch)
{
  // 任一版本早于重置点就丢弃，恰好等于重置点仍有效。
  if (auto last_reset = get_last_peering_reset();
      last_reset > reply_epoch || last_reset > query_epoch) {
    dout(10) << "old_peering_msg reply_epoch " << reply_epoch << " query_epoch "
	     << query_epoch << " last_peering_reset " << last_reset << dendl;
    return true;
  }
  return false;
}

// 让应用和提交回调共享一个完成条件，最后一份引用释放时结算。
struct FlushState {
  // 跨存储回调保活 PG，地图切换仍可改变其状态。
  PGRef pg;
  // 保存登记时的地图版本，供最终回调检查轮次。
  epoch_t epoch;
  // 在事务尚未交给存储层前固定对象与版本。
  FlushState(PG *pg, epoch_t epoch) : pg(pg), epoch(epoch) {}
  // 两条回调路径都释放持有后才尝试减少冲刷计数。
  ~FlushState() {
    // 与区间切换串行，避免检查刚通过就重置了计数。
    std::scoped_lock l{*pg};
    // 已删除或此后发生过对等重置时，旧事务不能结算新轮次。
    if (!pg->pg_has_reset_since(epoch)) {
      // 状态机在最后一个待冲刷事务完成时通知派生类唤醒请求。
      pg->recovery_state.complete_flush();
    }
  }
};
// 两个独立的上下文通过共享所有权汇合。
typedef std::shared_ptr<FlushState> FlushStateRef;

// GetLog 等阶段登记事务后可继续推进状态机，需等待冲刷的请求留在 waiting_for_flush。
void PG::start_flush_on_transaction(ObjectStore::Transaction &t)
{
  // flush in progress ops
  // 记录注册时的地图进度，后续普通地图推进不会自动使它失效。
  FlushStateRef flush_trigger (std::make_shared<FlushState>(
                               this, get_osdmap_epoch()));
  // 应用完成只释放其中一份引用。
  t.register_on_applied(new ContainerContext<FlushStateRef>(flush_trigger));
  // 提交回调也持一份，两个回调无论谁先结束都不能单独结算。
  t.register_on_commit(new ContainerContext<FlushStateRef>(flush_trigger));
}

// 尝试立即完成集合提交屏障，否则安排区间冲刷事件。
bool PG::try_flush_or_schedule_async()
{
  // 预先绑定当前版本，异步返回时仍走对等事件过期检查。
  Context *c = new QueuePeeringEvt(
    this, get_osdmap_epoch(), PeeringState::IntervalFlush());
  // BlueStore 队尾未到 KV_DONE 时接管回调，状态机暂存外发恢复消息。
  if (!ch->flush_commit(c)) {
    // 本轮 IntervalFlush 解除暂存，若先发生重置则丢弃旧消息。
    return false;
  } else {
    // 集合空闲或先前事务已满足屏障时，存储层未接管回调，由这里释放。
    delete c;
    return true;
  }
}

ostream& operator<<(ostream& out, const PG& pg)
{
  out << pg.recovery_state;

  // listing all scrub-related flags
  if (pg.is_scrubbing()) {
    out << *pg.m_scrubber;
  }

  if (pg.recovery_ops_active)
    out << " rops=" << pg.recovery_ops_active;

  //out << " (" << pg.pg_log.get_tail() << "," << pg.pg_log.get_head() << "]";
  if (pg.recovery_state.have_missing()) {
    out << " m=" << pg.recovery_state.get_num_missing();
    if (pg.is_primary()) {
      uint64_t unfound = pg.recovery_state.get_num_unfound();
      if (unfound)
	out << " u=" << unfound;
    }
  }
  if (!pg.is_clean()) {
    out << " mbc=" << pg.recovery_state.get_missing_by_count();
  }
  if (!pg.snap_trimq.empty()) {
    out << " trimq=";
    // only show a count if the set is large
    if (pg.snap_trimq.num_intervals() > 16) {
      out << pg.snap_trimq.size();
      if (!pg.snap_trimq_repeat.empty()) {
	out << "(" << pg.snap_trimq_repeat.size() << ")";
      }
    } else {
      out << pg.snap_trimq;
      if (!pg.snap_trimq_repeat.empty()) {
	out << "(" << pg.snap_trimq_repeat << ")";
      }
    }
  }
  if (!pg.recovery_state.get_info().purged_snaps.empty()) {
    out << " ps="; // snap trim queue / purged snaps
    if (pg.recovery_state.get_info().purged_snaps.num_intervals() > 16) {
      out << pg.recovery_state.get_info().purged_snaps.size();
    } else {
      out << pg.recovery_state.get_info().purged_snaps;
    }
  }

  out << "]";
  return out;
}

// 根据连接状态、主节点连续性和客户端重发能力判断是否丢弃请求。
bool PG::can_discard_op(OpRequestRef& op)
{
  auto m = op->get_req<MOSDOp>();
  // 只有启用断连丢弃且该请求符合 OSD 的可丢弃条件时才跳过。
  if (cct->_conf->osd_discard_disconnected_ops && OSD::op_is_discardable(m)) {
    dout(20) << " discard " << *m << dendl;
    return true;
  }

  // 请求早于当前主节点连续任职的起点，可能已由旧主处理。
  if (m->get_map_epoch() < info.history.same_primary_since) {
    dout(7) << " changed after " << m->get_map_epoch()
	    << ", dropping " << *m << dendl;
    return true;
  }

  // 直接读落在非主分片时还要求请求没有跨越成员区间。
  if ((m->get_flags() & CEPH_OSD_FLAGS_DIRECT_READ) &&
      !is_primary() &&
      m->get_map_epoch() < info.history.same_interval_since) {
    // Note: the Objecter will resend on interval change without the primary
    // changing if it actually sent to a replica.  If the primary hasn't
    // changed since the send epoch, we got it, and we're primary, it won't
    // have resent even if the interval did change as it sent it to the primary
    // (us).
    return true;
  }


  // 支持拆分重发的客户端可以按池和 PG 两层边界判断。
  if (m->get_connection()->has_feature(CEPH_FEATURE_RESEND_ON_SPLIT)) {
    // >= luminous client
    // 以协商特性选择客户端理解的强制重发版本。
    if (m->get_connection()->has_feature(CEPH_FEATURE_SERVER_NAUTILUS)) {
      // >= nautilus client
      // 新协议请求早于本池最近强制重发点时等待客户端重发。
      if (m->get_map_epoch() < pool.info.get_last_force_op_resend()) {
	dout(7) << __func__ << " sent before last_force_op_resend "
		<< pool.info.last_force_op_resend
		<< ", dropping" << *m << dendl;
	return true;
      }
    } else {
      // == < nautilus client (luminous or mimic)
      // 旧协议使用专门保留的兼容重发边界。
      if (m->get_map_epoch() < pool.info.get_last_force_op_resend_prenautilus()) {
	dout(7) << __func__ << " sent before last_force_op_resend_prenautilus "
		<< pool.info.last_force_op_resend_prenautilus
		<< ", dropping" << *m << dendl;
	return true;
      }
    }
    // 即使通过池级检查，拆分前的请求也可能应改投子 PG。
    if (m->get_map_epoch() < info.history.last_epoch_split) {
      dout(7) << __func__ << " pg split in "
	      << info.history.last_epoch_split << ", dropping" << dendl;
      return true;
    }
  // 只支持池级重发的连接使用更早的兼容边界。
  } else if (m->get_connection()->has_feature(CEPH_FEATURE_OSD_POOLRESEND)) {
    // < luminous client
    if (m->get_map_epoch() < pool.info.get_last_force_op_resend_preluminous()) {
      dout(7) << __func__ << " sent before last_force_op_resend_preluminous "
	      << pool.info.last_force_op_resend_preluminous
	      << ", dropping" << *m << dendl;
      return true;
    }
  }

  // 通过此处的丢弃检查仍需继续做角色和可用性判断。
  return false;
}

// 复制类消息同时受发送方上下线历史与本 PG 对等重置约束。
template<typename T, int MSGTYPE>
bool PG::can_discard_replica_op(OpRequestRef& op)
{
  auto m = op->get_req<T>();
  // 确保分派表所选消息类型与模板解析方式一致。
  ceph_assert(m->get_type() == MSGTYPE);

  int from = m->get_source().num();

  // if a repop is replied after a replica goes down in a new osdmap, and
  // before the pg advances to this new osdmap, the repop replies before this
  // repop can be discarded by that replica OSD, because the primary resets the
  // connection to it when handling the new osdmap marking it down, and also
  // resets the messenger sesssion when the replica reconnects. to avoid the
  // out-of-order replies, the messages from that replica should be discarded.
  // PG 可能尚未推进到 OSD 即将采用的地图，提前检查发送方状态。
  OSDMapRef next_map = osd->get_next_osdmap();
  // 即将下线的发送方可能已有回复丢失，不能接受后续乱序结果。
  if (next_map->is_down(from)) {
    dout(20) << " " << __func__ << " dead for nextmap is down " << from << dendl;
    return true;
  }
  /* Mostly, this overlaps with the old_peering_msg
   * condition.  An important exception is pushes
   * sent by replicas not in the acting set, since
   * if such a replica goes down it does not cause
   * a new interval. */
  // 即使对端已重新上线，也拒收其最近下线版本及以前的消息。
  if (next_map->get_down_at(from) >= m->map_epoch) {
    dout(20) << " " << __func__ << " dead for 'get_down_at' " << from << dendl;
    return true;
  }

  // same pg?
  //  if pg changes _at all_, we reset and repeer!
  // 这类消息只有一个地图版本，用它同时检查请求和回复边界。
  if (old_peering_msg(m->map_epoch, m->map_epoch)) {
    dout(10) << "can_discard_replica_op pg changed " << info.history
	     << " after " << m->map_epoch
	     << ", dropping" << dendl;
    return true;
  }
  return false;
}

// 扫描摘要需对应当前轮次发起的查询，单看回包版本不够。
bool PG::can_discard_scan(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGScan>();
  ceph_assert(m->get_type() == MSG_OSD_PG_SCAN);

  // 旧查询即使得到新版本回复也不可推进扫描游标。
  if (old_peering_msg(m->map_epoch, m->query_epoch)) {
    dout(10) << " got old scan, ignoring" << dendl;
    return true;
  }
  return false;
}

// 回填进度消息也要验证最初查询所属的区间。
bool PG::can_discard_backfill(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGBackfill>();
  ceph_assert(m->get_type() == MSG_OSD_PG_BACKFILL);

  // 任何一端跨过重置点都可能指向已经作废的回填范围。
  if (old_peering_msg(m->map_epoch, m->query_epoch)) {
    dout(10) << " got old backfill, ignoring" << dendl;
    return true;
  }

  return false;

}

// 按消息携带的版本信息选择丢弃规则，未知类型默认丢弃。
bool PG::can_discard_request(OpRequestRef& op)
{
  switch (op->get_req()->get_type()) {
  // 客户端对象请求按协商出的重发能力检查。
  case CEPH_MSG_OSD_OP:
    return can_discard_op(op);
  // 退避确认须交给会话处理，可能仍有待删除记录。
  case CEPH_MSG_OSD_BACKOFF:
    return false; // never discard
  // 复制写和恢复数据传输都要排除旧连接与旧轮次的消息。
  case MSG_OSD_REPOP:
    return can_discard_replica_op<MOSDRepOp, MSG_OSD_REPOP>(op);
  case MSG_OSD_PG_PUSH:
    return can_discard_replica_op<MOSDPGPush, MSG_OSD_PG_PUSH>(op);
  case MSG_OSD_PG_PULL:
    return can_discard_replica_op<MOSDPGPull, MSG_OSD_PG_PULL>(op);
  case MSG_OSD_PG_PUSH_REPLY:
    return can_discard_replica_op<MOSDPGPushReply, MSG_OSD_PG_PUSH_REPLY>(op);
  case MSG_OSD_REPOPREPLY:
    return can_discard_replica_op<MOSDRepOpReply, MSG_OSD_REPOPREPLY>(op);
  // 删除恢复的请求和确认也可能跨越对端重启。
  case MSG_OSD_PG_RECOVERY_DELETE:
    return can_discard_replica_op<MOSDPGRecoveryDelete, MSG_OSD_PG_RECOVERY_DELETE>(op);

  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    return can_discard_replica_op<MOSDPGRecoveryDeleteReply, MSG_OSD_PG_RECOVERY_DELETE_REPLY>(op);

  // 纠删码子读写及回复共用发送方存活检查。
  case MSG_OSD_EC_WRITE:
    return can_discard_replica_op<MOSDECSubOpWrite, MSG_OSD_EC_WRITE>(op);
  case MSG_OSD_EC_WRITE_REPLY:
    return can_discard_replica_op<MOSDECSubOpWriteReply, MSG_OSD_EC_WRITE_REPLY>(op);
  case MSG_OSD_EC_READ:
    return can_discard_replica_op<MOSDECSubOpRead, MSG_OSD_EC_READ>(op);
  case MSG_OSD_EC_READ_REPLY:
    return can_discard_replica_op<MOSDECSubOpReadReply, MSG_OSD_EC_READ_REPLY>(op);
  // 巡检预约和摘要同样来自具体副本。
  case MSG_OSD_REP_SCRUB:
    return can_discard_replica_op<MOSDRepScrub, MSG_OSD_REP_SCRUB>(op);
  case MSG_OSD_SCRUB_RESERVE:
    return can_discard_replica_op<MOSDScrubReserve, MSG_OSD_SCRUB_RESERVE>(op);
  case MSG_OSD_REP_SCRUBMAP:
    return can_discard_replica_op<MOSDRepScrubMap, MSG_OSD_REP_SCRUBMAP>(op);
  // 日志与缺失集合更新及其确认不能跨旧轮次复用。
  case MSG_OSD_PG_UPDATE_LOG_MISSING:
    return can_discard_replica_op<
      MOSDPGUpdateLogMissing, MSG_OSD_PG_UPDATE_LOG_MISSING>(op);
  case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
    return can_discard_replica_op<
      MOSDPGUpdateLogMissingReply, MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY>(op);
  case MSG_OSD_PG_PCT:
    return can_discard_replica_op<
      MOSDPGPCT, MSG_OSD_PG_PCT>(op);

  // 扫描和回填消息有独立查询版本，走双版本路径。
  case MSG_OSD_PG_SCAN:
    return can_discard_scan(op);
  case MSG_OSD_PG_BACKFILL:
    return can_discard_backfill(op);
  // 回填删除按单版本副本消息处理。
  case MSG_OSD_PG_BACKFILL_REMOVE:
    return can_discard_replica_op<MOSDPGBackfillRemove,
				  MSG_OSD_PG_BACKFILL_REMOVE>(op);
  }
  return true;
}

// OSD 推进本 PG 的地图后在锁内分发事件，沿用推进地图时的事务。
void PG::do_peering_event(PGPeeringEventRef evt, PeeringCtx &rctx)
{
  dout(10) << __func__ << ": " << evt->get_desc() << dendl;
  // 必须先具备事件发送时所需的地图，未来版本不能靠过期过滤处理。
  ceph_assert(have_same_or_newer_map(evt->get_epoch_sent()));
  // 入队后仍可能发生对等重置，执行前再次检查两个版本。
  if (old_peering_evt(evt)) {
    dout(10) << "discard old " << evt->get_desc() << dendl;
  } else {
    // 嵌套分发时记住外层是否仍在处理事件。
    bool saved_dispatching = recovery_state.is_dispatching_peering_event();
    // 分发期间统计发布产生的新脏项也应复用当前事务。
    recovery_state.set_dispatching_peering_event(true);
    // GetLog 只接收所选来源的回包，随后由 GotLog 调用 proc_master_log 合并日志。
    // PGLog 按合并结果调整本地缺失项，对端报告另存于 peer_missing，优化 EC 重选前会撤下该报告。
    recovery_state.handle_event(evt, &rctx);
    // 恢复外层标志，让后续统计发布能判断是否仍可复用事件事务。
    recovery_state.set_dispatching_peering_event(saved_dispatching);
  }
  // write_if_dirty regardless of path above to ensure we capture any work
  // done by OSD::advance_pg().
  // 即使事件过期也收集地图推进留下的脏项，PG 未被删除时由 OSD 分派上下文。
  write_if_dirty(rctx.transaction);
}

// 在交给 OSD 队列之前先剔除已知过期的事件。
void PG::queue_peering_event(PGPeeringEventRef evt)
{
  if (old_peering_evt(evt))
    return;
  // 按分片 PG 标识调度，排队成功并不保证执行时仍有效。
  osd->osd->enqueue_peering_evt(info.pgid, evt);
}

// 用空事件推动调度，同时保留消息和查询两个独立的版本边界。
void PG::queue_null(epoch_t msg_epoch,
		    epoch_t query_epoch)
{
  dout(10) << "null" << dendl;
  queue_peering_event(
    PGPeeringEventRef(std::make_shared<PGPeeringEvent>(msg_epoch, query_epoch,
					 NullEvt())));
}

// 恢复无法推进时尝试向尚有可能提供对象的对端查询。
void PG::find_unfound(epoch_t queued, PeeringCtx &rctx)
{
  /*
    * if we couldn't start any recovery ops and things are still
    * unfound, see if we can discover more missing object locations.
    * It may be that our initial locations were bad and we errored
    * out while trying to pull.
    */
  // 已有查询在途的分片会被跳过，返回假只表示本轮没有新增查询。
  if (!recovery_state.discover_all_missing(rctx)) {
    string action;
    // 回填受阻时按原排队版本生成回填专用的未找到事件。
    if (state_test(PG_STATE_BACKFILLING)) {
      auto evt = PGPeeringEventRef(
	new PGPeeringEvent(
	  queued,
	  queued,
	  PeeringState::UnfoundBackfill()));
      // 经普通事件入口排队，若已跨重置点则不会影响新轮次。
      queue_peering_event(evt);
      action = "in backfill";
    // 普通恢复受阻时改用恢复状态能够消费的事件。
    } else if (state_test(PG_STATE_RECOVERING)) {
      auto evt = PGPeeringEventRef(
	new PGPeeringEvent(
	  queued,
	  queued,
	  PeeringState::UnfoundRecovery()));
      // 同样保留最初调度版本，避免把旧失败归到新历史。
      queue_peering_event(evt);
      action = "in recovery";
    // 已退出两种状态时不额外生成失败事件。
    } else {
      action = "already out of recovery/backfill";
    }
    dout(10) << __func__ << ": no luck, giving up on this pg for now (" << action << ")" << dendl;
  } else {
    dout(10) << __func__ << ": no luck, giving up on this pg for now (queue_recovery)" << dendl;
    // FULLLOG 查询已写入上下文，先申请恢复调度，返回 OSD 后才分派查询。
    queue_recovery();
  }
}

// 把调度槽和状态机推进到同一张新地图。
void PG::handle_advance_map(
  OSDMapRef osdmap, OSDMapRef lastmap,
  vector<int>& newup, int up_primary,
  vector<int>& newacting, int acting_primary,
  PeeringCtx &rctx)
{
  dout(10) << __func__ << ": " << osdmap->get_epoch() << dendl;
  // 先向所属调度分片登记本 PG 的地图进度。
  osd_shard->update_pg_epoch(pg_slot, osdmap->get_epoch());
  // 同时传入前后地图及两组主节点和成员，区间是否变化由状态机判断。
  recovery_state.advance_map(
    osdmap,
    lastmap,
    newup,
    up_primary,
    newacting,
    acting_primary,
    rctx);
}

// 一批地图推进结束后统一激活地图并检查先前阻塞的请求。
void PG::handle_activate_map(PeeringCtx &rctx, epoch_t range_starts_at)
{
  dout(10) << fmt::format("{}: epoch range: {}..{}", __func__, range_starts_at,
                          get_osdmap()->get_epoch())
           << dendl;
  // 先让状态机处理新地图，重排请求才能观察更新后的状态。
  recovery_state.activate_map(rctx);
  // 逐来源释放最低版本要求已满足的地图等待者。
  requeue_map_waiters();

  // If pool.info changed during this sequence of map updates, invoke
  // on_scrub_schedule_input_change() as pool.info contains scrub scheduling
  // parameters.
  // 激活可能跨过多个版本，只要本批内池配置变过就重算巡检计划。
  if (pool.info.last_change >= range_starts_at) {
    on_scrub_schedule_input_change();
  }
}

// 用初始化事件让刚构造或从磁盘恢复的 PG 进入对等状态机。
void PG::handle_initialize(PeeringCtx &rctx)
{
  dout(10) << __func__ << dendl;
  PeeringState::Initialize evt;
  // 初始化产生的事务修改仍由传入上下文承接。
  recovery_state.handle_event(evt, &rctx);
}


void PG::handle_query_state(Formatter *f)
{
  dout(10) << "handle_query_state" << dendl;
  PeeringState::QueryState q(f);
  recovery_state.handle_event(q, 0);
}

// 将池级存储选项同步到本地集合。
void PG::init_collection_pool_opts()
{
  auto r = osd->store->set_collection_opts(ch, pool.info.opts);
  // 后端不支持此接口可以忽略，其他失败记录后仍继续。
  if (r < 0 && r != -EOPNOTSUPP) {
    derr << __func__ << " set_collection_opts returns error:" << r << dendl;
  }
}

// 池配置变动先作用于集合，再通知派生类更新相关状态。
void PG::on_pool_change()
{
  init_collection_pool_opts();
  plpg_on_pool_change();
}

// 一批删除提交后在原区间内安排下一批。
void PG::C_DeleteMore::complete(int r) {
  // 回调要求提交成功，不接受失败后直接继续扫描。
  ceph_assert(r == 0);
  // 与 PG 删除、合并和地图重置串行检查是否还能续调。
  pg->lock();
  if (!pg->pg_has_reset_since(epoch)) {
    // 使用刚删除的对象数作为下次调度的成本依据。
    pg->osd->queue_for_pg_delete(pg->get_pgid(), epoch,
	                         num_objects);
  }
  // 先解锁再销毁携带 PG 强引用的回调。
  pg->unlock();
  delete this;
}

// 分批清除集合并返回下一扫描位置和删除是否仍在进行。
std::pair<ghobject_t, bool> PG::do_delete_work(
  ObjectStore::Transaction &t,
  ghobject_t _next)
{
  dout(10) << __func__ << dendl;

  {
    // 读取批次间的休眠秒数，首批或定时器刚唤醒时直接执行。
    float osd_delete_sleep = osd->osd->get_osd_delete_sleep();
    if (osd_delete_sleep > 0 && delete_needs_sleep) {
      // 休眠前固定版本和强引用，定时器到期时 PG 可能已经换轮。
      epoch_t e = get_osdmap()->get_epoch();
      PGRef pgref(this);
      auto delete_requeue_callback = new LambdaContext([this, pgref, e](int r) {
        dout(20) << "do_delete_work() [cb] wake up at "
                 << ceph_clock_now()
	         << ", re-queuing delete" << dendl;
        // 重新持锁后清除休眠标记，让下一次调用能够实际删除。
        std::scoped_lock locker{*this};
        delete_needs_sleep = false;
        // 原轮次已经结束时放弃重新排队。
        if (!pg_has_reset_since(e)) {
	  // We pass 1 for num_objects here as only wpq uses this code path
	  // and it will be ignored
          // 本次未删对象，以单位成本重新申请调度。
          osd->queue_for_pg_delete(get_pgid(), e, 1);
        }
      });

      // 把相对休眠秒数换算为定时器的绝对触发时刻。
      auto delete_schedule_time = ceph::real_clock::now();
      delete_schedule_time += ceph::make_timespan(osd_delete_sleep);
      // 在睡眠定时器锁下登记回调，无须占用工作线程等待。
      std::lock_guard l{osd->sleep_lock};
      osd->sleep_timer.add_event_at(delete_schedule_time,
				    delete_requeue_callback);
      dout(20) << __func__ << " Delete scheduled at " << delete_schedule_time << dendl;
      // 休眠不消耗扫描范围，保留原游标和进行中标志。
      return std::make_pair(_next, true);
    }
  }

  // 实际执行一批后，下轮可再次按配置限速。
  delete_needs_sleep = true;

  ghobject_t next;

  vector<ghobject_t> olist;
  // 单批上限取后端理想枚举量和目标事务大小中较小者。
  int max = std::min(osd->store->get_ideal_list_max(),
		     (int)cct->_conf->osd_target_transaction_size);

  // 从上次返回的位置继续枚举，并取回下一批的起点。
  osd->store->collection_list(
    ch,
    _next,
    ghobject_t::get_max(),
    max,
    &olist,
    &next);
  dout(20) << __func__ << " " << olist << dendl;

  // make sure we've removed everything
  // by one more listing from the beginning
  // 从非初始位置扫到空批次时回到开头复查，避免遗漏游标之前的对象。
  if (_next != ghobject_t() && olist.empty()) {
    next = ghobject_t();
    osd->store->collection_list(
      ch,
      next,
      ghobject_t::get_max(),
      max,
      &olist,
      &next);
    for (auto& oid : olist) {
      if (oid == pgmeta_oid) {
        dout(20) << __func__ << " removing pgmeta object " << oid << dendl;
      } else {
        dout(0) << __func__ << " additional unexpected onode"
                <<" new onode has appeared since PG removal started"
                << oid << dendl;
      }
    }
  }

  // 快照索引删除和对象删除共用调用方事务。
  OSDriver::OSTransaction _t(osdriver.get_transaction(&t));
  int64_t num = 0;
  // 遍历本批对象，仅把真正安排删除的对象计入成本。
  for (auto& oid : olist) {
    // 自身元数据要保留到最终清理日志和集合时。
    if (oid == pgmeta_oid) {
      continue;
    }
    // 其他类似元数据的对象只告警，仍按残留对象删除。
    if (oid.is_pgmeta()) {
      osd->clog->warn() << info.pgid << " found stray pgmeta-like " << oid
			<< " during PG removal";
    }
    // 先清除反向映射，无对应快照记录也允许继续。
    int r = snap_mapper.remove_oid(oid.hobj, &_t);
    // 其他索引错误无法安全忽略，立即中止删除。
    if (r != 0 && r != -ENOENT) {
      ceph_abort();
    }
    // 登记本分片对象删除并累计实际批量。
    t.remove(coll, oid);
    ++num;
  }
  bool running = true;
  // 只要本批有实际删除就等提交后续调，暂不拆除集合。
  if (num) {
    dout(20) << __func__ << " deleting " << num << " objects" << dendl;
    // 回调持有 PG、批次版本及成本，提交前不启动下一批。
    Context *fin = new C_DeleteMore(this, get_osdmap_epoch(), num);
    t.register_on_commit(fin);
  } else {
    if (cct->_conf->osd_inject_failure_on_pg_removal) {
      _exit(1);
    }

    // final flush here to ensure completions drop refs.  Of particular concern
    // are the SnapMapper ContainerContexts.
    {
      // 最后一批通过两条完成路径保活 PG，等待相关存储引用释放。
      PGRef pgref(this);
      // 在移除集合前清除 PG 信息与日志。
      PGLog::clear_info_log(info.pgid, &t);
      t.remove_collection(coll);
      // 应用与提交各持一份引用，避免提前销毁 PG。
      t.register_on_commit(new ContainerContext<PGRef>(pgref));
      t.register_on_applied(new ContainerContext<PGRef>(pgref));
      // 最终事务在本函数内移交，随后才能处理删除与合并的竞争。
      osd->store->queue_transaction(ch, std::move(t));
    }
    // flush 只要求先前操作已应用可见，不能据此断定提交回调已释放 PG。
    ch->flush();

    // 合并抢先需要此 PG 时，不能按彻底删除结束。
    if (!osd->try_finish_pg_delete(this, pool.info.get_pg_num())) {
      dout(1) << __func__ << " raced with merge, reinstantiating" << dendl;
      // 重新取得集合句柄，按当前池划分重建空集合和磁盘元数据。
      ch = osd->store->create_new_collection(coll);
      create_pg_collection(t,
	      info.pgid,
	      info.pgid.get_split_bits(pool.info.get_pg_num()));
      init_pg_ondisk(t, info.pgid, &pool.info);
      // 清除原先的持久化进度，避免后续跳过新集合需要的写入。
      recovery_state.reset_last_persisted();
    } else {
      // 只有 OSD 确认删除成功才标记状态机已删除。
      recovery_state.set_delete_complete();

      // cancel reserver here, since the PG is about to get deleted and the
      // exit() methods don't run when that happens.
      // 销毁时不会执行通常的退出钩子，在这里显式归还本地额度。
      osd->local_reserver.cancel_reservation(info.pgid);

      // 返回停止标志，调用方不再安排下一批。
      running = false;
    }
  }
  // 若与合并竞争则继续返回进行中，只有确认删除成功才结束。
  return {next, running};
}

// 把本 PG 尚需的恢复空间从 OSD 可用字节中扣除。
int PG::pg_stat_adjust(osd_stat_t *ns)
{
  osd_stat_t &new_stat = *ns;
  // A backfill primary receives no data, but a pool migration target's
  // primary does, so its reservation counts.
  // 普通回填的主端无需接收数据，迁移目标主端仍可能需要空间。
  if (is_primary() && !pool_migration_reserved.load()) {
    return 0;
  }
  // Adjust the kb_used by adding pending backfill data
  // 获取目标与本地占用的非负差额。
  uint64_t reserved_num_bytes = get_reserved_num_bytes();

  // For now we don't consider projected space gains here
  // I suggest we have an optional 2 pass backfill that frees up
  // space in a first pass.  This could be triggered when at nearfull
  // or near to backfillfull.
  // 只有仍有预约缺口才报告本 PG 参与了统计调整。
  if (reserved_num_bytes > 0) {
    // TODO: Handle compression by adjusting by the PGs average
    // compression precentage.
    dout(20) << __func__ << " reserved_num_bytes " << (reserved_num_bytes >> 10) << "KiB"
             << " Before kb_used " << new_stat.statfs.kb_used() << "KiB" << dendl;
    // 最多扣到零，避免无符号可用容量下溢。
    if (new_stat.statfs.available > reserved_num_bytes)
      new_stat.statfs.available -= reserved_num_bytes;
    else
      new_stat.statfs.available = 0;
    dout(20) << __func__ << " After kb_used " << new_stat.statfs.kb_used() << "KiB" << dendl;
    return 1;
  }
  return 0;
}

void PG::dump_pgstate_history(Formatter *f)
{
  std::scoped_lock l{*this};
  recovery_state.dump_history(f);
}

void PG::dump_missing(Formatter *f)
{
  for (auto& i : recovery_state.get_pg_log().get_missing().get_items()) {
    f->open_object_section("object");
    f->dump_object("oid", i.first);
    f->dump_object("missing_info", i.second);
    if (recovery_state.get_missing_loc().needs_recovery(i.first)) {
      f->dump_bool(
	"unfound",
	recovery_state.get_missing_loc().is_unfound(i.first));
      f->open_array_section("locations");
      for (auto l : recovery_state.get_missing_loc().get_locations(i.first)) {
	f->dump_object("shard", l);
      }
      f->close_section();
    }
    f->close_section();
  }
}

// 在 PG 锁内更新巡检数据，随后只持发布锁交给统计消费者。
void PG::with_pg_stats(ceph::coarse_real_clock::time_point now_is,
		       std::function<void(const pg_stat_t&, epoch_t lec)>&& f)
{
  dout(30) << __func__ << dendl;
  // possibly update the scrub state & timers
  lock();
  // 巡检器尚未建立时跳过刷新，仍可检查已有快照。
  if (m_scrubber) {
    m_scrubber->update_scrub_stats(now_is);
  }
  unlock();

  // now - the actual publishing
  // 与发布和撤销互斥，回调使用的引用只在本次访问内受保护。
  std::lock_guard l{pg_stats_publish_lock};
  // 快照不存在时不回调，存在时从同一份快照取有效清洁版本。
  if (pg_stats_publish) {
    f(*pg_stats_publish, pg_stats_publish->get_effective_last_epoch_clean());
  }
}

// 在同一把成员锁下遍历常规心跳和临时探测目标。
void PG::with_heartbeat_peers(std::function<void(int)>&& f)
{
  std::lock_guard l{heartbeat_peer_lock};
  // 回调在锁内执行，不应重入修改成员集合的路径。
  for (auto p : heartbeat_peers) {
    f(p);
  }
  // 两个集合分开遍历，同一 OSD 可能被回调两次。
  for (auto p : probe_targets) {
    f(p);
  }
}

// 返回底层存储最小分配粒度，单位为字节。
uint64_t PG::get_min_alloc_size() const {
  return osd->store->get_min_alloc_size();
}

// 由最后持有已锁 PG 的包装对象负责解锁。
PGLockWrapper::~PGLockWrapper()
{
  // 移动后的原包装对象为空，不能再次解锁。
  if (m_pg) {
    // otherwise - we were 'moved from'
    m_pg->unlock();
  }
}
