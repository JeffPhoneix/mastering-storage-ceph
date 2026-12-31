// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "PGLog.h"
#include "common/ceph_context.h"

using std::make_pair;
using std::map;
using std::ostream;
using std::set;
using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

static ostream& _prefix(std::ostream *_dout, const PGLog *pglog)
{
  return pglog->gen_prefix(*_dout);
}

// Multiple of osd_pg_log_dups_tracked used for the dup-detection horizon while
// a PG is a pool-migration source (see IndexedLog::trim).
// 迁移源按普通去重窗口的十倍保留请求结果，给延迟重发留出版本跨度。
static constexpr uint64_t PG_LOG_DUPS_MIGRATION_SRC_FACTOR = 10;

//////////////////// PGLog::IndexedLog ////////////////////

// 按对象哈希拆出子 PG，并让两边的索引只引用各自持有的节点。
void PGLog::IndexedLog::split_out_child(
  pg_t child_pgid,
  unsigned split_bits,
  PGLog::IndexedLog *target)
{
  // 基类会逐项销毁旧链表节点，先撤掉所有借用其地址的索引。
  unindex();
  // 低 split_bits 位匹配子 PG 种子的条目移交给子日志，无对象号的去重记录整份复制。
  *target = IndexedLog(pg_log_t::split_out_child(child_pgid, split_bits));
  // 父日志也重新分配了节点，两边都要按拆分后的内容建索引。
  index();
  target->index();
  // 用原清理水位在父日志重新定位，原来指向的版本可能已划给子 PG。
  reset_rollback_info_trimmed_to_riter();
}

// 从最旧端裁到含 s 的位置，同时为近期请求留下可重放的答复。
void PGLog::IndexedLog::trim(
  CephContext* cct,
  eversion_t s,
  set<eversion_t> *trimmed,
  set<string>* trimmed_dups,
  eversion_t *write_from_dups,
  bool migration_src)
{
  lgeneric_subdout(cct, osd, 10) << "IndexedLog::trim s=" << s
                                 << " migration_src=" << migration_src << dendl;
  // 超过可回滚边界的条目仍可能用于撤销写入，不能裁掉。
  ceph_assert(s <= can_rollback_to);
  if (complete_to != log.end())
    lgeneric_subdout(cct, osd, 20) << " complete_to " << complete_to->version << dendl;

  // osd_pg_log_dups_tracked is the dup-detection horizon (in versions) over
  // which a resent op is still answered idempotently. While this PG is a
  // pool-migration source that horizon must be longer: an op dropped by the
  // last_force_op_resend bump is not resent until the client refreshes its
  // OSDMap and the PG has finished migrating, so the resend can lag normal
  // latency by roughly an order of magnitude. Scale the same quantity up rather
  // than introduce an independent window, so operator tuning of
  // osd_pg_log_dups_tracked carries over; still bounded (~10x) to avoid the
  // unbounded dup growth of https://tracker.ceph.com/issues/53729.
  // 窗口按版本数计算，迁移源沿用同一配置并放大。
  const uint64_t dups_tracked =
    migration_src ? cct->_conf->osd_pg_log_dups_tracked * PG_LOG_DUPS_MIGRATION_SRC_FACTOR
                  : cct->_conf->osd_pg_log_dups_tracked;

  // 实体日志须非空，按末项序号跨 epoch 计算窗口，序号不足时取零以免下溢。
  auto earliest_dup_version =
    log.rbegin()->version.version < dups_tracked
    ? 0u
    : log.rbegin()->version.version - dups_tracked + 1;

  lgeneric_subdout(cct, osd, 20) << "earliest_dup_version = " << earliest_dup_version << dendl;
  // 每次只查看最老节点，遇到首个大于 s 的版本就保留整个后缀。
  while (!log.empty()) {
    const pg_log_entry_t &e = *log.begin();
    if (e.version > s)
      break;
    lgeneric_subdout(cct, osd, 20) << "trim " << e << dendl;
    // 调用者需要增量写回时，记下待从 pgmeta 删除的完整日志版本。
    if (trimmed)
      trimmed->emplace(e.version);

    // 先移除指向该节点的引用，再转换或释放它。
    unindex(e);         // remove from index,

    // add to dup list
    // 窗口外的操作随完整日志一起淘汰，不再生成去重摘要。
    if (e.version.version >= earliest_dup_version) {
      // 多轮裁剪只下调起写点，防止漏写更早生成的摘要。
      if (write_from_dups != nullptr && *write_from_dups > e.version) {
	lgeneric_subdout(cct, osd, 20) << "updating write_from_dups from " << *write_from_dups << " to " << e.version << dendl;
	*write_from_dups = e.version;
      }
      // 主请求的摘要保留用户版本、返回码和各子操作结果。
      dups.push_back(pg_log_dup_t(e));
      // 索引必须指向去重链表中长期存活的副本。
      index(dups.back());
      uint32_t idx = 0;
      // 每个附带请求也能单独重发，按原列表下标查找专属结果。
      for (const auto& extra : e.extra_reqids) {
	int return_code = e.return_code;
	// 外层失败统一沿用其错误码，成功才允许附带请求覆盖。
	if (return_code >= 0) {
	  auto it = e.extra_reqid_return_codes.find(idx);
	  // 没有独立返回码时保留外层结果。
	  if (it != e.extra_reqid_return_codes.end()) {
	    return_code = it->second;
	    // FIXME: we aren't setting op_returns for these extra_reqids
	  }
	}
	++idx;

	// note: extras have the same version as outer op
	// 附带请求共享日志版本，但用自己的请求号和用户版本，此构造不带子操作结果。
	dups.push_back(pg_log_dup_t(e.version, extra.second,
				    extra.first, return_code));
	// 将附带请求也纳入后续重发查询。
	index(dups.back());
      }
    }

    bool reset_complete_to = false;
    // we are trimming past complete_to, so reset complete_to
    // 删除前判断恢复游标是否将失效，避免弹出后再读旧节点。
    if (complete_to != log.end() && e.version >= complete_to->version)
      reset_complete_to = true;
    // 反向末端依赖链表起点，删除起点或清理水位所在项后都要重新取末端。
    if (rollback_info_trimmed_to_riter == log.rend() ||
	e.version == rollback_info_trimmed_to_riter->version) {
      log.pop_front();
      rollback_info_trimmed_to_riter = log.rend();
    } else {
      // 清理游标仍指向保留区时只释放当前节点。
      log.pop_front();
    }

    // reset complete_to to the beginning of the log
    // 被裁过的恢复游标从剩余首项重新检查，空表时自然等于 end。
    if (reset_complete_to) {
      complete_to = log.begin();
      if (complete_to != log.end()) {
        lgeneric_subdout(cct, osd, 20) << " moving complete_to to "
                                       << log.begin()->version << dendl;
      } else {
        lgeneric_subdout(cct, osd, 20) << " log is now empty" << dendl;
      }
    }
  }

  // we can hit an inflated `dups` b/c of https://tracker.ceph.com/issues/53729
  // the idea is to slowly trim them over a prolonged period of time and mix
  // omap deletes with writes (if we're here, a new log entry got added) to
  // neither: 1) blow size of single Transaction nor 2) generate-n-accumulate
  // large amount of tombstones in BlueStore's RocksDB.
  // if trimming immediately is a must, then the ceph-objectstore-tool is
  // the way to go.
  // 摘要数量还有独立上限，同一版本的附带请求也各占一项。
  const size_t max_dups = dups_tracked;
  // 每轮最多淘汰配置指定的条数，超额部分留给后续事务逐步消化。
  for (size_t max_dups_to_trim = cct->_conf->osd_pg_log_trim_max;
       max_dups_to_trim > 0 && dups.size() > max_dups;
       max_dups_to_trim--) {
    const auto& e = *dups.begin();
    lgeneric_subdout(cct, osd, 20) << "trim dup " << e << dendl;
    // 用摘要自身的键名登记删除，不能混用完整日志的版本键。
    if (trimmed_dups)
      trimmed_dups->insert(e.get_key_name());
    // 在销毁最旧摘要前同步撤销请求号映射。
    unindex(e);
    dups.pop_front();
  }

  // raise tail?
  // 即使拆分后 s 处没有实体条目，逻辑尾界也只向前推进。
  if (tail < s)
    tail = s;
  lgeneric_subdout(cct, osd, 20) << "IndexedLog::trim after trim"
				 << " dups.size()=" << dups.size()
				 << " tail=" << tail
				 << " s=" << s << dendl;
}

ostream& PGLog::IndexedLog::print(ostream& out) const
{
  out << *this << std::endl;
  for (auto p = log.begin(); p != log.end(); ++p) {
    out << *p << " " <<
      (logged_object(p->soid) ? "indexed" : "NOT INDEXED") <<
      std::endl;
    ceph_assert(!p->reqid_is_indexed() || logged_req(p->reqid));
  }

  for (auto p = dups.begin(); p != dups.end(); ++p) {
    out << *p << std::endl;
  }

  return out;
}

//////////////////// PGLog ////////////////////

// 重新开始回填时清空原缺失判断，保留日志供后续对齐。
void PGLog::reset_backfill()
{
  missing.clear();
}

// 清空内存历史和缺失项，复位写回范围，不向对象存储发出删除。
void PGLog::clear() {
  // 同时清除按对象记录的缺口和供查询的日志节点。
  missing.clear();
  log.clear();
  log_keys_debug.clear();
  // 清空条目变更跟踪，已置位的删除能力标志仍可触发写回。
  undirty();
}

// 将整个分片的元数据对象删除动作加入调用方事务。
void PGLog::clear_info_log(
  spg_t pgid,
  ObjectStore::Transaction *t) {
  // 集合和元数据对象都由同一个带分片号的 PG 标识导出。
  coll_t coll(pgid);
  t->remove(coll, pgid.make_pgmeta_oid());
}

// 在 PG 层检查裁剪条件并同步对外通告的日志下界。
void PGLog::trim(
  eversion_t trim_to,
  pg_info_t &info,
  bool transaction_applied,
  bool async,
  bool migration_src)
{
  dout(10) << __func__ << " proposed trim_to = " << trim_to
           << " migration_src = " << migration_src << dendl;
  // trim?
  // 已经裁过的范围无需再生成删除键或去重记录。
  if (trim_to > log.tail) {
    dout(10) << __func__ << " missing = " << missing.num_missing() << dendl;
    // Don't assert for async_recovery_targets or backfill_targets
    // or whenever there are missing items
    // 仅在本地应用本批更新、非异步恢复且无缺失时检查连续完成上界，回滚边界始终要检查。
    if (transaction_applied && !async && (missing.num_missing() == 0))
      ceph_assert(trim_to <= info.last_complete);

    dout(10) << "trim " << log << " to " << trim_to << dendl;
    // 交给索引层收集两类删除键和摘要起写版本，迁移标志决定保留窗口。
    log.trim(cct, trim_to, &trimmed, &trimmed_dups, &write_from_dups, migration_src);
    // 后续发送的 PG 信息必须反映新的逻辑尾界。
    info.log_tail = log.tail;
    if (log.complete_to != log.log.end())
      dout(10) << " after trim complete_to " << log.complete_to->version << dendl;
  }
}

// 主端用自己的历史推算副本回退后的状态，只修改传入的副本信息和缺失表。
void PGLog::proc_replica_log(
  pg_info_t &oinfo,
  const pg_log_t &olog,
  pg_missing_t& omissing,
  pg_shard_t from,
  const pg_shard_t &to,
  bool ec_optimizations_enabled,
  const pg_pool_t &pool) const
{
  dout(10) << "proc_replica_log for osd." << from << ": "
	   << oinfo << " " << olog << " " << omissing << dendl;

  // 对端最新版本早于本地保留范围，无法据此定位分歧。
  if (olog.head < log.tail) {
    dout(10) << __func__ << ": osd." << from << " does not overlap, not looking "
	     << "for divergent objects" << dendl;
    return;
  }
  // 两端头版本相同，无需推演回退。
  if (olog.head == log.head) {
    dout(10) << __func__ << ": osd." << from << " same log head, not looking "
	     << "for divergent objects" << dendl;
    return;
  }

  /*
    basically what we're doing here is rewinding the remote log,
    dropping divergent entries, until we find something that matches
    our master log.  we then reset last_update to reflect the new
    point up to which missing is accurate.

    later, in activate(), missing will get wound forward again and
    we will send the peer enough log to arrive at the same state.
  */

  for (auto i = omissing.get_items().begin();
       i != omissing.get_items().end();
       ++i) {
    dout(20) << " before missing " << i->first << " need " << i->second.need
	     << " have " << i->second.have << dendl;
  }

  // 从权威日志最新端寻找不晚于对端头的最近记录。
  auto first_non_divergent = log.log.rbegin();
  while (1) {
    // 拆分可能使重叠区没有实体条目，耗尽时改用尾界。
    if (first_non_divergent == log.log.rend())
      break;
    // 找到候选切点就停止，更新的权威条目留待激活时补发。
    if (first_non_divergent->version <= olog.head) {
      dout(20) << "merge_log point (usually last shared) is "
	       << *first_non_divergent << dendl;
      break;
    }
    ++first_non_divergent;
  }

  /* Because olog.head >= log.tail, we know that both pgs must at least have
   * the event represented by log.tail.  Similarly, because log.head >= olog.tail,
   * we know that the event represented by olog.tail must be common to both logs.
   * Furthermore, the event represented by a log tail was necessarily trimmed,
   * thus neither olog.tail nor log.tail can be divergent. It's
   * possible that olog/log contain no actual events between olog.head and
   * max(log.tail, olog.tail), however, since they might have been split out.
   * Thus, if we cannot find an event e such that
   * log.tail <= e.version <= log.head, the last_update must actually be
   * max(log.tail, olog.tail).
   */
  // 两端已裁去的历史都不能再判作分歧，取较高尾界作为下限。
  eversion_t limit = std::max(olog.tail, log.tail);
  // 候选不存在或过旧时直接采用下限，避免退入已裁区间。
  eversion_t lu =
    (first_non_divergent == log.log.rend() ||
     first_non_divergent->version < limit) ?
    limit :
    first_non_divergent->version;

  // we merge and adjust the replica's log, rollback the rollbackable divergent entry, 
  // remove the unrollbackable divergent entry and mark the according object as missing. 
  // the rollback boundary must choose crt of the olog which going to be merged. 
  // The replica log's(olog) crt will not be modified, so it could get passed
  // to _merge_divergent_entries() directly.
  // 在副本日志的拷贝上截断，保留输入中的原始回滚边界。
  IndexedLog folog(olog);
  // 切下超过共同进度的后缀，供逐对象推演。
  auto divergent = folog.rewind_from_head(lu);
  // 空处理器只调整 omissing，按来源分片判断部分写是否实际触及该副本。
  _merge_divergent_entries(
    folog,
    divergent,
    oinfo,
    olog.get_can_rollback_to(),
    omissing,
    nullptr,
    ec_optimizations_enabled,
    pool.get_relative_shard(from.shard),
    this);

  // 只下调对端已知进度，不能凭本地历史宣称副本已应用新写入。
  if (lu < oinfo.last_update) {
    dout(10) << " peer osd." << from << " last_update now " << lu << dendl;
    oinfo.last_update = lu;
    // 同步收缩每个分片的部分写完成区间。
    for (auto &[shard, versionrange] : oinfo.partial_writes_last_complete) {
      auto & [fromversion, toversion] = versionrange;
      // 右端不能越过修正后的副本头。
      if (toversion > oinfo.last_update) {
        dout(10) << __func__ << " peer osd." << from << ": rolling pwlc back "
                    "for shard " << shard << " from " << toversion << " to "
                 << oinfo.last_update << dendl;
        toversion = oinfo.last_update;
      }
      // 必要时一起拉低左端，避免区间倒置。
      if (fromversion > toversion) {
        fromversion = toversion;
      }
    }
  }

  // 有缺口时只能确认最早需求之前的连续部分。
  if (omissing.have_missing()) {
    // 反向索引给出最早需要恢复的对象，再取其完整版本。
    eversion_t first_missing =
      omissing.get_items().at(omissing.get_rmissing().begin()->second).need;
    // 找不到更早记录时保留零版本作为保守起点。
    oinfo.last_complete = eversion_t();
    // 按原副本日志递增扫描，首个达到缺口的版本不计入完成范围。
    for (auto i = olog.log.begin(); i != olog.log.end(); ++i) {
      if (i->version < first_missing)
	oinfo.last_complete = i->version;
      else
	break;
    }
  } else {
    // 无待恢复对象时，修正后的更新上界也是完成上界。
    oinfo.last_complete = oinfo.last_update;
  }
} // proc_replica_log

/**
 * rewind divergent entries at the head of the log
 *
 * This rewinds entries off the head of our log that are divergent.
 * This is used by replicas during activation.
 *
 * @param newhead new head to rewind to
 */
// 截掉本地不再属于权威历史的后缀，并按对象决定回滚或重新恢复。
void PGLog::rewind_divergent_log(eversion_t newhead,
				 pg_info_t &info, LogEntryHandler *rollbacker,
				 bool &dirty_info, bool &dirty_big_info,
				 bool ec_optimizations_enabled,
                                 const pg_shard_t &shard, const pg_pool_t &pool)
{
  dout(10) << "rewind_divergent_log truncate divergent future " <<
    newhead << dendl;

  // We need to preserve the original crt before it gets updated in rewind_from_head().
  // Later, in merge_object_divergent_entries(), we use it to check whether we can rollback
  // a divergent entry or not.
  // 截断会压低回滚水位，必须保留截断前的值来判断旧操作能否撤销。
  eversion_t original_crt = log.get_can_rollback_to();
  dout(20) << __func__ << " original_crt = " << original_crt << dendl;
  // 先收缩完成上界，防止它仍指向即将丢弃的历史。
  if (info.last_complete > newhead)
    info.last_complete = newhead;

  bool need_dirty_log;
  // 分离分歧条目并重建保留部分的索引与清理游标。
  auto divergent = log.rewind_from_head(newhead, &need_dirty_log);
  // 有实体条目时从第一条分歧记录开始清除旧键。
  if (!divergent.empty()) {
    mark_dirty_from(divergent.front().version);
  // 即使没有节点被移走，回滚水位变化也需要单独写回。
  } else if (need_dirty_log) {
    // can_rollback_to and/or rollback_info_trimmed_to have been modified
    // and need checkpointing
    dout(10) << "rewind_divergent_log crt = "
	     << log.get_can_rollback_to() << dendl;
    dirty_log = true;
  }

  for (auto &&entry: divergent) {
    dout(10) << "rewind_divergent_log future divergent " << entry << dendl;
  }
  // 将对外更新进度对齐到指定头，允许该处恰好没有实体记录。
  info.last_update = newhead;

  // 用原回滚限制和本地相对分片号修正缺失集合，并交给处理器安排对象操作。
  _merge_divergent_entries(
    log,
    divergent,
    info,
    original_crt,
    missing,
    rollbacker,
    ec_optimizations_enabled,
    pool.get_relative_shard(shard.shard),
    this);

  // 通知上层一并写回普通和扩展 PG 信息。
  dirty_info = true;
  dirty_big_info = true;
}

// 将调用方选定的权威历史合入本地，结合新历史决定如何处置本地分歧。
// 经典 OSD 分发事件时会丢弃发送或请求 epoch 早于最近一次 peering 重置的消息。
void PGLog::merge_log(pg_info_t &oinfo, pg_log_t&& olog, pg_shard_t fromosd,
                      pg_info_t &info, const pg_pool_t &pool, pg_shard_t toosd,
		      LogEntryHandler *rollbacker,
                      bool &dirty_info, bool &dirty_big_info,
		      bool ec_optimizations_enabled)
{
  dout(10) << "merge_log " << olog << " from osd." << fromosd
           << " into " << log << dendl;

  // Check preconditions

  // If our log is empty, the incoming log needs to have not been trimmed.
  // 仅当逻辑头为零时才要求对端尾界为零，拆分后实体链表为空也可能已有非零进度。
  ceph_assert(!log.null() || olog.tail == eversion_t());
  // The logs must overlap.
  // 任一端的头都不能早于另一端的尾，头尾相等即可衔接，无需共有实体条目。
  ceph_assert(log.head >= olog.tail && olog.head >= log.tail);

  for (auto i = missing.get_items().begin();
       i != missing.get_items().end();
       ++i) {
    dout(20) << "pg_missing_t sobject: " << i->first << dendl;
  }

  bool changed = false;

  // extend on tail?
  //  this is just filling in history.  it does not affect our
  //  missing set, as that should already be consistent with our
  //  current log.
  // 保存扩展前的尾界，后面定位共同点时不能把新补入的旧历史算作原有覆盖。
  eversion_t orig_tail = log.tail;
  // 仅补齐本地缺少的旧历史，当前对象需求不随此前缀改变。
  if (olog.tail < log.tail) {
    dout(10) << "merge_log extending tail to " << olog.tail << dendl;
    auto from = olog.log.begin();
    auto to = from;
    eversion_t last;
    // 从最旧项开始为待移入的节点建索引，超过原尾界即停止。
    for (; to != olog.log.end(); ++to) {
      if (to->version > log.tail)
	break;
      // 链表拼接保持节点地址，预先建好的映射在转移后仍有效。
      log.index(*to);
      dout(15) << *to << dendl;
      last = to->version;
    }
    // 以实际补入的最后版本限定前缀重写范围。
    mark_dirty_to(last);

    // splice into our log.
    // 将不含 to 的旧区间移到本地最前端，保留递增顺序。
    log.log.splice(log.log.begin(),
		   std::move(olog.log), from, to);

    // 日志与 PG 信息采用同一新尾界。
    info.log_tail = log.tail = olog.tail;
    changed = true;
  }

  // 对端任一上报标记落后时沿用本地这一对标记。
  if (oinfo.stats.reported_seq < info.stats.reported_seq ||   // make sure reported always increases
      oinfo.stats.reported_epoch < info.stats.reported_epoch) {
    oinfo.stats.reported_seq = info.stats.reported_seq;
    oinfo.stats.reported_epoch = info.stats.reported_epoch;
  }
  // 只有回填已覆盖全部对象时才接纳对端整份统计。
  if (info.last_backfill.is_max())
    info.stats = oinfo.stats;
  // 命中集合随权威信息更新，不受上面的回填判断限制。
  info.hit_set = oinfo.hit_set;

  // do we have divergent entries to throw out?
  // 权威头较低时先把本地多出的未来历史回退到该头。
  if (olog.head < log.head) {
    // 将本地分片身份和事务处理器传给回退路径。
    rewind_divergent_log(olog.head, info, rollbacker,
                         dirty_info, dirty_big_info, ec_optimizations_enabled,
                         toosd, pool);
    changed = true;
  }

  // extend on head?
  // 权威头较高仍可能存在本地分叉，不能直接追加所有记录。
  if (olog.head > log.head) {
    dout(10) << "merge_log extending head to " << olog.head << dendl;

    // find start point in olog
    auto to = olog.log.end();
    auto from = olog.log.end();
    // 切点至少覆盖两端原先都无法再回退的历史。
    eversion_t lower_bound = std::max(olog.tail, orig_tail);
    // 从对端末端倒查，若全是新记录则保留整个待追加区间。
    while (1) {
      if (from == olog.log.begin())
	break;
      --from;
      dout(20) << "  ? " << *from << dendl;
      // 首条不超过本地头的记录可提高切点，追加从它的下一条开始。
      if (from->version <= log.head) {
	lower_bound = std::max(lower_bound, from->version);
	++from;
	break;
      }
    }
    dout(20) << "merge_log cut point (usually last shared) is "
	     << lower_bound << dendl;
    // 先登记后缀重写，确保旧分支遗留的键也会删除。
    mark_dirty_from(lower_bound);

    // We need to preserve the original crt before it gets updated in rewind_from_head().
    // Later, in merge_object_divergent_entries(), we use it to check whether we can rollback
    // a divergent entry or not.
    // 保存撤销资格判断所需的旧水位，避免截断后误判为可回滚。
    eversion_t original_crt = log.get_can_rollback_to();
    dout(20) << __func__ << " original_crt = " << original_crt << dendl;
    // 暂存本地分支，等新历史建立对象索引后再逐个比较。
    auto divergent = log.rewind_from_head(lower_bound);
    // move aside divergent items
    for (auto &&oe: divergent) {
      dout(10) << "merge_log divergent " << oe << dendl;
    }
    // 对保留下来的共同历史执行前滚，释放这段已不需撤销的材料。
    log.roll_forward_to(log.head, &info, rollbacker);

    mempool::osd_pglog::list<pg_log_entry_t> new_entries;
    // 从对端取走切点之后的权威条目。
    new_entries.splice(new_entries.end(), olog.log, from, to);
    // 先按本地回填范围推进缺失表，本次合入不为丢失删除操作保留回滚副本。
    append_log_entries_update_missing(
      info.last_backfill,
      new_entries,
      false,
      &log,
      missing,
      rollbacker,
      pool,
      toosd.shard,
      this);

    // 现在可区分已被新写覆盖的对象与仍需回退到旧版本的对象。
    _merge_divergent_entries(
      log,
      divergent,
      info,
      original_crt,
      missing,
      rollbacker,
      ec_optimizations_enabled,
      pool.get_relative_shard(toosd.shard),
      this);

    // 用对端逻辑头收尾，稀疏日志的最后一项可能早于它。
    info.last_update = log.head = olog.head;

    // We cannot rollback into the new log entries
    // 新接收的记录没有对应的本地撤销历史，直接推进回滚边界。
    log.skip_can_rollback_to_to_head();

    // 同步用户可见版本和已清理快照范围。
    info.last_user_version = oinfo.last_user_version;
    info.purged_snaps = oinfo.purged_snaps;
    // update num_missing too
    // we might have appended some more missing objects above
    // 按本地合并结果重算缺失数，不能直接沿用对端统计。
    info.stats.stats.sum.num_objects_missing = missing.num_missing();

    changed = true;
  }

  // Crimson 在历史变化时扩大到整段日志重写。
  if (changed && pool.is_crimson()) {
    mark_dirty_to(eversion_t::max());
  }

  // now handle dups
  // 即使两端头尾未变，也可能需要补齐重发识别记录。
  if (merge_log_dups(olog)) {
    changed = true;
    // Crimson 对变动的去重链表也执行全量重写。
    if (pool.is_crimson()) {
      mark_dirty_to_dups(eversion_t::max());
    }
  }

  dout(10) << "merge_log result " << log << " " << missing <<
    " changed=" << changed << dendl;

  // 任一类历史改变都要求调用方保存配套的 PG 信息。
  if (changed) {
    dirty_info = true;
    dirty_big_info = true;
  }
}


// returns true if any changes were made to log.dups
// 只延伸去重历史的两端，再剔除已由完整日志覆盖的版本。
bool PGLog::merge_log_dups(const pg_log_t& olog) {
  dout(5) << __func__
	  << " log.dups.size()=" << log.dups.size()
	  <<  "olog.dups.size()=" << olog.dups.size() << dendl;
  bool changed = false;

  // 对端没有摘要仍须执行末尾的重叠清理。
  if (!olog.dups.empty()) {
    // 本地没有可复用的摘要区间，整段接收并登记全量重写。
    if (log.dups.empty()) {
      dout(10) << "merge_log copying olog dups to log " <<
	olog.dups.front().version << " to " <<
	olog.dups.back().version << dendl;
      changed = true;
      dirty_from_dups = eversion_t();
      dirty_to_dups = eversion_t::max();
      // since our log.dups is empty just copy them
      // 逐条复制后索引本地节点，避免引用对端临时日志。
      for (const auto& i : olog.dups) {
	log.dups.push_back(i);
	log.index(log.dups.back());
      }
    } else {
      // since our log.dups is not empty try to extend on each end

      // 对端覆盖更新的请求时，从最新端逆序补入。
      if (olog.dups.back().version > log.dups.back().version) {
	// extend the dups's tail (i.e., newer dups)
	dout(10) << "merge_log extending dups tail to " <<
	  olog.dups.back().version << dendl;
	changed = true;

	// 固定扩展前的最高版本，作为停止条件。
	auto log_tail_version = log.dups.back().version;

	auto insert_cursor = log.dups.end();
	eversion_t last_shared = eversion_t::max();
	// 每轮向上次插入点之前放一条，恢复从旧到新的顺序。
	for (auto i = olog.dups.crbegin(); i != olog.dups.crend(); ++i) {
	  // 到达原覆盖区就停止，不在中间重复插入。
	  if (i->version <= log_tail_version) break;
	  log.dups.insert(insert_cursor, *i);
	  last_shared = i->version;

	  auto prev = insert_cursor;
	  --prev;
	  // be sure to pass reference of copy in log.dups
	  // 索引插入点的前驱，那里存放刚复制的摘要。
	  log.index(*prev);

	  --insert_cursor; // make sure we insert in reverse order
	}
	// 最后插入的是新增后缀的最低版本。
	mark_dirty_from_dups(last_shared);
      }

      // 对端保留更早请求时，再扩展本地最旧端。
      if (olog.dups.front().version < log.dups.front().version) {
	// extend the dups's head (i.e., older dups)
	dout(10) << "merge_log extending dups head to " <<
	  olog.dups.front().version << dendl;
	changed = true;

	eversion_t last;
	auto insert_cursor = log.dups.begin();
	// 正序插在原首项之前，原首项的版本始终是停止边界。
	for (auto i = olog.dups.cbegin(); i != olog.dups.cend(); ++i) {
	  if (i->version >= insert_cursor->version) break;
	  log.dups.insert(insert_cursor, *i);
	  last = i->version;
	  auto prev = insert_cursor;
	  --prev;
	  // be sure to pass address of copy in log.dups
	  // 让请求查询指向刚移入本地的前驱节点。
	  log.index(*prev);
	}
	// 将新前缀最后一项纳入写回。
	mark_dirty_to_dups(last);
      }
    }
  }

  // remove any dup entries that overlap with pglog
  // 完整历史可能向旧端延伸，超过尾界的摘要已与它重叠。
  if (!log.dups.empty() && log.dups.back().version > log.tail) {
    dout(10) << "merge_log removed dups overlapping log entries (" <<
      log.tail << "," << log.dups.back().version << "]" << dendl;
    changed = true;

    // 从最新端删到尾界为止，恰好等于尾界的摘要仍保留。
    while (!log.dups.empty() && log.dups.back().version > log.tail) {
      // 先断开索引，再扩大待清除范围并释放节点。
      log.unindex(log.dups.back());
      mark_dirty_from_dups(log.dups.back().version);
      log.dups.pop_back();
    }
  }

  dout(5) << "end of " << __func__ << " changed=" << changed
	  << " log.dups.size()=" << log.dups.size()
	  << " olog.dups.size()=" << olog.dups.size() << dendl;

  // 将仅涉及摘要的变化也反馈给合并调用者。
  return changed;
}

void PGLog::check() {
  if (!pg_log_debug)
    return;
  if (log.log.size() != log_keys_debug.size()) {
    derr << "log.log.size() != log_keys_debug.size()" << dendl;
    derr << "actual log:" << dendl;
    for (auto i = log.log.begin(); i != log.log.end(); ++i) {
      derr << "    " << *i << dendl;
    }
    derr << "log_keys_debug:" << dendl;
    for (auto i = log_keys_debug.begin();
	 i != log_keys_debug.end();
	 ++i) {
      derr << "    " << *i << dendl;
    }
  }
  ceph_assert(log.log.size() == log_keys_debug.size());
  for (auto i = log.log.begin(); i != log.log.end(); ++i) {
    ceph_assert(log_keys_debug.count(i->get_key_name()));
  }
}

// non-static
// 将本轮日志和缺失变更交给事务与键值表，由 PG::prepare_write 追加写键操作。
void PGLog::write_log_and_missing(
  ObjectStore::Transaction& t,
  map<string,bufferlist> *km,
  const coll_t& coll,
  const ghobject_t &log_oid,
  bool require_rollback)
{
  // 首次需确保元数据对象存在，此后只在有脏状态时生成操作。
  if (needs_write()) {
    dout(6) << "write_log_and_missing with: "
	     << "dirty_to: " << dirty_to
	     << ", dirty_from: " << dirty_from
	     << ", writeout_from: " << writeout_from
	     << ", trimmed: " << trimmed
	     << ", trimmed_dups: " << trimmed_dups
	     << ", clear_divergent_priors: " << clear_divergent_priors
	     << dendl;
    // 用同一组边界编码日志、去重摘要和缺失增量，移交两类待删集合。
    _write_log_and_missing(
      t, km, log, coll, log_oid,
      dirty_to,
      dirty_from,
      writeout_from,
      std::move(trimmed),
      std::move(trimmed_dups),
      missing,
      !touched_log,
      require_rollback,
      clear_divergent_priors,
      dirty_to_dups,
      dirty_from_dups,
      write_from_dups,
      &may_include_deletes_in_missing_dirty,
      (pg_log_debug ? &log_keys_debug : nullptr),
      this);
    // 这里只清除已交给调用方的内存记账，实际事务尚待 OSD 排队。
    undirty();
  } else {
    dout(10) << "log is not dirty" << dendl;
  }
}

// static
void PGLog::write_log_and_missing_wo_missing(
    ObjectStore::Transaction& t,
    map<string,bufferlist> *km,
    pg_log_t &log,
    const coll_t& coll, const ghobject_t &log_oid,
    map<eversion_t, hobject_t> &divergent_priors,
    bool require_rollback,
    const DoutPrefixProvider *dpp
    )
{
  _write_log_and_missing_wo_missing(
    t, km, log, coll, log_oid,
    divergent_priors, eversion_t::max(), eversion_t(), eversion_t(),
    true, true, require_rollback,
    eversion_t::max(), eversion_t(), eversion_t(), nullptr, dpp);
}

// static
void PGLog::write_log_and_missing(
    ObjectStore::Transaction& t,
    map<string,bufferlist> *km,
    pg_log_t &log,
    const coll_t& coll,
    const ghobject_t &log_oid,
    const pg_missing_tracker_t &missing,
    bool require_rollback,
    bool *may_include_deletes_in_missing_dirty,
    const DoutPrefixProvider *dpp)
{
  _write_log_and_missing(
    t, km, log, coll, log_oid,
    eversion_t::max(),
    eversion_t(),
    eversion_t(),
    set<eversion_t>(),
    set<string>(),
    missing,
    true, require_rollback, false,
    eversion_t::max(),
    eversion_t(),
    eversion_t(),
    may_include_deletes_in_missing_dirty, nullptr, dpp);
}

// static
void PGLog::_write_log_and_missing_wo_missing(
  ObjectStore::Transaction& t,
  map<string,bufferlist> *km,
  pg_log_t &log,
  const coll_t& coll, const ghobject_t &log_oid,
  map<eversion_t, hobject_t> &divergent_priors,
  eversion_t dirty_to,
  eversion_t dirty_from,
  eversion_t writeout_from,
  bool dirty_divergent_priors,
  bool touch_log,
  bool require_rollback,
  eversion_t dirty_to_dups,
  eversion_t dirty_from_dups,
  eversion_t write_from_dups,
  set<string> *log_keys_debug,
  const DoutPrefixProvider *dpp
  )
{
  ldpp_dout(dpp, 10) << "_write_log_and_missing_wo_missing, clearing up to " << dirty_to
		     << " dirty_to_dups=" << dirty_to_dups
		     << " dirty_from_dups=" << dirty_from_dups
		     << " write_from_dups=" << write_from_dups << dendl;
  if (touch_log)
    t.touch(coll, log_oid);
  if (dirty_to != eversion_t()) {
    t.omap_rmkeyrange(
      coll, log_oid,
      eversion_t().get_key_name(), dirty_to.get_key_name());
    clear_up_to(log_keys_debug, dirty_to.get_key_name());
  }
  if (dirty_to != eversion_t::max() && dirty_from != eversion_t::max()) {
    // dout(10) << "write_log_and_missing, clearing from " << dirty_from << dendl;
    t.omap_rmkeyrange(
      coll, log_oid,
      dirty_from.get_key_name(), eversion_t::max().get_key_name());
    clear_after(log_keys_debug, dirty_from.get_key_name());
  }

  for (auto p = log.log.begin();
       p != log.log.end() && p->version <= dirty_to;
       ++p) {
    bufferlist bl(sizeof(*p) * 2);
    p->encode_with_checksum(bl);
    (*km)[p->get_key_name()] = std::move(bl);
  }

  for (auto p = log.log.rbegin();
       p != log.log.rend() &&
	 (p->version >= dirty_from || p->version >= writeout_from) &&
	 p->version >= dirty_to;
       ++p) {
    bufferlist bl(sizeof(*p) * 2);
    p->encode_with_checksum(bl);
    (*km)[p->get_key_name()] = std::move(bl);
  }

  if (log_keys_debug) {
    for (auto i = (*km).begin();
	 i != (*km).end();
	 ++i) {
      if (i->first[0] == '_')
	continue;
      ceph_assert(!log_keys_debug->count(i->first));
      log_keys_debug->insert(i->first);
    }
  }

  // process dups after log_keys_debug is filled, so dups do not
  // end up in that set
  if (dirty_to_dups != eversion_t()) {
    pg_log_dup_t min, dirty_to_dup;
    dirty_to_dup.version = dirty_to_dups;
    ldpp_dout(dpp, 10) << __func__ << " remove dups min=" << min.get_key_name()
		       << " to dirty_to_dup=" << dirty_to_dup.get_key_name() << dendl;
    t.omap_rmkeyrange(
      coll, log_oid,
      min.get_key_name(), dirty_to_dup.get_key_name());
  }
  if (dirty_to_dups != eversion_t::max() && dirty_from_dups != eversion_t::max()) {
    pg_log_dup_t max, dirty_from_dup;
    max.version = eversion_t::max();
    dirty_from_dup.version = dirty_from_dups;
    ldpp_dout(dpp, 10) << __func__ << " remove dups dirty_from_dup="
		       << dirty_from_dup.get_key_name()
		       << " to max=" << max.get_key_name() << dendl;
    t.omap_rmkeyrange(
      coll, log_oid,
      dirty_from_dup.get_key_name(), max.get_key_name());
  }

  ldpp_dout(dpp, 10) << __func__ << " going to encode log.dups.size()="
		     << log.dups.size() << dendl;
  for (const auto& entry : log.dups) {
    if (entry.version > dirty_to_dups)
      break;
    bufferlist bl;
    encode(entry, bl);
    (*km)[entry.get_key_name()] = std::move(bl);
  }
  ldpp_dout(dpp, 10) << __func__ << " 1st round encoded log.dups.size()="
		     << log.dups.size() << dendl;
  for (auto p = log.dups.rbegin();
       p != log.dups.rend() &&
	 (p->version >= dirty_from_dups || p->version >= write_from_dups) &&
	 p->version >= dirty_to_dups;
       ++p) {
    bufferlist bl;
    encode(*p, bl);
    (*km)[p->get_key_name()] = std::move(bl);
  }
  ldpp_dout(dpp, 10) << __func__ << " 2st round encoded log.dups.size()="
		     << log.dups.size() << dendl;

  if (dirty_divergent_priors) {
    ldpp_dout(dpp, 10) << "write_log_and_missing: writing divergent_priors"
		       << dendl;
    encode(divergent_priors, (*km)["divergent_priors"]);
  }
  if (require_rollback) {
    encode(
      log.get_can_rollback_to(),
      (*km)["can_rollback_to"]);
    encode(
      log.get_rollback_info_trimmed_to(),
      (*km)["rollback_info_trimmed_to"]);
  }
  ldpp_dout(dpp, 10) << "end of " << __func__ << dendl;
}

// static
// 先安排删除失效键，再把当前应保留的值填入调用者共享的键值表。
void PGLog::_write_log_and_missing(
  ObjectStore::Transaction& t,
  map<string,bufferlist>* km,
  pg_log_t &log,
  const coll_t& coll, const ghobject_t &log_oid,
  eversion_t dirty_to,
  eversion_t dirty_from,
  eversion_t writeout_from,
  set<eversion_t> &&trimmed,
  set<string> &&trimmed_dups,
  const pg_missing_tracker_t &missing,
  bool touch_log,
  bool require_rollback,
  bool clear_divergent_priors,
  eversion_t dirty_to_dups,
  eversion_t dirty_from_dups,
  eversion_t write_from_dups,
  bool *may_include_deletes_in_missing_dirty, // in/out param
  set<string> *log_keys_debug,
  const DoutPrefixProvider *dpp
  ) {
  ldpp_dout(dpp, 10) << __func__ << " clearing up to " << dirty_to
		     << " dirty_to_dups=" << dirty_to_dups
		     << " dirty_from_dups=" << dirty_from_dups
		     << " write_from_dups=" << write_from_dups
		     << " trimmed_dups.size()=" << trimmed_dups.size() << dendl;
  set<string> to_remove;
  // 摘要已记录完整键名，直接转移到统一的待删集合。
  to_remove.swap(trimmed_dups);
  // 完整日志按版本记账，逐个转换为存储键名。
  for (auto& t : trimmed) {
    string key = t.get_key_name();
    if (log_keys_debug) {
      auto it = log_keys_debug->find(key);
      ceph_assert(it != log_keys_debug->end());
      log_keys_debug->erase(it);
    }
    // 合并两类离散删除，使它们可与已恢复对象的缺失键一起移除。
    to_remove.emplace(std::move(key));
  }
  // 删除意图已转入本轮集合，不再保留版本列表。
  trimmed.clear();

  // 首次写入先在目标集合中确保 pgmeta 对象存在。
  if (touch_log)
    t.touch(coll, log_oid);
  // 非零前缀边界要求清理旧历史，范围删除不含右端点。
  if (dirty_to != eversion_t()) {
    t.omap_rmkeyrange(
      coll, log_oid,
      eversion_t().get_key_name(), dirty_to.get_key_name());
    clear_up_to(log_keys_debug, dirty_to.get_key_name());
  }
  // 前缀已覆盖全表时免去第二次清理，否则从脏后缀起点删除旧分支。
  if (dirty_to != eversion_t::max() && dirty_from != eversion_t::max()) {
    ldpp_dout(dpp, 10) << "write_log_and_missing, clearing from "
		       << dirty_from << dendl;
    t.omap_rmkeyrange(
      coll, log_oid,
      dirty_from.get_key_name(), eversion_t::max().get_key_name());
    clear_after(log_keys_debug, dirty_from.get_key_name());
  }

  // 从最旧端编码到含 dirty_to 的位置，把前缀替换后的有效记录写回。
  for (auto p = log.log.begin();
       p != log.log.end() && p->version <= dirty_to;
       ++p) {
    bufferlist bl(sizeof(*p) * 2);
    // 为每条完整日志附带校验和，供读回时检查。
    p->encode_with_checksum(bl);
    (*km)[p->get_key_name()] = std::move(bl);
  }

  // 反向覆盖待重写或仅需追加的后缀，遇到前缀内部的版本便停止。
  for (auto p = log.log.rbegin();
       p != log.log.rend() &&
	 (p->version >= dirty_from || p->version >= writeout_from) &&
	 p->version >= dirty_to;
       ++p) {
    bufferlist bl(sizeof(*p) * 2);
    // 两次扫描可在边界相遇，同一版本键在表中只保留一份值。
    p->encode_with_checksum(bl);
    (*km)[p->get_key_name()] = std::move(bl);
  }

  if (log_keys_debug) {
    for (auto i = (*km).begin();
	 i != (*km).end();
	 ++i) {
      if (i->first[0] == '_')
	continue;
      ceph_assert(!log_keys_debug->count(i->first));
      log_keys_debug->insert(i->first);
    }
  }

  // process dups after log_keys_debug is filled, so dups do not
  // end up in that set
  // 摘要有单独的键前缀，须用摘要格式构造清理区间。
  if (dirty_to_dups != eversion_t()) {
    pg_log_dup_t min, dirty_to_dup;
    dirty_to_dup.version = dirty_to_dups;
    ldpp_dout(dpp, 10) << __func__ << " remove dups min=" << min.get_key_name()
		       << " to dirty_to_dup=" << dirty_to_dup.get_key_name() << dendl;
    // 只清至上界键之前，随后再填回仍需保留的旧摘要。
    t.omap_rmkeyrange(
      coll, log_oid,
      min.get_key_name(), dirty_to_dup.get_key_name());
  }
  // 未做全范围清理且后缀有变化时，删除起点及之后的过期摘要。
  if (dirty_to_dups != eversion_t::max() && dirty_from_dups != eversion_t::max()) {
    pg_log_dup_t max, dirty_from_dup;
    max.version = eversion_t::max();
    dirty_from_dup.version = dirty_from_dups;
    ldpp_dout(dpp, 10) << __func__ << " remove dups dirty_from_dup="
		       << dirty_from_dup.get_key_name()
		       << " to max=" << max.get_key_name() << dendl;
    // 以最大版本的摘要键为排他上界，避免越入其他元数据。
    t.omap_rmkeyrange(
      coll, log_oid,
      dirty_from_dup.get_key_name(), max.get_key_name());
  }

  ldpp_dout(dpp, 10) << __func__ << " going to encode log.dups.size()="
		     << log.dups.size() << dendl;
  // 从旧端收集需要重写的摘要，越过前缀即停止。
  for (const auto& entry : log.dups) {
    if (entry.version > dirty_to_dups)
      break;
    bufferlist bl;
    // 摘要按自身编码存放，同版本摘要生成相同的存储键。
    encode(entry, bl);
    (*km)[entry.get_key_name()] = std::move(bl);
  }
  ldpp_dout(dpp, 10) << __func__ << " 1st round encoded log.dups.size()="
		     << log.dups.size() << dendl;

  // 从新端补入变动后缀和裁剪新生成的摘要，跳过中部干净区间。
  for (auto p = log.dups.rbegin();
       p != log.dups.rend() &&
	 (p->version >= dirty_from_dups || p->version >= write_from_dups) &&
	 p->version >= dirty_to_dups;
       ++p) {
    bufferlist bl;
    // 若裁剪生成的主请求和附带请求都在本段，逆序赋值会让主请求摘要最后覆盖同一版本键。
    encode(*p, bl);
    (*km)[p->get_key_name()] = std::move(bl);
  }
  ldpp_dout(dpp, 10) << __func__ << " 2st round encoded log.dups.size()="
		     << log.dups.size() << dendl;

  // 旧格式分歧信息已用于重建时，在写入逐对象缺失记录的事务里删除旧键。
  if (clear_divergent_priors) {
    ldpp_dout(dpp, 10) << "write_log_and_missing: writing divergent_priors"
		       << dendl;
    to_remove.insert("divergent_priors");
  }
  // since we encode individual missing items instead of a whole
  // missing set, we need another key to store this bit of state
  // 允许缺失项表示删除的能力单独存键，即使集合为空也能恢复该语义。
  if (*may_include_deletes_in_missing_dirty) {
    (*km)["may_include_deletes_in_missing"] = bufferlist();
    // 标志已放入待写表，本轮之后无需反复编码。
    *may_include_deletes_in_missing_dirty = false;
  }
  // 只遍历跟踪器记下的变动对象，以本轮结束时的状态决定写还是删。
  missing.get_changed(
    [&](const hobject_t &obj) {
      // 对象标识组成稳定键名，需求版本变化时仍覆盖原键。
      string key = string("missing/") + obj.to_str();
      pg_missing_item item;
      // 已恢复或取消需求的对象要删除磁盘上的旧缺失记录。
      if (!missing.is_missing(obj, &item)) {
	to_remove.insert(key);
      } else {
	// 按指定特性编码对象及缺失项，让读端能还原需求、已有版本和删除语义。
	encode(make_pair(obj, item), (*km)[key], CEPH_FEATUREMASK_SERVER_OCTOPUS);
      }
    });
  // 要求回滚的池分别保存可回退下界和已清理回滚资料的进度。
  if (require_rollback) {
    encode(
      log.get_can_rollback_to(),
      (*km)["can_rollback_to"]);
    encode(
      log.get_rollback_info_trimmed_to(),
      (*km)["rollback_info_trimmed_to"]);
  }

  // 有离散删除时才向事务添加批量删除，新增值仍由上层从 km 写入。
  if (!to_remove.empty())
    t.omap_rmkeys(coll, log_oid, to_remove);
  ldpp_dout(dpp, 10) << "end of " << __func__ << dendl;
}

// 切换到可追踪删除的缺失集合时，用本地对象版本重新核对未完成日志。
void PGLog::rebuild_missing_set_with_deletes(
  ObjectStore *store,
  ObjectStore::CollectionHandle& ch,
  const pg_info_t &info)
{
  // save entries not generated from the current log (e.g. added due
  // to repair, EIO handling, or divergent_priors).
  map<hobject_t, pg_missing_item> extra_missing;
  // 先保存不能从当前对象索引重建的缺口，例如修复时额外发现的缺失。
  for (const auto& p : missing.get_items()) {
    // 仅在日志没有该对象的可索引记录时保留原需求。
    if (!log.logged_object(p.first)) {
      dout(20) << __func__ << " extra missing entry: " << p.first
	       << " " << p.second << dendl;
      extra_missing[p.first] = p.second;
    }
  }
  // 清空旧集合后逐项重建，让变化进入增量跟踪。
  missing.clear();

  // go through the log and add items that are not present or older
  // versions on disk, just as if we were reading the log + metadata
  // off disk originally
  set<hobject_t> did;
  // 从最新记录倒查，每个对象仅采用最近一次有效事件。
  for (auto i = log.log.rbegin();
       i != log.log.rend();
       ++i) {
    // 到达连续完成边界后，更早操作无需再检查。
    if (i->version <= info.last_complete)
      break;
    // 回填尚未覆盖的对象、失败操作和已核对对象均跳过。
    if (i->soid > info.last_backfill ||
	i->is_error() ||
	did.find(i->soid) != did.end())
      continue;
    did.insert(i->soid);

    bufferlist bv;
    // 读取本地分片当前对象的版本属性，排除为回滚暂存的旧代对象。
    int r = store->getattr(
      ch,
	ghobject_t(i->soid, ghobject_t::NO_GEN, info.pgid.shard),
	OI_ATTR,
	bv);
    dout(20) << __func__ << " check for log entry: " << *i << " = " << r << dendl;

    // 属性可读时用实际持有的版本作为恢复起点。
    if (r >= 0) {
      object_info_t oi(bv);
      dout(20) << __func__ << " store version = " << oi.version << dendl;
      // 只有落后于日志目标才加入缺失表，删除操作也保留其类型。
      if (oi.version < i->version) {
	missing.add(i->soid, i->version, oi.version, i->is_delete());
      }
    } else {
      // 属性读取返回负值时按无已知版本登记，这里不区分具体错误码。
      missing.add(i->soid, i->version, eversion_t(), i->is_delete());
    }
  }

  // 将日志外的缺失项连同原有版本和删除标志一起补回。
  for (const auto& p : extra_missing) {
    missing.add(p.first, p.second.need, p.second.have, p.second.is_delete());
  }

  // 同时开启内存删除语义并标记下次需要保存该能力。
  set_missing_may_contain_deletes();
}

// Crimson 用 do_with 保持读取器存活，协程把回调收到的临时键值复制到本轮暂存表。
// SeaStore 冲突重试前清空暂存表，遍历成功后才解码建索引，未预期的读错误触发断言。
#ifdef WITH_CRIMSON

namespace {
  struct FuturizedShardStoreLogReader {
    crimson::os::BackendStore store;
    const pg_info_t &info;
    PGLog::IndexedLog &log;
    std::set<std::string>* log_keys_debug = NULL;
    pg_missing_tracker_t &missing;
    const DoutPrefixProvider *dpp;

    eversion_t on_disk_can_rollback_to;
    eversion_t on_disk_rollback_info_trimmed_to;

    std::map<eversion_t, hobject_t> divergent_priors;
    bool must_rebuild = false;
    std::list<pg_log_entry_t> entries;
    std::list<pg_log_dup_t> dups;

    std::optional<std::string> next;

    void process_entry(const auto& key, const auto& value) {
      if (key[0] == '_')
        return;
      //Copy ceph::buffer::list before creating iterator
      auto bl = value;
      auto bp = bl.cbegin();
      if (key == "divergent_priors") {
        decode(divergent_priors, bp);
        ldpp_dout(dpp, 20) << "read_log_and_missing " << divergent_priors.size()
                           << " divergent_priors" << dendl;
        ceph_assert("crimson shouldn't have had divergent_priors" == 0);
      } else if (key == "can_rollback_to") {
        decode(on_disk_can_rollback_to, bp);
      } else if (key == "rollback_info_trimmed_to") {
        decode(on_disk_rollback_info_trimmed_to, bp);
      } else if (key == "may_include_deletes_in_missing") {
        missing.may_include_deletes = true;
      } else if (key.substr(0, 7) == std::string("missing")) {
        hobject_t oid;
        pg_missing_item item;
        decode(oid, bp);
        decode(item, bp);
        if (item.is_delete()) {
          ceph_assert(missing.may_include_deletes);
        }
        missing.add(oid, std::move(item));
      } else if (key.substr(0, 4) == std::string("dup_")) {
        pg_log_dup_t dup;
        decode(dup, bp);
        if (!dups.empty()) {
          ceph_assert(dups.back().version < dup.version);
        }
        dups.push_back(dup);
      } else {
        pg_log_entry_t e;
        e.decode_with_checksum(bp);
        ldpp_dout(dpp, 20) << "read_log_and_missing " << e << dendl;
        if (!entries.empty()) {
          pg_log_entry_t last_e(entries.back());
          ceph_assert(last_e.version.version < e.version.version);
          ceph_assert(last_e.version.epoch <= e.version.epoch);
        }
        entries.push_back(e);
        if (log_keys_debug)
          log_keys_debug->insert(e.get_key_name());
      }
    }

    seastar::future<> read(crimson::os::CollectionRef ch,
                           ghobject_t pgmeta_oid) {
      // will get overridden if recorded
      on_disk_can_rollback_to = info.last_update;
      missing.may_include_deletes = false;

      ObjectStore::omap_iter_seek_t start_from{"", ObjectStore::omap_iter_seek_t::UPPER_BOUND};

      std::map<std::string, ceph::bufferlist> kvs;
      std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
        [&kvs] (std::string_view key, std::string_view value)
      {
	ceph::bufferlist bl;
	bl.append(value);
	kvs[std::string(key)] = std::move(bl);
        return ObjectStore::omap_iter_ret_t::NEXT;
      };
      std::function<ObjectStore::omap_iter_ret_t()> on_conflict =
        [&kvs] ()
      {
	kvs.clear();
	return ObjectStore::omap_iter_ret_t::NEXT;
      };

      co_await crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
	store,
        ch, pgmeta_oid, start_from, callback, 0, on_conflict
      ).safe_then([] (auto ret) {
        ceph_assert (ret == ObjectStore::omap_iter_ret_t::NEXT);
      }).handle_error(
        crimson::os::FuturizedStore::Shard::read_errorator::assert_all("unexpected error")
      );

      for (auto &p : kvs) {
        process_entry(p.first, p.second);
      }

      if (info.pgid.is_no_shard()) {
        // replicated pool pg does not persist this key
        ceph_assert(on_disk_rollback_info_trimmed_to == eversion_t());
        on_disk_rollback_info_trimmed_to = info.last_update;
      }
      log = PGLog::IndexedLog(
        info.last_update,
        info.log_tail,
        on_disk_can_rollback_to,
        on_disk_rollback_info_trimmed_to,
        std::move(entries),
        std::move(dups));
    }
  };
}

seastar::future<> PGLog::read_log_and_missing_crimson(
  crimson::os::BackendStore store,
  crimson::os::CollectionRef ch,
  const pg_info_t &info,
  IndexedLog &log,
  std::set<std::string>* log_keys_debug,
  pg_missing_tracker_t &missing,
  ghobject_t pgmeta_oid,
  const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 20) << "read_log_and_missing coll "
                     << ch->get_cid()
                     << " " << pgmeta_oid << dendl;
  return seastar::do_with(FuturizedShardStoreLogReader{
      store, info, log, log_keys_debug,
      missing, dpp},
    [ch, pgmeta_oid](FuturizedShardStoreLogReader& reader) {
    return reader.read(ch, pgmeta_oid);
  });
}

#endif
