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
#pragma once

#include "common/ceph_context.h"
#include "common/debug.h"
// re-include our assert to clobber boost's
#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "osd_types.h"
#include "os/ObjectStore.h"

#include <iosfwd>
#include <map>
#include <memory>
#include <list>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/unordered/unordered_flat_map.hpp>

#ifdef WITH_CRIMSON
#include <seastar/core/future.hh>
#include "crimson/os/futurized_store.h"
#include "crimson/os/cyanstore/cyan_collection.h"
#endif

/** @name PG Log
 *
 * The pg log serves three primary purposes:
 *
 * 1) improving recovery speed
 *
 * 2) detecting duplicate ops
 *
 * 3) making erasure coded updates safe
 *
 * For (1), the main data type is pg_log_entry_t.  this is indexed in
 * memory by the IndexedLog class - this is where most of the logic
 * surrounding pg log is kept, even though the low level types are in
 * src/osd/osd_types.h
 *
 * (2) uses a type which is a subset of the full log entry, containing
 * just the pieces we need to identify and respond to a duplicate
 * request.
 *
 * As we trim the log, we convert pg_log_entry_t to smaller
 * pg_log_dup_t, and finally remove them once we reach a higher
 * limit. This is controlled by a few options:
 *
 * osd_min_pg_log_entries osd_max_pg_log_entries
 * osd_pg_log_dups_tracked
 *
 * For example, with a min of 100, max of 1000, and dups tracked of
 * 3000, the log entries and dups stored would span the following
 * versions, assuming the current earliest is version 1:
 *
 *   version: 3000 2001 2000 1 [ pg log entries ] [ pg log dups ]
 *
 * after osd_pg_log_trim_min subsequent writes to this PG, the log
 * would be trimmed to look like:
 *
 *   version: 3100 2101 2100 101 [ pg log entries ] [ pg log dups ]
 *
 * (3) means tracking the previous state of an object, so that we can
 * rollback to that prior state if necessary. It's only used for
 * erasure coding. Consider an erasure code of 4+2, for example.
 *
 * This means we split the object into 4 pieces (called shards) and
 * compute 2 parity shards. Each of these shards is stored on a
 * separate OSD. As long as 4 shards are the same version, we can
 * recover the remaining 2 by computation. Imagine during a write, 3
 * of the osds go down and restart, resulting in shards 0,1,2
 * reflecting version A and shards 3,4,5 reflecting version B, after
 * the write.
 *
 * If we had no way to reconstruct version A for another shard, we
 * would have lost the object.
 *
 * The actual data for rollback is stored in a look-aside object and
 * is removed once the EC write commits on all shards. The pg log just
 * stores the versions so we can tell how far we can rollback, and a
 * description of the type of operation for each log entry.  Beyond
 * the pg log, see PGBackend::Trimmer and PGBackend::RollbackVisitor
 * for more details on this.
 *
 * An important implication of this is that although the pg log length
 * is normally bounded, under extreme conditions, with many EC I/Os
 * outstanding, the log may grow beyond that point because we need to
 * keep the rollback information for all outstanding EC I/O.
 *
 * For more on pg log bounds, see where it is calculated in
 * PeeringState::calc_trim_to_aggressive().
 *
 * For more details on how peering uses the pg log, and architectural
 * reasons for its existence, see:
 *
 *   doc/dev/osd_internals/log_based_pg.rst
 *
 */

// 对象索引位表示可按对象找到最新有效日志项。
constexpr auto PGLOG_INDEXED_OBJECTS          = 1 << 0;
// 主请求索引位用于按请求号查询原操作结果。
constexpr auto PGLOG_INDEXED_CALLER_OPS       = 1 << 1;
// 附带请求单独建多值索引，同一请求号可关联多个日志项。
constexpr auto PGLOG_INDEXED_EXTRA_CALLER_OPS = 1 << 2;
// 摘要索引覆盖完整日志被裁掉后仍保留的请求。
constexpr auto PGLOG_INDEXED_DUPS             = 1 << 3;
// 重建全部索引时同时启用这四类映射。
constexpr auto PGLOG_INDEXED_ALL              = PGLOG_INDEXED_OBJECTS 
                                              | PGLOG_INDEXED_CALLER_OPS 
                                              | PGLOG_INDEXED_EXTRA_CALLER_OPS 
                                              | PGLOG_INDEXED_DUPS;

// 每个 PG 用此对象维护日志、缺失集合和下一次事务要写回的变化。
// 经典 OSD 在 PG 锁内协调日志与缺失表的变动，解锁前须把脏状态交给事务。
struct PGLog : DoutPrefixProvider {
  std::ostream& gen_prefix(std::ostream& out) const override {
    return out;
  }
  unsigned get_subsys() const override {
    return static_cast<unsigned>(ceph_subsys_osd);
  }
  CephContext *get_cct() const override {
    return cct;
  }

  // 区分可能只记录部分写入的非主分片，决定追加时允许的回滚边界。
  enum NonPrimary : bool {
    // 普通追加路径要求未应用写入之前的回滚边界与头对齐。
    NonPrimaryFalse = false,
    // 日志稀疏的非主分片允许边界领先实体日志头。
    NonPrimaryTrue = true
  };

  ////////////////////////////// sub classes //////////////////////////////
  // 把日志决策移交给绑定事务的后端，推算远端状态时可不提供处理器。
  struct LogEntryHandler {
    // 按修改描述撤销一条本地分歧写入。
    virtual void rollback(
      const pg_log_entry_t &entry) = 0;
    // 确认该版本不再撤销，释放备份并处理延迟更新。
    virtual void rollforward(
      const pg_log_entry_t &entry) = 0;
    // 为裁掉的历史清理仍附着的回滚资料。
    virtual void trim(
      const pg_log_entry_t &entry) = 0;
    // 清理废弃分支的备份，不向可能仍保留的对象重放 OMAP 修改。
    virtual void trim_after_remove(
      const pg_log_entry_t &entry) = 0;
    // 将不能继续作为恢复基础的对象移除。
    virtual void remove(
      const hobject_t &hoid) = 0;
    // 对丢失删除尝试按版本暂存可能仍存在的对象。
    virtual void try_stash(
      const hobject_t &hoid,
      version_t v) = 0;
    // 用前一日志版本与本次写入范围更新未参与分片的完成区间。
    virtual void partial_write(
        pg_info_t *info,
        eversion_t previous_version,
        const pg_log_entry_t &entry
      ) = 0;
    // 允许经基类指针销毁具体后端处理器。
    virtual ~LogEntryHandler() {}
  };
  // 调用方独占处理器，日志遍历只在调用期间借用它。
  using LogEntryHandlerRef = std::unique_ptr<LogEntryHandler>;

public:
  /**
   * IndexLog - adds in-memory index of the log, by oid.
   * plus some methods to manipulate it all.
   */
  // 在有序历史上维护按需建立的指针索引，以及恢复与回滚清理的独立游标。
  struct IndexedLog : public pg_log_t {
    // 每个对象只指向其最新可索引记录，链表节点的生命周期决定指针有效期。
    mutable boost::unordered_flat_map<
      hobject_t, pg_log_entry_t*, std::hash<hobject_t>> objects;  // ptrs into log.  be careful!
    // 用主请求号直接定位完整答复所在的日志项。
    mutable boost::unordered_flat_map<
      osd_reqid_t, pg_log_entry_t*, std::hash<osd_reqid_t>> caller_ops;
    // 附带请求可重复出现，删除时还要比对节点地址。
    mutable std::unordered_multimap<osd_reqid_t, pg_log_entry_t*> extra_caller_ops;
    // 摘要映射借用 dups 节点，独立于完整日志的请求映射。
    mutable boost::unordered_flat_map<
      osd_reqid_t, pg_log_dup_t*, std::hash<osd_reqid_t>> dup_index;

    // recovery pointers
    // 指向尚未纳入连续完成范围的首项，稀疏历史下还要检查缺失集合。
    std::list<pg_log_entry_t>::iterator complete_to; // not inclusive of referenced item
    // 以版本序号作为恢复扫描下界，零表示从最早需求开始。
    version_t last_requested = 0;               // last object requested by primary

    //
  private:
    // 位图区分尚未建表和已建表但没有命中项，常量查询也可能填充缓存。
    mutable __u16 indexed_data = 0;
    /**
     * rollback_info_trimmed_to_riter points to the first log entry <=
     * rollback_info_trimmed_to
     *
     * It's a reverse_iterator because rend() is a natural representation for
     * tail, and rbegin() works nicely for head.
     */
    // 反向定位不超过清理水位的最近实体项，无此记录时以 rend 代表尾界。
    mempool::osd_pglog::list<pg_log_entry_t>::reverse_iterator
      rollback_info_trimmed_to_riter;

    /*
     * return true if we need to mark the pglog as dirty
     */
    // 单调推进两条回滚水位，并按版本递增顺序处理新越过的条目。
    template <typename F>
    bool advance_can_rollback_to(eversion_t to, F &&f) {
      // 任一水位前移都需要保存元数据，即使区间内没有实际条目。
      bool dirty_log = to > can_rollback_to || to > rollback_info_trimmed_to;
      if (dirty_log) {
	// 只能收紧可回退范围，较旧通知不能重新开放已关闭的区间。
	if (to > can_rollback_to)
	  can_rollback_to = to;

	// 清理水位可能落后于回滚边界，单独判断是否推进。
	if (to > rollback_info_trimmed_to)
	  rollback_info_trimmed_to = to;
      }

      eversion_t previous_version;
      // 没有已清理的实体项时，以逻辑尾界作为首个部分写区间的前驱。
      if (rollback_info_trimmed_to_riter == log.rend()) {
	previous_version = tail;
      } else {
	// 已处理过的最后版本是下一次回调的起点。
	previous_version = rollback_info_trimmed_to_riter->version;
      }
      // 反向迭代器递减会走向更新记录，直到当前日志头。
      while (rollback_info_trimmed_to_riter != log.rbegin()) {
	--rollback_info_trimmed_to_riter;
	// 试探到水位之外时退回最后一项，留待下次推进。
	if (rollback_info_trimmed_to_riter->version > rollback_info_trimmed_to) {
	  ++rollback_info_trimmed_to_riter;
	  break;
	}
	// 在更新前驱前调用处理器，使稀疏版本之间的跨度可见。
	f(*rollback_info_trimmed_to_riter, previous_version);
	previous_version = rollback_info_trimmed_to_riter->version;
      }

      // 返回水位是否改变，供外层决定是否标记待写。
      return dirty_log;
    }

    // 在节点被替换或重排后根据版本重新寻找清理位置。
    void reset_rollback_info_trimmed_to_riter() {
      rollback_info_trimmed_to_riter = log.rbegin();
      // 从最新端跳过仍可能需要回滚资料的后缀。
      while (rollback_info_trimmed_to_riter != log.rend() &&
	     rollback_info_trimmed_to_riter->version > rollback_info_trimmed_to)
	++rollback_info_trimmed_to_riter;
    }

    // indexes objects, caller ops and extra caller ops
  public:
    // 空日志没有待恢复位置，索引留给首次查询建立。
    IndexedLog() :
      complete_to(log.end()),
      last_requested(0),
      indexed_data(0),
      rollback_info_trimmed_to_riter(log.rbegin())
    { }

    // 用已有历史构造时，先让基类接管条目再建立本地游标和索引。
    template <typename... Args>
    explicit IndexedLog(Args&&... args) :
      pg_log_t(std::forward<Args>(args)...),
      complete_to(log.end()),
      last_requested(0),
      indexed_data(0),
      rollback_info_trimmed_to_riter(log.rbegin())
    {
      // 从传入的清理水位定位，不能假定所有旧项均已处理。
      reset_rollback_info_trimmed_to_riter();
      // 为新持有的节点建立四类查询映射。
      index();
    }

    // 复制历史和请求进度，恢复迭代器不沿用源链表位置。
    IndexedLog(const IndexedLog &rhs) :
      pg_log_t(rhs),
      complete_to(log.end()),
      last_requested(rhs.last_requested),
      indexed_data(0),
      rollback_info_trimmed_to_riter(log.rbegin())
    {
      // 根据副本链表定位回滚游标。
      reset_rollback_info_trimmed_to_riter();
      // 只重建源实例已经启用的索引，保留其余索引的惰性行为。
      index(rhs.indexed_data);
    }

    // 在原地址调用复制构造函数，让所有指针重新指向本实例的节点。
    IndexedLog &operator=(const IndexedLog &rhs) {
      // 先销毁旧节点和索引，因此复制来源必须在销毁后仍然有效。
      this->~IndexedLog();
      new (this) IndexedLog(rhs);
      return *this;
    }

    // 裁掉指定版本及以前的回滚资料，并同步部分写进度。
    void trim_rollback_info_to(eversion_t to, pg_info_t *info, LogEntryHandler *h) {
      // 仅访问清理游标新覆盖的条目，避免重复释放旧代。
      advance_can_rollback_to(
	to,
	[&](pg_log_entry_t &entry, eversion_t previous_version) {
	  // 调用后端清理条目的撤销材料。
	  h->trim(entry);
	  // 即使清理本身无操作，也要记录哪些分片跳过了该写入。
	  h->partial_write(info, previous_version, entry);
	});
    }
    // 前滚到目标版本并报告是否需要持久化新水位。
    bool roll_forward_to(eversion_t to, pg_info_t *info, LogEntryHandler *h) {
      // 复用有序扫描，给每个前滚动作提供真实前驱版本。
      return advance_can_rollback_to(
	to,
	[&](pg_log_entry_t &entry, eversion_t previous_version) {
	  // 由后端把该项的清理和延迟更新加入当前事务。
	  h->rollforward(entry);
	  // 用相邻日志版本维护部分写完成范围。
	  h->partial_write(info, previous_version, entry);
	});
    }

    // 回填等场景只推进到头并更新部分写信息，不执行对象前滚。
    void skip_can_rollback_to_to_head(pg_info_t *info, LogEntryHandler *h) {
      advance_can_rollback_to(
	head,
        [&](pg_log_entry_t &entry, eversion_t previous_version) {
	  // 保留分片进度回调，便于以后识别未参与的写入。
	  h->partial_write(info, previous_version, entry);
	});
    }

    // 接管外部历史时只移动水位和游标，不触发任何后端动作。
    void skip_can_rollback_to_to_head() {
      advance_can_rollback_to(head, [&](const pg_log_entry_t &entry,
					eversion_t previous_version) {});
    }

    // 截下新头之后的分歧项并返回给调用方逐对象处理。
    mempool::osd_pglog::list<pg_log_entry_t> rewind_from_head(eversion_t newhead, bool *dirty_log = nullptr) {
      // 基类只按 version 序号切分后缀，随后用含 epoch 的完整版本收缩两条回滚水位。
      auto divergent = pg_log_t::rewind_from_head(newhead, dirty_log);
      // 截断最新端可能露出对象的旧版本，需要重建映射。
      index();
      // 原清理位置可能落在移出的链表内，按收缩后的水位重新找。
      reset_rollback_info_trimmed_to_riter();
      return divergent;
    }

    // 按从旧到新的顺序访问严格晚于给定边界的记录。
    template <typename T>
    void scan_log_after(
      const eversion_t &bound, ///< [in] scan entries > bound
      T &&f) const {
      auto iter = log.rbegin();
      // 先逆序定位边界或尾端，避免遍历更老的前缀。
      while (iter != log.rend() && iter->version > bound)
	++iter;

      while (true) {
	// 走到最新项即结束，空区间不会调用回调。
	if (iter == log.rbegin())
	  break;
	// 先移向更新项再访问，排除边界本身。
	f(*(--iter));
      }
    }

    /****/
    // 用外来日志替换原历史，视传入记录为不可再撤销。
    void claim_log_and_clear_rollback_info(const pg_log_t& o) {
      // we must have already trimmed the old entries
      // 原日志的逻辑清理水位和实体游标都必须已到头。
      ceph_assert(rollback_info_trimmed_to == head);
      ceph_assert(rollback_info_trimmed_to_riter == log.rbegin());

      // 复制外来历史并重新绑定索引指针。
      *this = IndexedLog(o);

      // 跳过传入记录的后端动作，只将回滚边界推进到新头。
      skip_can_rollback_to_to_head();
      // 确保替换后四类索引均可供查询。
      index();
    }

    // 按指定哈希位数分出子日志，父子沿用同一逻辑版本范围。
    void split_out_child(
      pg_t child_pgid,
      unsigned split_bits,
      IndexedLog *target);

    // 拆分后按本 PG 仍保留的最后已清理版本收缩部分写完成区间。
    void split_pwlc(pg_info_t &info) {
      eversion_t previous_version;
      // 若已清理的记录全部分走，只能以尾界作上限。
      if (rollback_info_trimmed_to_riter == log.rend()) {
	previous_version = tail;
      } else {
	// 否则以清理游标所指的实际版本为准。
	previous_version = rollback_info_trimmed_to_riter->version;
      }
      // When a split occurs log entries are divided between the two PGs,
      // this can leave pwlc refering to entries that are no longer in this
      // PG log. Update pwlc so it is not beyond the last entry in the log.
      // Non-primary shards which don't have a full log may rollback pwlc
      // too far, but this will get corrected by the primary shard when
      // activating shards later in peering.
      // 逐个修正分片区间，防止继续引用另一 PG 的进度。
      for (auto & [shard, versionrange] : info.partial_writes_last_complete) {
	auto &&[old_v,  new_v] = versionrange;
	// 右端越界才需回退，保留较早的完成记录。
	if (new_v > previous_version) {
	  new_v = previous_version;
	  // 左端若也越界，则把区间收缩到同一点。
	  if (old_v > new_v) {
	    old_v = new_v;
	  }
	}
      }
    }

    // 清空已完成回滚清理的历史，并复位所有依赖节点的状态。
    void zero() {
      // we must have already trimmed the old entries
      // 两个断言防止直接遗弃尚需后端处理的撤销资料。
      ceph_assert(rollback_info_trimmed_to == head);
      ceph_assert(rollback_info_trimmed_to_riter == log.rbegin());

      // 先解除全部指针引用，再释放基类持有的条目。
      unindex();
      pg_log_t::clear();
      // 重新绑定空表上的反向游标，同时重置恢复扫描。
      rollback_info_trimmed_to_riter = log.rbegin();
      reset_recovery_pointers();
    }
    // 允许直接放弃回滚历史的路径先跳到头，再清空。
    void clear() {
      skip_can_rollback_to_to_head();
      zero();
    }
    // 丢弃上轮恢复位置，以便新一轮按当前缺口重新定位。
    void reset_recovery_pointers() {
      complete_to = log.end();
      last_requested = 0;
    }

    // 查询完整日志中是否有该对象的有效索引项。
    bool logged_object(const hobject_t& oid) const {
      // 首次访问按需构建对象映射，避免只查对象时扫描摘要。
      if (!(indexed_data & PGLOG_INDEXED_OBJECTS)) {
         index_objects();
      }
      return objects.count(oid);
    }

    // 只查完整记录中的主请求及附带请求，不查裁剪后留下的摘要。
    bool logged_req(const osd_reqid_t &r) const {
      // 先建立最常用的主请求索引。
      if (!(indexed_data & PGLOG_INDEXED_CALLER_OPS)) {
        index_caller_ops();
      }
      // 主请求未命中才为附带请求付出建表开销。
      if (!caller_ops.contains(r)) {
        if (!(indexed_data & PGLOG_INDEXED_EXTRA_CALLER_OPS)) {
          index_extra_caller_ops();
        }
        // 多值表中存在任一对应项即可确认该请求出现过。
        return !extra_caller_ops.empty() && extra_caller_ops.count(r) > 0;
      }
      return true;
    }

    // 按主请求、附带请求、去重摘要的顺序查找重发应复用的结果。
    // 经典 PG 先查 projected_log 再查已接收的日志，命中请求号本身不能证明事务已提交。
    bool get_request(
      const osd_reqid_t &r,
      eversion_t *version,
      version_t *user_version,
      int *return_code,
      std::vector<pg_log_op_return_item_t> *op_returns) const
    {
      // 命中时会写出日志版本、用户版本、返回码和子操作结果，调用方需提供有效存储。
      ceph_assert(version);
      ceph_assert(user_version);
      ceph_assert(return_code);
      // 按需补建完整日志的请求索引。
      if (!(indexed_data & PGLOG_INDEXED_CALLER_OPS)) {
        index_caller_ops();
      }
      auto p = caller_ops.find(r);
      // 主请求命中时直接复制原操作的全部答复字段。
      if (p != caller_ops.end()) {
	*version = p->second->version;
	*user_version = p->second->user_version;
	*return_code = p->second->return_code;
	*op_returns = p->second->op_returns;
	return true;
      }

      // warning: we will return *a* request for this reqid, but not
      // necessarily the most recent.
      // 主请求未命中后再加载附带映射，同号记录不保证取最新一条。
      if (!(indexed_data & PGLOG_INDEXED_EXTRA_CALLER_OPS)) {
        index_extra_caller_ops();
      }
      // 跳过空表，只在存在候选时查找所属日志项。
      if (!extra_caller_ops.empty()) {
        auto ep = extra_caller_ops.find(r);
        // 找到所属项还需在附带列表中定位请求自己的下标。
        if (ep != extra_caller_ops.end()) {
	  uint32_t idx = 0;
	  // 下标与独立返回码表对应，不能用请求号直接索引该表。
	  for (auto i = ep->second->extra_reqids.begin();
	       i != ep->second->extra_reqids.end();
	       ++idx, ++i) {
	    // 日志版本来自外层操作，用户版本来自匹配的附带请求。
	    if (i->first == r) {
	      *version = ep->second->version;
	      *user_version = i->second;
	      *return_code = ep->second->return_code;
	      *op_returns = ep->second->op_returns;
	      // 外层操作失败时其错误码优先，否则可用附带请求自己的结果。
	      if (*return_code >= 0) {
	        auto it = ep->second->extra_reqid_return_codes.find(idx);
	        // 独立结果缺省时保留外层返回码。
	        if (it != ep->second->extra_reqid_return_codes.end()) {
		  *return_code = it->second;
	        }
	      }
	      return true;
	    }
	  }
	  // 索引命中却找不到原请求意味着内部映射失配，不能当成新请求执行。
	  ceph_abort_msg("in extra_caller_ops but not extra_reqids");
        }
      }

      // 完整历史查不到时，最后尝试裁剪留下的摘要。
      if (!(indexed_data & PGLOG_INDEXED_DUPS)) {
        index_dups();
      }
      auto q = dup_index.find(r);
      // 命中摘要仍按同一接口返回所保存的结果。
      if (q != dup_index.end()) {
	*version = q->second->version;
	*user_version = q->second->user_version;
	*return_code = q->second->return_code;
	*op_returns = q->second->op_returns;
	return true;
      }

      // 所有保留记录均未命中，无法据此证明该请求从未执行。
      return false;
    }

    // 检查指定版本之后是否有同一对象头或其克隆的日志记录。
    bool has_write_since(const hobject_t &oid, const eversion_t &bound) const {
      // 从新向旧查找，首次越过下界即可排除剩余历史。
      for (auto i = log.rbegin(); i != log.rend(); ++i) {
	if (i->version <= bound)
	  return false;
	// 归一到头对象后比较，快照号不同也可能匹配。
	if (i->soid.get_head() == oid.get_head())
	  return true;
      }
      return false;
    }

    // 从最近记录开始收集指定对象的请求号和用户版本，最多保留 max 项。
    /// get a (bounded) std::list of recent reqids for the given object
    void get_object_reqids(const hobject_t& oid, unsigned max,
			   mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > *pls,
			   mempool::osd_pglog::map<uint32_t, int> *return_codes) const {
       // make sure object is present at least once before we do an
       // O(n) search.
      // 先按需建立对象索引，快速排除完全没有记录的对象。
      if (!(indexed_data & PGLOG_INDEXED_OBJECTS)) {
        index_objects();
      }
      if (objects.count(oid) == 0)
	return;

      // 逆序遍历完整日志，仅提取精确匹配该对象的记录。
      for (auto i = log.rbegin(); i != log.rend(); ++i) {
	if (i->soid == oid) {
	  // 只有可索引请求才把外层请求号加入结果。
	  if (i->reqid_is_indexed()) {
	    // 失败请求按即将插入的位置保存错误码，供缓存层复用。
	    if (i->op == pg_log_entry_t::ERROR) {
	      // propagate op errors to the cache tier's PG log
	      return_codes->emplace(pls->size(), i->return_code);
	    }
	    pls->push_back(std::make_pair(i->reqid, i->user_version));
	  }

	  // 同一条记录的附带请求整体追加，可能一次越过数量上限。
	  pls->insert(pls->end(), i->extra_reqids.begin(), i->extra_reqids.end());
	  // 达到上限后无需继续扫描更旧的操作。
	  if (pls->size() >= max) {
	    if (pls->size() > max) {
	      // 删除批量插入超出的尾部，保留较新的请求。
	      pls->resize(max);
	    }
	    return;
	  }
	}
      }
    }

    // 按位选择需要重建的映射，未选中的缓存保持原状。
    void index(__u16 to_index = PGLOG_INDEXED_ALL) const {
      // if to_index is 0, no need to run any of this code, especially
      // loop below; this can happen with copy constructor for
      // IndexedLog (and indirectly through assignment operator)
      // 空掩码表示源日志尚未启用索引，无需扫描任何节点。
      if (!to_index) return;

      // 重建对象映射时按日志条数预留容量，旧地址全部作废。
      if (to_index & PGLOG_INDEXED_OBJECTS) {
	objects.clear();
	objects.reserve(log.size());
      }
      // 主请求映射独立清空，即使没有对象索引也能单独使用。
      if (to_index & PGLOG_INDEXED_CALLER_OPS) {
	caller_ops.clear();
	caller_ops.reserve(log.size());
      }
      // 附带请求可能一项对应多个编号，清除之前的所有关联。
      if (to_index & PGLOG_INDEXED_EXTRA_CALLER_OPS)
	extra_caller_ops.clear();
      // 摘要索引只依赖去重链表，用该表长度预留空间。
      if (to_index & PGLOG_INDEXED_DUPS) {
	dup_index.clear();
	dup_index.reserve(dups.size());
	// 将请求号指向摘要节点，同号时后访问的节点覆盖先前映射。
	for (auto& i : dups) {
	  dup_index[i.reqid] = const_cast<pg_log_dup_t*>(&i);
	}
      }

      // 三类完整日志索引共用一次扫描，单建摘要无需读取完整记录。
      constexpr __u16 any_log_entry_index =
	PGLOG_INDEXED_OBJECTS |
	PGLOG_INDEXED_CALLER_OPS |
	PGLOG_INDEXED_EXTRA_CALLER_OPS;

      // 只要请求了任一完整日志映射，就从最旧节点开始建表。
      if (to_index & any_log_entry_index) {
	for (auto i = log.begin(); i != log.end(); ++i) {
	  if (to_index & PGLOG_INDEXED_OBJECTS) {
	    // 仅可索引的对象事件才覆盖旧映射，最终留下最新有效项。
	    if (i->object_is_indexed()) {
	      objects[i->soid] = const_cast<pg_log_entry_t*>(&(*i));
	    }
	  }

	  // 主请求索引按自己的有效性规则筛选，和对象索引互不依赖。
	  if (to_index & PGLOG_INDEXED_CALLER_OPS) {
	    if (i->reqid_is_indexed()) {
	      caller_ops[i->reqid] = const_cast<pg_log_entry_t*>(&(*i));
	    }
	  }

	  // 为每个附带编号保存到外层节点的关联，保留同号多次出现的情况。
	  if (to_index & PGLOG_INDEXED_EXTRA_CALLER_OPS) {
	    for (auto j = i->extra_reqids.begin();
		 j != i->extra_reqids.end();
		 ++j) {
	      extra_caller_ops.insert(
		std::make_pair(j->first, const_cast<pg_log_entry_t*>(&(*i))));
	    }
	  }
	}
      }

      // 全部填充后再把本次选择的索引标为可用。
      indexed_data |= to_index;
    }

    // 只补建按对象定位最新事件的映射。
    void index_objects() const {
      index(PGLOG_INDEXED_OBJECTS);
    }

    // 只补建按主请求号定位完整答复的映射。
    void index_caller_ops() const {
      index(PGLOG_INDEXED_CALLER_OPS);
    }

    // 只补建附带请求到外层记录的多值映射。
    void index_extra_caller_ops() const {
      index(PGLOG_INDEXED_EXTRA_CALLER_OPS);
    }

    // 只扫描裁剪后保留的请求摘要。
    void index_dups() const {
      index(PGLOG_INDEXED_DUPS);
    }

    // 将一个地址稳定的节点纳入已经启用的索引，也适用于补入旧历史。
    void index(pg_log_entry_t& e) {
      // 对象映射只收录能代表对象状态的事件。
      if ((indexed_data & PGLOG_INDEXED_OBJECTS) && e.object_is_indexed()) {
        auto [it, inserted] = objects.emplace(e.soid, &e);
        // 补入的历史可能更旧，只有版本更高才能取代已有指针。
        if (!inserted && it->second->version < e.version) {
          it->second = &e;
        }
      }
      // 主请求映射已启用时才增量维护它。
      if (indexed_data & PGLOG_INDEXED_CALLER_OPS) {
	// divergent merge_log indexes new before unindexing old
        // 主请求按插入顺序覆盖同号映射，这里没有对象索引的版本比较。
        if (e.reqid_is_indexed()) {
	  caller_ops[e.reqid] = &e;
        }
      }
      // 仅在附带索引已启用且本项携带请求时逐一插入。
      if ((indexed_data & PGLOG_INDEXED_EXTRA_CALLER_OPS) &&
          !e.extra_reqids.empty()) {
        for (auto j = e.extra_reqids.begin();
	     j != e.extra_reqids.end();
	     ++j) {
	  // 多值表保留其他日志项对同一请求号的映射。
	  extra_caller_ops.insert(std::make_pair(j->first, &e));
        }
      }
    }

    // 批量替换节点前释放所有借用地址，不改变日志本身。
    void unindex() {
      objects.clear();
      caller_ops.clear();
      extra_caller_ops.clear();
      dup_index.clear();
      // 清空有效位以便后续查询按需重新建立映射。
      indexed_data = 0;
    }

    // 仅支持从最旧端逐项撤销索引，删除最新端需要找回此前版本。
    void unindex(const pg_log_entry_t& e) {
      // NOTE: this only works if we remove from the _tail_ of the log!
      // 对象索引已建立时检查它是否仍引用本次裁剪的版本。
      if (indexed_data & PGLOG_INDEXED_OBJECTS) {
	auto it = objects.find(e.soid);
        // 若已指向较新的对象事件则保留映射。
        if (it != objects.end() && it->second->version == e.version)
          objects.erase(it);
      }
      // 仅处理曾有资格进入主请求表的记录。
      if (e.reqid_is_indexed()) {
        if (indexed_data & PGLOG_INDEXED_CALLER_OPS) {
	  auto it = caller_ops.find(e.reqid);
	  // divergent merge_log indexes new before unindexing old
          // 按地址确认归属，避免误删新分支刚建立的同号映射。
          if (it != caller_ops.end() && it->second == &e)
            caller_ops.erase(it);
        }
      }
      // 附带请求需要按编号和节点两层匹配。
      if ((indexed_data & PGLOG_INDEXED_EXTRA_CALLER_OPS) &&
          !e.extra_reqids.empty()) {
        // 逐个取出本项登记的附带请求号。
        for (auto j = e.extra_reqids.begin();
             j != e.extra_reqids.end();
             ++j) {
          // 在同号候选中查找指向待删节点的关联。
          for (auto k = extra_caller_ops.find(j->first);
               k != extra_caller_ops.end() && k->first == j->first;
               ++k) {
            // 只移除匹配项并立即结束内层遍历，避免继续使用失效迭代器。
            if (k->second == &e) {
              extra_caller_ops.erase(k);
              break;
            }
          }
        }
      }
    }

    // 把新生成或合并来的摘要节点加入已启用的请求映射。
    void index(pg_log_dup_t& e) {
      // 尚未建表时留给首次查询统一扫描。
      if (indexed_data & PGLOG_INDEXED_DUPS) {
	dup_index[e.reqid] = &e;
      }
    }

    // 在淘汰摘要节点之前按请求号撤销映射。
    void unindex(const pg_log_dup_t& e) {
      // 不为一次删除专门构建摘要索引。
      if (indexed_data & PGLOG_INDEXED_DUPS) {
	auto i = dup_index.find(e.reqid);
	// 请求号仍有映射才执行删除。
	if (i != dup_index.end()) {
	  dup_index.erase(i);
	}
      }
    }

    // actors
    // 按版本递增追加记录，区分实际应用的更新和只接收历史的路径。
    void add(const pg_log_entry_t& e, enum NonPrimary nonprimary, bool applied, pg_info_t *info, LogEntryHandler *h) {
      // 只接收日志时没有本地撤销资料，旧头之前必须已越过回滚边界。
      if (!applied) {
        // 普通分片要求恰好对齐，稀疏非主分片允许边界更高。
        if (!nonprimary) {
          ceph_assert(get_can_rollback_to() == head);
        } else {
          ceph_assert(get_can_rollback_to() >= head);
        }
      }

      // make sure our buffers don't pin bigger buffers
      // 收紧修改描述引用的缓冲区，避免小日志项长期占用整块大缓冲。
      e.mod_desc.trim_bl();

      // add to log
      // 先复制进自有链表，后续索引都指向副本。
      log.push_back(e);

      // riter previously pointed to the previous entry
      // 原反向游标若以 end 为基准，追加后会指到新项，须移回原位置。
      if (rollback_info_trimmed_to_riter == log.rbegin())
	++rollback_info_trimmed_to_riter;

      // 除完整版本递增外，跨 epoch 也不能复用非零头之后的旧序号。
      ceph_assert(e.version > head);
      ceph_assert(head.version == 0 || e.version.version > head.version);
      // 新条目成为逻辑头，再同步已建立的各类索引。
      head = e.version;

      // to our index
      // 递增追加保证该项是此对象最新的可索引状态。
      if ((indexed_data & PGLOG_INDEXED_OBJECTS) && e.object_is_indexed()) {
        objects[e.soid] = &(log.back());
      }
      // 仅把具备请求标识的操作写入已启用的主请求表。
      if (indexed_data & PGLOG_INDEXED_CALLER_OPS) {
        if (e.reqid_is_indexed()) {
	  caller_ops[e.reqid] = &(log.back());
        }
      }

      // 为每个附带请求登记新节点地址，供独立重发时查询。
      if ((indexed_data & PGLOG_INDEXED_EXTRA_CALLER_OPS) &&
          !e.extra_reqids.empty()) {
        for (auto j = e.extra_reqids.begin();
	     j != e.extra_reqids.end();
	     ++j) {
	  extra_caller_ops.insert(std::make_pair(j->first, &(log.back())));
        }
      }

      // 未在本地应用时跳过新项的撤销区间，但仍更新部分写完成信息。
      if (!applied) {
	skip_can_rollback_to_to_head(info, h);
      }
    } // add

    // nonprimary and applied must either both be provided or neither. If
    // neither is provided applied = true and the nonprimary is irrelevant.
    // 已应用记录可走简化入口，无需调用部分写处理器。
    void add(const pg_log_entry_t& e) {
      add(e, NonPrimaryFalse, true, nullptr, nullptr);
    }

    // 裁到给定版本，将完整日志删除集、摘要删除集和最早摘要写点回传给调用者。
    void trim(
      CephContext* cct,
      eversion_t s,
      std::set<eversion_t> *trimmed,
      std::set<std::string>* trimmed_dups,
      eversion_t *write_from_dups,
      bool migration_src = false);

    std::ostream& print(std::ostream& out) const;
  }; // IndexedLog


protected:
  //////////////////// data members ////////////////////

  // 按对象保存需要和已有的版本，同时跟踪增量写回涉及的对象。
  pg_missing_tracker_t missing;
  // 持有有序日志、去重摘要和指向其节点的查询与恢复状态。
  IndexedLog  log;

  // 前缀重写的最高版本，零表示没有待改旧前缀。
  eversion_t dirty_to;         ///< must clear/writeout all keys <= dirty_to
  // 后缀清除重写的最低版本，最大值表示无此范围。
  eversion_t dirty_from;       ///< must clear/writeout all keys >= dirty_from
  // 从该版本开始只需补写新增键，不要求先清除旧后缀。
  eversion_t writeout_from;    ///< must writout keys >= writeout_from
  // 裁剪时零散移除的完整日志版本，写出时再转为键名。
  std::set<eversion_t> trimmed;     ///< must clear keys in trimmed
  // 摘要前缀需重写到的版本，和完整日志边界独立。
  eversion_t dirty_to_dups;    ///< must clear/writeout all dups <= dirty_to_dups
  // 摘要后缀需清除并重写的起点，默认最大版本。
  eversion_t dirty_from_dups;  ///< must clear/writeout all dups >= dirty_from_dups
  // 裁剪生成新摘要时记录最早需要写出的版本。
  eversion_t write_from_dups;  ///< must write keys >= write_from_dups
  // 淘汰的摘要按完整存储键名登记，便于直接批量删除。
  std::set<std::string> trimmed_dups;    ///< must clear keys in trimmed_dups
  // 借用 OSD 上下文读取裁剪窗口和每批清理上限。
  CephContext *cct;
  bool pg_log_debug;
  /// Log is clean on [dirty_to, dirty_from)
  // 记录是否已安排过元数据对象的创建，清除后下次写需要 touch。
  bool touched_log;
  // 即使无条目增删，单独移动回滚边界也会置脏。
  bool dirty_log;
  // 旧格式重建后随下一次写回删除遗留键，此标志本身不参与 is_dirty 判断。
  bool clear_divergent_priors;
  // 删除语义需要独立持久化，不能仅靠当前缺失项推断。
  bool may_include_deletes_in_missing_dirty = false;

  // 前缀多次变动取最大终点，覆盖所有尚未写出的旧历史。
  void mark_dirty_to(eversion_t to) {
    if (to > dirty_to)
      dirty_to = to;
  }
  // 后缀多次替换取最早切点，确保旧分支没有残留。
  void mark_dirty_from(eversion_t from) {
    if (from < dirty_from)
      dirty_from = from;
  }
  // 连续追加只记最低新增版本，一次反向扫描即可写全。
  void mark_writeout_from(eversion_t from) {
    if (from < writeout_from)
      writeout_from = from;
  }
  // 摘要前缀向较高版本扩展时提高其写回上界。
  void mark_dirty_to_dups(eversion_t to) {
    if (to > dirty_to_dups)
      dirty_to_dups = to;
  }
  // 合并或去除摘要后缀时保留最早受影响的版本。
  void mark_dirty_from_dups(eversion_t from) {
    if (from < dirty_from_dups)
      dirty_from_dups = from;
  }
public:
  // 尚未安排创建或任一变更待写时，调用方都须准备事务。
  bool needs_write() const {
    return !touched_log || is_dirty();
  }

  // 综合检查水位、两类范围、离散删除以及缺失项和格式标志的变化。
  bool is_dirty() const {
    return dirty_log ||
      (dirty_to != eversion_t()) ||
      (dirty_from != eversion_t::max()) ||
      (writeout_from != eversion_t::max()) ||
      !(trimmed.empty()) ||
      !missing.is_clean() ||
      !(trimmed_dups.empty()) ||
      (dirty_to_dups != eversion_t()) ||
      (dirty_from_dups != eversion_t::max()) ||
      (write_from_dups != eversion_t::max()) ||
      may_include_deletes_in_missing_dirty;
  }

  // 把两类键的重写范围扩大到全部版本，并要求重新确保对象存在。
  void mark_log_for_rewrite() {
    mark_dirty_to(eversion_t::max());
    mark_dirty_from(eversion_t());
    // 摘要有独立键空间，完整日志的范围删除不会覆盖它。
    mark_dirty_to_dups(eversion_t::max());
    mark_dirty_from_dups(eversion_t());
    touched_log = false;
  }
  // 供调用者判断缺失表的删除能力是否还待编码。
  bool get_may_include_deletes_in_missing_dirty() const {
    return may_include_deletes_in_missing_dirty;
  }
protected:

  /// DEBUG
  std::set<std::string> log_keys_debug;
  static void clear_after(std::set<std::string> *log_keys_debug, const std::string &lb) {
    if (!log_keys_debug)
      return;
    for (auto i = log_keys_debug->lower_bound(lb);
	 i != log_keys_debug->end();
	 log_keys_debug->erase(i++));
  }
  static void clear_up_to(std::set<std::string> *log_keys_debug, const std::string &ub) {
    if (!log_keys_debug)
      return;
    for (auto i = log_keys_debug->begin();
	 i != log_keys_debug->end() && *i < ub;
	 log_keys_debug->erase(i++));
  }

  void check();
  // 已交出本轮增量后重置内存记账，不能作为事务提交完成信号。
  void undirty() {
    // 用零和最大版本恢复空的前后缀范围。
    dirty_to = eversion_t();
    dirty_from = eversion_t::max();
    // 下一轮可以复用已安排创建的元数据对象。
    touched_log = true;
    dirty_log = false;
    // 写出后或显式放弃历史时，下一轮都从空的删除集合开始。
    trimmed.clear();
    trimmed_dups.clear();
    writeout_from = eversion_t::max();
    check();
    // 只清除缺失变动跟踪，实际待恢复对象仍在集合里。
    missing.flush();
    // 摘要的前后缀和追加起点也要独立复位。
    dirty_to_dups = eversion_t();
    dirty_from_dups = eversion_t::max();
    write_from_dups = eversion_t::max();
  }
public:

  // 新实例尚未触及存储，所有后缀起点使用最大版本以表示无待写记录。
  // cppcheck-suppress noExplicitConstructor
  PGLog(CephContext *cct) :
    dirty_from(eversion_t::max()),
    writeout_from(eversion_t::max()),
    dirty_from_dups(eversion_t::max()),
    write_from_dups(eversion_t::max()),
    cct(cct),
    pg_log_debug(!(cct && !(cct->_conf->osd_debug_pg_log_writeout))),
    touched_log(false),
    dirty_log(false),
    clear_divergent_priors(false)
  { }

  // 重新回填时撤销现有缺失判断，日志仍保留。
  void reset_backfill();

  // 清除日志、索引及缺失状态，不在此接口删除存储对象。
  void clear();

  //////////////////// get or std::set missing ////////////////////

  // 返回本 PG 缺失跟踪器的只读视图。
  const pg_missing_tracker_t& get_missing() const { return missing; }

  // 登记对象所需版本、已知本地版本以及目标是否为删除。
  void missing_add(const hobject_t& oid, eversion_t need, eversion_t have, bool is_delete=false) {
    missing.add(oid, need, have, is_delete);
  }

  // 按池布局和分片参与情况把下一条日志事件反映到缺失表。
  void missing_add_next_entry(const pg_log_entry_t& e, const pg_pool_t &pool, shard_id_t shard) {
    missing.add_next_event(e, pool, shard);
  }

  //////////////////// get or std::set log ////////////////////

  // 借用带索引的当前历史，节点可能随裁剪和回退失效。
  const IndexedLog &get_log() const { return log; }

  // 读取已裁去历史的上界，保留区间不含该版本。
  const eversion_t &get_tail() const { return log.tail; }

  // 只改逻辑尾界，实体裁剪和 PG 信息同步由调用路径负责。
  void set_tail(eversion_t tail) { log.tail = tail; }

  // 返回逻辑更新上界，拆分后末项可能早于此版本。
  const eversion_t &get_head() const { return log.head; }

  // 单独设置逻辑头，调用者需保证与现有历史相容。
  void set_head(eversion_t head) { log.head = head; }

  // 保存下一轮按需求版本扫描恢复对象的起始序号。
  void set_last_requested(version_t last_requested) {
    log.last_requested = last_requested;
  }

  // 批量变更完成后重建全部查询索引。
  void index() { log.index(); }

  // 解除对旧链表节点的引用，为拆分或合并做准备。
  void unindex() { log.unindex(); }

  // 登记追加区间并把分片角色和应用状态交给索引层。
  void add(const pg_log_entry_t& e, enum NonPrimary nonprimary, bool applied, pg_info_t *info, LogEntryHandler *h) {
    // 在头版本变化前把本次追加纳入待写后缀。
    mark_writeout_from(e.version);
    // 未应用的条目可能借助处理器同步部分写进度。
    log.add(e, nonprimary, applied, info, h);
  }

  // 普通已应用写入沿用相同的增量记账路径。
  void add(const pg_log_entry_t& e) {
    add(e, NonPrimaryFalse, true, nullptr, nullptr);
  }

  // 新一轮恢复前同时清空完成游标和请求进度。
  void reset_recovery_pointers() { log.reset_recovery_pointers(); }

  // 将整个 PG 元数据对象的移除交给调用者事务。
  static void clear_info_log(
    spg_t pgid,
    ObjectStore::Transaction *t);

  // 仅在目标越过旧尾界时裁剪，异步状态影响完成检查，迁移源状态影响摘要保留。
  void trim(
    eversion_t trim_to,
    pg_info_t &info,
    bool transaction_applied = true,
    bool async = false,
    bool migration_src = false);

  // 前滚到指定版本，只有水位发生变化才要求额外写回。
  void roll_forward_to(
    eversion_t roll_forward_to,
    pg_info_t *info,
    LogEntryHandler *h) {
    // 由索引层依次调用后端处理器，再根据返回值登记水位变化。
    if (log.roll_forward_to(
	  roll_forward_to,
	  info,
	  h))
      dirty_log = true;
  }

  // 查询仍允许回退到的最低版本，等于该版本的操作已不能撤销。
  eversion_t get_can_rollback_to() const {
    return log.get_can_rollback_to();
  }

  // 将当前头以内的所有待前滚记录交给处理器。
  void roll_forward(pg_info_t *info, LogEntryHandler *h) {
    roll_forward_to(
      log.head,
      info,
      h);
  }

  // 回填时跳过对象前滚，仍维护未参与部分写的分片进度。
  void skip_rollforward(pg_info_t *info, LogEntryHandler *h) {
    // Update pwlc during backfill
    log.skip_can_rollback_to_to_head(info, h);
  }

  //////////////////// get or std::set log & missing ////////////////////

  // 回填改用外部历史前，先处置原日志尚未清理的回滚资料。
  void reset_backfill_claim_log(const pg_log_t &o, pg_info_t *info, LogEntryHandler *h) {
    // 旧节点被替换后将无法再通过描述找到备份对象。
    log.trim_rollback_info_to(log.head, info, h);
    // 新历史只作为对齐依据，不能假定本地有对应撤销材料。
    log.claim_log_and_clear_rollback_info(o);
    // 清除基于旧日志推导的缺失项。
    missing.clear();
    // 两类历史都已整体替换，下一次事务必须覆盖原键空间。
    mark_dirty_to(eversion_t::max());
    mark_dirty_to_dups(eversion_t::max());
  }

  // 按相同的哈希规则划分历史和缺失项，父子分别登记完整重写。
  void split_into(
      pg_t child_pgid,
      unsigned split_bits,
      PGLog *opg_log) {
    // 先拆分日志节点并重建两边索引。
    log.split_out_child(child_pgid, split_bits, &opg_log->log);
    // 缺失对象必须随对应日志归入同一子 PG。
    missing.split_into(child_pgid, split_bits, &(opg_log->missing));
    // 子 PG 需要写出新得到的完整历史及摘要。
    opg_log->mark_dirty_to(eversion_t::max());
    opg_log->mark_dirty_to_dups(eversion_t::max());
    // 父 PG 重写时也要去掉移走的历史键。
    mark_dirty_to(eversion_t::max());
    mark_dirty_to_dups(eversion_t::max());
    // 即使子集合暂时为空，也要继承并持久化允许删除的语义。
    if (missing.may_include_deletes) {
      opg_log->set_missing_may_contain_deletes();
    }
  }

  // 父子分别依据各自拆分后的日志修正部分写区间。
  void split_pwlc(pg_info_t &info) {
    log.split_pwlc(info);
  }

  // 合并 PG 时将日志区间收至共同更新点，汇总各来源的去重记录。
  void merge_from(
    const std::vector<PGLog*>& sources,
    eversion_t last_update) {
    // 清除目标上的旧索引和缺口，避免继续引用合并前的历史。
    unindex();
    missing.clear();

    std::vector<pg_log_t*> slogs;
    // 收集各来源的基类日志视图，供底层统一按版本排序摘要。
    for (auto s : sources) {
      slogs.push_back(&s->log);
    }
    // 基类清空完整条目并将头尾和两条回滚水位设为 last_update。
    log.merge_from(slogs, last_update);

    // 为重新排列的摘要节点建立请求映射。
    index();

    // 合并改变整个键空间，不能只按新增后缀写回。
    mark_log_for_rewrite();
  }

  // 对已满足需求的恢复结果销账，并沿连续完成的日志前缀推进进度。
  void recover_got(hobject_t oid, eversion_t v, pg_info_t &info) {
    // 只有对象仍缺失且返回版本不低于当前 need 时才接受，旧结果不能消除新缺口。
    if (missing.is_missing(oid, v)) {
      // 同时删除对象映射和按需求版本排列的反向索引。
      missing.got(oid, v);
      // 以销账后的集合大小更新本地缺失计数。
      info.stats.stats.sum.num_objects_missing = missing.num_missing();

      const bool missing_empty = missing.get_items().empty();

      // raise last_complete?
      // 此处只改内存进度，经典 OSD 随后将 last_complete 和 epoch 存入提交回调。
      // 回调重新取得 PG 锁后，若 PG 已删除或保存的 epoch 早于最近重置，就不更新 last_complete_ondisk。
      // 最后一项恢复后直接追到逻辑头，无需日志中恰好存在该版本。
      if (missing_empty) {
	log.complete_to = log.log.end();
	info.last_complete = info.last_update;
      }
      // 剩余最早需求是连续完成进度不能跨过的界限。
      auto oldest_need = missing.get_oldest_need();
      // 从此前暂停的位置继续扫描，避免每恢复一个对象就重走整个前缀。
      while (log.complete_to != log.log.end()) {
	// 遇到等于或晚于最早缺口的记录就停在该项。
	if (oldest_need <= log.complete_to->version)
	  break;
        /* If optimizations are enabled, then this might be a partial log. In
         * this case, it is possible to complete all objects before missing
         * objects are all recovered (since we are recovering to a later
         * version). Here we refuse to move last_complete beyond the last
         * entry of the log until all missing have been recovered.
         */
        // 稀疏日志即使已走到最后一项，只要仍有缺口就不能把游标推到末端。
        if (!missing_empty &&
            !log.log.empty() &&
            log.complete_to->version == log.log.back().version)
          break;
	// 只提高完成版本，已确认的进度不能被更早记录拉低。
	if (info.last_complete < log.complete_to->version)
	  info.last_complete = log.complete_to->version;
	++log.complete_to;
      }
    }

    // 即使重复结果没有销账，调用者也应已将回滚边界推进到恢复版本。
    ceph_assert(log.get_can_rollback_to() >= v);
  }

  // 根据最早缺口重建恢复游标，允许调用者只定位而不改 PG 信息。
  void reset_complete_to(pg_info_t *info, bool ec_optimizations_enabled) {
    // 从本地最早保留项开始，按需求版本寻找第一个不能确认为完成的位置。
    log.complete_to = log.log.begin();
    auto oldest_need = missing.get_oldest_need();
    // 空表没有可解引用的记录，直接转入完成边界处理。
    if (log.complete_to != log.log.end())
    {
      // 零版本表示没有最早需求，非零时才跳过已完成前缀。
      if (oldest_need != eversion_t()) {
        // 严格早于缺口的记录可以越过，等于需求的记录仍须等待。
        while (log.complete_to->version < oldest_need) {
          ++log.complete_to;
          // partial writes allow a shard which did not participate in a write to
          // have a missing version that is newer that the most recent log entry
          // 部分写可能使需求晚于所有本地项，此时退回末项以保留未完成状态。
          if (log.complete_to == log.log.end()) {
            // keep complete_to one entry behind the end of the log to stop
            // code incorrectly using it to deduce that recovery has completed
            --log.complete_to;
            break;
          }
          ceph_assert(log.complete_to != log.log.end());
        }
      }
    }
    // 丢失删除路径只需恢复游标，空指针表示保留原 last_complete。
    if (!info)
      return;
    // 停在首项或日志为空时，无法从前一条记录取得完成版本。
    if (log.complete_to == log.log.begin()) {
      // partial writes use last complete to track shards that did not
      // participate in a write - do not reset it unnecessarily
      // 普通布局保守归零，优化布局尽量保留未参与写入的进度。
      if (!ec_optimizations_enabled) {
	info->last_complete = eversion_t();
      // 仅当现有进度已经覆盖缺口时才退到同一 epoch 下的前一序号。
      } else if ((oldest_need != eversion_t()) &&
		 info->last_complete >= oldest_need) {
	info->last_complete = eversion_t(oldest_need.epoch,
					 oldest_need.version - 1);
      }
    } else {
      // 临时后移取出最后一条已完成版本，再回到首个待检查位置。
      --log.complete_to;
      info->last_complete = log.complete_to->version;
      ++log.complete_to;
    }
  }

  // 激活仍有缺失的 PG 时重建连续完成边界，并从头调度恢复。
  void activate_not_complete(pg_info_t &info, bool ec_optimizations_enabled) {
    reset_complete_to(&info, ec_optimizations_enabled);
    log.last_requested = 0;
  }

  // 在主端估算副本回退后的信息和缺失集合，不修改本地权威日志。
  void proc_replica_log(pg_info_t &oinfo,
			const pg_log_t &olog,
			pg_missing_t& omissing, pg_shard_t from,
			const pg_shard_t &to,
                        bool ec_optimizations_enabled,
                        const pg_pool_t &pool) const;

  // 同时启用删除项并安排将这项语义写入 pgmeta。
  void set_missing_may_contain_deletes() {
    missing.may_include_deletes = true;
    may_include_deletes_in_missing_dirty = true;
  }

  // 依据对象属性重建允许包含删除的缺失表，保留日志之外的缺口。
  void rebuild_missing_set_with_deletes(ObjectStore *store,
					ObjectStore::CollectionHandle& ch,
					const pg_info_t &info);

protected:
  // 把分歧后缀按对象拆成独立的版本链，消费输入链表。
  static void split_by_object(
    mempool::osd_pglog::list<pg_log_entry_t> &entries,
    std::map<hobject_t, mempool::osd_pglog::list<pg_log_entry_t>> *out_entries) {
    // 每轮取最老剩余项，保证各对象内仍按版本递增。
    while (!entries.empty()) {
      auto &out_list = (*out_entries)[entries.front().soid];
      // 直接把节点接到目标链末端，无需复制修改描述。
      out_list.splice(out_list.end(), entries, entries.begin());
    }
  }

  /**
   * _merge_object_divergent_entries
   *
   * There are 5 distinct cases:
   * 1) There is a more recent update: in this case we assume we adjusted the
   *    store and missing during merge_log
   * 2) The first entry in the divergent sequence is a create.  This might
   *    either be because the object is a clone or because prior_version is
   *    eversion_t().  In this case the object does not exist and we must
   *    adjust missing and the store to match.
   * 3) We are currently missing the object.  In this case, we adjust the
   *    missing to our prior_version taking care to add a divergent_prior
   *    if necessary
   * 4) We can rollback all of the entries.  In this case, we do so using
   *    the rollbacker and return -- the object does not go into missing.
   * 5) We cannot rollback at least 1 of the entries.  In this case, we
   *    clear the object out of the store and add a missing entry at
   *    prior_version taking care to add a divergent_prior if
   *    necessary.
   */
  // 以对象为单位选择保留新需求、撤销创建、修订缺口、逆序回滚或整对象恢复。
  template <typename missing_type>
  static void _merge_object_divergent_entries(
    const IndexedLog &log,               ///< [in] log to merge against
    const hobject_t &hoid,               ///< [in] object we are merging
    const mempool::osd_pglog::list<pg_log_entry_t> &orig_entries, ///< [in] entries for hoid to merge
    const pg_info_t &info,              ///< [in] info for merging entries
    eversion_t olog_can_rollback_to,     ///< [in] rollback boundary of input InedexedLog
    missing_type &missing,               ///< [in,out] missing to adjust, use
    LogEntryHandler *rollbacker,         ///< [in] optional rollbacker object
    bool ec_optimizations_enabled,       ///< [in] relax asserts for allow_ec_optimzations pools
    shard_id_t orig_rel_shard,               ///< [in] Which shard has orig_entries
    const DoutPrefixProvider *dpp        ///< [in] logging provider
    ) {
    ldpp_dout(dpp, 20) << __func__ << ": merging hoid " << hoid
                       << " entries: " << orig_entries << dendl;

    // 超出回填进度的对象由后续回填覆盖，不能根据这段历史调整本地副本。
    if (hoid > info.last_backfill) {
      ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid << " after last_backfill"
                         << dendl;
      return;
    }

    // entries is non-empty
    // 按对象分组后每组至少含一条记录，但可能全部是失败操作。
    ceph_assert(!orig_entries.empty());
    // strip out and ignore ERROR entries
    // 另存实际改写当前分片的记录，只有这些操作需要物理回滚。
    mempool::osd_pglog::list<pg_log_entry_t> entries;
    // 跟踪上一条非错误事件版本，包括跳过该分片的部分写。
    eversion_t last;
    bool seen_non_error = false;
    // 用可选值区分尚未发现有效前驱和前驱确实为零的创建操作。
    std::optional<eversion_t> prior_version_opt;
    // 正序检查同一对象的版本链，记录分歧开始前应恢复到的版本。
    for (auto i = orig_entries.begin();
         i != orig_entries.end();
         ++i) {
      // all entries are on hoid
      // 不同对象的前驱无可比性，先验证分组结果。
      ceph_assert(i->soid == hoid);
      // did not see error entries before this entry and this entry is not error
      // then this entry is the first non error entry
      // 前导失败记录不构成对象版本，首个有效事件可从组外版本起步。
      bool first_non_error = ! seen_non_error && ! i->is_error();
      if (! i->is_error() ) {
        // see a non error entry now
        seen_non_error = true;
      }

      // No need to check the first entry since it prior_version is unavailable
      // in the std::list
      // No need to check if the prior_version is the minimal version
      // No need to check the first non-error entry since the leading error
      // entries are not its prior version
      // 有可比前驱时才检查版本衔接，重新创建允许从零开始。
      if (i != orig_entries.begin() && i->prior_version != eversion_t() &&
          ! first_non_error) {
        // in increasing order of version
        // 后续事件的版本必须在上一有效版本之后。
        ceph_assert(i->version > last);
        // prior_version correct (unless it is an ERROR entry)
        // 优化布局可能省略未参与的写入，前驱可比上条本地记录更新。
        if (ec_optimizations_enabled) {
          // With partial writes prior_verson may be > last because of
          // skipped log entries
          ceph_assert(i->prior_version >= last || i->is_error());
        } else {
          // 完整日志的非错误事件必须准确接续上一版本。
          ceph_assert(i->prior_version == last || i->is_error());
        }
      }
      // 错误事件不改变数据，也不推进有效版本链。
      if (i->is_error()) {
        ldpp_dout(dpp, 20) << __func__ << ": ignoring " << *i << dendl;
      // 写入限定了其他相对分片时，本分片没有对应的撤销动作。
      } else if (!i->written_shards.empty() && !i->written_shards.contains(orig_rel_shard)) {
        ldpp_dout(dpp, 20) << __func__ << ": ignoring partial write " << *i << dendl;
        // 仍需推进逻辑版本并保存首个非错误事件的前驱。
        last = i->version;
        if (!prior_version_opt) {
          prior_version_opt = i->prior_version;
        }
      } else {
        ldpp_dout(dpp, 20) << __func__ << ": keeping " << *i << dendl;
        // 第一次看到有效前驱时固定恢复目标，后续更新不能覆盖它。
        if (!prior_version_opt) {
          prior_version_opt = i->prior_version;
        }
        // 将实际涉及本分片的修改按原顺序保留，供逆序撤销。
        entries.push_back(*i);
        last = i->version;
      }
    }
    // 整组只有错误记录，不需要回滚对象或修改缺失表。
    if (!prior_version_opt) {
      ldpp_dout(dpp, 10) << __func__ << ": no non-ERROR entries" << dendl;
      return;
    }

    bool object_not_in_store = false;

    ceph_assert(prior_version_opt);
    // 即使所有部分写都跳过本分片，仍可从逻辑前驱判断旧需求。
    eversion_t prior_version = *prior_version_opt;
    eversion_t first_divergent_update;
    eversion_t last_divergent_update;

    // 只在存在实际落到本分片的写入时取首末分歧版本。
    if (!entries.empty()) {
      first_divergent_update = entries.begin()->version;
      last_divergent_update = entries.rbegin()->version;
      // 最后一次是删除且本地没有待恢复需求时，可省去重复删除。
      object_not_in_store =
        !missing.is_missing(hoid) &&
        entries.rbegin()->is_delete();
    }

    ldpp_dout(dpp, 10) << __func__ << ": hoid " << " object_not_in_store: "
                       << object_not_in_store << dendl;
    ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                       << " prior_version: " << prior_version
                       << " first_divergent_update: " << first_divergent_update
                       << " last_divergent_update: " << last_divergent_update
                       << dendl;

    // 查询截断并按需补入新历史后的最新对象状态。
    auto objiter = log.objects.find(hoid);
    // 若分歧写均跳过本分片且已有更新记录，保留合入新历史时建立的需求。
    if (objiter != log.objects.end() && entries.empty() &&
        objiter->second->version > last) {
      /// Case 1) where every divergent entry is a partial write that
      /// skipped this shard (last is the newest of them). They left the
      /// object here untouched, and merge_log already updated missing for
      /// the newer entries: rolling missing back to prior_version (Case 2
      /// or 3) would lose that update.
      ldpp_dout(dpp, 10) << __func__ << ": more recent entry found: "
                         << *objiter->second << ", already merged, and no"
                         << " divergent entry wrote this shard" << dendl;
      return;
    }
    // 有实际分歧写时，先判断目标日志中是否已有覆盖它的新状态。
    if (objiter != log.objects.end() && !entries.empty() &&
        objiter->second->version >= first_divergent_update) {
      /// Case 1)
      ldpp_dout(dpp, 10) << __func__ << ": more recent entry found: "
                         << *objiter->second << ", already merged" << dendl;

      // 覆盖分支必须晚于整段分歧，不能夹在待撤销操作之间。
      ceph_assert(objiter->second->version > last_divergent_update);

      // ensure missing has been updated appropriately
      // 更新或需要跟踪的删除应由前面的追加阶段反映到缺失表。
      if (objiter->second->is_update() ||
          (missing.may_include_deletes && objiter->second->is_delete())) {
        // 稀疏分片可以没有本地缺口，但已有需求不能落后于权威项。
        if (ec_optimizations_enabled) {
          // relax the assert for partial writes. The log may not contain any
          // updates for this object, in which case the object will not be in
          // the missing list. If it is in the missing list, then the need version
          // had better be higher or equal to the log version
          ceph_assert(!missing.is_missing(hoid) ||
                      missing.get_items().at(hoid).need >= objiter->second->version);
        } else {
          // 完整日志要求目标版本与缺失需求严格一致。
          ceph_assert(missing.is_missing(hoid) &&
                      missing.get_items().at(hoid).need == objiter->second->version);
        }
      } else {
        // 无需追踪的删除不应留下待恢复对象。
        ceph_assert(!missing.is_missing(hoid));
      }
      // 废弃分支上的现有版本不能用作增量恢复基础，将已有版本清零。
      missing.revise_have(hoid, eversion_t());
      // 将待恢复范围扩大到整个对象，避免复用分歧数据。
      missing.mark_fully_dirty(hoid);
      // 只有实际修改本地状态时才提供后端处理器。
      if (rollbacker) {
        // 末次删除已经生效时无需再次移除对象。
        if (!object_not_in_store) {
          rollbacker->remove(hoid);
        }
        // 逐项回收旧分支备份，禁止把其延迟 OMAP 更新写入新状态。
        for (auto &&i: entries) {
          rollbacker->trim_after_remove(i);
        }
      }
      return;
    }

    ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                       << " has no more recent entries in log" << dendl;
    // 零前驱或首项为克隆意味着分歧前没有此对象，退回时应去掉它。
    if (prior_version == eversion_t() || (!entries.empty() && entries.front().is_clone())) {
      /// Case 2)
      ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                         << " prior_version or op type indicates creation,"
                         << " deleting"
                         << dendl;
      // 撤销创建也取消为该对象登记的恢复需求。
      if (missing.is_missing(hoid))
        missing.rm(missing.get_items().find(hoid));
      // 本地路径还需处理磁盘对象及分歧操作留下的备份。
      if (rollbacker) {
        // 若删除尚未生效，则将移除动作加入当前事务。
        if (!object_not_in_store) {
          rollbacker->remove(hoid);
        }
        // 不再保留对象内容，仅按每项描述回收暂存数据。
        for (auto &&i: entries) {
          rollbacker->trim_after_remove(i);
        }
      }
      return;
    }

    // 已有缺口时先用 have 判断是否已持有分歧前的版本。
    if (missing.is_missing(hoid)) {
      /// Case 3)
      ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                         << " missing, " << missing.get_items().at(hoid)
                         << " adjusting" << dendl;

      // 当前持有的内容正好满足回退目标，直接撤销恢复需求。
      if (missing.get_items().at(hoid).have == prior_version) {
        ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                           << " missing.have is prior_version " << prior_version
                           << " removing from missing" << dendl;
        missing.rm(missing.get_items().find(hoid));
      } else {
        ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                           << " missing.have is " << missing.get_items().at(hoid).have
                           << ", adjusting" << dendl;
        // 保留 have，把 need 改回前驱版本并标记全对象待恢复，不能沿用分歧写的干净区间。
        missing.revise_need(hoid, prior_version, false);
        if (prior_version <= info.log_tail) {
          ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                             << " prior_version " << prior_version
                             << " <= info.log_tail "
                             << info.log_tail << dendl;
        }
      }
      // 有后端时只清理分歧项的备份，保留已有数据供恢复。
      if (rollbacker) {
        for (auto &&i: entries) {
          rollbacker->trim_after_remove(i);
        }
      }
      return;
    }

    ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                       << " must be rolled back or recovered,"
                       << " attempting to rollback"
                       << dendl;
    // 先检查整条链，防止执行到一半才发现更早操作不能撤销。
    bool can_rollback = true;
    // We are going to make an important decision based on the
    // olog_can_rollback_to value we have received, better known it.
    ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                       << " olog_can_rollback_to: "
                       << olog_can_rollback_to << dendl;
    /// Distinguish between 4) and 5)
    // 从最新改动向前检查，任一项失败就停止尝试整链回滚。
    for (auto i = entries.rbegin(); i != entries.rend(); ++i) {
      // 既要有撤销描述，版本也必须严格高于截断前的回滚下界。
      if (!i->can_rollback() || i->version <= olog_can_rollback_to) {
        ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid << " cannot rollback "
                           << *i << dendl;
        can_rollback = false;
        break;
      }
    }

    // 整链都可撤销时不新增缺失项，空链也无需操作对象。
    if (can_rollback) {
      /// Case 4)
      // 从最新写入反向还原，确保每一步都作用在对应的后继状态上。
      for (auto i = entries.rbegin(); i != entries.rend(); ++i) {
        ceph_assert(i->can_rollback() && i->version > olog_can_rollback_to);
        ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                           << " rolling back " << *i << dendl;
        // 推演远端时只判断可行性，本地才将实际回滚交给后端。
        if (rollbacker)
          rollbacker->rollback(*i);
      }
      ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                         << " rolled back" << dendl;
      return;
    } else {
      /// Case 5)
      ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid << " cannot roll back, "
                         << "removing and adding to missing" << dendl;
      // 无法完整撤销时丢弃不可信内容，远端推演则只登记恢复需求。
      if (rollbacker) {
        // 分歧删除已使对象不存在时略过重复删除。
        if (!object_not_in_store)
          rollbacker->remove(hoid);
        // 逐条释放撤销材料，避免遗留无用的旧代对象。
        for (auto &&i: entries) {
          rollbacker->trim_after_remove(i);
        }
      }
      // 以分歧前版本为 need、零为 have，要求重新取回对象内容。
      missing.add(hoid, prior_version, eversion_t(), false);
      if (prior_version <= info.log_tail) {
        ldpp_dout(dpp, 10) << __func__ << ": hoid " << hoid
                           << " prior_version " << prior_version
                           << " <= info.log_tail "
                           << info.log_tail << dendl;
      }
    }
  }

  // 本地合并和远端推演共用分组逻辑，由可空处理器决定是否安排存储变更。
  /// Merge all entries using above
  template <typename missing_type>
  static void _merge_divergent_entries(
    const IndexedLog &log,               ///< [in] log to merge against
    mempool::osd_pglog::list<pg_log_entry_t> &entries,       ///< [in] entries to merge
    const pg_info_t &oinfo,              ///< [in] info for merging entries
    eversion_t olog_can_rollback_to,     ///< [in] rollback boundary of input IndexedLog
    missing_type &omissing,              ///< [in,out] missing to adjust, use
    LogEntryHandler *rollbacker,         ///< [in] optional rollbacker object
    bool ec_optimizations_enabled,       ///< [in] relax asserts for allow_ec_optimzations pools
    shard_id_t orig_rel_shard,           ///< [in] Which relative shard is this (for detecting partial writes)
    const DoutPrefixProvider *dpp        ///< [in] logging provider
    ) {
    std::map<hobject_t, mempool::osd_pglog::list<pg_log_entry_t> > split;
    // 消费输入后每组都有独立前驱，可分别决定恢复方式。
    split_by_object(entries, &split);
    // 遍历全部受影响对象，一个对象无法回滚不妨碍其他对象单独回滚。
    for (auto i = split.begin(); i != split.end(); ++i) {
      // 每组都用截断前的原始回滚边界和产生分歧记录的相对分片号。
      _merge_object_divergent_entries(
	log,
	i->first,
	i->second,
	oinfo,
	olog_can_rollback_to,
	omissing,
	rollbacker,
	ec_optimizations_enabled,
        orig_rel_shard,
	dpp);
    }
  }

  /**
   * Exists for use in TestPGLog for simply testing single divergent log
   * cases
   */
  void merge_old_entry(
    ObjectStore::Transaction& t,
    const pg_log_entry_t& oe,
    const pg_info_t& info,
    LogEntryHandler *rollbacker) {
    mempool::osd_pglog::list<pg_log_entry_t> entries;
    entries.push_back(oe);
    _merge_object_divergent_entries(
      log,
      oe.soid,
      entries,
      info,
      log.get_can_rollback_to(),
      missing,
      rollbacker,
      false, // not allow_ec_optimizations pool
      shard_id_t(0), // Test doesn't care about this value.
      this);
  }

  // 合并去重窗口并报告是否需要保存变化。
  bool merge_log_dups(const pg_log_t& olog);

public:

  // 截短本地历史，按原回滚边界修正缺失表并通知调用者保存 PG 信息。
  void rewind_divergent_log(eversion_t newhead,
                            pg_info_t &info,
                            LogEntryHandler *rollbacker,
                            bool &dirty_info,
                            bool &dirty_big_info,
			    bool ec_optimizations_enabled,
                            const pg_shard_t &shard,
                            const pg_pool_t &pool);

  // 接收已选定的权威日志，要求版本范围重叠，允许消费对端链表。
  void merge_log(pg_info_t &oinfo,
		 pg_log_t&& olog,
		 pg_shard_t from,
		 pg_info_t &info,
		 const pg_pool_t &pool,
		 pg_shard_t to,
		 LogEntryHandler *rollbacker,
		 bool &dirty_info, bool &dirty_big_info,
		 bool ec_optimizations_enabled);

  // 按顺序推进缺失集合，可选地追加真实日志和安排删除，返回统计是否可能失效。
  template <typename missing_type>
  static bool append_log_entries_update_missing(
    const hobject_t &last_backfill,
    const mempool::osd_pglog::list<pg_log_entry_t> &entries,
    bool maintain_rollback,
    IndexedLog *log,
    missing_type &missing,
    LogEntryHandler *rollbacker,
    const pg_pool_t &pool,
    shard_id_t shard,
    const DoutPrefixProvider *dpp) {
    bool invalidate_stats = false;
    // 仅在确有本地目标和输入时检查追加区间不能覆盖旧头。
    if (log && !entries.empty()) {
      ceph_assert(log->head < entries.begin()->version);
    }
    // 每轮先记录历史，再按回填范围判断该事件是否影响对象恢复。
    for (auto p = entries.begin(); p != entries.end(); ++p) {
      // 任一非错误事件即可能改变统计，后续错误不能将其复位。
      invalidate_stats = invalidate_stats || !p->is_error();
      // 推算对端缺口时可以省略日志目标，避免改动本地历史。
      if (log) {
	ldpp_dout(dpp, 20) << "update missing, append " << *p << dendl;
	// 即使是失败请求也要保留记录，以便对重发返回原错误。
	log->add(*p);
      }
      // 回填边界之外的对象和没有实际改动的错误记录都不进入恢复判断。
      if (p->soid <= last_backfill &&
	  !p->is_error()) {
	// 支持删除项时由跟踪器推进需求，跳过下面的直接删除和暂存路径。
	// 非主分片未参与部分写且此前无缺口时可以跳过，已有缺口仍须更新 need。
	if (missing.may_include_deletes) {
	  missing.add_next_event(*p, pool, shard);
	} else {
	  // 旧语义下删除会消除该版本覆盖的缺口，无需等待恢复删除。
	  if (p->is_delete()) {
	    missing.rm(p->soid, p->version);
	  } else {
	    // 非删除事件根据分片参与情况推进需求版本。
	    missing.add_next_event(*p, pool, shard);
	  }
	  // 只有实际操作本地对象时才安排以下存储动作。
	  if (rollbacker) {
	    // hack to match PG::mark_all_unfound_lost
	    // 要求保留撤销能力的丢失删除尝试把可能存在的对象暂存到对应代。
	    if (maintain_rollback && p->is_lost_delete() && p->can_rollback()) {
	      rollbacker->try_stash(p->soid, p->version.version);
	    // 其余删除直接移除，不为合入的权威历史建立新备份。
	    } else if (p->is_delete()) {
	      rollbacker->remove(p->soid);
	    }
	  }
	}
      }
    }
    // 调用者据此决定是否让原统计失效，空批次或全错误批次返回假。
    return invalidate_stats;
  }
  // 将新条目追加到本地，旧缺失格式下允许暂存可回滚的丢失删除，并登记写回起点。
  bool append_new_log_entries(
    const hobject_t &last_backfill,
    const mempool::osd_pglog::list<pg_log_entry_t> &entries,
    pg_info_t *info,
    LogEntryHandler *rollbacker,
    const pg_pool_t &pool,
    shard_id_t shard,
    bool ec_optimizations_enabled) {
    // 传入本地日志和缺失跟踪器，让二者按同一事件顺序前进。
    bool invalidate_stats = append_log_entries_update_missing(
      last_backfill,
      entries,
      true,
      &log,
      missing,
      rollbacker,
      pool,
      shard,
      this);
    // 空批次没有起写版本，也不需要调整恢复位置。
    if (!entries.empty()) {
      // 用首项版本覆盖整批待追加的后缀。
      mark_writeout_from(entries.begin()->version);
      // 首次登记丢失删除时整批同类，检查首项即可识别直接排队恢复的路径。
      if (entries.begin()->is_lost_delete()) {
	// hack: since lost deletes queue recovery directly, and don't
	// go through activate_not_complete() again, our complete_to
	// iterator may still point at log.end(). Reset it to point
	// before these new lost_delete entries.  This only occurs
	// when lost+delete entries are initially added, which is
	// always in a std::list of solely lost_delete entries, so it is
	// sufficient to check whether the first entry is a
	// lost_delete
	// 丢失删除直接排队恢复，不再经过激活流程，须在这里把游标从末端移回待检查区间。
	reset_complete_to(nullptr, ec_optimizations_enabled);
      }
    }
    return invalidate_stats;
  }

  // 把删除加入事务，把待写值返回到共享映射，调用者负责写键并排队。
  void write_log_and_missing(
    ObjectStore::Transaction& t,
    std::map<std::string,ceph::buffer::list> *km,
    const coll_t& coll,
    const ghobject_t &log_oid,
    bool require_rollback);

  static void write_log_and_missing_wo_missing(
    ObjectStore::Transaction& t,
    std::map<std::string,ceph::buffer::list>* km,
    pg_log_t &log,
    const coll_t& coll,
    const ghobject_t &log_oid, std::map<eversion_t, hobject_t> &divergent_priors,
    bool require_rollback,
    const DoutPrefixProvider *dpp = nullptr);

  static void write_log_and_missing(
    ObjectStore::Transaction& t,
    std::map<std::string,ceph::buffer::list>* km,
    pg_log_t &log,
    const coll_t& coll,
    const ghobject_t &log_oid,
    const pg_missing_tracker_t &missing,
    bool require_rollback,
    bool *rebuilt_missing_set_with_deletes,
    const DoutPrefixProvider *dpp = nullptr);

  static void _write_log_and_missing_wo_missing(
    ObjectStore::Transaction& t,
    std::map<std::string,ceph::buffer::list>* km,
    pg_log_t &log,
    const coll_t& coll, const ghobject_t &log_oid,
    std::map<eversion_t, hobject_t> &divergent_priors,
    eversion_t dirty_to,
    eversion_t dirty_from,
    eversion_t writeout_from,
    bool dirty_divergent_priors,
    bool touch_log,
    bool require_rollback,
    eversion_t dirty_to_dups,
    eversion_t dirty_from_dups,
    eversion_t write_from_dups,
    std::set<std::string> *log_keys_debug,
    const DoutPrefixProvider *dpp = nullptr
    );

  // 消费离散删除集合，按两组脏区间编码日志与摘要，并合并逐对象缺失变更。
  static void _write_log_and_missing(
    ObjectStore::Transaction& t,
    std::map<std::string,ceph::buffer::list>* km,
    pg_log_t &log,
    const coll_t& coll, const ghobject_t &log_oid,
    eversion_t dirty_to,
    eversion_t dirty_from,
    eversion_t writeout_from,
    std::set<eversion_t> &&trimmed,
    std::set<std::string> &&trimmed_dups,
    const pg_missing_tracker_t &missing,
    bool touch_log,
    bool require_rollback,
    bool clear_divergent_priors,
    eversion_t dirty_to_dups,
    eversion_t dirty_from_dups,
    eversion_t write_from_dups,
    bool *may_include_deletes_in_missing_dirty,
    std::set<std::string> *log_keys_debug,
    const DoutPrefixProvider *dpp = nullptr
    );

  // 从 PG 元数据对象读入本实例的历史和缺失状态，保留旧格式清理请求。
  void read_log_and_missing(
    ObjectStore *store,
    ObjectStore::CollectionHandle& ch,
    ghobject_t pgmeta_oid,
    const pg_info_t &info,
    std::ostringstream &oss,
    bool tolerate_divergent_missing_log,
    bool ec_optimizations_enabled, // Relax asserts for partial writes
    bool debug_verify_stored_missing = false,
    const pg_pool_t *pool = nullptr
    ) {
    // 将成员作为输出传给通用读取器，池布局用于解释部分写分片号。
    return read_log_and_missing(
      cct, store, ch, pgmeta_oid, info,
      log, missing, oss,
      tolerate_divergent_missing_log,
      ec_optimizations_enabled,
      &clear_divergent_priors,
      this,
      (pg_log_debug ? &log_keys_debug : nullptr),
      debug_verify_stored_missing,
      pool);
  }

  // 按键类型还原日志和缺失表，遇到旧版分歧映射时再用对象属性重建需求。
  template <typename missing_type>
  static void read_log_and_missing(
    CephContext *cct,
    ObjectStore *store,
    ObjectStore::CollectionHandle &ch,
    ghobject_t pgmeta_oid,
    const pg_info_t &info,
    IndexedLog &log,
    missing_type &missing,
    std::ostringstream &oss,
    bool tolerate_divergent_missing_log,
    bool ec_optimizations_enabled, // Relax asserts for partial writes
    bool *clear_divergent_priors = nullptr,
    const DoutPrefixProvider *dpp = nullptr,
    std::set<std::string> *log_keys_debug = nullptr,
    bool debug_verify_stored_missing = false,
    const pg_pool_t *pool = nullptr
    ) {
    ldpp_dout(dpp, 10) << "read_log_and_missing coll " << ch->cid
		       << " " << pgmeta_oid << dendl;
    size_t total_dups = 0;

    // legacy?
    struct stat st;
    // 先确认元数据对象存在，当前格式只使用其 OMAP，数据区应为空。
    int r = store->stat(ch, pgmeta_oid, &st);
    ceph_assert(r == 0);
    ceph_assert(st.st_size == 0);

    // will get overridden below if it had been recorded
    // 未记录回滚边界时保守地禁止撤销现有历史。
    eversion_t on_disk_can_rollback_to = info.last_update;
    // 清理进度单独解码，缺省先从零版本开始。
    eversion_t on_disk_rollback_info_trimmed_to = eversion_t();
    // 暂存旧格式里按前驱版本记录的对象，用于补足已裁出日志的需求。
    std::map<eversion_t, hobject_t> divergent_priors;
    // 只有读到旧格式标志才强制从对象状态重建。
    bool must_rebuild = false;
    // 缺省按不含删除的格式解释，直到读到能力键。
    missing.may_include_deletes = false;
    // 分开积累完整记录和去重摘要，待所有边界读齐后统一建索引。
    std::list<pg_log_entry_t> entries;
    std::list<pg_log_dup_t> dups;
    const auto NUM_DUPS_WARN_THRESHOLD = 2*cct->_conf->osd_pg_log_dups_tracked;
    // 从最小键起按序扫描，回调返回 NEXT 表示继续读取。
    store->omap_iterate(
      ch, pgmeta_oid, ObjectStore::omap_iter_seek_t::min_lower_bound(),
      [&, NUM_DUPS_WARN_THRESHOLD]
      (std::string_view key, std::string_view value) mutable {
        using ceph::decode;
	// non-log pgmeta_oid keys are prefixed with _; skip those
	// 下划线开头的是同一元数据对象中的其他 PG 信息。
	if (key[0] == '_') {
	  return ObjectStore::omap_iter_ret_t::NEXT;
	}
	ceph::bufferlist bl;
	// 复制当前值再解码，避免依赖迭代器提供的临时视图。
	bl.append(value);
	// memcopy the value. this is paranoia but no regression since
	// get_omap_iterator. it could fixed with buffer::create_static()
	auto bp = bl.cbegin();
	// 即使旧分歧映射为空，键的存在也指示旧格式。
	if (key == "divergent_priors") {
	  decode(divergent_priors, bp);
	  ldpp_dout(dpp, 20) << "read_log_and_missing " << divergent_priors.size()
			     << " divergent_priors" << dendl;
	  // 旧格式要实际生成缺失记录，不能只核对已保存的条目。
	  must_rebuild = true;
	  debug_verify_stored_missing = false;
	// 读取允许回退到的最低版本，覆盖默认的日志头。
	} else if (key == "can_rollback_to") {
	  decode(on_disk_can_rollback_to, bp);
	// 恢复上次已释放撤销材料的位置，避免重复清理。
	} else if (key == "rollback_info_trimmed_to") {
	  decode(on_disk_rollback_info_trimmed_to, bp);
	// 能力键只看是否存在，后续缺失项才可以表示待删除。
	} else if (key == "may_include_deletes_in_missing") {
	  missing.may_include_deletes = true;
	// 每个缺失键的值同时保存对象标识和版本需求。
	} else if (key.starts_with("missing")) {
	  hobject_t oid;
	  pg_missing_item item;
	  decode(oid, bp);
	  decode(item, bp);
          ldpp_dout(dpp, 20) << "read_log_and_missing " << item << dendl;
	  // 删除项必须有对应格式标志，否则读出的状态不一致。
	  if (item.is_delete()) {
	    ceph_assert(missing.may_include_deletes);
	  }
	  // 用统一入口重建对象映射及按 need 排列的反向索引。
	  missing.add(oid, std::move(item));
	// 摘要键独立解码，不参与完整日志的校验和及顺序检查。
	} else if (key.starts_with("dup_")) {
	  ++total_dups;
	  pg_log_dup_t dup;
	  decode(dup, bp);
	  // 磁盘摘要按版本键排列，读出的版本必须严格递增。
	  if (!dups.empty()) {
	    ceph_assert(dups.back().version < dup.version);
	  }
	  if (dups.size() == NUM_DUPS_WARN_THRESHOLD) {
	    ldpp_dout(dpp, 0) << "read_log_and_missing WARN num of dups exceeded "
			      << NUM_DUPS_WARN_THRESHOLD << "."
			      << " You can be hit by THE DUPS BUG"
			      << " https://tracker.ceph.com/issues/53729."
			      << " Consider ceph-objectstore-tool --op trim-pg-log-dups"
			      << dendl;
	  }
	  // 不在读路径截断摘要，后续裁剪按批次回收。
	  dups.push_back(dup);
	} else {
	  pg_log_entry_t e;
	  // 剩余键按完整日志解释，校验内容后才接入历史。
	  e.decode_with_checksum(bp);
	  ldpp_dout(dpp, 20) << "read_log_and_missing " << e << dendl;
	  // 对照前项检查序号严格增加且 epoch 不倒退，允许序号有间隔。
	  if (!entries.empty()) {
	    pg_log_entry_t last_e(entries.back());
	    ceph_assert(last_e.version.version < e.version.version);
	    ceph_assert(last_e.version.epoch <= e.version.epoch);
	  }
	  // 保持存储键顺序，供后续逆序查找对象最新状态。
	  entries.push_back(e);
	  if (log_keys_debug)
	    log_keys_debug->insert(e.get_key_name());
	}
	return ObjectStore::omap_iter_ret_t::NEXT;
      });
    // 复制池不持久化回滚清理位置，按全部已处理恢复到头。
    if (info.pgid.is_no_shard()) {
      // replicated pool pg does not persist this key
      ceph_assert(on_disk_rollback_info_trimmed_to == eversion_t());
      on_disk_rollback_info_trimmed_to = info.last_update;
    }
    // 逻辑头尾取自 PG 信息，不能从可能为空或稀疏的实体列表推断。
    log = IndexedLog(
      info.last_update,
      info.log_tail,
      on_disk_can_rollback_to,
      on_disk_rollback_info_trimmed_to,
      std::move(entries),
      std::move(dups));

    // 常规格式可直接使用已读缺失表，只有旧格式或显式核对才重扫对象。
    if (must_rebuild || debug_verify_stored_missing) {
      // build missing
      // 旧格式仅在更新尚未全部完成时进入重建扫描。
      if (debug_verify_stored_missing || info.last_complete < info.last_update) {
	ldpp_dout(dpp, 10)
	  << "read_log_and_missing checking for missing items over interval ("
	  << info.last_complete
	  << "," << info.last_update << "]" << dendl;

	// 按对象去重，确保较旧日志不能覆盖最新有效事件的结论。
	std::set<hobject_t> did;
	std::set<hobject_t> checked;
	std::set<hobject_t> skipped;
        // written_shards holds relative shard ids, so convert before testing it.
        // Without a pool (the offline tools) assume a single zone, where the
        // relative and absolute ids are the same.
        // 参与写入的集合用相对分片号，提供池时先从实际分片号转换。
        const shard_id_t written_shard = pool ?
          pool->get_relative_shard(info.pgid.shard) : info.pgid.shard;
	// 此处逆查全部保留项，不在 last_complete 处停止，后面的旧前驱映射才按该界限截断。
	for (auto i = log.log.rbegin(); i != log.log.rend(); ++i) {
	  // 回填范围之外的对象尚不由本地日志恢复。
	  if (i->soid > info.last_backfill)
	    continue;
	  // 失败操作没有改变对象版本，继续找更早的有效项。
	  if (i->is_error())
	    continue;
          // 当前分片未参与的部分写不消耗该对象的检查机会。
          if (!i->is_written_shard(written_shard)) {
	    // optimized EC - partial write that this shard didn't participate in
	    ceph_assert(ec_optimizations_enabled);
	    continue;
	  }
	  // 首次命中本分片有效事件后忽略同对象的更早记录。
	  if (did.count(i->soid)) continue;
	  did.insert(i->soid);

	  // 旧语义的删除无需恢复，仍要阻止此前的写入重新生成缺口。
	  if (!missing.may_include_deletes && i->is_delete())
	    continue;

	  ceph::buffer::list bv;
	  // 读取当前代对象的版本属性，排除同名回滚备份。
	  int r = store->getattr(
	    ch,
	    ghobject_t(i->soid, ghobject_t::NO_GEN, info.pgid.shard),
	    OI_ATTR,
	    bv);
	  // 有属性时比较实际版本与最近一次应写入本分片的版本。
	  if (r >= 0) {
	    object_info_t oi(bv);
	    // 落后于日志才需要为该对象恢复缺失状态。
	    if (oi.version < i->version) {
	      ldpp_dout(dpp, 15) << "read_log_and_missing  missing " << *i
                           << " (have " << oi.version << ")"
                           << " clean_regions " << i->clean_regions << dendl;

	      if (debug_verify_stored_missing) {
		auto miter = missing.get_items().find(i->soid);
		ceph_assert(miter != missing.get_items().end());
		// the 'have' version is reset if an object is deleted,
		// then created again
		if (ec_optimizations_enabled) {
		  // non-primary shards in an optimized pool may not have updates
		  // because of partial writes, which may result in oi.version being
		  // less than have
		  ceph_assert(miter->second.need >= i->version);
		  ceph_assert(miter->second.have >= oi.version || miter->second.have == eversion_t());
		} else {
		  ceph_assert(miter->second.need == i->version);
		  ceph_assert(miter->second.have == oi.version || miter->second.have == eversion_t());
		}
		checked.insert(i->soid);
	      } else {
		// 重建路径记录实际已有版本，以便恢复时识别可用的旧内容。
		missing.add(i->soid, i->version, oi.version, i->is_delete());
	      }
	    }
	  } else {
	    ldpp_dout(dpp, 15) << "read_log_and_missing  missing " << *i << dendl;
	    if (debug_verify_stored_missing) {
	      auto miter = missing.get_items().find(i->soid);
	      if (i->is_delete()) {
		ceph_assert(miter == missing.get_items().end() ||
		       (miter->second.need == i->version &&
			miter->second.have == eversion_t()));
	      } else {
		ceph_assert(miter != missing.get_items().end());
		if (ec_optimizations_enabled) {
		  // Optimized pools do not store log entries for shards that
		  // did not participate in the write, however missing entries
		  // are calculated from full log so may be for a newer version
		  // that the latest log entry
		  ceph_assert(miter->second.need >= i->version);
		} else {
		  ceph_assert(miter->second.need == i->version);
		}
		ceph_assert(miter->second.have == eversion_t());
	      }
	      checked.insert(i->soid);
	    } else {
	      // 读取属性失败时以零版本作为未知的本地起点，同时保留删除语义。
	      missing.add(i->soid, i->version, eversion_t(), i->is_delete());
	    }
	  }
	}
	if (debug_verify_stored_missing) {
	  for (auto &&i: missing.get_items()) {
	    if (checked.count(i.first))
	      continue;
	    if (i.first > info.last_backfill) {
	      ldpp_dout(dpp, -1) << __func__ << ": invalid missing std::set entry "
				<< "found before last_backfill: "
				<< i.first << " " << i.second
				<< " last_backfill = " << info.last_backfill
				<< dendl;
	      ceph_abort_msg("invalid missing std::set entry found");
	    }
	    ceph::buffer::list bv;
	    int r = store->getattr(
	      ch,
	      ghobject_t(i.first, ghobject_t::NO_GEN, info.pgid.shard),
	      OI_ATTR,
	      bv);
	    if (r >= 0) {
	      object_info_t oi(bv);
	      ceph_assert(oi.version == i.second.have || eversion_t() == i.second.have);
	    } else {
	      ceph_assert(i.second.is_delete() || eversion_t() == i.second.have);
	    }
	  }
	} else {
	  ceph_assert(must_rebuild);
	  // 按前驱版本从新到旧补查旧格式分歧映射中没有日志覆盖的对象。
	  for (auto i = divergent_priors.rbegin();
	       i != divergent_priors.rend();
	       ++i) {
	    // 已连续完成的版本不再产生需求，余下更旧记录可一起跳过。
	    if (i->first <= info.last_complete) break;
	    // 仍须遵守本地回填边界。
	    if (i->second > info.last_backfill)
	      continue;
	    // 现有日志或更新的前驱记录已解释该对象时不再重复判断。
	    if (did.count(i->second)) continue;
	    did.insert(i->second);
	    ceph::buffer::list bv;
	    // 读取本分片当前对象，核对是否已经恢复到映射指定版本。
	    int r = store->getattr(
	      ch,
	      ghobject_t(i->second, ghobject_t::NO_GEN, info.pgid.shard),
	      OI_ATTR,
	      bv);
	    // 能读到属性时需要验证旧映射是否仍适用于磁盘上的对象。
	    if (r >= 0) {
	      object_info_t oi(bv);
	      /**
		 * 1) we see this entry in the divergent priors mapping
		 * 2) we didn't see an entry for this object in the log
		 *
		 * From 1 & 2 we know that either the object does not exist
		 * or it is at the version specified in the divergent_priors
		 * map since the object would have been deleted atomically
		 * with the addition of the divergent_priors entry, an older
		 * version would not have been recovered, and a newer version
		 * would show up in the log above.
		 */
	      /**
		 * Unfortunately the assessment above is incorrect because of
		 * http://tracker.ceph.com/issues/17916 (we were incorrectly
		 * not removing the divergent_priors std::set from disk state!),
		 * so let's check that.
		 */
	      // 仅当允许兼容旧残留且磁盘版本更高时，容忍过时的前驱记录。
	      if (oi.version > i->first && tolerate_divergent_missing_log) {
		ldpp_dout(dpp, 0) << "read_log divergent_priors entry (" << *i
				  << ") inconsistent with disk state (" <<  oi
				  << "), assuming it is tracker.ceph.com/issues/17916"
				  << dendl;
	      } else {
		// 其余情形必须精确匹配，磁盘版本更低也不会被容错开关放过。
		ceph_assert(oi.version == i->first);
	      }
	    } else {
	      ldpp_dout(dpp, 15) << "read_log_and_missing  missing " << *i << dendl;
	      // 读不到属性时按前驱版本登记内容恢复需求，已有版本置零。
	      missing.add(i->second, i->first, eversion_t(), false);
	    }
	  }
	}
	// 若调用者接收清理指示，要求后续写路径移除已消费的旧映射。
	if (clear_divergent_priors)
	  (*clear_divergent_priors) = true;
      }
    }

    // 无需重建时，刚加载的缺失记录就是已持久化基线。
    if (!must_rebuild) {
      // 正常格式不要求删除遗留键，覆盖核对阶段的暂时标记。
      if (clear_divergent_priors)
	(*clear_divergent_priors) = false;
      // 清掉读入时产生的变更跟踪，重建路径则保留它以便下次写出。
      missing.flush();
    }
    ldpp_dout(dpp, 10) << "read_log_and_missing done coll " << ch->cid
		       << " total_dups=" << total_dups
		       << " log.dups.size()=" << log.dups.size() << dendl;
  } // static read_log_and_missing

// Crimson 读取器借用 PG 信息、日志和缺失表，调用方须让它们存活到返回的 future 完成。
#ifdef WITH_CRIMSON
  seastar::future<> read_log_and_missing_crimson(
    crimson::os::BackendStore store,
    crimson::os::CollectionRef ch,
    const pg_info_t &info,
    ghobject_t pgmeta_oid
    ) {
    return read_log_and_missing_crimson(
      store, ch, info,
      log, (pg_log_debug ? &log_keys_debug : nullptr),
      missing, pgmeta_oid, this);
  }

  static seastar::future<> read_log_and_missing_crimson(
    crimson::os::BackendStore store,
    crimson::os::CollectionRef ch,
    const pg_info_t &info,
    IndexedLog &log,
    std::set<std::string>* log_keys_debug,
    pg_missing_tracker_t &missing,
    ghobject_t pgmeta_oid,
    const DoutPrefixProvider *dpp = nullptr);

#endif

}; // struct PGLog
