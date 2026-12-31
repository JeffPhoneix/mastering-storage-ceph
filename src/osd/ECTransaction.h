// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "common/dout.h"
#include "ECUtil.h"
#include "common/ceph_releases.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "os/Transaction.h"
#include "OSDMap.h"
#include "PGTransaction.h"
#include "osd/ECOmapJournal.h"

class PGLog;

namespace ECTransaction {
// 优化后端为一个对象预先计算编码所需的旧数据和写入范围。
class WritePlanObj {
 public:
  // 生成事务时核对队首计划是否属于当前对象。
  const hobject_t hoid;
  // 按分片列出要补读的字节区间，缺省表示无需预读。
  std::optional<ECUtil::shard_extent_set_t> to_read;
  // 包含编码和缓存需要的分片区间，即使某些目标当前不可写。
  ECUtil::shard_extent_set_t will_write;
  // 规划时的旧逻辑字节数，缓存命中时取先前写入的预计长度。
  const uint64_t orig_size;
  // 操作后的逻辑字节数，克隆时优先取源对象长度。
  const uint64_t projected_size;
  // 旧缓存内容不能沿用时通知流水线使其失效。
  bool invalidates_cache;
  // 为真时用旧数据和旧校验计算差量，否则重新编码。
  bool do_parity_delta_write = false;

  // 综合条带布局、可读写分片和缓存状态决定读改写方案。
  WritePlanObj(
      const hobject_t &hoid,
      const PGTransaction::ObjectOperation &op,
      const ECUtil::stripe_info_t &sinfo,
      const shard_id_set readable_shards,
      const shard_id_set writable_shards,
      const bool object_in_cache,
      uint64_t orig_size,
      const std::optional<object_info_t> &oi,
      const std::optional<object_info_t> &soi,
      unsigned pdw_write_mode);

  void print(std::ostream &os) const {
    os << "{hoid: " << hoid
       << " to_read: " << to_read
       << " will_write: " << will_write
       << " orig_size: " << orig_size
       << " projected_size: " << projected_size
       << " invalidates_cache: " << invalidates_cache
       << " do_pdw: " << do_parity_delta_write
       << "}";
  }
};

// 一笔 PG 事务按安全创建顺序保存各对象的计划。
struct WritePlan {
  // 规划器发现任一对象需要预读时置位。
  bool want_read;
  // 生成阶段从表头逐个消费，与规划遍历保持同序。
  std::list<WritePlanObj> plans;

  void print(std::ostream &os) const {
    os << " plans: [";
    bool first = true;
    for (auto && p : plans) {
      if (first) {
        first = false;
      } else {
        os << ", ";
      }
      os << "{" << p << "}";
    }
   os << "]";
  }
};

/**
 * Decode and accumulate omap updates from encoded operation list.
 * Handles Insert, Remove, and RemoveRange operations.
 */
// 将编码操作按顺序折叠到调用者持有的头、点更新和删除范围。
void accumulate_omap_updates(
  bool clear_omap,
  const std::optional<ceph::buffer::list>& header,
  const std::vector<std::pair<OmapUpdateType, ceph::buffer::list>>& updates,
  std::optional<ceph::buffer::list>& out_header,
  std::map<std::string, std::optional<ceph::buffer::list>>& key_updates,
  std::list<std::pair<std::string, std::optional<std::string>>>& removed_ranges);

/**
 * Apply accumulated omap updates to primary-capable shard transactions.
 */
// 将折叠结果追加到可担任主分片的目标事务，尚未提交存储。
void apply_omap_to_transactions(
  shard_id_map<ceph::os::Transaction>& transactions,
  const pg_t& pgid,
  const hobject_t& target_oid,
  const ECUtil::stripe_info_t& sinfo,
  bool clear_omap,
  const std::optional<ceph::buffer::list>& header,
  const std::map<std::string, std::optional<ceph::buffer::list>>& key_updates,
  const std::list<std::pair<std::string, std::optional<std::string>>>& removed_ranges,
  const DoutPrefixProvider* dpp);


/**
 * OmapCloneVisitor - Visitor to extract and apply omap updates to clone transactions
 *
 * This visitor implements ObjectModDesc::Visitor to traverse PG log entries and
 * accumulate omap updates (key-value pairs, range removals, header changes) that
 * need to be applied to a cloned object. It ensures that incomplete omap updates
 * from the PG log are properly transferred to the clone.
 */
// 克隆时从源对象日志中补齐存储副本还看不到的 OMAP 修改。
class OmapCloneVisitor : public ObjectModDesc::Visitor {
private:
  // 引用已经排入克隆操作的各分片事务。
  shard_id_map<ceph::os::Transaction> &transactions;
  // 与分片号组合确定目标集合。
  const pg_t &pgid;
  // 标识正在补读日志的克隆源。
  const hobject_t &source_oid;
  // 合并后的更新写入克隆目标，源对象保持原状。
  const hobject_t &dest_oid;
  // 提供哪些分片可保存 OMAP 的布局判断。
  const ECUtil::stripe_info_t &sinfo;
  // 保留后端日志引用，实际累积输入来自修改描述的访问回调。
  ECOmapJournal &ec_omap_journal;
  // 借用本次事务的日志上下文。
  const DoutPrefixProvider *dpp;
  
  // Accumulated omap state
  // 任一来源记录要求全清时，目标先清除克隆来的旧内容。
  bool has_clear_omap = false;
  // 保留最近一次全清之后有效的头部更新。
  std::optional<ceph::buffer::list> omap_header;
  // 每个键只保留最后的写入值或删除标记。
  std::map<std::string, std::optional<ceph::buffer::list>> omap_updates;
  // 覆盖未在点操作中列出的旧键，缺少终点表示无上界。
  std::list<std::pair<std::string, std::optional<std::string>>> removed_ranges;

public:
  // 绑定一次源到目标的克隆，多个日志条目共用同一累积状态。
  OmapCloneVisitor(
    shard_id_map<ceph::os::Transaction> &txns,
    const pg_t &pg,
    const hobject_t &src,
    const hobject_t &dst,
    const ECUtil::stripe_info_t &stripe_info,
    ECOmapJournal &journal,
    const DoutPrefixProvider *dpp)
    : transactions(txns), pgid(pg), source_oid(src), dest_oid(dst),
      sinfo(stripe_info), ec_omap_journal(journal), dpp(dpp) {}

  /**
   * Called by ObjectModDesc::visit() when an ec_omap modification is encountered
   * Accumulates omap updates from the PG log entry
   */
  // 接收单次日志修改，暂不向目标追加存储操作。
  void ec_omap(
    bool clear_omap,
    std::optional<ceph::buffer::list> header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &updates) override;
  
  /**
   * Apply accumulated omap updates to the clone transaction
   * This should be called after visiting all relevant log entries
   */
  // 全部源日志访问完毕后一次性补写目标。
  void apply_to_clone();
};

// 构造期间将单个对象操作展开成分片事务并补全回滚描述。
class Generate {
  // 从整笔事务查询源对象和目标对象的上下文。
  PGTransaction &t;
  // 使用池选定的纠删插件生成校验内容。
  const ErasureCodeInterfaceRef &ec_impl;
  // 与各分片编号组成存储集合标识。
  const pg_t &pgid;
  // 在逻辑字节位置、分片偏移与校验布局之间转换。
  const ECUtil::stripe_info_t &sinfo;
  // 只为有目标事务的分片追加实际存储操作。
  shard_id_map<ceph::os::Transaction> &transactions;
  // 沿用后端的日志前缀。
  DoutPrefixProvider *dpp;
  // 查询池的 OMAP 能力及对象信息编码所用的特性。
  const OSDMapRef &osdmap;
  // 指向要补全的 PG 日志项，无日志的临时对象可为空。
  pg_log_entry_t *entry;
  // 本轮生成的目标对象，可能与克隆源不同。
  const hobject_t &oid;
  // 允许就地改写截断方案和待写的对象信息。
  PGTransaction::ObjectOperation& op;
  // 用于获取旧属性并更新缓存，有日志项时必须存在。
  ObjectContextRef obc;
  // 记录更新前的属性值，缺省表示回滚时应删除该属性。
  std::map<std::string, std::optional<bufferlist>> xattr_rollback;
  // 与当前对象对应的读写计划，生成期间只读。
  const WritePlanObj &plan;
  // 差量编码保留独立旧视图，避免新写覆盖比较基准。
  std::optional<ECUtil::shard_extent_map_t> read_sem;
  // 合并旧读、新写和校验，最终移交给写缓存。
  ECUtil::shard_extent_map_t to_write;
  // 每对数字为回滚用的分片字节起点和长度。
  std::vector<std::pair<uint64_t, uint64_t>> rollback_extents;
  // 与区间逐项对应，空集合可表示覆盖全部分片。
  std::vector<shard_id_set> rollback_shards;
  // 每个分片截断前已备份的起点，限制后续覆盖备份的上界。
  shard_id_map<uint64_t> truncate_clonerange_start;
  // 合并本对象所有普通写的访问提示，零表示未指定。
  uint32_t fadvise_flags = 0;
  // 全分片集合压缩为空后禁止再增补单个分片。
  bool written_shards_final{false};
  // 维护本次修改在前滚前对读请求可见的覆盖内容。
  ECOmapJournal &ec_omap_journal;
  // 克隆时查询前滚边界和仍可回滚的源日志。
  const PGLog &pg_log;

  // 登记所有布局分片都受影响，包括当前不可达的分片。
  void all_shards_written();
  // 将单个受影响的分片纳入日志记录。
  void shard_written(const shard_id_t shard);
  // 合并一批必须随写推进的分片。
  void shards_written(const shard_id_set &shards);
  // 先保留旧对象用于回滚，临时对象无日志时直接删除。
  void delete_first();
  // 在无需保留 OMAP 时用删除重建实现截零。
  void zero_truncate_to_delete();
  // 按初始化类型生成创建、克隆或临时对象改名操作。
  void process_init();
  // 生成校验并将计划内的区间追加到存储事务。
  void encode_and_write();
  // 缩短对象前备份尾部，清除对齐页中失效的数据。
  void truncate();
  // 把本次写入和置零按条带映射覆盖到工作缓冲区。
  void overlay_writes();
  // 补齐分片长度，并为覆盖旧内容的区间安排备份。
  void appends_and_clone_ranges();
  // 定稿回滚区间、受影响分片和对象信息中的分片版本。
  void written_shards();
  // 按分片角色分发属性，并保存可回滚的原值。
  void attr_updates();
  // 按日志顺序借出边界之后仍可回滚且含 OMAP 修改的条目。
  std::vector<const pg_log_entry_t*> get_incomplete_ec_omap_log_entries(
    const hobject_t &hoid,
    eversion_t can_rollback_to);
  /**
   * Apply omap updates directly to transactions without journaling.
   * Should only be called when entry is null (temporary/non-journaled operations).
   * For journaled operations, use entry->mod_desc.ec_omap() instead.
   */
  // 无日志的临时操作直接将 OMAP 变化加入分片事务。
  void apply_omap_updates_without_journal();

 public:
  // 消费预读结果，更新调用方提供的事务、写缓存输出和日志项。
  Generate(PGTransaction &t,
    ErasureCodeInterfaceRef &ec_impl, pg_t &pgid,
    const ECUtil::stripe_info_t &sinfo,
    const std::map<hobject_t, ECUtil::shard_extent_map_t> &partial_extents,
    std::map<hobject_t, ECUtil::shard_extent_map_t> *written_map,
    shard_id_map<ceph::os::Transaction> &transactions,
    const OSDMapRef &osdmap,
    const hobject_t &oid, PGTransaction::ObjectOperation &op,
    WritePlanObj &plan,
    DoutPrefixProvider *dpp,
    pg_log_entry_t *entry,
    bool &first_write_in_interval,
    ECOmapJournal &ec_omap_journal,
    const PGLog &pg_log);
};

// 按规划次序展开整笔事务，返回后仍由后端分发并等待提交。
void generate_transactions(
    PGTransaction *_t,
    WritePlan &plan,
    ceph::ErasureCodeInterfaceRef &ec_impl,
    pg_t pgid,
    const ECUtil::stripe_info_t &sinfo,
    const std::map<hobject_t, ECUtil::shard_extent_map_t> &partial_extents,
    std::vector<pg_log_entry_t> &entries,
    std::map<hobject_t, ECUtil::shard_extent_map_t> *written_map,
    shard_id_map<ceph::os::Transaction> *transactions,
    std::set<hobject_t> *temp_added,
    std::set<hobject_t> *temp_removed,
    DoutPrefixProvider *dpp,
    const OSDMapRef &osdmap,
    bool &first_write_in_interval,
    ECOmapJournal &ec_omap_journal,
    const PGLog &pg_log
  );
}
