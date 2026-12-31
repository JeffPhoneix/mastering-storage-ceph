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

#ifndef WITH_CRIMSON
#include "osd_internal_types.h"
#endif
#include "OSDMap.h"
#include "common/WorkQueue.h"
#include "PGLog.h"
#include "messages/MOSDPGPush.h"

// ECListener -- an interface decoupling the pipelines from
// particular implementation of ECBackendL (crimson vs cassical).
// https://stackoverflow.com/q/7872958
// 将分片流水线所需的 PG 状态、消息发送和恢复通知集中在同一接口。
struct ECListener {
  // 允许通过接口析构具体监听器，流水线只借用 PG 提供的指针。
  virtual ~ECListener() = default;
  // 选源时按这份映射判断候选 OSD 是否仍在线。
  virtual const OSDMapRef& pgb_get_osdmap() const = 0;
  // 发消息时记录发送方当前映射版本。
  virtual epoch_t pgb_get_osdmap_epoch() const = 0;
  // 提供本地 PG 标识、统计和已完整恢复的版本边界。
  virtual const pg_info_t &get_info() const = 0;
  // 以参与节点的共同特性限制可用协议。
  virtual uint64_t min_peer_features() const = 0;
  /**
   * Called when a pull on soid cannot be completed due to
   * down peers
   */
  // XXX
  // 来源下线时撤销本次拉取，经典 PG 会唤醒等待者，本地仍缺对象时重置恢复扫描起点。
  virtual void cancel_pull(
    const hobject_t &soid) = 0;

  // XXX
  // 恢复推送的回执发往主分片，包含目标 OSD 和分片号。
  virtual pg_shard_t primary_shard() const = 0;
  // 决定本地提交能否直接交给主端汇总。
  virtual bool pgb_is_primary() const = 0;

  /**
   * Called when a read from a std::set of replicas/primary fails
   */
  // 经典 PG 将出错的远端标为缺失，若本地也在失败集合中则另走主端错误处理。
  virtual void on_failed_pull(
    const std::set<pg_shard_t> &from,
    const hobject_t &soid,
    const eversion_t &v
    ) = 0;

  /**
   * Called with the transaction recovering oid
   */
  // 将本地恢复元数据并入同一事务，副本可不提供对象上下文。
  virtual void on_local_recover(
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info,
    ObjectContextRef obc,
    bool is_delete,
    ceph::os::Transaction *t
    ) = 0;

  /**
   * Called when transaction recovering oid is durable and
   * applied on all replicas
   */
  // 全部目标确认末段后按对象结算统计，删除恢复另由标志区分。
  virtual void on_global_recover(
    const hobject_t &oid,
    const object_stat_sum_t &stat_diff,
    bool is_delete
    ) = 0;

  /**
   * Called when peer is recovered
   */
  // 通知主端更新指定对端的对象恢复记录。
  virtual void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &oid,
    const ObjectRecoveryInfo &recovery_info
    ) = 0;

  // 发往非主分片前登记目标，完成通知由主端收齐回执后触发。
  virtual void begin_peer_recover(
    pg_shard_t peer,
    const hobject_t oid) = 0;

  // 决定推送是否携带修复标记以及是否累计修复对象数。
  virtual bool pg_is_repair() const = 0;

// 经典实现可用首段带回的属性建立对象上下文，调用前需滤掉内部哈希信息。
#ifndef WITH_CRIMSON
  virtual ObjectContextRef get_obc(
    const hobject_t &hoid,
    const std::map<std::string, ceph::buffer::list, std::less<>> &attrs) = 0;
#endif

  // 返回真表示触及空间保护阈值，旧版接收端会中止进程。
  virtual bool check_failsafe_full() = 0;
  // 由目标和版本确定多段推送共用的临时对象名。
  virtual hobject_t get_temp_recovery_object(const hobject_t& target,
						eversion_t version) = 0;
// 经典回填分别记录本地分片字节和按数据块数折算的逻辑字节。
#ifndef WITH_CRIMSON
     virtual bool pg_is_remote_backfilling() = 0;
     virtual void pg_add_local_num_bytes(int64_t num_bytes) = 0;
     //virtual void pg_sub_local_num_bytes(int64_t num_bytes) = 0;
     virtual void pg_add_num_bytes(int64_t num_bytes) = 0;
     //virtual void pg_sub_num_bytes(int64_t num_bytes) = 0;
#endif
   // 在修复的末段按对象累计本 OSD 的修复次数。
   virtual void inc_osd_stat_repaired() = 0;
   // 跟踪尚未改名的临时对象，便于区间变化时清理。
   virtual void add_temp_obj(const hobject_t &oid) = 0;
   // 从跟踪集合注销临时对象，实际改名由存储事务执行。
   virtual void clear_temp_obj(const hobject_t &oid) = 0;
   // 恢复消息以最近一次重新建立对等关系的版本为下界。
   virtual epoch_t get_last_peering_reset_epoch() const = 0;

  // XXX
// 经典实现给延后任务加重置检查，包装器自身不取 PG 锁，调度时另传成本。
#ifndef WITH_CRIMSON
  virtual GenContext<ThreadPool::TPHandle&> *bless_unlocked_gencontext(
    GenContext<ThreadPool::TPHandle&> *c) = 0;

  virtual void schedule_recovery_work(
    GenContext<ThreadPool::TPHandle&> *c,
    uint64_t cost) = 0;
#endif

  // 分片读写消息用当前区间起始版本限制适用范围。
  virtual epoch_t get_interval_start_epoch() const = 0;
  // 客户端读从当前服务集合挑选来源。
  virtual const std::set<pg_shard_t> &get_acting_shards() const = 0;
  // 标识回填目标，决定跳过数据写时应随消息携带哪份统计。
  virtual const std::set<pg_shard_t> &get_backfill_shards() const = 0;
  // 按对象查可能持有其数据的分片位置，恢复可据此扩展来源。
  virtual const std::map<hobject_t, std::set<pg_shard_t>> &get_missing_loc_shards()
    const = 0;

  // 批量查看各分片报告的缺失对象集合。
  virtual const std::map<pg_shard_t,
			 pg_missing_t> &get_shard_missing() const = 0;
  // 按目标查询缺失记录，决定该对象是否需要推送。
  virtual const pg_missing_const_i &get_shard_missing(pg_shard_t peer) const = 0;
// 下方可空查询允许缺失表尚未建立，单分片信息还可用于核对回填进度。
#if 1
  virtual const pg_missing_const_i * maybe_get_shard_missing(
    pg_shard_t peer) const = 0;
  virtual const pg_info_t &get_shard_info(pg_shard_t peer) const = 0;
#endif
  // 为新读批次分配编号，所有分片回包据此汇合。
  virtual ceph_tid_t get_tid() = 0;
  // 同时给出本地 OSD 和编码位置，落盘对象名使用其中的分片号。
  virtual pg_shard_t whoami_shard() const = 0;
#if 0
  int whoami() const {
    return whoami_shard().osd;
  }
  spg_t whoami_spg_t() const {
    return get_info().pgid;
  }
#endif
  // XXX
  // 按目标 OSD 批量递交消息，携带选定目标时的映射版本。
  virtual void send_message_osd_cluster(
    std::vector<std::pair<int, Message*>>& messages, epoch_t from_epoch) = 0;
  // 单独发送恢复推送时也要传入选路所依据的版本。
  virtual void send_message_osd_cluster(
    int osd, MOSDPGPush* msg, epoch_t from_epoch) = 0;

  virtual std::ostream& gen_dbg_prefix(std::ostream& out) const = 0;

  // RMWPipeline
  // 提供当前池的覆盖写、快速读和编码优化策略。
  virtual const pg_pool_t &get_pool() const = 0;
  // 写确认和恢复目标按完整位置统计，覆盖服务、恢复及回填成员。
  virtual const std::set<pg_shard_t> &get_acting_recovery_backfill_shards() const = 0;
  // 生成分片事务时按编码位置去重，同号的多个目标可共享编码结果。
  virtual const shard_id_set &get_acting_recovery_backfill_shard_id_set() const = 0;
  // XXX
  // 旧版在此判断前已登记应用和提交等待，返回假时仍向目标发送日志和空数据事务。
  virtual bool should_send_op(
    pg_shard_t peer,
    const hobject_t &hoid) = 0;
  // 按位置取得对端统计，避免给未写数据的回填目标套用主端统计。
  virtual const std::map<pg_shard_t, pg_info_t> &get_shard_info() const = 0;
  // 构造回包地址时使用主端的 PG 标识及其分片号。
  virtual spg_t primary_spg_t() const = 0;
  // 为写流水线提供 PG 日志及缺失记录的只读视图。
  virtual const PGLog &get_log() const = 0;
  // 分片读写的性能计数归入所属 PG 提供的计数器。
  virtual PerfCounters &get_perf_logger() = 0;
  virtual DoutPrefixProvider *get_dpp() = 0;
  // XXX
  // 将事务产生的对象统计增量合入 PG。
  virtual void apply_stats(
     const hobject_t &soid,
     const object_stat_sum_t &delta_stats) = 0;

  // new batch
  // 判断本地是否正缺少该对象，供异步恢复路径选择日志处理方式。
  virtual bool is_missing_object(const hobject_t& oid) const = 0;
  // 对仍缺失的对象逐条推进所需版本，保留删除事件的语义。
  virtual void add_local_next_event(const pg_log_entry_t& e) = 0;
  // 接管日志并把更新并入本地事务，分别传入数据是否应用和异步恢复标记。
  virtual void log_operation(
    std::vector<pg_log_entry_t>&& logv,
    const std::optional<pg_hit_set_history_t> &hset_history,
    const eversion_t &trim_to,
    const eversion_t &roll_forward_to,
    const eversion_t &pg_committed_to,
    bool transaction_applied,
    ObjectStore::Transaction &t,
    bool async = false) = 0;
  // 通知 PG 已应用到的版本，持久化另由提交回调报告。
  virtual void op_applied(
    const eversion_t &applied_version) = 0;

  // 根据本批删除集合及版本决定是否把迁移进度随分片写下发。
  virtual std::optional<hobject_t> consider_updating_migration_watermark(
    std::set<hobject_t> &deleted, const eversion_t &version) = 0;
  /**
   * Called once a sub-write's transaction (including backfill/async-recovery
   * sub-writes) is actually durable in the local object store, so a scrub
   * chunk scan waiting on this version can safely proceed.  No-op by
   * default; only crimson's scrub state machine needs this signal.
   */
  // 默认不推进扫描，需等待本地持久化的实现可覆盖此通知。
  virtual void on_sub_write_applied(const eversion_t &at_version) {}
};
