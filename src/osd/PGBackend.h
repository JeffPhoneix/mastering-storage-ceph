// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013,2014 Inktank Storage, Inc.
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef PGBACKEND_H
#define PGBACKEND_H

#include "ECListener.h"
#include "ECTypes.h"
#include "ECExtentCache.h"
#include "osd_types.h"
#include "pg_features.h"
#include "common/intrusive_timer.h"
#include "common/WorkQueue.h"
#include "include/Context.h"
#include "os/ObjectStore.h"
#include "osd/scrubber_common.h"
#include "common/LogClient.h"
#include <string>
#include "PGTransaction.h"
#include "common/ostream_temp.h"
#include "Coroutines.h"


// 纠删码后端裁剪 OMAP 更新时按日志条目定位待移除的记录。
class ECOmapJournalEntry;

namespace Scrub {
  class Store;
}
struct shard_info_wrapper;
struct inconsistent_obj_wrapper;

//forward declaration
class OSDMap;
class PGLog;
// 后端借用 PG 持有的只读地图引用，按对应 epoch 构造消息。
typedef std::shared_ptr<const OSDMap> OSDMapRef;

 /**
  * PGBackend
  *
  * PGBackend defines an interface for logic handling IO and
  * replication on RADOS objects.  The PGBackend implementation
  * is responsible for:
  *
  * 1) Handling client operations
  * 2) Handling object recovery
  * 3) Handling object access
  * 4) Handling scrub, deep-scrub, repair
  */
 // PG 通过这个接口提交逻辑事务，由池类型决定复制、恢复和读取方式。
 class PGBackend {
 public:
  // 默认实现不提供对象状态，调用方须检查返回值再使用输出结构。
  virtual int object_stat(const hobject_t &hoid, struct stat* st) { return -1;};
   // 借用进程上下文，恢复拆包时从中读取成本与数量上限。
   CephContext* cct;
 public:
   // 本地存储实例负责读取和列举，事务经父 PG 排队。
   ObjectStore *store;
   // 固定的集合标识用于构造写入、重命名和删除操作。
   const coll_t coll;
   // 引用父 PG 的集合句柄，实际查询与事务入队使用同一集合。
   ObjectStore::CollectionHandle &ch;
   /**
    * Provides interfaces for PGBackend callbacks
    *
    * The intention is that the parent calls into the PGBackend
    * implementation holding a lock and that the callbacks are
    * called under the same locks.
    */
   // 将后端的存储进展交回拥有 PG 状态和锁的上层。
   class Listener {
   public:
     /// Debugging
     virtual DoutPrefixProvider *get_dpp() = 0;

     /// Recovery

     /**
      * Called with the transaction recovering oid
      */
     // 将本地恢复状态写入给定事务，删除恢复可不传对象上下文。
     virtual void on_local_recover(
       const hobject_t &oid,
       const ObjectRecoveryInfo &recovery_info,
       ObjectContextRef obc,
       bool is_delete,
       ObjectStore::Transaction *t
       ) = 0;

     /**
      * Called when transaction recovering oid is durable and
      * applied on all replicas
      */
     // 对象在本地及相关远端均恢复后，按对象结算统计并解除等待。
     virtual void on_global_recover(
       const hobject_t &oid,
       const object_stat_sum_t &stat_diff,
       bool is_delete
       ) = 0;

     /**
      * Called when peer is recovered
      */
     // 按回包版本更新指定对端的缺失记录，其他分片仍可能需要恢复。
     virtual void on_peer_recover(
       pg_shard_t peer,
       const hobject_t &oid,
       const ObjectRecoveryInfo &recovery_info
       ) = 0;

     // 开始向对端恢复前，将其已持有版本重置为零。
     virtual void begin_peer_recover(
       pg_shard_t peer,
       const hobject_t oid) = 0;

     // 将本次逻辑操作造成的统计差额计入 PG。
     virtual void apply_stats(
       const hobject_t &soid,
       const object_stat_sum_t &delta_stats) = 0;

     /**
      * Called when a read from a std::set of replicas/primary fails
      */
     // 从候选来源读取失败时报告对象和版本，供 PG 重新判断可用来源。
     virtual void on_failed_pull(
       const std::set<pg_shard_t> &from,
       const hobject_t &soid,
       const eversion_t &v
       ) = 0;

     /**
      * Called when a pull on soid cannot be completed due to
      * down peers
      */
     // 来源下线导致拉取不能继续时，通知 PG 撤销该对象的在途拉取。
     virtual void cancel_pull(
       const hobject_t &soid) = 0;

     /**
      * Called to remove an object.
      */
     // 接管非空回调，删除后若发现 PG 重置则解锁并回报 -EAGAIN，否则交给恢复进度事务完成。
     virtual void remove_missing_object(
       const hobject_t &oid,
       eversion_t v,
       Context *on_complete) = 0;

     /**
      * pg_lock, pg_unlock, pg_add_ref, pg_dec_ref
      *
      * Utilities for locking and manipulating refcounts on
      * implementation.
      */
     // 定时回调等外部入口须与 PG 请求和区间切换串行访问在途状态。
     virtual void pg_lock() = 0;
     // 完成受保护的状态更新后释放 PG 锁，允许后续请求或重置进入。
     virtual void pg_unlock() = 0;
     // 跨异步边界持有 PG 引用，避免回调使用已析构的父对象。
     virtual void pg_add_ref() = 0;
     // 异步使用结束后归还引用，引用计数本身不保护 PG 内部状态。
     virtual void pg_dec_ref() = 0;

     /**
      * Bless a context
      *
      * Wraps a context in whatever outer layers the parent usually
      * uses to call into the PGBackend
      */
     // 包装器持有 PG 引用并接管回调，异步完成时取 PG 锁，若已重置就丢弃旧回调。
     virtual Context *bless_context(Context *c) = 0;
     // 为携带线程池句柄的异步任务提供同样的持锁检查。
     virtual GenContext<ThreadPool::TPHandle&> *bless_gencontext(
       GenContext<ThreadPool::TPHandle&> *c) = 0;
     // 该包装仅在异步完成时检查重置，不替任务取得 PG 锁。
     virtual GenContext<ThreadPool::TPHandle&> *bless_unlocked_gencontext(
       GenContext<ThreadPool::TPHandle&> *c) = 0;

     // 将已构造的消息交给父 PG 发往指定 OSD。
     virtual void send_message(int to_osd, Message *m) = 0;
     // 移交一笔本地事务，可关联原请求，提交完成由事务回调报告。
     virtual void queue_transaction(
       ObjectStore::Transaction&& t,
       OpRequestRef op = OpRequestRef()
       ) = 0;
     // 副本先排日志事务，再排带提交回调的对象事务，即使对象事务为空也要回报提交。
     virtual void queue_transactions(
       std::vector<ObjectStore::Transaction>& tls,
       OpRequestRef op = OpRequestRef()
       ) = 0;
     // 返回当前 PG 区间开始时的地图版本。
     virtual epoch_t get_interval_start_epoch() const = 0;
     // 返回最近一次 peering 重置的版本，用作恢复删除消息的最低 epoch。
     virtual epoch_t get_last_peering_reset_epoch() const = 0;

     // 副本写用这个集合初始化提交等待者，其中包含本地及参与恢复和回填的分片。
     virtual const std::set<pg_shard_t> &get_acting_recovery_backfill_shards() const = 0;
     // 只查询当前 acting 成员时使用此集合。
     virtual const std::set<pg_shard_t> &get_acting_shards() const = 0;
     // 单独列出回填目标，供后端区分尚未追齐的分片。
     virtual const std::set<pg_shard_t> &get_backfill_shards() const = 0;

     virtual std::ostream& gen_dbg_prefix(std::ostream& out) const = 0;

     // 按缺失对象查找可能提供恢复数据的分片集合。
     virtual const std::map<hobject_t, std::set<pg_shard_t>> &get_missing_loc_shards()
       const = 0;

     // 读取本地 PG 日志维护的缺失表，删除恢复收尾也要检查它。
     virtual const pg_missing_tracker_t &get_local_missing() const = 0;
     // 异步恢复期间即使暂缺对象数据，也要让缺失记录跟进新日志事件。
     virtual void add_local_next_event(const pg_log_entry_t& e) = 0;
     // 取得按远端分片组织的缺失表，供批量判断恢复目标。
     virtual const std::map<pg_shard_t, pg_missing_t> &get_shard_missing()
       const = 0;
     // 按分片查询只读缺失视图，调用方须已掌握该分片状态。
     virtual const pg_missing_const_i &get_shard_missing(pg_shard_t peer) const = 0;

     // 取得按对端分片索引的 PG 信息，包含各自的回填进度。
     virtual const std::map<pg_shard_t, pg_info_t> &get_shard_info() const = 0;
     // 主端可用同一入口查自身和已知对端的 PG 信息。
     virtual const pg_info_t &get_shard_info(pg_shard_t peer) const {
       // 查主分片时直接用本地信息，不要求对端表中另有主端记录。
       if (peer == primary_shard()) {
	 return get_info();
       } else {
	 // 其他分片必须已在对端信息表中登记。
	 std::map<pg_shard_t, pg_info_t>::const_iterator i =
	   get_shard_info().find(peer);
	 // 缺少记录违反调用前提，不能构造默认进度继续。
	 ceph_assert(i != get_shard_info().end());
	 return i->second;
       }
     }

     // 查看 PG 日志，以核对对象版本及缺失状态。
     virtual const PGLog &get_log() const = 0;
     // 从当前 PG 角色判断本地是否为主，角色会随区间改变。
     virtual bool pgb_is_primary() const = 0;
     // 取得 PG 当前使用的地图，供后端查询布局和特性。
     virtual const OSDMapRef& pgb_get_osdmap() const = 0;
     // 读取当前地图版本，用于消息标记和异步重置检查。
     virtual epoch_t pgb_get_osdmap_epoch() const = 0;
     // 返回本地 PG 的版本进度和带分片号的标识。
     virtual const pg_info_t &get_info() const = 0;
     // 从当前池配置解释分片布局及部分写能力。
     virtual const pg_pool_t &get_pool() const = 0;
     // 取得 PG 已提交版本的下界，不能据此预先确认正在提交的写。
     virtual eversion_t get_pg_committed_to() const = 0;

     // 由 PG 根据对象标识和已读属性取得或创建对象上下文。
     virtual ObjectContextRef get_obc(
       const hobject_t &hoid,
       const std::map<std::string, ceph::buffer::list, std::less<>> &attrs) = 0;

     // 对象缺失、上下文不存在或读锁冲突都会失败，成功时锁由管理器跟踪。
     virtual bool try_lock_for_read(
       const hobject_t &hoid,
       ObcLockManager &manager) = 0;

     // 通过 PG 释放管理器记录的对象锁，让阻塞请求有机会重排。
     virtual void release_locks(ObcLockManager &manager) = 0;

     // 副本池主端在本地入队后即报告非零版本的应用进度，移除本地等待项仍须等提交回调。
     virtual void op_applied(
       const eversion_t &applied_version) = 0;

     // 回填尚未覆盖或异步恢复仍缺失时可发送空对象事务，仍需传日志并等回包。
     virtual bool should_send_op(
       pg_shard_t peer,
       const hobject_t &hoid) = 0;

     // 判断当前 PG 的副本或分片数是否低于目标。
     virtual bool pg_is_undersized() const = 0;
     // 区分修复中的清洗与普通一致性检查。
     virtual bool pg_is_repair() const = 0;

     // 将已选定的迁移边界记入本地 PG 状态。
     virtual void update_migration_watermark(const hobject_t &watermark) = 0;
     // 结合本次删除集合和写版本判断迁移边界能否推进，无更新时返回空值。
     virtual std::optional<hobject_t> consider_updating_migration_watermark(
       std::set<hobject_t> &deleted, const eversion_t &version) = 0;

     // 将日志和可选命中集历史纳入本地事务，主端裁剪点不能越过已提交下界。
     virtual void log_operation(
       std::vector<pg_log_entry_t>&& logv,
       const std::optional<pg_hit_set_history_t> &hset_history,
       const eversion_t &trim_to,
       // 前滚边界决定哪些修改不再需要保留回滚信息。
       const eversion_t &roll_forward_to,
       const eversion_t &pg_committed_to,
       // 此标志控制是否随日志更新快照映射，不能用来判断事务已落盘。
       bool transaction_applied,
       ObjectStore::Transaction &t,
       // 异步恢复时把缺失对象的特殊处理传给日志追加路径。
       bool async = false) = 0;

     // 在同一事务中恢复对象所属的快照集合。
     virtual void pgb_set_object_snap_mapping(
       const hobject_t &soid,
       const std::set<snapid_t> &snaps,
       ObjectStore::Transaction *t) = 0;

     // 随对象删除清除快照索引，避免索引继续指向旧对象。
     virtual void pgb_clear_object_snap_mapping(
       const hobject_t &soid,
       ObjectStore::Transaction *t) = 0;

     // 记录某个对端上报的磁盘完整进度，与本次写的等待集合分别维护。
     virtual void update_peer_last_complete_ondisk(
       pg_shard_t fromosd,
       eversion_t lcod) = 0;

     // 更新本地已经持久化的完整版本边界。
     virtual void update_last_complete_ondisk(
       eversion_t lcod) = 0;

     // 接收 PG 提交进度更新，供恢复状态跟踪提交下界。
     virtual void update_pct(
       eversion_t pct) = 0;

     // 副本按主端携带的 PG 统计刷新本地视图。
     virtual void update_stats(
       const pg_stat_t &stat) = 0;

     // 按给定调度成本排入恢复任务，实际执行时再取得线程池句柄。
     virtual void schedule_recovery_work(
       GenContext<ThreadPool::TPHandle&> *c,
       uint64_t cost) = 0;

     // 取得 PG 使用的定时器，副本后端用它安排提交进度通知。
     virtual common::intrusive_timer &get_pg_timer() = 0;

     // 返回本地 OSD 与分片号组成的身份，供过滤自身和填写消息来源。
     virtual pg_shard_t whoami_shard() const = 0;
     // 只需网络目标编号时取出本地 OSD 号。
     int whoami() const {
       return whoami_shard().osd;
     }
     // 返回本地带分片号的 PG 标识，用于定位存储集合。
     spg_t whoami_spg_t() const {
       return get_info().pgid;
     }

     // 构造发往主分片的 PG 地址。
     virtual spg_t primary_spg_t() const = 0;
     // 取得当前主端的 OSD 和分片号。
     virtual pg_shard_t primary_shard() const = 0;
     // 按对端共有特性选择可兼容的事务编码。
     virtual uint64_t min_peer_features() const = 0;
     // 列举对象时要求 up 和 acting 成员都支持相应特性。
     virtual uint64_t min_upacting_features() const = 0;
     // 取得 acting 集合支持的 PG 功能，用于选择后端行为。
     virtual pg_feature_vec_t get_pg_acting_features() const = 0;
     // 以目标和恢复版本确定暂存对象，供分段恢复使用。
     virtual hobject_t get_temp_recovery_object(const hobject_t& target,
						eversion_t version) = 0;

      // 由 OSD 按目标编号和消息所属地图版本选择集群发送路径。
      virtual void send_message_osd_cluster(
       int peer, Message *m, epoch_t from_epoch) = 0;
      // 批量移交目标编号与消息的配对，共用发送所依据的地图版本。
      virtual void send_message_osd_cluster(
       std::vector<std::pair<int, Message*>>& messages, epoch_t from_epoch) = 0;
     // 使用已有连接发送引用计数消息，恢复删除回复走这条路径。
     virtual void send_message_osd_cluster(
       MessageRef, Connection *con) = 0;
     // 使用已持有的连接发送新建消息，恢复删除请求可复用同一连接。
     virtual void send_message_osd_cluster(
       Message *m, const ConnectionRef& con) = 0;
     // 将命令和输入交给监视器客户端，完成回调触发前须保留输出位置。
     virtual void start_mon_command(
       std::vector<std::string>&& cmd, bufferlist&& inbl,
       bufferlist *outbl, std::string *outs,
       Context *onfinish) = 0;
     // 按地图版本查询集群连接，调用方须处理无法取得连接的情况。
     virtual ConnectionRef get_con_osd_cluster(int peer, epoch_t from_epoch) = 0;
     // 取得集群通信身份，供构造需要标明来源的消息。
     virtual entity_name_t get_cluster_msgr_name() = 0;

     virtual PerfCounters *get_logger() = 0;

     // 向 OSD 申请事务号，用来关联异步请求和回复。
     virtual ceph_tid_t get_tid() = 0;

     virtual OstreamTemp clog_error() = 0;
     virtual OstreamTemp clog_warn() = 0;

     // 判断本地是否已触发容量保护，供写入路径决定能否继续。
     virtual bool check_failsafe_full() = 0;

     // 将已修复对象计入 OSD 的修复统计。
     virtual void inc_osd_stat_repaired() = 0;
     // 判断 PG 当前是否正在向远端回填。
     virtual bool pg_is_remote_backfilling() = 0;
     // 按字节增量调整本地统计，恢复时可传入大小差额。
     virtual void pg_add_local_num_bytes(int64_t num_bytes) = 0;
     // 从本地统计扣除指定字节数。
     virtual void pg_sub_local_num_bytes(int64_t num_bytes) = 0;
     // 调整 PG 统计中的对象字节总数，与本地计数分开维护。
     virtual void pg_add_num_bytes(int64_t num_bytes) = 0;
     // 从 PG 对象字节总数中扣除指定大小。
     virtual void pg_sub_num_bytes(int64_t num_bytes) = 0;
     // 判断该对象的操作能否抢占副本上正在进行的清洗。
     virtual bool maybe_preempt_replica_scrub(const hobject_t& oid) = 0;
     // 为纠删码实现提供额外的 PG 回调接口。
     virtual struct ECListener *get_eclistener() = 0;
     // 允许按监听器基类析构具体实现。
     virtual ~Listener() {}
   };
   // 父 PG 持有后端，后端通过此非拥有指针回调父 PG。
   Listener *parent;
   // 返回借用的监听器，长期异步使用需另行保证 PG 存活。
   Listener *get_parent() const { return parent; }
   // 绑定 PG、存储和集合，后端不另开集合或复制句柄。
   PGBackend(CephContext* cct, Listener *l, ObjectStore *store, const coll_t &coll,
	     ObjectStore::CollectionHandle &ch) :
     cct(cct),
     store(store),
     coll(coll),
     ch(ch),
     parent(l) {}
   // 每次向父 PG 查询角色，避免区间切换后沿用旧判断。
   bool is_primary() const { return get_parent()->pgb_is_primary(); }
   // 从父 PG 取得当前地图，不在后端独立缓存副本。
   const OSDMapRef& get_osdmap() const { return get_parent()->pgb_get_osdmap(); }
   // 发送消息时读取 PG 当前采用的地图版本。
   epoch_t get_osdmap_epoch() const { return get_parent()->pgb_get_osdmap_epoch(); }
   // 通过监听器访问本地 PG 的标识与进度。
   const pg_info_t &get_info() { return get_parent()->get_info(); }

   std::ostream& gen_prefix(std::ostream& out) const {
     return parent->gen_dbg_prefix(out);
   }

   /**
    * RecoveryHandle
    *
    * We may want to recover multiple objects in the same std::set of
    * messages.  RecoveryHandle is an interface for the opaque
    * object used by the implementation to store the details of
    * the pending recovery operations.
    */
   // 具体后端可在句柄上扩展推送和拉取队列，删除队列由基类共享。
   struct RecoveryHandle {
     // 为恢复数据读写提供用后可丢弃缓存的提示。
     bool cache_dont_need;
     // 按目标分片聚合删除项，每项保存逻辑对象和应恢复到的版本。
     std::map<pg_shard_t, std::vector<std::pair<hobject_t, eversion_t> > > deletes;

     // 默认不要求恢复路径丢弃缓存。
     RecoveryHandle(): cache_dont_need(false) {}
     // 允许经基类指针释放具体后端附加的批次状态。
     virtual ~RecoveryHandle() {}
   };

   /// Get a fresh recovery operation
   // 开启一批尚未发送的恢复操作，后续交给同一后端执行。
   virtual RecoveryHandle *open_recovery_op() = 0;

   /// run_recovery_op: finish the operation represented by h
   // 副本和两种纠删码实现均在派发本批恢复工作后释放句柄，不等网络回复。
   virtual void run_recovery_op(
     RecoveryHandle *h,     ///< [in] op to finish
     int priority           ///< [in] msg priority
     ) = 0;

   // 只为仍缺失删除记录的远端登记任务，不在此删除本地对象。
   void recover_delete_object(const hobject_t &oid, eversion_t v,
			      RecoveryHandle *h);
   // 将每个目标的删除列表拆包发送，连接缺失时跳过该目标。
   void send_recovery_deletes(int prio,
			      const std::map<pg_shard_t, std::vector<std::pair<hobject_t, eversion_t> > > &deletes);

   /**
    * recover_object
    *
    * Triggers a recovery operation on the specified hobject_t
    * onreadable must be called before onwriteable
    *
    * On each replica (primary included), get_parent()->on_not_missing()
    * must be called when the transaction finalizing the recovery
    * is queued.  Similarly, get_parent()->on_readable() must be called
    * when the transaction is applied in the backing store.
    *
    * get_parent()->on_not_degraded() should be called on the primary
    * when writes can resume on the object.
    *
    * obc may be NULL if the primary lacks the object.
    *
    * head may be NULL only if the head/snapdir is missing
    *
    * @param missing [in] std::set of info, missing pairs for queried nodes
    * @param overlaps [in] mapping of object to file offset overlaps
    */
   // 把指定版本的恢复工作加入批次，主端缺对象时可没有对象上下文。
   virtual int recover_object(
     const hobject_t &hoid, ///< [in] object to recover
     eversion_t v,          ///< [in] version to recover
     ObjectContextRef head,  ///< [in] context of the head/snapdir object
     ObjectContextRef obc,  ///< [in] context of the object
     RecoveryHandle *h      ///< [in,out] handle to attach recovery op to
     ) = 0;

   /**
    * true if PGBackend can handle this message while inactive
    *
    * If it returns true, handle_message *must* also return true
    */
   // PG 尚未完成 peering 时，副本后端只提前接收拉取请求，普通写和恢复删除仍须等待。
   virtual bool can_handle_while_inactive(OpRequestRef op) = 0;

   /// gives PGBackend a crack at an incoming message
   // 返回真表示已接管请求，异步回包可能仍在等待存储事务。
   bool handle_message(
     OpRequestRef op ///< [in] message received
     ); ///< @return true if the message was handled

   /// the variant of handle_message that is overridden by child classes
   // 共用恢复消息以外的协议交给子类，副本实现负责普通写及其提交回包。
   virtual bool _handle_message(OpRequestRef op) = 0;

   // 地图变更后复查在途恢复的数据源，撤销已无法继续的拉取。
   virtual void check_recovery_sources(const OSDMapRef& osdmap) = 0;


   /**
    * clean up any temporary on-disk state due to a pg interval change
    */
   // 将跟踪中的临时对象删除加入区间切换事务。
   void on_change_cleanup(ObjectStore::Transaction *t);
   /**
    * implementation should clear itself, contexts blessed prior to on_change
    * won't be called after on_change()
    */
   // 区间切换时 PG 先中止旧写，仍为主时重排请求，再由副本后端销毁待触发的提交回调。
   virtual void on_change() = 0;
   // 清理后端恢复跟踪及其持有的资源。
   virtual void clear_recovery_state() = 0;
   /**
    * Cancel any in-flight backend recovery op for soid.  Safe no-op if
    * the object has no in-flight op.  Must be called before erasing soid
    * from PrimaryLogPG::recovering to keep the two maps in sync.
    */
   // 先取消指定对象的后端操作，再从 PG 恢复表移除它，无在途项时可直接返回。
   virtual void cancel_recovery_op(const hobject_t &soid) = 0;

   // 由具体布局判断现有分片组合能否恢复对象，调用方接管判定器。
   virtual IsPGRecoverablePredicate *get_is_recoverable_predicate() const = 0;
   // 副本池要求可用集合包含本地分片才能直接读，仅有远端副本仍可用于恢复。
   virtual IsPGReadablePredicate *get_is_readable_predicate() const = 0;
   // 副本池没有纠删码数据块，默认返回零。
   virtual unsigned int get_ec_data_chunk_count() const { return 0; };
   // 纠删码实现提供单个条带块的字节数，默认无此布局。
   virtual int get_ec_stripe_chunk_size() const { return 0; };
   // 查询编码器是否支持校验值的编解码，只在纠删码路径调用。
   virtual bool get_ec_supports_crc_encode_decode() const = 0;
   // 默认每份副本保存完整逻辑字节，纠删码实现须按分片换算。
   virtual uint64_t object_size_to_shard_size(const uint64_t size, shard_id_t shard) const { return size; };
   virtual void dump_recovery_info(ceph::Formatter *f) const = 0;
   // 默认所有副本均保存完整对象属性，非主分片分类由纠删码布局定义。
   virtual bool get_is_nonprimary_shard(shard_id_t shard) const {
     return false; // Only EC has nonprimary shards.
   };
   // 默认无需纠删码分片校验信息。
   virtual bool get_is_hinfo_required() const {
     return false; // Only EC can have hinfo.
   }
   // 仅启用优化布局的纠删码后端返回真。
   virtual bool get_is_ec_optimized() const {
     return false; // Only EC can have be ec optimized!
   }
   // 判断可用分片是否足以解码，副本池不能调用此接口。
   virtual bool ec_can_decode(const shard_id_set &available_shards) const = 0;
   // 按当前编码布局将输入拆成以分片号为键的缓冲区。
   virtual shard_id_map<bufferlist> ec_encode_acting_set(
       const bufferlist &in_bl) const = 0;
   // 以给定块大小从现有分片内容解码，结果按分片号索引。
   virtual shard_id_map<bufferlist> ec_decode_acting_set(
       const shard_id_map<bufferlist> &shard_map, int chunk_size) const = 0;
   // 返回条带布局，供区间换算和日志裁剪判断分片职责。
   virtual ECUtil::stripe_info_t ec_get_sinfo() const = 0;
   // 尝试移除已处理的纠删码 OMAP 日志项，默认没有可移除记录。
   virtual bool remove_ec_omap_journal_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry) {
     return false; // Only EC uses ec_omap_journal
   };
   // 返回 OMAP 更新的目标代和丢失删除标记，后者要求先检查目标存在性。
   virtual std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid) {
     return {0, false}; // Only EC uses ec_omap_journal
   };
   // 回收指定版本的删除记录，未使用纠删码 OMAP 日志时无需操作。
   virtual void omap_trim_delete_from_journal(const hobject_t &hoid, const version_t version) {};
   // 逐键回调借用键和值的视图，返回值控制是否继续遍历。
   using OmapIterFunction = std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)>;
   // 从指定定位条件开始遍历对象的 OMAP，将每一对键值交给回调。
   virtual int omap_iterate(
     ObjectStore::CollectionHandle &c_, ///< [in] collection
     const ghobject_t &oid, ///< [in] object
     const ObjectStore::omap_iter_seek_t &start_from,
     ///^ [in] where the iterator should point to at the beginning
     const OmapIterFunction &f ///< [in] function to call for each key/value pair
   ) = 0;
   // 按给定键集合读取存在的值并写入输出映射。
   virtual int omap_get_values(
     ObjectStore::CollectionHandle &c_, ///< [in] collection
     const ghobject_t &oid, ///< [in] object
     const std::set<std::string> &keys, ///< [in] keys to get
     std::map<std::string, ceph::buffer::list> *out ///< [out] returned key/values
   ) = 0;
   // 只读取 OMAP 头，允许返回输入输出错误时由调用者处理。
   virtual int omap_get_header(
     ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
     const ghobject_t &oid, ///< [in] Object containing omap
     ceph::buffer::list *header, ///< [out] omap header
     bool allow_eio ///< [in] don't assert on eio
   ) = 0;
   // 一并读取对象的 OMAP 头和全部键值。
   virtual int omap_get(
     ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
     const ghobject_t &oid, ///< [in] Object containing omap
     ceph::buffer::list *header, ///< [out] omap header
     std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
   ) = 0;
   // 只返回请求键中存在的子集，无需读取各键的值。
   virtual int omap_check_keys(
     ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
     const ghobject_t &oid, ///< [in] Object containing omap
     const std::set<std::string> &keys, ///< [in] Keys to check
     std::set<std::string> *out ///< [out] Subset of keys defined on oid
   ) = 0;
 private:
   // 跟踪区间切换时仍需清除的临时对象名，集合本身不保存数据。
   std::set<hobject_t> temp_contents;
 public:
   // Track contents of temp collection, clear on reset
   // 登记单个临时对象，重复登记不会增加清理次数。
   void add_temp_obj(const hobject_t &oid) {
     temp_contents.insert(oid);
   }
   // 将本次事务新增的临时对象并入清理集合。
   void add_temp_objs(const std::set<hobject_t> &oids) {
     temp_contents.insert(oids.begin(), oids.end());
   }
   // 对象已转正或已安排删除时，取消后续区间清理登记。
   void clear_temp_obj(const hobject_t &oid) {
     temp_contents.erase(oid);
   }
   // 批量撤销本次事务已清理的临时对象登记。
   void clear_temp_objs(const std::set<hobject_t> &oids) {
     // 只移除传入集合中的对象，其他在途恢复仍需保留。
     for (std::set<hobject_t>::const_iterator i = oids.begin();
	  i != oids.end();
	  ++i) {
       // 名称不在跟踪表时无需额外收尾。
       temp_contents.erase(*i);
     }
   }

   // 允许父 PG 经统一接口释放所选池类型的后端。
   virtual ~PGBackend() {}

   /// execute implementation specific transaction
   // 主 PG 在 issue_repop 中移交逻辑事务，副本实现先登记等待者并发出子操作，再排队本地事务。
   // 调用方在 issue_repop 返回后先执行 eval_repop，总回调置位 all_committed 后仅对未中止的写再检查一次。
   virtual void submit_transaction(
     const hobject_t &hoid,               ///< [in] object
     // 统计差额在副本后端生成本地事务前交给父 PG。
     const object_stat_sum_t &delta_stats,///< [in] stat change
     // 写版本标识本次更新，副本实现对零版本跳过本地应用进度通知。
     const eversion_t &at_version,        ///< [in] version
     // 后端接管操作和关联对象上下文，调用方随后不能再使用原事务。
     PGTransactionUPtr &&t,               ///< [in] trans to execute (move)
     // 日志裁剪点受下一参数给出的已提交下界约束。
     const eversion_t &trim_to,           ///< [in] trim log to here
     const eversion_t &pg_committed_to,   ///< [in] lower bound on
                                          ///       committed version
     // 副本实现先编码日志发给对端，再将日志移交本地 PG。
     std::vector<pg_log_entry_t>&& log_entries, ///< [in] log entries for t
     /// [in] hitset history (if updated with this transaction)
     // 仅当本次写更新命中集历史时才附带新值。
     std::optional<pg_hit_set_history_t> &hset_history,
     // 副本后端的在途记录接管回调，回调持有 PG 和 RepGather 引用，区间切换可取消它。
     // 本地提交与对端 ONDISK 确认没有固定到达顺序，最后清空等待集合的一方触发回调。
     Context *on_all_commit,              ///< [in] called when all commit
     // 副本回包按内部复制事务号查找在途操作，找不到时不再推进提交。
     ceph_tid_t tid,                      ///< [in] tid
     // 原请求标识随子操作传递，与本轮复制事务号区分。
     osd_reqid_t reqid,                   ///< [in] reqid
     // 保留原请求供跟踪和排队使用，内部操作可以没有客户端请求。
     OpRequestRef op                      ///< [in] op
     ) = 0;

   /// submit callback to be called in order with pending writes
   // 按写入提交顺序执行回调，副本后端可立即调用，不能据此推断已经落盘。
   virtual void call_write_ordered(std::function<void(void)> &&cb) = 0;

   // 尝试把当前对象改名为版本备份，供可能的回滚使用。
   void try_stash(
     const hobject_t &hoid,
     version_t v,
     ObjectStore::Transaction *t);

   // 将单条日志的逆操作追加到外层事务，要求修改描述可回滚。
   void rollback(
     const pg_log_entry_t &entry,
     ObjectStore::Transaction *t);

   // 允许日志裁剪器访问后端的回滚清理操作。
   friend class LRBTrimmer;
   // 当版本不再允许回滚时，处理备份和待应用的 OMAP 修改。
   void rollforward(
     const pg_log_entry_t &entry,
     ObjectStore::Transaction *t);

   // 日志移出保留范围时清理该条目关联的回滚资源。
   void trim(
     const pg_log_entry_t &entry,
     ObjectStore::Transaction *t);

   // 对象已删除时跳过旧 OMAP 更新，仍回收回滚备份。
   void trim_after_remove(
     const pg_log_entry_t &entry,
     ObjectStore::Transaction *t);

   // 结合前一日志版本维护未写入分片的连续版本区间。
   void partial_write(
     pg_info_t *info,
     eversion_t previous_version,
     const pg_log_entry_t &entry);

   // 删除本地正式对象并同步清理快照映射。
   void remove(
     const hobject_t &hoid,
     ObjectStore::Transaction *t);

 protected:

   // 非空批次收齐子回调后沿原连接确认，汇总结果为 -EAGAIN 时不回包。
   void handle_recovery_delete(OpRequestRef op);
   // 主端先更新回复分片，再用本地和其余分片的缺失表判定对象是否恢复。
   void handle_recovery_delete_reply(OpRequestRef op);

   /// Reapply old attributes
   // 旧值缺失表示撤销新增属性，仅恢复对象信息时不动其他键。
   void rollback_setattrs(
     const hobject_t &hoid,
     std::map<std::string, std::optional<ceph::buffer::list> > &old_attrs,
     ObjectStore::Transaction *t,
     bool only_oi);

   /// Truncate object to rollback append
   // 按写入前的本地分片字节数截断当前代。
   void rollback_append(
     const hobject_t &hoid,
     uint64_t old_shard_size,
     ObjectStore::Transaction *t);

   /// Unstash object to rollback stash
   // 用确定存在的旧版本备份替换当前代。
   void rollback_stash(
     const hobject_t &hoid,
     version_t old_version,
     ObjectStore::Transaction *t);

   /// Unstash object to rollback stash
   // 允许旧代不存在，此时撤销后对象仍不存在。
   void rollback_try_stash(
     const hobject_t &hoid,
     version_t old_version,
     ObjectStore::Transaction *t);

   /// Delete object to rollback create
   // 将创建的逆操作转换为正式对象删除。
   void rollback_create(
     const hobject_t &hoid,
     ObjectStore::Transaction *t) {
     // 复用删除路径以同时撤销快照映射。
     remove(hoid, t);
   }

   /// Clone the extents back into place
   // 从指定旧代按分片内字节偏移复制区间，长度受旧分片大小限制。
   void rollback_extents(
     version_t gen,
     const uint64_t offset,
     uint64_t length,
     const hobject_t &hoid,
     const uint64_t shard_size,
     ObjectStore::Transaction *t);
 public:

   /// Trim object stashed at version
   // 只回收指定代的回滚对象，不删除当前代。
   void trim_rollback_object(
     const hobject_t &hoid,
     version_t gen,
     ObjectStore::Transaction *t);

   /// Whether the object is in the store
   // 按完整物理对象标识检查，只有存储查询成功才返回真。
   bool object_exists(const ghobject_t &oid);

   /// Std::list objects in collection
   // 过滤内部对象后按数量分页，成功时返回续扫标记。
   int objects_list_partial(
     const hobject_t &begin,
     int min,
     int max,
     std::vector<hobject_t> *ls,
     hobject_t *next);

   // 按范围列举当前代，可选地另收集保留代号的历史对象。
   int objects_list_range(
     const hobject_t &start,
     const hobject_t &end,
     std::vector<hobject_t> *ls,
     std::vector<ghobject_t> *gen_obs=0);

   // 单属性读取失败时保留原输出，输出指针可为空。
   int objects_get_attr(
     const hobject_t &hoid,
     const std::string &attr,
     ceph::buffer::list *out);

   // 读取对象属性表，具体后端可按布局调整读取方式。
   virtual int objects_get_attrs(
     const hobject_t &hoid,
     std::map<std::string, ceph::buffer::list, std::less<>> *out);

   // 按逻辑字节范围同步读取，可携带协程句柄供后端等待数据。
   virtual int objects_read_sync(
     const hobject_t &hoid,
     uint64_t off,
     uint64_t len,
     uint32_t op_flags,
     ceph::buffer::list *bl,
     uint64_t object_size,
     std::optional<CoroHandles> coro
   ) = 0;

   // 只走本地读取路径，按指定偏移和长度填充输出缓冲区。
   virtual int objects_read_local(
      const hobject_t &hoid,
      uint64_t off,
      uint64_t len,
      uint32_t op_flags,
      ceph::buffer::list *bl) = 0;

   // 按偏移到长度的映射读取多个范围，交由支持该操作的后端实现。
   virtual int objects_readv_sync(
     const hobject_t &hoid,
     std::map<uint64_t, uint64_t>& m,
     uint32_t op_flags,
     ceph::buffer::list *bl) {
     // 默认显式报告不支持，避免把空缓冲误判为成功读取。
     return -EOPNOTSUPP;
   }

   // 将逻辑字节区间换算为本分片的偏移和长度。
   virtual std::pair<uint64_t, uint64_t> extent_to_shard_extent(
       uint64_t off, uint64_t len) {
     // 完整副本无需转换坐标，原样返回偏移与长度。
     return std::pair(off, len);
   }

   // 判断请求范围是否包含本分片数据，完整副本默认通过。
   virtual bool is_direct_read_local(uint64_t off, uint64_t len) {
     return true;
   }

   /// -EINVAL if a read of a direct read op holds none of this shard's data.
   // 在执行直读前逐项验证普通读和稀疏读的本地覆盖情况。
   int check_direct_read(const std::vector<OSDOp> &ops) {
     // 一次请求可混合多种操作，仅检查带有读区间的这两类操作。
     for (auto &o : ops) {
       // 优化版纠删码按本分片上的区间长度判断交集，旧版纠删码不支持直读。
       if ((o.op.op == CEPH_OSD_OP_READ || o.op.op == CEPH_OSD_OP_SPARSE_READ) &&
           !is_direct_read_local(o.op.extent.offset, o.op.extent.length)) {
         // 任一受检区间在本地没有数据就拒绝整次直读。
         return -EINVAL;
       }
     }
     // 所有受检区间均通过或没有需要检查的操作。
     return 0;
   }

   // 纠删码异步读按区间关联输出和回调，另有整批完成通知，副本池不走此入口。
   virtual void objects_read_async(
     const hobject_t &hoid,
     uint64_t object_size,
     const std::list<std::pair<ec_align_t,
		std::pair<ceph::buffer::list*, Context*>>> &to_read,
     Context *on_complete, bool fast_read = false) = 0;

   // 声明当前后端是否支持清洗自动修复。
   virtual bool auto_repair_supported() const = 0;

   // 对当前对象生成清洗记录，返回负的 EINPROGRESS 时须沿用原游标续扫。
   int be_scan_list(
     const Scrub::ScrubCounterSet& io_counters,
     ScrubMap &map,
     ScrubMapBuilder &pos);

   // 按逻辑字节数、分片号及旧版布局标志推算预期存储大小。
   virtual uint64_t be_get_ondisk_size(uint64_t logical_size,
                                       shard_id_t shard_id,
                                       bool object_is_legacy_ec) const = 0;

   // 由后端增量检查对象内容，未完成时保留当前对象及扫描位置。
   virtual int be_deep_scrub(
     [[maybe_unused]] const Scrub::ScrubCounterSet& io_counters,
     const hobject_t &oid,
     ScrubMap &map,
     ScrubMapBuilder &pos,
     ScrubMap::object &o) = 0;

   // 根据池类型创建副本后端或纠删码切换器，调用方负责管理返回实例。
   static PGBackend *build_pg_backend(
     const pg_pool_t &pool,
     const std::map<std::string,std::string>& profile,
     Listener *l,
     coll_t coll,
     ObjectStore::CollectionHandle &ch,
     ObjectStore *store,
     CephContext *cct,
     ECExtentCache::LRU &ec_extent_cache_lru);
};

#endif
