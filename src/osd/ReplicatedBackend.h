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

#ifndef REPBACKEND_H
#define REPBACKEND_H

#include "PGBackend.h"

// 拉取完成后的续作需要访问后端私有的对象进度。
struct C_ReplicatedBackend_OnPullComplete;
// 为副本池实现整对象读写、复制提交、恢复和深度巡检。
class ReplicatedBackend : public PGBackend {
  // 一次恢复批次只暂存待发消息，跨批次的对象进度归后端管理。
  struct RPGHandle : public PGBackend::RecoveryHandle {
    // 按接收分片聚合已准备好的对象块。
    std::map<pg_shard_t, std::vector<PushOp> > pushes;
    // 按数据来源聚合请求，每项携带本对象的续拉位置。
    std::map<pg_shard_t, std::vector<PullOp> > pulls;
  };
  // 允许恢复线程在本地事务完成后取出对象并接续推送。
  friend struct C_ReplicatedBackend_OnPullComplete;
public:
  // 绑定所属 PG、集合及存储服务，后续读写使用同一集合句柄。
  ReplicatedBackend(
    PGBackend::Listener *pg,
    const coll_t &coll,
    ObjectStore::CollectionHandle &ch,
    ObjectStore *store,
    CephContext *cct);

  // 内部续作需要具体类型来组装下一轮推送。
  /// @see PGBackend::open_recovery_op
  RPGHandle *_open_recovery_op() {
    return new RPGHandle();
  }
  // 通过通用接口创建批次，交给 run_recovery_op 消费并释放。
  PGBackend::RecoveryHandle *open_recovery_op() override {
    return _open_recovery_op();
  }

  // 按指定优先级派发推送、拉取和删除，返回时不保证恢复完成。
  /// @see PGBackend::run_recovery_op
  void run_recovery_op(
    PGBackend::RecoveryHandle *h,
    int priority) override;

  // 本地缺失时准备拉取，否则为缺失同伴准备首块，失败返回负值。
  /// @see PGBackend::recover_object
  int recover_object(
    const hobject_t &hoid,
    eversion_t v,
    ObjectContextRef head,
    ObjectContextRef obc,
    RecoveryHandle *h
    ) override;

  // 根据新映射撤销从下线 OSD 拉取的对象。
  void check_recovery_sources(const OSDMapRef& osdmap) override;

  // 未激活时仅接收恢复拉取请求。
  bool can_handle_while_inactive(OpRequestRef op) override;

  // 接管识别出的复制和恢复消息，其他类型返回假。
  /// @see PGBackend::handle_message
  bool _handle_message(
    OpRequestRef op
    ) override;

  // PG 切换时取消在途总回调、恢复计划和延迟进度通知。
  void on_change() override;
  // 清空推送与拉取两侧进度，并释放它们持有的对象锁。
  void clear_recovery_state() override;
  // 撤销该对象的拉取和各目标推送记录，已交给消息层的块仍可能到达。
  void cancel_recovery_op(const hobject_t &soid) override;

  // 副本的可恢复性只要求候选集合中还存在一份数据。
  class RPCRecPred : public IsPGRecoverablePredicate {
  public:
    // 任一完整副本都能作为恢复来源。
    bool operator()(const std::set<pg_shard_t> &have) const override {
      return !have.empty();
    }
  };
  // 为 PG 提供不依赖具体本机身份的可恢复性判断。
  IsPGRecoverablePredicate *get_is_recoverable_predicate() const override {
    return new RPCRecPred;
  }

  // 本地可读还要求本机就在持有对象的集合内。
  class RPCReadPred : public IsPGReadablePredicate {
    // 保存创建判断器时本 PG 的本地分片身份。
    pg_shard_t whoami;
  public:
    // 固定要检查的分片，后续调用只需传入持有者集合。
    explicit RPCReadPred(pg_shard_t whoami) : whoami(whoami) {}
    // 仅远端有副本时可以恢复，但这里仍判为本地不可读。
    bool operator()(const std::set<pg_shard_t> &have) const override {
      return have.count(whoami);
    }
  };
  // 用当前 PG 的本地身份构造可读性判断器。
  IsPGReadablePredicate *get_is_readable_predicate() const override {
    return new RPCReadPred(get_parent()->whoami_shard());
  }

  void dump_recovery_info(ceph::Formatter *f) const override {
    {
      f->open_array_section("pull_from_peer");
      for (const auto& i : pull_from_peer) {
	f->open_object_section("pulling_from");
	f->dump_stream("pull_from") << i.first;
	{
	  f->open_array_section("pulls");
	  for (const auto& j : i.second) {
	    f->open_object_section("pull_info");
	    ceph_assert(pulling.count(j));
	    pulling.find(j)->second.dump(f);
	    f->close_section();
	  }
	  f->close_section();
	}
	f->close_section();
      }
      f->close_section();
    }
    {
      f->open_array_section("pushing");
      for(const auto& i : pushing) {
	f->open_object_section("object");
	f->dump_stream("pushing") << i.first;
	{
	  f->open_array_section("pushing_to");
	  for (const auto& j : i.second) {
	    f->open_object_section("push_progress");
	    f->dump_stream("pushing_to") << j.first;
	    {
	      f->open_object_section("push_info");
	      j.second.dump(f);
	      f->close_section();
	    }
	    f->close_section();
	  }
	  f->close_section();
	}
	f->close_section();
      }
      f->close_section();
    }
  }

  // 在指定集合按给定起点遍历键值，回调决定是否继续。
  int omap_iterate(
    ObjectStore::CollectionHandle &c_, ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    const ObjectStore::omap_iter_seek_t &start_from,
    ///^ [in] where the iterator should point to at the beginning
    const OmapIterFunction &f ///< [in] function to call for each key/value pair
  ) override {
    return store->omap_iterate(c_, oid, start_from, f);
  }
  // 按指定键集合读取值，结果写入调用方映射。
  int omap_get_values(
    ObjectStore::CollectionHandle &c_, ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    const std::set<std::string> &keys, ///< [in] keys to get
    std::map<std::string, ceph::buffer::list> *out ///< [out] returned key/values
  ) override {
    return store->omap_get_values(c_, oid, keys, out);
  }
  // 读取独立的 OMAP 头，按调用者要求允许返回读错。
  int omap_get_header(
    ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
    const ghobject_t &oid, ///< [in] Object containing omap
    ceph::buffer::list *header, ///< [out] omap header
    bool allow_eio ///< [in] don't assert on eio
  ) override {
    return store->omap_get_header(c_, oid, header, allow_eio);
  }
  // 一次取得对象的 OMAP 头和全部键值。
  int omap_get(
    ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
    const ghobject_t &oid, ///< [in] Object containing omap
    ceph::buffer::list *header, ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
  ) override {
    return store->omap_get(c_, oid, header, out);
  }
  // 只查键是否存在，返回请求键中实际命中的子集。
  int omap_check_keys(
    ObjectStore::CollectionHandle &c_, ///< [in] Collection containing oid
    const ghobject_t &oid, ///< [in] Object containing omap
    const std::set<std::string> &keys, ///< [in] Keys to check
    std::set<std::string> *out ///< [out] Subset of keys defined on oid
  ) override {
    return store->omap_check_keys(c_, oid, keys, out);
  }

  // 按字节区间同步读完整副本，返回实际长度或存储错误。
  int objects_read_sync(
    const hobject_t &hoid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags,
    ceph::buffer::list *bl,
    uint64_t object_size,
    std::optional<CoroHandles> coro
  ) override;

  // 限定在当前本地集合读取，结果写入提供的缓冲区。
  int objects_read_local(
   const hobject_t &hoid,
   uint64_t off,
   uint64_t len,
   uint32_t op_flags,
   ceph::buffer::list *bl) override;

  // 按偏移和长度批量读取区间，仅成功时交还区间映射。
  int objects_readv_sync(
    const hobject_t &hoid,
    std::map<uint64_t, uint64_t>& m,
    uint32_t op_flags,
    ceph::buffer::list *bl) override;

  // 副本池不提供此异步入口，调用会中止。
  void objects_read_async(
    const hobject_t &hoid,
    uint64_t object_size,
    const std::list<std::pair<ec_align_t,
	       std::pair<ceph::buffer::list*, Context*> > > &to_read,
               Context *on_complete,
               bool fast_read = false) override;
  // 纠删码校验能力查询不适用于副本池。
  bool get_ec_supports_crc_encode_decode() const override;
  // 完整对象不使用条带布局，不能走此查询。
  ECUtil::stripe_info_t ec_get_sinfo() const override;
  // 副本恢复通过持有者集合判断，无需纠删码解码判定。
  bool ec_can_decode(const shard_id_set &available_shards) const override;
  // 副本写传输对象事务，禁止调用分片编码入口。
  shard_id_map<bufferlist> ec_encode_acting_set(
      const bufferlist &in_bl) const override;
  // 副本读从单个对象取数据，禁止调用分片解码入口。
  shard_id_map<bufferlist> ec_decode_acting_set(
      const shard_id_map<bufferlist> &shard_map, int chunk_size) const override;

 private:

  // whether peer is in another zone, worked out once per osdmap epoch
  // 比较本机和同伴在池指定层级的父桶。
  bool is_cross_zone(pg_shard_t peer) const;
  // 缓存对应的映射版本，初始为零，版本变化时整表失效。
  mutable epoch_t cross_zone_epoch = 0;
  // 以 OSD 编号为键缓存该节点是否跨区。
  mutable std::map<int, bool> cross_zone_osds;

  // push
  // 同一对象发往不同目标时，各自持有独立的推送状态。
  struct push_info_t {
    // 保存已构造块的结束位置，剩余目标中按键排序的首项还替整组记录续读错误。
    ObjectRecoveryProgress recovery_progress;
    // 保存目标版本、传输范围及可由目标本地克隆的范围。
    ObjectRecoveryInfo recovery_info;
    // 持有数据源上下文，跨越后续推送和确认。
    ObjectContextRef obc;
    // 累计该目标的键数、字节数与对象恢复量。
    object_stat_sum_t stat;
    // 持有为本目标选定的克隆源读锁，收尾时交给 PG 释放。
    ObcLockManager lock_manager;
    // 跨区块的发送时刻，确认后置零表示不再计时。
    utime_t cross_zone_recovery_push_dispatch_time;

    void dump(ceph::Formatter *f) const {
      {
	f->open_object_section("recovery_progress");
	recovery_progress.dump(f);
	f->close_section();
      }
      {
	f->open_object_section("recovery_info");
	recovery_info.dump(f);
	f->close_section();
      }
    }
  };
  // 先按对象再按目标查找，最后一个目标退出才结束整对象恢复。
  std::map<hobject_t, std::map<pg_shard_t, push_info_t>> pushing;

  // pull
  // 主端为每个拉取对象保留一个来源和跨块状态。
  struct pull_info_t {
    // 当前请求的数据源，也用于清除反向索引。
    pg_shard_t from;
    // 拉取目标的对象标识，包含快照身份。
    hobject_t soid;
    // 记录首块标志、字节位置和下一次要取的 OMAP 键。
    ObjectRecoveryProgress recovery_progress;
    // 记录所需版本和区间，未知长度可由首块补齐。
    ObjectRecoveryInfo recovery_info;
    // 恢复克隆时保持头对象及其快照上下文存活。
    ObjectContextRef head_ctx;
    // 首块属性到达后建立目标上下文，完成后供转推使用。
    ObjectContextRef obc;
    // 累计本轮实际保留的数据字节和收到的键数。
    object_stat_sum_t stat;
    // 为真时建议存储层写后无需保留恢复数据缓存。
    bool cache_dont_need;
    // 保护本地复用的克隆源，重算区间前释放旧锁。
    ObcLockManager lock_manager;
    // send_pulls 发出跨区请求时记时，收到非空可用数据后清零，续拉不重置起点。
    utime_t cross_zone_pull_dispatch_time;

    void dump(ceph::Formatter *f) const {
      {
	f->open_object_section("recovery_progress");
	recovery_progress.dump(f);
	f->close_section();
      }
      {
	f->open_object_section("recovery_info");
	recovery_info.dump(f);
	f->close_section();
      }
    }

    // 按当前复制范围的末端和 OMAP 进度判定，不直接采用发送方的 data_complete。
    bool is_complete() const {
      return recovery_progress.is_complete(recovery_info);
    }
  };

  // 以对象为键保留拉取进度，收齐后仍留到本地完成续作。
  std::map<hobject_t, pull_info_t> pulling;

  // Reverse mapping from osd peer to objects being pulled from that peer
  // 从源分片反查仍在等数据的对象，便于下线时批量撤销。
  std::map<pg_shard_t, std::set<hobject_t> > pull_from_peer;
  // 删除正向记录并解锁，默认同时清理来源索引。
  void clear_pull(
    std::map<hobject_t, pull_info_t>::iterator piter,
    bool clear_pull_from_peer = true);
  // 只删除来源关联，保留对象上下文给后续任务。
  void clear_pull_from(
    std::map<hobject_t, pull_info_t>::iterator piter);

  // 副本写入推送块，整批事务完成后沿原连接确认。
  void _do_push(OpRequestRef op);
  // 主端接收拉取结果，按对象安排续拉或转推。
  void _do_pull_response(OpRequestRef op);
  // 同一种推送消息通过接收方的 PG 角色区分语义。
  void do_push(OpRequestRef op) {
    // 主端主动拉取后收到数据，副本则接收主端发起的推送。
    if (is_primary()) {
      _do_pull_response(op);
    } else {
      _do_push(op);
    }
  }
  // 数据源响应一批拉取请求，结果以推送消息返回。
  void do_pull(OpRequestRef op);
  // 用确认推进各对象的推送进度，合并发送下一批数据。
  void do_push_reply(OpRequestRef op);

  // 返回真表示已在输出参数中备好下一块。
  bool handle_push_reply(pg_shard_t peer, const PushReplyOp &op, PushOp *reply);
  // 按请求进度读取数据，无法提供时返回零版本块。
  void handle_pull(pg_shard_t peer, PullOp &op, PushOp *reply);

  // 从本地事务完成回调交给恢复线程的最小对象信息。
  struct pull_complete_info {
    // 用对象名回查仍保留的拉取上下文。
    hobject_t hoid;
    // 无需转推时直接以此累计值报告全局恢复。
    object_stat_sum_t stat;
  };
  // 将拉取结果并入事务，返回真表示需要发送续拉请求。
  bool handle_pull_response(
    pg_shard_t from, const PushOp &op, PullOp *response,
    std::list<pull_complete_info> *to_continue,
    ObjectStore::Transaction *t);
  // 将副本收到的块写进事务，末块同时登记本地恢复。
  void handle_push(pg_shard_t from, const PushOp &op, PushReplyOp *response,
		   ObjectStore::Transaction *t, bool is_repair);

  // 按实际需要裁剪区间，并同步提取紧凑载荷中对应的字节。
  static void trim_pushed_data(const interval_set<uint64_t> &copy_subset,
			       const interval_set<uint64_t> &intervals_received,
			       ceph::buffer::list data_received,
			       interval_set<uint64_t> *intervals_usable,
			       ceph::buffer::list *data_usable);
  // 报告源端无法满足请求，再清掉这次拉取的状态。
  void _failed_pull(pg_shard_t from, const hobject_t &soid);

  // 同一目标的推送按累计代价和块数拆批。
  void send_pushes(int prio, std::map<pg_shard_t, std::vector<PushOp> > &pushes);
  // 以零版本和原对象名构造拉取失败响应。
  void prep_push_op_blank(const hobject_t& soid, PushOp *op);
  // 按来源合并拉取请求并移交消息层。
  void send_pulls(
    int priority,
    std::map<pg_shard_t, std::vector<PullOp> > &pulls);

  // 按字节和键数预算读取下一块，可选返回新进度和累计统计。
  int build_push_op(const ObjectRecoveryInfo &recovery_info,
		    const ObjectRecoveryProgress &progress,
		    ObjectRecoveryProgress *out_progress,
		    PushOp *out_op,
		    object_stat_sum_t *stat = 0,
                    bool cache_dont_need = true);
  // 把区间、空洞和元数据追加到事务，多块时经临时对象转正。
  void submit_push_data(const ObjectRecoveryInfo &recovery_info,
			bool first,
			bool complete,
			bool clear_omap,
			bool cache_dont_need,
			interval_set<uint64_t> &data_zeros,
			const interval_set<uint64_t> &intervals_included,
			ceph::buffer::list data_included,
			ceph::buffer::list omap_header,
			const std::map<std::string, ceph::buffer::list, std::less<>> &attrs,
			const std::map<std::string, ceph::buffer::list> &omap_entries,
			ObjectStore::Transaction *t);
  // 数据齐全后追加从本地快照克隆剩余区间的指令。
  void submit_push_complete(const ObjectRecoveryInfo &recovery_info,
			    ObjectStore::Transaction *t);

  // 从新旧两个方向找可锁定的克隆源，缩小网络复制范围。
  void calc_clone_subsets(
    SnapSet& snapset, const hobject_t& poid, const pg_missing_t& missing,
    const hobject_t &last_backfill,
    interval_set<uint64_t>& data_subset,
    std::map<hobject_t, interval_set<uint64_t>>& clone_subsets,
    ObcLockManager &lock_manager);
  // 为本地缺失版本选择拉取来源并建立正反向记录。
  void prepare_pull(
    eversion_t v,
    const hobject_t& soid,
    ObjectContextRef headctx,
    RPGHandle *h);
  // 返回已准备推送的目标数，负值表示首块准备失败。
  int start_pushes(
    const hobject_t &soid,
    ObjectContextRef obj,
    RPGHandle *h);
  // 依据指定目标的回填进度和缺失状态选择复用方案。
  int prep_push_to_replica(
    ObjectContextRef obc, const hobject_t& soid, pg_shard_t peer,
    PushOp *pop, bool cache_dont_need = true);
  // 没有快照复用条件时按整个对象准备推送。
  int prep_push(
    ObjectContextRef obc,
    const hobject_t& oid, pg_shard_t dest,
    PushOp *op,
    bool cache_dont_need);
  // 接管克隆源锁，保存目标专属计划并构造首块。
  int prep_push(
    ObjectContextRef obc,
    const hobject_t& soid, pg_shard_t peer,
    eversion_t version,
    interval_set<uint64_t> &data_subset,
    std::map<hobject_t, interval_set<uint64_t>>& clone_subsets,
    PushOp *op,
    bool cache,
    ObcLockManager &&lock_manager);
  // 仅在头对象的脏区间内寻找可从旧快照复用的部分。
  void calc_head_subsets(
    ObjectContextRef obc, SnapSet& snapset, const hobject_t& head,
    const pg_missing_t& missing,
    const hobject_t &last_backfill,
    interval_set<uint64_t>& data_subset,
    std::map<hobject_t, interval_set<uint64_t>>& clone_subsets,
    ObcLockManager &lock_manager);
  // 收到首块属性后按当前快照集合重新选源并更新锁。
  ObjectRecoveryInfo recalc_subsets(
    const ObjectRecoveryInfo& recovery_info,
    SnapSetContext *ssc,
    ObcLockManager &lock_manager);

  // 主端用同一份在途记录汇集本地提交和各副本落盘确认。
  /**
   * Client IO
   */
  struct InProgressOp : public RefCountedObject {
    // 复制事务号用于匹配回包，区别于客户端请求标识。
    ceph_tid_t tid;
    // 每个待提交分片占一项，包含主端本机和参与恢复、回填的目标。
    std::set<pg_shard_t> waiting_for_commit;
    // 持有上层总回调，集齐时由 complete 消费，取消时直接删除，两条路径都要置空。
    Context *on_commit;
    // 保留原请求用于存储排队和跟踪，内部写入可没有客户端请求。
    OpRequestRef op;
    // 本次写的 PG 版本，与用于回包匹配的事务号分开保存。
    eversion_t v;
    // 按远端分片分别记录跨区发送时刻，供落盘回包计算耗时。
    std::map<pg_shard_t, utime_t> cross_zone_write_dispatch_time;
    // 等待集合清空表示再无待确认分片，回调是否有效还需另查。
    bool done() const {
      return waiting_for_commit.empty();
    }
  private:
    FRIEND_MAKE_REF(InProgressOp);
    // 创建时保存上层回调，提交路径在发送消息前填入参与者。
    InProgressOp(ceph_tid_t tid, Context *on_commit, OpRequestRef op, eversion_t v)
      :
	tid(tid), on_commit(on_commit),
	op(op), v(v) {}
  };
  // 在 PG 锁下按事务号归集确认，本地提交回调另持引用，移除表项不会使其悬空。
  std::map<ceph_tid_t, ceph::ref_t<InProgressOp>> in_progress_ops;

  // 空闲计时到期时把最新提交位置发给其他服务分片。
  /// Invoked by pct_callback to update PCT after a pause in IO
  void send_pct_update();

  // 消费独立进度通知，不把它算作某笔写的提交确认。
  /// Handle MOSDPGPCT message
  void do_pct(OpRequestRef op);

  // 在途表为空且共同特性和池配置允许时才安排通知。
  /// Kick pct timer if repop_queue is empty
  void maybe_kick_pct_update();

  // 新事务或 PG 变化时撤销已安排的通知。
  /// Kick pct timer if repop_queue is empty
  void cancel_pct_update();

  // 计时器通过此对象管理 PG 生存期并在 PG 锁下读取提交进度。
  struct pct_callback_t final : public common::intrusive_timer::callback_t {
    // 借用所属后端，定时期间通过 PG 引用维持其生命周期。
    ReplicatedBackend *backend;

    // 每个后端绑定一个可取消的定时回调。
    pct_callback_t(ReplicatedBackend *backend) : backend(backend) {}

    // 与提交和 PG 切换路径共用 PG 锁，串行访问提交状态。
    void lock() override {
      return backend->parent->pg_lock();
    }
    // 定时器完成受保护的操作后释放 PG 锁。
    void unlock() override {
      return backend->parent->pg_unlock();
    }
    // 定时器持有任务期间为所属 PG 增加引用。
    void add_ref() override {
      return backend->parent->pg_add_ref();
    }
    // 定时器不再需要任务时归还 PG 引用。
    void dec_ref() override {
      return backend->parent->pg_dec_ref();
    }
    // 实际触发时重新取当前进度，避免发送安排时的旧值。
    void invoke() override {
      return backend->send_pct_update();
    }
  } pct_callback;
public:
  // 允许本地存储回调访问私有的在途记录和提交入口。
  friend class C_OSD_OnOpCommit;

  // 写入在提交函数内同步排队，顺序回调可立即执行，不能据此推断落盘。
  void call_write_ordered(std::function<void(void)> &&cb) override {
    // ReplicatedBackend submits writes inline in submit_transaction, so
    // we can just call the callback.
    cb();
  }

  // 接管事务、日志和总回调，返回时本地已排队，集齐各分片的提交后才通知上层。
  void submit_transaction(
    const hobject_t &hoid,
    const object_stat_sum_t &delta_stats,
    const eversion_t &at_version,
    PGTransactionUPtr &&t,
    const eversion_t &trim_to,
    const eversion_t &pg_committed_to,
    std::vector<pg_log_entry_t>&& log_entries,
    std::optional<pg_hit_set_history_t> &hset_history,
    Context *on_all_commit,
    ceph_tid_t tid,
    osd_reqid_t reqid,
    OpRequestRef op
    ) override;

private:
  // 为单个分片选择实际或空对象事务，两种消息都带日志。
  Message * generate_subop(
    const hobject_t &soid,
    const eversion_t &at_version,
    ceph_tid_t tid,
    osd_reqid_t reqid,
    eversion_t pg_trim_to,
    eversion_t pg_committed_to,
    hobject_t new_temp_oid,
    hobject_t discard_temp_oid,
    const ceph::buffer::list &log_entries,
    std::optional<pg_hit_set_history_t> &hset_history,
    std::optional<hobject_t> &migration_watermark,
    ObjectStore::Transaction &op_t,
    pg_shard_t peer,
    const pg_info_t &pinfo);
  // 在主端附加本地日志前，向所有其他参与分片分发复制消息。
  void issue_op(
    const hobject_t &soid,
    const eversion_t &at_version,
    ceph_tid_t tid,
    osd_reqid_t reqid,
    eversion_t pg_trim_to,
    eversion_t pg_committed_to,
    hobject_t new_temp_oid,
    hobject_t discard_temp_oid,
    const std::vector<pg_log_entry_t> &log_entries,
    std::optional<pg_hit_set_history_t> &hset_history,
    std::optional<hobject_t> &migration_watermark,
    InProgressOp *op,
    ObjectStore::Transaction &op_t);
  // 本机提交时移除自身，若已集齐则通知上层。
  void op_commit(const ceph::ref_t<InProgressOp>& op);
  // 按事务号和来源归集副本确认，只有 ONDISK 才解除等待。
  void do_repop_reply(OpRequestRef op);
  // 副本接收复制请求，将本地元数据和对象操作按序组成一个批次。
  void do_repop(OpRequestRef op);

  // 副本在异步提交期间保留的回包依据。
  struct RepModify {
    // 保持收到的复制消息存活，以便回包沿用事务号和映射边界。
    OpRequestRef op;
    // 初始为假，存储提交回调执行时置真。
    bool committed;
    // 回包目标是请求来源 OSD，接收路径赋值前为负一。
    int ackerosd;
    // 处理本次日志前保存的完整版本，用作提交回包中的落盘进度。
    eversion_t last_complete;
    // 记录接收时的本地映射版本，提交回调是否过期由 bless_context 自己保存的版本判定。
    epoch_t epoch_started;

    // opt 承接主端对象事务，localt 保存本地日志及额外清理操作。
    ObjectStore::Transaction opt, localt;
    
    // 初始化回包状态，并按共同特性创建本地事务。
    RepModify(uint64_t features)
      : committed(false),
        ackerosd(-1),
        epoch_started(0),
        localt(features) {
    }
  };
  // 接收路径退出后，提交回调仍通过共享引用保留原请求和处理日志前的完整版本。
  typedef std::shared_ptr<RepModify> RepModifyRef;

  // 将副本存储层的提交通知转入回包流程。
  struct C_OSD_RepModifyCommit;

  // 更新本地完整落盘位置并向原请求方发送 ONDISK。
  void repop_commit(RepModifyRef rm);
  // 是否支持自动修复取决于存储层是否内建校验和。
  bool auto_repair_supported() const override { return store->has_builtin_csum(); }

  // 深度巡检使用顺序读取和读后无需保留缓存的提示。
  static inline const uint32_t scrub_fadvise_flags{
      CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL |
      CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
      CEPH_OSD_OP_FLAG_SCRUB};

  // 按构建器的断点分轮计算数据和 OMAP 摘要。
  int be_deep_scrub(
    const Scrub::ScrubCounterSet& io_counters,
    const hobject_t &poid,
    ScrubMap &map,
    ScrubMapBuilder &pos,
    ScrubMap::object &o) override;

  // 返回空值可接着检查 OMAP，有值则本轮必须立即返回该结果。
  /**
   * an auxiliary used by ReplicatedBackend::be_deep_scrub(), to
   * read the data of the object being scrubbed, and calculate
   * its digest (CRC).
   * If a value other than std::nullopt is returned, the calling function
   * is expected to return immediately with that value. The possible
   * return values are -EINPROGRESS (indicating that we have not reached the
   * end of the object yet), or 0 (indicating a read error).
   */
  std::optional<int32_t> be_deep_scrub_read_data(
    const Scrub::ScrubCounterSet& io_counters,
    const hobject_t& poid,
    ScrubMapBuilder& pos,
    ScrubMap::object& smap_object);

  // 完整副本无需按分片换算，直接采用逻辑字节数。
  uint64_t be_get_ondisk_size(uint64_t logical_size,
                              shard_id_t unused,
                              bool unused2) const final {
    return logical_size;
  }
};

#endif
