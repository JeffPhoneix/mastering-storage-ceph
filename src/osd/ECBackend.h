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

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>

#include "ECCommon.h"
#include "ECExtentCache.h"
#include "ECListener.h"
#include "ECTypes.h"
#include "ECUtil.h"
#include "OSD.h"
#include "PGBackend.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "include/buffer.h"
#include "osd/scrubber/scrub_backend.h"
#include "Coroutines.h"

/* This file is soon going to be replaced (before next release), so we are going
 * to simply ignore all deprecated warnings.
 * */

//forward declaration
// 分片写请求携带可被接收端移走的存储事务。
struct ECSubWrite;
// 写回复用事务号和提交标志推进主端等待队列。
struct ECSubWriteReply;
// 分片读请求按对象列出本地字节范围及附带的元数据需求。
struct ECSubRead;
// 读回复分别携带各对象的结果和错误，交给发起端合并。
struct ECSubReadReply;
// PGBackend 的实际派发入口同时持有新旧两套实现。
class ECSwitch;

class ECSwitch;

// ECSwitch 按池优化标志初选后端，区间变化时先清理原实现，再允许从 ECBackendL 切到这里。
class ECBackend : public ECCommon {
 public:
  // 创建一批恢复工作的句柄，调用方应交回同一实现运行并释放。
  PGBackend::RecoveryHandle *open_recovery_op();

  // 启动批内恢复并发送删除请求，返回时各对象仍可能等待分片回复。
  void run_recovery_op(
      PGBackend::RecoveryHandle *h,
      int priority
    );

  // 把指定版本的对象加入批次，快照可借用头对象的快照集合。
  int recover_object(
      const hobject_t &hoid,
      eversion_t v,
      ObjectContextRef head,
      ObjectContextRef obc,
      PGBackend::RecoveryHandle *h
    );

  // 返回真表示已接管消息，后续提交或恢复可以异步完成。
  bool _handle_message(OpRequestRef op);
  // 本实现不接受在 PG 未激活时提前处理子操作。
  bool can_handle_while_inactive(OpRequestRef op);

  // 友元声明本身不会注册应用回调，本实现的子写确认由提交回调触发。
  friend struct SubWriteApplied;
  // 允许存储提交回调把本分片的结果交还后端。
  friend struct SubWriteCommitted;
  // 主端直接合并本地确认，其余分片向主端发送提交回复。
  void sub_write_committed(
      ceph_tid_t tid,
      eversion_t version,
      eversion_t last_complete,
      const ZTracer::Trace &trace
    );
  // 消费子写事务并把日志和本地清理操作一起交给存储层。
  void handle_sub_write(
      pg_shard_t from,
      OpRequestRef msg,
      ECSubWrite &op,
      const ZTracer::Trace &trace,
      ECListener &eclistener
    ) override;
  // 按本分片坐标读取数据和元数据，由调用者负责投递回复。
  void handle_sub_read(
      pg_shard_t from,
      const ECSubRead &op,
      ECSubReadReply *reply,
      const ZTracer::Trace &trace
    );
  // 公共读流水线仅在 Crimson 条件分支中调用此本地短路入口。
  void handle_sub_read_n_reply(
    pg_shard_t from,
    ECSubRead &op,
    const ZTracer::Trace &trace
#ifdef WITH_CRIMSON
    ) override;
#else
    );
#endif
  // 仅提交确认能递减该写操作尚待确认的分片数。
  void handle_sub_write_reply(
      pg_shard_t from,
      const ECSubWriteReply &op,
      const ZTracer::Trace &trace
    );
  // 接管读缓冲并判断能否解码、要不要补读或继续等待。
  void handle_sub_read_reply(
      pg_shard_t from,
      ECSubReadReply &op,
      const ZTracer::Trace &trace
    );

  // 新映射中恢复源下线时取消受影响对象，必要时延后结束整批读。
  /// @see ReadOp below
  void check_recovery_sources(const OSDMapRef &osdmap);

  // PG 切换区间时撤销旧读写，再丢弃缓存及恢复进度。
  void on_change();
  // 清空所有对象的恢复状态，不负责清理读流水线。
  void clear_recovery_state();
  // 只移除对象的恢复记录，记录缺失时公共层跳过迟到的恢复读结果和推送确认。
  void cancel_recovery_op(const hobject_t &soid);

  void dump_recovery_info(ceph::Formatter *f) const;

  // 将回调交给区间缓存按写顺序执行，并要求下一写覆盖全部分片。
  void call_write_ordered(std::function<void(void)> &&cb) {
    rmw_pipeline.call_write_ordered(std::move(cb));
  }

  // 接管 PG 事务和完成回调，等写队列按序满足提交条件再通知调用方。
  void submit_transaction(
      const hobject_t &hoid,
      const object_stat_sum_t &delta_stats,
      const eversion_t &at_version,
      PGTransactionUPtr &&t,
      const eversion_t &trim_to,
      const eversion_t &pg_committed_to,
      std::vector<pg_log_entry_t> &&log_entries,
      std::optional<pg_hit_set_history_t> &hset_history,
      Context *on_all_commit,
      ceph_tid_t tid,
      osd_reqid_t reqid,
      OpRequestRef op
    );

  // ECSwitch 要求启用优化且提供协程句柄，缺任一条件就返回 -EOPNOTSUPP。
  int objects_read_sync(
    const hobject_t &hoid,
    uint64_t object_size,
    const std::list<std::pair<ec_align_t,
    std::pair<ceph::buffer::list*, Context*>>> &to_read,
    CoroHandles coro
  );

  // 只返回逻辑范围在当前分片上的部分，要求调用前已排除本地缺失。
  int objects_read_local(
    const hobject_t &hoid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags,
    ceph::buffer::list *bl
  );

  // 将对象字节区间投影为本地分片的偏移和长度。
  std::pair<uint64_t, uint64_t> extent_to_shard_extent(uint64_t off, uint64_t len);

  // 非零交集只表明本片有数据，直读能力和缺失状态另行检查。
  bool is_direct_read_local(uint64_t off, uint64_t len) {
    return extent_to_shard_extent(off, len).second != 0;
  }

  // 消费分片区间表，成功后将其改写为对象逻辑区间表。
  int objects_readv_sync(const hobject_t &hoid,
     std::map<uint64_t, uint64_t>& m,
     uint32_t op_flags,
     ceph::buffer::list *bl);

  // 由读流水线选择来源并按客户端提交顺序交付重建结果。
  /**
   * Async read mechanism
   *
   * Async reads use the same async read mechanism as does recovery.
   * CallClientContexts is responsible for reconstructing the response
   * buffer as well as for calling the callbacks.
   *
   * One tricky bit is that two reads may possibly not read from the same
   * std::set of replicas.  This could result in two reads completing in the
   * wrong (from the interface user's point of view) order.  Thus, we
   * maintain a queue of in progress reads (@see in_progress_client_reads)
   * to ensure that we always call the completion callback in order.
   *
   * Another subtly is that while we may read a degraded object, we will
   * still only perform a client read from shards in the acting std::set.  This
   * ensures that we won't ever have to restart a client initiated read in
   * check_recovery_sources.
   */
  void objects_read_and_reconstruct(
      const std::map<hobject_t, std::list<ec_align_t>> &reads,
      bool fast_read,
      uint64_t object_size,
      GenContextURef<ECCommon::ec_extents_t&&> &&func
    ) override;

  // 写计划已给出分片需求，直接移交请求表和完成回调。
  /**
   * Async read mechanism for read-modify-write (RMW) code paths. Here wthe
   * client already knows the set of shard reads that are required, so these
   * can be passed in directly.  The "fast_read" mechanism is not needed.
   *
   * Otherwise this is the same as objects_read_and_reconstruct.
   */
  void objects_read_and_reconstruct_for_rmw(
      std::map<hobject_t, read_request_t> &&reads,
      GenContextURef<ECCommon::ec_extents_t&&> &&func
    ) override;

  // 接管逐段回调和总回调，输出缓冲仍由调用方持有，取消时只销毁未执行的回调。
  void objects_read_async(
      const hobject_t &hoid,
      uint64_t object_size,
      const std::list<std::pair<ec_align_t,
                                std::pair<ceph::buffer::list*, Context*>>> &
      to_read,
      Context *on_complete,
      bool fast_read = false
    );

  // 深度清理用它判断摘要所对应的分片能否恢复整套块，普通读只判断本次所需的片。
  bool ec_can_decode(const shard_id_set &available_shards) const;
  // 为校验等调用者生成按分片号索引的编码结果。
  shard_id_map<bufferlist> ec_encode_acting_set(const bufferlist &in_bl) const;
  // 指定每块字节数，从现有块求出缺失块的内容。
  shard_id_map<bufferlist> ec_decode_acting_set(
      const shard_id_map<bufferlist> &shard_map, int chunk_size) const;
  // 按值提供当前条带布局，供调用者解释分片位置。
  ECUtil::stripe_info_t ec_get_sinfo() const;

 private:
  // 批次的实际分配和消费使用下方恢复后端内嵌的句柄类型。
  friend struct ECRecoveryHandle;

  // 只放行客户端读队列中从队首起连续就绪的回调。
  void kick_reads();

  // 此处仅声明单区间接口，协程同步读实际进入 objects_read_sync。
  int _objects_read_sync(
    const hobject_t &hoid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags,
    ceph::buffer::list *bl
  );

public:
  // 将公共恢复状态机接到经典 OSD 的对象上下文和事务队列。
  struct ECRecoveryBackend : RecoveryBackend {
    // 公共层使用 EC 监听器调度分片读，派生层另留 PG 监听器用于提交。
    ECRecoveryBackend(CephContext *cct,
                      const coll_t &coll,
                      ceph::ErasureCodeInterfaceRef ec_impl,
                      const ECUtil::stripe_info_t &sinfo,
                      ReadPipeline &read_pipeline,
                      PGBackend::Listener *parent,
                      ECBackend *)
      : RecoveryBackend(cct, coll, std::move(ec_impl), sinfo, read_pipeline,
                        parent->get_eclistener()),
        parent(parent) {}

    // 批内对象尚未进入按对象索引的在途恢复表。
    struct ECRecoveryHandle;

    // 分配空批次，释放责任归外层运行入口。
    ECRecoveryHandle *open_recovery_op();

    // 把批内记录复制到长期状态表并集中派发本轮请求。
    void run_recovery_op(
      ECRecoveryHandle &h,
      int priority);

    // 接管恢复事务和按目标 OSD 聚合的回复，等应用与提交均完成再发送。
    void commit_txn_send_replies(
        ceph::os::Transaction &&txn,
        std::map<int, MOSDPGPushReply*> replies) override;

    // 缺少上下文时用恢复读取得的属性加载对象并补齐逻辑大小。
    void maybe_load_obc(
      const std::map<std::string, ceph::bufferlist, std::less<>>& raw_attrs,
      RecoveryOp &op) final;

    // 返回经典 PG 接口以查找对象或包装异步回调。
    PGBackend::Listener *get_parent() const { return parent; }

   private:
    // 由所属 PG 提供，借用期随恢复后端所在的 PG。
    PGBackend::Listener *parent;
  };

  friend std::ostream &operator<<(std::ostream &lhs,
                                  const RecoveryBackend::RecoveryOp &rhs
    );
  // 恢复批次汇集待发读取、推送、回复和接收端事务。
  friend struct RecoveryMessages;
  // 恢复读的实际完成器由公共层在派发读请求时创建。
  friend struct OnRecoveryReadComplete;
  // 完成器逐对象处理失败或重建，批末再派发下一轮工作。
  friend struct RecoveryReadCompleter;

  // 接收恢复数据，在公共层构造事务前后核算远端回填字节。
  void handle_recovery_push(
      const PushOp &op,
      RecoveryMessages *m,
      bool is_repair
    );

  // 借用所属 PG，获取当前角色、缺失集合和事务提交入口。
  PGBackend::Listener *parent;
  // 读取本 OSD 的运行配置，包括分片错误处理策略。
  CephContext *cct;
  // 外层分派器持有本实例，并提供集合句柄、存储和映射版本。
  ECSwitch *switcher;
  // 客户端、写前补读和恢复共用的在途读表及回复汇聚入口。
  ReadPipeline read_pipeline;
  // 管理写前读、区间缓存和按提交顺序排列的写操作。
  RMWPipeline rmw_pipeline;
  // 按对象维护恢复进度，借用上面的读流水线获取重建输入。
  ECRecoveryBackend recovery_backend;

  // 保留池所选编码插件的共享引用，布局和解码判断须与其一致。
  ceph::ErasureCodeInterfaceRef ec_impl;

  // 向各条路径提供同一 PG 监听器。
  PGBackend::Listener *get_parent() const { return parent; }

  // 将跨区域的分片号归到区域内，再由插件判断能否恢复全套分片。
  std::unique_ptr<ECRecPred> get_is_recoverable_predicate() const {
    return std::make_unique<ECRecPred>(&sinfo, ec_impl);
  }

  // 返回每条带的数据块数，不含校验块。
  unsigned get_ec_data_chunk_count() const {
    return sinfo.get_k();
  }

  // 返回单个分片在一条带内占用的字节数。
  int get_ec_stripe_chunk_size() const {
    return sinfo.get_chunk_size();
  }

  // 深度清理据此决定能否用编码插件校验分片摘要。
  bool get_ec_supports_crc_encode_decode() const {
    return sinfo.supports_encode_decode_crcs();
  }

  // 按具体分片计算逻辑对象对应的存储字节数，尾条带可能不满。
  uint64_t object_size_to_shard_size(const uint64_t size, shard_id_t shard
    ) const {
    return sinfo.object_size_to_shard_size(size, shard);
  }

  // 查询池布局是否排除此分片担任主分片，区别于当前是否当选。
  uint64_t get_is_nonprimary_shard(shard_id_t shard) const {
    return sinfo.is_nonprimary_shard(shard);
  }

  // 跨区域绝对编号先反查原始块号，再按插件映射得到区域内编号。
  /// Relative (per-zone) shard ID for this OSD; use instead of
  /// whoami_shard().shard when indexing EC per-zone structures.
  shard_id_t whoami_rel_shard() const {
    shard_id_t abs = get_parent()->whoami_shard().shard;
    return sinfo.get_shard(sinfo.get_raw_shard(abs));
  }

  // 可读判定还要求给定的本地分片在可用集合中。
  std::unique_ptr<ECReadPred>
  get_is_readable_predicate(pg_shard_t whoami) const {
    return std::make_unique<ECReadPred>(whoami, &sinfo, ec_impl);
  }

  // 保存条带宽度及块号映射，前面的流水线持有对此布局的引用。
  const ECUtil::stripe_info_t sinfo;

  // 同时返回状态、含内部属性的映射和本地分片字节数。
  std::tuple<
    int,
    std::map<std::string, ceph::bufferlist, std::less<>>,
    size_t
  > get_attrs_n_size_from_disk(const hobject_t &hoid);

 public:
  // 读取当前分片无代次对象的存储统计。
  int object_stat(const hobject_t &hoid, struct stat *st);
  // ECSwitch 构造两套后端时传入同一插件和以字节计的条带宽度。
  ECBackend(
      PGBackend::Listener *pg,
      CephContext *cct,
      ceph::ErasureCodeInterfaceRef ec_impl,
      uint64_t stripe_width,
      ECSwitch *s,
      ECExtentCache::LRU &ec_extent_cache_lru
    );

  // 就地过滤已读属性中的内部哈希信息，底层读取由 ECSwitch 先做。
  int objects_get_attrs(
      const hobject_t &hoid,
      std::map<std::string, ceph::buffer::list, std::less<>> *out
    );

  // 告知清理流程本后端支持自动修复。
  bool auto_repair_supported() const { return true; }

  // 按步长累计当前分片摘要，返回负 EINPROGRESS 时保留位置供续读。
  int be_deep_scrub(
      const Scrub::ScrubCounterSet& io_counters,
      const hobject_t &poid,
      ScrubMap &map,
      ScrubMapBuilder &pos,
      ScrubMap::object &o
    );

  // 校验盘上大小时按对象自身的旧格式标记选择计算方式。
  uint64_t be_get_ondisk_size(uint64_t logical_size, shard_id_t shard_id,
      bool object_is_legacy_ec) const {
    // 即使池已切换实现，旧对象的各分片仍按整块补齐。
    if (object_is_legacy_ec) {
      // In legacy EC, all shards were padded to the next chunk boundry.
      return sinfo.ro_offset_to_next_chunk_offset(logical_size);
    }
    // 新格式按分片实际承载的尾部长度计算。
    return object_size_to_shard_size(logical_size, shard_id);
  }

  // 按对象和版本撤销一条待处理或已处理的键值日志。
  bool remove_ec_omap_journal_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  // 返回尚未裁剪的最早删除代次及其丢失删除标记。
  std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid);
  // 只裁剪指定版本的删除记录，保留其他代次。
  void omap_trim_delete_from_journal(const hobject_t &hoid, const version_t version);

  // 回调在当前键值上决定继续还是停止遍历。
  using OmapIterFunction = std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)>;
  // 合并日志和存储有序遍历，零为耗尽，正一为主动停止，负值为错误。
  int omap_iterate (
    ObjectStore::CollectionHandle &c_, ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    const ObjectStore::omap_iter_seek_t &start_from, ///< [in] where the iterator should point to at the beginning
    const OmapIterFunction &f, ///< [in] function to call for each key/value pair
    ObjectStore *store
  );

  // 先从日志判定点更新和删除，再查剩余键的存储值。
  int omap_get_values(
    ObjectStore::CollectionHandle &c_, ///< [in] collection
    const ghobject_t &oid,              ///< [in] object
    const std::set<std::string> &keys,  ///< [in] keys to get
    std::map<std::string, ceph::buffer::list> *out, ///< [out] returned key/values
    ObjectStore *store
  );

  // 日志中即使是空头部也覆盖盘上值，回退读取时透传容错选项。
  int omap_get_header(
    ObjectStore::CollectionHandle &c_,    ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    bool allow_eio, ///< [in] don't assert on eio
    ObjectStore *store
  );

  // 在完整盘上视图上先应用范围删除，再应用逐键变更。
  int omap_get(
    ObjectStore::CollectionHandle &c_,    ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out, /// < [out] Key to value map
    ObjectStore *store
  );

  // 只返回存在的键，已由日志判定的键不再向存储层查询。
  int omap_check_keys(
    ObjectStore::CollectionHandle &c_,    ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    const std::set<std::string> &keys, ///< [in] Keys to check
    std::set<std::string> *out,         ///< [out] Subset of keys defined on oid
    ObjectStore *store
  );

};
