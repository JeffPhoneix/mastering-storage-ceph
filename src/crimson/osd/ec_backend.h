// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include "erasure-code/ErasureCodeInterface.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "include/buffer_fwd.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "osd/ECCommon.h"
#include "osd/ECUtil.h"
#include "osd/osd_types.h"
#include "pg_backend.h"

namespace crimson::osd {

class PG;

// 把 PG 的对象操作接到共享纠删码流水线，由当前 PG 负责分片消息和日志。
class ECBackend : public PGBackend,
		  public ECCommon
{
  // 按池配置选择编码插件，后续条带计算和解码共用这个实例。
  static ceph::ErasureCodeInterfaceRef create_ec_impl(
    const ec_profile_t& ec_profile);

public:
  // 用 PG 分片身份定位对象，用存储索引选择集合所在的存储实例。
  ECBackend(pg_shard_t whoami,
	    CollectionRef coll,
	    crimson::osd::ShardServices& shard_services,
	    store_index_t store_index,
	    const ec_profile_t& ec_profile,
	    uint64_t stripe_width,
	    bool fast_read,
	    bool allows_ecoverwrites,
	    DoutPrefixProvider &dpp,
	    ECListener &eclistener);
  // 此处立即完成，调用方无法据此判断在途读写已排空。
  seastar::future<> stop() final {
    return seastar::now();
  }
  // 即使主分片不变，重新对等也可能丢弃旧日志对应的更新。
  void on_actingset_changed(bool same_primary) final {
    // peering may drop journaled log entries
    ec_omap_journal.clear_all();
  }

  // the outer future resolves once the sub-write is in the log and
  // submitted to the store, the inner one once it is committed
  // 元组内的等待项跟踪本分片事务提交，外层返回后可退出串行处理阶段。
  using rep_write_ret_t = std::tuple<interruptible_future<>>;
  // 接收主分片发来的子写，必要时先为克隆补齐快照索引。
  interruptible_future<rep_write_ret_t> handle_rep_write_op(
    Ref<MOSDECSubOpWrite>,
    crimson::osd::PG& pg);
  // 主分片按事务号汇总本地和远端的提交确认。
  write_iertr::future<> handle_rep_write_reply(ECSubWriteReply&& op);
  // 借用子读描述直到结果就绪，逐对象返回数据或负错误码。
  ll_read_ierrorator::future<ECSubReadReply> handle_rep_read_op(ECSubRead&);
  // 网络入口持有消息，供异步读取期间引用其中的区间。
  ll_read_ierrorator::future<ECSubReadReply> handle_rep_read_op(Ref<MOSDECSubOpRead>);
  // 汇入一个来源的结果，可能继续补读或结束整笔读。
  ll_read_ierrorator::future<> handle_rep_read_reply(ECSubReadReply& mop);
  // 网络回复的生命周期覆盖结果合并。
  ll_read_ierrorator::future<> handle_rep_read_reply(Ref<MOSDECSubOpReadReply>);
  // 自身分片直接回送结果，跳过网络发送。
  ll_read_ierrorator::future<> local_sub_read(ECSubRead op);
  // Resolves once every earlier local sub-write is in the log. Hold the
  // units while adding log entries another way.
  // PG 提交错误日志时也占用同一个许可，避免越过尚在更新快照索引的子写。
  interruptible_future<seastar::semaphore_units<>> order_local_log();

  // 恢复判定用条带布局和编码规则检查现有分片组合。
  IsPGRecoverablePredicate *get_is_recoverable_predicate() const final {
    return new ECRecPred(&sinfo, ec_impl);
  }
  // 可读还要求可用集合包含当前 PG 分片，仅能解码并不足够。
  IsPGReadablePredicate *get_is_readable_predicate() const final {
    return new ECReadPred(whoami, &sinfo, ec_impl);
  }

  // 缓存之外的属性查询固定返回无数据，调用者应先查对象上下文。
  PGBackend::get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const final;

  // used by PG::PGLogEntryHandler, see osd/PGLogTrimmer.h
  // 日志裁剪借用后端的条带布局解释分片数据。
  const ECUtil::stripe_info_t &ec_get_sinfo() const {
    return sinfo;
  }
  // 返回日志跟踪的代号和丢失标志，无记录时为 NO_GEN 和假。
  std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid) const {
    return ec_omap_journal.get_generation(hoid);
  }
  // 按对象移除对应的键值日志项，并返回移除结果。
  bool remove_ec_omap_journal_entry(
    const hobject_t &hoid,
    const ECOmapJournalEntry &entry) {
    return ec_omap_journal.remove_entry(hoid, entry);
  }
  // 裁剪到删除记录时按版本清理对应的代号信息。
  void omap_trim_delete_from_journal(
    const hobject_t &hoid,
    const version_t version) {
    ec_omap_journal.trim_delete(hoid, version);
  }

  // 保留基类按集合及物理对象读取头部的重载。
  using PGBackend::omap_get_header;

protected:
  // 按指定起点遍历合并后的键值，允许回调提前停止。
  omap_read_iertr::future<ObjectStore::omap_iter_ret_t> omap_iterate(
    const object_info_t& oi,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback) final;
  // 只为日志无法判定的键查询存储。
  omap_read_iertr::future<crimson::os::FuturizedStore::Shard::omap_values_t>
  omap_get_values(
    const object_info_t& oi,
    const std::set<std::string>& keys) final;
  // 按对象信息读取头部，优先采用日志里的新值。
  ll_read_ierrorator::future<ceph::bufferlist> omap_get_header(
    const object_info_t& oi,
    uint32_t op_flags) final;

private:
  // 恢复后端借用相同的编码器、布局和读流水线。
  friend class ECRecoveryBackend;

  /// shard omap merged with the journal
  // 恢复和客户端遍历共用按键合并逻辑。
  ll_read_ierrorator::future<ObjectStore::omap_iter_ret_t> iterate_omap(
    const hobject_t& hoid,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback);
  // 允许恢复直接按对象标识查头部，无须先加载完整对象上下文。
  ll_read_ierrorator::future<ceph::bufferlist> get_omap_header(
    const hobject_t& hoid,
    uint32_t op_flags);
  /// omap part of a sub-read, for recovery
  // 向子读回复补充头部、键值批次和遍历结束标志。
  ll_read_ierrorator::future<> sub_read_omaps(
    const ECSubRead& op,
    ECSubReadReply& reply);

  // 按逻辑字节范围重构数据，越过对象末尾的部分不返回。
  ll_read_ierrorator::future<ceph::bufferlist>
  _read(const hobject_t& hoid,
        uint64_t object_size,
        uint64_t off,
        uint64_t len,
        uint32_t flags) final;
  // 接管事务和涉及的对象引用，分别提供启动与全体提交的等待项。
  rep_op_fut_t
  submit_transaction(const std::set<pg_shard_t> &pg_shards,
       crimson::osd::ObjectContextRef&& obc,
       crimson::osd::ObjectContextRef&& new_clone,
       crimson::osd::ObjectContextRef&& rollback_to,
       crimson::osd::ObjectContextRef&& head_obc,
       ceph::os::Transaction&& txn,
       osd_op_params_t&& req,
       epoch_t min_epoch, epoch_t max_epoch,
       std::vector<pg_log_entry_t>&& log_entries,
       const PGLog &pg_log) final;
  // 重复请求查询在此立即返回，未按请求号或版本查找在途写。
  seastar::future<> request_committed(const osd_reqid_t& reqid,
				       const eversion_t& version) final {
    return seastar::now();
  }

  // snap_txn: the snap mapper keys to apply with the sub-write, if any
  // 将分片修改、日志和可选快照索引合入一次本地提交。
  write_iertr::future<> handle_sub_write(
    pg_shard_t from,
    ECSubWrite&& op,
    ECListener& pg,
    std::optional<ceph::os::Transaction> &&snap_txn);
  // the primary's own sub-write, and its reply to itself
  // 主分片为自身子写排序，提交成功后生成内部确认。
  write_iertr::future<> handle_local_sub_write(
    pg_shard_t from,
    ECSubWrite &op,
    crimson::osd::PG& pg);
  // keeps the primary's own sub-writes in order in the log
  // 单个许可只串行化本地主分片记日志至发起提交的过程。
  seastar::semaphore local_log_order{1};

  // 共享写流水线通过此入口派发给自身，完成靠子写回复通知。
  void handle_sub_write(
    pg_shard_t from,
    OpRequestRef msg,
    ECSubWrite &op,
    const ZTracer::Trace &trace,
    ECListener& eclistener) override;

  // 共享读流水线通过此入口移交本地读取任务。
  void handle_sub_read_n_reply(
    pg_shard_t from,
    ECSubRead &op,
    const ZTracer::Trace &trace) override;

  // 对指定分片字节区间发起一次存储读。
  ll_read_errorator::future<ceph::bufferlist> maybe_chunked_read(
    const hobject_t& obj,
    const ECSubRead& op,
    std::uint64_t off,
    std::uint64_t size,
    std::uint32_t flags);

  // 客户端读按逻辑区间提交，重构结果通过独占回调交付。
  void objects_read_and_reconstruct(
    const std::map<hobject_t, std::list<ec_align_t>> &reads,
    bool fast_read,
    uint64_t object_size,
    GenContextURef<ec_extents_t &&> &&func) override;

  // 写前读沿用写计划已算出的分片请求。
  void objects_read_and_reconstruct_for_rmw(
    std::map<hobject_t, read_request_t> &&to_read,
    GenContextURef<ec_extents_t&&> &&func) override;

  // 编码插件引用由本后端及流水线共享。
  ceph::ErasureCodeInterfaceRef ec_impl;
  // 固定本池条带宽度及逻辑分片与实际分片的映射。
  const ECUtil::stripe_info_t sinfo;

  // 快速读允许冗余请求在满足解码条件时提前完成。
  const bool fast_read;
  // 保存建后端时池是否允许覆盖写的设置。
  const bool allows_ecoverwrites;

  // 维护读事务号与来源分片两个方向的在途索引。
  ECCommon::ReadPipeline read_pipeline;
  // 维护写前读、缓存操作和按序完成的写队列。
  ECCommon::RMWPipeline rmw_pipeline;

  // 让基类按纠删码对象的约定处理属性等操作。
  bool is_erasure() const override { return true; }
};

}
