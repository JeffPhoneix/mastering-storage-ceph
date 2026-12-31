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

#include <boost/intrusive/set.hpp>
#include <boost/intrusive/list.hpp>

#include "ECCommonL.h"
#include "OSD.h"
#include "PGBackend.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "ECUtilL.h"
#include "ECTransactionL.h"
#include "ECExtentCacheL.h"

//forward declaration
struct ECSubWrite;
struct ECSubWriteReply;
struct ECSubRead;
struct ECSubReadReply;
class ECSwitch;

namespace ECLegacy {
// 一次状态推进产生的读、推送和回执共用一个批次。
struct RecoveryMessages;

// 旧版后端通过切换器访问存储，将客户端读、读改写和分段恢复接到同一 PG。
class ECBackendL : public ECCommonL {
public:
  // 分配可累积多个对象的恢复句柄。
  PGBackend::RecoveryHandle *open_recovery_op();

  // 启动批量恢复和删除，调用后句柄由后端释放。
  void run_recovery_op(
    PGBackend::RecoveryHandle *h,
    int priority
    );

  // 只登记对象版本和缺失目标，返回零时尚未读取任何分片。
  int recover_object(
    const hobject_t &hoid,
    eversion_t v,
    ObjectContextRef head,
    ObjectContextRef obc,
    PGBackend::RecoveryHandle *h
    );

  // 返回真表示已接管该消息，后续应答可能仍在等待事务完成。
  bool _handle_message(
    OpRequestRef op
    );
  // 旧版不接受 PG 未激活时提前处理分片请求。
  bool can_handle_while_inactive(
    OpRequestRef op
    );
  friend struct SubWriteApplied;
  friend struct SubWriteCommitted;
  // 根据主副角色选择本地汇总或向主端发送提交确认。
  void sub_write_committed(
    ceph_tid_t tid,
    eversion_t version,
    eversion_t last_complete,
    const ZTracer::Trace &trace);
  // 接管分片事务，把日志及临时对象变更与数据一并排队。
  void handle_sub_write(
    pg_shard_t from,
    OpRequestRef msg,
    ECSubWrite &op,
    const ZTracer::Trace &trace,
    ECListener& eclistener
    ) override;
  // 从本地编码位置读取指定区间，按对象返回数据、属性或错误。
  void handle_sub_read(
    pg_shard_t from,
    const ECSubRead &op,
    ECSubReadReply *reply,
    const ZTracer::Trace &trace
    );
  // 按事务编号分别核销应用和提交确认。
  void handle_sub_write_reply(
    pg_shard_t from,
    const ECSubWriteReply &op,
    const ZTracer::Trace &trace
    );
  // 移入来源分片的缓冲区，检查能否解码或是否需要补读。
  void handle_sub_read_reply(
    pg_shard_t from,
    ECSubReadReply &op,
    const ZTracer::Trace &trace
    );

  /// @see ReadOp below
  // 映射更新时取消受下线来源影响的恢复读。
  void check_recovery_sources(const OSDMapRef& osdmap);

  // 区间变化时同时作废读写流水线和对象恢复状态。
  void on_change();
  // 批量清除恢复表，不单独清理读写流水线。
  void clear_recovery_state();
  // 撤销单个对象，已发出的读和推送可能仍有回包。
  void cancel_recovery_op(const hobject_t &soid);

  void dump_recovery_info(ceph::Formatter *f) const;

  // 回调排在尚未发出的写之后，若只剩等待提交的写则立即执行。
  void call_write_ordered(std::function<void(void)> &&cb) {
    rmw_pipeline.call_write_ordered(std::move(cb));
  }

  // 移交逻辑事务及全体提交回调，由读改写流水线拆分为分片事务。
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
    );

  // 旧版不提供从单个本地分片直接读取逻辑数据的接口。
  int objects_read_local(
    const hobject_t &hoid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags,
    ceph::buffer::list *bl);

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
  // 以对象为键重建逻辑区间，按提交顺序把结果交给传入的完成函数。
  void objects_read_and_reconstruct(
    const std::map<hobject_t, std::list<ec_align_t>> &reads,
    bool fast_read,
    GenContextURef<ECCommonL::ec_extents_t &&> &&func) override;

    // 调用方保留输出缓冲区，后端接管区间和整批回调，取消时销毁尚未交付的回调。
    // 正常交付时区间回调接收字节数或负错误，整批回调接收零或首个错误。
    void objects_read_async(
      const hobject_t &hoid,
      uint64_t object_size,
      const std::list<std::pair<ec_align_t,
                                std::pair<ceph::buffer::list*, Context*>>> &to_read,
      Context *on_complete,
      bool fast_read = false);

private:
  friend struct ECRecoveryHandle;

  // 仅从客户端队首依次交付已经完成的读。
  void kick_reads();

  /**
   * Recovery
   *
   * Recovery uses the same underlying read mechanism as client reads
   * with the slight difference that recovery reads may come from non
   * acting shards.  Thus, check_recovery_sources may wind up calling
   * cancel_pull for a read originating with RecoveryOp.
   *
   * The recovery process is expressed as a state machine:
   * - IDLE: Nothing is currently in progress, reads will be started and
   *         we will transition to READING
   * - READING: We are awaiting a pending read op.  Once complete, we will
   *            decode the buffers and proceed to WRITING
   * - WRITING: We are awaiting a completed push.  Once complete, we will
   *            either transition to COMPLETE or to IDLE to continue.
   * - COMPLETE: complete
   *
   * We use the existing Push and PushReply messages and structures to
   * handle actually shuffling the data over to the replicas.  recovery_info
   * and recovery_progress are expressed in terms of the logical offset
   * space except for data_included which is in terms of the chunked object
   * space (to match the passed buffer).
   *
   * xattrs are requested on the first read and used to initialize the
   * object_context if missing on completion of the first read.
   *
   * In order to batch up reads and writes, we batch Push, PushReply,
 * Transaction, and reads in a RecoveryMessages object which is passed
   * among the recovery methods.
   */
public:
  // 每个对象独立推进恢复，共享选源、解码和事务分发设施。
  struct RecoveryBackend {
    // 读取恢复分段上限等运行配置。
    CephContext* cct;
    // 借用切换器的集合标识，临时对象和最终对象在同一集合改名。
    const coll_t &coll;
    // 持有编码插件以便按缺失位置解码。
    ceph::ErasureCodeInterfaceRef ec_impl;
    // 用同一条带布局在逻辑进度与分片字节范围之间转换。
    const ECUtilL::stripe_info_t& sinfo;
    // 恢复复用客户端的读流水线，但允许额外的恢复来源。
    ReadPipeline& read_pipeline;
    // 与写路径共享对象哈希信息，保留尚在使用的版本。
    UnstableHashInfoRegistry& unstable_hashinfo_registry;
    // TODO: lay an interface down here
    // 通过监听器报告恢复进度并发送集群消息。
    ECListener* parent;
    // 首段已有上下文时借外层后端读取本地属性与分片长度。
    ECBackendL* ecbackend;

    // 返回所属 PG 提供的纠删码监听器。
    ECListener *get_parent() const { return parent; }
    // 选源时获取 PG 当前采用的映射。
    const OSDMapRef& get_osdmap() const { return get_parent()->pgb_get_osdmap(); }
    // 为恢复回执记录生成时的映射版本。
    epoch_t get_osdmap_epoch() const { return get_parent()->pgb_get_osdmap_epoch(); }
    // 从本地信息提取推送所需的 PG 编号。
    const pg_info_t &get_info() { return get_parent()->get_info(); }
    // 首段开始分批写入时登记临时对象。
    void add_temp_obj(const hobject_t &oid) { get_parent()->add_temp_obj(oid); }
    // 末段安排改名时同步撤销临时对象跟踪。
    void clear_temp_obj(const hobject_t &oid) { get_parent()->clear_temp_obj(oid); }

    // 绑定恢复期间共用的布局、读流水线和 PG 通知入口。
    RecoveryBackend(CephContext* cct,
		    const coll_t &coll,
		    ceph::ErasureCodeInterfaceRef ec_impl,
		    const ECUtilL::stripe_info_t& sinfo,
		    ReadPipeline& read_pipeline,
		    UnstableHashInfoRegistry& unstable_hashinfo_registry,
		    ECListener* parent,
		    ECBackendL* ecbackend);
  // 一条记录贯穿同一对象的多轮读取、重建和推送确认。
  struct RecoveryOp {
    // 对象标识也是查找在途恢复记录的键。
    hobject_t hoid;
    // 本次要恢复的版本，推送和失败报告都沿用它。
    eversion_t v;
    // 按 OSD 和分片号区分每个必须确认的目标。
    std::set<pg_shard_t> missing_on;
    // 按编码位置去重，决定解码要生成哪些缓冲区。
    std::set<shard_id_t> missing_on_shards;

    // 保存随推送传递的版本、逻辑大小和快照信息。
    ObjectRecoveryInfo recovery_info;
    // 组装推送时即推进逻辑偏移，末段补齐到条带边界，确认进度另看等待集合。
    ObjectRecoveryProgress recovery_progress;

    // 空闲时安排读，读完安排推送，写完按剩余范围决定是否继续。
    enum state_t { IDLE, READING, WRITING, COMPLETE } state;

    static const char* tostr(state_t state) {
      switch (state) {
      case RecoveryOp::IDLE:
	return "IDLE";
      case RecoveryOp::READING:
	return "READING";
      case RecoveryOp::WRITING:
	return "WRITING";
      case RecoveryOp::COMPLETE:
	return "COMPLETE";
      default:
	ceph_abort();
	return "";
      }
    }

    // must be filled if state == WRITING
    // 解码按分片号写入本轮结果，组好推送后即可清空。
    std::map<int, ceph::buffer::list> returned_data;
    // 保留含内部哈希信息的原始属性，只在首段随数据发送。
    std::map<std::string, ceph::buffer::list, std::less<>> xattrs;
    // 持有共享哈希记录，使其在分段恢复期间保持有效。
    ECUtilL::HashInfoRef hinfo;
    // 本地缺对象时可为空，首轮远程属性返回后补建。
    ObjectContextRef obc;
    // 每轮从全部目标重新填充，最后一份确认才能推进下一段。
    std::set<pg_shard_t> waiting_on_pushes;

    // valid in state READING
    // 保存请求的逻辑起点和字节数，首轮未知大小时可能越过对象末尾。
    std::pair<uint64_t, uint64_t> extent_requested;

    void dump(ceph::Formatter *f) const;

    // 新对象先进入空闲态，待整批启动时才选择来源。
    RecoveryOp() : state(IDLE) {}
  };
  friend ostream &operator<<(ostream &lhs, const RecoveryOp &rhs);
  // 用对象标识关联异步回包和当前恢复阶段。
  std::map<hobject_t, RecoveryOp> recovery_ops;

  // 将配置的逻辑字节上限向上取整到完整条带。
  uint64_t get_recovery_chunk_size() const {
    return round_up_to(cct->_conf->osd_recovery_max_chunk,
			sinfo.get_stripe_width());
  }

  // 允许具体后端释放自身持有的恢复资源。
  virtual ~RecoveryBackend() = default;
  // 具体实现负责等本地事务应用且提交后再发送回执。
  virtual void commit_txn_send_replies(
    ceph::os::Transaction&& txn,
    std::map<int, MOSDPGPushReply*> replies) = 0;
// 按目标汇集消息，并将新读交给共享流水线。
void dispatch_recovery_messages(RecoveryMessages &m, int priority);

  // 创建旧版恢复任务列表，供外层追加对象。
  PGBackend::RecoveryHandle *open_recovery_op();
  // 把待启动列表转入在途表，统一分发首轮请求。
  void run_recovery_op(
struct ECRecoveryHandle &h,
    int priority);
  // 根据快照上下文及各目标缺失表初始化对象记录。
  int recover_object(
    const hobject_t &hoid,
    eversion_t v,
    ObjectContextRef head,
    ObjectContextRef obc,
    PGBackend::RecoveryHandle *h);
  // 推进到下一个异步等待点，完成时会删除传入记录。
  void continue_recovery_op(
    RecoveryBackend::RecoveryOp &op,
    RecoveryMessages *m);
  // 从来源缓冲区重建缺失块，必要时用首段属性补齐对象信息。
  void handle_recovery_read_complete(
    const hobject_t &hoid,
    boost::tuple<uint64_t, uint64_t, std::map<pg_shard_t, ceph::buffer::list> > &to_read,
    std::optional<std::map<std::string, ceph::buffer::list, std::less<>> > attrs,
    RecoveryMessages *m);
  // 将收到的分片区间加入本地事务，并暂存发往主端的确认。
  void handle_recovery_push(
    const PushOp &op,
    RecoveryMessages *m,
    bool is_repair);
  // 按来源核销本轮推送，忽略已撤销对象的迟到确认。
  void handle_recovery_push_reply(
    const PushReplyOp &op,
    pg_shard_t from,
    RecoveryMessages *m);
  friend struct RecoveryMessages;
  // 返回逻辑条带中的数据块数，供分片字节折算使用。
  int get_ec_data_chunk_count() const {
    return ec_impl->get_data_chunk_count();
  }
  // 读失败时撤销恢复记录，将具体错误来源报告给 PG。
  void _failed_push(const hobject_t &hoid, ECCommonL::read_result_t &res);
  };
  // 经典 OSD 通过 PG 提供的事务队列落实恢复写入。
  struct ECRecoveryBackend : RecoveryBackend {
    // 基类借用纠删码接口，派生类另保留完整的 PG 监听器。
    ECRecoveryBackend(CephContext* cct,
                      const coll_t &coll,
                      ceph::ErasureCodeInterfaceRef ec_impl,
                      const ECUtilL::stripe_info_t& sinfo,
                      ReadPipeline& read_pipeline,
                      UnstableHashInfoRegistry& unstable_hashinfo_registry,
                      PGBackend::Listener* parent,
                      ECBackendL* ecbackend)
      : RecoveryBackend(cct, coll, std::move(ec_impl), sinfo, read_pipeline, unstable_hashinfo_registry, parent->get_eclistener(), ecbackend),
        parent(parent) {
    }

    // 把批量应答绑定到受 PG 重置检查保护的事务完成回调。
    void commit_txn_send_replies(
      ceph::os::Transaction&& txn,
      std::map<int, MOSDPGPushReply*> replies) override;

    // 返回能包装回调和提交事务的经典 PG 接口。
    PGBackend::Listener *get_parent() const { return parent; }

  private:
    // 借用外层 PG 监听器，供存储事务移交使用。
    PGBackend::Listener *parent;
  };
  friend ostream &operator<<(ostream &lhs, const RecoveryBackend::RecoveryOp &rhs);
friend struct RecoveryMessages;
  friend struct OnRecoveryReadComplete;
friend struct RecoveryReadCompleter;

  // 在接收端围绕分片写入补记回填增加及覆盖的字节数。
  void handle_recovery_push(
    const PushOp &op,
  RecoveryMessages *m,
    bool is_repair);

public:
  // PG 管理对象上下文、日志和本地存储事务队列。
  PGBackend::Listener *parent;
  // 用于读取当前池之外的 OSD 运行配置。
  CephContext *cct;
  // 借用宿主提供的存储、集合句柄及通用删除恢复接口。
  ECSwitch *switcher;
  // 按读编号跟踪分片来源，分别交付客户读和恢复读。
  struct ReadPipeline read_pipeline;
  // 跟踪写计划、依赖的旧数据和各分片确认。
  struct RMWPipeline rmw_pipeline;
  // 按对象保存未完成恢复，借用上面的读流水线。
  struct ECRecoveryBackend recovery_backend;

  // 读写及恢复共用同一编码插件。
  ceph::ErasureCodeInterfaceRef ec_impl;

  // 取回所属 PG 的完整监听接口。
  PGBackend::Listener *get_parent() { return parent; }

  /**
   * ECRecPred
   *
   * Determines the whether _have is sufficient to recover an object
   */
  // 可恢复要求给定来源足以生成所有数据块和校验块。
  class ECRecPred : public IsPGRecoverablePredicate {
    // 目标集合覆盖插件定义的全部编码位置。
    std::set<int> want;
    // 由实际编码插件判断哪些来源组合足够。
    ceph::ErasureCodeInterfaceRef ec_impl;
  public:
    // 创建时一次性列出完整重建需要的目标编号。
    explicit ECRecPred(ceph::ErasureCodeInterfaceRef ec_impl) : ec_impl(ec_impl) {
      for (unsigned i = 0; i < ec_impl->get_chunk_count(); ++i) {
	want.insert(i);
      }
    }
    // 将物理位置投影为编码位置，多个同号来源只算一块。
    bool operator()(const std::set<pg_shard_t> &_have) const override {
      std::set<int> have;
      for (std::set<pg_shard_t>::const_iterator i = _have.begin();
	   i != _have.end();
	   ++i) {
	have.insert(static_cast<int>(i->shard));
      }
      // 这里只取插件的可行性结论，无需保留最小读取方案。
      std::map<int, std::vector<std::pair<int, int>>> min;
IGNORE_DEPRECATED
      return ec_impl->minimum_to_decode(want, have, &min) == 0;
END_IGNORE_DEPRECATED
    }
  };

  // 为切换器创建持有插件引用的旧版恢复判定器。
  std::unique_ptr<ECRecPred> get_is_recoverable_predicate() const {
    return std::make_unique<ECRecPred>(ec_impl);
  }

  // 返回每条带的数据块数，不含冗余块。
  unsigned get_ec_data_chunk_count() const {
    return ec_impl->get_data_chunk_count();
  }

  // 返回单个编码位置每条带存放的字节数。
  int get_ec_stripe_chunk_size() const {
    return sinfo.get_chunk_size();
  }

  // 旧版不提供随编解码处理校验和的能力。
  bool get_ec_supports_crc_encode_decode() const { return false; }

  // 将逻辑长度换算为各分片统一的占用长度。
  uint64_t object_size_to_shard_size(const uint64_t size) const {
    // 最大无符号值作为特殊值原样传递，避免向上对齐时溢出。
    if (size == std::numeric_limits<uint64_t>::max()) {
      return size;
    }
    // 尾条带不足也按完整分片块计入。
    return sinfo.logical_to_next_chunk_offset(size);
  }
  /**
   * ECReadPred
   *
   * Determines the whether _have is sufficient to read an object
   */
  // 旧版可读条件在可重建之外还要求本地位置可用。
  class ECReadPred : public IsPGReadablePredicate {
    // 保存完整本地位置，同号的其他 OSD 不能替代此身份。
    pg_shard_t whoami;
    // 复用全量重建判定以检查剩余来源组合。
    ECRecPred rec_pred;
  public:
    // 构造时固定本地身份及本池的编码规则。
    ECReadPred(
      pg_shard_t whoami,
      ceph::ErasureCodeInterfaceRef ec_impl) : whoami(whoami), rec_pred(ec_impl) {}
    // 本地位置缺席时直接判不可读，省去解码规划。
    bool operator()(const std::set<pg_shard_t> &_have) const override {
      return _have.count(whoami) && rec_pred(_have);
    }
  };
  // 为指定本地位置创建独立的可读判定器。
  std::unique_ptr<ECReadPred> get_is_readable_predicate(pg_shard_t whoami) const {
    return std::make_unique<ECReadPred>(whoami, ec_impl);
  }

  // 固定条带宽度和块大小，供三条流水路径按引用共享。
  const ECUtilL::stripe_info_t sinfo;

  // 按对象复用读改写和恢复持有的哈希记录。
  ECCommonL::UnstableHashInfoRegistry unstable_hashinfo_registry;

  // 同时返回状态、未过滤属性和本地分片字节数，失败时后两项为空和零。
  std::tuple<
    int,
    std::map<std::string, ceph::bufferlist, std::less<>>,
    size_t
  > get_attrs_n_size_from_disk(const hobject_t& hoid);

public:
  // 查询本地当前代分片的存储元数据。
  int object_stat(const hobject_t &hoid, struct stat* st);
  // 接入所属切换器及 PG，构造时校验插件块大小与条带宽度。
  ECBackendL(
    PGBackend::Listener *pg,
    CephContext *cct,
    ceph::ErasureCodeInterfaceRef ec_impl,
    uint64_t stripe_width,
    ECSwitch *s);

  // 原地过滤基类已读出的属性，避免将内部哈希键暴露给上层。
  int objects_get_attrs(
    const hobject_t &hoid,
    std::map<std::string, ceph::buffer::list, std::less<>> *out);

  // 允许 PG 针对校验发现的不一致启动自动修复。
  bool auto_repair_supported() const { return true; }

  // 分步校验本地分片，未读到结尾时返回进行中并保留扫描位置。
  int be_deep_scrub(
    const Scrub::ScrubCounterSet& io_counters,
    const hobject_t &poid,
    ScrubMap &map,
    ScrubMapBuilder &pos,
    ScrubMap::object &o);

  // 按补齐末条带后的分片长度估算磁盘数据字节数。
  uint64_t be_get_ondisk_size(uint64_t logical_size) const {
    return sinfo.logical_to_next_chunk_offset(logical_size);
  }
};
ostream &operator<<(ostream &lhs, const ECBackendL::RMWPipeline::pipeline_state_t &rhs);
}
