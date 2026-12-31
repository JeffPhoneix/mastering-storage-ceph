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
#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "common/sharedptr_registry.hpp"
#include "erasure-code/ErasureCodeInterface.h"
#include "ECUtilL.h"
#include "ECTypes.h"
// 下方条件段适配不同运行环境，实际写操作的计划类型见 Op 中的 ECTransactionL。
#if WITH_CRIMSON
#include "ECExtentCacheL.h"
#include "crimson/osd/object_context.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"
#include "osd/osd_op_util.h"

struct ECTransaction {
  struct WritePlan {
    bool invalidates_cache = false; // Yes, both are possible
    std::map<hobject_t,extent_set> to_read;
    std::map<hobject_t,extent_set> will_write; // superset of to_read

    std::map<hobject_t,ECUtilL::HashInfoRef> hash_infos;
  };
};

typedef void* OpRequestRef;
typedef crimson::osd::ObjectContextRef ObjectContextRef;
#else
#include "common/WorkQueue.h"
#endif

#include "ECTransactionL.h"
#include "ECExtentCacheL.h"
#include "ECListener.h"

//forward declaration
// 本地写与远端写共享相同的子写载荷。
struct ECSubWrite;
// 日志回滚边界参与是否补发提交进度的判断。
struct PGLog;

// 兼容实现由池的纠删优化开关分流，覆盖写权限另行判断。
namespace ECLegacy {

// 连接兼容后端、分片读协调、读改写流水线及在途哈希状态。
struct ECCommonL {

  // 一个对象的重建结果同时携带状态和逻辑字节区间。
  struct ec_extent_t {
    // 非零表示该对象读取或解码失败。
    int err;
    // 即使后续段失败也可能保留此前已解出的数据。
    extent_map emap;
  };
  friend std::ostream &operator<<(std::ostream &lhs, const ec_extent_t &rhs);
  // 一次异步回调按对象标识交付整批结果。
  using ec_extents_t = std::map<hobject_t, ec_extent_t>;

  // 巡检读使用顺序访问、读后可丢弃及巡检标志。
  static inline const uint32_t scrub_fadvise_flags{
      CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL |
      CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
      CEPH_OSD_OP_FLAG_SCRUB};

  // 经公共接口释放时由具体后端清理自身资源。
  virtual ~ECCommonL() = default;

  // 本地子写通过具体后端进入与收到分片写相同的处理接口。
  virtual void handle_sub_write(
    pg_shard_t from,
    OpRequestRef msg,
    ECSubWrite &op,
    const ZTracer::Trace &trace,
    ECListener& eclistener
    ) = 0;

  // 将多对象逻辑读交给后端，完成后转移整批结果的所有权。
  virtual void objects_read_and_reconstruct(
    const std::map<hobject_t, std::list<ec_align_t>> &reads,
    bool fast_read,
    GenContextURef<ec_extents_t &&> &&func) = 0;

  // 单对象请求分开保存最终读取范围和本轮实际选源。
  struct read_request_t {
    // 按此顺序建立结果槽位，补发不改变逻辑字节范围。
    const std::list<ec_align_t> to_read;
    // 来源分片映射到子块起始编号与数量组成的列表。
    std::map<pg_shard_t, std::vector<std::pair<int, int>>> need;
    // 为真时本轮只选一个来源读取对象属性。
    bool want_attrs;
    // 保存独立计划，便于回包路径清除或替换本轮需求。
    read_request_t(
      const std::list<ec_align_t> &to_read,
      const std::map<pg_shard_t, std::vector<std::pair<int, int>>> &need,
      bool want_attrs)
      : to_read(to_read), need(need), want_attrs(want_attrs) {}
  };
  friend std::ostream &operator<<(std::ostream &lhs, const read_request_t &rhs);
  // 一笔读可批量承载多个对象并跨多轮补发。
  struct ReadOp;
  /**
   * Low level async read mechanism
   *
   * To avoid duplicating the logic for requesting and waiting for
   * multiple object shards, there is a common async read mechanism
   * taking a std::map of hobject_t->read_request_t which defines callbacks
   * taking read_result_ts as arguments.
   *
   * tid_to_read_map gives open read ops.  check_recovery_sources uses
   * shard_to_read_map and ReadOp::source_to_obj to restart reads
   * involving down osds.
   *
   * The user is responsible for specifying replicas on which to read
   * and for reassembling the buffer on the other side since client
   * reads require the original object buffer while recovery only needs
   * the missing pieces.
   *
   * Rather than handling reads on the primary directly, we simply send
   * ourselves a message.  This avoids a dedicated primary path for that
   * part.
   */
  // 归并一个对象各来源的成功数据、属性和失败信息。
  struct read_result_t {
    // 初始为成功，最终状态由可解码性及错误策略共同决定。
    int r;
    // 按实际来源记录错误，供补读时排除失败副本。
    std::map<pg_shard_t, int> errors;
    // 未收到属性与收到空属性由可选值区分。
    std::optional<std::map<std::string, ceph::buffer::list, std::less<>> > attrs;
    // 每个槽位依次保存逻辑偏移、字节长度和各来源的分片数据。
    std::list<
      boost::tuple<
	uint64_t, uint64_t, std::map<pg_shard_t, ceph::buffer::list> > > returned;
    // 尚未收包时没有对象级错误。
    read_result_t() : r(0) {}
  };

  // 同一套读协调分别由客户端重建和恢复推送实现结果消费。
  struct ReadCompleter {
    // 逐对象消费汇总结果，同时提供原始范围和期望还原的分片。
    virtual void finish_single_request(
      const hobject_t &hoid,
      read_result_t &res,
      std::list<ec_align_t> to_read,
      std::set<int> wanted_to_read) = 0;

    // 批末仅调用一次，恢复路径在此按原优先级发送后续消息。
    virtual void finish(int priority) && = 0;

    // 由读操作独占并通过基类指针释放。
    virtual ~ReadCompleter() = default;
  };

  friend struct CallClientContexts;
  // 客户端每批占据一个队列位置，完成顺序由队首控制。
  struct ClientAsyncReadStatus {
    // 计数单位是尚未汇总的对象，分片回包不会直接递减。
    unsigned objects_to_read;
    // 独占调用方回调，区间变更时可随队列销毁。
    GenContextURef<ec_extents_t &&> func;
    // 用对象键保留先完成的结果直到整批可交付。
    ec_extents_t results;
    // 入队时按对象总数初始化，空批次天然就绪。
    explicit ClientAsyncReadStatus(
      unsigned objects_to_read,
      GenContextURef<ec_extents_t &&> &&func)
      : objects_to_read(objects_to_read), func(std::move(func)) {}
    // 登记一个对象的最终结果，包括失败对象。
    void complete_object(
      const hobject_t &hoid,
      int err,
      extent_map &&buffers) {
      // 每个对象只能消耗一次尚未完成的名额。
      ceph_assert(objects_to_read);
      --objects_to_read;
      // 防止重复完成覆盖原结果。
      ceph_assert(!results.count(hoid));
      results.emplace(hoid, ec_extent_t{err, std::move(buffers)});
    }
    // 所有对象都有结果时批次才可交付。
    bool is_complete() const {
      return objects_to_read == 0;
    }
    // 队首获准交付时释放回调所有权并移出结果。
    void run() {
      func.release()->complete(std::move(results));
    }
  };

  // 用同一事务号关联各对象的计划、返回数据和来源等待关系。
  struct ReadOp {
    // 子读消息和恢复后续工作沿用此优先级。
    int priority;
    // 回包通过该编号查找仍有效的读批次。
    ceph_tid_t tid;
    // 内部发起的读可以没有客户端请求上下文。
    OpRequestRef op; // may be null if not on behalf of a client
    // True if redundant reads are issued, false otherwise,
    // this is useful to tradeoff some resources (redundant ops) for
    // low latency read, especially on relatively idle cluster
    // 快速读可在部分来源返回且全部对象可解码时提前结束。
    bool do_redundant_reads;
    // True if reading for recovery which could possibly reading only a subset
    // of the available shards.
    // 恢复读允许使用服务集合之外的已知副本。
    bool for_recovery;
    // 完成器决定是返回逻辑数据还是继续恢复。
    std::unique_ptr<ReadCompleter> on_complete;

    // 为各分片子读关联父请求跟踪信息。
    ZTracer::Trace trace;

    // 按对象保存解码目标，补读换源时仍保持原目标。
    std::map<hobject_t, std::set<int>> want_to_read;
    // 按对象保存当前轮需要发往哪些来源的请求。
    std::map<hobject_t, read_request_t> to_read;
    // 与请求按相同对象键归并，保留前几轮已收到的数据。
    std::map<hobject_t, read_result_t> complete;

    // 按对象累计已尝试的来源，失败回复也不会从这里移除编号。
    std::map<hobject_t, std::set<pg_shard_t>> obj_to_source;
    // 反向查出某来源下线会影响的所有对象。
    std::map<pg_shard_t, std::set<hobject_t> > source_to_obj;

    void dump(ceph::Formatter *f) const;

    // 只记录仍需等待回包的实际来源。
    std::set<pg_shard_t> in_progress;

    // 接管整批计划与完成器，预先分配和请求顺序一致的结果槽位。
    ReadOp(
      int priority,
      ceph_tid_t tid,
      bool do_redundant_reads,
      bool for_recovery,
      std::unique_ptr<ReadCompleter> _on_complete,
      OpRequestRef op,
      std::map<hobject_t, std::set<int>> &&_want_to_read,
      std::map<hobject_t, read_request_t> &&_to_read)
      : priority(priority),
        tid(tid),
        op(op),
        do_redundant_reads(do_redundant_reads),
        for_recovery(for_recovery),
        on_complete(std::move(_on_complete)),
        want_to_read(std::move(_want_to_read)),
	to_read(std::move(_to_read)) {
      // 每个对象独立建立按范围排序的返回列表。
      for (auto &&hpair: to_read) {
	auto &returned = complete[hpair.first].returned;
	// 每段预留一张来源表，允许分片乱序到达。
	for (auto &&extent: hpair.second.to_read) {
	  returned.push_back(
	    boost::make_tuple(
	      extent.offset,
	      extent.size,
	      std::map<pg_shard_t, ceph::buffer::list>()));
	}
      }
    }
    // 禁止脱离请求计划构造读状态。
    ReadOp() = delete;
    // 唯一完成器不能随读操作复制。
    ReadOp(const ReadOp &) = delete; // due to on_complete being unique_ptr
    // 移动时连同完成责任一起交接。
    ReadOp(ReadOp &&) = default;
  };
  // 负责选源、发送、按事务号收敛和按序交付客户端读。
  struct ReadPipeline {
    // 根据快速读标志选择请求宽度，回调按批次入队顺序执行。
    void objects_read_and_reconstruct(
      const std::map<hobject_t, std::list<ec_align_t>> &reads,
      bool fast_read,
      GenContextURef<ec_extents_t &&> &&func);

    // 从一笔受影响的读中撤掉依赖下线来源的对象。
    template <class F, class G>
    void filter_read_op(
      const OSDMapRef& osdmap,
      ReadOp &op,
      F&& on_erase,
      G&& on_schedule_recovery);

    // 映射变化时由来源反查并去重需要检查的读事务。
    template <class F, class G>
    void check_recovery_sources(
      const OSDMapRef& osdmap,
      F&& on_erase,
      G&& on_schedule_recovery);

    // 逐对象通知后结束批次，移除尚未返回的冗余来源登记。
    void complete_read_op(ReadOp &rop);

    // 接管请求表并在首次发送前分配事务号。
    void start_read_op(
      int priority,
      std::map<hobject_t, std::set<int>> &want_to_read,
      std::map<hobject_t, read_request_t> &to_read,
      OpRequestRef op,
      bool do_redundant_reads,
      bool for_recovery,
      std::unique_ptr<ReadCompleter> on_complete);

    // 按当前需求重新组包，首次发送与补读共用此入口。
    void do_read_op(ReadOp &rop);

    // 只替换指定对象的补读计划，负值表示无法取得可解码组合。
    int send_all_remaining_reads(
      const hobject_t &hoid,
      ReadOp &rop);

    // 区间切换时清除在途读和未交付的回调。
    void on_change();

    // 从队首连续交付已经就绪的客户端批次。
    void kick_reads();

    // 按事务号持有读状态，找不到时后端丢弃迟到回包。
    std::map<ceph_tid_t, ReadOp> tid_to_read_map;
    // 按来源记录尚待回复的事务号，供下线筛查使用。
    std::map<pg_shard_t, std::set<ceph_tid_t> > shard_to_read_map;
    // 链表保证完成器引用的批次地址在追加请求时稳定。
    std::list<ClientAsyncReadStatus> in_progress_client_reads;

    // 读取局部读等运行配置。
    CephContext* cct;
    // 插件根据期望输出和可用输入计算可解码方案。
    ceph::ErasureCodeInterfaceRef ec_impl;
    // 借用后端布局进行条带、块和分片坐标转换。
    const ECUtilL::stripe_info_t& sinfo;
    // TODO: lay an interface down here
    // 通过监听器查询缺失位置并发送消息。
    ECListener* parent;

    // 返回持有组状态的上层接口。
    ECListener *get_parent() const { return parent; }
    // 取当前映射供读来源检查。
    const OSDMapRef& get_osdmap() const { return get_parent()->pgb_get_osdmap(); }
    // 子读携带发送时的映射版本。
    epoch_t get_osdmap_epoch() const { return get_parent()->pgb_get_osdmap_epoch(); }
    // 从组信息中取得目标组标识。
    const pg_info_t &get_info() { return get_parent()->get_info(); }

    // 共享插件引用，布局与监听器由外层维持生命周期。
    ReadPipeline(CephContext* cct,
                ceph::ErasureCodeInterfaceRef ec_impl,
                const ECUtilL::stripe_info_t& sinfo,
                ECListener* parent)
      : cct(cct),
        ec_impl(std::move(ec_impl)),
        sinfo(sinfo),
        parent(parent) {
    }

    /**
     * While get_want_to_read_shards creates a want_to_read based on the EC
     * plugin's all get_data_chunk_count() (full stripe), this method
     * inserts only the chunks actually necessary to read the length of data.
     * That is, we can do so called "partial read" -- fetch subset of stripe.
     *
     * Like in get_want_to_read_shards, we check the plugin's mapping.
     *
     */
    // 把本段覆盖的数据分片并入已有目标集合。
    void get_min_want_to_read_shards(
      uint64_t offset,				///< [in]
      uint64_t length,    			///< [in]
      std::set<int> *want_to_read               ///< [out]
      );
    // 显式传入布局时无需依赖读流水线实例。
    static void get_min_want_to_read_shards(
      const uint64_t offset,
      const uint64_t length,
      const ECUtilL::stripe_info_t& sinfo,
      std::set<int> *want_to_read);

    // 排除失败来源后重新选源，并扣除已尝试的分片号。
    int get_remaining_shards(
      const hobject_t &hoid,
      const std::set<int> &avail,
      const std::set<int> &want,
      const read_result_t &result,
      std::map<pg_shard_t, std::vector<std::pair<int, int>>> *to_read,
      bool for_recovery);

    // 分别输出可用编号和对应路由，只有恢复读能扩大来源范围。
    void get_all_avail_shards(
      const hobject_t &hoid,
      const std::set<pg_shard_t> &error_shards,
      std::set<int> &have,
      std::map<shard_id_t, pg_shard_t> &shards,
      bool for_recovery);

    friend std::ostream &operator<<(std::ostream &lhs, const ReadOp &rhs);
    friend struct FinishReadOp;

    // 将所有数据位置按布局映射到目标集合。
    void get_want_to_read_shards(std::set<int> *want_to_read) const;
    void get_want_to_read_all_shards(std::set<int> *want_to_read) const;
    void create_parity_read_buffer(
      std::map<int, bufferlist> to_decode,
      std::set<int> wanted_to_read,
      uint64_t read_size,
      bufferlist *outbl
      );

    /// Returns to_read replicas sufficient to reconstruct want
    // 可仅探测能否解码，提供输出表时同时返回各来源的子块计划。
    int get_min_avail_to_read_shards(
      const hobject_t &hoid,     ///< [in] object
      const std::set<int> &want,      ///< [in] desired shards
      bool for_recovery,         ///< [in] true if we may use non-acting replicas
      bool do_redundant_reads,   ///< [in] true if we want to issue redundant reads to reduce latency
      std::map<pg_shard_t, std::vector<std::pair<int, int>>> *to_read   ///< [out] shards, corresponding subchunks to read
      ); ///< @return error code, 0 on success

    // 此处仅声明调度入口，来源失效时实际通过后端传入的回调安排工作。
    void schedule_recovery_work();

  };

  /**
   * Client writes
   *
   * ECTransaction is responsible for generating a transaction for
   * each shard to which we need to send the write.  As required
   * by the PGBackend interface, the ECBackendL write mechanism
   * passes trim information with the write and last_complete back
   * with the reply.
   *
   * As with client reads, there is a possibility of out-of-order
   * completions. Thus, callbacks and completion are called in order
   * on the writing std::list.
   */

  // 依靠三个先进先出队列约束重叠覆盖写的旧值来源与释放顺序。
  struct RMWPipeline {
    // 一笔写在阶段队列之间移动，实体始终由事务表持有。
    struct Op : boost::intrusive::list_base_hook<> {
      /// From submit_transaction caller, describes operation
      // 主对象用于统计归属和判断目标是否接收数据。
      hobject_t hoid;
      // 分派写前应用的对象统计变化量。
      object_stat_sum_t delta_stats;
      // 本次写完成后可推进的版本。
      eversion_t version;
      // 子写携带的日志裁剪边界。
      eversion_t trim_to;
      // 有更新时随分片事务传播命中集合历史。
      std::optional<pg_hit_set_history_t> updated_hit_set_history;
      // 各目标即使不接收数据也可接收日志。
      std::vector<pg_log_entry_t> log_entries;
      // 分片确认通过此编号关联原写操作。
      ceph_tid_t tid;
      // 保留发起请求的标识，区别于内部事务号。
      osd_reqid_t reqid;
      // 将本次写与各分片子写的跟踪记录关联。
      ZTracer::Trace trace;

      /**
       * pg_commited_to
       *
       * Represents a version v such that all v' < v handled by RMWPipeline
       * have fully committed. This may actually lag
       * PeeringState::pg_committed_to if PrimaryLogPG::submit_log_entries
       * submits an out-of-band log update.
       *
       * Soon to be generated internally.
       */
      // 随本次写传播的组提交水位，可能落后于本次写版本。
      eversion_t pg_committed_to;

      /// Ancillary also provided from submit_transaction caller
      // 保存涉及对象的上下文引用，供写操作在途期间使用。
      std::map<hobject_t, ObjectContextRef> obc_map;

      /// see call_write_ordered
      // 写已分派即可运行的顺序回调，不等待全部提交。
      std::list<std::function<void(void)> > on_write;

      /// Generated internally
      // 记录本次事务新增的临时对象。
      std::set<hobject_t> temp_added;
      // 记录本次事务已清除的临时对象。
      std::set<hobject_t> temp_cleared;

      // 实际兼容计划列出旧值需求、预期写范围和失效条件。
      ECTransactionL::WritePlan plan;
      // 只要计划需要旧值就受缓存失效屏障约束。
      bool requires_rmw() const { return !plan.to_read.empty(); }
      // 此标志影响后继写的缓存准入。
      bool invalidates_cache() const { return plan.invalidates_cache; }

      // must be true if requires_rmw(), must be false if invalidates_cache()
      // 缓存已失效期间通过的写会关闭此标志。
      bool using_cache = true;

      /// In progress read state;
      // 按对象保存应由前序写供应的逻辑字节区间。
      std::map<hobject_t,extent_set> pending_read; // subset already being read
      // 按对象保存缓存无法供应、需要另行重建的区间。
      std::map<hobject_t,extent_set> remote_read;  // subset we must read
      // 整批远读回调填入后再合并缓存命中部分。
      std::map<hobject_t,extent_map> remote_read_result;
      // 依赖整批回调一次填入结果，未发远读时可直接推进。
      bool read_in_progress() const {
        return !remote_read.empty() && remote_read_result.empty();
      }

      /// In progress write state.
      // 尚未报告提交的目标分片集合。
      std::set<pg_shard_t> pending_commit;
      // we need pending_apply for pre-mimic peers so that we don't issue a
      // read on a remote shard before it has applied a previous write.  We can
      // remove this after nautilus.
      // 尚未报告应用的目标分片集合。
      std::set<pg_shard_t> pending_apply;
      // 两类等待均消失才允许按序释放操作。
      bool write_in_progress() const {
        return !pending_commit.empty() || !pending_apply.empty();
      }

      /// optional, may be null, for tracking purposes
      // 本地处理子写时沿用原请求上下文。
      OpRequestRef client_op;

      /// pin for cache
      // 保护本写预留且尚未交给后继写的区间。
      ECExtentCacheL::write_pin pin;

      /// Callbacks
      // 后端收到两类确认后取走回调，再允许回调重入流水线。
      Context *on_all_commit = nullptr;
      // 取消时只销毁尚未被回复路径取走的回调。
      virtual ~Op() {
        delete on_all_commit;
      }

      // 具体写根据旧值与布局同时产出逻辑更新和分片存储事务。
      virtual void generate_transactions(
        ceph::ErasureCodeInterfaceRef &ecimpl,
        pg_t pgid,
        const ECUtilL::stripe_info_t &sinfo,
        std::map<hobject_t,extent_map> *written,
        std::map<shard_id_t, ceph::os::Transaction> *transactions,
        DoutPrefixProvider *dpp,
        const ceph_release_t require_osd_release = ceph_release_t::unknown) = 0;

      // 由具体操作根据删除对象决定是否附带迁移进度。
      virtual std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) = 0;
    };
    // 所有权随入队转入事务表。
    using OpRef = std::unique_ptr<Op>;
    // 阶段列表只链接操作自身的挂钩。
    using op_list = boost::intrusive::list<Op>;
    friend std::ostream &operator<<(std::ostream &lhs, const Op &rhs);

    // 按对象逻辑范围在相邻写之间传递数据。
    ECExtentCacheL cache;
    // 按事务号持有实体，阶段摘链和释放缓存后才能销毁。
    std::map<ceph_tid_t, OpRef> tid_to_op_map; /// Owns Op structure
    /**
     * We model the possible rmw states as a std::set of waitlists.
     * All writes at this time complete in order, so a write blocked
     * at waiting_state blocks all writes behind it as well (same for
     * other states).
     *
     * Future work: We can break this up into a per-object pipeline
     * (almost).  First, provide an ordering token to submit_transaction
     * and require that all operations within a single transaction take
     * place on a subset of hobject_t space partitioned by that token
     * (the hashid seem about right to me -- even works for temp objects
     * if you recall that a temp object created for object head foo will
     * only ever be referenced by other transactions on foo and aren't
     * reused).  Next, factor this part into a class and maintain one per
     * ordering token.  Next, fixup PrimaryLogPG's repop queue to be
     * partitioned by ordering token.  Finally, refactor the op pipeline
     * so that the log entries passed into submit_transaction aren't
     * versioned.  We can't assign versions to them until we actually
     * submit the operation.  That's probably going to be the hard part.
     */
    // 记录流水线是否还能依赖前序写发布的缓存内容。
    class pipeline_state_t {
      // 初始允许预留，失效后等读和提交队列排空。
      enum {
        CACHE_VALID = 0,
        CACHE_INVALID = 1
      } pipeline_state = CACHE_VALID;
    public:
      // 控制新获准操作是否可以使用缓存。
      bool caching_enabled() const {
        return pipeline_state == CACHE_VALID;
      }
      // 需要旧值的队首写遇到失效状态必须停留。
      bool cache_invalid() const {
        return !caching_enabled();
      }
      // 阻止后续写依赖即将过期的区间。
      void invalidate() {
        pipeline_state = CACHE_INVALID;
      }
      // 排空或区间重置后重新开放缓存。
      void clear() {
        pipeline_state = CACHE_VALID;
      }
      friend std::ostream &operator<<(std::ostream &lhs, const pipeline_state_t &rhs);
    } pipeline_state;

    // 等待缓存状态允许开始的写。
    op_list waiting_state;        /// writes waiting on pipe_state
    // 已准入的写按顺序等旧值并生成事务。
    op_list waiting_reads;        /// writes waiting on partial stripe reads
    // 已经进入分派阶段的写按顺序等待确认和回收。
    op_list waiting_commit;       /// writes waiting on initial commit
    // 已完成操作携带过的最大组提交水位。
    eversion_t completed_to;
    // 已按序完成的最大写版本。
    eversion_t committed_to;
    // 登记所有权并立即尝试推进三个阶段。
    void start_rmw(OpRef op);
    // 为队首预留写区间并发起必要的旧值读取。
    bool try_state_to_reads();
    // 旧值齐备后生成事务并分派给本地及远端分片。
    bool try_reads_to_commit();
    // 两类确认齐备后推进水位并释放队首写。
    bool try_finish_rmw();
    // 每次阶段推进后重新从准入开始检查。
    void check_ops();

    // 取消旧区间写并释放所有缓存持有关系。
    void on_change();
    // 等待此前写完成分派即可执行回调。
    void call_write_ordered(std::function<void(void)> &&cb);

    // 提供写路径使用的运行配置。
    CephContext* cct;
    // 通过组监听器获取分片目标和统计信息。
    ECListener *get_parent() const { return parent; }
    // 查询集群要求的最低版本以决定兼容行为。
    const OSDMapRef& get_osdmap() const { return get_parent()->pgb_get_osdmap(); }
    // 远端子写携带当前映射版本。
    epoch_t get_osdmap_epoch() const { return get_parent()->pgb_get_osdmap_epoch(); }
    // 取本组标识及最新统计用于生成子写。
    const pg_info_t &get_info() { return get_parent()->get_info(); }

    // 将写计划中的逻辑区间转为普通异步读，避免再次查询写缓存。
    template <typename Func>
    void objects_read_async_no_cache(
      const std::map<hobject_t,extent_set> &to_read,
      Func &&on_complete
    ) {
      std::map<hobject_t, std::list<ec_align_t>> _to_read;
      // 每个对象保留独立的范围列表。
      for (auto &&hpair: to_read) {
        auto &l = _to_read[hpair.first];
        // 按字节起点与长度构造不附加读标志的请求。
        for (auto extent: hpair.second) {
          l.emplace_back(ec_align_t{extent.first, extent.second, 0});
        }
      }
      // 关闭快速冗余读，将完成函数移交后端重建路径。
      ec_backend.objects_read_and_reconstruct(
        _to_read,
        false,
        make_gen_lambda_context<
        ECCommonL::ec_extents_t &&, Func>(
            std::forward<Func>(on_complete)));
    }
    // 本地子写复用具体后端的应用与提交处理。
    void handle_sub_write(
      pg_shard_t from,
      OpRequestRef msg,
      ECSubWrite &op,
      const ZTracer::Trace &trace
    ) {
      // 将请求上下文和本组监听器一并交给本地后端。
      ec_backend.handle_sub_write(from, std::move(msg), op, trace, *get_parent());
    }
    // end of iface

    // 编码插件由各笔事务生成过程共享。
    ceph::ErasureCodeInterfaceRef ec_impl;
    // 借用当前池的条带布局。
    const ECUtilL::stripe_info_t& sinfo;
    // 上层负责提供组状态并向对端发送消息。
    ECListener* parent;
    // 具体兼容后端承接旧值重建与本地写入。
    ECCommonL& ec_backend;

    // 将读写协作所需的插件和上层接口绑定到同一流水线。
    RMWPipeline(CephContext* cct,
                ceph::ErasureCodeInterfaceRef ec_impl,
                const ECUtilL::stripe_info_t& sinfo,
                ECListener* parent,
                ECCommonL& ec_backend)
      : cct(cct),
        ec_impl(std::move(ec_impl)),
        sinfo(sinfo),
        parent(parent),
        ec_backend(ec_backend) {
    }
  };

  // 让重叠操作共享尚未稳定到对象属性的哈希与长度信息。
  class UnstableHashInfoRegistry {
    // 提供属性解码失败时的日志上下文。
    CephContext *cct;
    // 用插件的总块数初始化空哈希状态。
    ceph::ErasureCodeInterfaceRef ec_impl;
    /// If modified, ensure that the ref is held until the update is applied
    // 注册表内部锁保护对象到弱引用的映射，调用者持有强引用延长哈希状态寿命。
    SharedPtrRegistry<hobject_t, ECUtilL::HashInfo> registry;

  public:
    // 持有插件引用以便首次装入对象时确定分片数。
    UnstableHashInfoRegistry(
      CephContext *cct,
      ceph::ErasureCodeInterfaceRef ec_impl)
      : cct(cct),
	ec_impl(std::move(ec_impl)) {}

    // 已存在活跃状态时复用它，否则登记传入状态。
    ECUtilL::HashInfoRef maybe_put_hash_info(
      const hobject_t &hoid,
      ECUtilL::HashInfo &&hinfo);

    // 未命中时按属性和实际分片字节数校验，无法恢复时可返回空引用。
    ECUtilL::HashInfoRef get_hash_info(
      const hobject_t &hoid,
      bool create,
      const std::map<std::string, ceph::buffer::list, std::less<>>& attr,
      uint64_t size);
  };
};

std::ostream &operator<<(std::ostream &lhs,
			 const ECCommonL::RMWPipeline::pipeline_state_t &rhs);
std::ostream &operator<<(std::ostream &lhs,
			 const ECCommonL::read_request_t &rhs);
std::ostream &operator<<(std::ostream &lhs,
			 const ECCommonL::read_result_t &rhs);
std::ostream &operator<<(std::ostream &lhs,
			 const ECCommonL::ReadOp &rhs);
std::ostream &operator<<(std::ostream &lhs,
			 const ECCommonL::RMWPipeline::Op &rhs);

// 用新映射筛出失去读取来源的事务，每笔最多过滤一次。
template <class F, class G>
void ECCommonL::ReadPipeline::check_recovery_sources(
  const OSDMapRef& osdmap,
  F&& on_erase,
  G&& on_schedule_recovery)
{
  std::set<ceph_tid_t> tids_to_filter;
  // 逐来源扫描反向索引，收集完成后再改动读操作。
  for (std::map<pg_shard_t, std::set<ceph_tid_t> >::iterator
       i = shard_to_read_map.begin();
       i != shard_to_read_map.end();
       ) {
    // 只移除已下线节点的等待记录。
    if (osdmap->is_down(i->first.osd)) {
      // 多个来源可指向同一读，集合避免重复取消。
      tids_to_filter.insert(i->second.begin(), i->second.end());
      // 先保存关联事务号再摘除来源。
      shard_to_read_map.erase(i++);
    } else {
      ++i;
    }
  }
  // 逐笔回查仍由事务表持有的读状态。
  for (std::set<ceph_tid_t>::iterator i = tids_to_filter.begin();
       i != tids_to_filter.end();
       ++i) {
    std::map<ceph_tid_t, ReadOp>::iterator j = tid_to_read_map.find(*i);
    ceph_assert(j != tid_to_read_map.end());
    // 将对象清理与延迟完成分别交给后端回调。
    filter_read_op(osdmap, j->second, on_erase, on_schedule_recovery);
  }
}

// 取消依赖失效来源的对象，保留同批其他对象的读进度。
template <class F, class G>
void ECCommonL::ReadPipeline::filter_read_op(
  const OSDMapRef& osdmap,
  ReadOp &op,
  F&& on_erase,
  G&& on_schedule_recovery)
{
  std::set<hobject_t> to_cancel;
  // 从来源到对象的映射找出所有受影响的拉取。
  for (std::map<pg_shard_t, std::set<hobject_t> >::iterator i = op.source_to_obj.begin();
       i != op.source_to_obj.end();
       ++i) {
    // 下线来源的回复不再计入等待。
    if (osdmap->is_down(i->first.osd)) {
      to_cancel.insert(i->second.begin(), i->second.end());
      op.in_progress.erase(i->first);
      continue;
    }
  }

  // 本批没有受影响对象时无需改动其余索引。
  if (to_cancel.empty())
    return;

  // 同一对象可能同时向多个节点取数，所有来源都要解除关联。
  for (std::map<pg_shard_t, std::set<hobject_t> >::iterator i = op.source_to_obj.begin();
       i != op.source_to_obj.end();
       ) {
    // 对每个来源只删除本轮取消的对象。
    for (std::set<hobject_t>::iterator j = i->second.begin();
	 j != i->second.end();
	 ) {
      // 保留仍在读取的其他对象，避免扩大取消范围。
      if (to_cancel.count(*j))
	i->second.erase(j++);
      else
	++j;
    }
    // 没有关联对象时可移除整个来源条目。
    if (i->second.empty()) {
      op.source_to_obj.erase(i++);
    } else {
      // 仍提供数据的来源必须在线。
      ceph_assert(!osdmap->is_down(i->first.osd));
      ++i;
    }
  }

  // 按对象去重后通知上层并同步清除请求和结果。
  for (std::set<hobject_t>::iterator i = to_cancel.begin();
       i != to_cancel.end();
       ++i) {
    // 取消组层拉取，让恢复路径后续重新安排。
    get_parent()->cancel_pull(*i);

    ceph_assert(op.to_read.count(*i));
    // 保持请求表与结果表键一致，避免完成时错配。
    op.to_read.erase(*i);
    op.complete.erase(*i);
    // 由兼容后端清除该对象的恢复操作记录。
    on_erase(*i);
  }

  // 若已无回包能推动完成，必须主动调度收尾。
  if (op.in_progress.empty()) {
    /* This case is odd.  filter_read_op gets called while processing
     * an OSDMap.  Normal, non-recovery reads only happen from acting
     * set osds.  For this op to have had a read source go down and
     * there not be an interval change, it must be part of a pull during
     * log-based recovery.
     *
     * This callback delays calling complete_read_op until later to avoid
     * dealing with recovery while handling an OSDMap.  We assign a
     * cost here of 1 because:
     * 1) This should be very rare, and the operation itself was already
     *    throttled.
     * 2) It shouldn't result in IO, rather it should result in restarting
     *    the pull on the affected objects and pushes from in-memory buffers
     *    on any now complete unaffected objects.
     */
    // 延后到恢复工作中按事务号完成，避免在处理映射时直接推送。
    on_schedule_recovery(op);
  }
}
}// namespace ECLegacy

template <> struct fmt::formatter<ECLegacy::ECCommonL::RMWPipeline::pipeline_state_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECLegacy::ECCommonL::read_request_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECLegacy::ECCommonL::read_result_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECLegacy::ECCommonL::ReadOp> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECLegacy::ECCommonL::RMWPipeline::Op> : fmt::ostream_formatter {};
