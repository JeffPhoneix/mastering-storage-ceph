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

#include <expected>
#include <boost/intrusive/list.hpp>
#include <utility>
#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "common/sharedptr_registry.hpp"
#include "erasure-code/ErasureCodeInterface.h"
#include "ECUtil.h"
#include "ECTypes.h"
#include "messages/MOSDPGPushReply.h"
#include "msg/MessageRef.h"
#include "osd/ECOmapJournal.h"
#if WITH_CRIMSON
#include "crimson/osd/object_context.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"
#include "osd/osd_op_util.h"


typedef void* OpRequestRef;
typedef crimson::osd::ObjectContextRef ObjectContextRef;
#include "ECTransaction.h"
#else
#include "common/WorkQueue.h"
#endif

#include "ECTransaction.h"
#include "ECExtentCache.h"
#include "ECListener.h"
#include "common/dout.h"

//forward declaration
struct ECBackend;
struct ECSubWrite;
struct ECSubRead;
struct ECSubReadReply;
struct PGLog;
struct RecoveryMessages;

// 经典 OSD 的 ECSwitch 在池允许 EC 优化时将写交给 ECBackend，兼容路径另走 ECBackendL。
struct ECCommon {
  // 由后端持有的 OMAP 日志，生成分片事务时一并传入。
  ECOmapJournal ec_omap_journal;

  // 将后端的日志前缀提供者交给 OMAP 日志实例。
  explicit ECCommon(const DoutPrefixProvider& dpp) : ec_omap_journal(dpp) {}

  /**
   * ECRecPred
   *
   * Determines whether _have is sufficient to recover an object
   */
  // 供 PG 判断一组实际副本能否恢复全部编码位置。
  class ECRecPred : public IsPGRecoverablePredicate {
    // 完整目标覆盖 k 个数据位置和 m 个校验位置。
    shard_id_set want;
    // 借用布局把实际分片号映射到插件使用的相对位置。
    const ECUtil::stripe_info_t *sinfo;
    // 持有负责判断解码可行性的编码插件。
    ceph::ErasureCodeInterfaceRef ec_impl;

   public:
    // 按布局一次建立完整目标，后续可反复检查不同候选集合。
    explicit ECRecPred(const ECUtil::stripe_info_t *sinfo,
                       ceph::ErasureCodeInterfaceRef ec_impl) :
      sinfo(sinfo), ec_impl(ec_impl) {
      // 从零开始连续纳入全部编码位置。
      want.insert_range(shard_id_t(0), sinfo->get_k_plus_m());
    }

    // 将物理副本集合转为编码输入，交由插件判定可恢复性。
    bool operator()(const std::set<pg_shard_t> &_have) const override {
      shard_id_set have;
      // 多个区域可能存放同一编码位置，集合插入会将其合并。
      for (pg_shard_t p: _have) {
        have.insert(sinfo->get_rel_shard(p.shard));
      }
      shard_id_set min;

      // 这里只消费返回码，零表示插件找到了足够的解码输入。
      return ec_impl->minimum_to_decode(want, have, min) == 0;
    }
  };

  /**
   * ECReadPred
   *
   * Determines the whether _have is sufficient to read an object
   */
  // 可读判定在可恢复之外还要求本地分片在候选集合中。
  class ECReadPred : public IsPGReadablePredicate {
    // 保存本端 OSD 和实际分片号，避免误认其他区域的同号副本。
    pg_shard_t whoami;
    // 复用完整恢复判定，避免仅凭副本个数推断可读。
    ECRecPred rec_pred;

   public:
    // 将本地身份与当前池布局和插件绑定。
    ECReadPred(
        pg_shard_t whoami,
        const ECUtil::stripe_info_t *sinfo,
        ceph::ErasureCodeInterfaceRef ec_impl) : whoami(whoami), rec_pred(sinfo, ec_impl) {}

    // 本端缺席时短路返回，不再向插件询问能否解码。
    bool operator()(const std::set<pg_shard_t> &_have) const override {
      return _have.count(whoami) && rec_pred(_have);
    }
  };

  // 一个对象的读结果可同时供逻辑读和按片读取旧数据的调用方使用。
  struct ec_extent_t {
    // 对象级返回码，失败时不能仅凭分片缓冲区非空判为成功。
    int err;
    // 以对象逻辑字节偏移索引的客户端数据。
    extent_map emap;
    // 保留片内区间，写前读可直接交给区间缓存。
    ECUtil::shard_extent_map_t shard_extent_map;

    void print(std::ostream &os) const {
      os << err << "," << emap;
    }
  };

  // 同一批次按对象分别保存结果和错误。
  using ec_extents_t = std::map<hobject_t, ec_extent_t>;

  // 顺序检查对象时提示存储端读后无需保留缓存，并标识检查请求。
  static inline const uint32_t scrub_fadvise_flags{
      CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL |
      CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
      CEPH_OSD_OP_FLAG_SCRUB};

  // 允许经公共接口析构具体后端。
  virtual ~ECCommon() = default;

  // 按实际分片所属区域判断与本端之间是否跨区。
  static bool is_cross_zone(ECListener *parent,
                            const ECUtil::stripe_info_t &sinfo,
                            pg_shard_t peer);

  // 本地子写由具体后端接管，沿用分片提交和回复路径。
  virtual void handle_sub_write(
      pg_shard_t from,
      OpRequestRef msg,
      ECSubWrite &op,
      const ZTracer::Trace &trace,
      ECListener &eclistener) = 0;

#ifdef WITH_CRIMSON
  virtual void handle_sub_read_n_reply(
    pg_shard_t from,
    ECSubRead &op,
    const ZTracer::Trace &trace
    ) = 0;
#endif

  // 提交对象逻辑范围和字节大小，快速读可额外请求冗余输入。
  virtual void objects_read_and_reconstruct(
      const std::map<hobject_t, std::list<ec_align_t>> &reads,
      bool fast_read,
      uint64_t object_size,
      GenContextURef<ec_extents_t&&> &&func) = 0;

  // 单个编码位置的本轮读计划，将片内需求绑定到实际来源。
  struct shard_read_t {
    // 片内字节区间可为空，此时仍能单独请求元数据。
    extent_set extents;
    // 保存实际 OSD 和分片号，同号跨区副本可在补读时替换。
    pg_shard_t pg_shard;
    // 组包时标记实际承担 OMAP 读取的来源，以便检查其回复错误。
    bool omap_source = false;
    // 比较时包含分片位置和元数据分工。
    bool operator==(const shard_read_t &other) const;

    void print(std::ostream &os) const {
      os << "shard_read_t(extents=[" << extents << "]"
          << ", pg_shard=" << pg_shard
          << ", omap_source=" << omap_source
          << ")";
    }
  };

  // 是否额外请求对象扩展属性，首轮恢复可借此装入上下文。
  enum class WantAttrs : bool { No = false, Yes = true };
  // OMAP 头只需在恢复首批按需读取。
  enum class WantOmapHeader : bool { No = false, Yes = true };
  // OMAP 键可独立于头分批续读。
  enum class WantOmapKeys : bool { No = false, Yes = true };

  // 保存单个对象的原始需求以及随选源和重试变化的派发计划。
  struct read_request_t {
    // 保留客户端逻辑范围以便解码后按原长度取数，按片读时为空。
    const std::list<ec_align_t> to_read;
    // 各片子读共用的标志，未提供逻辑范围时默认置零。
    const uint32_t flags = 0;
    // 解码最终要得到的相对分片及片内区间。
    ECUtil::shard_extent_set_t shard_want_to_read;
    // 无需从磁盘读出、可在解码时补零的片内区间。
    ECUtil::shard_extent_set_t zeros_for_decode;
    // 按相对编号保存实际来源和本轮要发出的区间，补读时重建。
    shard_id_map<shard_read_t> shard_reads;
    // 组包时由首个可担任主分片的来源取属性，单要属性不会触发 OMAP 补选。
    bool want_attrs = false;
    // 指示本轮是否需要 OMAP 头，零长度头也可作为有效回复。
    bool want_omap_header = false;
    // 指示本轮是否请求一批键值。
    bool want_omap_keys = false;
    // 续读游标为上批末键，经典后端从严格大于此键的位置开始。
    std::string omap_read_from;
    // 本轮键值字节预算，经典后端允许首项越过预算以推进游标。
    uint64_t omap_max_bytes = 0;
    // 用于计算各片读掩码的对象逻辑字节数，首轮恢复可暂用估值。
    uint64_t object_size;

    // 客户端路径要求逻辑范围列表非空，并保留解码输出目标。
    read_request_t(
        const std::list<ec_align_t> &to_read,
        const ECUtil::shard_extent_set_t &shard_want_to_read,
        WantAttrs want_attrs, WantOmapHeader want_omap_header, WantOmapKeys want_omap_keys,
        std::string omap_read_from, uint64_t omap_max_bytes, uint64_t object_size) :
      to_read(to_read),
      // 取首段标志用于这个对象的所有子读。
      flags(to_read.front().flags),
      shard_want_to_read(shard_want_to_read),
      // 补零表和派发表按布局的分片容量初始化。
      zeros_for_decode(shard_want_to_read.get_max_shards()),
      shard_reads(shard_want_to_read.get_max_shards()),
      want_attrs(static_cast<bool>(want_attrs)),
      want_omap_header(static_cast<bool>(want_omap_header)),
      want_omap_keys(static_cast<bool>(want_omap_keys)),
      // 接管续读键，避免异步发出前依赖调用方字符串。
      omap_read_from(std::move(omap_read_from)),
      omap_max_bytes(omap_max_bytes),
      object_size(object_size) {}

    // 恢复和写前读直接指定分片范围，无需构造客户端逻辑区间。
    read_request_t(const ECUtil::shard_extent_set_t &shard_want_to_read,
                   WantAttrs want_attrs, WantOmapHeader want_omap_header, WantOmapKeys want_omap_keys,
                   std::string omap_read_from, uint64_t omap_max_bytes, uint64_t object_size) :
      shard_want_to_read(shard_want_to_read),
      // 两张工作表留给实际选源阶段填充。
      zeros_for_decode(shard_want_to_read.get_max_shards()),
      shard_reads(shard_want_to_read.get_max_shards()),
      // 三项元数据需求分别保存，续读可以只取键值。
      want_attrs(static_cast<bool>(want_attrs)),
      want_omap_header(static_cast<bool>(want_omap_header)),
      want_omap_keys(static_cast<bool>(want_omap_keys)),
      omap_read_from(std::move(omap_read_from)),
      omap_max_bytes(omap_max_bytes),
      object_size(object_size) {}

    // 比较读请求的范围、来源及元数据参数，不比较补零表和对象大小。
    bool operator==(const read_request_t &other) const;

    void print(std::ostream &os) const {
      os << "read_request_t(to_read=[" << to_read << "]"
          << ", flags=" << flags
          << ", shard_want_to_read=" << shard_want_to_read
          << ", zeros_for_decode=" << zeros_for_decode
          << ", shard_reads=" << shard_reads
          << ", want_attrs=" << want_attrs
          << ", want_omap_header=" << want_omap_header
          << ", want_omap_keys=" << want_omap_keys
          << ", omap_read_from=" << omap_read_from
          << ", omap_max_bytes=" << omap_max_bytes
          << ")";
    }
  };

  // 接管按对象组织的写前读需求，将重建的旧分片交给回调。
  virtual void objects_read_and_reconstruct_for_rmw(
      std::map<hobject_t, read_request_t> &&to_read,
      GenContextURef<ec_extents_t&&> &&func) = 0;

  // 在途读由同一事务号关联多对象请求和分片回复。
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
  // 按对象累积各来源的回复和补读依据，直到满足条件或耗尽来源。
  struct read_result_t {
    // 初始为零，回包处理结束时保存该对象对调用方可见的错误码。
    int r;
    // 错误按实际来源记录，重试仍可选择同一相对位置的另一份副本。
    std::map<pg_shard_t, int> errors;
    // 可选属性表允许区分尚未收到和已返回空表。
    std::optional<std::map<std::string, ceph::buffer::list, std::less<>>> attrs;
    // 可选头保留是否收到的信息，内容可以为空。
    std::optional<ceph::buffer::list> omap_header;
    // 本轮返回的键值集合，是否还有后续由独立标志给出。
    std::optional<std::map<std::string, ceph::buffer::list>> omap_entries;
    // 保存来源返回的结束标志，恢复操作另有跨批次的 OMAP 进度。
    bool omap_complete = false;
    // 按相对编号和片内字节偏移汇集解码输入。
    ECUtil::shard_extent_map_t buffers_read;
    // 按相对分片累计成功处理的请求范围，来源报错时撤销该片记录。
    ECUtil::shard_extent_set_t processed_read_requests;
    // 记录已经回复但没有数据的分片，首读获知大小后再判断补零。
    shard_id_set zero_length_reads;

    // 初始化空的解码输入以及覆盖全部编码位置的完成记录。
    read_result_t(const ECUtil::stripe_info_t *sinfo) :
      r(0), buffers_read(sinfo),
      processed_read_requests(sinfo->get_k_plus_m()) {}

    void print(std::ostream &os) const {
      os << "read_result_t(r=" << r << ", errors=" << errors;
      if (attrs) {
        os << ", attrs=" << *(attrs);
      } else {
        os << ", noattrs";
      }
      if (omap_header) {
        os << ", omap_header=" << *(omap_header);
      } else {
        os << ", no_omap_header";
      }
      if (omap_entries) {
        os << ", omap_entries_len=" << omap_entries->size();
      } else {
        os << ", no_omap_entries";
      }
      os << ", omap_complete=" << omap_complete;
      os << ", buffers_read=" << buffers_read;
      os << ", processed_read_requests=" << processed_read_requests;
      os << ", zero_length_reads=" << zero_length_reads << ")";
    }
  };

  // 区分逐对象消费结果和整批收尾，以便不同调用者复用读流水线。
  struct ReadCompleter {
    // 结果可被移走，原请求仍可供恢复路径校正大小和范围。
    virtual void finish_single_request(
        const hobject_t &hoid,
        read_result_t &&res,
        ECCommon::read_request_t &req) = 0;

    // 最后一个对象处理后仅调用一次，恢复派发继承本批优先级。
    virtual void finish(int priority) && = 0;

    // 由读事务通过基类指针释放具体完成器。
    virtual ~ReadCompleter() = default;
  };

  friend struct CallClientContexts;

  // 在按提交顺序排列的队列中保留整批客户端读的完成状态。
  struct ClientAsyncReadStatus {
    // 尚未登记结果的对象数，与未回复的分片数无关。
    unsigned objects_to_read;
    // 独占上层回调，只有批次到达队首且全部完成才执行。
    GenContextURef<ec_extents_t&&> func;
    // 已完成对象的结果可先于前一批请求就绪。
    ec_extents_t results;

    // 入队时接管回调，空批次从一开始就满足完成条件。
    explicit ClientAsyncReadStatus(
        unsigned objects_to_read,
        GenContextURef<ec_extents_t&&> &&func)
      : objects_to_read(objects_to_read), func(std::move(func)) {}

    // 每个对象只能登记一次，读失败也必须消耗一个名额。
    void complete_object(
        const hobject_t &hoid,
        int err,
        extent_map &&buffers,
        ECUtil::shard_extent_map_t &&shard_extent_map) {
      // 防止完成数下溢，同时检查同一对象没有重复交付。
      ceph_assert(objects_to_read);
      --objects_to_read;
      ceph_assert(!results.contains(hoid));
      // 移交逻辑数据和分片数据，供不同类型的回调使用。
      results.emplace(hoid, ec_extent_t{
                        err, std::move(buffers),
                        std::move(shard_extent_map)
                      });
    }

    // 计数归零只说明该批已就绪，仍须排到队首。
    bool is_complete() const {
      return objects_to_read == 0;
    }

    // 放弃智能指针所有权，由完成入口消费回调及整批结果。
    void run() {
      func.release()->complete(std::move(results));
    }
  };

  // 一笔读事务跨越首发、收集回复和可能的多轮补读。
  struct ReadOp {
    // 分片消息和后续恢复派发沿用的调度优先级。
    int priority;
    // 在途表的唯一键，补读复用同一事务号。
    ceph_tid_t tid;
    // 可选的客户端请求引用，内部读无需对应客户端。
    OpRequestRef op; // may be null if not on behalf of a client
    // True if redundant reads are issued, false otherwise,
    // this is useful to tradeoff some resources (redundant ops) for
    // low latency read, especially on relatively idle cluster
    // 冗余读在每次回复后检查是否可提前完成。
    bool do_redundant_reads;
    // True if reading for recovery which could possibly reading only a subset
    // of the available shards.
    // 恢复读可从符合进度条件的回填成员等额外位置取数。
    bool for_recovery;
    // 事务独占完成器，区间切换时随表项销毁，单个对象取消时仍保留。
    std::unique_ptr<ReadCompleter> on_complete;

    // 向各分片子请求传递本次读取的跟踪上下文。
    ZTracer::Trace trace;

    // 按对象保存原始目标和当前一轮的子请求。
    std::map<hobject_t, read_request_t> to_read;
    // 按相同对象键累积结果，表中已有条目仍可能等待更多回复。
    std::map<hobject_t, read_result_t> complete;

    // 从对象定位组包时选过的实际来源。
    std::map<hobject_t, std::set<pg_shard_t>> obj_to_source;
    // 从来源反查其涉及的对象，掉线时据此决定取消范围。
    std::map<pg_shard_t, std::set<hobject_t>> source_to_obj;

    void dump(ceph::Formatter *f) const;

    // 普通读等这里清空再检查解码条件，冗余读可在仍有目标未回复时结束。
    std::set<pg_shard_t> in_progress;

    std::list<ECUtil::log_entry_t> debug_log;

    // Recorded at dispatch time for cross-zone shard read latency tracking
    // 按跨区目标记录派发时刻，回复时计算耗时。
    std::map<pg_shard_t, utime_t> cross_zone_read_dispatch_time;

    // 在创建表项时一并接管请求和完成器。
    ReadOp(
        int priority,
        ceph_tid_t tid,
        bool do_redundant_reads,
        bool for_recovery,
        std::unique_ptr<ReadCompleter> _on_complete,
        std::map<hobject_t, read_request_t> &&_to_read)
      : priority(priority),
        tid(tid),
        do_redundant_reads(do_redundant_reads),
        for_recovery(for_recovery),
        on_complete(std::move(_on_complete)),
        to_read(std::move(_to_read)) {}

    // 缺失事务标识和完成器的空操作不能进入在途表。
    ReadOp() = delete;
    ReadOp(const ReadOp &) = delete; // due to on_complete being unique_ptr
    // 允许转移整笔读操作及其唯一完成器。
    ReadOp(ReadOp &&) = default;

    void print(std::ostream &os) const {
      os << "ReadOp(tid=" << tid;
#ifndef WITH_CRIMSON
      if (op && op->get_req()) {
        os << ", op=";
        op->get_req()->print(os);
      }
#endif
      os << ", to_read=" << to_read << ", complete=" << complete
          << ", priority=" << priority << ", obj_to_source=" << obj_to_source
          << ", source_to_obj=" << source_to_obj << ", in_progress=" <<
          in_progress
          << ", debug_log=" << debug_log << ")";
    }
  };

  // Fold one shard's EC sub-read reply into the results of its read op.
  // Shared by classic and crimson; defined in ECReadReply.cc.
  // 将单个来源的回复并入对象结果，错误时撤销该片输入及补零资格。
  static void merge_sub_read_reply(
    const ECUtil::stripe_info_t &sinfo,
    bool supports_omap,
    ECSubReadReply &reply,
    std::map<hobject_t, read_request_t> &to_read,
    std::map<hobject_t, read_result_t> &complete,
    std::list<ECUtil::log_entry_t> &debug_log,
    const DoutPrefixProvider *dpp);

  // 协调选源、组包、补读和按提交顺序交付客户端结果。
  struct ReadPipeline {
    // 将对象范围裁剪到给定大小后派发，空读也会按序回调。
    void objects_read_and_reconstruct(
        const std::map<hobject_t, std::list<ec_align_t>> &reads,
        bool fast_read,
        uint64_t object_size,
        GenContextURef<ec_extents_t&&> &&func);

    // 按写计划指定的片内区间取旧数据，不启用快速读。
    void objects_read_and_reconstruct_for_rmw(
        std::map<hobject_t, read_request_t> &&to_read,
        GenContextURef<ECCommon::ec_extents_t&&> &&func);

    // 从一笔在途读移除受掉线来源影响的对象，必要时安排延后收尾。
    template <class F, class G>
    void filter_read_op(
        const OSDMapRef &osdmap,
        ReadOp &op,
        F &&on_erase,
        G &&on_schedule_recovery);

    // 按新映射筛出受影响事务，分别调用对象清理和恢复调度回调。
    template <class F, class G>
    void check_recovery_sources(
        const OSDMapRef &osdmap,
        F &&on_erase,
        G &&on_schedule_recovery);

    // 消费各对象结果并撤销在途索引，返回后原表项引用失效。
    void complete_read_op(ReadOp &&rop);

    // 接管请求表和完成器，以新事务号启动首轮读。
    void start_read_op(
        int priority,
        std::map<hobject_t, read_request_t> &to_read,
        bool do_redundant_reads,
        bool for_recovery,
        std::unique_ptr<ReadCompleter> on_complete);

    // 按当前计划组包，首次读取与补读都要重新登记来源。
    void do_read_op(ReadOp &rop);

    // 只重算指定对象的补读计划，返回零也不会让冗余读再发一轮。
    int send_all_remaining_reads(
        const hobject_t &hoid,
        ReadOp &rop);

    // 区间变化时撤销在途读和未交付的客户端批次。
    void on_change();

    // 从队首依次执行已经收齐对象结果的回调。
    void kick_reads();

    // 按事务号持有在途读，删除后可识别迟到回复。
    std::map<ceph_tid_t, ReadOp> tid_to_read_map;
    // 以实际来源反查等待其回复的事务号，供掉线检查使用。
    std::map<pg_shard_t, std::set<ceph_tid_t>> shard_to_read_map;
    // 按提交顺序保存批次，完成器借用其中的稳定节点地址。
    std::list<ClientAsyncReadStatus> in_progress_client_reads;

    // 提供消息成本计算等所需的运行配置。
    CephContext *cct;
    // 选源和最终解码使用同一编码实现。
    ceph::ErasureCodeInterfaceRef ec_impl;
    // 借用 PG 布局换算对象、分片及区域坐标。
    const ECUtil::stripe_info_t &sinfo;
    // TODO: lay an interface down here
    // 借用监听器查询 PG 成员和缺失状态并发送消息，Crimson 另借用后端执行本地读。
    ECListener *parent;
#ifdef WITH_CRIMSON
    ECCommon &ec_backend;
#endif

    // 返回当前流水线绑定的 PG 监听器。
    ECListener *get_parent() const { return parent; }

    // 从监听器取得当前映射，供成员状态判断使用。
    const OSDMapRef &get_osdmap() const {
      return get_parent()->pgb_get_osdmap();
    }

    // 取发送分片消息时标注的映射版本。
    epoch_t get_osdmap_epoch() const {
      return get_parent()->pgb_get_osdmap_epoch();
    }

    // 组包时从 PG 信息中取得目标所属的 PG 标识。
    const pg_info_t &get_info() const { return get_parent()->get_info(); }

    // 共享编码插件并借用布局和监听器，支持本地直读时另关联具体后端。
    ReadPipeline(CephContext *cct,
                 ceph::ErasureCodeInterfaceRef ec_impl,
                 const ECUtil::stripe_info_t &sinfo,
#ifdef WITH_CRIMSON
                 ECListener *parent,
                 ECCommon &ec_backend)
#else
                 ECListener *parent)
#endif
      : cct(cct),
        ec_impl(std::move(ec_impl)),
        sinfo(sinfo),
#ifdef WITH_CRIMSON
        parent(parent),
        ec_backend(ec_backend) {}
#else
        parent(parent) {}
#endif

    /**
     * While get_want_to_read_shards creates a want_to_read based on the EC
     * plugin's all get_data_chunk_count() (full stripe), this method
     * inserts only the chunks actually necessary to read the length of data.
     * That is, we can do so called "partial read" -- fetch subset of stripe.
     *
     * Like in get_want_to_read_shards, we check the plugin's mapping.
     *
     */
    // 将一个逻辑区间覆盖的部分数据片累加到输出集合。
    void get_min_want_to_read_shards(
        const ec_align_t &to_read, ///< [in]
        ECUtil::shard_extent_set_t &want_shard_reads); ///< [out]

    // 排除失败来源并扣除已取区间，没有额外请求可发时返回读错误。
    int get_remaining_shards(
        const hobject_t &hoid,
        read_result_t &read_result,
        read_request_t &read_request,
        bool for_recovery,
        bool want_attrs,
        bool want_omap_header,
        bool want_omap_keys);

    /**
     * Ensures a primary-capable shard with clean omap is present in shard_reads.
     *
     * @param error_shards Optional set of shards with errors to exclude
     * @return 0 on success, -EIO if no suitable shard found
     */
    // 需要 OMAP 时补选具备主分片资格的干净来源，找不到则返回负错误码。
    int ensure_primary_shard_for_omap(
        const hobject_t &hoid,
        read_request_t &read_request,
        bool for_recovery,
        const std::optional<std::set<pg_shard_t>> &error_shards = std::nullopt);

    // 同时填充可用相对位置和实际来源映射，先本区后远端。
    void get_all_avail_shards(
        const hobject_t &hoid,
        shard_id_set &have,
        shard_id_map<pg_shard_t> &shards,
        bool for_recovery,
        int local_zone,
        bool allow_remote_zone,
        const std::optional<std::set<pg_shard_t>> &error_shards = std::nullopt);

    // 写计划分别取 acting 读集合和包含恢复、回填目标的写集合。
    std::pair<const shard_id_set, const shard_id_set> get_readable_writable_shard_id_sets();

    friend struct FinishReadOp;

    // 按布局是否支持局部读决定请求涉及的各片范围。
    void get_want_to_read_shards(
        const std::list<ec_align_t> &to_read,
        ECUtil::shard_extent_set_t &want_shard_reads);

    void get_want_to_read_all_shards(
        const std::list<ec_align_t> &to_read,
        ECUtil::shard_extent_set_t &want_shard_reads);
    void create_parity_read_buffer(
        ECUtil::shard_extent_map_t buffers_read,
        ec_align_t read,
        bufferlist *outbl);
    /// Helper function to select available shards for reading
    // 在指定区域约束下返回候选位置、对应来源及插件选出的输入集合。
    std::expected<std::tuple<shard_id_set, shard_id_map<pg_shard_t>, shard_id_set>, int>
    select_shards_for_read(
        const hobject_t &hoid,
        const shard_id_set &want,
        bool for_recovery,
        bool allow_remote_zone,
        const std::optional<std::set<pg_shard_t>> &error_shards);

    /// Returns to_read replicas sufficient to reconstruct want
    // 先尝试本区解码，必要时放宽到跨区，并在请求内生成读取和补零区间。
    int get_min_avail_to_read_shards(
        const hobject_t &hoid, ///< [in] object
        bool for_recovery, ///< [in] true if we may use non-acting replicas
        bool do_redundant_reads,
        ///< [in] true if we want to issue redundant reads to reduce latency
        read_request_t &read_request,
        ///< [out] shard_reads to read
        const std::optional<std::set<pg_shard_t>> &error_shards = std::nullopt
        //< [in] Shards where reads have failed (optional)
      ); ///< @return error code, 0 on success

#ifdef WITH_CRIMSON
    void handle_sub_read_n_reply(
      pg_shard_t from,
      ECSubRead &op,
      const ZTracer::Trace &trace) {
      ec_backend.handle_sub_read_n_reply(from, op, trace);
    }
#endif
  };

  /**
   * Client writes
   *
   * ECTransaction is responsible for generating a transaction for
   * each shard to which we need to send the write.  As required
   * by the PGBackend interface, the ECBackend write mechanism
   * passes trim information with the write and last_complete back
   * with the reply.
   *
   * As with client reads, there is a possibility of out-of-order
   * completions. Thus, callbacks and completion are called in order
   * on the writing std::list.
   */

  // 协调旧数据准备、分片写派发和按序提交，缓存缺失时充当后端读入口。
  struct RMWPipeline : ECExtentCache::BackendReadListener {
    // 一笔写跨越多个对象计划，具体后端提供生成和筛选分片事务的策略。
    struct Op : boost::intrusive::list_base_hook<> {
      /// From submit_transaction caller, describes operation
      // 本次写关联的对象，供统计更新和目标发送判断使用。
      hobject_t hoid;
      // 在生成子写前合入 PG 的对象统计增量。
      object_stat_sum_t delta_stats;
      // 本次对象变更版本，按序收尾时推进已提交位置。
      eversion_t version;
      // 随子写传递的 PG 日志裁剪边界。
      eversion_t trim_to;
      // 可选的命中集合历史变更，随日志同步给目标。
      std::optional<pg_hit_set_history_t> updated_hit_set_history;
      // 子写携带的 PG 日志项，即使目标暂不接收数据也可能需要。
      std::vector<pg_log_entry_t> log_entries;
      // 在途写的查找键，本地和远端确认归入同一事务。
      ceph_tid_t tid;
      // 保留原始请求标识，供分片写和内部前滚通知沿用。
      osd_reqid_t reqid;
      // 派生各分片子写的跟踪上下文。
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
      // 随此次写传递的既有提交边界，可能落后于本次变更版本。
      eversion_t pg_committed_to;

      /// Ancillary also provided from submit_transaction caller
      // 持有本次事务涉及的对象上下文引用。
      std::map<hobject_t, ObjectContextRef> obc_map;

      /// Generated internally
      // 随子写登记的新临时对象。
      std::set<hobject_t> temp_added;
      // 随子写取消跟踪的临时对象。
      std::set<hobject_t> temp_cleared;

      // 汇集各对象的旧数据需求、预计写区间和大小变更。
      ECTransaction::WritePlan plan;
      // 此谓词实际返回读需求标志的取反，缓存准备直接遍历各对象计划。
      bool requires_rmw() const { return !plan.want_read; }

      // must be true if requires_rmw(), must be false if invalidates_cache()
      // 缓存使用标记默认开启，此处的派发条件由各对象的就绪计数决定。
      bool using_cache = true;

      /// In progress read state;
      // 尚未就绪的对象计划数，最后一次通知触发事务生成。
      int pending_cache_ops = 0;
      // 按对象保存缓存返回的非空旧分片数据，供写入编码使用。
      std::map<hobject_t, ECUtil::shard_extent_map_t> remote_shard_extent_map;

      /// In progress write state.
      // 等待提交确认的目标数，包含未跳过的空事务。
      int pending_commits = 0;

      // Dispatch time per cross-zone shard sub-write, recorded at send for latency tracking
      // 跨区写的派发时刻按实际目标保存。
      std::map<pg_shard_t, utime_t> cross_zone_write_dispatch_time;

      // 这里只判断是否尚欠提交确认，缓存准备是否结束需另查。
      bool write_in_progress() const {
        return pending_commits != 0;
      }

      /// optional, may be null, for tracking purposes
      // 本地子写可沿用的客户端请求引用。
      OpRequestRef client_op;

      /// pin for cache
      // 持有逐对象缓存句柄，编码后回填，按序收尾时释放。
      std::list<ECExtentCache::OpRef> cache_ops;
      // 缓存就绪后回到所属流水线派发写入。
      RMWPipeline *pipeline;

      // 创建时绑定流水线，实际事务号在提交前由发起者填入。
      Op(RMWPipeline &pipeline) : tid(), plan(), pipeline(&pipeline) {}
#ifndef WITH_CRIMSON
      Op() : tid(), plan(), pipeline(nullptr) {}
#endif

      /// Callbacks
      // 可选的整笔提交回调，由操作持有至正常完成或取消。
      Context *on_all_commit = nullptr;

      // 未经正常提交收尾的回调只释放，不报告成功。
      virtual ~Op() {
        delete on_all_commit;
      }

      // 具体实现按相对分片生成事务，同时返回可回填缓存的写出区间。
      virtual void generate_transactions(
          ceph::ErasureCodeInterfaceRef &ec_impl,
          pg_t pgid,
          const ECUtil::stripe_info_t &sinfo,
          std::map<hobject_t, ECUtil::shard_extent_map_t> *written,
          shard_id_map<ceph::os::Transaction> *transactions,
          DoutPrefixProvider *dpp,
          const OSDMapRef &osdmap,
          bool &first_write_in_interval,
          ECOmapJournal &ec_omap_journal) = 0;

      // 返回真时整笔子写可省略，具体实现还负责维护待前滚位置。
      virtual bool skip_transaction(
          std::set<shard_id_t> &pending_roll_forward,
          shard_id_t shard,
          ceph::os::Transaction &transaction) = 0;

      // 允许具体后端根据本次删除等变更给出新的迁移水位。
      virtual std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) = 0;

      // 每个对象就绪一次，只有最后一个到达者负责启动写入。
      void cache_ready(const hobject_t &oid, const ECUtil::shard_extent_map_t &result) {
        // 无旧数据的操作也要递减计数，但无需占用结果表项。
        if (!result.empty()) {
          remote_shard_extent_map.insert(std::pair(oid, result));
        }

        // 先收好结果再递减，归零时编码可看到全部对象的数据。
        if (!--pending_cache_ops) {
          pipeline->cache_ready(*this);
        }
      }

      void print(std::ostream &os) const {
        os << "Op(" << hoid << " v=" << version << " tt=" << trim_to
            << " tid=" << tid << " reqid=" << reqid;
#ifndef WITH_CRIMSON
        if (client_op && client_op->get_req()) {
          os << " client_op=";
          client_op->get_req()->print(os);
        }
#endif
        os << " pg_committed_to=" << pg_committed_to
            << " temp_added=" << temp_added
            << " temp_cleared=" << temp_cleared
            << " remote_read_result=" << remote_shard_extent_map
            << " pending_commits=" << pending_commits
            << " plans=" << plan
            << ")";
      }
    };

    // 缓存缺失时按片向后端读旧数据，避免再次进入同一缓存查找。
    void backend_read(hobject_t oid, ECUtil::shard_extent_set_t const &request,
                      uint64_t object_size) override {
      std::map<hobject_t, read_request_t> to_read;
      // 单对象补读只需分片内容，保留对象大小用于裁剪尾部。
      to_read.emplace(
        oid,
        read_request_t(
          request, WantAttrs::No, WantOmapHeader::No, WantOmapKeys::No,
          "", 0, object_size
        )
      );

      // 将请求移交给独立的写前读路径，回调借用本流水线。
      objects_read_async_no_cache(
        std::move(to_read),
        [this](ec_extents_t &&results) {
          // 此处只把分片映射交给缓存推进等待队列，没有向 read_done 传递 result.err。
          for (auto &&[oid, result]: results) {
            extent_cache.read_done(oid, std::move(result.shard_extent_map));
          }
        });
    }

    // 缓存回调、在途表和提交队列可共同持有同一写操作。
    using OpRef = std::shared_ptr<Op>;

    // 分片回复用事务号找到对应的写操作和待提交计数。
    std::map<ceph_tid_t, OpRef> tid_to_op_map; /// Owns Op structure

    // 按发起顺序持有等待提交的写，后项不能越过未完成的队首。
    std::list<OpRef> waiting_commit;
    // 已按序收尾操作所携带的最大既有提交边界。
    eversion_t completed_to;
    // 已按序提交的最大写版本，经典后端新写携带的提交边界另由 PG 传入。
    eversion_t committed_to;
    // 先登记写操作和对象依赖，再统一启动缓存准备。
    void start_rmw(OpRef op);
    // 缓存依赖满足后编码、发出子写并向缓存交还结果。
    void cache_ready(Op &op);
    // 连续收尾缓存和提交计数均归零的队首操作。
    void try_finish_rmw();
    // 交付提交回调并推进版本，空闲时可能追加内部前滚写。
    void finish_rmw(OpRef const &op);

    // 第一阶段撤销缓存等待者和在途写引用。
    void on_change();
    // 第二阶段在读写引用释放后清理缓存并检查是否空闲。
    void on_change2();
    // 将回调排在当前缓存写之后，无等待项时可立即调用。
    void call_write_ordered(std::function<void(void)> &&cb);

    // 提供写模式配置与缓存运行环境。
    CephContext *cct;
    // 经监听器衔接 PG 的统计、提交和网络发送。
    ECListener *get_parent() const { return parent; }

    // 事务生成时从监听器取得当前映射。
    const OSDMapRef &get_osdmap() const {
      return get_parent()->pgb_get_osdmap();
    }

    // 给分片子写标注当前映射版本。
    epoch_t get_osdmap_epoch() const {
      return get_parent()->pgb_get_osdmap_epoch();
    }

    // 提供随子写传播的本地 PG 统计。
    const pg_info_t &get_info() const { return get_parent()->get_info(); }

    // 将回调封装为一次性完成上下文，直接调用后端的写前读接口。
    template <typename Func>
    void objects_read_async_no_cache(
        std::map<hobject_t, read_request_t> &&to_read,
        Func &&on_complete) {
      ec_backend.objects_read_and_reconstruct_for_rmw(
        std::move(to_read),
        make_gen_lambda_context<
          ECCommon::ec_extents_t&&, Func>(
          std::forward<Func>(on_complete)));
    }

    // 将本地目标的子写和请求引用一同转交给实际后端。
    void handle_sub_write(
        pg_shard_t from,
        OpRequestRef msg,
        ECSubWrite &op,
        const ZTracer::Trace &trace) const {
      // 使用本流水线的监听器处理本地提交及回复。
      ec_backend.handle_sub_write(from, std::move(msg), op, trace,
                                  *get_parent());
    }

    // end of iface

    // Set of shards that will need a dummy transaction for the final
    // roll forward
    // 记录仍需通过空写推进日志的实际分片号。
    std::set<shard_id_t> pending_roll_forward;

    // 供事务生成阶段对旧数据和新数据进行编码。
    ceph::ErasureCodeInterfaceRef ec_impl;
    // 共享条带布局，同一相对位置的事务可用于多个区域。
    const ECUtil::stripe_info_t &sinfo;
    // 查询写目标并向 PG 交付子写的监听器。
    ECListener *parent;
    // 借用具体后端的本地子写、写前读和 OMAP 日志能力。
    ECCommon &ec_backend;
    // 跟踪各对象的区间依赖、可复用数据和预计大小。
    ECExtentCache extent_cache;
    // 构造时读取的写模式，传入每个对象的写计划。
    uint64_t ec_pdw_write_mode;
    // 按序回调要求下一轮派发不能跳过空事务，派发后复位。
    bool next_write_all_shards = false;

    // Set by on_change, forces first write in each interval to be
    // a full write to avoid PWLC spanning intervals. Fixes
    // https://tracker.ceph.com/issues/73891
    // 区间切换后要求首次写完整覆盖，避免局部写跨越区间。
    bool first_write_in_interval = false;

    // 绑定 PG 和后端，并把自身注册为区间缓存的后端读监听器。
    RMWPipeline(CephContext *cct,
                ceph::ErasureCodeInterfaceRef ec_impl,
                const ECUtil::stripe_info_t &sinfo,
                ECListener *parent,
                ECCommon &ec_backend,
                ECExtentCache::LRU &ec_extent_cache_lru)
      : cct(cct),
        ec_impl(std::move(ec_impl)),
        sinfo(sinfo),
        parent(parent),
        ec_backend(ec_backend),
        // 区间缓存借用外部提供的最近使用队列和本 PG 布局。
        extent_cache(*this, ec_extent_cache_lru, sinfo, cct),
        ec_pdw_write_mode(cct->_conf.get_val<uint64_t>("ec_pdw_write_mode")) {}
  };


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
  // 复用读流水线恢复对象，分别协调主端重建和目标端写入。
  struct RecoveryBackend {
    // 提供恢复块大小及消息成本所需的配置。
    CephContext *cct;
    // 恢复事务写入临时对象和正式对象所用的本地集合。
    const coll_t &coll;
    // 持有按缺失目标解码所需的编码插件。
    ceph::ErasureCodeInterfaceRef ec_impl;
    // 借用布局换算对象进度和各分片的存储字节范围。
    const ECUtil::stripe_info_t &sinfo;
    // 与客户端共用选源和分片收发，恢复使用专门完成器。
    ReadPipeline &read_pipeline;
    // TODO: lay an interface down here
    // 通过 PG 监听器查询缺失、跟踪临时对象和报告恢复进度。
    ECListener *parent;

    // 返回本次恢复所在 PG 的监听器。
    ECListener *get_parent() const { return parent; }

    // 重新编码对象属性时需要当前映射中的特性集合。
    const OSDMapRef &get_osdmap() const {
      return get_parent()->pgb_get_osdmap();
    }

    // 为后端发送恢复回复提供映射版本。
    epoch_t get_osdmap_epoch() const {
      return get_parent()->pgb_get_osdmap_epoch();
    }

    // 取得恢复对象所属的 PG 信息。
    const pg_info_t &get_info() { return get_parent()->get_info(); }
    // 首批分段推送时登记临时对象，供中断清理。
    void add_temp_obj(const hobject_t &oid) { get_parent()->add_temp_obj(oid); }

    // 末批切换到正式对象名时撤销临时跟踪。
    void clear_temp_obj(const hobject_t &oid) {
      get_parent()->clear_temp_obj(oid);
    }

    // 绑定本地存储集合、共享布局和负责分片读取的流水线。
    RecoveryBackend(CephContext *cct,
                    const coll_t &coll,
                    ceph::ErasureCodeInterfaceRef ec_impl,
                    const ECUtil::stripe_info_t &sinfo,
                    ReadPipeline &read_pipeline,
                    ECListener *parent);

    // 单对象跨多轮读和推送保留的恢复状态。
    struct RecoveryOp {
      // 恢复表和各批推送共同使用的对象键。
      hobject_t hoid;
      // 此次尝试的目标版本，失败时随对象交回 PG。
      eversion_t v;
      // 需要接收推送的实际成员，每一位都要逐批确认。
      std::set<pg_shard_t> missing_on;
      // 缺失目标的实际分片编号，规划解码前按区域折叠。
      shard_id_set missing_on_shards;

      // 保存对象大小、版本、快照关系和累计恢复键数。
      ObjectRecoveryInfo recovery_info;
      // 数据游标按对象逻辑字节推进，OMAP 游标按末键推进。
      ObjectRecoveryProgress recovery_progress;

      // 空闲时规划读取，读就绪后推送，最后一批确认后进入终态。
      enum state_t { IDLE, READING, WRITING, COMPLETE } state;

      static const char *tostr(state_t state) {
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
      // 未就绪时无值，已就绪但无需数据时可持有空映射。
      std::optional<ECUtil::shard_extent_map_t> returned_data;
      // 首轮从可信上下文或读取回复取得的对象属性。
      std::map<std::string, ceph::buffer::list, std::less<>> xattrs;
      // 可选的 OMAP 头，只随首批送往能担任主分片的目标。
      std::optional<ceph::buffer::list> omap_header;
      // 本轮待分发的键值，续读位置单独保存在恢复进度中。
      std::optional<std::map<std::string, ceph::buffer::list>> omap_entries;
      
      // 持有解码和本地恢复通知所需的对象上下文。
      ObjectContextRef obc;
      // obc holds the object info of the version being recovered
      // 仅当上下文代表当前对象时才可用其大小限制读取。
      bool obc_current = false;
      // 尚未确认本批推送的实际目标，清空前不得发下一批。
      std::set<pg_shard_t> waiting_on_pushes;

      // Dispatch time per cross-zone shard push, recorded at send for latency tracking
      // 按跨区目的分片记录推送时刻，收到对应确认后计算延迟。
      std::map<pg_shard_t, utime_t> cross_zone_recovery_push_dispatch_time;

      void dump(ceph::Formatter *f) const;

      // 新建操作从空闲状态开始，登记到恢复表后才规划首读。
      RecoveryOp() : state(IDLE) {}

      void print(std::ostream &os) const {
        os << "RecoveryOp("
            << "hoid=" << hoid
            << " v=" << v
            << " missing_on=" << missing_on
            << " missing_on_shards=" << missing_on_shards
            << " recovery_info=" << recovery_info
            << " recovery_progress=" << recovery_progress
#ifndef WITH_CRIMSON
            << " obc refcount=" << obc.use_count()
#else
            << " obc refcount=" << obc->get_use_count()
#endif
            << " obc_current=" << obc_current
            << " state=" << ECCommon::RecoveryBackend::RecoveryOp::tostr(state)
            << " waiting_on_pushes=" << waiting_on_pushes
            << ")";
      }
    };

    // 按对象持有活动恢复状态，取消或全局完成时删除。
    std::map<hobject_t, RecoveryOp> recovery_ops;

    // 将配置的最大恢复字节数向上取整到完整条带，结果可能超过配置值。
    uint64_t get_recovery_chunk_size() const {
      return round_up_to(cct->_conf->osd_recovery_max_chunk,
                         sinfo.get_stripe_width());
    }

    // 允许具体恢复后端经公共接口释放。
    virtual ~RecoveryBackend() = default;
    // 接管恢复写事务及待发回复，由具体后端协调事务完成和发送。
    virtual void commit_txn_send_replies(
        ceph::os::Transaction &&txn,
        std::map<int, MOSDPGPushReply*> replies) = 0;
    // 让具体后端在需要时从首批原始属性恢复对象上下文。
    virtual void maybe_load_obc(
      const std::map<std::string, ceph::bufferlist, std::less<>> &raw_attrs,
      RecoveryOp &op) = 0;
    // 消费批量工作，将推送、事务回复和恢复读分开派发。
    void dispatch_recovery_messages(RecoveryMessages &m, int priority);

    // 用缺失记录和可选的头对象、当前对象上下文构造待启动操作。
    RecoveryBackend::RecoveryOp recover_object(
        const hobject_t &hoid,
        eversion_t v,
        ObjectContextRef head,
        ObjectContextRef obc);
    // 推进指定对象，产生的新工作追加到调用方的批次。
    void continue_recovery_op(
        RecoveryBackend::RecoveryOp &op,
        RecoveryMessages *m);
    // 首读发现真实字节数后修正补零和解码目标范围。
    void update_object_size_after_read(
        uint64_t size,
        read_result_t &res,
        read_request_t &req);
    // 消费成功读回的分片和元数据，并准备下一批推送。
    void handle_recovery_read_complete(
        const hobject_t &hoid,
        read_result_t &&res,
        read_request_t &req,
        RecoveryMessages *m);
    // 将推送转为本地恢复事务，修复标志参与统计。
    void handle_recovery_push(
        const PushOp &op,
        RecoveryMessages *m,
        bool is_repair);
    // 核销一名实际目标的推送确认，最后一份回复可触发下一轮。
    void handle_recovery_push_reply(
        const PushReplyOp &op,
        pg_shard_t from,
        RecoveryMessages *m);
    friend struct RecoveryMessages;
    // 读取失败时移除恢复操作并向 PG 报告出错来源。
    void _failed_push(const hobject_t &hoid, ECCommon::read_result_t &res);
  };

  // 尝试从缓存属性解码旧对象信息，属性缺失时返回空值。
  static std::optional<object_info_t> get_object_info_from_obc(
      ObjectContextRef &obc_map
    );

  // 综合对象依赖、可读写分片及缓存预计大小生成写计划。
  static ECTransaction::WritePlan get_write_plan(
    const ECUtil::stripe_info_t &sinfo,
    PGTransaction &t,
    ECCommon::ReadPipeline &read_pipeline,
    ECCommon::RMWPipeline &rmw_pipeline,
    DoutPrefixProvider *dpp);
};

// 汇集一次状态推进产生的工作，跨对象合并后再交给后端。
struct RecoveryMessages {
  // 每个对象在同一批次中最多有一个待发的恢复读。
  std::map<hobject_t, ECCommon::read_request_t> recovery_reads;

  // 复制本轮计划，使调用方的局部请求离开作用域后仍可派发。
  void recovery_read(const hobject_t &hoid,
                     const ECCommon::read_request_t &read_request) {
    // 重复登记会让同一对象的恢复进度失去唯一对应的回复。
    ceph_assert(!recovery_reads.count(hoid));
    recovery_reads.insert(std::make_pair(hoid, read_request));
  }

  // 以实际目标分片为键合并待推送的多个对象。
  std::map<pg_shard_t, std::vector<PushOp>> pushes;
  // 按主分片收集需要在本地事务完成后发送的确认。
  std::map<pg_shard_t, std::vector<PushReplyOp>> push_replies;
  // 汇总本批接收操作产生的本地写入和恢复状态变更。
  ceph::os::Transaction t;
};

template <>
struct fmt::formatter<ECCommon::read_request_t> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<ECCommon::read_result_t> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<ECCommon::ReadOp> : fmt::ostream_formatter {};

template <>
struct fmt::formatter<ECCommon::RMWPipeline::Op> : fmt::ostream_formatter {};


// 新映射生效时先收集受掉线来源影响的事务，再逐项过滤对象。
template <class F, class G>
void ECCommon::ReadPipeline::check_recovery_sources(
    const OSDMapRef &osdmap,
    F &&on_erase,
    G &&on_schedule_recovery
  ) {
  // 一笔读可能同时失去多个来源，用集合避免重复过滤。
  std::set<ceph_tid_t> tids_to_filter;
  // 遍历来源反向索引，保留仍在线来源的事务登记。
  for (std::map<pg_shard_t, std::set<ceph_tid_t>>::iterator
       i = shard_to_read_map.begin();
       i != shard_to_read_map.end();) {
    // 只依据新映射中该实际 OSD 的掉线状态触发清理。
    if (osdmap->is_down(i->first.osd)) {
      // 先取出全部受影响事务号，再移除失效的来源索引。
      tids_to_filter.insert(i->second.begin(), i->second.end());
      shard_to_read_map.erase(i++);
    } else {
      ++i;
    }
  }
  // 索引扫描结束后再执行可能改变读状态的回调。
  for (std::set<ceph_tid_t>::iterator i = tids_to_filter.begin();
       i != tids_to_filter.end();
       ++i) {
    // 来源索引中的事务号必须仍然能定位到活动读。
    std::map<ceph_tid_t, ReadOp>::iterator j = tid_to_read_map.find(*i);
    ceph_assert(j != tid_to_read_map.end());
    // 让每笔读自行判断哪些对象需取消、剩余部分能否收尾。
    filter_read_op(osdmap, j->second, on_erase, on_schedule_recovery);
  }
}

// 同批读可涉及多个对象，仅撤销依赖失效来源的对象。
template <class F, class G>
void ECCommon::ReadPipeline::filter_read_op(
    const OSDMapRef &osdmap,
    ReadOp &op,
    F &&on_erase,
    G &&on_schedule_recovery
  ) {
  std::set<hobject_t> to_cancel;
  // 从实际来源反查对象，多个失效来源关联同一对象时只取消一次。
  for (auto &&[pg_shard, hoid_set] : op.source_to_obj) {
    // 掉线来源不再有可等待的回复。
    if (osdmap->is_down(pg_shard.osd)) {
      to_cancel.insert(hoid_set.begin(), hoid_set.end());
      op.in_progress.erase(pg_shard);
    }
  }

  // 没有对象受影响时保留整笔读的其余状态。
  if (to_cancel.empty())
    return;

  // 取消以整个对象为单位，即使它的其他来源仍然在线。
  for (auto iter = op.source_to_obj.begin();
       iter != op.source_to_obj.end();) {
    auto &[pg_shard, hoid_set] = *iter;
    // 扫描本来源曾经参与的对象集合。
    for (auto &hoid : hoid_set) {
      // 取消的对象也从其他来源的关联集合中移除。
      if (to_cancel.contains(hoid)) {
        hoid_set.erase(hoid);
      }
    }
    // 若不再关联任何对象，删除该来源的反向记录。
    if (hoid_set.empty()) {
      op.source_to_obj.erase(iter++);
    } else {
      // 有剩余对象的来源应当仍然在线。
      ceph_assert(!osdmap->is_down(pg_shard.osd));
      ++iter;
    }
  }

  // 对去重后的每个对象分别撤销拉取和恢复记录。
  for (auto hoid : to_cancel) {
    // 通知 PG 停止当前拉取，后续重调度由上层决定。
    get_parent()->cancel_pull(hoid);

    ceph_assert(op.to_read.contains(hoid));
    // 请求和累计结果成对移除，确保完成时仍可按键序配对。
    op.to_read.erase(hoid);
    op.complete.erase(hoid);
    // 由调用方删除后端持有的对象恢复状态。
    on_erase(hoid);
  }

  // 没有在途回复能再触发完成时，需要主动安排延后收尾。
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
    // 经典后端只把事务号交给恢复工作队列，执行时再查表，避免在映射变更中推进恢复。
    on_schedule_recovery(op);
  }
}
