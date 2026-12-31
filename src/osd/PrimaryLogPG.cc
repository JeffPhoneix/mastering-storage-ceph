// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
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
#include <errno.h>

#include <charconv>
#include <sstream>
#include <utility>

#include <boost/intrusive_ptr.hpp>
#include <boost/tuple/tuple.hpp>

#include "PrimaryLogPG.h"

#include "cls/cas/cls_cas_ops.h"
#include "common/CDC.h"
#include "common/debug.h"
#include "common/EventTrace.h"
#include "common/ceph_crypto.h"
#include "common/config.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/scrub_types.h"
#include "include/compat.h"
#include "json_spirit/json_spirit_reader.h"
#include "json_spirit/json_spirit_value.h"
#include "messages/MCommandReply.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDPGTrim.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDScrubReserve.h"
#include "mon/MonClient.h"
#include "objclass/objclass.h"
#include "osd/ClassHandler.h"
#include "osdc/Objecter.h"
#include "osd/scrubber/PrimaryLogScrub.h"
#include "osd/scrubber/ScrubStore.h"
#include "osd/scrubber/pg_scrubber.h"
#include "ECInject.h"

#include "BloomHitSet.h"
#include "OSD.h"
#include "OpRequest.h"
#include "PG.h"
#include "Session.h"

// required includes order:
#include "json_spirit/json_spirit_value.h"
#include "json_spirit/json_spirit_reader.h"
#include "include/ceph_assert.h"  // json_spirit clobbers it
#include "include/rados/rados_types.hpp"

#ifdef WITH_LTTNG
#include "tracing/osd.h"
#else
#define tracepoint(...)
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#define DOUT_PREFIX_ARGS this, osd->whoami, get_osdmap()
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

#include "osd_tracer.h"

MEMPOOL_DEFINE_OBJECT_FACTORY(PrimaryLogPG, replicatedpg, osd);

using std::less;
using std::list;
using std::ostream;
using std::pair;
using std::make_pair;
using std::make_unique;
using std::map;
using std::ostringstream;
using std::set;
using std::string;
using std::string_view;
using std::stringstream;
using std::unique_ptr;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::Formatter;
using ceph::decode;
using ceph::encode;
using ceph::encode_destructively;

using namespace ceph::osd::scheduler;
using TOPNSPC::common::cmd_getval;
using TOPNSPC::common::cmd_getval_or;

template <typename T>
static ostream& _prefix(std::ostream *_dout, T *pg) {
  return pg->gen_prefix(*_dout);
}

/**
 * The CopyCallback class defines an interface for completions to the
 * copy_start code. Users of the copy infrastructure must implement
 * one and give an instance of the class to start_copy.
 *
 * The implementer is responsible for making sure that the CopyCallback
 * can associate itself with the correct copy operation.
 */
// 本文件的完成点传入 CopyOp 内嵌的 results，回调只能借用，不能单独删除。
class PrimaryLogPG::CopyCallback : public GenContext<CopyCallbackResults> {
protected:
  // 只允许具体复制用途派生实现，由发起者把实例交给复制引擎。
  CopyCallback() {}
  /**
   * results.get<0>() is the return code: 0 for success; -ECANCELED if
   * the operation was cancelled by the local OSD; -errno for other issues.
   * results.get<1>() is a pointer to a CopyResults object, which you are
   * responsible for deleting.
   */
  // complete 在 finish 返回后删除回调本身，复制结果仍由 CopyOp 持有。
  void finish(CopyCallbackResults results_) override = 0;

public:
  /// Provide the final size of the copied object to the CopyCallback
  ~CopyCallback() override {}
};

// 给线程池回调绑定派发时的 PG，在异步返回时过滤已经失效的工作。
template <typename T>
class PrimaryLogPG::BlessedGenContext : public GenContext<T> {
  // 强引用让回调等待期间仍能访问原 PG。
  PrimaryLogPGRef pg;
  // 尚未移交给 complete 的内层回调随包装对象销毁。
  unique_ptr<GenContext<T>> c;
  // PG 已删除或最近一次重置晚于此纪元时，派发的工作失效。
  epoch_t e;
public:
  // 接管调用方传入的回调，同时保留 PG 与此次派发的纪元。
  BlessedGenContext(PrimaryLogPG *pg, GenContext<T> *c, epoch_t e)
    : pg(pg), c(c), e(e) {}
  // 异步返回时把重置检查和内层操作放在同一段 PG 锁内。
  void finish(T t) override {
    std::scoped_lock locker{*pg};
    // 重置后只销毁旧回调，避免它改写新一轮状态。
    if (pg->pg_has_reset_since(e))
      c.reset();
    else
      // 先放弃所有权，让 complete 接管内层回调的生命周期。
      c.release()->complete(t);
  }
  // GenContext 的 complete 只调用 finish，不会自动选用这个同步方法。
  bool sync_finish(T t) {
    // we assume here all blessed/wrapped Contexts can complete synchronously.
    c.release()->complete(t);
    return true;
  }
};

// 保留线程池句柄的引用传递方式，并在包装时固定纪元。
GenContext<ThreadPool::TPHandle&> *PrimaryLogPG::bless_gencontext(
  GenContext<ThreadPool::TPHandle&> *c) {
  return new BlessedGenContext<ThreadPool::TPHandle&>(
    this, c, get_osdmap_epoch());
}

// 恢复任务由调度器持 PG 锁调用，包装层不能重复加锁。
template <typename T>
class PrimaryLogPG::UnlockedBlessedGenContext : public GenContext<T> {
  // 持有 PG 只延长其寿命，不能阻止期间发生重置。
  PrimaryLogPGRef pg;
  // 被取消时由智能指针回收尚未执行的工作。
  unique_ptr<GenContext<T>> c;
  // 用入队时的纪元识别过期任务。
  epoch_t e;
public:
  // 把工作对象所有权移入包装，调用方不再单独释放。
  UnlockedBlessedGenContext(PrimaryLogPG *pg, GenContext<T> *c, epoch_t e)
    : pg(pg), c(c), e(e) {}
  // pg_has_reset_since 要求调用方已持锁，PGRecoveryContext 在 complete 返回后才解锁。
  void finish(T t) override {
    if (pg->pg_has_reset_since(e))
      c.reset();
    else
      // 内层任务沿用当前 PG 锁和线程池句柄。
      c.release()->complete(t);
  }
  // 直接调用此方法会绕过纪元检查，恢复队列走的是上面的 finish。
  bool sync_finish(T t) {
    // we assume here all blessed/wrapped Contexts can complete synchronously.
    c.release()->complete(t);
    return true;
  }
};

// 迁移源端延后删除等工作用此包装，执行内层回调时包装本身不取 PG 锁。
GenContext<ThreadPool::TPHandle&> *PrimaryLogPG::bless_unlocked_gencontext(
  GenContext<ThreadPool::TPHandle&> *c) {
  return new UnlockedBlessedGenContext<ThreadPool::TPHandle&>(
    this, c, get_osdmap_epoch());
}

// 将普通整数结果回调绑定到当前 PG 的有效期。
class PrimaryLogPG::BlessedContext : public Context {
  // 保持 PG 存活到回调被执行或丢弃。
  PrimaryLogPGRef pg;
  // 异步路径若发现 PG 已失效，就在锁内销毁尚未执行的回调。
  unique_ptr<Context> c;
  // 比较的是派发后的重置记录，地图更新本身不会取消回调。
  epoch_t e;
public:
  // 保存原回调直到完成路径决定转交还是销毁。
  BlessedContext(PrimaryLogPG *pg, Context *c, epoch_t e)
    : pg(pg), c(c), e(e) {}
  // 异步完成先锁住 PG，防止重置插在判断和执行之间。
  void finish(int r) override {
    std::scoped_lock locker{*pg};
    // 旧阶段的结果不再通知内层消费者。
    if (pg->pg_has_reset_since(e))
      c.reset();
    else
      c.release()->complete(r);
  }
  // 同步入口直接转交结果码，包装层不取锁也不检查重置。
  bool sync_finish(int r) override {
    // we assume here all blessed/wrapped Contexts can complete synchronously.
    c.release()->complete(r);
    return true;
  }
};

// 在创建包装时保存地图纪元，供异步完成时复查。
Context *PrimaryLogPG::bless_context(Context *c) {
  return new BlessedContext(this, c, get_osdmap_epoch());
}

// 对象上下文析构时通过仍存活的 PG 撤销关联状态。
class PrimaryLogPG::C_PG_ObjectContext : public Context {
  // 让注册表所属 PG 存活到对象的析构通知结束。
  PrimaryLogPGRef pg;
  // 这里只借用正在析构的对象，不能再用强引用延长其寿命。
  ObjectContext *obc;
  public:
  C_PG_ObjectContext(PrimaryLogPG *p, ObjectContext *o) :
    pg(p), obc(o) {}
  void finish(int r) override {
    pg->object_context_destructor_callback(obc);
  }
};

// 一批后端读共享一个结束通知，分段结果由各自的回调保存。
struct OnReadComplete : public Context {
  // 借用发起本批读的 PG，供读完成时访问在途队列。
  PrimaryLogPG *pg;
  // 原请求仍在异步读队列中，完成通知借用其上下文。
  PrimaryLogPG::OpContext *opcontext;
  OnReadComplete(
    PrimaryLogPG *pg,
    PrimaryLogPG::OpContext *ctx) : pg(pg), opcontext(ctx) {}
  void finish(int r) override {
    // 批次结束只驱动续跑，子操作错误在读取结果时判断。
    opcontext->finish_read(pg);
  }
  ~OnReadComplete() override {}
};

// 主分片用应用通知收尾本地恢复，另有提交通知推进持久化进度。
class PrimaryLogPG::C_OSD_AppliedRecoveredObject : public Context {
  // 存储事务异步应用前保持所属 PG 有效。
  PrimaryLogPGRef pg;
  // 保留恢复对象直到应用回调，删除恢复允许没有对象上下文。
  ObjectContextRef obc;
  public:
  C_OSD_AppliedRecoveredObject(PrimaryLogPG *p, ObjectContextRef o) :
    pg(p), obc(o) {}
  // 同步应用沿用调用方的锁环境。
  bool sync_finish(int r) override {
    pg->_applied_recovered_object(obc);
    return true;
  }
  void finish(int r) override {
    // 异步入口先与 PG 状态变更互斥再更新恢复计数。
    std::scoped_lock locker{*pg};
    pg->_applied_recovered_object(obc);
  }
};

// 提交时只报告这笔恢复事务所覆盖的完成位置。
class PrimaryLogPG::C_OSD_CommittedPushedObject : public Context {
  // 即使推送发起者已经返回，提交仍需访问原 PG。
  PrimaryLogPGRef pg;
  // 用登记时的纪元排除重置后迟到的提交。
  epoch_t epoch;
  // 冻结事务当时的完整版本，不能拿回调时更靠后的值代替。
  eversion_t last_complete;
  public:
  C_OSD_CommittedPushedObject(
    PrimaryLogPG *p, epoch_t epoch, eversion_t lc) :
    pg(p), epoch(epoch), last_complete(lc) {
  }
  void finish(int r) override {
    pg->_committed_pushed_object(epoch, last_complete);
  }
};

// 副本应用恢复事务只需通知 PG，不携带主分片的对象引用。
class PrimaryLogPG::C_OSD_AppliedRecoveredObjectReplica : public Context {
  // 应用通知持有副本 PG，完成时据此唤醒清洗。
  PrimaryLogPGRef pg;
  public:
  explicit C_OSD_AppliedRecoveredObjectReplica(PrimaryLogPG *p) :
    pg(p) {}
  // 同步通知直接扣减在途恢复计数。
  bool sync_finish(int r) override {
    pg->_applied_recovered_object_replica();
    return true;
  }
  void finish(int r) override {
    // 异步通知须在 PG 锁内更新计数。
    std::scoped_lock locker{*pg};
    pg->_applied_recovered_object_replica();
  }
};

// OpContext
// 将本轮积累的各段读一次性交给后端。
void PrimaryLogPG::OpContext::start_async_reads(PrimaryLogPG *pg)
{
  // 计数单位是整批完成通知，即使读多个区间也只等一次。
  inflightreads = 1;
  list<pair<boost::tuple<uint64_t, uint64_t, unsigned>,
	    pair<bufferlist*, Context*> > > in;
  // 移走待发列表，让下一轮解释子操作时只看到新增的读。
  in.swap(pending_async_reads);
  // TODO: drop the converter
  list<pair<ec_align_t,
	    pair<bufferlist*, Context*> > > in_native;
  // 每段保留字节偏移、长度和标志，并配对原输出缓冲区与回调。
  for (auto [align_tuple, ctx_pair] : in) {
    in_native.emplace_back(
      ec_align_t{
        align_tuple.get<0>(), align_tuple.get<1>(), align_tuple.get<2>()
      },
      std::move(ctx_pair));
  }
  // 后端按当前对象大小和池的快速读策略调度，最后通知整个批次。
  pg->pgbackend->objects_read_async(
    obc->obs.oi.soid,
    obc->obs.oi.size,
    in_native,
    new OnReadComplete(pg, this), pg->get_pool().fast_read);
}
// 最后一批返回后由协程或普通执行路径接续原请求。
void PrimaryLogPG::OpContext::finish_read(PrimaryLogPG *pg)
{
  ceph_assert(inflightreads > 0);
  --inflightreads;
  if (async_reads_complete()) {
    ceph_assert(pg->in_progress_async_reads.size());
    // 队首必须就是当前上下文，不能替另一笔读移除在途记录。
    ceph_assert(pg->in_progress_async_reads.front().second == this);
    pg->in_progress_async_reads.pop_front();

    // 只有确实挂起等读的活动协程才接管这次续跑。
    if (this == pg->active_coro_ctx && pg->coro_awaits_reads &&
	pg->coro_resumer) {
      // the op's coroutine waits for these reads: it runs the op again,
      // where the op's sync reads can yield
      // 恢复后协程会自行调用 execute_ctx，此处必须立即返回。
      resume_coroutine(pg->coro_resumer);
      return;
    }
    // Restart the op context now that all reads have been
    // completed. Read failures will be handled by the op finisher
    // 普通路径重进事务准备，由子操作的完成器消费已有数据。
    pg->execute_ctx(this);
  }
}

// COPY_FROM 跨异步取数保留原操作，成功后再组装目标事务。
class CopyFromCallback : public PrimaryLogPG::CopyCallback {
public:
  // 返回前没有结果，完成器会在回调重入期间读取它。
  PrimaryLogPG::CopyResults *results = nullptr;
  // 保留目标请求上下文供成功续跑或失败释放。
  PrimaryLogPG::OpContext *ctx;
  // 引用原请求里的子操作，续跑时仍填写同一份结果。
  OSDOp &osd_op;
  // 截断序号决定复制结果采用哪一轮文件边界。
  uint32_t truncate_seq;
  // 截断位置按字节记录。
  uint64_t truncate_size;
  // 显式设置过边界时不再用源端返回值覆盖。
  bool have_truncate = false;
  // 标识迁移复制，供目标端恢复快照等元数据时区分。
  bool pool_migration = false;

  CopyFromCallback(PrimaryLogPG::OpContext *ctx, OSDOp &osd_op)
    : ctx(ctx), osd_op(osd_op) {
  }
  ~CopyFromCallback() override {}

  // 拆出结果后在本次回调内选择续跑、报错或重排。
  void finish(PrimaryLogPG::CopyCallbackResults results_) override {
    results = results_.get<1>();
    int r = results_.get<0>();

    // Only use truncate_{seq,size} from the original object if the client
    // did not sent us these parameters
    // 未指定截断信息才继承源对象的序号和大小。
    if (!have_truncate) {
      truncate_seq = results->truncate_seq;
      truncate_size = results->truncate_size;
    }

    // for finish_copyfrom
    // 先保留源端用户版本，重进执行时避免被目标旧版本覆盖。
    ctx->user_at_version = results->user_version;

    if (r >= 0) {
      // 重新准备目标事务，取数完成本身尚未提交目标写。
      ctx->pg->execute_ctx(ctx);
    } else {
      // 普通失败直接回复原请求，取消则由取消方决定是否重排。
      if (r != -ECANCELED) { // on cancel just toss it out; client resends
	if (ctx->op)
	  ctx->pg->osd->reply_op_error(ctx->op, r);
      } else if (results->should_requeue) {
	if (ctx->op)
	  // 重排保留请求引用，下一次执行重新建立上下文。
	  ctx->pg->requeue_op(ctx->op, PrimaryLogPG::OpWaitingList::IN_PROGRESS);
      }
      // 无论取消是否重排，本轮持有的锁和事务都在这里清理。
      ctx->pg->close_op_ctx(ctx);
    }
  }

  // 后续据此决定是否需要从临时对象收尾。
  bool is_temp_obj_used() {
    return results->started_temp_obj;
  }
  // 返回源对象总字节数，与本次传输的分块长度无关。
  uint64_t get_data_size() {
    return results->object_size;
  }
  // 同时固定截断代次和边界，防止混用两个来源的值。
  void set_truncate(uint32_t seq, uint64_t size) {
    truncate_seq = seq;
    truncate_size = size;
    have_truncate = true;
  }
};

// 子操作重入时通过完成器接上已经结束的复制。
struct CopyFromFinisher : public PrimaryLogPG::OpFinisher {
  // 借用正在调用完成通知的复制回调，只在同步重入期间使用。
  CopyFromCallback *copy_from_callback;

  explicit CopyFromFinisher(CopyFromCallback *copy_from_callback)
    : copy_from_callback(copy_from_callback) {
  }

  int execute() override {
    // instance will be destructed after this method completes
    // 把复制结果并入目标上下文，避免再次发起源端读取。
    copy_from_callback->ctx->pg->finish_copyfrom(copy_from_callback);
    return 0;
  }
};

// ======================
// PGBackend::Listener

// 在恢复事务中修复本地快照映射，并分开登记应用与提交通知。
void PrimaryLogPG::on_local_recover(
  const hobject_t &hoid,
  const ObjectRecoveryInfo &_recovery_info,
  ObjectContextRef obc,
  bool is_delete,
  ObjectStore::Transaction *t
  )
{
  dout(10) << __func__ << ": " << hoid << dendl;

  ObjectRecoveryInfo recovery_info(_recovery_info);
  // 先撤销旧映射，只有恢复后仍存在的克隆才重新登记。
  clear_object_snap_mapping(t, hoid);
  if (!is_delete && recovery_info.soid.is_snap()) {
    OSDriver::OSTransaction _t(osdriver.get_transaction(t));
    set<snapid_t> snaps;
    dout(20) << " snapset " << recovery_info.ss << dendl;
    // 以克隆编号查找它实际覆盖的快照集合。
    auto p = recovery_info.ss.clone_snaps.find(hoid.snap);
    if (p != recovery_info.ss.clone_snaps.end()) {
      snaps.insert(p->second.begin(), p->second.end());
      dout(20) << " snaps " << snaps << dendl;
      snap_mapper.add_oid(
	recovery_info.soid,
	snaps,
	&_t);
    } else {
      derr << __func__ << " " << hoid << " had no clone_snaps" << dendl;
    }
  }
  // 所取版本低于缺失记录要求时，检查是否为显式回退到旧数据。
  if (!is_delete && recovery_state.get_pg_log().get_missing().is_missing(recovery_info.soid) &&
      recovery_state.get_pg_log().get_missing().get_items().find(recovery_info.soid)->second.need > recovery_info.version) {
    ceph_assert(is_primary());
    const pg_log_entry_t *latest = recovery_state.get_pg_log().get_log().objects.find(recovery_info.soid)->second;
    if (latest->op == pg_log_entry_t::LOST_REVERT &&
	latest->reverting_to == recovery_info.version) {
      dout(10) << " got old revert version " << recovery_info.version
	       << " for " << *latest << dendl;
      // 回退沿用旧数据，但对象版本要推进到回退日志所在位置。
      recovery_info.version = latest->version;
      // update the attr to the revert event version
      recovery_info.oi.prior_version = recovery_info.oi.version;
      recovery_info.oi.version = latest->version;
      bufferlist bl;
      encode(recovery_info.oi, bl,
	       get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
      ceph_assert(!pool.info.is_erasure());
      // 在同一事务改写对象信息，并同步已有的属性缓存。
      t->setattr(coll, ghobject_t(recovery_info.soid), OI_ATTR, bl);
      if (obc)
	obc->attr_cache[OI_ATTR] = bl;
    }
  }

  // keep track of active pushes for scrub
  // 在途推送由应用回调扣减，不能在收到数据时就结清。
  ++active_pushes;

  // 用调整后的版本更新缺失状态，删除恢复也须登记。
  recovery_state.recover_got(
    recovery_info.soid,
    recovery_info.version,
    is_delete,
    *t);

  if (is_primary()) {
    if (!is_delete) {
      obc->obs.exists = true;

      // 保留恢复读锁，让后续向其他分片推送时对象内容稳定。
      bool got = obc->get_recovery_read();
      ceph_assert(got);

      ceph_assert(recovering.count(obc->obs.oi.soid));
      recovering[obc->obs.oi.soid] = obc;
      obc->obs.oi = recovery_info.oi;  // may have been updated above
    }

    // 本地应用后由主分片回调处理恢复对象。
    t->register_on_applied(new C_OSD_AppliedRecoveredObject(this, obc));

    publish_stats_to_osd();
    release_backoffs(hoid);
    // 重新判断可读性，已可读的请求可以先于全局恢复重排。
    if (!is_unreadable_object(hoid)) {
      auto unreadable_object_entry = waiting_for_unreadable_object.find(hoid);
      if (unreadable_object_entry != waiting_for_unreadable_object.end()) {
	dout(20) << " kicking unreadable waiters on " << hoid << dendl;
	requeue_ops(unreadable_object_entry->second,
		    OpWaitingList::UNREADABLE_OBJECT);
	finish_unreadable_object(unreadable_object_entry->first);
	waiting_for_unreadable_object.erase(unreadable_object_entry);
      }
    }
  } else {
    // 副本只登记本地应用计数的收尾。
    t->register_on_applied(
      new C_OSD_AppliedRecoveredObjectReplica(this));

  }

  // 持久化进度必须等待独立的提交回调。
  t->register_on_commit(
    new C_OSD_CommittedPushedObject(
      this,
      get_osdmap_epoch(),
      info.last_complete));
}

// 全局恢复完成才释放恢复读锁并唤醒等待冗余恢复的请求。
void PrimaryLogPG::on_global_recover(
  const hobject_t &soid,
  const object_stat_sum_t &stat_diff,
  bool is_delete)
{
  recovery_state.object_recovered(soid, stat_diff);
  publish_stats_to_osd();
  dout(10) << "pushed " << soid << " to all replicas" << dendl;
  auto i = recovering.find(soid);
  ceph_assert(i != recovering.end());

  // 只对确实持有恢复读标记的上下文执行解锁。
  if (i->second && i->second->rwstate.recovery_read_marker) {
    // recover missing won't have had an obc, but it gets filled in
    // during on_local_recover
    ceph_assert(i->second);
    list<OpRequestRef> requeue_list;
    // 取出被恢复读挡住的请求，再交回对象锁等待路径重试。
    i->second->drop_recovery_read(&requeue_list);
    requeue_ops(requeue_list, OpWaitingList::OBJECT_LOCK);
  }

  backfills_in_flight.erase(soid);
  // 完成的是迁移对象时，还要放行依赖这个头对象的快照。
  if (pool_migrations_in_flight.erase(soid)) {
    // Kick blocked writes for this object and for anything else that is no
    // longer being migrated, including objects below the new watermark that
    // were never migrated because they did not exist.
    kick_pool_migration_blocked_writes();

    for (auto it = waiting_for_degraded_object.begin();
         it != waiting_for_degraded_object.end(); ) {
      if (it->first.is_snap() && it->first.get_head() == soid) {
        dout(20) << " kicking snap migration waiters on " << it->first << dendl;
        requeue_ops(it->second, OpWaitingList::DEGRADED_OBJECT);
        it = waiting_for_degraded_object.erase(it);
      } else {
        ++it;
      }
    }

    // Check if quiescing and all migrations have drained
    // 最后一笔在途迁移结束才能完成暂停。
    if (pool_migration_quiesce_reason != PoolMigrationQuiesceReason::NONE &&
        pool_migrations_in_flight.empty()) {
      dout(10) << __func__ << " quiescing complete via finish_recovery_op" << dendl;
      handle_pool_migration_quiesce_complete();
    }
  }

  // 先撤销恢复占位，再释放退避并逐类重排请求。
  recovering.erase(i);
  finish_recovery_op(soid);
  release_backoffs(soid);
  auto degraded_object_entry = waiting_for_degraded_object.find(soid);
  if (degraded_object_entry != waiting_for_degraded_object.end()) {
    dout(20) << " kicking degraded waiters on " << soid << dendl;
    requeue_ops(degraded_object_entry->second,
                OpWaitingList::DEGRADED_OBJECT);
    waiting_for_degraded_object.erase(degraded_object_entry);
  }
  auto unreadable_object_entry = waiting_for_unreadable_object.find(soid);
  if (unreadable_object_entry != waiting_for_unreadable_object.end()) {
    dout(20) << " kicking unreadable waiters on " << soid << dendl;
    requeue_ops(unreadable_object_entry->second,
                OpWaitingList::UNREADABLE_OBJECT);
    waiting_for_unreadable_object.erase(unreadable_object_entry);
  }
  // 清理以快照为阻塞原因的头对象关联。
  finish_degraded_object(soid);
  finish_unreadable_object(soid);
}

// 按 PG 恢复优先级和本批开销把工作交给 OSD 排队。
void PrimaryLogPG::schedule_recovery_work(
  GenContext<ThreadPool::TPHandle&> *c,
  uint64_t cost)
{
  osd->queue_recovery_context(
    this, c, cost,
    recovery_state.get_recovery_op_priority());
}

// PG 共用所属 OSD 的定时器。
common::intrusive_timer &PrimaryLogPG::get_pg_timer()
{
  return osd->pg_timer;
}

// 按日志涉及的对象族清缓存，避免克隆继续引用失效的共享快照集。
void PrimaryLogPG::clear_repop_obc(
  const vector<pg_log_entry_t> &logv,
  ObjectStore::Transaction &t)
{
  for (auto &&e: logv) {
    /* Have to blast all clones, they share a snapset */
    object_contexts.clear_range(
      e.soid.get_object_boundary(), e.soid.get_head());
    ceph_assert(
      snapset_contexts.find(e.soid.get_head()) ==
      snapset_contexts.end());
  }
}

// 依据目标分片的回填进度和异步缺失情况决定是否发送对象操作。
bool PrimaryLogPG::should_send_op(
  pg_shard_t peer,
  const hobject_t &hoid) {
  if (peer == get_primary())
    return true;
  // 同池对象若越过两条回填边界，就留给后续回填传输。
  bool should_send =
      hoid.pool != (int64_t)info.pgid.pool() ||
      hoid <= last_backfill_started ||
      hoid <= recovery_state.get_peer_info(peer).last_backfill;
  if (!should_send) {
    ceph_assert(is_backfill_target(peer));
    dout(10) << __func__ << " issue_repop shipping empty opt to osd." << peer
             << ", object " << hoid
             << " beyond std::max(last_backfill_started "
             << ", peer_info[peer].last_backfill "
             << recovery_state.get_peer_info(peer).last_backfill
	     << ")" << dendl;
    return should_send;
  }
  // 异步恢复目标缺少基础对象时跳过本次增量。
  if (is_async_recovery_target(peer) &&
      recovery_state.get_peer_missing(peer).is_missing(hoid)) {
    should_send = false;
    dout(10) << __func__ << " issue_repop shipping empty opt to osd." << peer
             << ", object " << hoid
             << " which is pending recovery in async_recovery_targets" << dendl;
  }
  return should_send;
}


// 由 OSD 按对端和起始纪元取得集群连接。
ConnectionRef PrimaryLogPG::get_con_osd_cluster(
  int peer, epoch_t from_epoch)
{
  return osd->get_con_osd_cluster(peer, from_epoch);
}

// 向后端提供所属 OSD 共用的性能计数器。
PerfCounters *PrimaryLogPG::get_logger()
{
  return osd->logger;
}


// ====================
// missing objects

// 此处仅查询本地缺失表，不能据此断言其他分片完整。
bool PrimaryLogPG::is_missing_object(const hobject_t& soid) const
{
  return recovery_state.get_pg_log().get_missing().get_items().count(soid);
}

// 请求被缺失对象挡住时尝试提前发起高优先级恢复。
void PrimaryLogPG::maybe_kick_recovery(
  const hobject_t &soid)
{
  eversion_t v;
  bool work_started = false;
  // 先从缺失位置表确定是否需要恢复及目标版本。
  if (!recovery_state.get_missing_loc().needs_recovery(soid, &v))
    return;

  // 已在恢复或尚无可用来源时都不再发起一批传输。
  map<hobject_t, ObjectContextRef>::const_iterator p = recovering.find(soid);
  if (p != recovering.end()) {
    dout(7) << "object " << soid << " v " << v << ", already recovering." << dendl;
  } else if (recovery_state.get_missing_loc().is_unfound(soid)) {
    dout(7) << "object " << soid << " v " << v << ", is unfound." << dendl;
  } else {
    dout(7) << "object " << soid << " v " << v << ", recovering." << dendl;
    PGBackend::RecoveryHandle *h = pgbackend->open_recovery_op();
    // 本地缺失先拉取，否则按权威状态向副本传播删除或数据。
    if (is_missing_object(soid)) {
      recover_missing(soid, v, CEPH_MSG_PRIO_HIGH, h);
    } else if (recovery_state.get_missing_loc().is_deleted(soid)) {
      prep_object_replica_deletes(soid, v, h, &work_started);
    } else {
      prep_object_replica_pushes(soid, v, h, &work_started);
    }
    // 将本批准备好的恢复动作一起交给后端。
    pgbackend->run_recovery_op(h, CEPH_MSG_PRIO_HIGH);
  }
}

// 按实际不可读的对象排队，恢复后重新走请求检查。
void PrimaryLogPG::wait_for_unreadable_object(
  const hobject_t& soid, OpRequestRef op)
{
  ceph_assert(is_unreadable_object(soid));
  maybe_kick_recovery(soid);
  waiting_for_unreadable_object[soid].push_back(op);
  op->mark_delayed("waiting for missing object");
  osd->logger->inc(l_osd_op_delayed_unreadable);
}

// 判定有序写是否须等待缺失、回填或池迁移。
bool PrimaryLogPG::is_degraded_or_backfilling_object(const hobject_t& soid)
{
  /* The conditions below may clear (on_local_recover, before we queue
   * the transaction) before we actually requeue the degraded waiters
   * in on_global_recover after the transaction completes.
   */
  // 已排队的写尚未放行时，新写不能凭本地刚恢复就抢先执行。
  if (waiting_for_degraded_object.count(soid))
    return true;
  if (recovery_state.get_pg_log().get_missing().get_items().count(soid))
    return true;
  ceph_assert(!get_acting_recovery_backfill().empty());
  // Special case - at the start of a new interval, writes to the migration
  // watermark object are blocked until it can be migrated, so the target pool
  // cleans up any interrupted migrations from prior intervals before a delete
  // in the source pool could progress the watermark.
  // 新迁移区间的水位对象和正在迁移的对象都需要保护。
  if (pool_migration_watermark == soid && new_pool_migration_interval)
    return true;
  // Object is in the range currently being migrated.
  if (is_pool_migration_in_progress(soid))
    return true;
  // Object is a snap of a head object in the process of being migrated.
  // 克隆还依赖其头对象的迁移进度。
  if (soid.is_snap() && pool_migrations_in_flight.count(soid.get_head()))
    return true;

  // 逐个核对非主分片的缺失表和回填区间。
  for (set<pg_shard_t>::iterator i = get_acting_recovery_backfill().begin();
       i != get_acting_recovery_backfill().end();
       ++i) {
    if (*i == get_primary()) continue;
    pg_shard_t peer = *i;
    auto peer_missing_entry = recovery_state.get_peer_missing().find(peer);
    // If an object is missing on an async_recovery_target, return false.
    // This will not block the op and the object is async recovered later.
    if (peer_missing_entry != recovery_state.get_peer_missing().end() &&
	peer_missing_entry->second.get_items().count(soid)) {
      // 异步恢复目标的缺失在这里不阻塞普通写。
      if (is_async_recovery_target(peer))
	continue;
      else
	return true;
    }
    // Object is degraded if after last_backfill AND
    // we are backfilling it
    // 同时落入已启动范围且仍在途的回填对象才命中此分支。
    if (is_backfill_target(peer) &&
        recovery_state.get_peer_info(peer).last_backfill <= soid &&
	last_backfill_started >= soid &&
	backfills_in_flight.count(soid))
      return true;
  }
  return false;
}

// 需要更严格检查的调用者另查异步恢复目标。
bool PrimaryLogPG::is_degraded_on_async_recovery_target(const hobject_t& soid)
{
  for (auto &i: get_async_recovery_targets()) {
    auto peer_missing_entry = recovery_state.get_peer_missing().find(i);
    if (peer_missing_entry != recovery_state.get_peer_missing().end() &&
        peer_missing_entry->second.get_items().count(soid)) {
      dout(30) << __func__ << " " << soid << dendl;
      return true;
    }
  }
  return false;
}

// 退化等待以对象为键，迁移阻塞还要登记到专用唤醒集合。
void PrimaryLogPG::wait_for_degraded_object(const hobject_t& soid, OpRequestRef op)
{
  ceph_assert(is_degraded_or_backfilling_object(soid) || is_degraded_on_async_recovery_target(soid));

  if (is_pool_migration_in_progress(soid)) {
    pool_migration_blocked_writes.insert(soid);
  }

  // 尝试推动恢复后保留请求，等待全局恢复或迁移放行。
  maybe_kick_recovery(soid);
  waiting_for_degraded_object[soid].push_back(op);
  op->mark_delayed("waiting for degraded object");
  osd->logger->inc(l_osd_op_delayed_degraded);
}

// 以头对象记录缓存已满的阻塞，让同一对象的后续写跟随等待。
void PrimaryLogPG::block_write_on_full_cache(
  const hobject_t& _oid, OpRequestRef op)
{
  const hobject_t oid = _oid.get_head();
  dout(20) << __func__ << ": blocking object " << oid
	   << " on full cache" << dendl;
  objects_blocked_on_cache_full.insert(oid);
  waiting_for_cache_not_full.push_back(op);
  op->mark_delayed("waiting for cache not full");
}

// 需要完整副本才能修复时先等待 PG 恢复干净。
void PrimaryLogPG::block_for_clean(
  const hobject_t& oid, OpRequestRef op)
{
  dout(20) << __func__ << ": blocking object " << oid
	   << " on primary repair" << dendl;
  waiting_for_clean_to_primary_repair.push_back(op);
  op->mark_delayed("waiting for clean to repair");
}

// 回滚依赖克隆提升时连同头对象一起阻塞。
void PrimaryLogPG::block_write_on_snap_rollback(
  const hobject_t& oid, ObjectContextRef obc, OpRequestRef op)
{
  dout(20) << __func__ << ": blocking object " << oid.get_head()
	   << " on snap promotion " << obc->obs.oi.soid << dendl;
  // otherwise, we'd have blocked in do_op
  ceph_assert(oid.is_head());
  ceph_assert(objects_blocked_on_snap_promotion.count(oid) == 0);
  /*
   * We block the head object here.
   *
   * Let's assume that there is racing read When the head object is being rollbacked.
   * Since the two different ops can trigger promote_object() with the same source,
   * infinite loop happens by canceling ops each other.
   * To avoid this, we block the head object during rollback.
   * So, the racing read will be blocked until the rollback is completed.
   * see also: https://tracker.ceph.com/issues/49726
   */
  ObjectContextRef head_obc = get_object_context(oid, false);
  // 头对象阻止新写，原请求则等待实际提升的克隆。
  head_obc->start_block();
  objects_blocked_on_snap_promotion[oid] = obc;
  wait_for_blocked_object(obc->obs.oi.soid, op);
}

// 记录阻塞头对象的克隆编号，使后来写进入同一退化队列。
void PrimaryLogPG::block_write_on_degraded_snap(
  const hobject_t& snap, OpRequestRef op)
{
  dout(20) << __func__ << ": blocking object " << snap.get_head()
	   << " on degraded snap " << snap << dendl;
  // otherwise, we'd have blocked in do_op
  ceph_assert(objects_blocked_on_degraded_snap.count(snap.get_head()) == 0);
  objects_blocked_on_degraded_snap[snap.get_head()] = snap.snap;
  wait_for_degraded_object(snap, op);
}

// 将头对象关联到已经有不可读等待者的快照。
void PrimaryLogPG::block_write_on_unreadable_snap(
  const hobject_t& snap, OpRequestRef op)
{
  dout(20) << __func__ << ": blocking object " << snap.get_head()
	   << " on unreadable snap " << snap << dendl;
  // otherwise, we'd have blocked in do_op
  ceph_assert(objects_blocked_on_unreadable_snap.count(snap.get_head()) == 0);
  objects_blocked_on_unreadable_snap[snap.get_head()] = snap.snap;
  // the op must be queued before calling block_write_on_unreadable_snap
  ceph_assert(waiting_for_unreadable_object.count(snap) == 1);
}

// 即使访问的是克隆，也要检查头对象是否正被独占操作阻塞。
bool PrimaryLogPG::maybe_await_blocked_head(
  const hobject_t &hoid,
  OpRequestRef op)
{
  ObjectContextRef obc;
  // 只查现有上下文，检查阻塞无需从存储加载对象。
  obc = object_contexts.lookup(hoid.get_head());
  if (obc) {
    if (obc->is_blocked()) {
      wait_for_blocked_object(obc->obs.oi.soid, op);
      return true;
    } else {
      return false;
    }
  }
  return false;
}

// 把请求交给解除对象阻塞时的重排路径。
void PrimaryLogPG::wait_for_blocked_object(const hobject_t& soid, OpRequestRef op)
{
  dout(10) << __func__ << " " << soid << " " << *op->get_req() << dendl;
  waiting_for_blocked_object[soid].push_back(op);
  op->mark_delayed("waiting for blocked object");
}

// 日志积压且 PG 尚在恢复时，优先尝试补齐最早缺失的对象。
void PrimaryLogPG::maybe_force_recovery()
{
  // no force if not in degraded/recovery/backfill states
  if (!is_degraded() &&
      !state_test(PG_STATE_RECOVERING |
                  PG_STATE_RECOVERY_WAIT |
		  PG_STATE_BACKFILLING |
		  PG_STATE_BACKFILL_WAIT |
		  PG_STATE_BACKFILL_TOOFULL))
    return;

  // 日志条数尚未达到配置上限乘以强制恢复系数时不干预。
  if (recovery_state.get_pg_log().get_log().approx_size() <
      cct->_conf->osd_max_pg_log_entries *
        cct->_conf->osd_force_recovery_pg_log_entries_factor)
    return;

  // find the oldest missing object
  eversion_t min_version = recovery_state.get_pg_log().get_log().head;
  hobject_t soid;
  // 先取本地按版本排序的首项作为候选。
  if (!recovery_state.get_pg_log().get_missing().get_rmissing().empty()) {
    min_version = recovery_state.get_pg_log().get_missing().get_rmissing().begin()->first;
    soid = recovery_state.get_pg_log().get_missing().get_rmissing().begin()->second;
  }
  ceph_assert(!get_acting_recovery_backfill().empty());
  // 比较各非主分片的最早缺失版本，只保留更早的对象。
  for (set<pg_shard_t>::iterator it = get_acting_recovery_backfill().begin();
       it != get_acting_recovery_backfill().end();
       ++it) {
    if (*it == get_primary()) continue;
    pg_shard_t peer = *it;
    auto it_missing = recovery_state.get_peer_missing().find(peer);
    if (it_missing != recovery_state.get_peer_missing().end() &&
	!it_missing->second.get_rmissing().empty()) {
      const auto& min_obj = recovery_state.get_peer_missing(peer).get_rmissing().begin();
      dout(20) << __func__ << " peer " << peer << " min_version " << min_obj->first
               << " oid " << min_obj->second << dendl;
      if (min_version > min_obj->first) {
        min_version = min_obj->first;
        soid = min_obj->second;
      }
    }
  }

  // recover it
  // 没找到具体对象就不启动额外恢复。
  if (soid != hobject_t())
    maybe_kick_recovery(soid);
}

// 用单调时钟检查 PG 的读租约是否仍然有效。
bool PrimaryLogPG::check_laggy(OpRequestRef& op)
{
  ceph_assert(HAVE_FEATURE(recovery_state.get_min_upacting_features(),
		      SERVER_OCTOPUS));
  // 等待旧区间失效时即使当前租约有效也要排队。
  if (state_test(PG_STATE_WAIT)) {
    dout(10) << __func__ << " PG is WAIT state" << dendl;
  } else if (!state_test(PG_STATE_LAGGY)) {
    auto mnow = osd->get_mnow();
    auto ru = recovery_state.get_readable_until();
    // 当前时间未超过可读期限才直接放行。
    if (mnow <= ru) {
      // not laggy
      return true;
    }
    dout(10) << __func__
	     << " mnow " << mnow
	     << " > readable_until " << ru << dendl;

    // 副本发现过期让请求方重试，主分片则标记迟滞。
    if (!is_primary()) {
      osd->reply_op_error(op, -EAGAIN);
      return false;
    }

    // go to laggy state
    state_set(PG_STATE_LAGGY);
    const auto& acting_osds = recovery_state.get_acting();
    auto msg = fmt::format("PG {} marked LAGGY; acting [{}]",
                           get_pgid(), fmt::join(acting_osds, ","));
    dout(0) << __func__ << " " << msg << dendl;
    osd->clog->warn() << msg;

    publish_stats_to_osd();
  }
  dout(10) << __func__ << " not readable" << dendl;
  // 保留请求直到旧租约和当前可读性两项检查都通过。
  waiting_for_readable.push_back(op);
  op->mark_delayed("waiting for readable");
  return false;
}

// 再次被可读性挡住的请求放回队首以保留先后关系。
bool PrimaryLogPG::check_laggy_requeue(OpRequestRef& op)
{
  ceph_assert(HAVE_FEATURE(recovery_state.get_min_upacting_features(),
		      SERVER_OCTOPUS));
  if (!state_test(PG_STATE_WAIT) && !state_test(PG_STATE_LAGGY)) {
    return true; // not laggy
  }
  dout(10) << __func__ << " not readable" << dendl;
  waiting_for_readable.push_front(op);
  op->mark_delayed("waiting for readable");
  return false;
}

// 独立复核旧区间的最晚可读时间和本区间的租约。
void PrimaryLogPG::recheck_readable()
{
  if (!is_wait() && !is_laggy()) {
    dout(20) << __func__ << " wasn't wait or laggy" << dendl;
    return;
  }
  auto mnow = osd->get_mnow();
  bool pub = false;
  if (is_wait()) {
    auto prior_readable_until_ub = recovery_state.get_prior_readable_until_ub();
    // 旧区间仍可能提供读取时不能清除等待标记。
    if (mnow < prior_readable_until_ub) {
      dout(10) << __func__ << " still wait (mnow " << mnow
	       << " < prior_readable_until_ub " << prior_readable_until_ub
	       << ")" << dendl;
    } else {
      dout(10) << __func__ << " no longer wait (mnow " << mnow
	       << " >= prior_readable_until_ub " << prior_readable_until_ub
	       << ")" << dendl;
      state_clear(PG_STATE_WAIT);
      recovery_state.clear_prior_readable_until_ub();
      pub = true;
    }
  }
  if (is_laggy()) {
    auto ru = recovery_state.get_readable_until();
    // 零值或已经到期的期限都不足以解除迟滞。
    if (ru == ceph::signedspan::zero()) {
      dout(10) << __func__ << " still laggy (mnow " << mnow
	       << ", readable_until zero)" << dendl;
    } else if (mnow >= ru) {
      dout(10) << __func__ << " still laggy (mnow " << mnow
	       << " >= readable_until " << ru << ")" << dendl;
    } else {
      dout(10) << __func__ << " no longer laggy (mnow " << mnow
	       << " < readable_until " << ru << ")" << dendl;
      state_clear(PG_STATE_LAGGY);
      pub = true;
    }
  }
  if (pub) {
    publish_stats_to_osd();
  }
  // 两种阻塞都解除后才重新投递请求。
  if (!is_laggy() && !is_wait()) {
    requeue_ops(waiting_for_readable, OpWaitingList::READABLE);
  }
}

// 对列举候选对象按过滤器要求加载属性并判断是否保留。
bool PrimaryLogPG::pgls_filter(const PGLSFilter& filter, const hobject_t& sobj)
{
  bufferlist bl;

  // If filter has expressed an interest in an xattr, load it.
  if (!filter.get_xattr().empty()) {
    int ret = pgbackend->objects_get_attr(
      sobj,
      filter.get_xattr(),
      &bl);
    dout(0) << "getattr (sobj=" << sobj << ", attr=" << filter.get_xattr() << ") returned " << ret << dendl;
    if (ret < 0) {
      // 只有允许空属性的过滤器才能接受缺少属性的对象。
      if (ret != -ENODATA || filter.reject_empty_xattr()) {
        return false;
      }
    }
  }

  return filter.filter(sobj, bl);
}

// 解析内建或对象类过滤器，返回状态和实例所有权。
std::pair<int, std::unique_ptr<const PGLSFilter>>
PrimaryLogPG::get_pgls_filter(bufferlist::const_iterator& iter)
{
  string type;
  // storing non-const PGLSFilter for the sake of ::init()
  std::unique_ptr<PGLSFilter> filter;

  try {
    decode(type, iter);
  }
  catch (ceph::buffer::error& e) {
    return { -EINVAL, nullptr };
  }

  if (type.compare("plain") == 0) {
    filter = std::make_unique<PGLSPlainFilter>();
  } else {
    std::size_t dot = type.find('.');
    // 外部过滤器名称必须同时提供类名和方法名。
    if (dot == std::string::npos || dot == 0 || dot == type.size() - 1) {
      return { -EINVAL, nullptr };
    }

    const std::string class_name = type.substr(0, dot);
    const std::string filter_name = type.substr(dot + 1);
    ClassHandler::ClassData *cls = NULL;
    // 加载对象类后查找过滤器，权限错误保留给调用者。
    int r = ClassHandler::get_instance().open_class(class_name, &cls);
    if (r != 0) {
      derr << "Error opening class '" << class_name << "': "
           << cpp_strerror(r) << dendl;
      if (r != -EPERM) // propagate permission error
        r = -EINVAL;
      return { r, nullptr };
    } else {
      ceph_assert(cls);
    }

    ClassHandler::ClassFilter *class_filter = cls->get_filter(filter_name);
    if (class_filter == NULL) {
      derr << "Error finding filter '" << filter_name << "' in class "
           << class_name << dendl;
      return { -EINVAL, nullptr };
    }
    filter.reset(class_filter->fn());
    if (!filter) {
      // Object classes are obliged to return us something, but let's
      // give an error rather than asserting out.
      derr << "Buggy class " << class_name << " failed to construct "
              "filter " << filter_name << dendl;
      return { -EINVAL, nullptr };
    }
  }

  ceph_assert(filter);
  // 让过滤器消费剩余参数，初始化失败不进入对象遍历。
  int r = filter->init(iter);
  if (r < 0) {
    derr << "Error initializing filter " << type << ": "
         << cpp_strerror(r) << dendl;
    return { -EINVAL, nullptr };
  } else {
    // Successfully constructed and initialized, return it.
    return std::make_pair(0, std::move(filter));
  }
}


// ==========================================================

void PrimaryLogPG::do_command(
  string_view orig_prefix,
  const cmdmap_t& cmdmap,
  const bufferlist& idata,
  asok_finisher on_finish)
{
  string format;
  cmd_getval(cmdmap, "format", format);
  auto f(Formatter::create_unique(format, "json-pretty", "json-pretty"));
  int ret = 0;
  stringstream ss;   // stderr error message stream
  bufferlist outbl;  // if empty at end, we'll dump formatter as output

  // get final prefix:
  // - ceph pg <pgid> foo -> prefix=pg, cmd=foo
  // - ceph tell <pgid> foo -> prefix=foo
  string prefix(orig_prefix);
  string command;
  cmd_getval(cmdmap, "cmd", command);
  if (command.size()) {
    prefix = command;
  }

  if (prefix == "query") {
    f->open_object_section("pg");
    f->dump_stream("snap_trimq") << snap_trimq;
    f->dump_unsigned("snap_trimq_len", snap_trimq.size());
    recovery_state.dump_peering_state(f.get());

    f->open_array_section("recovery_state");
    handle_query_state(f.get());
    f->close_section();

    if (is_primary() && is_active() && m_scrubber) {
      m_scrubber->dump_scrubber(f.get());
    }

    f->open_object_section("agent_state");
    if (agent_state)
      agent_state->dump(f.get());
    f->close_section();

    f->close_section();
  }
  else if (prefix == "log") {
    
    f->open_object_section("op_log");
    f->open_object_section("pg_log_t");
    recovery_state.get_pg_log().get_log().dump(f.get());
    f->close_section();
    f->close_section();
  }
  else if (prefix == "mark_unfound_lost") {
    string mulcmd;
    cmd_getval(cmdmap, "mulcmd", mulcmd);
    int mode = -1;
    if (mulcmd == "revert") {
      if (pool.info.is_erasure()) {
	ss << "mode must be 'delete' for ec pool";
	ret = -EINVAL;
	goto out;
      }
      mode = pg_log_entry_t::LOST_REVERT;
    } else if (mulcmd == "delete") {
      mode = pg_log_entry_t::LOST_DELETE;
    } else {
      ss << "mode must be 'revert' or 'delete'; mark not yet implemented";
      ret = -EINVAL;
      goto out;
    }
    ceph_assert(mode == pg_log_entry_t::LOST_REVERT ||
		mode == pg_log_entry_t::LOST_DELETE);

    if (!is_primary()) {
      ss << "not primary";
      ret = -EROFS;
      goto out;
    }

    uint64_t unfound = recovery_state.get_missing_loc().num_unfound();
    if (!unfound) {
      ss << "pg has no unfound objects";
      goto out;  // make command idempotent
    }

    if (!recovery_state.all_unfound_are_queried_or_lost(get_osdmap())) {
      ss << "pg has " << unfound
	 << " unfound objects but we haven't probed all sources, not marking lost";
      ret = -EINVAL;
      goto out;
    }

    mark_all_unfound_lost(mode, on_finish);
    return;
  }

  else if (prefix == "list_unfound") {
    hobject_t offset;
    string offset_json;
    bool show_offset = false;
    if (cmd_getval(cmdmap, "offset", offset_json)) {
      json_spirit::Value v;
      try {
	if (!json_spirit::read(offset_json, v))
	  throw std::runtime_error("bad json");
	offset.decode(v);
      } catch (std::runtime_error& e) {
	ss << "error parsing offset: " << e.what();
	ret = -EINVAL;
	goto out;
      }
      show_offset = true;
    }
    f->open_object_section("missing");
    if (show_offset) {
      f->open_object_section("offset");
      offset.dump(f.get());
      f->close_section();
    }
    auto &needs_recovery_map = recovery_state.get_missing_loc()
      .get_needs_recovery();
    f->dump_int("num_missing", needs_recovery_map.size());
    f->dump_int("num_unfound", get_num_unfound());
    map<hobject_t, pg_missing_item>::const_iterator p =
      needs_recovery_map.upper_bound(offset);
    {
      f->open_array_section("objects");
      int32_t num = 0;
      for (; p != needs_recovery_map.end() &&
	     num < cct->_conf->osd_command_max_records;
	   ++p) {
        if (recovery_state.get_missing_loc().is_unfound(p->first)) {
	  f->open_object_section("object");
	  {
	    f->open_object_section("oid");
	    p->first.dump(f.get());
	    f->close_section();
	  }
          p->second.dump(f.get()); // have, need keys
	  {
	    f->open_array_section("locations");
            for (auto &&r : recovery_state.get_missing_loc().get_locations(
		   p->first)) {
              f->dump_stream("shard") << r;
	    }
	    f->close_section();
	  }
	  f->close_section();
	  num++;
        }
      }
      f->close_section();
    }
    // Get possible locations of missing objects from pg information
    PeeringState::QueryUnfound q(f.get());
    recovery_state.handle_event(q, 0);
    f->dump_bool("more", p != needs_recovery_map.end());
    f->close_section();
  }

  else if (prefix == "scrub" || prefix == "deep-scrub") {
    if (is_primary()) {
      scrub_level_t deep = (prefix == "deep-scrub") ? scrub_level_t::deep
						    : scrub_level_t::shallow;
      m_scrubber->on_operator_forced_scrub(f.get(), deep);
    } else {
      ss << "Not primary";
      ret = -EPERM;
    }
    outbl.append(ss.str());
  }

  else if (prefix == "scrub-abort") {
    if (is_primary()) {
      m_scrubber->on_operator_abort_scrub(f.get());
    } else {
      ss << "Not primary";
      ret = -EPERM;
      outbl.append(ss.str());
    }
  }

  // the test/debug commands that schedule a scrub by modifying timestamps
  else if (prefix == "schedule-scrub" || prefix == "schedule-deep-scrub") {
    if (is_primary()) {
      scrub_level_t deep = (prefix == "schedule-deep-scrub")
			       ? scrub_level_t::deep
			       : scrub_level_t::shallow;
      const int64_t offst = cmd_getval_or<int64_t>(cmdmap, "time", 0);
      m_scrubber->on_operator_periodic_cmd(f.get(), deep, offst);
    } else {
      ss << "Not primary";
      ret = -EPERM;
    }
    outbl.append(ss.str());
  }

  else if (prefix == "block" || prefix == "unblock" || prefix == "set" ||
           prefix == "unset") {
    string value;
    cmd_getval(cmdmap, "value", value);

    if (is_primary()) {
      ret = m_scrubber->asok_debug(prefix, value, f.get(), ss);
      f->open_object_section("result");
      f->dump_bool("success", true);
      f->close_section();
    } else {
      ss << "Not primary";
      ret = -EPERM;
    }
    outbl.append(ss.str());
  }

  else {
    ret = -ENOSYS;
    ss << "prefix '" << prefix << "' not implemented";
  }

 out:
  if (ret >= 0 && outbl.length() == 0) {
    f->flush(outbl);
  }
  on_finish(ret, ss.str(), outbl);
}


// ==========================================================

// Whether the sender authenticated as an OSD. m->get_source() is set by
// the peer and is not authenticated.
static bool sent_by_osd(const OpRequestRef& op)
{
  auto priv = op->get_req()->get_connection()->get_priv();
  auto session = static_cast<Session*>(priv.get());
  return session && session->entity_name.is_osd();
}

// Whether m has a COPY_FROM carrying a pool migration flag. Only the
// migration source PG may send these. The flags can be in flags or flags2.
static bool is_pool_migration_copy_from(const MOSDOp *m)
{
  for (const auto& osd_op : m->ops) {
    if ((osd_op.op.op == CEPH_OSD_OP_COPY_FROM ||
         osd_op.op.op == CEPH_OSD_OP_COPY_FROM2) &&
        ((osd_op.op.copy_from.flags | osd_op.op.copy_from.flags2) &
         (CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION |
          CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION_HAS_RES |
          CEPH_OSD_COPY_FROM_FLAG2_POOL_MIGRATION_HAS_CLONES))) {
      return true;
    }
  }
  return false;
}

// PG 级操作直接在分片范围执行，按子操作顺序组织一份回复。
void PrimaryLogPG::do_pg_op(OpRequestRef op, ThreadPool::TPHandle *handle)
{
  const MOSDOp *m = static_cast<const MOSDOp *>(op->get_req());
  ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);
  dout(10) << "do_pg_op " << *m << dendl;

  op->mark_started();

  int result = 0;
  string cname, mname;

  snapid_t snapid = m->get_snapid();

  vector<OSDOp> ops = m->ops;

  for (vector<OSDOp>::iterator p = ops.begin(); p != ops.end(); ++p) {
    std::unique_ptr<const PGLSFilter> filter;
    OSDOp& osd_op = *p;
    auto bp = p->indata.cbegin();
    switch (p->op.op) {
    case CEPH_OSD_OP_PGNLS_FILTER:
      try {
	decode(cname, bp);
	decode(mname, bp);
      }
      catch (const ceph::buffer::error& e) {
	dout(0) << "unable to decode PGLS_FILTER description in " << *m << dendl;
	result = -EINVAL;
	break;
      }
      // 带过滤条件的列举先解析过滤器，再复用普通分页路径。
      std::tie(result, filter) = get_pgls_filter(bp);
      if (result < 0)
        break;

      ceph_assert(filter);

      // fall through

    case CEPH_OSD_OP_PGNLS:
      // 列举只支持当前头视图，并须确认请求仍映射到此 PG。
      if (snapid != CEPH_NOSNAP) {
	result = -EINVAL;
	break;
      }
      // 映射已变化时跳过此 PG 的扫描，保留零返回码。
      if (get_osdmap()->raw_pg_to_pg(m->get_pg()) != info.pgid.pgid) {
        dout(10) << " pgnls pg=" << m->get_pg()
		 << " " << get_osdmap()->raw_pg_to_pg(m->get_pg())
		 << " != " << info.pgid << dendl;
	result = 0; // hmm?
      } else {
	unsigned list_size = std::min<uint64_t>(cct->_conf->osd_max_pgls,
						p->op.pgls.count);

        dout(10) << " pgnls pg=" << m->get_pg() << " count " << list_size
		 << dendl;
	// read into a buffer
        vector<hobject_t> sentries;
        pg_nls_response_t response;
	try {
	  decode(response.handle, bp);
	}
	catch (const ceph::buffer::error& e) {
	  dout(0) << "unable to decode PGNLS handle in " << *m << dendl;
	  result = -EINVAL;
	  break;
	}

	hobject_t next;
	hobject_t lower_bound = response.handle;
	hobject_t pg_start = info.pgid.pgid.get_hobj_start();
	hobject_t pg_end = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
        dout(10) << " pgnls lower_bound " << lower_bound
		 << " pg_end " << pg_end << dendl;
	// 拒绝落在本分片范围外的游标，避免跨分裂边界列举。
	if (((!lower_bound.is_max() && lower_bound >= pg_end) ||
	     (lower_bound != hobject_t() && lower_bound < pg_start))) {
	  // this should only happen with a buggy client.
	  dout(10) << "outside of PG bounds " << pg_start << " .. "
		   << pg_end << dendl;
	  result = -EINVAL;
	  break;
	}

	hobject_t current = lower_bound;
	// 后端返回一段候选对象及下一次扫描起点。
	int r = pgbackend->objects_list_partial(
	  current,
	  list_size,
	  list_size,
	  &sentries,
	  &next);
	if (r != 0) {
	  result = -EINVAL;
	  break;
	}

	map<hobject_t, pg_missing_item>::const_iterator missing_iter =
	  recovery_state.get_pg_log().get_missing().get_items().lower_bound(current);
	vector<hobject_t>::iterator ls_iter = sentries.begin();
	hobject_t _max = hobject_t::get_max();
	// 按对象顺序归并本地列表和缺失表，避免恢复期间漏掉对象。
	while (1) {
	  const hobject_t &mcand =
	    missing_iter == recovery_state.get_pg_log().get_missing().get_items().end() ?
	    _max :
	    missing_iter->first;
	  const hobject_t &lcand =
	    ls_iter == sentries.end() ?
	    _max :
	    *ls_iter;

	  hobject_t candidate;
	  // 两边指向同一个对象时同时推进，只产生一个候选。
	  if (mcand == lcand) {
	    candidate = mcand;
	    if (!mcand.is_max()) {
	      ++ls_iter;
	      ++missing_iter;
	    }
	  } else if (mcand < lcand) {
	    candidate = mcand;
	    ceph_assert(!mcand.is_max());
	    ++missing_iter;
	  } else {
	    candidate = lcand;
	    ceph_assert(!lcand.is_max());
	    ++ls_iter;
	  }

          dout(10) << " pgnls candidate 0x" << std::hex << candidate.get_hash()
		   << " vs lower bound 0x" << lower_bound.get_hash()
		   << std::dec << dendl;

	  // 超出本轮后端扫描边界时留给下一页。
	  if (candidate >= next) {
	    break;
	  }

	  // 达到条数上限时保留尚未输出的候选作为下次起点。
	  if (response.entries.size() == list_size) {
	    next = candidate;
	    break;
	  }

	  // 跳过克隆、内部命中集以及权威状态已删除的对象。
	  if (candidate.snap != CEPH_NOSNAP)
	    continue;

	  // skip internal namespace
	  if (candidate.get_namespace() == cct->_conf->osd_hit_set_namespace)
	    continue;

	  if (recovery_state.get_missing_loc().is_deleted(candidate))
	    continue;

	  // skip wrong namespace
	  // 指定命名空间时先缩小候选，再执行用户过滤器。
	  if (m->get_hobj().nspace != librados::all_nspaces &&
               candidate.get_namespace() != m->get_hobj().nspace)
	    continue;

	  if (filter && !pgls_filter(*filter, candidate))
	    continue;

          dout(20) << "pgnls item 0x" << std::hex
            << candidate.get_hash()
            << ", rev 0x" << hobject_t::_reverse_bits(candidate.get_hash())
            << std::dec << " "
            << candidate.oid.name << dendl;

	  librados::ListObjectImpl item;
	  item.nspace = candidate.get_namespace();
	  item.oid = candidate.oid.name;
	  item.locator = candidate.get_key();
	  response.entries.push_back(item);
	}

	if (next.is_max() &&
	    missing_iter == recovery_state.get_pg_log().get_missing().get_items().end() &&
	    ls_iter == sentries.end()) {
	  result = 1;

	  // Set response.handle to the start of the next PG according
	  // to the object sort order.
	  response.handle = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
	} else {
          response.handle = next;
        }
        dout(10) << "pgnls handle=" << response.handle << dendl;
	encode(response, osd_op.outdata);
	dout(10) << " pgnls result=" << result << " outdata.length()="
		 << osd_op.outdata.length() << dendl;
      }
      break;

    case CEPH_OSD_OP_PGLS_FILTER:
      try {
	decode(cname, bp);
	decode(mname, bp);
      }
      catch (const ceph::buffer::error& e) {
	dout(0) << "unable to decode PGLS_FILTER description in " << *m << dendl;
	result = -EINVAL;
	break;
      }
      std::tie(result, filter) = get_pgls_filter(bp);
      if (result < 0)
        break;

      ceph_assert(filter);

      // fall through

    case CEPH_OSD_OP_PGLS:
      // 旧式列举拒绝快照视图，映射不符时跳过本地扫描。
      if (snapid != CEPH_NOSNAP) {
	result = -EINVAL;
	break;
      }
      if (get_osdmap()->raw_pg_to_pg(m->get_pg()) != info.pgid.pgid) {
        dout(10) << " pgls pg=" << m->get_pg()
		 << " " << get_osdmap()->raw_pg_to_pg(m->get_pg())
		 << " != " << info.pgid << dendl;
	result = 0; // hmm?
      } else {
	unsigned list_size = std::min<uint64_t>(cct->_conf->osd_max_pgls,
						p->op.pgls.count);

        dout(10) << " pgls pg=" << m->get_pg() << " count " << list_size << dendl;
	// read into a buffer
        vector<hobject_t> sentries;
        pg_ls_response_t response;
	try {
	  decode(response.handle, bp);
	}
	catch (const ceph::buffer::error& e) {
	  dout(0) << "unable to decode PGLS handle in " << *m << dendl;
	  result = -EINVAL;
	  break;
	}

	hobject_t next;
	hobject_t current = response.handle;
	int r = pgbackend->objects_list_partial(
	  current,
	  list_size,
	  list_size,
	  &sentries,
	  &next);
	if (r != 0) {
	  result = -EINVAL;
	  break;
	}

	ceph_assert(snapid == CEPH_NOSNAP || recovery_state.get_pg_log().get_missing().get_items().empty());

	map<hobject_t, pg_missing_item>::const_iterator missing_iter =
	  recovery_state.get_pg_log().get_missing().get_items().lower_bound(current);
	vector<hobject_t>::iterator ls_iter = sentries.begin();
	hobject_t _max = hobject_t::get_max();
	// 合并缺失记录与本地结果，旧接口只返回请求命名空间内的头对象。
	while (1) {
	  const hobject_t &mcand =
	    missing_iter == recovery_state.get_pg_log().get_missing().get_items().end() ?
	    _max :
	    missing_iter->first;
	  const hobject_t &lcand =
	    ls_iter == sentries.end() ?
	    _max :
	    *ls_iter;

	  hobject_t candidate;
	  if (mcand == lcand) {
	    candidate = mcand;
	    if (!mcand.is_max()) {
	      ++ls_iter;
	      ++missing_iter;
	    }
	  } else if (mcand < lcand) {
	    candidate = mcand;
	    ceph_assert(!mcand.is_max());
	    ++missing_iter;
	  } else {
	    candidate = lcand;
	    ceph_assert(!lcand.is_max());
	    ++ls_iter;
	  }

	  if (candidate >= next) {
	    break;
	  }

	  // 页满时保留下一个未消费对象供续查。
	  if (response.entries.size() == list_size) {
	    next = candidate;
	    break;
	  }

	  if (candidate.snap != CEPH_NOSNAP)
	    continue;

	  // skip wrong namespace
	  if (candidate.get_namespace() != m->get_hobj().nspace)
	    continue;

	  // 已删除对象即使仍有本地残留也不应返回。
	  if (recovery_state.get_missing_loc().is_deleted(candidate))
	    continue;

	  if (filter && !pgls_filter(*filter, candidate))
	    continue;

	  response.entries.push_back(make_pair(candidate.oid,
					       candidate.get_key()));
	}
	if (next.is_max() &&
	    missing_iter == recovery_state.get_pg_log().get_missing().get_items().end() &&
	    ls_iter == sentries.end()) {
	  result = 1;
	}
	response.handle = next;
	encode(response, osd_op.outdata);
	dout(10) << " pgls result=" << result << " outdata.length()="
		 << osd_op.outdata.length() << dendl;
      }
      break;

    case CEPH_OSD_OP_PG_HITSET_LS:
      {
	list< pair<utime_t,utime_t> > ls;
	// 先列持久化命中集的时间段，再补上当前内存中的周期。
	for (list<pg_hit_set_info_t>::const_iterator p = info.hit_set.history.begin();
	     p != info.hit_set.history.end();
	     ++p)
	  ls.push_back(make_pair(p->begin, p->end));
	if (hit_set)
	  ls.push_back(make_pair(hit_set_start_stamp, utime_t()));
	encode(ls, osd_op.outdata);
      }
      break;

    case CEPH_OSD_OP_PG_HITSET_GET:
      {
	utime_t stamp(osd_op.op.hit_set_get.stamp);
	// 时间戳落在本轮时直接读取内存命中集。
	if (hit_set_start_stamp && stamp >= hit_set_start_stamp) {
	  // read the current in-memory HitSet, not the version we've
	  // checkpointed.
	  if (!hit_set) {
	    result= -ENOENT;
	    break;
	  }
	  encode(*hit_set, osd_op.outdata);
	  result = osd_op.outdata.length();
	} else {
	  // read an archived HitSet.
	  hobject_t oid;
	  // 较早的时间戳需在归档区间中定位对应对象。
	  for (list<pg_hit_set_info_t>::const_iterator p = info.hit_set.history.begin();
	       p != info.hit_set.history.end();
	       ++p) {
	    if (stamp >= p->begin && stamp <= p->end) {
	      oid = get_hit_set_archive_object(p->begin, p->end, p->using_gmt);
	      break;
	    }
	  }
	  if (oid == hobject_t()) {
	    result = -ENOENT;
	    break;
	  }
	  if (!pool.info.is_replicated()) {
	    // FIXME: EC not supported yet
	    result = -EOPNOTSUPP;
	    break;
	  }
	  // 归档暂不可读时不能把读取结果当作空命中集。
	  if (is_unreadable_object(oid)) {
	    wait_for_unreadable_object(oid, op);
	    return;
	  }
	  result = osd->store->read(ch, ghobject_t(oid), 0, 0, osd_op.outdata);
	}
      }
      break;

    case CEPH_OSD_OP_SCRUBLS:
      {
        result = do_scrub_ls(m, &osd_op);
      }
      break;

    case CEPH_OSD_OP_PG_POOL_MIGRATION_RESERVE:
      {
        dout(20) << __func__ << " target CEPH_OSD_OP_PG_POOL_MIGRATION_RESERVE" << dendl;

        hobject_t start_obj;
        epoch_t source_epoch;
        int64_t source_num_bytes = p->op.pool_migration_reserve.num_bytes;
        int64_t source_num_objects = p->op.pool_migration_reserve.num_objects;

        try {
          decode(start_obj, bp);
          decode(source_epoch, bp);
        }
        catch (const ceph::buffer::error& e) {
          dout(0) << __func__ << " unable to decode PG_POOL_MIGRATION_RESERVE payload in "
                  << *m << dendl;
          result = -EINVAL;
          break;
        }

        // 迁移预约只接受来自 OSD 的请求，并核实当前池为目标。
        if (!sent_by_osd(op)) {
          dout(10) << __func__ << " rejecting PG_POOL_MIGRATION_RESERVE from "
                   << m->get_source() << dendl;
          result = -EPERM;
          break;
        }

        if (!pool.info.is_migration_target()) {
          // Our map may be behind the source's, or the migration may have
          // completed. Either way the source must hear back, or it waits
          // for this reservation forever: ask it to retry.
          dout(20) << __func__ << " pool is not a migration target, asking source to retry" << dendl;
          result = -EBUSY;
          break;
        }

        epoch_t current_epoch = get_osdmap_epoch();
        // 源端使用的迁移纪元落后时不能沿用这次预约。
        if (source_epoch < current_epoch) {
          dout(20) << __func__ << " source_epoch is stale"
                   << " source_epoch=" << source_epoch
                   << " current_epoch=" << current_epoch
                   << dendl;
          result = -EBUSY;
          break;
        }

        // 已有预约可直接按源端起点清理目标范围并回复。
        if (pool_migration_reservations_granted_target) {
          dout(20) << __func__ << " reservations already granted, returning success to source PG" << dendl;
          pg_t source_pg = get_source_pg_from_hash(start_obj);
          pool_migration_target_delete(source_pg, start_obj, handle);
          result = 0;
          break;
        }

        // 正在申请时仅追加等待请求，避免重复申请资源。
        if (!pending_pool_migration_reservation_ops.empty()) {
          dout(20) << __func__ << " reservations already requested, adding op to the replies list" << dendl;
          pending_pool_migration_reservation_ops.push_back(op);
          return;
        }

        // Store the op until local reservations are complete and we can reply to the source PG
        // 先保存原请求再启动预约，完成前跳过函数末尾的直接应答。
        pending_pool_migration_reservation_ops.push_back(op);

        start_target_pool_migration(source_num_bytes, source_num_objects);

        // Return so that we don't immediately send a reply to the source PG
        return;
      }
      break;

    case CEPH_OSD_OP_PG_POOL_MIGRATION_RELEASE:
      {
        dout(20) << __func__ << " target CEPH_OSD_OP_PG_POOL_MIGRATION_RELEASE" << dendl;

        // 释放迁移预约也只允许由 OSD 发起。
        if (!sent_by_osd(op)) {
          dout(10) << __func__ << " rejecting PG_POOL_MIGRATION_RELEASE from "
                   << m->get_source() << dendl;
          result = -EPERM;
          break;
        }

        if (pool_migration_reservations_granted_target) {
          stop_target_pool_migration();
          pool_migration_reservations_granted_target = false;
        }

        // Send success, the source PG ignores this reply
        result = 0;
      }
      break;

    default:
      result = -EINVAL;
      break;
    }

    // 首个未处理的负状态停止后续 PG 子操作。
    if (result < 0)
      break;
  }

  // reply
  MOSDOpReply *reply = new MOSDOpReply(m, 0, get_osdmap_epoch(),
				       CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
				       false);
  // 回复接管子操作输出，并附上 PG 当前更新及用户版本。
  reply->claim_op_out_data(ops);
  reply->set_result(result);
  reply->set_reply_versions(info.last_update, info.last_user_version);
  osd->send_message_osd_client(reply, m->get_connection());
}

int PrimaryLogPG::do_scrub_ls(const MOSDOp *m, OSDOp *osd_op)
{
  if (m->get_pg() != info.pgid.pgid) {
    dout(10) << " scrubls pg=" << m->get_pg() << " != " << info.pgid << dendl;
    return -EINVAL; // hmm?
  }
  auto bp = osd_op->indata.cbegin();
  scrub_ls_arg_t arg;
  try {
    arg.decode(bp);
  } catch (ceph::buffer::error&) {
    dout(10) << " corrupted scrub_ls_arg_t" << dendl;
    return -EINVAL;
  }

  int r = 0;
  scrub_ls_result_t result = {.interval = info.history.same_interval_since};

  if (arg.interval != 0 && arg.interval != info.history.same_interval_since) {
    r = -EAGAIN;
  } else {
    bool store_queried = m_scrubber && m_scrubber->get_store_errors(arg, result);
    if (store_queried) {
      encode(result, osd_op->outdata); 
    } else {
      // the scrubber's store is not initialized
      r = -ENOENT;
    }
  }

  return r;
}

/**
 * Grabs locks for OpContext, should be cleaned up in close_op_ctx
 *
 * @param ctx [in,out] ctx to get locks for
 * @return true on success, false if we are queued
 */
// 依据排序和实际读数据需求选择对象锁，冲突时由锁等待队列接管请求。
bool PrimaryLogPG::get_rw_locks(bool write_ordered, OpContext *ctx)
{
  /* If head_obc, !obc->obs->exists and we will always take the
   * snapdir lock *before* the head lock.  Since all callers will do
   * this (read or write) if we get the first we will be guaranteed
   * to get the second.
   */
  // 要按写排序的读还需区分是否会访问对象数据。
  if (write_ordered && ctx->op->may_read()) {
    // In EC, reads can overtake writes unless the RWEXCL lock is held
    // 即使是强制按写排序的纯读，读取数据也要独占，防止越过在途写。
    if (ctx->op->may_read_data() ||
        (pool.info.is_erasure() && ctx->op->may_read_data_for_ec())) {
      ctx->lock_type = RWState::RWEXCL;
    } else {
      // 有写序要求但无需读取数据时使用写模式，允许兼容的写操作并存。
      ctx->lock_type = RWState::RWWRITE;
    }
  } else if (write_ordered) {
    ctx->lock_type = RWState::RWWRITE;
  } else {
    // 非写序请求必须可读，读锁使它等待冲突写释放。
    ceph_assert(ctx->op->may_read());
    ctx->lock_type = RWState::RWREAD;
  }

  // 缺失目标另有头对象时先锁头，防止并发修改共享快照状态。
  if (ctx->head_obc) {
    ceph_assert(!ctx->obc->obs.exists);
    if (!ctx->lock_manager.get_lock_type(
          ctx->lock_type,
          ctx->head_obc->obs.oi.soid,
          ctx->head_obc,
          ctx->op)) {
      // 头对象未锁住就停止，不能再单独尝试目标。
      ctx->lock_type = RWState::RWNONE;
      return false;
    }
  }
  // 把原请求传给锁管理器，冲突时可在释放锁后重新投递。
  if (ctx->lock_manager.get_lock_type(
        ctx->lock_type,
        ctx->obc->obs.oi.soid,
        ctx->obc,
        ctx->op)) {
    return true;
  } else {
    // 已成功锁头的路径要求目标锁必定可得。
    ceph_assert(!ctx->head_obc);
    ctx->lock_type = RWState::RWNONE;
    return false;
  }
}

/**
 * Releases locks
 *
 * @param manager [in] manager with locks to release
 */
// 一次释放本操作持有的对象锁，再按阻塞原因唤醒各类工作。
void PrimaryLogPG::release_object_locks(
  ObcLockManager &lock_manager) {
  std::list<std::pair<ObjectContextRef, std::list<OpRequestRef> > > to_req;
  bool requeue_recovery = false;
  bool requeue_snaptrim = false;
  bool requeue_pool_migration = false;
  // 先汇总每个对象的等待者，避免重排时仍持有本批其他锁。
  lock_manager.put_locks(
    &to_req,
    &requeue_recovery,
    &requeue_snaptrim,
    &requeue_pool_migration);
  // 恢复、裁剪和迁移删除各有自己的调度入口。
  if (requeue_recovery)
    queue_recovery();
  if (requeue_snaptrim)
    snap_trimmer_machine.process_event(TrimWriteUnblocked());
  if (requeue_pool_migration)
    queue_pool_migration_source_deletes();

  if (!to_req.empty()) {
    // requeue at front of scrub blocking queue if we are blocked by scrub
    for (auto&& p : to_req) {
      // 等锁期间可能开始清洗，按头对象复查后再决定去向。
      if (m_scrubber->write_blocked_by_scrub(p.first->obs.oi.soid.get_head())) {
        for (auto& op : p.second) {
          op->mark_delayed("waiting for scrub");
        }
        // 把这批先前已等锁的请求移到清洗等待队首。
        waiting_for_scrub.splice(waiting_for_scrub.begin(), p.second);
      } else {
        // 重新走请求入口，解锁通知本身不授予下一把锁。
        requeue_ops(p.second, OpWaitingList::OBJECT_LOCK);
      }
    }
  }
}

// 为该分片建立存储后端、对象上下文缓存和快照裁剪状态机。
PrimaryLogPG::PrimaryLogPG(OSDService *o, OSDMapRef curmap,
			   const PGPool &_pool,
			   const map<string,string>& ec_profile, spg_t p,
			   ECExtentCache::LRU &ec_extent_cache_lru) :
  PG(o, curmap, _pool, p),
  pgbackend(
    // 由池类型和纠删码配置决定事务与读取交给哪种后端。
    PGBackend::build_pg_backend(
      _pool.info, ec_profile, this, coll_t(p), ch, o->store, cct, ec_extent_cache_lru)),
  object_contexts(o->cct, o->cct->_conf->osd_pg_object_context_cache_count),
  new_backfill(false),
  new_pool_migration_interval(false),
  new_pool_migration_interval_in_flight(false),
  temp_seq(0),
  snap_trimmer_machine(this)
{
  // 把后端对可读和可恢复的不同要求交给恢复状态机。
  recovery_state.set_backend_predicates(
    pgbackend->get_is_readable_predicate(),
    pgbackend->get_is_recoverable_predicate());
  snap_trimmer_machine.initiate();

  m_scrubber = make_unique<PrimaryLogScrub>(this);
}

// 在 PG 成员销毁前先释放清洗器。
PrimaryLogPG::~PrimaryLogPG()
{
  m_scrubber.reset();
}

// 继承定位信息，未显式给键时以对象名补足源端定位键。
void PrimaryLogPG::get_src_oloc(const object_t& oid, const object_locator_t& oloc, object_locator_t& src_oloc)
{
  src_oloc = oloc;
  if (oloc.key.empty())
    src_oloc.key = oid.name;
}

// 把客户端确认的退避区间裁到本 PG 当前负责的范围。
void PrimaryLogPG::handle_backoff(OpRequestRef& op)
{
  auto m = op->get_req<MOSDBackoff>();
  auto session = ceph::ref_cast<Session>(m->get_connection()->get_priv());
  // 连接已失去会话时没有可更新的退避记录。
  if (!session)
    return;  // drop it.
  hobject_t begin = info.pgid.pgid.get_hobj_start();
  hobject_t end = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
  if (begin < m->begin) {
    begin = m->begin;
  }
  if (end > m->end) {
    end = m->end;
  }
  dout(10) << __func__ << " backoff ack id " << m->id
	   << " [" << begin << "," << end << ")" << dendl;
  // 用原退避编号确认两段范围的交集。
  session->ack_backoff(cct, m->pgid, m->id, begin, end);
}

// 按地图进度和 PG 状态分流请求，客户端对象操作还要等待激活。
void PrimaryLogPG::do_request(
  OpRequestRef& op,
  ThreadPool::TPHandle &handle)
{
  if (op->osd_trace) {
    op->pg_trace.init("pg op", &trace_endpoint, &op->osd_trace);
    op->pg_trace.event("do request");
  }


// make sure we have a new enough map
  // 同一来源已有请求等地图时，后来的请求跟在其后以免越序。
  auto p = waiting_for_map.find(op->get_source());
  if (p != waiting_for_map.end()) {
    // preserve ordering
    dout(20) << __func__ << " waiting_for_map "
	     << p->first << " not empty, queueing" << dendl;
    p->second.push_back(op);
    op->mark_delayed("waiting_for_map not empty");
    return;
  }
  // 本地地图未达到请求下限时保存请求并主动索取更新。
  if (!have_same_or_newer_map(op->min_epoch)) {
    dout(20) << __func__ << " min " << op->min_epoch
	     << ", queue on waiting_for_map " << op->get_source() << dendl;
    waiting_for_map[op->get_source()].push_back(op);
    op->mark_delayed("op must wait for map");
    osd->request_osdmap_update(op->min_epoch);
    return;
  }

  // 地图满足要求后才按当前状态判断消息是否过时。
  if (can_discard_request(op)) {
    return;
  }

  // pg-wide backoffs
  const Message *m = op->get_req();
  int msg_type = m->get_type();
  // 只有协商过退避能力的连接才能接收范围阻塞通知。
  if (m->get_connection()->has_feature(CEPH_FEATURE_RADOS_BACKOFF)) {
    auto session = ceph::ref_cast<Session>(m->get_connection()->get_priv());
    if (!session)
      return;  // drop it.
    if (msg_type == CEPH_MSG_OSD_OP) {
      // 已命中会话退避的请求无需再进入 PG 等待队列。
      if (session->check_backoff(cct, info.pgid,
				 info.pgid.pgid.get_hobj_start(), m)) {
	return;
      }

      // 无法提供服务时把整个 PG 的范围交给客户端退避。
      bool backoff =
	is_down() ||
	is_incomplete() ||
	(!is_active() && is_peered());
      if (g_conf()->osd_backoff_on_peering && !backoff) {
	if (is_peering()) {
	  backoff = true;
	}
      }
      if (backoff) {
	add_pg_backoff(session);
	return;
      }
    }
    // pg backoff acks at pg-level
    if (msg_type == CEPH_MSG_OSD_BACKOFF) {
      const MOSDBackoff *ba = static_cast<const MOSDBackoff*>(m);
      // 范围退避确认可先处理，单对象确认继续走激活检查。
      if (ba->begin != ba->end) {
	handle_backoff(op);
	return;
      }
    }
  }

  // 未完成对等协商时只允许后端明确支持的消息先行。
  if (!is_peered()) {
    // Delay unless PGBackend says it's ok
    if (pgbackend->can_handle_while_inactive(op)) {
      bool handled = pgbackend->handle_message(op);
      ceph_assert(handled);
      return;
    } else {
      waiting_for_peered.push_back(op);
      op->mark_delayed("waiting for peered");
      return;
    }
  }

  // 等上个阶段要求的刷新完成，避免新请求跨过旧事务。
  if (recovery_state.needs_flush()) {
    dout(20) << "waiting for flush on " << *op->get_req() << dendl;
    waiting_for_flush.push_back(op);
    op->mark_delayed("waiting for flush");
    return;
  }

  ceph_assert(is_peered() && !recovery_state.needs_flush());
  // 复制等后端消息在客户端操作分派前就可能被消费。
  if (pgbackend->handle_message(op))
    return;

  switch (msg_type) {
  case CEPH_MSG_OSD_OP:
  case CEPH_MSG_OSD_BACKOFF:
    // 完成对等协商仍可能尚未激活，客户端请求在此继续等待。
    if (!is_active()) {
      dout(20) << " peered, not active, waiting for active on "
               << *op->get_req() << dendl;
      waiting_for_active.push_back(op);
      op->mark_delayed("waiting for active");
      return;
    }
    switch (msg_type) {
    case CEPH_MSG_OSD_OP:
      // verify client features
      // 使用缓存分层的池要求请求方理解相应协议。
      if ((pool.info.has_tiers() || pool.info.is_tier()) &&
	  !op->has_feature(CEPH_FEATURE_OSD_CACHEPOOL)) {
	osd->reply_op_error(op, -EOPNOTSUPP);
	return;
      }
      // 进入对象请求解码和执行调度，保留工作线程句柄。
      do_op(op, &handle);
      break;
    case CEPH_MSG_OSD_BACKOFF:
      // object-level backoff acks handled in osdop context
      handle_backoff(op);
      break;
    }
    break;

  case MSG_OSD_PG_SCAN:
    do_scan(op, handle);
    break;

  case MSG_OSD_PG_BACKFILL:
    do_backfill(op);
    break;

  case MSG_OSD_PG_BACKFILL_REMOVE:
    do_backfill_remove(op);
    break;

  case MSG_OSD_SCRUB_RESERVE:
    if (!m_scrubber) {
      osd->reply_op_error(op, -EAGAIN);
      return;
    }
    m_scrubber->handle_scrub_reserve_msgs(op);
    break;

  case MSG_OSD_REP_SCRUB:
    replica_scrub(op, handle);
    break;

  case MSG_OSD_REP_SCRUBMAP:
    do_replica_scrub_map(op);
    break;

  case MSG_OSD_PG_UPDATE_LOG_MISSING:
    do_update_log_missing(op);
    break;

  case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
    do_update_log_missing_reply(op);
    break;

  default:
    ceph_abort_msg("bad message type in do_request");
  }
}

// 只有允许纠删码优化且含对象类调用的请求走这里的协程入口。
bool PrimaryLogPG::should_use_coroutine(MOSDOp* m)
{
  if (!pool.info.allows_ecoptimizations()) {
    return false;
  }

  for (const auto& osd_op : m->ops) {
    if (osd_op.op.op == CEPH_OSD_OP_CALL) {
      return true;
    }
  }

  return false;
}

// 普通和协程路径在此汇合，重排回来的请求也要重查当前对象状态。
void PrimaryLogPG::do_op_impl(OpRequestRef op, ThreadPool::TPHandle *handle)
{
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  const hobject_t head = m->get_hobj().get_head();

  // 按当前分裂位核实头对象归属，错投请求不能在本 PG 执行。
  if (!info.pgid.pgid.contains(
	info.pgid.pgid.get_split_bits(pool.info.get_pg_num()), head)) {
    derr << __func__ << " " << info.pgid.pgid << " does not contain "
	 << head << " pg_num " << pool.info.get_pg_num() << " hash "
	 << std::hex << head.get_hash() << std::dec << dendl;
    osd->clog->warn() << info.pgid.pgid << " does not contain " << head
		      << " op " << *m;
    ceph_assert(!cct->_conf->osd_debug_misdirected_ops);
    return;
  }

  bool can_backoff =
    m->get_connection()->has_feature(CEPH_FEATURE_RADOS_BACKOFF);
  ceph::ref_t<Session> session;
  // 支持退避时先取当前会话，连接失效便丢弃请求。
  if (can_backoff) {
    session = static_cast<Session*>(m->get_connection()->get_priv().get());
    if (!session.get()) {
      dout(10) << __func__ << " no session" << dendl;
      return;
    }

    // 此处按具体头对象检查退避，补足入口的整段检查。
    if (session->check_backoff(cct, info.pgid, head, m)) {
      return;
    }
  }

  // 不支持请求内并行执行，不能忽略该标志后按串行执行。
  if (m->has_flag(CEPH_OSD_FLAG_PARALLELEXEC)) {
    // not implemented.
    dout(20) << __func__ << ": PARALLELEXEC not implemented " << *m << dendl;
    osd->reply_op_error(op, -EINVAL);
    return;
  }

  {
    // 从子操作推导读写能力和排序要求，解析失败立即回错。
    int r = op->maybe_init_op_info(*get_osdmap());
    if (r) {
      osd->reply_op_error(op, r);
      return;
    }
  }

  // check for op with rwordered and rebalance or localize reads
  // 直读不能绕过请求声明的读写顺序。
  if (m->has_flag(CEPH_OSD_FLAGS_DIRECT_READ) && op->rwordered()) {
    dout(4) << __func__ << ": rebalance or localized reads with rwordered not allowed "
       << *m << dendl;
    osd->reply_op_error(op, -EINVAL);
    return;
  }

  if (m->get_flags() & CEPH_OSD_FLAG_EC_DIRECT_READ) {
    // 纠删码直读要求后端支持优化布局。
    if (!pgbackend->get_is_ec_optimized()) {
      // A client only sends a direct read to an optimized EC pool. Refuse one
      // to any other pool rather than serve it from the wrong place.
      dout(4) << __func__ << ": direct read on a pool without EC optimizations "
              << *m << dendl;
      osd->reply_op_error(op, -EOPNOTSUPP);
      return;
    }
    // This means "is in acting set"
    // 只有当前主分片或有效非主分片才可接下直读。
    if (is_primary() || is_nonprimary()) {
      op->set_ec_direct_read();
    } else {
      osd->handle_misdirected_op(this, op);
      return;
    }
  // 均衡读和就近读只允许不带写入或缓存修改的请求走副本。
  } else if ((m->get_flags() & (CEPH_OSD_FLAG_BALANCE_READS |
                                CEPH_OSD_FLAG_LOCALIZE_READS)) &&
      op->may_read() &&
      !(op->may_write() || op->may_cache())) {
    // balanced reads; any replica will do
    // This means "is in acting set"
    if (!(is_primary() || is_nonprimary())) {
      osd->handle_misdirected_op(this, op);
      return;
    }
    // some requests such as watch/notify/notify_ack can only be handled by the primary,
    // fail these with EAGAIN to get the client to retry against the primary.
    // 只能由主分片执行的操作让客户端改投重试。
    if (!is_primary() && op->is_primary_only()) {
      dout(10) << __func__ << " op must be processed by primary, returning EAGAIN" << dendl;
      osd->reply_op_error(op, -EAGAIN);
      return;
    }
  } else {
    // normal case; must be primary
    // 其余请求必须送到主分片。
    if (!is_primary()) {
      osd->handle_misdirected_op(this, op);
      return;
    }
  }

  if (!is_primary()) {
    osd->logger->inc(l_osd_replica_read);
  }

  // 可读性检查可能已排队或回错，失败后不能继续取锁。
  if (!check_laggy(op)) {
    return;
  }

  // 校验调用者对本次操作的权限，避免未授权访问进入对象路径。
  if (!op_has_sufficient_caps(op)) {
    osd->reply_op_error(op, -EPERM);
    return;
  }

  // PG 级操作不需要建立单对象上下文。
  if (op->includes_pg_op()) {
    return do_pg_op(op, handle);
  }

  // object name too long?
  // 分别限制对象名、定位键和命名空间的字节长度。
  if (m->get_oid().name.size() > cct->_conf->osd_max_object_name_len) {
    dout(4) << "do_op name is longer than "
	    << cct->_conf->osd_max_object_name_len
	    << " bytes" << dendl;
    osd->reply_op_error(op, -ENAMETOOLONG);
    return;
  }
  if (m->get_hobj().get_key().size() > cct->_conf->osd_max_object_name_len) {
    dout(4) << "do_op locator is longer than "
	    << cct->_conf->osd_max_object_name_len
	    << " bytes" << dendl;
    osd->reply_op_error(op, -ENAMETOOLONG);
    return;
  }
  if (m->get_hobj().nspace.size() > cct->_conf->osd_max_object_namespace_len) {
    dout(4) << "do_op namespace is longer than "
	    << cct->_conf->osd_max_object_namespace_len
	    << " bytes" << dendl;
    osd->reply_op_error(op, -ENAMETOOLONG);
    return;
  }
  // 空对象名即使满足长度上限也无效。
  if (m->get_hobj().oid.name.empty()) {
    dout(4) << "do_op empty oid name is not allowed" << dendl;
    osd->reply_op_error(op, -EINVAL);
    return;
  }

  // 由实际存储后端继续检查组合后的对象键。
  if (int r = osd->store->validate_hobject_key(head)) {
    dout(4) << "do_op object " << head << " invalid for backing store: "
	    << r << dendl;
    osd->reply_op_error(op, r);
    return;
  }

  // blocklisted?
  // 以当前地图核对来源地址是否已被封禁。
  if (get_osdmap()->is_blocklisted(m->get_source_addr())) {
    dout(10) << "do_op " << m->get_source_addr() << " is blocklisted" << dendl;
    osd->reply_op_error(op, -EBLOCKLISTED);
    return;
  }

  // order this op as a write?
  // 后续容量、退化和锁检查按排序要求分流，读也可能要求写序。
  bool write_ordered = op->rwordered();

  // discard due to cluster full transition?  (we discard any op that
  // originates before the cluster or pool is marked full; the client
  // will resend after the full flag is removed or if they expect the
  // op to succeed despite being full).  The except is FULL_FORCE and
  // FULL_TRY ops, which there is no reason to discard because they
  // bypass all full checks anyway.  If this op isn't write or
  // read-ordered, we skip.
  // FIXME: we exclude mds writes for now.
  // 普通有序请求若早于最近一次写满标记则丢弃，等待客户端更新地图重发。
  if (write_ordered && !(m->get_source().is_mds() ||
			 m->has_flag(CEPH_OSD_FLAG_FULL_TRY) ||
			 m->has_flag(CEPH_OSD_FLAG_FULL_FORCE)) &&
      info.history.last_epoch_marked_full > m->get_map_epoch()) {
    dout(10) << __func__ << " discarding op sent before full " << m << " "
	     << *m << dendl;
    return;
  }
  // mds should have stopped writing before this point.
  // We can't allow OSD to become non-startable even if mds
  // could be writing as part of file removals.
  // 本地容量保护生效时仅显式尝试写可继续走后续检查。
  if (write_ordered && osd->check_failsafe_full(get_dpp()) &&
      !m->has_flag(CEPH_OSD_FLAG_FULL_TRY)) {
    dout(10) << __func__ << " fail-safe full check failed, dropping request." << dendl;
    return;
  }
  int64_t poolid = get_pgid().pool();
  const pg_pool_t *pi = get_osdmap()->get_pg_pool(poolid);
  // 当前地图已找不到池时不能再引用其策略。
  if (!pi) {
    return;
  }
  if (pi->has_flag(pg_pool_t::FLAG_EIO)) {
    // drop op on the floor; the client will handle returning EIO
    // 能自行识别池错误的客户端由地图获知状态，旧客户端直接收到错误。
    if (m->has_flag(CEPH_OSD_FLAG_SUPPORTSPOOLEIO)) {
      dout(10) << __func__ << " discarding op due to pool EIO flag" << dendl;
    } else {
      dout(10) << __func__ << " replying EIO due to pool EIO flag" << dendl;
      osd->reply_op_error(op, -EIO);
    }
    return;
  }
  // Must come before the clone write check, which lets pool migration
  // copies through.
  // 只允许 OSD 发起带池迁移语义的复制。
  if (!sent_by_osd(op) && is_pool_migration_copy_from(m)) {
    dout(10) << __func__ << " rejecting pool migration copy_from from "
             << m->get_source() << ": " << *m << dendl;
    osd->reply_op_error(op, -EPERM);
    return;
  }

  if (op->may_write()) {

    // invalid?
    // 写目标通常必须是头对象，写克隆时逐项验证迁移复制标志。
    if (m->get_snapid() != CEPH_NOSNAP) {
      // writes to clones are invalid, except for a copy_from op used by
      // pool migration to migrate clones
      for (auto&& osd_op: m->ops) {
        if ((osd_op.op.op != CEPH_OSD_OP_COPY_FROM) ||
             ((osd_op.op.op == CEPH_OSD_OP_COPY_FROM) &&
	    !(osd_op.op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION))) {
          dout(20) << __func__ << ": write to clone not valid " << *m << dendl;
          osd->reply_op_error(op, -EINVAL);
          return;
	}
      }
    }

    // too big?
    // 配置以兆字节为单位，左移二十位后与请求数据字节数比较。
    if (cct->_conf->osd_max_write_size &&
        m->get_data_len() > cct->_conf->osd_max_write_size << 20) {
      // journal can't hold commit!
      derr << "do_op msg data len " << m->get_data_len()
           << " > osd_max_write_size " << (cct->_conf->osd_max_write_size << 20)
           << " on " << *m << dendl;
      osd->reply_op_error(op, -OSD_WRITETOOBIG);
      return;
    }
  }

  dout(10) << "do_op " << *m
	   << (op->may_write() ? " may_write" : "")
	   << (op->may_read() ? " may_read" : "")
	   << (op->may_cache() ? " may_cache" : "")
	   << " -> " << (write_ordered ? "write-ordered" : "read-ordered")
	   << " flags " << ceph_osd_flag_string(m->get_flags())
	   << dendl;

  // missing object?
  // 先检查头对象，后续解析快照还要检查实际命中的克隆。
  if (is_unreadable_object(head)) {
    // 副本缺失相关对象时直接要求重试，不在这里等待主分片恢复。
    if (!is_primary() && is_missing_any_head_or_clone_of(head)) {
      dout(10) << __func__ <<  "possibly missing clone object " << head
               << " on this replica, bouncing to primary" << dendl;
      osd->logger->inc(l_osd_replica_read_redirect_missing);
      osd->reply_op_error(op, -EAGAIN);
      return;
    }
    // 能通知客户端退避时仍尝试推动恢复，否则由 PG 留存请求。
    if (can_backoff &&
	(g_conf()->osd_backoff_on_degraded ||
	 (g_conf()->osd_backoff_on_unfound &&
	  recovery_state.get_missing_loc().is_unfound(head)))) {
      add_backoff(session, head, head);
      maybe_kick_recovery(head);
    } else {
      wait_for_unreadable_object(head, op);
    }
    return;
  }

  // Missing direct read (EC version)
  // 直读需要本地分片可用，整体可读仍可能缺少这一片。
  if (m->has_flag(CEPH_OSD_FLAG_EC_DIRECT_READ) &&
      get_local_missing().is_missing(head)) {
    dout(20) << __func__ << ": oid=" << head << " missing in direct read" << dendl;
    osd->reply_op_error(op, -EAGAIN);
    return;
  }

  // Older clients send a whole op to one shard when each read is within a
  // chunk, even when the chunks belong to different shards.
  if (m->has_flag(CEPH_OSD_FLAG_EC_DIRECT_READ)) {
    // 进一步由后端核对子操作能否直接读取。
    int r = pgbackend->check_direct_read(m->ops);
    if (r < 0) {
      dout(4) << __func__ << ": direct read of data that is not this shard's "
              << *m << dendl;
      osd->reply_op_error(op, r);
      return;
    }
  }

  // 按写排序的操作还要等冗余恢复和清洗冲突解除。
  if (write_ordered) {
    // degraded object?
    if (is_degraded_or_backfilling_object(head)) {
      // 退化时按会话能力选择客户端退避或服务端排队。
      if (can_backoff && g_conf()->osd_backoff_on_degraded) {
        add_backoff(session, head, head);
        maybe_kick_recovery(head);
      } else {
        wait_for_degraded_object(head, op);
      }
      return;
    }

    // 正在清洗的范围暂存有序请求，避免改变本轮比较的数据。
    if (m_scrubber->write_blocked_by_scrub(head)) {
      dout(20) << __func__ << ": waiting for scrub" << dendl;
      waiting_for_scrub.push_back(op);
      op->mark_delayed("waiting for scrub");
      return;
    }
    // 重新入队的请求仍须遵守当前读租约状态。
    if (!check_laggy_requeue(op)) {
      return;
    }

    // 前序写若在等不可读快照，后来写也要按同一克隆排队。
    if (auto blocked_iter = objects_blocked_on_unreadable_snap.find(head);
	blocked_iter != std::end(objects_blocked_on_unreadable_snap)) {
      hobject_t to_wait_on(head);
      to_wait_on.snap = blocked_iter->second;
      wait_for_unreadable_object(to_wait_on, op);
      return;
    }

    // blocked on snap?
    // 退化克隆的等待条件严于本地可读，使用独立的恢复队列。
    if (auto blocked_iter = objects_blocked_on_degraded_snap.find(head);
	blocked_iter != std::end(objects_blocked_on_degraded_snap)) {
      hobject_t to_wait_on(head);
      to_wait_on.snap = blocked_iter->second;
      wait_for_degraded_object(to_wait_on, op);
      return;
    }
    // 回滚所需克隆仍在提升时跟随该克隆等待。
    if (auto blocked_snap_promote_iter = objects_blocked_on_snap_promotion.find(head);
	blocked_snap_promote_iter != std::end(objects_blocked_on_snap_promotion)) {
      wait_for_blocked_object(blocked_snap_promote_iter->second->obs.oi.soid, op);
      return;
    }
    // 同一头对象已有写被缓存容量挡住时保持先后顺序。
    if (objects_blocked_on_cache_full.count(head)) {
      block_write_on_full_cache(head, op);
      return;
    }
  }

  // dup/resent?
  // 可能修改对象或缓存的请求先查重，命中后不再执行任何子操作。
  if (op->may_write() || op->may_cache()) {
    // warning: we will get back *a* request for this reqid, but not
    // necessarily the most recent.  this happens with flush and
    // promote ops, but we can't possible have both in our log where
    // the original request is still not stable on disk, so for our
    // purposes here it doesn't matter which one we get.
    // 刷回或提升可携带旧请求号，这里拿到的是匹配记录的版本，未必是最新版本。
    eversion_t version;
    // 客户端可见版本与内部纪元序号分开保存，复制对象时二者可以不同。
    version_t user_version;
    int return_code = 0;
    // 各子操作的历史返回项用于重建允许逐项返回的应答。
    vector<pg_log_op_return_item_t> op_returns;
    // 按请求号先查预记日志，再查恢复状态维护的 PG 日志。
    bool got = check_in_progress_op(
      m->get_reqid(), &version, &user_version, &return_code, &op_returns);
    // 查到旧记录后只选择回复或等待，不能继续走新写路径。
    if (got) {
      dout(3) << __func__ << " dup " << m->get_reqid()
	      << " version " << version << dendl;
      // 只有截至该版本的相关复制都已提交，才能直接重放原结果。
      if (already_complete(version)) {
	osd->reply_op_error(op, return_code, version, user_version, op_returns);
      } else {
	dout(10) << " waiting for " << version << " to commit" << dendl;
        // always queue ondisk waiters, so that we can requeue if needed
	// 以内部版本聚合重试，分别保存每个请求应看到的版本、状态和返回向量。
	waiting_for_ondisk[version].emplace_back(op, user_version, return_code,
						 op_returns);
	op->mark_delayed("waiting for ondisk");
      }
      // 两种命中情况都在建立对象上下文之前结束本轮分派。
      return;
    }
  }

  // pool migration
  // 未命中旧请求时才按当前迁移能力决定新操作去向。
  if (pi->is_migrating() &&
      !op->has_features(CEPH_FEATUREMASK_POOL_MIGRATION)) {
    // a client that can't follow the migration; the mons and OSDs
    // refuse connections from these while a migration is active
    osd->reply_op_error(op, -EIO);
    return;
  }
  if (pi->is_migration_src()) {
    // 快照按头对象判断是否越过迁移水位，避免同组对象分向两池。
    bool migrated = m->get_hobj().is_snap() ?
                    m->get_hobj().get_head() < pool_migration_watermark.get_head() :
                    m->get_hobj() < pool_migration_watermark;
    // 副本不能替主分片确认重定向水位，要求客户端重试。
    if (migrated && !is_primary()) {
      // A replica doesn't track which watermark advances have committed:
      // bounce the read to the primary, which only hands out committed ones.
      dout(20) << __func__ << ": object " << m->get_hobj()
               << " has been migrated, returning EAGAIN to send the read"
               << " to the primary" << dendl;
      osd->reply_op_error(op, -EAGAIN);
      return;
    }
    if (migrated && !pool_migration_uncommitted_watermarks.empty()) {
      // The delete that moved the watermark past this object has not
      // committed: wait for it; see pool_migration_uncommitted_watermarks.
      // 最早尚未提交的删除界定了目前可安全重定向的边界。
      const hobject_t &lowest = pool_migration_uncommitted_watermarks.begin()->second;
      bool uncommitted = m->get_hobj().is_snap() ?
                         m->get_hobj().get_head() >= lowest.get_head() :
                         m->get_hobj() >= lowest;
      if (uncommitted) {
        dout(20) << __func__ << ": object " << m->get_hobj()
                 << " waiting for source delete of " << lowest
                 << " to commit before redirecting" << dendl;
        // 待源端删除提交再判断归属，避免请求过早到达目标池。
        waiting_for_pool_migration_commit.push_back(op);
        op->mark_delayed("waiting for pool migration delete to commit");
        return;
      }
    }
    if (migrated) {
      // object has been migrated to the target pool - request
      // Op is redirected and provide client with updated
      // migration watermark, leaving out any uncommitted advance: the client
      // sends later ops below it straight to the target pool.
      // 重定向只携带已提交的水位，不能暴露尚在途的迁移进度。
      const hobject_t &committed_watermark =
        pool_migration_uncommitted_watermarks.empty() ?
          pool_migration_watermark :
          pool_migration_uncommitted_watermarks.begin()->second;
      dout(20) << __func__ << ": object " << m->get_hobj()
	       << " has been migrated to pool " << *pi->migration_target
               << " watermark " << committed_watermark << dendl;
      auto m = op->get_req<MOSDOp>();
      int flags = m->get_flags() & (CEPH_OSD_FLAG_ACK|CEPH_OSD_FLAG_ONDISK);
      MOSDOpReply *reply = new MOSDOpReply(m, -ENOENT, get_osdmap_epoch(),
                                       flags, false);
      request_redirect_t redir(m->get_object_locator(),
			       *pool.info.migration_target,
			       committed_watermark);
      reply->set_redirect(redir);
      m->get_connection()->send_message(reply);
      return;
    }
  }

  // 头对象迁移期间暂缓普通快照请求，保留迁移取数通道。
  if (m->get_hobj().is_snap() && pool_migrations_in_flight.count(head)) {
    bool is_migration_copy = false;
    for (auto&& osd_op : m->ops) {
      if (osd_op.op.op == CEPH_OSD_OP_COPY_GET) {
        is_migration_copy = true;
        break;
      }
    }
    if (!is_migration_copy) {
      dout(20) << __func__ << " delaying op to snap " << m->get_hobj()
               << " while HEAD is being migrated " << dendl;
      wait_for_degraded_object(m->get_hobj(), op);
      return;
    }
  }

  if (cct->_conf->bluestore_debug_inject_read_err &&
      op->may_write() &&
      pool.info.is_erasure() &&
      ECInject::test_write_error0(m->get_hobj(), m->get_reqid())) {
    // Fail retried write with error
    dout(0) << __func__ << " Error inject - Fail retried write with EINVAL" << dendl;
    osd->reply_op_error(op, -EINVAL);
    return;
  }

  ObjectContextRef obc;
  // 可写请求允许为尚不存在的对象建立上下文。
  bool can_create = op->may_write();
  hobject_t missing_oid;

  // kludge around the fact that LIST_SNAPS sets CEPH_SNAPDIR for LIST_SNAPS
  // 快照目录借用头对象定位，后面仍按原快照号校验子操作。
  const hobject_t& oid =
    m->get_snapid() == CEPH_SNAPDIR ? head : m->get_hobj();

  // make sure LIST_SNAPS is on CEPH_SNAPDIR and nothing else
  // 逐项验证列快照操作与特殊目录编号必须配对。
  for (vector<OSDOp>::iterator p = m->ops.begin(); p != m->ops.end(); ++p) {
    OSDOp& osd_op = *p;

    if (osd_op.op.op == CEPH_OSD_OP_LIST_SNAPS) {
      if (m->get_snapid() != CEPH_SNAPDIR) {
	dout(10) << "LIST_SNAPS with incorrect context" << dendl;
	osd->reply_op_error(op, -EINVAL);
	return;
      }
    } else {
      if (m->get_snapid() == CEPH_SNAPDIR) {
	dout(10) << "non-LIST_SNAPS on snapdir" << dendl;
	osd->reply_op_error(op, -EINVAL);
	return;
      }
    }
  }

  // io blocked on obc?
  // 刷回请求可穿过头对象阻塞，后面还要验证对应的刷回记录。
  if (!m->has_flag(CEPH_OSD_FLAG_FLUSH) &&
      maybe_await_blocked_head(oid, op)) {
    return;
  }

  if (!is_primary()) {
    // 副本在取对象前检查能否提供一致读，有冲突时回退重试。
    if (!recovery_state.can_serve_read(oid)) {
      std::string_view storage_object = "replica";
      if (pool.info.is_erasure()) {
        storage_object = "shard";
      }
      dout(20) << __func__
               << ": unstable write on " << storage_object
               << ", bouncing to primary "
	       << *m << dendl;
      osd->logger->inc(l_osd_replica_read_redirect_conflict);
      osd->reply_op_error(op, -EAGAIN);
      return;
    }
    dout(20) << __func__ << ": serving read on oid " << oid
             << dendl;
    osd->logger->inc(l_osd_replica_read_served);
  }

  // 按快照映射策略解析实际对象，并单独带回需要恢复的对象号。
  int r = find_object_context(
    oid, &obc, can_create,
    m->has_flag(CEPH_OSD_FLAG_MAP_SNAP_CLONE),
    &missing_oid);

  // LIST_SNAPS needs the ssc too
  // 列快照需要快照集，即使上下文尚未关联也要补取。
  if (obc &&
      m->get_snapid() == CEPH_SNAPDIR &&
      !obc->ssc) {
    obc->ssc = get_snapset_context(oid, true);
  }

  // 主分片可等待缺失克隆恢复，副本保留错误交给后续分支。
  if (r == -EAGAIN) {
    // If we're not the primary of this OSD, we just return -EAGAIN. Otherwise,
    // we have to wait for the object.
    if (is_primary()) {
      // Missing the specific snap we need; requeue and wait for recovery.
      // Normally only happens on a read/cache, but can be a pool migration write.
      ceph_assert(!op->may_write() || m->has_flag(CEPH_OSD_FLAG_MAP_SNAP_CLONE));
      wait_for_unreadable_object(missing_oid, op);
      return;
    }
  } else if (r == 0) {
    // 解析成功仍须检查实际对象，头对象可读不能替代克隆检查。
    if (is_unreadable_object(obc->obs.oi.soid)) {
      dout(10) << __func__ << ": clone " << obc->obs.oi.soid
	       << " is unreadable, waiting" << dendl;
      wait_for_unreadable_object(obc->obs.oi.soid, op);
      return;
    }

    // degraded object?  (the check above was for head; this could be a clone)
    // 有序操作若命中退化克隆还须等其恢复。
    if (write_ordered &&
	obc->obs.oi.soid.snap != CEPH_NOSNAP &&
	is_degraded_or_backfilling_object(obc->obs.oi.soid)) {
      dout(10) << __func__ << ": clone " << obc->obs.oi.soid
	       << " is degraded, waiting" << dendl;
      wait_for_degraded_object(obc->obs.oi.soid, op);
      return;
    }
  }

  bool in_hit_set = false;
  // 先查询本轮之前的命中情况，再插入此次访问。
  if (hit_set) {
    if (obc.get()) {
      if (obc->obs.oi.soid != hobject_t() && hit_set->contains(obc->obs.oi.soid))
	in_hit_set = true;
    } else {
      if (missing_oid != hobject_t() && hit_set->contains(missing_oid))
        in_hit_set = true;
    }
    // 重排同一请求不应重复插入或再次触发轮换。
    if (!op->hitset_inserted) {
      hit_set->insert(oid);
      op->hitset_inserted = true;
      // 命中集已满或达到按接收时间判断的周期就持久化。
      if (hit_set->is_full() ||
          hit_set_start_stamp + pool.info.hit_set_period <= m->get_recv_stamp()) {
        hit_set_persist();
      }
    }
  }

  if (agent_state) {
    // 缓存代理调整模式时可能已接管当前请求。
    if (agent_choose_mode(false, op))
      return;
  }

  if (obc.get() && obc->obs.exists) {
    // 分块引用计算依赖相邻克隆，缺失时先等待恢复。
    if (recover_adjacent_clones(obc, op)) {
      return;
    }
    // 清单可能把请求转交给重定向或分块代理。
    if (maybe_handle_manifest(op,
			       write_ordered,
			       obc))
    return;
  }

  // 缓存层可能接管未命中请求，之后才决定是否回复对象不存在。
  if (maybe_handle_cache(op,
			 write_ordered,
			 obc,
			 r,
			 missing_oid,
			 false,
			 in_hit_set))
    return;

  // 已有上下文的不存在结果留到取锁后再处理。
  if (r && (r != -ENOENT || !obc)) {
    // copy the reqids for copy get on ENOENT
    if (r == -ENOENT) {
      for (auto&& osd_op: m->ops) {
        // 复制取数即使未找到对象也要返回专用的缺失信息。
        if (osd_op.op.op == CEPH_OSD_OP_COPY_GET) {
          fill_in_copy_get_noent(op, oid, osd_op);
          return;
        }
      }

      // Pool migration clone copy-from: the ENOENT from find_object_context
      // via the map_snapid_to_clone path means the target's head snapset does
      // not list this clone. That happens when finish_copyfrom already pruned
      // the clone from the snapset during head migration (because all of the
      // clone's snaps were in removed_snaps_queue at that time). The clone
      // does not need to be written to the target; reply with success so the
      // source advances its migration watermark.
      if (m->has_flag(CEPH_OSD_FLAG_MAP_SNAP_CLONE) && oid.is_snap()) {
        for (auto&& osd_op : m->ops) {
          if (osd_op.op.op == CEPH_OSD_OP_COPY_FROM &&
              (osd_op.op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION)) {
            SnapSetContext *hssc = get_snapset_context(head, false);
            if (hssc && hssc->exists) {
              // 区分快照集尚未覆盖该编号和已覆盖但克隆已被裁剪。
              bool snapset_covers_clone = (hssc->snapset.seq >= oid.snap);
              bool in_snapset = std::find(hssc->snapset.clones.begin(),
                                          hssc->snapset.clones.end(),
                                          oid.snap) != hssc->snapset.clones.end();
              put_snapset_context(hssc);
              // 已裁剪的克隆按迁移完成回复，避免重试把它重新创建。
              if (snapset_covers_clone && !in_snapset) {
                dout(20) << __func__ << " pool migration clone " << oid
                         << " already pruned from head snapset, replying success"
                         << dendl;
                osd->reply_op_error(op, 0);
                return;
              }
            } else {
              // Head doesn't exist on the target at all as all clones
              // were pruned from the snapset.
              if (hssc) put_snapset_context(hssc);
              const pg_pool_t *tpi = get_osdmap()->get_pg_pool(
                                       info.pgid.pgid.pool());
              // 目标池连头快照集都已不存在时同样允许这次迁移复制结束。
              if (tpi && tpi->is_migration_target()) {
                dout(20) << __func__ << " pool migration clone " << oid
                         << " pruned (head removed during migration), replying success"
                         << dendl;
                osd->reply_op_error(op, 0);
                return;
              }
            }
            break;
          }
        }
      }
    }
    dout(20) << __func__ << ": find_object_context got error " << r << dendl;
    // 支持错误日志的写请求先记录失败，其他操作直接回复。
    if (op->may_write() &&
	get_osdmap()->require_osd_release >= ceph_release_t::kraken) {
      record_write_error(op, oid, nullptr, r);
    } else {
      osd->reply_op_error(op, r);
    }
    return;
  }

  // make sure locator is consistent
  object_locator_t oloc(obc->obs.oi.soid);
  if (m->get_object_locator() != oloc) {
    dout(10) << " provided locator " << m->get_object_locator()
	     << " != object's " << obc->obs.oi.soid << dendl;
    osd->clog->warn() << "bad locator " << m->get_object_locator()
		     << " on object " << oloc
		      << " op " << *m;
  }

  // io blocked on obc?
  // 解析到的实际对象也可能被阻塞，普通请求在其名下等待。
  if (obc->is_blocked() &&
      !m->has_flag(CEPH_OSD_FLAG_FLUSH)) {
    wait_for_blocked_object(obc->obs.oi.soid, op);
    return;
  }

  dout(25) << __func__ << " oi " << obc->obs.oi << dendl;

  // 绑定请求号、消息内的子操作数组和实际对象，供重入时复用。
  OpContext *ctx = new OpContext(op, m->get_reqid(), &m->ops, obc, this);

  // 仅当前协程的请求可以登记为待恢复上下文。
  if (coro_op_in_flight && op == active_coro_op) {
    active_coro_ctx = ctx;
  }

  // 显式跳锁和刷回是两条特殊路径，普通请求才向锁管理器取锁。
  if (m->has_flag(CEPH_OSD_FLAG_SKIPRWLOCKS)) {
    dout(20) << __func__ << ": skipping rw locks" << dendl;
  } else if (m->get_flags() & CEPH_OSD_FLAG_FLUSH) {
    dout(20) << __func__ << ": part of flush, will ignore write lock" << dendl;

    // verify there is in fact a flush in progress
    // FIXME: we could make this a stronger test.
    // 刷回绕过常规锁之前必须有对应在途记录，否则释放上下文并回错。
    map<hobject_t,FlushOpRef>::iterator p = flush_ops.find(obc->obs.oi.soid);
    if (p == flush_ops.end()) {
      dout(10) << __func__ << " no flush in progress, aborting" << dendl;
      reply_ctx(ctx, -EINVAL);
      return;
    }
  // 取锁失败时请求已交给等待队列，本次上下文不再复用。
  } else if (!get_rw_locks(write_ordered, ctx)) {
    dout(20) << __func__ << " waiting for rw locks " << dendl;
    op->mark_delayed("waiting for rw locks");
    close_op_ctx(ctx);
    return;
  }
  dout(20) << __func__ << " obc " << *obc << dendl;

  // 取锁后处理先前保留的查找错误，按协议决定是否保存子操作结果。
  if (r) {
    dout(20) << __func__ << " returned an error: " << r << dendl;
    if (op->may_write() &&
	get_osdmap()->require_osd_release >= ceph_release_t::kraken) {
      record_write_error(op, oid, nullptr, r,
			 ctx->op->allows_returnvec() ? ctx : nullptr);
    } else {
      osd->reply_op_error(op, r);
    }
    // 错误日志另有提交上下文，这里可以释放原对象锁。
    close_op_ctx(ctx);
    return;
  }

  if (m->has_flag(CEPH_OSD_FLAG_IGNORE_CACHE)) {
    ctx->ignore_cache = true;
  }

  // 已标丢失的对象不能作为读源，即使请求同时包含写。
  if ((op->may_read()) && (obc->obs.oi.is_lost())) {
    // This object is lost. Reading from it returns an error.
    dout(20) << __func__ << ": object " << obc->obs.oi.soid
	     << " is lost" << dendl;
    reply_ctx(ctx, -ENFILE);
    return;
  }
  // 纯读将白化对象视为不存在，列快照目录仍可查看其快照集。
  if (!op->may_write() &&
      !op->may_cache() &&
      (!obc->obs.exists ||
       ((m->get_snapid() != CEPH_SNAPDIR) &&
	obc->obs.oi.is_whiteout()))) {
    for (auto&& osd_op: m->ops) {
      if (osd_op.op.op == CEPH_OSD_OP_COPY_GET) {
        // 专用缺失应答已发送，只清理上下文以免重复回复。
        fill_in_copy_get_noent(op, oid, osd_op);
        close_op_ctx(ctx);
        return;
      }
    }
    reply_ctx(ctx, -ENOENT);
    return;
  }

  op->mark_started();

  // 执行可能同步释放上下文，也可能转交异步读或复制回调。
  execute_ctx(ctx);
  utime_t prepare_latency = ceph_clock_now();
  prepare_latency -= op->get_dequeued_time();
  osd->logger->tinc(l_osd_op_prepare_lat, prepare_latency);
  if (op->may_read() && op->may_write()) {
    osd->logger->tinc(l_osd_op_rw_prepare_lat, prepare_latency);
  } else if (op->may_read()) {
    osd->logger->tinc(l_osd_op_r_prepare_lat, prepare_latency);
  } else if (op->may_write() || op->may_cache()) {
    osd->logger->tinc(l_osd_op_w_prepare_lat, prepare_latency);
  }

  // force recovery of the oldest missing object if too many logs
  // 请求准备后检查积压日志是否需要推动最早缺失对象恢复。
  maybe_force_recovery();
}

/** do_op - do an op
 * pg lock will be held (if multithreaded)
 * osd_lock NOT held.
 */
// 完成消息解码后选择普通调用或可挂起的对象类调用。
void PrimaryLogPG::do_op(OpRequestRef& op, ThreadPool::TPHandle *handle)
{
  FUNCTRACE(cct);
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);
  // 延迟解码改变了请求描述，清掉旧描述和原始载荷。
  if (m->finish_decode()) {
    op->reset_desc();
    // 已解码的字段由消息对象保存，原始载荷不必继续占用空间。
    m->clear_payload();
  }

  // 已有协程占用 PG 的活动上下文时，后来请求统一等它退出。
  if (coro_op_in_flight) {
    dout(20) << __func__ << ": coroutine op in flight, queuing " << op << dendl;
    waiting_for_coro_op.push_back(op);
    return;
  }

  dout(20) << __func__ << ": op " << *m << dendl;

  if (should_use_coroutine(m)) {
    dout(20) << __func__ << ": spawning a coroutine for EC optimized CALL op" << dendl;
    // 先固定活动请求的强引用，协程入口随后才能使用裸指针。
    coro_op_in_flight = true;
    active_coro_op = op;
    OpRequest* op_raw = op.get();

    // Spawn a coroutine to handle the message
    // 协程入口捕获裸指针，其外部寿命由活动请求引用维持。
    auto resumer = std::make_shared<resume_token_t>(
      [this, op_raw](yield_token_t& yield) {
        // 把挂起和恢复句柄交给可能发起异步读的对象类操作。
        op_raw->coro_handles.emplace(CoroHandles{ yield, coro_resumer });
        {
          const OpRequestRef op_ref(op_raw);
          // Coroutine, handle is not valid here.
          // 协程跨挂起点执行，不携带原工作线程句柄。
          do_op_impl(op_ref, nullptr);
        }

        // Reads of the op that went async run it again when they
        // complete. It must run again here, where a sync read (a CALL's
        // cls_cxx_read) can yield; outside this coroutine one fails. An
        // op before the CALL, such as a CHECKSUM, can start the async
        // read before the CALL runs, so wait whether or not the op has
        // made a sync read yet.
        // 一次续跑仍可能产生下一批读，直到上下文关闭或读取完成。
        while (active_coro_ctx &&
               !active_coro_ctx->async_reads_complete()) {
          dout(20) << "do_op: coroutine op waits for its async reads"
                   << dendl;
          // 挂起前标明正在等读，使批次回调能选对恢复入口。
          coro_awaits_reads = true;
          yield();
          coro_awaits_reads = false;
          // 恢复后在协程栈上重进执行，消费本轮读取结果。
          execute_ctx(active_coro_ctx);
        }

        // Cleanup
        on_coroutine_complete();
      });

    // 首次启动前保存恢复句柄，供读完成和取消路径访问。
    coro_resumer = std::move(resumer);

    // Startup the coroutine. It may finish within this call; then the
    // reference resume_coroutine() holds releases it from out here.
    // 恢复执行可能同步结束并清理协程成员。
    resume_coroutine(coro_resumer);
  } else {
    // Handle the message directly in the current thread
    // 普通请求直接在当前线程上完成准备。
    do_op_impl(op, handle);
  }
}

// 释放协程槽位后再把等待请求交回调度器。
void PrimaryLogPG::on_coroutine_complete()
{
  ceph_assert(coro_op_in_flight);
  coro_resumer = nullptr;
  coro_op_in_flight = false;
  // the handles point into this coroutine's stack, which is freed once
  // it returns; the op's OpContext that runs again outside it (after an
  // async read) must not find them and yield
  if (active_coro_op) {
    // 先解除请求对协程句柄的引用。
    active_coro_op->coro_handles.reset();
  }
  active_coro_op = nullptr;

  if (active_coro_ctx) {
    dout(20) << __func__ << ": Warning - OpContext not cleaned up normally" << dendl;
    // 这里只断开活动指针，已移交的上下文由其完成路径回收。
    active_coro_ctx = nullptr;
  }

  if (!waiting_for_coro_op.empty()) {
    dout(20) << __func__ << ": requeuing " << waiting_for_coro_op.size() << " ops" << dendl;
    // 重新检查排队期间可能变化的地图、租约和对象状态。
    requeue_ops(waiting_for_coro_op, OpWaitingList::CORO);
  }
}

// 在普通对象路径前区分重定向、分块代理和需要本地提升的清单。
PrimaryLogPG::cache_result_t PrimaryLogPG::maybe_handle_manifest_detail(
  OpRequestRef op,
  bool write_ordered,
  ObjectContextRef obc)
{
  // 缺少上下文或没有清单时继续本地处理。
  if (!obc) {
    dout(20) << __func__ << ": no obc " << dendl;
    return cache_result_t::NOOP;
  }

  if (!obc->obs.oi.has_manifest()) {
    dout(20) << __func__ << ": " << obc->obs.oi.soid 
	     << " is not manifest object " << dendl;
    return cache_result_t::NOOP;
  }
  // 显式绕过重定向的请求必须能直接访问清单所属对象。
  if (op->get_req<MOSDOp>()->get_flags() & CEPH_OSD_FLAG_IGNORE_REDIRECT) {
    dout(20) << __func__ << ": ignoring redirect due to flag" << dendl;
    return cache_result_t::NOOP;
  }

  // if it is write-ordered and blocked, stop now
  // 已阻塞的有序操作交回常规等待路径，避免代理越序。
  if (obc->is_blocked() && write_ordered) {
    // we're already doing something with this object
    dout(20) << __func__ << " blocked on " << obc->obs.oi.soid << dendl;
    return cache_result_t::NOOP;
  }

  vector<OSDOp> ops = op->get_req<MOSDOp>()->ops;
  // 逐项识别直接维护清单的操作，不能把它们再转发到清单目标。
  for (vector<OSDOp>::iterator p = ops.begin(); p != ops.end(); ++p) {
    OSDOp& osd_op = *p;
    ceph_osd_op& op = osd_op.op;
    if (op.op == CEPH_OSD_OP_SET_REDIRECT ||
	op.op == CEPH_OSD_OP_SET_CHUNK ||
	op.op == CEPH_OSD_OP_UNSET_MANIFEST ||
	op.op == CEPH_OSD_OP_TIER_PROMOTE ||
	op.op == CEPH_OSD_OP_TIER_FLUSH ||
	op.op == CEPH_OSD_OP_TIER_EVICT ||
	op.op == CEPH_OSD_OP_ISDIRTY) {
      return cache_result_t::NOOP;
    }
  }

  switch (obc->obs.oi.manifest.type) {
  case object_manifest_t::TYPE_REDIRECT:
    // 重定向对象上的有序读也按代理写的方式发送。
    if (op->may_write() || write_ordered) {
      do_proxy_write(op, obc);
    } else {
      // promoted object
      // 已有本地数据的普通读留在本地，否则代理到重定向目标。
      if (obc->obs.oi.size != 0) {
	return cache_result_t::NOOP;
      }
      do_proxy_read(op, obc);
    }
    return cache_result_t::HANDLED_PROXY;
  case object_manifest_t::TYPE_CHUNKED:
    {
      // in case of metadata handling ops don't need to promote chunk objects
      // 只读元数据无需把远端数据块取回。
      if (op->may_read() && !op->may_read_data() && !op->may_write()) {
        return cache_result_t::NOOP;
      }

      if (can_proxy_chunked_read(op, obc)) {
	map<hobject_t,FlushOpRef>::iterator p = flush_ops.find(obc->obs.oi.soid);
        // 正在刷回时强制分块代理读遵守写入顺序。
        if (p != flush_ops.end()) {
          do_proxy_chunked_op(op, obc->obs.oi.soid, obc, true);
          return cache_result_t::HANDLED_PROXY;
        }
	do_proxy_chunked_op(op, obc->obs.oi.soid, obc, write_ordered);
	return cache_result_t::HANDLED_PROXY;
      }

      MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
      ceph_assert(m->get_type() == CEPH_MSG_OSD_OP);
      hobject_t head = m->get_hobj();

      // Balanced/Localized reads can be sent to a replica shard
      // which cannot test if an object is degarded or backfilling
      // redirect these requests to the primary
      // 需要提升时副本只能要求重试，由主分片组织修改。
      if (!is_primary()) {
        dout(20) << __func__ << " need to redirect to primary" << dendl;
        osd->reply_op_error(op, -EAGAIN);
        return cache_result_t::REPLIED_WITH_EAGAIN;
      }

      // 提升会写本地对象，仍要遵循退化、清洗和可读性限制。
      if (is_degraded_or_backfilling_object(head)) {
	dout(20) << __func__ << ": " << head << " is degraded, waiting" << dendl;
	wait_for_degraded_object(head, op);
	return cache_result_t::BLOCKED_RECOVERY;
      }

      if (m_scrubber->write_blocked_by_scrub(head)) {
	dout(20) << __func__ << ": waiting for scrub" << dendl;
	waiting_for_scrub.push_back(op);
	op->mark_delayed("waiting for scrub");
	return cache_result_t::BLOCKED_RECOVERY;
      }
      if (!check_laggy_requeue(op)) {
	return cache_result_t::BLOCKED_RECOVERY;
      }

      // 找到首个缺失块便启动提升，本轮请求转入等待。
      for (auto& p : obc->obs.oi.manifest.chunk_map) {
	if (p.second.is_missing()) {
	  auto m = op->get_req<MOSDOp>();
	  const object_locator_t oloc = m->get_object_locator();
	  promote_object(obc, obc->obs.oi.soid, oloc, op, NULL);
	  return cache_result_t::BLOCKED_PROMOTE;
	}
      }
      return cache_result_t::NOOP;
    }
  default:
    ceph_abort_msg("unrecognized manifest type");
  }

  return cache_result_t::NOOP;
}

// 把写请求的最终结果作为独立日志复制，供相同请求号重试时查询。
void PrimaryLogPG::record_write_error(OpRequestRef op, const hobject_t &soid,
				      MOSDOpReply *orig_reply, int r,
				      OpContext *ctx_for_op_returns)
{
  dout(20) << __func__ << " r=" << r << dendl;
  ceph_assert(op->may_write());
  const osd_reqid_t &reqid = op->get_req<MOSDOp>()->get_reqid();
  mempool::osd_pglog::list<pg_log_entry_t> entries;
  // 即使对象没有变化也要分配日志版本，错误类型的记录还可携带成功空写的结果。
  entries.push_back(pg_log_entry_t(pg_log_entry_t::ERROR, soid,
				   get_next_version(), eversion_t(), 0,
				   reqid, utime_t(), r));
  // 原上下文即将释放，先把各子操作返回值复制进日志。
  if (ctx_for_op_returns) {
    entries.back().set_op_returns(*ctx_for_op_returns->ops);
    dout(20) << __func__ << " op_returns=" << entries.back().op_returns << dendl;
  }

  // 由日志复制的成功回调持有请求和待发送回复。
  struct OnComplete {
    // 由所属 PG 的复制队列驱动这次回复。
    PrimaryLogPG *pg;
    // 持有原请求，以便延迟发送时仍能找到客户端连接。
    OpRequestRef op;
    // 接管已有应答引用，取消时若未发送则随回调释放。
    boost::intrusive_ptr<MOSDOpReply> orig_reply;
    // 没有预建应答时用保存的操作结果构造回复。
    int r;
    OnComplete(
      PrimaryLogPG *pg,
      OpRequestRef op,
      MOSDOpReply *orig_reply,
      int r)
      : pg(pg), op(op),
	orig_reply(orig_reply, false /* take over ref */), r(r)
      {}
    void operator()() {
      ldpp_dout(pg, 20) << "finished " << __func__ << " r=" << r << dendl;
      auto m = op->get_req<MOSDOp>();
      // 发送前移出引用，避免消息层接管后再次释放。
      MOSDOpReply *reply = orig_reply.detach();
      // 入口查找失败时还没有现成回复，在此按请求协议补建。
      if (!reply) {
        reply = new MOSDOpReply(m, r, pg->get_osdmap_epoch(),
                                CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
                                !m->has_flag(CEPH_OSD_FLAG_RETURNVEC));
      }
      ldpp_dout(pg, 10) << " sending commit on " << *m << " " << reply << dendl;
      // 只有日志成功回调走到这里才向原连接发送结果。
      pg->osd->send_message_osd_client(reply, m->get_connection());
    }
  };

  // 日志路径使用独立锁管理器，原请求的对象锁不随这次提交转移。
  ObcLockManager lock_manager;
  // 交由日志更新协议收集本地和对端确认。
  submit_log_entries(
    entries,
    std::move(lock_manager),
    std::optional<std::function<void(void)> >(
      OnComplete(this, op, orig_reply, r)),
    op,
    r);
}

// 在缓存未命中时按池模式决定代理、重定向、提升或等待空间。
PrimaryLogPG::cache_result_t PrimaryLogPG::maybe_handle_cache_detail(
  OpRequestRef op,
  bool write_ordered,
  ObjectContextRef obc,
  int r, hobject_t missing_oid,
  bool must_promote,
  bool in_hit_set,
  ObjectContextRef *promote_obc)
{
  // return quickly if caching is not enabled
  if (pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE)
    return cache_result_t::NOOP;

  // 显式绕过缓存的对象操作不能再次进入分层代理。
  if (op &&
      op->get_req() &&
      op->get_req()->get_type() == CEPH_MSG_OSD_OP &&
      (op->get_req<MOSDOp>()->get_flags() &
       CEPH_OSD_FLAG_IGNORE_CACHE)) {
    dout(20) << __func__ << ": ignoring cache due to flag" << dendl;
    return cache_result_t::NOOP;
  }

  must_promote = must_promote || op->need_promote();

  if (obc)
    dout(25) << __func__ << " " << obc->obs.oi << " "
	     << (obc->obs.exists ? "exists" : "DNE")
	     << " missing_oid " << missing_oid
	     << " must_promote " << (int)must_promote
	     << " in_hit_set " << (int)in_hit_set
	     << dendl;
  else
    dout(25) << __func__ << " (no obc)"
	     << " missing_oid " << missing_oid
	     << " must_promote " << (int)must_promote
	     << " in_hit_set " << (int)in_hit_set
	     << dendl;

  // if it is write-ordered and blocked, stop now
  // 阻塞中的有序操作交还对象等待路径。
  if (obc.get() && obc->is_blocked() && write_ordered) {
    // we're already doing something with this object
    dout(20) << __func__ << " blocked on " << obc->obs.oi.soid << dendl;
    return cache_result_t::NOOP;
  }

  // 无可定位对象的缺失结果不能拿去向底层发起复制。
  if (r == -ENOENT && missing_oid == hobject_t()) {
    // we know this object is logically absent (e.g., an undefined clone)
    return cache_result_t::NOOP;
  }

  // 实体已在本地时让常规对象路径处理，包括白化对象。
  if (obc.get() && obc->obs.exists) {
    osd->logger->inc(l_osd_op_cache_hit);
    return cache_result_t::NOOP;
  }
  // 缓存未命中的副本要求重试，不自行组织提升。
  if (!is_primary()) {
    dout(20) << __func__ << " cache miss; ask the primary" << dendl;
    osd->reply_op_error(op, -EAGAIN);
    return cache_result_t::REPLIED_WITH_EAGAIN;
  }

  if (missing_oid == hobject_t() && obc.get()) {
    missing_oid = obc->obs.oi.soid;
  }

  auto m = op->get_req<MOSDOp>();
  const object_locator_t oloc = m->get_object_locator();

  if (op->need_skip_handle_cache()) {
    return cache_result_t::NOOP;
  }

  OpRequestRef promote_op;

  switch (pool.info.cache_mode) {
  case pg_pool_t::CACHEMODE_WRITEBACK:
    // 回写缓存已满时分开处理可代理的读与必须占用缓存的操作。
    if (agent_state &&
	agent_state->evict_mode == TierAgentState::EVICT_MODE_FULL) {
      if (!op->may_write() && !op->may_cache() &&
	  !write_ordered && !must_promote) {
	dout(20) << __func__ << " cache pool full, proxying read" << dendl;
	do_proxy_read(op);
	return cache_result_t::HANDLED_PROXY;
      }
      dout(20) << __func__ << " cache pool full, waiting" << dendl;
      block_write_on_full_cache(missing_oid, op);
      return cache_result_t::BLOCKED_FULL;
    }

    // 调用者要求本地实体时不能只把请求代理到底层。
    if (must_promote || (!hit_set && !op->need_skip_promote())) {
      promote_object(obc, missing_oid, oloc, op, promote_obc);
      return cache_result_t::BLOCKED_PROMOTE;
    }

    if (op->may_write() || op->may_cache()) {
      // 写请求先转发，是否另启提升还需检查近期写入命中条件。
      do_proxy_write(op);

      // Promote too?
      if (!op->need_skip_promote() &&
          maybe_promote(obc, missing_oid, oloc, in_hit_set,
	              pool.info.min_write_recency_for_promote,
		      OpRequestRef(),
		      promote_obc)) {
	return cache_result_t::BLOCKED_PROMOTE;
      }
      return cache_result_t::HANDLED_PROXY;
    } else {
      do_proxy_read(op);

      // Avoid duplicate promotion
      // 已有提升在途时复用当前阻塞对象，避免重复取数。
      if (obc.get() && obc->is_blocked()) {
	if (promote_obc)
	  *promote_obc = obc;
        return cache_result_t::BLOCKED_PROMOTE;
      }

      // Promote too?
      // 代理读已经发出，额外提升按读命中阈值独立决策。
      if (!op->need_skip_promote()) {
        (void)maybe_promote(obc, missing_oid, oloc, in_hit_set,
                            pool.info.min_read_recency_for_promote,
                            promote_op, promote_obc);
      }

      return cache_result_t::HANDLED_PROXY;
    }
    ceph_abort_msg("unreachable");
    return cache_result_t::NOOP;

  // 只读缓存未命中可提升读取，写则让客户端改投底层。
  case pg_pool_t::CACHEMODE_READONLY:
    // TODO: clean this case up
    if (!obc.get() && r == -ENOENT) {
      // we don't have the object and op's a read
      promote_object(obc, missing_oid, oloc, op, promote_obc);
      return cache_result_t::BLOCKED_PROMOTE;
    }
    if (!r) { // it must be a write
      do_cache_redirect(op);
      return cache_result_t::HANDLED_REDIRECT;
    }
    // crap, there was a failure of some kind
    return cache_result_t::NOOP;

  case pg_pool_t::CACHEMODE_FORWARD:
    // this mode is deprecated; proxy instead
  case pg_pool_t::CACHEMODE_PROXY:
    // 非强制提升时按写序要求选择代理写或代理读。
    if (!must_promote) {
      if (op->may_write() || op->may_cache() || write_ordered) {
	do_proxy_write(op);
	return cache_result_t::HANDLED_PROXY;
      } else {
	do_proxy_read(op);
	return cache_result_t::HANDLED_PROXY;
      }
    }
    // ugh, we're forced to promote.
    if (agent_state &&
	agent_state->evict_mode == TierAgentState::EVICT_MODE_FULL) {
      dout(20) << __func__ << " cache pool full, waiting" << dendl;
      block_write_on_full_cache(missing_oid, op);
      return cache_result_t::BLOCKED_FULL;
    }
    promote_object(obc, missing_oid, oloc, op, promote_obc);
    return cache_result_t::BLOCKED_PROMOTE;

  case pg_pool_t::CACHEMODE_READFORWARD:
    // this mode is deprecated; proxy instead
  case pg_pool_t::CACHEMODE_READPROXY:
    // Do writeback to the cache tier for writes
    // 读代理模式下写和有序读仍需本地提升。
    if (op->may_write() || write_ordered || must_promote) {
      if (agent_state &&
	  agent_state->evict_mode == TierAgentState::EVICT_MODE_FULL) {
	dout(20) << __func__ << " cache pool full, waiting" << dendl;
	block_write_on_full_cache(missing_oid, op);
	return cache_result_t::BLOCKED_FULL;
      }
      promote_object(obc, missing_oid, oloc, op, promote_obc);
      return cache_result_t::BLOCKED_PROMOTE;
    }

    // If it is a read, we can read, we need to proxy it
    do_proxy_read(op);
    return cache_result_t::HANDLED_PROXY;

  default:
    ceph_abort_msg("unrecognized cache_mode");
  }
  return cache_result_t::NOOP;
}

// 按连续命中周期和 OSD 限流共同判断是否发起提升。
bool PrimaryLogPG::maybe_promote(ObjectContextRef obc,
				 const hobject_t& missing_oid,
				 const object_locator_t& oloc,
				 bool in_hit_set,
				 uint32_t recency,
				 OpRequestRef promote_op,
				 ObjectContextRef *promote_obc)
{
  dout(20) << __func__ << " missing_oid " << missing_oid
	   << "  in_hit_set " << in_hit_set << dendl;

  // 零阈值跳过热度要求，阈值为一只看本期插入前是否命中。
  switch (recency) {
  case 0:
    break;
  case 1:
    // Check if in the current hit set
    if (in_hit_set) {
      break;
    } else {
      // not promoting
      return false;
    }
    break;
  default:
    {
      unsigned count = (int)in_hit_set;
      if (count) {
	// Check if in other hit sets
	const hobject_t& oid = obc.get() ? obc->obs.oi.soid : missing_oid;
	// 从最近归档向前数连续命中，首个空缺即终止。
	for (map<time_t,HitSetRef>::reverse_iterator itor =
	       agent_state->hit_set_map.rbegin();
	     itor != agent_state->hit_set_map.rend();
	     ++itor) {
	  if (!itor->second->contains(oid)) {
	    break;
	  }
	  ++count;
	  if (count >= recency) {
	    break;
	  }
	}
      }
      if (count >= recency) {
	break;
      }
      return false;	// not promoting
    }
    break;
  }

  // 即使热度足够也必须先通过本机提升限流。
  if (osd->promote_throttle()) {
    dout(10) << __func__ << " promote throttled" << dendl;
    return false;
  }
  promote_object(obc, missing_oid, oloc, promote_op, promote_obc);
  return true;
}

// 返回底层定位信息，由客户端重新定向请求。
void PrimaryLogPG::do_cache_redirect(OpRequestRef op)
{
  auto m = op->get_req<MOSDOp>();
  int flags = m->get_flags() & (CEPH_OSD_FLAG_ACK|CEPH_OSD_FLAG_ONDISK);
  MOSDOpReply *reply = new MOSDOpReply(m, -ENOENT, get_osdmap_epoch(),
                                       flags, false);
  request_redirect_t redir(m->get_object_locator(), pool.info.tier_of);
  reply->set_redirect(redir);
  dout(10) << "sending redirect to pool " << pool.info.tier_of << " for op "
	   << *op->get_req() << dendl;
  m->get_connection()->send_message(reply);
  return;
}

// 代理读完成通知携带对象、远程编号和发起时的重置纪元。
struct C_ProxyRead : public Context {
  PrimaryLogPGRef pg;
  // 按被代理的对象定位原请求队列。
  hobject_t oid;
  // 只接收发起时所在对等协商阶段的结果。
  epoch_t last_peering_reset;
  // 由远端提交接口返回，用于核对单次代理读。
  ceph_tid_t tid;
  // 共享代理状态使取消方和回调看到同一取消标记。
  PrimaryLogPG::ProxyReadOpRef prdop;
  utime_t start;
  C_ProxyRead(PrimaryLogPG *p, hobject_t o, epoch_t lpr,
	     const PrimaryLogPG::ProxyReadOpRef& prd)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), prdop(prd), start(ceph_clock_now())
  {}
  void finish(int r) override {
    if (prdop->canceled)
      return;
    // 锁住 PG 后才可访问代理索引和原请求队列。
    std::scoped_lock locker{*pg};
    // 等待 PG 锁期间可能被取消，锁内再次确认后才交付结果。
    if (prdop->canceled) {
      return;
    }
    if (last_peering_reset == pg->get_last_peering_reset()) {
      pg->finish_proxy_read(oid, tid, r);
      pg->osd->logger->tinc(l_osd_tier_r_lat, ceph_clock_now() - start);
    }
  }
};

// 分块读按子操作编号和区间偏移把远端数据放回原请求。
struct C_ProxyChunkRead : public Context {
  PrimaryLogPGRef pg;
  hobject_t oid;
  epoch_t last_peering_reset;
  ceph_tid_t tid;
  // 保留本次代理的输出数组及取消状态。
  PrimaryLogPG::ProxyReadOpRef prdop;
  utime_t start;
  // 单个远端读取的输出在拷入原请求后释放。
  ObjectOperation *obj_op;
  // 对应原复合请求内的子操作下标。
  int op_index = 0;
  // 本段在原对象中的字节起点。
  uint64_t req_offset = 0;
  // 持有分块映射所属的对象上下文。
  ObjectContextRef obc;
  // 首块返回时按本次请求覆盖的总字节数分配缓冲区。
  uint64_t req_total_len = 0;
  C_ProxyChunkRead(PrimaryLogPG *p, hobject_t o, epoch_t lpr,
		   const PrimaryLogPG::ProxyReadOpRef& prd)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), prdop(prd), start(ceph_clock_now()), obj_op(NULL)
  {}
  void finish(int r) override {
    if (prdop->canceled)
      return;
    std::scoped_lock locker{*pg};
    if (prdop->canceled) {
      return;
    }
    if (last_peering_reset == pg->get_last_peering_reset()) {
      if (r >= 0) {
	// 首个返回的分块为整个请求范围分配输出空间。
	if (!prdop->ops[op_index].outdata.length()) {
	  ceph_assert(req_total_len);
	  bufferlist list;
	  bufferptr bptr(req_total_len);
	  list.push_back(std::move(bptr));
	  prdop->ops[op_index].outdata.append(list);
	}
	ceph_assert(obj_op);
	uint64_t copy_offset;
	// 把对象绝对偏移换算成请求内偏移，避免按完成顺序拼接。
	if (req_offset >= prdop->ops[op_index].op.extent.offset) {
	  copy_offset = req_offset - prdop->ops[op_index].op.extent.offset;
	} else {
	  copy_offset = 0;
	}
	prdop->ops[op_index].outdata.begin(copy_offset).copy_in(
          obj_op->ops[0].outdata.length(),
          obj_op->ops[0].outdata.c_str());
      }

      // 单块只通知完成一次，最终回复由代理读汇总路径决定。
      pg->finish_proxy_read(oid, tid, r);
      pg->osd->logger->tinc(l_osd_tier_r_lat, ceph_clock_now() - start);
      if (obj_op) {
	delete obj_op;
      }
    }
  }
};

// 代理读保留客户端子操作，另向重定向目标或底层池取数。
void PrimaryLogPG::do_proxy_read(OpRequestRef op, ObjectContextRef obc)
{
  // NOTE: non-const here because the ProxyReadOp needs mutable refs to
  // stash the result in the request's OSDOp vector
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  object_locator_t oloc;
  hobject_t soid;
  /* extensible tier */
  // 有重定向清单时源对象标识和定位键都要换成目标的值。
  if (obc && obc->obs.exists && obc->obs.oi.has_manifest()) {
    switch (obc->obs.oi.manifest.type) {
      case object_manifest_t::TYPE_REDIRECT:
	  oloc = object_locator_t(obc->obs.oi.manifest.redirect_target);
	  soid = obc->obs.oi.manifest.redirect_target;
	  break;
      default:
	ceph_abort_msg("unrecognized manifest type");
    }
  } else {
  /* proxy */
    soid = m->get_hobj();
    oloc = object_locator_t(m->get_object_locator());
    oloc.pool = pool.info.tier_of;
  }
  unsigned flags = CEPH_OSD_FLAG_IGNORE_CACHE | CEPH_OSD_FLAG_IGNORE_OVERLAY;

  // pass through some original flags that make sense.
  //  - leave out redirection and balancing flags since we are
  //    already proxying through the primary
  //  - leave off read/write/exec flags that are derived from the op
  flags |= m->get_flags() & (CEPH_OSD_FLAG_RWORDERED |
			     CEPH_OSD_FLAG_ORDERSNAP |
			     CEPH_OSD_FLAG_ENFORCE_SNAPC |
			     CEPH_OSD_FLAG_MAP_SNAP_CLONE);

  dout(10) << __func__ << " Start proxy read for " << *m << dendl;

  ProxyReadOpRef prdop(std::make_shared<ProxyReadOp>(op, soid, m->ops));

  ObjectOperation obj_op;
  obj_op.dup(prdop->ops);

  if (pool.info.cache_mode == pg_pool_t::CACHEMODE_WRITEBACK &&
      (agent_state && agent_state->evict_mode != TierAgentState::EVICT_MODE_FULL)) {
    for (unsigned i = 0; i < obj_op.ops.size(); i++) {
      ceph_osd_op op = obj_op.ops[i].op;
      switch (op.op) {
	case CEPH_OSD_OP_READ:
	case CEPH_OSD_OP_SYNC_READ:
	case CEPH_OSD_OP_SPARSE_READ:
	case CEPH_OSD_OP_CHECKSUM:
	case CEPH_OSD_OP_CMPEXT:
	  op.flags = (op.flags | CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL) &
		       ~(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED | CEPH_OSD_OP_FLAG_FADVISE_NOCACHE);
      }
    }
  }

  C_ProxyRead *fin = new C_ProxyRead(this, soid, get_last_peering_reset(),
				     prdop);
  ceph_tid_t tid = osd->objecter->read(
    soid.oid, oloc, obj_op,
    m->get_snapid(), NULL,
    flags, new C_OnFinisher(fin, osd->get_objecter_finisher(get_pg_shard())),
    &prdop->user_version,
    &prdop->data_offset,
    m->get_features());
  fin->tid = tid;
  prdop->objecter_tid = tid;
  proxyread_ops[tid] = prdop;
  in_progress_proxy_ops[soid].push_back(op);
}

// 按远程编号核销代理读，同一原请求的最后一项才负责应答。
void PrimaryLogPG::finish_proxy_read(hobject_t oid, ceph_tid_t tid, int r)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;

  map<ceph_tid_t, ProxyReadOpRef>::iterator p = proxyread_ops.find(tid);
  // 已撤销、编号不符或对象不符的返回均不能消费当前请求。
  if (p == proxyread_ops.end()) {
    dout(10) << __func__ << " no proxyread_op found" << dendl;
    return;
  }
  ProxyReadOpRef prdop = p->second;
  if (tid != prdop->objecter_tid) {
    dout(10) << __func__ << " tid " << tid << " != prdop " << prdop
	     << " tid " << prdop->objecter_tid << dendl;
    return;
  }
  if (oid != prdop->soid) {
    dout(10) << __func__ << " oid " << oid << " != prdop " << prdop
	     << " soid " << prdop->soid << dendl;
    return;
  }
  // 删除单次远程操作，再核对原请求还有多少分块尚未完成。
  proxyread_ops.erase(tid);

  map<hobject_t, list<OpRequestRef>>::iterator q = in_progress_proxy_ops.find(oid);
  if (q == in_progress_proxy_ops.end()) {
    dout(10) << __func__ << " no in_progress_proxy_ops found" << dendl;
    return;
  }
  ceph_assert(q->second.size());
  list<OpRequestRef>::iterator it = std::find(q->second.begin(),
                                              q->second.end(),
					      prdop->op);
  ceph_assert(it != q->second.end());
  OpRequestRef op = *it;
  q->second.erase(it);
  if (q->second.size() == 0) {
    in_progress_proxy_ops.erase(oid);
  // 同一请求若仍在对象队列中，其他块尚未返回。
  } else if (std::find(q->second.begin(),
                       q->second.end(),
                       prdop->op) != q->second.end()) {
    /* multiple read case */
    dout(20) << __func__ << " " << oid << " is not completed  " << dendl;
    return;
  }

  osd->logger->inc(l_osd_tier_proxy_read);

  auto m = op->get_req<MOSDOp>();
  // 构造仅用于回复的上下文，带回远端用户版本和数据起点。
  OpContext *ctx = new OpContext(op, m->get_reqid(), &prdop->ops, this);
  ctx->reply = new MOSDOpReply(m, 0, get_osdmap_epoch(), 0, false);
  ctx->user_at_version = prdop->user_version;
  ctx->data_off = prdop->data_offset;
  ctx->ignore_log_op_stats = true;
  // 复用读应答逻辑处理逐项错误和消息发送。
  complete_read_ctx(r, ctx);
}

// 将仍归属于此对象的代理请求交回本地调度。
void PrimaryLogPG::kick_proxy_ops_blocked(hobject_t& soid)
{
  map<hobject_t, list<OpRequestRef>>::iterator p = in_progress_proxy_ops.find(soid);
  if (p == in_progress_proxy_ops.end())
    return;

  list<OpRequestRef>& ls = p->second;
  dout(10) << __func__ << " " << soid << " requeuing " << ls.size() << " requests" << dendl;
  requeue_ops(ls, OpWaitingList::IN_PROGRESS);
  in_progress_proxy_ops.erase(p);
}

// 取消代理读时收集远端编号，避免回调继续写入原结果。
void PrimaryLogPG::cancel_proxy_read(ProxyReadOpRef prdop,
				     vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << " " << prdop->soid << dendl;
  prdop->canceled = true;

  // cancel objecter op, if we can
  if (prdop->objecter_tid) {
    tids->push_back(prdop->objecter_tid);
    // 丢弃已收到的部分结果，重排后不能混入旧输出。
    for (uint32_t i = 0; i < prdop->ops.size(); i++) {
      prdop->ops[i].outdata.clear();
    }
    proxyread_ops.erase(prdop->objecter_tid);
    prdop->objecter_tid = 0;
  }
}

// 分别撤销代理读写，再按调用者要求处理原始请求。
void PrimaryLogPG::cancel_proxy_ops(bool requeue, vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << dendl;

  // cancel proxy reads
  map<ceph_tid_t, ProxyReadOpRef>::iterator p = proxyread_ops.begin();
  while (p != proxyread_ops.end()) {
    cancel_proxy_read((p++)->second, tids);
  }

  // cancel proxy writes
  map<ceph_tid_t, ProxyWriteOpRef>::iterator q = proxywrite_ops.begin();
  while (q != proxywrite_ops.end()) {
    cancel_proxy_write((q++)->second, tids);
  }

  // 需要重排时从按对象保存的请求列表恢复执行。
  if (requeue) {
    map<hobject_t, list<OpRequestRef>>::iterator p =
      in_progress_proxy_ops.begin();
    while (p != in_progress_proxy_ops.end()) {
      list<OpRequestRef>& ls = p->second;
      dout(10) << __func__ << " " << p->first << " requeuing " << ls.size()
	       << " requests" << dendl;
      requeue_ops(ls, OpWaitingList::IN_PROGRESS);
      in_progress_proxy_ops.erase(p++);
    }
  } else {
    in_progress_proxy_ops.clear();
  }
}

// 代理写的远端提交经此回到原 PG，取消和重置会使回调失效。
struct C_ProxyWrite_Commit : public Context {
  PrimaryLogPGRef pg;
  hobject_t oid;
  // 将远端提交限制在发起代理写时的对等协商阶段。
  epoch_t last_peering_reset;
  // 远端事务编号与客户端原请求号分别用于回调匹配和查重。
  ceph_tid_t tid;
  // 持有代理写状态，以便取消和完成共享同一份结果。
  PrimaryLogPG::ProxyWriteOpRef pwop;
  C_ProxyWrite_Commit(PrimaryLogPG *p, hobject_t o, epoch_t lpr,
	              const PrimaryLogPG::ProxyWriteOpRef& pw)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), pwop(pw)
  {}
  void finish(int r) override {
    if (pwop->canceled)
      return;
    // 取得 PG 锁后再决定是否可以完成原写。
    std::scoped_lock locker{*pg};
    // 锁内再次检查取消状态，避免向已经改投的请求发送旧回复。
    if (pwop->canceled) {
      return;
    }
    if (last_peering_reset == pg->get_last_peering_reset()) {
      pg->finish_proxy_write(oid, tid, r);
    }
  }
};

// 代理写保留原请求号，把远程提交结果转交给客户端。
void PrimaryLogPG::do_proxy_write(OpRequestRef op, ObjectContextRef obc)
{
  // NOTE: non-const because ProxyWriteOp takes a mutable ref
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  object_locator_t oloc;
  SnapContext snapc(m->get_snap_seq(), m->get_snaps());
  hobject_t soid;
  /* extensible tier */
  if (obc && obc->obs.exists && obc->obs.oi.has_manifest()) {
    switch (obc->obs.oi.manifest.type) {
      case object_manifest_t::TYPE_REDIRECT:
	  oloc = object_locator_t(obc->obs.oi.manifest.redirect_target);
	  soid = obc->obs.oi.manifest.redirect_target;
	  break;
      default:
	ceph_abort_msg("unrecognized manifest type");
    }
  } else {
  /* proxy */
    soid = m->get_hobj();
    oloc = object_locator_t(m->get_object_locator());
    oloc.pool = pool.info.tier_of;
  }

  // 绕过缓存和覆盖层以防循环代理，有序读仍须显式传递排序要求。
  unsigned flags = CEPH_OSD_FLAG_IGNORE_CACHE | CEPH_OSD_FLAG_IGNORE_OVERLAY;
  if (!(op->may_write() || op->may_cache())) {
    flags |= CEPH_OSD_FLAG_RWORDERED;
  }
  // 请求允许逐项返回时把能力带给实际执行写入的 PG。
  if (op->allows_returnvec()) {
    flags |= CEPH_OSD_FLAG_RETURNVEC;
  }

  dout(10) << __func__ << " Start proxy write for " << *m << dendl;

  // 远程操作使用独立副本，原请求保留到应答或取消。
  ProxyWriteOpRef pwop(std::make_shared<ProxyWriteOp>(op, soid, m->ops, m->get_reqid()));
  pwop->ctx = new OpContext(op, m->get_reqid(), &pwop->ops, this);
  pwop->mtime = m->get_mtime();

  ObjectOperation obj_op;
  obj_op.dup(pwop->ops);

  C_ProxyWrite_Commit *fin = new C_ProxyWrite_Commit(
      this, soid, get_last_peering_reset(), pwop);
  // 提交时透传原请求号供目的 PG 查重，远程事务号仅匹配此次转发。
  ceph_tid_t tid = osd->objecter->mutate(
    soid.oid, oloc, obj_op, snapc,
    ceph::real_clock::from_ceph_timespec(pwop->mtime),
    flags, new C_OnFinisher(fin, osd->get_objecter_finisher(get_pg_shard())),
    &pwop->user_version, pwop->reqid);
  fin->tid = tid;
  pwop->objecter_tid = tid;
  // 按事务号索引回调，另按对象保存待重排的原请求。
  proxywrite_ops[tid] = pwop;
  in_progress_proxy_ops[soid].push_back(op);
}

// 按子操作的读取区间拆分清单访问，一个原请求可对应多个远程读。
void PrimaryLogPG::do_proxy_chunked_op(OpRequestRef op, const hobject_t& missing_oid,
				       ObjectContextRef obc, bool write_ordered)
{
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  OSDOp *osd_op = NULL;
  for (unsigned int i = 0; i < m->ops.size(); i++) {
    osd_op = &m->ops[i];
    uint64_t cursor = osd_op->op.extent.offset;
    uint64_t op_length = osd_op->op.extent.offset + osd_op->op.extent.length;
    uint64_t chunk_length = 0, chunk_index = 0, req_len = 0;
    object_manifest_t *manifest = &obc->obs.oi.manifest;
    map <uint64_t, map<uint64_t, uint64_t>> chunk_read;

    while (cursor < op_length) {
      chunk_index = 0;
      chunk_length = 0;
      /* find the right chunk position for cursor */
      // 在分块表中找到覆盖当前游标的映射。
      for (auto &p : manifest->chunk_map) {
	if (p.first <= cursor && p.first + p.second.length > cursor) {
	  chunk_length = p.second.length;
	  chunk_index = p.first;
	  break;
	}
      }
      /* no index */
      if (!chunk_index && !chunk_length) {
	if (cursor == osd_op->op.extent.offset) {
	  OpContext *ctx = new OpContext(op, m->get_reqid(), &m->ops, this);
	  ctx->reply = new MOSDOpReply(m, 0, get_osdmap_epoch(), 0, false);
	  ctx->data_off = osd_op->op.extent.offset;
	  ctx->ignore_log_op_stats = true;
	  complete_read_ctx(0, ctx);
	}
	break;
      }
      uint64_t next_length = chunk_length;
      /* the size to read -> | op length | */
      /*		     | 	 a chunk   | */
      // 每段同时受原请求末尾和当前块末尾限制。
      if (cursor + next_length > op_length) {
	next_length = op_length - cursor;
      }
      /* the size to read -> |   op length   | */
      /*		     | 	 a chunk | */
      if (cursor + next_length > chunk_index + chunk_length) {
	next_length = chunk_index + chunk_length - cursor;
      }

      chunk_read[cursor] = {{chunk_index, next_length}};
      cursor += next_length;
    }

    req_len = cursor - osd_op->op.extent.offset;
    // 按已拆分的区间逐项发出代理读取。
    for (auto &p : chunk_read) {
      auto chunks = p.second.begin();
      dout(20) << __func__ << " chunk_index: " << chunks->first
	      << " next_length: " << chunks->second << " cursor: "
	      << p.first << dendl;
      do_proxy_chunked_read(op, obc, i, chunks->first, p.first, chunks->second, req_len, write_ordered);
    }
  }
}

// 引用更新完成后解除对象阻塞，再决定续跑还是释放原上下文。
struct RefCountCallback : public Context {
public:
  // 保存等待引用调整的原事务上下文。
  PrimaryLogPG::OpContext *ctx;
  // 通过对应子操作把完成状态传给重入的完成器。
  OSDOp& osd_op;
  // 默认取消后不重排，撤销方可显式改变决定。
  bool requeue = false;

  RefCountCallback(PrimaryLogPG::OpContext *ctx, OSDOp &osd_op)
    : ctx(ctx), osd_op(osd_op) {}
  void finish(int r) override {
    // NB: caller must already have pg->lock held
    // 调用者已持 PG 锁，先解除对象阻塞再重入或销毁上下文。
    ctx->obc->stop_block();
    ctx->pg->kick_object_context_blocked(ctx->obc);
    // 成功时重入原请求，让完成器接着安装清单。
    if (r >= 0) {
      osd_op.rval = 0;
      ctx->pg->execute_ctx(ctx);
    } else {
       // on cancel simply toss op out,
       // or requeue as requested
      // 非取消错误回给客户端，取消则按撤销时的策略重排。
      if (r != -ECANCELED) {
        if (ctx->op)
          ctx->pg->osd->reply_op_error(ctx->op, r);
      } else if (requeue) {
        if (ctx->op)
          ctx->pg->requeue_op(ctx->op, PrimaryLogPG::OpWaitingList::IN_PROGRESS);
      }
      ctx->pg->close_op_ctx(ctx);
    }
  }
  void set_requeue(bool rq) {
    requeue = rq;
  }
};

// 让重新执行的清单子操作读取之前保存的返回码。
struct SetManifestFinisher : public PrimaryLogPG::OpFinisher {
  OSDOp& osd_op;

  explicit SetManifestFinisher(OSDOp& osd_op) : osd_op(osd_op) {
  }

  int execute() override {
    return osd_op.rval;
  }
};

// 单个远程引用修改由源对象和分块偏移定位。
struct C_SetManifestRefCountDone : public Context {
  PrimaryLogPGRef pg;
  hobject_t soid;
  // 源对象内的字节偏移用作这次分块结果的键。
  uint64_t offset;
  // 发出远程更新后写回该次请求的事务编号。
  ceph_tid_t tid = 0;
  C_SetManifestRefCountDone(PrimaryLogPG *p,
    hobject_t soid, uint64_t offset) :
          pg(p), soid(soid), offset(offset) {}
  void finish(int r) override {
    if (r == -ECANCELED)
      return;
    // 由 PG 锁串行化同一清单上多个块的完成通知。
    std::scoped_lock locker{*pg};
    // 回到原 PG 汇总该偏移的引用更新结果。
    pg->finish_set_manifest_refcount(soid, r, tid, offset);
  }
};

// 内容去重的远端建块回调还须保存对等协商纪元。
struct C_SetDedupChunks : public Context {
  PrimaryLogPGRef pg;
  hobject_t oid;
  epoch_t last_peering_reset;
  ceph_tid_t tid;
  // 不同块可能乱序返回，按原偏移登记而非按返回顺序追加。
  uint64_t offset;
  
  C_SetDedupChunks(PrimaryLogPG *p, hobject_t o, epoch_t lpr, uint64_t offset)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), offset(offset)
  {}
  void finish(int r) override {
    if (r == -ECANCELED)
      return;
    std::scoped_lock locker{*pg};
    // 重置后不能用旧块结果改写新清单。
    if (last_peering_reset != pg->get_last_peering_reset()) {
      return;
    }
    pg->finish_set_dedup(oid, r, tid, offset);
  }
};

// 撤销清单操作时同时处理单次远程请求和按偏移登记的多块请求。
void PrimaryLogPG::cancel_manifest_ops(bool requeue, vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << dendl;
  auto p = manifest_ops.begin();
  while (p != manifest_ops.end()) {
    auto mop = p->second;
    // cancel objecter op, if we can
    if (mop->objecter_tid) {
      tids->push_back(mop->objecter_tid);
      mop->objecter_tid = 0;
    } else if (!mop->tids.empty()) {
      for (auto &p : mop->tids) {
	tids->push_back(p.second);
      }
    }
    // 有原请求回调时先传递重排策略，再以取消状态完成。
    if (mop->cb) {
      mop->cb->set_requeue(requeue);
      mop->cb->complete(-ECANCELED);
    }
    manifest_ops.erase(p++);
  }
}

// 跨头对象和快照克隆核对指定内容块的引用次数。
int PrimaryLogPG::get_manifest_ref_count(ObjectContextRef obc, std::string& fp_oid, OpRequestRef op) 
{
  int cnt = 0;
  // head
  for (auto &p : obc->obs.oi.manifest.chunk_map) {
    if (p.second.oid.oid.name == fp_oid) {
      cnt++;
    }
  }
  // snap
  SnapSet& ss = obc->ssc->snapset;
  const OSDMapRef& osdmap = get_osdmap();
  for (vector<snapid_t>::const_reverse_iterator p = ss.clones.rbegin();
      p != ss.clones.rend();
      ++p) {
    object_ref_delta_t refs;
    ObjectContextRef obc_l = nullptr;
    ObjectContextRef obc_g = nullptr;
    hobject_t clone_oid = obc->obs.oi.soid;
    clone_oid.snap = *p;
    // 正在裁剪的快照使这次引用统计不稳定，返回忙。
    if (osdmap->in_removed_snaps_queue(info.pgid.pgid.pool(), *p)) {
      return -EBUSY;
    }
    // 克隆不可读时先等恢复，不能按零引用继续统计。
    if (is_unreadable_object(clone_oid)) {
      dout(10) << __func__ << ": " << clone_oid
	       << " is unreadable. Need to wait for recovery" << dendl;
      wait_for_unreadable_object(clone_oid, op);
      return -EAGAIN;
    }
    ObjectContextRef clone_obc = get_object_context(clone_oid, false);
    if (!clone_obc) {
      break;
    }
    if (recover_adjacent_clones(clone_obc, op)) {
      return -EAGAIN;
    }
    get_adjacent_clones(clone_obc, obc_l, obc_g);
    clone_obc->obs.oi.manifest.calc_refs_to_inc_on_set(
      obc_g ? &(obc_g->obs.oi.manifest) : nullptr ,
      nullptr,
      refs);
    for (auto p = refs.begin(); p != refs.end(); ++p) {
      if (p->first.oid.name == fp_oid && p->second > 0) {
	cnt += p->second;
      }
    }
  }

  return cnt;
}

// 依次检查相邻克隆，返回首个需要等待的快照编号。
snapid_t PrimaryLogPG::do_recover_adjacent_clones(ObjectContextRef obc, OpRequestRef op) 
{
  ceph_assert(op);
  const SnapSet& snapset = obc->ssc->snapset;
  auto s = std::find(snapset.clones.begin(), snapset.clones.end(), obc->obs.oi.soid.snap);
  auto is_unreadable_snap = [this, obc, &snapset, op](auto iter) -> snapid_t {
    hobject_t cid = obc->obs.oi.soid;
    cid.snap = (iter == snapset.clones.end()) ? snapid_t(CEPH_NOSNAP) : *iter;
    if (is_unreadable_object(cid)) {
      dout(10) << __func__ << ": clone " << cid
	       << " is unreadable, waiting" << dendl;
      // 只为本轮发现的第一个不可读邻居排队，重试时再查另一侧。
      wait_for_unreadable_object(cid, op);
      return cid.snap;
    }
    return snapid_t();
  };
  if (s != snapset.clones.begin()) {
    snapid_t snap = is_unreadable_snap(s - 1);
    if (snap != snapid_t()) {
      return snap;
    }
  }
  if (s != snapset.clones.end()) {
    snapid_t snap = is_unreadable_snap(s + 1);
    if (snap != snapid_t()) {
      return snap;
    }
  }
  return snapid_t();
}

// 仅为需要计算分块引用差异的操作提前恢复相邻克隆。
bool PrimaryLogPG::recover_adjacent_clones(ObjectContextRef obc, OpRequestRef op)
{
  if (!obc->ssc || !obc->ssc->snapset.clones.size()) {
    return false;
  }
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  bool has_manifest_op = false;
  for (auto& osd_op : m->ops) {
    // 回滚有独立的双侧依赖检查，此处不代它排队。
    if (osd_op.op.op == CEPH_OSD_OP_ROLLBACK) {
      return false;
    } else if (osd_op.op.op == CEPH_OSD_OP_SET_CHUNK) {
      has_manifest_op = true;	
      break;
    }
  }
  if (!obc->obs.oi.manifest.is_chunked() && !has_manifest_op) {
    return false;
  }
  return do_recover_adjacent_clones(obc, op) != snapid_t();
}

// 按快照集顺序取得前一代克隆，供脏写后计算引用差异。
ObjectContextRef PrimaryLogPG::get_prev_clone_obc(ObjectContextRef obc)
{
  auto s = std::find(obc->ssc->snapset.clones.begin(), obc->ssc->snapset.clones.end(),
		    obc->obs.oi.soid.snap);
  if (s != obc->ssc->snapset.clones.begin()) {
    auto s_iter = s - 1;
    hobject_t cid = obc->obs.oi.soid;
    object_ref_delta_t refs;
    cid.snap = *s_iter;
    ObjectContextRef cobc = get_object_context(cid, false, NULL);
    ceph_assert(cobc);
    return cobc;
  }
  return nullptr;
}

// 只消费负引用差额，每次远程操作释放一个引用。
void PrimaryLogPG::dec_refcount(const hobject_t& soid, const object_ref_delta_t& refs)
{
  for (auto p = refs.begin(); p != refs.end(); ++p) {
    int dec_ref_count = p->second;
    ceph_assert(dec_ref_count < 0);
    while (dec_ref_count < 0) {
      dout(10) << __func__ << ": decrement reference on offset oid: " << p->first << dendl;
      refcount_manifest(soid, p->first, 
			refcount_t::DECREMENT_REF, NULL, std::nullopt);
      dec_ref_count++;
    }
  }
}


// 用相邻两代的清单判断某个块是否仍由快照共享。
void PrimaryLogPG::get_adjacent_clones(ObjectContextRef src_obc, 
				       ObjectContextRef& _l, ObjectContextRef& _g) 
{
  const SnapSet& snapset = src_obc->ssc->snapset;
  const object_info_t& oi = src_obc->obs.oi;

  auto get_context = [this, &oi, &snapset](auto iter)
    -> ObjectContextRef {
    hobject_t cid = oi.soid;
    // 克隆序列尾后位置代表当前头对象。
    cid.snap = (iter == snapset.clones.end()) ? snapid_t(CEPH_NOSNAP) : *iter;
    ObjectContextRef obc = get_object_context(cid, false, NULL);
    ceph_assert(obc);
    return obc;
  };

  // check adjacent clones
  auto s = std::find(snapset.clones.begin(), snapset.clones.end(), oi.soid.snap);

  // We *must* find the clone iff it's not head,
  // let s == snapset.clones.end() mean head
  ceph_assert((s == snapset.clones.end()) == oi.soid.is_head());

  if (s != snapset.clones.begin()) {
    _l = get_context(s - 1);
  }

  if (s != snapset.clones.end()) {
    _g = get_context(s + 1);
  }
}

// 设置分块前先增加新引用，旧引用延后到本地提交后释放。
bool PrimaryLogPG::inc_refcount_by_set(OpContext* ctx, object_manifest_t& set_chunk,
				       OSDOp& osd_op)
{
  object_ref_delta_t refs;
  ObjectContextRef obc_l, obc_g;
  // 取前后克隆参与计算，避免对共享块重复增减。
  get_adjacent_clones(ctx->obc, obc_l, obc_g);
  set_chunk.calc_refs_to_inc_on_set(
    obc_l ? &(obc_l->obs.oi.manifest) : nullptr,
    obc_g ? &(obc_g->obs.oi.manifest) : nullptr,
    refs);
  bool need_inc_ref = false;
  if (!refs.is_empty()) {
    ManifestOpRef mop(std::make_shared<ManifestOp>(ctx->obc, nullptr));
    for (auto c : set_chunk.chunk_map) {
      auto p = refs.find(c.second.oid);
      if (p == refs.end()) {
	continue;
      }

      int inc_ref_count = p->second;
      if (inc_ref_count > 0) {
	/*
	 * In set-chunk case, the first thing we should do is to increment
	 * the reference the targe object has prior to update object_manifest in object_info_t.
	 * So, call directly refcount_manifest.
	 */
	auto target_oid = p->first;
	auto offset = c.first;
	auto length = c.second.length;	
	auto* fin = new C_SetManifestRefCountDone(this, ctx->obs->oi.soid, offset);
	// 远程持有新引用后才能让本地清单指向该块。
	ceph_tid_t tid = refcount_manifest(ctx->obs->oi.soid, target_oid,
					    refcount_t::INCREMENT_REF, fin, std::nullopt);
	fin->tid = tid;
	mop->chunks[target_oid] = make_pair(offset, length);
	mop->num_chunks++;
	// 按源偏移保存远程编号，用于取消本批工作。
	mop->tids[offset] = tid;

	// 一批引用请求只需对源对象设置一次阻塞。
	if (!ctx->obc->is_blocked()) {
          dout(15) << fmt::format("{}: blocking object on rc: tid:{}", __func__, tid) << dendl;
	  ctx->obc->start_block();
	}
	need_inc_ref = true;
      } else if (inc_ref_count < 0) {
	hobject_t src = ctx->obs->oi.soid;
	hobject_t tgt = p->first;
	// 减引用推迟到本次提交，旧清单仍有效时不能提前释放目标。
	ctx->register_on_commit(
	    [src, tgt, this](){
	      refcount_manifest(src, tgt, refcount_t::DECREMENT_REF, NULL, std::nullopt);
	    });
      }
    }
    // 只有发出异步请求才登记原上下文和续跑回调。
    if (mop->tids.size()) {
      mop->cb = new RefCountCallback(ctx, osd_op);
      manifest_ops[ctx->obs->oi.soid] = mop;
      manifest_ops[ctx->obs->oi.soid]->op = ctx->op;
    }
  }

  return need_inc_ref;
}

// 从新清单剔除被本次脏写破坏的旧映射。
void PrimaryLogPG::update_chunk_map_by_dirty(OpContext* ctx) {
  /* 
   * We should consider two cases here: 
   *  1) just modification: This created dirty regions, but didn't update chunk_map.
   *  2) rollback: In rollback, head will be converted to the clone the rollback targets.
   *  		Also, rollback already updated chunk_map.  
   * So, we should do here is to check whether chunk_map is updated and the clean_region has dirty regions.
   * In case of the rollback, chunk_map doesn't need to be clear
   */
  for (auto &p : ctx->obs->oi.manifest.chunk_map) {
    // 以分块完整字节区间检查是否仍可沿用原引用。
    if (!ctx->clean_regions.is_clean_region(p.first, p.second.length)) {
      ctx->new_obs.oi.manifest.chunk_map.erase(p.first);
      if (ctx->new_obs.oi.manifest.chunk_map.empty()) {
	ctx->new_obs.oi.manifest.type = object_manifest_t::TYPE_NONE;
	ctx->new_obs.oi.clear_flag(object_info_t::FLAG_MANIFEST);
	ctx->delta_stats.num_objects_manifest--;
      }
    }
  }
}

// 按前一克隆与本次修改范围算出不再需要的引用。
void PrimaryLogPG::dec_refcount_by_dirty(OpContext* ctx)
{
  object_ref_delta_t refs;
  ObjectContextRef cobc = nullptr;
  ObjectContextRef obc = ctx->obc;
  // Look over previous snapshot, then figure out whether updated chunk needs to be deleted
  cobc = get_prev_clone_obc(obc);
  obc->obs.oi.manifest.calc_refs_to_drop_on_modify(
    cobc ? &cobc->obs.oi.manifest : nullptr,
    ctx->clean_regions,
    refs);
  if (!refs.is_empty()) {
    hobject_t soid = obc->obs.oi.soid;
    // 待对象修改提交后才向远端发出减引用操作。
    ctx->register_on_commit(
      [soid, this, refs](){
	dec_refcount(soid, refs);
      });
  }
}

// 删除清单时分别核算共享分块与单目标重定向的引用。
void PrimaryLogPG::dec_all_refcount_manifest(const object_info_t& oi, OpContext* ctx)
{
  ceph_assert(oi.has_manifest());
  ceph_assert(ctx->obc->ssc);

  if (oi.manifest.is_chunked()) {
    object_ref_delta_t refs;
    ObjectContextRef obc_l, obc_g, obc;
    /* in trim_object, oi and ctx can have different oid */
    obc = get_object_context(oi.soid, false, NULL);
    ceph_assert(obc);
    get_adjacent_clones(obc, obc_l, obc_g);
    oi.manifest.calc_refs_to_drop_on_removal(
      obc_l ? &(obc_l->obs.oi.manifest) : nullptr,
      obc_g ? &(obc_g->obs.oi.manifest) : nullptr,
      refs);

    if (!refs.is_empty()) {
      /* dec_refcount will use head object anyway */
      hobject_t soid = ctx->obc->obs.oi.soid;
      ctx->register_on_commit(
	[soid, this, refs](){
	  dec_refcount(soid, refs);
	});
    }
  // 重定向只有显式持有引用时才安排提交后释放。
  } else if (oi.manifest.is_redirect() &&
	     oi.test_flag(object_info_t::FLAG_REDIRECT_HAS_REFERENCE)) {
    ctx->register_on_commit(
      [oi, this](){
	refcount_manifest(oi.soid, oi.manifest.redirect_target, 
			  refcount_t::DECREMENT_REF, NULL, std::nullopt);
      });
  }
}

// 将引用增加、减少或按内容创建操作发送到目标对象所在池。
ceph_tid_t PrimaryLogPG::refcount_manifest(hobject_t src_soid, hobject_t tgt_soid, refcount_t type,
                                     Context *cb, std::optional<bufferlist> chunk)
{
  unsigned flags = CEPH_OSD_FLAG_IGNORE_CACHE | CEPH_OSD_FLAG_IGNORE_OVERLAY |
                   CEPH_OSD_FLAG_RWORDERED;

  dout(10) << __func__ << " Start refcount from " << src_soid
           << " to " << tgt_soid << dendl;

  ObjectOperation obj_op;
  bufferlist in;
  if (type == refcount_t::INCREMENT_REF) {
    cls_cas_chunk_get_ref_op call;
    call.source = src_soid.get_head();
    ::encode(call, in);
    obj_op.call("cas", "chunk_get_ref", in);
  } else if (type == refcount_t::DECREMENT_REF) {
    cls_cas_chunk_put_ref_op call;
    call.source = src_soid.get_head();
    ::encode(call, in);
    obj_op.call("cas", "chunk_put_ref", in);
  // 创建或取得引用时还要携带块数据。
  } else if (type == refcount_t::CREATE_OR_GET_REF) {
    cls_cas_chunk_create_or_get_ref_op get_call;
    get_call.source = src_soid.get_head();
    ceph_assert(chunk);
    get_call.data = std::move(*chunk);
    ::encode(get_call, in);
    obj_op.call("cas", "chunk_create_or_get_ref", in);
  } else {
    ceph_assert(0 == "unrecognized type");
  }

  Context *c = nullptr;
  if (cb) {
    c = new C_OnFinisher(cb, osd->get_objecter_finisher(get_pg_shard()));
  }

  object_locator_t oloc(tgt_soid);
  ObjectContextRef src_obc = get_object_context(src_soid, false, NULL);
  ceph_assert(src_obc);
  // 返回远程事务编号，供发起者关联完成和取消。
  auto tid = osd->objecter->mutate(
    tgt_soid.oid, oloc, obj_op, SnapContext(),
    ceph::real_clock::from_ceph_timespec(src_obc->obs.oi.mtime),
    flags, c);
  return tid;
}

// 为单个映射区间建立代理请求并记录原操作内的落点。
void PrimaryLogPG::do_proxy_chunked_read(OpRequestRef op, ObjectContextRef obc, int op_index,
					 uint64_t chunk_index, uint64_t req_offset, uint64_t req_length,
					 uint64_t req_total_len, bool write_ordered)
{
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  object_manifest_t *manifest = &obc->obs.oi.manifest;
  if (!manifest->chunk_map.count(chunk_index)) {
    return;
  }
  uint64_t chunk_length = manifest->chunk_map[chunk_index].length;
  hobject_t soid = manifest->chunk_map[chunk_index].oid;
  hobject_t ori_soid = m->get_hobj();
  object_locator_t oloc(soid);
  unsigned flags = CEPH_OSD_FLAG_IGNORE_CACHE | CEPH_OSD_FLAG_IGNORE_OVERLAY;
  // 有序读向目标传递写序约束。
  if (write_ordered) {
    flags |= CEPH_OSD_FLAG_RWORDERED;
  }

  if (!chunk_length || soid == hobject_t()) {
    return;
  }

  /* same as do_proxy_read() */
  flags |= m->get_flags() & (CEPH_OSD_FLAG_RWORDERED |
			     CEPH_OSD_FLAG_ORDERSNAP |
			     CEPH_OSD_FLAG_ENFORCE_SNAPC |
			     CEPH_OSD_FLAG_MAP_SNAP_CLONE);

  dout(10) << __func__ << " Start do chunk proxy read for " << *m
	   << " index: " << op_index << " oid: " << soid.oid.name << " req_offset: " << req_offset
	   << " req_length: " << req_length << dendl;

  ProxyReadOpRef prdop(std::make_shared<ProxyReadOp>(op, ori_soid, m->ops));

  ObjectOperation *pobj_op = new ObjectOperation;
  OSDOp &osd_op = pobj_op->add_op(m->ops[op_index].op.op);

  if (chunk_index <= req_offset) {
    osd_op.op.extent.offset = manifest->chunk_map[chunk_index].offset + req_offset - chunk_index;
  } else {
    ceph_abort_msg("chunk_index > req_offset");
  }
  osd_op.op.extent.length = req_length;

  ObjectOperation obj_op;
  obj_op.dup(pobj_op->ops);

  C_ProxyChunkRead *fin = new C_ProxyChunkRead(this, ori_soid, get_last_peering_reset(),
					       prdop);
  fin->obj_op = pobj_op;
  fin->op_index = op_index;
  fin->req_offset = req_offset;
  fin->obc = obc;
  fin->req_total_len = req_total_len;

  ceph_tid_t tid = osd->objecter->read(
    soid.oid, oloc, obj_op,
    m->get_snapid(), NULL,
    flags, new C_OnFinisher(fin, osd->get_objecter_finisher(get_pg_shard())),
    &prdop->user_version,
    &prdop->data_offset,
    m->get_features());
  fin->tid = tid;
  prdop->objecter_tid = tid;
  proxyread_ops[tid] = prdop;
  in_progress_proxy_ops[ori_soid].push_back(op);
}

// 只有支持的读取子操作且所需范围满足缺失块条件时才可代理。
bool PrimaryLogPG::can_proxy_chunked_read(OpRequestRef op, ObjectContextRef obc)
{
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  OSDOp *osd_op = NULL;
  bool ret = true;
  for (unsigned int i = 0; i < m->ops.size(); i++) {
    osd_op = &m->ops[i];
    ceph_osd_op op = osd_op->op;
    switch (op.op) {
      case CEPH_OSD_OP_READ:
      case CEPH_OSD_OP_SYNC_READ: {
	uint64_t cursor = osd_op->op.extent.offset;
	uint64_t remain = osd_op->op.extent.length;

	/* requested chunks exist in chunk_map ? */
	for (auto &p : obc->obs.oi.manifest.chunk_map) {
	  if (p.first <= cursor && p.first + p.second.length > cursor) {
	    // 遇到本地已有的块就退出整段代理选择。
	    if (!p.second.is_missing()) {
	      return false;
	    }
	    if (p.second.length >= remain) {
	      remain = 0;
	      break;
	    } else {
	      remain = remain - p.second.length;
	    }
	    cursor += p.second.length;
	  }
	}

	// 仍有请求字节没有对应映射时不能走该路径。
	if (remain) {
	  dout(20) << __func__ << " requested chunks don't exist in chunk_map " << dendl;
	  return false;
	}
	continue;
      }
      default:
	return false;
    }
  }
  return ret;
}

// 代理写按远程编号移出在途表，再向原连接发送结果。
void PrimaryLogPG::finish_proxy_write(hobject_t oid, ceph_tid_t tid, int r)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;

  map<ceph_tid_t, ProxyWriteOpRef>::iterator p = proxywrite_ops.find(tid);
  if (p == proxywrite_ops.end()) {
    dout(10) << __func__ << " no proxywrite_op found" << dendl;
    return;
  }
  ProxyWriteOpRef pwop = p->second;
  ceph_assert(tid == pwop->objecter_tid);
  ceph_assert(oid == pwop->soid);

  proxywrite_ops.erase(tid);

  map<hobject_t, list<OpRequestRef> >::iterator q = in_progress_proxy_ops.find(oid);
  if (q == in_progress_proxy_ops.end()) {
    dout(10) << __func__ << " no in_progress_proxy_ops found" << dendl;
    delete pwop->ctx;
    pwop->ctx = NULL;
    return;
  }
  list<OpRequestRef>& in_progress_op = q->second;
  ceph_assert(in_progress_op.size());
  list<OpRequestRef>::iterator it = std::find(in_progress_op.begin(),
                                              in_progress_op.end(),
					      pwop->op);
  ceph_assert(it != in_progress_op.end());
  in_progress_op.erase(it);
  // 同一操作尚有其他在途项时推迟最终应答。
  if (in_progress_op.size() == 0) {
    in_progress_proxy_ops.erase(oid);
  } else if (std::find(in_progress_op.begin(),
                        in_progress_op.end(),
                        pwop->op) != in_progress_op.end()) {
    if (pwop->ctx)
      delete pwop->ctx;
    pwop->ctx = NULL;
    dout(20) << __func__ << " " << oid << " tid " << tid
            << " in_progress_op size: "
            << in_progress_op.size() << dendl;
    return;
  }

  osd->logger->inc(l_osd_tier_proxy_write);

  auto m = pwop->op->get_req<MOSDOp>();
  ceph_assert(m != NULL);

  // 已发送提交结果的请求不再发送第二次。
  if (!pwop->sent_reply) {
    // send commit.
    ceph_assert(pwop->ctx->reply == nullptr);
    MOSDOpReply *reply = new MOSDOpReply(m, r, get_osdmap_epoch(), 0,
					 true /* we claim it below */);
    // 返回远端用户版本，当前代理 PG 没有对应的新对象日志版本。
    reply->set_reply_versions(eversion_t(), pwop->user_version);
    reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    // 将代理子操作的输出所有权转交给客户端回复。
    reply->claim_op_out_data(pwop->ops);
    dout(10) << " sending commit on " << pwop << " " << reply << dendl;
    osd->send_message_osd_client(reply, m->get_connection());
    pwop->sent_reply = true;
    pwop->ctx->op->mark_commit_sent();
  }

  // 发送结束后清除代理持有的应答上下文。
  delete pwop->ctx;
  pwop->ctx = NULL;
}

// 取消代理写时标记回调失效，收集需要撤销的远端编号。
void PrimaryLogPG::cancel_proxy_write(ProxyWriteOpRef pwop,
				      vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << " " << pwop->soid << dendl;
  pwop->canceled = true;

  // cancel objecter op, if we can
  if (pwop->objecter_tid) {
    tids->push_back(pwop->objecter_tid);
    delete pwop->ctx;
    pwop->ctx = NULL;
    proxywrite_ops.erase(pwop->objecter_tid);
    pwop->objecter_tid = 0;
  }
}

// 后台提升回调按目标清单类型选择整体或分块收尾。
class PromoteCallback: public PrimaryLogPG::CopyCallback {
  // 保留提升目标直到复制结束，供回调选择清单类型。
  ObjectContextRef obc;
  PrimaryLogPG *pg;
  utime_t start;
public:
  PromoteCallback(ObjectContextRef obc_, PrimaryLogPG *pg_)
    : obc(obc_),
      pg(pg_),
      start(ceph_clock_now()) {}

  void finish(PrimaryLogPG::CopyCallbackResults results) override {
    PrimaryLogPG::CopyResults *results_data = results.get<1>();
    int r = results.get<0>();
    if (obc->obs.oi.has_manifest() && obc->obs.oi.manifest.is_chunked()) {
      pg->finish_promote_manifest(r, results_data, obc);
    } else {
      pg->finish_promote(r, results_data, obc);
    }
    pg->osd->logger->tinc(l_osd_tier_promote_lat, ceph_clock_now() - start);
  }
};

// 显式提升保留原请求上下文，成功后还要重入子操作。
class PromoteManifestCallback: public PrimaryLogPG::CopyCallback {
  ObjectContextRef obc;
  PrimaryLogPG *pg;
  utime_t start;
  // 保存等待显式提升的原请求上下文。
  PrimaryLogPG::OpContext *ctx;
  // 续跑期间由提升完成器读取状态码及结果指针。
  PrimaryLogPG::CopyCallbackResults promote_results;
public:
  PromoteManifestCallback(ObjectContextRef obc_, PrimaryLogPG *pg_, PrimaryLogPG::OpContext *ctx)
    : obc(obc_),
      pg(pg_),
      start(ceph_clock_now()), ctx(ctx) {}

  void finish(PrimaryLogPG::CopyCallbackResults results) override {
    PrimaryLogPG::CopyResults *results_data = results.get<1>();
    int r = results.get<0>();
    promote_results = results;
    // 重定向目标的用户版本随数据带回，避免使用空占位的旧版本。
    if (obc->obs.oi.has_manifest() && obc->obs.oi.manifest.is_redirect()) {
      ctx->user_at_version = results_data->user_version;
    }
    // 成功交给原执行路径，失败按取消与否决定回错或重排。
    if (r >= 0) {
      ctx->pg->execute_ctx(ctx);
    } else {
      if (r != -ECANCELED) { 
	if (ctx->op)
	  ctx->pg->osd->reply_op_error(ctx->op, r);
      } else if (results_data->should_requeue) {
	if (ctx->op)
	  ctx->pg->requeue_op(ctx->op, PrimaryLogPG::OpWaitingList::IN_PROGRESS);
      }
      ctx->pg->close_op_ctx(ctx);
    }
    pg->osd->logger->tinc(l_osd_tier_promote_lat, ceph_clock_now() - start);
  }
  friend struct PromoteFinisher;
};

// 重入时消费已经取回的提升结果，避免重新发起复制。
struct PromoteFinisher : public PrimaryLogPG::OpFinisher {
  // 借用正在执行完成通知的提升回调以访问已取得的数据。
  PromoteManifestCallback *promote_callback;

  explicit PromoteFinisher(PromoteManifestCallback *promote_callback)
    : promote_callback(promote_callback) {
  }

  int execute() override {
    if (promote_callback->ctx->obc->obs.oi.manifest.is_redirect()) {
      promote_callback->ctx->pg->finish_promote(promote_callback->promote_results.get<0>(),
						promote_callback->promote_results.get<1>(),
						promote_callback->obc);
    } else if (promote_callback->ctx->obc->obs.oi.manifest.is_chunked()) {
      promote_callback->ctx->pg->finish_promote_manifest(promote_callback->promote_results.get<0>(),
						promote_callback->promote_results.get<1>(),
						promote_callback->obc);
    } else {
      ceph_abort_msg("unrecognized manifest type");
    }
    return 0;
  }
};

// 提升会在本地生成对象变更，开始前检查清洗和读租约。
void PrimaryLogPG::promote_object(ObjectContextRef obc,
				  const hobject_t& missing_oid,
				  const object_locator_t& oloc,
				  OpRequestRef op,
				  ObjectContextRef *promote_obc)
{
  hobject_t hoid = obc ? obc->obs.oi.soid : missing_oid;
  ceph_assert(hoid != hobject_t());
  if (m_scrubber->write_blocked_by_scrub(hoid)) {
    dout(10) << __func__ << " " << hoid
	     << " blocked by scrub" << dendl;
    if (op) {
      waiting_for_scrub.push_back(op);
      op->mark_delayed("waiting for scrub");
      dout(10) << __func__ << " " << hoid
	       << " placing op in waiting_for_scrub" << dendl;
    } else {
      dout(10) << __func__ << " " << hoid
	       << " no op, dropping on the floor" << dendl;
    }
    return;
  }
  if (op && !check_laggy_requeue(op)) {
    return;
  }
  // 缓存未命中时为复制目标创建可阻塞的占位上下文。
  if (!obc) { // we need to create an ObjectContext
    ceph_assert(missing_oid != hobject_t());
    obc = get_object_context(missing_oid, true);
  }
  if (promote_obc)
    *promote_obc = obc;

  /*
   * Before promote complete, if there are  proxy-reads for the object,
   * for this case we don't use DONTNEED.
   */
  unsigned src_fadvise_flags = LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL;
  map<hobject_t, list<OpRequestRef>>::iterator q = in_progress_proxy_ops.find(obc->obs.oi.soid);
  if (q == in_progress_proxy_ops.end()) {
    src_fadvise_flags |= LIBRADOS_OP_FLAG_FADVISE_DONTNEED;
  }

  CopyCallback *cb;
  object_locator_t my_oloc;
  hobject_t src_hoid;
  // 从底层池、分块表或重定向目标确定实际数据来源。
  if (!obc->obs.oi.has_manifest()) {
    my_oloc = oloc;
    my_oloc.pool = pool.info.tier_of;
    src_hoid = obc->obs.oi.soid;
    cb = new PromoteCallback(obc, this);
  } else {
    if (obc->obs.oi.manifest.is_chunked()) {
      src_hoid = obc->obs.oi.soid;
      cb = new PromoteCallback(obc, this);
    } else if (obc->obs.oi.manifest.is_redirect()) {
      object_locator_t src_oloc(obc->obs.oi.manifest.redirect_target);
      my_oloc = src_oloc;
      src_hoid = obc->obs.oi.manifest.redirect_target;
      cb = new PromoteCallback(obc, this);
    } else {
      ceph_abort_msg("unrecognized manifest type");
    }
  }

  // 绕开覆盖层并要求源端有序读取，防止递归代理或越过写入。
  unsigned flags = CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY |
                   CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE |
                   CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE |
                   CEPH_OSD_COPY_FROM_FLAG_RWORDERED;
  start_copy(cb, obc, src_hoid, my_oloc, 0, flags,
	     obc->obs.oi.soid.snap == CEPH_NOSNAP,
	     src_fadvise_flags, 0);

  ceph_assert(obc->is_blocked());

  // 有等待提升的原请求才登记阻塞，后台提升可以没有请求。
  if (op)
    wait_for_blocked_object(obc->obs.oi.soid, op);

  recovery_state.update_stats(
    [](auto &history, auto &stats) {
      stats.stats.sum.num_promote++;
      return false;
    });
}

// 首次执行与异步续跑共用此入口，每次从对象当前状态重新准备事务。
void PrimaryLogPG::execute_ctx(OpContext *ctx)
{
  FUNCTRACE(cct);
  dout(10) << __func__ << " " << ctx << dendl;
  // 重新取得操作基准并清掉上轮的仅记日志标志。
  ctx->reset_obs(ctx->obc);
  ctx->update_log_only = false; // reset in case finish_copyfrom() is re-running execute_ctx
  OpRequestRef op = ctx->op;
  auto m = op->get_req<MOSDOp>();
  ObjectContextRef obc = ctx->obc;
  const hobject_t& soid = obc->obs.oi.soid;

  // this method must be idempotent since we may call it several times
  // before we finally apply the resulting transaction.
  // 丢弃上轮未提交的事务草稿，防止重入重复追加操作。
  ctx->op_t.reset(new PGTransaction);

  if (op->may_write() || op->may_cache()) {
    // snap
    // 池管理快照且未要求指定快照上下文或映射克隆时使用池快照。
    if (!(m->has_flag(CEPH_OSD_FLAG_ENFORCE_SNAPC)) &&
	// MAP_SNAP_CLONE is a snapset-mirroring copy (which can only be pool migration
	// on this path) that must keep the source object's snapset.seq. Using pool.snapc
	// lets make_writeable fast-forward it to the pool's seq and lose intervening snaps.
	// E.g. object seq 3, pool seq 10: seq would jump to 10 and snaps 4-9 then have no clone,
	// so they're lost.
	!(m->has_flag(CEPH_OSD_FLAG_MAP_SNAP_CLONE)) &&
	pool.pool_snaps_mode) {
      // use pool's snapc
      ctx->snapc = pool.snapc;
    } else {
      // client specified snapc
      // 使用请求携带的序号和快照列表时先过滤已移除的快照。
      ctx->snapc.seq = m->get_snap_seq();
      ctx->snapc.snaps = m->get_snaps();
      filter_snapc(ctx->snapc.snaps);
    }
    // 要求快照有序时不能让较旧的快照上下文倒退当前快照集。
    if ((m->has_flag(CEPH_OSD_FLAG_ORDERSNAP)) &&
	ctx->snapc.seq < obc->ssc->snapset.seq) {
      dout(10) << " ORDERSNAP flag set and snapc seq " << ctx->snapc.seq
	       << " < snapset seq " << obc->ssc->snapset.seq
	       << " on " << obc->obs.oi.soid << dendl;
      // 释放本轮上下文并让请求方更新快照信息。
      reply_ctx(ctx, -EOLDSNAPC);
      return;
    }

    ctx->mtime = m->get_mtime();

    dout(10) << __func__ << " " << soid << " " << *ctx->ops
             << " ov " << obc->obs.oi.version
	     << " snapc " << ctx->snapc
	     << " snapset " << obc->ssc->snapset
	     << dendl;
  } else {
    dout(10) << __func__ << " " << soid << " " << *ctx->ops
	     << " ov " << obc->obs.oi.version
	     << dendl;
  }

  // 仅在未指定用户版本时继承原值，保留复制回调带回的版本。
  if (!ctx->user_at_version)
    ctx->user_at_version = obc->obs.oi.user_version;
  dout(30) << __func__ << " user_at_version " << ctx->user_at_version << dendl;

  {
#ifdef WITH_LTTNG
    osd_reqid_t reqid = ctx->op->get_reqid();
#endif
    tracepoint(osd, prepare_tx_enter, reqid.name._type,
        reqid.name._num, reqid.tid, reqid.inc);
  }


  // 解释各子操作，决定是否需要修改对象、仅写日志或等待异步结果。
  int result = prepare_transaction(ctx);

  {
#ifdef WITH_LTTNG
    osd_reqid_t reqid = ctx->op->get_reqid();
#endif
    tracepoint(osd, prepare_tx_exit, reqid.name._type,
        reqid.name._num, reqid.tid, reqid.inc);
  }

  bool pending_async_reads = !ctx->pending_async_reads.empty();
  // 尚有读结果未返回或操作已移交时保留上下文，不在此构造回复。
  if (result == -EINPROGRESS || pending_async_reads) {
    // come back later.
    if (pending_async_reads) {
      ceph_assert(pool.info.is_erasure());
      // 先登记请求和上下文再发起读，确保回调能核对队首。
      in_progress_async_reads.push_back(make_pair(op, ctx));
      ctx->start_async_reads(this);
    }
    return;
  }

  // 此处不再回包或排队，读修复可能已保留请求，满池丢弃则要等客户端重发。
  if (result == -EAGAIN) {
    // clean up after the ctx
    close_op_ctx(ctx);
    return;
  }

  bool ignore_out_data = false;
  // 仅对带实际事务的成功写按协议限制返回数据。
  if (!ctx->op_t->empty() &&
      op->may_write() &&
      result >= 0) {
    // successful update
    if (ctx->op->allows_returnvec()) {
      // enforce reasonable bound on the return buffer sizes
      // 逐项检查输出字节数，超限项和整体状态都改为溢出。
      for (auto& i : *ctx->ops) {
	if (i.outdata.length() > cct->_conf->osd_max_write_op_reply_len) {
	  dout(10) << __func__ << " op " << i << " outdata overflow" << dendl;
	  result = -EOVERFLOW;  // overall result is overflow
	  i.rval = -EOVERFLOW;
	  i.outdata.clear();
	}
      }
    } else {
      // legacy behavior -- zero result and return data etc.
      // 旧写应答忽略子操作输出并把成功状态归零。
      ignore_out_data = true;
      result = 0;
    }
  }

  // prepare the reply
  // 先构造回复，何时发送取决于下面是否仍有提交义务。
  ctx->reply = new MOSDOpReply(m, result, get_osdmap_epoch(), 0,
			       ignore_out_data);
  dout(20) << __func__ << " alloc reply " << ctx->reply
	   << " result " << result << dendl;

  // read or error?
  // 无需单独记日志的空事务或错误可以直接结束。
  if ((ctx->op_t->empty() || result < 0) && !ctx->update_log_only) {
    // finish side-effects
    // 只有成功时才执行暂存的监听和通知等副作用。
    if (result >= 0)
      do_osd_op_effects(ctx, m->get_connection());

    // 共用读完成路径汇总结果、发送回复并释放锁。
    complete_read_ctx(result, ctx);
    return;
  }

  // 写应答同时携带 PG 内部版本与客户端可见版本。
  ctx->reply->set_reply_versions(ctx->at_version, ctx->user_at_version);

  ceph_assert(op->may_write() || op->may_cache());

  // trim log?
  // 发起复制前更新允许裁剪到的日志位置。
  recovery_state.update_trim_to();

  // verify that we are doing this in order?
  if (cct->_conf->osd_debug_op_order && m->get_source().is_client() &&
      !pool.info.is_tier() && !pool.info.has_tiers()) {
    map<client_t,ceph_tid_t>& cm = debug_op_order[obc->obs.oi.soid];
    ceph_tid_t t = m->get_tid();
    client_t n = m->get_source().num();
    map<client_t,ceph_tid_t>::iterator p = cm.find(n);
    if (p == cm.end()) {
      dout(20) << " op order client." << n << " tid " << t << " (first)" << dendl;
      cm[n] = t;
    } else {
      dout(20) << " op order client." << n << " tid " << t << " last was " << p->second << dendl;
      if (p->second > t) {
	derr << "bad op order, already applied " << p->second << " > this " << t << dendl;
	ceph_abort_msg("out of order op");
      }
      p->second = t;
    }
  }

  // 仅记日志的请求不提交原对象事务，成功空写仍可有通知副作用。
  if (ctx->update_log_only) {
    if (result >= 0)
      do_osd_op_effects(ctx, m->get_connection());

    dout(20) << __func__ << " update_log_only -- result=" << result << dendl;
    // save just what we need from ctx
    // 从上下文摘下应答，交给日志完成回调独立持有。
    MOSDOpReply *reply = ctx->reply;
    ctx->reply = nullptr;
    reply->get_header().data_off = (ctx->data_off ? *ctx->data_off : 0);

    // 对象不存在时以 PG 进度提供版本信息。
    if (result == -ENOENT) {
      reply->set_enoent_reply_versions(info.last_update,
				       info.last_user_version);
    }
    reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    // append to pg log for dup detection - don't save buffers for now
    // store op's returnvec unconditionally-on-errors to ensure coherency
    // with the original request handling (see `ignore_out_data` above).
    // 返回向量或错误结果需要在销毁上下文之前保存到日志。
    record_write_error(
      op, soid, reply, result,
      (ctx->op->allows_returnvec() || result < 0) ? ctx : nullptr);
    // 仅关闭原操作，回复还在等待日志复制。
    close_op_ctx(ctx);
    return;
  }

  // no need to capture PG ref, repop cancel will handle that
  // Can capture the ctx by pointer, it's owned by the repop
  // 普通写把客户端回复登记在本次复制全部提交的回调上。
  ctx->register_on_commit(
    [m, ctx, this](){
      if (ctx->op)
	log_op_stats(*ctx->op, ctx->bytes_written, ctx->bytes_read);

      // 只发送一次，移走应答指针后由消息层接管。
      if (m && !ctx->sent_reply) {
	MOSDOpReply *reply = ctx->reply;
	ctx->reply = nullptr;
	reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
	dout(10) << " sending reply on " << *m << " " << reply << dendl;
	osd->send_message_osd_client(reply, m->get_connection());
	// 标记客户端提交回复已经发出，供后续检查区分重复发送。
	ctx->sent_reply = true;
	ctx->op->mark_commit_sent();
      }
    });
  // 监听等副作用要等复制队列按顺序推进到本项。
  ctx->register_on_success(
    [ctx, this]() {
      do_osd_op_effects(
	ctx,
	ctx->op ? ctx->op->get_req()->get_connection() :
	ConnectionRef());
    });
  // 无论正常出队还是中止，都由最终清理回调销毁上下文。
  ctx->register_on_finish(
    [ctx]() {
      delete ctx;
    });

  // issue replica writes
  // 内部复制编号用于匹配后端工作，客户端重试仍按原请求号识别。
  ceph_tid_t rep_tid = osd->get_tid();

  // 构造时移走锁管理器及三组回调，锁的寿命随复制记录延长。
  RepGather *repop = new_repop(ctx, rep_tid);

  // 将事务和日志交给后端，再检查此时是否已满足完成条件。
  issue_repop(repop, ctx);
  eval_repop(repop);
  // 只归还本地引用，排队记录和提交回调另持引用。
  repop->put();
}

// 清理未把锁移交给复制队列的上下文。
void PrimaryLogPG::close_op_ctx(OpContext *ctx) {
  // 释放对象锁并唤醒等待者，再丢弃未提交的事务。
  release_object_locks(ctx->lock_manager);

  ctx->op_t.reset();

  // 逐个执行并移除清理回调，不触发提交或成功回调。
  for (auto p = ctx->on_finish.begin(); p != ctx->on_finish.end();
       ctx->on_finish.erase(p++)) {
    (*p)();
  }

  // 协程返回后还会检查活动指针，销毁前必须解除关联。
  if (ctx == active_coro_ctx) {
    active_coro_ctx = nullptr;
  }

  delete ctx;
}

// 有原请求时先回错，内部操作也要走相同的资源释放路径。
void PrimaryLogPG::reply_ctx(OpContext *ctx, int r)
{
  if (ctx->op)
    osd->reply_op_error(ctx->op, r);
  close_op_ctx(ctx);
}

void PrimaryLogPG::log_op_stats(const OpRequest& op,
				const uint64_t inb,
				const uint64_t outb)
{
  auto m = op.get_req<MOSDOp>();
  const utime_t now = ceph_clock_now();

  const utime_t latency = now - m->get_recv_stamp();
  const utime_t process_latency = now - op.get_dequeued_time();

  osd->logger->inc(l_osd_op);

  osd->logger->inc(l_osd_op_outb, outb);
  osd->logger->inc(l_osd_op_inb, inb);
  osd->logger->tinc(l_osd_op_lat, latency);
  osd->logger->tinc(l_osd_op_process_lat, process_latency);

  if (op.may_read() && op.may_write()) {
    osd->logger->inc(l_osd_op_rw);
    osd->logger->inc(l_osd_op_rw_inb, inb);
    osd->logger->inc(l_osd_op_rw_outb, outb);
    osd->logger->tinc(l_osd_op_rw_lat, latency);
    osd->logger->hinc(l_osd_op_rw_lat_inb_hist, latency.to_nsec(), inb);
    osd->logger->hinc(l_osd_op_rw_lat_outb_hist, latency.to_nsec(), outb);
    osd->logger->tinc(l_osd_op_rw_process_lat, process_latency);
  } else if (op.may_read()) {
    osd->logger->inc(l_osd_op_r);
    osd->logger->inc(l_osd_op_r_outb, outb);
    osd->logger->tinc(l_osd_op_r_lat, latency);
    osd->logger->hinc(l_osd_op_r_lat_outb_hist, latency.to_nsec(), outb);
    osd->logger->tinc(l_osd_op_r_process_lat, process_latency);
  } else if (op.may_write() || op.may_cache()) {
    osd->logger->inc(l_osd_op_w);
    osd->logger->inc(l_osd_op_w_inb, inb);
    osd->logger->tinc(l_osd_op_w_lat, latency);
    osd->logger->hinc(l_osd_op_w_lat_inb_hist, latency.to_nsec(), inb);
    osd->logger->tinc(l_osd_op_w_process_lat, process_latency);
  } else {
    ceph_abort();
  }

  dout(15) << "log_op_stats " << *m
	   << " inb " << inb
	   << " outb " << outb
	   << " lat " << latency << dendl;

  if (m_dynamic_perf_stats.is_enabled()) {
    m_dynamic_perf_stats.add(osd->get_nodeid(), info, op, inb, outb, latency);
  }
}

void PrimaryLogPG::set_dynamic_perf_stats_queries(
    const std::list<OSDPerfMetricQuery> &queries)
{
  m_dynamic_perf_stats.set_queries(queries);
}

void PrimaryLogPG::get_dynamic_perf_stats(DynamicPerfStats *stats)
{
  std::swap(m_dynamic_perf_stats, *stats);
}

// 回填双方以扫描区间和对象版本摘要比对差异。
void PrimaryLogPG::do_scan(
  OpRequestRef op,
  ThreadPool::TPHandle &handle)
{
  auto m = op->get_req<MOSDPGScan>();
  ceph_assert(m->get_type() == MSG_OSD_PG_SCAN);
  dout(10) << "do_scan " << *m << dendl;

  op->mark_started();

  switch (m->op) {
  case MOSDPGScan::OP_SCAN_GET_DIGEST:
    {
      auto dpp = get_dpp();
      // 目标容量已达回填保护线时通知状态机，不能继续接收该批数据。
      if (osd->check_backfill_full(dpp)) {
	dout(1) << __func__ << ": Suspending backfill: Full." << dendl;
	queue_peering_event(
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      get_osdmap_epoch(),
	      get_osdmap_epoch(),
	      PeeringState::BackfillTooFull())));
	return;
      }

      ReplicaBackfillInterval bi;
      bi.begin = m->begin;
      // No need to flush, there won't be any in progress writes occuring
      // past m->begin
      scan_range_replica(
	cct->_conf->osd_backfill_scan_min,
	cct->_conf->osd_backfill_scan_max,
	&bi,
	handle);
      MOSDPGScan *reply = new MOSDPGScan(
	MOSDPGScan::OP_SCAN_DIGEST,
	pg_whoami,
	get_osdmap_epoch(), m->query_epoch,
	spg_t(info.pgid.pgid, get_primary().shard), bi.begin, bi.end);
      encode(bi.objects, reply->get_data());
      osd->send_message_osd_cluster(reply, m->get_connection());
    }
    break;

  case MOSDPGScan::OP_SCAN_DIGEST:
    {
      pg_shard_t from = m->from;

      // Check that from is in backfill_targets vector
      ceph_assert(is_backfill_target(from));

      ReplicaBackfillInterval& bi = peer_backfill_info[from];
      bi.begin = m->begin;
      bi.end = m->end;
      auto p = m->get_data().cbegin();

      // take care to preserve ordering!
      decode(bi.objects, p);
      dout(10) << __func__ << " bi.begin=" << bi.begin << " bi.end=" << bi.end
               << " bi.objects.size()=" << bi.objects.size() << dendl;

      // 按来源核销扫描请求，最后一个对端返回才结束等待。
      if (waiting_on_backfill.erase(from)) {
	if (waiting_on_backfill.empty()) {
	  ceph_assert(
	    peer_backfill_info.size() ==
	    get_backfill_targets().size());
	  finish_recovery_op(hobject_t::get_max());
	}
      } else {
	// we canceled backfill for a while due to a too full, and this
	// is an extra response from a non-too-full peer
	dout(20) << __func__ << " suspended backfill (too full?)" << dendl;
      }
    }
    break;
  }
}

// 区分回填进度通知、结束通知和结束确认。
void PrimaryLogPG::do_backfill(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGBackfill>();
  ceph_assert(m->get_type() == MSG_OSD_PG_BACKFILL);
  dout(10) << "do_backfill " << *m << dendl;

  op->mark_started();

  switch (m->op) {
  case MOSDPGBackfill::OP_BACKFILL_FINISH:
    {
      ceph_assert(cct->_conf->osd_kill_backfill_at != 1);

      MOSDPGBackfill *reply = new MOSDPGBackfill(
	MOSDPGBackfill::OP_BACKFILL_FINISH_ACK,
	get_osdmap_epoch(),
	m->query_epoch,
	spg_t(info.pgid.pgid, get_primary().shard));
      reply->set_priority(recovery_state.get_recovery_op_priority());
      // 目标收到结束消息先回确认，再沿用进度更新路径。
      osd->send_message_osd_cluster(reply, m->get_connection());
      queue_peering_event(
	PGPeeringEventRef(
	  std::make_shared<PGPeeringEvent>(
	    get_osdmap_epoch(),
	    get_osdmap_epoch(),
	    RecoveryDone())));
    }
    // fall-thru

  case MOSDPGBackfill::OP_BACKFILL_PROGRESS:
    {
      ceph_assert(cct->_conf->osd_kill_backfill_at != 2);

      ObjectStore::Transaction t;
      recovery_state.update_backfill_progress(
	m->last_backfill,
	m->stats,
	m->op == MOSDPGBackfill::OP_BACKFILL_PROGRESS,
	t);

      // 将新的回填边界和统计提交到本地存储队列。
      int tr = osd->store->queue_transaction(ch, std::move(t), NULL);
      ceph_assert(tr == 0);
    }
    break;

  case MOSDPGBackfill::OP_BACKFILL_FINISH_ACK:
    {
      ceph_assert(is_primary());
      ceph_assert(cct->_conf->osd_kill_backfill_at != 3);
      // 主分片收到完成确认才结束相应的在途恢复记录。
      finish_recovery_op(hobject_t::get_max());
    }
    break;
  }
}

// 目标端批量移除回填比较发现的多余对象。
void PrimaryLogPG::do_backfill_remove(OpRequestRef op)
{
  const MOSDPGBackfillRemove *m = static_cast<const MOSDPGBackfillRemove*>(
    op->get_req());
  ceph_assert(m->get_type() == MSG_OSD_PG_BACKFILL_REMOVE);
  dout(7) << __func__ << " " << m->ls << dendl;

  op->mark_started();

  ObjectStore::Transaction t;
  for (auto& p : m->ls) {
    // 远程回填期间先核对本地对象以调整统计。
    if (is_remote_backfilling()) {
      struct stat st;
      int r = osd->store->stat(ch, ghobject_t(p.first, ghobject_t::NO_GEN,
                               pg_whoami.shard) , &st);
      if (r == 0) {
        sub_local_num_bytes(st.st_size);
        int64_t usersize;
        if (pool.info.is_erasure()) {
          bufferlist bv;
	  int r = osd->store->getattr(
	      ch,
              ghobject_t(p.first, ghobject_t::NO_GEN, pg_whoami.shard),
	      OI_ATTR,
	      bv);
	  if (r >= 0) {
	    object_info_t oi(bv);
            usersize = oi.size * pgbackend->get_ec_data_chunk_count();
          } else {
            dout(0) << __func__ << " " << ghobject_t(p.first, ghobject_t::NO_GEN, pg_whoami.shard)
                    << " can't get object info" << dendl;
            usersize = 0;
          }
        } else {
          usersize = st.st_size;
        }
        sub_num_bytes(usersize);
        dout(10) << __func__ << " " << ghobject_t(p.first, ghobject_t::NO_GEN, pg_whoami.shard)
                 << " sub actual data by " << st.st_size
                 << " sub num_bytes by " << usersize
                 << dendl;
      }
    }
    remove_snap_mapped_object(t, p.first);
  }
  // 一批删除共用一次本地事务提交。
  int r = osd->store->queue_transaction(ch, std::move(t), NULL);
  ceph_assert(r == 0);
}

// 为单个快照裁剪取得克隆和头对象的锁，并返回待提交上下文。
int PrimaryLogPG::trim_object(
  bool first, const hobject_t &coid, snapid_t snap_to_trim,
  PrimaryLogPG::OpContextUPtr *ctxp)
{
  *ctxp = NULL;

  // load clone info
  ObjectContextRef obc = get_object_context(coid, false, NULL);
  // 缺少克隆或快照集时无法确定需要删除的引用。
  if (!obc || !obc->ssc || !obc->ssc->exists) {
    osd->clog->error() << __func__ << ": Can not trim " << coid
      << " repair needed " << (obc ? "(no obc->ssc or !exists)" : "(no obc)");
    return -ENOENT;
  }

  hobject_t head_oid = coid.get_head();
  ObjectContextRef head_obc = get_object_context(head_oid, false);
  if (!head_obc) {
    osd->clog->error() << __func__ << ": Can not trim " << coid
      << " repair needed, no snapset obc for " << head_oid;
    return -ENOENT;
  }

  OpContextUPtr ctx = simple_opc_create(obc);

  // 先锁待裁剪克隆，首项冲突可由后续解锁通知唤醒裁剪机。
  if (!ctx->lock_manager.get_snaptrimmer_write(
       coid,
       obc,
       first)) {
    close_op_ctx(ctx.release());
    dout(10) << __func__ << ": Unable to get a wlock on " << coid << dendl;
    return -ENOLCK;
  }

  // 再锁保存快照集的头对象，失败时关闭上下文归还已获克隆锁。
  if (!ctx->lock_manager.get_snaptrimmer_write(
        head_oid,
        head_obc,
        first)) {
    close_op_ctx(ctx.release());
    dout(10) << __func__ << ": Unable to get a wlock on " << head_oid << dendl;
    return -ENOLCK;
  }

  ctx->head_obc = head_obc;
  // 两把锁都取得后才选取本次裁剪的起始日志版本。
  ctx->at_version = get_next_version();

  int r = add_trim_to_ctx(ctx.get(), coid, snap_to_trim, obc, head_obc);
  // 构造失败统一释放锁，成功则把上下文交给状态机提交。
  if (r < 0) {
    close_op_ctx(ctx.release());
    return r;
  }

  *ctxp = std::move(ctx);
  return 0;
}

// 将克隆、头对象及快照映射的变化合并到指定事务。
int PrimaryLogPG::add_trim_to_ctx(
  OpContext *ctx,
  const hobject_t &coid,
  snapid_t snap_to_trim,
  ObjectContextRef obc,
  ObjectContextRef head_obc,
  int64_t src_pool)
{
  // Validate inputs
  if (!obc || !obc->ssc || !obc->ssc->exists) {
    osd->clog->error() << __func__ << ": Can not trim " << coid
      << " repair needed " << (obc ? "(no obc->ssc or !exists)" : "(no obc)");
    return -ENOENT;
  }

  if (!head_obc) {
    hobject_t head_oid = coid.get_head();
    osd->clog->error() << __func__ << ": Can not trim " << coid
      << " repair needed, no snapset obc for " << head_oid;
    return -ENOENT;
  }

  SnapSet& snapset = obc->ssc->snapset;

  object_info_t &coi = obc->obs.oi;
  auto citer = snapset.clone_snaps.find(coid.snap);
  // 克隆没有覆盖关系时不能推断其是否已可删除。
  if (citer == snapset.clone_snaps.end()) {
    osd->clog->error() << "No clone_snaps in snapset " << snapset
		       << " for object " << coid << "\n";
    return -ENOENT;
  }
  set<snapid_t> old_snaps(citer->second.begin(), citer->second.end());
  if (old_snaps.empty()) {
    osd->clog->error() << "No object info snaps for object " << coid;
    return -ENOENT;
  }

  dout(10) << __func__ << " " << coid << " old_snaps " << old_snaps
	   << " old snapset " << snapset << dendl;
  if (snapset.seq == 0) {
    osd->clog->error() << "No snapset.seq for object " << coid;
    return -ENOENT;
  }

  set<snapid_t> new_snaps;
  const OSDMapRef& osdmap = get_osdmap();
  // 跨池迁移裁剪使用来源池的已移除快照队列。
  int64_t snaps_pool = (src_pool >= 0) ? src_pool : info.pgid.pgid.pool();
  for (set<snapid_t>::iterator i = old_snaps.begin();
       i != old_snaps.end();
       ++i) {
    // 同时剔除当前目标和已由地图宣告移除的其他快照。
    if (!osdmap->in_removed_snaps_queue(snaps_pool, *i) &&
        *i != snap_to_trim) {
      new_snaps.insert(*i);
    }
  }

  vector<snapid_t>::iterator p = snapset.clones.end();

  // 只在所有引用都消失时才需要从克隆序列移除此项。
  if (new_snaps.empty()) {
    p = std::find(snapset.clones.begin(), snapset.clones.end(), coid.snap);
    if (p == snapset.clones.end()) {
      osd->clog->error() << "Snap " << coid.snap << " not in clones";
      return -ENOENT;
    }
  }

  PGTransaction *t = ctx->op_t.get();
  bufferlist bl;

  int64_t num_objects_before_trim = ctx->delta_stats.num_objects;

  if (new_snaps.empty()) {
    // remove clone
    dout(10) << __func__ << " " << coid << " snaps " << old_snaps << " -> "
	     << new_snaps << " ... deleting" << dendl;

    // ...from snapset
    ceph_assert(p != snapset.clones.end());

    snapid_t last = coid.snap;

    // Only adjust stats if the clone existed in this PG.
    // When pool migration copies a clone that is removed before
    // process_copy_chunk runs, the snap will be in removed_snaps, and we
    // end up here without having incremented the stats for this clone.
    if (obc->obs.exists) {
      ctx->delta_stats.num_bytes -= snapset.get_clone_bytes(last);

      // 删除中间克隆会改变前一代的独占字节，需对比修改前后统计。
      if (p != snapset.clones.begin()) {
        // not the oldest... merge overlap into next older clone
        vector<snapid_t>::iterator n = p - 1;
        hobject_t prev_coid = coid;
        prev_coid.snap = *n;
        bool adjust_prev_bytes = is_present_clone(prev_coid);

        if (adjust_prev_bytes)
          ctx->delta_stats.num_bytes -= snapset.get_clone_bytes(*n);

        snapset.clone_overlap[*n].intersection_of(
          snapset.clone_overlap[*p]);

        if (adjust_prev_bytes)
          ctx->delta_stats.num_bytes += snapset.get_clone_bytes(*n);
      }
      ctx->delta_stats.num_objects--;
      if (coi.is_dirty())
        ctx->delta_stats.num_objects_dirty--;
      if (coi.is_omap())
        ctx->delta_stats.num_objects_omap--;
      if (coi.is_whiteout()) {
        dout(20) << __func__ << " trimming whiteout on " << coid << dendl;
        ctx->delta_stats.num_whiteouts--;
      }
      ctx->delta_stats.num_object_clones--;
      if (coi.is_cache_pinned())
        ctx->delta_stats.num_objects_pinned--;
      if (coi.has_manifest()) {
        dec_all_refcount_manifest(coi, ctx);
        ctx->delta_stats.num_objects_manifest--;
      }

      obc->obs.exists = false;
      ctx->log.push_back(
        pg_log_entry_t(
	  pg_log_entry_t::DELETE,
	  coid,
	  ctx->at_version,
	  ctx->obs->oi.version,
	  0,
	  osd_reqid_t(),
	  ctx->mtime,
	  0)
        );
      ctx->at_version.version++;
      // 删除实体和撤销快照映射在同一事务内进行。
      t->remove(coid);
      t->update_snaps(
        coid,
        std::move(old_snaps),
        std::move(new_snaps));
    } else {
      // Clone doesn't exist in this PG, but still update the overlap for
      // the next oldest clone so the snapset stays consistent.
      // 重新计算跨过已删除克隆后仍然共享的区间。
      if (p != snapset.clones.begin()) {
        vector<snapid_t>::iterator n = p - 1;
        snapset.clone_overlap[*n].intersection_of(
          snapset.clone_overlap[*p]);
      }
    }

    snapset.clones.erase(p);
    snapset.clone_overlap.erase(last);
    snapset.clone_size.erase(last);
    snapset.clone_snaps.erase(last);

    coi = object_info_t(coid);
  } else {
    // save adjusted snaps for this object
    dout(10) << __func__ << " " << coid << " snaps " << old_snaps << " -> " << new_snaps << dendl;
    snapset.clone_snaps[coid.snap] =
      vector<snapid_t>(new_snaps.rbegin(), new_snaps.rend());
    // 仍有快照引用且实体存在时更新克隆信息而非删除。
    if (obc->obs.exists) {
      // we still do a 'modify' event on this object just to trigger a
      // snapmapper.update ... :(

      coi.prior_version = coi.version;
      coi.version = ctx->at_version;
      bl.clear();
      encode(coi, bl, get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
      t->setattr(coid, OI_ATTR, bl);

      ctx->log.push_back(
        pg_log_entry_t(
	  pg_log_entry_t::MODIFY,
	  coid,
	  coi.version,
	  coi.prior_version,
	  0,
	  osd_reqid_t(),
	  ctx->mtime,
	  0)
        );
      ctx->at_version.version++;

      t->update_snaps(
        coid,
        std::move(old_snaps),
        std::move(new_snaps));
    }
  }

  // save head snapset
  hobject_t head_oid = coid.get_head();
  dout(10) << __func__ << " " << coid << " new snapset " << snapset << " on "
           << head_obc->obs.oi << dendl;
  // 最后一个克隆消失后可删除白化头，但须保留固定对象和仍待刷回的脏头。
  if (snapset.clones.empty() &&
      (head_obc->obs.oi.is_whiteout() &&
       !(head_obc->obs.oi.is_dirty() && pool.info.is_tier()) &&
       !head_obc->obs.oi.is_cache_pinned())) {
    // NOTE: this arguably constitutes minor interference with the
    // tiering agent if this is a cache tier since a snap trim event
    // is effectively evicting a whiteout we might otherwise want to
    // keep around.
    dout(10) << __func__ << " " << coid << " removing " << head_oid << dendl;
    ctx->log.push_back(
      pg_log_entry_t(
	pg_log_entry_t::DELETE,
	head_oid,
	ctx->at_version,
	head_obc->obs.oi.version,
	0,
	osd_reqid_t(),
	ctx->mtime,
	0)
      );
    dout(10) << __func__ << " removing snap head" << dendl;
    object_info_t& oi = head_obc->obs.oi;
    ctx->delta_stats.num_objects--;
    if (oi.is_dirty()) {
      ctx->delta_stats.num_objects_dirty--;
    }
    if (oi.is_omap())
      ctx->delta_stats.num_objects_omap--;
    if (oi.is_whiteout()) {
      dout(20) << __func__ << " trimming whiteout on " << oi.soid << dendl;
      ctx->delta_stats.num_whiteouts--;
    }
    if (oi.is_cache_pinned()) {
      ctx->delta_stats.num_objects_pinned--;
    }
    if (oi.has_manifest()) {
      ctx->delta_stats.num_objects_manifest--;
      dec_all_refcount_manifest(oi, ctx);
    }
    head_obc->obs.exists = false;
    head_obc->obs.oi = object_info_t(head_oid);
    t->remove(head_oid);
  } else {
    dout(10) << __func__ << " " << coid << " writing updated snapset on " << head_oid
      << ", snapset is " << snapset << dendl;
    ctx->log.push_back(
      pg_log_entry_t(
	pg_log_entry_t::MODIFY,
	head_oid,
	ctx->at_version,
	head_obc->obs.oi.version,
	0,
	osd_reqid_t(),
	ctx->mtime,
	0)
      );

    head_obc->obs.oi.prior_version = head_obc->obs.oi.version;
    head_obc->obs.oi.version = ctx->at_version;

    map <string, bufferlist, less<>> attrs;
    bl.clear();
    encode(snapset, bl);
    attrs[SS_ATTR] = std::move(bl);

    bl.clear(); //NOLINT(bugprone-use-after-move)
    encode(head_obc->obs.oi, bl,
	     get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
    attrs[OI_ATTR] = std::move(bl);
    // 保留头对象时把更新后的快照集和对象信息一起写入。
    t->setattrs(head_oid, attrs);
  }

  // Stats reporting - Set number of objects trimmed
  // 以实际减少的对象数计入裁剪量，一次裁剪还可能连带删除头。
  if (num_objects_before_trim > ctx->delta_stats.num_objects) {
    int64_t num_objects_trimmed =
      num_objects_before_trim - ctx->delta_stats.num_objects;
    add_objects_trimmed_count(num_objects_trimmed);
  }

  return 0;
}

// 仅在主分片已激活、干净且没有准备合并时启动待办裁剪。
void PrimaryLogPG::kick_snap_trim()
{
  ceph_assert(is_active());
  ceph_assert(is_primary());
  if (is_clean() &&
      !state_test(PG_STATE_PREMERGE) &&
      !snap_trimq.empty()) {
    // 地图全局暂停裁剪时保留队列等待下一次触发。
    if (get_osdmap()->test_flag(CEPH_OSDMAP_NOSNAPTRIM)) {
      dout(10) << __func__ << ": nosnaptrim set, not kicking" << dendl;
    } else {
      dout(10) << __func__ << ": clean and snaps to trim, kicking" << dendl;
      reset_objects_trimmed();
      set_snaptrim_begin_stamp();
      snap_trimmer_machine.process_event(KickTrim());
    }
  }
}

// 清洗结束后重新确认角色、状态和待裁剪工作。
void PrimaryLogPG::snap_trimmer_scrub_complete()
{
  if (is_primary() && is_active() && is_clean() && !snap_trimq.empty()) {
    dout(10) << "scrub finished - requeuing snap_trimmer" << dendl;
    snap_trimmer_machine.process_event(ScrubComplete());
  }
}

// 延迟调度的裁剪任务须排除正在删除或期间已重置的 PG。
void PrimaryLogPG::snap_trimmer(epoch_t queued)
{
  if (recovery_state.is_deleting() || pg_has_reset_since(queued)) {
    return;
  }

  ceph_assert(is_primary());

  dout(10) << "snap_trimmer posting" << dendl;
  snap_trimmer_machine.process_event(DoSnapWork());
  dout(10) << "snap_trimmer complete" << dendl;
  return;
}

namespace {

// 数值与字符串比较共用关系运算，无法识别的操作码返回无效参数。
template<typename U, typename V>
int do_cmp_xattr(int op, const U& lhs, const V& rhs)
{
  switch (op) {
  case CEPH_OSD_CMPXATTR_OP_EQ:
    return lhs == rhs;
  case CEPH_OSD_CMPXATTR_OP_NE:
    return lhs != rhs;
  case CEPH_OSD_CMPXATTR_OP_GT:
    return lhs > rhs;
  case CEPH_OSD_CMPXATTR_OP_GTE:
    return lhs >= rhs;
  case CEPH_OSD_CMPXATTR_OP_LT:
    return lhs < rhs;
  case CEPH_OSD_CMPXATTR_OP_LTE:
    return lhs <= rhs;
  default:
    return -EINVAL;
  }
}

} // anonymous namespace

// 把属性字节解析为无符号整数，空属性按零参与比较。
int PrimaryLogPG::do_xattr_cmp_u64(int op, uint64_t v1, bufferlist& xattr)
{
  uint64_t v2;

  if (xattr.length()) {
    const char* first = xattr.c_str();
    // 数值转换报告错误时直接返回无效参数。
    if (auto [p, ec] = std::from_chars(first, first + xattr.length(), v2);
	ec != std::errc()) {
      return -EINVAL;
    }
  } else {
    v2 = 0;
  }
  dout(20) << "do_xattr_cmp_u64 '" << v1 << "' vs '" << v2 << "' op " << op << dendl;
  return do_cmp_xattr(op, v1, v2);
}

// 字符串模式保留属性字节内容再按指定关系比较。
int PrimaryLogPG::do_xattr_cmp_str(int op, string& v1s, bufferlist& xattr)
{
  string_view v2s(xattr.c_str(), xattr.length());
  dout(20) << "do_xattr_cmp_str '" << v1s << "' vs '" << v2s << "' op " << op << dendl;
  return do_cmp_xattr(op, v1s, v2s);
}

// 将重复写转换成一项普通写，沿用原上下文的限制和统计。
int PrimaryLogPG::do_writesame(OpContext *ctx, OSDOp& osd_op)
{
  ceph_osd_op& op = osd_op.op;
  vector<OSDOp> write_ops(1);
  OSDOp& write_op = write_ops[0];
  uint64_t write_length = op.writesame.length;
  int result = 0;

  // 总长为零直接成功，否则模式长度必须非零并整除总字节数。
  if (!write_length)
    return 0;

  if (!op.writesame.data_length || write_length % op.writesame.data_length)
    return -EINVAL;

  // 模式声明长度与载荷不符时不能按声明长度循环。
  if (op.writesame.data_length != osd_op.indata.length()) {
    derr << "invalid length ws data length " << op.writesame.data_length << " actual len " << osd_op.indata.length() << dendl;
    return -EINVAL;
  }

  // 每轮追加一份模式，直到填满指定总长度。
  while (write_length) {
    write_op.indata.append(osd_op.indata);
    write_length -= op.writesame.data_length;
  }

  write_op.op.op = CEPH_OSD_OP_WRITE;
  write_op.op.extent.offset = op.writesame.offset;
  write_op.op.extent.length = op.writesame.length;
  // 由普通写负责创建对象、更新大小和标记修改区间。
  result = do_osd_ops(ctx, write_ops);
  if (result < 0)
    derr << "do_writesame do_osd_ops failed " << result << dendl;

  return result;
}

// ========================================================================
// low level osd ops

// 把旧格式数据拆成映射头和键值，在同一上下文转换。
int PrimaryLogPG::do_tmap2omap(OpContext *ctx, unsigned flags)
{
  dout(20) << " convert tmap to omap for " << ctx->new_obs.oi.soid << dendl;
  bufferlist header, vals;
  int r = _get_tmap(ctx, &header, &vals);
  if (r < 0) {
    // 只有显式允许空输入时才把无数据视作转换成功。
    if (r == -ENODATA && (flags & CEPH_OSD_TMAP2OMAP_NULLOK))
      r = 0;
    return r;
  }

  vector<OSDOp> ops(3);

  // 先清空旧数据，再依次写映射头和键值。
  ops[0].op.op = CEPH_OSD_OP_TRUNCATE;
  ops[0].op.extent.offset = 0;
  ops[0].op.extent.length = 0;

  ops[1].op.op = CEPH_OSD_OP_OMAPSETHEADER;
  ops[1].indata = std::move(header);

  ops[2].op.op = CEPH_OSD_OP_OMAPSETVALS;
  ops[2].indata = std::move(vals);

  // 三项更新共用原事务，错误交给外层决定是否提交。
  return do_osd_ops(ctx, ops);
}

// 无序更新通过完整解码旧映射再逐条修改来合并。
int PrimaryLogPG::do_tmapup_slow(OpContext *ctx, bufferlist::const_iterator& bp,
				 OSDOp& osd_op, bufferlist& bl)
{
  // decode
  bufferlist header;
  map<string, bufferlist> m;
  if (bl.length()) {
    auto p = bl.cbegin();
    decode(header, p);
    decode(m, p);
    ceph_assert(p.end());
  }

  // do the update(s)
  // 按输入顺序应用每条命令，后面的操作可见前面的变更。
  while (!bp.end()) {
    __u8 op;
    string key;
    decode(op, bp);

    switch (op) {
    case CEPH_OSD_TMAP_SET: // insert key
      {
	decode(key, bp);
	bufferlist data;
	decode(data, bp);
	m[key] = data;
      }
      break;
    case CEPH_OSD_TMAP_RM: // remove key
      decode(key, bp);
      // 严格删除要求键存在，宽松删除允许目标已缺失。
      if (!m.count(key)) {
	return -ENOENT;
      }
      m.erase(key);
      break;
    case CEPH_OSD_TMAP_RMSLOPPY: // remove key
      decode(key, bp);
      m.erase(key);
      break;
    case CEPH_OSD_TMAP_HDR: // update header
      {
	decode(header, bp);
      }
      break;
    default:
      return -EINVAL;
    }
  }

  // reencode
  bufferlist obl;
  encode(header, obl);
  encode(m, obl);

  // write it out
  vector<OSDOp> nops(1);
  OSDOp& newop = nops[0];
  newop.op.op = CEPH_OSD_OP_WRITEFULL;
  newop.op.extent.offset = 0;
  newop.op.extent.length = obl.length();
  newop.indata = obl;
  do_osd_ops(ctx, nops);
  return 0;
}

// 有序更新通过归并旧映射和请求中的键生成新编码。
int PrimaryLogPG::do_tmapup(OpContext *ctx, bufferlist::const_iterator& bp, OSDOp& osd_op)
{
  bufferlist::const_iterator orig_bp = bp;
  int result = 0;
  // 空更新直接结束，避免为没有命令的请求读取旧值。
  if (bp.end()) {
    dout(10) << "tmapup is a no-op" << dendl;
  } else {
    // read the whole object
    vector<OSDOp> nops(1);
    OSDOp& newop = nops[0];
    newop.op.op = CEPH_OSD_OP_READ;
    newop.op.extent.offset = 0;
    newop.op.extent.length = 0;
    // 先通过内部子操作取得原映射，再从其编码顺序读取。
    result = do_osd_ops(ctx, nops);

    dout(10) << "tmapup read " << newop.outdata.length() << dendl;

    dout(30) << " starting is \n";
    newop.outdata.hexdump(*_dout);
    *_dout << dendl;

    auto ip = newop.outdata.cbegin();
    bufferlist obl;

    dout(30) << "the update command is: \n";
    osd_op.indata.hexdump(*_dout);
    *_dout << dendl;

    // header
    bufferlist header;
    __u32 nkeys = 0;
    if (newop.outdata.length()) {
      decode(header, ip);
      decode(nkeys, ip);
    }
    dout(10) << "tmapup header " << header.length() << dendl;

    // 头部修改必须先于普通键更新处理。
    if (!bp.end() && *bp == CEPH_OSD_TMAP_HDR) {
      ++bp;
      decode(header, bp);
      dout(10) << "tmapup new header " << header.length() << dendl;
    }

    encode(header, obl);

    dout(20) << "tmapup initial nkeys " << nkeys << dendl;

    // update keys
    bufferlist newkeydata;
    string nextkey, last_in_key;
    bufferlist nextval;
    bool have_next = false;
    if (!ip.end()) {
      have_next = true;
      decode(nextkey, ip);
      decode(nextval, ip);
    }
    while (!bp.end() && !result) {
      __u8 op;
      string key;
      try {
	decode(op, bp);
	decode(key, bp);
      }
      catch (ceph::buffer::error& e) {
	return -EINVAL;
      }
      // 输入键倒序时无法继续单向归并，回到完整解码路径。
      if (key < last_in_key) {
	dout(5) << "tmapup warning: key '" << key << "' < previous key '" << last_in_key
		<< "', falling back to an inefficient (unsorted) update" << dendl;
	bp = orig_bp;
	return do_tmapup_slow(ctx, bp, osd_op, newop.outdata);
      }
      last_in_key = key;

      dout(10) << "tmapup op " << (int)op << " key " << key << dendl;

      // skip existing intervening keys
      bool key_exists = false;
      // 复制小于当前更新键的旧项，遇到相等或更大的键停止。
      while (have_next && !key_exists) {
	dout(20) << "  (have_next=" << have_next << " nextkey=" << nextkey << ")" << dendl;
	if (nextkey > key)
	  break;
	if (nextkey < key) {
	  // copy untouched.
	  encode(nextkey, newkeydata);
	  encode(nextval, newkeydata);
	  dout(20) << "  keep " << nextkey << " " << nextval.length() << dendl;
	} else {
	  // don't copy; discard old value.  and stop.
	  dout(20) << "  drop " << nextkey << " " << nextval.length() << dendl;
	  key_exists = true;
	  nkeys--;
	}
	if (!ip.end()) {
	  decode(nextkey, ip);
	  decode(nextval, ip);
	} else {
	  have_next = false;
	}
      }

      if (op == CEPH_OSD_TMAP_SET) {
	bufferlist val;
	try {
	  decode(val, bp);
	}
	catch (ceph::buffer::error& e) {
	  return -EINVAL;
	}
	encode(key, newkeydata);
	encode(val, newkeydata);
	dout(20) << "   set " << key << " " << val.length() << dendl;
	nkeys++;
      } else if (op == CEPH_OSD_TMAP_CREATE) {
	// 仅创建命令遇到已有键时返回冲突，不能覆盖旧值。
	if (key_exists) {
	  return -EEXIST;
	}
	bufferlist val;
	try {
	  decode(val, bp);
	}
	catch (ceph::buffer::error& e) {
	  return -EINVAL;
	}
	encode(key, newkeydata);
	encode(val, newkeydata);
	dout(20) << "   create " << key << " " << val.length() << dendl;
	nkeys++;
      } else if (op == CEPH_OSD_TMAP_RM) {
	// do nothing.
	// 严格删除找不到键时终止整个更新。
	if (!key_exists) {
	  return -ENOENT;
	}
      } else if (op == CEPH_OSD_TMAP_RMSLOPPY) {
	// do nothing
      } else {
	dout(10) << "  invalid tmap op " << (int)op << dendl;
	return -EINVAL;
      }
    }

    // copy remaining
    if (have_next) {
      encode(nextkey, newkeydata);
      encode(nextval, newkeydata);
      dout(20) << "  keep " << nextkey << " " << nextval.length() << dendl;
    }
    // 归并结束后保留尚未遍历的旧映射尾部。
    if (!ip.end()) {
      bufferlist rest;
      rest.substr_of(newop.outdata, ip.get_off(), newop.outdata.length() - ip.get_off());
      dout(20) << "  keep trailing " << rest.length()
	       << " at " << newkeydata.length() << dendl;
      newkeydata.claim_append(rest);
    }

    // encode final key count + key data
    dout(20) << "tmapup final nkeys " << nkeys << dendl;
    encode(nkeys, obl);
    obl.claim_append(newkeydata);

    if (0) {
      dout(30) << " final is \n";
      obl.hexdump(*_dout);
      *_dout << dendl;

      // sanity check
      auto tp = obl.cbegin();
      bufferlist h;
      decode(h, tp);
      map<string,bufferlist> d;
      decode(d, tp);
      ceph_assert(tp.end());
      dout(0) << " **** debug sanity check, looks ok ****" << dendl;
    }

    // write it out
    if (!result) {
      dout(20) << "tmapput write " << obl.length() << dendl;
      newop.op.op = CEPH_OSD_OP_WRITEFULL;
      newop.op.extent.offset = 0;
      newop.op.extent.length = obl.length();
      newop.indata = obl;
      do_osd_ops(ctx, nops);
    }
  }
  return result;
}

// 检查字节起点、长度和末端，起点必须严格小于对象上限。
static int check_offset_and_length(uint64_t offset, uint64_t length,
  uint64_t max, DoutPrefixProvider *dpp)
{
  if (offset >= max ||
      length > max ||
      offset + length > max) {
    ldpp_dout(dpp, 10) << __func__ << " "
      << "osd_max_object_size: " << max
      << "; Hard limit of object size is 4GB." << dendl;
    return -EFBIG;
  }

  return 0;
}

// 每段异步读完成时分别回填数据长度与操作状态。
struct FillInVerifyExtent : public Context {
  // 指向协议长度字段，成功后填写实际字节数。
  ceph_le64 *r;
  // 负值经此字段交给重入的读完成器。
  int32_t *rval;
  // 借用该段输出缓冲区，校验时直接读取已有数据。
  bufferlist *outdatap;
  // 仅整对象读且对象保存了摘要时才有期望值。
  std::optional<uint32_t> maybe_crc;
  // 对象总字节数用于排除短读。
  uint64_t size;
  // 通过所属 OSD 报告整对象校验不符。
  OSDService *osd;
  // 保留读取时的对象标识，便于将校验错误归属到实际克隆或头。
  hobject_t soid;
  // 保留允许失败标志以决定校验不符是否影响本项结果。
  uint32_t flags;
  FillInVerifyExtent(ceph_le64 *r, int32_t *rv, bufferlist *blp,
		     std::optional<uint32_t> mc, uint64_t size,
		     OSDService *osd, hobject_t soid, uint32_t flags) :
    r(r), rval(rv), outdatap(blp), maybe_crc(mc),
    size(size), osd(osd), soid(soid), flags(flags) {}
  void finish(int len) override {
    // 后端返回负数时只传递错误，不能将它转换成无符号长度。
    if (len < 0) {
      *rval = len;
      return;
    }
    // 返回长度与成功状态分开保存，正字节数不会当成操作错误。
    *r = len;
    *rval = 0;

    // whole object?  can we verify the checksum?
    // 预期整读还要核实实际长度才可比较摘要。
    if (maybe_crc && *r == size) {
      uint32_t crc = outdatap->crc32c(-1);
      if (maybe_crc != crc) {
        osd->clog->error() << std::hex << " full-object read crc 0x" << crc
			   << " != expected 0x" << *maybe_crc
			   << std::dec << " on " << soid;
        // 未允许失败时把校验不符转为读错误并清零有效长度。
        if (!(flags & CEPH_OSD_OP_FLAG_FAILOK)) {
	  *rval = -EIO;
	  *r = 0;
	}
      }
    }
  }
};

// 把一次连续异步读取包装成稀疏读的区间表和数据。
struct ToSparseReadResult : public Context {
  // 读失败时把负状态留给对应子操作。
  int* result;
  // 先接收裸数据，再原位替换为编码后的响应。
  bufferlist* data_bl;
  // 保存对象内字节起点，返回区间不能从缓冲区零点起算。
  uint64_t data_offset;
  // 长度只反映有效数据字节，不包含区间表开销。
  ceph_le64* len;
  ToSparseReadResult(int* result, bufferlist* bl, uint64_t offset,
		     ceph_le64* len)
    : result(result), data_bl(bl), data_offset(offset),len(len) {}
  void finish(int r) override {
    if (r < 0) {
      *result = r;
      return;
    }
    *result = 0;
    *len = r;
    bufferlist outdata;
    // 用真实读取长度构造单个区间，随后移入数据避免额外复制。
    map<uint64_t, uint64_t> extents = {{data_offset, r}};
    encode(extents, outdata);
    encode_destructively(*data_bl, outdata);
    data_bl->swap(outdata);
  }
};

template<typename V>
static string list_keys(const map<string, V>& m) {
  string s;
  for (typename map<string, V>::const_iterator itr = m.begin(); itr != m.end(); ++itr) {
    if (!s.empty()) {
      s.push_back(',');
    }
    s.append(itr->first);
  }
  return s;
}

template<typename T>
static string list_entries(const T& m) {
  string s;
  for (typename T::const_iterator itr = m.begin(); itr != m.end(); ++itr) {
    if (!s.empty()) {
      s.push_back(',');
    }
    s.append(*itr);
  }
  return s;
}

// 在暂存视图中建立对象，区分首次创建和覆盖白化标记。
void PrimaryLogPG::maybe_create_new_object(
  OpContext *ctx,
  bool ignore_transaction)
{
  ObjectState& obs = ctx->new_obs;
  // 只有原本不存在时才增加对象总数并初始化对象信息。
  if (!obs.exists) {
    ctx->delta_stats.num_objects++;
    obs.exists = true;
    ceph_assert(!obs.oi.is_whiteout());
    obs.oi.new_object();
    // 克隆等操作已经负责创建实体时只更新内存状态。
    if (!ignore_transaction)
      ctx->op_t->create(obs.oi.soid);
  // 白化对象已有实体，恢复为可见对象只需撤销白化计数和标志。
  } else if (obs.oi.is_whiteout()) {
    dout(10) << __func__ << " clearing whiteout on " << obs.oi.soid << dendl;
    ctx->new_obs.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    --ctx->delta_stats.num_whiteouts;
  }
}

// 重入同一读子操作时直接取回异步回调填好的结果。
struct ReadFinisher : public PrimaryLogPG::OpFinisher {
  // 引用请求中的读子操作，返回值与输出缓冲区均由它保存。
  OSDOp& osd_op;

  explicit ReadFinisher(OSDOp& osd_op) : osd_op(osd_op) {
  }

  int execute() override {
    return osd_op.rval;
  }
};

// 把异步读取、完整性验证和客户端要求的分块校验串在一起。
struct C_ChecksumRead : public Context {
  // 通过原 PG 调用同步和异步路径共用的校验计算。
  PrimaryLogPG *primary_log_pg;
  // 将最终状态和校验输出写回发起读取的子操作。
  OSDOp &osd_op;
  // 保留请求选择的校验算法供读完成后使用。
  Checksummer::CSumType csum_type;
  // 初始值必须跨过异步等待，不能继续引用解码迭代器。
  bufferlist init_value_bl;
  // 单独存放后端填回的字节数，保留请求长度供核对。
  ceph_le64 read_length;
  // 暂存原始数据，客户端只接收计算结果。
  bufferlist read_bl;
  // 内层回调负责填充读取状态并检查可用的整对象摘要。
  Context *fill_extent_ctx;

  C_ChecksumRead(PrimaryLogPG *primary_log_pg, OSDOp &osd_op,
		 Checksummer::CSumType csum_type, bufferlist &&init_value_bl,
		 std::optional<uint32_t> maybe_crc, uint64_t size,
		 OSDService *osd, hobject_t soid, uint32_t flags)
    : primary_log_pg(primary_log_pg), osd_op(osd_op),
      csum_type(csum_type), init_value_bl(std::move(init_value_bl)),
      fill_extent_ctx(new FillInVerifyExtent(&read_length, &osd_op.rval,
					     &read_bl, maybe_crc, size,
					     osd, soid, flags)) {
  }
  // 未执行完成通知就销毁时仍需回收内层回调。
  ~C_ChecksumRead() override {
    delete fill_extent_ctx;
  }

  void finish(int r) override {
    // 让验证回调先消费读取结果，完成后清空已交出的指针。
    fill_extent_ctx->complete(r);
    fill_extent_ctx = nullptr;

    // 读取和验证都通过才以保存的初始值计算校验。
    if (osd_op.rval >= 0) {
      bufferlist::const_iterator init_value_bl_it = init_value_bl.begin();
      osd_op.rval = primary_log_pg->finish_checksum(osd_op, csum_type,
						    &init_value_bl_it, read_bl);
    }
  }
};

// 校验分块边界和初始值，再选择同步读或延后计算。
int PrimaryLogPG::do_checksum(OpContext *ctx, OSDOp& osd_op,
			      bufferlist::const_iterator *bl_it)
{
  dout(20) << __func__ << dendl;

  auto& op = osd_op.op;
  // 显式分块要求非零长度且整个范围能划分成完整块。
  if (op.checksum.chunk_size > 0) {
    if (op.checksum.length == 0) {
      dout(10) << __func__ << ": length required when chunk size provided"
	       << dendl;
      return -EINVAL;
    }
    if (op.checksum.length % op.checksum.chunk_size != 0) {
      dout(10) << __func__ << ": length not aligned to chunk size" << dendl;
      return -EINVAL;
    }
  }

  auto& oi = ctx->new_obs.oi;
  // 从零开始且未指定长度时扩展到整对象。
  if (op.checksum.offset == 0 && op.checksum.length == 0) {
    // zeroed offset+length implies checksum whole object
    op.checksum.length = oi.size;
  // 起点越过末尾直接结束，部分越界则缩短后重新检查分块。
  } else if (op.checksum.offset >= oi.size) {
    // read size was trimmed to zero, do nothing
    // see PrimaryLogPG::do_read
    return 0;
  } else if (op.extent.offset + op.extent.length > oi.size) {
    op.extent.length = oi.size - op.extent.offset;
    if (op.checksum.chunk_size > 0 &&
        op.checksum.length % op.checksum.chunk_size != 0) {
      dout(10) << __func__ << ": length (trimmed to 0x"
               << std::hex << op.checksum.length
               << ") not aligned to chunk size 0x"
               << op.checksum.chunk_size << std::dec
               << dendl;
      return -EINVAL;
    }
  }

  Checksummer::CSumType csum_type;
  // 将协议中的算法编号映射为实际计算类型，未知编号走错误分支。
  switch (op.checksum.type) {
  case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32:
    csum_type = Checksummer::CSUM_XXHASH32;
    break;
  case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64:
    csum_type = Checksummer::CSUM_XXHASH64;
    break;
  case CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C:
    csum_type = Checksummer::CSUM_CRC32C;
    break;
  default:
    dout(10) << __func__ << ": unknown crc type ("
	     << static_cast<uint32_t>(op.checksum.type) << ")" << dendl;
    return -EINVAL;
  }

  size_t csum_init_value_size = Checksummer::get_csum_init_value_size(csum_type);
  // 输入不足以解出该算法的初始值时不能开始读取。
  if (bl_it->get_remaining() < csum_init_value_size) {
    dout(10) << __func__ << ": init value not provided" << dendl;
    return -EINVAL;
  }

  bufferlist init_value_bl;
  init_value_bl.substr_of(bl_it->get_bl(), bl_it->get_off(),
			  csum_init_value_size);
  *bl_it += csum_init_value_size;

  // 非空纠删码读取由批次回调继续完成校验。
  if (pool.info.is_erasure() && op.checksum.length > 0) {
    // If there is a data digest and it is possible we are reading
    // entire object, pass the digest.
    std::optional<uint32_t> maybe_crc;
    // 只有完整覆盖对象的数据才适用保存的整对象摘要。
    if (oi.is_data_digest() && op.checksum.offset == 0 &&
        op.checksum.length >= oi.size) {
      maybe_crc = oi.data_digest;
    }

    // async read
    auto& soid = oi.soid;
    auto checksum_ctx = new C_ChecksumRead(this, osd_op, csum_type,
					   std::move(init_value_bl), maybe_crc,
					   oi.size, osd, soid, op.flags);

    // 读入回调私有缓冲区，避免原始数据混入客户端应答。
    ctx->pending_async_reads.push_back({
      {op.checksum.offset, op.checksum.length, op.flags},
      {&checksum_ctx->read_bl, checksum_ctx}});

    dout(10) << __func__ << ": async_read noted for " << soid << dendl;
    // 按子操作位置登记完成器，续跑时只取已计算的状态。
    ctx->op_finishers[ctx->current_osd_subop_num].reset(
      new ReadFinisher(osd_op));
    return -EINPROGRESS;
  }

  // sync read
  std::vector<OSDOp> read_ops(1);
  auto& read_op = read_ops[0];
  if (op.checksum.length > 0) {
    read_op.op.op = CEPH_OSD_OP_READ;
    read_op.op.flags = op.flags;
    read_op.op.extent.offset = op.checksum.offset;
    read_op.op.extent.length = op.checksum.length;
    read_op.op.extent.truncate_size = 0;
    read_op.op.extent.truncate_seq = 0;

    // 同步路径复用普通读取语义，读取失败直接向上传播。
    int r = do_osd_ops(ctx, read_ops);
    if (r < 0) {
      derr << __func__ << ": do_osd_ops failed: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  bufferlist::const_iterator init_value_bl_it = init_value_bl.begin();
  return finish_checksum(osd_op, csum_type, &init_value_bl_it,
			 read_op.outdata);
}

// 将各块的校验值按请求顺序编码到输出缓冲区。
int PrimaryLogPG::finish_checksum(OSDOp& osd_op,
				  Checksummer::CSumType csum_type,
				  bufferlist::const_iterator *init_value_bl_it,
				  const bufferlist &read_bl) {
  dout(20) << __func__ << dendl;

  auto& op = osd_op.op;

  // 实读字节不足时拒绝对不完整范围返回成功。
  if (op.checksum.length > 0 && read_bl.length() != op.checksum.length) {
    derr << __func__ << ": bytes read " << read_bl.length() << " != "
	 << op.checksum.length << dendl;
    return -EINVAL;
  }

  // 未指定块大小时把非空输入视为一块，空输入返回零项。
  size_t csum_chunk_size = (op.checksum.chunk_size != 0 ?
			      op.checksum.chunk_size : read_bl.length());
  uint32_t csum_count = (csum_chunk_size > 0 ?
			   read_bl.length() / csum_chunk_size : 0);

  bufferlist csum;
  bufferptr csum_data;
  if (csum_count > 0) {
    // 按每项字节数和块数一次分配全部结果空间。
    size_t csum_value_size = Checksummer::get_csum_value_size(csum_type);
    csum_data = ceph::buffer::create(csum_value_size * csum_count);
    csum_data.zero();
    csum.append(csum_data);

    // 用所选算法对应的宽度解码初始值，从缓冲区起点逐块计算。
    switch (csum_type) {
    case Checksummer::CSUM_XXHASH32:
      {
        Checksummer::xxhash32::init_value_t init_value;
        decode(init_value, *init_value_bl_it);
        Checksummer::calculate<Checksummer::xxhash32>(
	  init_value, csum_chunk_size, 0, read_bl.length(), read_bl,
	  &csum_data);
      }
      break;
    case Checksummer::CSUM_XXHASH64:
      {
        Checksummer::xxhash64::init_value_t init_value;
        decode(init_value, *init_value_bl_it);
        Checksummer::calculate<Checksummer::xxhash64>(
	  init_value, csum_chunk_size, 0, read_bl.length(), read_bl,
	  &csum_data);
      }
      break;
    case Checksummer::CSUM_CRC32C:
      {
        Checksummer::crc32c::init_value_t init_value;
        decode(init_value, *init_value_bl_it);
        Checksummer::calculate<Checksummer::crc32c>(
  	  init_value, csum_chunk_size, 0, read_bl.length(), read_bl,
	  &csum_data);
      }
      break;
    default:
      break;
    }
  }

  // 应答先编码项数，再移入紧随其后的校验字节。
  encode(csum_count, osd_op.outdata);
  osd_op.outdata.claim_append(csum);
  return 0;
}

// 异步区间比较把对象不存在和普通读取失败分开处理。
struct C_ExtentCmpRead : public Context {
  PrimaryLogPG *primary_log_pg;
  // 原比较操作同时保存待比较输入和最终返回码。
  OSDOp &osd_op;
  // 用独立长度和缓冲区接收实读内容，比较范围仍由输入决定。
  ceph_le64 read_length{};
  bufferlist read_bl;
  // 验证器在读取成功时消费缓冲区，取消时由外层析构释放。
  Context *fill_extent_ctx;

  C_ExtentCmpRead(PrimaryLogPG *primary_log_pg, OSDOp &osd_op,
		  std::optional<uint32_t> maybe_crc, uint64_t size,
		  OSDService *osd, hobject_t soid, uint32_t flags)
    : primary_log_pg(primary_log_pg), osd_op(osd_op),
      fill_extent_ctx(new FillInVerifyExtent(&read_length, &osd_op.rval,
					     &read_bl, maybe_crc, size,
					     osd, soid, flags)) {
  }
  ~C_ExtentCmpRead() override {
    // 取消时释放未被完成路径消费的验证器。
    delete fill_extent_ctx;
  }

  void finish(int r) override {
    // 对象不存在按空数据比较，后面会为缺少的字节补零。
    if (r == -ENOENT) {
      osd_op.rval = 0;
      read_bl.clear();
      delete fill_extent_ctx;
    } else {
      // 其他结果先经长度和摘要验证，再决定是否进入比较。
      fill_extent_ctx->complete(r);
    }
    fill_extent_ctx = nullptr;

    if (osd_op.rval >= 0) {
      osd_op.rval = primary_log_pg->finish_extent_cmp(osd_op, read_bl);
    }
  }
};

// 把比较所需读取限制在截断后仍可见的对象区间内。
int PrimaryLogPG::do_extent_cmp(OpContext *ctx, OSDOp& osd_op)
{
  dout(20) << __func__ << dendl;
  ceph_osd_op& op = osd_op.op;

  auto& oi = ctx->new_obs.oi;
  uint64_t size = oi.size;
  // 请求携带更新的截断代次时按其边界裁剪。
  if ((oi.truncate_seq < op.extent.truncate_seq) &&
      (op.extent.offset + op.extent.length > op.extent.truncate_size)) {
    size = op.extent.truncate_size;
  }

  if (op.extent.offset >= size) {
    op.extent.length = 0;
  } else if (op.extent.offset + op.extent.length > size) {
    op.extent.length = size - op.extent.offset;
  }

  // 无可读字节仍需比较，输入中非零字节可能导致不匹配。
  if (op.extent.length == 0) {
    dout(20) << __func__ << " zero length extent" << dendl;
    return finish_extent_cmp(osd_op, bufferlist{});
  } else if (!ctx->obs->exists || ctx->obs->oi.is_whiteout()) {
    dout(20) << __func__ << " object DNE" << dendl;
    return finish_extent_cmp(osd_op, {});
  // 纠删码路径异步获取数据并保留对应的比较回调。
  } else if (pool.info.is_erasure()) {
    // If there is a data digest and it is possible we are reading
    // entire object, pass the digest.
    std::optional<uint32_t> maybe_crc;
    if (oi.is_data_digest() && op.checksum.offset == 0 &&
        op.checksum.length >= oi.size) {
      maybe_crc = oi.data_digest;
    }

    // async read
    auto& soid = oi.soid;
    auto extent_cmp_ctx = new C_ExtentCmpRead(this, osd_op, maybe_crc, oi.size,
					      osd, soid, op.flags);
    ctx->pending_async_reads.push_back({
      {op.extent.offset, op.extent.length, op.flags},
      {&extent_cmp_ctx->read_bl, extent_cmp_ctx}});

    dout(10) << __func__ << ": async_read noted for " << soid << dendl;

    // 重入时返回比较结果，不能再次向后端取数。
    ctx->op_finishers[ctx->current_osd_subop_num].reset(
      new ReadFinisher(osd_op));
    return -EINPROGRESS;
  }

  // sync read
  vector<OSDOp> read_ops(1);
  OSDOp& read_op = read_ops[0];

  // 同步子读保留原截断代次和边界。
  read_op.op.op = CEPH_OSD_OP_SYNC_READ;
  read_op.op.extent.offset = op.extent.offset;
  read_op.op.extent.length = op.extent.length;
  read_op.op.extent.truncate_seq = op.extent.truncate_seq;
  read_op.op.extent.truncate_size = op.extent.truncate_size;

  // 读取错误优先于比较错误返回。
  int result = do_osd_ops(ctx, read_ops);
  if (result < 0) {
    derr << __func__ << " failed " << result << dendl;
    return result;
  }
  return finish_extent_cmp(osd_op, read_op.outdata);
}

// 按请求输入逐字节比较，并在错误码中保留首个差异位置。
int PrimaryLogPG::finish_extent_cmp(OSDOp& osd_op, const bufferlist &read_bl)
{
  auto input_iter = osd_op.indata.begin();
  auto read_iter = read_bl.begin();
  uint64_t idx = 0;

  while (input_iter != osd_op.indata.end()) {
    // 已越过实际数据末尾的部分视作零。
    char read_byte = (read_iter != read_bl.end() ? *read_iter : 0);
    if (*input_iter != read_byte) {
      // 偏移相对本次输入起点，编码到普通错误码范围之外。
      return (-MAX_ERRNO - idx);
    }
    ++idx;
    ++input_iter;
    if (read_iter != read_bl.end()) {
      ++read_iter;
    }
  }

  return 0;
}

// 按有效对象长度裁剪读取，选择本地直读、同步读或批量异步读。
int PrimaryLogPG::do_read(OpContext *ctx, OSDOp& osd_op) {
  dout(20) << __func__ << dendl;
  auto& op = osd_op.op;
  auto& oi = ctx->new_obs.oi;
  auto& soid = oi.soid;
  __u32 seq = oi.truncate_seq;
  uint64_t size = oi.size;
  bool trimmed_read = false;

  dout(30) << __func__ << " oi.size: " << oi.size << dendl;
  dout(30) << __func__ << " oi.truncate_seq: " << oi.truncate_seq << dendl;
  dout(30) << __func__ << " op.extent.truncate_seq: " << op.extent.truncate_seq << dendl;
  dout(30) << __func__ << " op.extent.truncate_size: " << op.extent.truncate_size << dendl;

  // are we beyond truncate_size?
  // 客户端已见较新截断且此次读取跨界时，不能暴露旧尾部数据。
  if ( (seq < op.extent.truncate_seq) &&
       (op.extent.offset + op.extent.length > op.extent.truncate_size) &&
       (size > op.extent.truncate_size) )
    size = op.extent.truncate_size;

  // 零长度先按整对象展开，再从非零起点裁到末尾。
  if (op.extent.length == 0) //length is zero mean read the whole object
    op.extent.length = size;

  // 起点已到末尾时返回零字节，避免无符号减法下溢。
  if (op.extent.offset >= size) {
    op.extent.length = 0;
    trimmed_read = true;
  } else if (op.extent.offset + op.extent.length > size) {
    op.extent.length = size - op.extent.offset;
    trimmed_read = true;
  }

  dout(30) << __func__ << "op.extent.length is now " << op.extent.length << dendl;

  // read into a buffer
  int result = 0;
  uint64_t bytes_read = 0;  // Track actual bytes read for statistics
  
  // 裁剪为空时无需调用后端，仍可作为成功读计数。
  if (trimmed_read && op.extent.length == 0) {
    // read size was trimmed to zero and it is expected to do nothing
    // a read operation of 0 bytes does *not* do nothing, this is why
    // the trimmed_read boolean is needed
  } else if (pool.info.is_erasure()) {
    // The initialisation below is required to silence a false positive
    // -Wmaybe-uninitialized warning
    std::optional<uint32_t> maybe_crc;
    // If there is a data digest and it is possible we are reading
    // entire object, pass the digest.  FillInVerifyExtent will
    // will check the oi.size again.
    // 只有从头覆盖全对象的读取才携带整对象摘要。
    if (oi.is_data_digest() && op.extent.offset == 0 &&
        op.extent.length >= oi.size)
      maybe_crc = oi.data_digest;

    // 纠删码直读只向本地分片取请求范围。
    if (ctx->op->ec_direct_read()) {
      int r = pgbackend->objects_read_local(
        soid, op.extent.offset, op.extent.length, op.flags, &osd_op.outdata);
      // 纠删码直读遇到介质错误时由修复入口回复 EAGAIN，让客户端改投主分片。
      if (r == -EIO) {
        r = rep_repair_primary_object(soid, ctx);
      }
      if (r >= 0) {
        bytes_read = r;
        // Don't update op.extent.length - causes issues with recursive
        // calls from operations like CHECKSUM
      } else if (r == -EAGAIN) {
        result = -EAGAIN;
      } else {
        result = r;
      }
      dout(20) << " EC local read for " << soid << " result=" << result << dendl;
    // 同步纠删码读要求优化后端和协程句柄，缺任一项时 ECSwitch 返回 EOPNOTSUPP。
    } else if (ctx->op->ec_sync_read()) {
      result = pgbackend->objects_read_sync(
        soid, op.extent.offset, op.extent.length, op.flags, &osd_op.outdata,
        oi.size, ctx->op->coro_handles);
      dout(20) << " EC sync read for " << soid << " result=" << result << dendl;
    } else {
      // 普通纠删码读先收集范围和输出位置，稍后由执行入口统一派发。
      ctx->pending_async_reads.push_back(
        make_pair(
          boost::make_tuple(op.extent.offset, op.extent.length, op.flags),
          make_pair(&osd_op.outdata,
		    // 分段回调回填长度与状态，满足条件时还会验证数据。
		    new FillInVerifyExtent(&op.extent.length, &osd_op.rval,
					   &osd_op.outdata, maybe_crc, oi.size,
					   osd, soid, op.flags))));
      dout(10) << " async_read noted for " << soid << dendl;

      // 再次解释相同序号时读取已填结果，避免重复派发。
      ctx->op_finishers[ctx->current_osd_subop_num].reset(
      new ReadFinisher(osd_op));
      // For async reads, op.extent.length will be updated by FillInVerifyExtent
      // 此时只能按计划读取的字节数记账。
      bytes_read = op.extent.length;
    }
  } else {
    // 复制池从后端同步取得实际读取字节数或错误码。
    int r = pgbackend->objects_read_sync(
      soid, op.extent.offset, op.extent.length, op.flags, &osd_op.outdata,
      oi.size, ctx->op->coro_handles);
    // whole object?  can we verify the checksum?
    // 只有确实读完整个对象才可用对象摘要核验数据。
    if (r >= 0 && op.extent.offset == 0 &&
        (uint64_t)r == oi.size && oi.is_data_digest()) {
      uint32_t crc = osd_op.outdata.crc32c(-1);
      if (oi.data_digest != crc) {
        osd->clog->error() << info.pgid << std::hex
                           << " full-object read crc 0x" << crc
                           << " != expected 0x" << oi.data_digest
                           << std::dec << " on " << soid;
        // 摘要不同按读错误进入同一修复决策。
        r = -EIO; // try repair later
      }
    }
    if (r == -EIO) {
      r = rep_repair_primary_object(soid, ctx);
    }
    // 成功时用实际返回量覆盖请求长度，允许短读。
    if (r >= 0) {
      op.extent.length = r;
      bytes_read = r;
    // 重试保留裁剪后的长度，其他失败清零有效长度。
    } else if (r == -EAGAIN) {
      result = -EAGAIN;
    } else {
      result = r;
      op.extent.length = 0;
    }
    dout(10) << " read got " << r << " / " << op.extent.length
	     << " bytes from obj " << soid << dendl;
  }
  if (result >= 0) {
    // 按一千零二十四字节向上取整累计读量，并登记一次读取。
    ctx->delta_stats.num_rd_kb += shift_round_up(bytes_read, 10);
    ctx->delta_stats.num_rd++;
  }
  return result;
}

// 稀疏读同时返回有效区间和按区间拼接的数据。
int PrimaryLogPG::do_sparse_read(OpContext *ctx, OSDOp& osd_op) {
  dout(20) << __func__ << dendl;
  auto& op = osd_op.op;
  auto& oi = ctx->new_obs.oi;
  auto& soid = oi.soid;
  uint64_t size = oi.size;
  uint64_t offset = op.extent.offset;
  uint64_t length = op.extent.length;
  uint64_t bytes_read = 0;  // Track actual bytes read for statistics

  // are we beyond truncate_size?
  // 先按较新的截断边界缩小可见范围，再裁剪请求长度。
  if ((oi.truncate_seq < op.extent.truncate_seq) &&
       (op.extent.offset + op.extent.length > op.extent.truncate_size) &&
       (size > op.extent.truncate_size)) {
    size = op.extent.truncate_size;
  }

  if (offset > size) {
    length = 0;
  } else if (offset + length > size) {
    length = size - offset;
  }

  ++ctx->num_read;
  // 非直读的纠删码路径把普通异步读结果转换为稀疏应答。
  if (pool.info.is_erasure() && !ctx->op->ec_direct_read()) {
    // translate sparse read to a normal one if not supported

    if (length > 0) {
      ctx->pending_async_reads.push_back(
        make_pair(
          boost::make_tuple(offset, length, op.flags),
          make_pair(
     &osd_op.outdata,
     // 转换回调保留起点，供返回区间使用对象内偏移。
     new ToSparseReadResult(&osd_op.rval, &osd_op.outdata, offset,
  		   &op.extent.length))));
      dout(10) << " async_read (was sparse_read) noted for " << soid << dendl;

      ctx->op_finishers[ctx->current_osd_subop_num].reset(
        new ReadFinisher(osd_op));
      // For async reads, op.extent.length will be updated by ToSparseReadResult
      bytes_read = length;
    } else {
      dout(10) << " sparse read ended up empty for " << soid << dendl;
      // 空范围也编码空区间表和空数据，保持协议结构。
      map<uint64_t, uint64_t> extents;
      encode(extents, osd_op.outdata);
      bufferlist data_bl;
      encode(data_bl, osd_op.outdata);
    }
  } else {
    // read into a buffer
    map<uint64_t, uint64_t> m;
    // 查询本地映射前先将对象字节范围转换为分片范围。
    auto [shard_offset, shard_length] = pgbackend->extent_to_shard_extent(offset, length);
    int r = osd->store->fiemap(ch, ghobject_t(soid, ghobject_t::NO_GEN,
  			      info.pgid.shard),
  	       shard_offset, shard_length, m);
    if (r < 0)  {
      return r;
    }

    bufferlist data_bl;
    // 只读取映射中存在的区间，遇到介质错误再进入修复路径。
    r = pgbackend->objects_readv_sync(soid, m, op.flags, &data_bl);
    if (r == -EIO) {
      r = rep_repair_primary_object(soid, ctx);
    }
    if (r < 0) {
      dout(10) << " sparse_read failed r=" << r << " from object " << soid << dendl;
      return r;
    }

    // Why SPARSE_READ need checksum? In fact, librbd always use sparse-read.
    // Maybe at first, there is no much whole objects. With continued use, more
    // and more whole object exist. So from this point, for spare-read add
    // checksum make sense.
    // 稀疏读取的实际字节数覆盖整个对象时才校验对象摘要。
    if ((uint64_t)r == oi.size && oi.is_data_digest()) {
      uint32_t crc = data_bl.crc32c(-1);
      if (oi.data_digest != crc) {
        osd->clog->error() << info.pgid << std::hex
          << " full-object read crc 0x" << crc
          << " != expected 0x" << oi.data_digest
          << std::dec << " on " << soid;
        r = rep_repair_primary_object(soid, ctx);
        if (r < 0) {
          return r;
        }
      }
    }

    bytes_read = r;
    // Only set op.extent.length for non-EC-direct-read to avoid issues
    // with recursive calls from operations like CHECKSUM
    // 直读保留原请求长度，其他路径回填实读字节数。
    if (!ctx->op->ec_direct_read()) {
      op.extent.length = r;
    }

    // 读取可能调整区间表，必须以最终映射和数据一起编码。
    encode(m, osd_op.outdata); // re-encode since it might be modified
    ::encode_destructively(data_bl, osd_op.outdata);

    dout(10) << " sparse_read got " << m.size() << " extents and " << r
             << " bytes from object " << soid << dendl;
  }

  ctx->delta_stats.num_rd_kb += shift_round_up(bytes_read, 10);
  ctx->delta_stats.num_rd++;
  return 0;
}

// 在同一暂存对象和事务上按序解释复合请求。
int PrimaryLogPG::do_osd_ops(OpContext *ctx, vector<OSDOp>& ops)
{
  int result = 0;
  SnapSetContext *ssc = ctx->obc->ssc;
  // 使用本轮新状态，让后续子操作看到前面生成的大小与属性。
  ObjectState& obs = ctx->new_obs;
  object_info_t& oi = obs.oi;
  const hobject_t& soid = oi.soid;
  // 存储内建校验且配置允许跳过时才省去上层数据摘要。
  const bool skip_data_digest = osd->store->has_builtin_csum() &&
    *osd->osd_skip_data_digest;

  PGTransaction* t = ctx->op_t.get();

  dout(10) << "do_osd_op " << soid << " " << ops << dendl;

  // 每次重入从零编号，以相同位置定位先前登记的完成器。
  ctx->current_osd_subop_num = 0;
  for (auto p = ops.begin(); p != ops.end(); ++p, ctx->current_osd_subop_num++, ctx->processed_subop_count++) {
    OSDOp& osd_op = *p;
    ceph_osd_op& op = osd_op.op;

    OpFinisher* op_finisher = nullptr;
    {
      // 完成器按子操作序号查找，同种操作出现多次也能区分。
      auto op_finisher_it = ctx->op_finishers.find(ctx->current_osd_subop_num);
      if (op_finisher_it != ctx->op_finishers.end()) {
        op_finisher = op_finisher_it->second.get();
      }
    }

    // TODO: check endianness (ceph_le32 vs uint32_t, etc.)
    // The fields in ceph_osd_op are little-endian (according to the definition in rados.h),
    // but the code in this function seems to treat them as native-endian.  What should the
    // tracepoints do?
    tracepoint(osd, do_osd_op_pre, soid.oid.name.c_str(), soid.snap.val, op.op, ceph_osd_op_name(op.op), op.flags);

    dout(10) << "do_osd_op  " << osd_op << dendl;

    auto bp = osd_op.indata.cbegin();

    // user-visible modifcation?
    // 先区分维护操作和用户写，决定收尾时是否自动递增用户版本。
    switch (op.op) {
      // non user-visible modifications
    case CEPH_OSD_OP_WATCH:
    case CEPH_OSD_OP_CACHE_EVICT:
    case CEPH_OSD_OP_CACHE_FLUSH:
    case CEPH_OSD_OP_CACHE_TRY_FLUSH:
    case CEPH_OSD_OP_UNDIRTY:
    case CEPH_OSD_OP_COPY_FROM:  // we handle user_version update explicitly
    case CEPH_OSD_OP_COPY_FROM2:
    case CEPH_OSD_OP_CACHE_PIN:
    case CEPH_OSD_OP_CACHE_UNPIN:
    case CEPH_OSD_OP_SET_REDIRECT:
    case CEPH_OSD_OP_SET_CHUNK:
    case CEPH_OSD_OP_TIER_PROMOTE:
    case CEPH_OSD_OP_TIER_FLUSH:
    case CEPH_OSD_OP_TIER_EVICT:
      break;
    default:
      // 普通带写标志的子操作使整笔请求具有用户修改语义。
      if (op.op & CEPH_OSD_OP_MODE_WR)
	ctx->user_modify = true;
    }

    // munge -1 truncate to 0 truncate
    // 将旧协议表示无截断的特殊组合归一为零。
    if (ceph_osd_op_uses_extent(op.op) &&
        op.extent.truncate_seq == 1 &&
        op.extent.truncate_size == (-1ULL)) {
      op.extent.truncate_size = 0;
      op.extent.truncate_seq = 0;
    }

    // munge ZERO -> TRUNCATE?  (don't munge to DELETE or we risk hosing attributes)
    // 有效清零范围覆盖对象尾部时可改用截断，保留对象属性。
    if (op.op == CEPH_OSD_OP_ZERO &&
        obs.exists &&
        op.extent.offset < *osd->osd_max_object_size &&
        op.extent.length >= 1 &&
        op.extent.length <= *osd->osd_max_object_size &&
	op.extent.offset + op.extent.length >= oi.size) {
      // 清零起点已在末尾之外时不扩展对象。
      if (op.extent.offset >= oi.size) {
        // no-op
	goto fail;
      }
      dout(10) << " munging ZERO " << op.extent.offset << "~" << op.extent.length
	       << " -> TRUNCATE " << op.extent.offset << " (old size is " << oi.size << ")" << dendl;
      op.op = CEPH_OSD_OP_TRUNCATE;
    }

    switch (op.op) {

      // --- READS ---

    case CEPH_OSD_OP_CMPEXT:
      ++ctx->num_read;
      tracepoint(osd, do_osd_op_pre_extent_cmp, soid.oid.name.c_str(),
		 soid.snap.val, oi.size, oi.truncate_seq, op.extent.offset,
		 op.extent.length, op.extent.truncate_size,
		 op.extent.truncate_seq);

      // 首次比较才取数，续跑直接读取已完成的比较结果。
      if (op_finisher == nullptr) {
	result = do_extent_cmp(ctx, osd_op);
      } else {
	result = op_finisher->execute();
      }
      break;

    case CEPH_OSD_OP_SYNC_READ:
      // 未启用优化的纠删码池不接受显式同步读。
      if (pool.info.is_erasure() && !pool.info.allows_ecoptimizations()) {
	result = -EOPNOTSUPP;
	break;
      } else if (pool.info.is_erasure() && pool.info.allows_ecoptimizations()) {
        // 设置同步读方式后复用下方普通读分支。
        ctx->op->set_ec_sync_read();
      }
      // fall through
    case CEPH_OSD_OP_READ:
      ++ctx->num_read;
      tracepoint(osd, do_osd_op_pre_read, soid.oid.name.c_str(),
		 soid.snap.val, oi.size, oi.truncate_seq, op.extent.offset,
		 op.extent.length, op.extent.truncate_size,
		 op.extent.truncate_seq);
      if (op_finisher == nullptr) {
	// 首个读偏移用于回复头，后续读取不再覆盖。
	if (!ctx->data_off) {
	  ctx->data_off = op.extent.offset;
	}
	result = do_read(ctx, osd_op);
      } else {
	// 重入复用原缓冲区和返回值，不重复计算读范围。
	result = op_finisher->execute();
      }
      break;

    case CEPH_OSD_OP_CHECKSUM:
      ++ctx->num_read;
      {
	tracepoint(osd, do_osd_op_pre_checksum, soid.oid.name.c_str(),
		   soid.snap.val, oi.size, oi.truncate_seq, op.checksum.type,
		   op.checksum.offset, op.checksum.length,
		   op.checksum.chunk_size);

	// 校验也按子操作位置区分首次计算和消费异步结果。
	if (op_finisher == nullptr) {
	  result = do_checksum(ctx, osd_op, &bp);
	} else {
	  result = op_finisher->execute();
	}
      }
      break;

    /* map extents */
    case CEPH_OSD_OP_MAPEXT:
      tracepoint(osd, do_osd_op_pre_mapext, soid.oid.name.c_str(), soid.snap.val, op.extent.offset, op.extent.length);
      // 查询物理区间的操作不支持纠删码布局。
      if (pool.info.is_erasure()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_read;
      {
	// read into a buffer
	bufferlist bl;
	// 向本地存储查询指定分片的已分配区间，负值直接作为错误。
	int r = osd->store->fiemap(ch, ghobject_t(soid, ghobject_t::NO_GEN,
						  info.pgid.shard),
				   op.extent.offset, op.extent.length, bl);
	auto bl_length = bl.length();
        osd_op.outdata = std::move(bl);
	if (r < 0)
	  result = r;
	else
	  ctx->delta_stats.num_rd_kb += shift_round_up(bl_length, 10);
	ctx->delta_stats.num_rd++;
	dout(10) << " map_extents done on object " << soid << dendl;
      }
      break;

    /* map extents */
    case CEPH_OSD_OP_SPARSE_READ:
      tracepoint(osd, do_osd_op_pre_sparse_read, soid.oid.name.c_str(),
		 soid.snap.val, oi.size, oi.truncate_seq, op.extent.offset,
		 op.extent.length, op.extent.truncate_size,
		 op.extent.truncate_seq);
      // 初次执行构造稀疏读，重入使用转换后的区间和状态。
      if (op_finisher == nullptr) {
	result = do_sparse_read(ctx, osd_op);
      } else {
	result = op_finisher->execute();
      }
      break;

    // 对象类方法与外层请求共用操作上下文及事务。
    case CEPH_OSD_OP_CALL:
      {
	string cname, mname;
	bufferlist indata;
	try {
	  bp.copy(op.cls.class_len, cname);
	  bp.copy(op.cls.method_len, mname);
	  bp.copy(op.cls.indata_len, indata);
	} catch (ceph::buffer::error& e) {
	  dout(10) << "call unable to decode class + method + indata" << dendl;
	  dout(30) << "in dump: ";
	  osd_op.indata.hexdump(*_dout);
	  *_dout << dendl;
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_call, soid.oid.name.c_str(), soid.snap.val, "???", "???");
	  break;
	}
	tracepoint(osd, do_osd_op_pre_call, soid.oid.name.c_str(), soid.snap.val, cname.c_str(), mname.c_str());

	ClassHandler::ClassData *cls;
	// 先加载对象类，再按请求的方法名定位具体实现。
	result = ClassHandler::get_instance().open_class(cname, &cls);
	ceph_assert(result == 0);   // init_op_flags() already verified this works.

	ClassHandler::ClassMethod *method = cls->get_method(mname);
	if (!method) {
	  dout(10) << "call method " << cname << "." << mname << " does not exist" << dendl;
	  result = -EOPNOTSUPP;
	  break;
	}

	int flags = method->get_flags();
	// 声明可写的类方法参与用户版本推进。
	if (flags & CLS_METHOD_WR)
	  ctx->user_modify = true;

	bufferlist outdata;
	dout(10) << "call method " << cname << "." << mname << dendl;
	// 保存调用前的读写次数，用差值核实方法是否越过声明的权限。
	int prev_rd = ctx->num_read;
	int prev_wr = ctx->num_write;
	result = method->exec((cls_method_context_t)&ctx, indata, outdata);

	// 未声明读却实际执行了读取时拒绝本次调用。
	if (ctx->num_read > prev_rd && !(flags & CLS_METHOD_RD)) {
	  derr << "method " << cname << "." << mname << " tried to read object but is not marked RD" << dendl;
	  result = -EIO;
	  break;
	}
	// 方法产生写入但没有写标志也要报错，避免在错误的锁模式下提交。
	if (ctx->num_write > prev_wr && !(flags & CLS_METHOD_WR)) {
	  derr << "method " << cname << "." << mname << " tried to update object but is not marked WR" << dendl;
	  result = -EIO;
	  break;
	}

	dout(10) << "method called response length=" << outdata.length() << dendl;
	op.extent.length = outdata.length();
	osd_op.outdata.claim_append(outdata);
	dout(30) << "out dump: ";
	osd_op.outdata.hexdump(*_dout);
	*_dout << dendl;
      }
      break;

    case CEPH_OSD_OP_STAT:
      // note: stat does not require RD
      {
	tracepoint(osd, do_osd_op_pre_stat, soid.oid.name.c_str(), soid.snap.val);

	// 只有可见对象才返回当前暂存大小和修改时间。
	if (obs.exists && !oi.is_whiteout()) {
	  encode(oi.size, osd_op.outdata);
	  encode(oi.mtime, osd_op.outdata);
	  dout(10) << "stat oi has " << oi.size << " " << oi.mtime << dendl;
	} else {
	  result = -ENOENT;
	  dout(10) << "stat oi object does not exist" << dendl;
	}

	ctx->delta_stats.num_rd++;
      }
      break;

    case CEPH_OSD_OP_ISDIRTY:
      ++ctx->num_read;
      {
	tracepoint(osd, do_osd_op_pre_isdirty, soid.oid.name.c_str(), soid.snap.val);
	bool is_dirty = obs.oi.is_dirty();
	encode(is_dirty, osd_op.outdata);
	ctx->delta_stats.num_rd++;
	result = 0;
      }
      break;

    case CEPH_OSD_OP_UNDIRTY:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_undirty, soid.oid.name.c_str(), soid.snap.val);
	// 清脏只在原对象确实为脏时要求更新元数据。
	if (oi.is_dirty()) {
	  ctx->undirty = true;  // see make_writeable()
	  ctx->modify = true;
	  ctx->delta_stats.num_wr++;
	}
      }
      break;

    case CEPH_OSD_OP_CACHE_TRY_FLUSH:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_try_flush, soid.oid.name.c_str(), soid.snap.val);
	// 尝试刷回要求本请求未持对象读写锁。
	if (ctx->lock_type != RWState::RWNONE) {
	  dout(10) << "cache-try-flush without SKIPRWLOCKS flag set" << dendl;
	  result = -EINVAL;
	  break;
	}
	if (pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE || obs.oi.has_manifest()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = 0;
	  break;
	}
	if (oi.is_cache_pinned()) {
	  dout(10) << "cache-try-flush on a pinned object, consider unpin this object first" << dendl;
	  result = -EPERM;
	  break;
	}
	if (oi.is_dirty()) {
	  // 以非阻塞模式启动刷回，已接管请求时关闭本轮上下文。
	  result = start_flush(ctx->op, ctx->obc, false, NULL, std::nullopt);
	  if (result == -EINPROGRESS)
	    result = -EAGAIN;
	} else {
	  result = 0;
	}
      }
      break;

    case CEPH_OSD_OP_CACHE_FLUSH:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_cache_flush, soid.oid.name.c_str(), soid.snap.val);
	// 阻塞刷回则必须已持锁，防止与普通写交错。
	if (ctx->lock_type == RWState::RWNONE) {
	  dout(10) << "cache-flush with SKIPRWLOCKS flag set" << dendl;
	  result = -EINVAL;
	  break;
	}
	if (pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE || obs.oi.has_manifest()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = 0;
	  break;
	}
	if (oi.is_cache_pinned()) {
	  dout(10) << "cache-flush on a pinned object, consider unpin this object first" << dendl;
	  result = -EPERM;
	  break;
	}
	hobject_t missing;
	if (oi.is_dirty()) {
	  // 传出缺失克隆的标识，供下方选择正确的等待队列。
	  result = start_flush(ctx->op, ctx->obc, true, &missing, std::nullopt);
	  if (result == -EINPROGRESS)
	    result = -EAGAIN;
	} else {
	  result = 0;
	}
	// Check special return value which has set missing_return
        // 依赖对象缺失时先排队等待可读，再返回重试状态。
        if (result == -ENOENT) {
          dout(10) << __func__ << " CEPH_OSD_OP_CACHE_FLUSH got ENOENT" << dendl;
	  ceph_assert(!missing.is_min());
	  wait_for_unreadable_object(missing, ctx->op);
	  // Error code which is used elsewhere when wait_for_unreadable_object() is used
	  result = -EAGAIN;
	}
      }
      break;

    case CEPH_OSD_OP_CACHE_EVICT:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_cache_evict, soid.oid.name.c_str(), soid.snap.val);
	if (pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE || obs.oi.has_manifest()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = 0;
	  break;
	}
	// 固定、尚脏或仍有监听者的对象都不允许直接驱逐。
	if (oi.is_cache_pinned()) {
	  dout(10) << "cache-evict on a pinned object, consider unpin this object first" << dendl;
	  result = -EPERM;
	  break;
	}
	if (oi.is_dirty()) {
	  result = -EBUSY;
	  break;
	}
	if (!oi.watchers.empty()) {
	  result = -EBUSY;
	  break;
	}
	if (soid.snap == CEPH_NOSNAP) {
	  // 驱逐头对象前确认没有仍占用快照集的克隆。
	  result = _verify_no_head_clones(soid, ssc->snapset);
	  if (result < 0)
	    break;
	}
	// 驱逐要求实际删除缓存副本，不能留下白化占位。
	result = _delete_oid(ctx, true, false);
	if (result >= 0) {
	  // mark that this is a cache eviction to avoid triggering normal
	  // make_writeable() clone creation in finish_ctx()
	  ctx->cache_operation = true;
	}
	osd->logger->inc(l_osd_tier_evict);
      }
      break;

    case CEPH_OSD_OP_GETXATTR:
      ++ctx->num_read;
      {
	string aname;
	bp.copy(op.xattr.name_len, aname);
	tracepoint(osd, do_osd_op_pre_getxattr, soid.oid.name.c_str(), soid.snap.val, aname.c_str());
	string name = "_" + aname;
	// 按用户属性名读取单个值，后端类型决定是否经过属性缓存。
	int r = getattr_maybe_cache(
	  ctx->obc,
	  name,
	  &(osd_op.outdata));
	if (r >= 0) {
	  op.xattr.value_len = osd_op.outdata.length();
	  result = 0;
	  ctx->delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
	} else
	  result = r;

	ctx->delta_stats.num_rd++;
      }
      break;

   case CEPH_OSD_OP_GETXATTRS:
      ++ctx->num_read;
      {
	tracepoint(osd, do_osd_op_pre_getxattrs, soid.oid.name.c_str(), soid.snap.val);
	map<string, bufferlist,less<>> out;
	// 批量读取只向客户端返回用户属性。
	result = getattrs_maybe_cache(
	  ctx->obc,
	  &out);

        bufferlist bl;
        encode(out, bl);
	ctx->delta_stats.num_rd_kb += shift_round_up(bl.length(), 10);
        ctx->delta_stats.num_rd++;
        osd_op.outdata.claim_append(bl);
      }
      break;

    case CEPH_OSD_OP_CMPXATTR:
      ++ctx->num_read;
      {
	string aname;
	bp.copy(op.xattr.name_len, aname);
	tracepoint(osd, do_osd_op_pre_cmpxattr, soid.oid.name.c_str(), soid.snap.val, aname.c_str());
	string name = "_" + aname;
	name[op.xattr.name_len + 1] = 0;

	bufferlist xattr;
	result = getattr_maybe_cache(
	  ctx->obc,
	  name,
	  &xattr);
	// 区分可继续比较的缺失状态和必须终止的读取错误。
	if (result < 0 && result != -EEXIST && result != -ENODATA)
	  break;

	ctx->delta_stats.num_rd++;
	ctx->delta_stats.num_rd_kb += shift_round_up(xattr.length(), 10);

	switch (op.xattr.cmp_mode) {
	case CEPH_OSD_CMPXATTR_MODE_STRING:
	  {
	    string val;
	    bp.copy(op.xattr.value_len, val);
	    val[op.xattr.value_len] = 0;
	    dout(10) << "CEPH_OSD_OP_CMPXATTR name=" << name << " val=" << val
		     << " op=" << (int)op.xattr.cmp_op << " mode=" << (int)op.xattr.cmp_mode << dendl;
	    // 字符串模式按指定关系比较原始属性内容。
	    result = do_xattr_cmp_str(op.xattr.cmp_op, val, xattr);
	  }
	  break;

        case CEPH_OSD_CMPXATTR_MODE_U64:
	  {
	    uint64_t u64val;
	    try {
	      // 数值模式先解出无符号整数，输入不完整则终止。
	      decode(u64val, bp);
	    }
	    catch (ceph::buffer::error& e) {
	      result = -EINVAL;
	      goto fail;
	    }
	    dout(10) << "CEPH_OSD_OP_CMPXATTR name=" << name << " val=" << u64val
		     << " op=" << (int)op.xattr.cmp_op << " mode=" << (int)op.xattr.cmp_mode << dendl;
	    result = do_xattr_cmp_u64(op.xattr.cmp_op, u64val, xattr);
	  }
	  break;

	default:
	  dout(10) << "bad cmp mode " << (int)op.xattr.cmp_mode << dendl;
	  result = -EINVAL;
	}

	// 比较为假转换为条件失败，保留真正的负错误码。
	if (!result) {
	  dout(10) << "comparison returned false" << dendl;
	  result = -ECANCELED;
	  break;
	}
	if (result < 0) {
	  dout(10) << "comparison returned " << result << " " << cpp_strerror(-result) << dendl;
	  break;
	}

	dout(10) << "comparison returned true" << dendl;
      }
      break;

    // 版本断言检查客户端可见版本，与 PG 日志版本无关。
    case CEPH_OSD_OP_ASSERT_VER:
      ++ctx->num_read;
      {
	uint64_t ver = op.assert_ver.ver;
	tracepoint(osd, do_osd_op_pre_assert_ver, soid.oid.name.c_str(), soid.snap.val, ver);
	// 零值无效，期望版本落后或超前分别返回不同错误。
	if (!ver) {
	  result = -EINVAL;
        } else if (ver < oi.user_version) {
	  result = -ERANGE;
        } else if (ver > oi.user_version) {
	  result = -EOVERFLOW;
        }
      }
      break;

    case CEPH_OSD_OP_GET_INTERNAL_VERSIONS: {
      ++ctx->num_read;
      std::map<shard_id_t, eversion_t> out;
      result = get_internal_versions(soid, &out);
      if (result >= 0) {
        encode(out, osd_op.outdata);
      }
    }
    break;

    case CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2: {
      ++ctx->num_read;
      std::map<shard_id_t, eversion_t> out;
      result = get_internal_versions_v2(soid, &out);
      if (result >= 0) {
        internal_versions_v2_response_t response{out};
        encode(response, osd_op.outdata);
      }
    }
    break;

    case CEPH_OSD_OP_LIST_WATCHERS:
      ++ctx->num_read;
      {
	tracepoint(osd, do_osd_op_pre_list_watchers, soid.oid.name.c_str(), soid.snap.val);
        obj_list_watch_response_t resp;

        map<pair<uint64_t, entity_name_t>, watch_info_t>::const_iterator oi_iter;
        // 按持久化监听记录逐项构造客户端可见的监听者列表。
        for (oi_iter = oi.watchers.begin(); oi_iter != oi.watchers.end();
                                       ++oi_iter) {
          dout(20) << "key cookie=" << oi_iter->first.first
               << " entity=" << oi_iter->first.second << " "
               << oi_iter->second << dendl;
          ceph_assert(oi_iter->first.first == oi_iter->second.cookie);
          ceph_assert(oi_iter->first.second.is_client());

          watch_item_t wi(oi_iter->first.second, oi_iter->second.cookie,
		 oi_iter->second.timeout_seconds, oi_iter->second.addr);
          resp.entries.push_back(wi);
        }

        resp.encode(osd_op.outdata, ctx->get_features());
        result = 0;

        ctx->delta_stats.num_rd++;
        break;
      }

    case CEPH_OSD_OP_LIST_SNAPS:
      ++ctx->num_read;
      {
	tracepoint(osd, do_osd_op_pre_list_snaps, soid.oid.name.c_str(), soid.snap.val);
        obj_list_snap_response_t resp;

        // 从头对象补取快照集，再按克隆编号生成列表。
        if (!ssc) {
	  ssc = ctx->obc->ssc = get_snapset_context(soid, false);
        }
        ceph_assert(ssc);
	dout(20) << " snapset " << ssc->snapset << dendl;

        int clonecount = ssc->snapset.clones.size();
	clonecount++;  // for head
        resp.clones.reserve(clonecount);
        for (auto clone_iter = ssc->snapset.clones.begin();
	     clone_iter != ssc->snapset.clones.end(); ++clone_iter) {
          clone_info ci;
          ci.cloneid = *clone_iter;

	  hobject_t clone_oid = soid;
	  clone_oid.snap = *clone_iter;

	  // 缺少克隆覆盖的快照编号时不能拼出可靠的列表。
	  auto p = ssc->snapset.clone_snaps.find(*clone_iter);
	  if (p == ssc->snapset.clone_snaps.end()) {
	    osd->clog->error() << "osd." << osd->whoami
			       << ": inconsistent clone_snaps found for oid "
			       << soid << " clone " << *clone_iter
			       << " snapset " << ssc->snapset;
	    result = -EINVAL;
	    break;
	  }
	  // 逆向遍历内部快照序列，按回复要求排列。
	  for (auto q = p->second.rbegin(); q != p->second.rend(); ++q) {
	    ci.snaps.push_back(*q);
	  }

          dout(20) << " clone " << *clone_iter << " snaps " << ci.snaps << dendl;

          map<snapid_t, interval_set<uint64_t> >::const_iterator coi;
          // 每个克隆还要提供它与更新版本共享的区间。
          coi = ssc->snapset.clone_overlap.find(ci.cloneid);
          if (coi == ssc->snapset.clone_overlap.end()) {
            osd->clog->error() << "osd." << osd->whoami
			       << ": inconsistent clone_overlap found for oid "
			      << soid << " clone " << *clone_iter;
            result = -EINVAL;
            break;
          }
          const interval_set<uint64_t> &o = coi->second;
          ci.overlap.reserve(o.num_intervals());
          for (interval_set<uint64_t>::const_iterator r = o.begin();
               r != o.end(); ++r) {
            ci.overlap.push_back(pair<uint64_t,uint64_t>(r.get_start(),
							 r.get_len()));
          }

          map<snapid_t, uint64_t>::const_iterator si;
          // 单独查出克隆形成时的大小，不能用当前头对象大小代替。
          si = ssc->snapset.clone_size.find(ci.cloneid);
          if (si == ssc->snapset.clone_size.end()) {
            osd->clog->error() << "osd." << osd->whoami
			       << ": inconsistent clone_size found for oid "
			       << soid << " clone " << *clone_iter;
            result = -EINVAL;
            break;
          }
          ci.size = si->second;

          resp.clones.push_back(ci);
        }
	if (result < 0) {
	  break;
	}
        // 白化头保留历史克隆信息，但不把当前头列为可见版本。
        if (!ctx->obc->obs.oi.is_whiteout()) {
          ceph_assert(obs.exists);
          clone_info ci;
          ci.cloneid = CEPH_NOSNAP;

          //Size for HEAD is oi.size
          ci.size = oi.size;

          resp.clones.push_back(ci);
        }
	resp.seq = ssc->snapset.seq;

        resp.encode(osd_op.outdata);
        result = 0;

        ctx->delta_stats.num_rd++;
        break;
      }

   case CEPH_OSD_OP_NOTIFY:
      ++ctx->num_read;
      {
	uint32_t timeout;
        bufferlist bl;

	try {
	  uint32_t ver; // obsolete
          decode(ver, bp);
	  decode(timeout, bp);
          decode(bl, bp);
	} catch (const ceph::buffer::error &e) {
	  timeout = 0;
	}
	tracepoint(osd, do_osd_op_pre_notify, soid.oid.name.c_str(), soid.snap.val, timeout);
	// 请求未提供有效超时时用默认通知期限。
	if (!timeout)
	  timeout = cct->_conf->osd_default_notify_timeout;

	notify_info_t n;
	n.timeout = timeout;
	// 分配通知编号供应答和后续确认匹配。
	n.notify_id = osd->get_next_id(get_osdmap_epoch());
	n.cookie = op.notify.cookie;
        n.bl = bl;
	// 暂存通知，等操作成功后才向监听者分发。
	ctx->notifies.push_back(n);

	// return our unique notify id to the client
	encode(n.notify_id, osd_op.outdata);
      }
      break;

    case CEPH_OSD_OP_NOTIFY_ACK:
      ++ctx->num_read;
      {
	try {
	  uint64_t notify_id = 0;
	  uint64_t watch_cookie = 0;
	  decode(notify_id, bp);
	  decode(watch_cookie, bp);
	  bufferlist reply_bl;
	  // 新格式确认可在监听标识后附带回复数据。
	  if (!bp.end()) {
	    decode(reply_bl, bp);
	  }
	  tracepoint(osd, do_osd_op_pre_notify_ack, soid.oid.name.c_str(), soid.snap.val, notify_id, watch_cookie, "Y");
	  OpContext::NotifyAck ack(notify_id, watch_cookie, reply_bl);
	  ctx->notify_acks.push_back(ack);
	} catch (const ceph::buffer::error &e) {
	  tracepoint(osd, do_osd_op_pre_notify_ack, soid.oid.name.c_str(), soid.snap.val, op.watch.cookie, 0, "N");
	  // 新格式解码失败时回退到旧式确认字段。
	  OpContext::NotifyAck ack(
	    // op.watch.cookie is actually the notify_id for historical reasons
	    op.watch.cookie
	    );
	  ctx->notify_acks.push_back(ack);
	}
      }
      break;

    case CEPH_OSD_OP_SETALLOCHINT:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_setallochint, soid.oid.name.c_str(), soid.snap.val, op.alloc_hint.expected_object_size, op.alloc_hint.expected_write_size);
	maybe_create_new_object(ctx);
	oi.expected_object_size = op.alloc_hint.expected_object_size;
	oi.expected_write_size = op.alloc_hint.expected_write_size;
	oi.alloc_hint_flags = op.alloc_hint.flags;
        // 将预期对象大小和写入粒度作为分配提示交给事务。
        t->set_alloc_hint(soid, op.alloc_hint.expected_object_size,
                          op.alloc_hint.expected_write_size,
			  op.alloc_hint.flags);
      }
      break;


      // --- WRITES ---

      // -- object data --

    // 局部写先校验载荷和追加约束，再按截断序号决定可写范围。
    case CEPH_OSD_OP_WRITE:
      ++ctx->num_write;
      result = 0;
      { // write
        __u32 seq = oi.truncate_seq;
	tracepoint(osd, do_osd_op_pre_write, soid.oid.name.c_str(), soid.snap.val, oi.size, seq, op.extent.offset, op.extent.length, op.extent.truncate_size, op.extent.truncate_seq);
	// 声明长度必须与实际输入字节完全相符。
	if (op.extent.length != osd_op.indata.length()) {
	  result = -EINVAL;
	  break;
	}

	// 池策略可提示后端写完无需保留缓存。
	if (pool.info.has_flag(pg_pool_t::FLAG_WRITE_FADVISE_DONTNEED))
	  op.flags = op.flags | CEPH_OSD_OP_FLAG_FADVISE_DONTNEED;

	// 仅允许对齐追加的池先检查起点是否满足布局要求。
	if (pool.info.requires_aligned_append() &&
	    (op.extent.offset % pool.info.required_alignment() != 0)) {
	  result = -EOPNOTSUPP;
	  break;
	}

	// 新对象只能从零开始追加，已有对象只能从当前末尾追加。
	if (!obs.exists) {
	  if (pool.info.requires_aligned_append() && op.extent.offset) {
	    result = -EOPNOTSUPP;
	    break;
	  }
	} else if (op.extent.offset != oi.size &&
		   pool.info.requires_aligned_append()) {
	  result = -EOPNOTSUPP;
	  break;
	}

        // 迟到的旧代写可以覆盖仍存在的部分，不能重新长出已截断的尾部。
        if (seq && (seq > op.extent.truncate_seq) &&
            (op.extent.offset + op.extent.length > oi.size)) {
	  // old write, arrived after trimtrunc
	  op.extent.length = (op.extent.offset > oi.size ? 0 : oi.size - op.extent.offset);
	  dout(10) << " old truncate_seq " << op.extent.truncate_seq << " < current " << seq
		   << ", adjusting write length to " << op.extent.length << dendl;
	  bufferlist t;
	  // 载荷与裁剪后的有效长度同步缩短。
	  t.substr_of(osd_op.indata, 0, op.extent.length);
	  osd_op.indata.swap(t);
        }
	// 较新截断先于本次数据写入生效。
	if (op.extent.truncate_seq > seq) {
	  // write arrives before trimtrunc
	  if (obs.exists && !oi.is_whiteout()) {
	    dout(10) << " truncate_seq " << op.extent.truncate_seq << " > current " << seq
		     << ", truncating to " << op.extent.truncate_size << dendl;
	    // 已有实体先截到请求边界，同时记下代次防止旧写复活。
	    t->truncate(soid, op.extent.truncate_size);
	    oi.truncate_seq = op.extent.truncate_seq;
	    oi.truncate_size = op.extent.truncate_size;
	    if (oi.size > op.extent.truncate_size) {
	      interval_set<uint64_t> trim;
	      // 被截掉的尾部既影响克隆共享范围也影响后续恢复。
	      trim.insert(op.extent.truncate_size,
	        oi.size - op.extent.truncate_size);
	      ctx->modified_ranges.union_of(trim);
	      ctx->clean_regions.mark_data_region_dirty(op.extent.truncate_size, oi.size - op.extent.truncate_size);
	      oi.clear_data_digest();
	    }
	    if (op.extent.truncate_size != oi.size) {
              // 按截断前后大小之差调整逻辑字节数。
              truncate_update_size_and_usage(ctx->delta_stats,
                                             oi,
                                             op.extent.truncate_size);
	      //truncate modify oi.size, need clear old data_digest and DIGEST flag
	      oi.clear_data_digest();
	    }
	  } else {
	    dout(10) << " truncate_seq " << op.extent.truncate_seq << " > current " << seq
		     << ", but object is new" << dendl;
	    // 尚无有效实体时只记住截断信息，稍后再创建。
	    oi.truncate_seq = op.extent.truncate_seq;
	    oi.truncate_size = op.extent.truncate_size;
	  }
	}
	// 以修正后的字节范围检查对象大小限制。
	result = check_offset_and_length(
	  op.extent.offset, op.extent.length,
	  *osd->osd_max_object_size, get_dpp());
	if (result < 0)
	  break;

	// 校验通过后才创建对象或撤销白化标志。
	maybe_create_new_object(ctx);

	// 零字节写也可能通过偏移扩展对象。
	if (op.extent.length == 0) {
	  if (op.extent.offset > oi.size) {
	    // 旧代请求不能凭空写越过较新的截断位置。
	    if (seq && (seq > op.extent.truncate_seq)) {
	      //do nothing
	      //write arrived after truncate, we should not truncate to offset
	    } else {
	      // 有效空写以截断操作把对象扩展到指定偏移。
	      t->truncate(
	        soid, op.extent.offset);
	      truncate_update_size_and_usage(ctx->delta_stats, oi,
	                                     op.extent.offset);
	      oi.clear_data_digest();
	    }
	  } else {
	    // 大小未变时仍为该对象登记空操作。
	    t->nop(soid);
	  }
	} else {
	  // 非空写把裁剪后的数据和访问提示追加到事务。
	  t->write(
	    soid, op.extent.offset, op.extent.length, osd_op.indata, op.flags);
	}

	// 从零覆盖全部旧内容时可由本次输入重新计算摘要。
	if (op.extent.offset == 0 && op.extent.length >= oi.size
            && !skip_data_digest) {
	  obs.oi.set_data_digest(osd_op.indata.crc32c(-1));
	// 恰好追加且原摘要可用时可以在旧摘要上继续计算。
	} else if (op.extent.offset == oi.size && obs.oi.is_data_digest()) {
          if (skip_data_digest) {
            obs.oi.clear_data_digest();
          } else {
	    obs.oi.set_data_digest(osd_op.indata.crc32c(obs.oi.data_digest));
          }
	} else {
	  // 局部覆盖无法仅凭新数据推导整对象摘要。
	  obs.oi.clear_data_digest();
        }
	// 同步更新对象大小、写入统计和快照修改区间。
	write_update_size_and_usage(ctx->delta_stats, oi, ctx->modified_ranges,
				    op.extent.offset, op.extent.length);
	// 标出本次写覆盖的字节，恢复不能把它们当作未变区域。
	ctx->clean_regions.mark_data_region_dirty(op.extent.offset, op.extent.length);
	dout(10) << "clean_regions modified" << ctx->clean_regions << dendl;
      }
      break;

    // 整对象写以输入长度为最终大小，允许比旧对象更短。
    case CEPH_OSD_OP_WRITEFULL:
      ++ctx->num_write;
      result = 0;
      { // write full object
	tracepoint(osd, do_osd_op_pre_writefull, soid.oid.name.c_str(), soid.snap.val, oi.size, 0, op.extent.length);

	if (op.extent.length != osd_op.indata.length()) {
	  result = -EINVAL;
	  break;
	}
	// 从零校验完整新长度，忽略局部写才使用的起点。
	result = check_offset_and_length(
	  0, op.extent.length,
          *osd->osd_max_object_size, get_dpp());
	if (result < 0)
	  break;

	if (pool.info.has_flag(pg_pool_t::FLAG_WRITE_FADVISE_DONTNEED))
	  op.flags = op.flags | CEPH_OSD_OP_FLAG_FADVISE_DONTNEED;

	maybe_create_new_object(ctx);
	// 纠删码先清空旧布局，复制池仅在缩短时截去旧尾。
	if (pool.info.is_erasure()) {
	  t->truncate(soid, 0);
	} else if (obs.exists && op.extent.length < oi.size) {
	  t->truncate(soid, op.extent.length);
	}
	// 空载荷也保留前面的创建或截断效果。
	if (op.extent.length) {
	  t->write(soid, 0, op.extent.length, osd_op.indata, op.flags);
	}
        // 整体替换后按摘要策略重新计算或清除旧值。
        if (!skip_data_digest) {
	  obs.oi.set_data_digest(osd_op.indata.crc32c(-1));
        } else {
	  obs.oi.clear_data_digest();
	}
        // 新旧范围取较大者，保证被删除的尾部也标为已修改。
        ctx->clean_regions.mark_data_region_dirty(0,
          std::max((uint64_t)op.extent.length, oi.size));
	write_update_size_and_usage(ctx->delta_stats, oi, ctx->modified_ranges,
	    0, op.extent.length, true);
      }
      break;

    case CEPH_OSD_OP_WRITESAME:
      ++ctx->num_write;
      tracepoint(osd, do_osd_op_pre_writesame, soid.oid.name.c_str(), soid.snap.val, oi.size, op.writesame.offset, op.writesame.length, op.writesame.data_length);
      // 将重复模式展开为普通写所需的数据。
      result = do_writesame(ctx, osd_op);
      break;

    case CEPH_OSD_OP_ROLLBACK :
      ++ctx->num_write;
      tracepoint(osd, do_osd_op_pre_rollback, soid.oid.name.c_str(), soid.snap.val);
      // 回滚可能等待快照恢复或提升，返回码决定是否暂停。
      result = _rollback_to(ctx, osd_op);
      break;

    case CEPH_OSD_OP_ZERO:
      tracepoint(osd, do_osd_op_pre_zero, soid.oid.name.c_str(), soid.snap.val, op.extent.offset, op.extent.length);
      // 只允许对齐追加的布局不支持原地清零。
      if (pool.info.requires_aligned_append()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_write;
      { // zero
	result = check_offset_and_length(
	  op.extent.offset, op.extent.length,
          *osd->osd_max_object_size, get_dpp());
	if (result < 0)
	  break;

	// 仅清零现有非白化对象的非空范围。
	if (op.extent.length && obs.exists && !oi.is_whiteout()) {
	  t->zero(soid, op.extent.offset, op.extent.length);
	  interval_set<uint64_t> ch;
	  ch.insert(op.extent.offset, op.extent.length);
	  // 同步标记快照修改范围和恢复脏区，旧摘要不再有效。
	  ctx->modified_ranges.union_of(ch);
	  ctx->clean_regions.mark_data_region_dirty(op.extent.offset, op.extent.length);
	  ctx->delta_stats.num_wr++;
	  oi.clear_data_digest();
	} else {
	  // no-op
	}
      }
      break;
    case CEPH_OSD_OP_CREATE:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_create, soid.oid.name.c_str(), soid.snap.val);
	// 排他创建只与实际可见的已有对象冲突。
	if (obs.exists && !oi.is_whiteout() &&
	    (op.flags & CEPH_OSD_OP_FLAG_EXCL)) {
          result = -EEXIST; /* this is an exclusive create */
	} else {
	  // 兼容携带类别信息的旧请求，编码损坏则拒绝创建。
	  if (osd_op.indata.length()) {
	    auto p = osd_op.indata.cbegin();
	    string category;
	    try {
	      decode(category, p);
	    }
	    catch (ceph::buffer::error& e) {
	      result = -EINVAL;
	      goto fail;
	    }
	    // category is no longer implemented.
	  }
	  // 让首次创建和已经存在时的空操作共用事务路径。
	  maybe_create_new_object(ctx);
	  t->nop(soid);
	}
      }
      break;

    case CEPH_OSD_OP_TRIMTRUNC:
      // 把旧式截断大小转成普通截断使用的目标偏移。
      op.extent.offset = op.extent.truncate_size;
      // falling through

    case CEPH_OSD_OP_TRUNCATE:
      tracepoint(osd, do_osd_op_pre_truncate, soid.oid.name.c_str(), soid.snap.val, oi.size, oi.truncate_seq, op.extent.offset, op.extent.length, op.extent.truncate_size, op.extent.truncate_seq);
      if (pool.info.requires_aligned_append()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_write;
      result = 0;
      {
	// truncate
	// 对不存在或已白化的对象截断不会创建实体。
	if (!obs.exists || oi.is_whiteout()) {
	  dout(10) << " object dne, truncate is a no-op" << dendl;
	  break;
	}

        result = check_offset_and_length(
	  op.extent.offset, op.extent.length,
          *osd->osd_max_object_size, get_dpp());
        if (result < 0)
	  break;

	if (op.extent.truncate_seq) {
	  ceph_assert(op.extent.offset == op.extent.truncate_size);
	  // 已应用同一代或更新一代截断时跳过重复修改。
	  if (op.extent.truncate_seq <= oi.truncate_seq) {
	    dout(10) << " truncate seq " << op.extent.truncate_seq << " <= current " << oi.truncate_seq
		     << ", no-op" << dendl;
	    break; // old
	  }
	  dout(10) << " truncate seq " << op.extent.truncate_seq << " > current " << oi.truncate_seq
		   << ", truncating" << dendl;
	  oi.truncate_seq = op.extent.truncate_seq;
	  oi.truncate_size = op.extent.truncate_size;
	}

	maybe_create_new_object(ctx);
	// 在事务内调整对象大小，再分别记录缩短和扩展的影响。
	t->truncate(soid, op.extent.offset);
	if (oi.size > op.extent.offset) {
	  interval_set<uint64_t> trim;
	  // 缩短移除的区间不再与旧克隆共享。
	  trim.insert(op.extent.offset, oi.size-op.extent.offset);
	  ctx->modified_ranges.union_of(trim);
	  ctx->clean_regions.mark_data_region_dirty(op.extent.offset, oi.size - op.extent.offset);
	} else if (oi.size < op.extent.offset) {
          // 扩展出的新区域也必须在恢复时视作已改动。
          ctx->clean_regions.mark_data_region_dirty(oi.size, op.extent.offset - oi.size);
        }
	if (op.extent.offset != oi.size) {
          // 按大小变化记账，写次数独立累计。
          truncate_update_size_and_usage(ctx->delta_stats,
                                         oi,
                                         op.extent.offset);
	}
	ctx->delta_stats.num_wr++;
	// do no set exists, or we will break above DELETE -> TRUNCATE munging.

	oi.clear_data_digest();
      }
      break;

    case CEPH_OSD_OP_DELETE:
      ++ctx->num_write;
      result = 0;
      tracepoint(osd, do_osd_op_pre_delete, soid.oid.name.c_str(), soid.snap.val);
      {
	// 删除时将忽略缓存标志作为尽量不白化的偏好。
	result = _delete_oid(ctx, false, ctx->ignore_cache);
      }
      break;

    case CEPH_OSD_OP_WATCH:
      ++ctx->num_write;
      result = 0;
      {
	tracepoint(osd, do_osd_op_pre_watch, soid.oid.name.c_str(), soid.snap.val,
		   op.watch.cookie, op.watch.op);
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	result = 0;
        uint64_t cookie = op.watch.cookie;
        entity_name_t entity = ctx->reqid.name;
	ObjectContextRef obc = ctx->obc;

	dout(10) << "watch " << ceph_osd_watch_op_name(op.watch.op)
		 << ": ctx->obc=" << (void *)obc.get() << " cookie=" << cookie
                 << " oi.version=" << oi.version.version << dendl;
	dout(10) << "watch: oi.user_version=" << oi.user_version<< dendl;
	dout(10) << "watch: peer_addr="
	  << ctx->op->get_req()->get_connection()->get_peer_addr() << dendl;

	uint32_t timeout = cct->_conf->osd_client_watch_timeout;
	if (op.watch.timeout != 0) {
	  timeout = op.watch.timeout;
	}

	watch_info_t w(cookie, timeout,
	  ctx->op->get_req()->get_connection()->get_peer_addr());
	// 新建监听以客户端身份和标识共同判重。
	if (op.watch.op == CEPH_OSD_WATCH_OP_WATCH ||
	    op.watch.op == CEPH_OSD_WATCH_OP_LEGACY_WATCH) {
	  if (oi.watchers.count(make_pair(cookie, entity))) {
	    dout(10) << " found existing watch " << w << " by " << entity << dendl;
	  } else {
	    dout(10) << " registered new watch " << w << " by " << entity << dendl;
	    oi.watchers[make_pair(cookie, entity)] = w;
	    // 即便没有写数据，也要通过事务持久化新增的监听信息。
	    t->nop(soid);  // make sure update the object_info on disk!
	  }
	  bool will_ping = (op.watch.op == CEPH_OSD_WATCH_OP_WATCH);
	  ctx->watch_connects.push_back(make_pair(w, will_ping));
        } else if (op.watch.op == CEPH_OSD_WATCH_OP_RECONNECT) {
	  // 重连只恢复已有登记，不能凭新连接新建持久化监听。
	  if (!oi.watchers.count(make_pair(cookie, entity))) {
	    result = -ENOTCONN;
	    break;
	  }
	  dout(10) << " found existing watch " << w << " by " << entity << dendl;
	  ctx->watch_connects.push_back(make_pair(w, true));
        } else if (op.watch.op == CEPH_OSD_WATCH_OP_PING) {
	  /* Note: WATCH with PING doesn't cause may_write() to return true,
	   * so if there is nothing else in the transaction, this is going
	   * to run do_osd_op_effects, but not write out a log entry */
	  if (!oi.watchers.count(make_pair(cookie, entity))) {
	    result = -ENOTCONN;
	    break;
	  }
	  map<pair<uint64_t,entity_name_t>,WatchRef>::iterator p =
	    obc->watchers.find(make_pair(cookie, entity));
	  // 心跳还需确认内存里的监听仍与连接相符。
	  if (p == obc->watchers.end() ||
	      !p->second->is_connected()) {
	    // client needs to reconnect
	    result = -ETIMEDOUT;
	    break;
	  }
	  dout(10) << " found existing watch " << w << " by " << entity << dendl;
	  p->second->got_ping(ceph_clock_now());
	  result = 0;
        } else if (op.watch.op == CEPH_OSD_WATCH_OP_UNWATCH) {
	  map<pair<uint64_t, entity_name_t>, watch_info_t>::iterator oi_iter =
	    oi.watchers.find(make_pair(cookie, entity));
	  // 取消监听同时修改持久化记录并安排成功后断开。
	  if (oi_iter != oi.watchers.end()) {
	    dout(10) << " removed watch " << oi_iter->second << " by "
		     << entity << dendl;
            oi.watchers.erase(oi_iter);
	    t->nop(soid);  // update oi on disk
	    ctx->watch_disconnects.push_back(
	      watch_disconnect_t(cookie, entity, false));
	  } else {
	    dout(10) << " can't remove: no watch by " << entity << dendl;
	  }
        }
      }
      break;

    case CEPH_OSD_OP_CACHE_PIN:
      tracepoint(osd, do_osd_op_pre_cache_pin, soid.oid.name.c_str(), soid.snap.val);
      if ((!pool.info.is_tier() ||
	  pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE)) {
        result = -EINVAL;
        dout(10) << " pin object is only allowed on the cache tier " << dendl;
        break;
      }
      ++ctx->num_write;
      result = 0;
      {
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  break;
	}

	// 首次固定才递增计数，重复请求不会重复计入。
	if (!oi.is_cache_pinned()) {
	  oi.set_flag(object_info_t::FLAG_CACHE_PIN);
	  ctx->modify = true;
	  ctx->delta_stats.num_objects_pinned++;
	  ctx->delta_stats.num_wr++;
	}
      }
      break;

    case CEPH_OSD_OP_CACHE_UNPIN:
      tracepoint(osd, do_osd_op_pre_cache_unpin, soid.oid.name.c_str(), soid.snap.val);
      if ((!pool.info.is_tier() ||
	  pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE)) {
        result = -EINVAL;
        dout(10) << " pin object is only allowed on the cache tier " << dendl;
        break;
      }
      ++ctx->num_write;
      result = 0;
      {
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  break;
	}

	// 只有原先固定时才撤销标记和计数。
	if (oi.is_cache_pinned()) {
	  oi.clear_flag(object_info_t::FLAG_CACHE_PIN);
	  ctx->modify = true;
	  ctx->delta_stats.num_objects_pinned--;
	  ctx->delta_stats.num_wr++;
	}
      }
      break;

    case CEPH_OSD_OP_SET_REDIRECT:
      ++ctx->num_write;
      result = 0;
      {
	if (pool.info.is_tier()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	if (get_osdmap()->require_osd_release < ceph_release_t::luminous) {
	  result = -EOPNOTSUPP;
	  break;
	}

	object_t target_name;
	object_locator_t target_oloc;
	snapid_t target_snapid = (uint64_t)op.copy_from.snapid;
	version_t target_version = op.copy_from.src_version;
	try {
	  decode(target_name, bp);
	  decode(target_oloc, bp);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  goto fail;
	}
	pg_t raw_pg;
	// 先根据目标定位信息求出完整对象标识，再排除自重定向。
	result = get_osdmap()->object_locator_to_pg(target_name, target_oloc, raw_pg);
	if (result < 0) {
	  dout(5) << " pool information is invalid: " << result << dendl;
	  break;
	}
	hobject_t target(target_name, target_oloc.key, target_snapid,
		raw_pg.ps(), raw_pg.pool(),
		target_oloc.nspace);
	if (target == soid) {
	  dout(20) << " set-redirect self is invalid" << dendl;
	  result = -EINVAL;
	  break;
	}

	bool need_reference = (osd_op.op.flags & CEPH_OSD_OP_FLAG_WITH_REFERENCE);
	bool has_reference = (oi.flags & object_info_t::FLAG_REDIRECT_HAS_REFERENCE);
	// 已持有重定向引用时拒绝再次设置。
	if (has_reference) {
	  result = -EINVAL;
	  dout(5) << " the object is already a manifest " << dendl;
	  break;
	}
	// 需要新引用时先向目标异步加引用，重入由完成器续接。
	if (op_finisher == nullptr && need_reference) {
	  // start
	  ctx->op_finishers[ctx->current_osd_subop_num].reset(
	    new SetManifestFinisher(osd_op));
	  ManifestOpRef mop = std::make_shared<ManifestOp>(ctx->obc, new RefCountCallback(ctx, osd_op));
	  auto* fin = new C_SetManifestRefCountDone(this, soid, 0);
	  ceph_tid_t tid = refcount_manifest(soid, target, 
					      refcount_t::INCREMENT_REF, fin, std::nullopt);
	  fin->tid = tid;
	  mop->num_chunks++;
	  // 保存引用操作编号以识别迟到的回调。
	  mop->tids[0] = tid;
	  manifest_ops[soid] = mop;
	  // 引用尚未确定时阻塞对象，保留本轮上下文。
	  ctx->obc->start_block();
	  result = -EINPROGRESS;
	} else {
	  // finish
	  if (op_finisher) {
	    result = op_finisher->execute();
	    ceph_assert(result == 0);
	  }

	  if (!oi.has_manifest() && !oi.manifest.is_redirect())
	    ctx->delta_stats.num_objects_manifest++;

	  oi.set_flag(object_info_t::FLAG_MANIFEST);
	  oi.manifest.redirect_target = target;
	  oi.manifest.type = object_manifest_t::TYPE_REDIRECT;
	  // 安装重定向后清空本地数据及原有映射。
	  t->truncate(soid, 0);
          ctx->clean_regions.mark_data_region_dirty(0, oi.size);
	  if (oi.is_omap() && pool.info.supports_omap()) {
	    t->omap_clear(soid);
	    obs.oi.clear_omap_digest();
	    obs.oi.clear_flag(object_info_t::FLAG_OMAP);
            ctx->clean_regions.mark_omap_dirty();
	  }
          write_update_size_and_usage(ctx->delta_stats, oi, ctx->modified_ranges,
	    0, oi.size, false);
	  ctx->delta_stats.num_bytes -= oi.size;
	  oi.size = 0;
	  oi.new_object();
	  oi.user_version = target_version;
	  ctx->user_at_version = target_version;
	  /* rm_attrs */
	  map<string,bufferlist,less<>> rmattrs;
	  result = getattrs_maybe_cache(ctx->obc, &rmattrs);
	  if (result < 0) {
	    dout(10) << __func__ << " error: " << cpp_strerror(result) << dendl;
	    return result;
	  }
	  map<string, bufferlist>::iterator iter;
	  // 逐个移除本地用户属性，后续访问转向目标。
	  for (iter = rmattrs.begin(); iter != rmattrs.end(); ++iter) {
	    const string& name = iter->first;
	    t->rmattr(soid, name);
	  }
	  if (!has_reference && need_reference) {
	    oi.set_flag(object_info_t::FLAG_REDIRECT_HAS_REFERENCE);
	  }
	  dout(10) << "set-redirect oid:" << oi.soid << " user_version: " << oi.user_version << dendl;
	  if (op_finisher) {
	    ctx->op_finishers.erase(ctx->current_osd_subop_num);
	  }
	}
      }

      break;

    case CEPH_OSD_OP_SET_CHUNK:
      ++ctx->num_write;
      result = 0;
      {
	if (pool.info.is_tier()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	if (get_osdmap()->require_osd_release < ceph_release_t::luminous) {
	  result = -EOPNOTSUPP;
	  break;
	}
	if (oi.manifest.is_redirect()) {
	  result = -EINVAL;
	  goto fail;
	}

	object_locator_t tgt_oloc;
	uint64_t src_offset, src_length, tgt_offset;
	object_t tgt_name;
	try {
	  decode(src_offset, bp);
	  decode(src_length, bp);
	  decode(tgt_oloc, bp);
	  decode(tgt_name, bp);
	  decode(tgt_offset, bp);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  goto fail;
	}

	// 分块区间必须非空且落在对象现有字节范围内。
	if (!src_length) {
	  result = -EINVAL;
	  goto fail;
	}
	if (src_offset + src_length > oi.size) {
	  result = -ERANGE;
	  goto fail;
	}
	// 这里只接受带引用的分块，纠删码池也不支持此设置。
	if (!(osd_op.op.flags & CEPH_OSD_OP_FLAG_WITH_REFERENCE)) {
	  result = -EOPNOTSUPP;
	  break;
	}
	if (pool.info.is_erasure()) {
	  result = -EOPNOTSUPP;
	  break;
	}

	// 逐段检查新范围与现有映射是否相交。
	for (auto &p : oi.manifest.chunk_map) {
	  interval_set<uint64_t> chunk;
	  chunk.insert(p.first, p.second.length);
	  if (chunk.intersects(src_offset, src_length)) {
	    dout(20) << __func__ << " overlapped !! offset: " << src_offset << " length: " << src_length
		    << " chunk_info: " << p << dendl;
	    result = -EOPNOTSUPP;
	    goto fail;
	  }
	}

	pg_t raw_pg;
	chunk_info_t chunk_info;
	result = get_osdmap()->object_locator_to_pg(tgt_name, tgt_oloc, raw_pg);
	if (result < 0) {
	  dout(5) << " pool information is invalid: " << result << dendl;
	  break;
	}
	hobject_t target(tgt_name, tgt_oloc.key, snapid_t(),
			 raw_pg.ps(), raw_pg.pool(),
			 tgt_oloc.nspace);
	bool has_reference = (oi.manifest.chunk_map.find(src_offset) != oi.manifest.chunk_map.end()) &&
			     (oi.manifest.chunk_map[src_offset].test_flag(chunk_info_t::FLAG_HAS_REFERENCE));
	if (has_reference) {
	  result = -EINVAL;
	  dout(5) << " the object is already a manifest " << dendl;
	  break;
	}
	chunk_info.oid = target;
	chunk_info.offset = tgt_offset;
	chunk_info.length = src_length;
	if (op_finisher == nullptr)  {
	  // start
	  ctx->op_finishers[ctx->current_osd_subop_num].reset(
	    new SetManifestFinisher(osd_op));
	  object_manifest_t set_chunk;
	  bool need_inc_ref = false;
	  set_chunk.chunk_map[src_offset] = chunk_info;
	  // 只为引用关系真正增加的块异步发起加引用。
	  need_inc_ref = inc_refcount_by_set(ctx, set_chunk, osd_op);
	  if (need_inc_ref) {
	    result = -EINPROGRESS;
	    break;
	  }
	}
	if (op_finisher) {
	  result = op_finisher->execute();
	  ceph_assert(result == 0);
	}

	// 将源偏移映射到目标对象及其区间，并登记持有引用。
	oi.manifest.chunk_map[src_offset] = chunk_info;
	if (!oi.has_manifest() && !oi.manifest.is_chunked())
	  ctx->delta_stats.num_objects_manifest++;
	oi.set_flag(object_info_t::FLAG_MANIFEST);
	oi.manifest.type = object_manifest_t::TYPE_CHUNKED;
	if (!has_reference) {
	  oi.manifest.chunk_map[src_offset].set_flag(chunk_info_t::FLAG_HAS_REFERENCE);
	}
	// 标明元数据已改变，同时避免按普通脏写再次调整引用。
	ctx->modify = true;
	ctx->cache_operation = true;

	dout(10) << "set-chunked oid:" << oi.soid << " user_version: " << oi.user_version
		 << " chunk_info: " << chunk_info << dendl;
	if (op_finisher) {
	  ctx->op_finishers.erase(ctx->current_osd_subop_num);
	}
      }

      break;

    case CEPH_OSD_OP_TIER_PROMOTE:
      ++ctx->num_write;
      result = 0;
      {
	if (pool.info.is_tier()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	if (get_osdmap()->require_osd_release < ceph_release_t::luminous) {
	  result = -EOPNOTSUPP;
	  break;
	}
	if (!obs.oi.has_manifest()) {
	  result = 0;
	  break;
	}

	// 首次提升按清单类型选择取数来源，重入消费提升结果。
	if (op_finisher == nullptr) {
	  PromoteManifestCallback *cb;
	  object_locator_t my_oloc;
	  hobject_t src_hoid;

	  if (obs.oi.manifest.is_chunked()) {
	    src_hoid = obs.oi.soid;
	  } else if (obs.oi.manifest.is_redirect()) {
	    object_locator_t src_oloc(obs.oi.manifest.redirect_target);
	    my_oloc = src_oloc;
	    src_hoid = obs.oi.manifest.redirect_target;
	  } else {
	    ceph_abort_msg("unrecognized manifest type");
	  }
	  cb = new PromoteManifestCallback(ctx->obc, this, ctx);
          ctx->op_finishers[ctx->current_osd_subop_num].reset(
            new PromoteFinisher(cb));
	  unsigned flags = CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY |
			   CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE |
			   CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE |
			   CEPH_OSD_COPY_FROM_FLAG_RWORDERED;
	  unsigned src_fadvise_flags = LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL;
	  start_copy(cb, ctx->obc, src_hoid, my_oloc, 0, flags,
		     obs.oi.soid.snap == CEPH_NOSNAP,
		     src_fadvise_flags, 0);

	  dout(10) << "tier-promote oid:" << oi.soid << " manifest: " << obs.oi.manifest << dendl;
	  result = -EINPROGRESS;
	} else {
	  result = op_finisher->execute();
	  ceph_assert(result == 0);
	  ctx->op_finishers.erase(ctx->current_osd_subop_num);
	}
      }

      break;

    case CEPH_OSD_OP_TIER_FLUSH:
      ++ctx->num_write;
      result = 0;
      {
	if (pool.info.is_tier()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	if (get_osdmap()->require_osd_release < ceph_release_t::octopus) {
	  result = -EOPNOTSUPP;
	  break;
	}

	// 脏对象或尚无清单时按分层模式启动阻塞刷回。
	if (oi.is_dirty() || !obs.oi.has_manifest()) {
	  result = start_flush(ctx->op, ctx->obc, true, NULL, std::nullopt, true);
	  if (result == -EINPROGRESS)
	    result = -EAGAIN;
	} else {
	  result = 0;
	}
      }

      break;

    case CEPH_OSD_OP_TIER_EVICT:
      ++ctx->num_write;
      result = 0;
      {
	if (pool.info.is_tier()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	if (get_osdmap()->require_osd_release < ceph_release_t::octopus) {
	  result = -EOPNOTSUPP;
	  break;
	}
	if (!obs.oi.has_manifest()) {
	  result = -EINVAL;
	  break;
	}

	// The chunks already has a reference, so it is just enough to invoke truncate if necessary
	// 逐块标为本地缺失并清零对应区间，保留从清单取回数据的依据。
	for (auto &p : obs.oi.manifest.chunk_map) {
	  p.second.set_flag(chunk_info_t::FLAG_MISSING);
	  // punch hole
	  t->zero(soid, p.first, p.second.length);
	  interval_set<uint64_t> ch;
	  ch.insert(p.first, p.second.length);
	  ctx->modified_ranges.union_of(ch);
	  ctx->clean_regions.mark_data_region_dirty(p.first, p.second.length);
	}
	oi.clear_data_digest();
	ctx->delta_stats.num_wr++;
	// 将驱逐归入缓存维护，避免清零使对象重新变脏。
	ctx->cache_operation = true;
	ctx->undirty = true;
	osd->logger->inc(l_osd_tier_evict);
      }

      break;

    case CEPH_OSD_OP_UNSET_MANIFEST:
      ++ctx->num_write;
      result = 0;
      {
	if (pool.info.is_tier()) {
	  result = -EINVAL;
	  break;
	}
	if (!obs.exists) {
	  result = -ENOENT;
	  break;
	}
	// 解除清单前须确认对象当前确有清单。
	if (!oi.has_manifest()) {
	  result = -EOPNOTSUPP;
	  break;
	}
	if (get_osdmap()->require_osd_release < ceph_release_t::luminous) {
	  result = -EOPNOTSUPP;
	  break;
	}

	dec_all_refcount_manifest(oi, ctx);

	oi.clear_flag(object_info_t::FLAG_MANIFEST);
	oi.manifest = object_manifest_t();
	ctx->delta_stats.num_objects_manifest--;
	ctx->delta_stats.num_wr++;
	ctx->modify = true;
      }

      break;

      // -- object attrs --

    case CEPH_OSD_OP_SETXATTR:
      ++ctx->num_write;
      result = 0;
      {
	// 分别限制属性值和属性名的字节数。
	if (cct->_conf->osd_max_attr_size > 0 &&
	    op.xattr.value_len > cct->_conf->osd_max_attr_size) {
	  tracepoint(osd, do_osd_op_pre_setxattr, soid.oid.name.c_str(), soid.snap.val, "???");
	  result = -EFBIG;
	  break;
	}
	unsigned max_name_len =
	  std::min<uint64_t>(osd->store->get_max_attr_name_length(),
			     cct->_conf->osd_max_attr_name_len);
	if (op.xattr.name_len > max_name_len) {
	  result = -ENAMETOOLONG;
	  break;
	}
	maybe_create_new_object(ctx);
	string aname;
	bp.copy(op.xattr.name_len, aname);
	tracepoint(osd, do_osd_op_pre_setxattr, soid.oid.name.c_str(), soid.snap.val, aname.c_str());
	string name = "_" + aname;
	bufferlist bl;
	bp.copy(op.xattr.value_len, bl);
	// 属性变更与本次请求的其他修改共用事务。
	t->setattr(soid, name, bl);
 	ctx->delta_stats.num_wr++;
      }
      break;

    case CEPH_OSD_OP_RMXATTR:
      ++ctx->num_write;
      result = 0;
      {
	string aname;
	bp.copy(op.xattr.name_len, aname);
	tracepoint(osd, do_osd_op_pre_rmxattr, soid.oid.name.c_str(), soid.snap.val, aname.c_str());
	// 不存在或白化的对象不能删除用户属性。
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  break;
	}
	string name = "_" + aname;
	t->rmattr(soid, name);
 	ctx->delta_stats.num_wr++;
      }
      break;


      // -- fancy writers --
    // 以当前暂存大小为偏移生成普通写，使前序写入影响追加位置。
    case CEPH_OSD_OP_APPEND:
      {
	tracepoint(osd, do_osd_op_pre_append, soid.oid.name.c_str(), soid.snap.val, oi.size, oi.truncate_seq, op.extent.offset, op.extent.length, op.extent.truncate_size, op.extent.truncate_seq);
	// just do it inline; this works because we are happy to execute
	// fancy op on replicas as well.
	vector<OSDOp> nops(1);
	OSDOp& newop = nops[0];
	newop.op.op = CEPH_OSD_OP_WRITE;
	newop.op.extent.offset = oi.size;
	newop.op.extent.length = op.extent.length;
	newop.op.extent.truncate_seq = oi.truncate_seq;
        newop.indata = osd_op.indata;
	result = do_osd_ops(ctx, nops);
	osd_op.outdata = std::move(newop.outdata);
      }
      break;

    case CEPH_OSD_OP_STARTSYNC:
      result = 0;
      // 即使没有数据变化也在事务上保留对象操作。
      t->nop(soid);
      break;

      // -- trivial map --
    case CEPH_OSD_OP_TMAPGET:
      tracepoint(osd, do_osd_op_pre_tmapget, soid.oid.name.c_str(), soid.snap.val);
      if (pool.info.is_erasure()) {
	result = -EOPNOTSUPP;
	break;
      }
      {
	vector<OSDOp> nops(1);
	OSDOp& newop = nops[0];
	newop.op.op = CEPH_OSD_OP_SYNC_READ;
	newop.op.extent.offset = 0;
	newop.op.extent.length = 0;
	// 旧映射读取复用普通读路径，载荷由上层按映射格式解释。
	result = do_osd_ops(ctx, nops);
	osd_op.outdata = std::move(newop.outdata);
      }
      break;

    case CEPH_OSD_OP_TMAPPUT:
      tracepoint(osd, do_osd_op_pre_tmapput, soid.oid.name.c_str(), soid.snap.val);
      if (pool.info.is_erasure()) {
	result = -EOPNOTSUPP;
	break;
      }
      {
	//_dout_lock.Lock();
	//osd_op.data.hexdump(*_dout);
	//_dout_lock.Unlock();

	// verify sort order
	bool unsorted = false;
	if (true) {
	  bufferlist header;
	  decode(header, bp);
	  uint32_t n;
	  decode(n, bp);
	  string last_key;
	  while (n--) {
	    string key;
	    decode(key, bp);
	    dout(10) << "tmapput key " << key << dendl;
	    bufferlist val;
	    decode(val, bp);
	    // 发现键顺序倒退时标记需要重新排序。
	    if (key < last_key) {
	      dout(10) << "TMAPPUT is unordered; resorting" << dendl;
	      unsorted = true;
	      break;
	    }
	    last_key = key;
	  }
	}

	// write it
	vector<OSDOp> nops(1);
	OSDOp& newop = nops[0];
	newop.op.op = CEPH_OSD_OP_WRITEFULL;
	newop.op.extent.offset = 0;
	newop.op.extent.length = osd_op.indata.length();
	newop.indata = osd_op.indata;

	// 只有输入无序时才重建有序编码。
	if (unsorted) {
	  bp = osd_op.indata.begin();
	  bufferlist header;
	  map<string, bufferlist> m;
	  decode(header, bp);
	  decode(m, bp);
	  ceph_assert(bp.end());
	  bufferlist newbl;
	  encode(header, newbl);
	  encode(m, newbl);
	  newop.indata = newbl;
	}
	// 把编码后的完整映射作为整对象写执行。
	result = do_osd_ops(ctx, nops);
	ceph_assert(result == 0);
      }
      break;

    case CEPH_OSD_OP_TMAPUP:
      tracepoint(osd, do_osd_op_pre_tmapup, soid.oid.name.c_str(), soid.snap.val);
      if (pool.info.is_erasure()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_write;
      // 在已有映射上合并变更，复用本次事务。
      result = do_tmapup(ctx, bp, osd_op);
      break;

    case CEPH_OSD_OP_TMAP2OMAP:
      ++ctx->num_write;
      tracepoint(osd, do_osd_op_pre_tmap2omap, soid.oid.name.c_str(), soid.snap.val);
      result = do_tmap2omap(ctx, op.tmap2omap.flags);
      break;

      // OMAP Read ops
    case CEPH_OSD_OP_OMAPGETKEYS:
      ++ctx->num_read;
      {
	string start_after;
	uint64_t max_return;
	try {
	  decode(start_after, bp);
	  decode(max_return, bp);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_omapgetkeys, soid.oid.name.c_str(), soid.snap.val, "???", 0);
	  goto fail;
	}
	// 客户端请求的键数不能突破服务端单次上限。
	if (max_return > cct->_conf->osd_max_omap_entries_per_request) {
	  max_return = cct->_conf->osd_max_omap_entries_per_request;
	}
	tracepoint(osd, do_osd_op_pre_omapgetkeys, soid.oid.name.c_str(), soid.snap.val, start_after.c_str(), max_return);

	bufferlist bl;
	uint32_t num = 0;
	bool truncated = false;
	if (oi.is_omap()) {
          const auto result = get_pgbackend()->omap_iterate(
            ch, ghobject_t(soid, ghobject_t::NO_GEN, whoami_shard().shard),
            ObjectStore::omap_iter_seek_t{
              .seek_position = start_after,
              .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
            },
            [&bl, &num, max_return,
	     max_bytes=cct->_conf->osd_max_omap_bytes_per_request]
            (std::string_view key, std::string_view value) mutable {
	      // 条目或已编码字节达到限制时停止遍历，保留分页信息。
	      if (num >= max_return || bl.length() >= max_bytes) {
                return ObjectStore::omap_iter_ret_t::STOP;
	      }
	      encode(key, bl);
	      ++num;
              return ObjectStore::omap_iter_ret_t::NEXT;
            });
          if (result < 0) {
	    ceph_abort();
	  // 迭代返回正值表示还有后续键，需转换成应答中的截断标记。
	  } else if (const auto more = static_cast<bool>(result); more) {
	    truncated = true;
	  }
	} // else return empty out_set
	encode(num, osd_op.outdata);
	osd_op.outdata.claim_append(bl);
	encode(truncated, osd_op.outdata);
	ctx->delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
	ctx->delta_stats.num_rd++;
      }
      break;

    case CEPH_OSD_OP_OMAPGETVALS:
      ++ctx->num_read;
      {
	string start_after;
	uint64_t max_return;
	string filter_prefix;
	try {
	  decode(start_after, bp);
	  decode(max_return, bp);
	  decode(filter_prefix, bp);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_omapgetvals, soid.oid.name.c_str(), soid.snap.val, "???", 0, "???");
	  goto fail;
	}
	if (max_return > cct->_conf->osd_max_omap_entries_per_request) {
	  max_return = cct->_conf->osd_max_omap_entries_per_request;
	}
	tracepoint(osd, do_osd_op_pre_omapgetvals, soid.oid.name.c_str(), soid.snap.val, start_after.c_str(), max_return, filter_prefix.c_str());

	uint32_t num = 0;
	bool truncated = false;
	bufferlist bl;
	if (oi.is_omap()) {
	  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
	  // 从分页游标和前缀两者较大处开始，游标本身排除而前缀起点可包含。
	  const auto result = get_pgbackend()->omap_iterate(
	    ch, ghobject_t(soid, ghobject_t::NO_GEN, whoami_shard().shard),
	    // try to seek as many keys-at-once as possible for the sake of performance.
	    // note complexity should be logarithmic, so seek(n/2) + seek(n/2) is worse
	    // than just seek(n).
	    ObjectStore::omap_iter_seek_t{
	      .seek_position = std::max(start_after, filter_prefix),
	      .seek_type = filter_prefix > start_after ? omap_iter_seek_t::LOWER_BOUND
						       : omap_iter_seek_t::UPPER_BOUND
	    },
	    [&bl, &truncated, &filter_prefix, &num, max_return,
	     max_bytes=cct->_conf->osd_max_omap_bytes_per_request]
	    (std::string_view key, std::string_view value) mutable {
	      // 键已离开有序前缀范围时正常结束，无需再扫描。
	      if (key.substr(0, filter_prefix.size()) != filter_prefix) {
	        return ObjectStore::omap_iter_ret_t::STOP;
	      }
	      // 因数量或字节上限提前停止时标记还有下一页。
	      if (num >= max_return || bl.length() >= max_bytes) {
	        truncated = true;
	        return ObjectStore::omap_iter_ret_t::STOP;
	      }
	      encode(key, bl);
	      encode(value, bl);
	      ++num;
	      return ObjectStore::omap_iter_ret_t::NEXT;
	    });
	  if (result < 0) {
	    goto fail;
	  }
	} // else return empty out_set
	encode(num, osd_op.outdata);
	osd_op.outdata.claim_append(bl);
	encode(truncated, osd_op.outdata);
	ctx->delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
	ctx->delta_stats.num_rd++;
      }
      break;

    case CEPH_OSD_OP_OMAPGETHEADER:
      tracepoint(osd, do_osd_op_pre_omapgetheader, soid.oid.name.c_str(), soid.snap.val);
      // 无映射时不向后端索取映射头。
      if (!oi.is_omap()) {
	// return empty header
	break;
      }
      ++ctx->num_read;
      {
	get_pgbackend()->omap_get_header(ch,
	  ghobject_t(soid, ghobject_t::NO_GEN, whoami_shard().shard),
	  &osd_op.outdata, false);
	ctx->delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
	ctx->delta_stats.num_rd++;
      }
      break;

    case CEPH_OSD_OP_OMAPGETVALSBYKEYS:
      ++ctx->num_read;
      {
	set<string> keys_to_get;
	try {
	  decode(keys_to_get, bp);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_omapgetvalsbykeys, soid.oid.name.c_str(), soid.snap.val, "???");
	  goto fail;
	}
	tracepoint(osd, do_osd_op_pre_omapgetvalsbykeys, soid.oid.name.c_str(), soid.snap.val, list_entries(keys_to_get).c_str());
	map<string, bufferlist> out;
	// 只按给出的键集合读取，无映射时结果集为空。
	if (oi.is_omap()) {
	  get_pgbackend()->omap_get_values(ch,
	    ghobject_t(soid, ghobject_t::NO_GEN, whoami_shard().shard), keys_to_get, &out);
	} // else return empty omap entries
	encode(out, osd_op.outdata);
	ctx->delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
	ctx->delta_stats.num_rd++;
      }
      break;

    case CEPH_OSD_OP_OMAP_CMP:
      ++ctx->num_read;
      {
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  tracepoint(osd, do_osd_op_pre_omap_cmp, soid.oid.name.c_str(), soid.snap.val, "???");
	  break;
	}
	map<string, pair<bufferlist, int> > assertions;
	try {
	  decode(assertions, bp);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_omap_cmp, soid.oid.name.c_str(), soid.snap.val, "???");
	  goto fail;
	}
	tracepoint(osd, do_osd_op_pre_omap_cmp, soid.oid.name.c_str(), soid.snap.val, list_keys(assertions).c_str());

	map<string, bufferlist> out;

	if (oi.is_omap()) {
	  set<string> to_get;
	  // 从断言中抽取待比较的键，批量读取当前值。
	  for (map<string, pair<bufferlist, int> >::iterator i = assertions.begin();
	       i != assertions.end();
	       ++i)
	    to_get.insert(i->first);
	  int r = get_pgbackend()->omap_get_values(ch,
	    ghobject_t(soid, ghobject_t::NO_GEN, whoami_shard().shard),
	    to_get, &out);
	  if (r < 0) {
	    result = r;
	    break;
	  }
	} // else leave out empty

	//Should set num_rd_kb based on encode length of map
	ctx->delta_stats.num_rd++;

	int r = 0;
	bufferlist empty;
	for (map<string, pair<bufferlist, int> >::iterator i = assertions.begin();
	     i != assertions.end();
	     ++i) {
	  auto out_entry = out.find(i->first);
	  // 缺失键按空值参与比较，不自动判为条件失败。
	  bufferlist &bl = (out_entry != out.end()) ?
	    out_entry->second : empty;
	  switch (i->second.second) {
	  case CEPH_OSD_CMPXATTR_OP_EQ:
	    if (!(bl == i->second.first)) {
	      r = -ECANCELED;
	    }
	    break;
	  case CEPH_OSD_CMPXATTR_OP_LT:
	    if (!(bl < i->second.first)) {
	      r = -ECANCELED;
	    }
	    break;
	  case CEPH_OSD_CMPXATTR_OP_GT:
	    if (!(bl > i->second.first)) {
	      r = -ECANCELED;
	    }
	    break;
	  default:
	    r = -EINVAL;
	    break;
	  }
	  // 首个失败条件即可决定整组断言结果。
	  if (r < 0)
	    break;
	}
	if (r < 0) {
	  result = r;
	}
      }
      break;

      // OMAP Write ops
    case CEPH_OSD_OP_OMAPSETVALS:
      // 写映射前核实池支持该能力。
      if (!pool.info.supports_omap()) {
	result = -EOPNOTSUPP;
	tracepoint(osd, do_osd_op_pre_omapsetvals, soid.oid.name.c_str(), soid.snap.val);
	break;
      }
      ++ctx->num_write;
      result = 0;
      {
	maybe_create_new_object(ctx);
	bufferlist to_set_bl;
	try {
	  decode_str_str_map_to_bl(bp, &to_set_bl);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_omapsetvals, soid.oid.name.c_str(), soid.snap.val);
	  goto fail;
	}
	tracepoint(osd, do_osd_op_pre_omapsetvals, soid.oid.name.c_str(), soid.snap.val);
	if (cct->_conf->subsys.should_gather<dout_subsys, 20>()) {
	  dout(20) << "setting vals: " << dendl;
	  map<string,bufferlist> to_set;
	  bufferlist::const_iterator pt = to_set_bl.begin();
	  decode(to_set, pt);
	  for (map<string, bufferlist>::iterator i = to_set.begin();
	       i != to_set.end();
	       ++i) {
	    dout(20) << "\t" << i->first << dendl;
	  }
	}
	// 将重新编码的键值批量加入对象事务。
	t->omap_setkeys(soid, to_set_bl);
	ctx->clean_regions.mark_omap_dirty();
	ctx->delta_stats.num_wr++;
        ctx->delta_stats.num_wr_kb += shift_round_up(to_set_bl.length(), 10);
      }
      obs.oi.set_flag(object_info_t::FLAG_OMAP);
      obs.oi.clear_omap_digest();
      break;

    case CEPH_OSD_OP_OMAPSETHEADER:
      tracepoint(osd, do_osd_op_pre_omapsetheader, soid.oid.name.c_str(), soid.snap.val);
      if (!pool.info.supports_omap()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_write;
      result = 0;
      {
         maybe_create_new_object(ctx);
         dout(20) << __func__ << ": omap_setheader soid=" << soid
                 << " header_size=" << osd_op.indata.length() << dendl;
         // 映射头与普通键值分别写入。
         t->omap_setheader(soid, osd_op.indata);
         ctx->clean_regions.mark_omap_dirty();
         ctx->delta_stats.num_wr++;
      }
      obs.oi.set_flag(object_info_t::FLAG_OMAP);
      obs.oi.clear_omap_digest();
      break;

    case CEPH_OSD_OP_OMAPCLEAR:
      tracepoint(osd, do_osd_op_pre_omapclear, soid.oid.name.c_str(), soid.snap.val);
      if (!pool.info.supports_omap()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_write;
      result = 0;
      {
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  break;
	}
	// 已有映射时才需要发出清空操作。
	if (oi.is_omap()) {
	  dout(20) << __func__ << ": omap_clear soid=" << soid
	          << " (header will be cleared)" << dendl;
	  t->omap_clear(soid);
	  ctx->clean_regions.mark_omap_dirty();
	  ctx->delta_stats.num_wr++;
	  obs.oi.clear_omap_digest();
	  obs.oi.clear_flag(object_info_t::FLAG_OMAP);
	}
      }
      break;

    case CEPH_OSD_OP_OMAPRMKEYS:
      if (!pool.info.supports_omap()) {
	result = -EOPNOTSUPP;
	tracepoint(osd, do_osd_op_pre_omaprmkeys, soid.oid.name.c_str(), soid.snap.val);
	break;
      }
      ++ctx->num_write;
      result = 0;
      {
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  tracepoint(osd, do_osd_op_pre_omaprmkeys, soid.oid.name.c_str(), soid.snap.val);
	  break;
	}
	bufferlist to_rm_bl;
	try {
	  decode_str_set_to_bl(bp, &to_rm_bl);
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd, do_osd_op_pre_omaprmkeys, soid.oid.name.c_str(), soid.snap.val);
	  goto fail;
	}
	tracepoint(osd, do_osd_op_pre_omaprmkeys, soid.oid.name.c_str(), soid.snap.val);
	// 将指定键集合交给后端一次删除。
	t->omap_rmkeys(soid, to_rm_bl);
	ctx->clean_regions.mark_omap_dirty();
	ctx->delta_stats.num_wr++;
      }
      obs.oi.clear_omap_digest();
      break;

    case CEPH_OSD_OP_OMAPRMKEYRANGE:
      tracepoint(osd, do_osd_op_pre_omaprmkeyrange, soid.oid.name.c_str(), soid.snap.val);
      if (!pool.info.supports_omap()) {
	result = -EOPNOTSUPP;
	break;
      }
      ++ctx->num_write;
      result = 0;
      {
	if (!obs.exists || oi.is_whiteout()) {
	  result = -ENOENT;
	  break;
	}
	std::string key_begin, key_end;
	try {
	  decode(key_begin, bp);
	  decode(key_end, bp);
	} catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  goto fail;
	}
	// 范围删除直接传递起止键，无需先枚举全部键。
	t->omap_rmkeyrange(soid, key_begin, key_end);
        ctx->clean_regions.mark_omap_dirty();
	ctx->delta_stats.num_wr++;
      }
      obs.oi.clear_omap_digest();
      break;

    case CEPH_OSD_OP_COPY_GET:
      ++ctx->num_read;
      tracepoint(osd, do_osd_op_pre_copy_get, soid.oid.name.c_str(),
		 soid.snap.val);
      // 复制源读取可挂起，重入只执行该位置的完成器。
      if (op_finisher == nullptr) {
	result = do_copy_get(ctx, bp, osd_op, ctx->obc);
      } else {
	result = op_finisher->execute();
      }
      break;

    case CEPH_OSD_OP_COPY_FROM:
    case CEPH_OSD_OP_COPY_FROM2:
      ++ctx->num_write;
      result = 0;
      {
	object_t src_name;
	object_locator_t src_oloc;
	uint32_t truncate_seq = 0;
	uint64_t truncate_size = 0;
	bool have_truncate = false;
	snapid_t src_snapid = (uint64_t)op.copy_from.snapid;
	version_t src_version = op.copy_from.src_version;

	// 新版复制拒绝未识别的扩展标志。
	if ((op.op == CEPH_OSD_OP_COPY_FROM2) &&
	    (op.copy_from.flags2 & ~CEPH_OSD_COPY_FROM_FLAGS)) {
	  dout(20) << "invalid copy-from2 flags 0x"
                   << std::hex << ((unsigned)op.copy_from.flags | op.copy_from.flags2)
                   << std::dec << dendl;
	  result = -EINVAL;
	  break;
	}

	// Check if this is a pool migration copy_from
	if (op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION_HAS_RES) {
	  // Verify target has reservations for pool migration
	  // 源端声称已有预约但目标未进入迁移时返回忙，要求重新预约。
	  if (!recovery_state.is_migrating()) {
	    dout(10) << "copy_from with pool migration flag but target is not in migrating state" << dendl;
	    result = -EBUSY;  // Tell source to retry after getting reservations
	    break;
	  }
	  dout(20) << "copy_from for pool migration with reservations, proceeding" << dendl;
	}

	// 从输入恢复源对象和定位信息，按标志选择是否读取截断信息。
	try {
	  decode(src_name, bp);
	  decode(src_oloc, bp);
	  // check if client sent us truncate_seq and truncate_size
	  if ((op.op == CEPH_OSD_OP_COPY_FROM2) &&
	      (op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ)) {
	    decode(truncate_seq, bp);
	    decode(truncate_size, bp);
	    have_truncate = true;
	  }
	}
	catch (ceph::buffer::error& e) {
	  result = -EINVAL;
	  tracepoint(osd,
		     do_osd_op_pre_copy_from,
		     soid.oid.name.c_str(),
		     soid.snap.val,
		     "???",
		     0,
		     "???",
		     "???",
		     0,
		     src_snapid,
		     src_version);
	  goto fail;
	}
	tracepoint(osd,
		   do_osd_op_pre_copy_from,
		   soid.oid.name.c_str(),
		   soid.snap.val,
		   src_name.name.c_str(),
		   src_oloc.pool,
		   src_oloc.key.c_str(),
		   src_oloc.nspace.c_str(),
		   src_oloc.hash,
		   src_snapid,
		   src_version);
	// 只有首次执行需要定位源对象并发起远程复制。
	if (op_finisher == nullptr) {
	  // start
          // A client addresses a migrating pool by its target. Read from the
          // migration's root, which the Objecter routes to the pool that has
          // the object now.
          // 迁移目标池先还原到迁移根池再计算源对象位置。
          if (int64_t root = get_osdmap()->get_pool_migration_root_from_target(
                src_oloc.pool); root >= 0) {
            src_oloc.pool = root;
          }
	  pg_t raw_pg;
	  get_osdmap()->object_locator_to_pg(src_name, src_oloc, raw_pg);
	  hobject_t src(src_name, src_oloc.key, src_snapid,
			raw_pg.ps(), raw_pg.pool(),
			src_oloc.nspace);
	  // 比较完整对象标识，拒绝从目标自身复制。
	  if (src == soid) {
	    dout(20) << " copy from self is invalid" << dendl;
	    result = -EINVAL;
	    break;
	  }
	  dout(20) << __func__ << " COPY_FROM operation starting on OSD "
	           << osd->whoami << " dest=" << soid << " src=" << src
	           << " src_version=" << src_version << dendl;
	  // 回调保留原上下文，并按请求携带的截断和迁移标志配置收尾。
	  CopyFromCallback *cb = new CopyFromCallback(ctx, osd_op);
	  if (have_truncate) {
	    cb->set_truncate(truncate_seq, truncate_size);
          }
          if (op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION) {
            cb->pool_migration = true;
          }
          // 发起复制前先放好完成器，供返回时重进子操作。
          ctx->op_finishers[ctx->current_osd_subop_num].reset(
            new CopyFromFinisher(cb));
          // For pool migration set mirror_snapset for head objects
          // so details about snapshots are copied
	  // 交出回调和源版本约束，等待复制引擎分批取数。
	  start_copy(cb, ctx->obc, src, src_oloc, src_version,
		     op.copy_from.flags | op.copy_from.flags2,
                     (op.copy_from.flags2 & CEPH_OSD_COPY_FROM_FLAG2_POOL_MIGRATION_HAS_CLONES),
		     op.copy_from.src_fadvise_flags,
		     op.flags);
	  // 保留本轮上下文，等待回调接续或取消。
	  result = -EINPROGRESS;
	} else {
	  // finish
	  // 重入时把已复制的数据并入当前事务。
	  result = op_finisher->execute();
	  ceph_assert(result == 0);

          // COPY_FROM cannot be executed multiple times -- it must restart
          // 此次复制已消费完毕，移除借用回调指针的完成器。
          ctx->op_finishers.erase(ctx->current_osd_subop_num);
	}
      }
      break;

    default:
      tracepoint(osd, do_osd_op_pre_unknown, soid.oid.name.c_str(), soid.snap.val, op.op, ceph_osd_op_name(op.op));
      dout(1) << "unrecognized osd op " << op.op
	      << " " << ceph_osd_op_name(op.op)
	      << dendl;
      result = -EOPNOTSUPP;
    }

  fail:
    // 在应用允许失败策略之前保存子操作自身的真实结果。
    osd_op.rval = result;
    tracepoint(osd, do_osd_op_post, soid.oid.name.c_str(), soid.snap.val, op.op, ceph_osd_op_name(op.op), op.flags, result);
    // 允许失败只能忽略普通业务错误，不能吞掉重试或异步挂起。
    if (result < 0 && (op.flags & CEPH_OSD_OP_FLAG_FAILOK) &&
        result != -EAGAIN && result != -EINPROGRESS)
      result = 0;

    // 仍为负值时停止解释后续操作，把控制权交还事务准备层。
    if (result < 0)
      break;
  }
  if (result < 0) {
    dout(10) << __func__ << " error: " << cpp_strerror(result) << dendl;
  }
  return result;
}

// 读取旧式映射，拆出头部后保留剩余键值编码。
int PrimaryLogPG::_get_tmap(OpContext *ctx, bufferlist *header, bufferlist *vals)
{
  // 零字节对象没有可解码的旧映射。
  if (ctx->new_obs.oi.size == 0) {
    dout(20) << "unable to get tmap for zero sized " << ctx->new_obs.oi.soid << dendl;
    return -ENODATA;
  }
  vector<OSDOp> nops(1);
  OSDOp &newop = nops[0];
  newop.op.op = CEPH_OSD_OP_TMAPGET;
  do_osd_ops(ctx, nops);
  try {
    bufferlist::const_iterator i = newop.outdata.begin();
    decode(*header, i);
    (*vals).substr_of(newop.outdata, i.get_off(), i.get_remaining());
  // 头部损坏时返回无效输入，阻止继续转换。
  } catch (...) {
    dout(20) << "unsuccessful at decoding tmap for " << ctx->new_obs.oi.soid
	     << dendl;
    return -EINVAL;
  }
  dout(20) << "successful at decoding tmap for " << ctx->new_obs.oi.soid
	   << dendl;
  return 0;
}

// 驱逐头对象前逐个排查仍依赖它的本地克隆。
int PrimaryLogPG::_verify_no_head_clones(const hobject_t& soid,
					const SnapSet& ss)
{
  // verify that all clones have been evicted
  dout(20) << __func__ << " verifying clones are absent "
	   << ss << dendl;
  for (vector<snapid_t>::const_iterator p = ss.clones.begin();
       p != ss.clones.end();
       ++p) {
    hobject_t clone_oid = soid;
    clone_oid.snap = *p;
    // 本地缺失表示还要恢复，不能当作克隆已删除。
    if (is_missing_object(clone_oid))
      return -EBUSY;
    ObjectContextRef clone_obc = get_object_context(clone_oid, false);
    if (clone_obc && clone_obc->obs.exists) {
      dout(10) << __func__ << " cannot evict head before clone "
	       << clone_oid << dendl;
      return -EBUSY;
    }
    // 即使还看不到实体，正在复制的克隆也会阻止驱逐。
    if (copy_ops.count(clone_oid)) {
      dout(10) << __func__ << " cannot evict head, pending promote on clone "
	       << clone_oid << dendl;
      return -EBUSY;
    }
  }
  return 0;
}

// 在同一事务中选择彻底删除或保留代表逻辑删除的白化对象。
inline int PrimaryLogPG::_delete_oid(
  OpContext *ctx,
  bool no_whiteout,     // no whiteouts, no matter what.
  bool try_no_whiteout, // try not to whiteout
  bool pool_migration)  // pool migration delete (don't count as client I/O)
{
  SnapSet& snapset = ctx->new_snapset;
  ObjectState& obs = ctx->new_obs;
  object_info_t& oi = obs.oi;
  const hobject_t& soid = oi.soid;
  PGTransaction* t = ctx->op_t.get();

  // cache: cache: set whiteout on delete?
  bool whiteout = false;
  // 缓存层通常需要白化标记遮住下层旧对象。
  if (pool.info.cache_mode != pg_pool_t::CACHEMODE_NONE
      && !no_whiteout
      && !try_no_whiteout) {
    whiteout = true;
  }

  // in luminous or later, we can't delete the head if there are
  // clones. we trust the caller passing no_whiteout has already
  // verified they don't exist.
  // 快照关系还可能要求保留头对象，强制不白化与尽量不白化含义不同。
  if (should_whiteout(snapset, ctx->snapc)) {
    if (no_whiteout) {
      dout(20) << __func__ << " has or will have clones but no_whiteout=1"
	       << dendl;
    } else {
      dout(20) << __func__ << " has or will have clones; will whiteout"
	       << dendl;
      whiteout = true;
    }
  }
  dout(20) << __func__ << " " << soid << " whiteout=" << (int)whiteout
	   << " no_whiteout=" << (int)no_whiteout
	   << " try_no_whiteout=" << (int)try_no_whiteout
	   << dendl;
  // 原本不存在或已经是所需白化状态时返回不存在。
  if (!obs.exists || (obs.oi.is_whiteout() && whiteout))
    return -ENOENT;

  // 先删除旧实体，再按需要重建仅含标记的对象。
  t->remove(soid);

  // 原数据全范围和映射都不能再作为恢复时的干净内容。
  if (oi.size > 0) {
    interval_set<uint64_t> ch;
    ch.insert(0, oi.size);
    ctx->modified_ranges.union_of(ch);
    ctx->clean_regions.mark_data_region_dirty(0, oi.size);
  }

  ctx->clean_regions.mark_omap_dirty();
  // Only count as client I/O if not a pool migration
  // 池迁移删除不计入客户端写次数。
  if (!pool_migration) {
    ctx->delta_stats.num_wr++;
  }
  // 克隆只扣除其独占字节，头对象按完整逻辑大小扣减。
  if (soid.is_snap()) {
    ceph_assert(ctx->obc->ssc->snapset.clone_overlap.count(soid.snap));
    ctx->delta_stats.num_bytes -= ctx->obc->ssc->snapset.get_clone_bytes(soid.snap);
  } else {
    ctx->delta_stats.num_bytes -= oi.size;
  }
  oi.size = 0;
  oi.new_object();

  // disconnect all watchers
  // 逐个暂存断开动作，持久化监听表在当前视图清空。
  for (map<pair<uint64_t, entity_name_t>, watch_info_t>::iterator p =
	 oi.watchers.begin();
       p != oi.watchers.end();
       ++p) {
    dout(20) << __func__ << " will disconnect watcher " << p->first << dendl;
    ctx->watch_disconnects.push_back(
      watch_disconnect_t(p->first.first, p->first.second, true));
  }
  oi.watchers.clear();

  // 白化分支重建实体并标记替换，保留对象总数。
  if (whiteout) {
    dout(20) << __func__ << " setting whiteout on " << soid << dendl;
    oi.set_flag(object_info_t::FLAG_WHITEOUT);
    ctx->delta_stats.num_whiteouts++;
    t->create(soid);
    ctx->use_replace_op = true;
    osd->logger->inc(l_osd_tier_whiteout);
    return 0;
  }

  // 彻底删除带清单的对象还需释放外部引用。
  if (oi.has_manifest()) {
    ctx->delta_stats.num_objects_manifest--;
    dec_all_refcount_manifest(oi, ctx);
  }

  // delete the head
  // 按原对象类型撤销对象、克隆、白化和固定计数。
  ctx->delta_stats.num_objects--;
  if (soid.is_snap())
    ctx->delta_stats.num_object_clones--;
  if (oi.is_whiteout()) {
    dout(20) << __func__ << " deleting whiteout on " << soid << dendl;
    ctx->delta_stats.num_whiteouts--;
    oi.clear_flag(object_info_t::FLAG_WHITEOUT);
  }
  if (oi.is_cache_pinned()) {
    ctx->delta_stats.num_objects_pinned--;
  }
  obs.exists = false;
  return 0;
}

// 先解析回滚目标和它的依赖，满足条件后才能替换头对象。
int PrimaryLogPG::_rollback_to(OpContext *ctx, OSDOp& op)
{
  ObjectState& obs = ctx->new_obs;
  object_info_t& oi = obs.oi;
  const hobject_t& soid = oi.soid;
  snapid_t snapid = (uint64_t)op.op.snap.snapid;
  hobject_t missing_oid;

  dout(10) << "_rollback_to " << soid << " snapid " << snapid << dendl;

  ObjectContextRef rollback_to;

  // 按快照语义查找当时可见的对象，目标可能仍指向当前头。
  int ret = find_object_context(
    hobject_t(soid.oid, soid.get_key(), snapid, soid.get_hash(), info.pgid.pool(),
	      soid.get_namespace()),
    &rollback_to, false, false, &missing_oid);
  if (ret == -EAGAIN) {
    /* clone must be missing */
    ceph_assert(is_degraded_or_backfilling_object(missing_oid) || is_degraded_on_async_recovery_target(missing_oid));
    dout(20) << "_rollback_to attempted to roll back to a missing or backfilling clone "
	     << missing_oid << " (requested snapid: ) " << snapid << dendl;
    // 缺少目标克隆时把后续头写也挡在该克隆的恢复之后。
    block_write_on_degraded_snap(missing_oid, ctx->op);
    return ret;
  }
  /*
   * In rollback, if the head object is not manfest and the rollback_to is manifest,
   * the head object will become the manifest object. At this point,
   * we need to check adjacent clones beside the head object to calculate 
   * correct reference count for deduped chunks because the head object is now 
   * manifest. The reverse is also true---the head object is manifest, but the rollback_to
   * is not manifest.
   * Therefore, the following lines inserts the op to the waiting queue to wait until
   * unreadable object is recovered if either adjacent clones is 
   * unreadable to calculate chunk references.
   */
  // 相邻克隆参与分块引用计算，缺失时记下实际阻塞的快照。
  auto block_write_if_unreadable = [this](ObjectContextRef obc, OpRequestRef op) {
    snapid_t sid = do_recover_adjacent_clones(obc, op);
    if (sid != snapid_t()) {
      hobject_t oid = obc->obs.oi.soid; 
      oid.snap = sid;
      block_write_on_unreadable_snap(oid, op);
      return -EAGAIN;
    } 
    return 0;
  };
  // 分别核实当前头和回滚源两侧的分块引用依赖。
  if (oi.has_manifest() && oi.manifest.is_chunked()) {
    int r = block_write_if_unreadable(ctx->obc, ctx->op);
    if (r < 0) {
      return r;
    }
  }
  if (rollback_to && rollback_to->obs.oi.has_manifest() &&
      rollback_to->obs.oi.manifest.is_chunked()) {
    int r = block_write_if_unreadable(rollback_to, ctx->op);
    if (r < 0) {
      return r;
    }
  }
  {
    ObjectContextRef promote_obc;
    cache_result_t tier_mode_result;
    // 有清单时走清单处理，否则要求缓存层把目标提升到本地。
    if (obs.exists && obs.oi.has_manifest()) {
      /* 
       * In the case of manifest object, the object_info exists on the base tier at all time,
       * so promote_obc should be equal to rollback_to 
       * */
      promote_obc = rollback_to;
      tier_mode_result =
	maybe_handle_manifest_detail(
	  ctx->op,
	  true,
	  rollback_to);
    } else {
      tier_mode_result =
	maybe_handle_cache_detail(
	  ctx->op,
	  true,
	  rollback_to,
	  ret,
	  missing_oid,
	  true,
	  false,
	  &promote_obc);
    }
    switch (tier_mode_result) {
    case cache_result_t::NOOP:
      break;
    case cache_result_t::BLOCKED_PROMOTE:
      ceph_assert(promote_obc);
      // 等待提升期间阻塞头对象，防止其他写越过本次回滚。
      block_write_on_snap_rollback(soid, promote_obc, ctx->op);
      return -EAGAIN;
    case cache_result_t::BLOCKED_FULL:
      // 缓存空间不足时改等容量释放。
      block_write_on_full_cache(soid, ctx->op);
      return -EAGAIN;
    case cache_result_t::REPLIED_WITH_EAGAIN:
      ceph_abort_msg("this can't happen, no rollback on replica");
    default:
      ceph_abort_msg("must promote was set, other values are not valid");
      return -EAGAIN;
    }
  }

  // 回滚到不存在或已白化的快照等价于让当前对象消失。
  if (ret == -ENOENT || (rollback_to && rollback_to->obs.oi.is_whiteout())) {
    // there's no snapshot here, or there's no object.
    // if there's no snapshot, we delete the object; otherwise, do nothing.
    dout(20) << "_rollback_to deleting head on " << soid.oid
	     << " because got ENOENT|whiteout on find_object_context" << dendl;
    // 有监听者时拒绝借回滚隐式删除对象。
    if (ctx->obc->obs.oi.watchers.size()) {
      // Cannot delete an object with watchers
      ret = -EBUSY;
    } else {
      _delete_oid(ctx, false, false);
      ret = 0;
    }
  } else if (ret) {
    // ummm....huh? It *can't* return anything else at time of writing.
    ceph_abort_msg("unexpected error code in _rollback_to");
  } else { //we got our context, let's use it to do the rollback!
    hobject_t& rollback_to_sobject = rollback_to->obs.oi.soid;
    // 回滚依赖完整克隆，连异步恢复目标的缺失也要等待。
    if (is_degraded_or_backfilling_object(rollback_to_sobject) ||
	is_degraded_on_async_recovery_target(rollback_to_sobject)) {
      dout(20) << "_rollback_to attempted to roll back to a degraded object "
	       << rollback_to_sobject << " (requested snapid: ) " << snapid << dendl;
      block_write_on_degraded_snap(rollback_to_sobject, ctx->op);
      ret = -EAGAIN;
    // 目标仍是头对象时只标记修改，不需要复制数据。
    } else if (rollback_to->obs.oi.soid.snap == CEPH_NOSNAP) {
      // rolling back to the head; we just need to clone it.
      ctx->modify = true;
    } else {
      if (rollback_to->obs.oi.has_manifest() && rollback_to->obs.oi.manifest.is_chunked()) {
	/*
	 * looking at the following case, the foo head needs the reference of chunk4 and chunk5
	 * in case snap[1] is removed.
	 * 
	 * Before rollback to snap[1]:
	 *
	 * foo snap[1]:          [chunk4]          [chunk5]
	 * foo snap[0]: [                  chunk2                   ]
	 * foo head   :          [chunk1]                    [chunk3]
	 *
	 * After:
	 *
	 * foo snap[1]:          [chunk4]          [chunk5]
	 * foo snap[0]: [                  chunk2                   ]
	 * foo head   :          [chunk4]          [chunk5] 
	 *
	 */
	OpFinisher* op_finisher = nullptr;
	auto op_finisher_it = ctx->op_finishers.find(ctx->current_osd_subop_num);
	if (op_finisher_it != ctx->op_finishers.end()) {
	  op_finisher = op_finisher_it->second.get();
	}
	if (!op_finisher) {
	  // 分块目标先补足新增引用，有异步工作时通过完成器重入。
	  bool need_inc_ref = inc_refcount_by_set(ctx, rollback_to->obs.oi.manifest, op);
	  if (need_inc_ref) {
	    ceph_assert(op_finisher_it == ctx->op_finishers.end());
	    ctx->op_finishers[ctx->current_osd_subop_num].reset(
		new SetManifestFinisher(op));
	    return -EINPROGRESS;
	  }
	} else {
	  op_finisher->execute();
	  ctx->op_finishers.erase(ctx->current_osd_subop_num);
	}
      }
      // 依赖满足后才实际构造替换头对象的事务。
      _do_rollback_to(ctx, rollback_to, op);
    }
  }
  return ret;
}

// 用目标克隆替换当前头，并修正共享范围、摘要及映射状态。
void PrimaryLogPG::_do_rollback_to(OpContext *ctx, ObjectContextRef rollback_to,
				    OSDOp& op)
{
  SnapSet& snapset = ctx->new_snapset;
  ObjectState& obs = ctx->new_obs;
  object_info_t& oi = obs.oi;
  const hobject_t& soid = oi.soid;
  PGTransaction* t = ctx->op_t.get();
  snapid_t snapid = (uint64_t)op.op.snap.snapid;
  hobject_t& rollback_to_sobject = rollback_to->obs.oi.soid;

  /* 1) Delete current head
   * 2) Clone correct snapshot into head
   * 3) Calculate clone_overlaps by following overlaps
   *    forward from rollback snapshot */
  dout(10) << "_do_rollback_to deleting " << soid.oid
	   << " and rolling back to old snap" << dendl;

  // 先移除旧头并撤销其清单引用，避免与新清单重复计数。
  if (obs.exists) {
    t->remove(soid);
    if (obs.oi.has_manifest()) {
      dec_all_refcount_manifest(obs.oi, ctx);
      oi.manifest.clear();
      oi.manifest.type = object_manifest_t::TYPE_NONE;
      oi.clear_flag(object_info_t::FLAG_MANIFEST);
      ctx->delta_stats.num_objects_manifest--;
      ctx->cache_operation = true; // do not trigger to call ref function to calculate refcount
    }
  }
  // 将快照对象克隆为头，事务持有源上下文直到后端接管。
  t->clone(soid, rollback_to_sobject);
  t->add_obc(rollback_to);

  map<snapid_t, interval_set<uint64_t> >::iterator iter =
    // 从目标快照开始取连续各代共享区间的交集。
    snapset.clone_overlap.lower_bound(snapid);
  ceph_assert(iter != snapset.clone_overlap.end());
  interval_set<uint64_t> overlaps = iter->second;
  for ( ;
	iter != snapset.clone_overlap.end();
	++iter)
    overlaps.intersection_of(iter->second);

  if (obs.oi.size > 0) {
    interval_set<uint64_t> modified;
    modified.insert(0, obs.oi.size);
    // 旧头范围扣除始终共享的部分，余下才属于回滚修改范围。
    overlaps.intersection_of(modified);
    modified.subtract(overlaps);
    ctx->modified_ranges.union_of(modified);
  }

  // Adjust the cached objectcontext
  // 克隆已经创建实体，此处只修正内存状态和容量差额。
  maybe_create_new_object(ctx, true);
  ctx->delta_stats.num_bytes -= obs.oi.size;
  ctx->delta_stats.num_bytes += rollback_to->obs.oi.size;
  ctx->clean_regions.mark_data_region_dirty(0, std::max(obs.oi.size, rollback_to->obs.oi.size));
  ctx->clean_regions.mark_omap_dirty();
  obs.oi.size = rollback_to->obs.oi.size;
  // 对数据和映射分别继承有效摘要，目标没有时清除旧值。
  if (rollback_to->obs.oi.is_data_digest())
    obs.oi.set_data_digest(rollback_to->obs.oi.data_digest);
  else
    obs.oi.clear_data_digest();
  if (rollback_to->obs.oi.is_omap_digest())
    obs.oi.set_omap_digest(rollback_to->obs.oi.omap_digest);
  else
    obs.oi.clear_omap_digest();

  // 恢复分块清单后避免再按普通写计算一遍引用。
  if (rollback_to->obs.oi.has_manifest() && rollback_to->obs.oi.manifest.is_chunked()) {
    obs.oi.set_flag(object_info_t::FLAG_MANIFEST);
    obs.oi.manifest.type = rollback_to->obs.oi.manifest.type;
    obs.oi.manifest.chunk_map = rollback_to->obs.oi.manifest.chunk_map;
    ctx->cache_operation = true; 
    ctx->delta_stats.num_objects_manifest++;
  }

  // 头对象的映射标志必须与回滚源保持一致。
  if (rollback_to->obs.oi.is_omap()) {
    dout(10) << __func__ << " setting omap flag on " << obs.oi.soid << dendl;
    obs.oi.set_flag(object_info_t::FLAG_OMAP);
  } else {
    dout(10) << __func__ << " clearing omap flag on " << obs.oi.soid << dendl;
    obs.oi.clear_flag(object_info_t::FLAG_OMAP);
  }
}

// 把写前头对象克隆到快照编号下，并改写克隆自己的属性。
void PrimaryLogPG::_make_clone(
  OpContext *ctx,
  PGTransaction* t,
  ObjectContextRef clone_obc,
  const hobject_t& head, const hobject_t& coid,
  object_info_t *poi)
{
  bufferlist bv;
  encode(*poi, bv, get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));

  t->clone(coid, head);
  // 安装克隆对象信息，同时移除只属于头对象的快照集属性。
  setattr_maybe_cache(clone_obc, t, OI_ATTR, bv);
  rmattr_maybe_cache(clone_obc, t, SS_ATTR);
}

// 根据写前视图和请求快照序列决定是否先保留旧头。
void PrimaryLogPG::make_writeable(OpContext *ctx)
{
  const hobject_t& soid = ctx->obs->oi.soid;
  SnapContext& snapc = ctx->snapc;

  // clone?
  ceph_assert(soid.snap == CEPH_NOSNAP);
  dout(20) << "make_writeable " << soid << " snapset=" << ctx->new_snapset
	   << "  snapc=" << snapc << dendl;

  // 对比写前脏标记和请求意图，仅在状态改变时调整计数。
  bool was_dirty = ctx->obc->obs.oi.is_dirty();
  if (ctx->new_obs.exists) {
    // we will mark the object dirty
    if (ctx->undirty && was_dirty) {
      dout(20) << " clearing DIRTY flag" << dendl;
      ceph_assert(ctx->new_obs.oi.is_dirty());
      ctx->new_obs.oi.clear_flag(object_info_t::FLAG_DIRTY);
      --ctx->delta_stats.num_objects_dirty;
      osd->logger->inc(l_osd_tier_clean);
    } else if (!was_dirty && !ctx->undirty) {
      dout(20) << " setting DIRTY flag" << dendl;
      ctx->new_obs.oi.set_flag(object_info_t::FLAG_DIRTY);
      ++ctx->delta_stats.num_objects_dirty;
      osd->logger->inc(l_osd_tier_dirty);
    }
  } else {
    // 删除脏对象也要撤销其脏对象计数。
    if (was_dirty) {
      dout(20) << " deletion, decrementing num_dirty and clearing flag" << dendl;
      ctx->new_obs.oi.clear_flag(object_info_t::FLAG_DIRTY);
      --ctx->delta_stats.num_objects_dirty;
    }
  }

  // 对比新旧对象存在性和映射标志，统计首次增加或最后移除映射。
  if ((ctx->new_obs.exists &&
       ctx->new_obs.oi.is_omap()) &&
      (!ctx->obc->obs.exists ||
       !ctx->obc->obs.oi.is_omap())) {
    ++ctx->delta_stats.num_objects_omap;
  }
  if ((!ctx->new_obs.exists ||
       !ctx->new_obs.oi.is_omap()) &&
      (ctx->obc->obs.exists &&
       ctx->obc->obs.oi.is_omap())) {
    --ctx->delta_stats.num_objects_omap;
  }

  if (ctx->new_snapset.seq > snapc.seq) {
    dout(10) << " op snapset is old" << dendl;
  }

  // 旧头可见且出现新快照时才克隆，缓存维护跳过这一步。
  if ((ctx->obs->exists && !ctx->obs->oi.is_whiteout()) && // head exist(ed)
      snapc.snaps.size() &&                 // there are snaps
      !ctx->cache_operation &&
      snapc.snaps[0] > ctx->new_snapset.seq) {  // existing object is old
    // clone
    hobject_t coid = soid;
    // 使用快照上下文的序号标识本次新克隆。
    coid.snap = snapc.seq;

    const auto snaps = [&] {
      // 只取比原快照集更新的连续编号，旧快照仍由原克隆覆盖。
      auto last = find_if_not(
        begin(snapc.snaps), end(snapc.snaps),
        [&](snapid_t snap_id) { return snap_id > ctx->new_snapset.seq; });
      return vector<snapid_t>{begin(snapc.snaps), last};
    }();

    // prepare clone
    object_info_t static_snap_oi(coid);
    object_info_t *snap_oi;
    if (is_primary()) {
      // 主分片为新克隆登记独立上下文，使后续请求可按编号查找。
      ctx->clone_obc = object_contexts.lookup_or_create(static_snap_oi.soid);
      ctx->clone_obc->destructor_callback =
	new C_PG_ObjectContext(this, ctx->clone_obc.get());
      ctx->clone_obc->obs.oi = static_snap_oi;
      ctx->clone_obc->obs.exists = true;
      // 克隆和头共享快照集，新增引用须在对象析构时归还。
      ctx->clone_obc->ssc = ctx->obc->ssc;
      ctx->clone_obc->ssc->ref++;
      // 纠删码克隆继承头对象的属性缓存。
      if (pool.info.is_erasure())
	ctx->clone_obc->attr_cache = ctx->obc->attr_cache;
      snap_oi = &ctx->clone_obc->obs.oi;
      // 克隆保留旧头的重定向目标或分块映射。
      if (ctx->obc->obs.oi.has_manifest()) {
	if ((ctx->obc->obs.oi.flags & object_info_t::FLAG_REDIRECT_HAS_REFERENCE) &&
	    ctx->obc->obs.oi.manifest.is_redirect()) {
	  snap_oi->set_flag(object_info_t::FLAG_MANIFEST);
	  snap_oi->manifest.type = object_manifest_t::TYPE_REDIRECT;
	  snap_oi->manifest.redirect_target = ctx->obc->obs.oi.manifest.redirect_target;
	} else if (ctx->obc->obs.oi.manifest.is_chunked()) {
	  snap_oi->set_flag(object_info_t::FLAG_MANIFEST);
	  snap_oi->manifest.type = object_manifest_t::TYPE_CHUNKED;
	  snap_oi->manifest.chunk_map = ctx->obc->obs.oi.manifest.chunk_map;
	} else {
	  ceph_abort_msg("unrecognized manifest type");
	}
      }
      // 为新克隆一并取得写锁，由同一复制记录最终释放。
      bool got = ctx->lock_manager.get_write_greedy(
	coid,
	ctx->clone_obc,
	ctx->op);
      ceph_assert(got);
      dout(20) << " got greedy write on clone_obc " << *ctx->clone_obc << dendl;
    } else {
      snap_oi = &static_snap_oi;
    }
    // 克隆先使用候选日志版本，前驱和用户信息取自写前头对象。
    snap_oi->version = ctx->at_version;
    snap_oi->prior_version = ctx->obs->oi.version;
    snap_oi->copy_user_bits(ctx->obs->oi);

    // 把保留旧头的动作和当前写放在同一事务内。
    _make_clone(ctx, ctx->op_t.get(), ctx->clone_obc, soid, coid, snap_oi);

    // 按克隆继承的各项标志补记对象分类统计。
    ctx->delta_stats.num_objects++;
    if (snap_oi->is_dirty()) {
      ctx->delta_stats.num_objects_dirty++;
      osd->logger->inc(l_osd_tier_dirty);
    }
    if (snap_oi->is_omap())
      ctx->delta_stats.num_objects_omap++;
    if (snap_oi->is_cache_pinned())
      ctx->delta_stats.num_objects_pinned++;
    if (snap_oi->has_manifest())
      ctx->delta_stats.num_objects_manifest++;
    ctx->delta_stats.num_object_clones++;
    // 记下克隆大小和负责的快照编号，供快照读取定位。
    ctx->new_snapset.clones.push_back(coid.snap);
    ctx->new_snapset.clone_size[coid.snap] = ctx->obs->oi.size;
    ctx->new_snapset.clone_snaps[coid.snap] = snaps;

    // clone_overlap should contain an entry for each clone
    // (an empty interval_set if there is no overlap)
    // 初始共享范围覆盖旧头全部字节，随后扣除本次修改。
    ctx->new_snapset.clone_overlap[coid.snap];
    if (ctx->obs->oi.size) {
      ctx->new_snapset.clone_overlap[coid.snap].insert(0, ctx->obs->oi.size);
    }

    // log clone
    dout(10) << " cloning v " << ctx->obs->oi.version
	     << " to " << coid << " v " << ctx->at_version
	     << " snaps=" << snaps
	     << " snapset=" << ctx->new_snapset << dendl;
    // 克隆日志保留旧用户版本并使用空请求号，客户端请求号留给头对象日志。
    ctx->log.push_back(pg_log_entry_t(
			 pg_log_entry_t::CLONE, coid, ctx->at_version,
			 ctx->obs->oi.version,
			 ctx->obs->oi.user_version,
			 osd_reqid_t(), ctx->new_obs.oi.mtime, 0));
    encode(snaps, ctx->log.back().snaps);

    // 同一请求中的头对象更新另占下一个内部版本。
    ctx->at_version.version++;
  }

  // Update most recent clone_overlap and usage stats.
  // Skip the clone_overlap update for pool migration copies unless a new
  // clone was just created above (ctx->clone_obc != nullptr).
  // Without a new clone, the existing clone_overlap values are already
  // correct from the source pool. If a new clone was created, its overlap
  // must be reduced.
  // 已有克隆时更新最新一代共享范围，迁移路径另有克隆条件。
  if (ctx->new_snapset.clones.size() > 0 && (!ctx->pool_migration || ctx->clone_obc)) {
    // the clone_overlap is difference of range between head and clones.
    // we need to check whether the most recent clone exists, if it's
    // been evicted, it's not included in the stats, but the clone_overlap
    // is still exist in the snapset, so we should update the
    // clone_overlap to make it sense.
    hobject_t last_clone_oid = soid;
    last_clone_oid.snap = ctx->new_snapset.clone_overlap.rbegin()->first;
    interval_set<uint64_t> &newest_overlap =
      ctx->new_snapset.clone_overlap.rbegin()->second;
    // 只计算本次修改与原共享区域重叠的部分。
    ctx->modified_ranges.intersection_of(newest_overlap);
    // 本地存在该克隆才增加因解除共享而产生的独占字节。
    if (is_present_clone(last_clone_oid)) {
      // modified_ranges is still in use by the clone
      ctx->delta_stats.num_bytes += ctx->modified_ranges.size();
    }
    // 无论是否计入本地容量，都要从最新重叠范围扣除修改部分。
    newest_overlap.subtract(ctx->modified_ranges);
  }

  // 只向前推进快照序号，迟到请求不能使其倒退。
  if (snapc.seq > ctx->new_snapset.seq) {
    // update snapset with latest snap context
    ctx->new_snapset.seq = snapc.seq;
  }
  dout(20) << "make_writeable " << soid
	   << " done, snapset=" << ctx->new_snapset << dendl;
}


// 分开统计逻辑大小变化、被修改的旧区间及写入量。
void PrimaryLogPG::write_update_size_and_usage(object_stat_sum_t& delta_stats, object_info_t& oi,
					       interval_set<uint64_t>& modified, uint64_t offset,
					       uint64_t length, bool write_full)
{
  interval_set<uint64_t> ch;
  // 完整替换覆盖整个旧范围，局部写只记录本次非空字节区间。
  if (write_full) {
    if (oi.size)
      ch.insert(0, oi.size);
  } else if (length)
    ch.insert(offset, length);
  modified.union_of(ch);
  // 整写允许缩小，局部写只有越过原末尾才改变大小。
  if (write_full ||
      (offset + length > oi.size && length)) {
    uint64_t new_size = offset + length;
    delta_stats.num_bytes -= oi.size;
    delta_stats.num_bytes += new_size;
    oi.size = new_size;
  }

  delta_stats.num_wr++;
  // 写入量以一千零二十四字节为单位向上取整。
  delta_stats.num_wr_kb += shift_round_up(length, 10);
}

// 按截断前后大小差计算容量增减，不把新大小当作写入量。
void PrimaryLogPG::truncate_update_size_and_usage(
  object_stat_sum_t& delta_stats,
  object_info_t& oi,
  uint64_t truncate_size)
{
  if (oi.size != truncate_size) {
    delta_stats.num_bytes -= oi.size;
    delta_stats.num_bytes += truncate_size;
    oi.size = truncate_size;
  }
}

// 从活动监听表摘除已安排断开的监听者。
void PrimaryLogPG::complete_disconnect_watches(
  ObjectContextRef obc,
  const list<watch_disconnect_t> &to_disconnect)
{
  for (list<watch_disconnect_t>::const_iterator i =
	 to_disconnect.begin();
       i != to_disconnect.end();
       ++i) {
    pair<uint64_t, entity_name_t> watcher(i->cookie, i->name);
    auto watchers_entry = obc->watchers.find(watcher);
    if (watchers_entry != obc->watchers.end()) {
      WatchRef watch = watchers_entry->second;
      dout(10) << "do_osd_op_effects disconnect watcher " << watcher << dendl;
      // 先移除索引，再按调用者要求决定是否发断开通知。
      obc->watchers.erase(watcher);
      watch->remove(i->send_disconnect);
    } else {
      dout(10) << "do_osd_op_effects disconnect failed to find watcher "
	       << watcher << dendl;
    }
  }
}

// 在允许执行副作用的阶段兑现暂存的监听、通知和确认。
void PrimaryLogPG::do_osd_op_effects(OpContext *ctx, const ConnectionRef& conn)
{
  entity_name_t entity = ctx->reqid.name;
  dout(15) << "do_osd_op_effects " << entity << " con " << conn.get() << dendl;

  // disconnects first
  // 先断开旧监听，避免同一标识重新连接时复用失效记录。
  complete_disconnect_watches(ctx->obc, ctx->watch_disconnects);

  ceph_assert(conn);

  auto session = conn->get_priv();

  for (list<pair<watch_info_t,bool> >::iterator i = ctx->watch_connects.begin();
       i != ctx->watch_connects.end();
       ++i) {
    pair<uint64_t, entity_name_t> watcher(i->first.cookie, entity);
    dout(15) << "do_osd_op_effects applying watch connect on session "
	     << (session ? session.get() : nullptr) << " watcher " << watcher
	     << dendl;
    WatchRef watch;
    // 已有监听复用原实例，否则按客户端标识和超时秒数创建。
    if (ctx->obc->watchers.count(watcher)) {
      dout(15) << "do_osd_op_effects found existing watch watcher " << watcher
	       << dendl;
      watch = ctx->obc->watchers[watcher];
    } else {
      dout(15) << "do_osd_op_effects new watcher " << watcher
	       << dendl;
      watch = Watch::makeWatchRef(
	this, osd, ctx->obc, i->first.timeout_seconds,
	i->first.cookie, entity, conn->get_peer_addr());
      ctx->obc->watchers.insert(
	make_pair(
	  watcher,
	  watch));
    }
    // 将监听绑定到当前连接，恢复后续通知通道。
    watch->connect(conn, i->second);
  }

  for (list<notify_info_t>::iterator p = ctx->notifies.begin();
       p != ctx->notifies.end();
       ++p) {
    dout(10) << "do_osd_op_effects, notify " << *p << dendl;
    // 通知携带当前用户版本、通知编号及待发送载荷。
    NotifyRef notif(
      Notify::makeNotifyRef(
	conn,
	ctx->reqid.name.num(),
	p->bl,
	p->timeout,
	p->cookie,
	p->notify_id,
	ctx->obc->obs.oi.user_version,
	osd));
    // 先把所有监听者加入同一通知，再启动完成判断。
    for (map<pair<uint64_t, entity_name_t>, WatchRef>::iterator i =
	   ctx->obc->watchers.begin();
	 i != ctx->obc->watchers.end();
	 ++i) {
      dout(10) << "starting notify on watch " << i->first << dendl;
      i->second->start_notify(notif);
    }
    notif->init();
  }

  for (list<OpContext::NotifyAck>::iterator p = ctx->notify_acks.begin();
       p != ctx->notify_acks.end();
       ++p) {
    if (p->watch_cookie)
      dout(10) << "notify_ack " << make_pair(*(p->watch_cookie), p->notify_id) << dendl;
    else
      dout(10) << "notify_ack " << make_pair("NULL", p->notify_id) << dendl;
    for (map<pair<uint64_t, entity_name_t>, WatchRef>::iterator i =
	   ctx->obc->watchers.begin();
	 i != ctx->obc->watchers.end();
	 ++i) {
      // 只匹配发送确认的客户端，指定监听标识时还要进一步筛选。
      if (i->first.second != entity) continue;
      if (p->watch_cookie &&
	  *(p->watch_cookie) != i->first.first) continue;
      dout(10) << "acking notify on watch " << i->first << dendl;
      // 将应答数据交还对应编号的通知。
      i->second->notify_ack(p->notify_id, p->reply_bl);
    }
  }
}

// 为中间复制生成与目标关联的临时对象标识。
hobject_t PrimaryLogPG::generate_temp_object(const hobject_t& target)
{
  ostringstream ss;
  ss << "temp_" << info.pgid << "_" << get_role()
     << "_" << osd->monc->get_global_id() << "_" << (++temp_seq);
  hobject_t hoid = target.make_temp_hobject(ss.str());
  dout(20) << __func__ << " " << hoid << dendl;
  return hoid;
}

// 恢复临时对象名携带分片和版本信息以区分恢复批次。
hobject_t PrimaryLogPG::get_temp_recovery_object(
  const hobject_t& target,
  eversion_t version)
{
  ostringstream ss;
  ss << "temp_recovering_" << info.pgid  // (note this includes the shardid)
     << "_" << version
     << "_" << info.history.same_interval_since
     << "_" << target.snap;
  // pgid + version + interval + snapid is unique, and short
  hobject_t hoid = target.make_temp_hobject(ss.str());
  dout(20) << __func__ << " " << hoid << dendl;
  return hoid;
}

// 将复合请求的暂存修改整理为可复制事务，或返回无需提交对象的结果。
int PrimaryLogPG::prepare_transaction(OpContext *ctx)
{
  ceph_assert(!ctx->ops->empty());

  // valid snap context?
  // 快照上下文无效时在解释任何子操作之前拒绝请求。
  if (!ctx->snapc.is_valid()) {
    dout(10) << " invalid snapc " << ctx->snapc << dendl;
    return -EINVAL;
  }

  // prepare the actual mutation
  // 按请求顺序解释子操作，后项可见前项在上下文中的修改。
  int result = do_osd_ops(ctx, *ctx->ops);
  if (ctx->op->may_write() || ctx->op->may_cache()) {
    // an EC CALL can yield in do_osd_ops, so take the version after it
    // 对象类调用可能挂起，恢复后才用当前纪元和预记序号加一计算候选版本。
    ctx->at_version = get_next_version();
    dout(10) << __func__ << " av " << ctx->at_version << dendl;
  }
  if (result < 0) {
    // 支持错误日志的写先标记仅记日志，挂起和重试码仍由外层优先截获。
    if (ctx->op->may_write() &&
	get_osdmap()->require_osd_release >= ceph_release_t::kraken) {
      // need to save the error code in the pg log, to detect dup ops,
      // but do nothing else
      ctx->update_log_only = true;
    }
    return result;
  }

  // read-op?  write-op noop? done?
  // 既无事务内容也无额外修改时无需生成对象变更日志。
  if (ctx->op_t->empty() && !ctx->modify) {
    // 异步读重入还会走到这里，等全部读完再合并统计。
    if (ctx->pending_async_reads.empty())
      unstable_stats.add(ctx->delta_stats);
    // 无实际修改的写仍可能需要保存请求号和结果。
    if (ctx->op->may_write() &&
	get_osdmap()->require_osd_release >= ceph_release_t::kraken) {
      ctx->update_log_only = true;
    }
    return result;
  }

  // check for full
  // 满池只在本次增加对象数或字节数时触发这层拒绝。
  if ((ctx->delta_stats.num_bytes > 0 ||
       ctx->delta_stats.num_objects > 0) &&  // FIXME: keys?
      pool.info.has_flag(pg_pool_t::FLAG_FULL)) {
    auto m = ctx->op->get_req<MOSDOp>();
    // 元数据服务和显式强制写可继续准备。
    if (ctx->reqid.name.is_mds() ||   // FIXME: ignore MDS for now
	m->has_flag(CEPH_OSD_FLAG_FULL_FORCE)) {
      dout(20) << __func__ << " full, but proceeding due to FULL_FORCE or MDS"
	       << dendl;
    } else if (m->has_flag(CEPH_OSD_FLAG_FULL_TRY)) {
      // they tried, they failed.
      dout(20) << __func__ << " full, replying to FULL_TRY op" << dendl;
      // 尝试写区分配额耗尽和空间不足，直接向调用者报告。
      return pool.info.has_flag(pg_pool_t::FLAG_FULL_QUOTA) ? -EDQUOT : -ENOSPC;
    } else {
      // drop request
      dout(20) << __func__ << " full, dropping request (bad client)" << dendl;
      // 普通请求被丢弃，外层关闭上下文且不发送完成回复。
      return -EAGAIN;
    }
  }

  const hobject_t& soid = ctx->obs->oi.soid;
  // clone, if necessary
  // 修改头对象前按快照边界保留旧内容，可能额外消耗克隆版本。
  if (soid.snap == CEPH_NOSNAP)
    make_writeable(ctx);

  int log_op_type;
  // REPLACE (op 11) was added in umbrella. Tentacle is_update() does not
  // include it, so a mixed-version peer that later becomes primary will
  // assert in recover_primary. Only use REPLACE once require_osd_release
  // says every OSD understands it; until then keep the old MODIFY/DELETE.
  // 只有集群版本支持时才编码替换操作，否则按最终存在性选择修改或删除。
  if (ctx->use_replace_op &&
      get_osdmap()->require_osd_release >= ceph_release_t::umbrella) {
    log_op_type = pg_log_entry_t::REPLACE;
  } else {
    log_op_type = ctx->new_obs.exists ? pg_log_entry_t::MODIFY :
                  pg_log_entry_t::DELETE;
  }

  // 固化元数据、版本和日志，为后续复制准备完整输入。
  finish_ctx(ctx, log_op_type, result);

  return result;
}

// 将候选状态写入事务并更新内存对象视图，持久化确认由复制路径负责。
void PrimaryLogPG::finish_ctx(OpContext *ctx, int log_op_type, int result)
{
  const hobject_t& soid = ctx->obs->oi.soid;
  dout(20) << __func__ << " " << soid << " " << ctx
	   << " op " << pg_log_entry_t::get_op_name(log_op_type)
	   << dendl;
  utime_t now = ceph_clock_now();


  // Drop the reference if deduped chunk is modified
  // 普通写弄脏分块对象后，按修改区间调整清单。
  if (ctx->new_obs.oi.is_dirty() &&
    (ctx->obs->oi.has_manifest() && ctx->obs->oi.manifest.is_chunked()) &&
    !ctx->cache_operation &&
    log_op_type != pg_log_entry_t::PROMOTE) {
    update_chunk_map_by_dirty(ctx);
    // If a clone is creating, ignore dropping the reference for manifest object
    // 新克隆可能仍引用旧块，未创建克隆时才在这里减引用。
    if (!ctx->delta_stats.num_object_clones) {
      dec_refcount_by_dirty(ctx);
    }
  }

  // finish and log the op.
  // 只有用户修改自动推进用户版本，内部维护可单独推进日志版本。
  if (ctx->user_modify) {
    // update the user_version for any modify ops, except for the watch op
    // 从 PG 和对象两者较大的用户版本继续递增。
    ctx->user_at_version = std::max(info.last_user_version, ctx->new_obs.oi.user_version) + 1;
    /* In order for new clients and old clients to interoperate properly
     * when exchanging versions, we need to lower bound the user_version
     * (which our new clients pay proper attention to)
     * by the at_version (which is all the old clients can ever see). */
    // 兼容旧客户端，用户版本至少达到本次内部版本的序号部分。
    if (ctx->at_version.version > ctx->user_at_version)
      ctx->user_at_version = ctx->at_version.version;
    ctx->new_obs.oi.user_version = ctx->user_at_version;
  }
  // 以事务实际记录的写入字节统计本次开销。
  ctx->bytes_written = ctx->op_t->get_bytes_written();

  if (ctx->new_obs.exists) {
    // 保存新旧内部版本及请求号，让后续更新能追溯前一版。
    ctx->new_obs.oi.version = ctx->at_version;
    ctx->new_obs.oi.prior_version = ctx->obs->oi.version;
    ctx->new_obs.oi.last_reqid = ctx->reqid;
    // 指定修改时间时同时记录本机处理时间。
    if (ctx->mtime != utime_t()) {
      ctx->new_obs.oi.mtime = ctx->mtime;
      dout(10) << " set mtime to " << ctx->new_obs.oi.mtime << dendl;
      ctx->new_obs.oi.local_mtime = now;
    } else {
      dout(10) << " mtime unchanged at " << ctx->new_obs.oi.mtime << dendl;
    }

    // object_info_t
    map <string, bufferlist, less<>> attrs;
    bufferlist bv(sizeof(ctx->new_obs.oi));
    // 按集群支持的编码特性序列化对象信息。
    encode(ctx->new_obs.oi, bv,
	     get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
    attrs[OI_ATTR] = std::move(bv);

    // snapset
    // 快照集属性只跟头对象写入，克隆关系另记在日志里。
    if (soid.snap == CEPH_NOSNAP) {
      dout(10) << " final snapset " << ctx->new_snapset
	       << " in " << soid << dendl;
      bufferlist bss;
      encode(ctx->new_snapset, bss);
      attrs[SS_ATTR] = std::move(bss);
    } else {
      dout(10) << " no snapset (this is a clone)" << dendl;
    }
    // 将属性更新与数据修改放在同一事务中。
    ctx->op_t->setattrs(soid, attrs);
  } else {
    // reset cached oi
    // 删除后仅保留对象标识，避免下一次创建继承旧属性。
    ctx->new_obs.oi = object_info_t(ctx->obc->obs.oi.soid);
  }

  // append to log
  // 日志串联前后版本，并将请求号绑定到此次操作的可重放结果。
  ctx->log.push_back(
    pg_log_entry_t(log_op_type, soid, ctx->at_version,
		   ctx->obs->oi.version,
		   ctx->user_at_version, ctx->reqid,
		   ctx->mtime,
		   (ctx->op && ctx->op->allows_returnvec()) ? result : 0));
  // 协商了逐项返回时还要保存每个子操作的结果。
  if (ctx->op && ctx->op->allows_returnvec()) {
    // also the per-op values
    ctx->log.back().set_op_returns(*ctx->ops);
    dout(20) << __func__ << " op_returns " << ctx->log.back().op_returns
	     << dendl;
  }

  // 记录仍干净的区间，后续恢复可据此缩小传输范围。
  ctx->log.back().clean_regions = ctx->clean_regions;
  dout(20) << __func__ << " object " << soid <<  " marks clean_regions " << ctx->log.back().clean_regions << dendl;

  // 克隆变更需按日志类型附带其覆盖的快照编号。
  if (soid.snap < CEPH_NOSNAP) {
    switch (log_op_type) {
    case pg_log_entry_t::MODIFY:
    case pg_log_entry_t::PROMOTE:
    case pg_log_entry_t::CLEAN:
    case pg_log_entry_t::REPLACE:
      dout(20) << __func__ << " encoding snaps from " << ctx->new_snapset
	       << dendl;
      encode(ctx->new_snapset.clone_snaps[soid.snap], ctx->log.back().snaps);
      break;
    default:
      break;
    }
  }

  // 将源端带来的其他请求号和对应返回码移入本条日志。
  if (!ctx->extra_reqids.empty()) {
    dout(20) << __func__ << "  extra_reqids " << ctx->extra_reqids << " "
             << ctx->extra_reqid_return_codes << dendl;
    ctx->log.back().extra_reqids.swap(ctx->extra_reqids);
    ctx->log.back().extra_reqid_return_codes.swap(ctx->extra_reqid_return_codes);
  }

  // apply new object state.
  // 此时更新的是共享内存视图，不能据此向重复请求确认已提交。
  ctx->obc->obs = ctx->new_obs;

  // 头对象删除时清空共享快照集，其余情况安装本轮的新快照集。
  if (soid.is_head() && !ctx->obc->obs.exists) {
    ctx->obc->ssc->exists = false;
    ctx->obc->ssc->snapset = SnapSet();
  } else {
    ctx->obc->ssc->exists = true;
    ctx->obc->ssc->snapset = ctx->new_snapset;
  }
}

// 把对象增量同时纳入 PG、迁移、在途回填和清洗统计。
void PrimaryLogPG::apply_stats(
  const hobject_t &soid,
  const object_stat_sum_t &delta_stats) {

  recovery_state.apply_op_stats(soid, delta_stats);
  update_pool_migration_local_bytes();
  for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
       i != get_backfill_targets().end();
       ++i) {
    pg_shard_t bt = *i;
    const pg_info_t& pinfo = recovery_state.get_peer_info(bt);
    // 对端尚未越过而本地已启动回填的对象需要暂存增量。
    if (soid > pinfo.last_backfill && soid <= last_backfill_started) {
      pending_backfill_updates[soid].stats.add(delta_stats);
    }
  }

  m_scrubber->stats_of_handled_objects(delta_stats, soid);
}

// 汇总无需等待复制的请求结果并释放对象上下文。
void PrimaryLogPG::complete_read_ctx(int result, OpContext *ctx)
{
  auto m = ctx->op->get_req<MOSDOp>();
  // 所有异步读都已结束才能检查子操作的最终状态。
  ceph_assert(ctx->async_reads_complete());

  for (auto p = ctx->ops->begin();
    p != ctx->ops->end() && result >= 0; ++p) {
    // 首个不允许忽略的子操作失败决定整个请求的错误码。
    if (p->rval < 0 && !(p->op.flags & CEPH_OSD_OP_FLAG_FAILOK)) {
      result = p->rval;
      break;
    }
    // 按实际输出缓冲区的字节数累计读量。
    ctx->bytes_read += p->outdata.length();
  }
  ctx->reply->get_header().data_off = (ctx->data_off ? *ctx->data_off : 0);

  // 摘下回复所有权，避免关闭上下文时再次回收。
  MOSDOpReply *reply = ctx->reply;
  ctx->reply = nullptr;

  if (result >= 0) {
    if (!ctx->ignore_log_op_stats) {
      log_op_stats(*ctx->op, ctx->bytes_written, ctx->bytes_read);

      publish_stats_to_osd();
    }

    // on read, return the current object version
    // 成功读没有新日志版本，优先返回对象当前用户版本。
    if (ctx->obs) {
      reply->set_reply_versions(eversion_t(), ctx->obs->oi.user_version);
    } else {
      reply->set_reply_versions(eversion_t(), ctx->user_at_version);
    }
  // 对象不存在时使用 PG 的最后更新和用户版本回应。
  } else if (result == -ENOENT) {
    // on ENOENT, set a floor for what the next user version will be.
    reply->set_enoent_reply_versions(info.last_update, info.last_user_version);
  }

  reply->set_result(result);
  // 直接结束的请求也带完成标志，不能由标志反推发生过复制写。
  reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
  osd->send_message_osd_client(reply, m->get_connection());
  // 发送后释放锁，允许冲突请求重试。
  close_op_ctx(ctx);
}

// ========================================================================
// copyfrom

// 普通复制分块完成时先核对发起工作的对等协商阶段。
struct C_Copyfrom : public Context {
  PrimaryLogPGRef pg;
  // 目标标识用于查找仍在进行的复制。
  hobject_t oid;
  // 保存上一次重置纪元，屏蔽旧区间的返回。
  epoch_t last_peering_reset;
  // 远程读取发出后才填入编号，供同一对象的多轮请求判重。
  ceph_tid_t tid;
  PrimaryLogPG::CopyOpRef cop;	// used for keeping the cop alive
  C_Copyfrom(PrimaryLogPG *p, hobject_t o, epoch_t lpr,
	     const PrimaryLogPG::CopyOpRef& c)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), cop(c)
  {}
  void finish(int r) override {
    // 取消路径已接管收尾，迟到的取消通知直接返回。
    if (r == -ECANCELED)
      return;
    // 持有 PG 锁核对阶段，再按对象和请求编号交付结果。
    std::scoped_lock l{*pg};
    if (last_peering_reset == pg->get_last_peering_reset()) {
      pg->process_copy_chunk(oid, tid, r);
      cop.reset();
    }
  }
};

// 纠删码复制源等待数据到齐才序列化整块应答。
struct C_CopyFrom_AsyncReadCb : public Context {
  OSDOp *osd_op;
  // 暂存游标、属性和数据，跨过后端异步读。
  object_copy_data_t reply_obj;
  // 按请求端协商的特性选择回复编码。
  uint64_t features;
  // 保留本轮应交付的字节上限。
  size_t len;
  C_CopyFrom_AsyncReadCb(OSDOp *osd_op, uint64_t features) :
    osd_op(osd_op), features(features), len(0) {}
  void finish(int r) override {
    osd_op->rval = r;
    // 读取失败只留下负状态，不能编码残缺数据。
    if (r < 0) {
      return;
    }

    ceph_assert(len > 0);
    ceph_assert(len <= reply_obj.data.length());
    bufferlist bl;
    // 截取本轮约定的数据长度后连同元数据编码。
    bl.substr_of(reply_obj.data, 0, len);
    reply_obj.data.swap(bl);
    encode(reply_obj, osd_op->outdata, features);
  }
};

// 清单复制的每个异步读还需标识它对应的分块。
struct C_CopyChunk : public Context {
  PrimaryLogPGRef pg;
  hobject_t oid;
  epoch_t last_peering_reset;
  ceph_tid_t tid;
  PrimaryLogPG::CopyOpRef cop;	// used for keeping the cop alive
  // 按目标对象内的字节偏移定位子复制。
  uint64_t offset = 0;
  C_CopyChunk(PrimaryLogPG *p, hobject_t o, epoch_t lpr,
	     const PrimaryLogPG::CopyOpRef& c)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), cop(c)
  {}
  void finish(int r) override {
    if (r == -ECANCELED)
      return;
    // 锁内核对最近重置纪元，避免把旧块交给新一轮复制。
    std::scoped_lock l{*pg};
    if (last_peering_reset == pg->get_last_peering_reset()) {
      pg->process_copy_chunk_manifest(oid, tid, r, offset);
      cop.reset();
    }
  }
};

// 源端按游标和回复预算分批返回属性、数据、映射及请求历史。
int PrimaryLogPG::do_copy_get(OpContext *ctx, bufferlist::const_iterator& bp,
			      OSDOp& osd_op, ObjectContextRef &obc)
{
  object_info_t& oi = obc->obs.oi;
  hobject_t& soid = oi.soid;
  int result = 0;
  object_copy_cursor_t cursor;
  uint64_t out_max;
  try {
    decode(cursor, bp);
    decode(out_max, bp);
  }
  catch (ceph::buffer::error& e) {
    result = -EINVAL;
    return result;
  }

  const MOSDOp *op = reinterpret_cast<const MOSDOp*>(ctx->op->get_req());
  uint64_t features = op->get_features();

  bool async_read_started = false;
  object_copy_data_t _reply_obj;
  C_CopyFrom_AsyncReadCb *cb = nullptr;
  // 纠删码路径预留异步应答对象，即使本轮可能无需取数。
  if (pool.info.is_erasure()) {
    cb = new C_CopyFrom_AsyncReadCb(&osd_op, features);
  }
  object_copy_data_t &reply_obj = cb ? cb->reply_obj : _reply_obj;
  // size, mtime
  reply_obj.size = oi.size;
  reply_obj.mtime = oi.mtime;
  ceph_assert(obc->ssc);
  // 复制克隆时附上它实际覆盖的快照集合。
  if (soid.snap < CEPH_NOSNAP) {
    auto p = obc->ssc->snapset.clone_snaps.find(soid.snap);
    ceph_assert(p != obc->ssc->snapset.clone_snaps.end()); // warn?
    reply_obj.snaps = p->second;
  } else {
    reply_obj.snap_seq = obc->ssc->snapset.seq;
  }
  // 源端只传递有效的摘要，供目标在收齐所有块后核对。
  if (oi.is_data_digest()) {
    reply_obj.flags |= object_copy_data_t::FLAG_DATA_DIGEST;
    reply_obj.data_digest = oi.data_digest;
  }
  if (oi.is_omap_digest()) {
    reply_obj.flags |= object_copy_data_t::FLAG_OMAP_DIGEST;
    reply_obj.omap_digest = oi.omap_digest;
  }
  reply_obj.truncate_seq = oi.truncate_seq;
  reply_obj.truncate_size = oi.truncate_size;
  reply_obj.watchers = oi.watchers;

  // attrs
  map<string,bufferlist,less<>>& out_attrs = reply_obj.attrs;
  // 属性尚未完成才读取，避免跨批重复携带。
  if (!cursor.attr_complete) {
    result = getattrs_maybe_cache(
      ctx->obc,
      &out_attrs);
    if (result < 0) {
      if (cb) {
        delete cb;
      }
      return result;
    }
    cursor.attr_complete = true;
    dout(20) << " got attrs" << dendl;
  }

  int64_t left = out_max - osd_op.outdata.length();

  // data
  bufferlist& bl = reply_obj.data;
  if (left > 0 && !cursor.data_complete) {
    if (cursor.data_offset < oi.size) {
      // 每批读取量受对象剩余字节和当前回复预算共同限制。
      uint64_t max_read = std::min(oi.size - cursor.data_offset, (uint64_t)left);
      if (cb) {
	async_read_started = true;
	// 把结果直接写入延后编码的应答对象。
	ctx->pending_async_reads.push_back(
	  make_pair(
	    boost::make_tuple(cursor.data_offset, max_read, osd_op.op.flags),
	    make_pair(&bl, cb)));
	cb->len = max_read;

        // 保存子操作完成器，读返回后只需取得本次结果。
        ctx->op_finishers[ctx->current_osd_subop_num].reset(
          new ReadFinisher(osd_op));
	result = -EINPROGRESS;

	dout(10) << __func__ << ": async_read noted for " << soid << dendl;
      } else {
 // 普通路径同步取数，读取失败就不再推进游标。
 result = pgbackend->objects_read_sync(
   oi.soid, cursor.data_offset, max_read, osd_op.op.flags, &bl,
   oi.size, ctx->op->coro_handles);
	if (result < 0)
	  return result;
      }
      // 扣除本轮计划字节数，并记录下一次读取起点。
      left -= max_read;
      cursor.data_offset += max_read;
    }
    if (cursor.data_offset == oi.size) {
      cursor.data_complete = true;
      dout(20) << " got data" << dendl;
    }
    ceph_assert(cursor.data_offset <= oi.size);
  }

  // omap
  uint32_t omap_keys = 0;
  dout(20) << __func__ << " omap section start - cursor.omap_offset='" << cursor.omap_offset
           << "' left=" << left << " cursor.omap_complete=" << cursor.omap_complete
           << " supports_omap=" << pool.info.supports_omap()
           << " is_omap=" << oi.is_omap() << dendl;
  // 池或对象没有映射时可直接结束映射阶段。
  if (!pool.info.supports_omap() || !oi.is_omap()) {
    cursor.omap_complete = true;
    dout(20) << __func__ << " omap_complete set to true (pool doesn't support omap or object has no omap)" << dendl;
  } else {
    if (left > 0 && !cursor.omap_complete) {
      ceph_assert(cursor.data_complete);
      // 仅在尚无键游标时传递映射头。
      if (cursor.omap_offset.empty()) {
        dout(20) << __func__ << " reading omap header (cursor.omap_offset is empty)" << dendl;
        int r = get_pgbackend()->omap_get_header(ch,
          ghobject_t(oi.soid, ghobject_t::NO_GEN, whoami_shard().shard),
          &reply_obj.omap_header, false);
        if (r < 0) {
          ceph_abort();
        }
        dout(20) << __func__ << " omap_get_header result=" << r
                 << " header_length=" << reply_obj.omap_header.length() << dendl;
      } else {
        dout(20) << __func__ << " NOT reading omap header (cursor.omap_offset='"
                 << cursor.omap_offset << "' is not empty)" << dendl;
      }
      bufferlist omap_data;
      dout(20) << __func__ << " calling omap_iterate with cursor.omap_offset='"
               << cursor.omap_offset << "'" << dendl;
      const auto result = get_pgbackend()->omap_iterate(
        ch, ghobject_t(oi.soid, ghobject_t::NO_GEN, whoami_shard().shard),
        ObjectStore::omap_iter_seek_t{
          .seek_position = cursor.omap_offset,
          .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
        },
        [&omap_data, &omap_keys, &left, &cursor]
        (std::string_view key, std::string_view value) mutable {
          ++omap_keys;
          encode(key, omap_data);
          encode(value, omap_data);
          left -= key.length() + 4 + value.length() + 4;
          // 用尽预算后停止迭代，后续请求从已返回的键继续。
          if (left <= 0) {
            cursor.omap_offset = key;
            return ObjectStore::omap_iter_ret_t::STOP;
          }
          return ObjectStore::omap_iter_ret_t::NEXT;
        });
      dout(20) << __func__ << " omap_iterate result=" << result << " omap_keys=" << omap_keys << dendl;
      if (result < 0) {
        ceph_abort();
      // 迭代正常耗尽才把映射游标标成完成。
      } else if (const auto more = static_cast<bool>(result); !more) {
        cursor.omap_complete = true;
        dout(20) << __func__ << " omap_complete set to true (no more keys, omap_iterate returned !more)" << dendl;
        dout(20) << " got omap" << dendl;
      } else {
        dout(20) << __func__ << " omap NOT complete (more keys available, stopped due to left=" << left << ")" << dendl;
      }
      if (omap_keys) {
        encode(omap_keys, reply_obj.omap_data);
        reply_obj.omap_data.claim_append(omap_data);
        dout(20) << __func__ << " encoded " << omap_keys << " omap keys, total omap_data length="
                 << reply_obj.omap_data.length() << dendl;
      } else {
        dout(20) << __func__ << " no omap keys read in this iteration" << dendl;
      }
    } else {
      dout(20) << __func__ << " skipping omap read (left=" << left
               << " cursor.omap_complete=" << cursor.omap_complete << ")" << dendl;
    }
  }

  dout(20) << __func__ << " omap iteration summary: omap_keys_read="
           << omap_keys << " cursor.omap_complete=" << cursor.omap_complete
           << " cursor.omap_offset='" << cursor.omap_offset << "'" << dendl;

  // 最后一块才附带近期请求历史，用于目标端保留去重信息。
  if (cursor.is_complete()) {
    // include reqids only in the final step.  this is a bit fragile
    // but it works...
    // 从本地日志提取至多十项请求号及对应的返回码。
    recovery_state.get_pg_log().get_log().get_object_reqids(ctx->obc->obs.oi.soid, 10,
                                       &reply_obj.reqids,
                                       &reply_obj.reqid_return_codes);
    dout(20) << " got reqids" << dendl;
  }

  dout(20) << " cursor.is_complete=" << cursor.is_complete()
	   << " " << out_attrs.size() << " attrs"
	   << " " << bl.length() << " bytes"
	   << " " << reply_obj.omap_header.length() << " omap header bytes"
	   << " " << reply_obj.omap_data.length() << " omap data bytes in "
	   << omap_keys << " keys"
	   << " " << reply_obj.reqids.size() << " reqids"
	   << dendl;
  reply_obj.cursor = cursor;
  // 有异步读取时编码责任已交给回调。
  if (!async_read_started) {
    encode(reply_obj, osd_op.outdata, features);
  }
  // 预建回调未交给后端时由当前路径释放。
  if (cb && !async_read_started) {
    delete cb;
  }

  if (result > 0) {
    result = 0;
  }
  return result;
}

// 即使复制源对象不存在也要保留能从日志查到的请求结果。
void PrimaryLogPG::fill_in_copy_get_noent(OpRequestRef& op, hobject_t oid,
                                          OSDOp& osd_op)
{
  const MOSDOp *m = static_cast<const MOSDOp*>(op->get_req());
  uint64_t features = m->get_features();
  object_copy_data_t reply_obj;

  recovery_state.get_pg_log().get_log().get_object_reqids(oid, 10, &reply_obj.reqids,
                                     &reply_obj.reqid_return_codes);
  dout(20) << __func__ << " got reqids " << reply_obj.reqids << dendl;
  encode(reply_obj, osd_op.outdata, features);
  // 同时标记子操作和整体失败，回复仍带有编码好的历史。
  osd_op.rval = -ENOENT;
  MOSDOpReply *reply = new MOSDOpReply(m, 0, get_osdmap_epoch(), 0, false);
  reply->set_result(-ENOENT);
  reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
  osd->send_message_osd_client(reply, m->get_connection());
}

// 按目标对象登记唯一在途复制，取数期间阻塞目标上的普通操作。
void PrimaryLogPG::start_copy(CopyCallback *cb, ObjectContextRef obc,
			      hobject_t src, object_locator_t oloc,
			      version_t version, unsigned flags,
			      bool mirror_snapset,
			      unsigned src_obj_fadvise_flags,
			      unsigned dest_obj_fadvise_flags)
{
  const hobject_t& dest = obc->obs.oi.soid;
  dout(10) << __func__ << " " << dest
	   << " from " << src << " " << oloc << " v" << version
	   << " flags " << flags
	   << (mirror_snapset ? " mirror_snapset" : "")
	   << dendl;

  ceph_assert(!mirror_snapset || src.snap == CEPH_NOSNAP);

  // cancel a previous in-progress copy?
  // 已有复制时先取消旧工作且不要求重排，再撤销其远程请求。
  if (copy_ops.count(dest)) {
    // FIXME: if the src etc match, we could avoid restarting from the
    // beginning.
    CopyOpRef cop = copy_ops[dest];
    vector<ceph_tid_t> tids;
    cancel_copy(cop, false, &tids);
    osd->objecter->op_cancel(tids, -ECANCELED);
  }

  // 将来源、版本约束和双方访问提示保存在跨批共享的复制状态中。
  CopyOpRef cop(std::make_shared<CopyOp>(cb, obc, src, oloc, version, flags,
			   mirror_snapset, src_obj_fadvise_flags,
			   dest_obj_fadvise_flags));
  copy_ops[dest] = cop;
  dout(20) << fmt::format("{}: blocking {}", __func__, dest) << dendl;
  // 登记后再阻塞目标，完成或取消时均需配对解除。
  obc->start_block();

  // 普通对象和重定向走游标复制，分块清单按首个偏移开始。
  if (!obc->obs.oi.has_manifest()) {
    _copy_some(obc, cop);
  } else {
    if (obc->obs.oi.manifest.is_redirect()) {
      _copy_some(obc, cop);
    } else if (obc->obs.oi.manifest.is_chunked()) {
      auto p = obc->obs.oi.manifest.chunk_map.begin();
      _copy_some_manifest(obc, cop, p->first);
    } else {
      ceph_abort_msg("unrecognized manifest type");
    }
  }
}

// 迁移复制开始前检查并取消同一对象原有的复制工作。
void PrimaryLogPG::migration_copy_from_check(hobject_t soid)
{
  // Pool migration can start migrating an object while there
  // is an outstanding copy-from request active for the same
  // object because these release the PG lock while issuing
  // copy-get's to fetch the data for the write. If this
  // happens the copy-from needs to be cancelled and requeued
  // which will then block waiting for the migration and then
  // eventually will be redirected to the target pool.
  if (copy_ops.count(soid)) {
    CopyOpRef cop = copy_ops[soid];
    vector<ceph_tid_t> tids;
    // 迁移抢先时要求旧复制重排，后续按新的迁移水位判断去向。
    cancel_copy(cop, true, &tids);
    osd->objecter->op_cancel(tids, -ECANCELED);
  }
}

// 按当前游标发起下一批源端读取并聚合附带的快照请求。
void PrimaryLogPG::_copy_some(ObjectContextRef obc, CopyOpRef cop)
{
  dout(10) << __func__ << " " << *obc << " " << cop << dendl;

  unsigned flags = 0;
  // 把刷回、绕过缓存及快照映射等复制选项转成源端读取标志。
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_FLUSH)
    flags |= CEPH_OSD_FLAG_FLUSH;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE)
    flags |= CEPH_OSD_FLAG_IGNORE_CACHE;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY)
    flags |= CEPH_OSD_FLAG_IGNORE_OVERLAY;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE)
    flags |= CEPH_OSD_FLAG_MAP_SNAP_CLONE;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_RWORDERED)
    flags |= CEPH_OSD_FLAG_RWORDERED;

  C_GatherBuilder gather(cct);

  // 仅首批且需要镜像快照集时并行列出源头快照。
  if (cop->cursor.is_initial() && cop->mirror_snapset) {
    // list snaps too.
    ceph_assert(cop->src.snap == CEPH_NOSNAP);
    ObjectOperation op;
    op.list_snaps(&cop->results.snapset, NULL);
    ceph_tid_t tid = osd->objecter->read(cop->src.oid, cop->oloc, op,
				    CEPH_SNAPDIR, NULL,
				    flags, gather.new_sub(), NULL);
    cop->objecter_tid2 = tid;
  }

  ObjectOperation op;
  // 已知用户版本就附加断言，防止多批数据来自不同版本。
  if (cop->results.user_version) {
    op.assert_version(cop->results.user_version);
  } else {
    // we should learn the version after the first chunk, if we didn't know
    // it already!
    ceph_assert(cop->cursor.is_initial());
  }
  // 同一游标同时记录数据和映射进度，源端还会带回请求历史。
  op.copy_get(&cop->cursor, get_copy_chunk_size(),
	      &cop->results.object_size, &cop->results.mtime,
	      &cop->attrs, &cop->data, &cop->omap_header, &cop->omap_data,
	      &cop->results.snaps, &cop->results.snap_seq,
	      &cop->results.flags,
	      &cop->results.source_data_digest,
	      &cop->results.source_omap_digest,
	      &cop->results.reqids,
	      &cop->results.reqid_return_codes,
	      &cop->results.truncate_seq,
	      &cop->results.truncate_size,
              &cop->results.watchers,
	      &cop->rval);
  op.set_last_op_flags(cop->src_obj_fadvise_flags);

  // 聚合回调保存发起时的重置纪元和复制状态。
  C_Copyfrom *fin = new C_Copyfrom(this, obc->obs.oi.soid,
				   get_last_peering_reset(), cop);
  gather.set_finisher(new C_OnFinisher(fin,
				       osd->get_objecter_finisher(get_pg_shard())));

  // 首次未指定用户版本时由读取填回，后续批次据此断言。
  ceph_tid_t tid = osd->objecter->read(cop->src.oid, cop->oloc, op,
				  cop->src.snap, NULL,
				  flags,
				  gather.new_sub(),
				  // discover the object version if we don't know it yet
				  cop->results.user_version ? NULL : &cop->results.user_version);
  // 先在回调和复制状态中保存相同编号，再允许聚合完成。
  fin->tid = tid;
  cop->objecter_tid = tid;
  gather.activate();
}

// 把清单中的多个区间分成一批独立远程读。
void PrimaryLogPG::_copy_some_manifest(ObjectContextRef obc, CopyOpRef cop, uint64_t start_offset)
{
  dout(10) << __func__ << " " << *obc << " " << cop << dendl;

  unsigned flags = 0;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_FLUSH)
    flags |= CEPH_OSD_FLAG_FLUSH;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE)
    flags |= CEPH_OSD_FLAG_IGNORE_CACHE;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY)
    flags |= CEPH_OSD_FLAG_IGNORE_OVERLAY;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE)
    flags |= CEPH_OSD_FLAG_MAP_SNAP_CLONE;
  if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_RWORDERED)
    flags |= CEPH_OSD_FLAG_RWORDERED;

  int num_chunks = 0;
  uint64_t last_offset = 0, chunks_size = 0;
  object_manifest_t *manifest = &obc->obs.oi.manifest;
  map<uint64_t, chunk_info_t>::iterator iter = manifest->chunk_map.find(start_offset);
  // 从本批起点累计分块长度，按复制块预算确定最后一个偏移。
  for (;iter != manifest->chunk_map.end(); ++iter) {
    num_chunks++;
    chunks_size += iter->second.length;
    last_offset = iter->first;
    if (get_copy_chunk_size() < chunks_size) {
      break;
    }
  }

  cop->num_chunk = num_chunks;
  cop->start_offset = start_offset;
  cop->last_offset = last_offset;
  dout(20) << __func__ << " oid " << obc->obs.oi.soid << " num_chunks: " << num_chunks
	  << " start_offset: " << start_offset << " chunks_size: " << chunks_size
	  << " last_offset: " << last_offset << dendl;

  iter = manifest->chunk_map.find(start_offset);
  // 逐块建立独立读状态，使乱序返回也可按偏移归位。
  for (;iter != manifest->chunk_map.end(); ++iter) {
    uint64_t obj_offset = iter->first;
    uint64_t length = manifest->chunk_map[iter->first].length;
    hobject_t soid = manifest->chunk_map[iter->first].oid;
    object_locator_t oloc(soid);
    CopyCallback * cb = NULL;
    CopyOpRef sub_cop(std::make_shared<CopyOp>(cb, ObjectContextRef(), cop->src, oloc,
		       cop->results.user_version, cop->flags, cop->mirror_snapset,
		       cop->src_obj_fadvise_flags, cop->dest_obj_fadvise_flags));
    sub_cop->cursor.data_offset = obj_offset;
    cop->chunk_cops[obj_offset] = sub_cop;

    int s = sub_cop->chunk_ops.size();
    sub_cop->chunk_ops.resize(s+1);
    sub_cop->chunk_ops[s].op.op =  CEPH_OSD_OP_READ;
    sub_cop->chunk_ops[s].op.extent.offset = manifest->chunk_map[iter->first].offset;
    sub_cop->chunk_ops[s].op.extent.length = length;

    ObjectOperation op;
    op.dup(sub_cop->chunk_ops);

    if (cop->results.user_version) {
      op.assert_version(cop->results.user_version);
    } else {
      // we should learn the version after the first chunk, if we didn't know
      // it already!
      ceph_assert(cop->cursor.is_initial());
    }
    op.set_last_op_flags(cop->src_obj_fadvise_flags);

    C_CopyChunk *fin = new C_CopyChunk(this, obc->obs.oi.soid,
				     get_last_peering_reset(), cop);
    fin->offset = obj_offset;

    ceph_tid_t tid = osd->objecter->read(
      soid.oid, oloc, op,
      sub_cop->src.snap, NULL,
      flags,
      new C_OnFinisher(fin, osd->get_objecter_finisher(get_pg_shard())),
      // discover the object version if we don't know it yet
      sub_cop->results.user_version ? NULL : &sub_cop->results.user_version);
    fin->tid = tid;
    sub_cop->objecter_tid = tid;

    dout(20) << __func__ << " tgt_oid: " << soid.oid << " tgt_offset: "
	    << manifest->chunk_map[iter->first].offset
	    << " length: " << length << " pool id: " << oloc.pool
	    << " tid: " << tid << dendl;

    if (last_offset <= iter->first) {
      break;
    }
  }
}

// 普通复制收到一批数据后决定续取、完成目标事务或回收临时对象。
void PrimaryLogPG::process_copy_chunk(hobject_t oid, ceph_tid_t tid, int r)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;
  map<hobject_t,CopyOpRef>::iterator p = copy_ops.find(oid);
  // 复制已被取消时忽略迟到的数据。
  if (p == copy_ops.end()) {
    dout(10) << __func__ << " no copy_op found" << dendl;
    return;
  }
  CopyOpRef cop = p->second;
  // 目标相同而编号不同说明当前批次已被替换。
  if (tid != cop->objecter_tid) {
    dout(10) << __func__ << " tid " << tid << " != cop " << cop
	     << " tid " << cop->objecter_tid << dendl;
    return;
  }

  if (cop->omap_data.length() || cop->omap_header.length())
    cop->results.has_omap = true;

  // 目标不支持映射时拒绝带映射的数据，避免静默丢失键值。
  if (r >= 0 && !pool.info.supports_omap() &&
      (cop->omap_data.length() || cop->omap_header.length())) {
    r = -EOPNOTSUPP;
  }
  cop->objecter_tid = 0;
  cop->objecter_tid2 = 0;  // assume this ordered before us (if it happened)

  ObjectContextRef& cobc = cop->obc;

  // 迁移时源头已白化但仍有快照历史，需要在目标保留空头。
  if (r == -ENOENT &&
      (cop->flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION) &&
      cop->results.mirror_snapset &&
      cop->results.snapset.seq != 0) {
    // Head object does not exist, but there are clones. The object is marked
    // as whiteout in the source pool, create an empty whiteout object in
    // the target pool
    dout(20) << __func__ << " migrating whiteout head object " << oid << dendl;
    cop->results.whiteout = true;
    r = 0;
    cop->rval = 0;
    cop->cursor.attr_complete = true;
    cop->cursor.data_complete = true;
    cop->cursor.omap_complete = true;
  }

  if (r < 0)
    goto out;

  ceph_assert(cop->rval >= 0);

  if (oid.snap < CEPH_NOSNAP && !cop->results.snaps.empty()) {
    vector<snapid_t>::iterator p = cop->results.snaps.begin();
    const OSDMapRef& osdmap = get_osdmap();
    int64_t pool = info.pgid.pgid.pool();
    if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION) {
      // Use source pool remove snaps queue for pool migrations
      ceph_assert(osdmap->get_pg_pool(pool)->is_migration_target());
      pool = *osdmap->get_pg_pool(pool)->migration_src;
    }
    // 逐个剔除已进入删除队列的快照，不能在目标重新引入。
    while (p != cop->results.snaps.end()) {
      // make best effort to sanitize snaps/clones.
      if (osdmap->in_removed_snaps_queue(pool, *p)) {
	dout(10) << __func__ << " clone snap " << *p << " has been deleted"
		 << dendl;
	for (vector<snapid_t>::iterator q = p + 1;
	     q != cop->results.snaps.end();
	     ++q)
	  *(q - 1) = *q;
	cop->results.snaps.resize(cop->results.snaps.size() - 1);
      } else {
	++p;
      }
    }
    // 克隆失去全部快照后，迁移路径还要检查能否直接裁剪。
    if (cop->results.snaps.empty()) {
      if (cop->flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION) {
        dout(10) << __func__ << " updating snapset for trimmed clone " << oid << dendl;
        // Clone needs to be trimmed by updating the snapset in the head object
        hobject_t hoid = oid.get_head();
        ObjectContextRef head_obc = get_object_context(hoid, false);
        if (!head_obc || !head_obc->obs.exists || !head_obc->ssc || !head_obc->ssc->exists) {
          dout(10) << __func__ << ": head object " << hoid
                   << " does not exist, skipping trim for clone " << oid << dendl;
        } else {
          OpContextUPtr ctx = simple_opc_create(head_obc);

          // 裁剪准备失败时 close_op_ctx 也会运行此回调，进入这里并不证明事务已提交。
          ctx->register_on_finish(
              [this, cop, hoid]() {
                // 取消复制会清空 obc，不能再次完成已被消费的复制回调。
                if (cop->obc) {
                  ObjectContextRef& cobc = cop->obc;
                  cop->results.clone_trimmed_on_target = true;
                  CopyCallbackResults results(0, &cop->results);
                  cop->cb->complete(results);
                  copy_ops.erase(cobc->obs.oi.soid);
                  cobc->stop_block();
                  kick_object_context_blocked(cobc);
                }
              });
          ctx->at_version = get_next_version();
          if (cop->results.started_temp_obj) {
            dout(10) << __func__ << " deleting partial temp object "
                     << cop->results.temp_oid << dendl;
            ObjectContextRef tempobc = get_object_context(cop->results.temp_oid, true);
            ctx->op_t->remove(cop->results.temp_oid);
            ctx->op_t->add_obc(tempobc);
          }
          if (add_trim_to_ctx(ctx.get(), oid, oid.snap, cobc, head_obc, pool) < 0) {
            // Trim failed - cluster error logged
            close_op_ctx(ctx.release());
            return;
          } else {
            simple_opc_submit(std::move(ctx));
            return;
          }
        }
      }
      r = -ENOENT;
      goto out;
    }
  }

  ceph_assert(cop->rval >= 0);

  // 按已写游标累计本批数据和映射摘要。
  if (!cop->temp_cursor.data_complete) {
    cop->results.data_digest = cop->data.crc32c(cop->results.data_digest);
  }
  if (pool.info.supports_omap() && !cop->temp_cursor.omap_complete) {
    if (cop->omap_header.length()) {
      cop->results.omap_digest =
	cop->omap_header.crc32c(cop->results.omap_digest);
    }
    if (cop->omap_data.length()) {
      bufferlist keys;
      keys.substr_of(cop->omap_data, 4, cop->omap_data.length() - 4);
      cop->results.omap_digest = keys.crc32c(cop->results.omap_digest);
    }
  }

  if (!cop->temp_cursor.attr_complete) {
    for (map<string,bufferlist>::iterator p = cop->attrs.begin();
	 p != cop->attrs.end();
	 ++p) {
      cop->results.attrs[string("_") + p->first] = p->second;
    }
    cop->attrs.clear();
  }

  // 源游标未完成时将中间结果写到临时对象。
  if (!cop->cursor.is_complete()) {
    // write out what we have so far
    // 仅第一批需要分配临时对象名，后续批次复用它。
    if (cop->temp_cursor.is_initial()) {
      ceph_assert(!cop->results.started_temp_obj);
      cop->results.started_temp_obj = true;
      cop->results.temp_oid = generate_temp_object(oid);
      dout(20) << __func__ << " using temp " << cop->results.temp_oid << dendl;
    }
    ObjectContextRef tempobc = get_object_context(cop->results.temp_oid, true);
    OpContextUPtr ctx = simple_opc_create(tempobc);
    // 将本批追加到临时事务，再通过内部复制路径提交。
    _write_copy_chunk(cop, ctx->op_t.get());
    simple_opc_submit(std::move(ctx));
    dout(10) << __func__ << " fetching more" << dendl;
    // 继续按已推进的游标读取，暂不通知发起者完成。
    _copy_some(cobc, cop);
    return;
  }

  // verify digests?
  if (cop->results.is_data_digest() || cop->results.is_omap_digest()) {
    dout(20) << __func__ << std::hex
      << " got digest: rx data 0x" << cop->results.data_digest
      << " omap 0x" << cop->results.omap_digest
      << ", source: data 0x" << cop->results.source_data_digest
      << " omap 0x" <<  cop->results.source_omap_digest
      << std::dec
      << " flags " << cop->results.flags
      << dendl;
  }
  // 收齐后分别校验数据和映射摘要，失败时跳过目标替换。
  if (cop->results.is_data_digest() &&
      cop->results.data_digest != cop->results.source_data_digest) {
    derr << __func__ << std::hex << " data digest 0x" << cop->results.data_digest
	 << " != source 0x" << cop->results.source_data_digest << std::dec
	 << dendl;
    osd->clog->error() << info.pgid << " copy from " << cop->src
		       << " to " << cop->obc->obs.oi.soid << std::hex
		       << " data digest 0x" << cop->results.data_digest
		       << " != source 0x" << cop->results.source_data_digest
		       << std::dec;
    r = -EIO;
    goto out;
  }
  if (cop->results.is_omap_digest() &&
      cop->results.omap_digest != cop->results.source_omap_digest) {
    derr << __func__ << std::hex
	 << " omap digest 0x" << cop->results.omap_digest
	 << " != source 0x" << cop->results.source_omap_digest
	 << std::dec << dendl;
    osd->clog->error() << info.pgid << " copy from " << cop->src
		       << " to " << cop->obc->obs.oi.soid << std::hex
		       << " omap digest 0x" << cop->results.omap_digest
		       << " != source 0x" << cop->results.source_omap_digest
		       << std::dec;
    r = -EIO;
    goto out;
  }
  if (cct->_conf->osd_debug_inject_copyfrom_error) {
    derr << __func__ << " injecting copyfrom failure" << dendl;
    r = -EIO;
    goto out;
  }
  if (int inject = cct->_conf.get_val<int64_t>("osd_debug_inject_copyfrom_single_error"); inject != 0) {
    derr << __func__ << " injecting single copyfrom error " << cpp_strerror(inject) << dendl;
    cct->_conf.set_val("osd_debug_inject_copyfrom_single_error", "0");
    r = -inject;
    goto out;
  }

  // 只在回调同步消费结果期间借用本地复制引用，避免形成引用环。
  cop->results.fill_in_final_tx = std::function<void(PGTransaction*)>(
    [this, &cop /* avoid ref cycle */](PGTransaction *t) {
      ObjectState& obs = cop->obc->obs;
      // 一批即可完成时直接把数据放进最终目标事务。
      if (cop->temp_cursor.is_initial()) {
	dout(20) << "fill_in_final_tx: writing "
		 << "directly to final object" << dendl;
	// write directly to final object
	cop->results.temp_oid = obs.oi.soid;
	_write_copy_chunk(cop, t);
      } else {
	// finish writing to temp object, then move into place
	dout(20) << "fill_in_final_tx: writing to temp object" << dendl;
	if (obs.oi.has_manifest() && obs.oi.manifest.is_redirect() && obs.exists) {
	  /* In redirect manifest case, the object exists in the upper tier.
	   * So, to avoid a conflict when rename() is called, remove existing
	   * object first
	   */
	  t->remove(obs.oi.soid);
	}
	// 多批复制先补齐最后一段，再将临时对象改名为目标。
	_write_copy_chunk(cop, t);
	t->rename(obs.oi.soid, cop->results.temp_oid);
      }
      // 属性随最终目标事务安装。
      t->setattrs(obs.oi.soid, cop->results.attrs);
    });

  dout(20) << __func__ << " success; committing" << dendl;

 out:
  dout(20) << __func__ << " complete r = " << cpp_strerror(r) << dendl;
  // 结果指针指向当前复制状态的成员，由完成回调在此期间使用。
  CopyCallbackResults results(r, &cop->results);
  cop->cb->complete(results);

  // 回调返回后才从在途表摘除并解除目标阻塞。
  copy_ops.erase(cobc->obs.oi.soid);
  cobc->stop_block();

  // 失败且已经写过临时对象时另发内部事务删除残留。
  if (r < 0 && cop->results.started_temp_obj) {
    dout(10) << __func__ << " deleting partial temp object "
	     << cop->results.temp_oid << dendl;
    ObjectContextRef tempobc = get_object_context(cop->results.temp_oid, true);
    OpContextUPtr ctx = simple_opc_create(tempobc);
    ctx->op_t->remove(cop->results.temp_oid);
    simple_opc_submit(std::move(ctx));
  }

  // cancel and requeue proxy ops on this object
  // 成功后取消仍在访问旧来源的代理操作并安排重试。
  if (!r) {
    cancel_and_requeue_proxy_ops(cobc->obs.oi.soid);
  }

  // 通知原先因对象阻塞而等待的请求重新检查。
  kick_object_context_blocked(cobc);
}

// 分块清单按偏移收集返回，整批成功后统一写回。
void PrimaryLogPG::process_copy_chunk_manifest(hobject_t oid, ceph_tid_t tid, int r, uint64_t offset)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;
  map<hobject_t,CopyOpRef>::iterator p = copy_ops.find(oid);
  if (p == copy_ops.end()) {
    dout(10) << __func__ << " no copy_op found" << dendl;
    return;
  }
  CopyOpRef obj_cop = p->second;
  CopyOpRef chunk_cop = obj_cop->chunk_cops[offset];

  // 用该偏移对应的远程编号过滤旧请求。
  if (tid != chunk_cop->objecter_tid) {
    dout(10) << __func__ << " tid " << tid << " != cop " << chunk_cop
	     << " tid " << chunk_cop->objecter_tid << dendl;
    return;
  }

  if (chunk_cop->omap_data.length() || chunk_cop->omap_header.length()) {
    r = -EOPNOTSUPP;
  }

  chunk_cop->objecter_tid = 0;
  chunk_cop->objecter_tid2 = 0;  // assume this ordered before us (if it happened)
  ObjectContextRef& cobc = obj_cop->obc;
  OSDOp &chunk_data = chunk_cop->chunk_ops[0];

  if (r < 0) {
    obj_cop->failed = true;
    goto out;
  }

  if (obj_cop->failed) {
    return;
  }
  // 请求到的块没有数据时不能当作完整块写入。
  if (!chunk_data.outdata.length()) {
    r = -EIO;
    obj_cop->failed = true;
    goto out;
  }

  obj_cop->num_chunk--;

  /* check all of the copyop are completed */
  // 其他块仍未返回时保留本批状态。
  if (obj_cop->num_chunk) {
    dout(20) << __func__ << " num_chunk: " << obj_cop->num_chunk << dendl;
    return;
  }

  {
    OpContextUPtr ctx = simple_opc_create(obj_cop->obc);
    // 全部读完才取目标写锁，失败则关闭内部上下文并返回重试。
    if (!ctx->lock_manager.take_write_lock(
	  obj_cop->obc->obs.oi.soid,
	  obj_cop->obc)) {
      // recovery op can take read lock.
      // so need to wait for recovery completion
      r = -EAGAIN;
      obj_cop->failed = true;
      close_op_ctx(ctx.release());
      goto out;
    }
    dout(20) << __func__ << " took lock on obc, " << obj_cop->obc->rwstate << dendl;

    PGTransaction *t = ctx->op_t.get();
    ObjectState& obs = ctx->new_obs;
    // 按各自的目标偏移写入本批数据并更新修改范围。
    for (auto p : obj_cop->chunk_cops) {
      OSDOp &sub_chunk = p.second->chunk_ops[0];
      t->write(cobc->obs.oi.soid,
	      p.second->cursor.data_offset,
	      sub_chunk.outdata.length(),
	      sub_chunk.outdata,
	      p.second->dest_obj_fadvise_flags);
      dout(20) << __func__ << " offset: " << p.second->cursor.data_offset
	      << " length: " << sub_chunk.outdata.length() << dendl;
      write_update_size_and_usage(ctx->delta_stats, obs.oi, ctx->modified_ranges,
				  p.second->cursor.data_offset, sub_chunk.outdata.length());
      obs.oi.manifest.chunk_map[p.second->cursor.data_offset].clear_flag(chunk_info_t::FLAG_MISSING);
      ctx->clean_regions.mark_data_region_dirty(p.second->cursor.data_offset, sub_chunk.outdata.length());
      sub_chunk.outdata.clear();
    }
    obs.oi.clear_data_digest();
    ctx->at_version = get_next_version();
    finish_ctx(ctx.get(), pg_log_entry_t::PROMOTE);
    simple_opc_submit(std::move(ctx));
    obj_cop->chunk_cops.clear();

    auto p = cobc->obs.oi.manifest.chunk_map.rbegin();
    /* check remaining work */
    if (p != cobc->obs.oi.manifest.chunk_map.rend()) {
      // 清单末尾仍有后续区间就从下一偏移接续。
      if (obj_cop->last_offset < p->first) {
	for (auto &en : cobc->obs.oi.manifest.chunk_map) {
	  if (obj_cop->last_offset < en.first) {
	    _copy_some_manifest(cobc, obj_cop, en.first);
	    return;
	  }
	}
      }
    }
  }

 out:
  dout(20) << __func__ << " complete r = " << cpp_strerror(r) << dendl;
  CopyCallbackResults results(r, &obj_cop->results);
  obj_cop->cb->complete(results);

  copy_ops.erase(cobc->obs.oi.soid);
  cobc->stop_block();

  // cancel and requeue proxy ops on this object
  if (!r) {
    cancel_and_requeue_proxy_ops(cobc->obs.oi.soid);
  }

  kick_object_context_blocked(cobc);
}

// 撤销同一对象仍在途的代理读写，避免与刚安装的副本冲突。
void PrimaryLogPG::cancel_and_requeue_proxy_ops(hobject_t oid) {
  vector<ceph_tid_t> tids;
  for (map<ceph_tid_t, ProxyReadOpRef>::iterator it = proxyread_ops.begin();
      it != proxyread_ops.end();) {
    if (it->second->soid == oid) {
      cancel_proxy_read((it++)->second, &tids);
    } else {
      ++it;
    }
  }
  for (map<ceph_tid_t, ProxyWriteOpRef>::iterator it = proxywrite_ops.begin();
       it != proxywrite_ops.end();) {
    if (it->second->soid == oid) {
      cancel_proxy_write((it++)->second, &tids);
    } else {
      ++it;
    }
  }
  // 扫描完本地索引再批量取消远端请求。
  osd->objecter->op_cancel(tids, -ECANCELED);
  kick_proxy_ops_blocked(oid);
}

// 依据临时游标追加已经收到但尚未写入的部分。
void PrimaryLogPG::_write_copy_chunk(CopyOpRef cop, PGTransaction *t)
{
  dout(20) << __func__ << " " << cop
	   << " " << cop->attrs.size() << " attrs"
	   << " " << cop->data.length() << " bytes"
	   << " " << cop->omap_header.length() << " omap header bytes"
	   << " " << cop->omap_data.length() << " omap data bytes"
	   << dendl;
  // 仅初始写需要先建临时对象。
  if (!cop->temp_cursor.attr_complete) {
    t->create(cop->results.temp_oid);
  }
  if (!cop->temp_cursor.data_complete) {
    ceph_assert(cop->data.length() + cop->temp_cursor.data_offset ==
	   cop->cursor.data_offset);
    // 要求对齐的池在非末批只提交完整对齐单位。
    if (pool.info.required_alignment() &&
	!cop->cursor.data_complete) {
      /**
       * Trim off the unaligned bit at the end, we'll adjust cursor.data_offset
       * to pick it up on the next pass.
       */
      ceph_assert(cop->temp_cursor.data_offset %
	     pool.info.required_alignment() == 0);
      if (cop->data.length() % pool.info.required_alignment() != 0) {
	uint64_t to_trim =
	  cop->data.length() % pool.info.required_alignment();
	bufferlist bl;
	bl.substr_of(cop->data, 0, cop->data.length() - to_trim);
	cop->data.swap(bl);
	// 回退源游标，让下一次读取重新包含被截下的尾部。
	cop->cursor.data_offset -= to_trim;
	ceph_assert(cop->data.length() + cop->temp_cursor.data_offset ==
	       cop->cursor.data_offset);
      }
    }
    if (cop->data.length()) {
      t->write(
	cop->results.temp_oid,
	cop->temp_cursor.data_offset,
	cop->data.length(),
	cop->data,
	cop->dest_obj_fadvise_flags);
    }
    cop->data.clear();
  }
  if (pool.info.supports_omap()) {
    if (!cop->temp_cursor.omap_complete) {
      // 映射头和本批键值按各自的返回内容写入。
      if (cop->omap_header.length()) {
        dout(20) << __func__ << " writing omap_header to transaction, length="
                 << cop->omap_header.length() << " temp_oid=" << cop->results.temp_oid << dendl;
        t->omap_setheader(
          cop->results.temp_oid,
          cop->omap_header);
        cop->omap_header.clear();
      }
      if (cop->omap_data.length()) {
        map<string,bufferlist> omap;
        bufferlist::const_iterator p = cop->omap_data.begin();
        decode(omap, p);
        dout(20) << __func__ << " writing omap_data to transaction, "
                 << omap.size() << " keys, temp_oid=" << cop->results.temp_oid << dendl;
        t->omap_setkeys(cop->results.temp_oid, omap);
        cop->omap_data.clear();
      }
    }
  } else {
    ceph_assert(cop->omap_header.length() == 0);
    ceph_assert(cop->omap_data.length() == 0);
  }
  // 记录已写入事务的进度，下一批据此确定追加位置。
  cop->temp_cursor = cop->cursor;
}

// 在原请求重入时把源端复制结果合并到目标的最终事务。
void PrimaryLogPG::finish_copyfrom(CopyFromCallback *cb)
{
  OpContext *ctx = cb->ctx;
  dout(20) << "finish_copyfrom on " << ctx->obs->oi.soid << dendl;

  // 目标已经裁剪掉的迁移克隆不再写回。
  if (cb->results->clone_trimmed_on_target) {
    dout(20) << __func__ << " " << ctx->obs->oi.soid
             << " was trimmed on target, skipping write" << dendl;
    ctx->pool_migration = true;
    return;
  }

  ObjectState& obs = ctx->new_obs;
  bool was_dirty = ctx->obc->obs.oi.is_dirty();
  // 已有目标先删除再替换，旧映射即使源端没有也须清除。
  if (obs.exists) {
    dout(20) << __func__ << ": exists, removing" << dendl;
    ctx->op_t->remove(obs.oi.soid);
    ctx->use_replace_op = true;
    // If the source has no omap, has_omap is false and the omap won't be
    // marked dirty below. But the existing target's omap was removed with
    // the object; mark it dirty here so log-based recovery wipes it too.
    ctx->clean_regions.mark_omap_dirty();
  } else {
    ctx->delta_stats.num_objects++;
    if (obs.oi.soid.is_snap()) {
      ctx->delta_stats.num_object_clones++;
    }
    obs.exists = true;
  }
  // 此处实际执行复制引擎暂存的最后一批写入或改名操作。
  cb->results->fill_in_final_tx(ctx->op_t.get());

  // CopyFromCallback fills this in for us
  // 使用源端用户版本，目标 PG 的内部版本由本地另行分配。
  obs.oi.user_version = ctx->user_at_version;

  if (cb->results->is_data_digest()) {
    obs.oi.set_data_digest(cb->results->data_digest);
  } else {
    obs.oi.clear_data_digest();
  }
  if (cb->results->is_omap_digest()) {
    obs.oi.set_omap_digest(cb->results->omap_digest);
  } else {
    obs.oi.clear_omap_digest();
  }

  obs.oi.truncate_seq = cb->truncate_seq;
  obs.oi.truncate_size = cb->truncate_size;
  // 迁移还要转移持久化监听记录。
  if (cb->pool_migration) {
    obs.oi.watchers = cb->results->watchers;
    if (!obs.oi.watchers.empty()) {
      dout(10) << __func__ << " migrating watchers on " << obs.oi.soid << dendl;
      // The obc predates the object, so it has no Watch objects: load them
      // once the copy is applied, so notifies wait for the watchers.
      ObjectContextRef obc = ctx->obc;
      // 成功出队后再检查是否仍是活动主分片，避免重复恢复监听。
      ctx->register_on_success([this, obc]() {
        if (is_primary() && is_active() && obc->obs.exists &&
            obc->watchers.empty()) {
          populate_obc_watchers(obc);
        }
      });
    }
  }

  // 保留源修改时间，清空请求时间以免收尾阶段覆盖。
  obs.oi.mtime = ceph::real_clock::to_timespec(cb->results->mtime);
  ctx->mtime = utime_t();

  // 把源端近期请求号和返回码交给后续目标日志收尾。
  ctx->extra_reqids = cb->results->reqids;
  ctx->extra_reqid_return_codes = cb->results->reqid_return_codes;

  // cache: clear whiteout?
  if (obs.oi.is_whiteout()) {
    dout(10) << __func__ << " clearing whiteout on " << obs.oi.soid << dendl;
    obs.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    --ctx->delta_stats.num_whiteouts;
  }

  // 需要镜像快照集时还要核对目标端并发发生的裁剪。
  if (cb->results->mirror_snapset) {
    ceph_assert(ctx->new_obs.oi.soid.snap == CEPH_NOSNAP);
    ctx->new_snapset = SnapSet();
    ctx->new_snapset.from_snap_set(cb->results->snapset, false);
    if (cb->pool_migration) {
      // During pool migration there may be snaps that are pending
      // a trim in the source pool that will make it unnecessary
      // to copy a clone. Detect these and remove then from the
      // snapset.
      const OSDMapRef& osdmap = get_osdmap();
      int64_t src_pool = info.pgid.pgid.pool();
      ceph_assert(osdmap->get_pg_pool(src_pool)->is_migration_target());
      src_pool = *osdmap->get_pg_pool(src_pool)->migration_src;
      for (auto it = ctx->new_snapset.clones.begin();
           it != ctx->new_snapset.clones.end(); ) {
        snapid_t clone = *it;
        // Only remove a clone that is not already present on the target.
        // If an earlier migration attempt already copied the clone, then
        // dropping it from the rebuilt snapset would result in a clone object
        // on disk but missing from the snapset. Leave it in the snapset for the
        // target pool's snaptrim.
        hobject_t clone_oid = ctx->new_obs.oi.soid;
        clone_oid.snap = clone;
        int r = pgbackend->objects_get_attr(clone_oid, OI_ATTR, nullptr);
        // 目标已有或仍缺失待恢复的克隆不能仅凭源端列表删除。
        if (is_missing_object(clone_oid) || r != -ENOENT) {
          dout(10) << __func__ << " clone " << clone
                   << " already present (or unverifiable) on target, keeping in snapset"
                   << dendl;
          auto live_it = ctx->obc->ssc->snapset.clone_snaps.find(clone);
          if (live_it != ctx->obc->ssc->snapset.clone_snaps.end()) {
            ctx->new_snapset.clone_snaps[clone] = live_it->second;
          }
          ++it;
          continue;
        }
        auto cs_it = ctx->new_snapset.clone_snaps.find(clone);
        if (cs_it != ctx->new_snapset.clone_snaps.end()) {
          // clone_snaps values are stored in descending order; filter out
          // any individual snap ids that have been removed
          vector<snapid_t>& snaps = cs_it->second;
          snaps.erase(
            std::remove_if(snaps.begin(), snaps.end(),
              [&](snapid_t s) {
                return osdmap->in_removed_snaps_queue(src_pool, s);
              }),
            snaps.end());
          // 快照全部删除时同步调整相邻共享区间并移除此克隆。
          if (snaps.empty()) {
            dout(10) << __func__ << " clone " << clone
                     << " has been trimmed, removing from snapset" << dendl;
            // Also fix up overlap for the next older clone
            if (it != ctx->new_snapset.clones.begin()) {
              auto prev = std::prev(it);
              ctx->new_snapset.clone_overlap[*prev].intersection_of(
                ctx->new_snapset.clone_overlap[clone]);
            }
            ctx->new_snapset.clone_overlap.erase(clone);
            ctx->new_snapset.clone_size.erase(clone);
            ctx->new_snapset.clone_snaps.erase(cs_it);
            it = ctx->new_snapset.clones.erase(it);
            continue;
          }
        }
        ++it;
      }
    }
    ctx->obc->ssc->snapset = ctx->new_snapset;
  }

  if (cb->results->has_omap) {
    dout(10) << __func__ << " setting omap flag on " << obs.oi.soid << dendl;
    obs.oi.set_flag(object_info_t::FLAG_OMAP);
    ctx->clean_regions.mark_omap_dirty();
  } else {
    dout(10) << __func__ << " clearing omap flag on " << obs.oi.soid << dendl;
    obs.oi.clear_flag(object_info_t::FLAG_OMAP);
  }

  if (cb->results->whiteout) {
    // 迁移白化头若已无克隆就无需再保留占位。
    if (cb->pool_migration && ctx->new_snapset.clones.empty()) {
      dout(10) << __func__ << " whiteout head object " << obs.oi.soid
               << " has no clones left after pool migration trim, removing" << dendl;
      cb->results->whiteout = false;
      if (obs.exists) {
        ctx->op_t->remove(obs.oi.soid);
        ctx->delta_stats.num_objects--;
        obs.exists = false;
      }
    } else {
      dout(20) << __func__ << " setting whiteout flag on " << obs.oi.soid << dendl;
      obs.oi.set_flag(object_info_t::FLAG_WHITEOUT);
      ++ctx->delta_stats.num_whiteouts;
    }
  }

  if (cb->pool_migration && obs.oi.soid.is_snap()) {
    if (!was_dirty) {
      dout(20) << __func__ << " pool migration clone: setting DIRTY flag on "
               << obs.oi.soid << dendl;
      obs.oi.set_flag(object_info_t::FLAG_DIRTY);
      ++ctx->delta_stats.num_objects_dirty;
      osd->logger->inc(l_osd_tier_dirty);
    }
  }

  interval_set<uint64_t> ch;
  if (obs.oi.size > 0)
    ch.insert(0, obs.oi.size);
  ctx->modified_ranges.union_of(ch);
  ctx->clean_regions.mark_data_region_dirty(0, std::max(obs.oi.size, cb->get_data_size()));

  // 迁移克隆按当前快照集计算独占字节，不能重复统计共享内容。
  if (cb->pool_migration && obs.oi.soid.is_snap()) {
    // Clones share bytes with newer clones or the HEAD object. Count only
    // the unique bytes (clone_size - clone_overlap) to avoid double-counting
    // shared bytes.
    //
    // Use the live snapset (obc->ssc->snapset) for get_clone_bytes() because
    // ctx->new_snapset is a point-in-time copy that may be stale in the pool
    // migration case if the HEAD was re-copied after this OpContext was
    // created.
    //
    // Use ctx->obs->exists (the pre-operation state) rather than
    // obs.exists to decide whether to subtract old bytes. obs.exists is set
    // to true at the top of this function, so it cannot be used as a guard.
    // ctx->obs->exists is true only when the clone already existed in the target PG.
    const SnapSet &ss = ctx->obc->ssc->snapset;
    if (ctx->obs->exists) {
      ctx->delta_stats.num_bytes -= ss.get_clone_bytes(obs.oi.soid.snap);
    }
    obs.oi.size = cb->get_data_size();
    ctx->delta_stats.num_bytes += ss.get_clone_bytes(obs.oi.soid.snap);
  } else if (cb->get_data_size() != obs.oi.size) {
    ctx->delta_stats.num_bytes -= obs.oi.size;
    obs.oi.size = cb->get_data_size();
    ctx->delta_stats.num_bytes += obs.oi.size;
  }

  // 迁移复制单独标记，普通复制才累计客户端写次数和写入量。
  if (cb->pool_migration) {
    // Let make_writeable() know this is a pool migration copy.
    ctx->pool_migration = true;
  } else {
    ctx->delta_stats.num_wr++;
    ctx->delta_stats.num_wr_kb += shift_round_up(obs.oi.size, 10);
  }

  osd->logger->inc(l_osd_copyfrom);
}

// 缓存提升完成后按源对象是否存在决定安装对象、白化或回错。
void PrimaryLogPG::finish_promote(int r, CopyResults *results,
				  ObjectContextRef obc)
{
  const hobject_t& soid = obc->obs.oi.soid;
  dout(10) << __func__ << " " << soid << " r=" << r
	   << " uv" << results->user_version << dendl;

  // 取消已由复制撤销路径接管，不再构造提升事务。
  if (r == -ECANCELED) {
    return;
  }

  if (r != -ENOENT && soid.is_snap()) {
    if (results->snaps.empty()) {
      // we must have read "snap" content from the head object in the
      // base pool.  use snap_seq to construct what snaps should be
      // for this clone (what is was before we evicted the clean clone
      // from this pool, and what it will be when we flush and the
      // clone eventually happens in the base pool).  we want to use
      // snaps in (results->snap_seq,soid.snap]
      SnapSet& snapset = obc->ssc->snapset;
      for (auto p = snapset.clone_snaps.rbegin();
	   p != snapset.clone_snaps.rend();
	   ++p) {
	for (auto snap : p->second) {
	  if (snap > soid.snap) {
	    continue;
	  }
	  if (snap <= results->snap_seq) {
	    break;
	  }
	  results->snaps.push_back(snap);
	}
      }
    }

    dout(20) << __func__ << " snaps " << results->snaps << dendl;
    // 过滤已经删除的快照，避免安装失去所有引用的克隆。
    filter_snapc(results->snaps);

    dout(20) << __func__ << " filtered snaps " << results->snaps << dendl;
    if (results->snaps.empty()) {
      dout(20) << __func__
	       << " snaps are empty, clone is invalid,"
	       << " setting r to ENOENT" << dendl;
      r = -ENOENT;
    }
  }

  // 失败且使用了临时对象时先安排删除。
  if (r < 0 && results->started_temp_obj) {
    dout(10) << __func__ << " abort; will clean up partial work" << dendl;
    ObjectContextRef tempobc = get_object_context(results->temp_oid, false);
    ceph_assert(tempobc);
    OpContextUPtr ctx = simple_opc_create(tempobc);
    ctx->op_t->remove(results->temp_oid);
    simple_opc_submit(std::move(ctx));
    results->started_temp_obj = false;
  }

  // 找不到源克隆时还要修正本地头对象中的快照关系。
  if (r == -ENOENT && soid.is_snap()) {
    dout(10) << __func__
	     << ": enoent while trying to promote clone, " << soid
	     << " must have been trimmed, removing from snapset"
	     << dendl;
    hobject_t head(soid.get_head());
    ObjectContextRef obc = get_object_context(head, false);
    ceph_assert(obc);

    OpContextUPtr tctx = simple_opc_create(obc);
    tctx->at_version = get_next_version();
    vector<snapid_t> new_clones;
    map<snapid_t, vector<snapid_t>> new_clone_snaps;
    for (vector<snapid_t>::iterator i = tctx->new_snapset.clones.begin();
	 i != tctx->new_snapset.clones.end();
	 ++i) {
      if (*i != soid.snap) {
	new_clones.push_back(*i);
	auto p = tctx->new_snapset.clone_snaps.find(*i);
	if (p != tctx->new_snapset.clone_snaps.end()) {
	  new_clone_snaps[*i] = p->second;
	}
      }
    }
    tctx->new_snapset.clones.swap(new_clones);
    tctx->new_snapset.clone_overlap.erase(soid.snap);
    tctx->new_snapset.clone_size.erase(soid.snap);
    tctx->new_snapset.clone_snaps.swap(new_clone_snaps);

    // take RWWRITE lock for duration of our local write.  ignore starvation.
    if (!tctx->lock_manager.take_write_lock(
	  head,
	  obc)) {
      ceph_abort_msg("problem!");
    }
    dout(20) << __func__ << " took lock on obc, " << obc->rwstate << dendl;

    finish_ctx(tctx.get(), pg_log_entry_t::PROMOTE);

    simple_opc_submit(std::move(tctx));
    return;
  }

  bool whiteout = false;
  if (r == -ENOENT) {
    ceph_assert(soid.snap == CEPH_NOSNAP); // snap case is above
    dout(10) << __func__ << " whiteout " << soid << dendl;
    whiteout = true;
  }

  // 无法转成白化的失败要逐个回复受阻请求。
  if (r < 0 && !whiteout) {
    derr << __func__ << " unexpected promote error " << cpp_strerror(r) << dendl;
    // pass error to everyone blocked on this object
    // FIXME: this is pretty sloppy, but at this point we got
    // something unexpected and don't have many other options.
    map<hobject_t,list<OpRequestRef>>::iterator blocked_iter =
      waiting_for_blocked_object.find(soid);
    if (blocked_iter != waiting_for_blocked_object.end()) {
      while (!blocked_iter->second.empty()) {
	osd->reply_op_error(blocked_iter->second.front(), r);
	blocked_iter->second.pop_front();
      }
      waiting_for_blocked_object.erase(blocked_iter);
    }
    return;
  }

  osd->promote_finish(results->object_size);

  OpContextUPtr tctx =  simple_opc_create(obc);
  tctx->at_version = get_next_version();

  if (!obc->obs.oi.has_manifest()) {
    ++tctx->delta_stats.num_objects;
  }
  if (soid.snap < CEPH_NOSNAP)
    ++tctx->delta_stats.num_object_clones;
  tctx->new_obs.exists = true;

  // 将源端请求历史一并写入提升日志，以便接续处理重试。
  tctx->extra_reqids = results->reqids;
  tctx->extra_reqid_return_codes = results->reqid_return_codes;

  if (obc->obs.oi.has_manifest() && obc->obs.oi.manifest.is_redirect()) {
    tctx->new_obs.oi.manifest.type = object_manifest_t::TYPE_NONE;
    tctx->new_obs.oi.clear_flag(object_info_t::FLAG_REDIRECT_HAS_REFERENCE);
    tctx->new_obs.oi.clear_flag(object_info_t::FLAG_MANIFEST);
    tctx->new_obs.oi.manifest.redirect_target = hobject_t();
    tctx->delta_stats.num_objects_manifest--;
    if (obc->obs.oi.test_flag(object_info_t::FLAG_REDIRECT_HAS_REFERENCE)) {
      dec_all_refcount_manifest(obc->obs.oi, tctx.get());
    }
  }

  // 白化只创建占位，正常提升则安装最后一批数据。
  if (whiteout) {
    // create a whiteout
    tctx->op_t->create(soid);
    tctx->new_obs.oi.set_flag(object_info_t::FLAG_WHITEOUT);
    ++tctx->delta_stats.num_whiteouts;
    dout(20) << __func__ << " creating whiteout on " << soid << dendl;
    osd->logger->inc(l_osd_tier_whiteout);
  } else {
    if (results->has_omap) {
      dout(10) << __func__ << " setting omap flag on " << soid << dendl;
      tctx->new_obs.oi.set_flag(object_info_t::FLAG_OMAP);
      ++tctx->delta_stats.num_objects_omap;
    }

    results->fill_in_final_tx(tctx->op_t.get());
    tctx->new_obs.oi.size = results->object_size;
    tctx->new_obs.oi.user_version = results->user_version;
    tctx->new_obs.oi.mtime = ceph::real_clock::to_timespec(results->mtime);
    tctx->mtime = utime_t();
    if (results->is_data_digest()) {
      tctx->new_obs.oi.set_data_digest(results->data_digest);
    } else {
      tctx->new_obs.oi.clear_data_digest();
    }
    if (results->object_size)
      tctx->clean_regions.mark_data_region_dirty(0, results->object_size);
    if (results->is_omap_digest()) {
      tctx->new_obs.oi.set_omap_digest(results->omap_digest);
    } else {
      tctx->new_obs.oi.clear_omap_digest();
    }
    if (results->has_omap)
        tctx->clean_regions.mark_omap_dirty();
    tctx->new_obs.oi.truncate_seq = results->truncate_seq;
    tctx->new_obs.oi.truncate_size = results->truncate_size;

    if (soid.snap != CEPH_NOSNAP) {
      ceph_assert(obc->ssc->snapset.clone_snaps.count(soid.snap));
      ceph_assert(obc->ssc->snapset.clone_size.count(soid.snap));
      ceph_assert(obc->ssc->snapset.clone_size[soid.snap] ==
	     results->object_size);
      ceph_assert(obc->ssc->snapset.clone_overlap.count(soid.snap));

      tctx->delta_stats.num_bytes += obc->ssc->snapset.get_clone_bytes(soid.snap);
    } else {
      tctx->delta_stats.num_bytes += results->object_size;
    }
  }

  if (results->mirror_snapset) {
    ceph_assert(tctx->new_obs.oi.soid.snap == CEPH_NOSNAP);
    tctx->new_snapset.from_snap_set(
      results->snapset,
      get_osdmap()->require_osd_release < ceph_release_t::luminous);
  }
  dout(20) << __func__ << " new_snapset " << tctx->new_snapset << dendl;

  // take RWWRITE lock for duration of our local write.  ignore starvation.
  // 提交提升事务前取得目标写锁，防止并发访问半成品。
  if (!tctx->lock_manager.take_write_lock(
	obc->obs.oi.soid,
	obc)) {
    ceph_abort_msg("problem!");
  }
  dout(20) << __func__ << " took lock on obc, " << obc->rwstate << dendl;

  finish_ctx(tctx.get(), pg_log_entry_t::PROMOTE);

  simple_opc_submit(std::move(tctx));

  osd->logger->inc(l_osd_tier_promote);

  if (agent_state &&
      agent_state->is_idle())
    agent_choose_mode();
}

// 分块提升的数据已在各批写入，这里处理最终状态与等待者。
void PrimaryLogPG::finish_promote_manifest(int r, CopyResults *results,
					    ObjectContextRef obc)
{
  const hobject_t& soid = obc->obs.oi.soid;
  dout(10) << __func__ << " " << soid << " r=" << r
	   << " uv" << results->user_version << dendl;

  // 取消或重试时不把这次结果当作永久失败。
  if (r == -ECANCELED || r == -EAGAIN) {
    return;
  }

  if (r < 0) {
    derr << __func__ << " unexpected promote error " << cpp_strerror(r) << dendl;
    // pass error to everyone blocked on this object
    // FIXME: this is pretty sloppy, but at this point we got
    // something unexpected and don't have many other options.
    map<hobject_t,list<OpRequestRef>>::iterator blocked_iter =
      waiting_for_blocked_object.find(soid);
    if (blocked_iter != waiting_for_blocked_object.end()) {
      while (!blocked_iter->second.empty()) {
	osd->reply_op_error(blocked_iter->second.front(), r);
	blocked_iter->second.pop_front();
      }
      waiting_for_blocked_object.erase(blocked_iter);
    }
    return;
  }

  osd->promote_finish(results->object_size);
  osd->logger->inc(l_osd_tier_promote);

  if (agent_state &&
      agent_state->is_idle())
    agent_choose_mode();
}

// 先撤销本地复制登记，再把待取消的远程编号交还调用者。
void PrimaryLogPG::cancel_copy(CopyOpRef cop, bool requeue,
			       vector<ceph_tid_t> *tids, int r)
{
  dout(10) << __func__ << " " << cop->obc->obs.oi.soid
	   << " from " << cop->src << " " << cop->oloc
	   << " v" << cop->results.user_version << dendl;

  // cancel objecter op, if we can
  // 同时收集数据读取和附加快照查询的编号。
  if (cop->objecter_tid) {
    tids->push_back(cop->objecter_tid);
    cop->objecter_tid = 0;
    if (cop->objecter_tid2) {
      tids->push_back(cop->objecter_tid2);
      cop->objecter_tid2 = 0;
    }
  }

  // 移除在途项并解除阻塞，旧回调再到达时无法匹配。
  copy_ops.erase(cop->obc->obs.oi.soid);
  cop->obc->stop_block();

  kick_object_context_blocked(cop->obc);
  // COPY_FROM 仅在 ECANCELED 时按此标志重排，迁移传入的 EBUSY 会直接回给请求方。
  cop->results.should_requeue = requeue;
  CopyCallbackResults result(r, &cop->results);
  cop->cb->complete(result);

  // There may still be an objecter callback referencing this copy op.
  // That callback will not need the obc since it's been canceled, and
  // we need the obc reference to go away prior to flush.
  // 主动断开复制状态持有的对象引用。
  cop->obc = ObjectContextRef();
}

// 逐项取消全部在途复制，迭代器先前移以允许删除当前项。
void PrimaryLogPG::cancel_copy_ops(bool requeue, vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << dendl;
  map<hobject_t,CopyOpRef>::iterator p = copy_ops.begin();
  while (p != copy_ops.end()) {
    // requeue this op? can I queue up all of them?
    cancel_copy((p++)->second, requeue, tids);
  }
}

// 迁移发出的复制请求另有编号表，批量撤销时一并收集。
void PrimaryLogPG::cancel_pool_migration_copy_ops(vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << " " << pool_migration_copy_tids.size()
	   << " in-flight migration copy op(s)" << dendl;
  for (auto& p : pool_migration_copy_tids) {
    tids->push_back(p.second);
  }
  pool_migration_copy_tids.clear();
  pool_migrations_in_flight.clear();
  pool_migration_head_copy_in_flight.clear();
  pool_migration_clones_in_flight.clear();
}

// 对象类聚合读结束后核对原 PG 和仍在途的聚合记录。
struct C_gather : public Context {
  PrimaryLogPGRef pg;
  hobject_t oid;
  // 聚合读跨越对等协商重置后不得继续原调用。
  epoch_t last_peering_reset;
  // 汇总状态写回对象类请求对应的子操作。
  OSDOp *osd_op;
  C_gather(PrimaryLogPG *pg_, hobject_t oid_, epoch_t lpr_, OSDOp *osd_op_) :
    pg(pg_), oid(oid_), last_peering_reset(lpr_), osd_op(osd_op_) {}
  void finish(int r) override {
    if (r == -ECANCELED)
      return;
    // 取得 PG 锁后检查取消和重置，避免使用已释放的上下文。
    std::scoped_lock locker{*pg};
    auto p = pg->cls_gather_ops.find(oid);
    if (p == pg->cls_gather_ops.end()) {
      // op was cancelled
      return;
    }
    if (last_peering_reset != pg->get_last_peering_reset()) {
      return;
    }
    // 先保存子操作结果并摘掉旧登记，再重入事务准备。
    osd_op->rval = r;
    PrimaryLogPG::OpContext *ctx = p->second.ctx;
    pg->cls_gather_ops.erase(p);
    pg->execute_ctx(ctx);
  }
};

// 把对象类所需的多个远端读取合并为一次续跑。
int PrimaryLogPG::start_cls_gather(OpContext *ctx, std::map<std::string, bufferlist> *src_obj_buffs, const std::string& pool,
				   const char *cls, const char *method, bufferlist& inbl)
{
  OpRequestRef op = ctx->op;
  MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());

  auto pool_id = osd->objecter->with_osdmap(std::mem_fn(&OSDMap::lookup_pg_pool_name), pool);
  object_locator_t oloc(pool_id);

  ObjectState& obs = ctx->new_obs;
  object_info_t& oi = obs.oi;
  const hobject_t& soid = oi.soid;

  ObjectContextRef obc = get_object_context(soid, false);
  C_GatherBuilder gather(cct);

  auto [iter, inserted] = cls_gather_ops.emplace(soid, CLSGatherOp(ctx, obc, op));
  ceph_assert(inserted);
  auto &cgop = iter->second;
  // 每个源对象独立持有输出缓冲区和可供取消的事务号。
  for (std::map<std::string, bufferlist>::iterator it = src_obj_buffs->begin(); it != src_obj_buffs->end(); it++) {
    std::string oid = it->first;
    ObjectOperation obj_op;
    obj_op.call(cls, method, inbl);
    uint32_t flags = 0;
    ceph_tid_t tid = osd->objecter->read(
					 object_t(oid), oloc, obj_op,
					 m->get_snapid(), &it->second,
					 flags, gather.new_sub());
    cgop.objecter_tids.push_back(tid);
    dout(10) << __func__ << " src=" << oid << ", tgt=" << soid << dendl;
  }

  C_gather *fin = new C_gather(this, soid, get_last_peering_reset(), &(*ctx->ops)[ctx->current_osd_subop_num]);
  gather.set_finisher(new C_OnFinisher(fin,
				       osd->get_objecter_finisher(get_pg_shard())));
  gather.activate();

  // 由聚合完成通知继续执行，当前路径保留上下文。
  return -EINPROGRESS;
}

// ========================================================================
// flush
//
// Flush a dirty object in the cache tier by writing it back to the
// base tier.  The sequence looks like:
//
//  * send a copy-from operation to the base tier to copy the current
//    version of the object
//  * base tier will pull the object via (perhaps multiple) copy-get(s)
//  * on completion, we check if the object has been modified.  if so,
//    just reply with -EAGAIN.
//  * try to take a write lock so we can clear the dirty flag.  if this
//    fails, wait and retry
//  * start a repop that clears the bit.
//
// If we have to wait, we will retry by coming back through the
// start_flush method.  We check if a flush is already in progress
// and, if so, try to finish it by rechecking the version and trying
// to clear the dirty bit.
//
// In order for the cache-flush (a write op) to not block the copy-get
// from reading the object, the client *must* set the SKIPRWLOCKS
// flag.
//
// NOTE: normally writes are strictly ordered for the client, but
// flushes are special in that they can be reordered with respect to
// other writes.  In particular, we can't have a flush request block
// an update to the cache pool object!

// 刷回完成回调只向同一对等协商阶段交付远端结果。
struct C_Flush : public Context {
  PrimaryLogPGRef pg;
  hobject_t oid;
  // 保存发起刷回时的重置纪元，排除旧区间回调。
  epoch_t last_peering_reset;
  // 与刷回记录中保存的远程请求编号配对。
  ceph_tid_t tid;
  utime_t start;
  C_Flush(PrimaryLogPG *p, hobject_t o, epoch_t lpr)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), start(ceph_clock_now())
  {}
  void finish(int r) override {
    if (r == -ECANCELED)
      return;
    // 持有 PG 锁后才可核对刷回表并尝试清除脏标记。
    std::scoped_lock locker{*pg};
    if (last_peering_reset == pg->get_last_peering_reset()) {
      pg->finish_flush(oid, tid, r);
      pg->osd->logger->tinc(l_osd_tier_flush_lat, ceph_clock_now() - start);
    }
  }
};

// 按内容切块并获取共享块引用，这条路径与客户端请求号查重无关。
int PrimaryLogPG::start_dedup(OpRequestRef op, ObjectContextRef obc)
{
  const object_info_t& oi = obc->obs.oi;
  const hobject_t& soid = oi.soid;

  ceph_assert(obc->is_blocked());
  // 空对象无需切块，非空对象必须配置指纹类型和去重池。
  if (oi.size == 0) {
    // evicted 
    return 0;
  }
  if (pool.info.get_fingerprint_type() == pg_pool_t::TYPE_FINGERPRINT_NONE) {
    dout(0) << " fingerprint algorithm is not set " << dendl;
    return -EINVAL;
  }
  if (pool.info.get_dedup_tier() <= 0) {
    dout(10) << " dedup tier is not set " << dendl;
    return -EINVAL;
  }

  /*
   * The operations to make dedup chunks are tracked by a ManifestOp.
   * This op will be finished if all the operations are completed.
   */
  ManifestOpRef mop(std::make_shared<ManifestOp>(obc, nullptr));

  // cdc
  std::map<uint64_t, bufferlist> chunks; 
  // 从对象数据生成候选映射，读取或切分失败直接返回。
  int r = do_cdc(oi, mop->new_manifest.chunk_map, chunks);
  if (r < 0) {
    return r;
  }
  if (!chunks.size()) {
    return 0;
  }

  // chunks issued here are different with chunk_map newly generated
  // because the same chunks in previous snap will not be issued
  // So, we need two data structures; the first is the issued chunk list to track
  // issued operations, and the second is the new chunk_map to update chunk_map after 
  // all operations are finished
  object_ref_delta_t refs;
  ObjectContextRef obc_l, obc_g;
  get_adjacent_clones(obc, obc_l, obc_g);
  // skip if the same content exits in prev snap at same offset
  // 结合前后克隆计算需要新增引用的内容块。
  mop->new_manifest.calc_refs_to_inc_on_set(
    obc_l ? &(obc_l->obs.oi.manifest) : nullptr,
    obc_g ? &(obc_g->obs.oi.manifest) : nullptr,
    refs);

  for (const auto& p : chunks) {
    hobject_t target = mop->new_manifest.chunk_map[p.first].oid;
    if (refs.find(target) == refs.end()) {
      continue;
    }
    C_SetDedupChunks *fin = new C_SetDedupChunks(this, soid, get_last_peering_reset(), p.first);
    // 向内容块所在池发起创建或获取引用，按偏移跟踪完成。
    ceph_tid_t tid = refcount_manifest(soid, target, refcount_t::CREATE_OR_GET_REF, 
			    fin, std::move(chunks[p.first]));
    mop->chunks[target] = make_pair(p.first, p.second.length());
    mop->num_chunks++;
    mop->tids[p.first] = tid;
    fin->tid = tid;
    dout(10) << __func__ << " oid: " << soid << " tid: " << tid
	    << " target: " << target << " offset: " << p.first
	    << " length: " << p.second.length() << dendl;
  }

  // 有实际远端工作才登记清单并返回异步进行中。
  if (mop->tids.size()) {
    manifest_ops[soid] = mop;
    manifest_ops[soid]->op = op;
  } else {
    // size == 0
    return 0;
  }

  return -EINPROGRESS;
}

// 读取完整对象后按内容确定各块边界。
int PrimaryLogPG::do_cdc(const object_info_t& oi, 
			 std::map<uint64_t, chunk_info_t>& chunk_map,
			 std::map<uint64_t, bufferlist>& chunks)
{
  string chunk_algo = pool.info.get_dedup_chunk_algorithm_name();
  int64_t chunk_size = pool.info.get_dedup_cdc_chunk_size();
  uint64_t total_length = 0;

  std::unique_ptr<CDC> cdc = CDC::create(chunk_algo, cbits(chunk_size)-1);
  if (!cdc) {
    dout(0) << __func__ << " unrecognized chunk-algorithm " << dendl;
    return -EINVAL;
  }

  bufferlist bl;
  /**
   * We disable EC pool as a base tier of distributed dedup.
   * The reason why we disallow erasure code pool here is that the EC pool does not support objects_read_sync(). 
   * Therefore, we should change the current implementation totally to make EC pool compatible. 
   * As s result, we leave this as a future work.
   */
  int r = pgbackend->objects_read_sync(
      oi.soid, 0, oi.size, 0, &bl, oi.size, std::nullopt);
  if (r < 0) {
    dout(0) << __func__ << " read fail " << oi.soid
            << " len: " << oi.size << " r: " << r << dendl;
    return r;
  }
  // 数据不足整对象时不能生成可替换旧清单的映射。
  if (bl.length() != oi.size) {
    dout(0) << __func__ << " bl.length: " << bl.length() << " != oi.size: "
	    << oi.size << " during chunking " << dendl;
    return -EIO;
  }

  dout(10) << __func__ << " oid: " << oi.soid << " len: " << bl.length() 
	   << " oi.size: " << oi.size   
	   << " chunk_size: " << chunk_size << dendl;

  vector<pair<uint64_t, uint64_t>> cdc_chunks;
  cdc->calc_chunks(bl, &cdc_chunks);

  // get fingerprint 
  // 按分块起点和长度截取数据，再求出对应的目标对象。
  for (auto p : cdc_chunks) {
    bufferlist chunk;
    chunk.substr_of(bl, p.first, p.second);
    auto [ret, target] = get_fpoid_from_chunk(oi.soid, chunk);
    if (ret < 0) {
      return ret;
    }
    chunks[p.first] = std::move(chunk);
    chunk_map[p.first] = chunk_info_t(0, p.second, target);
    total_length += p.second;
  }
  return total_length;
}

// 用池指定的内容指纹生成块对象名并解析其存放位置。
std::pair<int, hobject_t> PrimaryLogPG::get_fpoid_from_chunk(
  const hobject_t soid, bufferlist& chunk)
{
  pg_pool_t::fingerprint_t fp_algo = pool.info.get_fingerprint_type();
  if (fp_algo == pg_pool_t::TYPE_FINGERPRINT_NONE) {
    return make_pair(-EINVAL, hobject_t());
  }
  object_t fp_oid = [&fp_algo, &chunk]() -> string {
    switch (fp_algo) {
      case pg_pool_t::TYPE_FINGERPRINT_SHA1:
	return ceph::crypto::digest<ceph::crypto::SHA1>(chunk).to_str();
      case pg_pool_t::TYPE_FINGERPRINT_SHA256:
	return ceph::crypto::digest<ceph::crypto::SHA256>(chunk).to_str();
      case pg_pool_t::TYPE_FINGERPRINT_SHA512:
	return ceph::crypto::digest<ceph::crypto::SHA512>(chunk).to_str();
      default:
	ceph_assert(0 == "unrecognized fingerprint type");
	return {};
    }
  }();    

  pg_t raw_pg;
  object_locator_t oloc(soid);
  oloc.pool = pool.info.get_dedup_tier();
  // check if dedup_tier isn't set
  ceph_assert(oloc.pool > 0);
  // 目标定位失败时返回原错误，不能登记无效块标识。
  int ret = get_osdmap()->object_locator_to_pg(fp_oid, oloc, raw_pg);
  if (ret < 0) {
    return make_pair(ret, hobject_t());
  }
  hobject_t target(fp_oid, oloc.key, snapid_t(),
		    raw_pg.ps(), raw_pg.pool(),
		    oloc.nspace);
  return make_pair(0, target);
}

// 汇总内容块返回结果后更新源对象的清单和脏状态。
int PrimaryLogPG::finish_set_dedup(hobject_t oid, int r, ceph_tid_t tid, uint64_t offset)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;
  map<hobject_t,ManifestOpRef>::iterator p = manifest_ops.find(oid);
  if (p == manifest_ops.end()) {
    dout(10) << __func__ << " no manifest_op found" << dendl;
    return -EINVAL;
  }
  ManifestOpRef mop = p->second;
  // 按偏移保存结果，负值还写入零号位置供收尾检查。
  mop->results[offset] = r;
  if (r < 0) {
    // if any failure occurs, put a mark on the results to recognize the failure
    mop->results[0] = r;
  }
  // 返回项数尚未达到预期时继续等待。
  if (mop->num_chunks != mop->results.size()) {
    // there are on-going works
    return -EINPROGRESS;
  }
  ObjectContextRef obc = mop->obc;
  ceph_assert(obc);
  ceph_assert(obc->is_blocked());
  // 收齐后解除源对象阻塞，再判断能否安装清单。
  obc->stop_block();
  kick_object_context_blocked(obc);
  if (mop->results[0] < 0) {
    // check if the previous op returns fail
    ceph_assert(mop->num_chunks == mop->results.size());
    manifest_ops.erase(oid);
    osd->reply_op_error(mop->op, mop->results[0]);
    return -EIO;
  }

  if (mop->chunks.size()) {
    OpContextUPtr ctx = simple_opc_create(obc);
    ceph_assert(ctx);
    // 更新清单前还要取得对象锁，冲突时交回等待路径。
    if (ctx->lock_manager.get_lock_type(
	  RWState::RWWRITE,
	  oid,
	  obc,
	  mop->op)) {
      dout(20) << __func__ << " took write lock" << dendl;
    } else if (mop->op) {
      dout(10) << __func__ << " waiting on write lock " << mop->op << dendl;
      close_op_ctx(ctx.release());
      return -EAGAIN;    
    }

    ctx->at_version = get_next_version();
    ctx->new_obs = obc->obs;
    ctx->new_obs.oi.clear_flag(object_info_t::FLAG_DIRTY);
    --ctx->delta_stats.num_objects_dirty;
    if (!ctx->obs->oi.has_manifest()) {
      ctx->delta_stats.num_objects_manifest++;
      ctx->new_obs.oi.set_flag(object_info_t::FLAG_MANIFEST);
      ctx->new_obs.oi.manifest.type = object_manifest_t::TYPE_CHUNKED;
    }

    /* 
    * Let's assume that there is a manifest snapshotted object, and we issue tier_flush() to head.
    * head: [0, 2) aaa <-- tier_flush()
    * 20:   [0, 2) ddd, [6, 2) bbb, [8, 2) ccc
    * 
    * In this case, if the new chunk_map is as follows,
    * new_chunk_map : [0, 2) ddd, [6, 2) bbb, [8, 2) ccc
    * we should drop aaa from head by using calc_refs_to_drop_on_removal().
    * So, the precedure is 
    * 	1. calc_refs_to_drop_on_removal()
    * 	2. register old references to drop after tier_flush() is committed
    * 	3. update new chunk_map
    */

    ObjectCleanRegions c_regions = ctx->clean_regions;
    ObjectContextRef cobc = get_prev_clone_obc(obc);
    c_regions.mark_fully_dirty(); 
    // CDC was done on entire range of manifest object,
    // so the first thing we should do here is to drop the reference to old chunks
    ObjectContextRef obc_l, obc_g;
    get_adjacent_clones(obc, obc_l, obc_g);
    // clear all old references
    object_ref_delta_t refs;
    ctx->obs->oi.manifest.calc_refs_to_drop_on_removal(
      obc_l ? &(obc_l->obs.oi.manifest) : nullptr,
      obc_g ? &(obc_g->obs.oi.manifest) : nullptr,
      refs);
    if (!refs.is_empty()) {
      // 删除旧清单引用的动作要等新清单提交。
      ctx->register_on_commit(
        [oid, this, refs](){
          dec_refcount(oid, refs);
        });
    }

    // set new references
    ctx->new_obs.oi.manifest.chunk_map = mop->new_manifest.chunk_map;

    // 以清理日志记录新清单并通过内部复制路径提交。
    finish_ctx(ctx.get(), pg_log_entry_t::CLEAN);
    simple_opc_submit(std::move(ctx));
  }
  // 有原请求时此处直接回复，未把回复登记到内部事务的提交回调。
  if (mop->op)
    osd->reply_op_error(mop->op, r);

  manifest_ops.erase(oid);
  return 0;
}

// 聚合显式设置清单的引用操作，等待全部偏移都有返回。
int PrimaryLogPG::finish_set_manifest_refcount(hobject_t oid, int r, ceph_tid_t tid, uint64_t offset)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;
  map<hobject_t,ManifestOpRef>::iterator p = manifest_ops.find(oid);
  if (p == manifest_ops.end()) {
    dout(10) << __func__ << " no manifest_op found" << dendl;
    return -EINVAL;
  }
  ManifestOpRef mop = p->second;
  mop->results[offset] = r;
  if (r < 0) {
    // if any failure occurs, put a mark on the results to recognize the failure
    mop->results[0] = r;
  }
  if (mop->num_chunks != mop->results.size()) {
    // there are on-going works
    return -EINPROGRESS;
  }

  // 此处传给续跑回调的是本次返回码，不能假定已归并所有错误。
  if (mop->cb) {
    mop->cb->complete(r);
  }

  manifest_ops.erase(p);
  mop.reset();

  return 0; 
}

// 把当前用户版本刷回底层，区分阻塞刷回、机会式刷回和内容去重。
int PrimaryLogPG::start_flush(
  OpRequestRef op, ObjectContextRef obc,
  bool blocking, hobject_t *pmissing,
  std::optional<std::function<void()>> &&on_flush,
  bool force_dedup)
{
  const object_info_t& oi = obc->obs.oi;
  const hobject_t& soid = oi.soid;
  dout(10) << __func__ << " " << soid
	   << " v" << oi.version
	   << " uv" << oi.user_version
	   << " " << (blocking ? "blocking" : "non-blocking/best-effort")
	   << dendl;

  const SnapSet& snapset = obc->ssc->snapset;

  // 分块清单或显式去重要求阻塞模式。
  if ((obc->obs.oi.has_manifest() && obc->obs.oi.manifest.is_chunked())
      || force_dedup) {
    // current dedup tier only supports blocking operation
    if (!blocking) {
      return -EOPNOTSUPP;
    }
  }

  // verify there are no (older) check for dirty clones
  {
    dout(20) << " snapset " << snapset << dendl;
    vector<snapid_t>::const_reverse_iterator p = snapset.clones.rbegin();
    // 找到更旧的相邻克隆，先检查它是否已完成刷回。
    while (p != snapset.clones.rend() && *p >= soid.snap)
      ++p;
    if (p != snapset.clones.rend()) {
      hobject_t next = soid;
      next.snap = *p;
      ceph_assert(next.snap < soid.snap);
      // 缺失时向调用者交出实际克隆标识以便排队。
      if (recovery_state.get_pg_log().get_missing().is_missing(next)) {
	dout(10) << __func__ << " missing clone is " << next << dendl;
	if (pmissing)
	  *pmissing = next;
	return -ENOENT;
      }
      ObjectContextRef older_obc = get_object_context(next, false);
      if (older_obc) {
	dout(20) << __func__ << " next oldest clone is " << older_obc->obs.oi
		 << dendl;
	// 旧克隆仍脏时返回忙，防止先刷入较新的快照状态。
	if (older_obc->obs.oi.is_dirty()) {
	  dout(10) << __func__ << " next oldest clone is dirty: "
		   << older_obc->obs.oi << dendl;
	  return -EBUSY;
	}
      } else {
	dout(20) << __func__ << " next oldest clone " << next
		 << " is not present; implicitly clean" << dendl;
      }
    } else {
      dout(20) << __func__ << " no older clones" << dendl;
    }
  }

  // 阻塞刷回在远程操作期间阻止本地普通请求。
  if (blocking) {
    dout(20) << fmt::format("{}: blocking {}", __func__, soid) << dendl;
    obc->start_block();
  }

  map<hobject_t,FlushOpRef>::iterator p = flush_ops.find(soid);
  if (p != flush_ops.end()) {
    FlushOpRef fop = p->second;
    // 同一请求重试时可直接重试清脏取锁，无需重新复制。
    if (fop->op == op) {
      // we couldn't take the write lock on a cache-try-flush before;
      // now we are trying again for the lock.
      return try_flush_mark_clean(fop);
    }
    // 只有用户版本相同且已有阻塞强度足够时才能合并刷回。
    if (fop->flushed_version == obc->obs.oi.user_version &&
	(fop->blocking || !blocking)) {
      // nonblocking can join anything
      // blocking can only join a blocking flush
      dout(20) << __func__ << " piggybacking on existing flush " << dendl;
      // 合并请求留在刷回记录中，原上下文按重试路径关闭。
      if (op)
	fop->dup_ops.push_back(op);
      return -EAGAIN;   // clean up this ctx; op will retry later
    }

    // cancel current flush since it will fail anyway, or because we
    // are blocking and the existing flush is nonblocking.
    dout(20) << __func__ << " canceling previous flush; it will fail" << dendl;
    // 不兼容的旧刷回及其跟随者先收到忙，再撤销远端工作。
    if (fop->op)
      osd->reply_op_error(fop->op, -EBUSY);
    while (!fop->dup_ops.empty()) {
      osd->reply_op_error(fop->dup_ops.front(), -EBUSY);
      fop->dup_ops.pop_front();
    }
    vector<ceph_tid_t> tids;
    cancel_flush(fop, false, &tids);
    osd->objecter->op_cancel(tids, -ECANCELED);
  }

  if ((obc->obs.oi.has_manifest() && obc->obs.oi.manifest.is_chunked())
      || force_dedup) {
    // 分块路径转到内容去重，同步返回时配对解除阻塞。
    int r = start_dedup(op, obc);
    if (r != -EINPROGRESS) {
      if (blocking)
	obc->stop_block();
    }
    return r;
  }

  /**
   * In general, we need to send a delete and a copyfrom.
   * Consider snapc 10:[10, 9, 8, 4, 3, 2]:[10(10, 9), 4(4,3,2)]
   * where 4 is marked as clean.  To flush 10, we have to:
   * 1) delete 4:[4,3,2] -- Logically, the object does not exist after 4
   * 2) copyfrom 8:[8,4,3,2] -- flush object after snap 8
   *
   * There is a complicating case.  Supposed there had been a clone 7
   * for snaps [7, 6] which has been trimmed since they no longer exist.
   * In the base pool, we'd have 5:[4,3,2]:[4(4,3,2)]+head.  When we submit
   * the delete, the snap will be promoted to 5, and the head will become
   * a whiteout.  When the copy-from goes through, we'll end up with
   * 8:[8,4,3,2]:[4(4,3,2)]+head.
   *
   * Another complication is the case where there is an interval change
   * after doing the delete and the flush but before marking the object
   * clean.  We'll happily delete head and then recreate it at the same
   * sequence number, which works out ok.
   */

  SnapContext snapc, dsnapc;
  // 根据头或克隆覆盖的快照确定刷回底层所用的快照上下文。
  if (snapset.seq != 0) {
    if (soid.snap == CEPH_NOSNAP) {
      snapc = snapset.get_ssc_as_of(snapset.seq);
    } else {
      snapid_t min_included_snap;
      auto p = snapset.clone_snaps.find(soid.snap);
      ceph_assert(p != snapset.clone_snaps.end());
      min_included_snap = p->second.back();
      snapc = snapset.get_ssc_as_of(min_included_snap - 1);
    }

    snapid_t prev_snapc = 0;
    for (vector<snapid_t>::const_reverse_iterator citer = snapset.clones.rbegin();
	 citer != snapset.clones.rend();
	 ++citer) {
      if (*citer < soid.snap) {
	prev_snapc = *citer;
	break;
      }
    }

    dsnapc = snapset.get_ssc_as_of(prev_snapc);
  }

  object_locator_t base_oloc(soid);
  base_oloc.pool = pool.info.tier_of;

  // 快照历史存在间隔时先向底层发送相应删除。
  if (dsnapc.seq < snapc.seq) {
    ObjectOperation o;
    o.remove();
    osd->objecter->mutate(
      soid.oid,
      base_oloc,
      o,
      dsnapc,
      ceph::real_clock::from_ceph_timespec(oi.mtime),
      (CEPH_OSD_FLAG_IGNORE_OVERLAY |
       CEPH_OSD_FLAG_ENFORCE_SNAPC),
      NULL /* no callback, we'll rely on the ordering w.r.t the next op */);
  }

  FlushOpRef fop(std::make_shared<FlushOp>());
  fop->obc = obc;
  // 固定实际刷出的用户版本，完成时用它检测期间插入的新写。
  fop->flushed_version = oi.user_version;
  fop->blocking = blocking;
  fop->on_flush = std::move(on_flush);
  fop->op = op;

  ObjectOperation o;
  // 白化对象向底层传播删除，其余对象由底层从缓存复制。
  if (oi.is_whiteout()) {
    fop->removal = true;
    o.remove();
  } else {
    object_locator_t oloc(soid);
    // 复制源也按该用户版本校验，避免读取与刷回目标不一致的内容。
    o.copy_from(soid.oid.name, soid.snap, oloc, oi.user_version,
		CEPH_OSD_COPY_FROM_FLAG_FLUSH |
		CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY |
		CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE |
		CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE,
		LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL|LIBRADOS_OP_FLAG_FADVISE_NOCACHE);

    //mean the base tier don't cache data after this
    if (agent_state && agent_state->evict_mode != TierAgentState::EVICT_MODE_FULL)
      o.set_last_op_flags(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
  }
  C_Flush *fin = new C_Flush(this, soid, get_last_peering_reset());

  // 向底层池提交时强制采用前面整理的快照上下文。
  ceph_tid_t tid = osd->objecter->mutate(
    soid.oid, base_oloc, o, snapc,
    ceph::real_clock::from_ceph_timespec(oi.mtime),
    CEPH_OSD_FLAG_IGNORE_OVERLAY | CEPH_OSD_FLAG_ENFORCE_SNAPC,
    new C_OnFinisher(fin,
		     osd->get_objecter_finisher(get_pg_shard())));
  /* we're under the pg lock and fin->finish() is grabbing that */
  // 当前仍持 PG 锁，完成回调取同一把锁后才能看到登记好的编号。
  fin->tid = tid;
  fop->objecter_tid = tid;

  // 按本地对象索引在途刷回，供重复请求合并以及回调核对。
  flush_ops[soid] = fop;

  recovery_state.update_stats(
    [&oi](auto &history, auto &stats) {
      stats.stats.sum.num_flush++;
      stats.stats.sum.num_flush_kb += shift_round_up(oi.size, 10);
      return false;
    });
  return -EINPROGRESS;
}

// 远端刷回完成后还须核实本地对象是否仍是同一版本。
void PrimaryLogPG::finish_flush(hobject_t oid, ceph_tid_t tid, int r)
{
  dout(10) << __func__ << " " << oid << " tid " << tid
	   << " " << cpp_strerror(r) << dendl;
  map<hobject_t,FlushOpRef>::iterator p = flush_ops.find(oid);
  if (p == flush_ops.end()) {
    dout(10) << __func__ << " no flush_op found" << dendl;
    return;
  }
  FlushOpRef fop = p->second;
  // 用在途编号排除被替换的普通刷回回调。
  if (tid != fop->objecter_tid && !fop->obc->obs.oi.has_manifest()) {
    dout(10) << __func__ << " tid " << tid << " != fop " << fop
	     << " tid " << fop->objecter_tid << dendl;
    return;
  }
  ObjectContextRef obc = fop->obc;
  fop->objecter_tid = 0;

  // 删除时底层已不存在也算达到目的，其他失败走撤销和重排。
  if (r < 0 && !(r == -ENOENT && fop->removal)) {
    if (fop->op)
      osd->reply_op_error(fop->op, -EBUSY);
    if (fop->blocking) {
      obc->stop_block();
      kick_object_context_blocked(obc);
    }

    // 合并进来的请求重新判断当前版本，不能直接继承旧刷回失败。
    if (!fop->dup_ops.empty()) {
      dout(20) << __func__ << " requeueing dups" << dendl;
      requeue_ops(fop->dup_ops, OpWaitingList::IN_PROGRESS);
    }
    if (fop->on_flush) {
      (*(fop->on_flush))();
      fop->on_flush = std::nullopt;
    }
    flush_ops.erase(oid);
    return;
  }

  // 远端成功只允许尝试清脏，本地版本可能已经变化。
  r = try_flush_mark_clean(fop);
  if (r == -EBUSY && fop->op) {
    osd->reply_op_error(fop->op, r);
  }
}

// 核对刷回版本并取得写锁后，用独立事务清除本地脏标志。
int PrimaryLogPG::try_flush_mark_clean(FlushOpRef fop)
{
  ObjectContextRef obc = fop->obc;
  const hobject_t& oid = obc->obs.oi.soid;

  // 阻塞模式先解除复制期间设置的阻塞，后续修改由对象锁保护。
  if (fop->blocking) {
    obc->stop_block();
    kick_object_context_blocked(obc);
  }

  // 对象被删除或用户版本已变时不能把新数据误标为干净。
  if (fop->flushed_version != obc->obs.oi.user_version ||
      !obc->obs.exists) {
    if (obc->obs.exists)
      dout(10) << __func__ << " flushed_version " << fop->flushed_version
	       << " != current " << obc->obs.oi.user_version
	       << dendl;
    else
      dout(10) << __func__ << " object no longer exists" << dendl;

    if (!fop->dup_ops.empty()) {
      dout(20) << __func__ << " requeueing dups" << dendl;
      requeue_ops(fop->dup_ops, OpWaitingList::IN_PROGRESS);
    }
    if (fop->on_flush) {
      (*(fop->on_flush))();
      fop->on_flush = std::nullopt;
    }
    flush_ops.erase(oid);
    if (fop->blocking)
      osd->logger->inc(l_osd_tier_flush_fail);
    else
      osd->logger->inc(l_osd_tier_try_flush_fail);
    return -EBUSY;
  }

  // 非阻塞刷回期间可能开始清洗，客户端请求重排而后台工作可取消。
  if (!fop->blocking &&
      m_scrubber->write_blocked_by_scrub(oid)) {
    if (fop->op) {
      dout(10) << __func__ << " blocked by scrub" << dendl;
      requeue_op(fop->op, OpWaitingList::IN_PROGRESS);
      requeue_ops(fop->dup_ops, OpWaitingList::IN_PROGRESS);
      return -EAGAIN;    // will retry
    } else {
      osd->logger->inc(l_osd_tier_try_flush_fail);
      vector<ceph_tid_t> tids;
      cancel_flush(fop, false, &tids);
      osd->objecter->op_cancel(tids, -ECANCELED);
      return -ECANCELED;
    }
  }

  // successfully flushed, can we evict this object?
  if (!obc->obs.oi.has_manifest() && !fop->op &&
      agent_state && agent_state->evict_mode != TierAgentState::EVICT_MODE_IDLE &&
      agent_maybe_evict(obc, true)) {
    osd->logger->inc(l_osd_tier_clean);
    if (fop->on_flush) {
      (*(fop->on_flush))();
      fop->on_flush = std::nullopt;
    }
    flush_ops.erase(oid);
    return 0;
  }

  dout(10) << __func__ << " clearing DIRTY flag for " << oid << dendl;
  OpContextUPtr ctx = simple_opc_create(fop->obc);

  // successfully flushed; can we clear the dirty bit?
  // try to take the lock manually, since we don't
  // have a ctx yet.
  // 以写模式取得对象锁后才允许修改清脏元数据。
  if (ctx->lock_manager.get_lock_type(
	RWState::RWWRITE,
	oid,
	obc,
	fop->op)) {
    dout(20) << __func__ << " took write lock" << dendl;
  } else if (fop->op) {
    dout(10) << __func__ << " waiting on write lock " << fop->op << " "
	     << fop->dup_ops << dendl;
    // fop->op is now waiting on the lock; get fop->dup_ops to wait too.
    // 原请求已经等锁，让同批合并请求也依次加入该等待队列。
    for (auto op : fop->dup_ops) {
      bool locked = ctx->lock_manager.get_lock_type(
	RWState::RWWRITE,
	oid,
	obc,
	op);
      ceph_assert(!locked);
    }
    // 等待者保留请求引用，本轮内部上下文可以关闭。
    close_op_ctx(ctx.release());
    return -EAGAIN;    // will retry
  } else {
    dout(10) << __func__ << " failed write lock, no op; failing" << dendl;
    close_op_ctx(ctx.release());
    osd->logger->inc(l_osd_tier_try_flush_fail);
    vector<ceph_tid_t> tids;
    cancel_flush(fop, false, &tids);
    osd->objecter->op_cancel(tids, -ECANCELED);
    return -ECANCELED;
  }

  // 将刷回收尾动作移到内部事务结束阶段。
  if (fop->on_flush) {
    ctx->register_on_finish(*(fop->on_flush));
    fop->on_flush = std::nullopt;
  }

  // 清脏使用新的内部日志版本，保留用户数据版本。
  ctx->at_version = get_next_version();

  ctx->new_obs = obc->obs;
  ctx->new_obs.oi.clear_flag(object_info_t::FLAG_DIRTY);
  --ctx->delta_stats.num_objects_dirty;
  if (fop->obc->obs.oi.has_manifest()) {
    ceph_assert(obc->obs.oi.manifest.is_chunked());
    PGTransaction* t = ctx->op_t.get();
    uint64_t chunks_size = 0;
    for (auto &p : ctx->new_obs.oi.manifest.chunk_map) {
      chunks_size += p.second.length;
    }
    if (ctx->new_obs.oi.is_omap() && pool.info.supports_omap()) {
      t->omap_clear(oid);
      ctx->new_obs.oi.clear_omap_digest();
      ctx->new_obs.oi.clear_flag(object_info_t::FLAG_OMAP);
      ctx->clean_regions.mark_omap_dirty();
    }
    if (obc->obs.oi.size == chunks_size) {
      t->truncate(oid, 0);
      interval_set<uint64_t> trim;
      trim.insert(0, ctx->new_obs.oi.size);
      ctx->modified_ranges.union_of(trim);
      truncate_update_size_and_usage(ctx->delta_stats,
				     ctx->new_obs.oi,
				     0);
      ctx->clean_regions.mark_data_region_dirty(0, ctx->new_obs.oi.size);
      ctx->new_obs.oi.new_object();
      for (auto &p : ctx->new_obs.oi.manifest.chunk_map) {
	p.second.set_flag(chunk_info_t::FLAG_MISSING);
      }
    } else {
      for (auto &p : ctx->new_obs.oi.manifest.chunk_map) {
	dout(20) << __func__ << " offset: " << p.second.offset
		<< " length: " << p.second.length << dendl;
	p.second.clear_flag(chunk_info_t::FLAG_MISSING); // CLEAN
      }
    }
  }

  // 固化清脏后的对象元数据和日志。
  finish_ctx(ctx.get(), pg_log_entry_t::CLEAN);

  osd->logger->inc(l_osd_tier_clean);

  // 先按原请求、合并请求的顺序重排，实际执行仍须通过对象锁检查。
  if (!fop->dup_ops.empty() || fop->op) {
    dout(20) << __func__ << " requeueing for " << ctx->at_version << dendl;
    list<OpRequestRef> ls;
    if (fop->op)
      ls.push_back(fop->op);
    ls.splice(ls.end(), fop->dup_ops);
    requeue_ops(ls, OpWaitingList::IN_PROGRESS);
  }

  // 内部复制记录接管写锁，清脏事务提交后按序释放。
  simple_opc_submit(std::move(ctx));

  flush_ops.erase(oid);

  if (fop->blocking)
    osd->logger->inc(l_osd_tier_flush);
  else
    osd->logger->inc(l_osd_tier_try_flush);

  return -EINPROGRESS;
}

// 撤销底层请求、对象阻塞和本地刷回登记。
void PrimaryLogPG::cancel_flush(FlushOpRef fop, bool requeue,
				vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << " " << fop->obc->obs.oi.soid << " tid "
	   << fop->objecter_tid << dendl;
  if (fop->objecter_tid) {
    tids->push_back(fop->objecter_tid);
    fop->objecter_tid = 0;
  }
  // 分块刷回还需逐个收集远端子请求的编号。
  if (fop->io_tids.size()) {
    for (auto &p : fop->io_tids) {
      tids->push_back(p.second);
      p.second = 0;
    }
  }
  if (fop->blocking && fop->obc->is_blocked()) {
    fop->obc->stop_block();
    kick_object_context_blocked(fop->obc);
  }
  // 需要重试时同时保留原刷回及其合并请求。
  if (requeue) {
    if (fop->op)
      requeue_op(fop->op, OpWaitingList::IN_PROGRESS);
    requeue_ops(fop->dup_ops, OpWaitingList::IN_PROGRESS);
  }
  if (fop->on_flush) {
    (*(fop->on_flush))();
    fop->on_flush = std::nullopt;
  }
  flush_ops.erase(fop->obc->obs.oi.soid);
}

// 逐笔取消刷回，提前移动迭代器以适应删除当前记录。
void PrimaryLogPG::cancel_flush_ops(bool requeue, vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << dendl;
  map<hobject_t,FlushOpRef>::iterator p = flush_ops.begin();
  while (p != flush_ops.end()) {
    cancel_flush((p++)->second, requeue, tids);
  }
}

// 判断快照容量统计是否应计入该克隆，待恢复的缺失克隆仍要计入。
bool PrimaryLogPG::is_present_clone(hobject_t coid)
{
  if (!pool.info.allow_incomplete_clones())
    return true;
  if (is_missing_object(coid))
    return true;
  ObjectContextRef obc = get_object_context(coid, false);
  return obc && obc->obs.exists;
}

// ========================================================================
// cls gather
//

// 撤销对象类聚合读时收集全部远端编号并释放原上下文。
void PrimaryLogPG::cancel_cls_gather(map<hobject_t,CLSGatherOp>::iterator iter, bool requeue,
				     vector<ceph_tid_t> *tids)
{
  auto &cgop = iter->second;
  for (std::vector<ceph_tid_t>::iterator p = cgop.objecter_tids.begin(); p != cgop.objecter_tids.end(); p++) {
    tids->push_back(*p);
    dout(10) << __func__ << " " << cgop.obc->obs.oi.soid << " tid " << *p << dendl;
  }
  cgop.objecter_tids.clear();
  close_op_ctx(cgop.ctx);
  cgop.ctx = NULL;
  // 仅按调用者要求重排原请求，旧聚合状态无论如何都移除。
  if (requeue) {
    if (cgop.op)
      requeue_op(cgop.op, OpWaitingList::IN_PROGRESS);
  }
  cls_gather_ops.erase(iter);
}

// 逐项撤销当前 PG 上尚未完成的聚合读取。
void PrimaryLogPG::cancel_cls_gather_ops(bool requeue, vector<ceph_tid_t> *tids)
{
  dout(10) << __func__ << dendl;
  map<hobject_t,CLSGatherOp>::iterator p = cls_gather_ops.begin();
  while (p != cls_gather_ops.end()) {
    cancel_cls_gather(p++, requeue, tids);
  }
}

// ========================================================================
// rep op gather

// 复制池在本地和对端的提交等待集合清空后，通过这个回调通知主 PG。
class C_OSD_RepopCommit : public Context {
  // 持有 PG 直到后端释放回调。
  PrimaryLogPGRef pg;
  // 独立保留复制记录，即使期间取消出队也能检查中止标志。
  boost::intrusive_ptr<PrimaryLogPG::RepGather> repop;
public:
  C_OSD_RepopCommit(PrimaryLogPG *pg, PrimaryLogPG::RepGather *repop)
    : pg(pg), repop(repop) {}
  // 后端以调用本身通知提交齐备，整数参数不会写入 repop 的操作结果。
  void finish(int) override {
    pg->repop_all_committed(repop.get());
  }
};

// 收到全部提交信号后区分有效完成和旧区间的迟到通知。
void PrimaryLogPG::repop_all_committed(RepGather *repop)
{
  dout(10) << __func__ << ": repop tid " << repop->rep_tid << " all committed "
	   << dendl;
  // 将本项标为提交齐备，队首推进时也会读取这一标志。
  repop->all_committed = true;
  // 已中止的记录不能再推进恢复状态或发送成功回复。
  if (!repop->rep_aborted) {
    // 零版本没有可推进的日志位置，仍可进入回调收尾。
    if (repop->v != eversion_t()) {
      // 用提交版本及创建记录时保存的本地完整位置更新写进度。
      recovery_state.complete_write(repop->v, repop->pg_local_last_complete);
    }
    // 重新检查此前提交返回时尚未满足的完成条件。
    eval_repop(repop);
  }
}

// 本地已应用只推进可见进度，客户端写确认另等全部提交。
void PrimaryLogPG::op_applied(const eversion_t &applied_version)
{
  dout(10) << "op_applied version " << applied_version << dendl;
  ceph_assert(applied_version != eversion_t());
  // 已应用位置不可越过本地 PG 已知的更新上界。
  ceph_assert(applied_version <= info.last_update);

  recovery_state.local_write_applied(applied_version);

  // 主分片把已应用位置通知可能正在等写完成的清洗器。
  if (is_primary() && m_scrubber) {
    // if there's a scrub operation waiting for the selected chunk to be fully updated -
    // allow it to continue
    m_scrubber->on_applied_when_primary(recovery_state.get_last_update_applied());
  }
}

// 分开处理单笔提交通知和复制队列的有序退出。
void PrimaryLogPG::eval_repop(RepGather *repop)
{
  dout(10) << "eval_repop " << *repop
    << (repop->op && repop->op->get_req<MOSDOp>() ? "" : " (no op)") << dendl;

  // ondisk?
  // 首次调用和后端回调共用此入口，只有本项提交齐备才能发送下方应答。
  if (repop->all_committed) {
    dout(10) << " commit: " << *repop << dendl;
    // 已提交的源端删除不再限制迁移水位，唤醒等待重定向的请求。
    if (pool_migration_uncommitted_watermarks.erase(repop->v)) {
      // a delete that moved the migration watermark is now durable
      requeue_ops(waiting_for_pool_migration_commit,
                  OpWaitingList::POOL_MIGRATION_COMMIT);
    }
    // 普通写在这里回复原请求，此时尚未检查本项是否位于复制队首。
    for (auto p = repop->on_committed.begin();
	 p != repop->on_committed.end();
	 repop->on_committed.erase(p++)) {
      (*p)();
    }
    // send dup commits, in order
    // 按内部版本取出跟随这次提交等待的重复请求。
    auto it = waiting_for_ondisk.find(repop->v);
    if (it != waiting_for_ondisk.end()) {
      // 有重复请求等待的版本必须按从小到大完成。
      ceph_assert(waiting_for_ondisk.begin()->first == repop->v);
      // 同一版本可能有多次客户端重传，每一项都要单独回复。
      for (auto& i : it->second) {
        // 复制记录有负错误时优先返回它，否则恢复每个请求原来的返回码。
        int return_code = repop->r;
        if (return_code >= 0) {
          return_code = std::get<2>(i);
        }
        // 分别带回保存的用户版本和子操作结果，不重新解释请求。
        osd->reply_op_error(std::get<0>(i), return_code, repop->v,
                            std::get<1>(i), std::get<3>(i));
      }
      // 整批应答后移除该版本，避免再次唤醒。
      waiting_for_ondisk.erase(it);
    }

    publish_stats_to_osd();

    dout(10) << " removing " << *repop << dendl;
    ceph_assert(!repop_queue.empty());
    dout(20) << "   q front is " << *repop_queue.front() << dendl;
    // 队首检查约束成功回调和解锁，不能用它判断上面的应答是否已经发送。
    if (repop_queue.front() == repop) {
      RepGather *to_remove = nullptr;
      // 一次收走连续已提交的前缀，遇到第一项未完成就停止。
      while (!repop_queue.empty() &&
	     (to_remove = repop_queue.front())->all_committed) {
	// 先摘除队首再运行成功动作，回调会看到已经前移的队列。
	repop_queue.pop_front();
	// 依提交队列顺序执行成功副作用及仅记日志请求的完成通知。
	for (auto p = to_remove->on_success.begin();
	     p != to_remove->on_success.end();
	     to_remove->on_success.erase(p++)) {
	  (*p)();
	}
	// 最后运行清理回调并归还该项持有的对象锁。
	remove_repop(to_remove);
      }
    }
  }
}

// 将对象事务、日志及完成通知一起交给后端。
void PrimaryLogPG::issue_repop(RepGather *repop, OpContext *ctx)
{
  FUNCTRACE(cct);
  const hobject_t& soid = ctx->obs->oi.soid;
  dout(7) << "issue_repop rep_tid " << repop->rep_tid
          << " o " << soid
          << dendl;


  // 用最终版本关联重复请求，克隆操作可能已推进初始版本。
  repop->v = ctx->at_version;

  // 让事务保留本次涉及的目标、克隆及头对象上下文。
  ctx->op_t->add_obc(ctx->obc);
  if (ctx->clone_obc) {
    ctx->op_t->add_obc(ctx->clone_obc);
  }
  if (ctx->head_obc) {
    ctx->op_t->add_obc(ctx->head_obc);
  }

  // 优化纠删码按队首等提交和缓存操作都结束，旧纠删码还检查待应用集合。
  Context *on_all_commit = new C_OSD_RepopCommit(this, repop);
  // 有日志时才推进预记位置，禁止版本倒退。
  if (!(ctx->log.empty())) {
    ceph_assert(ctx->at_version >= projected_last_update);
    projected_last_update = ctx->at_version;
  }
  // 在移交日志前逐项登记，正式日志尚未反映本次写时也可查重。
  for (auto &&entry: ctx->log) {
    projected_log.add(entry);
  }

  // 提交前先让恢复状态获知对象和本批日志版本。
  recovery_state.pre_submit_op(
    soid,
    ctx->log,
    ctx->at_version);
  // 后端接管事务与日志，提交完成另由上面的回调报告。
  pgbackend->submit_transaction(
    soid,
    ctx->delta_stats,
    ctx->at_version,
    std::move(ctx->op_t),
    recovery_state.get_pg_trim_to(),
    recovery_state.get_pg_committed_to(),
    std::move(ctx->log),
    ctx->updated_hset_history,
    on_all_commit,
    repop->rep_tid,
    ctx->reqid,
    ctx->op);
}

// 为对象事务建立在途记录，快照保存提交前的本地完整进度。
PrimaryLogPG::RepGather *PrimaryLogPG::new_repop(
  OpContext *ctx,
  ceph_tid_t rep_tid)
{
  if (ctx->op)
    dout(10) << "new_repop rep_tid " << rep_tid << " on " << *ctx->op->get_req() << dendl;
  else
    dout(10) << "new_repop rep_tid " << rep_tid << " (no op)" << dendl;

  // 构造函数从上下文接手对象锁和各阶段回调。
  RepGather *repop = new RepGather(
    ctx, rep_tid, info.last_complete);

  repop->start = ceph_clock_now();

  // 按发起顺序入队并另持引用，保证调用者返回后仍能有序收尾。
  repop_queue.push_back(&repop->queue_item);
  repop->get();

  osd->logger->inc(l_osd_op_wip);

  dout(10) << __func__ << ": " << *repop << dendl;
  return repop;
}

// 仅更新日志时直接传入版本、结果和锁管理器，无需对象事务。
boost::intrusive_ptr<PrimaryLogPG::RepGather> PrimaryLogPG::new_repop(
  eversion_t version,
  int r,
  ObcLockManager &&manager,
  OpRequestRef &&op,
  std::optional<std::function<void(void)> > &&on_complete)
{
  // 仅记日志时 r 保存原操作结果，完成函数随成功队列按序执行。
  RepGather *repop = new RepGather(
    std::move(manager),
    std::move(op),
    std::move(on_complete),
    osd->get_tid(),
    info.last_complete,
    r);
  // 把本批最后一个日志版本作为提交等待的索引。
  repop->v = version;

  repop->start = ceph_clock_now();

  repop_queue.push_back(&repop->queue_item);

  osd->logger->inc(l_osd_op_wip);

  dout(10) << __func__ << ": " << *repop << dendl;
  // 返回的智能指针与队列各持一份引用。
  return boost::intrusive_ptr<RepGather>(repop);
}

// 正常退出与区间切换共用最终清理，调用方已将记录摘出队列。
void PrimaryLogPG::remove_repop(RepGather *repop)
{
  dout(20) << __func__ << " " << *repop << dendl;

  // 运行包括删除操作上下文在内的收尾动作。
  for (auto p = repop->on_finish.begin();
       p != repop->on_finish.end();
       repop->on_finish.erase(p++)) {
    (*p)();
  }

  // 锁已移入复制记录，即使原上下文销毁仍能在这里统一释放。
  release_object_locks(
    repop->lock_manager);
  // 归还队列引用，未返回的后端回调仍可持有记录。
  repop->put();

  osd->logger->dec(l_osd_op_wip);
}

// 内部操作借用 OSD 身份和新事务号建立不带客户端请求的上下文。
PrimaryLogPG::OpContextUPtr PrimaryLogPG::simple_opc_create(ObjectContextRef obc)
{
  dout(20) << __func__ << " " << obc->obs.oi.soid << dendl;
  ceph_tid_t rep_tid = osd->get_tid();
  osd_reqid_t reqid(osd->get_cluster_msgr_name(), 0, rep_tid);
  OpContextUPtr ctx(new OpContext(OpRequestRef(), reqid, nullptr, obc, this));
  ctx->op_t.reset(new PGTransaction());
  ctx->mtime = ceph_clock_now();
  return ctx;
}

// 内部事务沿用创建上下文时分配的事务号进入复制队列。
void PrimaryLogPG::simple_opc_submit(OpContextUPtr ctx)
{
  RepGather *repop = new_repop(ctx.get(), ctx->reqid.tid);
  dout(20) << __func__ << " " << repop << dendl;
  // 锁和回调已移给复制记录，函数返回即可销毁内部上下文，无需等待后端提交。
  issue_repop(repop, ctx.get());
  eval_repop(repop);
  recovery_state.update_trim_to();
  repop->put();
}


// 仅传播日志和缺失状态的更新也要参与写排序及提交确认。
void PrimaryLogPG::submit_log_entries(
  const mempool::osd_pglog::list<pg_log_entry_t> &entries,
  ObcLockManager &&manager,
  std::optional<std::function<void(void)> > &&_on_complete,
  OpRequestRef op,
  int r)
{
  dout(10) << __func__ << " " << entries << dendl;
  ceph_assert(is_primary());

  eversion_t version;
  // 此处只推进版本上界，日志内容要等下方有序回调合并后才能从 PG 日志查到。
  if (!entries.empty()) {
    ceph_assert(entries.rbegin()->version >= projected_last_update);
    version = projected_last_update = entries.rbegin()->version;
  }

  boost::intrusive_ptr<RepGather> repop;
  std::optional<std::function<void(void)> > on_complete;
  // 支持独立日志确认的协议把本批登记进复制队列。
  if (get_osdmap()->require_osd_release >= ceph_release_t::jewel) {
    repop = new_repop(
      version,
      r,
      std::move(manager),
      std::move(op),
      std::move(_on_complete));
  } else {
    on_complete = std::move(_on_complete);
  }

  // 在后端写顺序中合并日志，避免跨过前面的对象事务。
  pgbackend->call_write_ordered(
    [this, entries, repop, on_complete]() mutable {
      ObjectStore::Transaction t;
      eversion_t old_last_update = info.last_update;
      // 合并本地日志和缺失信息，变更先积累在本地存储事务中。
      recovery_state.merge_new_log_entries(
	entries, t, recovery_state.get_pg_trim_to(),
	recovery_state.get_pg_committed_to());

      set<pg_shard_t> waiting_on;
      // 遍历当前参与恢复或回填的分片，本地确认由存储回调负责。
      for (set<pg_shard_t>::const_iterator i = get_acting_recovery_backfill().begin();
	   i != get_acting_recovery_backfill().end();
	   ++i) {
	pg_shard_t peer(*i);
	if (peer == pg_whoami) continue;
	ceph_assert(recovery_state.get_peer_missing().count(peer));
	ceph_assert(recovery_state.has_peer_info(peer));
	if (get_osdmap()->require_osd_release >= ceph_release_t::jewel) {
	  ceph_assert(repop);
	  // 消息携带内部事务号，供对端确认时匹配这一批更新。
	  MOSDPGUpdateLogMissing *m = new MOSDPGUpdateLogMissing(
	    entries,
	    spg_t(info.pgid.pgid, i->shard),
	    pg_whoami.shard,
	    get_osdmap_epoch(),
	    get_last_peering_reset(),
	    repop->rep_tid,
	    recovery_state.get_pg_trim_to(),
	    recovery_state.get_pg_committed_to());
	  osd->send_message_osd_cluster(
	    peer.osd, m, get_osdmap_epoch());
	  // 只把需要明确应答的远端分片加入等待集合。
	  waiting_on.insert(peer);
	} else {
	  // 旧协议传递带原始尾位置和新头位置的日志区间。
	  MOSDPGLog *m = new MOSDPGLog(
	    peer.shard, pg_whoami.shard,
	    info.last_update.epoch,
	    info, get_last_peering_reset());
	  m->log.log = entries;
	  m->log.tail = old_last_update;
	  m->log.head = info.last_update;
	  osd->send_message_osd_cluster(
	    peer.osd, m, get_osdmap_epoch());
	}
      }
      ceph_tid_t rep_tid = repop->rep_tid;
      // 把本地分片也列为等待者，远端先回齐仍不能宣布提交。
      waiting_on.insert(pg_whoami);
      // 以复制编号保存整批等待集合和复制记录，供两种回调共同消费。
      log_entry_update_waiting_on.insert(
	make_pair(
	  rep_tid,
	  LogUpdateCtx{std::move(repop), std::move(waiting_on)}
	  ));
      // 本地存储提交与远端消息可先后到达，由最后一方结束等待。
      struct OnComplete : public Context {
	PrimaryLogPGRef pg;
	// 本地提交按内部复制编号查找等待集合。
	ceph_tid_t rep_tid;
	// 保存登记提交回调时的纪元以识别已失效的等待集合。
	epoch_t epoch;
	OnComplete(
	  PrimaryLogPGRef pg,
	  ceph_tid_t rep_tid,
	  epoch_t epoch)
	  : pg(pg), rep_tid(rep_tid), epoch(epoch) {}
	void finish(int) override {
	  // 在 PG 锁内检查重置和删除等待项，避免与区间清理交错。
	  std::scoped_lock l{*pg};
	  if (!pg->pg_has_reset_since(epoch)) {
	    auto it = pg->log_entry_update_waiting_on.find(rep_tid);
	    ceph_assert(it != pg->log_entry_update_waiting_on.end());
	    auto it2 = it->second.waiting_on.find(pg->pg_whoami);
	    ceph_assert(it2 != it->second.waiting_on.end());
	    // 只移除本地确认，尚有远端未回复时保留整批状态。
	    it->second.waiting_on.erase(it2);
	    if (it->second.waiting_on.empty()) {
	      // 本地最后完成时由此触发复制回调并移除索引。
	      pg->repop_all_committed(it->second.repop.get());
	      pg->log_entry_update_waiting_on.erase(it);
	    }
	  }
	}
      };
      // 先登记提交通知，再把事务移交本地存储队列。
      t.register_on_commit(
	new OnComplete{this, rep_tid, get_osdmap_epoch()});
      int r = osd->store->queue_transaction(ch, std::move(t), NULL);
      ceph_assert(r == 0);
      // 入队后记录应用进度，全部提交仍须等待上面的确认集合清空。
      op_applied(info.last_update);
    });

  recovery_state.update_trim_to();
}

// 取消后释放日志更新索引持有的复制引用。
void PrimaryLogPG::cancel_log_updates()
{
  // get rid of all the LogUpdateCtx so their references to repops are
  // dropped
  log_entry_update_waiting_on.clear();
}

// -------------------------------------------------------

void PrimaryLogPG::get_watchers(list<obj_watch_item_t> *ls)
{
  std::scoped_lock l{*this};
  pair<hobject_t, ObjectContextRef> i;
  while (object_contexts.get_next(i.first, &i)) {
    ObjectContextRef obc(i.second);
    get_obc_watchers(obc, *ls);
  }
}

void PrimaryLogPG::get_obc_watchers(ObjectContextRef obc, list<obj_watch_item_t> &pg_watchers)
{
  for (map<pair<uint64_t, entity_name_t>, WatchRef>::iterator j =
	 obc->watchers.begin();
	j != obc->watchers.end();
	++j) {
    obj_watch_item_t owi;

    owi.obj = obc->obs.oi.soid;
    owi.wi.addr = j->second->get_peer_addr();
    owi.wi.name = j->second->get_entity();
    owi.wi.cookie = j->second->get_cookie();
    owi.wi.timeout_seconds = j->second->get_timeout();

    dout(30) << "watch: Found oid=" << owi.obj << " addr=" << owi.wi.addr
      << " name=" << owi.wi.name << " cookie=" << owi.wi.cookie << dendl;

    pg_watchers.push_back(owi);
  }
}

// 地图封禁变化后逐个检查缓存对象上的活动监听。
void PrimaryLogPG::check_blocklisted_watchers()
{
  dout(20) << "PrimaryLogPG::check_blocklisted_watchers for pg " << get_pgid() << dendl;
  pair<hobject_t, ObjectContextRef> i;
  while (object_contexts.get_next(i.first, &i))
    check_blocklisted_obc_watchers(i.second);
}

// 逐个核对对象监听者的地址，封禁时沿用超时删除流程。
void PrimaryLogPG::check_blocklisted_obc_watchers(ObjectContextRef obc)
{
  dout(20) << "PrimaryLogPG::check_blocklisted_obc_watchers for obc " << obc->obs.oi.soid << dendl;
  for (map<pair<uint64_t, entity_name_t>, WatchRef>::iterator k =
	 obc->watchers.begin();
	k != obc->watchers.end();
	) {
    //Advance iterator now so handle_watch_timeout() can erase element
    map<pair<uint64_t, entity_name_t>, WatchRef>::iterator j = k++;
    dout(30) << "watch: Found " << j->second->get_entity() << " cookie " << j->second->get_cookie() << dendl;
    entity_addr_t ea = j->second->get_peer_addr();
    dout(30) << "watch: Check entity_addr_t " << ea << dendl;
    // 被封禁的地址不能继续维持监听，撤销原回调后进入超时流程。
    if (get_osdmap()->is_blocklisted(ea)) {
      dout(10) << "watch: Found blocklisted watcher for " << ea << dendl;
      ceph_assert(j->second->get_pg() == this);
      j->second->unregister_cb();
      handle_watch_timeout(j->second);
    }
  }
}

// 将持久化的监听信息恢复为等待客户端重新连接的内存记录。
void PrimaryLogPG::populate_obc_watchers(ObjectContextRef obc)
{
  ceph_assert(is_primary() && is_active());
  auto it_objects = recovery_state.get_pg_log().get_log().objects.find(obc->obs.oi.soid);
  ceph_assert((recovering.count(obc->obs.oi.soid) ||
	  !is_missing_object(obc->obs.oi.soid)) ||
	 (it_objects != recovery_state.get_pg_log().get_log().objects.end() && // or this is a revert... see recover_primary()
	  it_objects->second->op ==
	    pg_log_entry_t::LOST_REVERT &&
	  it_objects->second->reverting_to ==
	    obc->obs.oi.version));

  dout(10) << "populate_obc_watchers " << obc->obs.oi.soid << dendl;
  ceph_assert(obc->watchers.empty());
  // populate unconnected_watchers
  for (map<pair<uint64_t, entity_name_t>, watch_info_t>::iterator p =
	obc->obs.oi.watchers.begin();
       p != obc->obs.oi.watchers.end();
       ++p) {
    utime_t expire = info.stats.last_became_active;
    expire += p->second.timeout_seconds;
    dout(10) << "  unconnected watcher " << p->first << " will expire " << expire << dendl;
    WatchRef watch(
      Watch::makeWatchRef(
	this, osd, obc, p->second.timeout_seconds, p->first.first,
	p->first.second, p->second.addr));
    // 新恢复的监听尚无有效连接，按断开状态开始跟踪。
    watch->disconnect();
    obc->watchers.insert(
      make_pair(
	make_pair(p->first.first, p->first.second),
	watch));
  }
  // Look for watchers from blocklisted clients and drop
  check_blocklisted_obc_watchers(obc);
}

// 监听超时会修改对象信息，仍须遵守恢复和清洗的写入限制。
void PrimaryLogPG::handle_watch_timeout(WatchRef watch)
{
  ObjectContextRef obc = watch->get_obc(); // handle_watch_timeout owns this ref
  dout(10) << "handle_watch_timeout obc " << *obc << dendl;

  // PG 未激活或对象已不存在时无需再提交监听删除。
  if (!is_active()) {
    dout(10) << "handle_watch_timeout not active, no-op" << dendl;
    return;
  }
  if (!obc->obs.exists) {
    dout(10) << __func__ << " object " << obc->obs.oi.soid << " dne" << dendl;
    return;
  }
  // 对象退化时保存延迟回调，由恢复结束路径继续。
  if (is_degraded_or_backfilling_object(obc->obs.oi.soid)) {
    callbacks_for_degraded_object[obc->obs.oi.soid].push_back(
      watch->get_delayed_cb()
      );
    dout(10) << "handle_watch_timeout waiting for degraded on obj "
	     << obc->obs.oi.soid
	     << dendl;
    return;
  }

  // 清洗正在阻塞写时改由清洗结束通知重新尝试。
  if (m_scrubber->write_blocked_by_scrub(obc->obs.oi.soid)) {
    dout(10) << "handle_watch_timeout waiting for scrub on obj "
	     << obc->obs.oi.soid
	     << dendl;
    m_scrubber->add_callback(
      watch->get_delayed_cb() // This callback!
      );
    return;
  }

  // 用独立内部版本持久化监听表变化。
  OpContextUPtr ctx = simple_opc_create(obc);
  ctx->at_version = get_next_version();

  object_info_t& oi = ctx->new_obs.oi;
  oi.watchers.erase(make_pair(watch->get_cookie(),
			      watch->get_entity()));

  osd->logger->inc(l_osd_watch_timeouts);
  dout(3) << __func__ << " watcher " << watch->get_peer_addr()
	  << " object " << obc->obs.oi.soid << dendl;

  list<watch_disconnect_t> watch_disconnects = {
    watch_disconnect_t(watch->get_cookie(), watch->get_entity(), true)
  };
  // 复制按序成功后才真正断开对应的内存监听。
  ctx->register_on_success(
    [this, obc, watch_disconnects]() {
      complete_disconnect_watches(obc, watch_disconnects);
    });


  PGTransaction *t = ctx->op_t.get();
  // 日志记录对象元数据变更，不关联客户端写请求号。
  ctx->log.push_back(pg_log_entry_t(pg_log_entry_t::MODIFY, obc->obs.oi.soid,
				    ctx->at_version,
				    oi.version,
				    0,
				    osd_reqid_t(), ctx->mtime, 0));

  oi.prior_version = obc->obs.oi.version;
  oi.version = ctx->at_version;
  bufferlist bl;
  encode(oi, bl, get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
  t->setattr(obc->obs.oi.soid, OI_ATTR, bl);

  // apply new object state.
  ctx->obc->obs = ctx->new_obs;

  // no ctx->delta_stats
  // 将监听表变更交给与普通对象写相同的复制队列。
  simple_opc_submit(std::move(ctx));
}

// 为尚未建立存储实体的对象登记上下文和析构通知。
ObjectContextRef PrimaryLogPG::create_object_context(const object_info_t& oi,
						     SnapSetContext *ssc)
{
  ObjectContextRef obc(object_contexts.lookup_or_create(oi.soid));
  ceph_assert(obc->destructor_callback == NULL);
  obc->destructor_callback = new C_PG_ObjectContext(this, obc.get());
  obc->obs.oi = oi;
  // 缓存有上下文不代表对象存在，真正创建由写事务完成。
  obc->obs.exists = false;
  obc->ssc = ssc;
  // 有共享快照集时登记到 PG，析构时配对归还。
  if (ssc)
    register_snapset_context(ssc);
  dout(10) << "create_object_context " << (void*)obc.get() << " " << oi.soid << " " << dendl;
  if (is_active())
    populate_obc_watchers(obc);
  return obc;
}

// 优先复用已有对象上下文，未命中时按对象信息属性还原。
ObjectContextRef PrimaryLogPG::get_object_context(
  const hobject_t& soid,
  bool can_create,
  const map<string, bufferlist, less<>> *attrs)
{
  // 本地缺失对象通常不能直接加载，恢复属性和丢失回退有特殊前提。
  auto it_objects = recovery_state.get_pg_log().get_log().objects.find(soid);
  ceph_assert(
    attrs || !recovery_state.get_pg_log().get_missing().is_missing(soid) ||
    // or this is a revert... see recover_primary()
    (it_objects != recovery_state.get_pg_log().get_log().objects.end() &&
      it_objects->second->op ==
      pg_log_entry_t::LOST_REVERT));
  // 按完整对象标识查询，头和克隆各自持有独立状态。
  ObjectContextRef obc = object_contexts.lookup(soid);
  osd->logger->inc(l_osd_object_ctx_cache_total);
  if (obc) {
    osd->logger->inc(l_osd_object_ctx_cache_hit);
    dout(10) << __func__ << ": found obc in cache: " << *obc
	     << dendl;
  } else {
    dout(10) << __func__ << ": obc NOT found in cache: " << soid << dendl;
    // check disk
    bufferlist bv;
    // 恢复路径可直接提供属性集，普通路径再向后端读取。
    if (attrs) {
      auto it_oi = attrs->find(OI_ATTR);
      ceph_assert(it_oi != attrs->end());
      bv = it_oi->second;
    } else {
      int r = pgbackend->objects_get_attr(soid, OI_ATTR, &bv);
      if (r < 0) {
	// 不允许创建时属性读取失败直接返回空引用。
	if (!can_create) {
	  dout(10) << __func__ << ": no obc for soid "
		   << soid << " and !can_create"
		   << dendl;
	  return ObjectContextRef();   // -ENOENT!
	}

	dout(10) << __func__ << ": no obc for soid "
		 << soid << " but can_create"
		 << dendl;
	// new object.
	object_info_t oi(soid);
	// 已知头实体不存在时避免再读它的快照集属性。
	SnapSetContext *ssc = get_snapset_context(
	  soid, true, 0, false);
        ceph_assert(ssc);
	// 返回可写占位，供后续子操作决定是否真正创建。
	obc = create_object_context(oi, ssc);
	dout(10) << __func__ << ": " << *obc
		 << " oi: " << obc->obs.oi
		 << " " << *obc->ssc << dendl;
	return obc;
      }
    }

    object_info_t oi;
    try {
      bufferlist::const_iterator bliter = bv.begin();
      decode(oi, bliter);
    // 对象信息无法解码时不能用残缺状态继续执行。
    } catch (...) {
      dout(0) << __func__ << ": obc corrupt: " << soid << dendl;
      return ObjectContextRef();   // -ENOENT!
    }

    ceph_assert(oi.soid.pool == (int64_t)info.pgid.pool());

    // 根据解码所得标识登记实体并安装析构回调。
    obc = object_contexts.lookup_or_create(oi.soid);
    obc->destructor_callback = new C_PG_ObjectContext(this, obc.get());
    obc->obs.oi = oi;
    obc->obs.exists = true;

    // 克隆共享头的快照集，只有携带该属性的对象才复用传入属性。
    obc->ssc = get_snapset_context(
      soid, true,
      soid.has_snapset() ? attrs : 0);

    // 活动主分片负责把持久化监听恢复为内存监听。
    if (is_primary() && is_active())
      populate_obc_watchers(obc);

    // 纠删码读属性依赖本地缓存，首次加载时补齐整组属性。
    if (pool.info.is_erasure()) {
      if (attrs) {
	obc->attr_cache = *attrs;
      } else {
	int r = pgbackend->objects_get_attrs(
	  soid,
	  &obc->attr_cache);
	ceph_assert(r == 0);
      }
    }

    dout(10) << __func__ << ": creating obc from disk: " << *obc
	     << dendl;
  }

  // XXX: Caller doesn't expect this
  // 无法取得快照上下文时不向调用者交付残缺对象。
  if (obc->ssc == NULL) {
    derr << __func__ << ": obc->ssc not available, not returning context" << dendl;
    return ObjectContextRef();   // -ENOENT!
  }

  dout(10) << __func__ << ": " << *obc
	   << " oi: " << obc->obs.oi
	   << " exists: " << (int)obc->obs.exists
	   << " " << *obc->ssc << dendl;
  return obc;
}

// 区间变化时丢弃旧连接绑定的内存监听。
void PrimaryLogPG::context_registry_on_change()
{
  pair<hobject_t, ObjectContextRef> i;
  while (object_contexts.get_next(i.first, &i)) {
    ObjectContextRef obc(i.second);
    if (obc) {
      for (map<pair<uint64_t, entity_name_t>, WatchRef>::iterator j =
	     obc->watchers.begin();
	   j != obc->watchers.end();
	   obc->watchers.erase(j++)) {
	j->second->discard();
      }
    }
  }
}


/*
 * If we return an error, and set *pmissing, then promoting that
 * object may help.
 *
 * If we return -EAGAIN, we will always set *pmissing to the missing
 * object to wait for.
 *
 * If we return an error but do not set *pmissing, then we know the
 * object does not exist.
 */
// 把请求中的快照编号解析为实际头或克隆，并区分不存在与暂不可用。
int PrimaryLogPG::find_object_context(const hobject_t& oid,
				      ObjectContextRef *pobc,
				      bool can_create,
				      bool map_snapid_to_clone,
				      hobject_t *pmissing)
{
  FUNCTRACE(cct);
  ceph_assert(oid.pool == static_cast<int64_t>(info.pgid.pool()));
  // want the head?
  // 头对象无需按快照区间查找，能否返回占位由创建权限决定。
  if (oid.snap == CEPH_NOSNAP) {
    ObjectContextRef obc = get_object_context(oid, can_create);
    if (!obc) {
      if (pmissing)
        *pmissing = oid;
      return -ENOENT;
    }
    dout(10) << __func__ << " " << oid
       << " @" << oid.snap
       << " oi=" << obc->obs.oi
       << dendl;
    *pobc = obc;

    return 0;
  }

  // we want a snap

  hobject_t head = oid.get_head();
  // 快照解析先取得同一对象族共享的快照集引用。
  SnapSetContext *ssc = get_snapset_context(oid, can_create);
  if (!ssc || !(ssc->exists || can_create)) {
    dout(20) << __func__ << " " << oid << " no snapset" << dendl;
    if (pmissing)
      *pmissing = head;  // start by getting the head
    if (ssc)
      put_snapset_context(ssc);
    return -ENOENT;
  }

  // 显式克隆映射按克隆编号精确查找，普通快照读另走覆盖关系。
  if (map_snapid_to_clone) {
    dout(10) << __func__ << " " << oid << " @" << oid.snap
	     << " snapset " << ssc->snapset
	     << " map_snapid_to_clone=true" << dendl;
    // 编号晚于快照集序号时检查当前头对象是否存在。
    if (oid.snap > ssc->snapset.seq) {
      // already must be readable
      ObjectContextRef obc = get_object_context(head, can_create);
      dout(10) << __func__ << " " << oid << " @" << oid.snap
	       << " snapset " << ssc->snapset
	       << " maps to head" << dendl;
      *pobc = obc;
      put_snapset_context(ssc);
      return (obc && obc->obs.exists) ? 0 : -ENOENT;
    } else {
      // 只有明确列在克隆表里的编号才可按克隆直接访问。
      vector<snapid_t>::const_iterator citer = std::find(
	ssc->snapset.clones.begin(),
	ssc->snapset.clones.end(),
	oid.snap);
      if (citer == ssc->snapset.clones.end()) {
	dout(10) << __func__ << " " << oid << " @" << oid.snap
		 << " snapset " << ssc->snapset
		 << " maps to nothing" << dendl;
	put_snapset_context(ssc);
	return -ENOENT;
      }

      dout(10) << __func__ << " " << oid << " @" << oid.snap
	       << " snapset " << ssc->snapset
	       << " maps to " << oid << dendl;

      // 日志确认缺失时返回具体对象号和重试码，供主分片排队。
      if (recovery_state.get_pg_log().get_missing().is_missing(oid)) {
	dout(10) << __func__ << " " << oid << " @" << oid.snap
		 << " snapset " << ssc->snapset
		 << " " << oid << " is missing" << dendl;
	if (pmissing)
	  *pmissing = oid;
	put_snapset_context(ssc);
	return -EAGAIN;
      }

      ObjectContextRef obc = get_object_context(oid, can_create);
      // 允许创建时可接受尚无实体的克隆上下文。
      if (!obc || (!can_create && !obc->obs.exists)) {
	dout(10) << __func__ << " " << oid << " @" << oid.snap
		 << " snapset " << ssc->snapset
		 << " " << oid << " is not present" << dendl;
	if (pmissing)
	  *pmissing = oid;
	put_snapset_context(ssc);
	return -ENOENT;
      }
      dout(10) << __func__ << " " << oid << " @" << oid.snap
	       << " snapset " << ssc->snapset
	       << " " << oid << " HIT" << dendl;
      *pobc = obc;
      put_snapset_context(ssc);
      return 0;
    }
    ceph_abort(); //unreachable
  }

  dout(10) << __func__ << " " << oid << " @" << oid.snap
	   << " snapset " << ssc->snapset << dendl;

  // head?
  // 普通快照比现有序号更新时，内容仍由头对象提供。
  if (oid.snap > ssc->snapset.seq) {
    ObjectContextRef obc = get_object_context(head, false);
    dout(10) << __func__ << " " << head
	     << " want " << oid.snap << " > snapset seq " << ssc->snapset.seq
	     << " -- HIT " << obc->obs
	     << dendl;
    // 若对象已持有同一快照集，归还查找时临时增加的引用。
    if (!obc->ssc)
      obc->ssc = ssc;
    else {
      ceph_assert(ssc == obc->ssc);
      put_snapset_context(ssc);
    }
    *pobc = obc;
    return 0;
  }

  // which clone would it be?
  unsigned k = 0;
  // 选择首个不小于请求编号的克隆作为候选。
  while (k < ssc->snapset.clones.size() &&
	 ssc->snapset.clones[k] < oid.snap)
    k++;
  if (k == ssc->snapset.clones.size()) {
    dout(10) << __func__ << " no clones with last >= oid.snap "
	     << oid.snap << " -- DNE" << dendl;
    put_snapset_context(ssc);
    return -ENOENT;
  }
  hobject_t soid(oid.oid, oid.get_key(), ssc->snapset.clones[k], oid.get_hash(),
		 info.pgid.pool(), oid.get_namespace());

  // 缺失时报告实际克隆标识，恢复队列不能误用请求快照号。
  if (recovery_state.get_pg_log().get_missing().is_missing(soid)) {
    dout(20) << __func__ << " " << soid << " missing, try again later"
	     << dendl;
    if (pmissing)
      *pmissing = soid;
    put_snapset_context(ssc);
    return -EAGAIN;
  }

  ObjectContextRef obc = get_object_context(soid, false);
  if (!obc || !obc->obs.exists) {
    if (pmissing)
      *pmissing = soid;
    put_snapset_context(ssc);
    // 主分片还需排除退化或异步恢复导致的暂时不可见。
    if (is_primary()) {
      if (is_degraded_or_backfilling_object(soid)) {
	dout(20) << __func__ << " clone is degraded or backfilling " << soid << dendl;
	return -EAGAIN;
      } else if (is_degraded_on_async_recovery_target(soid)) {
	dout(20) << __func__ << " clone is recovering " << soid << dendl;
	return -EAGAIN;
      } else {
	dout(20) << __func__ << " missing clone " << soid << dendl;
	return -ENOENT;
      }
    } else {
      dout(20) << __func__ << " replica missing clone" << soid << dendl;
      return -ENOENT;
    }
  }

  // 将查找获得的快照集交给克隆，已有引用时释放多余的一份。
  if (!obc->ssc) {
    obc->ssc = ssc;
  } else {
    ceph_assert(obc->ssc == ssc);
    put_snapset_context(ssc);
  }
  ssc = 0;

  // clone
  dout(20) << __func__ << " " << soid
	   << " snapset " << obc->ssc->snapset
	   << dendl;
  // 候选克隆编号只能缩小范围，还须验证它确实覆盖请求的快照。
  auto p = obc->ssc->snapset.clone_snaps.find(soid.snap);
  ceph_assert(p != obc->ssc->snapset.clone_snaps.end());
  if (p->second.empty()) {
    dout(1) << __func__ << " " << soid << " empty snapset -- DNE" << dendl;
    ceph_assert(!cct->_conf->osd_debug_verify_snaps);
    return -ENOENT;
  }
  if (std::find(p->second.begin(), p->second.end(), oid.snap) ==
      p->second.end()) {
    dout(20) << __func__ << " " << soid << " clone_snaps " << p->second
	     << " does not contain " << oid.snap << " -- DNE" << dendl;
    return -ENOENT;
  }
  // 已进入移除队列的快照即使仍在映射中也不可读取。
  if (get_osdmap()->in_removed_snaps_queue(info.pgid.pgid.pool(), oid.snap)) {
    dout(20) << __func__ << " " << soid << " snap " << oid.snap
	     << " in removed_snaps_queue" << " -- DNE" << dendl;
    return -ENOENT;
  }
  dout(20) << __func__ << " " << soid << " clone_snaps " << p->second
	   << " contains " << oid.snap << " -- HIT " << obc->obs << dendl;
  *pobc = obc;
  return 0;
}

// 对象上下文销毁时释放其共享快照集引用。
void PrimaryLogPG::object_context_destructor_callback(ObjectContext *obc)
{
  if (obc->ssc)
    put_snapset_context(obc->ssc);
}

// 从对象标志重建分类计数，克隆容量按独占区间统计。
void PrimaryLogPG::add_object_context_to_pg_stat(ObjectContextRef obc, pg_stat_t *pgstat)
{
  object_info_t& oi = obc->obs.oi;

  dout(10) << __func__ << " " << oi.soid << dendl;
  ceph_assert(!oi.soid.is_snapdir());

  object_stat_sum_t stat;
  stat.num_objects++;
  if (oi.is_dirty())
    stat.num_objects_dirty++;
  if (oi.is_whiteout())
    stat.num_whiteouts++;
  if (oi.is_omap())
    stat.num_objects_omap++;
  if (oi.is_cache_pinned())
    stat.num_objects_pinned++;
  if (oi.has_manifest())
    stat.num_objects_manifest++;

  if (oi.soid.is_snap()) {
    stat.num_object_clones++;

    // 计算独占字节前必须能查到克隆间的共享范围。
    if (!obc->ssc)
      obc->ssc = get_snapset_context(oi.soid, false);
    ceph_assert(obc->ssc);
    stat.num_bytes += obc->ssc->snapset.get_clone_bytes(oi.soid.snap);
  } else {
    stat.num_bytes += oi.size;
  }

  // add it in
  pgstat->stats.sum.add(stat);
}

// 按实际阻塞对象取出请求，投递完毕后移除等待项。
void PrimaryLogPG::requeue_op_blocked_by_object(const hobject_t &soid) {
  map<hobject_t, list<OpRequestRef>>::iterator p = waiting_for_blocked_object.find(soid);
  if (p != waiting_for_blocked_object.end()) {
    list<OpRequestRef>& ls = p->second;
    dout(10) << __func__ << " " << soid << " requeuing " << ls.size() << " requests" << dendl;
    requeue_ops(ls, OpWaitingList::BLOCKED_OBJECT);
    waiting_for_blocked_object.erase(p);
  }
}

// 对象解除阻塞还可能同时放行回滚所依赖的头对象。
void PrimaryLogPG::kick_object_context_blocked(ObjectContextRef obc)
{
  const hobject_t& soid = obc->obs.oi.soid;
  // 仍有其他阻塞来源时不能提前唤醒。
  if (obc->is_blocked()) {
    dout(10) << __func__ << " " << soid << " still blocked" << dendl;
    return;
  }

  requeue_op_blocked_by_object(soid);

  map<hobject_t, ObjectContextRef>::iterator i =
    objects_blocked_on_snap_promotion.find(obc->obs.oi.soid.get_head());
  // 若此前为快照提升阻塞了头对象，配对解阻并重排等待写。
  if (i != objects_blocked_on_snap_promotion.end()) {
    ceph_assert(i->second == obc);
    ObjectContextRef head_obc = get_object_context(i->first, false);
    head_obc->stop_block();
    // kick blocked ops (head)
    requeue_op_blocked_by_object(i->first);
    objects_blocked_on_snap_promotion.erase(i);
  }

  // 清洗等待标志只消费一次，区间仍活动时才安排继续。
  if (obc->requeue_scrub_on_unblock) {

    obc->requeue_scrub_on_unblock = false;

    dout(20) << __func__ << " requeuing if still active: " << (is_active() ? "yes" : "no") << dendl;

    // only requeue if we are still active: we may be unblocking
    // because we are resetting for a new peering interval
    if (is_active()) {
      osd->queue_scrub_unblocking(this, is_scrub_blocking_ops());
    }
  }
}

// 头对象和克隆按同一个快照目录键共享快照集。
SnapSetContext *PrimaryLogPG::get_snapset_context(
  const hobject_t& oid,
  bool can_create,
  const map<string, bufferlist, less<>> *attrs,
  bool oid_existed)
{
  // 在同一把锁内查表、登记并增加引用，避免与最后一次释放交错。
  std::lock_guard l(snapset_contexts_lock);
  SnapSetContext *ssc;
  map<hobject_t, SnapSetContext*>::iterator p = snapset_contexts.find(
    oid.get_snapdir());
  if (p != snapset_contexts.end()) {
    // 已有占位仅在允许创建时可返回给调用者。
    if (can_create || p->second->exists) {
      ssc = p->second;
    } else {
      return NULL;
    }
  } else {
    bufferlist bv;
    if (!attrs) {
      int r = -ENOENT;
      // 仅在头可能存在时才从头属性读取快照集。
      if (!(oid.is_head() && !oid_existed)) {
	r = pgbackend->objects_get_attr(oid.get_head(), SS_ATTR, &bv);
      }
      if (r < 0 && !can_create)
	return NULL;
    } else {
      auto it_ss = attrs->find(SS_ATTR);
      ceph_assert(it_ss != attrs->end());
      bv = it_ss->second;
    }
    ssc = new SnapSetContext(oid.get_snapdir());
    // 持锁期间使用内部登记接口，避免重复取得注册表锁。
    _register_snapset_context(ssc);
    // 非空属性解码成功才标为存在，空值保留为待创建状态。
    if (bv.length()) {
      bufferlist::const_iterator bvp = bv.begin();
      try {
	ssc->snapset.decode(bvp);
      } catch (const ceph::buffer::error& e) {
        dout(0) << __func__ << " Can't decode snapset: " << e.what() << dendl;
	return NULL;
      }
      ssc->exists = true;
    } else {
      ssc->exists = false;
    }
  }
  ceph_assert(ssc);
  // 返回前为调用者增加一份引用。
  ssc->ref++;
  return ssc;
}

// 在注册表锁内归还快照集，防止新查找拿到正在析构的指针。
void PrimaryLogPG::put_snapset_context(SnapSetContext *ssc)
{
  std::lock_guard l(snapset_contexts_lock);
  --ssc->ref;
  // 最后一个使用者先移除已登记的索引，再删除实例。
  if (ssc->ref == 0) {
    if (ssc->registered)
      snapset_contexts.erase(ssc->oid);
    delete ssc;
  }
}

/*
 * Return values:
 *  NONE  - didn't pull anything
 *  YES   - pulled what the caller wanted
 *  HEAD  - needed to pull head first
 */
// 区分本轮未启动、只启动了头恢复以及已启动目标恢复。
enum { PULL_NONE, PULL_HEAD, PULL_YES };

// 按权威状态选择恢复删除、先拉头对象或直接拉取数据。
int PrimaryLogPG::recover_missing(
  const hobject_t &soid, eversion_t v,
  int priority,
  PGBackend::RecoveryHandle *h)
{
  dout(10) << fmt::format(
		  "{} sar: {}", __func__,
		  m_scrubber->is_after_repair_required())
	   << dendl;

  // 找不到任何已知来源时不登记虚假的在途恢复。
  if (recovery_state.get_missing_loc().is_unfound(soid)) {
    dout(7) << __func__ << " " << soid
	    << " v " << v
	    << " but it is unfound" << dendl;
    return PULL_NONE;
  }

  // 权威状态为删除时先清除本地残留，回调再检查其他分片。
  if (recovery_state.get_missing_loc().is_deleted(soid)) {
    start_recovery_op(soid);
    ceph_assert(!recovering.count(soid));
    recovering.insert(make_pair(soid, ObjectContextRef()));
    epoch_t cur_epoch = get_osdmap_epoch();
    remove_missing_object(soid, v, new LambdaContext(
     [=, this](int) {
       // 回调持锁复查纪元，重置后不继续旧删除流程。
       std::scoped_lock locker{*this};
       if (!pg_has_reset_since(cur_epoch)) {
	 bool object_missing = false;
	 for (const auto& shard : get_acting_recovery_backfill()) {
	   if (shard == pg_whoami)
	     continue;
	   if (recovery_state.get_peer_missing(shard).is_missing(soid)) {
	     dout(20) << __func__ << ": soid " << soid << " needs to be deleted from replica " << shard << dendl;
	     object_missing = true;
	     break;
	   }
	 }
	 // 无其他缺失分片即可结束，否则还要向缺失目标传播删除。
	 if (!object_missing) {
	   object_stat_sum_t stat_diff;
	   stat_diff.num_objects_recovered = 1;
	   if (m_scrubber->is_after_repair_required())
	     stat_diff.num_objects_repaired = 1;
	   on_global_recover(soid, stat_diff, true);
	 } else {
	   auto recovery_handle = pgbackend->open_recovery_op();
	   pgbackend->recover_delete_object(soid, v, recovery_handle);
	   pgbackend->run_recovery_op(recovery_handle, priority);
	 }
       }
     }));
    return PULL_YES;
  }

  // is this a snapped object?  if so, consult the snapset.. we may not need the entire object!
  ObjectContextRef obc;
  ObjectContextRef head_obc;
  if (soid.snap && soid.snap < CEPH_NOSNAP) {
    // do we have the head?
    hobject_t head = soid.get_head();
    // 克隆依赖头的快照集，头缺失时优先恢复头。
    if (recovery_state.get_pg_log().get_missing().is_missing(head)) {
      if (recovering.count(head)) {
	dout(10) << " missing but already recovering head " << head << dendl;
	return PULL_NONE;
      } else {
	int r = recover_missing(
	  head, recovery_state.get_pg_log().get_missing().get_items().find(head)->second.need, priority,
	  h);
	// 返回单独的状态告知调度方本轮只发起了前置恢复。
	if (r != PULL_NONE)
	  return PULL_HEAD;
	return PULL_NONE;
      }
    }
    head_obc = get_object_context(
      head,
      false,
      0);
    ceph_assert(head_obc);
  }
  // 先登记在途对象再交给后端，避免并发恢复同一目标。
  start_recovery_op(soid);
  ceph_assert(!recovering.count(soid));
  recovering.insert(make_pair(soid, obc));
  int r = pgbackend->recover_object(
    soid,
    v,
    head_obc,
    obc,
    h);
  // This is only a pull which shouldn't return an error
  ceph_assert(r >= 0);
  return PULL_YES;
}

// 删除本地残留和更新恢复状态分两次存储事务完成。
void PrimaryLogPG::remove_missing_object(const hobject_t &soid,
					 eversion_t v, Context *on_complete)
{
  dout(20) << __func__ << " " << soid << " " << v << dendl;
  ceph_assert(on_complete != nullptr);
  // delete locally
  ObjectStore::Transaction t;
  // 删除实体时一并移除快照映射。
  remove_snap_mapped_object(t, soid);

  ObjectRecoveryInfo recovery_info;
  recovery_info.soid = soid;
  recovery_info.version = v;

  epoch_t cur_epoch = get_osdmap_epoch();
  t.register_on_complete(new LambdaContext(
     [=, this](int) {
       std::unique_lock locker{*this};
       // 在 PG 锁内确认仍处于原区间才登记本地恢复。
       if (!pg_has_reset_since(cur_epoch)) {
	 ObjectStore::Transaction t2;
	 on_local_recover(soid, recovery_info, ObjectContextRef(), true, &t2);
	 // 外层回调要等第二笔事务完成才能继续。
	 t2.register_on_complete(on_complete);
	 int r = osd->store->queue_transaction(ch, std::move(t2), nullptr);
	 ceph_assert(r == 0);
	 locker.unlock();
       } else {
	 // 区间已变时先解锁再通知重试，允许回调自行取锁。
	 locker.unlock();
	 on_complete->complete(-EAGAIN);
       }
     }));
  int r = osd->store->queue_transaction(ch, std::move(t), nullptr);
  ceph_assert(r == 0);
}

// 从等待表移出整组回调再逐个执行，允许回调重新登记。
void PrimaryLogPG::finish_degraded_object(const hobject_t oid)
{
  dout(10) << __func__ << " " << oid << dendl;
  if (callbacks_for_degraded_object.count(oid)) {
    list<Context*> contexts;
    contexts.swap(callbacks_for_degraded_object[oid]);
    callbacks_for_degraded_object.erase(oid);
    for (list<Context*>::iterator i = contexts.begin();
	 i != contexts.end();
	 ++i) {
      (*i)->complete(0);
    }
  }
  map<hobject_t, snapid_t>::iterator i = objects_blocked_on_degraded_snap.find(
    oid.get_head());
  // 只有解除的确实是所等克隆时才清除头对象的退化依赖。
  if (i != objects_blocked_on_degraded_snap.end() &&
      i->second == oid.snap)
    objects_blocked_on_degraded_snap.erase(i);
}

// 不可读快照恢复后按头对象和快照号同时匹配解除阻塞。
void PrimaryLogPG::finish_unreadable_object(const hobject_t oid)
{
  dout(10) << __func__ << " " << oid << dendl;
  map<hobject_t, snapid_t>::iterator i = objects_blocked_on_unreadable_snap.find(
    oid.get_head());
  if (i != objects_blocked_on_unreadable_snap.end() &&
      i->second == oid.snap)
    objects_blocked_on_unreadable_snap.erase(i);
}

// 在 PG 锁内排除旧区间回调，再推进恢复的持久化位置。
void PrimaryLogPG::_committed_pushed_object(
  epoch_t epoch, eversion_t last_complete)
{
  std::scoped_lock locker{*this};
  if (!pg_has_reset_since(epoch)) {
    recovery_state.recovery_committed_to(last_complete);
  } else {
    dout(10) << __func__
	     << " pg has changed, not touching last_complete_ondisk" << dendl;
  }
}

// 本地应用一笔恢复事务后扣减在途推送数。
void PrimaryLogPG::_applied_recovered_object(ObjectContextRef obc)
{
  dout(20) << __func__ << dendl;
  if (obc) {
    dout(20) << "obc = " << *obc << dendl;
  }
  ceph_assert(active_pushes >= 1);
  --active_pushes;

  // requeue an active chunky scrub waiting on recovery ops
  // 最后一笔应用完成且 PG 未删除时才唤醒等待中的清洗。
  if (!recovery_state.is_deleting() && active_pushes == 0 &&
      is_scrub_active()) {

    osd->queue_scrub_pushes_update(this, is_scrub_blocking_ops());
  }
}

// 副本也要等推送全部应用后再按副本优先级继续清洗。
void PrimaryLogPG::_applied_recovered_object_replica()
{
  dout(20) << __func__ << dendl;
  ceph_assert(active_pushes >= 1);
  --active_pushes;

  // requeue an active scrub waiting on recovery ops
  if (!recovery_state.is_deleting() && active_pushes == 0 &&
      is_scrub_active()) {

    osd->queue_scrub_replica_pushes(this, m_scrubber->replica_op_priority());
  }
}

// 恢复数据源失败时撤销本轮占位并重新标记不可信的来源。
void PrimaryLogPG::on_failed_pull(
  const set<pg_shard_t> &from,
  const hobject_t &soid,
  const eversion_t &v)
{
  dout(20) << __func__ << ": " << soid << dendl;
  ceph_assert(recovering.count(soid));
  auto obc = recovering[soid];
  if (obc) {
    list<OpRequestRef> blocked_ops;
    // 先归还恢复读锁并重排冲突请求，避免失败后永久挡住写。
    obc->drop_recovery_read(&blocked_ops);
    requeue_ops(blocked_ops, OpWaitingList::OBJECT_LOCK);
  }
  recovering.erase(soid);
  // 逐个将远端失败来源列为缺失，本地失败单独处理。
  for (auto&& i : from) {
    if (i != pg_whoami) { // we'll get it below in primary_error
      recovery_state.force_object_missing(i, soid, v);
    }
  }

  dout(0) << __func__ << " " << soid << " from shard " << from
	  << ", reps on " << recovery_state.get_missing_loc().get_locations(soid)
	  << " unfound? " << recovery_state.get_missing_loc().is_unfound(soid)
	  << dendl;
  finish_recovery_op(soid);  // close out this attempt,
  finish_degraded_object(soid);

  // 若本地也是失败源，重新确认是否还有其他来源并撤销回填标记。
  if (from.count(pg_whoami)) {
    dout(0) << " primary missing oid " << soid << " version " << v << dendl;
    primary_error(soid, v);
    backfills_in_flight.erase(soid);
  }
}

// 从本地和各对端缺失记录中选取仍持有的最新版本。
eversion_t PrimaryLogPG::pick_newest_available(const hobject_t& oid)
{
  eversion_t v;
  pg_missing_item pmi;
  bool is_missing = recovery_state.get_pg_log().get_missing().is_missing(oid, &pmi);
  ceph_assert(is_missing);
  v = pmi.have;
  dout(10) << "pick_newest_available " << oid << " " << v << " on osd." << osd->whoami << " (local)" << dendl;

  ceph_assert(!get_acting_recovery_backfill().empty());
  for (set<pg_shard_t>::iterator i = get_acting_recovery_backfill().begin();
       i != get_acting_recovery_backfill().end();
       ++i) {
    if (*i == get_primary()) continue;
    pg_shard_t peer = *i;
    if (!recovery_state.get_peer_missing(peer).is_missing(oid)) {
      continue;
    }
    // 比较的是实际持有版本，不能拿缺失项要求的版本充当回退内容。
    eversion_t h = recovery_state.get_peer_missing(peer).get_items().at(oid).have;
    dout(10) << "pick_newest_available " << oid << " " << h << " on osd." << peer << dendl;
    if (h > v)
      v = h;
  }

  dout(10) << "pick_newest_available " << oid << " " << v << " (newest)" << dendl;
  return v;
}

// 副本把主分片发来的日志及缺失变更写入本地事务。
void PrimaryLogPG::do_update_log_missing(OpRequestRef &op)
{
  const MOSDPGUpdateLogMissing *m = static_cast<const MOSDPGUpdateLogMissing*>(
    op->get_req());
  ceph_assert(m->get_type() == MSG_OSD_PG_UPDATE_LOG_MISSING);
  ObjectStore::Transaction t;
  std::optional<eversion_t> op_trim_to, op_pg_committed_to;
  // 零版本表示消息没有提供相应的裁剪或提交边界。
  if (m->pg_trim_to != eversion_t())
    op_trim_to = m->pg_trim_to;
  if (m->pg_committed_to != eversion_t())
    op_pg_committed_to = m->pg_committed_to;

  dout(20) << __func__
	   << " op_trim_to = " << op_trim_to << " op_pg_committed_to = "
	   << op_pg_committed_to << dendl;

  recovery_state.append_log_entries_update_missing(
    m->entries, t, op_trim_to, op_pg_committed_to);
  // 记住本次更新覆盖的完整位置，回包不能冒用后续事务的进度。
  eversion_t new_lcod = info.last_complete;

  Context *complete = new LambdaContext(
    [=, this](int) {
      const MOSDPGUpdateLogMissing *msg = static_cast<const MOSDPGUpdateLogMissing*>(
	op->get_req());
      // 重新持有 PG 锁并检查纪元，重置后不向旧主分片确认。
      std::scoped_lock locker{*this};
      if (!pg_has_reset_since(msg->get_epoch())) {
	update_last_complete_ondisk(new_lcod);
	// 回复沿用原复制编号并带回本地持久化进度。
	MOSDPGUpdateLogMissingReply *reply =
	  new MOSDPGUpdateLogMissingReply(
	    spg_t(info.pgid.pgid, primary_shard().shard),
	    pg_whoami.shard,
	    msg->get_epoch(),
	    msg->min_epoch,
	    msg->get_tid(),
	    new_lcod);
	reply->set_priority(CEPH_MSG_PRIO_HIGH);
	msg->get_connection()->send_message(reply);
      }
    });

  // 新协议在提交时应答，旧纠删码路径还要等待完整完成通知。
  if (get_osdmap()->require_osd_release >= ceph_release_t::kraken) {
    t.register_on_commit(complete);
  } else {
    /* Hack to work around the fact that ReplicatedBackend sends
     * ack+commit if commit happens first
     *
     * This behavior is no longer necessary, but we preserve it so old
     * primaries can keep their repops in order */
    if (pool.info.is_erasure()) {
      t.register_on_complete(complete);
    } else {
      t.register_on_commit(complete);
    }
  }
  int tr = osd->store->queue_transaction(
    ch,
    std::move(t),
    nullptr);
  ceph_assert(tr == 0);
  // 本地应用通知与发往主分片的提交确认分开。
  op_applied(info.last_update);
}

// 主分片按复制编号和发送分片核销日志更新确认。
void PrimaryLogPG::do_update_log_missing_reply(OpRequestRef &op)
{
  const MOSDPGUpdateLogMissingReply *m =
    static_cast<const MOSDPGUpdateLogMissingReply*>(
    op->get_req());
  dout(20) << __func__ << " got reply from "
	   << m->get_from() << dendl;

  auto it = log_entry_update_waiting_on.find(m->get_tid());
  if (it != log_entry_update_waiting_on.end()) {
    // 每个等待分片只能确认一次，重复来源走异常分支。
    if (it->second.waiting_on.count(m->get_from())) {
      it->second.waiting_on.erase(m->get_from());
      // 非零的完整位置才可用于更新对端持久化进度。
      if (m->last_complete_ondisk != eversion_t()) {
	update_peer_last_complete_ondisk(m->get_from(), m->last_complete_ondisk);
      }
    } else {
      osd->clog->error()
	<< info.pgid << " got reply "
	<< *m << " from shard we are not waiting for "
	<< m->get_from();
    }

    // 若最后到达的是远端确认，就由此结束整批复制。
    if (it->second.waiting_on.empty()) {
      repop_all_committed(it->second.repop.get());
      log_entry_update_waiting_on.erase(it);
    }
  } else {
    osd->clog->error()
      << info.pgid << " got reply "
      << *m << " on unknown tid " << m->get_tid();
  }
}

/* Mark all unfound objects as lost.
 */
// 对确认无法找到的对象生成版本化回退或删除记录。
void PrimaryLogPG::mark_all_unfound_lost(
  int what,
  asok_finisher on_finish)
{
  dout(3) << __func__ << " " << pg_log_entry_t::get_op_name(what) << dendl;
  list<hobject_t> oids;

  dout(30) << __func__ << ": log before:\n";
  recovery_state.get_pg_log().get_log().print(*_dout);
  *_dout << dendl;

  mempool::osd_pglog::list<pg_log_entry_t> log_entries;

  utime_t mtime = ceph_clock_now();
  map<hobject_t, pg_missing_item>::const_iterator m =
    recovery_state.get_missing_loc().get_needs_recovery().begin();
  map<hobject_t, pg_missing_item>::const_iterator mend =
    recovery_state.get_missing_loc().get_needs_recovery().end();

  ObcLockManager manager;
  eversion_t v = get_next_version();
  v.epoch = get_osdmap_epoch();
  uint64_t num_unfound = recovery_state.get_missing_loc().num_unfound();
  while (m != mend) {
    const hobject_t &oid(m->first);
    // 仅处理没有已知来源的缺失项，仍可恢复的对象留给恢复路径。
    if (!recovery_state.get_missing_loc().is_unfound(oid)) {
      // We only care about unfound objects
      ++m;
      continue;
    }

    ObjectContextRef obc;
    eversion_t prev;

    switch (what) {
    case pg_log_entry_t::LOST_MARK:
      ceph_abort_msg("actually, not implemented yet!");
      break;

    case pg_log_entry_t::LOST_REVERT:
      // 优先查找可用的最新旧版本，用新日志位置记录回退目标。
      prev = pick_newest_available(oid);
      if (prev > eversion_t()) {
	// log it
	pg_log_entry_t e(
	  pg_log_entry_t::LOST_REVERT, oid, v,
	  m->second.need, 0, osd_reqid_t(), mtime, 0);
	e.reverting_to = prev;
	e.mark_unrollbackable();
	log_entries.push_back(e);
	dout(10) << e << dendl;

	// we are now missing the new version; recovery code will sort it out.
	++v.version;
	++m;
	break;
      }

    // 找不到可回退版本时继续按丢失删除处理。
    case pg_log_entry_t::LOST_DELETE:
      {
	pg_log_entry_t e(pg_log_entry_t::LOST_DELETE, oid, v, m->second.need,
			 0, osd_reqid_t(), mtime, 0);
	if (get_osdmap()->require_osd_release >= ceph_release_t::jewel) {
	  if (pool.info.require_rollback()) {
	    e.mod_desc.try_rmobject(v.version);
	  } else {
	    e.mark_unrollbackable();
	  }
	} // otherwise, just do what we used to do
	dout(10) << e << dendl;
	log_entries.push_back(e);
        oids.push_back(oid);

	// If context found mark object as deleted in case
	// of racing with new creation.  This can happen if
	// object lost and EIO at primary.
	// 缓存中若仍有上下文先标为不存在，避免重新创建时沿用旧对象。
	obc = object_contexts.lookup(oid);
	if (obc)
	  obc->obs.exists = false;

	++v.version;
	++m;
      }
      break;

    default:
      ceph_abort();
    }
  }

  // 丢失处置后原对象统计可能失真，标记需要重新核算。
  recovery_state.update_stats(
    [](auto &history, auto &stats) {
      stats.stats_invalid = true;
      return false;
    });

  // 把锁管理器随丢失处置日志交给复制队列，成功后再按受阻阶段重新调度。
  submit_log_entries(
    log_entries,
    std::move(manager),
    std::optional<std::function<void(void)> >(
      [this, oids, num_unfound, on_finish]() {
	if (recovery_state.perform_deletes_during_peering()) {
	  for (auto oid : oids) {
	    // clear old locations - merge_new_log_entries will have
	    // handled rebuilding missing_loc for each of these
	    // objects if we have the RECOVERY_DELETES flag
	    recovery_state.object_recovered(oid, object_stat_sum_t());
	  }
	}

	if (is_recovery_unfound()) {
	  queue_peering_event(
	    PGPeeringEventRef(
	      std::make_shared<PGPeeringEvent>(
	      get_osdmap_epoch(),
	      get_osdmap_epoch(),
	      PeeringState::DoRecovery())));
	} else if (is_backfill_unfound()) {
	  queue_peering_event(
	    PGPeeringEventRef(
	      std::make_shared<PGPeeringEvent>(
	      get_osdmap_epoch(),
	      get_osdmap_epoch(),
	      PeeringState::RequestBackfill())));
	} else if (is_migration_unfound()) {
	  queue_peering_event(
	    PGPeeringEventRef(
	      std::make_shared<PGPeeringEvent>(
	      get_osdmap_epoch(),
	      get_osdmap_epoch(),
	      PeeringState::DoPoolMigration())));
	} else {
	  queue_recovery();
	}

	stringstream ss;
	ss << "pg has " << num_unfound
	   << " objects unfound and apparently lost marking";
	string rs = ss.str();
	dout(0) << "do_command r=" << 0 << " " << rs << dendl;
	osd->clog->info() << rs;
	bufferlist empty;
	on_finish(0, rs, empty);
      }),
    OpRequestRef());
}

// 分裂前要求复制队列已经清空，不能把旧复制跨分片移交。
void PrimaryLogPG::_split_into(pg_t child_pgid, PG *child, unsigned split_bits)
{
  ceph_assert(repop_queue.empty());
}

/*
 * pg status change notification
 */

// 切换区间或关闭时按原顺序撤销在途复制，按需收集重试请求。
void PrimaryLogPG::apply_and_flush_repops(bool requeue)
{
  list<OpRequestRef> rq;

  // apply all repops
  while (!repop_queue.empty()) {
    RepGather *repop = repop_queue.front();
    repop_queue.pop_front();
    dout(10) << " canceling repop tid " << repop->rep_tid << dendl;
    // 先标记中止，迟到的后端通知只能更新旧记录自身。
    repop->rep_aborted = true;
    // 清除提交和成功回调，保留最终清理动作以释放资源。
    repop->on_committed.clear();
    repop->on_success.clear();

    if (requeue) {
      // 先保存原请求，内部复制可能没有客户端请求。
      if (repop->op) {
	dout(10) << " requeuing " << *repop->op->get_req() << dendl;
	rq.push_back(repop->op);
	repop->op = OpRequestRef();
      }

      // also requeue any dups, interleaved into position
      // 紧接原请求插入同版本的重试者，保持与下一笔写的相对次序。
      auto p = waiting_for_ondisk.find(repop->v);
      if (p != waiting_for_ondisk.end()) {
	dout(10) << " also requeuing ondisk waiters " << p->second << dendl;
	for (auto& i : p->second) {
	  rq.push_back(std::get<0>(i));
	}
	waiting_for_ondisk.erase(p);
      }
    }

    // 即使取消也要执行最终清理并归还对象锁。
    remove_repop(repop);
  }

  ceph_assert(repop_queue.empty());

  if (requeue) {
    // 整批撤销后再投递，重试会依据新状态重新查重。
    requeue_ops(rq, OpWaitingList::IN_PROGRESS);
    if (!waiting_for_ondisk.empty()) {
      for (auto& i : waiting_for_ondisk) {
        for (auto& j : i.second) {
          derr << __func__ << ": op " << *(std::get<0>(j)->get_req())
               << " waiting on " << i.first << dendl;
        }
      }
      ceph_assert(waiting_for_ondisk.empty());
    }
  }

  // 不重排时也要释放所有重复请求引用。
  waiting_for_ondisk.clear();
}

// 刷新后重排等待者，未完成对等协商或已非主分片时要求旧对象上下文已清空。
void PrimaryLogPG::on_flushed()
{
  requeue_ops(waiting_for_flush, OpWaitingList::FLUSH);
  if (!is_peered() || !is_primary()) {
    pair<hobject_t, ObjectContextRef> i;
    while (object_contexts.get_next(i.first, &i)) {
      derr << __func__ << ": object " << i.first << " obc still alive" << dendl;
    }
    ceph_assert(object_contexts.empty());
  }
}

// PG 删除先撤销在途工作，提交后再启动分批删除。
void PrimaryLogPG::on_removal(ObjectStore::Transaction &t)
{
  dout(10) << __func__ << dendl;

  on_shutdown();

  // starting PG deletion, num_objects can be 1
  // do_delete_work will update num_objects
  t.register_on_commit(new C_DeleteMore(this, get_osdmap_epoch(), 1));
}

// 关闭时逐项释放尚在等待后端读的操作上下文。
void PrimaryLogPG::clear_async_reads()
{
  dout(10) << __func__ << dendl;
  for(auto& i : in_progress_async_reads) {
    dout(10) << "clear ctx: "
             << "OpRequestRef " << i.first
             << " OpContext " << i.second
             << dendl;
    close_op_ctx(i.second);
  }
}

// 清除对象注册表中的缓存引用。
void PrimaryLogPG::clear_cache()
{
  object_contexts.clear();
}

// 关闭时撤销所有异步操作，不再为本 PG 重排客户端请求。
void PrimaryLogPG::on_shutdown()
{
  dout(10) << __func__ << dendl;

  // free a suspended coroutine while the PG is whole, before the backend
  // cancels its reads; the ops it and its queue hold are dropped
  // 在后端取消读之前先拆掉挂起的协程和它的等待队列。
  stop_coroutine();
  waiting_for_coro_op.clear();
  active_coro_op = nullptr;

  if (recovery_queued) {
    recovery_queued = false;
    osd->clear_queued_recovery(this);
  }

  m_scrubber->on_new_interval();

  vector<ceph_tid_t> tids;
  // 各类操作先在本地撤销登记，再统一取消收集到的远端编号。
  cancel_copy_ops(false, &tids);
  cancel_flush_ops(false, &tids);
  cancel_proxy_ops(false, &tids);
  cancel_manifest_ops(false, &tids);
  cancel_cls_gather_ops(false, &tids);
  cancel_pool_migration_copy_ops(&tids);
  osd->objecter->op_cancel(tids, -ECANCELED);

  cancel_pool_migration_reservation_op();

  // 清理复制队列和独立日志确认，不发送旧阶段成功通知。
  apply_and_flush_repops(false);
  cancel_log_updates();
  // we must remove PGRefs, so do this this prior to release_backoffs() callers
  clear_backoffs();
  // clean up snap trim references
  snap_trimmer_machine.process_event(Reset());

  pgbackend->on_change();

  context_registry_on_change();
  object_contexts.clear();

  clear_async_reads();

  osd->remote_reserver.cancel_reservation(info.pgid);
  osd->local_reserver.cancel_reservation(info.pgid);

  clear_primary_state();
  cancel_recovery();

  if (is_primary()) {
    osd->clear_ready_to_merge(this);
  }
}

/**
 * Calculate the next object to be migrated. Objects are migrated in
 * order of ascending hash (hobject). If start is std::nullopt then
 * find the object with the lowest hash, otherwise find the next
 * object after start. Migration only runs after backfill and
 * recovery have completed, but it can be necessary to set the
 * migration watermark while these are running so pending updates
 * in the missing list need to be considered.
 */
// 按对象顺序归并迁移扫描结果与仍需恢复的缺失对象。
hobject_t PrimaryLogPG::next_pool_migration(std::optional<hobject_t> start)
{
  hobject_t current;
  if (start) {
    current = *start;
  }
  hobject_t end = pool_migration_info.end;
  auto missing_iter_end = recovery_state.get_pg_log().get_missing().get_items().end();
  map<hobject_t, eversion_t> *sentries = &pool_migration_info.objects;

  // Find the lowest object in the PG searching both the object store and the
  // missing list
  while (true) {
    map<hobject_t, pg_missing_item>::const_iterator missing_iter =
      recovery_state.get_pg_log().get_missing().get_items().lower_bound(current);
    map<hobject_t, eversion_t>::const_iterator current_iter =
      sentries->upper_bound(current);

    bool at_end = false;
    if (current_iter == sentries->end()) {
      current = end;
      at_end = true;
    } else {
      current = current_iter->first;
    }

    // 本地扫描看不到缺失实体，必须先返回排在前面的非删除缺失项。
    while ((missing_iter != missing_iter_end) &&
	   (missing_iter->first < current)) {
      if (!recovery_state.get_missing_loc().is_deleted(missing_iter->first)) {
        // Earliest object in the PG is on the missing list but not
        // in the object store
        return missing_iter->first;
      }
      // Missing list object has been deleted, find the next object
      // on the missing list
      ++missing_iter;
    }

    if (at_end) {
      break;
    }

    if ((missing_iter != missing_iter_end) &&
        (missing_iter->first == current)) {
      if (!recovery_state.get_missing_loc().is_deleted(missing_iter->first)) {
        // Object in object store is out of date, but not pending a delete.
        // Found the lowest object
        break;
      }
      // Object is going to be deleted, find the next object
    } else {
      // Found the lowest object
      break;
    }
  }

  dout(20) << __func__ << " found lowest object: " << current << dendl;
  return current;
}

// 判断本批删除是否覆盖迁移水位，只有越过连续删除范围才推进。
std::optional<hobject_t> PrimaryLogPG::consider_updating_migration_watermark(
  std::set<hobject_t> &deleted,
  const eversion_t &version)
{
  if (deleted.contains(pool_migration_watermark)) {
    hobject_t current(pool_migration_watermark);
    // The watermark moves at submit time. Remember where it was until this
    // delete commits on every shard; see do_op().
    pool_migration_uncommitted_watermarks.emplace(version, current);
    do {
      update_range(&pool_migration_info, nullptr);
      dout(20) << __func__ << " deleting object " << current << dendl;
      current = next_pool_migration(current);
    } while (deleted.contains(current));
    dout(20) << __func__ << " new pool migration watermark will be " << current << dendl;
    return current;
  }
  return {};
}

// 激活提交后恢复等待请求并重建本区间的迁移起点。
void PrimaryLogPG::_on_activate_committed(HBHandle *handle)
{
  // waiters
  // 仍需刷新时不能直接放行等待对等协商的请求。
  if (!recovery_state.needs_flush()) {
    requeue_ops(waiting_for_peered, OpWaitingList::PEERED);
  } else if (!waiting_for_peered.empty()) {
    dout(10) << __func__ << " flushes in progress, moving "
	     << waiting_for_peered.size()
	     << " items to waiting_for_flush"
	     << dendl;
    ceph_assert(waiting_for_flush.empty());
    waiting_for_flush.swap(waiting_for_peered);
  }

  // If migration copy-from ops from the previous interval are still draining
  // (any active quiesce), re-initialise the migration interval but keep
  // pool_migrations_in_flight intact so the outstanding ops can drain.
  // recover_pool_migration() stays blocked while quiescing, so no new copy
  // work or reservation request happens until the drain completes.
  // handle_pool_migration_quiesce_complete() will resume or suspend migration.
  if (pool_migration_quiesce_reason != PoolMigrationQuiesceReason::NONE) {
    dout(10) << __func__ << " quiesce active (reason "
             << (int)pool_migration_quiesce_reason << "), preserving "
             << pool_migrations_in_flight.size()
             << " in-flight migration(s) while re-initialising interval" << dendl;
  } else {
    pool_migrations_in_flight.clear();
    pool_migration_head_copy_in_flight.clear();
  }
  pool_migration_clones_in_flight.clear();
  new_pool_migration_interval_in_flight = false;

  // 迁移中的 PG 先扫描本地对象，再补入扫描范围内的缺失记录。
  if (pool.info.is_pg_migrating(info.pgid.pgid)) {
    pool_migration_info.reset(hobject_t());
    pool_migration_info.version = info.last_update;
    scan_range_migration(
      cct->_conf->osd_backfill_scan_min,
      cct->_conf->osd_backfill_scan_max,
      &pool_migration_info,
      handle,
      hobject_t());

    // Missing objects are not in the object store, so scan_range_migration
    // does not find them. If we only used the scan result for the interval,
    // next_pool_migration() would skip any missing objects. Merge every
    // non-deleted missing object within the scan boundary into
    // pool_migration_info.objects now. Missing objects beyond end are excluded.
    // Recovery always completes before migration work begins,
    // so any missing objects beyond end will have been
    // recovered and will be in the object store by the time
    // update_range() rescans from the watermark.
    // pool_migration_info.begin is corrected after the loop using
    // earliest_pool_migration(), which accounts for missing objects
    // and deletions.
    // Also remove any objects that are pending deletion that
    // scan_range_migration has already inserted into pool_migration_info.objects
    for (const auto &[hoid, item] :
         recovery_state.get_pg_log().get_missing().get_items()) {
      if (hoid >= pool_migration_info.end) {
        break;
      }
      if (recovery_state.get_missing_loc().is_deleted(hoid)) {
        // Object is pending deletion - remove it from objects
        dout(20) << __func__ << " removing pending-delete object " << hoid
                 << " from pool_migration_info" << dendl;
        pool_migration_info.objects.erase(hoid);
      } else {
        dout(20) << __func__ << " merging missing object " << hoid
                 << " into pool_migration_info" << dendl;
        pool_migration_info.objects.insert({hoid, item.need});
      }
    }

    hobject_t earliest = earliest_pool_migration();
    pool_migration_info.begin = earliest;
    update_migration_watermark(earliest);
    dout(10) << __func__ << " pool_migration_info.begin=" << pool_migration_info.begin
             << " pool_migration_watermark=" << pool_migration_watermark << dendl;
    if (is_primary()) {
      ceph_assert(pool_migration_info.begin == pool_migration_watermark);
    }
    new_pool_migration_interval = true;
  // 已完成迁移用最大对象标识表示全范围已转移。
  } else if (pool.info.has_pg_migrated(info.pgid.pgid)) {
    update_migration_watermark(hobject_t::get_max());
  } else {
    update_migration_watermark(hobject_t());
  }
  last_pool_migration_started = pool_migration_watermark;

  // In-flight ops may have drained during teardown (no C_Migrate will fire to
  // end the quiesce), so complete it here now the interval is re-scanned. Not
  // gated on is_primary(): this also runs on a replica, which must clear the
  // quiesce reason rather than leave it pinned.
  if (pool_migration_quiesce_reason != PoolMigrationQuiesceReason::NONE &&
      pool_migrations_in_flight.empty()) {
    dout(10) << __func__ << " quiesce (reason "
             << (int)pool_migration_quiesce_reason
             << ") already drained during teardown, completing" << dendl;
    handle_pool_migration_quiesce_complete();
  }
}

// 非主分片在激活提交后调用共享的等待队列和迁移初始化逻辑。
void PrimaryLogPG::on_activate_committed(HBHandle *handle)
{
  ceph_assert(!is_primary());
  _on_activate_committed(handle);
}

// 激活完成后根据剩余工作依次选择恢复、回填或池迁移。
void PrimaryLogPG::on_activate_complete(HBHandle *handle)
{
  check_local();
  _on_activate_committed(handle);

  // Clear pool migration flag if it's still set but migration was completed
  if (state_test(PG_STATE_MIGRATING) &&
      pool_migration_watermark.is_max() &&
      !needs_pool_migration()) {
    dout(10) << "activate clearing migrating state" << dendl;
    state_clear(PG_STATE_MIGRATING);
  }

  // all clean?
  // 有缺失对象时优先恢复，避免过早宣告全部副本完成。
  if (needs_recovery()) {
    dout(10) << "activate not all replicas are up-to-date, queueing recovery" << dendl;
    queue_peering_event(
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  get_osdmap_epoch(),
	  get_osdmap_epoch(),
	  PeeringState::DoRecovery())));
  } else if (needs_backfill()) {
    dout(10) << "activate queueing backfill" << dendl;
    queue_peering_event(
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  get_osdmap_epoch(),
	  get_osdmap_epoch(),
	  PeeringState::RequestBackfill())));
  } else if (needs_pool_migration()) {
    dout(10) << "activate queueing pool migration" << dendl;
    queue_peering_event(
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  get_osdmap_epoch(),
	  get_osdmap_epoch(),
	  PeeringState::DoPoolMigration())));
  } else {
    dout(10) << "activate all replicas clean, no recovery" << dendl;
    queue_peering_event(
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	  get_osdmap_epoch(),
	  get_osdmap_epoch(),
	  PeeringState::AllReplicasRecovered())));
  }

  publish_stats_to_osd();

  // Complete backfill targets need no backfill
  if (recovery_state.needs_backfill()) {
    last_backfill_started = recovery_state.earliest_backfill();
    new_backfill = true;
    ceph_assert(!last_backfill_started.is_max());
    dout(5) << __func__ << ": bft=" << get_backfill_targets()
	   << " from " << last_backfill_started << dendl;
    for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
	 i != get_backfill_targets().end();
	 ++i) {
      dout(5) << "target shard " << *i
	     << " from " << recovery_state.get_peer_info(*i).last_backfill
	     << dendl;
    }
  }
  hit_set_setup();
  agent_setup();
}

// 停止协程前解除恢复句柄，避免后续读回调重入旧执行栈。
void PrimaryLogPG::stop_coroutine()
{
  if (coro_resumer == nullptr) {
    return;
  }
  dout(20) << __func__ << ": Stopping active coroutine" << dendl;
  // a suspended coroutine is unwound and its stack freed here, on our
  // stack; its pending read completion finds the token gone and skips
  // the resume. The op, which on_change() requeues, keeps no handles
  // into that stack.
  if (active_coro_op) {
    active_coro_op->coro_handles.reset();
  }
  coro_awaits_reads = false;
  coro_resumer = nullptr;
  coro_op_in_flight = false;

  if (active_coro_ctx) {
    dout(20) << __func__ << ": Cleaning up orphaned OpContext from coroutine" << dendl;
    // Remove from in_progress_async_reads if present
    // 活动上下文若也在异步读队列中，先摘除以免重复关闭。
    for (auto it = in_progress_async_reads.begin();
        it != in_progress_async_reads.end(); ++it) {
      if (it->second == active_coro_ctx) {
        in_progress_async_reads.erase(it);
        break;
      }
    }
    // Close the context to release all resources
    // 释放本轮对象锁和事务，原请求由区间切换逻辑决定是否重排。
    close_op_ctx(active_coro_ctx);
    active_coro_ctx = nullptr;
  }
}

// 区间切换时撤销旧异步状态，按当前角色决定哪些请求留在本地重试。
void PrimaryLogPG::on_change(ObjectStore::Transaction &t)
{
  dout(10) << __func__ << dendl;

  // 先拆除协程和它占用的异步读记录，再清理其余读请求。
  stop_coroutine();

  // Check for any in-flight pool migration copy-from ops that we need to quiesce.
  // 仍有迁移在途时先记录暂停原因，等待旧工作退出。
  if (!pool_migrations_in_flight.empty()) {
    // Only set NEW_INTERVAL if not already quiescing (NONE) or already in
    // NEW_INTERVAL quiesce. An in-progress FATAL_ERROR, RETRY_NEEDED or
    // SUSPEND_NEEDED quiesce must be preserved.
    if (pool_migration_quiesce_reason == PoolMigrationQuiesceReason::NONE ||
        pool_migration_quiesce_reason == PoolMigrationQuiesceReason::NEW_INTERVAL) {
      dout(10) << __func__ << " on_change quiescing, " << pool_migrations_in_flight.size()
               << " migrations in flight" << dendl;
      pool_migration_quiesce_reason = PoolMigrationQuiesceReason::NEW_INTERVAL;
      pool_migration_quiesce_error_code = 0;
    } else {
      dout(10) << __func__ << " on_change preserving in-progress quiesce (reason="
               << (int)pool_migration_quiesce_reason << ") while "
               << pool_migrations_in_flight.size() << " migration(s) drain" << dendl;
    }
  } else {
    pool_migration_quiesce_reason = PoolMigrationQuiesceReason::NONE;
    pool_migration_quiesce_error_code = 0;
  }
  pool_migration_resume_pending = false;

  if (hit_set && hit_set->insert_count() == 0) {
    dout(20) << " discarding empty hit_set" << dendl;
    hit_set_clear();
  }

  if (recovery_queued) {
    recovery_queued = false;
    osd->clear_queued_recovery(this);
  }

  // requeue everything in the reverse order they should be
  // reexamined.
  // 按重新检查顺序的逆序投递各等待队列，保持前置条件的先后关系。
  requeue_ops(waiting_for_peered, OpWaitingList::PEERED);
  requeue_ops(waiting_for_flush, OpWaitingList::FLUSH);
  requeue_ops(waiting_for_active, OpWaitingList::ACTIVE);
  requeue_ops(waiting_for_readable, OpWaitingList::READABLE);
  requeue_ops(waiting_for_coro_op, OpWaitingList::CORO);
  requeue_ops(waiting_for_pool_migration_commit,
              OpWaitingList::POOL_MIGRATION_COMMIT);

  vector<ceph_tid_t> tids;
  // 各类取消共用当前主分片身份决定是否重排，并汇总远端事务号。
  cancel_copy_ops(is_primary(), &tids);
  cancel_flush_ops(is_primary(), &tids);
  cancel_proxy_ops(is_primary(), &tids);
  cancel_manifest_ops(is_primary(), &tids);
  cancel_cls_gather_ops(is_primary(), &tids);
  osd->objecter->op_cancel(tids, -ECANCELED);

  // requeue object waiters
  // 解除对象退避并处理等待读取恢复的原请求。
  for (auto& p : waiting_for_unreadable_object) {
    release_backoffs(p.first);
  }
  if (is_primary()) {
    requeue_object_waiters(waiting_for_unreadable_object,
                           OpWaitingList::UNREADABLE_OBJECT);
  } else {
    waiting_for_unreadable_object.clear();
  }
  for (map<hobject_t,list<OpRequestRef>>::iterator p = waiting_for_degraded_object.begin();
       p != waiting_for_degraded_object.end();
       waiting_for_degraded_object.erase(p++)) {
    release_backoffs(p->first);
    if (is_primary())
      requeue_ops(p->second, OpWaitingList::DEGRADED_OBJECT);
    else
      p->second.clear();
    // 退化等待清除时还要完成已登记的延迟回调。
    finish_degraded_object(p->first);
  }

  ceph_assert(waiting_for_scrub.empty());

  for (auto p = waiting_for_blocked_object.begin();
       p != waiting_for_blocked_object.end();
       waiting_for_blocked_object.erase(p++)) {
    if (is_primary())
      requeue_ops(p->second, OpWaitingList::BLOCKED_OBJECT);
    else
      p->second.clear();
  }
  for (auto i = callbacks_for_degraded_object.begin();
       i != callbacks_for_degraded_object.end();
    ) {
    finish_degraded_object((i++)->first);
  }
  ceph_assert(callbacks_for_degraded_object.empty());

  if (is_primary()) {
    requeue_ops(waiting_for_cache_not_full, OpWaitingList::CACHE_NOT_FULL);
  } else {
    waiting_for_cache_not_full.clear();
  }
  objects_blocked_on_cache_full.clear();

  // 逐个关闭旧批次的读上下文，只为当前主分片保留原请求。
  for (list<pair<OpRequestRef, OpContext*> >::iterator i =
         in_progress_async_reads.begin();
       i != in_progress_async_reads.end();
       in_progress_async_reads.erase(i++)) {
    close_op_ctx(i->second);
    if (is_primary())
      requeue_op(i->first, OpWaitingList::IN_PROGRESS);
  }
  
  // 活动协程的请求单独持有，不能随旧协程栈一同遗失。
  if (active_coro_op) {
    if (is_primary()) {
      requeue_op(active_coro_op, OpWaitingList::IN_PROGRESS);
    }
    active_coro_op = nullptr;
  }

  // this will requeue ops we were working on but didn't finish, and
  // any dups
  // 仍为主分片才重排原写及重复请求，随后撤销日志确认索引。
  apply_and_flush_repops(is_primary());
  cancel_log_updates();

  // do this *after* apply_and_flush_repops so that we catch any newly
  // registered watches.
  context_registry_on_change();

  // 清理后端暂存对象，再让后端切换区间。
  pgbackend->on_change_cleanup(&t);
  m_scrubber->cleanup_store(&t);
  pgbackend->on_change();

  // clear snap_trimmer state
  snap_trimmer_machine.process_event(Reset());

  debug_op_order.clear();
  unstable_stats.clear();

  // we don't want to cache object_contexts through the interval change
  // NOTE: we actually assert that all currently live references are dead
  // by the time the flush for the next interval completes.
  object_contexts.clear();

  // should have been cleared above by finishing all of the degraded objects
  ceph_assert(objects_blocked_on_degraded_snap.empty());

  // clear pool migration state
  pool_migration_blocked_writes.clear();
  pool_migration_uncommitted_watermarks.clear();
  dout(20) << __func__ << " on_change, cancelling remote recovery reservation" << dendl;
  cancel_remote_recovery_reservation();
  // Unreserve even if never granted: a target primary reserves its own
  // space part way through WaitRemotePoolMigrationReserved.
  dout(20) << __func__ << " on_change, unreserving recovery space" << dendl;
  unreserve_recovery_space();
  pool_migration_reservations_granted_target = false;
  // Requeue rather than drop the source PGs' reservation requests: a source
  // only resends one when this PG's primary changes.
  for (auto i = pending_pool_migration_reservation_ops.rbegin();
       i != pending_pool_migration_reservation_ops.rend();
       ++i) {
    requeue_op(*i, OpWaitingList::IN_PROGRESS);
  }
  pending_pool_migration_reservation_ops.clear();
  pool_migration_reservations_granted_source = false;
  cancel_pool_migration_reservation_op();
}

// 失去主角色后不再维护本地命中集。
void PrimaryLogPG::plpg_on_role_change()
{
  dout(10) << __func__ << dendl;
  if (get_role() != 0 && hit_set) {
    dout(10) << " clearing hit set" << dendl;
    hit_set_clear();
  }
}

// 池策略改变时重评缓存容量等待者和分层代理配置。
void PrimaryLogPG::plpg_on_pool_change()
{
  dout(10) << __func__ << dendl;
  // requeue cache full waiters just in case the cache_mode is
  // changing away from writeback mode.  note that if we are not
  // active the normal requeuing machinery is sufficient (and properly
  // ordered).
  // 活动池已退出回写模式时不能继续让写请求等待缓存腾空。
  if (is_active() &&
      pool.info.cache_mode != pg_pool_t::CACHEMODE_WRITEBACK &&
      !waiting_for_cache_not_full.empty()) {
    dout(10) << __func__ << " requeuing full waiters (not in writeback) "
	     << dendl;
    requeue_ops(waiting_for_cache_not_full, OpWaitingList::CACHE_NOT_FULL);
    objects_blocked_on_cache_full.clear();
  }
  hit_set_setup();
  agent_setup();
}

// clear state.  called on recovery completion AND cancellation.
// 正常完成和中止恢复都要清理在途标记及恢复读锁。
void PrimaryLogPG::_clear_recovery_state()
{
#ifdef DEBUG_RECOVERY_OIDS
  recovering_oids.clear();
#endif
  dout(15) << __func__ << dendl;

  last_backfill_started = hobject_t();
  set<hobject_t>::iterator i = backfills_in_flight.begin();
  while (i != backfills_in_flight.end()) {
    backfills_in_flight.erase(i++);
  }

  // Preserve in-flight ops for on_change() quiesce drain. Drop any ops from the
  // set that don't have an outstanding C_Migrate or source delete callback,
  // so that we don't stall the quiesce. When the set is empty there is nothing
  // to preserve or clear.
  if (!pool_migrations_in_flight.empty()) {
    for (auto it = pool_migrations_in_flight.begin();
         it != pool_migrations_in_flight.end(); ) {
      auto cit = pool_migration_clones_in_flight.find(*it);
      const bool head_awaiting_clone_copies =
        cit != pool_migration_clones_in_flight.end() && cit->second > 0;
      // 尚有头复制或待删除的迁移对象须按其所处阶段分别收尾。
      if (pool_migration_head_copy_in_flight.count(*it)) {
        // This head's own COPY_HEAD op is still outstanding; its C_Migrate
        // callback will drain it during the quiesce. Keep it.
        ++it;
      } else if (pool_migration_source_delete_pending_lock.count(*it) ||
                 head_awaiting_clone_copies) {
        // A deferred source-delete waiting for a lock/watermark, or a
        // head whose own copy has already completed and is only waiting for its
        // clones to be copied. Drop it.
        dout(10) << __func__ << " dropping deferred migration " << *it
                 << " with no outstanding op from in-flight set" << dendl;
        it = pool_migrations_in_flight.erase(it);
      } else {
        ++it;
      }
    }
    dout(10) << __func__ << " preserving " << pool_migrations_in_flight.size()
             << " in-flight migration(s) with outstanding ops for quiesce drain"
             << dendl;
  }
  pool_migration_clones_in_flight.clear();
  pool_migration_source_delete_pending_lock.clear();

  list<OpRequestRef> blocked_ops;
  for (map<hobject_t, ObjectContextRef>::iterator i = recovering.begin();
       i != recovering.end();
       recovering.erase(i++)) {
    // 恢复未正常结束时也要归还读锁并重排被挡住的请求。
    if (i->second && i->second->rwstate.recovery_read_marker) {
      i->second->drop_recovery_read(&blocked_ops);
      requeue_ops(blocked_ops, OpWaitingList::OBJECT_LOCK);
    }
  }
  ceph_assert(backfills_in_flight.empty());
  pending_backfill_updates.clear();
  ceph_assert(recovering.empty());
  pgbackend->clear_recovery_state();
}

// 取消拉取时释放恢复占用并重新检查受阻对象请求。
void PrimaryLogPG::cancel_pull(const hobject_t &soid)
{
  dout(20) << __func__ << ": " << soid << dendl;
  ceph_assert(recovering.count(soid));
  ObjectContextRef obc = recovering[soid];
  if (obc) {
    list<OpRequestRef> blocked_ops;
    obc->drop_recovery_read(&blocked_ops);
    requeue_ops(blocked_ops, OpWaitingList::OBJECT_LOCK);
  }
  recovering.erase(soid);
  finish_recovery_op(soid);
  release_backoffs(soid);
  if (waiting_for_degraded_object.count(soid)) {
    dout(20) << " kicking degraded waiters on " << soid << dendl;
    requeue_ops(waiting_for_degraded_object[soid],
                OpWaitingList::DEGRADED_OBJECT);
    waiting_for_degraded_object.erase(soid);
  }
  if (waiting_for_unreadable_object.count(soid)) {
    dout(20) << " kicking unreadable waiters on " << soid << dendl;
    requeue_ops(waiting_for_unreadable_object[soid],
                OpWaitingList::UNREADABLE_OBJECT);
    waiting_for_unreadable_object.erase(soid);
  }
  if (is_missing_object(soid))
    recovery_state.set_last_requested(0);
  finish_degraded_object(soid);
  finish_unreadable_object(soid);
}

// 将地图中恢复源的可用性变化交给后端核对。
void PrimaryLogPG::check_recovery_sources(const OSDMapRef& osdmap)
{
  pgbackend->check_recovery_sources(osdmap);
}

// 在本轮预算内调度恢复、回填和迁移，再决定向状态机报告何种进度。
bool PrimaryLogPG::start_recovery_ops(
  uint64_t max,
  ThreadPool::TPHandle &handle,
  uint64_t *ops_started)
{
  uint64_t& started = *ops_started;
  started = 0;
  bool work_in_progress = false;
  bool recovery_started = false;
  ceph_assert(is_primary());
  ceph_assert(is_peered());
  ceph_assert(!recovery_state.is_deleting());

  ceph_assert(recovery_queued);
  recovery_queued = false;

  if (!state_test(PG_STATE_RECOVERING) &&
      !state_test(PG_STATE_BACKFILLING) &&
      !state_test(PG_STATE_MIGRATING)) {
    /* TODO: I think this case is broken and will make do_recovery()
     * unhappy since we're returning false */
    dout(10) << "recovery raced and were queued twice, ignoring!" << dendl;
    return have_unfound();
  }

  const auto &missing = recovery_state.get_pg_log().get_missing();

  uint64_t num_unfound = get_num_unfound();

  if (!recovery_state.have_missing()) {
    recovery_state.local_recovery_complete();
  }

  // 本地没有可拉取的缺失项时优先补副本。
  if (!missing.have_missing() || // Primary does not have missing
      // or all of the missing objects are unfound.
      recovery_state.all_missing_unfound()) {
    // Recover the replicas.
    started = recover_replicas(max, handle, &recovery_started);
  }
  // 副本工作没有启动时再尝试从对端补齐主分片。
  if (!started) {
    // We still have missing objects that we should grab from replicas.
    started += recover_primary(max, handle);
  }
  // 无来源对象数改变后给副本恢复一次新的调度机会。
  if (!started && num_unfound != get_num_unfound()) {
    // second chance to recovery replicas
    started = recover_replicas(max, handle, &recovery_started);
  }

  if (started || recovery_started)
    work_in_progress = true;

  bool deferred_backfill = false;
  // 普通恢复在途集合清空后才考虑推进回填。
  if (recovering.empty() &&
      state_test(PG_STATE_BACKFILLING) &&
      !get_backfill_targets().empty() && started < max &&
      missing.num_missing() == 0 &&
      waiting_on_backfill.empty()) {
    if (get_osdmap()->test_flag(CEPH_OSDMAP_NOBACKFILL)) {
      dout(10) << "deferring backfill due to NOBACKFILL" << dendl;
      deferred_backfill = true;
    } else if (get_osdmap()->test_flag(CEPH_OSDMAP_NOREBALANCE) &&
	       !is_degraded())  {
      dout(10) << "deferring backfill due to NOREBALANCE" << dendl;
      deferred_backfill = true;
    // 尚无预约时先请求资源，不能直接占用回填带宽。
    } else if (!recovery_state.is_backfill_reserved()) {
      /* DNMNOTE I think this branch is dead */
      dout(10) << "deferring backfill due to !backfill_reserved" << dendl;
      if (!backfill_reserving) {
	dout(10) << "queueing RequestBackfill" << dendl;
	backfill_reserving = true;
	queue_peering_event(
	  PGPeeringEventRef(
	    std::make_shared<PGPeeringEvent>(
	      get_osdmap_epoch(),
	      get_osdmap_epoch(),
	      PeeringState::RequestBackfill())));
      }
      deferred_backfill = true;
    } else {
      started += recover_backfill(max - started, handle, &work_in_progress);
    }
  }

  if (state_test(PG_STATE_MIGRATING) && pool.info.is_migration_src()) {
    started += recover_pool_migration(max - started, handle, &work_in_progress);
  }

  dout(10) << " started " << started << dendl;
  osd->logger->inc(l_osd_rop, started);

  // 仍有在途工作或延后回填时不能因本轮没有新增任务就报告完成。
  if (!recovering.empty() ||
      work_in_progress || recovery_ops_active > 0 || deferred_backfill)
    return !work_in_progress && have_unfound();

  ceph_assert(recovering.empty());
  ceph_assert(recovery_ops_active == 0);

  dout(10) << __func__ << " needs_recovery: "
	   << recovery_state.get_missing_loc().get_needs_recovery()
	   << dendl;
  dout(10) << __func__ << " missing_loc: "
	   << recovery_state.get_missing_loc().get_missing_locs()
	   << dendl;
  // 仍有找不到来源的对象时通知上层继续搜索。
  int unfound = get_num_unfound();
  if (unfound) {
    dout(10) << " still have " << unfound << " unfound" << dendl;
    return true;
  }

  if (missing.num_missing() > 0) {
    // this shouldn't happen!
    osd->clog->error() << info.pgid << " Unexpected Error: recovery ending with "
		       << missing.num_missing() << ": " << missing.get_items();
    return false;
  }

  if (needs_recovery()) {
    // this shouldn't happen!
    // We already checked num_missing() so we must have missing replicas
    osd->clog->error() << info.pgid
                       << " Unexpected Error: recovery ending with missing replicas";
    return false;
  }

  // 按当前阶段选择完成事件或启动下一阶段，避免把恢复结束等同于迁移结束。
  if (state_test(PG_STATE_RECOVERING)) {
    state_clear(PG_STATE_RECOVERING);
    state_clear(PG_STATE_FORCED_RECOVERY);
    if (needs_backfill()) {
      dout(10) << "recovery done, queuing backfill" << dendl;
      queue_peering_event(
        PGPeeringEventRef(
          std::make_shared<PGPeeringEvent>(
            get_osdmap_epoch(),
            get_osdmap_epoch(),
            PeeringState::RequestBackfill())));
    } else if (needs_pool_migration()) {
      dout(10) << "recovery done, queuing pool migration" << dendl;
      queue_peering_event(
        PGPeeringEventRef(
          std::make_shared<PGPeeringEvent>(
            get_osdmap_epoch(),
            get_osdmap_epoch(),
            PeeringState::DoPoolMigration())));
    } else {
      dout(10) << "recovery done, no backfill" << dendl;
      state_clear(PG_STATE_FORCED_BACKFILL);
      queue_peering_event(
        PGPeeringEventRef(
          std::make_shared<PGPeeringEvent>(
            get_osdmap_epoch(),
            get_osdmap_epoch(),
            PeeringState::AllReplicasRecovered())));
    }
  } else if (state_test(PG_STATE_BACKFILLING)) { // backfilling
    state_clear(PG_STATE_BACKFILLING);
    state_clear(PG_STATE_FORCED_BACKFILL);
    state_clear(PG_STATE_FORCED_RECOVERY);
    if (needs_pool_migration()) {
      dout(10) << "backfill done, queuing pool migration" << dendl;
      queue_peering_event(
        PGPeeringEventRef(
          std::make_shared<PGPeeringEvent>(
            get_osdmap_epoch(),
            get_osdmap_epoch(),
            PeeringState::DoPoolMigration())));
    } else {
      dout(10) << "recovery done, backfill done" << dendl;
      queue_peering_event(
        PGPeeringEventRef(
          std::make_shared<PGPeeringEvent>(
            get_osdmap_epoch(),
            get_osdmap_epoch(),
            PeeringState::Backfilled())));
    }
  } else { // migrating
    dout(10) << "migration done" << dendl;
    queue_peering_event(
      PGPeeringEventRef(
        std::make_shared<PGPeeringEvent>(
          get_osdmap_epoch(),
          get_osdmap_epoch(),
          PeeringState::PoolMigrationDone())));
  }
  return false;
}

/**
 * do one recovery op.
 * return true if done, false if nothing left to do.
 */
// 主分片按缺失版本顺序选择可恢复对象。
uint64_t PrimaryLogPG::recover_primary(uint64_t max, ThreadPool::TPHandle &handle)
{
  ceph_assert(is_primary());

  const auto &missing = recovery_state.get_pg_log().get_missing();

  dout(10) << __func__ << " recovering " << recovering.size()
           << " in pg,"
           << " missing " << missing << dendl;

  dout(25) << __func__ << " " << missing.get_items() << dendl;

  // look at log!
  pg_log_entry_t *latest = 0;
  unsigned started = 0;
  int skipped = 0;

  PGBackend::RecoveryHandle *h = pgbackend->open_recovery_op();
  auto p = missing.get_rmissing().lower_bound(eversion_t(0, recovery_state.get_pg_log().get_log().last_requested));
  while (p != missing.get_rmissing().end()) {
    handle.reset_tp_timeout();
    hobject_t soid;
    eversion_t v = p->first;

    auto it_objects = recovery_state.get_pg_log().get_log().objects.find(p->second);
    // 有最新对象日志时按其操作类型判断实际需要的数据版本。
    if (it_objects != recovery_state.get_pg_log().get_log().objects.end()) {
      latest = it_objects->second;
      ceph_assert(latest->is_update() || latest->is_delete());
      soid = latest->soid;
    } else {
      latest = 0;
      soid = p->second;
    }
    const pg_missing_item& item = missing.get_items().find(p->second)->second;
    ++p;

    hobject_t head = soid.get_head();

    eversion_t need = item.need;

    dout(10) << __func__ << " "
             << soid << " " << item.need
	     << (missing.is_missing(soid) ? " (missing)":"")
	     << (missing.is_missing(head) ? " (missing head)":"")
             << (recovering.count(soid) ? " (recovering)":"")
	     << (recovering.count(head) ? " (recovering head)":"")
             << dendl;

    if (latest) {
      switch (latest->op) {
      case pg_log_entry_t::CLONE:
	/*
	 * Handling for this special case removed for now, until we
	 * can correctly construct an accurate SnapSet from the old
	 * one.
	 */
	break;

      case pg_log_entry_t::LOST_REVERT:
	{
	  // 本地已有回退要求的旧内容时可直接修正其版本元数据。
	  if (item.have == latest->reverting_to) {
	    ObjectContextRef obc = get_object_context(soid, true);

	    if (obc->obs.oi.version == latest->version) {
	      // I'm already reverting
	      dout(10) << " already reverting " << soid << dendl;
	    } else {
	      dout(10) << " reverting " << soid << " to " << latest->prior_version << dendl;
	      obc->obs.oi.version = latest->version;

	      ObjectStore::Transaction t;
	      bufferlist b2;
	      obc->obs.oi.encode(
		b2,
		get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
	      ceph_assert(!pool.info.require_rollback());
	      t.setattr(coll, ghobject_t(soid), OI_ATTR, b2);

	      recovery_state.recover_got(
		soid,
		latest->version,
		false,
		t);

	      ++active_pushes;

	      t.register_on_applied(new C_OSD_AppliedRecoveredObject(this, obc));
	      t.register_on_commit(new C_OSD_CommittedPushedObject(
				     this,
				     get_osdmap_epoch(),
				     info.last_complete));
	      osd->store->queue_transaction(ch, std::move(t));
	      continue;
	    }
	  } else {
	    /*
	     * Pull the old version of the object.  Update missing_loc here to have the location
	     * of the version we want.
	     *
	     * This doesn't use the usual missing_loc paths, but that's okay:
	     *  - if we have it locally, we hit the case above, and go from there.
	     *  - if we don't, we always pass through this case during recovery and set up the location
	     *    properly.
	     *  - this way we don't need to mangle the missing code to be general about needing an old
	     *    version...
	     */
	    eversion_t alternate_need = latest->reverting_to;
	    dout(10) << " need to pull prior_version " << alternate_need << " for revert " << item << dendl;

	    set<pg_shard_t> good_peers;
	    for (auto p = recovery_state.get_peer_missing().begin();
		 p != recovery_state.get_peer_missing().end();
		 ++p) {
	      if (p->second.is_missing(soid, need) &&
		  p->second.get_items().at(soid).have == alternate_need) {
		good_peers.insert(p->first);
	      }
	    }
	    recovery_state.set_revert_with_targets(
	      soid,
	      good_peers);
	    dout(10) << " will pull " << alternate_need << " or " << need
		     << " from one of "
		     << recovery_state.get_missing_loc().get_locations(soid)
		     << dendl;
	  }
	}
	break;
      }
    }

    // 避免重复拉取已在恢复的对象，克隆还要等待头对象。
    if (!recovering.count(soid)) {
      if (recovering.count(head)) {
	++skipped;
      } else {
	int r = recover_missing(
	  soid, need, recovery_state.get_recovery_op_priority(), h);
	switch (r) {
	// 区分直接拉取、先恢复头以及未能启动，避免漏过暂时跳过的项。
	case PULL_YES:
	  ++started;
	  break;
	case PULL_HEAD:
	  ++started;
	case PULL_NONE:
	  ++skipped;
	  break;
	default:
	  ceph_abort();
	}
	if (started >= max)
	  break;
      }
    }

    // only advance last_requested if we haven't skipped anything
    // 只有此前未跳过对象才推进下轮恢复起点。
    if (!skipped)
      recovery_state.set_last_requested(v.version);
  }

  // 交给后端执行本批操作，返回的是启动量。
  pgbackend->run_recovery_op(h, recovery_state.get_recovery_op_priority());
  return started;
}

// 将本地读失败版本强制标为缺失，并报告是否已经没有可用来源。
bool PrimaryLogPG::primary_error(
  const hobject_t& soid, eversion_t v)
{
  recovery_state.force_object_missing(pg_whoami, soid, v);
  bool uhoh = recovery_state.get_missing_loc().is_unfound(soid);
  if (uhoh)
    osd->clog->error() << info.pgid << " missing primary copy of "
		       << soid << ", unfound";
  else
    osd->clog->error() << info.pgid << " missing primary copy of "
		       << soid
		       << ", will try copies on "
		       << recovery_state.get_missing_loc().get_locations(soid);
  return uhoh;
}

// 为副本补发权威删除，避免恢复已被删除的旧内容。
int PrimaryLogPG::prep_object_replica_deletes(
  const hobject_t& soid, eversion_t v,
  PGBackend::RecoveryHandle *h,
  bool *work_started)
{
  ceph_assert(is_primary());
  dout(10) << __func__ << ": on " << soid << dendl;

  ObjectContextRef obc = get_object_context(soid, false);
  if (obc) {
    // 已有对象上下文时先取得恢复读锁，冲突则暂不启动。
    if (!obc->get_recovery_read()) {
      dout(20) << "replica delete delayed on " << soid
	       << "; could not get rw_manager lock" << dendl;
      *work_started = true;
      return 0;
    } else {
      dout(20) << "replica delete got recovery read lock on " << soid
	       << dendl;
    }
  }

  start_recovery_op(soid);
  ceph_assert(!recovering.count(soid));
  if (!obc)
    recovering.insert(make_pair(soid, ObjectContextRef()));
  else
    recovering.insert(make_pair(soid, obc));

  pgbackend->recover_delete_object(soid, v, h);
  return 1;
}

// 在向副本推送前核实克隆依赖及本地源数据可用性。
int PrimaryLogPG::prep_object_replica_pushes(
  const hobject_t& soid, eversion_t v,
  PGBackend::RecoveryHandle *h,
  bool *work_started)
{
  ceph_assert(is_primary());
  dout(10) << __func__ << ": on " << soid << dendl;

  if (soid.snap && soid.snap < CEPH_NOSNAP) {
    // do we have the head and/or snapdir?
    hobject_t head = soid.get_head();
    // 头对象缺失时先组织拉取，不能独立推送依赖它的克隆。
    if (recovery_state.get_pg_log().get_missing().is_missing(head)) {
      if (recovering.count(head)) {
	dout(10) << " missing but already recovering head " << head << dendl;
	return 0;
      } else {
	int r = recover_missing(
	    head, recovery_state.get_pg_log().get_missing().get_items().find(head)->second.need,
	    recovery_state.get_recovery_op_priority(), h);
	if (r != PULL_NONE)
	  return 1;
	return 0;
      }
    }
  }

  // NOTE: we know we will get a valid oloc off of disk here.
  ObjectContextRef obc = get_object_context(soid, false);
  if (!obc) {
    primary_error(soid, v);
    return 0;
  }

  // 取得恢复读锁以阻止推送期间写入覆盖源数据。
  if (!obc->get_recovery_read()) {
    dout(20) << "recovery delayed on " << soid
	     << "; could not get rw_manager lock" << dendl;
    *work_started = true;
    return 0;
  } else {
    dout(20) << "recovery got recovery read lock on " << soid
	     << dendl;
  }

  start_recovery_op(soid);
  ceph_assert(!recovering.count(soid));
  recovering.insert(make_pair(soid, obc));

  int r = pgbackend->recover_object(
    soid,
    v,
    ObjectContextRef(),
    obc, // has snapset context
    h);
  // 后端准备失败按本地来源失败收尾，不计入已启动数量。
  if (r < 0) {
    dout(0) << __func__ << " Error " << r << " on oid " << soid << dendl;
    on_failed_pull({ pg_whoami }, soid, v);
    return 0;
  }
  return 1;
}

// 分组调度副本缺失项，普通副本优先于异步恢复目标。
uint64_t PrimaryLogPG::recover_replicas(uint64_t max, ThreadPool::TPHandle &handle,
  bool *work_started)
{
  dout(10) << __func__ << "(" << max << ")" << dendl;
  uint64_t started = 0;

  PGBackend::RecoveryHandle *h = pgbackend->open_recovery_op();

  // this is FAR from an optimal recovery order.  pretty lame, really.
  ceph_assert(!get_acting_recovery_backfill().empty());
  // choose replicas to recover, replica has the shortest missing list first
  // so we can bring it back to normal ASAP
  std::vector<std::pair<unsigned int, pg_shard_t>> replicas_by_num_missing,
    async_by_num_missing;
  replicas_by_num_missing.reserve(get_acting_recovery_backfill().size() - 1);
  for (auto &p: get_acting_recovery_backfill()) {
    if (p == get_primary()) {
      continue;
    }
    auto pm = recovery_state.get_peer_missing().find(p);
    ceph_assert(pm != recovery_state.get_peer_missing().end());
    auto nm = pm->second.num_missing();
    if (nm != 0) {
      if (is_async_recovery_target(p)) {
        async_by_num_missing.push_back(make_pair(nm, p));
      } else {
        replicas_by_num_missing.push_back(make_pair(nm, p));
      }
    }
  }
  // sort by number of missing objects, in ascending order.
  auto func = [](const std::pair<unsigned int, pg_shard_t> &lhs,
                 const std::pair<unsigned int, pg_shard_t> &rhs) {
    return lhs.first < rhs.first;
  };
  // acting goes first
  // 两组内部按缺失数升序处理，再把异步目标接在后面。
  std::sort(replicas_by_num_missing.begin(), replicas_by_num_missing.end(), func);
  // then async_recovery_targets
  std::sort(async_by_num_missing.begin(), async_by_num_missing.end(), func);
  replicas_by_num_missing.insert(replicas_by_num_missing.end(),
    async_by_num_missing.begin(), async_by_num_missing.end());
  for (auto &replica: replicas_by_num_missing) {
    pg_shard_t &peer = replica.second;
    ceph_assert(peer != get_primary());
    auto pm = recovery_state.get_peer_missing().find(peer);
    ceph_assert(pm != recovery_state.get_peer_missing().end());
    size_t m_sz = pm->second.num_missing();

    dout(10) << " peer osd." << peer << " missing " << m_sz << " objects." << dendl;
    // This log statement is verbose - a PG with 8000 missing objects can
    // generate 1M+ character log entries and several GB of log output per recovery
    dout(25) << " peer osd." << peer << " missing " << pm->second.get_items() << dendl;

    // oldest first!
    const pg_missing_t &m(pm->second);
    for (auto p = m.get_rmissing().begin();
	 p != m.get_rmissing().end() && started < max;
	   ++p) {
      handle.reset_tp_timeout();
      const hobject_t soid(p->second);

      // 没有来源的对象无法在本轮直接补齐。
      if (recovery_state.get_missing_loc().is_unfound(soid)) {
	dout(10) << __func__ << ": " << soid << " still unfound" << dendl;
	continue;
      }

      const pg_info_t &pi = recovery_state.get_peer_info(peer);
      // 越过对端回填边界的对象留给相应回填进度处理。
      if (soid > pi.last_backfill) {
	if (!recovering.count(soid)) {
          derr << __func__ << ": object " << soid << " last_backfill "
	       << pi.last_backfill << dendl;
	  derr << __func__ << ": object added to missing set for backfill, but "
	       << "is not in recovering, error!" << dendl;
	  ceph_abort();
	}
	continue;
      }

      if (recovering.count(soid)) {
	dout(10) << __func__ << ": already recovering " << soid << dendl;
	continue;
      }

      // 权威删除走删除传播，其余对象需要可读的主分片数据。
      if (recovery_state.get_missing_loc().is_deleted(soid)) {
	dout(10) << __func__ << ": " << soid << " is a delete, removing" << dendl;
	map<hobject_t,pg_missing_item>::const_iterator r = m.get_items().find(soid);
	started += prep_object_replica_deletes(soid, r->second.need, h, work_started);
	continue;
      }

      if (soid.is_snap() &&
	  recovery_state.get_pg_log().get_missing().is_missing(
	    soid.get_head())) {
	dout(10) << __func__ << ": " << soid.get_head()
		 << " still missing on primary" << dendl;
	continue;
      }

      // 主分片自身仍缺失时不能作为推送来源。
      if (recovery_state.get_pg_log().get_missing().is_missing(soid)) {
	dout(10) << __func__ << ": " << soid << " still missing on primary" << dendl;
	continue;
      }

      dout(10) << __func__ << ": recover_object_replicas(" << soid << ")" << dendl;
      map<hobject_t,pg_missing_item>::const_iterator r = m.get_items().find(soid);
      started += prep_object_replica_pushes(soid, r->second.need, h, work_started);
    }
  }

  pgbackend->run_recovery_op(h, recovery_state.get_recovery_op_priority());
  return started;
}

// 取各目标扫描区间中最靠前的起点作为归并候选。
hobject_t PrimaryLogPG::earliest_peer_backfill() const
{
  hobject_t e = hobject_t::get_max();
  for (const pg_shard_t& peer : get_backfill_targets()) {
    const auto iter = peer_backfill_info.find(peer);
    ceph_assert(iter != peer_backfill_info.end());
    e = std::min(e, iter->second.begin);
  }
  return e;
}

// 所有目标均已扫描到末尾且没有剩余项才算对端完成。
bool PrimaryLogPG::all_peer_done() const
{
  // Primary hasn't got any more objects
  ceph_assert(backfill_info.empty());

  for (const pg_shard_t& bt : get_backfill_targets()) {
    const auto piter = peer_backfill_info.find(bt);
    ceph_assert(piter != peer_backfill_info.end());
    const ReplicaBackfillInterval& pbi = piter->second;
    // See if peer has more to process
    if (!pbi.extends_to_end() || !pbi.empty())
	return false;
  }
  return true;
}

/**
 * recover_backfill
 *
 * Invariants:
 *
 * backfilled: fully pushed to replica or present in replica's missing set (both
 * our copy and theirs).
 *
 * All objects on a backfill_target in
 * [MIN,peer_backfill_info[backfill_target].begin) are valid; logically-removed
 * objects have been actually deleted and all logically-valid objects are replicated.
 * There may be PG objects in this interval yet to be backfilled.
 *
 * All objects in PG in [MIN,backfill_info.begin) have been backfilled to all
 * backfill_targets.  There may be objects on backfill_target(s) yet to be deleted.
 *
 * For a backfill target, all objects < std::min(peer_backfill_info[target].begin,
 *     backfill_info.begin) in PG are backfilled.  No deleted objects in this
 * interval remain on the backfill target.
 *
 * For a backfill target, all objects <= peer_info[target].last_backfill
 * have been backfilled to target
 *
 * There *MAY* be missing/outdated objects between last_backfill_started and
 * std::min(peer_backfill_info[*].begin, backfill_info.begin) in the event that client
 * io created objects since the last scan.  For this reason, we call
 * update_range() again before continuing backfill.
 */
// 并行归并主分片与各回填目标的对象区间，按版本差异安排补写或删除。
uint64_t PrimaryLogPG::recover_backfill(
  uint64_t max,
  ThreadPool::TPHandle &handle, bool *work_started)
{
  dout(10) << __func__ << " (" << max << ")"
           << " bft=" << get_backfill_targets()
	   << " last_backfill_started " << last_backfill_started
	   << (new_backfill ? " new_backfill":"")
	   << dendl;
  ceph_assert(!get_backfill_targets().empty());

  // Initialize from prior backfill state
  // 新一轮回填先从各目标已确认的进度恢复扫描状态。
  if (new_backfill) {
    // on_activate() was called prior to getting here
    ceph_assert(last_backfill_started == recovery_state.earliest_backfill());
    new_backfill = false;

    // initialize BackfillIntervals
    for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
	 i != get_backfill_targets().end();
	 ++i) {
      peer_backfill_info[*i].reset(
	recovery_state.get_peer_info(*i).last_backfill);
    }
    backfill_info.reset(last_backfill_started);

    backfills_in_flight.clear();
    pending_backfill_updates.clear();
  }

  for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
       i != get_backfill_targets().end();
       ++i) {
    dout(10) << "peer osd." << *i
	   << " info " << recovery_state.get_peer_info(*i)
	   << " interval " << peer_backfill_info[*i].begin
	   << "-" << peer_backfill_info[*i].end
	   << " " << peer_backfill_info[*i].objects.size() << " objects"
	   << dendl;
  }

  // update our local interval to cope with recent changes
  backfill_info.begin = last_backfill_started;
  update_range(&backfill_info, handle);

  unsigned ops = 0;
  vector<boost::tuple<hobject_t, eversion_t, pg_shard_t> > to_remove;
  set<hobject_t> add_to_stat;

  for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
       i != get_backfill_targets().end();
       ++i) {
    peer_backfill_info[*i].trim_to(
      std::max(
	recovery_state.get_peer_info(*i).last_backfill,
	last_backfill_started));
  }
  backfill_info.trim_to(last_backfill_started);

  PGBackend::RecoveryHandle *h = pgbackend->open_recovery_op();
  // 在操作预算内每次处理最靠前的候选对象或补充扫描区间。
  while (ops < max) {
    if (backfill_info.begin <= earliest_peer_backfill() &&
	!backfill_info.extends_to_end() && backfill_info.empty()) {
      hobject_t next = backfill_info.end;
      backfill_info.reset(next);
      backfill_info.end = hobject_t::get_max();
      update_range(&backfill_info, handle);
      backfill_info.trim();
    }

    dout(20) << "   my backfill interval " << backfill_info << dendl;

    bool sent_scan = false;
    for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
	 i != get_backfill_targets().end();
	 ++i) {
      pg_shard_t bt = *i;
      ReplicaBackfillInterval& pbi = peer_backfill_info[bt];

      dout(20) << " peer shard " << bt << " backfill " << pbi << dendl;
      // 对端区间已耗尽且进度不超过本地时需要请求下一批摘要。
      if (pbi.begin <= backfill_info.begin &&
	  !pbi.extends_to_end() && pbi.empty()) {
	dout(10) << " scanning peer osd." << bt << " from " << pbi.end << dendl;
	epoch_t e = get_osdmap_epoch();
	MOSDPGScan *m = new MOSDPGScan(
	  MOSDPGScan::OP_SCAN_GET_DIGEST, pg_whoami, e, get_last_peering_reset(),
	  spg_t(info.pgid.pgid, bt.shard),
	  pbi.end, hobject_t());

	if (cct->_conf->osd_op_queue == "mclock_scheduler") {
	  /* This guard preserves legacy WeightedPriorityQueue behavior for
	   * now, but should be removed after Reef */
	  m->set_priority(recovery_state.get_recovery_op_priority());
	}
	osd->send_message_osd_cluster(bt.osd, m, get_osdmap_epoch());
	ceph_assert(waiting_on_backfill.find(bt) == waiting_on_backfill.end());
	waiting_on_backfill.insert(bt);
        sent_scan = true;
      }
    }

    // Count simultaneous scans as a single op and let those complete
    // 已发扫描就保留在途计数，等摘要返回后继续归并。
    if (sent_scan) {
      ops++;
      start_recovery_op(hobject_t::get_max()); // XXX: was pbi.end
      break;
    }

    if (backfill_info.empty() && all_peer_done()) {
      dout(10) << " reached end for both local and all peers" << dendl;
      break;
    }

    // Get object within set of peers to operate on and
    // the set of targets for which that object applies.
    hobject_t check = earliest_peer_backfill();

    // 对端对象排在本地最小对象之前，说明本地没有对应实体。
    if (check < backfill_info.begin) {

      set<pg_shard_t> check_targets;
      for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
	   i != get_backfill_targets().end();
	   ++i) {
        pg_shard_t bt = *i;
        ReplicaBackfillInterval& pbi = peer_backfill_info[bt];
        if (pbi.begin == check)
          check_targets.insert(bt);
      }
      ceph_assert(!check_targets.empty());

      dout(20) << " BACKFILL removing " << check
	       << " from peers " << check_targets << dendl;
      for (set<pg_shard_t>::iterator i = check_targets.begin();
	   i != check_targets.end();
	   ++i) {
        pg_shard_t bt = *i;
        ReplicaBackfillInterval& pbi = peer_backfill_info[bt];
        ceph_assert(pbi.begin == check);

        to_remove.push_back(boost::make_tuple(check, pbi.objects.begin()->second, bt));
        pbi.pop_front();
      }

      last_backfill_started = check;

      // Don't increment ops here because deletions
      // are cheap and not replied to unlike real recovery_ops,
      // and we can't increment ops without requeueing ourself
      // for recovery.
    } else {
      // Unpack versions for the object being backfilled
      auto it = backfill_info.objects.begin();
      const hobject_t& hoid = it->first;
      eversion_t obj_v;
      std::map<shard_id_t,eversion_t> versions;
      // 同一对象可能有不同分片版本，先收集后按目标分别比较。
      while (it != backfill_info.objects.end() && it->first == hoid) {
	obj_v = std::max(obj_v, it->second.second);
	versions[it->second.first] = it->second.second;
	++it;
      }
      vector<pg_shard_t> need_ver_targs, missing_targs, keep_ver_targs, skip_targs;
      for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
	   i != get_backfill_targets().end();
	   ++i) {
	pg_shard_t bt = *i;
	ReplicaBackfillInterval& pbi = peer_backfill_info[bt];
        // Find all check peers that have the wrong version
	if (check == backfill_info.begin && check == pbi.begin) {
	  eversion_t replicaobj_v;
	  // 有目标分片专属版本时优先采用它，避免用默认版本误判。
	  if (versions.contains(bt.shard)) {
	    replicaobj_v = versions.at(bt.shard);
	  } else {
	    replicaobj_v = versions.at(shard_id_t::NO_SHARD);
	  }
	  if (pbi.objects.begin()->second != replicaobj_v) {
	    need_ver_targs.push_back(bt);
	  } else {
	    keep_ver_targs.push_back(bt);
	  }
        } else {
	  const pg_info_t& pinfo = recovery_state.get_peer_info(bt);

          // Only include peers that we've caught up to their backfill line
	  // otherwise, they only appear to be missing this object
	  // because their pbi.begin > backfill_info.begin.
          if (backfill_info.begin > pinfo.last_backfill)
	    missing_targs.push_back(bt);
	  else
	    skip_targs.push_back(bt);
	}
      }

      if (!keep_ver_targs.empty()) {
        // These peers have version obj_v
	dout(20) << " BACKFILL keeping " << check
		 << " with ver " << obj_v
		 << " on peers " << keep_ver_targs << dendl;
	//ceph_assert(!waiting_for_degraded_object.count(check));
      }
      // 只为版本落后或缺少实体的目标准备传输。
      if (!need_ver_targs.empty() || !missing_targs.empty()) {
	ObjectContextRef obc = get_object_context(backfill_info.begin, false);
	ceph_assert(obc);
	// 在持有恢复读锁时固定对象视图，再向需要的分片推送。
	if (obc->get_recovery_read()) {
	  if (!need_ver_targs.empty()) {
	    dout(20) << " BACKFILL replacing " << check
		   << " with ver " << obj_v
		   << " to peers " << need_ver_targs << dendl;
	  }
	  if (!missing_targs.empty()) {
	    dout(20) << " BACKFILL pushing " << backfill_info.begin
	         << " with ver " << obj_v
	         << " to peers " << missing_targs << dendl;
	  }
	  vector<pg_shard_t> all_push = need_ver_targs;
	  all_push.insert(all_push.end(), missing_targs.begin(), missing_targs.end());

	  handle.reset_tp_timeout();
	  int r = prep_backfill_object_push(backfill_info.begin, obj_v, obc, all_push, h);
	  if (r < 0) {
	    *work_started = true;
	    dout(0) << __func__ << " Error " << r << " trying to backfill " << backfill_info.begin << dendl;
	    break;
	  }
	  ops++;
	} else {
	  *work_started = true;
	  dout(20) << "backfill blocking on " << backfill_info.begin
		   << "; could not get rw_manager lock" << dendl;
	  break;
	}
      }
      dout(20) << "need_ver_targs=" << need_ver_targs
	       << " keep_ver_targs=" << keep_ver_targs << dendl;
      dout(20) << "backfill_targets=" << get_backfill_targets()
	       << " missing_targs=" << missing_targs
	       << " skip_targs=" << skip_targs << dendl;

      last_backfill_started = backfill_info.begin;
      add_to_stat.insert(backfill_info.begin); // XXX: Only one for all pushes?
      backfill_info.pop_front();
      vector<pg_shard_t> check_targets = need_ver_targs;
      check_targets.insert(check_targets.end(), keep_ver_targs.begin(), keep_ver_targs.end());
      for (vector<pg_shard_t>::iterator i = check_targets.begin();
	   i != check_targets.end();
	   ++i) {
        pg_shard_t bt = *i;
        ReplicaBackfillInterval& pbi = peer_backfill_info[bt];
        pbi.pop_front();
      }
    }
  }

  for (set<hobject_t>::iterator i = add_to_stat.begin();
       i != add_to_stat.end();
       ++i) {
    ObjectContextRef obc = get_object_context(*i, false);
    ceph_assert(obc);
    pg_stat_t stat;
    add_object_context_to_pg_stat(obc, &stat);
    pending_backfill_updates[*i] = stat;
  }
  map<pg_shard_t,MOSDPGBackfillRemove*> reqs;
  // 按目标合并删除请求，避免为每个多余对象单独发消息。
  for (unsigned i = 0; i < to_remove.size(); ++i) {
    handle.reset_tp_timeout();
    const hobject_t& oid = to_remove[i].get<0>();
    eversion_t v = to_remove[i].get<1>();
    pg_shard_t peer = to_remove[i].get<2>();
    MOSDPGBackfillRemove *m;
    auto it = reqs.find(peer);
    if (it != reqs.end()) {
      m = it->second;
    } else {
      m = reqs[peer] = new MOSDPGBackfillRemove(
	spg_t(info.pgid.pgid, peer.shard),
	get_osdmap_epoch());
      if (cct->_conf->osd_op_queue == "mclock_scheduler") {
	/* This guard preserves legacy WeightedPriorityQueue behavior for
	   * now, but should be removed after Reef */
	m->set_priority(recovery_state.get_recovery_op_priority());
      }
    }
    m->ls.push_back(make_pair(oid, v));

    if (oid <= last_backfill_started)
      pending_backfill_updates[oid]; // add empty stat!
  }
  for (auto p : reqs) {
    osd->send_message_osd_cluster(p.first.osd, p.second,
				  get_osdmap_epoch());
  }

  // 统一启动准备好的后端恢复，本轮扫描位置不等于已完成位置。
  pgbackend->run_recovery_op(h, recovery_state.get_recovery_op_priority());

  hobject_t backfill_pos =
    std::min(backfill_info.begin, earliest_peer_backfill());
  dout(5) << "backfill_pos is " << backfill_pos << dendl;
  for (set<hobject_t>::iterator i = backfills_in_flight.begin();
       i != backfills_in_flight.end();
       ++i) {
    dout(20) << *i << " is still in flight" << dendl;
  }

  // 最早仍在途的对象限定本轮可确认的连续进度。
  hobject_t next_backfill_to_complete = backfills_in_flight.empty() ?
    backfill_pos : *(backfills_in_flight.begin());
  hobject_t new_last_backfill = recovery_state.earliest_backfill();
  dout(10) << "starting new_last_backfill at " << new_last_backfill << dendl;
  // 只合并该边界以前已完成对象的统计，再推进回填水位。
  for (map<hobject_t, pg_stat_t>::iterator i =
	 pending_backfill_updates.begin();
       i != pending_backfill_updates.end() &&
	 i->first < next_backfill_to_complete;
       pending_backfill_updates.erase(i++)) {
    dout(20) << " pending_backfill_update " << i->first << dendl;
    ceph_assert(i->first > new_last_backfill);
    // carried from a previous round – if we are here, then we had to
    // be requeued (by e.g. on_global_recover()) and those operations
    // are done.
    recovery_state.update_complete_backfill_object_stats(
      i->first,
      i->second);
    new_last_backfill = i->first;
  }
  dout(10) << "possible new_last_backfill at " << new_last_backfill << dendl;

  ceph_assert(!pending_backfill_updates.empty() ||
	 new_last_backfill == last_backfill_started);
  // 全部待更新项已清空且扫描到末尾后才可报告结束。
  if (pending_backfill_updates.empty() &&
      backfill_pos.is_max()) {
    ceph_assert(backfills_in_flight.empty());
    new_last_backfill = backfill_pos;
    last_backfill_started = backfill_pos;
  }
  dout(10) << "final new_last_backfill at " << new_last_backfill << dendl;

  // If new_last_backfill == MAX, then we will send OP_BACKFILL_FINISH to
  // all the backfill targets.  Otherwise, we will move last_backfill up on
  // those targets need it and send OP_BACKFILL_PROGRESS to them.
  for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
       i != get_backfill_targets().end();
       ++i) {
    pg_shard_t bt = *i;
    const pg_info_t& pinfo = recovery_state.get_peer_info(bt);

    // 仅向进度确实前移的目标发送进度或结束消息。
    if (new_last_backfill > pinfo.last_backfill) {
      recovery_state.update_peer_last_backfill(bt, new_last_backfill);
      epoch_t e = get_osdmap_epoch();
      MOSDPGBackfill *m = NULL;
      if (pinfo.last_backfill.is_max()) {
        m = new MOSDPGBackfill(
	  MOSDPGBackfill::OP_BACKFILL_FINISH,
	  e,
	  get_last_peering_reset(),
	  spg_t(info.pgid.pgid, bt.shard));
        // Use default priority here, must match sub_op priority
        start_recovery_op(hobject_t::get_max());
      } else {
        m = new MOSDPGBackfill(
	  MOSDPGBackfill::OP_BACKFILL_PROGRESS,
	  e,
	  get_last_peering_reset(),
	  spg_t(info.pgid.pgid, bt.shard));
        // Use default priority here, must match sub_op priority
      }
      m->last_backfill = pinfo.last_backfill;
      m->stats = pinfo.stats;

      if (cct->_conf->osd_op_queue == "mclock_scheduler") {
	/* This guard preserves legacy WeightedPriorityQueue behavior for
	 * now, but should be removed after Reef */
	m->set_priority(recovery_state.get_recovery_op_priority());
      }

      osd->send_message_osd_cluster(bt.osd, m, get_osdmap_epoch());
      dout(10) << " peer " << bt
	       << " num_objects now " << pinfo.stats.stats.sum.num_objects
	       << " / " << info.stats.stats.sum.num_objects << dendl;
    }
  }

  if (ops)
    *work_started = true;
  return ops;
}

// 登记在途回填对象，把已经取得的对象引用交给后端推送。
int PrimaryLogPG::prep_backfill_object_push(
  hobject_t oid, eversion_t v,
  ObjectContextRef obc,
  vector<pg_shard_t> peers,
  PGBackend::RecoveryHandle *h)
{
  dout(10) << __func__ << " " << oid << " v " << v << " to peers " << peers << dendl;
  ceph_assert(!peers.empty());

  backfills_in_flight.insert(oid);
  recovery_state.prepare_backfill_for_missing(oid, v, peers);

  ceph_assert(!recovering.count(oid));

  start_recovery_op(oid);
  recovering.insert(make_pair(oid, obc));

  int r = pgbackend->recover_object(
    oid,
    v,
    ObjectContextRef(),
    obc,
    h);
  // 推送准备失败时走来源失败路径清理状态。
  if (r < 0) {
    dout(0) << __func__ << " Error " << r << " on oid " << oid << dendl;
    on_failed_pull({ pg_whoami }, oid, v);
  }
  return r;
}

// 将回填区间的版本视图追到当前预记位置。
void PrimaryLogPG::update_range(
  PrimaryBackfillInterval *bi,
  ThreadPool::TPHandle &handle)
{
  int local_min = cct->_conf->osd_backfill_scan_min;
  int local_max = cct->_conf->osd_backfill_scan_max;
  const std::set<pg_shard_t>& backfill_targets = get_backfill_targets();

  // 区间基准早于保留日志尾部，增量历史不足时必须重新扫描。
  if (bi->version < info.log_tail) {
    dout(10) << __func__<< ": bi is old, rescanning local backfill_info"
	     << dendl;
    bi->version = info.last_update;
    scan_range_primary(local_min, local_max, bi, handle, backfill_targets);
  }

  if (bi->version >= projected_last_update) {
    dout(10) << __func__<< ": bi is current " << dendl;
    ceph_assert(bi->version == projected_last_update);
  } else if (bi->version >= info.log_tail) {
    if (recovery_state.get_pg_log().get_log().empty() && projected_log.empty()) {
      /* Because we don't move log_tail on split, the log might be
       * empty even if log_tail != last_update.  However, the only
       * way to get here with an empty log is if log_tail is actually
       * eversion_t(), because otherwise the entry which changed
       * last_update since the last scan would have to be present.
       */
      ceph_assert(bi->version == eversion_t());
      return;
    }

    dout(10) << __func__<< ": bi is old, (" << bi->version
	     << ") can be updated with log to projected_last_update "
	     << projected_last_update << dendl;

    auto func = [&](const pg_log_entry_t &e) {
      dout(10) << __func__ << ": updating from version " << e.version
               << dendl;
      const hobject_t &soid = e.soid;
      // 只重放落在本次扫描范围内的对象变更。
      if (soid >= bi->begin &&
	  soid < bi->end) {
	if (e.is_update()) {
	  dout(10) << __func__ << ": " << e.soid << " updated to version "
		   << e.version << dendl;
	  // 没有指定写入分片时用统一版本表示该对象。
	  if (e.written_shards.empty()) {
	    // Log entry updates all shards, replace all entries for e.soid
	    bi->objects.erase(e.soid);
	    bi->objects.insert(make_pair(e.soid,
					 make_pair(shard_id_t::NO_SHARD,
						   e.version)));
	  } else {
	    // Update backfill interval for shards modified by log entry
	    std::map<shard_id_t,eversion_t> versions;
	    // Create map from existing entries in backfill entry
	    const auto & [begin, end] = bi->objects.equal_range(e.soid);
	    for (const auto & entry : std::ranges::subrange(begin, end)) {
	      const auto & [shard, version] = entry.second;
	      versions[shard] = version;
	    }
            // Update entries in map that are modified by log entry.
            // backfill_targets and versions are keyed by absolute shard id,
            // but written_shards holds relative ids.
	    bool uses_default = false;
	    // 部分分片写入时按目标保留各自应见的版本。
	    for (const auto & shard : backfill_targets) {
              if (e.is_written_shard(pool.info.get_relative_shard(shard.shard))) {
		versions.erase(shard.shard);
		uses_default = true;
	      } else {
		if (!versions.contains(shard.shard)) {
		  versions[shard.shard] = e.prior_version;
		}
		//Else: keep existing version
	      }
	    }
	    if (uses_default) {
	      versions[shard_id_t::NO_SHARD] = e.version;
	    } else {
	      versions.erase(shard_id_t::NO_SHARD);
	    }
	    // Erase and recreate backfill interval for e.soid using map
	    bi->objects.erase(e.soid);
	    for (auto & [shard, version] : versions) {
	      bi->objects.insert(make_pair(e.soid, make_pair(shard, version)));
	    }
	  }
	// 删除日志使对应对象退出候选列表。
	} else if (e.is_delete()) {
	  dout(10) << __func__ << ": " << e.soid << " removed" << dendl;
	  bi->objects.erase(e.soid); // Erase all entries for e.soid
	}
      }
    };
    dout(10) << "scanning pg log first" << dendl;
    recovery_state.get_pg_log().get_log().scan_log_after(bi->version, func);
    dout(10) << "scanning projected log" << dendl;
    // 再补上预记日志里的在途变更，避免仅按已合并日志比较。
    projected_log.scan_log_after(bi->version, func);
    bi->version = projected_last_update;
  } else {
    ceph_abort_msg("scan_range_primary should have raised bi->version past log_tail");
  }
}

// 根据本地扫描和最新日志更新迁移候选对象。
void PrimaryLogPG::update_range(
  PoolMigrationInterval *pmi,
  HBHandle *handle)
{
  int local_min = cct->_conf->osd_backfill_scan_min;
  int local_max = cct->_conf->osd_backfill_scan_max;
  std::string func_name = __func__;

  bool is_old = (pmi->version < info.log_tail);
  bool is_empty = (pmi->empty());
  bool at_end = (last_pool_migration_started >= pmi->end);

  // 区间过旧、为空或到达边界时重建扫描结果。
  if (is_old || is_empty || at_end) {
    dout(10) << func_name << ": rescanning local pool_migration_info. is_old: "
             << is_old << ". is_empty: " << is_empty << ". at_end: " << at_end << dendl;
    pmi->clear();
    pmi->version = info.last_update;
    scan_range_migration(local_min, local_max, pmi, handle, pool_migration_watermark);
  }

  if (pmi->version >= projected_last_update) {
    dout(10) << func_name << ": pmi is current" << dendl;
    ceph_assert(pmi->version == projected_last_update);
  } else if (pmi->version >= info.log_tail) {
    if (recovery_state.get_pg_log().get_log().empty() && projected_log.empty()) {
      /* Because we don't move log_tail on split, the log might be
       * empty even if log_tail != last_update.  However, the only
       * way to get here with an empty log is if log_tail is actually
       * eversion_t(), because otherwise the entry which changed
       * last_update since the last scan would have to be present.
       */
      ceph_assert(pmi->version == eversion_t());
      return;
    }

    dout(10) << func_name << ": pmi is old, (" << pmi->version
             << ") can be updated with log to projected_last_update "
             << projected_last_update << dendl;

    auto func = [&](const pg_log_entry_t &e) {
      dout(10) << func_name << ": updating from version " << e.version << dendl;
      if (e.soid < pmi->end) {
        if (e.is_update()) {
          dout(10) << func_name << ": " << e.soid << " updated to version "
                   << e.version << dendl;
          pmi->objects.erase(e.soid);
          pmi->objects.insert(make_pair(e.soid, e.version));
          // 新写可能落在已扫描起点之前，需重新纳入迁移范围。
          if (e.soid < pmi->begin) {
            pmi->begin = e.soid;
          }
          if (e.soid < last_pool_migration_started) {
            ObjectContextRef obc = get_object_context(e.soid, false);
            if (obc && obc->obs.exists) {
              dout(10) << func_name << ": update to " << e.soid << " lower than watermarks ("
                       << last_pool_migration_started << ","
                       << pool_migration_watermark << "), updating watermarks" << dendl;
              last_pool_migration_started = e.soid;
              if (e.soid < pool_migration_watermark) {
                pool_migration_watermark = e.soid;
              }
            }
          }
        } else if (e.is_delete()) {
          dout(10) << func_name << ": " << e.soid << " removed" << dendl;
          pmi->objects.erase(e.soid);
        }
      }
    };

    dout(10) << func_name << ": scanning pg log first" << dendl;
    recovery_state.get_pg_log().get_log().scan_log_after(pmi->version, func);
    // 主分片额外合并尚在预记日志里的更新。
    if (is_primary()) {
      dout(10) << func_name << ": scanning projected log" << dendl;
      projected_log.scan_log_after(pmi->version, func);
      pmi->version = projected_last_update;
    } else {
      pmi->version = info.last_update;
    }
  } else {
    ceph_abort_msg("scan_range_migration should have raised pmi->version past log_tail");
  }
}

// 主分片扫描对象时保存可供各目标比较的分片版本。
void PrimaryLogPG::scan_range_primary(
  int min, int max, PrimaryBackfillInterval *bi,
  ThreadPool::TPHandle &handle,
  const std::set<pg_shard_t> &backfill_targets)
{
  ceph_assert(is_locked());
  dout(10) << "scan_range_primary from " << bi->begin <<
              " backfill_targets " << backfill_targets << dendl;
  bi->clear_objects();

  vector<hobject_t> ls;
  ls.reserve(max);
  int r = pgbackend->objects_list_partial(bi->begin, min, max, &ls, &bi->end);
  ceph_assert(r >= 0);
  dout(10) << " got " << ls.size() << " items, next " << bi->end << dendl;
  dout(20) << ls << dendl;

  for (vector<hobject_t>::iterator p = ls.begin(); p != ls.end(); ++p) {
    handle.reset_tp_timeout();

    ceph_assert(is_primary());

    eversion_t version;
    std::map<shard_id_t,eversion_t> shard_versions;
    ObjectContextRef obc = object_contexts.lookup(*p);

    // 优先采用内存上下文，避免磁盘列表仍包含已删除对象。
    if (obc) {
      if (!obc->obs.exists) {
        /* If the object does not exist here, it must have been removed
         * between the collection_list_partial and here.  This can happen
         * for the first item in the range, which is usually last_backfill.
         */
        continue;
      }
      version = obc->obs.oi.version;
      shard_versions = obc->obs.oi.shard_versions;
    } else {
      bufferlist bl;
      // 未缓存时读取对象信息属性，并容忍列举后对象已消失。
      int r = pgbackend->objects_get_attr(*p, OI_ATTR, &bl);
      /* If the object does not exist here, it must have been removed
       * between the collection_list_partial and here.  This can happen
       * for the first item in the range, which is usually last_backfill.
       */
      if (r == -ENOENT)
        continue;

      ceph_assert(r >= 0);
      object_info_t oi(bl);
      version = oi.version;
      shard_versions = oi.shard_versions;
    }
    dout(20) << "  " << *p << " " << version << dendl;
    // 无专属分片版本时只需记录一份默认版本。
    if (shard_versions.empty()) {
      bi->objects.insert(make_pair(*p, std::make_pair(shard_id_t::NO_SHARD,
						      version)));
    } else {
      bool added_default = false;
      for (auto & shard: backfill_targets) {
        const shard_id_t rel_shard = pool.info.get_relative_shard(shard.shard);
        if (shard_versions.contains(rel_shard)) {
          auto shard_version = shard_versions.at(rel_shard);
	  bi->objects.insert(make_pair(*p, std::make_pair(shard.shard,
							  shard_version)));
	} else if (!added_default) {
	  bi->objects.insert(make_pair(*p, std::make_pair(shard_id_t::NO_SHARD,
							  version)));
	  added_default = true;
	}
      }
    }
  }
}

// 副本从本地对象信息生成供主分片比较的版本区间。
void PrimaryLogPG::scan_range_replica(
  int min, int max, ReplicaBackfillInterval *bi,
  ThreadPool::TPHandle &handle)
{
  ceph_assert(is_locked());
  dout(10) << "scan_range_replica from " << bi->begin << dendl;
  bi->clear_objects();

  vector<hobject_t> ls;
  ls.reserve(max);
  int r = pgbackend->objects_list_partial(bi->begin, min, max, &ls, &bi->end);
  ceph_assert(r >= 0);
  dout(10) << " got " << ls.size() << " items, next " << bi->end << dendl;
  dout(20) << ls << dendl;

  for (vector<hobject_t>::iterator p = ls.begin(); p != ls.end(); ++p) {
    handle.reset_tp_timeout();

    ceph_assert(!is_primary());
    bufferlist bl;
    int r = pgbackend->objects_get_attr(*p, OI_ATTR, &bl);
    /* If the object does not exist here, it must have been removed
     * between the collection_list_partial and here.  This can happen
     * for the first item in the range, which is usually last_backfill.
     */
    // 列举后已删除的对象不再加入本批摘要。
    if (r == -ENOENT)
      continue;

    ceph_assert(r >= 0);
    object_info_t oi(bl);
    bi->objects[*p] = oi.version;
    dout(20) << "  " << *p << " " << oi.version << dendl;
  }
}

/**
 * Scan the PG for pool migration candidate objects
 *
 * Tacks any new objects onto the end of the existing
 * interval instead of clearing it like happens with backfill
 */
// 迁移扫描按对象范围加载版本，保留下一段起点。
void PrimaryLogPG::scan_range_migration(
  int min, int max, PoolMigrationInterval *pmi,
  HBHandle *handle,
  hobject_t start)
{
  ceph_assert(is_locked());
  dout(10) << __func__ << ": scanning from " << start << " watermark is " << pool_migration_watermark << dendl;

  vector<hobject_t> ls;
  ls.reserve(max);
  int r = pgbackend->objects_list_partial(start, min, max, &ls, &pmi->end);
  ceph_assert(r >= 0);
  dout(10) << __func__ << " got " << ls.size() << " items, next " << pmi->end << dendl;
  dout(20) << ls << dendl;

  for (vector<hobject_t>::iterator p = ls.begin(); p != ls.end(); ++p) {
    if (handle) {
      handle->reset_tp_timeout();
    }

    eversion_t version;
    ObjectContextRef obc = object_contexts.lookup(*p);

    // 已缓存对象以当前存在性为准，避免迁移待删除的旧实体。
    if (obc) {
      if (!obc->obs.exists) {
        /* If the object does not exist here, it must have been removed
         * between the objects_list_partial and here.
         */
        continue;
      }
      version = obc->obs.oi.version;
    } else {
      bufferlist bl;
      int r = pgbackend->objects_get_attr(*p, OI_ATTR, &bl);
      /* If the object does not exist here, it must have been removed
       * between the objects_list_partial and here.
       */
      if (r == -ENOENT)
        continue;

      ceph_assert(r >= 0);
      object_info_t oi(bl);
      version = oi.version;
    }

    dout(20) << __func__ << ": " << *p << " " << version << dendl;
    pmi->objects.insert(make_pair(*p, version));
  }
  dout(20) << __func__ << ": pmi->objects.size(): " << pmi->objects.size() << dendl;
}

/** check_local
 *
 * verifies that stray objects have been deleted
 */
void PrimaryLogPG::check_local()
{
  dout(10) << __func__ << dendl;

  ceph_assert(
    info.last_update >=
    recovery_state.get_pg_log().get_tail());  // otherwise we need some help!

  if (!cct->_conf->osd_debug_verify_stray_on_activate)
    return;

  // just scan the log.
  set<hobject_t> did;
  for (list<pg_log_entry_t>::const_reverse_iterator p = recovery_state.get_pg_log().get_log().log.rbegin();
       p != recovery_state.get_pg_log().get_log().log.rend();
       ++p) {
    if (did.count(p->soid))
      continue;
    did.insert(p->soid);

    if (p->is_delete() && !is_missing_object(p->soid)) {
      dout(10) << " checking " << p->soid
	       << " at " << p->version << dendl;
      struct stat st;
      int r = osd->store->stat(
	ch,
	ghobject_t(p->soid, ghobject_t::NO_GEN, pg_whoami.shard),
	&st);
      if (r != -ENOENT) {
	derr << __func__ << " " << p->soid << " exists, but should have been "
	     << "deleted" << dendl;
	ceph_abort_msg("erroneously present object");
      }
    } else {
      // ignore old(+missing) objects
    }
  }
}

// ===========================
// pool migration
// 区分预复制头、复制后排队删除以及等待克隆结束再删头三种动作。
enum { COPY_HEAD, COPY_DELETE_NEXT, DELETE_HEAD };

// 源端复制回调决定下一步是安排删除还是等待同组克隆。
struct C_Migrate : public Context {
  PrimaryLogPGRef pg;
  // 源对象标识同时关联在途迁移、恢复和远程请求。
  hobject_t oid;
  // 保存发起复制时的重置纪元，用于识别过期回包。
  epoch_t last_peering_reset;
  // 远程提交后写回事务号，以便暂停时取消。
  ceph_tid_t tid;
  // 动作区分预先复制头对象和复制后即可排队删除的对象。
  int action;
  C_Migrate(PrimaryLogPG *p, hobject_t o, epoch_t lpr, int action)
    : pg(p), oid(o), last_peering_reset(lpr),
      tid(0), action(action)
  {}
  void finish(int r) override {
    // 在 PG 锁内核销在途项，防止与暂停或区间变更交错。
    std::scoped_lock l{*pg};
    if (r == -ECANCELED) {
      // 已撤销登记的取消回调无需处理，仍在途则按忙转入重试。
      if (!pg->pool_migrations_in_flight.count(oid)) {
        // Objecter/OSD shutdown path
        return;
      }
      ldpp_dout(pg, 10) << "C_Migrate::finish -ECANCELED for in-flight " << oid
                        << ", draining as retryable" << dendl;
      r = -EBUSY;
    }
    pg->pool_migration_head_copy_in_flight.erase(oid);
    pg->pool_migration_copy_tids.erase(oid);
    // An op from a previous interval is stale. Its own recovering entry was already
    // removed by clear_recovery_state at the interval change, so any entry in recovering
    // belongs to recovery, not migration. So skip removing any stale entry from recovering
    // so that we don't drop the read lock, but still drain the pool migration accounting
    // if we are quiescing.
    // 旧区间的回调通常直接忽略，等待排空时仍须回收旧任务。
    const bool stale = (last_peering_reset != pg->get_last_peering_reset());
    // If the PG was reset and no quiesce is active, discard this stale op.
    if (stale &&
        pg->pool_migration_quiesce_reason == PrimaryLogPG::PoolMigrationQuiesceReason::NONE) {
      return;
    }

    // If quiescing, treat all completions as failures to drain the queue
    // 正在排空时即使远端成功也走清理路径，避免继续删除源数据。
    if (pg->pool_migration_quiesce_reason != PrimaryLogPG::PoolMigrationQuiesceReason::NONE) {
      ldpp_dout(pg, 10) << "C_Migrate::finish quiescing mode (reason="
                        << (int)pg->pool_migration_quiesce_reason
                        << "), treating as failure for " << oid << dendl;
      r = -EIO;  // Treat as failure to trigger cleanup path
    }

    // 失败先按错误分类撤销当前复制，再处理克隆所属头的占位。
    if (r < 0) {
      pg->handle_pool_migration_copy_failure(oid, r, stale);
      if (oid.is_snap()) {
        // Abandon the migrating head object as well, unless its own copy is
        // still outstanding: the head's C_Migrate then drops it.
        auto head = oid.get_head();
        if (!pg->pool_migration_head_copy_in_flight.count(head)) {
          if (!stale) {
            pg->pgbackend->cancel_recovery_op(head);
            pg->release_recovering(head);
          }
          pg->pool_migrations_in_flight.erase(head);
          // handle_pool_migration_copy_failure already checked for quiesce
          // completion, but it ran before we removed the head here.  Check
          // again now that the set may be empty.
          if (pg->pool_migration_quiesce_reason !=
              PrimaryLogPG::PoolMigrationQuiesceReason::NONE &&
              pg->pool_migrations_in_flight.empty()) {
            pg->handle_pool_migration_quiesce_complete();
          }
        }
      }
    // 只有本次动作允许删除时才把对象送入源端有序删除队列。
    } else if (action == COPY_DELETE_NEXT) {
      // Object copied to target pool, now delete from source pool
      pg->pool_migration_source_start_delete(oid);
      if (oid.is_snap()) {
        // Check if head is waiting to be deleted
        auto head = oid.get_head();
        ceph_assert(pg->pool_migration_clones_in_flight.count(head));
        // 同组克隆计数归零后才能安排头对象删除。
        if (--pg->pool_migration_clones_in_flight[head] == 0) {
          pg->pool_migration_source_start_delete_head(head);
        } else {
          ldpp_dout(pg, 20) << "C_Migrate::finish pool migration cannot delete " << head << " as clones still in flight" << dendl;
        }
      }
    } else {
      // Head object is copied before clones, don't delete it until
      // all the clones have been copied too
      pg->finish_recovery_op(oid);
    }
  }
};

// 目标预约的异步结果同时受 PG 重置和本次预约代次约束。
struct C_PoolMigrationReservationCallback : public Context {
  PrimaryLogPGRef pg;
  epoch_t last_peering_reset;
  ceph_tid_t tid;
  // 即使 PG 没有重置，取消后重新申请也会更换代次。
  uint64_t gen;

  C_PoolMigrationReservationCallback(PrimaryLogPG *p, epoch_t lpr, uint64_t g)
    : pg(p), last_peering_reset(lpr), tid(0), gen(g)
  {}

  void finish(int r) override {
    ldpp_dout(pg, 20) << "C_PoolMigrationReservationCallback::finish r=" << r << dendl;
    std::scoped_lock lock(*pg);
    // Our own cancel (cancel_pool_migration_reservation_op) bumps the gen
    // first, so a -ECANCELED that gets past this check came from the target
    // PG suspending its migration, and is handled as a revoke below.
    // 两项标识均匹配才允许本次结果修改源端预约状态。
    if (last_peering_reset != pg->get_last_peering_reset() ||
        gen != pg->pool_migration_reservation_gen) {
      ldpp_dout(pg, 10) << "C_PoolMigrationReservationCallback::finish stale, ignoring" << dendl;
      return;
    }

    if (r != 0) {
      ldpp_dout(pg, 1) << "C_PoolMigrationReservationCallback::finish() ERROR: reservation failed with r=" << r << dendl;

      // 目标忙时通过定时器延后重试，避免立即反复申请。
      if (r == -EBUSY) {
        // Target PG epoch is ahead of ours, try again after a short delay
        pg->pool_migration_reservations_granted_source = false;
        // 以最大事务编号表示正在等定时器，取消时不能拿它撤销远程请求。
        pg->pool_migration_reservation_tid = std::numeric_limits<ceph_tid_t>::max();
        PrimaryLogPGRef pgref = pg;
        uint64_t my_gen = gen;
        // 在恢复定时器锁内登记一秒后的工作，回调另经 PG 纪元检查。
        std::lock_guard timer_lock(pg->osd->recovery_request_lock);
        pg->osd->recovery_request_timer.add_event_after(
          1.0,
          pgref->bless_context(new LambdaContext([pgref, my_gen](int) {
            // 定时器触发时还需确认等待期间没有取消或重建预约。
            if (my_gen != pgref->pool_migration_reservation_gen) {
              return;
            }
            pgref->pool_migration_reservation_tid = 0;
            pgref->queue_recovery();
          })));
        return;
      // 目标容量不足和预约被撤回分别通知迁移状态机。
      } else if (r == -ENOSPC) {
        pg->stop_pool_migration_toofull();
      } else {
        pg->stop_pool_migration_revoked();
      }
      pg->pool_migration_reservation_tid = 0;
      return;
    }

    pg->pool_migration_reservation_tid = 0;
    pg->pool_migration_reservations_granted_source = true;
    pg->queue_recovery();
  }
};

// 所有克隆依赖清空后将头对象接入源端删除流程。
void PrimaryLogPG::pool_migration_source_start_delete_head(hobject_t oid)
{
  ceph_assert(pool_migration_clones_in_flight.count(oid) &&
              pool_migration_clones_in_flight[oid] == 0);
  ceph_assert(recovering.count(oid));

  ObjectContextRef obc = get_object_context(oid, false);
  ceph_assert(obc);

  pool_migration_clones_in_flight.erase(oid);
  start_recovery_op(oid);
  pool_migration_source_start_delete(oid);
}

// 复制可以乱序完成，源端删除必须从当前水位连续推进。
void PrimaryLogPG::pool_migration_source_start_delete(hobject_t oid)
{
  pool_migration_source_delete_pending_lock.insert(oid);

  if (pool_migration_watermark == oid) {
    // 依次消费已准备好的相邻对象，碰到锁冲突就停在当前水位。
    while (pool_migration_source_delete_pending_lock.contains(pool_migration_watermark)) {
      if (!pool_migration_source_delete(pool_migration_watermark)) {
        break;
      }
    }
  } else {
    // Copy completed out of order - wait for earlier copy to complete.
    // Check that the watermark object is being migrated
    dout(20) << __func__ << " pool migration " << oid << " waiting for " << pool_migration_watermark << dendl;
    ceph_assert(pool_migrations_in_flight.contains(pool_migration_watermark));
  }

}

// 取得迁移写锁后用独立删除日志撤销源对象。
bool PrimaryLogPG::pool_migration_source_delete(hobject_t oid)
{
  ObjectContextRef obc = get_object_context(oid, false);
  ceph_assert(obc);
  if (double hold = cct->_conf.get_val<double>(
        "osd_debug_pool_migration_hold_source_delete"); hold > 0) {
    cct->_conf.set_val("osd_debug_pool_migration_hold_source_delete", "0");
    auto reader = std::make_shared<ObcLockManager>();
    if (reader->try_get_read_lock(oid, obc)) {
      derr << __func__ << " injecting a read of " << oid << " for "
           << hold << "s" << dendl;
      PrimaryLogPGRef pg(this);
      std::lock_guard l(osd->recovery_request_lock);
      osd->recovery_request_timer.add_event_after(
        hold,
        new LambdaContext([pg, reader](int) {
          std::scoped_lock locker{*pg};
          pg->release_object_locks(*reader);
        }));
    }
  }
  OpContextUPtr ctx = simple_opc_create(obc);

  // 取锁失败时关闭临时上下文，保留待删除登记供解锁后重试。
  if (!ctx->lock_manager.get_pool_migration_write(oid, obc, std::nullopt)) {
    close_op_ctx(ctx.release());
    // Lock acquisition failed - object is already in pending set
    dout(20) << __func__ << " pool migration delayed on " << oid
             << "; could not get lock, will retry" << dendl;
    return false;
  }
  dout(20) << __func__ << " pool migration deleting " << oid << dendl;

  // Lock acquired successfully - remove from pending set
  // 已获得锁才从待处理集合移除，后续责任交给复制记录。
  pool_migration_source_delete_pending_lock.erase(oid);

  uint64_t object_size = obc->obs.oi.size;
  epoch_t last_peering_reset = get_last_peering_reset();
  // 记录发起时的重置纪元和原字节数，删除收尾时对象可能已消失。
  ctx->register_on_finish(
            [this, oid, last_peering_reset, object_size]() {
              dout(20) << __func__ << " pool migration finished migrating " << oid << dendl;
              // Only process if PG hasn't been reset since we started this operation
              // 旧区间的清理回调不能按当前区间成功迁移计数。
              if (last_peering_reset != get_last_peering_reset()) {
                dout(20) << __func__ << " cb->lpr " << last_peering_reset <<
                            " current lpr " << get_last_peering_reset() << dendl;
                // The interval changed while this source delete was
                // outstanding. recovering state is already torn down, so skip
                // the normal on_global_recover path, but still drop the object
                // from the in-flight set or a quiesce could never drain.
                // Bookkeeping only: do NOT drive the quiesce state machine here
                // - we run mid-teardown from apply_and_flush_repops(), before
                // _on_activate_committed() has re-scanned the interval. The
                // quiesce is completed later in the correct context, by
                // _on_activate_committed() (if already drained) or C_Migrate::
                // finish() (for copies still in flight).
                if (pool_migrations_in_flight.erase(oid)) {
                  dout(10) << __func__ << " removed post-reset source delete of "
                           << oid << " from in-flight set" << dendl;
                }
                return;
              }
              auto i = recovering.find(oid);
              ceph_assert(i != recovering.end());
              object_stat_sum_t stat_diff;
              stat_diff.num_objects_migrated = 1;
              stat_diff.num_bytes_migrated = object_size;
              new_pool_migration_interval_in_flight = false;
              // 正常结束时释放恢复占位，随后尝试继续处理等待水位的删除。
              on_global_recover(oid, stat_diff, false);
              pool_migration_source_delete_pending();
            });
  ctx->at_version = get_next_version();
  ceph_assert(ctx->new_obs.exists);
  // 强制移除源实体且不计客户端写入，避免留下缓存白化标记。
  int ret = _delete_oid(ctx.get(), true, false, true);
  ceph_assert(ret == 0);
  if (obc->obs.oi.is_omap()) {
    ctx->delta_stats.num_objects_omap--;
  }
  // 以删除类型固化版本和日志后交给内部复制路径。
  finish_ctx(ctx.get(), pg_log_entry_t::DELETE);
  simple_opc_submit(std::move(ctx));
  return true;
}

// 只从待删除集合中取与当前迁移水位一致的对象。
void PrimaryLogPG::pool_migration_source_delete_pending()
{
  while (!pool_migration_source_delete_pending_lock.empty()) {
    hobject_t oid = *pool_migration_source_delete_pending_lock.begin();
    // 更早复制尚未结束时不能越过它删除后续对象。
    if (oid != pool_migration_watermark) {
      // Wait for an earlier copy to complete
      ceph_assert(pool_migrations_in_flight.contains(pool_migration_watermark));
      break;
    }
    if (!pool_migration_source_delete(oid)) {
      break;
    }
  }
}

// 锁释放后单独调度待删除工作，避免再次申请已被占用的恢复名额。
void PrimaryLogPG::queue_pool_migration_source_deletes()
{
  // Not left to recovery: the object whose delete waited holds a recovery
  // slot until the delete completes
  schedule_recovery_work(
    // 使用不代持 PG 锁的包装，在调度回调中重试水位删除。
    bless_unlocked_gencontext(
      make_gen_lambda_context<ThreadPool::TPHandle&>(
        [this](ThreadPool::TPHandle&) {
          pool_migration_source_delete_pending();
        }).release()),
    1);
}

// 目标重新接收迁移前清理指定源 PG 在水位之后遗留的工作和对象。
void PrimaryLogPG::pool_migration_target_delete(const pg_t &source_pg,
                                                const hobject_t &watermark,
                                                HBHandle *handle)
{
  dout(20) << __func__ << " deleting objects with watermark >= " << watermark << dendl;

  hobject_t pg_end = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
  hobject_t current = watermark;
  uint64_t deleted = 0;
  bool done = false;

  // Track all heads whose clones are not deleted (below watermark).
  // A clone without a head triggers recovery asserts, so we must not delete
  // any head that still has a clone. The head will be migrated again,
  // this is fine.
  std::set<hobject_t> skipped_clone_heads;

  // Cancel any in-flight copy-from ops from the source PG making this
  // reservation request that are for objects >= watermark.
  // They must be stale ops from a previous interval. We can't rely on the source PG
  // to drain these ops by quiescing because the source PG may have a
  // new primary OSD. The source PG will re-send all objects from the watermark
  // in the reservation request so cancelling here is safe.
  {
    std::vector<CopyOpRef> to_cancel;
    // 仅撤销来自指定源分片且对象位置不小于源端水位的迁移复制。
    for (auto& [dest, cop] : copy_ops) {
      if (!(cop->flags & CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION)) {
        continue;
      }
      // Don't cancel copies belonging to other source PGs.
      if (get_source_pg_from_hash(dest) != source_pg) {
        continue;
      }
      hobject_t dest_in_source_pool = dest;
      dest_in_source_pool.pool = watermark.pool;
      if (dest_in_source_pool < watermark) {
        continue;
      }
      // Collect first: cancel_copy() erases from copy_ops.
      to_cancel.push_back(cop);
    }
    // 先收集再取消，避免遍历时修改复制索引。
    if (!to_cancel.empty()) {
      std::vector<ceph_tid_t> tids;
      for (auto& cop : to_cancel) {
        dout(10) << __func__ << " cancelling in-flight copy for "
                 << cop->obc->obs.oi.soid << " (>= watermark " << watermark
                 << ")" << dendl;
        // Answer with a retryable error: the source only resends on an
        // interval change of this PG, and could otherwise never quiesce.
        cancel_copy(cop, false, &tids, -EBUSY);
      }
      osd->objecter->op_cancel(tids, -ECANCELED);
    }
  }

  // 分页扫描目标对象范围，逐项换回源池坐标判断归属。
  while (current < pg_end && !done) {
    vector<hobject_t> objects;
    hobject_t next;

    if (handle) {
      handle->reset_tp_timeout();
    }

    int r = pgbackend->objects_list_partial(
      current,
      cct->_conf->osd_backfill_scan_min,
      cct->_conf->osd_backfill_scan_max,
      &objects,
      &next);

    ceph_assert(r >= 0);

    for (const auto& obj : objects) {
      if (obj >= pg_end) {
        dout(20) << __func__ << " reached PG end at " << obj << dendl;
        done = true;
        break;
      }

      // We don't want to delete objects that came from other source PGs
      pg_t obj_source_pg = get_source_pg_from_hash(obj);
      // 多个源 PG 可能汇入同一目标，不能删除其他源的对象。
      if (obj_source_pg != source_pg) {
        dout(20) << __func__ << " skipping " << obj << " from source PG " << obj_source_pg << dendl;
        continue;
      }

      // Objects already in the target pool now use the target pool number instead of source pool number.
      // Create a version of the target object with the source pool number for comparison.
      hobject_t obj_in_source_pool = obj;
      obj_in_source_pool.pool = watermark.pool;

      // 水位之前的数据已经迁移完成，保留这些克隆及其所需的头。
      if (obj_in_source_pool < watermark) {
        dout(20) << __func__ << " skipping " << obj << " (< watermark " << watermark << ")" << dendl;
        if (obj.is_snap()) {
          skipped_clone_heads.insert(obj.get_head());
        }
        continue;
      }

      if (obj.is_head() && skipped_clone_heads.contains(obj)) {
        dout(20) << __func__ << " skipping head " << obj
                 << " because its clone below watermark was retained" << dendl;
        continue;
      }

      ObjectContextRef obc = get_object_context(obj, false);
      // 内存中已不存在的对象不再发起重复删除。
      if (!obc || !obc->obs.exists) {
        continue;
      }

      OpContextUPtr ctx = simple_opc_create(obc);

      ctx->at_version = get_next_version();
      // 用内部迁移删除移除残留，避免按用户写统计。
      int ret = _delete_oid(ctx.get(), true, false, true);
      ceph_assert(ret == 0);
      if (obc->obs.oi.is_omap()) {
        ctx->delta_stats.num_objects_omap--;
      }
      dout(20) << __func__ << " pool migration deleting " << obj << dendl;
      finish_ctx(ctx.get(), pg_log_entry_t::DELETE);
      simple_opc_submit(std::move(ctx));
      deleted++;
    }

    // 游标不再前进或已经越过 PG 末端时停止分页。
    if (next == current || next >= pg_end) {
      break;
    }
    current = next;
  }

  dout(20) << __func__ << " deleted " << deleted << " stale objects" << dendl;
}

// 用在途集合和迁移水位界定当前必须等待的对象区间。
bool PrimaryLogPG::is_pool_migration_in_progress(const hobject_t& soid) const
{
  // [watermark, last started] only holds objects being copied while a copy
  // is in flight; when the migration is stalled nothing needs to wait.
  return !pool_migrations_in_flight.empty() &&
         pool_migration_watermark <= soid &&
         last_pool_migration_started.get_head() >= soid;
}

// 水位或在途范围变化后重查先前被迁移阻塞的写。
void PrimaryLogPG::kick_pool_migration_blocked_writes()
{
  for (auto it = pool_migration_blocked_writes.begin();
       it != pool_migration_blocked_writes.end(); ) {
    // 仍落在迁移范围内的对象保留等待，其余请求重回退化检查。
    if (is_pool_migration_in_progress(*it)) {
      ++it;
      continue;
    }
    auto entry = waiting_for_degraded_object.find(*it);
    if (entry != waiting_for_degraded_object.end()) {
      dout(20) << __func__ << " kicking degraded waiters on " << *it << dendl;
      requeue_ops(entry->second, OpWaitingList::DEGRADED_OBJECT);
      waiting_for_degraded_object.erase(entry);
    }
    it = pool_migration_blocked_writes.erase(it);
  }
}

// 排空时释放已经没有复制或删除工作支撑的头对象占位。
void PrimaryLogPG::drop_pool_migration_heads_without_ops()
{
  // recover_pool_migration() does not run while quiescing, so only an
  // outstanding clone copy's failure path would drop a head that is waiting
  // for its clones.
  for (auto it = pool_migration_clones_in_flight.begin();
       it != pool_migration_clones_in_flight.end(); ) {
    const hobject_t head = it->first;
    bool clone_copy_outstanding = false;
    // 检查同一头下是否仍有克隆等待远端复制完成。
    for (const auto& [oid, tid] : pool_migration_copy_tids) {
      if (oid.is_snap() && oid.get_head() == head) {
        clone_copy_outstanding = true;
        break;
      }
    }
    if (clone_copy_outstanding ||
        pool_migration_head_copy_in_flight.count(head) ||
        !pool_migrations_in_flight.count(head)) {
      ++it;
      continue;
    }
    dout(10) << __func__ << " dropping " << head
             << " with no outstanding op from in-flight set" << dendl;
    pgbackend->cancel_recovery_op(head);
    release_recovering(head);
    pool_migrations_in_flight.erase(head);
    it = pool_migration_clones_in_flight.erase(it);
  }
}

// 最后一笔在途工作结束后按暂停原因决定恢复、停止或切换区间。
void PrimaryLogPG::handle_pool_migration_quiesce_complete()
{
  dout(10) << __func__ << " all migrations drained, quiesce_reason="
           << (int)pool_migration_quiesce_reason
           << " error=" << pool_migration_quiesce_error_code << dendl;

  PoolMigrationQuiesceReason reason = pool_migration_quiesce_reason;
  int error_code = pool_migration_quiesce_error_code;

  // Reset quiesce state
  // 先清空旧原因，后续调度才能启动新一轮迁移。
  pool_migration_quiesce_reason = PoolMigrationQuiesceReason::NONE;
  pool_migration_quiesce_error_code = 0;
  pool_migration_clones_in_flight.clear();
  pool_migration_head_copy_in_flight.clear();

  switch (reason) {
    case PoolMigrationQuiesceReason::NONE:
      // Should not happen
      dout(1) << __func__ << " Quiescing with reason NONE" << dendl;
      break;
    // 可重试错误需重新取得目标预约后才继续。
    case PoolMigrationQuiesceReason::RETRY_NEEDED:
      // Retryable error - request new reservation and resume
      dout(10) << __func__ << " requesting new reservation for retry" << dendl;
      if (pool_migration_target_pg) {
        // Migration will resume when reservation is granted
        pool_migration_reservations_granted_source = false;
        pool_migration_request_target_reservation();
      }
      break;
    case PoolMigrationQuiesceReason::FATAL_ERROR:
      // Fatal error - stop migration
      // 目标不存在时报告无法找到对象，其他终止错误保留原错误码。
      if (error_code == -ENOENT) {
        dout(10) << __func__ << " signaling unfound" << dendl;
        stop_pool_migration_unfound();
      } else {
        dout(10) << __func__ << " signaling error " << cpp_strerror(error_code) << dendl;
        stop_pool_migration_error(error_code);
      }
      break;
    case PoolMigrationQuiesceReason::SUSPEND_NEEDED:
      // The drain erased the in-flight copies without advancing the watermark,
      // so rewind last_pool_migration_started to the watermark.
      // RETRY_NEEDED does this at the failure site and NEW_INTERVAL via
      // _on_activate_committed(); SUSPEND is the only resuming path that must
      // do it here.
      last_pool_migration_started = pool_migration_watermark;
      dout(10) << __func__ << " drain complete, completing suspension" << dendl;
      on_pool_migration_source_suspended();
      // 若暂停期间已请求恢复，等旧复制排空后按记录的延迟调度。
      if (pool_migration_resume_pending) {
        // the deferral that suspended us waited for this drain
        pool_migration_resume_pending = false;
        dout(10) << __func__ << " resuming in " << pool_migration_resume_delay
                 << "s" << dendl;
        schedule_event_after(
          std::make_shared<PGPeeringEvent>(
            get_osdmap_epoch(), get_osdmap_epoch(),
            PeeringState::DoPoolMigration()),
          pool_migration_resume_delay);
      }
      break;
    case PoolMigrationQuiesceReason::NEW_INTERVAL:
      // The in-flight ops from the previous interval have drained. The
      // interval was already re-scanned in _on_activate_committed(), so just
      // queue_recovery to request reservations and restart migration.
      dout(10) << __func__ << " new interval drain complete, restarting migration" << dendl;
      pool_migration_reservations_granted_source = false;
      queue_recovery();
      break;
  }
  kick_pool_migration_blocked_writes();
}

// 按对象释放恢复登记及其可能持有的恢复读锁。
void PrimaryLogPG::release_recovering(const hobject_t &oid)
{
  auto i = recovering.find(oid);
  if (i == recovering.end()) {
    return;
  }
  // 只有确实持有恢复读标记时才唤醒锁等待者。
  if (i->second && i->second->rwstate.recovery_read_marker) {
    list<OpRequestRef> requeue_list;
    i->second->drop_recovery_read(&requeue_list);
    requeue_ops(requeue_list, OpWaitingList::OBJECT_LOCK);
  }
  recovering.erase(i);
}

// 迁移复制失败先停止扩大发送范围，再等待其他复制退出。
void PrimaryLogPG::handle_pool_migration_copy_failure(hobject_t oid, int r, bool stale)
{
  dout(10) << __func__ << " " << oid << " failed with " << r << dendl;

  // If already quiescing, treat -EIO as retryable since it's expected
  // when C_Migrate::finish converts completions to -EIO during quiesce
  // 忙或源版本断言不匹配可重试，排空期间合成的读写错误也走清理。
  bool is_retryable = (r == -EBUSY || r == -ERANGE || r == -EOVERFLOW) ||
    (r == -EIO && pool_migration_quiesce_reason != PoolMigrationQuiesceReason::NONE);
  // 正常迁移中的读写错误、对象缺失或权限错误会终止本轮迁移。
  bool is_fatal = (r == -ENOENT || r == -EPERM) ||
    (r == -EIO && pool_migration_quiesce_reason == PoolMigrationQuiesceReason::NONE);

  if (!is_retryable && !is_fatal) {
    // Unknown error - treat as fatal
    dout(1) << __func__ << " unknown error " << cpp_strerror(r)
            << ", treating as fatal" << dendl;
    is_fatal = true;
  }

  // Enter quiesce mode for both retryable and fatal errors
  // 首次失败固定排空原因，供最后一个回调统一处理。
  if (pool_migration_quiesce_reason == PoolMigrationQuiesceReason::NONE) {
    // First error - enter quiesce mode
    pool_migration_quiesce_reason = is_retryable ?
      PoolMigrationQuiesceReason::RETRY_NEEDED :
      PoolMigrationQuiesceReason::FATAL_ERROR;
    pool_migration_quiesce_error_code = r;

    if (is_retryable) {
      dout(10) << __func__ << " entering quiesce mode for retry (error "
               << cpp_strerror(r) << "), draining "
               << pool_migrations_in_flight.size() << " in-flight migrations and "
               << pool_migration_source_delete_pending_lock.size() << " pending deletes" << dendl;
    } else {
      // Fatal error - ENOENT means the object was not found on the target (unfound)
      if (r == -ENOENT) {
        dout(10) << __func__ << " copy_from failed with ENOENT (unfound), entering quiesce mode" << dendl;
      } else {
        dout(1) << __func__ << " copy_from failed with fatal error " << cpp_strerror(r)
                << ", entering quiesce mode" << dendl;
      }
      dout(10) << __func__ << " draining " << pool_migrations_in_flight.size()
               << " in-flight migrations and "
               << pool_migration_source_delete_pending_lock.size() << " pending deletes" << dendl;
    }

    // Flush all pending delete operations waiting for locks
    // These are blocked waiting for earlier migrations and need cleanup
    // 未取到删除锁的对象不会再有复制回调，需要主动撤销恢复占位。
    while (!pool_migration_source_delete_pending_lock.empty()) {
      hobject_t pending_oid = *pool_migration_source_delete_pending_lock.begin();
      pool_migration_source_delete_pending_lock.erase(pool_migration_source_delete_pending_lock.begin());

      // Clean up recovering state for pending deletes
      ceph_assert(recovering.count(pending_oid));
      pgbackend->cancel_recovery_op(pending_oid);
      release_recovering(pending_oid);
      finish_recovery_op(pending_oid);
      // Abandon this deferred source-delete. Its copy already completed (so no
      // C_Migrate will ever drain it) and the delete now never runs, so it would
      // sit in pool_migrations_in_flight forever and hang the quiesce. Drop it here.
      // recover_pool_migration re-copies it from the watermark after the retry.
      pool_migrations_in_flight.erase(pending_oid);
      dout(20) << __func__ << " flushed pending delete for " << pending_oid << dendl;
    }
  } else {
    // Already quiescing - this is expected as in-flight operations drain.
    // Check if we need to upgrade from retry to fatal error. NEW_INTERVAL and
    // SUSPEND_NEEDED are deliberately NOT upgraded here: while either is active,
    // C_Migrate::finish rewrites every completion to -EIO before calling this,
    // so is_fatal is never true for those reasons.
    // 后续严重错误可以把先前的重试决定升级为停止。
    if (pool_migration_quiesce_reason == PoolMigrationQuiesceReason::RETRY_NEEDED && is_fatal) {
      dout(10) << __func__ << " upgrading quiesce reason from RETRY_NEEDED to FATAL_ERROR "
               << "due to fatal error " << cpp_strerror(r) << dendl;
      pool_migration_quiesce_reason = PoolMigrationQuiesceReason::FATAL_ERROR;
      // Don't overwrite pool_migration_quiesce_error_code - keep the first error
    } else {
      dout(20) << __func__ << " already quiescing (reason=" << (int)pool_migration_quiesce_reason
               << "), continuing drain" << dendl;
    }
  }

  // Remove the failed object from in-flight tracking
  pool_migrations_in_flight.erase(oid);
  drop_pool_migration_heads_without_ops();

  // For retryable errors, reset last_pool_migration_started so recover_pool_migration
  // will retry this object after quiesce completes and reservation is granted
  if (pool_migration_quiesce_reason == PoolMigrationQuiesceReason::RETRY_NEEDED) {
    last_pool_migration_started = pool_migration_watermark;
    dout(20) << __func__ << " reset last_pool_migration_started to "
             << pool_migration_watermark << " for retry of " << oid
             << " after quiesce" << dendl;
  }

  // Check if all in-flight migrations have drained
  if (pool_migrations_in_flight.empty()) {
    handle_pool_migration_quiesce_complete();
  } else {
    dout(10) << __func__ << " waiting for " << pool_migrations_in_flight.size()
             << " in-flight migrations to complete" << dendl;
  }

  // 只撤销当前区间仍登记的恢复操作，避免重复释放旧任务。
  if (!stale && recovering.count(oid)) {
    pgbackend->cancel_recovery_op(oid);
    release_recovering(oid);
    finish_recovery_op(oid);
  }

  // last_pool_migration_started may have been rewound
  // 迁移范围可能回退，重新检查受阻写是否已经可以执行。
  kick_pool_migration_blocked_writes();
}

/**
 * Work out how many target PGs are still to be migrated from
 * a hash position within this PG.
 *
 * Does not have knowledge of other source PGs which may also be
 * migrating simultaneously, these will be included in the returned count.
 */
// 估算从给定哈希位置起还会涉及多少不同的目标 PG。
uint16_t PrimaryLogPG::count_remaining_target_pgs(const hobject_t &hobj)
{
  std::optional<int64_t> migration_target_pool = get_pgpool().info.migration_target;
  ceph_assert(migration_target_pool.has_value());

  const pg_pool_t *spi = get_osdmap()->get_pg_pool((int) get_pgid().pool());
  const pg_pool_t *tpi = get_osdmap()->get_pg_pool((int) migration_target_pool.value());
  const uint32_t position_hash = hobj.get_hash();
  vector<pg_t> still_to_migrate;

  for (unsigned pgid = 0;
                pgid < std::max(spi->get_pg_num(), tpi->get_pg_num());
                pgid++) {
    // the lowest hash that maps to this pgid
    uint32_t lowest_hash = pgid;
    unsigned source_pgid = spi->raw_hash_to_pg(lowest_hash);
    unsigned target_pgid = tpi->raw_hash_to_pg(lowest_hash);
    pg_t source_pg{source_pgid, (uint64_t) get_pgid().pool()};
    pg_t target_pg{target_pgid, (uint64_t) migration_target_pool.value()};

    if (source_pg == get_pgid().pgid &&
       (tpi->raw_hash_to_pg(position_hash) == target_pgid ||
       reverse_bits(position_hash) <= reverse_bits(lowest_hash))) {
      // Watermark hash position is in the current or a higher target PG - include
      still_to_migrate.push_back(target_pg);
    }
  }

  // May have duplicate entries if source pg_num > target pg_num
  // 对目标编号排序去重，避免同一分片被多次计入预约估算。
  std::sort(still_to_migrate.begin(), still_to_migrate.end());
  auto last = std::unique(still_to_migrate.begin(), still_to_migrate.end());
  still_to_migrate.erase(last, still_to_migrate.end());

  dout(20) << __func__ << " hobj hash: " << std::hex << reverse_bits(position_hash)
           << ". source pg: " << spi->raw_hash_to_pg(position_hash)
           << ". target pg: " << tpi->raw_hash_to_pg(position_hash)
           << ". still_to_migrate: " << still_to_migrate << dendl;

  return still_to_migrate.size();
}

/**
 * Get the pg_t for the migration source PG from a hash position
 */
// 按源池的 PG 数将对象哈希还原为源分片。
pg_t PrimaryLogPG::get_source_pg_from_hash(const hobject_t &hobj)
{
  std::optional<int64_t> migration_source_pool = get_pgpool().info.migration_src;
  ceph_assert(migration_source_pool.has_value());
  const pg_pool_t *spi = get_osdmap()->get_pg_pool((int) migration_source_pool.value());
  return { spi->raw_hash_to_pg(hobj.get_hash()), (uint64_t) migration_source_pool.value() };
}

/**
 * Get the pg_t for the migration target PG from a hash position
 */
// 按目标池自己的映射规则选择接收该对象的分片。
pg_t PrimaryLogPG::get_target_pg_from_hash(const hobject_t &hobj)
{
  std::optional<int64_t> migration_target_pool = get_pgpool().info.migration_target;
  ceph_assert(migration_target_pool.has_value());
  const pg_pool_t *tpi = get_osdmap()->get_pg_pool((int) migration_target_pool.value());
  return { tpi->raw_hash_to_pg(hobj.get_hash()), (uint64_t) migration_target_pool.value() };
}

/**
 * recover_pool_migration
 *
 * Schedule work for pool migration
 */
// 在给定操作预算内推进迁移复制、源端删除和目标预约。
uint64_t PrimaryLogPG::recover_pool_migration(
  uint64_t max,
  ThreadPool::TPHandle &handle, bool *work_started)
{
  dout(10) << __func__ << " (" << max << ")"
           << " last_pool_migration_started " << last_pool_migration_started
           << (new_pool_migration_interval ? " new_pool_migration_interval":"")
           << (pool_migration_quiesce_reason != PoolMigrationQuiesceReason::NONE ?
               " quiescing":"")
           << dendl;

  // If quiescing, don't start any new migration work
  // Allow pending lock retries to continue so they can be cleaned up
  // 正在排空时不再启动新工作。
  if (pool_migration_quiesce_reason != PoolMigrationQuiesceReason::NONE) {
    dout(10) << __func__ << " quiescing (reason=" << (int)pool_migration_quiesce_reason
             << "), skipping new migration work" << dendl;
    *work_started = true;
    return 0;
  }

  unsigned ops = 0;

  // First, retry any pending lock acquisitions for source deletes
  // This ensures we complete in-progress migrations before starting new ones
  // 优先重试已完成复制但尚未获得删除锁的水位对象。
  while (!pool_migration_source_delete_pending_lock.empty() && ops < max) {
    hobject_t oid = *pool_migration_source_delete_pending_lock.begin();
    if (oid != pool_migration_watermark) {
      // Wait for an earlier copy to complete
      ceph_assert(pool_migrations_in_flight.contains(pool_migration_watermark));
      break;
    }
    dout(20) << __func__ << " retrying source delete lock acquisition for " << oid << dendl;

    // Try to delete - returns true if lock acquired, false otherwise
    // Object remains in list and will be removed by pool_migration_source_delete if successful
    if (!pool_migration_source_delete(oid)) {
      dout(20) << __func__ << " lock retry failed for " << oid << ", will try again later" << dendl;
      break;  // Don't process more retries this iteration
    }

    ops++;
    *work_started = true;
  }

  while (ops < max) {
    // 扫描到末尾仍要等在途工作清空并核实水位。
    if (last_pool_migration_started.is_max()) {
      // Started all objects
      if (!pool_migrations_in_flight.empty()) {
        // but still waiting for in flight migrations
        *work_started = true;
        return ops;
      }

      if (!pool_migration_watermark.is_max()) {
        // Started but haven't finished all objects
        // and nothing in flight, so ops have failed! Need to retry
        dout(20) << __func__ << " resetting last_pool_migration_started from "
                 << last_pool_migration_started << " to " << pool_migration_watermark
                 << " to retry failed objects" << dendl;
        last_pool_migration_started = pool_migration_watermark;
        kick_pool_migration_blocked_writes();
        return ops;
      }

      // All objects have migrated. The source PG must now be empty
      hobject_t pg_end = info.pgid.pgid.get_hobj_end(pool.info.get_pg_num());
      vector<hobject_t> remaining;
      // 最后再次检查源池是否仍有实体，防止漏迁对象。
      int r = pgbackend->objects_list_range(hobject_t(), pg_end, &remaining);
      ceph_assert(r >= 0);
      if (!remaining.empty()) {
        // Every OSD that becomes primary would hit this again, so aborting
        // would take the PG down for good. Stop the migration with an error
        // instead and leave the PG serving I/O.
        derr << __func__ << " pg " << info.pgid
             << " pool migration complete but PG is not empty."
             << " remaining=" << remaining
             << dendl;
        osd->clog->error() << "pg " << info.pgid
                           << " pool migration finished but "
                           << remaining.size()
                           << " object(s) remain in the source PG";
        stop_pool_migration_error(-ENOTEMPTY);
        return ops;
      }

      if (pool_migration_target_pg.has_value()) {
        pool_migration_release_target_reservation();
      }
      return ops;
    }

    // Start next pool migration
    *work_started = true;

    // Process log updates and ensure our interval is populated
    update_range(&pool_migration_info, &handle);
    hobject_t soid = last_pool_migration_started;

    if (soid == pool_migration_info.end) {
      dout(20) << __func__ << " end of cache reached, waiting for pool_migration_watermark to catch up" << dendl;
      return ops;
    }
    ceph_assert(!soid.is_min());
    ceph_assert(!soid.is_max());

    int action;
    hobject_t snap_head;
    // 遇到首个克隆时先复制头和快照集，后续克隆再分别迁移。
    if (soid.is_snap()) {
      snap_head = soid.get_head();
      if (pool_migrations_in_flight.count(snap_head)) {
        // Head has been copied, so migrate the clone
        action = COPY_DELETE_NEXT;
      } else {
        // Head hasn't been copied yet, do that first
        action = COPY_HEAD;
      }
    } else {
      // 已提前复制的头在遍历到自身时只需协调删除。
      if (pool_migrations_in_flight.count(soid.get_head())) {
        // Head has been copied, clones have been copied+deleted, now delete the head
        action = DELETE_HEAD;
      } else {
        // Head without clones, migrate the head
        action = COPY_DELETE_NEXT;
      }
    }

    if (action == COPY_HEAD) {
      // Migrate head object first
      soid = soid.get_head();
    }

    ObjectContextRef obc = get_object_context(soid, false);
    ceph_assert(obc);

    // 对象在扫描后已经消失时向前移动游标。
    if (!obc->obs.exists) {
      // Object was deleted after last_pool_migration_started was previously incremented
      dout(20) << __func__ << " skip (dne) " << obc->obs.oi.soid << dendl;
      last_pool_migration_started = next_pool_migration(last_pool_migration_started);
      continue;
    }

    if (action == DELETE_HEAD) {
      // Delete head object
      last_pool_migration_started = next_pool_migration(last_pool_migration_started);
      ceph_assert(pool_migration_clones_in_flight.count(soid));
      if (--pool_migration_clones_in_flight[soid] == 0) {
        pool_migration_source_start_delete_head(soid);
      } else {
        dout(20) << __func__ << " waiting for clones to complete copy before deleting head " << dendl;
      }
      continue;
    }

    pg_t current_target_pg = get_target_pg_from_hash(soid);
    dout(20) << __func__ << " current_target_pg: " << current_target_pg << dendl;

    // Check if we need to switch target PGs
    // 跨目标 PG 之前先排空当前目标的操作，再切换预约。
    if (pool_migration_reservations_granted_source &&
        pool_migration_target_pg.has_value() &&
        *pool_migration_target_pg != current_target_pg) {
      if (!pool_migrations_in_flight.empty()) {
        dout(20) << __func__ << " waiting for migrations in flight to complete before releasing reservation" << dendl;
        return ops;
      }
      dout(20) << __func__ << " switching from target " << *pool_migration_target_pg
               << " to " << current_target_pg << dendl;
      pool_migration_release_target_reservation();
      return ops;
    }

    // 没有目标许可时最多保留一个在途预约请求。
    if (!pool_migration_reservations_granted_source) {
      if (pool_migration_reservation_tid != 0) {
        dout(20) << __func__ << " waiting for reservation for target " << current_target_pg << dendl;
        return ops;
      }
      dout(20) << __func__ << " requesting reservation for target " << current_target_pg << dendl;
      pool_migration_target_pg = current_target_pg;
      pool_migration_request_target_reservation();
      return ops;
    }

    // Writes to the migration watermark object are blocked at the start of each
    // new interval. This ensures that any in flight migrations that got disrupted
    // in the previous epoch can be cleaned up on the target. In particular a
    // previous interrupted attempt at copying the object to the target pool
    // followed by a new interval and the object being deleted in the source pool
    // must not leave the object in the target pool.
    if (new_pool_migration_interval) {
      new_pool_migration_interval = false;
      new_pool_migration_interval_in_flight = true;
    }

    // 按头对象累计尚未结束的克隆依赖。
    if (!snap_head.is_min()) {
      pool_migration_clones_in_flight[snap_head]++;
    }

    ops++;
    // 同时登记恢复工作与迁移在途范围，供回调清理和有序写检查。
    start_recovery_op(soid);
    ceph_assert(!recovering.count(soid));
    recovering.insert(make_pair(soid, obc));
    pool_migrations_in_flight.insert(soid);
    if (action == COPY_HEAD) {
      // Track this head's outstanding copy op in case we need to quiesce
      pool_migration_head_copy_in_flight.insert(soid);
    }
    migration_copy_from_check(soid);
    // 目标端按迁移语义精确定位克隆，并检查预约仍然有效。
    int flags = CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION;
    flags |= CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE;
    flags |= CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION_HAS_RES;
    if (soid.is_head() && obc->ssc->snapset.seq != 0) {
      dout(20) << __func__ << " " << soid << " has clones" << dendl;
      flags |= CEPH_OSD_COPY_FROM_FLAG2_POOL_MIGRATION_HAS_CLONES;
    }
    // 预先复制头时保留当前克隆游标，避免跳过触发它的克隆。
    if (action != COPY_HEAD) {
      last_pool_migration_started = next_pool_migration(last_pool_migration_started);
    }
    ObjectOperation o;
    object_locator_t oloc(soid);
    // 将源端用户版本附在复制请求上，内容变化会触发版本断言失败。
    o.copy_from(soid.oid.name,
                soid.snap,
                oloc,
                obc->obs.oi.user_version,
                flags,
                0);
    object_locator_t base_oloc(soid);
    base_oloc.pool = *pool.info.migration_target;
    C_Migrate *fin = new C_Migrate(this,
                                   soid,
                                   get_last_peering_reset(),
                                   action);
    // Use prepare_mutate_op because we need to set the snap id so snap
    // objects get copied correctly
    // 请求发往目标池，实际取数仍由目标通过复制协议访问源端。
    Objecter::Op *objecter_op = osd->objecter->prepare_mutate_op(
      soid.oid, base_oloc, o, SnapContext(),
      ceph::real_clock::from_ceph_timespec(obc->obs.oi.mtime),
      CEPH_OSD_FLAG_MAP_SNAP_CLONE,
      new C_OnFinisher(fin,
           osd->get_objecter_finisher(get_pg_shard())));
    // 保留原快照号并在提交后记下可供撤销的远端编号。
    objecter_op->snapid = soid.snap;
    osd->objecter->op_submit(objecter_op, &fin->tid);
    // Track the objecter tid so on_shutdown can cancel this copy op and release
    // the C_Migrate PGRef
    pool_migration_copy_tids[soid] = fin->tid;

    dout(20) << "pool migration copying " << soid << dendl;
  }

  return ops;
}

// 将源端估算的字节数和对象数交给目标迁移预约流程。
void PrimaryLogPG::start_target_pool_migration(int64_t num_bytes, int64_t num_objects)
{
  // num_bytes is the source's logical size. try_reserve_recovery_space()
  // converts it to a per-shard size for erasure coded pools, on this OSD
  // and on each OSD asked to reserve, so it must not be converted here.
  queue_peering_event(
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        StartTargetPoolMigration(
          num_bytes,
          num_objects))));
}

// 通过对等状态机结束目标端迁移阶段。
void PrimaryLogPG::stop_target_pool_migration()
{
  queue_peering_event(
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::StopTargetPoolMigration())));
}

// 将缺少可用来源的迁移停止原因交给状态机。
void PrimaryLogPG::stop_pool_migration_unfound()
{
  // Always signal: this is only reached from the FATAL_ERROR quiesce completion,
  // i.e. a genuine fatal copy failure. A racing DeferPoolMigration may already
  // have left MigratingSource (clearing PG_STATE_MIGRATING); the Active-level
  // reaction records the terminal state (visible in pg status and to
  // mark_unfound_lost) rather than dropping it. Note a pending DoPoolMigration
  // retry may re-enter MigratingSource and clear it again.
  queue_peering_event(
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::PoolMigrationStoppedUnfound())));
}

// 目标空间不足时仅对仍在迁移的 PG 报告停止。
void PrimaryLogPG::stop_pool_migration_toofull()
{
  if (!recovery_state.is_migrating()) {
    dout(10) << __func__ << " no longer migrating, not signaling toofull" << dendl;
    return;
  }
  queue_peering_event(
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::PoolMigrationStoppedTooFull())));
}

// 目标预约被撤回后停止当前迁移，避免继续使用失效许可。
void PrimaryLogPG::stop_pool_migration_revoked()
{
  if (!recovery_state.is_migrating()) {
    dout(10) << __func__ << " no longer migrating, not signaling revoked" << dendl;
    return;
  }
  queue_peering_event(
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::PoolMigrationStoppedRevoked())));
}

// 将终止迁移的错误码保存在状态机事件中。
void PrimaryLogPG::stop_pool_migration_error(int error_code)
{
  // Always signal: this is only reached when the migration cannot continue,
  // from the FATAL_ERROR quiesce completion (a genuine fatal copy failure) or
  // from recover_pool_migration() finding objects left in the source PG after
  // every object has migrated. A racing DeferPoolMigration may already have
  // left MigratingSource (clearing PG_STATE_MIGRATING); the Active-level
  // reaction records the terminal state (visible in pg status) rather than
  // dropping it. Note a pending DoPoolMigration retry may re-enter
  // MigratingSource and clear it again.
  queue_peering_event(
    PGPeeringEventRef(
      std::make_shared<PGPeeringEvent>(
        get_osdmap_epoch(),
        get_osdmap_epoch(),
        PeeringState::PoolMigrationStoppedError(error_code))));
}

// 只有为暂停而排空时才记录延后恢复请求，延迟单位为秒。
bool PrimaryLogPG::pool_migration_resume_after_drain(float delay)
{
  if (pool_migration_quiesce_reason != PoolMigrationQuiesceReason::SUSPEND_NEEDED) {
    return false;
  }
  dout(10) << __func__ << " " << pool_migrations_in_flight.size()
           << " copies in flight, resuming " << delay << "s after they drain" << dendl;
  pool_migration_resume_pending = true;
  pool_migration_resume_delay = delay;
  return true;
}

// 源端暂停时撤销预约和未能取锁的删除，再等待剩余复制。
void PrimaryLogPG::on_pool_migration_source_suspended()
{
  dout(10) << __func__ << " in_flight=" << pool_migrations_in_flight.size()
           << " pending_deletes=" << pool_migration_source_delete_pending_lock.size()
           << dendl;

  // Pending-delete objects have no outstanding op to drain them: the copy already
  // completed (no C_Migrate) and the delete was never submitted. Flush them here.
  // Balance the recovery op AND drop them from pool_migrations_in_flight, or they
  // would sit there forever and the SUSPEND quiesce drain below could never complete
  while (!pool_migration_source_delete_pending_lock.empty()) {
    hobject_t pending_oid = *pool_migration_source_delete_pending_lock.begin();
    pool_migration_source_delete_pending_lock.erase(pool_migration_source_delete_pending_lock.begin());
    ceph_assert(recovering.count(pending_oid));
    pgbackend->cancel_recovery_op(pending_oid);
    release_recovering(pending_oid);
    finish_recovery_op(pending_oid);
    pool_migrations_in_flight.erase(pending_oid);
    dout(20) << __func__ << " flushed pending delete for " << pending_oid << dendl;
  }

  drop_pool_migration_heads_without_ops();

  // Flush may have abandoned copies without advancing the watermark, so rewind
  last_pool_migration_started = pool_migration_watermark;
  kick_pool_migration_blocked_writes();

  // 仍有远端复制时推迟完成暂停，由最后一个回调接续。
  if (!pool_migrations_in_flight.empty()) {
    // If there are still in-flight migrations, let the quiesce process handle it.
    // Once that completes, it will return here to finish suspending.
    dout(10) << __func__ << " waiting for " << pool_migrations_in_flight.size()
             << " in-flight migrations to drain" << dendl;
    pool_migration_quiesce_reason = PoolMigrationQuiesceReason::SUSPEND_NEEDED;
    return;
  }

  PG::on_pool_migration_source_suspended();
}

// 目标端取得资源后按源水位清理残留并回复等待预约的请求。
void PrimaryLogPG::on_pool_migration_target_reserved(HBHandle *handle) {
  dout(20) << __func__ << dendl;

  // The reservation is held from here on whether or not anyone is waiting
  // for the reply. Without the flag a later RELEASE would be ignored and a
  // later RESERVE would wait for a grant that has already happened.
  // 即使已没有待回复请求也要记录已获预约，保证后续释放能识别。
  pool_migration_reservations_granted_target = true;

  if (pending_pool_migration_reservation_ops.empty()) {
    // e.g. re-reserved after recovery, having already answered the source
    dout(10) << __func__ << " no pending reservation op, nothing to reply to" << dendl;
    return;
  }

  OpRequestRef& retry_op = pending_pool_migration_reservation_ops.front();
  const MOSDOp *m = static_cast<const MOSDOp*>(retry_op->get_req());
  hobject_t start_obj;
  for (const auto& osd_op : m->ops) {
    if (osd_op.op.op == CEPH_OSD_OP_PG_POOL_MIGRATION_RESERVE) {
      auto bp = osd_op.indata.cbegin();
      decode(start_obj, bp);
      break;
    }
  }
  pg_t source_pg = get_source_pg_from_hash(start_obj);
  // 在发出预约成功应答前先安排清理对应源 PG 的遗留对象。
  pool_migration_target_delete(source_pg, start_obj, handle);

  int result = 0;
  // 逐个回复共用本次预约的请求，随后清空等待列表。
  for (auto& op : pending_pool_migration_reservation_ops) {
    MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
    MOSDOpReply *reply = new MOSDOpReply(m, result, get_osdmap_epoch(),
                                       CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, false);
    reply->claim_op_out_data(m->ops);
    osd->send_message_osd_client(reply, m->get_connection());
  }
  pending_pool_migration_reservation_ops.clear();
}

// 目标暂停先撤销授权，再区分空间不足和取消两种回复。
void PrimaryLogPG::on_pool_migration_target_suspended(bool toofull)
{
  dout(20) << __func__ << " toofull=" << toofull << dendl;

  pool_migration_reservations_granted_target = false;

  if (!pending_pool_migration_reservation_ops.empty()) {
    int result = toofull ? -ENOSPC : -ECANCELED;
    for (auto& op : pending_pool_migration_reservation_ops) {
      MOSDOp *m = static_cast<MOSDOp*>(op->get_nonconst_req());
      MOSDOpReply *reply = new MOSDOpReply(m, result, get_osdmap_epoch(),
                                       CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, false);
      reply->claim_op_out_data(m->ops);
      osd->send_message_osd_client(reply, m->get_connection());
    }
    pending_pool_migration_reservation_ops.clear();
  }
}

// 源端按当前水位选取目标 PG，并发送携带容量估计的预约请求。
void PrimaryLogPG::pool_migration_request_target_reservation() {
  dout(20) << __func__ << dendl;

  if (!pool.info.is_migration_src()) {
    ceph_abort_msg("Target PGs should not be sending pool migration reservation requests!");
  }

  if (!pool_migration_target_pg.has_value()) {
    pool_migration_target_pg = get_target_pg_from_hash(pool_migration_watermark);
  }

  uint16_t total_target_pgs = count_remaining_target_pgs(pool_migration_watermark);
  if (total_target_pgs == 0) {
    dout(20) << __func__ << " no remaining target PGs, migration complete" << dendl;
    return;
  }
  int64_t num_objects = std::ceil(info.stats.stats.sum.num_objects / (double)total_target_pgs);
  int64_t num_bytes = std::ceil(info.stats.stats.sum.num_bytes / (double)total_target_pgs);
  epoch_t epoch = get_osdmap_epoch();

  object_locator_t target_oloc(*pool.info.migration_target, pool_migration_target_pg->ps());

  ObjectOperation op;
  op.pg_pool_migration_reserve(
    pool_migration_watermark,
    num_bytes,
    num_objects,
    epoch);

  C_PoolMigrationReservationCallback *fin = new C_PoolMigrationReservationCallback(
    this, get_last_peering_reset(), pool_migration_reservation_gen);
  SnapContext snapc;
  Objecter::Op *objecter_op = osd->objecter->prepare_mutate_op(
    object_t(fmt::format("pool_migration_reserve_{:x}", pool_migration_target_pg->ps())),
    target_oloc,
    op,
    snapc,
    ceph::real_clock::zero(),
    0,
    new C_OnFinisher(fin,
      osd->get_objecter_finisher(get_pg_shard())));
  ceph_tid_t tid;
  // 提交远端预约后保存编号以支持取消。
  osd->objecter->op_submit(objecter_op, &tid);
  fin->tid = tid;

  pool_migration_reservation_tid = tid;

  dout(20) << __func__ << " sending reservation request to pg " << pool_migration_target_pg
           << " watermark=" << pool_migration_watermark
           << " bytes=" << num_bytes
           << " objects=" << num_objects
           << " epoch=" << epoch
           << " tid=" << tid << dendl;
}

// 取消时先更新预约代次，让已经排队的回调失效。
void PrimaryLogPG::cancel_pool_migration_reservation_op()
{
  // Invalidate any outstanding reservation request so its async callback
  // and EBUSY retry timer cannot fire and clobber the tid of a subsequent
  // reservation.
  ++pool_migration_reservation_gen;
  if (pool_migration_reservation_tid != 0) {
    // 最大编号是特殊状态，只有实际发出的远程编号才交给取消接口。
    if (pool_migration_reservation_tid != std::numeric_limits<ceph_tid_t>::max()) {
      osd->objecter->op_cancel(pool_migration_reservation_tid, -ECANCELED);
    }
    pool_migration_reservation_tid = 0;
  }
}

// 结束当前目标的迁移前释放所占远端许可。
void PrimaryLogPG::pool_migration_release_target_reservation()
{
  // Cancel any in-flight (requested but not-yet-granted) target reservation.
  // This is to try to avoid stale callbacks firing when we think we've exited migration state.
  // Must run before the early return below.
  cancel_pool_migration_reservation_op();

  // 未持有许可或没有目标分片时无需发送释放请求。
  if (!pool_migration_reservations_granted_source || !pool_migration_target_pg.has_value()) {
    return;  // nothing granted to release
  }
  dout(20) << __func__ << " Sending release to target PG "
           << *pool_migration_target_pg << dendl;

  object_locator_t target_oloc(*pool.info.migration_target,
                                pool_migration_target_pg->ps());

  ObjectOperation op;
  op.pg_pool_migration_release();

  SnapContext snapc;
  osd->objecter->mutate(
    object_t(fmt::format("pool_migration_release_{:x}", pool_migration_target_pg->ps())),
    target_oloc,
    op,
    snapc,
    ceph::real_clock::zero(),
    0,
    nullptr);

  pool_migration_reservations_granted_source = false;
  pool_migration_target_pg.reset();
  queue_recovery();
}

// ===========================
// hit sets

// 当前命中集对象使用池配置的内部命名空间隔离用户对象。
hobject_t PrimaryLogPG::get_hit_set_current_object(utime_t stamp)
{
  ostringstream ss;
  ss << "hit_set_" << info.pgid.pgid << "_current_" << stamp;
  hobject_t hoid(sobject_t(ss.str(), CEPH_NOSNAP), "",
		 info.pgid.ps(), info.pgid.pool(),
		 cct->_conf->osd_hit_set_namespace);
  dout(20) << __func__ << " " << hoid << dendl;
  return hoid;
}

// 归档对象名由周期起止时间确定，查找时沿用创建时的时区规则。
hobject_t PrimaryLogPG::get_hit_set_archive_object(utime_t start,
						   utime_t end,
						   bool using_gmt)
{
  ostringstream ss;
  ss << "hit_set_" << info.pgid.pgid << "_archive_";
  if (using_gmt) {
    start.gmtime(ss, true /* legacy pre-octopus form */) << "_";
    end.gmtime(ss, true /* legacy pre-octopus form */);
  } else {
    start.localtime(ss, true /* legacy pre-octopus form */) << "_";
    end.localtime(ss, true /* legacy pre-octopus form */);
  }
  hobject_t hoid(sobject_t(ss.str(), CEPH_NOSNAP), "",
		 info.pgid.ps(), info.pgid.pool(),
		 cct->_conf->osd_hit_set_namespace);
  dout(20) << __func__ << " " << hoid << dendl;
  return hoid;
}

// 清除当前命中集及其周期起点。
void PrimaryLogPG::hit_set_clear()
{
  dout(20) << __func__ << dendl;
  hit_set.reset();
  hit_set_start_stamp = utime_t();
}

// 根据主分片角色和池配置决定建立或清理命中集。
void PrimaryLogPG::hit_set_setup()
{
  if (!is_active() ||
      !is_primary()) {
    hit_set_clear();
    return;
  }

  // 禁用命中集时由活动主分片同时清理已持久化的归档。
  if (is_active() && is_primary() &&
      (!pool.info.hit_set_count ||
       !pool.info.hit_set_period ||
       pool.info.hit_set_params.get_type() == HitSet::TYPE_NONE)) {
    hit_set_clear();

    // only primary is allowed to remove all the hit set objects
    hit_set_remove_all();
    return;
  }

  // FIXME: discard any previous data for now
  hit_set_create();

  // include any writes we know about from the pg log.  this doesn't
  // capture reads, but it is better than nothing!
  // 用可用日志补记近期修改，纯读无法由 PG 日志重建。
  hit_set_apply_log();
}

// 删除归档前先检查所有候选是否与恢复或清洗冲突。
void PrimaryLogPG::hit_set_remove_all()
{
  // If any archives are degraded we skip this
  for (auto p = info.hit_set.history.begin();
       p != info.hit_set.history.end();
       ++p) {
    hobject_t aoid = get_hit_set_archive_object(p->begin, p->end, p->using_gmt);

    // Once we hit a degraded object just skip
    if (is_degraded_or_backfilling_object(aoid))
      return;
    if (m_scrubber->write_blocked_by_scrub(aoid))
      return;
  }

  if (!info.hit_set.history.empty()) {
    auto p = info.hit_set.history.rbegin();
    ceph_assert(p != info.hit_set.history.rend());
    hobject_t oid = get_hit_set_archive_object(p->begin, p->end, p->using_gmt);
    ceph_assert(!is_degraded_or_backfilling_object(oid));
    ObjectContextRef obc = get_object_context(oid, false);
    ceph_assert(obc);

    OpContextUPtr ctx = simple_opc_create(obc);
    ctx->at_version = get_next_version();
    ctx->updated_hset_history = info.hit_set;
    utime_t now = ceph_clock_now();
    ctx->mtime = now;
    hit_set_trim(ctx, 0);
    // 归档实体和历史索引由同一内部写路径更新。
    simple_opc_submit(std::move(ctx));
  }

  recovery_state.update_hset(pg_hit_set_history_t());
  if (agent_state) {
    agent_state->discard_hit_sets();
  }
}

// 为新周期创建命中集，按历史规模调整布隆过滤器参数。
void PrimaryLogPG::hit_set_create()
{
  utime_t now = ceph_clock_now();
  // make a copy of the params to modify
  HitSet::Params params(pool.info.hit_set_params);

  dout(20) << __func__ << " " << params << dendl;
  if (pool.info.hit_set_params.get_type() == HitSet::TYPE_BLOOM) {
    BloomHitSet::Params *p =
      static_cast<BloomHitSet::Params*>(params.impl.get());

    // convert false positive rate so it holds up across the full period
    // 把误判预算分摊到保留的各期，避免使用零概率。
    p->set_fpp(p->get_fpp() / pool.info.hit_set_count);
    if (p->get_fpp() <= 0.0)
      p->set_fpp(.01);  // fpp cannot be zero!

    // if we don't have specified size, estimate target size based on the
    // previous bin!
    // 未固定容量时依据前一轮命中数量估算新集合大小。
    if (p->target_size == 0 && hit_set) {
      utime_t dur = now - hit_set_start_stamp;
      unsigned unique = hit_set->approx_unique_insert_count();
      dout(20) << __func__ << " previous set had approx " << unique
	       << " unique items over " << dur << " seconds" << dendl;
      p->target_size = (double)unique * (double)pool.info.hit_set_period
		     / (double)dur;
    }
    if (p->target_size <
	static_cast<uint64_t>(cct->_conf->osd_hit_set_min_size))
      p->target_size = cct->_conf->osd_hit_set_min_size;

    if (p->target_size
	> static_cast<uint64_t>(cct->_conf->osd_hit_set_max_size))
      p->target_size = cct->_conf->osd_hit_set_max_size;

    p->seed = now.sec();

    dout(10) << __func__ << " target_size " << p->target_size
	     << " fpp " << p->get_fpp() << dendl;
  }
  hit_set.reset(new HitSet(params));
  hit_set_start_stamp = now;
}

/**
 * apply log entries to set
 *
 * this would only happen after peering, to at least capture writes
 * during an interval that was potentially lost.
 */
// 把上一次记录位置之后至当前更新位置的对象加入本期命中集。
bool PrimaryLogPG::hit_set_apply_log()
{
  if (!hit_set)
    return false;

  eversion_t to = info.last_update;
  eversion_t from = info.hit_set.current_last_update;
  if (to <= from) {
    dout(20) << __func__ << " no update" << dendl;
    return false;
  }

  dout(20) << __func__ << " " << to << " .. " << info.last_update << dendl;
  list<pg_log_entry_t>::const_reverse_iterator p =
    recovery_state.get_pg_log().get_log().log.rbegin();
  // 从最新日志倒序扫描，跳过超过本轮上界的条目。
  while (p != recovery_state.get_pg_log().get_log().log.rend() && p->version > to)
    ++p;
  while (p != recovery_state.get_pg_log().get_log().log.rend() && p->version > from) {
    hit_set->insert(p->soid);
    ++p;
  }

  return true;
}

// 周期轮换先确认归档可写，再把旧集合和历史索引一起持久化。
void PrimaryLogPG::hit_set_persist()
{
  dout(10) << __func__  << dendl;
  bufferlist bl;
  unsigned max = pool.info.hit_set_count;

  utime_t now = ceph_clock_now();
  hobject_t oid;

  // If any archives are degraded we skip this persist request
  // account for the additional entry being added below
  // 即将清理的历史对象若处于退化或清洗范围就延后轮换。
  for (auto p = info.hit_set.history.begin();
       p != info.hit_set.history.end();
       ++p) {
    hobject_t aoid = get_hit_set_archive_object(p->begin, p->end, p->using_gmt);

    // Once we hit a degraded object just skip further trim
    if (is_degraded_or_backfilling_object(aoid))
      return;
    if (m_scrubber->write_blocked_by_scrub(aoid))
      return;
  }

  // If backfill is in progress and we could possibly overlap with the
  // hit_set_* objects, back off.  Since these all have
  // hobject_t::hash set to pgid.ps(), and those sort first, we can
  // look just at that.  This is necessary because our transactions
  // may include a modify of the new hit_set *and* a delete of the
  // old one, and this may span the backfill boundary.
  // 检查回填目标的进度，避免在尚未稳定的范围更新归档。
  for (set<pg_shard_t>::const_iterator p = get_backfill_targets().begin();
       p != get_backfill_targets().end();
       ++p) {
    const pg_info_t& pi = recovery_state.get_peer_info(*p);
    if (pi.last_backfill == hobject_t() ||
	pi.last_backfill.get_hash() == info.pgid.ps()) {
      dout(10) << __func__ << " backfill target osd." << *p
	       << " last_backfill has not progressed past pgid ps"
	       << dendl;
      return;
    }
  }


  pg_hit_set_info_t new_hset = pg_hit_set_info_t(pool.info.use_gmt_hitset);
  new_hset.begin = hit_set_start_stamp;
  new_hset.end = now;
  oid = get_hit_set_archive_object(
    new_hset.begin,
    new_hset.end,
    new_hset.using_gmt);

  // If the current object is degraded we skip this persist request
  if (m_scrubber->write_blocked_by_scrub(oid))
    return;

  // 封存当前周期后再交给缓存代理作为历史热度依据。
  hit_set->seal();
  encode(*hit_set, bl);
  dout(20) << __func__ << " archive " << oid << dendl;

  if (agent_state) {
    agent_state->add_hit_set(new_hset.begin, hit_set);
    uint32_t size = agent_state->hit_set_map.size();
    if (size >= pool.info.hit_set_count) {
      size = pool.info.hit_set_count > 0 ? pool.info.hit_set_count - 1: 0;
    }
    hit_set_in_memory_trim(size);
  }

  ObjectContextRef obc = get_object_context(oid, true);
  OpContextUPtr ctx = simple_opc_create(obc);

  // 给新归档分配内部版本，并在原历史副本上准备更新。
  ctx->at_version = get_next_version();
  ctx->updated_hset_history = info.hit_set;
  pg_hit_set_history_t &updated_hit_set_hist = *(ctx->updated_hset_history);

  // 记录本轮归档涵盖的最后日志位置，供下次重建时确定起点。
  updated_hit_set_hist.current_last_update = info.last_update;
  new_hset.version = ctx->at_version;

  updated_hit_set_hist.history.push_back(new_hset);
  // 切换到新的内存命中集，让后续访问进入下一周期。
  hit_set_create();

  // fabricate an object_info_t and SnapSet
  obc->obs.oi.version = ctx->at_version;
  obc->obs.oi.mtime = now;
  obc->obs.oi.size = bl.length();
  obc->obs.exists = true;
  obc->obs.oi.set_data_digest(bl.crc32c(-1));

  ctx->new_obs = obc->obs;

  ctx->new_snapset = obc->ssc->snapset;

  ctx->delta_stats.num_objects++;
  ctx->delta_stats.num_objects_hit_set_archive++;

  ctx->delta_stats.num_bytes += bl.length();
  ctx->delta_stats.num_bytes_hit_set_archive += bl.length();

  bufferlist bss;
  encode(ctx->new_snapset, bss);
  bufferlist boi(sizeof(ctx->new_obs.oi));
  encode(ctx->new_obs.oi, boi,
	   get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));

  // 归档对象的数据和属性在同一事务中生成。
  ctx->op_t->create(oid);
  if (bl.length()) {
    ctx->op_t->write(oid, 0, bl.length(), bl, 0);
    write_update_size_and_usage(ctx->delta_stats, obc->obs.oi, ctx->modified_ranges,
        0, bl.length());
    ctx->clean_regions.mark_data_region_dirty(0, bl.length());
  }
  map<string, bufferlist, std::less<>> attrs = {
    {OI_ATTR, std::move(boi)},
    {SS_ATTR, std::move(bss)}
  };
  setattrs_maybe_cache(ctx->obc, ctx->op_t.get(), attrs);
  ctx->log.push_back(
    pg_log_entry_t(
      pg_log_entry_t::MODIFY,
      oid,
      ctx->at_version,
      eversion_t(),
      0,
      osd_reqid_t(),
      ctx->mtime,
      0)
    );
  ctx->log.back().clean_regions = ctx->clean_regions;

  // 同一事务还要移除超过保留上限的旧周期。
  hit_set_trim(ctx, max);

  simple_opc_submit(std::move(ctx));
}

// 从最早的归档开始删除，直到历史条数符合上限。
void PrimaryLogPG::hit_set_trim(OpContextUPtr &ctx, unsigned max)
{
  ceph_assert(ctx->updated_hset_history);
  pg_hit_set_history_t &updated_hit_set_hist =
    *(ctx->updated_hset_history);
  for (unsigned num = updated_hit_set_hist.history.size(); num > max; --num) {
    list<pg_hit_set_info_t>::iterator p = updated_hit_set_hist.history.begin();
    ceph_assert(p != updated_hit_set_hist.history.end());
    hobject_t oid = get_hit_set_archive_object(p->begin, p->end, p->using_gmt);

    ceph_assert(!is_degraded_or_backfilling_object(oid));

    dout(20) << __func__ << " removing " << oid << dendl;
    // 同一批中每个删除日志都需要独立递增的内部版本。
    ++ctx->at_version.version;
    ctx->log.push_back(
        pg_log_entry_t(pg_log_entry_t::DELETE,
		       oid,
		       ctx->at_version,
		       p->version,
		       0,
		       osd_reqid_t(),
		       ctx->mtime,
		       0));

    // 删除实体时同步移除待提交历史中的对应记录。
    ctx->op_t->remove(oid);
    updated_hit_set_hist.history.pop_front();

    ObjectContextRef obc = get_object_context(oid, false);
    ceph_assert(obc);
    --ctx->delta_stats.num_objects;
    --ctx->delta_stats.num_objects_hit_set_archive;
    ctx->delta_stats.num_bytes -= obc->obs.oi.size;
    ctx->delta_stats.num_bytes_hit_set_archive -= obc->obs.oi.size;
  }
}

// 限制缓存代理常驻内存的历史周期数，优先淘汰最早一期。
void PrimaryLogPG::hit_set_in_memory_trim(uint32_t max_in_memory)
{
  while (agent_state->hit_set_map.size() > max_in_memory) {
    agent_state->remove_oldest_hit_set();
  }
}


// =======================================
// cache agent

// 仅在当前角色和池配置允许时建立缓存代理。
void PrimaryLogPG::agent_setup()
{
  ceph_assert(is_locked());
  if (!is_active() ||
      !is_primary() ||
      state_test(PG_STATE_PREMERGE) ||
      pool.info.cache_mode == pg_pool_t::CACHEMODE_NONE ||
      pool.info.tier_of < 0 ||
      !get_osdmap()->have_pg_pool(pool.info.tier_of)) {
    agent_clear();
    return;
  }
  if (!agent_state) {
    agent_state.reset(new TierAgentState);

    // choose random starting position
    agent_state->position = hobject_t();
    agent_state->position.pool = info.pgid.pool();
    agent_state->position.set_hash(pool.info.get_random_pg_position(
      info.pgid.pgid,
      rand()));
    agent_state->start = agent_state->position;

    dout(10) << __func__ << " allocated new state, position "
	     << agent_state->position << dendl;
  } else {
    dout(10) << __func__ << " keeping existing state" << dendl;
  }

  if (info.stats.stats_invalid) {
    osd->clog->warn() << "pg " << info.pgid << " has invalid (post-split) stats; must scrub before tier agent can activate";
  }

  agent_choose_mode();
}

// 撤销缓存代理及其保存的扫描状态。
void PrimaryLogPG::agent_clear()
{
  agent_stop();
  agent_state.reset(NULL);
}

// Return false if no objects operated on since start of object hash space
// 按本轮启动总数和刷回配额扫描可驱逐或刷回的缓存对象。
bool PrimaryLogPG::agent_work(int start_max, int agent_flush_quota)
{
  std::scoped_lock locker{*this};
  if (!agent_state) {
    dout(10) << __func__ << " no agent state, stopping" << dendl;
    return true;
  }

  ceph_assert(!recovery_state.is_deleting());

  if (agent_state->is_idle()) {
    dout(10) << __func__ << " idle, stopping" << dendl;
    return true;
  }

  osd->logger->inc(l_osd_agent_wake);

  dout(10) << __func__
	   << " max " << start_max
	   << ", flush " << agent_state->get_flush_mode_name()
	   << ", evict " << agent_state->get_evict_mode_name()
	   << ", pos " << agent_state->position
	   << dendl;
  ceph_assert(is_primary());
  ceph_assert(is_active());

  agent_load_hit_sets();

  const pg_pool_t *base_pool = get_osdmap()->get_pg_pool(pool.info.tier_of);
  ceph_assert(base_pool);

  int ls_min = 1;
  int ls_max = cct->_conf->osd_pool_default_cache_max_evict_check_size;

  // list some objects.  this conveniently lists clones (oldest to
  // newest) before heads... the same order we want to flush in.
  //
  // NOTE: do not flush the Sequencer.  we will assume that the
  // listing we get back is imprecise.
  vector<hobject_t> ls;
  hobject_t next;
  // 记录下一段起点，使后续调度能够继续扫描。
  int r = pgbackend->objects_list_partial(agent_state->position, ls_min, ls_max,
					  &ls, &next);
  ceph_assert(r >= 0);
  dout(20) << __func__ << " got " << ls.size() << " objects" << dendl;
  int started = 0;
  for (vector<hobject_t>::iterator p = ls.begin();
       p != ls.end();
       ++p) {
    // 排除内部归档、退化对象及缺失头对象所关联的克隆。
    if (p->nspace == cct->_conf->osd_hit_set_namespace) {
      dout(20) << __func__ << " skip (hit set) " << *p << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    if (is_degraded_or_backfilling_object(*p)) {
      dout(20) << __func__ << " skip (degraded) " << *p << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    if (is_missing_object(p->get_head())) {
      dout(20) << __func__ << " skip (missing head) " << *p << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    ObjectContextRef obc = get_object_context(*p, false, NULL);
    if (!obc) {
      // we didn't flush; we may miss something here.
      dout(20) << __func__ << " skip (no obc) " << *p << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    if (!obc->obs.exists) {
      dout(20) << __func__ << " skip (dne) " << obc->obs.oi.soid << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    // 清洗覆盖、对象阻塞或客户端正在等待时跳过后台维护。
    if (m_scrubber->range_intersects_scrub(obc->obs.oi.soid,
			       obc->obs.oi.soid.get_head())) {
      dout(20) << __func__ << " skip (scrubbing) " << obc->obs.oi << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    if (obc->is_blocked()) {
      dout(20) << __func__ << " skip (blocked) " << obc->obs.oi << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }
    if (obc->is_request_pending()) {
      dout(20) << __func__ << " skip (request pending) " << obc->obs.oi << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }

    // be careful flushing omap to an EC pool.
    // 底层不支持映射时避免把映射对象选为可刷回候选。
    if (!base_pool->supports_omap() &&
	obc->obs.oi.is_omap()) {
      dout(20) << __func__ << " skip (omap to EC) " << obc->obs.oi << dendl;
      osd->logger->inc(l_osd_agent_skip);
      continue;
    }

    // 优先尝试驱逐，未驱逐且仍有刷回配额才启动刷回。
    if (agent_state->evict_mode != TierAgentState::EVICT_MODE_IDLE &&
	agent_maybe_evict(obc, false))
      ++started;
    else if (agent_state->flush_mode != TierAgentState::FLUSH_MODE_IDLE &&
             agent_flush_quota > 0 && agent_maybe_flush(obc)) {
      ++started;
      --agent_flush_quota;
    }
    // 达到本轮上限时保存首个未遍历对象，避免下轮漏扫。
    if (started >= start_max) {
      // If finishing early, set "next" to the next object
      if (++p != ls.end())
	next = *p;
      break;
    }
  }

  if (++agent_state->hist_age > cct->_conf->osd_agent_hist_halflife) {
    dout(20) << __func__ << " resetting atime and temp histograms" << dendl;
    agent_state->hist_age = 0;
    agent_state->temp_hist.decay();
  }

  // Total objects operated on so far
  int total_started = agent_state->started + started;
  bool need_delay = false;

  dout(20) << __func__ << " start pos " << agent_state->position
    << " next start pos " << next
    << " started " << total_started << dendl;

  // See if we've made a full pass over the object hash space
  // This might check at most ls_max objects a second time to notice that
  // we've checked every objects at least once.
  // 扫过完整一轮仍没能启动操作时考虑延后调度。
  if (agent_state->position < agent_state->start &&
      next >= agent_state->start) {
    dout(20) << __func__ << " wrap around " << agent_state->start << dendl;
    if (total_started == 0)
      need_delay = true;
    else
      total_started = 0;
    agent_state->start = next;
  }
  agent_state->started = total_started;

  // See if we are starting from beginning
  if (next.is_max())
    agent_state->position = hobject_t();
  else
    agent_state->position = next;

  // Discard old in memory HitSets
  hit_set_in_memory_trim(pool.info.hit_set_count);

  if (need_delay) {
    ceph_assert(agent_state->delaying == false);
    agent_delay();
    return false;
  }
  agent_choose_mode();
  return true;
}

// 仅在驱逐需要估算热度时补载本地尚未缓存的命中集。
void PrimaryLogPG::agent_load_hit_sets()
{
  if (agent_state->evict_mode == TierAgentState::EVICT_MODE_IDLE) {
    return;
  }

  if (agent_state->hit_set_map.size() < info.hit_set.history.size()) {
    dout(10) << __func__ << dendl;
    for (auto p = info.hit_set.history.begin();
	 p != info.hit_set.history.end(); ++p) {
      if (agent_state->hit_set_map.count(p->begin.sec()) == 0) {
	dout(10) << __func__ << " loading " << p->begin << "-"
		 << p->end << dendl;
	if (!pool.info.is_replicated()) {
	  // FIXME: EC not supported here yet
	  derr << __func__ << " on non-replicated pool" << dendl;
	  break;
	}

	hobject_t oid = get_hit_set_archive_object(p->begin, p->end, p->using_gmt);
	// 归档暂不可读时不使用不完整数据估算热度。
	if (is_unreadable_object(oid)) {
	  dout(10) << __func__ << " unreadable " << oid << ", waiting" << dendl;
	  break;
	}

	ObjectContextRef obc = get_object_context(oid, false);
	if (!obc) {
	  derr << __func__ << ": could not load hitset " << oid << dendl;
	  break;
	}

	bufferlist bl;
	{
	  int r = osd->store->read(ch, ghobject_t(oid), 0, 0, bl);
	  ceph_assert(r >= 0);
	}
	HitSetRef hs(new HitSet);
	bufferlist::const_iterator pbl = bl.begin();
	decode(*hs, pbl);
	agent_state->add_hit_set(p->begin.sec(), hs);
      }
    }
  }
}

// 为符合条件的脏对象启动不阻塞前台访问的后台刷回。
bool PrimaryLogPG::agent_maybe_flush(ObjectContextRef& obc)
{
  if (!obc->obs.oi.is_dirty()) {
    dout(20) << __func__ << " skip (clean) " << obc->obs.oi << dendl;
    osd->logger->inc(l_osd_agent_skip);
    return false;
  }
  // 固定对象不能由代理自行刷回。
  if (obc->obs.oi.is_cache_pinned()) {
    dout(20) << __func__ << " skip (cache_pinned) " << obc->obs.oi << dendl;
    osd->logger->inc(l_osd_agent_skip);
    return false;
  }

  utime_t now = ceph_clock_now();
  utime_t ob_local_mtime;
  // 优先用本地修改时间判断驻留时长，缺失时退回对象修改时间。
  if (obc->obs.oi.local_mtime != utime_t()) {
    ob_local_mtime = obc->obs.oi.local_mtime;
  } else {
    ob_local_mtime = obc->obs.oi.mtime;
  }
  bool evict_mode_full =
    (agent_state->evict_mode == TierAgentState::EVICT_MODE_FULL);
  if (!evict_mode_full &&
      obc->obs.oi.soid.snap == CEPH_NOSNAP &&  // snaps immutable; don't delay
      (ob_local_mtime + utime_t(pool.info.cache_min_flush_age, 0) > now)) {
    dout(20) << __func__ << " skip (too young) " << obc->obs.oi << dendl;
    osd->logger->inc(l_osd_agent_skip);
    return false;
  }

  // 同一对象已有代理工作在途时避免重复发起。
  if (osd->agent_is_active_oid(obc->obs.oi.soid)) {
    dout(20) << __func__ << " skip (flushing) " << obc->obs.oi << dendl;
    osd->logger->inc(l_osd_agent_skip);
    return false;
  }

  dout(10) << __func__ << " flushing " << obc->obs.oi << dendl;

  // FIXME: flush anything dirty, regardless of what distribution of
  // ages we expect.

  hobject_t oid = obc->obs.oi.soid;
  // 在异步派发前占用代理名额，并准备对称释放动作。
  osd->agent_start_op(oid);
  // no need to capture a pg ref, can't outlive fop or ctx
  std::function<void()> on_flush = [this, oid]() {
    osd->agent_finish_op(oid);
  };

  // 传入空客户端请求表示后台刷回，完成动作负责释放名额。
  int result = start_flush(
    OpRequestRef(), obc, false, NULL,
    on_flush);
  // 没有成功移交给异步路径时立即执行收尾。
  if (result != -EINPROGRESS) {
    on_flush();
    dout(10) << __func__ << " start_flush() failed " << obc->obs.oi
      << " with " << result << dendl;
    osd->logger->inc(l_osd_agent_skip);
    return false;
  }

  osd->logger->inc(l_osd_agent_flush);
  return true;
}

// 对满足安全条件和热度策略的对象构造内部驱逐事务。
bool PrimaryLogPG::agent_maybe_evict(ObjectContextRef& obc, bool after_flush)
{
  const hobject_t& soid = obc->obs.oi.soid;
  // 普通驱逐不能丢弃脏数据，刚完成刷回的路径另行检查清洗冲突。
  if (!after_flush && obc->obs.oi.is_dirty()) {
    dout(20) << __func__ << " skip (dirty) " << obc->obs.oi << dendl;
    return false;
  }
  // This is already checked by agent_work() which passes after_flush = false
  if (after_flush && m_scrubber->range_intersects_scrub(soid, soid.get_head())) {
      dout(20) << __func__ << " skip (scrubbing) " << obc->obs.oi << dendl;
      return false;
  }
  // 活动监听、独占阻塞和固定标记都会阻止驱逐。
  if (!obc->obs.oi.watchers.empty()) {
    dout(20) << __func__ << " skip (watchers) " << obc->obs.oi << dendl;
    return false;
  }
  if (obc->is_blocked()) {
    dout(20) << __func__ << " skip (blocked) " << obc->obs.oi << dendl;
    return false;
  }
  if (obc->obs.oi.is_cache_pinned()) {
    dout(20) << __func__ << " skip (cache_pinned) " << obc->obs.oi << dendl;
    return false;
  }

  if (soid.snap == CEPH_NOSNAP) {
    // 头对象还有本地克隆依赖时必须保留快照集。
    int result = _verify_no_head_clones(soid, obc->ssc->snapset);
    if (result < 0) {
      dout(20) << __func__ << " skip (clones) " << obc->obs.oi << dendl;
      return false;
    }
  }

  // 非满缓存模式还要检查最短驻留时间和热度分位。
  if (agent_state->evict_mode != TierAgentState::EVICT_MODE_FULL) {
    // is this object old than cache_min_evict_age?
    utime_t now = ceph_clock_now();
    utime_t ob_local_mtime;
    if (obc->obs.oi.local_mtime != utime_t()) {
      ob_local_mtime = obc->obs.oi.local_mtime;
    } else {
      ob_local_mtime = obc->obs.oi.mtime;
    }
    if (ob_local_mtime + utime_t(pool.info.cache_min_evict_age, 0) > now) {
      dout(20) << __func__ << " skip (too young) " << obc->obs.oi << dendl;
      osd->logger->inc(l_osd_agent_skip);
      return false;
    }
    // is this object old and/or cold enough?
    int temp = 0;
    uint64_t temp_upper = 0, temp_lower = 0;
    if (hit_set)
      agent_estimate_temp(soid, &temp);
    agent_state->temp_hist.add(temp);
    agent_state->temp_hist.get_position_micro(temp, &temp_lower, &temp_upper);

    dout(20) << __func__
	     << " temp " << temp
	     << " pos " << temp_lower << "-" << temp_upper
	     << ", evict_effort " << agent_state->evict_effort
	     << dendl;
    dout(30) << "agent_state:\n";
    auto f = Formatter::create_unique("");
    f->open_object_section("agent_state");
    agent_state->dump(f.get());
    f->close_section();
    f->flush(*_dout);
    *_dout << dendl;

    if (1000000 - temp_upper >= agent_state->evict_effort)
      return false;
  }

  dout(10) << __func__ << " evicting " << obc->obs.oi << dendl;
  OpContextUPtr ctx = simple_opc_create(obc);

  auto null_op_req = OpRequestRef();
  // 后台驱逐无客户端请求可等待，取不到写锁即关闭上下文。
  if (!ctx->lock_manager.get_lock_type(
	RWState::RWWRITE,
	obc->obs.oi.soid,
	obc,
	null_op_req)) {
    close_op_ctx(ctx.release());
    dout(20) << __func__ << " skip (cannot get lock) " << obc->obs.oi << dendl;
    return false;
  }

  osd->agent_start_evict_op();
  // 正常完成与取消都应释放后台驱逐名额。
  ctx->register_on_finish(
    [this]() {
      osd->agent_finish_evict_op();
    });

  ctx->at_version = get_next_version();
  ceph_assert(ctx->new_obs.exists);
  // 强制实际删除缓存实体，不生成白化占位。
  int r = _delete_oid(ctx.get(), true, false);
  if (obc->obs.oi.is_omap())
    ctx->delta_stats.num_objects_omap--;
  ctx->delta_stats.num_evict++;
  ctx->delta_stats.num_evict_kb += shift_round_up(obc->obs.oi.size, 10);
  if (obc->obs.oi.is_dirty())
    --ctx->delta_stats.num_objects_dirty;
  ceph_assert(r == 0);
  // 驱逐也用有版本的删除日志参与复制排序。
  finish_ctx(ctx.get(), pg_log_entry_t::DELETE);
  simple_opc_submit(std::move(ctx));
  osd->logger->inc(l_osd_tier_evict);
  osd->logger->inc(l_osd_agent_evict);
  return true;
}

// 停止活动代理并从 OSD 调度队列撤下该 PG。
void PrimaryLogPG::agent_stop()
{
  dout(20) << __func__ << dendl;
  if (agent_state && !agent_state->is_idle()) {
    agent_state->evict_mode = TierAgentState::EVICT_MODE_IDLE;
    agent_state->flush_mode = TierAgentState::FLUSH_MODE_IDLE;
    osd->agent_disable_pg(this, agent_state->evict_effort);
  }
}

// 暂时撤销调度，记录代理正在延迟以便后续重新启动。
void PrimaryLogPG::agent_delay()
{
  dout(20) << __func__ << dendl;
  if (agent_state && !agent_state->is_idle()) {
    ceph_assert(agent_state->delaying == false);
    agent_state->delaying = true;
    osd->agent_disable_pg(this, agent_state->evict_effort);
  }
}

// 延迟结束时按当前池状态重新选择代理模式。
void PrimaryLogPG::agent_choose_mode_restart()
{
  dout(20) << __func__ << dendl;
  std::scoped_lock locker{*this};
  if (agent_state && agent_state->delaying) {
    agent_state->delaying = false;
    agent_choose_mode(true);
  }
}

// 根据脏数据和总体占用比例选择刷回、驱逐及调度力度。
bool PrimaryLogPG::agent_choose_mode(bool restart, OpRequestRef op)
{
  bool requeued = false;
  // Let delay play out
  if (agent_state->delaying) {
    dout(20) << __func__ << " " << this << " delaying, ignored" << dendl;
    return requeued;
  }

  TierAgentState::flush_mode_t flush_mode = TierAgentState::FLUSH_MODE_IDLE;
  TierAgentState::evict_mode_t evict_mode = TierAgentState::EVICT_MODE_IDLE;
  unsigned evict_effort = 0;

  if (info.stats.stats_invalid) {
    // idle; stats can't be trusted until we scrub.
    dout(20) << __func__ << " stats invalid (post-split), idle" << dendl;
    goto skip_calc;
  }

  {
  uint64_t divisor = pool.info.get_pg_num_divisor(info.pgid.pgid);
  ceph_assert(divisor > 0);

  // adjust (effective) user objects down based on the number
  // of HitSet objects, which should not count toward our total since
  // they cannot be flushed.
  uint64_t unflushable = info.stats.stats.sum.num_objects_hit_set_archive;

  // also exclude omap objects if ec backing pool
  const pg_pool_t *base_pool = get_osdmap()->get_pg_pool(pool.info.tier_of);
  ceph_assert(base_pool);
  // 底层无法刷回的映射对象要从相应估算中扣除。
  if (!base_pool->supports_omap())
    unflushable += info.stats.stats.sum.num_objects_omap;

  uint64_t num_user_objects = info.stats.stats.sum.num_objects;
  if (num_user_objects > unflushable)
    num_user_objects -= unflushable;
  else
    num_user_objects = 0;

  uint64_t num_user_bytes = info.stats.stats.sum.num_bytes;
  uint64_t unflushable_bytes = info.stats.stats.sum.num_bytes_hit_set_archive;
  num_user_bytes -= unflushable_bytes;
  uint64_t num_overhead_bytes = osd->store->estimate_objects_overhead(num_user_objects);
  num_user_bytes += num_overhead_bytes;

  // also reduce the num_dirty by num_objects_omap
  int64_t num_dirty = info.stats.stats.sum.num_objects_dirty;
  if (!base_pool->supports_omap()) {
    if (num_dirty > info.stats.stats.sum.num_objects_omap)
      num_dirty -= info.stats.stats.sum.num_objects_omap;
    else
      num_dirty = 0;
  }

  dout(10) << __func__
	   << " flush_mode: "
	   << TierAgentState::get_flush_mode_name(agent_state->flush_mode)
	   << " evict_mode: "
	   << TierAgentState::get_evict_mode_name(agent_state->evict_mode)
	   << " num_objects: " << info.stats.stats.sum.num_objects
	   << " num_bytes: " << info.stats.stats.sum.num_bytes
	   << " num_objects_dirty: " << info.stats.stats.sum.num_objects_dirty
	   << " num_objects_omap: " << info.stats.stats.sum.num_objects_omap
	   << " num_dirty: " << num_dirty
	   << " num_user_objects: " << num_user_objects
	   << " num_user_bytes: " << num_user_bytes
	   << " num_overhead_bytes: " << num_overhead_bytes
	   << " pool.info.target_max_bytes: " << pool.info.target_max_bytes
	   << " pool.info.target_max_objects: " << pool.info.target_max_objects
	   << dendl;

  // get dirty, full ratios
  uint64_t dirty_micro = 0;
  uint64_t full_micro = 0;
  // 分别按字节容量和对象数估算压力，比例使用百万分数。
  if (pool.info.target_max_bytes && num_user_objects > 0) {
    uint64_t avg_size = num_user_bytes / num_user_objects;
    dirty_micro =
      num_dirty * avg_size * 1000000 /
      std::max<uint64_t>(pool.info.target_max_bytes / divisor, 1);
    full_micro =
      num_user_objects * avg_size * 1000000 /
      std::max<uint64_t>(pool.info.target_max_bytes / divisor, 1);
  }
  if (pool.info.target_max_objects > 0) {
    uint64_t dirty_objects_micro =
      num_dirty * 1000000 /
      std::max<uint64_t>(pool.info.target_max_objects / divisor, 1);
    // 同时设置两种限制时取压力较高的一项。
    if (dirty_objects_micro > dirty_micro)
      dirty_micro = dirty_objects_micro;
    uint64_t full_objects_micro =
      num_user_objects * 1000000 /
      std::max<uint64_t>(pool.info.target_max_objects / divisor, 1);
    if (full_objects_micro > full_micro)
      full_micro = full_objects_micro;
  }
  dout(20) << __func__ << " dirty " << ((float)dirty_micro / 1000000.0)
	   << " full " << ((float)full_micro / 1000000.0)
	   << dendl;

  // flush mode
  uint64_t flush_target = pool.info.cache_target_dirty_ratio_micro;
  uint64_t flush_high_target = pool.info.cache_target_dirty_high_ratio_micro;
  uint64_t flush_slop = (float)flush_target * cct->_conf->osd_agent_slop;
  // 依据是否从空闲启动调整阈值，减少临界值附近反复切换。
  if (restart || agent_state->flush_mode == TierAgentState::FLUSH_MODE_IDLE) {
    flush_target += flush_slop;
    flush_high_target += flush_slop;
  } else {
    flush_target -= std::min(flush_target, flush_slop);
    flush_high_target -= std::min(flush_high_target, flush_slop);
  }

  // 脏数据比例越过高水位时进入高优先级刷回。
  if (dirty_micro > flush_high_target) {
    flush_mode = TierAgentState::FLUSH_MODE_HIGH;
  } else if (dirty_micro > flush_target || (!flush_target && num_dirty > 0)) {
    flush_mode = TierAgentState::FLUSH_MODE_LOW;
  }

  // evict mode
  uint64_t evict_target = pool.info.cache_target_full_ratio_micro;
  uint64_t evict_slop = (float)evict_target * cct->_conf->osd_agent_slop;
  if (restart || agent_state->evict_mode == TierAgentState::EVICT_MODE_IDLE)
    evict_target += evict_slop;
  else
    evict_target -= std::min(evict_target, evict_slop);

  // 使用量超过目标容量时进入满缓存模式。
  if (full_micro > 1000000) {
    // evict anything clean
    evict_mode = TierAgentState::EVICT_MODE_FULL;
    evict_effort = 1000000;
  } else if (full_micro > evict_target) {
    // set effort in [0..1] range based on where we are between
    evict_mode = TierAgentState::EVICT_MODE_SOME;
    uint64_t over = full_micro - evict_target;
    uint64_t span  = 1000000 - evict_target;
    // 将超出驱逐阈值的比例换算为调度力度并应用下限。
    evict_effort = std::max(over * 1000000 / span,
			    uint64_t(1000000.0 *
				     cct->_conf->osd_agent_min_evict_effort));

    // quantize effort to avoid too much reordering in the agent_queue.
    uint64_t inc = cct->_conf->osd_agent_quantize_effort * 1000000;
    ceph_assert(inc > 0);
    uint64_t was = evict_effort;
    evict_effort -= evict_effort % inc;
    if (evict_effort < inc)
      evict_effort = inc;
    ceph_assert(evict_effort >= inc && evict_effort <= 1000000);
    dout(30) << __func__ << " evict_effort " << was << " quantized by " << inc << " to " << evict_effort << dendl;
  }
  }

  skip_calc:
  bool old_idle = agent_state->is_idle();
  if (flush_mode != agent_state->flush_mode) {
    dout(5) << __func__ << " flush_mode "
	    << TierAgentState::get_flush_mode_name(agent_state->flush_mode)
	    << " -> "
	    << TierAgentState::get_flush_mode_name(flush_mode)
	    << dendl;
    recovery_state.update_stats(
      [=, this](auto &history, auto &stats) {
	if (flush_mode == TierAgentState::FLUSH_MODE_HIGH) {
	  osd->agent_inc_high_count();
	  stats.stats.sum.num_flush_mode_high = 1;
	} else if (flush_mode == TierAgentState::FLUSH_MODE_LOW) {
	  stats.stats.sum.num_flush_mode_low = 1;
	}
	if (agent_state->flush_mode == TierAgentState::FLUSH_MODE_HIGH) {
	  osd->agent_dec_high_count();
	  stats.stats.sum.num_flush_mode_high = 0;
	} else if (agent_state->flush_mode == TierAgentState::FLUSH_MODE_LOW) {
	  stats.stats.sum.num_flush_mode_low = 0;
	}
	return false;
      });
    agent_state->flush_mode = flush_mode;
  }
  if (evict_mode != agent_state->evict_mode) {
    dout(5) << __func__ << " evict_mode "
	    << TierAgentState::get_evict_mode_name(agent_state->evict_mode)
	    << " -> "
	    << TierAgentState::get_evict_mode_name(evict_mode)
	    << dendl;
    // 离开满缓存状态时让受阻请求重新检查容量。
    if (agent_state->evict_mode == TierAgentState::EVICT_MODE_FULL &&
	is_active()) {
      // 当前请求也会被重新投递，返回值提醒上层不要继续执行。
      if (op) {
        requeue_op(op, OpWaitingList::IN_PROGRESS);
      }
      requeue_ops(waiting_for_flush, OpWaitingList::FLUSH);
      requeue_ops(waiting_for_active, OpWaitingList::ACTIVE);
      requeue_ops(waiting_for_readable, OpWaitingList::READABLE);
      requeue_ops(waiting_for_scrub, OpWaitingList::SCRUB);
      requeue_ops(waiting_for_cache_not_full, OpWaitingList::CACHE_NOT_FULL);
      objects_blocked_on_cache_full.clear();
      requeued = true;
    }
    recovery_state.update_stats(
      [=, this](auto &history, auto &stats) {
	if (evict_mode == TierAgentState::EVICT_MODE_SOME) {
	  stats.stats.sum.num_evict_mode_some = 1;
	} else if (evict_mode == TierAgentState::EVICT_MODE_FULL) {
	  stats.stats.sum.num_evict_mode_full = 1;
	}
	if (agent_state->evict_mode == TierAgentState::EVICT_MODE_SOME) {
	  stats.stats.sum.num_evict_mode_some = 0;
	} else if (agent_state->evict_mode == TierAgentState::EVICT_MODE_FULL) {
	  stats.stats.sum.num_evict_mode_full = 0;
	}
	return false;
      });
    agent_state->evict_mode = evict_mode;
  }
  uint64_t old_effort = agent_state->evict_effort;
  if (evict_effort != agent_state->evict_effort) {
    dout(5) << __func__ << " evict_effort "
	    << ((float)agent_state->evict_effort / 1000000.0)
	    << " -> "
	    << ((float)evict_effort / 1000000.0)
	    << dendl;
    agent_state->evict_effort = evict_effort;
  }

  // NOTE: we are using evict_effort as a proxy for *all* agent effort
  // (including flush).  This is probably fine (they should be
  // correlated) but it is not precisely correct.
  // 按新旧空闲状态和力度变化决定撤销、启用或调整调度。
  if (agent_state->is_idle()) {
    if (!restart && !old_idle) {
      osd->agent_disable_pg(this, old_effort);
    }
  } else {
    if (restart || old_idle) {
      osd->agent_enable_pg(this, agent_state->evict_effort);
    } else if (old_effort != agent_state->evict_effort) {
      osd->agent_adjust_pg(this, old_effort, agent_state->evict_effort);
    }
  }
  return requeued;
}

// 以当前命中和历史各期权重估计对象热度。
void PrimaryLogPG::agent_estimate_temp(const hobject_t& oid, int *temp)
{
  ceph_assert(hit_set);
  ceph_assert(temp);
  *temp = 0;
  if (hit_set->contains(oid))
    *temp = 1000000;
  unsigned i = 0;
  int last_n = pool.info.hit_set_search_last_n;
  for (map<time_t,HitSetRef>::reverse_iterator p =
       agent_state->hit_set_map.rbegin(); last_n > 0 &&
       p != agent_state->hit_set_map.rend(); ++p, ++i) {
    // 只有实际命中的历史周期才消耗命中次数预算。
    if (p->second->contains(oid)) {
      *temp += pool.info.get_grade(i);
      --last_n;
    }
  }
}

// Dup op detection

// 判断能否重放指定版本的结果，检查范围含该版本之前的在途写。
bool PrimaryLogPG::already_complete(eversion_t v)
{
  dout(20) << __func__ << ": " << v << dendl;
  for (xlist<RepGather*>::iterator i = repop_queue.begin();
       !i.end();
       ++i) {
    dout(20) << __func__ << ": " << **i << dendl;
    // skip copy from temp object ops
    // 无日志版本的内部记录不参与按版本判断。
    if ((*i)->v == eversion_t()) {
      dout(20) << __func__ << ": " << **i
	       << " version is empty" << dendl;
      continue;
    }
    // 队列按版本推进，遇到更高版本即可停止检查。
    if ((*i)->v > v) {
      dout(20) << __func__ << ": " << **i
	       << " (*i)->v past v" << dendl;
      break;
    }
    // 命中日志却仍有较早写未提交时也必须等待。
    if (!(*i)->all_committed) {
      dout(20) << __func__ << ": " << **i
	       << " not committed, returning false"
	       << dendl;
      return false;
    }
  }
  dout(20) << __func__ << ": returning true" << dendl;
  // 原记录已出队也能通过检查，无需在复制队列里再次找到版本 v。
  return true;
}


// ==========================================================================================
// SCRUB

// 只将仍处于清洗阶段的副本结果交给清洗器。
void PrimaryLogPG::do_replica_scrub_map(OpRequestRef op)
{
  dout(15) << __func__ << " is scrub active? " << is_scrub_active() << dendl;
  op->mark_started();

  if (!is_scrub_active()) {
    dout(10) << __func__ << " scrub isn't active" << dendl;
    return;
  }
  m_scrubber->map_from_replica(op);
}

// 清洗区间内存在阻塞对象时登记解除阻塞后的重试。
bool PrimaryLogPG::_range_available_for_scrub(const hobject_t& begin,
					      const hobject_t& end)
{
  pair<hobject_t, ObjectContextRef> next;
  next.second = object_contexts.lookup(begin);
  next.first = begin;
  bool more = true;
  // 从包含起点到不含终点逐个查看缓存中的对象上下文。
  while (more && next.first < end) {
    if (next.second && next.second->is_blocked()) {
      next.second->requeue_scrub_on_unblock = true;
      dout(10) << __func__ << ": scrub delayed, "
	       << next.first << " is blocked"
	       << dendl;
      return false;
    }
    more = object_contexts.get_next(next.first, &next);
  }
  return true;
}


// 同步读出现介质错误时按分片角色选择客户端重试或本地修复。
int PrimaryLogPG::rep_repair_primary_object(const hobject_t& soid, OpContext *ctx)
{
  OpRequestRef op = ctx->op;

  // 副本及纠删码路径直接回重试，外层只负责关闭本轮上下文。
  if (!is_primary() || pool.info.is_erasure()) {
    // Must be a balanced/localized read that has failed on a replica, or
    // an EC direct read. Neither can run recovery, so the request needs to be
    // failed with EAGAIN to the client which will then retry the
    // request to the primary
    dout(10) << __func__ << " not primary or EC direct, failing op with EAGAIN" << dendl;
    osd->reply_op_error(op, -EAGAIN);
    return -EAGAIN;
  }

  dout(10) << __func__ << " " << soid
	   << " peers osd.{" << get_acting_recovery_backfill() << "}" << dendl;

  // 复制池主分片尚未干净时先等已有恢复结束。
  if (!is_clean()) {
    block_for_clean(soid, op);
    return -EAGAIN;
  }

  ceph_assert(!recovery_state.get_pg_log().get_missing().is_missing(soid));
  auto& oi = ctx->new_obs.oi;
  eversion_t v = oi.version;

  // 以当前内部版本登记主分片错误，即使暂时无可用副本也保留请求。
  if (primary_error(soid, v)) {
    dout(0) << __func__ << " No other replicas available for " << soid << dendl;
    // XXX: If we knew that there is no down osd which could include this
    // object, it would be nice if we could return EIO here.
    // If a "never fail" flag was available, that could be used
    // for rbd to NOT return EIO until object marked lost.

    // Drop through to save this op in case an osd comes up with the object.
  }

  // Restart the op after object becomes readable again
  // 将原请求挂在不可读对象名下，恢复以后重新执行。
  waiting_for_unreadable_object[soid].push_back(op);
  op->mark_delayed("waiting for missing object");

  ceph_assert(is_clean());
  // 切换到修复状态并投递恢复事件，此处返回重试码不另发应答。
  state_set(PG_STATE_REPAIR);
  state_clear(PG_STATE_CLEAN);
  queue_peering_event(
      PGPeeringEventRef(
	std::make_shared<PGPeeringEvent>(
	get_osdmap_epoch(),
	get_osdmap_epoch(),
	PeeringState::DoRecovery())));

  return -EAGAIN;
}

/*---SnapTrimmer Logging---*/
#undef dout_prefix
#define dout_prefix pg->gen_prefix(*_dout)

void PrimaryLogPG::SnapTrimmer::log_enter(const char *state_name)
{
  ldout(pg->cct, 20) << "enter " << state_name << dendl;
}

void PrimaryLogPG::SnapTrimmer::log_exit(const char *state_name, utime_t enter_time)
{
  ldout(pg->cct, 20) << "exit " << state_name << dendl;
}

// 裁剪要求 PG 干净、没有清洗冲突且迁移状态允许改动快照。
bool PrimaryLogPG::SnapTrimmer::permit_trim() {
  return
    pg->is_clean() &&
    !pg->is_scrub_queued_or_active() &&
    !pg->snap_trimq.empty() &&
    !pg->state_test(PG_STATE_MIGRATION_WAIT) &&
    !pg->state_test(PG_STATE_MIGRATION_TOOFULL) &&
    (!pg->pool.info.is_migration_src() ||
     pg->pool.info.has_pg_migrated(pg->info.pgid.pgid));
}

/*---SnapTrimmer states---*/
#undef dout_prefix
#define dout_prefix (context< SnapTrimmer >().pg->gen_prefix(*_dout) \
		     << "SnapTrimmer state<" << get_state_name() << ">: ")

/* NotTrimming */
PrimaryLogPG::NotTrimming::NotTrimming(my_context ctx)
  : my_base(ctx),
    NamedState(nullptr, "NotTrimming")
{
  context< SnapTrimmer >().log_enter(state_name);
}

void PrimaryLogPG::NotTrimming::exit()
{
  context< SnapTrimmer >().log_exit(state_name, enter_time);
}

// 收到触发后再次验证角色、迁移进度和全局暂停标志。
boost::statechart::result PrimaryLogPG::NotTrimming::react(const KickTrim&)
{
  PrimaryLogPG *pg = context< SnapTrimmer >().pg;
  ldout(pg->cct, 10) << "NotTrimming react KickTrim" << dendl;

  if (!(pg->is_primary() && pg->is_active())) {
    ldout(pg->cct, 10) << "NotTrimming not primary or active" << dendl;
    return discard_event();
  }
  if (!pg->is_clean() ||
      pg->snap_trimq.empty() ||
      pg->state_test(PG_STATE_MIGRATION_WAIT) ||
      pg->state_test(PG_STATE_MIGRATION_TOOFULL) ||
      (pg->pool.info.is_migration_src() &&
       !pg->pool.info.has_pg_migrated(pg->info.pgid.pgid))) {
    ldout(pg->cct, 10) << "NotTrimming not permitted to trim" << dendl;
    return discard_event();
  }
  if (pg->get_osdmap()->test_flag(CEPH_OSDMAP_NOSNAPTRIM)) {
    ldout(pg->cct, 10) << "NotTrimming as the nosnaptrim flag is set" << dendl;
    return discard_event();
  }
  // 清洗已经排队时先等待清洗结束，避免并发修改克隆。
  if (pg->is_scrub_queued_or_active()) {
    ldout(pg->cct, 10) << " scrubbing, will requeue snap_trimmer after" << dendl;
    return transit< WaitScrub >();
  } else {
    return transit< Trimming >();
  }
}

// 裁剪预约返回时先确认等待期间条件没有改变。
boost::statechart::result PrimaryLogPG::WaitReservation::react(const SnapTrimReserved&)
{
  PrimaryLogPG *pg = context< SnapTrimmer >().pg;
  ldout(pg->cct, 10) << "WaitReservation react SnapTrimReserved" << dendl;

  pending = nullptr;
  // 条件失效就退回空闲并重新触发，避免沿用过时许可。
  if (!context< SnapTrimmer >().can_trim()) {
    post_event(KickTrim());
    return transit< NotTrimming >();
  }

  context<Trimming>().snap_to_trim = pg->snap_trimq.range_start();
  ldout(pg->cct, 10) << "NotTrimming: trimming "
		     << pg->snap_trimq.range_start()
		     << dendl;
  return transit< AwaitAsyncWork >();
}

/* AwaitAsyncWork */
// 异步裁剪开始时更新 PG 裁剪状态并发布进度。
PrimaryLogPG::AwaitAsyncWork::AwaitAsyncWork(my_context ctx)
  : my_base(ctx),
    NamedState(nullptr, "Trimming/AwaitAsyncWork")
{
  auto *pg = context< SnapTrimmer >().pg;
  // Determine cost in terms of the average object size
  uint64_t cost_per_object = pg->get_average_object_size();
  context< SnapTrimmer >().log_enter(state_name);
  context< SnapTrimmer >().pg->osd->queue_for_snap_trim(pg, cost_per_object);
  pg->state_set(PG_STATE_SNAPTRIM);
  pg->state_clear(PG_STATE_SNAPTRIM_ERROR);
  pg->publish_stats_to_osd();
}

// 每轮从快照映射中取一批对象，依靠复制成功通知推进。
boost::statechart::result PrimaryLogPG::AwaitAsyncWork::react(const DoSnapWork&)
{
  PrimaryLogPGRef pg = context< SnapTrimmer >().pg;
  snapid_t snap_to_trim = context<Trimming>().snap_to_trim;
  auto &in_flight = context<Trimming>().in_flight;
  ceph_assert(in_flight.empty());

  ceph_assert(pg->is_primary() && pg->is_active());
  // 工作实际执行时仍可能失去裁剪资格，先回空闲重新判断。
  if (!context< SnapTrimmer >().can_trim()) {
    ldout(pg->cct, 10) << "something changed, reverting to NotTrimming" << dendl;
    post_event(KickTrim());
    return transit< NotTrimming >();
  }

  ldout(pg->cct, 10) << "AwaitAsyncWork: trimming snap " << snap_to_trim << dendl;

  unsigned max = pg->cct->_conf->osd_pg_max_concurrent_snap_trims;
  // we need to look for at least 1 snaptrim, otherwise we'll misinterpret
  // the ENOENT below and erase snap_to_trim.
  // 批量上限必须为正，否则空结果会被误判为已裁完。
  ceph_assert(max > 0);

  auto to_trim =
      pg->snap_mapper.get_next_objects_to_trim(snap_to_trim, max);
  // 已无对应对象才从待裁剪队列移除该快照。
  if (!to_trim.has_value()) {
    // Done!
    ldout(pg->cct, 10) << "no more entries to trim" << dendl;

    pg->snap_trimq.erase(snap_to_trim);

    // 重复裁剪只清除重复标记，首次完成则更新已清除快照集合。
    if (auto it = pg->snap_trimq_repeat.find(snap_to_trim);
        it != pg->snap_trimq_repeat.end()) {
      ldout(pg->cct, 10) << " removing from snap_trimq_repeat" << dendl;
      pg->snap_trimq_repeat.erase(it);
    } else {
      ldout(pg->cct, 10) << "adding snap " << snap_to_trim
			 << " to purged_snaps"
			 << dendl;
      ObjectStore::Transaction t;
      pg->recovery_state.adjust_purged_snaps(
	[snap_to_trim](auto &purged_snaps) {
	  purged_snaps.insert(snap_to_trim);
	});
      pg->write_if_dirty(t);

      ldout(pg->cct, 10) << "purged_snaps now "
			 << pg->info.purged_snaps << ", snap_trimq now "
			 << pg->snap_trimq << dendl;

      // 将 PG 信息变更交给存储后再向其他分片共享状态。
      int tr = pg->osd->store->queue_transaction(pg->ch, std::move(t), NULL);
      ceph_assert(tr == 0);

      pg->recovery_state.share_pg_info();
    }
    post_event(KickTrim());
    pg->set_snaptrim_duration();
    return transit< NotTrimming >();
  }

  for (auto &&object: *to_trim) {
    // Get next
    ldout(pg->cct, 10) << "AwaitAsyncWork react trimming " << object << dendl;
    OpContextUPtr ctx;
    // 是否为本批首项决定锁冲突时由解锁还是已有复制完成唤醒。
    int error = pg->trim_object(in_flight.empty(), object, snap_to_trim, &ctx);
    if (error) {
      if (error == -ENOLCK) {
	ldout(pg->cct, 10) << "could not get write lock on obj "
			   << object << dendl;
      } else {
	pg->state_set(PG_STATE_SNAPTRIM_ERROR);
	ldout(pg->cct, 10) << "Snaptrim error=" << error << dendl;
      }
      // 已提交部分对象时先等它们收尾，不能直接开始新一批。
      if (!in_flight.empty()) {
	ldout(pg->cct, 10) << "letting the ones we already started finish" << dendl;
	return transit< WaitRepops >();
      }
      // 首个对象就未取到锁时进入专门的解锁等待状态。
      if (error == -ENOLCK) {
	ldout(pg->cct, 10) << "waiting for it to clear"
			   << dendl;
	return transit< WaitRWLock >();
      }
      return transit< NotTrimming >();
    }

    in_flight.insert(object);
    // 每个裁剪事务有序成功后移除自己的在途标识。
    ctx->register_on_success(
      [pg, object, &in_flight]() {
	ceph_assert(in_flight.find(object) != in_flight.end());
	in_flight.erase(object);
	// 最后一项根据本批错误状态选择重置或通知复制完成。
	if (in_flight.empty()) {
	  if (pg->state_test(PG_STATE_SNAPTRIM_ERROR)) {
	    pg->snap_trimmer_machine.process_event(Reset());
	  } else {
	    pg->snap_trimmer_machine.process_event(RepopsComplete());
	  }
	}
      });

    // 通过内部写路径移交裁剪事务、对象锁和成功回调。
    pg->simple_opc_submit(std::move(ctx));
  }

  return transit< WaitRepops >();
}

// 单属性写入追加到当前事务，留待后端统一提交。
void PrimaryLogPG::setattr_maybe_cache(
  ObjectContextRef obc,
  PGTransaction *t,
  const string &key,
  bufferlist &val)
{
  t->setattr(obc->obs.oi.soid, key, val);
}

// 将同一对象的多项属性更新合入同一事务。
void PrimaryLogPG::setattrs_maybe_cache(
  ObjectContextRef obc,
  PGTransaction *t,
  map<string, bufferlist, less<>> &attrs)
{
  t->setattrs(obc->obs.oi.soid, attrs);
}

// 删除属性同样只记录事务操作。
void PrimaryLogPG::rmattr_maybe_cache(
  ObjectContextRef obc,
  PGTransaction *t,
  const string &key)
{
  t->rmattr(obc->obs.oi.soid, key);
}

// 按池类型选择属性缓存或后端查询。
int PrimaryLogPG::getattr_maybe_cache(
  ObjectContextRef obc,
  const string &key,
  bufferlist *val)
{
  if (pool.info.is_erasure()) {
    map<string, bufferlist>::iterator i = obc->attr_cache.find(key);
    if (i != obc->attr_cache.end()) {
      // 允许仅探测属性是否存在而不复制内容。
      if (val)
	*val = i->second;
      return 0;
    } else {
      // 缓存未命中时区分对象存在但属性缺失和对象本身不存在。
      if (obc->obs.exists) {
        return -ENODATA;
      } else {
        return -ENOENT;
      }
    }
  }
  return pgbackend->objects_get_attr(obc->obs.oi.soid, key, val);
}

// 批量取属性后只向请求端暴露用户命名空间。
int PrimaryLogPG::getattrs_maybe_cache(
  ObjectContextRef obc,
  map<string, bufferlist, less<>> *out)
{
  int r = 0;
  ceph_assert(out);
  if (pool.info.is_erasure()) {
    *out = obc->attr_cache;
  } else {
    r = pgbackend->objects_get_attrs(obc->obs.oi.soid, out);
  }
  map<string, bufferlist, less<>> tmp;
  for (auto& [key, val]: *out) {
    // 排除内部键并去掉用户属性的存储前缀。
    if (key.size() > 1 && key[0] == '_') {
      tmp[key.substr(1, key.size())] = std::move(val);
    }
  }
  tmp.swap(*out);
  return r;
}

// 旧接口只有纠删码主分片展开各片版本，其余返回本地记录。
int PrimaryLogPG::get_internal_versions(const hobject_t& soid,
                                        std::map<shard_id_t, eversion_t>* out) {
  ObjectContextRef obc = get_object_context(soid, false);

  if (!obc || !obc->obs.exists) {
    return -ENOENT;
  }

  if (is_primary() && pool.info.is_erasure()) {
    *out = obc->obs.oi.get_shard_versions(pool.info);
  } else {
    (*out)[pg_whoami.shard] = obc->obs.oi.version;
  }
  return 0;
}

// 新接口按池类型组织结果，不再以主分片身份限制纠删码版本展开。
int PrimaryLogPG::get_internal_versions_v2(const hobject_t& soid,
                                           std::map<shard_id_t, eversion_t>* out) {
  ObjectContextRef obc = get_object_context(soid, false);

  if (!obc || !obc->obs.exists) {
    return -ENOENT;
  }

  if (pool.info.is_erasure()) {
    *out = obc->obs.oi.get_shard_versions(pool.info);
  } else {
    // 复制池使用无分片标识返回对象内部版本。
    (*out)[shard_id_t::NO_SHARD] = obc->obs.oi.version;
  }
  return 0;
}

// 把本地容量保护判断委托给所属 OSD。
bool PrimaryLogPG::check_failsafe_full() {
    return osd->check_failsafe_full(get_dpp());
}

// 由清洗器判断目标写是否仍受清洗阻塞。
bool PrimaryLogPG::maybe_preempt_replica_scrub(const hobject_t& oid)
{
  return m_scrubber->write_blocked_by_scrub(oid);
}

// 将本 PG 作为纠删码后端事件的接收者。
struct ECListener *PrimaryLogPG::get_eclistener()
{
  return this;
}

// 异步包装持有的 PG 智能指针通过这对接口增减引用。
void intrusive_ptr_add_ref(PrimaryLogPG *pg) { pg->get("intptr"); }
void intrusive_ptr_release(PrimaryLogPG *pg) { pg->put("intptr"); }

#ifdef PG_DEBUG_REFS
uint64_t get_with_id(PrimaryLogPG *pg) { return pg->get_with_id(); }
void put_with_id(PrimaryLogPG *pg, uint64_t id) { return pg->put_with_id(id); }
#endif

// 复制队列以外的智能指针同样计入复制记录的总引用数。
void intrusive_ptr_add_ref(PrimaryLogPG::RepGather *repop) { repop->get(); }
void intrusive_ptr_release(PrimaryLogPG::RepGather *repop) { repop->put(); }
