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

#include "ECBackend.h"

#include <iostream>

#include "ECInject.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "common/debug.h"
#include "ECMsgTypes.h"
#include "ECTypes.h"
#include "ECSwitch.h"

#include "PrimaryLogPG.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#define DOUT_PREFIX_ARGS this
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

using std::dec;
using std::hex;
using std::less;
using std::list;
using std::make_pair;
using std::map;
using std::pair;
using std::ostream;
using std::set;
using std::string;
using std::unique_ptr;
using std::vector;

using ceph::bufferhash;
using ceph::bufferlist;
using ceph::bufferptr;
using ceph::ErasureCodeInterfaceRef;
using ceph::Formatter;

static ostream &_prefix(std::ostream *_dout, ECBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream& _prefix(std::ostream *_dout, ECBackend::ECRecoveryBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout);
}

// 句柄只在组批期间持有恢复操作，启动后由后端按对象追踪。
struct ECBackend::ECRecoveryBackend::ECRecoveryHandle : public PGBackend::RecoveryHandle {
  // 每项保存目标版本、缺失位置和开始恢复所需的对象信息。
  list<ECCommon::RecoveryBackend::RecoveryOp> ops;
};

// ECSwitch 为纠删池同时构造两套后端，池允许优化时才把正常读写派到这里。
ECBackend::ECBackend(
  PGBackend::Listener *pg,
  CephContext *cct,
  ErasureCodeInterfaceRef ec_impl,
  uint64_t stripe_width,
  ECSwitch *s,
  ECExtentCache::LRU &ec_extent_cache_lru)
  : ECCommon(*pg->get_dpp()),
    // 保留 PG 和外层分派器，读、写和恢复都借用同一份条带布局。
    parent(pg), cct(cct), switcher(s),
#ifdef WITH_CRIMSON
    read_pipeline(cct, ec_impl, this->sinfo, get_parent()->get_eclistener(), *this),
#else
    read_pipeline(cct, ec_impl, this->sinfo, get_parent()->get_eclistener()),
#endif
    // 写前补读通过本后端接入，区间缓存使用调用方提供的淘汰队列。
    rmw_pipeline(cct, ec_impl, this->sinfo, get_parent()->get_eclistener(),
                 *this, ec_extent_cache_lru),
    // 恢复沿用相同集合和读流水线，读取的分片才能按同一布局重建。
    recovery_backend(cct, switcher->coll, ec_impl, this->sinfo, read_pipeline,
                      get_parent(), this),
    // 保留插件引用，用池配置及逻辑条带字节数建立分片映射。
    ec_impl(ec_impl),
    sinfo(ec_impl, &(get_parent()->get_pool()), stripe_width) {

  /* EC makes some assumptions about how the plugin organises the *data* shards:
   * - The chunk size is constant for a particular profile.
   * - A stripe consists of k chunks.
   */
  // 一条逻辑条带恰含 k 个等长数据块，校验块不计入宽度。
  ceph_assert((ec_impl->get_data_chunk_count() *
    ec_impl->get_chunk_size(stripe_width)) == stripe_width);
}

// 以 PG 通用句柄交给上层，具体类型由同一后端在运行时取回。
PGBackend::RecoveryHandle *ECBackend::open_recovery_op() {
  return static_cast<PGBackend::RecoveryHandle*>(
    recovery_backend.open_recovery_op());
}

// 每批新建独立的操作列表，直到外层运行完批次才释放。
ECBackend::ECRecoveryBackend::ECRecoveryHandle *ECBackend::ECRecoveryBackend::open_recovery_op() {
  return new ECRecoveryHandle;
}

// 接收端把本轮推送加入待提交事务，同时核算回填覆盖前后的空间。
void ECBackend::handle_recovery_push(
  const PushOp &op,
  RecoveryMessages *m,
  bool is_repair) {
  // 仅在远端回填期间逐批累加收到的数据，普通恢复不在这里记账。
  if (get_parent()->pg_is_remote_backfilling()) {
    // 本地按分片实际载荷字节计，PG 按数据块数折算逻辑字节。
    get_parent()->pg_add_local_num_bytes(op.data.length());
    get_parent()->pg_add_num_bytes(op.data.length() * sinfo.get_k());
    dout(10) << __func__ << " " << op.soid
             << " add new actual data by " << op.data.length()
             << " add new num_bytes by " << op.data.length() * sinfo.get_k()
             << dendl;
  }

  // 单批可写正式对象，多批经临时对象在数据与键值都完成后换名，回复先留在批内。
  recovery_backend.handle_recovery_push(op, m, is_repair);

  // 数据和键值都收齐时，非主回填端才一次性抵扣旧对象。
  if (op.after_progress.data_complete &&
    op.after_progress.omap_complete &&
    !(get_parent()->pgb_is_primary()) &&
    get_parent()->pg_is_remote_backfilling()) {
    struct stat st;
    // 新事务尚在批内，按正式对象名查询的是覆盖前本地分片的大小。
    int r = switcher->store->stat(switcher->ch, ghobject_t(
                                    op.soid, ghobject_t::NO_GEN,
                                    get_parent()->whoami_shard().shard), &st);
    // 只有取得旧大小才抵扣，查询失败时保留本轮已加的计数。
    if (r == 0) {
      get_parent()->pg_sub_local_num_bytes(st.st_size);
      // XXX: This can be way overestimated for small objects
      // 旧分片也按 k 倍折算，尾条带未满时该值可能偏大。
      get_parent()->pg_sub_num_bytes(st.st_size * sinfo.get_k());
      dout(10) << __func__ << " " << op.soid
               << " sub actual data by " << st.st_size
               << " sub num_bytes by " << st.st_size * sinfo.get_k()
               << dendl;
    }
  }
}

// 公共层将回复属性换入 op.xattrs 并以它传入 raw_attrs，这里直接重建 op 中的缓冲。
void ECBackend::ECRecoveryBackend::maybe_load_obc(
  const std::map<std::string, ceph::bufferlist, std::less<>>& raw_attrs,
  RecoveryOp &op)
{
  // 已有上下文时不重复加载，也不覆盖先前保存的恢复信息。
  if (!op.obc) {
    // attrs only reference the origin bufferlist (decode from
    // ECSubReadReply message) whose size is much greater than attrs
    // in recovery. If obc cache it (get_obc maybe cache the attr),
    // this causes the whole origin bufferlist would not be free
    // until obc is evicted from obc cache. So rebuild the
    // bufferlist before cache it.
    // 逐项重建属性缓冲，避免小属性随上下文长期引用整条读回复。
    for (map<string, bufferlist>::iterator it = op.xattrs.begin();
         it != op.xattrs.end();
         ++it) {
      it->second.rebuild();
    }
    // Need to remove ECUtil::get_hinfo_key() since it should not leak out
    // of the backend (see bug #12983)
    // 只从交给 PG 的副本中去掉内部哈希属性，保留恢复用原属性。
    map<string, bufferlist, less<>> sanitized_attrs(op.xattrs);
    sanitized_attrs.erase(ECUtil::get_hinfo_key());
    // 由 PG 取得对象上下文，后续恢复依赖此处成功。
    op.obc = get_parent()->get_obc(op.hoid, sanitized_attrs);
    ceph_assert(op.obc);
    // 首次取得逻辑大小后，公共层会据此修正本轮解码的补零范围和目标范围。
    op.recovery_info.size = op.obc->obs.oi.size;
    op.recovery_info.oi = op.obc->obs.oi;
  }
}

// 完成回调持有尚未发送的推送确认，取消时由析构路径归还引用。
struct SendPushReplies : public Context {
  // 借用 PG 的集群消息发送接口，外层包装持有 PG 引用。
  PGBackend::Listener *l;
  // 固定组装回复时的映射版本，避免发送时改用新版本。
  epoch_t epoch;
  // 每个目标 OSD 对应一条已聚合多个对象确认的消息。
  std::map<int, MOSDPGPushReply*> replies;

  // 接管整批消息指针，调用方不再负责释放。
  SendPushReplies(
    PGBackend::Listener *l,
    epoch_t epoch,
    std::map<int, MOSDPGPushReply*> &in) : l(l), epoch(epoch) {
    // 交换后输入表为空，消息引用保留到实际发送或取消。
    replies.swap(in);
  }

  // 事务应用和提交回调都释放完成引用后，正常路径才到这里。
  void finish(int) override {
    std::vector<std::pair<int, Message*>> messages;
    // 按目标数预留发送槽，将映射转换为集群批量接口需要的序列。
    messages.reserve(replies.size());
    for (auto & reply : replies) {
      messages.push_back(reply);
    }
    // 非空批次交由发送路径接管消息引用。
    if (!messages.empty()) {
      l->send_message_osd_cluster(messages, epoch);
    }
    // 清空已移交的指针，避免析构再次释放。
    replies.clear();
  }

  // 若 PG 重置使回调被丢弃，未发送的消息仍在表中。
  ~SendPushReplies() override {
    for (auto & [_, reply] : replies) {
      // 每条未移交消息归还一次引用。
      reply->put();
    }
    replies.clear();
  }
};

// 将推送确认的发送时点绑定到这批恢复写的完成事件。
void ECBackend::ECRecoveryBackend::commit_txn_send_replies(
  ceph::os::Transaction &&txn,
  std::map<int, MOSDPGPushReply*> replies) {
  // 应用和提交回调各持一份共享引用，最后一份释放时才触发推送确认。
  txn.register_on_complete(
    // 异步回调重取 PG 锁后核对重置记录，过期则销毁内层回调。
    get_parent()->bless_context(
      new SendPushReplies(
        get_parent(),
        // 记录当前映射版本，发送回调无需重新推断这批回复属于哪一轮。
        get_osdmap_epoch(),
        replies)));
  // 先装好回调再移交事务，避免快速完成时漏发回复。
  get_parent()->queue_transaction(std::move(txn));
}

// 消费由本后端创建的句柄，同时处理基类收集的删除请求。
void ECBackend::run_recovery_op(
  PGBackend::RecoveryHandle *_h,
  int priority) {
  // 运行入口要求有效句柄，静态转换依赖组批和运行使用同一实现。
  ceph_assert(_h);
  auto &h = static_cast<ECBackend::ECRecoveryBackend::ECRecoveryHandle&>(*_h);
  // 先启动对象恢复，再按同一优先级派发恢复删除。
  recovery_backend.run_recovery_op(h, priority);
  switcher->send_recovery_deletes(priority, h.deletes);
  // 后续回调只依赖在途表，批次句柄到此即可释放。
  delete _h;
}

// 推进每个对象到首个等待点，再合并发送本批产生的工作。
void ECBackend::ECRecoveryBackend::run_recovery_op(
  ECBackend::ECRecoveryBackend::ECRecoveryHandle &h,
  int priority) {
  // 暂存本轮的读请求、推送、确认及本地事务。
  RecoveryMessages m;
  // 每个待恢复对象在本轮独立推进，产生的消息汇入同一批。
  for (list<RecoveryOp>::iterator i = h.ops.begin();
       i != h.ops.end();
       ++i) {
    dout(10) << __func__ << ": starting " << *i << dendl;
    // 同一对象只能有一条在途恢复记录，避免两轮回复混用进度。
    ceph_assert(!recovery_ops.count(i->hoid));
    // 状态机必须修改表内副本，句柄内的原记录很快会被释放。
    RecoveryOp &op = recovery_ops.insert(make_pair(i->hoid, *i)).first->second;
    // 按缺失位置准备恢复读，公共层禁止恢复读使用冗余快读。
    continue_recovery_op(op, &m);
  }
  // 统一按目标发送推送，恢复读则由公共流水线接管。
  dispatch_recovery_messages(m, priority);
}

// 登记目标版本的恢复工作，返回零仅表示已加入批次。
int ECBackend::recover_object(
  const hobject_t &hoid,
  eversion_t v,
  ObjectContextRef head,
  ObjectContextRef obc,
  PGBackend::RecoveryHandle *_h) {
  // 副本补齐路径由 PG 在取得对象恢复读锁后组批，主端自身缺失时可没有对象上下文。
  auto *h = static_cast<ECBackend::ECRecoveryBackend::ECRecoveryHandle*>(_h);
  // 由公共层查找缺失位置，快照缺少自身上下文时可借头对象取得快照集合。
  h->ops.push_back(recovery_backend.recover_object(hoid, v, head, obc));
  return 0;
}

// PG 未激活时不提前消费这里的分片或恢复消息。
bool ECBackend::can_handle_while_inactive(
  OpRequestRef _op) {
  return false;
}

// 将分片读写与恢复推送分别交给对应处理器，返回值表示消息是否被接管。
bool ECBackend::_handle_message(
  OpRequestRef _op) {
  dout(10) << __func__ << ": " << *_op->get_req() << dendl;
  // 后续恢复工作沿用入站消息的优先级。
  int priority = _op->get_req()->get_priority();
  switch (_op->get_req()->get_type()) {
  // 写请求中的存储事务将被移走，因此取可修改的消息。
  case MSG_OSD_EC_WRITE: {
    // NOTE: this is non-const because handle_sub_write modifies the embedded
    // ObjectStore::Transaction in place (and then std::move's it).  It does
    // not conflict with ECSubWrite's operator<<.
    MOSDECSubOpWrite *op = static_cast<MOSDECSubOpWrite*>(
      _op->get_nonconst_req());
    // 写入前让 PG 判断是否需要抢占该对象的副本清理。
    parent->maybe_preempt_replica_scrub(op->op.soid);
    // 子写负责排队，提交回复由存储回调另行产生。
    handle_sub_write(op->op.from, _op, op->op, _op->pg_trace,
                     *get_parent()->get_eclistener());
    return true;
  }
  // 主端收到远端确认时与本地提交共用同一计数路径。
  case MSG_OSD_EC_WRITE_REPLY: {
    const MOSDECSubOpWriteReply *op = static_cast<const MOSDECSubOpWriteReply*>(
      _op->get_req());
    handle_sub_write_reply(op->op.from, op->op, _op->pg_trace);
    return true;
  }
  // 读请求在本地生成完整回复，逐对象错误也放在回复中。
  case MSG_OSD_EC_READ: {
    auto op = _op->get_req<MOSDECSubOpRead>();
    MOSDECSubOpReadReply *reply = new MOSDECSubOpReadReply;
    // 以主 PG 为基础填入当前映射版本和本区间的起始版本。
    reply->pgid = get_parent()->primary_spg_t();
    reply->map_epoch = switcher->get_osdmap_epoch();
    reply->min_epoch = get_parent()->get_interval_start_epoch();
    // 按请求中的分片偏移读取，结果直接填入出站消息。
    handle_sub_read(op->op.from, op->op, &(reply->op), _op->pg_trace);
    reply->trace = _op->pg_trace;
    // 目标分片取实际发起者，回复沿收到请求的连接返回。
    reply->pgid.reset_shard(op->op.from.shard);
    get_parent()->send_message_osd_cluster(
      reply, _op->get_req()->get_connection());
    return true;
  }
  // 汇聚端会取走读缓冲，恢复读的下一轮由完成回调触发。
  case MSG_OSD_EC_READ_REPLY: {
    // NOTE: this is non-const because handle_sub_read_reply steals resulting
    // buffers.  It does not conflict with ECSubReadReply operator<<.
    MOSDECSubOpReadReply *op = static_cast<MOSDECSubOpReadReply*>(
      _op->get_nonconst_req());
    handle_sub_read_reply(op->op.from, op->op, _op->pg_trace);
    // dispatch_recovery_messages() in the case of recovery_reads
    // is called via the `on_complete` callback
    return true;
  }
  // 一条推送可含多个对象，批内共用事务及回复集合。
  case MSG_OSD_PG_PUSH: {
    auto op = _op->get_req<MOSDPGPush>();
    RecoveryMessages rm;
    for (vector<PushOp>::const_iterator i = op->pushes.begin();
         i != op->pushes.end();
         ++i) {
      // 将发送方的修复标志带入本地恢复统计。
      handle_recovery_push(*i, &rm, op->is_repair);
    }
    // 收齐本消息的操作后再提交，避免逐对象提前发送确认。
    recovery_backend.dispatch_recovery_messages(rm, priority);
    return true;
  }
  // 每条确认只推进对应对象在发送分片上的等待状态。
  case MSG_OSD_PG_PUSH_REPLY: {
    const MOSDPGPushReply *op = static_cast<const MOSDPGPushReply*>(
      _op->get_req());
    RecoveryMessages rm;
    // 逐个对象核销来源，剩余目标未确认时状态机继续等待。
    for (vector<PushReplyOp>::const_iterator i = op->replies.begin();
         i != op->replies.end();
         ++i) {
      // 无恢复记录则忽略，否则核销来源，全部确认且数据与键值都完成才报告全局恢复。
      recovery_backend.handle_recovery_push_reply(*i, op->from, &rm);
    }
    // 上一步已逐对象检查待确认集合并推进状态机，这里只派发它产生的后续工作。
    recovery_backend.dispatch_recovery_messages(rm, priority);
    return true;
  }
  // 未识别的消息留给上层继续分派。
  default:
    return false;
  }
  return false;
}

// 跨越存储排队期保存本次子写的确认信息。
struct SubWriteCommitted : public Context {
  // 外层 PG 回调包装在有效区间内才会调用该后端。
  ECBackend *pg;
  // 持有原请求直到提交或取消，内部写可没有请求。
  OpRequestRef msg;
  // 主端用该编号关联等待提交的写操作。
  ceph_tid_t tid;
  // 记录子写目标版本，确认计数仍按事务号匹配。
  eversion_t version;
  // 捕获登记回调时 PG 的完整版本，不能改用回调执行时的新进度。
  eversion_t last_complete;
  // 复制跟踪上下文以跨越异步提交边界。
  const ZTracer::Trace trace;

  // 在子写队列接管事务之前保存提交时所需的快照。
  SubWriteCommitted(
    ECBackend *pg,
    OpRequestRef msg,
    ceph_tid_t tid,
    eversion_t version,
    eversion_t last_complete,
    const ZTracer::Trace &trace)
    : pg(pg), msg(msg), tid(tid),
      version(version), last_complete(last_complete), trace(trace) {}

  // 有原请求才记录事件，本地和远端写均须通知后端。
  void finish(int) override {
    if (msg)
      msg->mark_event("sub_op_committed");
    // 把保存的完整版本交给确认路径，此处不按回调参数再分流。
    pg->sub_write_committed(tid, version, last_complete, trace);
  }
};

// 将本分片提交转换为主端可汇聚的确认，按角色选择本地调用或发消息。
void ECBackend::sub_write_committed(
  ceph_tid_t tid, eversion_t version, eversion_t last_complete,
  const ZTracer::Trace &trace) {
  // 主端的本地子写直接回送给汇聚器，无需发网络消息。
  if (get_parent()->pgb_is_primary()) {
    ECSubWriteReply reply;
    // 用原事务号携带提交时对应的完整版本，同时标记已应用和已提交。
    reply.tid = tid;
    reply.last_complete = last_complete;
    reply.committed = true;
    reply.applied = true;
    // 以本分片身份进入共用入口，避免误更新远端的盘上进度。
    reply.from = get_parent()->whoami_shard();
    handle_sub_write_reply(
      get_parent()->whoami_shard(),
      reply, trace);
  } else {
    // 非主端先推进本地盘上完整版本，再将该进度报告给主端。
    get_parent()->update_last_complete_ondisk(last_complete);
    MOSDECSubOpWriteReply *r = new MOSDECSubOpWriteReply;
    // 主分片地址和区间起点使回复可以按 PG 与映射版本分派。
    r->pgid = get_parent()->primary_spg_t();
    r->map_epoch = switcher->get_osdmap_epoch();
    r->min_epoch = get_parent()->get_interval_start_epoch();
    // 回显写事务号并携带本次捕获的完整版本和来源。
    r->op.tid = tid;
    r->op.last_complete = last_complete;
    r->op.committed = true;
    r->op.applied = true;
    r->op.from = get_parent()->whoami_shard();
    // 以高优先级发送提交确认，主端仍可能等待其他分片。
    r->set_priority(CEPH_MSG_PRIO_HIGH);
    r->trace = trace;
    r->trace.event("sending sub op commit");
    // 通过集群通道送往主分片所在的 OSD。
    get_parent()->send_message_osd_cluster(
      get_parent()->primary_shard().osd, r, switcher->get_osdmap_epoch());
  }
}

// 本地写与网络子写都在这里把分片事务和 PG 日志排入同一批。
void ECBackend::handle_sub_write(
  pg_shard_t from,
  OpRequestRef msg,
  ECSubWrite &op,
  const ZTracer::Trace &trace,
  ECListener &) {
  if (msg) {
    msg->mark_event("sub_op_started");
  }
  trace.event("handle_sub_write");

  if (cct->_conf->bluestore_debug_inject_read_err &&
    ECInject::test_write_error3(op.soid)) {
    ceph_abort_msg("Error inject - OSD down");
  }
  // 副本采用主端随请求下发的统计，主端已在写流水线更新。
  if (!get_parent()->pgb_is_primary())
    get_parent()->update_stats(op.stats);
  // 另建本地事务承载日志和未随分片事务送达的清理工作。
  ObjectStore::Transaction localt;
  // 先登记新临时对象，区间变更时 PG 才能追踪它们。
  if (!op.temp_added.empty()) {
    switcher->add_temp_objs(op.temp_added);
  }
  // 只有主端附带了迁移水位才推进本地记录。
  if (op.migration_watermark) {
    get_parent()->update_migration_watermark(*op.migration_watermark);
  }
  // 回填或异步恢复目标可能只收到日志，需要自行删除过期临时对象。
  if (op.backfill_or_async_recovery) {
    // 逐个按本地绝对分片号构造删除项，避免遗留不再使用的临时数据。
    for (set<hobject_t>::iterator i = op.temp_removed.begin();
         i != op.temp_removed.end();
         ++i) {
      dout(10) << __func__ << ": removing object " << *i
	       << " since we won't get the transaction" << dendl;
      localt.remove(
        switcher->coll,
        ghobject_t(
          *i,
          ghobject_t::NO_GEN,
          get_parent()->whoami_shard().shard));
    }
  }
  // 删除动作已有事务承接，所有路径都可撤销临时对象登记。
  switcher->clear_temp_objs(op.temp_removed);
  dout(30) << __func__ << " missing before " <<
    get_parent()->get_log().get_missing().get_items() << dendl;

  // Update EC omap journal on primary-capable non-acting-primary shards from log entries.
  // 仅支持键值的池中有资格接任主端的非当前主分片需要镜像删除记录。
  if (get_parent()->get_pool().supports_omap() &&
      !get_parent()->pgb_is_primary() &&
      !sinfo.is_nonprimary_shard(get_parent()->whoami_shard().shard)) {
    // 按日志顺序检查会使旧键值视图失效的对象操作。
    for (auto &&e: op.log_entries) {
      // 删除、丢失删除、替换和目标非快照的克隆都划分新旧代次。
      if (e.is_delete() || e.is_lost_delete() || e.is_replace() || (e.is_clone() && !e.soid.is_snap())) {
        // 回填或异步恢复没有配套数据事务时跳过该删除记录。
        if (!op.backfill_or_async_recovery) {
          // 删除使旧键值更新和头部失效，日志另按版本保存是否为丢失删除。
          ec_omap_journal.append_delete(e.soid, e.version.version, e.is_lost_delete());
          dout(20) << __func__ << " appending delete to journal: "
                   << (e.is_clone() ? "clone" : "delete")
                   << " " << e.soid << " version=" << e.version.version
                   << " lost_delete=" << e.is_lost_delete() << dendl;
        } else {
          dout(20) << __func__ << " skipping journal append_delete during backfill/recovery: "
                   << (e.is_clone() ? "clone" : "delete")
                   << " " << e.soid << " version=" << e.version.version
                   << " lost_delete=" << e.is_lost_delete() << dendl;
        }
      }
    }
  }

  // flag set to true during async recovery
  bool async = false;
  // 是否按异步缺失处理取决于本地缺失表，与上面的发送标志分别判断。
  pg_missing_tracker_t pmissing = get_parent()->get_local_missing();
  // 本地尚未补齐该对象时，新写还要更新待恢复版本。
  if (pmissing.is_missing(op.soid)) {
    async = true;
    dout(30) << __func__ << " is_missing " <<
      pmissing.is_missing(op.soid) << dendl;
    // 依次把本次日志事件交给缺失跟踪器，不能只保留最后一个事件。
    for (auto &&e: op.log_entries) {
      dout(30) << " add_next_event entry " << e << dendl;
      get_parent()->add_local_next_event(e);
      dout(30) << " entry is_delete " << e.is_delete() << dendl;
    }
  }

  dout(20) << __func__ << " log_operation: "
           << "log_entries.size=" << op.log_entries.size()
           << " updated_hit_set_history=" << (op.updated_hit_set_history ? "present" : "none")
           << " trim_to=" << op.trim_to
           << " roll_forward_to=" << op.pg_committed_to
           << " pg_committed_to=" << op.pg_committed_to
           << " transaction_applied=" << !op.backfill_or_async_recovery
           << " async=" << async
           << dendl;
  // 将日志、命中集变化及裁剪位置写入本地事务，推进边界取主端已提交版本。
  get_parent()->log_operation(
    std::move(op.log_entries),
    op.updated_hit_set_history,
    op.trim_to,
    op.pg_committed_to,
    op.pg_committed_to,
    // 跳过数据事务时明确告知日志层该变更尚未应用到分片数据。
    !op.backfill_or_async_recovery,
    localt,
    async);

  // PG 未欠员且区域内编号至少为 k 时，提示存储层无需保留这些写入页。
  if (!get_parent()->pg_is_undersized() &&
    whoami_rel_shard() >= sinfo.get_k())
    op.t.set_fadvise_flag(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);

  // 确认绑定到本地事务的提交事件，排队后报告应用进度是另一条路径。
  localt.register_on_commit(
    // 异步完成时由包装层取 PG 锁并检查重置，避免旧确认进入新区间。
    get_parent()->bless_context(
      new SubWriteCommitted(
        this, msg, op.tid,
        op.at_version,
        // 在日志更新后截取完整版本，后续并发写推进的版本不属于本次确认。
        get_parent()->get_info().last_complete, trace)));
  // 批内先放分片数据事务，再放携带日志及提交回调的本地事务。
  vector<ObjectStore::Transaction> tls;
  tls.reserve(2);
  tls.push_back(std::move(op.t));
  tls.push_back(std::move(localt));
  dout(20) << __func__ << " queue_transactions=";
  {
    // a single op may carry thousands of omap keys; dumping such a
    // transaction is slow enough to stall the OSD. Dump only the first
    // ops, and the op and byte counts of any transaction cut short.
    constexpr uint64_t max_dumped_ops = 10;
    uint64_t ops_budget = max_dumped_ops;
    JSONFormatter f;
    {
      Formatter::ArraySection tls_section{f, "tls"};
      for (auto& t : tls) {
        Formatter::ObjectSection t_section{f, "t"};
        const uint64_t num_ops = t.get_num_ops();
        const uint64_t dumped_ops = std::min(num_ops, ops_budget);
        t.dump(&f, dumped_ops);
        ops_budget -= dumped_ops;
        if (dumped_ops < num_ops) {
          f.dump_unsigned("num_ops", num_ops);
          f.dump_unsigned("num_bytes", t.get_num_bytes());
        }
      }
    }
    f.flush(*_dout);
  }
  *_dout << dendl;
  // 将整批交给 PG 的存储队列，稍后由提交回调核销待确认数。
  get_parent()->queue_transactions(tls, msg);
  dout(30) << __func__ << " missing after" << get_parent()->get_log().
                                                            get_missing().
                                                            get_items() << dendl
  ;
  // 零版本只是推进日志的占位操作，不能推进已应用版本。
  if (op.at_version != eversion_t()) {
    // dummy rollforward transaction doesn't get at_version (and doesn't advance it)
    // 向 PG 报告应用进度，此时仍不能据此判定所有分片均已提交。
    get_parent()->op_applied(op.at_version);
  }
}

// 为一个分片读请求填充逐对象数据、属性和可选的键值恢复批次。
void ECBackend::handle_sub_read(
  pg_shard_t from,
  const ECSubRead &op,
  ECSubReadReply *reply,
  const ZTracer::Trace &trace) {
  trace.event("handle sub read");
  // 存储对象按本 OSD 的绝对分片号寻址。
  shard_id_t shard = get_parent()->whoami_shard().shard;
  // 同一请求可含多个对象，某对象失败后仍继续处理其他对象。
  for (auto &&[hoid, to_read]: op.to_read) {
    int r = 0;
    // 各区间已换算为分片字节坐标，保留原读标志和请求顺序。
    for (auto &&[offset, len, flags]: to_read) {
      bufferlist bl;
      // 从当前集合读取无代次分片，实际返回长度可以短于请求。
      r = switcher->store->read(
        switcher->ch,
        ghobject_t(hoid, ghobject_t::NO_GEN, shard),
        offset, len, bl, flags); // Allow EIO return

      // 负值使本对象在此来源上的整组数据失效。
      if (r < 0) {
        // if we are doing fast reads, it's possible for one of the shard
        // reads to cross paths with another update and get a (harmless)
        // ENOENT.  Suppress the message to the cluster log in that case.
        // 快读与更新交错时可能遇到对象消失，仅抑制集群告警，仍回报错误。
        if (r == -ENOENT && get_parent()->get_pool().fast_read) {
          dout(5) << __func__ << ": Error " << r
		  << " reading " << hoid << ", fast read, probably ok"
		  << dendl;
        } else {
          get_parent()->clog_error() << "Error " << r
            << " reading object " << hoid;
          dout(5) << __func__ << ": Error " << r
		  << " reading " << hoid << dendl;
        }
        // 跳过本对象其余区间，集中撤销已经收集的部分结果。
        goto error;
      } else {
        dout(20) << __func__ << " read request=" << len << " r=" << r << " len="
          << bl.length() << dendl;
        // 连同分片起始偏移保存实际缓冲，汇聚端据此放回相应位置。
        reply->buffers_read[hoid].push_back(make_pair(offset, bl));
      }
    }
    continue;
  error:
    // Do NOT check osd_read_eio_on_bad_digest here.  We need to report
    // the state of our chunk in case other chunks could substitute.
    // 清除本对象先前成功的区间并保留原错误，供发起端选择替代来源。
    reply->buffers_read.erase(hoid);
    reply->errors[hoid] = r;
  }
  // 属性请求可独立于数据范围，按单独的对象集合补取。
  for (set<hobject_t>::iterator i = op.attrs_to_read.begin();
       i != op.attrs_to_read.end();
       ++i) {
    dout(10) << __func__ << ": fulfilling attr request on "
	     << *i << dendl;
    // 数据已失败的对象无需再读属性。
    if (reply->errors.contains(*i))
      continue;
    // 直接读取本地原始属性，恢复层构建上下文时再过滤内部键。
    int r = switcher->store->getattrs(
      switcher->ch,
      ghobject_t(
        *i, ghobject_t::NO_GEN, shard),
      reply->attrs_read[*i]);
    // 属性失败也丢弃同一对象的数据，防止把不完整结果当作有效来源。
    if (r < 0) {
      // If we read error, we should not return the attrs too.
      reply->attrs_read.erase(*i);
      reply->buffers_read.erase(*i);
      reply->errors[*i] = r;
      continue;
    }

    // 只有还请求了键值头部时才需要利用对象信息判定有无键值。
    if (!op.omap_headers_to_read.contains(*i)) {
      continue;
    }

    // 池不支持键值时跳过推测性检查。
    if (!get_parent()->get_pool().supports_omap()) {
      continue;
    }

    // During recovery, if the OI attribute isn't accessible, we speculatively
    // say that we want to read omap data.
    // Now we have access to the OI attribute so we can determine if omap data
    // should be read or not.
    // 恢复发起时可能还不知道对象标志，现在从属性中查找对象信息。
    auto oi_iter = reply->attrs_read[*i].find(OI_ATTR);
    // 未找到对象信息时不能推断键值为空，保留后面的读取请求。
    if (oi_iter == reply->attrs_read[*i].end()) {
      continue;
    }

    try {
      object_info_t oi;
      auto p = oi_iter->second.cbegin();
      // 解码成功才能依据对象标志省去头部和键值遍历。
      decode(oi, p);
      // 明确没有键值时标记完成，让后续两个循环共同跳过该对象。
      if (!oi.is_omap()) {
        reply->omaps_complete[*i] = true;
        dout(20) << __func__ << ": object " << *i
                 << " has no omap flag, skipping omap read" << dendl;
      } else {
        dout(20) << __func__ << ": object " << *i
                 << " has omap flag set" << dendl;
      }
    // 属性损坏时按对象回报读错误，避免把解码失败解释为空键值。
    } catch (ceph::buffer::error& e) {
      lgeneric_derr(cct) << __func__ << ": failed to decode OI for " << *i
              << ": " << e.what() << dendl;
      get_parent()->clog_warn() << "corrupt object info attribute for " << *i;
      reply->errors[*i] = -EIO;
      continue;
    }
  }

  // 只有支持键值的池才执行头部读取和分页遍历。
  if (get_parent()->get_pool().supports_omap()) {
    // 先完成各对象的头部请求，再独立处理键值范围。
    for (set<hobject_t>::iterator i = op.omap_headers_to_read.begin();
         i != op.omap_headers_to_read.end();
         ++i) {
      dout(20) << __func__ << ": fulfilling omap header request on "
               << *i << dendl;
      // 已有数据或属性错误时不再访问该对象的头部。
      if (reply->errors.contains(*i)) {
        continue;
      }

      // Skip if attrs already proved omap processing is complete.
      // 对象标志已确认无键值时沿用完成标记。
      if (reply->omaps_complete.contains(*i) && reply->omaps_complete[*i]) {
        dout(20) << __func__ << ": skipping omap header read for " << *i
                 << " (no omap flag)" << dendl;
        continue;
      }

      // 经日志合并接口读取最新头部，底层读取不放宽输入输出错误检查。
      int r = omap_get_header(
        switcher->ch,
        ghobject_t(*i, ghobject_t::NO_GEN, shard),
        &reply->omap_headers_read[*i], false,
        switcher->store);
      // 仅包装接口返回负值才撤销前序结果，当前实现未透传存储层读取头部的错误码。
      if (r < 0) {
        reply->attrs_read.erase(*i);
        reply->omap_headers_read.erase(*i);
        reply->buffers_read.erase(*i);
        reply->errors[*i] = r;
      }
    }

    // 每个对象携带独立的续读键和本轮字节预算。
    for (auto const& [hoid, read_from] : op.omap_read_from) {
      auto const&[start_key, max_bytes] = read_from;
      dout(20) << __func__ << ": fulfilling omap read request on " << hoid
              << " from key " << start_key << dendl;

      // 前序读取出错的对象不能再返回部分键值。
      if (reply->errors.contains(hoid))
        continue;

      // Skip if attrs already proved omap processing is complete.
      // 已从对象信息确认无键值时无需创建迭代器。
      if (reply->omaps_complete.contains(hoid) && reply->omaps_complete[hoid]) {
        dout(20) << __func__ << ": skipping omap entries read for " << hoid
                 << " (no omap flag)" << dendl;
        continue;
      }

      // 先假定仍有后续批次，只有遍历耗尽才改为完成。
      std::map<std::string, ceph::buffer::list> current_batch;
      reply->omaps_complete[hoid] = false;

      uint64_t available = max_bytes;
      // 有序合并日志更新与盘上键值，从上批最后一个键之后继续。
      const auto result = omap_iterate(
        switcher->ch,
        ghobject_t(hoid, ghobject_t::NO_GEN, shard),
        ObjectStore::omap_iter_seek_t{
        .seek_position = start_key,
        .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
        },
        [max_entries=cct->_conf->osd_recovery_max_omap_entries_per_chunk, &available, &current_batch]
        (std::string_view key, std::string_view value) {
          // 预算只计键和值本身的字节数。
          const auto num_new_bytes = key.size() + value.size();
          // 首项即使超过预算也接收，避免下一轮反复停在同一个大键上。
          if (auto cur_num_entries = current_batch.size(); cur_num_entries > 0) {
            // 条数上限为零表示不限制条数，达到正上限时留待下一轮。
            if (max_entries > 0 && cur_num_entries >= max_entries) {
              return ObjectStore::omap_iter_ret_t::STOP;
            }
            // 非首项恰好用尽剩余预算也会停止，当前键尚未放入结果。
            if (num_new_bytes >= available) {
              return ObjectStore::omap_iter_ret_t::STOP;
            }
          }
          // 将迭代器临时视图复制到本批持有的缓冲中。
          bufferlist val_bl;
          val_bl.append(value);
          current_batch.insert(make_pair(key, val_bl));
          // 超大首项最多扣到零，避免无符号剩余量下溢。
          available -= std::min<uint64_t>(available, num_new_bytes);
          return ObjectStore::omap_iter_ret_t::NEXT;
        }, switcher->store);

      // 遍历失败时清掉该对象前序结果和本批已读键值，保留错误码。
      if (result < 0) {
        reply->attrs_read.erase(hoid);
        reply->omap_headers_read.erase(hoid);
        reply->buffers_read.erase(hoid);
        reply->errors[hoid] = result;
        current_batch.clear();
      // 零表示已遍历到底，正值表示主动停止，仍需续读。
      } else if (result == 0) {
        reply->omaps_complete[hoid] = true;
      }
      // 移交本批内容，接收端结合错误和完成标志决定下一步。
      reply->omap_entries_read[hoid] = std::move(current_batch);
    }
  }

  // 回复带回来源及原事务号，供发起端匹配在途请求。
  reply->from = get_parent()->whoami_shard();
  reply->tid = op.tid;
}

// 公共流水线在 Crimson 条件分支中使用此短路路径，经典分片读仍经消息投递。
void ECBackend::handle_sub_read_n_reply(
  pg_shard_t from,
  ECSubRead &op,
  const ZTracer::Trace &trace)
{
  ECSubReadReply reply;
  // 先按分片请求填充数据，再允许汇聚端移走缓冲。
  handle_sub_read(from, op, &reply, trace);
  handle_sub_read_reply(from, reply, trace);
}

// 主端按写事务号接收各分片确认，全部返回后尝试顺序完成。
void ECBackend::handle_sub_write_reply(
  pg_shard_t from,
  const ECSubWriteReply &ec_write_reply_op,
  const ZTracer::Trace &trace) {
  // 写确认要求事务仍在表内，查找失败不会像过期读回复那样静默丢弃。
  RMWPipeline::OpRef &op = rmw_pipeline.tid_to_op_map.at(ec_write_reply_op.tid);
  // 只有已提交标志才核销一次，单独的已应用标志不计数。
  if (ec_write_reply_op.committed) {
    trace.event("sub write committed");
    // 这里按次数计数，依赖每个已派发子写只提交确认一次。
    ceph_assert(op->pending_commits > 0);
    op->pending_commits--;
    // 只有远端确认才更新对应同伴的盘上完整版本。
    if (from != get_parent()->whoami_shard()) {
      get_parent()->update_peer_last_complete_ondisk(
        from, ec_write_reply_op.last_complete);
    }

    if (op->cross_zone_write_dispatch_time.contains(from)) {
      utime_t lat = ceph_clock_now() - op->cross_zone_write_dispatch_time.at(from);
      get_parent()->get_logger()->tinc(l_osd_stretch_cross_zone_write_lat, lat);
      get_parent()->get_logger()->hinc(l_osd_stretch_cross_zone_write_lat_hist,
                                       lat.to_nsec(), 0);
    }
  }

  if (cct->_conf->bluestore_debug_inject_read_err &&
    (op->pending_commits == 1) &&
    ECInject::test_write_error2(op->hoid)) {
    std::string cmd =
      "{ \"prefix\": \"osd down\", \"ids\": [\"" + std::to_string(
        get_parent()->whoami()) + "\"] }";
    vector<std::string> vcmd{cmd};
    dout(0) << __func__ << " Error inject - marking OSD down" << dendl;
    get_parent()->start_mon_command(std::move(vcmd), {}, nullptr, nullptr, nullptr);
  }

  // 提交计数归零后，这笔写还须排到队首且 pending_cache_ops 为零才能触发 on_all_commit。
  if (op->pending_commits == 0) {
    // 公共层从队首连续完成就绪写，由 PG 提供的回调推进原请求的提交状态。
    rmw_pipeline.try_finish_rmw();
  }
}

// 汇聚一个来源的读结果，决定继续等待、改选来源或进入重建回调。
void ECBackend::handle_sub_read_reply(
    pg_shard_t from,
    ECSubReadReply &op,
    const ZTracer::Trace &trace) {
  trace.event("ec sub read reply");
  dout(10) << __func__ << ": reply " << op << dendl;
  // 先按事务号确认读仍在途，冗余读提前完成后也可能再收到回复。
  map<ceph_tid_t, ReadOp>::iterator iter = read_pipeline.tid_to_read_map.
                                                         find(op.tid);
  // 取消或完成后已移除记录，迟到回复不再触碰分片等待表。
  if (iter == read_pipeline.tid_to_read_map.end()) {
    //canceled
    dout(20) << __func__ << ": dropped " << op << dendl;
    return;
  }
  ReadOp &rop = iter->second;
  if (cct->_conf->bluestore_debug_inject_read_err) {
    for (auto i = op.buffers_read.begin();
         i != op.buffers_read.end();
         ++i) {
      if (ECInject::test_read_error0(
        ghobject_t(i->first, ghobject_t::NO_GEN, op.from.shard))) {
        dout(0) << __func__ << " Error inject - EIO error for shard "
                << op.from.shard << dendl;
        op.buffers_read.erase(i->first);
        op.attrs_read.erase(i->first);
        op.errors[i->first] = -EIO;
        rop.debug_log.emplace_back(ECUtil::INJECT_EIO, op.from);
      }
    }
  }
  // only cross zone reads in tracked
  if (rop.cross_zone_read_dispatch_time.contains(from)) {
    uint64_t recv_bytes = 0;
    for (auto &[hoid, bufs] : op.buffers_read)
      for (auto &[offset, bl] : bufs)
        recv_bytes += bl.length();

    if (recv_bytes > 0) {
      utime_t lat = ceph_clock_now() - rop.cross_zone_read_dispatch_time.at(from);
      get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_read_recv_bytes,
                                      recv_bytes);
      get_parent()->get_logger()->tinc(l_osd_stretch_cross_zone_read_lat, lat);
      get_parent()->get_logger()->hinc(l_osd_stretch_cross_zone_read_lat_hist,
                                       lat.to_nsec(), recv_bytes);
    }
  }
  // 把数据、错误及支持的键值结果并入各对象，同时更新已处理的读取范围。
  merge_sub_read_reply(
    sinfo, get_parent()->get_pool().supports_omap(), op, rop.to_read,
    rop.complete, rop.debug_log, get_parent()->get_dpp());

  // 从来源到事务的反向索引中核销本次回复，供映射变化时查找受影响读。
  map<pg_shard_t, set<ceph_tid_t>>::iterator siter =
    read_pipeline.shard_to_read_map.find(from);
  // 存活操作要求来源和事务配对，重复回复不能再次核销。
  ceph_assert(siter != read_pipeline.shard_to_read_map.end());
  ceph_assert(siter->second.count(op.tid));
  siter->second.erase(op.tid);

  // 同步移除本操作等待的来源，后续据此判断本轮是否收齐。
  ceph_assert(rop.in_progress.count(from));
  rop.in_progress.erase(from);
  // 本轮重新统计已能结束的对象数，包含确定无法补读的失败对象。
  unsigned is_complete = 0;
  // 任一对象选到了补读来源就优先发起下一轮。
  bool need_resend = false;
  // 在途集合为空只说明本轮已收齐，能否重建还取决于下面的逐对象判断。
  bool all_sub_reads_done = rop.in_progress.empty();
  // For redundant reads check for completion as each shard comes in,
  // or in a non-recovery read check for completion once all the shards read.
  // 冗余读每到一片就试算，普通读等本轮所有来源回齐。
  if (rop.do_redundant_reads || all_sub_reads_done) {
    // 每个对象独立判断所需分片和元数据是否满足。
    for (auto &&[oid, read_result]: rop.complete) {
      shard_id_set have;
      // 已处理的分片构成候选输入，目标则取本对象原先要求的分片。
      read_result.processed_read_requests.populate_shard_id_set(have);
      shard_id_set dummy_minimum;
      shard_id_set want_to_read;
      rop.to_read.at(oid).shard_want_to_read.
          populate_shard_id_set(want_to_read);

      dout(20) << __func__ << " read_result: " << read_result << dendl;
      // If all reads are done, we can safely assume that zero buffers can
      // be applied.
      // 本轮全部返回后才允许把计划中的补零分片也计为可用。
      if (all_sub_reads_done) {
        rop.to_read.at(oid).zeros_for_decode.populate_shard_id_set(have);
      }

      // 元数据不满足时保留输入输出错误，不能单凭数据可解码就成功。
      int err = -EIO; // If attributes needed but not read.
      const auto& to_read = rop.to_read.at(oid);
      const auto& complete = rop.complete.at(oid);
      // 未请求属性或已有属性结果，才通过属性检查。
      bool attrs_satisfied = !to_read.want_attrs || complete.attrs;

      bool omap_satisfied = true;
      // 请求键值时只检查指定来源是否报错，未标出来源时保留默认通过状态。
      if (get_parent()->get_pool().supports_omap()
          && (to_read.want_omap_header || to_read.want_omap_keys)) {
        // 在本对象的分片计划中找到承担键值读取的来源。
        for (const auto &[shard_id, shard_read] : to_read.shard_reads) {
          if (shard_read.omap_source) {
            // 该来源报错时，即使其他分片足以恢复数据也不能通过。
            if (complete.errors.contains(shard_read.pg_shard)) {
              // 记录的是所选来源的错误，不能从数据块解码出缺失的键值内容。
              omap_satisfied = false;
            }
            // 检查首个指定来源后结束，其他数据片不替代键值检查。
            break;
          }
        }
      }

      // 元数据条件满足后，请插件判断现有输入能否还原所需目标。
      if (attrs_satisfied && omap_satisfied) {
        // 目标取本次请求的分片，实际解码留给客户端读或恢复读各自的完成器。
        err = ec_impl->minimum_to_decode(want_to_read, have, dummy_minimum);
      }

      // 当前还不满足时，先区分仍有回复在途和已经耗尽本轮来源。
      if (err) {
        dout(20) << __func__ << " minimum_to_decode failed" << dendl;
        // 仍有来源在途就继续等，收齐后才重新规划缺失部分。
        if (all_sub_reads_done) {
          // If we don't have enough copies, try other pg_shard_ts if available.
          // During recovery there may be multiple osds with copies of the same shard,
          // so getting EIO from one may result in multiple passes through this code path.

          rop.debug_log.emplace_back(ECUtil::REQUEST_MISSING, op.from);
          // 此调用只重排读计划，排除报错来源并扣掉已读区间，恢复时可换读同一片的其他副本。
          int r = read_pipeline.send_all_remaining_reads(oid, rop);
          // 只有非冗余读且重新选源成功才安排重发。
          if (r == 0 && !rop.do_redundant_reads) {
            // We found that new reads are required to do a decode.
            // 保留该对象为未完成，继续检查本批其他对象。
            need_resend = true;
            continue;
          }
          // else insufficient shards are available, keep the errors.

          // Couldn't read any additional shards so handle as completed with errors
          // We don't want to confuse clients / RBD with objectstore error
          // values in particular ENOENT.  We may have different error returns
          // from different shards, so we'll return minimum_to_decode() error
          // (usually EIO) to reader.  It is likely an error here is due to a
          // damaged pg.
          // 冗余读或选源失败时保留原判定错误，元数据不满足时为 -EIO，不用选源返回码覆盖。
          rop.complete.at(oid).r = err;
          ++is_complete;
        }
      }

      // 已具备重建条件时还需根据配置决定是否接受局部读错。
      if (!err) {
        ceph_assert(rop.complete.at(oid).r == 0);
        // 可用输入已足够，但其他来源仍可能留下错误记录。
        if (!rop.complete.at(oid).errors.empty()) {
          // 要求检查分片错误时，取错误表首项作为该对象的最终错误。
          if (cct->_conf->osd_read_ec_check_for_errors) {
            rop.debug_log.emplace_back(ECUtil::COMPLETE_ERROR, op.from);
            dout(10) << __func__ << ": Not ignoring errors, use one shard" << dendl;
            err = rop.complete.at(oid).errors.begin()->second;
            rop.complete.at(oid).r = err;
          } else {
            get_parent()->clog_warn() << "Error(s) ignored for "
              << iter->first << " enough copies available";
            dout(10) << __func__ << " Error(s) ignored for " << iter->first
		     << " enough copies available" << dendl;
            rop.debug_log.emplace_back(ECUtil::ERROR_CLEAR, op.from);
            // 允许容错时清掉已被其他输入弥补的错误，完成回调可继续解码。
            rop.complete.at(oid).errors.clear();
          }
        }
        // avoid re-read for completed object as we may send remaining reads for
        // uncompleted objects
        // 清除已结算对象的读取计划，避免同批其他对象补读时重复请求。
        rop.to_read.at(oid).shard_reads.clear();
        // 同时关闭三类元数据请求，保留已经汇聚的结果。
        rop.to_read.at(oid).want_attrs = false;
        rop.to_read.at(oid).want_omap_header = false;
        rop.to_read.at(oid).want_omap_keys = false;
        ++is_complete;
      }
    }
  }
  // 存在补读时复用同一操作和已成功的结果，只派发剩余需求。
  if (need_resend) {
    // 下一轮重新登记来源与事务号的对应关系，再按来源聚合发送。
    read_pipeline.do_read_op(rop);
  // 无在途来源或全部对象已结算即可结束，冗余读可能提前满足后者。
  } else if (rop.in_progress.empty() ||
             is_complete == rop.complete.size()) {
    dout(20) << __func__ << " Complete: " << rop << dendl;
    rop.trace.event("ec read complete");
    rop.debug_log.emplace_back(ECUtil::COMPLETE, op.from);

    /* If do_redundant_reads is set then there might be some in progress
     * reads remaining.  We need to make sure that these non-read shards
     * do not get padded. If there was no in progress read, then the zero
     * padding is allowed to stay.
     */
    // 提前完成时逐个排除仍在途的来源，未到的数据不能当作已知零。
    for (auto pg_shard : rop.in_progress) {
      for (auto &&[oid, read] : rop.to_read) {
        // 按区域内分片号删除各对象对应的补零项。
        read.zeros_for_decode.erase(sinfo.get_rel_shard(pg_shard.shard));
      }
    }
    // 公共层先逐对象交付再清除在途索引，恢复读失败由 _failed_push 撤销记录并通知 PG。
    read_pipeline.complete_read_op(std::move(rop));
  } else {
    dout(10) << __func__ << " readop not complete: " << rop << dendl;
  }
}

// 新映射可能让恢复读失去来源，取消受影响对象并延后收尾。
void ECBackend::check_recovery_sources(const OSDMapRef &osdmap) {
  // 在处理映射期间不直接运行恢复完成器，改由恢复工作队列执行。
  struct FinishReadOp : public GenContext<ThreadPool::TPHandle&> {
    // 借用后端读表，回调有效性由 PG 的重置检查约束。
    ECCommon::ReadPipeline &read_pipeline;
    // 只保存事务号，执行时再查找过滤后的读操作。
    ceph_tid_t tid;

    // 将延后工作绑定到原读表和事务号。
    FinishReadOp(ECCommon::ReadPipeline &read_pipeline, ceph_tid_t tid)
      : read_pipeline(read_pipeline), tid(tid) {}

    // 回调获准运行时要求原事务仍在表内。
    void finish(ThreadPool::TPHandle &) override {
      auto ropiter = read_pipeline.tid_to_read_map.find(tid);
      ceph_assert(ropiter != read_pipeline.tid_to_read_map.end());
      // 剩余对象沿用正常完成路径，同时清理该事务的索引。
      read_pipeline.complete_read_op(std::move(ropiter->second));
    }
  };
  // 公共层从下线来源反查读操作，撤销关联对象的拉取。
  read_pipeline.check_recovery_sources(
    osdmap,
    [this](const hobject_t &obj) {
      // 与读表同步删除被取消对象的恢复进度。
      recovery_backend.recovery_ops.erase(obj);
    },
    // 过滤后不再等待任何来源时才需要排队结束这批读。
    [this](const ReadOp &op) {
      // 这批工作已经限流，延后收尾只登记一个单位的调度成本。
      get_parent()->schedule_recovery_work(
        // 恢复队列在持有 PG 锁时执行回调，包装层只查重置记录，避免重复加锁。
        get_parent()->bless_unlocked_gencontext(
          new FinishReadOp(read_pipeline, op.tid)),
        1);
    });
}

// PG 区间变化时按依赖顺序解除旧操作对缓存和恢复状态的引用。
void ECBackend::on_change() {
  // 丢弃上一区间尚未合入存储视图的键值日志状态。
  ec_omap_journal.clear_all();
  // 先撤销缓存等待并清空写队列及提交水位。
  rmw_pipeline.on_change();
  // 取消在途读和有序回调，释放它们持有的缓存操作。
  read_pipeline.on_change();
  // 待读写引用清理后再丢弃缓存并核验没有活跃请求。
  rmw_pipeline.on_change2();
  // 最后清除旧分片集合对应的恢复进度。
  clear_recovery_state();
}

// 清空按对象索引的全部恢复操作，读写队列由各自入口清理。
void ECBackend::clear_recovery_state() {
  recovery_backend.recovery_ops.clear();
}

// 单独取消一个对象，公共层收到无对应记录的推送确认会直接返回。
void ECBackend::cancel_recovery_op(const hobject_t &soid) {
  recovery_backend.recovery_ops.erase(soid);
}

void ECBackend::dump_recovery_info(Formatter *f) const {
  f->open_array_section("recovery_ops");
  for (map<hobject_t, RecoveryBackend::RecoveryOp>::const_iterator i =
         recovery_backend.recovery_ops.begin();
       i != recovery_backend.recovery_ops.end();
       ++i) {
    f->open_object_section("op");
    i->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("read_ops");
  for (map<ceph_tid_t, ReadOp>::const_iterator i = read_pipeline.tid_to_read_map
                                                                .begin();
       i != read_pipeline.tid_to_read_map.end();
       ++i) {
    f->open_object_section("read_op");
    i->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

// 为经典 OSD 的读改写流水线提供具体的事务生成及跳过策略。
struct ECClassicalOp : ECCommon::RMWPipeline::Op {
  // 独占原始 PG 事务，写前读取结束后仍需用它生成各分片操作。
  PGTransactionUPtr t;

  // 缓存准备就绪后，结合写计划和补读内容生成每片的存储事务。
  void generate_transactions(
    ceph::ErasureCodeInterfaceRef &ec_impl,
    pg_t pgid,
    const ECUtil::stripe_info_t &sinfo,
    map<hobject_t, ECUtil::shard_extent_map_t> *written,
    shard_id_map<ObjectStore::Transaction> *transactions,
    DoutPrefixProvider *dpp,
    const OSDMapRef &osdmap,
    bool& first_write_in_interval,
    ECOmapJournal &ec_omap_journal) final {
    // 生成阶段仍须持有提交时移入的原事务。
    ceph_assert(t);
    // 同步产出写入范围、分片事务和临时对象变化，供缓存及后续子写使用。
    ECTransaction::generate_transactions(
      t.get(),
      plan,
      ec_impl,
      pgid,
      sinfo,
      // 补读的旧数据与本次更新共同决定新编码内容。
      remote_shard_extent_map,
      log_entries,
      written,
      transactions,
      &temp_added,
      &temp_cleared,
      dpp,
      osdmap,
      // 生成器同时维护区间首写状态，并结合键值日志与 PG 日志生成操作。
      first_write_in_interval,
      ec_omap_journal,
      pipeline->get_parent()->get_log());
  }

  // 仅在公共层允许跳过时判断，强制全发或需同步缺失日志的路径绕过此处。
  bool skip_transaction(
      std::set<shard_id_t> &pending_roll_forward,
      shard_id_t shard,
      ceph::os::Transaction &transaction) final {
    // 空事务没有本片数据变更，可从本轮发送和确认计数中省去。
    if (transaction.empty()) {
      return true;
    }
    // 非空事务仍要发送，并记下需后续前滚的分片。
    pending_roll_forward.insert(shard);
    return false;
  }

  // 用本事务的删除集合及写版本询问 PG 是否需要推进迁移水位。
  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) final {
    std::set<hobject_t> deleted;
    // 遍历整笔事务涉及的对象，只有删除操作贡献对象名。
    for (auto &[hoid, op] : t.get()->op_map) {
      if (op.is_delete()) {
	deleted.insert(hoid);
      }
    }
    // 由监听器决定是否产生随子写下发的新水位。
    return parent->consider_updating_migration_watermark(deleted, version);
  }
};

// 组合本地分片大小与未过滤属性，失败时返回错误、空属性及零长度。
std::tuple<
  int,
  map<string, bufferlist, less<>>,
  size_t
> ECBackend::get_attrs_n_size_from_disk(const hobject_t &hoid) {
  struct stat st;
  // 先确认正式分片可访问，失败时不继续取属性。
  if (int r = object_stat(hoid, &st); r < 0) {
    dout(10) << __func__ << ": stat error " << r << " on" << hoid << dendl;
    return {r, {}, 0};
  }
  map<string, bufferlist, less<>> real_attrs;
  // 走保留内部哈希属性的接口，失败时不暴露孤立的大小结果。
  if (int r = switcher->objects_get_attrs_with_hinfo(hoid, &real_attrs); r < 0) {
    dout(10) << __func__ << ": get attr error " << r << " on" << hoid << dendl;
    return {r, {}, 0};
  }
  // 这里的字节数来自分片统计，逻辑对象大小另见对象信息。
  return {0, real_attrs, st.st_size};
}

// 把 PG 写请求转换为流水线操作，先规划旧数据需求再启动异步读改写。
void ECBackend::submit_transaction(
  const hobject_t &hoid,
  const object_stat_sum_t &delta_stats,
  const eversion_t &at_version,
  PGTransactionUPtr &&t,
  const eversion_t &trim_to,
  const eversion_t &pg_committed_to,
  vector<pg_log_entry_t> &&log_entries,
  std::optional<pg_hit_set_history_t> &hset_history,
  Context *on_all_commit,
  ceph_tid_t tid,
  osd_reqid_t reqid,
  OpRequestRef client_op
) {
  // 在途表、提交队列和缓存回调需要共享同一写操作。
  auto op = std::make_shared<ECClassicalOp>();
  // 移交事务前复制对象上下文引用，本函数作用域内仍持有这份副本。
  auto obc_map = t->obc_map;
  op->t = std::move(t);
  // 保留目标对象和统计增量，待缓存就绪时应用。
  op->hoid = hoid;
  op->delta_stats = delta_stats;
  // 区分本次写入版本与允许裁剪到的日志版本。
  op->version = at_version;
  op->trim_to = trim_to;
  /* We update PeeringState::pg_committed_to via the callback
   * invoked from ECBackend::handle_sub_write_reply immediately
   * before updating rmw_pipeline.commited_to via
   * rmw_pipeline.check_ops()->finish_rmw(), so these will
   * *usually* match.  However, the PrimaryLogPG::submit_log_entries
   * pathway can perform an out-of-band log update which updates
   * PeeringState::pg_committed_to independently.  Thus, the value
   * passed in is the right one to use. */
  // 使用 PG 传来的提交边界，带外日志更新可能已使它领先于流水线记录。
  op->pg_committed_to = pg_committed_to;
  // 复制待分发日志，并交换可选的命中集历史。
  op->log_entries = log_entries;
  std::swap(op->updated_hit_set_history, hset_history);
  // 写操作接管回调，正常完成后清空指针，区间切换时未执行的回调随操作析构。
  op->on_all_commit = on_all_commit;
  // 事务号供内部确认查表，原请求号随子写传递以标识客户端操作。
  op->tid = tid;
  op->reqid = reqid;
  // 保留原请求并绑定所属流水线，后续缓存回调需要回到该实例。
  op->client_op = client_op;
  op->pipeline = &rmw_pipeline;
  // 内部写可能没有客户端请求，仅在存在时继承跟踪信息。
  if (client_op) {
    op->trace = client_op->pg_trace;
  }
  ECTransaction::WritePlan &plans = op->plan;

  // 新操作应从空计划开始，避免重复登记旧数据需求。
  ceph_assert(op->plan.plans.empty());
  // 根据可读写分片和缓存预计大小计算各对象需要补读及将写入的范围。
  op->plan = get_write_plan(
    sinfo,
    *op->t,
    read_pipeline,
    rmw_pipeline,
    get_parent()->get_dpp());
  ldpp_dout(get_parent()->get_dpp(), 20) << __func__
             << " plans=" << plans
             << dendl;
  // 先登记事务号和提交顺序，再由区间缓存调度补读与分片写。
  rmw_pipeline.start_rmw(std::move(op));
}

// ECSwitch 只在优化后端且有协程句柄时进入此同步等待路径。
int ECBackend::objects_read_sync(
  const hobject_t &hoid,
  uint64_t object_size,
  const std::list<std::pair<ec_align_t,
  std::pair<ceph::buffer::list*, Context*>>> &to_read,
  CoroHandles coro)
{
  // 协程与完成回调共享状态，兼容提交过程中同步返回的情况。
  struct ReadState {
    // 总回调的状态码，成功为零，实际数据写入各段缓冲。
    int result = 0;
    // 标记是否已经收到整体结果，决定是否需要让出执行权。
    bool done = false;
    // 仅在即将挂起时置位，防止同步完成时重入当前协程。
    bool waiting = false;
  };
  // 将状态放在共享对象内，使回调无需捕获栈上局部变量的引用。
  auto state = std::make_shared<ReadState>();

  // 弱引用不延长恢复令牌寿命，协程已撤销时不再唤醒。
  std::weak_ptr<resume_token_t> weak_resume = coro.resume;
  // 先保存结果再标记完成，恢复执行后即可直接取值。
  Context *on_finish = new LambdaContext([state, weak_resume](int r) {
    state->result = r;
    state->done = true;

    // 仅异步等待者需要唤醒，提前完成时由当前调用栈直接返回。
    if (state->waiting) {
      // 临时取得令牌的强引用，使其在执行恢复动作期间保持有效。
      if (auto locked = weak_resume.lock(); locked) {
        (*locked)();
      }
    }
  });

  // 同步入口使用快读模式，最终状态由整批完成回调写回。
  objects_read_async(hoid, object_size, to_read, on_finish, true);

  // If the async read is not yet complete, yield and wait for it to complete
  // 回调若已执行便跳过挂起，避免等待一个不会再次到来的通知。
  if (!state->done) {
    state->waiting = true;
    // 让出协程执行权，待完成回调调用恢复令牌后继续。
    coro.yield();
  }

  return state->result;
}

// 本地直读只访问本片与请求重叠的字节，不发起跨片重建。
int ECBackend::objects_read_local(
    const hobject_t &hoid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags,
    bufferlist *bl) {

  // 布局不支持直读时明确返回操作不支持。
  if (!sinfo.supports_direct_reads()) {
    return -EOPNOTSUPP;
  }

  // Cannot return EAGAIN here: the op would get dropped.  This check must have
  // been done earlier.
  // 缺失检查必须在上层完成，此处已无法通过重试码重新调度。
  ceph_assert(!get_parent()->get_local_missing().is_missing(hoid));

  // 先把对象逻辑范围换成本片连续的字节范围。
  auto [shard_offset, shard_len] = extent_to_shard_extent(off, len);
  // 没有交集就清空输出，避免零偏移零长度被存储层解释为整对象读取。
  if (shard_len == 0) {
    // The store would read the whole object for 0~0.
    bl->clear();
    return 0;
  }

  dout(20) << __func__ << " Submitting sync read: "
      << " hoid=" << hoid
      << " shard_offset=" << shard_offset
      << " shard_len=" << shard_len
      << " op_flags=" << op_flags
      << " primary=" << switcher->is_primary()
      << dendl;

  // 用绝对分片号定位盘上对象，直接返回读取字节数或负错误。
  return switcher->store->read(switcher->ch,
          ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
          shard_offset,
          shard_len, *bl, op_flags);
}

// 按插件反向映射找出本地原始块号，再计算条带内交集。
std::pair<uint64_t, uint64_t> ECBackend::extent_to_shard_extent(uint64_t off, uint64_t len) {
  // 原始编号落在校验块时没有可直读的数据交集，布局返回零长度。
  return sinfo.ro_range_to_shard_range(
    off, len, sinfo.get_raw_shard(get_parent()->whoami_shard().shard));
}

// 对已换算的本地区间执行向量读，返回时给出每段在逻辑对象中的位置。
int ECBackend::objects_readv_sync(const hobject_t &hoid,
     std::map<uint64_t, uint64_t>& m,
     uint32_t op_flags,
     ceph::buffer::list *bl) {

  // Cannot return EAGAIN here: the op would get dropped.  This check must have
  // been done earlier.
  // 调用方必须先确认该对象在本地可读，否则不能安全下发向量读。
  ceph_assert(!get_parent()->get_local_missing().is_missing(hoid));

  auto shard = get_parent()->whoami_shard().shard;
  // Not using extent_set, since we need the one used by readv.
  // 把输入区间移入存储接口使用的集合，原映射改作逻辑范围输出。
  interval_set im(std::move(m));
  m.clear(); // Make m safe to write to again.
  // 数据按分片区间读入缓冲，后续只转换描述这些数据的位置。
  auto r = switcher->store->readv(switcher->ch, ghobject_t(hoid, ghobject_t::NO_GEN, shard), im, *bl, op_flags);
  // 读成功后逐段恢复逻辑偏移，失败时不构造部分映射。
  if (r >= 0) {
    uint64_t chunk_size = sinfo.get_chunk_size();
    // 单个连续分片区间可能横跨多个逻辑条带。
    for (auto [off, len] : im) {
      // 从首字节反算逻辑位置，首段可能从块内开始。
      uint64_t ro_offset = sinfo.shard_offset_to_ro_offset(shard, off);
      // 先算到下一块边界的距离，首段不能超过本次剩余长度。
      uint64_t to_next_chunk = ((off / chunk_size) + 1) * chunk_size - off;
      uint64_t ro_len = std::min(to_next_chunk, len);
      // 每轮输出一段逻辑连续的字节，直到耗尽该分片区间。
      while (len > 0 ) {
        dout(20) << __func__ << " shard=" << shard << " extent=" << off << "~" << len <<  ">" << ro_offset << "~" << ro_len << dendl;
        // 记录逻辑偏移和长度，按已输出字节扣减本片剩余量。
        m.emplace(ro_offset, ro_len);
        len -= ro_len;
        // 跨块时再跳过同一条带内其他数据块占用的逻辑空间。
        ro_offset += ro_len + sinfo.get_stripe_width() - chunk_size;
        // 后续段从块首开始，最多取整块，末段可短于一块。
        ro_len = std::min(len, chunk_size);
      }
    }
  } else {
    // 原样传播存储错误，此时输入映射已被移走并清空。
    return r;
  }

  // 成功按状态码返回零，调用者从缓冲和映射取得数据与范围。
  return 0;
}

// 将多个逻辑读合成一次重建请求，再按原区间分发数据和完成通知。
void ECBackend::objects_read_async(
    const hobject_t &hoid,
    uint64_t object_size,
    const list<pair<ec_align_t,
                    pair<bufferlist*, Context*>>> &to_read,
    Context *on_complete,
    bool fast_read) {
  map<hobject_t, std::list<ec_align_t>> reads;

  uint32_t flags = 0;
  extent_set es;
  // 遍历原请求做字节区间并集，保留原列表供完成阶段拆分。
  for (const auto &[read, ctx]: to_read) {
    es.union_insert(read.offset, read.size);
    // 所有合并区间共用各请求标志的按位或。
    flags |= read.flags;
  }

  // 只有非空并集才会登记对象，原请求全为空与登记后按对象大小裁空走不同路径。
  if (!es.empty()) {
    auto &offsets = reads[hoid];
    // 每段连续范围只提交一次，重叠部分无需重复重建。
    for (auto [off, len]: es) {
      offsets.emplace_back(ec_align_t{off, len, flags});
    }
  }

  // 可移动完成器保留拆分结果所需的请求副本和回调所有权。
  struct cb {
    // 借用后端访问所属 PG，生命周期受读流水线约束。
    ECBackend *ec;
    // 用原对象标识从批量结果中取出本次数据。
    hobject_t hoid;
    // 保存原始顺序及每段的输出指针和可选回调，缓冲由调用者提供。
    list<pair<ec_align_t,
              pair<bufferlist*, Context*>>> to_read;
    // 独占总回调，正常完成时移交，取消时自动销毁。
    unique_ptr<Context> on_complete;
    CephContext *cct;
    // 固定发起读时的逻辑字节数，用于裁去尾部填充。
    uint64_t object_size;
    // 禁止复制，防止两份完成器同时释放同一批逐段回调。
    cb(const cb &) = delete;
    cb(cb &&) = default;

    // 复制区间描述并接管总回调，原请求列表无需存活到网络回复到达。
    cb(ECBackend *ec,
       const hobject_t &hoid,
       const list<pair<ec_align_t,
                       pair<bufferlist*, Context*>>> &to_read,
       Context *on_complete,
       CephContext *cct,
       uint64_t object_size)
      : ec(ec),
        hoid(hoid),
        to_read(to_read),
        on_complete(on_complete),
        cct(cct),
        object_size(object_size) {}

    // 读流水线按序放行后，逐段交付本对象的重建结果。
    void operator()(ECCommon::ec_extents_t &&results) {
      auto dpp = ec->get_parent()->get_dpp();
      ldpp_dout(dpp, 20) << "objects_read_async_cb: got: " << results
			 << dendl;

      // 这里要求结果表包含本对象，即使请求范围最终因文件末尾而裁空。
      auto &got = results.at(hoid);

      int r = 0;
      // 按提交顺序遍历原请求，重叠区间可共享同一重建缓冲。
      for (auto &&[read, result]: to_read) {
        auto &&[bufs, ctx] = result;
        // 对象级错误传给每个有回调的区间，不再尝试截取数据。
        if (got.err < 0) {
          // error handling
          if (ctx) {
            ctx->complete(got.err);
          }
          // 总状态保留首个错误，成功时仍为零。
          if (r == 0)
            r = got.err;
        } else {
          // 成功路径要求每段都有可写的输出缓冲。
          ceph_assert(bufs);
          uint64_t offset = read.offset;
          // nothing past the end of the object, as a store read
          // 先比较起点再做无符号减法，越过逻辑末尾的部分不能返回。
          uint64_t length = offset < object_size ?
            std::min<uint64_t>(read.size, object_size - offset) : 0;
          // 完全落在末尾之外时清空输出，按成功读取零字节完成。
          if (length == 0) {
            bufs->clear();
            if (ctx) {
              ctx->complete(0);
              // 单段回调完成后不再持有可调用指针。
              ctx = nullptr;
            }
            continue;
          }
          // 在合并结果中定位覆盖原请求的范围，起点可能早于本段。
          auto range = got.emap.get_containing_range(offset, length);
          // 非空成功读必须有对应结果，且覆盖范围不能晚于请求起点。
          ceph_assert(range.first != range.second);
          uint64_t range_offset = range.first.get_off();
          uint64_t range_length = range.first.get_len();
          ceph_assert(range_offset <= offset);
          ldpp_dout(dpp, 20) << "offset: " << offset << dendl;
          ldpp_dout(dpp, 20) << "range offset: " << range_offset << dendl;
          ldpp_dout(dpp, 20) << "length: " << length << dendl;
          ldpp_dout(dpp, 20) << "range length: " << range_length << dendl;
          if (cct->_conf->bluestore_debug_inject_read_err &&
            ECInject::test_parity_read(hoid)) {
            length = range_length;
          }
          // 截取前确认整个区间落在首个返回范围内。
          ceph_assert((offset + length) <= (range_offset + range_length));
          // 把逻辑偏移换成缓冲内相对偏移，仅交付该段实际可读字节。
          bufs->substr_of(
            range.first.get_val(),
            offset - range_offset,
            length);
          // 单段成功回调收到字节数，总回调收到的是状态码。
          if (ctx) {
            ctx->complete(length);
            ctx = nullptr;
          }
        }
      }
      // 错误分支调用 complete 后未逐项置空，清空列表可避免析构时再次释放这些回调。
      to_read.clear();
      // 逐段处理结束后移交总回调，读失败时也传递状态码供等待者收尾。
      if (on_complete) {
        on_complete.release()->complete(r);
      }
    }

    // 若读在执行完成器之前取消，逐段回调仍由完成器负责销毁。
    ~cb() {
      // 取消只释放回调，不向已失效的请求交付结果。
      for (auto &&i: to_read) {
        delete i.second.second;
      }
      to_read.clear();
    }
  };
  // 将合并范围和可移动完成器交给公共读流水线，快读开关决定是否冗余取片。
  objects_read_and_reconstruct(
    reads,
    fast_read,
    object_size,
    make_gen_lambda_context<
      ECCommon::ec_extents_t&&, cb>(
      cb(this,
         hoid,
         to_read,
         on_complete,
         cct,
         object_size)));
}

// 深度清理按可用摘要对应的分片检查整套块，读回复另在 handle_sub_read_reply 中判定。
bool ECBackend::ec_can_decode(const shard_id_set &available_shards) const {
  shard_id_set want_to_read = sinfo.get_all_shards();
  shard_id_set available(available_shards);
  shard_id_set minimum_set;

  // 这里只检查插件返回码，无需使用算出的最小输入集合。
  int r = ec_impl->minimum_to_decode(want_to_read, available, minimum_set);
  return (r == 0);
}

// 为分片摘要校验等调用编码输入，普通写由事务生成器编码。
shard_id_map<bufferlist> ECBackend::ec_encode_acting_set(
    const bufferlist &in_bl) const {
  shard_id_set want_to_encode;
  // 遍历插件定义的全部原始块号，按布局转换为目标分片号。
  for (raw_shard_id_t raw_shard_id;raw_shard_id < ec_impl->get_chunk_count();
       ++raw_shard_id) {
    want_to_encode.insert(sinfo.get_shard(raw_shard_id));
  }
  // 按插件块总数准备结果表，此接口只返回缓冲映射。
  shard_id_map<bufferlist> encoded{ec_impl->get_chunk_count()};
  // 调用插件填充各分片缓冲，此接口没有转发插件的返回码。
  ec_impl->encode(want_to_encode, in_bl, &encoded);
  return encoded;
}

// 为已有分片缓冲计算缺失块，恢复推送的数据重建另走公共恢复完成器。
shard_id_map<bufferlist> ECBackend::ec_decode_acting_set(
    const shard_id_map<bufferlist> &shard_map, int chunk_size) const {
  shard_id_set want_to_read;
  // 遍历完整布局，把已有输入排除在解码目标之外。
  for (raw_shard_id_t raw_shard_id; raw_shard_id < ec_impl->get_chunk_count();
       ++raw_shard_id) {
    shard_id_t shard_id = sinfo.get_shard(raw_shard_id);
    if (!shard_map.contains(shard_id)) want_to_read.insert(shard_id);
  }

  // 按块总数准备输出，用调用者提供的单块字节数执行解码。
  shard_id_map<bufferlist> decoded_buffers(ec_impl->get_chunk_count());
  // 这里不判断插件返回码，调用者只能从返回映射取得解码输出。
  ec_impl->decode(want_to_read, shard_map, &decoded_buffers, chunk_size);

  shard_id_map<bufferlist> decoded_buffer_map{ec_impl->get_chunk_count()};
  // 仅复制插件实际返回的分片条目，不主动补入原输入。
  for (auto &[shard_id, bl] : decoded_buffers) {
    decoded_buffer_map[shard_id] = bl;
  }

  return decoded_buffer_map;
}

// 返回布局副本供外层解释编码块和分片号的对应关系。
ECUtil::stripe_info_t ECBackend::ec_get_sinfo() const { return sinfo; }

// 普通逻辑读由公共层按对象大小裁剪范围、选片并在回复后重建。
void ECBackend::objects_read_and_reconstruct(
  const map<hobject_t, std::list<ec_align_t>> &reads,
  bool fast_read,
  uint64_t object_size,
  GenContextURef<ECCommon::ec_extents_t&&> &&func) {
  return read_pipeline.objects_read_and_reconstruct(
    reads, fast_read, object_size, std::move(func));
}

// 写前读已由写计划给出分片请求，连同一次性回调直接移入公共层。
void ECBackend::objects_read_and_reconstruct_for_rmw(
  map<hobject_t, read_request_t> &&to_read,
  GenContextURef<ECCommon::ec_extents_t&&> &&func) {
  return read_pipeline.objects_read_and_reconstruct_for_rmw(
    std::move(to_read), std::move(func));
}

// 从队首放行连续就绪的读，队首尚未完成时后续结果也要等待。
void ECBackend::kick_reads() {
  read_pipeline.kick_reads();
}

// 查询本地正式分片的盘上统计，直接向上返回存储状态。
int ECBackend::object_stat(
  const hobject_t &hoid,
  struct stat *st) {
  int r = switcher->store->stat(
    switcher->ch,
    ghobject_t{hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard},
    st);
  return r;
}

// ECSwitch 已读取原始属性，本步骤只过滤不应暴露给上层的内部键。
int ECBackend::objects_get_attrs(
  const hobject_t &hoid,
  map<string, bufferlist, less<>> *out) {
  // 就地遍历结果，删除命中项时先推进迭代器，其他属性原样保留。
  for (map<string, bufferlist>::iterator i = out->begin();
       i != out->end();
  ) {
    // 只移除后端哈希信息，调用者仍能取得对象信息等属性。
    if (ECUtil::is_hinfo_key_string(i->first))
      out->erase(i++);
    else
      ++i;
  }
  return 0;
}

// 深度清理逐段读取本地分片，利用调用者保存的游标跨轮累计摘要。
int ECBackend::be_deep_scrub(
  const Scrub::ScrubCounterSet& io_counters,
  const hobject_t &poid,
  ScrubMap &map,
  ScrubMapBuilder &pos,
  ScrubMap::object &o) {
  dout(10) << __func__ << " " << poid << " pos " << pos << dendl;
  int r;

  utime_t sleeptime;
  sleeptime.set_from_double(cct->_conf->osd_debug_deep_scrub_sleep);
  if (sleeptime != utime_t()) {
    lgeneric_derr(cct) << __func__ << " sleeping for " << sleeptime << dendl;
    sleeptime.sleep();
  }

  // 仅首段初始化哈希，续读必须保留已有累计值。
  if (pos.data_pos == 0) {
    pos.data_hash = bufferhash(-1);
  }

  // 将配置的单轮字节数向上对齐到完整分片块。
  uint64_t stride = cct->_conf->osd_deep_scrub_stride;
  if (stride % sinfo.get_chunk_size())
    stride += sinfo.get_chunk_size() - (stride % sinfo.get_chunk_size());

  auto& perf_logger = *(get_parent()->get_logger());
  perf_logger.inc(io_counters.read_cnt);
  bufferlist bl;
  // 从上次结束的分片字节位置读取，使用清理专用的缓存提示。
  r = switcher->store->read(
    switcher->ch,
    ghobject_t(
      poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
    pos.data_pos,
    stride, bl,
    ECCommon::scrub_fadvise_flags);
  // 读取失败时在清理结果中标记错误，返回零结束本对象的扫描。
  if (r < 0) {
    dout(20) << __func__ << "  " << poid << " got "
	     << r << " on read, read_error" << dendl;
    o.read_error = true;
    return 0;
  }
  // 只有实际读到的字节参与摘要，空读仅用于确认末尾。
  if (r > 0) {
    pos.data_hash << bl;
  }
  perf_logger.inc(io_counters.read_bytes, r);
  // 按实际读取量推进游标，不能按预期步长越过短读。
  pos.data_pos += r;
  // 读满一轮仍不能确认末尾，要求下轮继续，整倍数大小还需一次空读。
  if (r == (int)stride) {
    return -EINPROGRESS;
  }

  // 插件能处理校验值或需跨区域比对同一分片时保留实算摘要。
  if (sinfo.supports_encode_decode_crcs() || sinfo.get_num_zones() > 1) {
    // We pass the calculated digest here
    // This will be used along with the plugin to verify data consistency,
    // and to compare the copies of a shard in different zones
    o.digest = pos.data_hash.digest();
  }
  else
  {
    // 其余布局使用零占位，后面仍标记摘要字段存在。
    o.digest = 0;
  }

  // 此路径只计算数据摘要，键值摘要使用固定占位值。
  o.digest_present = true;
  o.omap_digest = -1;
  o.omap_digest_present = true;
  return 0;
}

// 由日志按对象和版本查找并移除条目，返回是否找到并撤销。
bool ECBackend::remove_ec_omap_journal_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry) {
  return ec_omap_journal.remove_entry(hoid, entry);
}

// 从尚未裁剪的删除版本中取最早一项，无记录则返回无代次和假。
std::pair<gen_t, bool> ECBackend::omap_get_generation(const hobject_t& hoid) {
  return ec_omap_journal.get_generation(hoid);
}

// 裁剪指定删除版本，后续查询可能转到该对象的下一代次。
void ECBackend::omap_trim_delete_from_journal(const hobject_t &hoid, const version_t version) {
  return ec_omap_journal.trim_delete(hoid, version);
}

// 按起始键合并存储和日志两路记录，向调用者提供同一有序视图。
int ECBackend::omap_iterate (
  ObjectStore::CollectionHandle &c_, ///< [in] collection
  const ghobject_t &oid, ///< [in] object
  const ObjectStore::omap_iter_seek_t &start_from,
  ///^ [in] where the iterator should point to at the beginning
  const OmapIterFunction &f, ///< [in] function to call for each key/value pair
  ObjectStore *store
) {
  // 池不支持键值时直接拒绝，避免将不支持误报为遍历结束。
  if (!get_parent()->get_pool().supports_omap()) {
    return -EOPNOTSUPP;
  }

  // 合并器与盘上遍历共用起点，按调用者的包含或排除规则续读。
  ec_omap::IterateMerger merger(
    ec_omap_journal.get_value_updates(oid.hobj), start_from, std::cref(f));
  // 依次把盘上记录交给合并器，由它处理日志覆盖、删除及提前停止。
  if (const auto result = store->omap_iterate(
        c_, oid, start_from,
        [&merger](std::string_view key, std::string_view value) {
          return merger.on_store_entry(key, value);
        });
      // 底层错误原样返回，不能继续输出剩余日志键。
      result < 0) {
    return result;
  // 正值表示回调要求提前停止，本轮不能再追加日志尾部。
  } else if (result > 0) {
    return 1;
  }
  // 盘上键耗尽后还要处理仅在日志中的尾部键，仍允许回调中途停止。
  return merger.finish() == ObjectStore::omap_iter_ret_t::STOP ? 1 : 0;
}

// 按键读取时先消化日志中已有结论的键，缩小下发到存储的集合。
int ECBackend::omap_get_values(
  ObjectStore::CollectionHandle &c_, ///< [in] collection
  const ghobject_t &oid,              ///< [in] object
  const std::set<std::string> &keys,  ///< [in] keys to get
  std::map<std::string, ceph::buffer::list> *out, ///< [out] returned key/values
  ObjectStore *store
) {
  // 不支持键值的池返回操作不支持，不生成查询结果。
  if (!get_parent()->get_pool().supports_omap()) {
    return -EOPNOTSUPP;
  }

  // 取出本对象的逐键变更和删除区间，逐键结果优先。
  auto [update_map, removed_ranges] = ec_omap_journal.get_value_updates(oid.hobj);
  
  set<string> keys_still_to_get;
  // 每个请求键只选一个来源，防止旧盘上值覆盖新日志值。
  for (auto &key : keys) {
    if (auto it = update_map.find(key);
      it != update_map.end()) {
      // 无值的逐键记录表示已删除，不能再回退到磁盘。
      if (!it->second.value.has_value()) {
        continue;
      }
      // 有值时即使内容为空也直接采用该更新。
      (*out)[key] = *(it->second.value);
    // 没有逐键更新且位于删除范围内的键同样跳过。
    } else if (ec_omap::should_be_removed(removed_ranges, key)) {
      continue;
    } else {
      // 日志不能确定的键才加入盘上查询集合。
      keys_still_to_get.insert(key);
    }
  }
  // 此处未转发底层查询返回码，支持键值时本函数随后返回零。
  store->omap_get_values(c_, oid, keys_still_to_get, out);

  return 0;
}

// 读取最新键值头部，日志中有更新时无需访问存储。
int ECBackend::omap_get_header(
  ObjectStore::CollectionHandle &c_,    ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  ceph::buffer::list *header,      ///< [out] omap header
  const bool allow_eio, ///< [in] don't assert on eio
  ObjectStore *store
) {
  // 先检查池能力，失败时不改写调用者的头部缓冲。
  if (!get_parent()->get_pool().supports_omap()) {
    return -EOPNOTSUPP;
  }

  // 可选值区分未更新与显式写入空头部。
  std::optional<ceph::buffer::list> header_from_journal = ec_omap_journal.get_updated_header(oid.hobj);
  if (header_from_journal) {
    // 日志命中时以新头部替换整个输出。
    *header = *header_from_journal;
    dout(20) << __func__ << ": oid=" << oid
            << " from_journal=true header_size=" << header->length() << dendl;
  } else {
    // 回退前清空旧内容，透传是否允许输入输出错误的选项。
    header->clear();
    // 这里没有把底层返回码传给调用方，后续统一返回零。
    store->omap_get_header(c_, oid, header, allow_eio);
    dout(20) << __func__ << ": oid=" << oid
            << " from_journal=false header_size=" << header->length() << dendl;
  }
  return 0;
}

// 读取完整键值视图，在存储提供的基础上依次应用日志变化。
int ECBackend::omap_get(
  ObjectStore::CollectionHandle &c_,    ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  ceph::buffer::list *header,      ///< [out] omap header
  std::map<std::string, ceph::buffer::list> *out, /// < [out] Key to value map
  ObjectStore *store
) {
  // 缺少池级键值能力时直接返回不支持。
  if (!get_parent()->get_pool().supports_omap()) {
    return -EOPNOTSUPP;
  }

  // Update map takes priority over removed_ranges
  // 分别取得逐键更新、范围删除和可选头部更新。
  auto [update_map, removed_ranges] = ec_omap_journal.get_value_updates(oid.hobj);
  const auto updated_header = ec_omap_journal.get_updated_header(oid.hobj);

  // 完整查询先取得盘上基准，失败时原样返回错误，不能只交付日志增量。
  if (const int r = store->omap_get(c_, oid, header, out);
    r < 0) {
    return r;
  }

  // Update header if present
  // 仅日志中有头部更新时才替换盘上头部。
  if (updated_header) {
    *header = *updated_header;
    dout(20) << __func__ << ": oid=" << oid
            << " updated_header=true header_size=" << header->length() << dendl;
  } else {
    dout(20) << __func__ << ": oid=" << oid
            << " updated_header=false header_size=" << header->length() << dendl;
  }

  // Remove keys in removed_ranges
  // 先清除范围内的旧键，后续单键写入仍可重新建立同名键。
  ec_omap::remove_keys_in_ranges(removed_ranges, out);

  // Apply updates in update_map
  // 按键应用最终状态，区分空值与没有值的删除标记。
  for (const auto &[key, val_opt] : update_map) {
    if (val_opt.value.has_value()) {
      // 写入日志值以覆盖旧值或补入盘上不存在的键。
      (*out)[key] = *(val_opt.value);
    } else {
      // 单键删除使结果中不再保留该键。
      out->erase(key);
    }
  }

  return 0;
}

// 只判断请求键是否存在，无需把值复制到结果集合。
int ECBackend::omap_check_keys(
  ObjectStore::CollectionHandle &c_,    ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  const std::set<std::string> &keys, ///< [in] Keys to check
  std::set<std::string> *out,         ///< [out] Subset of keys defined on oid
  ObjectStore *store
) {
  // 池不提供键值能力时用错误区分不支持与全部未命中。
  if (!get_parent()->get_pool().supports_omap()) {
    return -EOPNOTSUPP;
  }

  // Update map takes priority over removed_ranges
  // 存在性按逐键更新和删除范围判定，头部内容不参与判断。
  auto [update_map, removed_ranges] = ec_omap_journal.get_value_updates(oid.hobj);
  auto updated_header = ec_omap_journal.get_updated_header(oid.hobj);

  // First check keys in update_map and removed_ranges
  set<string> keys_to_check_on_disk;
  // 逐个查询日志，已知删除的键也算判定完毕。
  for (const auto &key : keys) {
    if (auto it = update_map.find(key);
      it != update_map.end()) {
      // 只要有值就视为存在，即使该值长度为零。
      if (it->second.value.has_value()) {
        out->insert(key);
      }
    // 无逐键记录时用范围删除屏蔽盘上旧键。
    } else if (ec_omap::should_be_removed(removed_ranges, key)) {
      continue;
    } else {
      // 日志中没有结论的键才需要存储层确认。
      keys_to_check_on_disk.insert(key);
    }
  }

  // 将盘上命中的键补入结果集合，并向上传递底层检查状态。
  const int r = store->omap_check_keys(c_, oid, keys_to_check_on_disk, out);

  return r;
}

