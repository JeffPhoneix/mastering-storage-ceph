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

#include <iostream>
#include <sstream>

#include "ECBackendL.h"
#include "ECInject.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "ECMsgTypes.h"
#include "ECTypes.h"
#include "ECSwitch.h"

#include "PrimaryLogPG.h"
#include "osd_tracer.h"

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

namespace ECLegacy {

static ostream& _prefix(std::ostream *_dout, ECBackendL *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout) << "ECBackendL ";
}

static ostream& _prefix(std::ostream *_dout, ECBackendL::RecoveryBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout) << "ECBackendL ";
}

// 批次句柄在启动前收集对象，删除请求沿用基类的列表。
struct ECRecoveryHandle : public PGBackend::RecoveryHandle {
  // 启动时逐项复制到恢复表，异步回包不再依赖此列表。
  list<ECBackendL::RecoveryBackend::RecoveryOp> ops;
};

static ostream &operator<<(ostream &lhs, const map<pg_shard_t, bufferlist> &rhs)
{
  lhs << "[";
  for (map<pg_shard_t, bufferlist>::const_iterator i = rhs.begin();
       i != rhs.end();
       ++i) {
    if (i != rhs.begin())
      lhs << ", ";
    lhs << make_pair(i->first, i->second.length());
  }
  return lhs << "]";
}

static ostream &operator<<(ostream &lhs, const map<int, bufferlist> &rhs)
{
  lhs << "[";
  for (map<int, bufferlist>::const_iterator i = rhs.begin();
       i != rhs.end();
       ++i) {
    if (i != rhs.begin())
      lhs << ", ";
    lhs << make_pair(i->first, i->second.length());
  }
  return lhs << "]";
}

ostream &operator<<(ostream &lhs, const ECBackendL::RecoveryBackend::RecoveryOp &rhs)
{
  return lhs << "RecoveryOp("
	     << "hoid=" << rhs.hoid
	     << " v=" << rhs.v
	     << " missing_on=" << rhs.missing_on
	     << " missing_on_shards=" << rhs.missing_on_shards
	     << " recovery_info=" << rhs.recovery_info
	     << " recovery_progress=" << rhs.recovery_progress
	     << " obc refcount=" << rhs.obc.use_count()
	     << " state=" << ECBackendL::RecoveryBackend::RecoveryOp::tostr(rhs.state)
	     << " waiting_on_pushes=" << rhs.waiting_on_pushes
	     << " extent_requested=" << rhs.extent_requested
	     << ")";
}

void ECBackendL::RecoveryBackend::RecoveryOp::dump(Formatter *f) const
{
  f->dump_stream("hoid") << hoid;
  f->dump_stream("v") << v;
  f->dump_stream("missing_on") << missing_on;
  f->dump_stream("missing_on_shards") << missing_on_shards;
  f->dump_stream("recovery_info") << recovery_info;
  f->dump_stream("recovery_progress") << recovery_progress;
  f->dump_stream("state") << tostr(state);
  f->dump_stream("waiting_on_pushes") << waiting_on_pushes;
  f->dump_stream("extent_requested") << extent_requested;
}

// 将共享布局和 PG 监听器接到旧版读、读改写及恢复路径。
ECBackendL::ECBackendL(
  PGBackend::Listener *pg,
  CephContext *cct,
  ErasureCodeInterfaceRef ec_impl,
  uint64_t stripe_width,
  ECSwitch *s)
  : parent(pg), cct(cct), switcher(s),
    // 两条流水线引用同一份条带描述，恢复还复用读流水线和哈希表。
    read_pipeline(cct, ec_impl, this->sinfo, get_parent()->get_eclistener()),
    rmw_pipeline(cct, ec_impl, this->sinfo, get_parent()->get_eclistener(), *this),
    recovery_backend(cct, switcher->coll, ec_impl, this->sinfo, read_pipeline, unstable_hashinfo_registry, get_parent(), this),
    ec_impl(ec_impl),
    sinfo(ec_impl, stripe_width),
    unstable_hashinfo_registry(cct, ec_impl) {
  // 插件的数据块数乘每块字节数必须恰好覆盖逻辑条带。
  ceph_assert((ec_impl->get_data_chunk_count() *
	  ec_impl->get_chunk_size(stripe_width)) == stripe_width);
}

// 让恢复后端创建与后续批量执行匹配的句柄。
PGBackend::RecoveryHandle *ECBackendL::open_recovery_op()
{
  return recovery_backend.open_recovery_op();
}

// 保留插件引用，借用外层后端的集合、布局及在途状态。
ECBackendL::RecoveryBackend::RecoveryBackend(
  CephContext* cct,
  const coll_t &coll,
  ceph::ErasureCodeInterfaceRef ec_impl,
  const ECUtilL::stripe_info_t& sinfo,
  ReadPipeline& read_pipeline,
  UnstableHashInfoRegistry& unstable_hashinfo_registry,
  ECListener* parent,
  ECBackendL* ecbackend)
  : cct(cct),
    coll(coll),
    ec_impl(std::move(ec_impl)),
    sinfo(sinfo),
    read_pipeline(read_pipeline),
    unstable_hashinfo_registry(unstable_hashinfo_registry),
    parent(parent),
    ecbackend(ecbackend) {
}

// 新句柄只负责暂存任务，外层执行完批次后释放它。
PGBackend::RecoveryHandle *ECBackendL::RecoveryBackend::open_recovery_op()
{
  return new ECRecoveryHandle;
}

// 恢复源读取失败时终止该对象本次尝试，并报告有错误的位置。
void ECBackendL::RecoveryBackend::_failed_push(const hobject_t &hoid, ECCommonL::read_result_t &res)
{
  dout(10) << __func__ << ": Read error " << hoid << " r="
	   << res.r << " errors=" << res.errors << dendl;
  dout(10) << __func__ << ": canceling recovery op for obj " << hoid
	   << dendl;
  // 先保存所需版本，删除记录后已不能再从表中取得它。
  ceph_assert(recovery_ops.count(hoid));
  eversion_t v = recovery_ops[hoid].v;
  recovery_ops.erase(hoid);

  set<pg_shard_t> fl;
  // 只报告实际返回错误的来源，不能把所有推送目标都标为坏源。
  for (auto&& i : res.errors) {
    fl.insert(i.first);
  }
  // 由 PG 释放恢复读占用，修正对端缺失记录或进入本地主端错误处理。
  get_parent()->on_failed_pull(fl, hoid, v);
}

// 将一次回调产生的后续工作按对象或目标聚合，待整批处理后分发。
struct RecoveryMessages {
  // 每个对象对应一个逻辑区间及实际读取来源。
  map<hobject_t,
      ECCommonL::read_request_t> recovery_reads;
  // 保存期望解出的编码位置，供回包阶段判断来源是否足够。
  map<hobject_t, set<int>> want_to_read;

  // 将本轮逻辑字节范围、来源子块和属性需求一起登记。
  void recovery_read(
    const hobject_t &hoid, uint64_t off, uint64_t len,
    set<int> &&_want_to_read,
    const map<pg_shard_t, vector<pair<int, int>>> &need,
    bool attrs)
  {
    list<ec_align_t> to_read;
    // 恢复只读一个连续区间，不附加客户端读标志。
    to_read.emplace_back(ec_align_t{off, len, 0});
    // 同批每个对象只能有一个待完成区间。
    ceph_assert(!recovery_reads.count(hoid));
    // 分开保存解码目标和读来源，补读时目标保持不变。
    want_to_read.insert(make_pair(hoid, std::move(_want_to_read)));
    recovery_reads.insert(
      make_pair(
	hoid,
	ECCommonL::read_request_t(
	  to_read,
	  need,
	  attrs)));
  }

  // 按接收位置合并来自不同对象的推送。
  map<pg_shard_t, vector<PushOp> > pushes;
  // 暂存发往主分片的回执，等本地事务完成才发送。
  map<pg_shard_t, vector<PushReplyOp> > push_replies;
  // 同一批收到的分片数据及元数据共同进入该事务。
  ObjectStore::Transaction t;
};

// 接收端先计入回填流量，再核减即将被替换的旧分片。
void ECBackendL::handle_recovery_push(
  const PushOp &op,
  RecoveryMessages *m,
  bool is_repair)
{
  // 仅远端回填期间按每段实际收到的字节增记。
  if (get_parent()->pg_is_remote_backfilling()) {
    // 本地按分片实长记账，逻辑量按数据块数折算，可能含尾部填充。
    get_parent()->pg_add_local_num_bytes(op.data.length());
    get_parent()->pg_add_num_bytes(op.data.length() * get_ec_data_chunk_count());
    dout(10) << __func__ << " " << op.soid
             << " add new actual data by " << op.data.length()
             << " add new num_bytes by " << op.data.length() * get_ec_data_chunk_count()
             << dendl;
  }

  // 此处只构造恢复事务，旧对象尚未被这批写入替换。
  recovery_backend.handle_recovery_push(op, m, is_repair);

  // 非主回填目标只在末段扣一次旧数据，避免每段重复抵扣。
  if (op.after_progress.data_complete &&
     !(get_parent()->pgb_is_primary()) &&
     get_parent()->pg_is_remote_backfilling()) {
    struct stat st;
    // 按最终对象名查询本地旧分片，不计入分段写入的临时对象。
    int r = switcher->store->stat(switcher->ch, ghobject_t(op.soid, ghobject_t::NO_GEN,
                        get_parent()->whoami_shard().shard), &st);
    // 只有成功取得旧长度才能从两套统计中扣除。
    if (r == 0) {
      get_parent()->pg_sub_local_num_bytes(st.st_size);
      // XXX: This can be way overestimated for small objects
      get_parent()->pg_sub_num_bytes(st.st_size * get_ec_data_chunk_count());
      dout(10) << __func__ << " " << op.soid
               << " sub actual data by " << st.st_size
               << " sub num_bytes by " << st.st_size * get_ec_data_chunk_count()
               << dendl;
    }
  }
}

// 把一个推送片段落到对应分片的事务中，同时生成待发送的回执。
void ECBackendL::RecoveryBackend::handle_recovery_push(
  const PushOp &op,
  RecoveryMessages *m,
  bool is_repair)
{
  // 达到空间保护阈值时直接中止，不能继续接收并确认恢复数据。
  if (get_parent()->check_failsafe_full()) {
    dout(10) << __func__ << " Out of space (failsafe) processing push request." << dendl;
    ceph_abort();
  }

  // 首段已经覆盖全对象时可直接写最终对象名。
  bool oneshot = op.before_progress.first && op.after_progress.data_complete;
  ghobject_t tobj;
  if (oneshot) {
    tobj = ghobject_t(op.soid, ghobject_t::NO_GEN,
		      get_parent()->whoami_shard().shard);
  } else {
    // 多段写按对象和版本定位同一个临时对象，直到末段才替换旧数据。
    tobj = ghobject_t(get_parent()->get_temp_recovery_object(op.soid,
							     op.version),
		      ghobject_t::NO_GEN,
		      get_parent()->whoami_shard().shard);
    // 仅首段登记临时对象，便于中断后清理。
    if (op.before_progress.first) {
      dout(10) << __func__ << ": Adding oid "
	       << tobj.hobj << " in the temp collection" << dendl;
      add_temp_obj(tobj.hobj);
    }
  }

  // 首段先移除残留内容再创建，零长度对象也要有属性载体。
  if (op.before_progress.first) {
    m->t.remove(coll, tobj);
    m->t.touch(coll, tobj);
  }

  // 数据范围已经换成分片坐标，不能再除以数据块数。
  if (!op.data_included.empty()) {
    uint64_t start = op.data_included.range_start();
    uint64_t end = op.data_included.range_end();
    // 单段按连续范围写入，负载必须刚好覆盖起止位置之差。
    ceph_assert(op.data.length() == (end - start));

    // 把缓冲区写到分片内的字节偏移，实际提交留给批次分发。
    m->t.write(
      coll,
      tobj,
      start,
      op.data.length(),
      op.data);
  } else {
    // 没有区间时只允许空负载，仍可继续恢复属性。
    ceph_assert(op.data.length() == 0);
  }

  // 首段必须包含对象信息属性，并把其余属性一并写入。
  if (op.before_progress.first) {
    ceph_assert(op.attrset.count(string("_")));
    m->t.setattrs(
      coll,
      tobj,
      op.attrset);
  }

  // 多段恢复只在末段把临时对象转为正式对象。
  if (op.after_progress.data_complete && !oneshot) {
    dout(10) << __func__ << ": Removing oid "
	     << tobj.hobj << " from the temp collection" << dendl;
    // 先撤销跟踪，再在同一事务内删除旧目标并改名。
    clear_temp_obj(tobj.hobj);
    m->t.remove(coll, ghobject_t(
	op.soid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
    m->t.collection_move_rename(
      coll, tobj,
      coll, ghobject_t(
	op.soid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  }
  // 只有末段才把本地恢复完成所需的 PG 更新并入本批事务。
  if (op.after_progress.data_complete) {
    // 主端也可能是缺失目标，此时使用在途记录持有的上下文。
    if ((get_parent()->pgb_is_primary())) {
      ceph_assert(recovery_ops.count(op.soid));
      ceph_assert(recovery_ops[op.soid].obc);
      // 本地或推送任一标明修复，就按对象增加一次修复计数。
      if (get_parent()->pg_is_repair() || is_repair)
        get_parent()->inc_osd_stat_repaired();
      // 传入当前事务和非删除标志，使主端本地恢复与数据写共同生效。
      get_parent()->on_local_recover(
	op.soid,
	op.recovery_info,
	recovery_ops[op.soid].obc,
	false,
	&m->t);
    } else {
      // If primary told us this is a repair, bump osd_stat_t::num_objects_repaired
      // 副本依靠主端随推送传来的修复标志记账。
      if (is_repair)
        get_parent()->inc_osd_stat_repaired();
      // 副本不持有主端的恢复上下文，用推送携带的恢复信息更新本地状态。
      get_parent()->on_local_recover(
	op.soid,
	op.recovery_info,
	ObjectContextRef(),
	false,
	&m->t);
    }
  }
  // 每段都需要回执，主端据对象名和消息来源推进等待集合。
  m->push_replies[get_parent()->primary_shard()].push_back(PushReplyOp());
  m->push_replies[get_parent()->primary_shard()].back().soid = op.soid;
}

// 主端逐个核销目标分片对本轮推送的确认。
void ECBackendL::RecoveryBackend::handle_recovery_push_reply(
  const PushReplyOp &op,
  pg_shard_t from,
  RecoveryMessages *m)
{
  // 已完成或取消的对象没有在途状态，直接丢弃其回执。
  if (!recovery_ops.count(op.soid))
    return;
  RecoveryOp &rop = recovery_ops[op.soid];
  // 回执只按对象和来源匹配，来源必须仍在本轮等待集合中。
  ceph_assert(rop.waiting_on_pushes.count(from));
  rop.waiting_on_pushes.erase(from);
  // 每次确认后重查等待集合，最后一份才能触发后续读或完成。
  continue_recovery_op(rop, m);
}

// 将物理来源转为插件使用的编号，重建所有缺失位置并补齐首段元数据。
void ECBackendL::RecoveryBackend::handle_recovery_read_complete(
  const hobject_t &hoid,
  boost::tuple<uint64_t, uint64_t, map<pg_shard_t, bufferlist> > &to_read,
  std::optional<map<string, bufferlist, less<>> > attrs,
  RecoveryMessages *m)
{
  dout(10) << __func__ << ": returned " << hoid << " "
	   << "(" << to_read.get<0>()
	   << ", " << to_read.get<1>()
	   << ", " << to_read.get<2>()
	   << ")"
	   << dendl;
  // 完成器已排除取消的对象，上轮解码缓冲也应已移交。
  ceph_assert(recovery_ops.count(hoid));
  RecoveryBackend::RecoveryOp &op = recovery_ops[hoid];
  ceph_assert(op.returned_data.empty());
  map<int, bufferlist*> target;
  // 每个缺失编号只预留一个输出，即使有多个接收位置。
  for (set<shard_id_t>::iterator i = op.missing_on_shards.begin();
       i != op.missing_on_shards.end();
       ++i) {
    int s = static_cast<int>(*i);
    // 让插件直接写入状态机稍后组装推送时使用的缓冲区。
    target[s] = &(op.returned_data[s]);
  }
  map<int, bufferlist> from;
  // 从按来源位置索引的读结果移交数据，解码只关心编码编号。
  for(map<pg_shard_t, bufferlist>::iterator i = to_read.get<2>().begin();
      i != to_read.get<2>().end();
      ++i) {
    int s = static_cast<int>(i->first.shard);
    from[s] = std::move(i->second);
  }
  dout(10) << __func__ << ": " << from << dendl;
  int r;
  // 可解码性已在汇总回包时确认，这里要求实际重建成功。
  r = ECUtilL::decode(sinfo, ec_impl, from, target);
  ceph_assert(r == 0);
  // 仅请求过属性的轮次更新整份原始属性，后续段继续复用。
  if (attrs) {
    op.xattrs.swap(*attrs);

    // 本地缺少上下文时从远端属性重建，避免缓存长期占用整份网络消息。
    if (!op.obc) {
      // attrs only reference the origin bufferlist (decode from
      // ECSubReadReply message) whose size is much greater than attrs
      // in recovery. If obc cache it (get_obc maybe cache the attr),
      // this causes the whole origin bufferlist would not be free
      // until obc is evicted from obc cache. So rebuild the
      // bufferlist before cache it.
      // 逐项重建小缓冲区以脱离原始回包的底层存储。
      for (map<string, bufferlist>::iterator it = op.xattrs.begin();
           it != op.xattrs.end();
           ++it) {
        it->second.rebuild();
      }
      // Need to remove ECUtilL::get_hinfo_key() since it should not leak out
      // of the backend (see bug #12983)
      // 只过滤交给 PG 的副本，原始哈希属性仍要随首段推送。
      map<string, bufferlist, less<>> sanitized_attrs(op.xattrs);
      sanitized_attrs.erase(ECUtilL::get_hinfo_key());
      // 根据对象属性恢复上下文，取得此前未知的逻辑长度和对象信息。
      op.obc = get_parent()->get_obc(hoid, sanitized_attrs);
      ceph_assert(op.obc);
      op.recovery_info.size = op.obc->obs.oi.size;
      op.recovery_info.oi = op.obc->obs.oi;
    }

    // 按插件总块数初始化哈希记录，空对象可直接沿用初值。
    ECUtilL::HashInfo hinfo(ec_impl->get_chunk_count());
    // 非空对象必须携带可解码的内部哈希属性。
    if (op.obc->obs.oi.size > 0) {
      ceph_assert(op.xattrs.count(ECUtilL::get_hinfo_key()));
      auto bp = op.xattrs[ECUtilL::get_hinfo_key()].cbegin();
      decode(hinfo, bp);
    }
    // 优先复用表内仍被引用的记录，避免覆盖在途写的哈希状态。
    op.hinfo = unstable_hashinfo_registry.maybe_put_hash_info(hoid, std::move(hinfo));
  }
  // 进入组装推送阶段前必须已有属性和对象上下文。
  ceph_assert(op.xattrs.size());
  ceph_assert(op.obc);
  // 在当前回调批次中继续生成推送，暂不逐对象发送。
  continue_recovery_op(op, m);
}

// 持有尚未发送的恢复回执，等待存储事务应用和提交两侧完成。
struct SendPushReplies : public Context {
  // 通过所属 PG 发送消息，外层包装回调负责保持 PG 引用。
  PGBackend::Listener *l;
  // 保存组装回执时的映射版本，延迟发送时沿用该版本。
  epoch_t epoch;
  // 按目标 OSD 保管消息引用，发送后清空。
  map<int, MOSDPGPushReply*> replies;
  // 从分发阶段接管整批回执，防止事务排队后局部容器失效。
  SendPushReplies(
    PGBackend::Listener *l,
    epoch_t epoch,
    map<int, MOSDPGPushReply*> &in) : l(l), epoch(epoch) {
    replies.swap(in);
  }
  // 完成时将各目标的回执转换成集群批量发送格式。
  void finish(int) override {
    std::vector<std::pair<int, Message*>> messages;
    messages.reserve(replies.size());
    // 逐个保留目标编号与消息的对应关系。
    for (map<int, MOSDPGPushReply*>::iterator i = replies.begin();
	 i != replies.end();
	 ++i) {
      messages.push_back(std::make_pair(i->first, i->second));
    }
    // 非空批次一次交给 PG，之后不再由析构函数释放这些消息。
    if (!messages.empty()) {
      l->send_message_osd_cluster(messages, epoch);
    }
    replies.clear();
  }
  // 如果 PG 重置导致回调未执行，逐条归还仍在手中的消息引用。
  ~SendPushReplies() override {
    for (map<int, MOSDPGPushReply*>::iterator i = replies.begin();
	 i != replies.end();
	 ++i) {
      i->second->put();
    }
    replies.clear();
  }
};

// 一个读批次共用此完成器，逐对象重建后统一发送后续消息。
struct RecoveryReadCompleter : ECCommonL::ReadCompleter {
  // 绑定发起本轮读的恢复后端，以便回查对象是否仍有效。
  RecoveryReadCompleter(ECBackendL::RecoveryBackend& backend)
    : backend(backend) {}

  // 只为仍在恢复且读取无误的对象解码本轮唯一区间。
  void finish_single_request(
    const hobject_t &hoid,
    ECCommonL::read_result_t &res,
    list<ec_align_t>,
    set<int> wanted_to_read) override
  {
    // The op may have been cancelled (e.g. by pool-migration cleanup) while its
    // recovery read was in flight; both paths below assume the op still exists.
    // 取消可能先于读回包到达，此时不能重新建立恢复记录。
    if (!backend.recovery_ops.count(hoid)) {
      return;
    }
    // 汇总状态和残留的分片错误都要检查，任一异常均结束本次尝试。
    if (!(res.r == 0 && res.errors.empty())) {
      backend._failed_push(hoid, res);
      return;
    }
    // 恢复每轮只登记一个区间，连同可选首段属性一起交给状态机。
    ceph_assert(res.returned.size() == 1);
    backend.handle_recovery_read_complete(
      hoid,
      res.returned.back(),
      res.attrs,
      &rm);
  }

  // 逐对象回调只积累推送，整批读结束时再按原优先级统一分发。
  void finish(int priority) && override
  {
    backend.dispatch_recovery_messages(rm, priority);
  }

  // 借用恢复表所属后端，避免复制对象的在途状态。
  ECBackendL::RecoveryBackend& backend;
  // 保存本批各对象产生的推送或后续读。
  RecoveryMessages rm;
};

// 经典 OSD 把应答发送绑定到本地恢复事务的完成点。
void ECBackendL::ECRecoveryBackend::commit_txn_send_replies(
  ceph::os::Transaction&& txn,
  std::map<int, MOSDPGPushReply*> replies)
{
  // 应用和提交两侧共享完成回调，二者都结束后才可发送。
  txn.register_on_complete(
      // 异步回调在 PG 锁下复查重置版本，过期时销毁待发送的应答。
      get_parent()->bless_context(
        new SendPushReplies(
          get_parent(),
          get_osdmap_epoch(),
          replies)));
  // 入队即移交事务，主端仍须等待回执。
  get_parent()->queue_transaction(std::move(txn));
}

// 将状态机产生的推送、受事务约束的回执和下一轮读分别分发。
void ECBackendL::RecoveryBackend::dispatch_recovery_messages(RecoveryMessages &m, int priority)
{
  // 每个目标位置打包一条推送消息，取走后从批次删除。
  for (map<pg_shard_t, vector<PushOp> >::iterator i = m.pushes.begin();
       i != m.pushes.end();
       m.pushes.erase(i++)) {
    MOSDPGPush *msg = new MOSDPGPush();
    msg->set_priority(priority);
    // 当前映射版本与最近重置版本分别标识发送时点和接收下界。
    msg->map_epoch = get_parent()->pgb_get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    msg->from = get_parent()->whoami_shard();
    // 目标 PG 使用接收方的分片号，消息来源保留本地完整位置。
    msg->pgid = spg_t(get_parent()->get_info().pgid.pgid, i->first.shard);
    // 转移全部推送后再按实际负载计算调度成本。
    msg->pushes.swap(i->second);
    msg->compute_cost(cct);
    // 将主端修复状态传给副本，供末段记账。
    msg->is_repair = get_parent()->pg_is_repair();
    std::vector wrapped_msg {
      std::make_pair(i->first.osd, static_cast<Message*>(msg))
    };
    // 推送直接交给集群发送，确认由接收端事务完成后另行返回。
    get_parent()->send_message_osd_cluster(wrapped_msg, msg->map_epoch);
  }
  map<int, MOSDPGPushReply*> replies;
  // 将本地接收产生的逐对象回执按主分片聚合。
  for (map<pg_shard_t, vector<PushReplyOp> >::iterator i =
	 m.push_replies.begin();
       i != m.push_replies.end();
       m.push_replies.erase(i++)) {
    MOSDPGPushReply *msg = new MOSDPGPushReply();
    msg->set_priority(priority);
    // 回执同样携带映射边界和接收数据的分片身份。
    msg->map_epoch = get_parent()->pgb_get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    msg->from = get_parent()->whoami_shard();
    msg->pgid = spg_t(get_parent()->get_info().pgid.pgid, i->first.shard);
    // 移交回执向量并计算成本，按目标 OSD 留待事务完成后发送。
    msg->replies.swap(i->second);
    msg->compute_cost(cct);
    replies.insert(make_pair(i->first.osd, msg));
  }

// 有回执时才连同本地事务交给具体后端，避免提前确认。
#if 1
  if (!replies.empty()) {
    commit_txn_send_replies(std::move(m.t), std::move(replies));
  }
#endif

  // 只有推送或应答的批次无需新建读编号。
  if (m.recovery_reads.empty())
    return;
  // 禁用冗余读并开启恢复选源，后续由专用完成器逐对象接手。
  read_pipeline.start_read_op(
    priority,
    m.want_to_read,
    m.recovery_reads,
    OpRequestRef(),
    false,
    true,
    std::make_unique<RecoveryReadCompleter>(*this));
}

// 让单个对象推进至下一次等待，或在收齐末段回执后退出恢复表。
void ECBackendL::RecoveryBackend::continue_recovery_op(
  RecoveryBackend::RecoveryOp &op,
  RecoveryMessages *m)
{
  dout(10) << __func__ << ": continuing " << op << dendl;
  using RecoveryOp = RecoveryBackend::RecoveryOp;
  // 只有一段写完且还有剩余数据时才在本次调用内循环到下一段。
  while (1) {
    switch (op.state) {
    case RecoveryOp::IDLE: {
      // start read
      // 在收集读请求前先记为等待读取，已完成的数据不能再次发起读。
      op.state = RecoveryOp::READING;
      ceph_assert(!op.recovery_progress.data_complete);
      // 本轮要重建的编号来自缺失目标，读起点沿用上轮逻辑进度。
      set<int> want(op.missing_on_shards.begin(), op.missing_on_shards.end());
      uint64_t from = op.recovery_progress.data_recovered_to;
      /* When beginning recovery, the OI may not be known. As such the object
       * size is not known. For the first read, attempt to read the default
       * size.  If this is larger than the object sizes, then the OSD will
       * return truncated reads.  If the object size is known, then attempt
       * correctly sized reads, capped at recovery chunk size.
       * (Ref: ECCommon.cc -> ECCommon::RecoveryBackend::continue_recovery_op())
       */
      // 首轮未知对象大小时先请求按条带对齐的恢复段长。
      uint64_t amount = get_recovery_chunk_size();
      // 有上下文时将请求限制在对象剩余逻辑字节内。
      if (op.obc) {
        uint64_t remaining = op.obc->obs.oi.size - from;
        amount = std::min(remaining, amount);
      }

      // 已有对象上下文的首段从本地取得哈希信息，不再向远端请求属性。
      if (op.recovery_progress.first && op.obc) {
        // 查不到磁盘对象也允许查询共享记录，其他存储错误不进入解析。
        if (auto [r, attrs, size] = ecbackend->get_attrs_n_size_from_disk(op.hoid);
	    r >= 0 || r == -ENOENT) {
          // 未命中共享表且没有哈希属性时，只有分片长度为零才允许新建记录。
          op.hinfo = unstable_hashinfo_registry.get_hash_info(op.hoid, false, attrs, size);
        } else {
          derr << __func__ << ": can't stat-or-getattr on " << op.hoid << dendl;
	}
	// 缺少可信哈希信息时按本地来源失败结束，不能推送不一致的属性。
	if (!op.hinfo) {
          derr << __func__ << ": " << op.hoid << " has inconsistent hinfo"
               << dendl;
          ceph_assert(recovery_ops.count(op.hoid));
          // op is the entry erased below: copy what on_failed_pull() needs.
          // 删除表项会使当前引用失效，先复制通知 PG 所需的对象名和版本。
          const hobject_t hoid = op.hoid;
          eversion_t v = recovery_ops[hoid].v;
          recovery_ops.erase(hoid);
	  // TODO: not in crimson yet
          // 将本地位置列为出错来源，让 PG 进入主端错误处理路径。
          get_parent()->on_failed_pull({get_parent()->whoami_shard()},
                                       hoid, v);
          return;
        }
	// 上层缓存不含内部键，发送前将共享哈希信息编码回属性集。
	op.xattrs = op.obc->attr_cache;
	encode(*(op.hinfo), op.xattrs[ECUtilL::get_hinfo_key()]);
      }

      map<pg_shard_t, vector<pair<int, int>>> to_read;
      // 允许选用额外恢复来源，按插件给出的最小子块方案读取。
      int r = read_pipeline.get_min_avail_to_read_shards(
	op.hoid, want, true, false, &to_read);
      // 已启动的恢复后来失去足够来源时取消拉取，首段缺源违反此处前提。
      if (r != 0) {
	// we must have lost a recovery source
	ceph_assert(!op.recovery_progress.first);
	dout(10) << __func__ << ": canceling recovery op for obj " << op.hoid
		 << dendl;
	// in crimson
	// PG 先解除恢复占用并唤醒等待者，再丢弃本地状态。
	get_parent()->cancel_pull(op.hoid);
	recovery_ops.erase(op.hoid);
	return;
      }
      // 只把本段加入批次，首段且没有本地上下文时才附带属性请求。
      m->recovery_read(
	op.hoid,
	op.recovery_progress.data_recovered_to,
	amount,
	std::move(want),
	to_read,
	op.recovery_progress.first && !op.obc);
      // 记下请求的逻辑范围，解码返回后还要按实际对象大小修正末段。
      op.extent_requested = make_pair(
	from,
	amount);
      dout(10) << __func__ << ": IDLE return " << op << dendl;
      return;
    }
    // 读完成器已经填好解码结果，此时可为各目标生成推送。
    case RecoveryOp::READING: {
      // read completed, start write
      ceph_assert(op.xattrs.size());
      ceph_assert(op.returned_data.size());
      // 转入等待写确认阶段，用旧进度的副本计算本轮结束位置。
      op.state = RecoveryOp::WRITING;
      ObjectRecoveryProgress after_progress = op.recovery_progress;
      // 先按请求的逻辑字节数前移，首段标志仅在旧进度中保留。
      after_progress.data_recovered_to += op.extent_requested.second;
      after_progress.first = false;
      // 到达或越过对象尾部时改用补齐后的条带边界，包含空对象情形。
      if (after_progress.data_recovered_to >= op.obc->obs.oi.size) {
	after_progress.data_recovered_to =
	  sinfo.logical_to_next_stripe_offset(
	    op.obc->obs.oi.size);
	after_progress.data_complete = true;
      }
      // 遍历全部物理目标，同一编码位置可向多个 OSD 推送相同内容。
      for (set<pg_shard_t>::iterator mi = op.missing_on.begin();
	   mi != op.missing_on.end();
	   ++mi) {
	// 每个接收方都必须能按其分片号取到已解出的块。
	ceph_assert(op.returned_data.count(static_cast<int>(mi->shard)));
	m->pushes[*mi].push_back(PushOp());
	PushOp &pop = m->pushes[*mi].back();
	// 将对象版本和对应分片负载绑定到本次推送。
	pop.soid = op.hoid;
	pop.version = op.v;
	pop.data = op.returned_data[static_cast<int>(mi->shard)];
	dout(10) << __func__ << ": before_progress=" << op.recovery_progress
		 << ", after_progress=" << after_progress
		 << ", pop.data.length()=" << pop.data.length()
		 << ", size=" << op.obc->obs.oi.size << dendl;
	// 用两次逻辑进度之差换算单分片字节数，核对实际解码长度。
	ceph_assert(
	  pop.data.length() ==
	  sinfo.aligned_logical_offset_to_chunk_offset(
	    after_progress.data_recovered_to -
	    op.recovery_progress.data_recovered_to)
	  );
	// 空负载不插入零长区间，非空负载的起点也要换成分片坐标。
	if (pop.data.length())
	  pop.data_included.insert(
	    sinfo.aligned_logical_offset_to_chunk_offset(
	      op.recovery_progress.data_recovered_to),
	    pop.data.length()
	    );
	// 只有首段携带完整属性，后续段沿用接收端已写入的属性。
	if (op.recovery_progress.first) {
	  pop.attrset = op.xattrs;
	}
	// 传递前后两份逻辑进度，供接收方判断是否建临时对象或执行改名。
	pop.recovery_info = op.recovery_info;
	pop.before_progress = op.recovery_progress;
	pop.after_progress = after_progress;
	// 本地主分片走本地恢复通知，只有其他位置需要登记对端恢复。
	if (*mi != get_parent()->primary_shard())
	  // already in crimson -- junction point with PeeringState
	  get_parent()->begin_peer_recover(
	    *mi,
	    op.hoid);
      }
      // 推送已持有数据引用，可以释放本轮按编号索引的缓冲区。
      op.returned_data.clear();
      // 每轮都要等所有位置确认，已更新的进度只描述本轮推送范围。
      op.waiting_on_pushes = op.missing_on;
      op.recovery_progress = after_progress;
      dout(10) << __func__ << ": READING return " << op << dendl;
      return;
    }
    // 任一推送应答都可重入此处，尚有目标未答时保留写等待状态。
    case RecoveryOp::WRITING: {
      // 收齐当前段回执后才允许读取下一段或报告完成。
      if (op.waiting_on_pushes.empty()) {
	// 末段标志与空等待集合同时成立才是全局完成点。
	if (op.recovery_progress.data_complete) {
	  op.state = RecoveryOp::COMPLETE;
	  // 逐个结算本次恢复覆盖的非主目标。
	  for (set<pg_shard_t>::iterator i = op.missing_on.begin();
	       i != op.missing_on.end();
	       ++i) {
	    // 主端自身已在接收末段时把本地恢复并入事务。
	    if (*i != get_parent()->primary_shard()) {
	      dout(10) << __func__ << ": on_peer_recover on " << *i
		       << ", obj " << op.hoid << dendl;
	      // 通知 PG 该对端已经取得完整对象版本。
	      get_parent()->on_peer_recover(
		*i,
		op.hoid,
		op.recovery_info);
	    }
	  }
	  // 恢复量按一个对象的逻辑大小统计，不按目标数或填充后大小累加。
	  object_stat_sum_t stat;
	  stat.num_bytes_recovered = op.recovery_info.size;
	  stat.num_keys_recovered = 0; // ??? op ... omap_entries.size(); ?
	  stat.num_objects_recovered = 1;
	  // TODO: not in crimson yet
	  // 修复模式另外累计一个已修复对象。
	  if (get_parent()->pg_is_repair())
	    stat.num_objects_repaired = 1;
	  // pg_recovery.cc in crimson has it
	  // 由 PG 结算恢复量并释放恢复读占用，随后移除后端记录。
	  get_parent()->on_global_recover(op.hoid, stat, false);
	  dout(10) << __func__ << ": WRITING return " << op << dendl;
	  // 表项删除后不能再使用当前对象引用。
	  recovery_ops.erase(op.hoid);
	  return;
	} else {
	  // 非末段回到空闲态，直接从刚确认的位置规划下一段。
	  op.state = RecoveryOp::IDLE;
	  dout(10) << __func__ << ": WRITING continue " << op << dendl;
	  continue;
	}
      }
      // 尚有未确认位置，等待后续回执再次驱动状态机。
      return;
    }
    // should never be called once complete
    // 完成状态只在删除前短暂存在，不应作为新的推进起点。
    case RecoveryOp::COMPLETE:
    default: {
      ceph_abort();
    };
    }
  }
}

// 消费旧版句柄，分别交出数据恢复和删除恢复任务。
void ECBackendL::run_recovery_op(
  PGBackend::RecoveryHandle *_h,
  int priority)
{
  // 句柄必须来自同一实现的批次创建入口。
  ceph_assert(_h);
  ECRecoveryHandle &h = static_cast<ECRecoveryHandle&>(*_h);
  // 先启动分片重建，再由通用后端发送同批删除请求。
  recovery_backend.run_recovery_op(h, priority);
  switcher->send_recovery_deletes(priority, h.deletes);
  // 在途对象已另存于恢复表，句柄可以立即释放。
  delete _h;
}

// 将暂存对象转成可由回包查找的在途记录。
void ECBackendL::RecoveryBackend::run_recovery_op(
  ECRecoveryHandle &h,
  int priority)
{
  RecoveryMessages m;
  // 每个对象先独立推进，所有首轮请求共用本地消息批次。
  for (list<RecoveryOp>::iterator i = h.ops.begin();
       i != h.ops.end();
       ++i) {
    dout(10) << __func__ << ": starting " << *i << dendl;
    // 同一对象同时只能有一条恢复记录。
    ceph_assert(!recovery_ops.count(i->hoid));
    RecoveryOp &op = recovery_ops.insert(make_pair(i->hoid, *i)).first->second;
    // 状态机可能因本地属性错误删除刚插入的记录。
    continue_recovery_op(op, &m);
  }
  // 按批次优先级统一启动已收集的读。
  dispatch_recovery_messages(m, priority);
}

// 外层保留 PGBackend 的调用约定，交给恢复后端填充句柄。
int ECBackendL::recover_object(
  const hobject_t &hoid,
  eversion_t v,
  ObjectContextRef head,
  ObjectContextRef obc,
  PGBackend::RecoveryHandle *_h)
{
  return recovery_backend.recover_object(hoid, v, head, obc, _h);
}

// 从目标版本、快照信息和各分片缺失记录构造待启动任务。
int ECBackendL::RecoveryBackend::recover_object(
  const hobject_t &hoid,
  eversion_t v,
  ObjectContextRef head,
  ObjectContextRef obc,
  PGBackend::RecoveryHandle *_h)
{
  // 取得本批旧版任务列表，为这个对象追加空闲记录。
  ECRecoveryHandle *h = static_cast<ECRecoveryHandle*>(_h);
  h->ops.push_back(RecoveryOp());
  // 分别保存本地跟踪字段和将随推送传出的对象版本信息。
  h->ops.back().v = v;
  h->ops.back().hoid = hoid;
  h->ops.back().obc = obc;
  h->ops.back().recovery_info.soid = hoid;
  h->ops.back().recovery_info.version = v;
  // 已有上下文时可立即确定逻辑大小，否则等首次读取属性。
  if (obc) {
    h->ops.back().recovery_info.size = obc->obs.oi.size;
    h->ops.back().recovery_info.oi = obc->obs.oi;
  }
  // 快照对象需要携带快照集合，优先使用自身上下文。
  if (hoid.is_snap()) {
    if (obc) {
      ceph_assert(obc->ssc);
      h->ops.back().recovery_info.ss = obc->ssc->snapset;
    // 本地缺少快照对象时可从头对象取得同一快照集合。
    } else if (head) {
      ceph_assert(head->ssc);
      h->ops.back().recovery_info.ss = head->ssc->snapset;
    } else {
      // 两个上下文均缺失时无法构造快照恢复信息。
      ceph_abort_msg("neither obc nor head set for a snap object");
    }
  }
  // 旧版无需另行拉取对象映射键值，初始化时即标记该部分完成。
  h->ops.back().recovery_progress.omap_complete = true;
  // 目标搜索覆盖服务、恢复及回填成员，不能只看当前服务集合。
  for (set<pg_shard_t>::const_iterator i =
	 get_parent()->get_acting_recovery_backfill_shards().begin();
       i != get_parent()->get_acting_recovery_backfill_shards().end();
       ++i) {
    dout(10) << "checking " << *i << dendl;
    // 只加入缺失该对象的位置，发送用完整位置，解码用去重编号。
    if (get_parent()->get_shard_missing(*i).is_missing(hoid)) {
      h->ops.back().missing_on.insert(*i);
      h->ops.back().missing_on_shards.insert(i->shard);
    }
  }
  dout(10) << __func__ << ": built op " << h->ops.back() << dendl;
  // 返回成功仅表示已加入批次，真正调度在执行句柄时发生。
  return 0;
}

// 未激活时不提前接收旧版分片读写和推送。
bool ECBackendL::can_handle_while_inactive(
  OpRequestRef _op)
{
  return false;
}

// 根据消息类型分派分片请求、回包和恢复推送，返回是否接管。
bool ECBackendL::_handle_message(
  OpRequestRef _op)
{
  dout(10) << __func__ << ": " << *_op->get_req() << dendl;
  // 由原消息优先级决定后续恢复批次的调度优先级。
  int priority = _op->get_req()->get_priority();
  switch (_op->get_req()->get_type()) {
  // 远端分片写需要移出消息携带的事务。
  case MSG_OSD_EC_WRITE: {
    // NOTE: this is non-const because handle_sub_write modifies the embedded
    // ObjectStore::Transaction in place (and then std::move's it).  It does
    // not conflict with ECSubWrite's operator<<.
    MOSDECSubOpWrite *op = static_cast<MOSDECSubOpWrite*>(
      _op->get_nonconst_req());
    // 副本写与校验区间重叠时尝试抢占校验，此处不使用返回值阻塞子写。
    parent->maybe_preempt_replica_scrub(op->op.soid);
    // 复用本地子写入口，等存储提交回调再向主端确认。
    handle_sub_write(op->op.from, _op, op->op, _op->pg_trace, *get_parent()->get_eclistener());
    return true;
  }
  // 主端按消息所带的分片身份和事务编号汇总写确认。
  case MSG_OSD_EC_WRITE_REPLY: {
    const MOSDECSubOpWriteReply *op = static_cast<const MOSDECSubOpWriteReply*>(
      _op->get_req());
    handle_sub_write_reply(op->op.from, op->op, _op->pg_trace);
    return true;
  }
  // 收到分片读后就地组装返回数据及逐对象错误。
  case MSG_OSD_EC_READ: {
    auto op = _op->get_req<MOSDECSubOpRead>();
    MOSDECSubOpReadReply *reply = new MOSDECSubOpReadReply;
    // 回包指向主端，并携带当前映射和区间起始版本。
    reply->pgid = get_parent()->primary_spg_t();
    reply->map_epoch = switcher->get_osdmap_epoch();
    reply->min_epoch = get_parent()->get_interval_start_epoch();
    // 本地读取结束后沿请求连接送回数据或错误。
    handle_sub_read(op->op.from, op->op, &(reply->op), _op->pg_trace);
    reply->trace = _op->pg_trace;
    get_parent()->send_message_osd_cluster(
      reply, _op->get_req()->get_connection());
    return true;
  }
  // 读回包的数据所有权将转给按编号跟踪的请求。
  case MSG_OSD_EC_READ_REPLY: {
    // NOTE: this is non-const because handle_sub_read_reply steals resulting
    // buffers.  It does not conflict with ECSubReadReply operator<<.
    MOSDECSubOpReadReply *op = static_cast<MOSDECSubOpReadReply*>(
      _op->get_nonconst_req());
    // 统一汇总客户读与恢复读，由各自完成器决定如何使用结果。
    handle_sub_read_reply(op->op.from, op->op, _op->pg_trace);
    // dispatch_recovery_messages() in the case of recovery_reads
    // is called via the `on_complete` callback
    return true;
  }
  // 接收同一消息内的多项推送，共用一笔本地事务。
  case MSG_OSD_PG_PUSH: {
    auto op = _op->get_req<MOSDPGPush>();
    RecoveryMessages rm;
    // 逐项加入分片数据与恢复记录，沿用发送方修复标志。
    for (vector<PushOp>::const_iterator i = op->pushes.begin();
	 i != op->pushes.end();
	 ++i) {
      handle_recovery_push(*i, &rm, op->is_repair);
    }
    // 统一提交恢复事务，完成前不发回执。
    recovery_backend.dispatch_recovery_messages(rm, priority);
    return true;
  }
  // 主端收到批量确认后逐对象决定是否还有下一段。
  case MSG_OSD_PG_PUSH_REPLY: {
    const MOSDPGPushReply *op = static_cast<const MOSDPGPushReply *>(
      _op->get_req());
    RecoveryMessages rm;
    // 消息中的每一项都来自同一位置，分别从对象等待集合移除。
    for (vector<PushReplyOp>::const_iterator i = op->replies.begin();
	 i != op->replies.end();
	 ++i) {
      recovery_backend.handle_recovery_push_reply(*i, op->from, &rm);
    }
    // 将本批确认触发的新读放在一起发出。
    recovery_backend.dispatch_recovery_messages(rm, priority);
    return true;
  }
  // 未识别的消息交回上层继续分派。
  default:
    return false;
  }
  return false;
}

// 本地提交回调保留本次子写的编号和版本快照，供异步确认使用。
struct SubWriteCommitted : public Context {
  // 回到发起排队的后端处理确认，外层包装负责检查 PG 是否重置。
  ECBackendL *pg;
  // 可选请求引用使原请求存活至提交事件记录完毕。
  OpRequestRef msg;
  // 主端用此编号关联同一逻辑写的多份确认。
  ceph_tid_t tid;
  // 记录本次操作版本，回执中的完整进度另取下面的快照。
  eversion_t version;
  // 保存排队前的完整版本，避免把之后推进的版本误报为已落盘。
  eversion_t last_complete;
  // 保留子写追踪上下文以衔接确认事件。
  const ZTracer::Trace trace;
  // 在事务移交存储前捕获回调所需的请求和版本信息。
  SubWriteCommitted(
    ECBackendL *pg,
    OpRequestRef msg,
    ceph_tid_t tid,
    eversion_t version,
    eversion_t last_complete,
    const ZTracer::Trace &trace)
    : pg(pg), msg(msg), tid(tid),
      version(version), last_complete(last_complete), trace(trace) {}
  // 存储提交后才触发本地确认或远端回包。
  void finish(int) override {
    if (msg)
      msg->mark_event("sub_op_committed");
    pg->sub_write_committed(tid, version, last_complete, trace);
  }
};
// 把一次提交同时报告为已应用和已提交，按角色选择交付方式。
void ECBackendL::sub_write_committed(
  ceph_tid_t tid, eversion_t version, eversion_t last_complete,
  const ZTracer::Trace &trace) {
  // 主端自己的分片直接走同一个确认汇总入口。
  if (get_parent()->pgb_is_primary()) {
    ECSubWriteReply reply;
    reply.tid = tid;
    // 传回排队时捕获的完整版本，同时核销两类等待。
    reply.last_complete = last_complete;
    reply.committed = true;
    reply.applied = true;
    reply.from = get_parent()->whoami_shard();
    // 本地确认也以完整分片位置记账，无需绕经网络。
    handle_sub_write_reply(
      get_parent()->whoami_shard(),
      reply, trace);
  } else {
    // 副本先推进自身磁盘完整版本，再把该边界报告给主端。
    get_parent()->update_last_complete_ondisk(last_complete);
    MOSDECSubOpWriteReply *r = new MOSDECSubOpWriteReply;
    // 用当前主分片和区间版本构造回包地址及有效范围。
    r->pgid = get_parent()->primary_spg_t();
    r->map_epoch = switcher->get_osdmap_epoch();
    r->min_epoch = get_parent()->get_interval_start_epoch();
    // 使用原事务编号关联确认，两个标志允许主端分别更新等待集合。
    r->op.tid = tid;
    r->op.last_complete = last_complete;
    r->op.committed = true;
    r->op.applied = true;
    r->op.from = get_parent()->whoami_shard();
    // 提高写确认的发送优先级，主端仍要等其他分片。
    r->set_priority(CEPH_MSG_PRIO_HIGH);
    r->trace = trace;
    r->trace.event("sending sub op commit");
    // 通过集群通道将确认发给主端所在 OSD。
    get_parent()->send_message_osd_cluster(
      get_parent()->primary_shard().osd, r, switcher->get_osdmap_epoch());
  }
}

// 将本地或远端子写的数据事务、日志更新和提交回调一起排队。
void ECBackendL::handle_sub_write(
  pg_shard_t from,
  OpRequestRef msg,
  ECSubWrite &op,
  const ZTracer::Trace &trace,
  ECListener&)
{
  if (msg) {
    msg->mark_event("sub_op_started");
  }
  trace.event("handle_sub_write");

  if (cct->_conf->bluestore_debug_inject_read_err &&
      ECInject::test_write_error3(op.soid)) {
    ceph_abort_msg("Error inject - OSD down");
  }
  // 副本采用主端随消息发送的统计，主端本地不重复覆盖。
  if (!get_parent()->pgb_is_primary())
    get_parent()->update_stats(op.stats);
  // 另建本地事务承载临时对象清理和 PG 日志变更。
  ObjectStore::Transaction localt;
  // 新增临时对象要进入通用后端的跟踪集合，供后续清理。
  if (!op.temp_added.empty()) {
    switcher->add_temp_objs(op.temp_added);
  }
  // 消息携带迁移进度时同步更新本地水位。
  if (op.migration_watermark) {
    get_parent()->update_migration_watermark(*op.migration_watermark);
  }
  // 回填或异步恢复目标可能只收到空数据事务，须自行删除临时对象。
  if (op.backfill_or_async_recovery) {
    // 逐个定位本地当前代的临时分片，将删除操作并入本地事务。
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
  // 无论删除操作来自哪笔事务，都撤销相应的临时对象跟踪。
  switcher->clear_temp_objs(op.temp_removed);
  dout(30) << __func__ << " missing before " << get_parent()->get_log().get_missing().get_items() << dendl;
  // flag set to true during async recovery
  bool async = false;
  // 用本地缺失记录判断是否按异步恢复方式更新日志。
  pg_missing_tracker_t pmissing = get_parent()->get_local_missing();
  // 本地对象仍缺失时必须追踪本批日志带来的版本变化。
  if (pmissing.is_missing(op.soid)) {
    async = true;
    dout(30) << __func__ << " is_missing " << pmissing.is_missing(op.soid) << dendl;
    // 在移交日志向量前逐条更新本地缺失状态，包括删除事件。
    for (auto &&e: op.log_entries) {
      dout(30) << " add_next_event entry " << e << dendl;
      get_parent()->add_local_next_event(e);
      dout(30) << " entry is_delete " << e.is_delete() << dendl;
    }
  }
  // 将日志及命中集更新写入本地事务，向前推进和提交边界均取消息中的已提交版本。
  get_parent()->log_operation(
    std::move(op.log_entries),
    op.updated_hit_set_history,
    op.trim_to,
    op.pg_committed_to,
    op.pg_committed_to,
    // 数据是否随事务应用取决于发送方标志，与本地缺失判断分开传递。
    !op.backfill_or_async_recovery,
    localt,
    async);

  // PG 未欠员且分片号位于校验区时，提示存储无需长期缓存本次数据。
  if (!get_parent()->pg_is_undersized() &&
      (unsigned)get_parent()->whoami_shard().shard >= sinfo.get_k())
    op.t.set_fadvise_flag(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);

  // 将提交确认挂到本地事务，异步执行时由包装器在 PG 锁下检查重置。
  localt.register_on_commit(
    get_parent()->bless_context(
      new SubWriteCommitted(
	this, msg, op.tid,
	op.at_version,
	// 日志更新后再捕获完整版本，供稍后汇报磁盘进度。
	get_parent()->get_info().last_complete, trace)));
  vector<ObjectStore::Transaction> tls;
  tls.reserve(2);
  // 数据事务排在本地日志事务之前，同批交给存储队列。
  tls.push_back(std::move(op.t));
  tls.push_back(std::move(localt));
  get_parent()->queue_transactions(tls, msg);
  dout(30) << __func__ << " missing after" << get_parent()->get_log().get_missing().get_items() << dendl;
  // 非零操作版本在排队后通知应用进度，持久化确认仍走提交回调。
  if (op.at_version != eversion_t()) {
    // dummy rollforward transaction doesn't get at_version (and doesn't advance it)
    get_parent()->op_applied(op.at_version);
  }
}

// 按对象读取本地分片区间，任一区间失败都撤回该对象的部分结果。
void ECBackendL::handle_sub_read(
  pg_shard_t from,
  const ECSubRead &op,
  ECSubReadReply *reply,
  const ZTracer::Trace &trace)
{
  trace.event("handle sub read");
  // 存储对象名取本地分片号，发起者的位置不参与寻址。
  shard_id_t shard = get_parent()->whoami_shard().shard;
  // 每个对象独立收集结果，单个对象失败后仍可继续处理其余对象。
  for(auto i = op.to_read.begin();
      i != op.to_read.end();
      ++i) {
    // 外层返回值供统一错误出口写入回包。
    int r = 0;
    // 按请求顺序返回每段起点和数据，主端按相同顺序匹配。
    for (auto j = i->second.begin(); j != i->second.end(); ++j) {
      bufferlist bl;
      // 一个子块范围覆盖全部子块时，可以直接连续读取整个请求区间。
      if ((op.subchunks.find(i->first)->second.size() == 1) &&
          (op.subchunks.find(i->first)->second.front().second ==
                                            ec_impl->get_sub_chunk_count())) {
        dout(20) << __func__ << " case1: reading the complete chunk/shard." << dendl;
        // 请求偏移和长度已换成分片字节，读标志随区间透传。
        r = switcher->store->read(
	  switcher->ch,
	  ghobject_t(i->first, ghobject_t::NO_GEN, shard),
	  j->get<0>(),
	  j->get<1>(),
	  bl, j->get<2>()); // Allow EIO return
      } else {
        // 部分读取先计算单个子块的字节数。
        int subchunk_size =
          sinfo.get_chunk_size() / ec_impl->get_sub_chunk_count();
        dout(20) << __func__ << " case2: going to do fragmented read;"
		 << " subchunk_size=" << subchunk_size
		 << " chunk_size=" << sinfo.get_chunk_size() << dendl;
        bool error = false;
        // 外层按整块跨条带移动，遇错后不再读取下一块。
        for (int m = 0; m < (int)j->get<1>() && !error;
             m += sinfo.get_chunk_size()) {
          // 内层按插件列出的子块起点和数量依序取数。
          for (auto &&k:op.subchunks.find(i->first)->second) {
            bufferlist bl0;
            // 在请求起点上叠加整块偏移和块内字节偏移。
            r = switcher->store->read(
                switcher->ch,
                ghobject_t(i->first, ghobject_t::NO_GEN, shard),
                j->get<0>() + m + (k.first)*subchunk_size,
                (k.second)*subchunk_size,
                bl0, j->get<2>());
            // 任一次子读失败都跳出两层读取循环，丢弃该段部分数据。
            if (r < 0) {
              error = true;
              break;
            }
            // 按读取顺序拼接有效子块，跳过未请求的间隙。
            bl.claim_append(bl0);
          }
        }
      }

      // 负返回值统一转入对象级错误出口。
      if (r < 0) {
	// if we are doing fast reads, it's possible for one of the shard
	// reads to cross paths with another update and get a (harmless)
	// ENOENT.  Suppress the message to the cluster log in that case.
	// 快速读遇到对象消失时仅抑制集群告警，仍保留回包错误。
	if (r == -ENOENT && get_parent()->get_pool().fast_read) {
	  dout(5) << __func__ << ": Error " << r
		  << " reading " << i->first << ", fast read, probably ok"
		  << dendl;
	} else {
	  get_parent()->clog_error() << "Error " << r
				     << " reading object "
				     << i->first;
	  dout(5) << __func__ << ": Error " << r
		  << " reading " << i->first << dendl;
	}
	goto error;
      } else {
        dout(20) << __func__ << " read request=" << j->get<1>() << " r=" << r << " len=" << bl.length() << dendl;
	// 保留请求的分片起点和实际读到的内容，允许对象尾部短读。
	reply->buffers_read[i->first].push_back(
	  make_pair(
	    j->get<0>(),
	    bl)
	  );
      }

      // 未允许覆盖写时才依赖旧版记录的整分片哈希。
      if (!get_parent()->get_pool().allows_ecoverwrites()) {
	// This shows that we still need deep scrub because large enough files
	// are read in sections, so the digest check here won't be done here.
	// Do NOT check osd_read_eio_on_bad_digest here.  We need to report
	// the state of our chunk in case other chunks could substitute.
        ECUtilL::HashInfoRef hinfo;
        map<string, bufferlist, less<>> attrs;
	struct stat st;
	// 这里为属性和摘要校验另声明了局部返回值，作用域止于校验块。
	int r = object_stat(i->first, &st);
        // 先取得分片长度，再读取包含内部哈希键的原始属性。
        if (r >= 0) {
	  dout(10) << __func__ << ": found on disk, size " << st.st_size << dendl;
	  r = switcher->objects_get_attrs_with_hinfo(i->first, &attrs);
	}
	// 用磁盘长度校验新解析的哈希信息，已在共享表中的记录可直接复用。
	if (r >= 0) {
	  hinfo = unstable_hashinfo_registry.get_hash_info(i->first, false, attrs, st.st_size);
	} else {
	  derr << __func__ << ": access (attrs) on " << i->first << " failed: "
	       << cpp_strerror(r) << dendl;
	}
        // 拿不到可信的哈希记录时标记校验失败，转到统一出口撤回数据。
        if (!hinfo) {
          r = -EIO;
          get_parent()->clog_error() << "Corruption detected: object "
                                     << i->first
                                     << " is missing hash_info";
          dout(5) << __func__ << ": No hinfo for " << i->first << dendl;
          goto error;
        }
	// 该模式要求有分片摘要，只有从零开始读满整个分片才可比较。
	ceph_assert(hinfo->has_chunk_hash());
	if ((bl.length() == hinfo->get_total_chunk_size()) &&
	    (j->get<0>() == 0)) {
	  dout(20) << __func__ << ": Checking hash of " << i->first << dendl;
	  // 对实际返回的字节计算摘要，按本地编码编号查找预期值。
	  bufferhash h(-1);
	  h << bl;
          int s = static_cast<int>(shard);
	  // 摘要不符也走对象级错误出口，不能把已加入的缓冲区留给解码器。
	  if (h.digest() != hinfo->get_chunk_hash(s)) {
	    get_parent()->clog_error() << "Bad hash for " << i->first << " digest 0x"
				       << hex << h.digest() << " expected 0x" << hinfo->get_chunk_hash(s) << dec;
	    dout(5) << __func__ << ": Bad hash for " << i->first << " digest 0x"
		    << hex << h.digest() << " expected 0x" << hinfo->get_chunk_hash(s) << dec << dendl;
	    r = -EIO;
	    goto error;
	  }
	}
      }
    }
    // 当前对象所有区间都成功时跳过错误清理。
    continue;
error:
    // Do NOT check osd_read_eio_on_bad_digest here.  We need to report
    // the state of our chunk in case other chunks could substitute.
    // 一并撤回同一对象先前成功的区间，其他对象不受影响。
    reply->buffers_read.erase(i->first);
    // 这里记录外层读取返回值，内部哈希检查设置的局部负值不会传到此处。
    reply->errors[i->first] = r;
  }
  // 属性需求按对象单独登记，可与数据一起返回。
  for (set<hobject_t>::iterator i = op.attrs_to_read.begin();
       i != op.attrs_to_read.end();
       ++i) {
    dout(10) << __func__ << ": fulfilling attr request on "
	     << *i << dendl;
    // 数据已经失败的对象不再附带属性。
    if (reply->errors.count(*i))
      continue;
    // 直接读原始属性，恢复首段还需其中的内部哈希信息。
    int r = switcher->store->getattrs(
      switcher->ch,
      ghobject_t(
	*i, ghobject_t::NO_GEN, shard),
      reply->attrs_read[*i]);
    // 属性读取失败会一并撤回已读数据，防止主端使用不完整结果。
    if (r < 0) {
      // If we read error, we should not return the attrs too.
      reply->attrs_read.erase(*i);
      reply->buffers_read.erase(*i);
      reply->errors[*i] = r;
    }
  }
  // 主端用来源定位编码块，用编号定位在途读批次。
  reply->from = get_parent()->whoami_shard();
  reply->tid = op.tid;
}

// 主端分别汇总各分片的应用与提交进度，两类确认齐备后交付回调。
void ECBackendL::handle_sub_write_reply(
  pg_shard_t from,
  const ECSubWriteReply &op,
  const ZTracer::Trace &trace)
{
  // 用事务编号定位读改写操作，写确认必须对应仍存在的记录。
  map<ceph_tid_t, RMWPipeline::OpRef>::iterator i = rmw_pipeline.tid_to_op_map.find(op.tid);
  ceph_assert(i != rmw_pipeline.tid_to_op_map.end());
  // 只有提交标志置位才核销该位置的持久化等待。
  if (op.committed) {
    trace.event("sub write committed");
    // 同一位置的提交确认只允许消费一次。
    ceph_assert(i->second->pending_commit.count(from));
    i->second->pending_commit.erase(from);
    // 只把远端报告的磁盘完整版本写入对端进度表。
    if (from != get_parent()->whoami_shard()) {
      get_parent()->update_peer_last_complete_ondisk(from, op.last_complete);
    }
  }
  // 独立检查应用标志，兼容应用和提交分开发回的情况。
  if (op.applied) {
    trace.event("sub write applied");
    // 重复应用确认同样违反在途集合约束。
    ceph_assert(i->second->pending_apply.count(from));
    i->second->pending_apply.erase(from);
  }

  if (cct->_conf->bluestore_debug_inject_read_err &&
      (i->second->pending_commit.size() == 1) &&
      ECInject::test_write_error2(i->second->hoid)) {
    std::string cmd =
      "{ \"prefix\": \"osd down\", \"ids\": [\"" + std::to_string( get_parent()->whoami() ) + "\"] }";
    vector<std::string> vcmd{cmd};
    dout(0) << __func__ << " Error inject - marking OSD down" << dendl;
    get_parent()->start_mon_command(std::move(vcmd), {}, nullptr, nullptr, nullptr);
  }

  // 两个等待集合均为空且仍持有回调时才能通知全体提交成功。
  if (i->second->pending_commit.empty() &&
      i->second->on_all_commit &&
      // also wait for apply, to preserve ordering with luminous peers.
      i->second->pending_apply.empty()) {
    dout(10) << __func__ << " Calling on_all_commit on " << i->second << dendl;
    i->second->trace.event("ec write all committed");
    // The callback may submit further writes (e.g. chained pool migration
    // deletes) which re-enter rmw_pipeline.check_ops() and can finish and
    // destroy this Op before the callback returns. Take ownership of the
    // callback so ~Op() does not delete it while it is running.
    // 回调可能重入并销毁操作，执行前先取走所有权并清空原指针。
    Context *on_all_commit = nullptr;
    std::swap(on_all_commit, i->second->on_all_commit);
    // 常规写回调会回到 PG，未中止的请求再检查提交进度并执行等待操作。
    on_all_commit->complete(0);
  }
  // 回调返回后原迭代器可能已失效，改从提交队首检查哪些操作可以释放。
  rmw_pipeline.check_ops();
}

// 汇总一份来源回包，按对象判断可解码性，再决定补读、等待或交付。
void ECBackendL::handle_sub_read_reply(
  pg_shard_t from,
  ECSubReadReply &op,
  const ZTracer::Trace &trace)
{
  trace.event("ec sub read reply");
  dout(10) << __func__ << ": reply " << op << dendl;
  // 按读编号查找整批请求，快速读提前完成后也可能收到迟到回包。
  map<ceph_tid_t, ReadOp>::iterator iter = read_pipeline.tid_to_read_map.find(op.tid);
  // 编号已经移除时直接丢弃，不再访问分片等待集合。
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
      if (ECInject::test_read_error0(ghobject_t(i->first, ghobject_t::NO_GEN, op.from.shard))) {
	dout(0) << __func__ << " Error inject - EIO error for shard " << op.from.shard << dendl;
	op.buffers_read.erase(i->first);
	op.attrs_read.erase(i->first);
	op.errors[i->first] = -EIO;
      }

    }
  }
  // 逐对象接管成功返回的数据，保留每个逻辑区间的来源分布。
  for (auto i = op.buffers_read.begin();
       i != op.buffers_read.end();
       ++i) {
    // 同一对象不能既返回数据又声明读取失败。
    ceph_assert(!op.errors.count(i->first));	// If attribute error we better not have sent a buffer
    // 整批读还在也可能已有个别对象因来源下线被取消。
    if (!rop.to_read.count(i->first)) {
      // We canceled this read! @see filter_read_op
      dout(20) << __func__ << " to_read skipping" << dendl;
      continue;
    }
    // 原请求列表和预建结果列表从同一位置开始匹配。
    list<ec_align_t>::const_iterator req_iter =
      rop.to_read.find(i->first)->second.to_read.begin();
    list<
      boost::tuple<
	uint64_t, uint64_t, map<pg_shard_t, bufferlist> > >::iterator riter =
      rop.complete[i->first].returned.begin();
    // 每收到一个区间，同时推进回包、请求及结果三个迭代器。
    for (list<pair<uint64_t, bufferlist> >::iterator j = i->second.begin();
	 j != i->second.end();
	 ++j, ++req_iter, ++riter) {
      // 返回区间不能超过请求数或预留的结果槽数。
      ceph_assert(req_iter != rop.to_read.find(i->first)->second.to_read.end());
      ceph_assert(riter != rop.complete[i->first].returned.end());
      // 将逻辑请求换算到分片坐标，验证回包起点与请求一致。
      pair<uint64_t, uint64_t> aligned =
	sinfo.chunk_aligned_offset_len_to_chunk(
	  make_pair(req_iter->offset, req_iter->size));
      ceph_assert(aligned.first == j->first);
      // 按完整来源移入数据，后续解码时再按编码编号归并。
      riter->get<2>()[from] = std::move(j->second);
    }
  }
  // 只对请求过属性且仍有效的对象接收原始属性。
  for (auto i = op.attrs_read.begin();
       i != op.attrs_read.end();
       ++i) {
    ceph_assert(!op.errors.count(i->first));	// if read error better not have sent an attribute
    // 已从请求表剔除的对象不再缓存其属性。
    if (!rop.to_read.count(i->first)) {
      // We canceled this read! @see filter_read_op
      dout(20) << __func__ << " to_read skipping" << dendl;
      continue;
    }
    // 在结果中构造可选属性表，交换容器以接管消息内容。
    rop.complete[i->first].attrs.emplace();
    (*(rop.complete[i->first].attrs)).swap(i->second);
  }
  // 错误分支直接按对象登记来源，没有像数据和属性分支那样跳过已取消的对象。
  for (auto i = op.errors.begin();
       i != op.errors.end();
       ++i) {
    rop.complete[i->first].errors.insert(
      make_pair(
	from,
	i->second));
    dout(20) << __func__ << " shard=" << from << " error=" << i->second << dendl;
  }

  // 从来源反查表移除本次读编号，映射变更时无需再等待这一份。
  map<pg_shard_t, set<ceph_tid_t> >::iterator siter =
					read_pipeline.shard_to_read_map.find(from);
  // 来源及编号必须已在发送阶段登记。
  ceph_assert(siter != read_pipeline.shard_to_read_map.end());
  ceph_assert(siter->second.count(op.tid));
  siter->second.erase(op.tid);

  // 同时核销本批在途来源，重复回包会违反集合约束。
  ceph_assert(rop.in_progress.count(from));
  rop.in_progress.erase(from);
  // 本轮重新统计已经有结论的对象数，并合并各对象的补读需求。
  unsigned is_complete = 0;
  bool need_resend = false;
  // For redundant reads check for completion as each shard comes in,
  // or in a non-recovery read check for completion once all the shards read.
  // 冗余读每次回包都尝试提前完成，普通读等本轮来源全部返回。
  if (rop.do_redundant_reads || rop.in_progress.empty()) {
    // 同批不同对象需要的编码位置可能不同，逐个检查。
    for (map<hobject_t, read_result_t>::const_iterator iter =
        rop.complete.begin();
      iter != rop.complete.end();
      ++iter) {
      set<int> have;
      // 以首区间的成功来源为准，同一对象各区间在副本端一起成功或撤回。
      for (map<pg_shard_t, bufferlist>::const_iterator j =
          iter->second.returned.front().get<2>().begin();
        j != iter->second.returned.front().get<2>().end();
        ++j) {
        // 可用性按编码编号去重，多个同号位置不能增加独立块数。
        have.insert(static_cast<int>(j->first.shard));
        dout(20) << __func__ << " have shard=" << j->first.shard << dendl;
      }
      map<int, vector<pair<int, int>>> dummy_minimum;
      int err;
      // 让插件针对该对象真正需要的目标集合判断可解码性。
      if ((err = ec_impl->minimum_to_decode(rop.want_to_read[iter->first], have, &dummy_minimum)) < 0) {
	dout(20) << __func__ << " minimum_to_decode failed" << dendl;
        // 尚有冗余来源未返回时保留等待，不能提前宣布失败。
        if (rop.in_progress.empty()) {
	  // If we don't have enough copies, try other pg_shard_ts if available.
	  // During recovery there may be multiple osds with copies of the same shard,
	  // so getting EIO from one may result in multiple passes through this code path.
	  // 仅非冗余读重选来源，补读会跳过已请求过的编码编号，包括读失败的编号。
	  if (!rop.do_redundant_reads) {
	    // 此调用只改写对象读计划，实际发送在遍历整批之后。
	    int r = read_pipeline.send_all_remaining_reads(iter->first, rop);
	    // 返回零只表示计划已更新，保留已有数据，实际补发取决于新计划中的来源。
	    if (r == 0) {
	      // We changed the rop's to_read and not incrementing is_complete
	      need_resend = true;
	      continue;
	    }
	    // Couldn't read any additional shards so handle as completed with errors
	  }
	  // We don't want to confuse clients / RBD with objectstore error
	  // values in particular ENOENT.  We may have different error returns
	  // from different shards, so we'll return minimum_to_decode() error
	  // (usually EIO) to reader.  It is likely an error here is due to a
	  // damaged pg.
	  // 已无补读方案时采用插件的解码错误，避免把单个来源缺失误报为对象不存在。
	  rop.complete[iter->first].r = err;
	  ++is_complete;
	}
      } else {
        ceph_assert(rop.complete[iter->first].r == 0);
	// 即使已可解码，也要按配置决定如何处置先前的来源错误。
	if (!rop.complete[iter->first].errors.empty()) {
	  // 要求检查错误时取来源表的第一项作为对象结果。
	  if (cct->_conf->osd_read_ec_check_for_errors) {
	    dout(10) << __func__ << ": Not ignoring errors, use one shard err=" << err << dendl;
	    err = rop.complete[iter->first].errors.begin()->second;
            rop.complete[iter->first].r = err;
	  } else {
	    get_parent()->clog_warn() << "Error(s) ignored for "
				       << iter->first << " enough copies available";
	    dout(10) << __func__ << " Error(s) ignored for " << iter->first
		     << " enough copies available" << dendl;
	    // 允许容错时清空错误表，避免恢复完成器再次判为失败。
	    rop.complete[iter->first].errors.clear();
	  }
	}
	// avoid re-read for completed object as we may send remaining reads for uncopmpleted objects
	// 清掉已满足对象的数据和属性需求，其他对象补读时不再重复请求。
	rop.to_read.at(iter->first).need.clear();
	rop.to_read.at(iter->first).want_attrs = false;
	++is_complete;
      }
    }
  }
  // 有新方案时优先按改写后的请求发起下一轮分片读。
  if (need_resend) {
    read_pipeline.do_read_op(rop);
  // 没有在途来源或全部对象已有结论时即可交付，后者允许冗余回包迟到。
  } else if (rop.in_progress.empty() ||
             is_complete == rop.complete.size()) {
    dout(20) << __func__ << " Complete: " << rop << dendl;
    rop.trace.event("ec read complete");
    // 完成器先逐对象处理再收尾，随后注销来源和读编号，客户端回调仍受队首顺序约束。
    read_pipeline.complete_read_op(rop);
  } else {
    dout(10) << __func__ << " readop not complete: " << rop << dendl;
  }
}

// 映射变化时剔除下线来源，把可收尾的读延后到恢复工作队列。
void ECBackendL::check_recovery_sources(const OSDMapRef& osdmap)
{
  // 延后任务只保存流水线和编号，不跨调度持有读表迭代器。
  struct FinishReadOp : public GenContext<ThreadPool::TPHandle&>  {
    // 借用原流水线以交付未受取消影响的对象结果。
    ECCommonL::ReadPipeline& read_pipeline;
    // 用读编号在任务真正执行时重新定位批次。
    ceph_tid_t tid;
    // 调度前固定编号，任务仍受 PG 重置检查约束。
    FinishReadOp(ECCommonL::ReadPipeline& read_pipeline, ceph_tid_t tid)
      : read_pipeline(read_pipeline), tid(tid) {}
    // 执行时该批次应仍在表中，交给正常读完成路径清理索引。
    void finish(ThreadPool::TPHandle&) override {
      auto ropiter = read_pipeline.tid_to_read_map.find(tid);
      ceph_assert(ropiter != read_pipeline.tid_to_read_map.end());
      read_pipeline.complete_read_op(ropiter->second);
    }
  };
  // 读流水线按新映射取消受影响对象，并在无待收回包时请求调度。
  read_pipeline.check_recovery_sources(
    osdmap,
    [this] (const hobject_t& obj) {
      // PG 取消拉取后同步删除对应恢复状态，避免迟到结果继续推送。
      recovery_backend.recovery_ops.erase(obj);
    },
    [this] (const ReadOp& op) {
      // 把剩余对象的收尾移出映射处理流程，避免在更新映射时继续恢复。
      get_parent()->schedule_recovery_work(
        // 包装器异步执行前检查 PG 是否重置，自身不额外获取 PG 锁。
        get_parent()->bless_unlocked_gencontext(
          new FinishReadOp(read_pipeline, op.tid)),
        // 该读已做过限流，延后收尾只计一个调度成本单位。
        1);
    });
}

// 区间切换依次撤销在途写、读和恢复，防止旧状态进入新布局。
void ECBackendL::on_change()
{
  // 先解开写缓存的固定引用，再释放读改写操作及未交付的回调。
  rmw_pipeline.on_change();
  // 再清除读编号、来源索引和有序交付队列。
  read_pipeline.on_change();
  clear_recovery_state();
}

// 清空所有对象的恢复进度及其持有的缓冲区和上下文。
void ECBackendL::clear_recovery_state()
{
  recovery_backend.recovery_ops.clear();
}

// 单对象撤销只移除恢复记录，读完成器和推送回执入口另行检查迟到结果。
void ECBackendL::cancel_recovery_op(const hobject_t &soid)
{
  recovery_backend.recovery_ops.erase(soid);
}

void ECBackendL::dump_recovery_info(Formatter *f) const
{
  f->open_array_section("recovery_ops");
  for (map<hobject_t, RecoveryBackend::RecoveryOp>::const_iterator i = recovery_backend.recovery_ops.begin();
       i != recovery_backend.recovery_ops.end();
       ++i) {
    f->open_object_section("op");
    i->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("read_ops");
  for (map<ceph_tid_t, ReadOp>::const_iterator i = read_pipeline.tid_to_read_map.begin();
       i != read_pipeline.tid_to_read_map.end();
       ++i) {
    f->open_object_section("read_op");
    i->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

// 将经典 PG 事务适配到共享读改写流水线的操作接口。
struct ECClassicalOp : ECCommonL::RMWPipeline::Op {
  // 保有逻辑事务直到生成分片写和检查迁移删除集合。
  PGTransactionUPtr t;

  // 按写计划和已读旧数据生成各编码位置的存储事务。
  void generate_transactions(
      ceph::ErasureCodeInterfaceRef &ecimpl,
      pg_t pgid,
      const ECUtilL::stripe_info_t &sinfo,
      std::map<hobject_t,extent_map> *written,
      std::map<shard_id_t, ObjectStore::Transaction> *transactions,
      DoutPrefixProvider *dpp,
      const ceph_release_t require_osd_release) final
  {
    // 进入生成阶段必须仍持有原始逻辑事务。
    ceph_assert(t);
    // 同时产出写入区间、分片事务和临时对象增删集合，供后续分发使用。
    ECTransactionL::generate_transactions(
      t.get(),
      plan,
      ecimpl,
      pgid,
      sinfo,
      remote_read_result,
      log_entries,
      written,
      transactions,
      &temp_added,
      &temp_cleared,
      dpp,
      require_osd_release);
  }

  // 从逻辑事务中提取删除对象，供 PG 判断是否推进迁移进度。
  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) final {
    std::set<hobject_t> deleted;
    // 同一事务可涉及多个对象，只把删除操作加入候选集合。
    for (auto &[hoid, op] : t.get()->op_map) {
      if (op.is_delete()) {
	deleted.insert(hoid);
      }
    }
    // 是否产生新水位由 PG 结合本次写版本判断。
    return parent->consider_updating_migration_watermark(deleted, version);
  }

  // 将获取哈希记录的函数传入规划阶段，以确定哪些旧数据必须先读。
  template <typename F>
  static ECTransactionL::WritePlan get_write_plan(
    const ECUtilL::stripe_info_t &sinfo,
    PGTransaction& t,
    F &&get_hinfo,
    DoutPrefixProvider *dpp)
  {
    return ECTransactionL::get_write_plan(
      sinfo,
      t,
      std::forward<F>(get_hinfo),
      dpp);
  }
};

// 一起取得本地分片长度和原始属性，供恢复及写计划核对哈希记录。
std::tuple<
  int,
  map<string, bufferlist, less<>>,
  size_t
> ECBackendL::get_attrs_n_size_from_disk(const hobject_t& hoid)
{
  struct stat st;
  // 取长度失败时保留原错误，空属性和零长度仅作占位。
  if (int r = object_stat(hoid, &st); r < 0) {
    dout(10) << __func__ << ": stat error " << r << " on" << hoid << dendl;
    return { r, {}, 0 };
  }
  map<string, bufferlist, less<>> real_attrs;
  // 获取包含内部哈希键的属性，失败时不返回半套结果。
  if (int r = switcher->objects_get_attrs_with_hinfo(hoid, &real_attrs); r < 0) {
    dout(10) << __func__ << ": get attr error " << r << " on" << hoid << dendl;
    return { r, {}, 0 };
  }
  // 这里返回分片实际字节数，不能用对象逻辑大小替代。
  return { 0, real_attrs, st.st_size };
}

// 将 PG 逻辑事务封装成一次按编号跟踪的旧版读改写操作。
void ECBackendL::submit_transaction(
  const hobject_t &hoid,
  const object_stat_sum_t &delta_stats,
  const eversion_t &at_version,
  PGTransactionUPtr &&t,
  const eversion_t &trim_to,
  const eversion_t &pg_committed_to,
  vector<pg_log_entry_t>&& log_entries,
  std::optional<pg_hit_set_history_t> &hset_history,
  Context *on_all_commit,
  ceph_tid_t tid,
  osd_reqid_t reqid,
  OpRequestRef client_op
  )
{
  // 把事务所有权交给操作，后续预读可以跨越本次调用。
  auto op = std::make_unique<ECClassicalOp>();
  op->t = std::move(t);
  op->hoid = hoid;
  // 保存统计增量、目标版本及日志裁剪边界，待分片写阶段使用。
  op->delta_stats = delta_stats;
  op->version = at_version;
  op->trim_to = trim_to;
  /* We update PeeringState::pg_committed_to via the callback
   * invoked from ECBackendL::handle_sub_write_reply immediately
   * before updating rmw_pipeline.commited_to via
   * rmw_pipeline.check_ops()->try_finish_rmw(), so these will
   * *usually* match.  However, the PrimaryLogPG::submit_log_entries
   * pathway can perform an out-of-band log update which updates
   * PeeringState::pg_committed_to independently.  Thus, the value
   * passed in is the right one to use. */
  // 采用 PG 传入的提交边界，以包含流水线之外的日志推进。
  op->pg_committed_to = pg_committed_to;
  // 复制本批日志，交换取得可选的命中集历史更新。
  op->log_entries = log_entries;
  std::swap(op->updated_hit_set_history, hset_history);
  // 操作接管全体提交回调，若区间切换前未交付则由析构路径释放。
  op->on_all_commit = on_all_commit;
  // 分片确认按事务编号归并，原请求标识另随写消息传递。
  op->tid = tid;
  op->reqid = reqid;
  op->client_op = client_op;
  // 内部写可能没有客户端请求，存在时才继承追踪信息。
  if (client_op) {
    op->trace = client_op->pg_trace;
  }
  // 启动流水线前规划旧数据读取和分片写入范围。
  op->plan = op->get_write_plan(
    sinfo,
    *(op->t),
    // 按计划涉及的对象逐个取哈希信息，不能只查入口对象。
    [&](const hobject_t &i) {
      dout(10) << "submit_transaction: obtaining hash info for get_write_plan" << dendl;
      ECUtilL::HashInfoRef ref;
      // 新对象可能尚未落盘，允许在未找到时用空属性和零长度继续。
      if (auto [r, attrs, size] = get_attrs_n_size_from_disk(i); r >= 0 || r == -ENOENT) {
        // 写计划允许创建哈希记录，已有共享记录优先于磁盘属性。
        ref = unstable_hashinfo_registry.get_hash_info(
	  i,
	  true,
	  attrs, //op->t->obc_map[hoid]->attr_cache,
	  size); //op->t->obc_map[hoid]->obs.oi.size);
      }
      // 磁盘读取异常、哈希解码失败或分片长度矛盾都可能使记录为空。
      if (!ref) {
	derr << __func__ << ": get_hash_info(" << i << ")"
	     << " returned a null pointer and there is no "
	     << " way to recover from such an error in this "
	     << " context" << dendl;
	// 写计划无法在缺少记录时继续，此分支不会向上层返回可重试错误。
	ceph_abort();
      }
      // 将共享引用交给规划器，使后续写入可沿用在途状态。
      return ref;
    },
    get_parent()->get_dpp());
  dout(10) << __func__ << ": op " << *op << " starting" << dendl;
  // 移交操作并尝试推进读改写队列，完成通知要等分片确认。
  rmw_pipeline.start_rmw(std::move(op));
}

// 旧版不支持直接用本地分片满足逻辑读，调用方应使用异步重建。
int ECBackendL::objects_read_local(
  const hobject_t &hoid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags,
  bufferlist *bl)
{
  return -EOPNOTSUPP;
}

// 合并对齐后的逻辑区间以减少重复读取，完成时再按原始请求拆分。
void ECBackendL::objects_read_async(
  const hobject_t &hoid,
  uint64_t object_size,
  const list<pair<ec_align_t,
                  pair<bufferlist*, Context*>>> &to_read,
  Context *on_complete,
  bool fast_read)
{
  // 旧版按传入区间规划读取，不用 object_size 裁剪，调用方须给出有效范围。
  map<hobject_t,std::list<ec_align_t>> reads;

  uint32_t flags = 0;
  extent_set es;
  // 逐段扩大到可读边界，同时保留原列表供回调裁剪。
  for (const auto& [read, ctx] : to_read) {
    pair<uint64_t, uint64_t> tmp;
    // 禁用局部读或使用快速读时按完整条带取数。
    if (!cct->_conf->osd_ec_partial_reads || fast_read) {
      tmp = sinfo.offset_len_to_stripe_bounds(make_pair(read.offset, read.size));
    } else {
      // 普通局部读只扩大到覆盖请求的块边界。
      tmp = sinfo.offset_len_to_chunk_bounds(make_pair(read.offset, read.size));
    }
    // 合并重叠区间，所有实际读取区间共用按位汇总后的标志。
    es.union_insert(tmp.first, tmp.second);
    flags |= read.flags;
  }

  // 没有区间时保持请求表为空，仍进入有序完成队列。
  if (!es.empty()) {
    auto &offsets = reads[hoid];
    // 按合并后的逻辑起点和长度构造实际读计划。
    for (auto j = es.begin();
	 j != es.end();
	 ++j) {
      offsets.emplace_back(ec_align_t{j.get_start(), j.get_len(), flags});
    }
  }

  // 可移动的完成对象保管原始请求，负责成功交付或取消清理。
  struct cb {
    // 借用后端访问 PG 和当前读改写缓存。
    ECBackendL *ec;
    // 从批量重建结果中定位本次请求的对象。
    hobject_t hoid;
    // 复制原始区间和输出指针，结果缓冲区由调用方提供。
    list<pair<ec_align_t,
	      pair<bufferlist*, Context*> > > to_read;
    // 独占整批回调，正常交付时释放所有权，取消时自动销毁。
    unique_ptr<Context> on_complete;
    // 保留运行上下文供完成阶段读取配置。
    CephContext *cct;
    // 禁止复制，避免两个完成对象重复释放同一批逐段回调。
    cb(const cb&) = delete;
    cb(cb &&) = default;
    // 保存未对齐的请求范围，以便重建完成后去掉首尾多读的字节。
    cb(ECBackendL *ec,
       const hobject_t &hoid,
       const list<pair<ec_align_t,
                  pair<bufferlist*, Context*> > > &to_read,
       Context *on_complete,
       CephContext *cct)
      : ec(ec),
	hoid(hoid),
	to_read(to_read),
	on_complete(on_complete),
        cct(cct) {}
    // 轮到本批交付时按调用者原顺序填充输出并触发回调。
    void operator()(ECCommonL::ec_extents_t &&results) {
      auto dpp = ec->get_parent()->get_dpp();
      ldpp_dout(dpp, 20) << "objects_read_async_cb: got: " << results
			 << dendl;
      ldpp_dout(dpp, 20) << "objects_read_async_cb: cache: " << ec->rmw_pipeline.cache
			 << dendl;

      // 同一对象的所有区间共享重建结果和错误状态。
      auto &got = results[hoid];

      int r = 0;
      // 逐段通知先于整批完成，保留首个错误作为整批返回值。
      for (auto &&read: to_read) {
	// 对象重建失败时不取数据，向每个已提供的区间回调报告错误。
	if (got.err < 0) {
	  // error handling
	  if (read.second.second) {
	    read.second.second->complete(got.err);
	  }
	  // 只在整批尚无错误时记录本次失败。
	  if (r == 0)
	    r = got.err;
	} else {
	  // 成功路径要求有输出缓冲区，即使该段没有单独回调。
	  ceph_assert(read.second.first);
	  uint64_t offset = read.first.offset;
	  uint64_t length = read.first.size;
	  // 在合并后的结果中找出完整包含原始请求的连续范围。
	  auto range = got.emap.get_containing_range(offset, length);
	  uint64_t range_offset = range.first.get_off();
	  uint64_t range_length = range.first.get_len();
	  // 起点必须落在返回范围内，终点也不能越过它。
	  ceph_assert(range.first != range.second);
	  ceph_assert(range_offset <= offset);
          ldpp_dout(dpp, 20) << "offset: " << offset << dendl;
          ldpp_dout(dpp, 20) << "range offset: " << range_offset << dendl;
          ldpp_dout(dpp, 20) << "length: " << length << dendl;
          ldpp_dout(dpp, 20) << "range length: " << range_length << dendl;
	  ceph_assert(offset + length <= range_offset + range_length);
          if (cct->_conf->bluestore_debug_inject_read_err &&
              ECInject::test_parity_read(hoid)) {
            length = range_length;
          }
	  // 用相对合并区间起点的偏移裁剪，输出只含所请求的字节。
	  read.second.first->substr_of(
	    range.first.get_val(),
	    offset - range_offset,
	    length);
	  // 可选区间回调接收实际交付长度，完成后不再持有其指针。
	  if (read.second.second) {
	    read.second.second->complete(length);
	    read.second.second = nullptr;
	  }
	}
      }
      // 错误分支完成回调后没有逐项置空，须在析构前清掉这些已失效的指针。
      to_read.clear();
      // 整批成功返回零，失败返回前面保留的错误码。
      if (on_complete) {
	on_complete.release()->complete(r);
      }
    }
    // 若读在交付前取消，释放尚未执行的逐段回调，保留调用方的输出缓冲区。
    ~cb() {
      for (auto &&i: to_read) {
	delete i.second.second;
      }
      to_read.clear();
    }
  };
  // 移交完成对象，由共享读流水线选择来源、重建并按序交付。
  objects_read_and_reconstruct(
    reads,
    fast_read,
    make_gen_lambda_context<
      ECCommonL::ec_extents_t &&, cb>(
	cb(this,
	   hoid,
	   to_read,
	   on_complete,
           cct)));
}

// 客户端读和读改写预读共用逻辑区间重建入口。
void ECBackendL::objects_read_and_reconstruct(
  const map<hobject_t,
    std::list<ec_align_t>
  > &reads,
  bool fast_read,
  GenContextURef<ECCommonL::ec_extents_t &&> &&func)
{
  // 将完成函数所有权移入读流水线，快速读标志决定是否冗余取数。
  return read_pipeline.objects_read_and_reconstruct(
    reads, fast_read, std::move(func));
}

// 尝试交付队首连续完成的请求，不能越过尚未完成的早期读。
void ECBackendL::kick_reads() {
  read_pipeline.kick_reads();
}

// 查询本地当前代分片，返回存储层状态及分片实际长度。
int ECBackendL::object_stat(
  const hobject_t &hoid,
  struct stat* st)
{
  int r = switcher->store->stat(
    switcher->ch,
    ghobject_t{hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard},
    st);
  return r;
}

// 从上层已取出的属性中过滤后端专用哈希键。
int ECBackendL::objects_get_attrs(
  const hobject_t &hoid,
  map<string, bufferlist, less<>> *out)
{
  // 遍历整张属性表，删除匹配项前先将迭代器移到下一项。
  for (map<string, bufferlist>::iterator i = out->begin();
       i != out->end();
       ) {
    // 只剔除内部键，对象信息等其余属性继续交给 PG。
    if (ECUtilL::is_hinfo_key_string(i->first))
      out->erase(i++);
    else
      ++i;
  }
  return 0;
}

// 按分片块边界分段校验，扫描进度和累积摘要跨调用保留。
int ECBackendL::be_deep_scrub(
  const Scrub::ScrubCounterSet& io_counters,
  const hobject_t &poid,
  ScrubMap &map,
  ScrubMapBuilder &pos,
  ScrubMap::object &o)
{
  dout(10) << __func__ << " " << poid << " pos " << pos << dendl;
  int r;

  utime_t sleeptime;
  sleeptime.set_from_double(cct->_conf->osd_debug_deep_scrub_sleep);
  if (sleeptime != utime_t()) {
    lgeneric_derr(cct) << __func__ << " sleeping for " << sleeptime << dendl;
    sleeptime.sleep();
  }

  // 只有从零开始扫描时才重置摘要，续扫保留此前读入的数据。
  if (pos.data_pos == 0) {
    pos.data_hash = bufferhash(-1);
  }

  // 将每步扫描字节数向上补齐到整块，便于识别异常短块。
  uint64_t stride = cct->_conf->osd_deep_scrub_stride;
  if (stride % sinfo.get_chunk_size())
    stride += sinfo.get_chunk_size() - (stride % sinfo.get_chunk_size());

  auto& perf_logger = *(get_parent()->get_logger());
  // 每次向存储发起读取前累计一次扫描请求。
  perf_logger.inc(io_counters.read_cnt);
  bufferlist bl;
  // 从本地分片的扫描位置继续读取，使用校验专用缓存提示。
  r = switcher->store->read(
    switcher->ch,
    ghobject_t(
      poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
    pos.data_pos,
    stride, bl,
    ECCommonL::scrub_fadvise_flags);
  // 存储失败记录在对象结果中，返回零表示结束该对象的扫描。
  if (r < 0) {
    dout(20) << __func__ << "  " << poid << " got "
	     << r << " on read, read_error" << dendl;
    o.read_error = true;
    return 0;
  }
  // 旧布局的尾条带也应补齐，非整块长度按读取错误报告。
  if (bl.length() % sinfo.get_chunk_size()) {
    dout(20) << __func__ << "  " << poid << " got "
	     << r << " on read, not chunk size " << sinfo.get_chunk_size() << " aligned"
	     << dendl;
    o.read_error = true;
    return 0;
  }
  // 仅对非空数据累积摘要，按实际返回字节推进扫描位置。
  if (r > 0) {
    pos.data_hash << bl;
  }
  perf_logger.inc(io_counters.read_bytes, r);
  pos.data_pos += r;
  // 读满步长时尚不能确定是否到尾部，要求下一次从新位置续扫。
  if (r == (int)stride) {
    return -EINPROGRESS;
  }

  // 短读或空读后再用已收集的属性和分片大小查询哈希记录。
  ECUtilL::HashInfoRef hinfo = unstable_hashinfo_registry.get_hash_info(poid, false, o.attrs, o.size);
  // 无法取得哈希信息时标记读取失败，不提供可供比较的摘要。
  if (!hinfo) {
    dout(0) << "_scan_list  " << poid << " could not retrieve hash info" << dendl;
    o.read_error = true;
    o.digest_present = false;
    return 0;
  } else {
    // 仅未开启覆盖写的池能按旧版整分片摘要进行核对。
    if (!get_parent()->get_pool().allows_ecoverwrites()) {
      // 这一模式缺少分片哈希时按编码大小异常记录。
      if (!hinfo->has_chunk_hash()) {
        dout(0) << "_scan_list  " << poid << " got invalid hash info" << dendl;
        o.ec_size_mismatch = true;
        return 0;
      }
      // 将实际累计读取长度与哈希记录中的整分片长度比较。
      if (hinfo->get_total_chunk_size() != (unsigned)pos.data_pos) {
	dout(0) << "_scan_list  " << poid << " got incorrect size on read 0x"
		<< std::hex << pos
		<< " expected 0x" << hinfo->get_total_chunk_size() << std::dec
		<< dendl;
	o.ec_size_mismatch = true;
	return 0;
      }

      // 长度一致后用本地编码编号选择预期摘要。
      int s = static_cast<int>(get_parent()->whoami_shard().shard);
      // 实测摘要不符时单独标记哈希错误，停止生成跨分片比较值。
      if (hinfo->get_chunk_hash(s) != pos.data_hash.digest()) {
	dout(0) << "_scan_list  " << poid << " got incorrect hash on read 0x"
		<< std::hex << pos.data_hash.digest() << " !=  expected 0x"
		<< hinfo->get_chunk_hash(s)
		<< std::dec << dendl;
	o.ec_hash_mismatch = true;
	return 0;
      }

      /* We checked above that we match our own stored hash.  We cannot
       * send a hash of the actual object, so instead we simply send
       * our locally stored hash of shard 0 on the assumption that if
       * we match our chunk hash and our recollection of the hash for
       * chunk 0 matches that of our peers, there is likely no corruption.
       */
      // 本地自检通过后统一报告记录中的零号块摘要，供不同位置横向比较。
      o.digest = hinfo->get_chunk_hash(0);
      o.digest_present = true;
    } else {
      /* Hack! We must be using partial overwrites, and partial overwrites
       * don't support deep-scrub yet
       */
      // 覆盖写模式填入占位零值，不能据此认定已验证数据摘要。
      o.digest = 0;
      o.digest_present = true;
    }
  }

  // 此路径没有另行扫描对象映射，填入约定的摘要占位值。
  o.omap_digest = -1;
  o.omap_digest_present = true;
  return 0;
}
}
