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
#include "ReplicatedBackend.h"

#include <sstream>

#include "common/debug.h"
#include "common/errno.h"
#include "crush/CrushWrapper.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPull.h"
#include "messages/MOSDPGPushReply.h"
#include "common/EventTrace.h"
#include "include/random.h"
#include "include/util.h"
#include "OSD.h"
#include "osd_tracer.h"
#include "osd_perf_counters.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#define DOUT_PREFIX_ARGS this
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)
static ostream& _prefix(std::ostream *_dout, ReplicatedBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout);
}

using std::less;
using std::list;
using std::make_pair;
using std::map;
using std::ostringstream;
using std::set;
using std::pair;
using std::string;
using std::unique_ptr;
using std::vector;

using ceph::bufferhash;
using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

namespace {
// 恢复事务的应用与提交回调都结束后，沿请求连接发送下一批拉取或推送确认。
class PG_SendMessageOnConn: public Context {
  // 借用所属 PG 的集群消息发送接口。
  PGBackend::Listener *pg;
  // 暂存已组装的回复，直到发送时交出原有引用。
  Message *reply;
  // 持有收到请求的连接，跨越本地事务的异步执行。
  ConnectionRef conn;
  public:
  // 将回复与来路绑定，完成时无需重新选择对端。
  PG_SendMessageOnConn(
    PGBackend::Listener *pg,
    Message *reply,
    ConnectionRef conn) : pg(pg), reply(reply), conn(conn) {}
  // 完成通知只触发发送，消息内容在入队前就已确定。
  void finish(int) override {
    // false 表示接管原引用，避免为这次移交多持有一份消息。
    pg->send_message_osd_cluster(MessageRef(reply, false), conn.get());
  }
};

// 把拉取完成后的读盘和转推移到恢复工作队列。
class PG_RecoveryQueueAsync : public Context {
  // 由所属 PG 选择恢复调度入口。
  PGBackend::Listener *pg;
  // 入队前独占续作，若包装对象提前销毁也能回收它。
  unique_ptr<GenContext<ThreadPool::TPHandle&>> c;
  // 调用方按已恢复字节估算代价，最少记一，mClock 直接使用此值。
  uint64_t cost;
  public:
  // 接收已包装的续作和本批估算值。
  PG_RecoveryQueueAsync(
    PGBackend::Listener *pg,
    GenContext<ThreadPool::TPHandle&> *c,
    uint64_t cost) : pg(pg), c(c), cost(cost) {}
  // 本地恢复事务完成后才允许从新对象读取数据。
  void finish(int) override {
    // 释放独占指针，把执行和销毁续作的责任交给恢复队列。
    pg->schedule_recovery_work(c.release(), cost);
  }
};
}

// 副本端用提交回调衔接本地存储和发往主端的落盘确认。
struct ReplicatedBackend::C_OSD_RepModifyCommit : public Context {
  // 通过当前后端访问副本所属 PG。
  ReplicatedBackend *pg;
  // 保留原消息和提交前的进度快照，事务移走后仍可构造回包。
  RepModifyRef rm;
  // 与接收路径共享本次副本修改的状态。
  C_OSD_RepModifyCommit(ReplicatedBackend *pg, RepModifyRef r)
    : pg(pg), rm(r) {}
  // 外层在 PG 锁下检查重置记录，过期时连同 rm 引用一起销毁此回调。
  void finish(int r) override {
    // 只有走到此处才构造普通复制写的 ONDISK 回复。
    pg->repop_commit(rm);
  }
};

static void log_subop_stats(
  PerfCounters *logger,
  OpRequestRef op, int subop)
{
  utime_t latency = ceph_clock_now();
  latency -= op->get_req()->get_recv_stamp();


  logger->inc(l_osd_sop);
  logger->tinc(l_osd_sop_lat, latency);
  logger->inc(subop);

  if (subop != l_osd_sop_pull) {
    uint64_t inb = op->get_req()->get_data().length();
    logger->inc(l_osd_sop_inb, inb);
    if (subop == l_osd_sop_w) {
      logger->inc(l_osd_sop_w_inb, inb);
      logger->tinc(l_osd_sop_w_lat, latency);
    } else if (subop == l_osd_sop_push) {
      logger->inc(l_osd_sop_push_inb, inb);
      logger->tinc(l_osd_sop_push_lat, latency);
    } else
      ceph_abort_msg("no support subop");
  } else {
    logger->tinc(l_osd_sop_pull_lat, latency);
  }
}

// 绑定本 PG 的集合及存储句柄，并让延迟通知回调能找回后端。
ReplicatedBackend::ReplicatedBackend(
  PGBackend::Listener *pg,
  const coll_t &coll,
  ObjectStore::CollectionHandle &c,
  ObjectStore *store,
  CephContext *cct) :
  PGBackend(cct, pg, store, coll, c),
  pct_callback(this)
{}

// 按池指定的 CRUSH 层级判断两端是否跨区。
bool ReplicatedBackend::is_cross_zone(pg_shard_t peer) const
{
  const pg_pool_t &pool = get_parent()->get_pool();
  // 未配置分区桶时跳过拓扑查询。
  if (pool.peering_crush_bucket_count == 0)
    return false;
  // 映射版本变化可能改变父桶，整批丢弃旧判断。
  if (cross_zone_epoch != get_osdmap_epoch()) {
    cross_zone_epoch = get_osdmap_epoch();
    cross_zone_osds.clear();
  }
  // 同一版本按 OSD 编号复用结果，同一 OSD 上的分片共享位置。
  auto [i, added] = cross_zone_osds.try_emplace(peer.osd, false);
  // 只在首次遇到此对端时按池规则查两端父桶。
  if (added) {
    const auto &crush = get_osdmap()->crush;
    i->second =
      crush->get_parent_of_type(get_parent()->whoami_shard().osd,
                                pool.peering_crush_bucket_barrier,
                                pool.crush_rule) !=
      crush->get_parent_of_type(peer.osd,
                                pool.peering_crush_bucket_barrier,
                                pool.crush_rule);
  }
  return i->second;
}

// 消费本轮恢复句柄，按给定优先级分批交给消息层。
void ReplicatedBackend::run_recovery_op(
  PGBackend::RecoveryHandle *_h,
  int priority)
{
  RPGHandle *h = static_cast<RPGHandle *>(_h);
  // 先发已备好的数据，再索取本地缺失的数据。
  send_pushes(priority, h->pushes);
  send_pulls(priority, h->pulls);
  // 删除请求沿用基类的恢复协议。
  send_recovery_deletes(priority, h->deletes);
  // 句柄只保存待发批次，跨消息进度仍由后端持有。
  delete h;
}

// 根据本地缺失表选择从同伴拉取或向缺失副本推送。
int ReplicatedBackend::recover_object(
  const hobject_t &hoid,
  eversion_t v,
  ObjectContextRef head,
  ObjectContextRef obc,
  RecoveryHandle *_h
  )
{
  dout(10) << __func__ << ": " << hoid << dendl;
  RPGHandle *h = static_cast<RPGHandle *>(_h);
  // 本地缺对象时不能用目标对象上下文充当数据源。
  if (get_parent()->get_local_missing().is_missing(hoid)) {
    ceph_assert(!obc);
    // pull
    // 按所需版本准备拉取，恢复克隆时可借用头对象的快照信息。
    prepare_pull(
      v,
      hoid,
      head,
      h);
  } else {
    // 主端已有对象，需从有效上下文确定版本和长度。
    ceph_assert(obc);
    // 把各目标的首块放入同一批次，稍后统一发送。
    int started = start_pushes(
      hoid,
      obc,
      h);
    // 准备失败就清掉该对象各目标的进度并向上返回负值。
    if (started < 0) {
      pushing[hoid].clear();
      return started;
    }
  }
  // 零只表示准备阶段没有报错，数据可能尚未发出。
  return 0;
}

// 对照新映射逐个检查仍有未完拉取的源端。
void ReplicatedBackend::check_recovery_sources(const OSDMapRef& osdmap)
{
  for(map<pg_shard_t, set<hobject_t> >::iterator i = pull_from_peer.begin();
      i != pull_from_peer.end();
      ) {
    // 只取消已被标记为下线的来源。
    if (osdmap->is_down(i->first.osd)) {
      dout(10) << "check_recovery_sources resetting pulls from osd." << i->first
	       << ", osdmap has it marked down" << dendl;
      // 同一源端可能负责多个对象，逐个解除 PG 的拉取记账。
      for (set<hobject_t>::iterator j = i->second.begin();
	   j != i->second.end();
	   ++j) {
	// 通知上层撤销该对象的拉取，再释放后端持有的锁。
	get_parent()->cancel_pull(*j);
	// 保留正在遍历的反向集合，避免使当前迭代器失效。
	clear_pull(pulling.find(*j), false);
      }
      // 所有对象都处理完后一次删除该源端。
      pull_from_peer.erase(i++);
    } else {
      ++i;
    }
  }
}

// PG 尚未激活时仅允许响应其他节点的恢复拉取。
bool ReplicatedBackend::can_handle_while_inactive(OpRequestRef op)
{
  dout(10) << __func__ << ": " << *op->get_req() << dendl;
  switch (op->get_req()->get_type()) {
  case MSG_OSD_PG_PULL:
    return true;
  default:
    return false;
  }
}

// 按消息类型分派，返回真表示本后端已接管请求。
bool ReplicatedBackend::_handle_message(
  OpRequestRef op
  )
{
  dout(10) << __func__ << ": " << *op->get_req() << dendl;
  switch (op->get_req()->get_type()) {
  case MSG_OSD_PG_PUSH:
    // 同一种推送消息在主端是拉取响应，在副本端是恢复数据。
    do_push(op);
    return true;

  case MSG_OSD_PG_PULL:
    // 在数据源上按请求进度读取下一块。
    do_pull(op);
    return true;

  case MSG_OSD_PG_PUSH_REPLY:
    // 由发送端根据确认推进对应目标的恢复进度。
    do_push_reply(op);
    return true;

  case MSG_OSD_REPOP: {
    // 副本接收主端已经生成的事务和日志。
    do_repop(op);
    return true;
  }

  case MSG_OSD_REPOPREPLY: {
    // 主端用复制事务号归集各副本的确认。
    do_repop_reply(op);
    return true;
  }

  case MSG_OSD_PG_PCT:
    // 空闲期单独传来的提交位置不参与逐笔写确认。
    do_pct(op);
    return true;

  default:
    break;
  }
  // 未识别的类型交回上层继续分派。
  return false;
}

// 清空恢复状态前先通过 PG 释放各对象上保留的锁。
void ReplicatedBackend::clear_recovery_state()
{
  // clear pushing/pulling maps
  // 每个对象的每个推送目标都可能依赖不同的克隆源。
  for (auto &&i: pushing) {
    for (auto &&j: i.second) {
      // 释放该目标的读锁，让等待修改源对象的请求有机会继续。
      get_parent()->release_locks(j.second.lock_manager);
    }
  }
  pushing.clear();

  // 拉取同样可能持有本地克隆源的对象读锁。
  for (auto &&i: pulling) {
    get_parent()->release_locks(i.second.lock_manager);
  }
  // 正向进度和按来源建立的反向索引一起作废。
  pulling.clear();
  pull_from_peer.clear();
}

// 只撤销指定对象的恢复，保留同批其他对象。
void ReplicatedBackend::cancel_recovery_op(const hobject_t &soid)
{
  auto pull_it = pulling.find(soid);
  // 有拉取记录时同时解除来源索引和对象锁。
  if (pull_it != pulling.end()) {
    clear_pull(pull_it);
  }
  auto push_it = pushing.find(soid);
  // 推送可能已发往多个目标，逐一解锁后删除整组状态。
  if (push_it != pushing.end()) {
    for (auto &&j : push_it->second) {
      get_parent()->release_locks(j.second.lock_manager);
    }
    pushing.erase(push_it);
  }
}

// PG 发生变化时废弃旧参与集合，避免旧确认完成新一轮写入。
void ReplicatedBackend::on_change()
{
  dout(10) << __func__ << dendl;
  // 上层已中止旧 RepGather 并按主端身份决定是否重新排队，这里只销毁总回调。
  for (auto& op : in_progress_ops) {
    delete op.second->on_commit;
    // 存储回调仍可能持有操作引用，空指针标记这笔操作已取消。
    op.second->on_commit = nullptr;
  }
  // 删除按事务号查找的入口，迟到回包将无法匹配。
  in_progress_ops.clear();
  // 旧恢复计划和空闲通知也依赖原来的 PG 状态。
  clear_recovery_state();
  cancel_pct_update();
}

// 副本保存完整对象，直接按字节偏移和长度同步读，不需按条带对齐。
int ReplicatedBackend::objects_read_sync(
  const hobject_t &hoid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags,
  bufferlist *bl,
  uint64_t object_size,
  std::optional<CoroHandles> coro)
{
  // 透传存储返回的字节数或负错误码，结果写入调用方缓冲区。
  return store->read(ch, ghobject_t(hoid), off, len, *bl, op_flags);
}

// 本地读只访问当前集合，不向其他 OSD 请求数据。
int ReplicatedBackend::objects_read_local(
  const hobject_t &hoid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags,
  bufferlist *bl)
{
  return store->read(ch, ghobject_t(hoid), off, len, *bl, op_flags);
}

// 将偏移到长度的映射交给存储层一次读取多个区间。
int ReplicatedBackend::objects_readv_sync(
  const hobject_t &hoid,
  map<uint64_t, uint64_t>& m,
  uint32_t op_flags,
  bufferlist *bl)
{
  // 移入区间集合以复用原有节点。
  interval_set<uint64_t> im(std::move(m));
  auto r = store->readv(ch, ghobject_t(hoid), im, *bl, op_flags);
  // 仅成功时把区间映射交还调用方，失败时不能依赖原映射内容。
  if (r >= 0) {
    m = std::move(im).detach();
  }
  return r;
}

// 副本池误入异步读会直接中止，不会调度完成回调。
void ReplicatedBackend::objects_read_async(
  const hobject_t &hoid,
  uint64_t object_size,
  const list<pair<ec_align_t,
		  pair<bufferlist*, Context*> > > &to_read,
  Context *on_complete,
  bool fast_read)
{
  ceph_abort_msg("async read is not used by replica pool");
}

// 副本池不接受纠删码校验能力查询，调用即中止。
bool ReplicatedBackend::get_ec_supports_crc_encode_decode() const {
  ceph_abort_msg("crc encode decode is not used by replica pool");
  return false;
}

// 完整副本无需判断分片能否解码，误用此入口会中止。
bool ReplicatedBackend::ec_can_decode(
    const shard_id_set &available_shards) const {
  ceph_abort_msg("can decode is not used by replica pool");
  return false;
}

// 副本写不生成编码分片，调用此接口会中止。
shard_id_map<bufferlist> ReplicatedBackend::ec_encode_acting_set(
    const bufferlist &in_bl) const {
  ceph_abort_msg("encode is not used by replica pool");
  return {0};
}

// 副本读不拼接纠删码块，调用此接口会中止。
shard_id_map<bufferlist> ReplicatedBackend::ec_decode_acting_set(
    const shard_id_map<bufferlist> &shard_map, int chunk_size) const {
  ceph_abort_msg("decode is not used by replica pool");
  return {0};
}

// 副本布局没有纠删码条带参数，调用此接口会中止。
ECUtil::stripe_info_t ReplicatedBackend::ec_get_sinfo() const {
  ceph_abort_msg("get_ec_sinfo is not used by replica pool");
  return {0, 0, 0};
}

// 主端本地事务提交时，沿独立于网络回包的路径汇入同一等待集合。
class C_OSD_OnOpCommit : public Context {
  // 借用后端来注销本地分片。
  ReplicatedBackend *pg;
  // 持有在途操作，保证从索引删除后回调内仍可访问它。
  ceph::ref_t<ReplicatedBackend::InProgressOp> op;
public:
  // 将引用移入回调，延长到存储层完成通知。
  C_OSD_OnOpCommit(ReplicatedBackend *pg, ceph::ref_t<ReplicatedBackend::InProgressOp> op)
    : pg(pg), op(std::move(op)) {}
  // 本地提交通知只代表主端这一份，是否集齐由后端判断。
  void finish(int) override {
    pg->op_commit(op);
  }
};

// 将 PG 的对象操作展开成可复制的存储事务，同时补齐日志和临时对象变更。
void generate_transaction(
  PGTransactionUPtr &pgt,
  const coll_t &coll,
  vector<pg_log_entry_t> &log_entries,
  ObjectStore::Transaction *t,
  set<hobject_t> *added,
  set<hobject_t> *removed,
  const ceph_release_t require_osd_release = ceph_release_t::unknown )
{
  // 调用者必须提供事务和两个方向的临时对象集合。
  ceph_assert(t);
  ceph_assert(added);
  ceph_assert(removed);

  // 逐条处理即将发往所有副本的 PG 日志。
  for (auto &&le: log_entries) {
    // 副本路径不生成用于逆向回滚的修改描述。
    le.mark_unrollbackable();
    // 日志条目未必对应本次对象修改，按对象名查找快照更新。
    auto oiter = pgt->op_map.find(le.soid);
    // 只把本次更新后的快照列表写入对应条目。
    if (oiter != pgt->op_map.end() && oiter->second.updated_snaps) {
      bufferlist bl(oiter->second.updated_snaps->second.size() * 8 + 8);
      // 编码后直接交换进日志，内存归到 PG 日志池。
      encode(oiter->second.updated_snaps->second, bl);
      le.snaps.swap(bl);
      le.snaps.reassign_to_mempool(mempool::mempool_osd_pglog);
    }
  }

  // 先生成依赖源对象的目标操作，再修改源，避免克隆读到更新后的内容。
  pgt->safe_create_traverse(
    [&](pair<const hobject_t, PGTransaction::ObjectOperation> &obj_op) {
      const hobject_t &oid = obj_op.first;
      // 完整副本使用无代次、无分片号的存储对象名。
      const ghobject_t goid =
	ghobject_t(oid, ghobject_t::NO_GEN, shard_id_t::NO_SHARD);
      const PGTransaction::ObjectOperation &op = obj_op.second;

      // 临时对象需要额外记账，以便主副本跟踪创建和清理。
      if (oid.is_temp()) {
	// 新建对象登记为待跟踪，纯删除则登记为停止跟踪。
	if (op.is_fresh_object()) {
	  added->insert(oid);
	} else if (op.is_delete()) {
	  removed->insert(oid);
	}
      }

      // 纯删除和删后重建都先移除旧对象，只有后者还会执行初始化。
      if (op.delete_first) {
	t->remove(coll, goid);
      }

      // 无初始化操作时跳过创建，刚刚删除的对象也不会被重新创建。
      match(
	op.init_type,
	[&](const PGTransaction::ObjectOperation::Init::None &) {
	},
	[&](const PGTransaction::ObjectOperation::Init::Create &op) {
	  // 只有集群要求的最低版本支持时才使用显式创建操作。
	  if (require_osd_release >= ceph_release_t::octopus) {
	    t->create(coll, goid);
	  } else {
	    // 为旧版本生成兼容的对象创建指令。
	    t->touch(coll, goid);
	  }
	},
	[&](const PGTransaction::ObjectOperation::Init::Clone &op) {
	  // 复制整个源对象作为后续增量更新的起点。
	  t->clone(
	    coll,
	    ghobject_t(
	      op.source, ghobject_t::NO_GEN, shard_id_t::NO_SHARD),
	    goid);
	},
	[&](const PGTransaction::ObjectOperation::Init::Rename &op) {
	  // 改名只允许从临时对象转正，源和目标都在当前集合。
	  ceph_assert(op.source.is_temp());
	  t->collection_move_rename(
	    coll,
	    ghobject_t(
	      op.source, ghobject_t::NO_GEN, shard_id_t::NO_SHARD),
	    coll,
	    goid);
	});

      // 先截到本事务要求过的最小长度，防止重新扩展后暴露已截掉的旧尾部。
      if (op.truncate) {
	t->truncate(coll, goid, op.truncate->first);
	// 最终长度不同才追加第二次按字节截断或扩展。
	if (op.truncate->first != op.truncate->second)
	  t->truncate(coll, goid, op.truncate->second);
      }

      // 将属性更新拆成逐个删除和批量设置。
      if (!op.attr_updates.empty()) {
	map<string, bufferlist, less<>> attrs;
	for (auto &&p: op.attr_updates) {
	  // 有值即保留待写内容，缺值表示删除该属性。
	  if (p.second)
	    attrs[p.first] = *(p.second);
	  else
	    t->rmattr(coll, goid, p.first);
	}
	// 合并写入本轮所有有值的扩展属性。
	t->setattrs(coll, goid, attrs);
      }

      // 先清空旧映射，再设置新头和键值，避免新内容一并被清除。
      if (op.clear_omap)
	t->omap_clear(coll, goid);
      if (op.omap_header)
	t->omap_setheader(coll, goid, *(op.omap_header));

      // 按原顺序应用键更新，同一键可能在不同步骤被覆盖。
      for (auto &&up: op.omap_updates) {
	switch (up.first) {
	case OmapUpdateType::Remove:
	  // 只删除指定键集合。
	  t->omap_rmkeys(coll, goid, up.second);
	  break;
	case OmapUpdateType::Insert:
	  // 插入或覆盖本批编码的键值。
	  t->omap_setkeys(coll, goid, up.second);
	  break;
	case OmapUpdateType::RemoveRange:
	  // 交给存储层按键范围删除。
	  t->omap_rmkeyrange(coll, goid, up.second);
	  break;
	}
      }

      // updated_snaps doesn't matter since we marked unrollbackable

      // 若提供分配提示，在写数据前传递预计对象大小和写入字节数。
      if (op.alloc_hint) {
	auto &hint = *(op.alloc_hint);
	t->set_alloc_hint(
	  coll,
	  goid,
	  hint.expected_object_size,
	  hint.expected_write_size,
	  hint.flags);
      }

      // 逐个展开目标字节区间，保留写入、置零与范围克隆的区别。
      for (auto &&extent: op.buffer_updates) {
	using BufferUpdate = PGTransaction::ObjectOperation::BufferUpdate;
	match(
	  extent.get_val(),
	  [&](const BufferUpdate::Write &op) {
	    // 将缓冲区按区间偏移和长度写入，沿用请求的缓存提示。
	    t->write(
	      coll,
	      goid,
	      extent.get_off(),
	      extent.get_len(),
	      op.buffer,
	      op.fadvise_flags);
	  },
	  [&](const BufferUpdate::Zero &op) {
	    // 只指定置零范围，无需在复制消息中填充等长零数据。
	    t->zero(
	      coll,
	      goid,
	      extent.get_off(),
	      extent.get_len());
	  },
	  [&](const BufferUpdate::CloneRange &op) {
	    // 源范围与目标范围必须等长，源偏移和目标偏移可以不同。
	    ceph_assert(op.len == extent.get_len());
	    // 从源对象的指定位置复制到当前区间起点。
	    t->clone_range(
	      coll,
	      ghobject_t(op.from, ghobject_t::NO_GEN, shard_id_t::NO_SHARD),
	      goid,
	      op.offset,
	      extent.get_len(),
	      extent.get_off());
	  });
      }
    });
}

// 副本接收单独的 PG 提交进度通知。
void ReplicatedBackend::do_pct(OpRequestRef op)
{
  const MOSDPGPCT *m = static_cast<const MOSDPGPCT*>(op->get_req());
  dout(10) << __func__ << ": received pct update to "
	   << m->pg_committed_to << dendl;
  // 交由 PG 更新已知提交位置，不改任何事务的等待集合。
  parent->update_pct(m->pg_committed_to);
}

// 写入暂停后向当前参与服务的其他分片补发最新提交位置。
void ReplicatedBackend::send_pct_update()
{
  dout(10) << __func__ << ": sending pct update" << dendl;
  // 发送独立消息要求参与服务的分片共同支持 PCT。
  ceph_assert(
    PG_HAVE_FEATURE(parent->get_pg_acting_features(), PCT));
  for (const auto &i: parent->get_acting_shards()) {
    // 本地已掌握进度，只给其他分片发消息。
    if (i == parent->whoami_shard()) continue;

    // 发送时读取当前提交位置，并带上目标分片和区间起始版本。
    auto *pct_update = new MOSDPGPCT(
      spg_t(parent->whoami_spg_t().pgid, i.shard),
      get_osdmap_epoch(), parent->get_interval_start_epoch(),
      parent->get_pg_committed_to()
    );

    dout(10) << __func__ << ": sending pct update to i " << i
	     << ", i.osd " << i.osd << dendl;
    // 通过集群连接发往对应 OSD。
    parent->send_message_osd_cluster(
      i.osd, pct_update, get_osdmap_epoch());
  }
  dout(10) << __func__ << ": sending pct update complete" << dendl;
}

// 最后一笔在途写退出后才考虑延迟广播提交位置。
void ReplicatedBackend::maybe_kick_pct_update()
{
  // 仍有事务等确认时暂不启动空闲计时。
  if (!in_progress_ops.empty()) {
    dout(20) << __func__ << ": not scheduling pct update, "
	     << in_progress_ops.size() << " ops pending" << dendl;
    return;
  }

  // 对端不全支持独立进度消息时跳过。
  if (!PG_HAVE_FEATURE(parent->get_pg_acting_features(), PCT)) {
    dout(20) << __func__ << ": not scheduling pct update, PCT feature not"
	     << " supported" << dendl;
    return;
  }

  // 已有定时任务时保留原任务，避免重复注册同一个回调。
  if (pct_callback.is_scheduled()) {
    derr << __func__
	 << ": pct_callback is already scheduled, this should be impossible"
	 << dendl;
    return;
  }

  int64_t pct_delay;
  // 未显式配置池级延迟时不调度。
  if (!parent->get_pool().opts.get(
	pool_opts_t::PCT_UPDATE_DELAY, &pct_delay)) {
    dout(20) << __func__ << ": not scheduling pct update, PCT_UPDATE_DELAY not"
	     << " set" << dendl;
    return;
  }

  dout(10) << __func__ << ": scheduling pct update after "
	   << pct_delay << " seconds" << dendl;
  // 延迟按秒解释，到期时由回调在 PG 锁下读取进度。
  parent->get_pg_timer().schedule_after(
    pct_callback, std::chrono::seconds(pct_delay));
}

// 新写入或 PG 切换使之前安排的空闲通知失效。
void ReplicatedBackend::cancel_pct_update()
{
  // 只对仍在计时器上的回调发起取消。
  if (pct_callback.is_scheduled()) {
    dout(10) << __func__ << ": canceling pct update" << dendl;
    parent->get_pg_timer().cancel(pct_callback);
  }
}

// 主端接管 PG 事务，先分发副本操作，再将本地数据与日志一起入队。
void ReplicatedBackend::submit_transaction(
  const hobject_t &soid,
  const object_stat_sum_t &delta_stats,
  const eversion_t &at_version,
  PGTransactionUPtr &&_t,
  const eversion_t &trim_to,
  const eversion_t &pg_committed_to,
  vector<pg_log_entry_t>&& log_entries,
  std::optional<pg_hit_set_history_t> &hset_history,
  Context *on_all_commit,
  ceph_tid_t tid,
  osd_reqid_t reqid,
  OpRequestRef orig_op)
{
  // 新写会携带提交位置，撤销上次空闲时安排的通知。
  cancel_pct_update();

  // 先应用本次统计增量，后面为完整副本取到的是更新后的统计。
  parent->apply_stats(
    soid,
    delta_stats);

  // 按同伴共同支持的特性构造可在各端解码的事务。
  ObjectStore::Transaction op_t{get_parent()->min_peer_features()};
  // 接管对象操作，后续生成存储指令和临时对象变更。
  PGTransactionUPtr t(std::move(_t));
  set<hobject_t> added, removed;
  std::set<hobject_t> deleted;
  // 汇集本次真正删除的对象，供迁移逻辑判断是否移动边界。
  for (auto &[hoid, op] : t.get()->op_map) {
    if (op.is_delete()) {
      deleted.insert(hoid);
    }
  }
  // 若删掉水位对象，PG 按本次版本保留旧水位，等全部提交后再唤醒等待者。
  std::optional<hobject_t> migration_watermark =
    parent->consider_updating_migration_watermark(deleted, at_version);
  // 生成可重复编码的对象事务，并补齐待复制的日志条目。
  generate_transaction(
    t,
    coll,
    log_entries,
    &op_t,
    &added,
    &removed,
    get_osdmap()->require_osd_release);
  // 消息只有一个新增和一个废弃临时对象槽位。
  ceph_assert(added.size() <= 1);
  ceph_assert(removed.size() <= 1);

  // 先按复制事务号登记 issue_repop 传来的总回调，让本地和远端共用一份状态。
  auto insert_res = in_progress_ops.insert(
    make_pair(
      tid,
      ceph::make_ref<InProgressOp>(
	tid, on_all_commit,
	orig_op, at_version)
      )
    );
  // 同一事务号不能覆盖仍在等待确认的操作。
  ceph_assert(insert_res.second);
  InProgressOp &op = *insert_res.first->second;


  // 主端和各参与分片各占一项，即使某个回填目标只收到空对象事务也要等它确认。
  op.waiting_for_commit.insert(
    parent->get_acting_recovery_backfill_shards().begin(),
    parent->get_acting_recovery_backfill_shards().end());

  // 先发副本消息，此时对象事务尚未附加主端自己的 PG 日志写入。
  issue_op(
    soid,
    at_version,
    tid,
    reqid,
    trim_to,
    pg_committed_to,
    // 空对象名表示这一方向没有临时对象变化。
    added.size() ? *(added.begin()) : hobject_t(),
    removed.size() ? *(removed.begin()) : hobject_t(),
    log_entries,
    hset_history,
    migration_watermark,
    &op,
    op_t);

  // 消息生成后在主端同步登记和注销临时对象。
  add_temp_objs(added);
  clear_temp_objs(removed);
  // 只有本次删除推动了水位才更新主端记录。
  if (migration_watermark) {
    get_parent()->update_migration_watermark(*migration_watermark);
  }

  // 发往副本的消息已独立保存编码日志，现在可移交原日志并追加主端元数据。
  parent->log_operation(
    std::move(log_entries),
    hset_history,
    trim_to,
    at_version,
    pg_committed_to,
    true,
    op_t);

  // 注册本地提交回调，异步完成时外层先取 PG 锁并检查期间是否重置。
  op_t.register_on_commit(
    parent->bless_context(
      new C_OSD_OnOpCommit(this, &op)));

  vector<ObjectStore::Transaction> tls;
  // 将带回调的事务移入存储层接收的批次。
  tls.push_back(std::move(op_t));

  // 交给本地存储队列，远端确认和本地提交没有固定的到达顺序。
  parent->queue_transactions(tls, op.op);
  // 非零版本入队后推进本地已应用位置，返回上层的首次 eval_repop 仍须检查 all_committed。
  if (at_version != eversion_t()) {
    parent->op_applied(at_version);
  }
}

// 在主端本地提交路径上尝试完成整笔复制写。
void ReplicatedBackend::op_commit(const ceph::ref_t<InProgressOp>& op)
{
  // PG 切换已销毁总回调时，迟到的本地通知直接退出。
  if (op->on_commit == nullptr) {
    // aborted
    return;
  }

  FUNCTRACE(cct);
  OID_EVENT_TRACE_WITH_MSG((op && op->op) ? op->op->get_req() : NULL, "OP_COMMIT_BEGIN", true);
  dout(10) << __func__ << ": " << op->tid << dendl;
  if (op->op) {
    op->op->mark_event("op_commit");
    op->op->pg_trace.event("op commit");
  }

  // 只注销本地分片，远端必须各自回报 ONDISK。
  op->waiting_for_commit.erase(get_parent()->whoami_shard());

  // 若远端先全部回包，或参与者只有本机，由本地提交触发总回调。
  if (op->waiting_for_commit.empty()) {
    // 同步进入上层 repop_all_committed，通知后不再持有该回调。
    op->on_commit->complete(0);
    op->on_commit = 0;
    // 清除事务号索引，当前回调仍持有操作引用。
    in_progress_ops.erase(op->tid);
  }
  // 检查在途表是否已空，尚有分片未提交就不会启动空闲计时。
  maybe_kick_pct_update();
}

// 主端将副本确认归到原复制事务，远端也可能是最后完成的一方。
void ReplicatedBackend::do_repop_reply(OpRequestRef op)
{
  // 补解码消息体后才能使用来源分片和落盘进度。
  static_cast<MOSDRepOpReply*>(op->get_nonconst_req())->finish_decode();
  auto r = op->get_req<MOSDRepOpReply>();
  ceph_assert(r->get_header().type == MSG_OSD_REPOPREPLY);

  op->mark_started();

  // must be replication.
  // 事务号定位本次复制，来源分片定位等待集合中的一项。
  ceph_tid_t rep_tid = r->get_tid();
  pg_shard_t from = r->from;

  // 已完成或被取消的事务不再有索引，迟到回包跳过归集。
  auto iter = in_progress_ops.find(rep_tid);
  if (iter != in_progress_ops.end()) {
    InProgressOp &ip_op = *iter->second;
    const MOSDOp *m = nullptr;
    if (ip_op.op)
      m = ip_op.op->get_req<MOSDOp>();

    if (m)
      dout(7) << __func__ << ": tid " << ip_op.tid << " op " //<< *m
	      << " ack_type " << (int)r->ack_type
	      << " from " << from
	      << dendl;
    else
      dout(7) << __func__ << ": tid " << ip_op.tid << " (no op) "
	      << " ack_type " << (int)r->ack_type
	      << " from " << from
	      << dendl;

    // oh, good.

    // 只有携带落盘标志的回复才满足提交条件，单独的 ACK 不算。
    if (r->ack_type & CEPH_OSD_FLAG_ONDISK) {
      // 事务仍在表中时重复的落盘确认会触发断言。
      ceph_assert(ip_op.waiting_for_commit.count(from));
      // 只移除回包分片，本机若已先提交，此时可能直接清空集合。
      ip_op.waiting_for_commit.erase(from);
      if (ip_op.op) {
	ip_op.op->mark_event("sub_op_commit_rec");
	ip_op.op->pg_trace.event("sub_op_commit_rec");
      }
      if (ip_op.cross_zone_write_dispatch_time.contains(from)) {
        utime_t lat = ceph_clock_now() - ip_op.cross_zone_write_dispatch_time[from];
        get_parent()->get_logger()->tinc(l_osd_stretch_cross_zone_write_lat, lat);
        get_parent()->get_logger()->hinc(l_osd_stretch_cross_zone_write_lat_hist,
                                         lat.to_nsec(), 0);
      }
    } else {
      // legacy peer; ignore
    }

    // 即使是旧式确认，只要匹配在途事务仍会报告同伴的完整落盘位置。
    parent->update_peer_last_complete_ondisk(
      from,
      r->get_last_complete_ondisk());

    // 本地已经提交且这条回复补齐最后一个分片时，由消息路径通知上层。
    if (ip_op.waiting_for_commit.empty() &&
        ip_op.on_commit) {
      // 总回调经 repop_all_committed 再进 eval_repop，未取消的普通写此时才可回复客户端。
      ip_op.on_commit->complete(0);
      ip_op.on_commit = 0;
      // 完成后立即撤销索引，防止后续消息再次触发总回调。
      in_progress_ops.erase(iter);
    }
  }
  // 未匹配到事务也会检查当前是否满足空闲通知条件。
  maybe_kick_pct_update();
}

// 按线上编码顺序把一段键或值并入已有的 OMAP 校验和。
static uint32_t crc32_netstring(const uint32_t orig_crc, std::string_view data)
{
  // XXX: This function MUST be compliant with the bufferlist marshalling format!
  // Otherwise scrubs-during-upgrade will explode.
  // len must use ceph_le32 to guarantee little-endian encoding on all platforms,
  // matching Ceph's encode() wire format regardless of host byte order.
  // See test: Crc32c.OmapDigestLengthFieldIsLittleEndian
  // 先写四字节小端长度，避免不同架构算出不同摘要。
  ceph_le32 len{static_cast<uint32_t>(data.length())};
  auto crc = ceph_crc32c(orig_crc, (unsigned char*)&len, sizeof(len));
  // 再续算实际内容，空串也已计入长度字段。
  crc = ceph_crc32c(crc, (unsigned char*)data.data(), data.length());

#ifndef NDEBUG
  // let's verify the compatibility but, due to performance penalty,
  // only in debug builds.
  ceph::bufferlist bl;
  bl.append(data);
  ceph::bufferlist bl_encoded;
  encode(bl, bl_encoded);
  ceph_assert(bl_encoded.crc32c(orig_crc) == crc);
  // also as string view -- for the sake of keys
  ceph::bufferlist sv_encoded;
  encode(data, sv_encoded);
  ceph_assert(sv_encoded.crc32c(orig_crc) == crc);
#endif
  return crc;
}


// 每轮读取一段对象数据，用构建器保存下次继续校验的位置。
std::optional<int32_t> ReplicatedBackend::be_deep_scrub_read_data(
    const Scrub::ScrubCounterSet &io_counters,
    const hobject_t& poid,
    ScrubMapBuilder& pos,
    ScrubMap::object& smap_object)
{
  // 仅从偏移零开始时初始化摘要，后续分段沿用前次结果。
  if (pos.data_pos == 0) {
    pos.data_hash = bufferhash(-1);
  }
  // 负位置已表示数据阶段结束，不能参与剩余长度运算。
  ceph_assert(pos.data_pos >= 0);  // also simplifies subtraction below
  const uint64_t stride = cct->_conf->osd_deep_scrub_stride;

  // note re the '1' (and not '0') in the next line: we should never
  // reach here with pos == size != 0, as that is caught by the check
  // after the 'read'. But if size==0, we do want to try to read
  // something (and get EOF).
  uint64_t to_read{1};
  // 非空剩余区间按配置步长和剩余字节数中较小者读取。
  if (std::cmp_greater(smap_object.size, pos.data_pos)) {
    to_read = std::min(stride, smap_object.size - pos.data_pos);
    // the implicit 'else' is to_read = 1.
  }

  auto& perf_logger = *(get_parent()->get_logger());
  perf_logger.inc(io_counters.read_cnt);
  bufferlist bl;
  // 从本地分片的当前字节偏移读取，附带巡检专用缓存提示。
  const int r = store->read(
      ch,
      ghobject_t(poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      pos.data_pos, to_read, bl, scrub_fadvise_flags);
  // 读失败记到该对象上，返回零让上层结束本对象的处理。
  if (r < 0) {
    dout(5) << fmt::format(
                   "{}: {} got {} on read, read_error", __func__, poid, r)
            << dendl;
    smap_object.read_error = true;
    return 0;
  }
  // 仅把实际读出的内容累入摘要。
  if (r > 0) {
    pos.data_hash << bl;
    perf_logger.inc(io_counters.read_bytes, r);
  }
  // 按实际字节数推进，遇到短读或达到预期大小即收尾。
  pos.data_pos += r;
  if (std::cmp_greater_equal(pos.data_pos, smap_object.size) ||
      std::cmp_less(r, to_read)) {
    // done with bytes
    // 保存最终摘要，并单独标记摘要有效以区别于未计算。
    smap_object.digest = pos.data_hash.digest();
    smap_object.digest_present = true;
    dout(10) << fmt::format(
                    "{}: {} read {} bytes total ({} now; expected:{}; "
                    "obj-size:{}), done with data. Digest {:#x}",
                    __func__, poid, pos.data_pos, r, to_read, smap_object.size,
                    smap_object.digest)
             << dendl;
    // 负一标识后续轮次可跳过数据阶段。
    pos.data_pos = -1;
    // the caller is not required to return immediately, and may continue
    // analyzing the object.
    // 空返回值允许调用者在本轮继续检查 OMAP。
    return std::nullopt;
  }
  dout(10) << fmt::format(
                  "{}: {} read {} bytes total ({} now; obj-size:{}), more data "
                  "to read. Digest so far: {:#x}",
                  __func__, poid, pos.data_pos, r, smap_object.size,
                  pos.data_hash.digest())
           << dendl;
  // 仍有数据时让出本轮，保留偏移和中间摘要。
  return -EINPROGRESS;
}


// 先完成对象数据校验，再跨多轮遍历 OMAP 并汇总大小。
int ReplicatedBackend::be_deep_scrub(
  const Scrub::ScrubCounterSet& io_counters,
  const hobject_t &poid,
  ScrubMap &map,
  ScrubMapBuilder &pos,
  ScrubMap::object& smap_object)
{
  dout(10) << fmt::format("{} {} pos {}", __func__, poid, pos) << dendl;
  auto& perf_logger = *(get_parent()->get_logger());

  {
    // possible debug sleep
    utime_t sleeptime;
    sleeptime.set_from_double(cct->_conf->osd_debug_deep_scrub_sleep);
    if (sleeptime != utime_t()) {
      lgeneric_derr(cct) << __func__ << " sleeping for " << sleeptime << dendl;
      sleeptime.sleep();
    }
  }

  // 核对当前位置仍指向本对象，避免沿用另一个对象的中间摘要。
  ceph_assert(poid == pos.ls[pos.pos]);
  // 数据阶段完成后重入只需继续遍历键值。
  if (!pos.data_done()) {
    // 分段读取要求暂停或出现读错时，直接把结果交给上层。
    if (auto maybe_must_rtrn =
            be_deep_scrub_read_data(io_counters, poid, pos, smap_object);
        maybe_must_rtrn) {
      // either -EINPROGRESS or a 0 (which means read error)
      return *maybe_must_rtrn;
    }
  }

  // omap header
  // 尚无续读键时初始化摘要并读取一次头部。
  if (pos.omap_pos.empty()) {
    pos.omap_hash = -1;

    perf_logger.inc(io_counters.omapgetheader_cnt);
    bufferlist hdrbl;
    // 允许存储层返回读错，以便将损坏记到巡检结果。
    int r = store->omap_get_header(
      ch,
      ghobject_t(
	poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      &hdrbl, true);
    // 头部读错时标记对象并结束，不能用缺少头部的摘要做比较。
    if (r == -EIO) {
      dout(20) << __func__ << "  " << poid << " got "
	       << r << " on omap header read, read_error" << dendl;
      smap_object.read_error = true;
      return 0;
    }
    // 只有成功取得的非空头部才参与后续键值校验。
    if (r == 0 && hdrbl.length()) {
      bool encoded = false;
      dout(25) << "CRC header " << cleanbin(hdrbl, encoded, true) << dendl;
      pos.omap_hash = hdrbl.crc32c(pos.omap_hash);
      perf_logger.inc(io_counters.omapgetheader_bytes, hdrbl.length());
    }
  }

  // omap

  perf_logger.inc(io_counters.omapget_cnt);
  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
  // 从上轮尚未计入摘要的键开始，包含该键本身。
  auto result = store->omap_iterate(
    ch,
    ghobject_t{
      poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard},
    // try to seek as many keys-at-once as possible for the sake of performance.
    // note complexity should be logarithmic, so seek(n/2) + seek(n/2) is worse
    // than just seek(n).
    ObjectStore::omap_iter_seek_t{
      .seek_position = pos.omap_pos,
      .seek_type = omap_iter_seek_t::LOWER_BOUND
    },
    [&pos, first=true, max=cct->_conf->osd_deep_scrub_keys]
    (std::string_view key, std::string_view value) mutable {
      // 先扣减键预算，首键保留旧实现的特殊处理。
      --max;
      if (first) {
        first = false; // preserve exact compat on `max` with old code
      } else if (max == 0) {
        // 保存尚未处理的键并停止，下一轮从它继续。
        pos.omap_pos = key;
        return ObjectStore::omap_iter_ret_t::STOP;
      }
      // 大小只累计值的字节数，摘要则依次计入键和值。
      pos.omap_bytes += value.length();
      ++pos.omap_keys;
      pos.omap_hash = crc32_netstring(pos.omap_hash, key);
      pos.omap_hash = crc32_netstring(pos.omap_hash, value);
      return ObjectStore::omap_iter_ret_t::NEXT;
    });
  // 迭代失败向上传递读错，尚有键时请求继续当前对象。
  if (result < 0) {
    return -EIO;
  } else if (const auto more = static_cast<bool>(result); more) {
    return -EINPROGRESS;
  }

  // we have the full omap now. Finalize the perf counting
  perf_logger.inc(io_counters.omapget_bytes, pos.omap_bytes);

  // 键数或值总字节数任一超过阈值就记录大 OMAP。
  if (pos.omap_keys > cct->_conf->
	osd_deep_scrub_large_omap_object_key_threshold ||
      pos.omap_bytes > cct->_conf->
	osd_deep_scrub_large_omap_object_value_sum_threshold) {
    dout(25) << __func__ << " " << poid
	     << " large omap object detected. Object has " << pos.omap_keys
	     << " keys and size " << pos.omap_bytes << " bytes" << dendl;
    // 保存对象级计数并在本次巡检映射中标记发现异常。
    smap_object.large_omap_object_found = true;
    smap_object.large_omap_object_key_count = pos.omap_keys;
    smap_object.large_omap_object_value_size = pos.omap_bytes;
    map.has_large_omap_object_errors = true;
  }

  // 全部键值遍历完才发布 OMAP 摘要。
  smap_object.omap_digest = pos.omap_hash;
  smap_object.omap_digest_present = true;
  dout(20) << __func__ << " done with " << poid << " omap_digest "
	   << std::hex << smap_object.omap_digest << std::dec << dendl;

  // Sum up omap usage
  // 有键或值时把用量留给 PG 统计汇总。
  if (pos.omap_keys > 0 || pos.omap_bytes > 0) {
    dout(25) << __func__ << " adding " << pos.omap_keys << " keys and "
             << pos.omap_bytes << " bytes to pg_stats sums" << dendl;
    map.has_omap_keys = true;
    smap_object.object_omap_bytes = pos.omap_bytes;
    smap_object.object_omap_keys = pos.omap_keys;
  }

  // done!
  return 0;
}

// 副本将一条恢复推送里的所有对象块写入同一事务。
void ReplicatedBackend::_do_push(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGPush>();
  ceph_assert(m->get_type() == MSG_OSD_PG_PUSH);
  pg_shard_t from = m->from;

  op->mark_started();

  vector<PushReplyOp> replies;
  // 整批共用存储事务，每块分别生成确认项。
  ObjectStore::Transaction t{get_parent()->min_peer_features()};
  // 命中空间保护线会中止进程，不能向主端回报写入成功。
  if (get_parent()->check_failsafe_full()) {
    ceph_abort_msg("Out of space (failsafe) processing push request");
  }
  // 按消息顺序为每个对象块保留一个对应的回复位置。
  for (vector<PushOp>::const_iterator i = m->pushes.begin();
       i != m->pushes.end();
       ++i) {
    replies.push_back(PushReplyOp());
    // 把修复标志传给本地恢复路径，暂不发送确认。
    handle_push(from, *i, &(replies.back()), &t, m->is_repair);
  }

  // 回复沿用请求的优先级和映射边界，并标明本分片身份。
  MOSDPGPushReply *reply = new MOSDPGPushReply;
  reply->from = get_parent()->whoami_shard();
  reply->set_priority(m->get_priority());
  reply->pgid = get_info().pgid;
  reply->map_epoch = m->map_epoch;
  reply->min_epoch = m->min_epoch;
  // 移入所有确认后才能计算整条回复的调度代价。
  reply->replies.swap(replies);
  reply->compute_cost(cct);

  // 直到应用和提交两类通知都结束才沿原连接发送恢复确认。
  t.register_on_complete(
    new PG_SendMessageOnConn(
      get_parent(), reply, m->get_connection()));

  // 回调随事务一起移交存储队列。
  get_parent()->queue_transaction(std::move(t));
}

// 主端拉取完成后，在恢复线程继续把对象推给仍缺失的副本。
struct C_ReplicatedBackend_OnPullComplete : GenContext<ThreadPool::TPHandle&> {
  // 借用后端查找跨批次保存的拉取状态。
  ReplicatedBackend *bc;
  // 只携带本地已收齐的对象及其累计恢复量。
  list<ReplicatedBackend::pull_complete_info> to_continue;
  // 后续推送沿用拉取响应的优先级。
  int priority;
  // 接管完成清单，避免依赖收包栈上的容器。
  C_ReplicatedBackend_OnPullComplete(
    ReplicatedBackend *bc,
    int priority,
    list<ReplicatedBackend::pull_complete_info> &&to_continue)
    : bc(bc), to_continue(std::move(to_continue)), priority(priority) {}

  // 恢复线程逐个接续对象，最后合并派发下一轮消息。
  void finish(ThreadPool::TPHandle &handle) override {
    // 为本轮转推创建独立批次。
    ReplicatedBackend::RPGHandle *h = bc->_open_recovery_op();
    for (auto &&i: to_continue) {
      // 完成前只撤销来源索引，正向记录须留到这里取得对象上下文。
      auto j = bc->pulling.find(i.hoid);
      ceph_assert(j != bc->pulling.end());
      // 先保留对象引用，再释放拉取锁并移除正向进度。
      ObjectContextRef obc = j->second.obc;
      bc->clear_pull(j, false /* already did it */);
      ceph_assert(obc);
      // 本地数据可供读取后，重新检查哪些同伴仍需该对象。
      int started = bc->start_pushes(i.hoid, obc, h);
      // 转推准备失败时清掉目标状态，并把本机报告为失败的数据源。
      if (started < 0) {
	bc->pushing[i.hoid].clear();
	bc->get_parent()->on_failed_pull(
	  { bc->get_parent()->whoami_shard() },
	  i.hoid, obc->obs.oi.version);
      // 无需继续推送时直接报告全局恢复完成。
      } else if (!started) {
	bc->get_parent()->on_global_recover(
	  i.hoid, i.stat, false);
      }
      // 每处理一个对象就刷新线程池超时，避免整批共用一次期限。
      handle.reset_tp_timeout();
    }
    // 按原优先级发送本轮准备好的请求并回收句柄。
    bc->run_recovery_op(h, priority);
  }

  // 用已拉取的数据量估算转推读取开销。
  /// Estimate total data reads required to perform pushes
  uint64_t estimate_push_costs() const {
    uint64_t cost = 0;
    // 累加的是恢复字节数，不按待推目标数重复计算。
    for (const auto &i: to_continue) {
      cost += i.stat.num_bytes_recovered;
    }
    return cost;
  }
};

// 主端接收拉取结果，把未收齐的对象和可转推的对象分开续接。
void ReplicatedBackend::_do_pull_response(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGPush>();
  ceph_assert(m->get_type() == MSG_OSD_PG_PUSH);
  pg_shard_t from = m->from;

  op->mark_started();

  // 末尾始终预留一个空槽，只有需要续拉才消耗它。
  vector<PullOp> replies(1);
  // 空间触及保护线时中止，不能再接纳恢复数据。
  if (get_parent()->check_failsafe_full()) {
    ceph_abort_msg("Out of space (failsafe) processing pull response (push).");
  }

  // 当前消息内的所有写入共享一次本地事务完成通知。
  ObjectStore::Transaction t{get_parent()->min_peer_features()};
  list<pull_complete_info> to_continue;
  // 逐块生成写入指令，已完成对象另存到续作清单。
  for (vector<PushOp>::const_iterator i = m->pushes.begin();
       i != m->pushes.end();
       ++i) {
    bool more = handle_pull_response(from, *i, &(replies.back()), &to_continue, &t);
    // 当前槽已填入续拉请求时才追加新空槽。
    if (more)
      replies.push_back(PullOp());
  }
  // 本批至少收齐一个对象才创建转推任务。
  if (!to_continue.empty()) {
    C_ReplicatedBackend_OnPullComplete *c =
      new C_ReplicatedBackend_OnPullComplete(
	this,
	m->get_priority(),
	std::move(to_continue));
    // 完成通知只负责排队，恢复线程若发现 PG 已重置就销毁续作，不再查 pulling。
    t.register_on_complete(
      new PG_RecoveryQueueAsync(
	get_parent(),
	get_parent()->bless_unlocked_gencontext(c),
        std::max<uint64_t>(1, c->estimate_push_costs())));
  }
  // 去掉未使用的末尾槽，防止发送空对象请求。
  replies.erase(replies.end() - 1);

  // 仍有未完成的对象才沿原连接请求下一块。
  if (replies.size()) {
    MOSDPGPull *reply = new MOSDPGPull;
    reply->from = parent->whoami_shard();
    reply->set_priority(m->get_priority());
    reply->pgid = get_info().pgid;
    reply->map_epoch = m->map_epoch;
    reply->min_epoch = m->min_epoch;
    // 移交所有续拉进度后按整批计算调度代价。
    reply->set_pulls(std::move(replies));
    reply->compute_cost(cct);

    // 让下一块请求等本轮应用和提交都结束，限制同一拉取的在途数据。
    t.register_on_complete(
      new PG_SendMessageOnConn(
	get_parent(), reply, m->get_connection()));
  }

  // 提交本轮写入，后续发送和转推由已注册的回调接手。
  get_parent()->queue_transaction(std::move(t));
}

// 源端把拉取请求逐个转换成发回请求者的推送块。
void ReplicatedBackend::do_pull(OpRequestRef op)
{
  MOSDPGPull *m = static_cast<MOSDPGPull *>(op->get_nonconst_req());
  ceph_assert(m->get_type() == MSG_OSD_PG_PULL);
  pg_shard_t from = m->from;

  map<pg_shard_t, vector<PushOp> > replies;
  // 取出请求列表，每个请求对应一项数据或空版本失败响应。
  for (auto& i : m->take_pulls()) {
    replies[from].push_back(PushOp());
    // 从请求携带的恢复位置开始组装本块。
    handle_pull(from, i, &(replies[from].back()));
  }
  // 按原优先级批量返回给拉取方。
  send_pushes(m->get_priority(), replies);
}

// 发送端收到恢复确认后，按对象决定续推或结束。
void ReplicatedBackend::do_push_reply(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGPushReply>();
  ceph_assert(m->get_type() == MSG_OSD_PG_PUSH_REPLY);
  pg_shard_t from = m->from;

  vector<PushOp> replies(1);
  // 一条回复可能同时确认多个对象，逐项检查同一来源的进度。
  for (vector<PushReplyOp>::const_iterator i = m->replies.begin();
       i != m->replies.end();
       ++i) {
    // 只有确实生成了下一块时才保留当前输出槽。
    bool more = handle_push_reply(from, *i, &(replies.back()));
    if (more)
      replies.push_back(PushOp());
  }
  // 删除最后的空槽，避免已完成对象产生多余推送。
  replies.erase(replies.end() - 1);

  map<pg_shard_t, vector<PushOp> > _replies;
  // 将剩余块归到回包分片，继续按消息容量拆批发送。
  _replies[from].swap(replies);
  send_pushes(m->get_priority(), _replies);
}

// 为一个目标分片组装复制消息，按该目标的恢复进度选择事务内容。
Message * ReplicatedBackend::generate_subop(
  const hobject_t &soid,
  const eversion_t &at_version,
  ceph_tid_t tid,
  osd_reqid_t reqid,
  eversion_t pg_trim_to,
  eversion_t pg_committed_to,
  hobject_t new_temp_oid,
  hobject_t discard_temp_oid,
  const bufferlist &log_entries,
  std::optional<pg_hit_set_history_t> &hset_hist,
  std::optional<hobject_t> &migration_watermark,
  ObjectStore::Transaction &op_t,
  pg_shard_t peer,
  const pg_info_t &pinfo)
{
  // 请求标志包含 ACK 和 ONDISK，主端只凭后者扣减等待集合。
  int acks_wanted = CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK;
  // forward the write/update/whatever
  // 同时携带原请求标识和本次复制事务号，后者用于汇集确认。
  MOSDRepOp *wr = new MOSDRepOp(
    reqid, parent->whoami_shard(),
    spg_t(get_info().pgid.pgid, peer.shard),
    soid, acks_wanted,
    get_osdmap_epoch(),
    parent->get_last_peering_reset_epoch(),
    tid, at_version);

  // ship resulting transaction, log entries, and pg_stats
  // 本池对象同时越过主端已启动和目标已完成的回填位置，或异步恢复目标仍缺该对象时，省去对象操作。
  if (!parent->should_send_op(peer, soid)) {
    ObjectStore::Transaction t;
    // 对端仍要解码事务并写 PG 日志，所以空事务也要编码。
    encode(t, wr->get_data());
  } else {
    bufferlist p, d;
    // 按共同特性编码对象操作，分离后的载荷和数据走不同消息段。
    op_t.encode(p, d, get_parent()->min_peer_features());
    // 有独立数据段时将事务描述放到中间段。
    if (d.length() != 0) {
      wr->set_txn_payload(p);
      wr->set_data(d);
    } else {
      // Pre-tentacle format - everything in data
      // 没有独立数据段时接收方从数据段解码整笔事务。
      wr->set_data(p);
    }
  }

  // 即便省略对象修改，副本仍需用日志推进版本。
  wr->logbl = log_entries;

  // 回填未完成的分片沿用自己的统计，完整分片采用主端更新后的统计。
  if (pinfo.is_incomplete())
    wr->pg_stats = pinfo.stats;  // reflects backfill progress
  else
    wr->pg_stats = get_info().stats;

  // 日志裁剪位置与已提交位置分别传递，不能互相替代。
  wr->pg_trim_to = pg_trim_to;

  // this feature is from 2019 (6f12bf27cb91), assume present
  // 要求参与者支持携带提交进度的复制消息格式。
  ceph_assert(HAVE_FEATURE(parent->min_peer_features(), OSD_REPOP_MLCOD));
  wr->pg_committed_to = pg_committed_to;

  // 同步临时对象的增删，使未收到对象操作的副本也能清理旧对象。
  wr->new_temp_oid = new_temp_oid;
  wr->discard_temp_oid = discard_temp_oid;
  // 捎带本次可选的命中集历史和迁移水位更新。
  wr->updated_hit_set_history = hset_hist;
  wr->migration_watermark = migration_watermark;
  return wr;
}

// 主端复用同一份编码日志，逐个构造并发送目标专属的复制请求。
void ReplicatedBackend::issue_op(
  const hobject_t &soid,
  const eversion_t &at_version,
  ceph_tid_t tid,
  osd_reqid_t reqid,
  eversion_t pg_trim_to,
  eversion_t pg_committed_to,
  hobject_t new_temp_oid,
  hobject_t discard_temp_oid,
  const vector<pg_log_entry_t> &log_entries,
  std::optional<pg_hit_set_history_t> &hset_hist,
  std::optional<hobject_t> &migration_watermark,
  InProgressOp *op,
  ObjectStore::Transaction &op_t)
{
  // 仅有本机时跳过网络分发，本地提交仍需注销自身。
  if (parent->get_acting_recovery_backfill_shards().size() > 1) {
    if (op->op) {
      op->op->pg_trace.event("issue replication ops");
      ostringstream ss;
      set<pg_shard_t> replicas = parent->get_acting_recovery_backfill_shards();
      replicas.erase(parent->whoami_shard());
      ss << "waiting for subops from " << replicas;
      op->op->mark_sub_op_sent(ss.str());
    }

    // avoid doing the same work in generate_subop
    bufferlist logs;
    // 日志对所有目标相同，在遍历前只编码一次。
    encode(log_entries, logs);

    // 遍历与等待集合相同的参与者，本地走独立的存储队列。
    for (const auto& shard : get_parent()->get_acting_recovery_backfill_shards()) {
      if (shard == parent->whoami_shard()) continue;
      // 读取该目标的回填状态以选择消息中的统计。
      const pg_info_t &pinfo = parent->get_shard_info().find(shard)->second;

      Message *wr;
      // 对每个远端都生成消息，空对象事务也保留确认义务。
      wr = generate_subop(
	  soid,
	  at_version,
	  tid,
	  reqid,
	  pg_trim_to,
	  pg_committed_to,
	  new_temp_oid,
	  discard_temp_oid,
	  logs,
	  hset_hist,
	  migration_watermark,
	  op_t,
	  shard,
	  pinfo);
      if (op->op && op->op->pg_trace)
wr->trace.init("replicated op", nullptr, &op->op->pg_trace);
      if (is_cross_zone(shard)) {
        op->cross_zone_write_dispatch_time[shard] = ceph_clock_now();
        uint64_t bytes = wr->get_data().length();
        get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_write_ops);
        get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_write_bytes, bytes);
      }
      // 发送只移交消息，确认由后续的 do_repop_reply 接收。
      get_parent()->send_message_osd_cluster(
	  shard.osd, wr, get_osdmap_epoch());
    }
  }
}

// sub op modify
// 副本重建对象操作，单独补入本地日志，再把两个事务一起排队。
void ReplicatedBackend::do_repop(OpRequestRef op)
{
  // 补齐延迟解码的字段后再访问对象和日志。
  static_cast<MOSDRepOp*>(op->get_nonconst_req())->finish_decode();
  auto m = op->get_req<MOSDRepOp>();
  int msg_type = m->get_type();
  ceph_assert(MSG_OSD_REPOP == msg_type);

  const hobject_t& soid = m->poid;

  dout(10) << __func__ << " " << soid
           << " v " << m->version
	   << (m->logbl.length() ? " (transaction)" : " (parallel exec")
	   << " " << m->logbl.length()
	   << dendl;


  // sanity checks
  // 请求的映射版本不能早于当前 PG 区间。
  ceph_assert(m->map_epoch >= get_info().history.same_interval_since);

  dout(30) << __func__ << " missing before " << get_parent()->get_log().get_missing().get_items() << dendl;
  // 写入可能与副本巡检范围冲突，先让 PG 判断是否抢占巡检。
  parent->maybe_preempt_replica_scrub(soid);

  // 保存请求来源，提交时将确认发回这个 OSD。
  int ackerosd = m->get_source().num();

  op->mark_started();

  // 共享状态随提交回调存活，两个事务随后会从中移走。
  RepModifyRef rm(std::make_shared<RepModify>(get_parent()->min_peer_features()));
  // 保留原消息和回包地址，供提交时关联原事务号。
  rm->op = op;
  rm->ackerosd = ackerosd;
  // 记录处理日志前的完整版本，回包报告该快照而非直接使用本次写版本。
  rm->last_complete = get_info().last_complete;
  // 另存开始时的映射版本，回调有效性由外层包装检查。
  rm->epoch_started = get_osdmap_epoch();

  // 对象事务可以为空，但必须带有编码后的日志列表。
  ceph_assert(m->logbl.length());
  // shipped transaction and log entries
  vector<pg_log_entry_t> log;

  // 分别取得中间段和数据段的游标，兼容两种事务布局。
  auto p = const_cast<bufferlist&>(m->get_middle()).cbegin();
  auto d = const_cast<bufferlist&>(m->get_data()).cbegin();
  // 没有中间段时两个参数共用数据游标，按旧格式连续解码。
  rm->opt.decode(m->get_middle().length() != 0 ?  p : d, d);

  // 非默认对象名才表示主端开始跟踪临时对象。
  if (m->new_temp_oid != hobject_t()) {
    dout(20) << __func__ << " start tracking temp " << m->new_temp_oid << dendl;
    add_temp_obj(m->new_temp_oid);
  }
  // 收到废弃标记时，即使未收到实际对象操作也要终止跟踪。
  if (m->discard_temp_oid != hobject_t()) {
    dout(20) << __func__ << " stop tracking temp " << m->discard_temp_oid << dendl;
    // 空事务不会自行移走临时对象，需在本地事务中显式删除。
    if (rm->opt.empty()) {
      dout(10) << __func__ << ": removing object " << m->discard_temp_oid
	       << " since we won't get the transaction" << dendl;
      rm->localt.remove(coll, ghobject_t(m->discard_temp_oid));
    }
    // 撤销内存中的临时对象登记。
    clear_temp_obj(m->discard_temp_oid);
  }
  // 只在消息携带新水位时更新本地迁移状态。
  if (m->migration_watermark) {
    get_parent()->update_migration_watermark(*m->migration_watermark);
  }

  p = const_cast<bufferlist&>(m->logbl).begin();
  // 解码主端生成的日志，随后交给本地 PG 记账。
  decode(log, p);
  // 提示存储层副本写入的数据无需长期驻留缓存。
  rm->opt.set_fadvise_flag(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);

  bool update_snaps = false;
  // 以实际收到的对象操作决定是否立即更新快照映射，空事务留待恢复。
  if (!rm->opt.empty()) {
    // If the opt is non-empty, we infer we are before
    // last_backfill (according to the primary, not our
    // not-quite-accurate value), and should update the
    // collections now.  Otherwise, we do it later on push.
    update_snaps = true;
  }

  // flag set to true during async recovery
  bool async = false;
  // 用本地缺失表判断这次日志是否还要推进待恢复版本。
  pg_missing_tracker_t pmissing = get_parent()->get_local_missing();
  // 是否推进缺失记录由本地缺失表决定，不能仅凭收到空事务就认定为异步恢复。
  if (pmissing.is_missing(soid)) {
    async = true;
    dout(30) << __func__ << " is_missing " << pmissing.is_missing(soid) << dendl;
    // 依次把每条新日志反映到本地缺失记录中。
    for (auto &&e: log) {
      dout(30) << " add_next_event entry " << e << dendl;
      get_parent()->add_local_next_event(e);
      dout(30) << " entry is_delete " << e.is_delete() << dendl;
    }
  }

  // 先采用主端为该分片选择的统计，再写本地 PG 日志。
  parent->update_stats(m->pg_stats);
  // 把裁剪位置、提交位置和快照更新选择一起交给本地日志事务。
  parent->log_operation(
    std::move(log),
    m->updated_hit_set_history,
    m->pg_trim_to,
    m->version, /* Replicated PGs don't have rollback info */
    m->pg_committed_to,
    update_snaps,
    rm->localt,
    async);

  // 即使 opt 为空也要挂提交回调，存储层会汇集同一批次中两个事务的回调。
  rm->opt.register_on_commit(
    parent->bless_context(
      new C_OSD_RepModifyCommit(this, rm)));
  vector<ObjectStore::Transaction> tls;
  tls.reserve(2);
  // 先移出本地元数据事务，再移出带回调的对象事务，回调持有的 rm 仍保留原请求。
  tls.push_back(std::move(rm->localt));
  tls.push_back(std::move(rm->opt));
  // 两者一起入队，此时还没有发送 ONDISK。
  parent->queue_transactions(tls, op);
  // op is cleaned up by oncommit/onapply when both are executed
  dout(30) << __func__ << " missing after" << get_parent()->get_log().get_missing().get_items() << dendl;
}

// 副本收到存储提交通知后更新完整落盘位置并回报主端。
void ReplicatedBackend::repop_commit(RepModifyRef rm)
{
  rm->op->mark_commit_sent();
  rm->op->pg_trace.event("sup_op_commit");
  // 标记这次副本修改已提交，发送消息仍在后面。
  rm->committed = true;

  // send commit.
  // 从保留的请求中取得复制事务号和最小映射版本。
  auto m = rm->op->get_req<MOSDRepOp>();
  ceph_assert(m->get_type() == MSG_OSD_REPOP);
  dout(10) << __func__ << " on op " << *m
	   << ", sending commit to osd." << rm->ackerosd
	   << dendl;
  // 断言当前映射仍将原发送端标为 up，这不保证网络可达。
  ceph_assert(get_osdmap()->is_up(rm->ackerosd));

  // 使用接收请求时保存的完整进度，避免把之后的内存进度提前算作落盘。
  get_parent()->update_last_complete_ondisk(rm->last_complete);

  // 回包沿用原复制事务号，以本分片身份报告 ONDISK。
  MOSDRepOpReply *reply = new MOSDRepOpReply(
    m,
    get_parent()->whoami_shard(),
    0, get_osdmap_epoch(), m->get_min_epoch(), CEPH_OSD_FLAG_ONDISK);
  // 单独携带完整落盘位置，供主端更新同伴进度。
  reply->set_last_complete_ondisk(rm->last_complete);
  // 提高确认优先级，减少主端等待提交的时间。
  reply->set_priority(CEPH_MSG_PRIO_HIGH); // this better match ack priority!
  reply->trace = rm->op->pg_trace;
  // 经集群通道发回主端，客户端回复由主端另行决定。
  get_parent()->send_message_osd_cluster(
    rm->ackerosd, reply, get_osdmap_epoch());

  log_subop_stats(get_parent()->get_logger(), rm->op, l_osd_sop_w);
}


// ===========================================================

// 推送头对象时，从目标缺失的字节中扣除可借用旧克隆的部分。
void ReplicatedBackend::calc_head_subsets(
  ObjectContextRef obc, SnapSet& snapset, const hobject_t& head,
  const pg_missing_t& missing,
  const hobject_t &last_backfill,
  interval_set<uint64_t>& data_subset,
  map<hobject_t, interval_set<uint64_t>>& clone_subsets,
  ObcLockManager &manager)
{
  dout(10) << "calc_head_subsets " << head
	   << " clone_overlap " << snapset.clone_overlap << dendl;

  // 先以当前对象长度限定范围，零长对象没有数据区间。
  uint64_t size = obc->obs.oi.size;
  if (size)
    data_subset.insert(0, size);

  // 此路径要求同伴支持按缺失记录中的脏区间恢复。
  ceph_assert(HAVE_FEATURE(parent->min_peer_features(), SERVER_OCTOPUS));
  const auto it = missing.get_items().find(head);
  // 目标必须确有此对象的缺失记录，才能取出脏区间。
  ceph_assert(it != missing.get_items().end());
  // 只保留对象长度内需要修复的部分。
  data_subset.intersection_of(it->second.clean_regions.get_dirty_regions());
  dout(10) << "calc_head_subsets " << head
	   << " data_subset " << data_subset << dendl;

  // 池允许克隆不完整时，不能依据重叠关系复用内容。
  if (get_parent()->get_pool().allow_incomplete_clones()) {
    dout(10) << __func__ << ": caching (was) enabled, skipping clone subsets" << dendl;
    return;
  }

  // 关闭重叠恢复后保留全部待传脏区间。
  if (!cct->_conf->osd_recover_clone_overlap) {
    dout(10) << "calc_head_subsets " << head << " -- osd_recover_clone_overlap disabled" << dendl;
    return;
  }


  interval_set<uint64_t> cloning;
  interval_set<uint64_t> prev;
  hobject_t c = head;
  // 从整个头对象开始，沿快照链逐步缩小共同范围。
  if (size)
    prev.insert(0, size);

  // 从最新克隆向旧版本找第一个可安全复用的来源。
  for (int j=snapset.clones.size()-1; j>=0; j--) {
    c.snap = snapset.clones[j];
    // 跨过多个版本仍相同的字节必须在每段重叠范围内。
    prev.intersection_of(snapset.clone_overlap[snapset.clones[j]]);
    // 目标不能缺该克隆，且它须位于回填边界之前，本地还要能读到对象信息并取得读锁。
    if (!missing.is_missing(c) &&
	c < last_backfill &&
	objects_get_attr(c, OI_ATTR, nullptr) >= 0 &&
	get_parent()->try_lock_for_read(c, manager)) {
      dout(10) << "calc_head_subsets " << head << " has prev " << c
	       << " overlap " << prev << dendl;
      // 找到可锁定的来源就停止，锁交由本次恢复状态持有。
      cloning = prev;
      break;
    }
    dout(10) << "calc_head_subsets " << head << " does not have prev " << c
	     << " overlap " << prev << dendl;
  }

  // 只克隆确实需要修复的区间，避免覆盖其余内容。
  cloning.intersection_of(data_subset);
  // 没有交集就保留原传输计划，已取得的候选锁仍留在 manager 中。
  if (cloning.empty()) {
    dout(10) << "skipping clone, nothing needs to clone" << dendl;
    return;
  }

  // 区间数过多时放弃碎片化克隆，回退到传输脏数据。
  if (cloning.num_intervals() > g_conf().get_val<uint64_t>("osd_recover_clone_overlap_limit")) {
    dout(10) << "skipping clone, too many holes" << dendl;
    // 放弃复用后立即释放候选源上的锁。
    get_parent()->release_locks(manager);
    clone_subsets.clear();
    cloning.clear();
    return;
  }

  // what's left for us to push?
  // 记下目标端要本地克隆的范围，再从网络传输范围中扣除。
  clone_subsets[c] = cloning;
  data_subset.subtract(cloning);

  dout(10) << "calc_head_subsets " << head
	   << "  data_subset " << data_subset
	   << "  clone_subsets " << clone_subsets << dendl;
}

// 恢复快照克隆时，分别尝试借用更旧和更新的邻近克隆。
void ReplicatedBackend::calc_clone_subsets(
  SnapSet& snapset, const hobject_t& soid,
  const pg_missing_t& missing,
  const hobject_t &last_backfill,
  interval_set<uint64_t>& data_subset,
  map<hobject_t, interval_set<uint64_t>>& clone_subsets,
  ObcLockManager &manager)
{
  dout(10) << "calc_clone_subsets " << soid
	   << " clone_overlap " << snapset.clone_overlap << dendl;

  // 以目标快照当时的大小为准，不能直接套用当前头对象长度。
  uint64_t size = snapset.clone_size[soid.snap];
  if (size)
    data_subset.insert(0, size);

  // 允许缺少克隆时保留整段复制计划。
  if (get_parent()->get_pool().allow_incomplete_clones()) {
    dout(10) << __func__ << ": caching (was) enabled, skipping clone subsets" << dendl;
    return;
  }

  // 禁用区间复用时不尝试加锁。
  if (!cct->_conf->osd_recover_clone_overlap) {
    dout(10) << "calc_clone_subsets " << soid << " -- osd_recover_clone_overlap disabled" << dendl;
    return;
  }

  unsigned i;
  // 在按快照排列的克隆列表中定位目标，供双向搜索使用。
  for (i=0; i < snapset.clones.size(); i++)
    if (snapset.clones[i] == soid.snap)
      break;

  // any overlap with next older clone?
  interval_set<uint64_t> cloning;
  interval_set<uint64_t> prev;
  if (size)
    prev.insert(0, size);
  // 向旧版本逐步求交，跨越的每一代都必须保留该区间。
  for (int j=i-1; j>=0; j--) {
    hobject_t c = soid;
    c.snap = snapset.clones[j];
    prev.intersection_of(snapset.clone_overlap[snapset.clones[j]]);
    // 排除目标端缺失或未回填的对象，本地属性可读且能立即加读锁才选用。
    if (!missing.is_missing(c) &&
	c < last_backfill &&
	objects_get_attr(c, OI_ATTR, nullptr) >= 0 &&
	get_parent()->try_lock_for_read(c, manager)) {
      dout(10) << "calc_clone_subsets " << soid << " has prev " << c
	       << " overlap " << prev << dendl;
      // 单独保存来源与区间，再合并到总复用范围。
      clone_subsets[c] = prev;
      cloning.union_of(prev);
      break;
    }
    dout(10) << "calc_clone_subsets " << soid << " does not have prev " << c
	     << " overlap " << prev << dendl;
  }

  // overlap with next newest?
  interval_set<uint64_t> next;
  if (size)
    next.insert(0, size);
  // 从目标之后重新向新版本搜索，两个方向独立选源。
  for (unsigned j=i+1; j<snapset.clones.size(); j++) {
    hobject_t c = soid;
    c.snap = snapset.clones[j];
    // 当前版本与前一代的重叠记录挂在前一代快照上。
    next.intersection_of(snapset.clone_overlap[snapset.clones[j-1]]);
    // 读锁冲突时继续向后查找，不能依赖可能被并发修改的源。
    if (!missing.is_missing(c) &&
	c < last_backfill &&
	objects_get_attr(c, OI_ATTR, nullptr) >= 0 &&
	get_parent()->try_lock_for_read(c, manager)) {
      dout(10) << "calc_clone_subsets " << soid << " has next " << c
	       << " overlap " << next << dendl;
      // 每个方向最多选一个来源，合并时重叠字节只计一次。
      clone_subsets[c] = next;
      cloning.union_of(next);
      break;
    }
    dout(10) << "calc_clone_subsets " << soid << " does not have next " << c
	     << " overlap " << next << dendl;
  }

  // 以合并后的区间数量判断是否值得保留克隆计划。
  if (cloning.num_intervals() > g_conf().get_val<uint64_t>("osd_recover_clone_overlap_limit")) {
    dout(10) << "skipping clone, too many holes" << dendl;
    // 超限时同时解开两侧源锁并清掉复用区间。
    get_parent()->release_locks(manager);
    clone_subsets.clear();
    cloning.clear();
  }


  // what's left for us to push?
  // 推送和拉取共用这份计划，接收端能从快照补齐的区间无需传输。
  data_subset.subtract(cloning);

  dout(10) << "calc_clone_subsets " << soid
	   << "  data_subset " << data_subset
	   << "  clone_subsets " << clone_subsets << dendl;
}

// 主端为本地缺失对象选择一个拉取源，建立请求及双向索引。
void ReplicatedBackend::prepare_pull(
  eversion_t v,
  const hobject_t& soid,
  ObjectContextRef headctx,
  RPGHandle *h)
{
  // 先确认当前缺失表仍要求调用者指定的版本。
  const auto missing_iter = get_parent()->get_local_missing().get_items().find(soid);
  ceph_assert(missing_iter != get_parent()->get_local_missing().get_items().end());
  eversion_t _v = missing_iter->second.need;
  ceph_assert(_v == v);
  // 对象位置表提供候选源，各分片缺失表用于核对可提供的版本。
  const map<hobject_t, set<pg_shard_t>> &missing_loc(
    get_parent()->get_missing_loc_shards());
  const map<pg_shard_t, pg_missing_t > &peer_missing(
    get_parent()->get_shard_missing());
  // 调用前必须已定位到至少一个候选分片。
  map<hobject_t, set<pg_shard_t>>::const_iterator q = missing_loc.find(soid);
  ceph_assert(q != missing_loc.end());
  ceph_assert(!q->second.empty());

  // pick a pullee
  auto p = q->second.end();
  if (cct->_conf->osd_debug_feed_pullee >= 0) {
    for (auto it = q->second.begin(); it != q->second.end(); it++) {
      if (it->osd == cct->_conf->osd_debug_feed_pullee) {
        p = it;
        break;
      }
    }
  }
  // 尚未选定来源时，在候选集合中随机取一个分片。
  if (p == q->second.end()) {
    // probably because user feed a wrong pullee
    p = q->second.begin();
    std::advance(p,
                 ceph::util::generate_random_number<int>(0,
							 q->second.size() - 1));
  }
  // 选出的来源必须在当前映射中在线。
  ceph_assert(get_osdmap()->is_up(p->osd));
  pg_shard_t fromshard = *p;

  dout(7) << "pull " << soid
	  << " v " << v
	  << " on osds " << q->second
	  << " from osd." << fromshard
	  << dendl;

  // 查询源端对同一对象记录的已有版本。
  ceph_assert(peer_missing.count(fromshard));
  const pg_missing_t &pmissing = peer_missing.find(fromshard)->second;
  // 若源端也缺所需版本，只允许按丢失回退日志拉取旧版本。
  if (pmissing.is_missing(soid, v)) {
    ceph_assert(pmissing.get_items().find(soid)->second.have != v);
    dout(10) << "pulling soid " << soid << " from osd " << fromshard
	     << " at version " << pmissing.get_items().find(soid)->second.have
	     << " rather than at version " << v << dendl;
    // 改用同伴现有版本，并断言它正是日志指定的回退目标。
    v = pmissing.get_items().find(soid)->second.have;
    ceph_assert(get_parent()->get_log().get_log().objects.count(soid) &&
	   (get_parent()->get_log().get_log().objects.find(soid)->second->op ==
	    pg_log_entry_t::LOST_REVERT) &&
	   (get_parent()->get_log().get_log().objects.find(
	     soid)->second->reverting_to ==
	    v));
  }

  ObjectRecoveryInfo recovery_info;
  ObcLockManager lock_manager;

  // 恢复快照必须先具备头对象及其快照上下文。
  if (soid.is_snap()) {
    ceph_assert(!get_parent()->get_local_missing().is_missing(soid.get_head()));
    ceph_assert(headctx);
    // check snapset
    SnapSetContext *ssc = headctx->ssc;
    ceph_assert(ssc);
    dout(10) << " snapset " << ssc->snapset << dendl;
    // 保存快照集合，用本地缺失和回填信息计算能复用的区间。
    recovery_info.ss = ssc->snapset;
    calc_clone_subsets(
      ssc->snapset, soid, get_parent()->get_local_missing(),
      get_info().last_backfill,
      recovery_info.copy_subset,
      recovery_info.clone_subset,
      lock_manager);
    // FIXME: this may overestimate if we are pulling multiple clones in parallel...
    dout(10) << " pulling " << recovery_info << dendl;

    // 克隆大小来自头对象的快照记录，首包前就已知。
    ceph_assert(ssc->snapset.clone_size.count(soid.snap));
    recovery_info.size = ssc->snapset.clone_size[soid.snap];
    // 保留原对象是否存在的判断，接收时据此决定能否保留旧数据。
    recovery_info.object_exist = missing_iter->second.clean_regions.object_is_exist();
  } else {
    // pulling head or unversioned object.
    // always pull the whole thing.
    // 头对象实际长度待源端告知，先用无符号最大值覆盖可能的范围。
    recovery_info.copy_subset.insert(0, (uint64_t)-1);
    ceph_assert(HAVE_FEATURE(parent->min_peer_features(), SERVER_OCTOPUS));
    // 即使大小未知也只请求脏区间，首包再裁到实际长度。
    recovery_info.copy_subset.intersection_of(missing_iter->second.clean_regions.get_dirty_regions());
    recovery_info.size = ((uint64_t)-1);
    recovery_info.object_exist = missing_iter->second.clean_regions.object_is_exist();
  }

  // 按来源分组，方便同一节点的请求一起发送。
  h->pulls[fromshard].push_back(PullOp());
  PullOp &op = h->pulls[fromshard].back();
  op.soid = soid;

  // 固定本轮对象、目标版本和要复制的范围。
  op.recovery_info = recovery_info;
  op.recovery_info.soid = soid;
  op.recovery_info.version = v;
  op.recovery_progress.data_complete = false;
  // 未修改的 OMAP 起初可跳过，分块重建临时对象时可能需要补传。
  op.recovery_progress.omap_complete = !missing_iter->second.clean_regions.omap_is_dirty();
  // 字节游标从零开始，首块还需取得对象属性。
  op.recovery_progress.data_recovered_to = 0;
  op.recovery_progress.first = true;

  // 同一对象只能有一个在途拉取，反向索引用于源端下线时批量取消。
  ceph_assert(!pulling.count(soid));
  pull_from_peer[fromshard].insert(soid);
  // 单独保存进度，发送批次销毁后仍能处理响应。
  pull_info_t &pull_info = pulling[soid];
  pull_info.from = fromshard;
  pull_info.soid = soid;
  // 保持头对象上下文存活，直到拉取状态被清除。
  pull_info.head_ctx = headctx;
  pull_info.recovery_info = op.recovery_info;
  pull_info.recovery_progress = op.recovery_progress;
  // 继承本轮缓存提示，并接管候选克隆的读锁。
  pull_info.cache_dont_need = h->cache_dont_need;
  pull_info.lock_manager = std::move(lock_manager);
}

/*
 * intelligently push an object to a replica.  make use of existing
 * clones/heads and dup data ranges where possible.
 */
// 结合目标分片的缺失记录和回填边界拟定首块推送计划。
int ReplicatedBackend::prep_push_to_replica(
  ObjectContextRef obc, const hobject_t& soid, pg_shard_t peer,
  PushOp *pop, bool cache_dont_need)
{
  const object_info_t& oi = obc->obs.oi;
  uint64_t size = obc->obs.oi.size;

  dout(10) << __func__ << ": " << soid << " v" << oi.version
	   << " size " << size << " to osd." << peer << dendl;

  map<hobject_t, interval_set<uint64_t>> clone_subsets;
  interval_set<uint64_t> data_subset;

  // 本轮选择的克隆源锁将随计划移入各目标的进度记录。
  ObcLockManager lock_manager;
  // are we doing a clone on the replica?
  // 快照对象需要当前头对象提供完整的重叠关系。
  if (soid.snap && soid.snap < CEPH_NOSNAP) {
    hobject_t head = soid;
    head.snap = CEPH_NOSNAP;

    // try to base push off of clones that succeed/preceed poid
    // we need the head (and current SnapSet) locally to do that.
    // 本地头对象也缺失时无法计算复用区间，改传整个克隆。
    if (get_parent()->get_local_missing().is_missing(head)) {
      dout(15) << "push_to_replica missing head " << head << ", pushing raw clone" << dendl;
      return prep_push(obc, soid, peer, pop, cache_dont_need);
    }

    SnapSetContext *ssc = obc->ssc;
    ceph_assert(ssc);
    dout(15) << "push_to_replica snapset is " << ssc->snapset << dendl;
    // 把快照信息随恢复计划交给接收端。
    pop->recovery_info.ss = ssc->snapset;
    // 查目标的缺失表及其自己的回填进度，不能套用主端进度。
    map<pg_shard_t, pg_missing_t>::const_iterator pm =
      get_parent()->get_shard_missing().find(peer);
    ceph_assert(pm != get_parent()->get_shard_missing().end());
    map<pg_shard_t, pg_info_t>::const_iterator pi =
      get_parent()->get_shard_info().find(peer);
    ceph_assert(pi != get_parent()->get_shard_info().end());
    // 优先让目标端从相邻快照复制未变部分。
    calc_clone_subsets(
      ssc->snapset, soid,
      pm->second,
      pi->second.last_backfill,
      data_subset, clone_subsets,
      lock_manager);
  // 头对象按脏区间和较旧克隆的重叠程度选择数据。
  } else if (soid.snap == CEPH_NOSNAP) {
    // pushing head or unversioned object.
    // base this on partially on replica's clones?
    SnapSetContext *ssc = obc->ssc;
    ceph_assert(ssc);
    dout(15) << "push_to_replica snapset is " << ssc->snapset << dendl;
    // 使用本地对象大小限定目标端需修复的范围。
    calc_head_subsets(
      obc,
      ssc->snapset, soid, get_parent()->get_shard_missing().find(peer)->second,
      get_parent()->get_shard_info().find(peer)->second.last_backfill,
      data_subset, clone_subsets,
      lock_manager);
  }

  // 把网络区间、克隆区间和已取得的锁交给首块生成路径。
  return prep_push(
    obc,
    soid,
    peer,
    oi.version,
    data_subset,
    clone_subsets,
    pop,
    cache_dont_need,
    std::move(lock_manager));
}

// 没有可用的快照关系时，按对象全长构造原始复制计划。
int ReplicatedBackend::prep_push(ObjectContextRef obc,
			     const hobject_t& soid, pg_shard_t peer,
			     PushOp *pop, bool cache_dont_need)
{
  interval_set<uint64_t> data_subset;
  // 零长对象仍需发送元数据，无需插入空区间。
  if (obc->obs.oi.size)
    data_subset.insert(0, obc->obs.oi.size);
  map<hobject_t, interval_set<uint64_t>> clone_subsets;

  // 不依赖其他克隆，因此传入空的克隆表和锁管理器。
  return prep_push(obc, soid, peer,
	    obc->obs.oi.version, data_subset, clone_subsets,
	    pop, cache_dont_need, ObcLockManager());
}

// 为一个缺失目标登记恢复状态，并尝试读取首块。
int ReplicatedBackend::prep_push(
  ObjectContextRef obc,
  const hobject_t& soid, pg_shard_t peer,
  eversion_t version,
  interval_set<uint64_t> &data_subset,
  map<hobject_t, interval_set<uint64_t>>& clone_subsets,
  PushOp *pop,
  bool cache_dont_need,
  ObcLockManager &&lock_manager)
{
  // 先让 PG 把目标缺失项的已有版本置零，再构造首块。
  get_parent()->begin_peer_recover(peer, soid);
  const auto pmissing_iter = get_parent()->get_shard_missing().find(peer);
  // 目标缺失项决定能否沿用原对象和原有 OMAP。
  const auto missing_iter = pmissing_iter->second.get_items().find(soid);
  ceph_assert(missing_iter != pmissing_iter->second.get_items().end());
  // take note.
  // 相同对象发往不同分片时独立保存上下文和进度。
  push_info_t &push_info = pushing[soid][peer];
  push_info.obc = obc;
  push_info.recovery_info.size = obc->obs.oi.size;
  // 区分需发送的字节与接收端可从快照复制的区间。
  push_info.recovery_info.copy_subset = data_subset;
  push_info.recovery_info.clone_subset = clone_subsets;
  push_info.recovery_info.soid = soid;
  // 固定本轮对象元数据、快照信息和预期版本。
  push_info.recovery_info.oi = obc->obs.oi;
  push_info.recovery_info.ss = pop->recovery_info.ss;
  push_info.recovery_info.version = version;
  // 按目标端已有内容判断能否增量恢复。
  push_info.recovery_info.object_exist = missing_iter->second.clean_regions.object_is_exist();
  push_info.recovery_progress.omap_complete = !missing_iter->second.clean_regions.omap_is_dirty();
  // 先把克隆源读锁移入目标记录，正常推送在末块确认后才解锁。
  push_info.lock_manager = std::move(lock_manager);

  ObjectRecoveryProgress new_progress;
  // 从初始游标构造首块，同时累计该目标的恢复量。
  int r = build_push_op(push_info.recovery_info,
			push_info.recovery_progress,
			&new_progress,
			pop,
			&(push_info.stat), cache_dont_need);
  // 读取出错交给外层撤回本对象的批次项。
  if (r < 0)
    return r;
  // 保存已构造块的末尾游标，收到确认后才据此续推。
  push_info.recovery_progress = new_progress;
  return 0;
}

// 将一个恢复块展开为存储指令，调用者负责整批入队。
void ReplicatedBackend::submit_push_data(
  const ObjectRecoveryInfo &recovery_info,
  bool first,
  bool complete,
  bool clear_omap,
  bool cache_dont_need,
  interval_set<uint64_t> &data_zeros,
  const interval_set<uint64_t> &intervals_included,
  bufferlist data_included,
  bufferlist omap_header,
  const map<string, bufferlist, less<>> &attrs,
  const map<string, bufferlist> &omap_entries,
  ObjectStore::Transaction *t)
{
  hobject_t target_oid;
  // 单块就能完成时直接更新正式对象。
  if (first && complete) {
    target_oid = recovery_info.soid;
  } else {
    // 多块恢复按对象和版本选临时名，避免暴露只收到一部分的内容。
    target_oid = get_parent()->get_temp_recovery_object(recovery_info.soid,
							recovery_info.version);
    // 仅首块登记临时对象，续块沿用同一个名字。
    if (first) {
      dout(10) << __func__ << ": Adding oid "
	       << target_oid << " in the temp collection" << dendl;
      add_temp_obj(target_oid);
    }
  }

  // 初始化只执行一次，续块不能清掉已经写入的数据。
  if (first) {
    if (!complete) {
      // 先删除可能遗留的同名临时对象，再创建空对象。
      t->remove(coll, ghobject_t(target_oid));
      t->touch(coll, ghobject_t(target_oid));
      // 从首块属性还原分配提示，让存储层按原对象的写入特征分配空间。
      object_info_t oi(attrs.at(OI_ATTR));
      t->set_alloc_hint(coll, ghobject_t(target_oid),
		        oi.expected_object_size,
		        oi.expected_write_size,
		        oi.alloc_hint_flags);
      } else {
        // 单块恢复且没有可复用的旧对象时，先重建正式对象。
        if (!recovery_info.object_exist) {
	  t->remove(coll, ghobject_t(target_oid));
          t->touch(coll, ghobject_t(target_oid));
          object_info_t oi(attrs.at(OI_ATTR));
          // 给新建的正式对象设置原有分配提示。
          t->set_alloc_hint(coll, ghobject_t(target_oid),
                            oi.expected_object_size,
                            oi.expected_write_size,
                            oi.alloc_hint_flags);
        }
        //remove xattr and update later if overwrite on original object
        // 完整属性集稍后重写，先删除源端已不存在的旧属性。
        t->rmattrs(coll, ghobject_t(target_oid));
        //if need update omap, clear the previous content first
        // 仅重传 OMAP 时清空旧键，增量恢复可保留未变映射。
        if (clear_omap)
          t->omap_clear(coll, ghobject_t(target_oid));
      }

    // 设定最终逻辑字节数，尾部空洞也计入长度。
    t->truncate(coll, ghobject_t(target_oid), recovery_info.size);
    // 首块带有非空头部时恢复 OMAP 头。
    if (omap_header.length())
      t->omap_setheader(coll, ghobject_t(target_oid), omap_header);

    struct stat st;
    // 查询尚未被本批事务替换的正式对象大小。
    int r = store->stat(ch, ghobject_t(recovery_info.soid), &st);
    // 远端回填按新旧大小差修正统计，查询失败时以零为旧值。
    if (get_parent()->pg_is_remote_backfilling()) {
      uint64_t size = 0;
      if (r == 0)
        size = st.st_size;
      // Don't need to do anything if object is still the same size
      // 大小变化才同时调整本地与 PG 字节数，用有符号差值表示缩小。
      if (size != recovery_info.oi.size) {
        get_parent()->pg_add_local_num_bytes((int64_t)recovery_info.oi.size - (int64_t)size);
        get_parent()->pg_add_num_bytes((int64_t)recovery_info.oi.size - (int64_t)size);
        dout(10) << __func__ << " " << recovery_info.soid
               << " backfill size " << recovery_info.oi.size
               << " previous size " << size
               << " net size " << recovery_info.oi.size - size
               << dendl;
      }
    }
    // 多块写入的是新临时对象，必须另外保留正式对象中未传输的字节。
    if (!complete) {
      //clone overlap content in local object
      // 只有记录表明旧对象存在且能查得大小，才能从它复制数据。
      if (recovery_info.object_exist) {
        ceph_assert(r == 0);
        // 复用范围不能超过新旧长度中的较小者。
        uint64_t local_size = std::min(recovery_info.size, (uint64_t)st.st_size);
        interval_set<uint64_t> local_intervals_included, local_intervals_excluded;
        if (local_size) {
          local_intervals_included.insert(0, local_size);
          // 从共同范围扣除本轮计划传输的区间。
          local_intervals_excluded.intersection_of(local_intervals_included, recovery_info.copy_subset);
          local_intervals_included.subtract(local_intervals_excluded);
        }
       // 将剩余区间逐段按原偏移克隆到临时对象。
       for (interval_set<uint64_t>::const_iterator q = local_intervals_included.begin();
          q != local_intervals_included.end();
         ++q) {
         dout(15) << " clone_range " << recovery_info.soid << " "
                  << q.get_start() << "~" << q.get_len() << dendl;
         t->clone_range(coll, ghobject_t(recovery_info.soid), ghobject_t(target_oid),
             q.get_start(), q.get_len(), q.get_start());
        }
      }
    }
  }
  // 此偏移指向紧凑载荷中的下一个字节，与目标文件偏移分开推进。
  uint64_t off = 0;
  uint32_t fadvise_flags = CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL;
  // 顺序写入时按调用方要求附加无需保留缓存的提示。
  if (cache_dont_need)
    fadvise_flags |= CEPH_OSD_OP_FLAG_FADVISE_DONTNEED;
  // Punch zeros for data, if fiemap indicates nothing but it is marked dirty
  // 进度跨过的范围可能同时包含实际数据、空洞和无需恢复的字节。
  if (data_zeros.size() > 0) {
    // 先限制在复制计划内，再扣除随消息到达的实数据。
    data_zeros.intersection_of(recovery_info.copy_subset);
    ceph_assert(intervals_included.subset_of(data_zeros));
    data_zeros.subtract(intervals_included);

    dout(20) << __func__ <<" recovering object " << recovery_info.soid
             << " copy_subset: " << recovery_info.copy_subset
             << " intervals_included: " << intervals_included
             << " data_zeros: " << data_zeros << dendl;

    // 对剩余空洞显式置零，避免旧对象对应位置残留脏数据。
    for (auto p = data_zeros.begin(); p != data_zeros.end(); ++p)
      t->zero(coll, ghobject_t(target_oid), p.get_start(), p.get_len());
  }
  // 按对象偏移顺序拆开连续载荷，分别写入可能不连续的目标区间。
  for (interval_set<uint64_t>::const_iterator p = intervals_included.begin();
       p != intervals_included.end();
       ++p) {
    bufferlist bit;
    // 从载荷当前位置截取本区间的字节数。
    bit.substr_of(data_included, off, p.get_len());
    t->write(coll, ghobject_t(target_oid),
	     p.get_start(), p.get_len(), bit, fadvise_flags);
    // 只跨过实际传输的字节，空洞不占用载荷。
    off += p.get_len();
  }

  // 有键值时追加本块的 OMAP 更新。
  if (!omap_entries.empty())
    t->omap_setkeys(coll, ghobject_t(target_oid), omap_entries);
  // 有属性时写入源对象的扩展属性集。
  if (!attrs.empty())
    t->setattrs(coll, ghobject_t(target_oid), attrs);

  // 只有最后一块才可以切换正式对象并填入克隆区间。
  if (complete) {
    if (!first) {
      dout(10) << __func__ << ": Removing oid "
               << target_oid << " from the temp collection" << dendl;
      // 多块恢复结束时撤销临时登记，在本事务内以临时对象替换旧对象。
      clear_temp_obj(target_oid);
      t->remove(coll, ghobject_t(recovery_info.soid));
      t->collection_move_rename(coll, ghobject_t(target_oid),
                                coll, ghobject_t(recovery_info.soid));
    }

    // 正式名称确定后，把其余快照复用指令加入同一事务。
    submit_push_complete(recovery_info, t);

  }
}

// 补齐发送方从网络载荷中省去的快照重叠区间。
void ReplicatedBackend::submit_push_complete(
  const ObjectRecoveryInfo &recovery_info,
  ObjectStore::Transaction *t)
{
  // 每个克隆源对应一组可在本地复制的字节区间。
  for (map<hobject_t, interval_set<uint64_t>>::const_iterator p =
	 recovery_info.clone_subset.begin();
       p != recovery_info.clone_subset.end();
       ++p) {
    // 逐段从源对象复制到正式对象的相同偏移。
    for (interval_set<uint64_t>::const_iterator q = p->second.begin();
	 q != p->second.end();
	 ++q) {
      dout(15) << " clone_range " << p->first << " "
	       << q.get_start() << "~" << q.get_len() << dendl;
      t->clone_range(coll, ghobject_t(p->first), ghobject_t(recovery_info.soid),
		     q.get_start(), q.get_len(), q.get_start());
    }
  }
}

// 首块到达时以当前快照和缺失状态重新评估复用计划。
ObjectRecoveryInfo ReplicatedBackend::recalc_subsets(
  const ObjectRecoveryInfo& recovery_info,
  SnapSetContext *ssc,
  ObcLockManager &manager)
{
  // 非克隆对象继续使用原先的范围。
  if (!recovery_info.soid.snap || recovery_info.soid.snap >= CEPH_NOSNAP)
    return recovery_info;
  ObjectRecoveryInfo new_info = recovery_info;
  // 保留版本和大小，丢弃上次计算的两组区间。
  new_info.copy_subset.clear();
  new_info.clone_subset.clear();
  ceph_assert(ssc);
  // 先释放旧计划持有的锁，再为当前可用的克隆重新取锁。
  get_parent()->release_locks(manager); // might already have locks
  // 以主端当前回填边界计算本地可复用部分。
  calc_clone_subsets(
    ssc->snapset, new_info.soid, get_parent()->get_local_missing(),
    get_info().last_backfill,
    new_info.copy_subset, new_info.clone_subset,
    manager);
  return new_info;
}

// 主端消费一个拉取响应，返回真才需要再发一条拉取请求。
bool ReplicatedBackend::handle_pull_response(
  pg_shard_t from, const PushOp &pop, PullOp *response,
  list<pull_complete_info> *to_continue,
  ObjectStore::Transaction *t)
{
  interval_set<uint64_t> data_included = pop.data_included;
  bufferlist data;
  data = pop.data;
  dout(10) << "handle_pull_response "
	   << pop.recovery_info
	   << pop.after_progress
	   << " data.size() is " << data.length()
	   << " data_included: " << data_included
	   << dendl;
  // 零版本是源端无法提供有效块的标志，不能当作空对象。
  if (pop.version == eversion_t()) {
    // replica doesn't have it!
    // 结束本次拉取并通知 PG 重新评估可用来源。
    _failed_pull(from, pop.soid);
    return false;
  }

  const hobject_t &hoid = pop.soid;
  // 区间和实际载荷必须同时为空或同时非空。
  ceph_assert((data_included.empty() && data.length() == 0) ||
         (!data_included.empty() && data.length() > 0));

  auto piter = pulling.find(hoid);
  // 普通数据响应若已找不到拉取记录，就不再安排写入。
  if (piter == pulling.end()) {
    return false;
  }

  pull_info_t &pull_info = piter->second;
  // 大小未知时以源端首块给出的长度和有效复制范围收窄计划。
  if (pull_info.recovery_info.size == (uint64_t(-1))) {
    pull_info.recovery_info.size = pop.recovery_info.size;
    pull_info.recovery_info.copy_subset.intersection_of(
      pop.recovery_info.copy_subset);
  }
  // If primary doesn't have object info and didn't know version
  // 原请求未指定版本时采用源端实际读取的版本。
  if (pull_info.recovery_info.version == eversion_t()) {
    pull_info.recovery_info.version = pop.version;
  }

  // 在覆盖进度之前保留首块标志，决定是否初始化对象。
  bool first = pull_info.recovery_progress.first;
  if (first) {
    // attrs only reference the origin bufferlist (decode from
    // MOSDPGPush message) whose size is much greater than attrs in
    // recovery. If obc cache it (get_obc maybe cache the attr), this
    // causes the whole origin bufferlist would not be free until obc
    // is evicted from obc cache. So rebuild the bufferlists before
    // cache it.
    auto attrset = pop.attrset;
    // 逐项重建属性缓冲区，避免缓存小属性时持有整条消息。
    for (auto& a : attrset) {
      a.second.rebuild();
    }
    // 从首块属性取得对象上下文，供后续分块和转推复用。
    pull_info.obc = get_parent()->get_obc(pull_info.recovery_info.soid, attrset);
    // 若携带快照集合，已存在的本地快照上下文必须与其序号一致。
    if (attrset.find(SS_ATTR) != attrset.end()) {
      bufferlist ssbv = attrset.at(SS_ATTR);
      SnapSet ss(ssbv);
      ceph_assert(!pull_info.obc->ssc->exists || ss.seq  == pull_info.obc->ssc->snapset.seq);
    }
    // 补全对象信息，再按当前快照关系重算需写入的范围。
    pull_info.recovery_info.oi = pull_info.obc->obs.oi;
    pull_info.recovery_info = recalc_subsets(
      pull_info.recovery_info,
      pull_info.obc->ssc,
      pull_info.lock_manager);
  }

  // if `first` is true, obc was just set above. Otherwise, we should be
  // able to reuse it.
  ceph_assert(pull_info.obc);
  interval_set<uint64_t> usable_intervals;
  bufferlist usable_data;
  // 剔除新计划可以从本地克隆的字节，区间和载荷必须同步裁剪。
  trim_pushed_data(pull_info.recovery_info.copy_subset,
		   data_included,
		   data,
		   &usable_intervals,
		   &usable_data);
  data_included = usable_intervals;
  data = std::move(usable_data);


  // 续拉采用源端给出的结束位置，不能按裁剪后的字节数推进。
  pull_info.recovery_progress = pop.after_progress;

  dout(10) << "new recovery_info " << pull_info.recovery_info
           << ", new progress " << pull_info.recovery_progress
           << dendl;
  interval_set<uint64_t> data_zeros;
  // 进度前后之差覆盖本块跨过的空洞，稍后按实际区间扣减。
  uint64_t z_offset = pop.before_progress.data_recovered_to;
  uint64_t z_length = pop.after_progress.data_recovered_to - pop.before_progress.data_recovered_to;
  if (z_length)
    data_zeros.insert(z_offset, z_length);
  // 拉取按重算后的范围检查游标和 OMAP，复制范围为空时只需等 OMAP 齐全。
  bool complete = pull_info.is_complete();
  // 本块开始前仍需恢复 OMAP 时，首块覆盖原对象要清掉旧键。
  bool clear_omap = !pop.before_progress.omap_complete;

  // 将可用字节、空洞和元数据写入同一事务，尚未通知源端继续。
  submit_push_data(pull_info.recovery_info,
                  first,
                  complete,
                  clear_omap,
                  pull_info.cache_dont_need,
                  data_zeros,
                  data_included,
                  data,
                  pop.omap_header,
                  pop.attrset,
                  pop.omap_entries,
                  t);

  // 分开累计收到的键数和裁剪后实际保留的字节数。
  pull_info.stat.num_keys_recovered += pop.omap_entries.size();
  pull_info.stat.num_bytes_recovered += data.length();
  get_parent()->get_logger()->inc(l_osd_rbytes, pop.omap_entries.size() + data.length());

  // cross-zone read: record received bytes and round-trip latency
  if (pull_info.cross_zone_pull_dispatch_time != utime_t() && data.length() > 0) {
    utime_t lat = ceph_clock_now() - pull_info.cross_zone_pull_dispatch_time;
    get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_read_recv_bytes,
                                    data.length());
    get_parent()->get_logger()->tinc(l_osd_stretch_cross_zone_read_lat, lat);
    get_parent()->get_logger()->hinc(l_osd_stretch_cross_zone_read_lat_hist,
                                     lat.to_nsec(), data.length());
    pull_info.cross_zone_pull_dispatch_time = utime_t();
  }

  // 末块到达后不再续拉，但本地事务还要经过应用和提交。
  if (complete) {
    pull_info.stat.num_objects_recovered++;
    // XXX: This could overcount if regular recovery is needed right after a repair
    // 修复模式下另计本次修复的对象数。
    if (get_parent()->pg_is_repair()) {
      pull_info.stat.num_objects_repaired++;
      get_parent()->inc_osd_stat_repaired();
    }
    // 先解除来源索引，正向记录留给事务完成后的转推任务。
    clear_pull_from(piter);
    // 保留累计恢复量，后续若无需转推即可据此完成全局记账。
    to_continue->push_back({hoid, pull_info.stat});
    // 通知 PG 将本地恢复状态及应用、提交回调并入当前事务。
    get_parent()->on_local_recover(
      hoid, pull_info.recovery_info, pull_info.obc, false, t);
    return false;
  } else {
    // 未收齐时返回更新后的计划和游标，让源端从下一位置接续。
    response->soid = pop.soid;
    response->recovery_info = pull_info.recovery_info;
    response->recovery_progress = pull_info.recovery_progress;
    return true;
  }
}

// 副本按推送块自带的起止进度生成写入和对象级确认。
void ReplicatedBackend::handle_push(
  pg_shard_t from, const PushOp &pop, PushReplyOp *response,
  ObjectStore::Transaction *t, bool is_repair)
{
  dout(10) << "handle_push "
	   << pop.recovery_info
	   << pop.after_progress
	   << dendl;
  bufferlist data;
  data = pop.data;
  // 写入方式取决于块开始前是否为首块，以及结束后两类数据是否都完整。
  bool first = pop.before_progress.first;
  bool complete = pop.after_progress.data_complete &&
    pop.after_progress.omap_complete;
  // 从起始进度判断原 OMAP 能否保留。
  bool clear_omap = !pop.before_progress.omap_complete;
  interval_set<uint64_t> data_zeros;
  // 用两次字节游标之间的跨度定位待检查的空洞。
  uint64_t z_offset = pop.before_progress.data_recovered_to;
  uint64_t z_length = pop.after_progress.data_recovered_to - pop.before_progress.data_recovered_to;
  if (z_length)
    data_zeros.insert(z_offset, z_length);
  // 回复仅标识对象，发送端自行保存各目标进度。
  response->soid = pop.recovery_info.soid;

  // 将块内容追加到本批事务，副本写入使用无需保留缓存的提示。
  submit_push_data(pop.recovery_info,
		   first,
		   complete,
		   clear_omap,
		   true, // must be replicate
		   data_zeros,
		   pop.data_included,
		   data,
		   pop.omap_header,
		   pop.attrset,
		   pop.omap_entries,
		   t);

  // 中间块也可携带 OMAP，只有末块才把本地恢复回调登记到事务中。
  if (complete) {
    // 仅修复请求计入已修复对象数。
    if (is_repair) {
      get_parent()->inc_osd_stat_repaired();
      dout(20) << __func__ << " repair complete" << dendl;
    }
    // 副本无需主端对象上下文，直接在当前事务中登记恢复结果。
    get_parent()->on_local_recover(
      pop.recovery_info.soid,
      pop.recovery_info,
      ObjectContextRef(), // ok, is replica
      false,
      t);
  }
}

// 按目标分组，再按开销和对象数将恢复块拆成多条消息。
void ReplicatedBackend::send_pushes(int prio, map<pg_shard_t, vector<PushOp> > &pushes)
{
  // 同一目标的各批次复用取得的集群连接。
  for (map<pg_shard_t, vector<PushOp> >::iterator i = pushes.begin();
       i != pushes.end();
       ++i) {
    pg_shard_t peer = i->first;
    ConnectionRef con = get_parent()->get_con_osd_cluster(
      peer.osd,
      get_osdmap_epoch());
    // 无有效连接时跳过此目标，本函数不在原地等待重连。
    if (!con)
      continue;
    bool cross_zone = is_cross_zone(peer);
    vector<PushOp>::iterator j = i->second.begin();
    // 每轮从上一条消息未装入的首项继续。
    while (j != i->second.end()) {
      uint64_t cost = 0;
      uint64_t pushes = 0;
      MOSDPGPush *msg = new MOSDPGPush();
      // 带上来源、PG、当前映射和最近重置边界，供接收端识别区间。
      msg->from = get_parent()->whoami_shard();
      msg->pgid = get_parent()->primary_spg_t();
      msg->map_epoch = get_osdmap_epoch();
      msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
      msg->set_priority(prio);
      // 将修复模式传到接收端，以便完成时单独记账。
      msg->is_repair = get_parent()->pg_is_repair();
      // 在装入前检查已有累计值，最后一个块可能让总开销超过限制。
      for (;
           (j != i->second.end() &&
	    cost < cct->_conf->osd_max_push_cost &&
	    pushes < cct->_conf->osd_max_push_objects) ;
	   ++j) {
	dout(20) << __func__ << ": sending push " << *j
                 << " to osd." << peer << dendl;
	// 分别累计调度代价和对象块数量。
	cost += j->cost(cct);
	pushes += 1;
        if (cross_zone) {
          if (pushing.contains(j->soid)) {
            if (pushing[j->soid].contains(peer)) {
              pushing[j->soid][peer].cross_zone_recovery_push_dispatch_time = ceph_clock_now();
            }
          }
          get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_recovery_push_ops);
          get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_recovery_push_bytes,
                                          j->data.length());
        }
	// 把当前对象块追加到发往同一分片的消息中。
	msg->pushes.push_back(*j);
      }
      // 按实际装入的代价交给集群消息通道。
      msg->set_cost(cost);
      get_parent()->send_message_osd_cluster(msg, con);
    }
  }
}

// 将同一来源的多个拉取请求合并为一条消息。
void ReplicatedBackend::send_pulls(int prio, map<pg_shard_t, vector<PullOp> > &pulls)
{
  // 逐个来源取得当前映射下可用的集群连接。
  for (map<pg_shard_t, vector<PullOp> >::iterator i = pulls.begin();
       i != pulls.end();
       ++i) {
    pg_shard_t peer = i->first;
    ConnectionRef con = get_parent()->get_con_osd_cluster(
      peer.osd,
      get_osdmap_epoch());
    // 未取得连接时继续处理其他来源，不伪造拉取结果。
    if (!con)
      continue;
    dout(20) << __func__ << ": sending pulls " << i->second
             << " to osd." << peer << dendl;
    if (is_cross_zone(peer)) {
      for (const auto &pop : i->second) {
        if (pulling.contains(pop.soid)) {
          pulling[pop.soid].cross_zone_pull_dispatch_time = ceph_clock_now();
        }
      }
      get_parent()->get_logger()->inc(l_osd_stretch_cross_zone_read_ops,
                                      i->second.size());
    }
    // 指明请求者、PG 和有效映射区间，供源端构造响应。
    MOSDPGPull *msg = new MOSDPGPull();
    msg->from = parent->whoami_shard();
    msg->set_priority(prio);
    msg->pgid = get_parent()->primary_spg_t();
    msg->map_epoch = get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    // 移入整组请求后计算调度代价，再通过所选连接发出。
    msg->set_pulls(std::move(i->second));
    msg->compute_cost(cct);
    get_parent()->send_message_osd_cluster(msg, con);
  }
}

// 将迭代器提供的短期值视图复制为消息能持续持有的缓冲区。
static bufferlist to_bufferlist(std::string_view in) {
  bufferlist bl;
  bl.append(in);
  return bl;
}

// 从指定进度构造一块恢复内容，先装 OMAP，再用剩余预算读取对象数据。
int ReplicatedBackend::build_push_op(const ObjectRecoveryInfo &recovery_info,
				     const ObjectRecoveryProgress &progress,
				     ObjectRecoveryProgress *out_progress,
				     PushOp *out_op,
				     object_stat_sum_t *stat,
                                     bool cache_dont_need)
{
  ObjectRecoveryProgress _new_progress;
  // 拉取响应方无需额外保存进度时，用栈上副本构造消息的结束位置。
  if (!out_progress)
    out_progress = &_new_progress;
  ObjectRecoveryProgress &new_progress = *out_progress;
  // 从上一块结束位置继续，只改动本轮实际推进的字段。
  new_progress = progress;

  dout(7) << __func__ << " " << recovery_info.soid
	  << " v " << recovery_info.version
	  << " size " << recovery_info.size
	  << " recovery_info: " << recovery_info
          << dendl;

  eversion_t v  = recovery_info.version;
  object_info_t oi;
  // 仅首块需要发送头部和扩展属性，并核实本地版本。
  if (progress.first) {
    int r = store->omap_get_header(ch, ghobject_t(recovery_info.soid), &out_op->omap_header);
    // 取不到头部时原样返回存储错误，不生成完整块。
    if (r < 0) {
      dout(1) << __func__ << " get omap header failed: " << cpp_strerror(-r) << dendl;
      return r;
    }
    // 获取包括对象版本和大小在内的扩展属性集。
    r = store->getattrs(ch, ghobject_t(recovery_info.soid), out_op->attrset);
    // 读取属性失败时由调用方决定撤回推送或回复空版本。
    if (r < 0) {
      dout(1) << __func__ << " getattrs failed: " << cpp_strerror(-r) << dendl;
      return r;
    }

    // Debug
    try {
     oi.decode(out_op->attrset[OI_ATTR]);
    // 对象信息无法解码时视为无效数据，不能继续提供该块。
    } catch (...) {
      dout(0) << __func__ << ": bad object_info_t: " << recovery_info.soid << dendl;
      return -EINVAL;
    }

    // If requestor didn't know the version, use ours
    // 请求者未知版本时以本地版本补齐，已指定版本则必须匹配。
    if (v == eversion_t()) {
      v = oi.version;
    } else if (oi.version != v) {
      get_parent()->clog_error() << get_info().pgid << " push "
				 << recovery_info.soid << " v "
				 << recovery_info.version
				 << " failed because local copy is "
				 << oi.version;
      // 返回参数错误，避免把不同版本的数据拼到一起。
      return -EINVAL;
    }

    // 完成首块元数据准备，后续请求须带回已确定的版本。
    new_progress.first = false;
  }
  // Once we provide the version subsequent requests will have it, so
  // at this point it must be known.
  ceph_assert(v != eversion_t());

  // 每块的键值和对象数据共用这份字节预算。
  uint64_t available = cct->_conf->osd_recovery_max_chunk;
  // 目标已有可用 OMAP 或前一块已传完时跳过遍历。
  if (!progress.omap_complete) {
    using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
    // 从上次未装入的第一个键开始，包含游标所指键。
    auto result = store->omap_iterate(
      ch,
      ghobject_t{recovery_info.soid},
      // try to seek as many keys-at-once as possible for the sake of performance.
      // note complexity should be logarithmic, so seek(n/2) + seek(n/2) is worse
      // than just seek(n).
      ObjectStore::omap_iter_seek_t{
        .seek_position = progress.omap_recovered_to,
        .seek_type = omap_iter_seek_t::LOWER_BOUND
      },
      [&available, &new_progress, &omap_entries=out_op->omap_entries,
       max_entries=cct->_conf->osd_recovery_max_omap_entries_per_chunk]
      (std::string_view key, std::string_view value) mutable {
        // 预算同时计入键和值的长度。
        const auto num_new_bytes = key.size() + value.size();
        // 首项即使超预算也要装入，保证下次不会卡在同一大键值上。
        if (auto cur_num_entries = omap_entries.size(); cur_num_entries > 0) {
	  // 条数上限为零时不限制条数，达到正上限就保存未处理键。
	  if (max_entries > 0 && cur_num_entries >= max_entries) {
            new_progress.omap_recovered_to = key;
            return ObjectStore::omap_iter_ret_t::STOP; // want more!
	  }
	  // 后续键值占满或超出剩余预算时，留到下一块继续。
	  if (num_new_bytes >= available) {
            new_progress.omap_recovered_to = key;
            return ObjectStore::omap_iter_ret_t::STOP;
	  }
        }
        // 将值复制到消息中，使其脱离迭代器的生命周期。
        omap_entries.insert(make_pair(key, to_bufferlist(value)));
	// 超大首项最多扣光预算，防止无符号剩余量下溢。
	available -= std::min<uint64_t>(available, num_new_bytes);
        return ObjectStore::omap_iter_ret_t::NEXT;
      });
    // 遍历错误统一返回读错，只有到达末尾才标记键值完整。
    if (result < 0) {
      return -EIO;
    } else if (const auto more = static_cast<bool>(result); !more) {
      new_progress.omap_complete = true;
    }
  }

  // 仅在 OMAP 未耗尽预算时选择要读的数据区间。
  if (available > 0) {
    // 没有待复制区间时无需查询底层数据分布。
    if (!recovery_info.copy_subset.empty()) {
      interval_set<uint64_t> copy_subset = recovery_info.copy_subset;
      map<uint64_t, uint64_t> m;
      // 查询复制范围末端之前实际有数据的区间，避免传输空洞。
      int r = store->fiemap(ch, ghobject_t(recovery_info.soid), 0,
                            copy_subset.range_end(), m);
      // 查询成功后只保留既需要恢复又有数据的部分。
      if (r >= 0)  {
        interval_set<uint64_t> fiemap_included(std::move(m));
        copy_subset.intersection_of(fiemap_included);
      } else {
        // intersection of copy_subset and empty interval_set would be empty anyway
        // 查询失败按无实数据推进游标，若该块成功发出，接收端会把跨过的待复制区间当作空洞。
        copy_subset.clear();
      }

      // 从上次字节游标开始，在剩余预算内选择本块要传的区间。
      out_op->data_included.span_of(copy_subset, progress.data_recovered_to,
                                    available);
      // zero filled section, skip to end!
      // 没有实数据或已选到最后一段时，游标直接越过尾部空洞。
      if (out_op->data_included.empty() ||
          out_op->data_included.range_end() == copy_subset.range_end())
        new_progress.data_recovered_to = recovery_info.copy_subset.range_end();
      else
        // 仍有实数据时只推进到本块最后一个实际区间末端。
        new_progress.data_recovered_to = out_op->data_included.range_end();
    }
  } else {
    // 键值已用完预算，本块不携带对象数据。
    out_op->data_included.clear();
  }

  // 记下读取前的范围大小，以识别存储层对区间的裁剪。
  auto origin_size = out_op->data_included.size();
  bufferlist bit;
  // 一次读取所选区间，按缓存提示决定是否建议读后丢弃。
  int r = store->readv(ch, ghobject_t(recovery_info.soid),
		       out_op->data_included, bit,
                       cache_dont_need ? CEPH_OSD_OP_FLAG_FADVISE_DONTNEED: 0);
  if (cct->_conf->osd_debug_random_push_read_error &&
        (rand() % (int)(cct->_conf->osd_debug_random_push_read_error * 100.0)) == 0) {
    dout(0) << __func__ << ": inject EIO " << recovery_info.soid << dendl;
    r = -EIO;
  }
  // 向调用方透传读错误，不能以部分载荷完成推送。
  if (r < 0) {
    return r;
  }
  // 返回区间大小发生变化时直接置数据完成标志。
  if (out_op->data_included.size() != origin_size) {
    dout(10) << __func__ << " some extents get pruned "
             << out_op->data_included.size() << "/" << origin_size
             << dendl;
    new_progress.data_complete = true;
  }
  // 将读取结果移入待发消息，保持与区间列表相同的顺序。
  out_op->data.claim_append(bit);
  // 只有首块从零覆盖整个对象且已有数据摘要时，才校验整对象 CRC。
  if (progress.first && !out_op->data_included.empty() &&
      out_op->data_included.begin().get_start() == 0 &&
      out_op->data.length() == oi.size && oi.is_data_digest()) {
    uint32_t crc = out_op->data.crc32c(-1);
    // 摘要不符视为源端读错误，拒绝发出损坏内容。
    if (oi.data_digest != crc) {
      dout(0) << __func__ << " " << coll << std::hex
                         << " full-object read crc 0x" << crc
                         << " != expected 0x" << oi.data_digest
                         << std::dec << " on " << recovery_info.soid << dendl;
      return -EIO;
    }
  }

  // 数据进度覆盖计划末端且键值齐全时，在消息中标出数据完成。
  if (new_progress.is_complete(recovery_info)) {
    new_progress.data_complete = true;
    // 主动推送才传入累计统计，拉取响应方可省略。
    if (stat) {
      stat->num_objects_recovered++;
      if (get_parent()->pg_is_repair())
        stat->num_objects_repaired++;
    }
  // 首块没能一次完成时，临时对象还需补传原本可沿用的 OMAP。
  } else if (progress.first && progress.omap_complete) {
    // If omap is not changed, we need recovery omap when recovery cannot be completed once
    new_progress.omap_complete = false;
  }

  // 按块累加键数和实际数据字节数，空洞不算作传输字节。
  if (stat) {
    stat->num_keys_recovered += out_op->omap_entries.size();
    stat->num_bytes_recovered += out_op->data.length();
    get_parent()->get_logger()->inc(l_osd_rbytes, out_op->omap_entries.size() + out_op->data.length());
  }

  get_parent()->get_logger()->inc(l_osd_push);
  get_parent()->get_logger()->inc(l_osd_push_outb, out_op->data.length());

  // send
  // 返回确认过的版本和原恢复计划，供接收端核对对象。
  out_op->version = v;
  out_op->soid = recovery_info.soid;
  out_op->recovery_info = recovery_info;
  // 同时传递块前后进度，接收端据此识别首块和未传输的空洞。
  out_op->after_progress = new_progress;
  out_op->before_progress = progress;
  return 0;
}

// 源端无法满足拉取时，以零版本通知请求者结束这次尝试。
void ReplicatedBackend::prep_push_op_blank(const hobject_t& soid, PushOp *op)
{
  // 清零计划和外层版本，保留对象名以定位失败记录。
  op->recovery_info.version = eversion_t();
  op->version = eversion_t();
  op->soid = soid;
}

// 按对象与目标处理推送确认，返回真表示已准备好下一块。
bool ReplicatedBackend::handle_push_reply(
  pg_shard_t peer, const PushReplyOp &op, PushOp *reply)
{
  const hobject_t &soid = op.soid;
  // 对象恢复已撤销或结束时忽略迟到的确认。
  if (pushing.count(soid) == 0) {
    dout(10) << "huh, i wasn't pushing " << soid << " to osd." << peer
	     << ", or anybody else"
	     << dendl;
    return false;
  // 对象仍有其他推送目标也不能重复处理已移除的分片。
  } else if (pushing[soid].count(peer) == 0) {
    dout(10) << "huh, i wasn't pushing " << soid << " to osd." << peer
	     << dendl;
    return false;
  } else {
    // 当前目标保存自己的进度，整组错误另寄存在首个目标上。
    push_info_t *push_info = &pushing[soid][peer];
    bool error = pushing[soid].begin()->second.recovery_progress.error;

    // cross-zone recovery push: record round-trip latency when the ack arrives
    if (push_info->cross_zone_recovery_push_dispatch_time != utime_t()) {
      utime_t lat = ceph_clock_now() - push_info->cross_zone_recovery_push_dispatch_time;
      get_parent()->get_logger()->tinc(l_osd_stretch_cross_zone_recovery_push_lat, lat);
      get_parent()->get_logger()->hinc(l_osd_stretch_cross_zone_recovery_push_lat_hist,
                                       lat.to_nsec(), 0);
      push_info->cross_zone_recovery_push_dispatch_time = utime_t();
    }

    // 当前目标尚需数据且整组无错误时才继续读下一块。
    if (!push_info->recovery_progress.data_complete && !error) {
      dout(10) << " pushing more from, "
	       << push_info->recovery_progress.data_recovered_to
	       << " of " << push_info->recovery_info.copy_subset << dendl;
      ObjectRecoveryProgress new_progress;
      // 从已确认块的末尾续读，续块用默认的读后丢弃提示，不沿用首块的多目标策略。
      int r = build_push_op(
	push_info->recovery_info,
	push_info->recovery_progress, &new_progress, reply,
	&(push_info->stat));
      // Handle the case of a read error right after we wrote, which is
      // hopefully extremely rare.
      // 读失败就停止续推，转入所有目标共用的收尾路径。
      if (r < 0) {
        dout(5) << __func__ << ": oid " << soid << " error " << r << dendl;

	error = true;
	goto done;
      }
      // 仅在构造成功后更新目标游标并让调用者发送。
      push_info->recovery_progress = new_progress;
      return true;
    } else {
      // done!
done:
      // 整组无错误才把该目标登记为已恢复。
      if (!error)
	get_parent()->on_peer_recover( peer, soid, push_info->recovery_info);

      // 无论成功还是读错，都释放当前目标依赖的克隆源锁。
      get_parent()->release_locks(push_info->lock_manager);
      // 删除目标记录前保留最终记账和失败报告所需的版本。
      object_stat_sum_t stat = push_info->stat;
      eversion_t v = push_info->recovery_info.version;
      pushing[soid].erase(peer);
      push_info = nullptr;

      // 最后一个目标退出后才向 PG 汇报整个对象的结果。
      if (pushing[soid].empty()) {
	if (!error)
	  // 成功时由 PG 解除对象恢复读保护并唤醒等待者。
	  get_parent()->on_global_recover(soid, stat, false);
	else
	  // 续推读取失败表明本地源有问题，向 PG 报告本机分片和版本。
	  get_parent()->on_failed_pull(
	    std::set<pg_shard_t>{ get_parent()->whoami_shard() },
	    soid,
	    v);
	// 所有确认已收尾，移除对象级推送入口。
	pushing.erase(soid);
      } else {
	// This looks weird, but we erased the current peer and need to remember
	// the error on any other one, while getting more acks.
	// 仍有目标时把错误转交给剩余首项，后续确认只收尾不再续读。
	if (error)
	  pushing[soid].begin()->second.recovery_progress.error = true;
	dout(10) << "pushed " << soid << ", still waiting for push ack from "
		 << pushing[soid].size() << " others" << dendl;
      }
      return false;
    }
  }
}

// 数据源按请求给出的版本和游标组织响应，失败用零版本表示。
void ReplicatedBackend::handle_pull(pg_shard_t peer, PullOp &op, PushOp *reply)
{
  const hobject_t &soid = op.soid;
  struct stat st;
  // 先查本地对象大小，查询失败时不能提供有效数据。
  int r = store->stat(ch, ghobject_t(soid), &st);
  if (r != 0) {
    get_parent()->clog_error() << get_info().pgid << " "
			       << peer << " tried to pull " << soid
			       << " but got " << cpp_strerror(-r);
    // 保留对象名，让请求者找到对应的拉取状态。
    prep_push_op_blank(soid, reply);
  } else {
    ObjectRecoveryInfo &recovery_info = op.recovery_info;
    ObjectRecoveryProgress &progress = op.recovery_progress;
    // 首块且请求方未知长度时，按本地实际大小修正传输计划。
    if (progress.first && recovery_info.size == ((uint64_t)-1)) {
      // Adjust size and copy_subset
      recovery_info.size = st.st_size;
      // 非空对象把请求范围裁到文件末端，空对象仅传元数据。
      if (st.st_size) {
        interval_set<uint64_t> object_range;
        object_range.insert(0, st.st_size);
        recovery_info.copy_subset.intersection_of(object_range);
      } else {
        recovery_info.copy_subset.clear();
      }
      // 未知长度的请求不应同时指定快照复用区间。
      ceph_assert(recovery_info.clone_subset.empty());
    }

    // 进度由响应消息带回，源端不另建主动推送记录。
    r = build_push_op(recovery_info, progress, 0, reply);
    // 组块失败也用零版本报告，接收端统一走拉取失败路径。
    if (r < 0)
      prep_push_op_blank(soid, reply);
  }
}

// 当接收方重算计划后只需部分字节时，同步裁剪区间与紧凑载荷。
/**
 * trim received data to remove what we don't want
 *
 * @param copy_subset intervals we want
 * @param data_included intervals we got
 * @param data_received data we got
 * @param intervals_usable intervals we want to keep
 * @param data_usable matching data we want to keep
 */
void ReplicatedBackend::trim_pushed_data(
  const interval_set<uint64_t> &copy_subset,
  const interval_set<uint64_t> &intervals_received,
  bufferlist data_received,
  interval_set<uint64_t> *intervals_usable,
  bufferlist *data_usable)
{
  // 已收到的区间全部可用时直接复用缓冲区。
  if (intervals_received.subset_of(copy_subset)) {
    *intervals_usable = intervals_received;
    *data_usable = data_received;
    return;
  }

  // 先算出最终需要写入的对象区间。
  intervals_usable->intersection_of(copy_subset,
				    intervals_received);

  // 载荷按收到的区间连续排列，偏移不包含对象中的空洞。
  uint64_t off = 0;
  // 对每个原始区间分别找出仍需保留的片段。
  for (interval_set<uint64_t>::const_iterator p = intervals_received.begin();
       p != intervals_received.end();
       ++p) {
    interval_set<uint64_t> x;
    x.insert(p.get_start(), p.get_len());
    x.intersection_of(copy_subset);
    // 原区间可能被切成多个片段，按顺序提取并拼接。
    for (interval_set<uint64_t>::const_iterator q = x.begin();
	 q != x.end();
	 ++q) {
      bufferlist sub;
      // 用原区间在载荷中的起点加上片段的相对偏移定位数据。
      uint64_t data_off = off + (q.get_start() - p.get_start());
      sub.substr_of(data_received, data_off, q.get_len());
      data_usable->claim_append(sub);
    }
    // 即使只保留一部分，也要跨过整个原区间才能找到下一段。
    off += p.get_len();
  }
}

// 源端返回零版本时关闭对应拉取并报告不可用来源。
void ReplicatedBackend::_failed_pull(pg_shard_t from, const hobject_t &soid)
{
  dout(20) << __func__ << ": " << soid << " from " << from << dendl;
  auto it = pulling.find(soid);
  // 此失败路径要求仍有拉取记录，与普通迟到数据的处理不同。
  ceph_assert(it != pulling.end());
  // 在清除状态前把失败分片及所需版本交给 PG 更新缺失信息。
  get_parent()->on_failed_pull(
    { from },
    soid,
    it->second.recovery_info.version);

  // 清掉来源索引并解锁，本次不直接重发，后续能否再拉取取决于 PG 还能否找到来源。
  clear_pull(it);
}

// 只解除来源与对象的关联，保留正向进度供完成任务使用。
void ReplicatedBackend::clear_pull_from(
  map<hobject_t, pull_info_t>::iterator piter)
{
  auto from = piter->second.from;
  pull_from_peer[from].erase(piter->second.soid);
  // 最后一个对象移除后不再检查该来源是否下线。
  if (pull_from_peer[from].empty())
    pull_from_peer.erase(from);
}

// 结束单个对象的拉取并释放所依赖的克隆源锁。
void ReplicatedBackend::clear_pull(
  map<hobject_t, pull_info_t>::iterator piter,
  bool clear_pull_from_peer)
{
  // 来源索引已移除或正在批量遍历时，由调用者负责清理。
  if (clear_pull_from_peer) {
    clear_pull_from(piter);
  }
  // 在销毁记录前通过 PG 解锁，让被阻塞的对象操作继续。
  get_parent()->release_locks(piter->second.lock_manager);
  pulling.erase(piter);
}

// 找出所有仍缺该对象的远端，批量准备首块并返回目标数。
int ReplicatedBackend::start_pushes(
  const hobject_t &soid,
  ObjectContextRef obc,
  RPGHandle *h)
{
  list< map<pg_shard_t, pg_missing_t>::const_iterator > shards;

  dout(20) << __func__ << " soid " << soid << dendl;
  // who needs it?
  ceph_assert(get_parent()->get_acting_recovery_backfill_shards().size() > 0);
  // 从参与服务、恢复和回填的分片中筛选，排除本机。
  for (set<pg_shard_t>::iterator i =
	 get_parent()->get_acting_recovery_backfill_shards().begin();
       i != get_parent()->get_acting_recovery_backfill_shards().end();
       ++i) {
    if (*i == get_parent()->whoami_shard()) continue;
    pg_shard_t peer = *i;
    // 按分片查询独立的缺失表，不能以一个目标的状态代表其他目标。
    map<pg_shard_t, pg_missing_t>::const_iterator j =
      get_parent()->get_shard_missing().find(peer);
    ceph_assert(j != get_parent()->get_shard_missing().end());
    // 只为确实缺失该对象的分片安排读取。
    if (j->second.is_missing(soid)) {
      shards.push_back(j);
    }
  }

  // If more than 1 read will occur ignore possible request to not cache
  // 单目标首块沿用批次的缓存提示，多目标首块不建议丢弃缓存，便于重复读取。
  bool cache = shards.size() == 1 ? h->cache_dont_need : false;

  // 每个目标按自己的缺失情况选择实际传输区间。
  for (auto j : shards) {
    pg_shard_t peer = j->first;
    // 先在目标批次末尾留出本对象的位置，失败时可按相同顺序撤回。
    h->pushes[peer].push_back(PushOp());
    int r = prep_push_to_replica(obc, soid, peer,
	    &(h->pushes[peer].back()), cache);
    // 任一首块准备失败都不发送本对象已准备好的其他首块。
    if (r < 0) {
      // Back out all failed reads
      // 从首个目标撤回到当前失败目标，之后的目标尚未追加。
      for (auto k : shards) {
	pg_shard_t p = k->first;
	dout(10) << __func__ << " clean up peer " << p << dendl;
	// 只弹出本轮追加的末项，保留同批其他对象。
	h->pushes[p].pop_back();
	if (p == peer) break;
      }
      // 将原始读错交给调用者清理该对象的推送状态。
      return r;
    }
  }
  // 返回零表示不必等待远端推送确认。
  return shards.size();
}
