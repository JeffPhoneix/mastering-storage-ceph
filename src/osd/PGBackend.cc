// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013,2014 Inktank Storage, Inc.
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

#include "PGBackend.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/scrub_types.h"
#include "include/random.h" // for ceph::util::generate_random_number()
#include "ReplicatedBackend.h"
#include "osd/scrubber/ScrubStore.h"
#include "ECBackend.h"
#include "ECSwitch.h"
#include "OSD.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "OSDMap.h"
#include "PGLog.h"
#include "PGLogTrimmer.h"
#include "common/LogClient.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"

using std::less;
using std::list;
using std::make_pair;
using std::map;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::ErasureCodeProfile;
using ceph::ErasureCodeInterfaceRef;

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#define DOUT_PREFIX_ARGS this
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)
static ostream& _prefix(std::ostream *_dout, PGBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout);
}

// 主分片已为对象登记恢复任务，这里只收集还需补做删除的远端分片。
void PGBackend::recover_delete_object(const hobject_t &oid, eversion_t v,
				      RecoveryHandle *h)
{
  // 当前必须已有参与恢复的分片集合，不能把空集合当作恢复完成。
  ceph_assert(get_parent()->get_acting_recovery_backfill_shards().size() > 0);
  // 逐个检查当前参与复制、恢复或回填的分片，目标可能超出 acting 集合。
  for (const auto& shard : get_parent()->get_acting_recovery_backfill_shards()) {
    // 本地删除由 PG 单独安排，不给自己发送恢复消息。
    if (shard == get_parent()->whoami_shard())
      continue;
    // 对删除记录而言，缺失表示对端尚未追到应当删除的状态。
    if (get_parent()->get_shard_missing(shard).is_missing(oid)) {
      dout(20) << __func__ << " will remove " << oid << " " << v << " from "
	       << shard << dendl;
      // 按目标分片保存对象和目标版本，等本轮恢复统一发出。
      h->deletes[shard].push_back(make_pair(oid, v));
      // 此时只把对端缺失项的 have 置零，need 仍保留到对端确认。
      get_parent()->begin_peer_recover(shard, oid);
    }
  }
}

// 将同一目标的删除项按调度成本和对象数拆成若干条恢复请求。
void PGBackend::send_recovery_deletes(int prio,
				      const map<pg_shard_t, vector<pair<hobject_t, eversion_t> > > &deletes)
{
  // 用上次重新进行 peering 的 epoch 作为本批消息的最低地图版本。
  epoch_t min_epoch = get_parent()->get_last_peering_reset_epoch();
  // 每个目标各取一次连接，拆出的消息共用该连接。
  for (const auto& p : deletes) {
    const auto& shard = p.first;
    const auto& objects = p.second;
    // 按当前地图版本查找目标 OSD 的集群连接。
    ConnectionRef con = get_parent()->get_con_osd_cluster(
      shard.osd,
      get_osdmap_epoch());
    // 无连接时跳过该目标，缺失项仍在，但本轮句柄随后会释放，不会留作重发队列。
    if (!con)
      continue;
    // 游标跨消息保留，直到这个分片的所有对象都已装入消息。
    auto it = objects.begin();
    while (it != objects.end()) {
      // 成本和对象数只约束当前消息，每次拆包重新计数。
      uint64_t cost = 0;
      uint64_t deletes = 0;
      // 保持逻辑 PG 不变，用接收方的分片号定位目标。
      spg_t target_pg = spg_t(get_parent()->get_info().pgid.pgid, shard.shard);
      // 同时携带发送分片、当前地图版本和最低版本，供对端路由和回包。
      MOSDPGRecoveryDelete *msg =
	new MOSDPGRecoveryDelete(get_parent()->whoami_shard(),
				 target_pg,
				 get_osdmap_epoch(),
				 min_epoch);
      // 沿用本轮恢复的消息优先级。
      msg->set_priority(prio);

      // 加入下一项前检查两个上限，最后一项可能使总成本超过阈值。
      while (it != objects.end() &&
	     cost < cct->_conf->osd_max_push_cost &&
	     deletes < cct->_conf->osd_max_push_objects) {
	dout(20) << __func__ << ": sending recovery delete << " << it->first
		 << " " << it->second << " to osd." << shard << dendl;
	// 复制对象和版本，发送后消息不再依赖恢复句柄中的向量。
	msg->objects.push_back(*it);
	// 删除没有数据载荷，按配置的每对象固定成本累计。
	cost += cct->_conf->osd_push_per_object_cost;
	++deletes;
	// 下一轮从尚未装入消息的第一项继续。
	++it;
      }

      // 把这条消息实际累计的成本交给调度器。
      msg->set_cost(cost);
      // 交给集群连接发送，恢复进度要等对端回复才更新。
      get_parent()->send_message_osd_cluster(msg, con);
    }
  }
}

// 先分派两种后端共用的恢复删除消息，再让具体后端识别其余协议。
bool PGBackend::handle_message(OpRequestRef op)
{
  switch (op->get_req()->get_type()) {
  // 接收端接手整批删除，返回真只表示消息已被消费。
  case MSG_OSD_PG_RECOVERY_DELETE:
    handle_recovery_delete(op);
    return true;

  // 主分片收到恢复回包后逐对象检查缺失状态。
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    handle_recovery_delete_reply(op);
    return true;

  default:
    break;
  }

  // 副本池在此将写请求和提交回复分别交给 do_repop 和 do_repop_reply。
  // 纠删码池由 ECSwitch 分派，子类返回假时父 PG 继续识别消息。
  return _handle_message(op);
}

// 接收分片为每个删除项安排本地恢复，整批子回调收齐后才考虑回复。
void PGBackend::handle_recovery_delete(OpRequestRef op)
{
  // 分派已按类型筛选，这里按删除请求读取对象版本列表。
  auto m = op->get_req<MOSDPGRecoveryDelete>();
  ceph_assert(m->get_type() == MSG_OSD_PG_RECOVERY_DELETE);
  dout(20) << __func__ << " " << *op->get_req() << dendl;

  op->mark_started();

  // 汇合器在锁内记录剩余子项和首个负结果，激活且子项归零后才在锁外调用完成动作。
  C_GatherBuilder gather(cct);
  // 每对对象和版本各占一个子回调，避免只等最后入队的事务。
  for (const auto &p : m->objects) {
    // 删除对象和快照映射的事务完成后，PG 持锁复查重置，若已重置则解锁并以 -EAGAIN 完成子回调。
    // 否则 PG 把子回调交给记录恢复进度的第二笔事务，等应用和提交都完成。
    get_parent()->remove_missing_object(p.first, p.second, gather.new_sub());
  }

  // 在请求仍可访问时准备回包，异步完成时无需重读请求。
  auto reply = make_message<MOSDPGRecoveryDeleteReply>();
  // 先填入本地分片身份，主端收到确认后据此选择缺失表。
  reply->from = get_parent()->whoami_shard();
  // 回复沿用请求优先级，并把目标分片换回请求发送方。
  reply->set_priority(m->get_priority());
  reply->pgid = spg_t(get_parent()->get_info().pgid.pgid, m->from.shard);
  // 原样返回请求的两个 epoch，保留这一批恢复所属的地图上下文。
  reply->map_epoch = m->map_epoch;
  reply->min_epoch = m->min_epoch;
  // 回显整批对象及版本，主端按对象分别判断是否完成。
  reply->objects = m->objects;
  // 持有原连接引用，使延后发送仍能走请求来路。
  ConnectionRef conn = m->get_connection();

  // 闭包持有回包和连接的引用，捕获的 this 指针本身不延长后端寿命。
  gather.set_finisher(new LambdaContext(
    [=, this](int r) {
      // 子项报告重置时抑制整批回复，此处不再检查 epoch，也不自行重试。
      if (r != -EAGAIN) {
	// 这里只排除重试信号，没有逐项编码错误码。
	get_parent()->send_message_osd_cluster(reply, conn.get());
      }
    }));
  // 非空批次若已全部完成可在激活时立即回复，空批次未创建汇合器，不会调用完成动作。
  gather.activate();
}

// 主端按回包中的删除版本推进对端进度，再判断能否结束对象恢复。
void PGBackend::handle_recovery_delete_reply(OpRequestRef op)
{
  auto m = op->get_req<MOSDPGRecoveryDeleteReply>();
  ceph_assert(m->get_type() == MSG_OSD_PG_RECOVERY_DELETE_REPLY);
  dout(20) << __func__ << " " << *op->get_req() << dendl;

  // 同一批对象在其他分片上的缺失情况可能不同，逐项重新判断。
  for (const auto &p : m->objects) {
    ObjectRecoveryInfo recovery_info;
    hobject_t oid = p.first;
    // 使用对端确认的版本，不用主端此刻的最新版本替换它。
    recovery_info.version = p.second;
    // 对端必须仍有该缺失项，got 允许删除项跳过版本下界检查，移除后再更新位置表。
    get_parent()->on_peer_recover(m->from, oid, recovery_info);
    // 从全部完成的假设出发，遇到第一个仍缺失的分片即可停止检查。
    bool peers_recovered = true;
    // 按当前恢复参与集合复查，不能只统计本批收到多少条回复。
    for (const auto& shard : get_parent()->get_acting_recovery_backfill_shards()) {
      // 本地缺失表单独维护，不能按远端分片查询。
      if (shard == get_parent()->whoami_shard())
	continue;
      // 任一远端仍缺失就保留恢复任务，等待后续进展。
      if (get_parent()->get_shard_missing(shard).is_missing(oid)) {
	dout(20) << __func__ << " " << oid << " still missing on at least "
		 << shard << dendl;
	peers_recovered = false;
	break;
      }
    }
    // 只有远端和本地都不再缺失该对象，才能通知 PG 收尾。
    if (peers_recovered && !get_parent()->get_local_missing().is_missing(oid)) {
      dout(20) << __func__ << " completed recovery, local_missing = "
	       << get_parent()->get_local_missing() << dendl;
      object_stat_sum_t stat_diff;
      // 按恢复完成的对象计一次，不按副本回包数累加。
      stat_diff.num_objects_recovered = 1;
      // PG 仅在对象上下文带恢复读标记时释放它，随后注销恢复任务并唤醒等待者。
      get_parent()->on_global_recover(p.first, stat_diff, true);
    }
  }
}

// 将一条日志描述的修改逆序还原，生成的操作并入调用方事务。
void PGBackend::rollback(
  const pg_log_entry_t &entry,
  ObjectStore::Transaction *t)
{

  // 每种修改先构造自己的逆操作，再把此前积累的逆操作接到其后。
  struct RollbackVisitor : public ObjectModDesc::Visitor {
    // 借用日志中的对象标识，所有逆操作针对同一个逻辑对象。
    const hobject_t &hoid;
    // 通过所属后端取得本地分片布局并生成存储操作。
    PGBackend *pg;
    // 保留原条目以判断哪些分片实际参与了写入。
    const pg_log_entry_t &entry;
    // 暂存当前条目的逆操作，遍历结束后才交给外层事务。
    ObjectStore::Transaction t;
    // 访问期间借用后端和条目，不延长它们的生命周期。
    RollbackVisitor(
      const hobject_t &hoid,
      PGBackend *pg,
      const pg_log_entry_t &entry) : hoid(hoid), pg(pg), entry(entry) {}
    // 撤销追加时按旧逻辑长度推算本分片应保留的字节数。
    void append(uint64_t old_size) override {
      ObjectStore::Transaction temp;
      auto dpp = pg->get_parent()->get_dpp();
      // 纠删码分片的本地长度可能与整个对象的长度不同。
      const uint64_t shard_size = pg->object_size_to_shard_size(old_size,
		       pg->get_parent()->whoami_shard().shard);
      ldpp_dout(dpp, 20) << " entry " << entry.version
			 << " rollback append object_size " << old_size
			 << " shard_size " << shard_size << dendl;
      // 先生成截断操作，再接上已收集的逆操作。
      pg->rollback_append(hoid, shard_size, &temp);
      temp.append(t);
      // 交换后由成员事务保存新的逆序序列。
      temp.swap(t);
    }
    // 按分片承担的元数据职责选择需要还原的属性。
    void setattrs(map<string, std::optional<bufferlist> > &attrs) override {
      auto dpp = pg->get_parent()->get_dpp();
      const pg_pool_t &pool = pg->get_parent()->get_pool();
      // 池布局中的非主分片只需考虑对象信息属性。
      if (pool.is_nonprimary_shard(pg->get_parent()->whoami_shard().shard)) {
        // 写入集合使用相对分片号，未被本次写入触及的分片跳过属性回滚。
        if (entry.is_written_shard(pool.get_relative_shard(pg->get_parent()->whoami_shard().shard))) {
          // Written shard - only rollback OI attr
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " written shard OI attr rollback "
			     << pg->get_parent()->whoami_shard().shard
			     << dendl;
	  ObjectStore::Transaction temp;
	  // 仅恢复对象信息，避免在非主分片增删其他属性。
	  pg->rollback_setattrs(hoid, attrs, &temp, true);
	  // 把本次属性恢复放到先前收集的操作之前。
	  temp.append(t);
	  temp.swap(t);
	} else {
	  // Unwritten shard - nothing to rollback
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " unwritten shard skipping attr rollback "
			     << pg->get_parent()->whoami_shard().shard
			     << dendl;
	}
      } else {
	// Primary shard - rollback all attrs
	ldpp_dout(dpp, 20) << " entry " << entry.version
			   << " primary_shard attr rollback "
			   << pg->get_parent()->whoami_shard().shard
			   << dendl;
	ObjectStore::Transaction temp;
	// 保存完整属性的分片既要写回旧值，也要删除此次新增的属性。
	pg->rollback_setattrs(hoid, attrs, &temp, false);
	// 保持属性逆操作与其他修改的逆序关系。
	temp.append(t);
	temp.swap(t);
      }
    }
    // 撤销已保存旧对象的删除，要求旧代可移回原位。
    void rmobject(version_t old_version) override {
      ObjectStore::Transaction temp;
      // 把旧版本对象恢复为当前代，再执行更早修改的逆操作。
      pg->rollback_stash(hoid, old_version, &temp);
      temp.append(t);
      temp.swap(t);
    }
    // 撤销尝试性删除时，允许原对象本来就不存在。
    void try_rmobject(version_t old_version) override {
      ObjectStore::Transaction temp;
      // 使用容许源缺失的重命名，再接回已有逆操作。
      pg->rollback_try_stash(hoid, old_version, &temp);
      temp.append(t);
      temp.swap(t);
    }
    // 撤销创建要同时移除新对象与它的快照映射。
    void create() override {
      ObjectStore::Transaction temp;
      // 删除先于此前积累的逆操作，便于随后恢复同名旧对象。
      pg->rollback_create(hoid, &temp);
      temp.append(t);
      temp.swap(t);
    }
    // 用修改前的快照集合恢复对象索引。
    void update_snaps(const set<snapid_t> &snaps) override {
      ObjectStore::Transaction temp;
      // 让 PG 将快照映射变更也写入这组逆序操作。
      pg->get_parent()->pgb_set_object_snap_mapping(hoid, snaps, &temp);
      temp.append(t);
      temp.swap(t);
    }
    // 从指定旧代逐段还原本分片参与写入的范围。
    void rollback_extents(
      const version_t gen,
      const std::vector<std::pair<uint64_t, uint64_t>> &extents,
      const uint64_t object_size,
      const std::vector<shard_id_set> &shards) override {
      ObjectStore::Transaction temp;
      const pg_pool_t& pool = pg->get_parent()->get_pool();
      // 只有启用纠删码优化的池才允许日志带有显式写入分片集合。
      ceph_assert(entry.written_shards.empty() ||
		  pool.allows_ecoptimizations());
      auto dpp = pg->get_parent()->get_dpp();
      // 记录是否有区间选中本分片，用于决定是否清理备份代。
      bool donework = false;
      // 将本地绝对分片号换成区间掩码使用的相对编号。
      const shard_id_t rel_shard =
        pool.get_relative_shard(pg->get_parent()->whoami_shard().shard);
      // 若提供逐段分片表，其下标必须与区间一一对应。
      ceph_assert(shards.empty() || shards.size() == extents.size());
      // 同一对象的不同区间可能由不同分片承担。
      for (unsigned int i = 0; i < extents.size(); i++) {
        // 没有分片表或本段集合为空时不筛选，否则只恢复集合内的分片。
        if (shards.empty() ||
	    shards[i].empty() ||
            shards[i].contains(rel_shard)) {
	  // Written shard - rollback extents
	  // 用对象大小换算本地字节上界，供尾段裁剪。
	  const uint64_t shard_size = pg->object_size_to_shard_size(
					object_size,
					pg->get_parent()->whoami_shard().shard);
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " written shard rollback_extents "
			     << entry.written_shards
			     << " shards "
			     << (shards.empty() ? shard_id_set() : shards[i])
			     << " " << pg->get_parent()->whoami_shard().shard
			     << " " << object_size
			     << " " << shard_size
			     << dendl;
	  // 按备份代、偏移和长度生成复制操作，越过分片末尾的部分不会复制。
	  pg->rollback_extents(gen, extents[i].first, extents[i].second,
			       hoid, shard_size, &temp);
	  // 即使区间完全越界，只要选中过本分片也会进入旧代清理。
	  donework = true;
	} else {
	  // Unwritten shard - nothing to rollback
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " unwritten shard skipping rollback_extents "
			     << entry.written_shards
			     << " " << pg->get_parent()->whoami_shard().shard
			     << dendl;
	}
      }
      // 没有区间选中本分片时，原有逆操作序列保持不变。
      if (donework) {
	// 把删除旧代排在已有序列末尾，避免复制前丢失源数据。
	t.remove(
	  pg->coll,
	  ghobject_t(hoid, gen, pg->get_parent()->whoami_shard().shard));
	// 将本批区间复制排到包含旧代删除的序列之前。
	temp.append(t);
	temp.swap(t);
      }
    }
  };

  // 必须有可回滚的修改描述才能构造逆操作。
  ceph_assert(entry.mod_desc.can_rollback());
  // 访问器只在本次遍历中持有条目引用。
  RollbackVisitor vis(entry.soid, this, entry);
  // 按记录顺序访问修改，由各方法前插逆操作。
  entry.mod_desc.visit(&vis);
  // 外层事务已有操作保留在前，提交时机由调用者决定。
  t->append(vis.t);
}

// 当回滚边界前移时，处理已无须保留的回滚信息。
void PGBackend::rollforward(
  const pg_log_entry_t &entry,
  ObjectStore::Transaction *t)
{
  auto dpp = get_parent()->get_dpp();
  ldpp_dout(dpp, 20) << __func__ << ": entry=" << entry << dendl;
  // 公共裁剪器跳过不可回滚条目，对其余条目清理旧代并处理待应用的 OMAP 更新。
  pg_log_trim::rollforward(this, entry, t);
}

// 日志条目离开保留范围时一并处理附属的回滚数据。
void PGBackend::trim(
  const pg_log_entry_t &entry,
  ObjectStore::Transaction *t)
{
  // 普通裁剪与前滚使用同一种访问器，产生的存储操作仍归调用方事务。
  pg_log_trim::trim(this, entry, t);
}

// 对象已移除时只清理遗留数据，避免把旧的 OMAP 更新写回。
void PGBackend::trim_after_remove(
  const pg_log_entry_t &entry,
  ObjectStore::Transaction *t)
{
  // 删除后专用访问器仍会清理暂存对象和区间备份。
  pg_log_trim::trim_after_remove(this, entry, t);
}

// 尝试将当前对象留作回滚源，允许当前对象不存在。
void PGBackend::try_stash(
  const hobject_t &hoid,
  version_t v,
  ObjectStore::Transaction *t)
{
  // 保持集合和分片不变，用版本号作为备份代号。
  t->try_rename(
    coll,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
    ghobject_t(hoid, v, get_parent()->whoami_shard().shard));
}

// 按日志顺序维护非主分片因部分写而跳过的版本区间。
void PGBackend::partial_write(
   pg_info_t *info,
   eversion_t previous_version,
   const pg_log_entry_t &entry)
{
  // 进度直接写入调用者提供的 PG 信息。
  ceph_assert(info != nullptr);
  // 本条未限定写入分片且没有历史区间时，无需建立跟踪表。
  if (entry.written_shards.empty() && info->partial_writes_last_complete.empty()) {
    return;
  }
  const pg_pool_t &pool = get_parent()->get_pool();
  // 非主分片只看得到涉及自身的写，无法推断其他分片跳过了哪些版本。
  if (pool.is_nonprimary_shard(get_parent()->whoami_shard().shard)) {
    // Don't update pwlc on nonprimary shards because they only
    // observe writes that update their shard
    return;
  }
  auto dpp = get_parent()->get_dpp();
  ldpp_dout(dpp, 20) << __func__ << " version=" << entry.version
		     << " written_shards=" << entry.written_shards
		     << " pwlc=e" << info->partial_writes_last_complete_epoch
		     << ":" << info->partial_writes_last_complete
		     << " previous_version=" << previous_version
		     << dendl;
  // 每个非主分片可以有不同的连续缺口，须分别推进。
  for (shard_id_t shard : pool.nonprimary_shards) {
    // nonprimary_shards and partial_writes_last_complete are keyed by absolute
    // shard id, but written_shards holds relative ids.
    // 表以绝对分片号为键，查询写入集合时才转换为相对编号。
    auto pwlc_iter = info->partial_writes_last_complete.find(shard);
    // 本条未写该分片时，尝试新建或延长它跳过的区间。
    if (!entry.is_written_shard(pool.get_relative_shard(shard))) {
      // 第一次跳过时还没有可供延长的记录。
      if (pwlc_iter == info->partial_writes_last_complete.end()) {
	// 1st partial write since all logs were updated
	// 以紧邻的前一版本为基准，第二个端点记录本次跳过的版本。
	info->partial_writes_last_complete[shard] =
	  std::pair(previous_version, entry.version);
        // 另记更新时的地图 epoch，不能用日志条目的 epoch 代替。
        info->partial_writes_last_complete_epoch = get_osdmap_epoch();
	continue;
      }
      // 两端点引用表内记录，后续赋值直接更新调用者的状态。
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // 两端相等表示当前没有展开的缺口，还须排除无效和超前的进度。
      if (old_v == new_v) {
        // 最大版本号标记回填或异步恢复期间的无效进度，保持原值。
        if (old_v.version == eversion_t::max().version) {
	  // shard is backfilling or in async recovery, pwlc is
	  // invalid
	  ldpp_dout(dpp, 20) << __func__ << " pwlc invalid " << shard
			   << dendl;
	// peering 期间可能已推进过此条，重放时保留原基准及其 epoch。
	} else if (old_v >= entry.version) {
	  // Abnormal case - consider_adjusting_pwlc may advance pwlc
	  // during peering because all shards have updates but these
	  // have not been marked complete. At the end of peering
	  // partial_write catches up with these entries - these need
	  // to be ignored to preserve old_v.epoch
	  ldpp_dout(dpp, 20) << __func__ << " pwlc is ahead of entry " << shard
			   << dendl;
	} else {
	  // 开启新缺口，将起点放在这次未写入之前。
	  old_v = previous_version;
	  new_v = entry.version;
	  // 只有实际更新进度才刷新地图版本。
	  info->partial_writes_last_complete_epoch = get_osdmap_epoch();
	}
      // 旧终点正好衔接前一版本时，起点仍然有效。
      } else if (new_v == previous_version) {
	// Subsequent partial write, contiguous versions
	// 连续跳过只延长终点，并记录此次更新所在的地图版本。
	new_v = entry.version;
	info->partial_writes_last_complete_epoch = get_osdmap_epoch();
      } else {
	// 中间版本不连续时无法证明整段都被跳过，保留原区间。
	// Subsequent partial write, discontiguous versions
	ldpp_dout(dpp, 20) << __func__ << " cannot update shard " << shard
			   << dendl;
      }
    // 本条写入该分片时只处理已有记录，无需为每次完整写建表。
    } else if (pwlc_iter != info->partial_writes_last_complete.end()) {
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // Log updated or shard absent, partial write entry is a no-op
      // 无效标记不能靠一条写入记录解除。
      if (old_v.version == eversion_t::max().version) {
	// shard is backfilling or in async recovery, pwlc is invalid
	ldpp_dout(dpp, 20) << __func__ << " pwlc invalid " << shard
			   << dendl;
      // 已追到此版本或更远时，避免重放导致版本回退。
      } else if (old_v >= entry.version) {
	// Abnormal case - see above
	ldpp_dout(dpp, 20) << __func__ << " pwlc is ahead of entry " << shard
			   << dendl;
      } else {
	// 分片日志已更新，两端合到当前版本以结束此前的缺口。
	old_v = new_v = entry.version;
	// 同步记录关闭缺口时的地图版本。
	info->partial_writes_last_complete_epoch = get_osdmap_epoch();
      }
    }
  }
  ldpp_dout(dpp, 20) << __func__ << " after pwlc=e"
		     << info->partial_writes_last_complete_epoch
		     << ":" << info->partial_writes_last_complete << dendl;
}

// 将正式对象和快照索引的删除放在同一笔事务中。
void PGBackend::remove(
  const hobject_t &hoid,
  ObjectStore::Transaction *t) {
  // 临时对象不走正式对象的快照清理路径。
  ceph_assert(!hoid.is_temp());
  // 只移除本分片当前代，历史回滚代另行裁剪。
  t->remove(
    coll,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  // 让 PG 一并清除指向该对象的快照映射。
  get_parent()->pgb_clear_object_snap_mapping(hoid, t);
}

// 区间切换时将尚未转正或移除的临时对象交给清理事务。
void PGBackend::on_change_cleanup(ObjectStore::Transaction *t)
{
  dout(10) << __func__ << dendl;
  // clear temp
  // 遍历后端登记的临时对象，无需扫描整个集合。
  for (set<hobject_t>::iterator i = temp_contents.begin();
       i != temp_contents.end();
       ++i) {
    dout(10) << __func__ << ": Removing oid "
	     << *i << " from the temp collection" << dendl;
    // 按本地分片号定位临时对象，直接加入删除操作。
    t->remove(
      coll,
      ghobject_t(*i, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  }
  // 所有删除都已写入事务即可清空内存记录，事务仍待调用方提交。
  temp_contents.clear();
}

// 分页列出正式对象，过滤内部条目后不足最小数量时继续读取。
int PGBackend::objects_list_partial(
  const hobject_t &begin,
  int min,
  int max,
  vector<hobject_t> *ls,
  hobject_t *next)
{
  // 结果追加到调用方容器，已有元素也计入页大小。
  ceph_assert(ls);
  // Starts with the smallest generation to make sure the result list
  // has the marker object (it might have multiple generations
  // though, which would be filtered).
  ghobject_t _next;
  // 最小起点沿用默认游标，普通起点从第零代开始避免漏掉标记对象。
  if (!begin.is_min())
    _next = ghobject_t(begin, 0, get_parent()->whoami_shard().shard);
  ls->reserve(max);
  int r = 0;

  // 最少返回数不能高于本页容量，集合耗尽时仍可能不足。
  if (min > max)
    min = max;

  // 在可见对象数达标或底层游标到达末尾时停下。
  while (!_next.is_max() && ls->size() < (unsigned)min) {
    vector<ghobject_t> objects;
    // 只有 up 和 acting 成员共同支持修正版列举语义时才切换接口。
    if (HAVE_FEATURE(parent->min_upacting_features(),
                     OSD_FIXED_COLLECTION_LIST)) {
      // 本轮最多读取剩余容量，底层同时给出下一次扫描的游标。
      r = store->collection_list(
        ch,
        _next,
        ghobject_t::get_max(),
        max - ls->size(),
        &objects,
        &_next);
    } else {
      // 混合版本期间沿用旧列举方式，仍按剩余容量分页。
      r = store->collection_list_legacy(
        ch,
        _next,
        ghobject_t::get_max(),
        max - ls->size(),
        &objects,
        &_next);
    }
    // 出错后停止翻页，保留已追加结果并把错误码传回调用方。
    if (r != 0) {
      derr << __func__ << " list collection " << ch << " got: " << cpp_strerror(r) << dendl;
      break;
    }
    // 底层返回的是带分片和代号的物理对象，需要筛出逻辑对象。
    for (vector<ghobject_t>::iterator i = objects.begin();
	 i != objects.end();
	 ++i) {
      // 跳过 PG 元数据与未转正的临时对象。
      if (i->is_pgmeta() || i->hobj.is_temp()) {
	continue;
      }
      // 只返回当前代，避免同一对象的回滚副本重复占位。
      if (i->is_no_gen()) {
	ls->push_back(i->hobj);
      }
    }
  }
  // 仅在成功时交付下一页的逻辑起点，失败时不改调用方游标。
  if (r == 0)
    *next = _next.hobj;
  return r;
}

// 一次扫描给定范围，可将带代号的回滚对象单独交给调用者。
int PGBackend::objects_list_range(
  const hobject_t &start,
  const hobject_t &end,
  vector<hobject_t> *ls,
  vector<ghobject_t> *gen_obs)
{
  // 普通对象列表必须提供，历史代列表可省略。
  ceph_assert(ls);
  vector<ghobject_t> objects;
  int r;
  // 按参与成员共有特性选择与分页扫描一致的列举语义。
  if (HAVE_FEATURE(parent->min_upacting_features(),
                   OSD_FIXED_COLLECTION_LIST)) {
    // 两端都使用本分片的当前代标识，按存储层范围读取且不索取续扫游标。
    r = store->collection_list(
      ch,
      ghobject_t(start, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      ghobject_t(end, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      INT_MAX,
      &objects,
      NULL);
  } else {
    // 旧接口沿用相同的起止键和数量上限。
    r = store->collection_list_legacy(
      ch,
      ghobject_t(start, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      ghobject_t(end, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      INT_MAX,
      &objects,
      NULL);
  }
  ls->reserve(objects.size());
  // 遍历底层已返回的条目，最后原样返回列举状态。
  for (vector<ghobject_t>::iterator i = objects.begin();
       i != objects.end();
       ++i) {
    // 内部元数据和临时对象不进入任一输出列表。
    if (i->is_pgmeta() || i->hobj.is_temp()) {
      continue;
    }
    // 当前代只向上层暴露逻辑对象标识。
    if (i->is_no_gen()) {
      ls->push_back(i->hobj);
    // 调用方需要历史代时保留完整物理标识，便于区分各代。
    } else if (gen_obs) {
      gen_obs->push_back(*i);
    }
  }
  return r;
}

// 读取本地当前代的单个属性，可只查询状态而不接收内容。
int PGBackend::objects_get_attr(
  const hobject_t &hoid,
  const string &attr,
  bufferlist *out)
{
  bufferptr bp;
  // 用临时缓冲接收属性，读取失败不会覆盖调用方原有数据。
  int r = store->getattr(
    ch,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
    attr.c_str(),
    bp);
  // 仅在读取成功且提供输出容器时替换原内容。
  if (r >= 0 && out) {
    out->clear();
    // 移交缓冲区，避免再复制属性字节。
    out->push_back(std::move(bp));
  }
  return r;
}

// 读取当前分片正式对象的全部属性。
int PGBackend::objects_get_attrs(
  const hobject_t &hoid,
  map<string, bufferlist, less<>> *out)
{
  // 直接填充调用方的属性表并透传存储层返回码。
  return store->getattrs(
    ch,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
    *out);
}

// 按旧值恢复属性，非主分片可限定为只恢复对象信息。
void PGBackend::rollback_setattrs(
  const hobject_t &hoid,
  map<string, std::optional<bufferlist> > &old_attrs,
  ObjectStore::Transaction *t,
  bool only_oi) {
  // 将有旧值的属性集中起来，区分空值和原先不存在的键。
  map<string, bufferlist, less<>> to_set;
  // 属性回滚只针对正式对象。
  ceph_assert(!hoid.is_temp());
  // 每项描述一个键在修改之前是否存在及其原值。
  for (map<string, std::optional<bufferlist> >::iterator i = old_attrs.begin();
       i != old_attrs.end();
       ++i) {
    // 即使旧值长度为零，只要存在就应写回。
    if (i->second) {
      to_set[i->first] = *(i->second);
    // 完整回滚时删除原先不存在的属性，仅恢复对象信息时跳过删除。
    } else if (!only_oi) {
      // 将单键删除加入事务，后续批量写回的集合不含该键。
      t->rmattr(
	coll,
	ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
	i->first);
    }
  }
  // 非主分片只写回对象信息，必要时修正其中的版本。
  if (only_oi) {
    // 该路径依赖日志提供旧对象信息，不能用缺省对象代替。
    auto oi_iter = to_set.find(OI_ATTR);
    ceph_assert(oi_iter != to_set.end());
    object_info_t oi;
    auto p = oi_iter->second.cbegin();
    // 解码旧值以检查本分片是否落后于对象版本。
    decode(oi, p);

    shard_id_t my_shard = get_parent()->whoami_shard().shard;
    // 版本表按池内相对编号索引，存储键仍用绝对分片号。
    const shard_id_t rel_shard = get_parent()->get_pool().get_relative_shard(my_shard);
    // 只有显式记录了不同版本时才需要重编码。
    if (oi.shard_versions.contains(rel_shard) && oi.shard_versions.at(rel_shard) != oi.version) {
      // 将对象信息的基准版本改为本分片实际持有的版本。
      oi.version = oi.shard_versions.at(rel_shard);
      // 清除不早于新基准的条目，只保留仍落后的分片版本。
      std::erase_if(oi.shard_versions,
        [&oi](const auto& kv) { return kv.second >= oi.version; });
      
      bufferlist bl;
      // 按当前地图中的 OSD 特性编码调整后的对象信息。
      encode(oi, bl, get_osdmap()->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
      
      // 单独写入修正后的对象信息，其他属性保持不变。
      t->setattr(
        coll,
        ghobject_t(hoid, ghobject_t::NO_GEN, my_shard),
        OI_ATTR,
        bl);
    } else {
      // 版本无需调整时直接复用日志中原有的编码。
      t->setattr(
        coll,
        ghobject_t(hoid, ghobject_t::NO_GEN, my_shard),
        OI_ATTR,
        oi_iter->second);
    }
  } else {
    // 完整回滚将有旧值的属性一次写回，与前面的删键操作一起提交。
    t->setattrs(
      coll,
      ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      to_set);
  }
}

// 撤销追加时将本地当前代截回写入前的分片长度。
void PGBackend::rollback_append(
  const hobject_t &hoid,
  uint64_t old_shard_size,
  ObjectStore::Transaction *t) {
  // 临时对象不参与日志描述的追加回滚。
  ceph_assert(!hoid.is_temp());
  // 截断参数已经是分片字节数，无需再按条带换算。
  t->truncate(
    coll,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
    old_shard_size);
}

// 撤销有确定备份的删除，将旧代恢复到正式对象名下。
void PGBackend::rollback_stash(
  const hobject_t &hoid,
  version_t old_version,
  ObjectStore::Transaction *t) {
  // 备份按正式对象名和旧版本寻址。
  ceph_assert(!hoid.is_temp());
  // 先移除可能占用当前代名称的新对象。
  t->remove(
    coll,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  // 再将指定旧代移回同一分片的当前代，要求源对象存在。
  t->collection_move_rename(
    coll,
    ghobject_t(hoid, old_version, get_parent()->whoami_shard().shard),
    coll,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
}

// 撤销可选备份时，即使没有旧代也要移除当前内容。
void PGBackend::rollback_try_stash(
  const hobject_t &hoid,
  version_t old_version,
  ObjectStore::Transaction *t) {
  // 此处处理正式对象的历史代，不查临时对象集合。
  ceph_assert(!hoid.is_temp());
  dout(20) << __func__ << " " << hoid << " " << old_version << dendl;
  // 无论先前是否成功暂存，都先清理当前代。
  t->remove(
    coll,
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  // 旧代存在才移回，源缺失时保留对象不存在的状态。
  t->try_rename(
    coll,
    ghobject_t(hoid, old_version, get_parent()->whoami_shard().shard),
    ghobject_t(hoid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
}

// 只复制备份区间与旧分片有效字节范围的交集。
void PGBackend::rollback_extents(
  version_t gen,
  const uint64_t offset,
  uint64_t length,
  const hobject_t &hoid,
  const uint64_t shard_size,
  ObjectStore::Transaction *t) {
  // 源代与当前代必须位于同一本地分片。
  auto shard = get_parent()->whoami_shard().shard;
  // 从末尾或更远处开始的区间没有可还原的字节。
  if (offset >= shard_size) {
    // extent on this shard is beyond the end of the object - nothing to do
    dout(20) << __func__ << " " << hoid << " "
	     << offset << "~" << length << " is out of range "
	     << shard_size << dendl;
  } else {
    // 起点有效但终点越界时，只能恢复到原分片末尾。
    if (offset + length > shard_size) {
      dout(20) << __func__ << " " << length << " is being truncated" << dendl;
      // extent on this shard goes beyond end of the object - truncate length
      // 按字节缩短复制长度，避免恢复操作扩大对象。
      length = shard_size - offset;
    }
    dout(20) << __func__ << " " << hoid << " " << offset << "~" << length
	     << dendl;
    // 从指定备份代复制到当前代，源和目标使用相同的分片内偏移。
    t->clone_range(
      coll,
      ghobject_t(hoid, gen, shard),
      ghobject_t(hoid, ghobject_t::NO_GEN, shard),
      offset,
      length,
      offset);
  }
}

// 按完整物理标识探测对象，允许调用方指定备份代。
bool PGBackend::object_exists(const ghobject_t &oid)
{
  struct stat st;
  // 只有查询成功才返回真，无法据此区分对象缺失和其他查询错误。
  return store->stat(ch, oid, &st, true) == 0;
}

// 回滚窗口关闭后移除指定版本的备份。
void PGBackend::trim_rollback_object(
  const hobject_t &hoid,
  version_t old_version,
  ObjectStore::Transaction *t) {
  // 回滚代依附于正式对象，不能传入临时对象标识。
  ceph_assert(!hoid.is_temp());
  dout(20) << __func__ << " trim " << hoid << " " << old_version << dendl;
  // 精确删除本分片的旧代，保留当前对象及其快照映射。
  t->remove(
    coll, ghobject_t(hoid, old_version, get_parent()->whoami_shard().shard));
}

// 按池类型为 PG 创建后端，决定后续事务提交和消息分派的具体实现。
PGBackend *PGBackend::build_pg_backend(
  const pg_pool_t &pool,
  const map<string,string>& profile,
  Listener *l,
  coll_t coll,
  ObjectStore::CollectionHandle &ch,
  ObjectStore *store,
  CephContext *cct,
  ECExtentCache::LRU &ec_extent_cache_lru)
{
  // 复制编码配置供插件工厂使用，保留调用方的原始配置。
  ErasureCodeProfile ec_profile = profile;
  switch (pool.type) {
  // 副本池通过此分支接入普通写的提交与回包路径。
  case pg_pool_t::TYPE_REPLICATED: {
    // 将 PG 监听器和本地集合交给副本后端，供其发送子操作并排队本地事务。
    return new ReplicatedBackend(l, coll, ch, store, cct);
  }
  // 纠删码池先取得编码实现，再创建负责选择具体实现的后端。
  case pg_pool_t::TYPE_ERASURE: {
    ErasureCodeInterfaceRef ec_impl;
    stringstream ss;
    // 配置必须提供插件名，工厂从配置目录加载实现并写出诊断信息。
    ceph::ErasureCodePluginRegistry::instance().factory(
      profile.find("plugin")->second,
      cct->_conf.get_val<std::string>("erasure_code_dir"),
      ec_profile,
      &ec_impl,
      &ss);
    // 后续条带布局依赖有效编码器，创建失败时不能继续。
    ceph_assert(ec_impl);
    // ECSwitch 按池是否启用纠删码优化选择 ECBackend 或 ECBackendL 提交事务。
    return new ECSwitch(
      l,
      coll,
      ch,
      store,
      cct,
      ec_impl,
      pool.stripe_width,
      ec_extent_cache_lru);
  }
  default:
    // 未知池类型没有可用的复制语义，直接终止。
    ceph_abort();
    return NULL;
  }
}

// 每次推进当前对象的清洗，深度扫描未结束时保留位置供下次续扫。
int PGBackend::be_scan_list(
  const Scrub::ScrubCounterSet& io_counters,
  ScrubMap &map,
  ScrubMapBuilder &pos)
{
  dout(10) << __func__ << " " << pos << dendl;
  // 调用方须先判断列表未结束且当前位置仍有对象。
  ceph_assert(!pos.done());
  ceph_assert(pos.pos < pos.ls.size());
  // 用同一游标确定本次扫描和下次续扫的对象。
  hobject_t& poid = pos.ls[pos.pos];
  auto& perf_logger = *(get_parent()->get_logger());

  int r = 0;
  // 复用映射中的对象记录，使分段读取保留已采集的元数据。
  ScrubMap::object &o = map.objects[poid];
  // 首次扫描才读取大小和属性，深度扫描续入时跳过这一段。
  if (!pos.metadata_done) {
    perf_logger.inc(io_counters.stats_cnt);
    struct stat st;
    // 查询本地当前代的存储信息，允许把输入输出错误交给下方分类。
    r = store->stat(
      ch,
      ghobject_t(
	poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
      &st,
      true);

    // 只有对象仍可查询时才读取扩展属性。
    if (r == 0) {
      perf_logger.inc(io_counters.getattr_cnt);
      // 记录本分片实际字节数，纠删码对象的逻辑长度可能不同。
      o.size = st.st_size;
      // 已找到的对象不应同时标为负条目。
      ceph_assert(!o.negative);
      // 将本地属性读入清洗记录，供后续跨分片比对。
      r = store->getattrs(
	ch,
	ghobject_t(
	  poid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard),
	o.attrs);
    }

    // 列举后对象可能消失，查询大小或读取属性时都可能发现缺失。
    if (r == -ENOENT) {
      dout(25) << __func__ << "  " << poid << " got " << r
	       << ", removing from map" << dendl;
      // 移除刚才取得的记录，后续必须跳过该对象。
      map.objects.erase(poid);
    // 输入输出错误要保留对象记录，供清洗判定损坏。
    } else if (r == -EIO) {
      dout(25) << __func__ << "  " << poid << " got " << r
	       << ", stat_error" << dendl;
      // 标记元数据读取失败，避免把读错当作对象不存在。
      o.stat_error = true;
    // 其他非零结果超出此处可恢复的错误范围。
    } else if (r != 0) {
      derr << __func__ << " got: " << cpp_strerror(r) << dendl;
      ceph_abort();
    }

    // 已分类的缺失或读错都跳过数据扫描，继续下一个对象。
    if (r != 0) {
      dout(25) << __func__ << "  " << poid << " got " << r
	       << ", skipping" << dendl;
      // 推进后返回零，表示本对象本轮处理结束。
      pos.next_object();
      return 0;
    }

    dout(25) << __func__ << "  " << poid << dendl;
    // 只有两次读取均成功才标记元数据已就绪。
    pos.metadata_done = true;
  }

  // 普通清洗取得元数据后即可前进，深度清洗还要检查内容。
  if (pos.deep) {
    // 由具体后端按存储布局读取数据并更新清洗进度。
    r = be_deep_scrub(io_counters, poid, map, pos, o);
    // 尚有数据待扫描时原样返回进行中状态，不推进对象游标。
    if (r == -EINPROGRESS) {
      return -EINPROGRESS;
    // 深度扫描接口未约定其他非零状态可供此处继续处理。
    } else if (r != 0) {
      derr << __func__ << " be_deep_scrub got: " << cpp_strerror(r) << dendl;
      ceph_abort();
    }
  }

  // 本对象扫描结束，切换到下一项并重置单对象进度。
  pos.next_object();
  return 0;
}
