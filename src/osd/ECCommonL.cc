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

#include "ECCommonL.h"
#include "ECInject.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "ECMsgTypes.h"
#include "PGLog.h"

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

IGNORE_DEPRECATED

namespace ECLegacy {
static ostream& _prefix(std::ostream *_dout, ECCommonL::RMWPipeline *rmw_pipeline) {
  return rmw_pipeline->get_parent()->gen_dbg_prefix(*_dout) << "ECCommonL ";
}
static ostream& _prefix(std::ostream *_dout, ECCommonL::ReadPipeline *read_pipeline) {
  return read_pipeline->get_parent()->gen_dbg_prefix(*_dout) << "ECCommonL ";
}
static ostream& _prefix(std::ostream *_dout,
			ECCommonL::UnstableHashInfoRegistry *unstable_hash_info_registry) {
  // TODO: backref to ECListener?
  return *_dout << "ECCommonL ";
}
static ostream& _prefix(std::ostream *_dout, struct ClientReadCompleter *read_completer);

ostream &operator<<(ostream &lhs, const ECCommonL::RMWPipeline::pipeline_state_t &rhs) {
  switch (rhs.pipeline_state) {
  case ECCommonL::RMWPipeline::pipeline_state_t::CACHE_VALID:
    return lhs << "CACHE_VALID";
  case ECCommonL::RMWPipeline::pipeline_state_t::CACHE_INVALID:
    return lhs << "CACHE_INVALID";
  default:
    ceph_abort_msg("invalid pipeline state");
  }
  return lhs; // unreachable
}

ostream &operator<<(ostream &lhs, const ECCommonL::ec_extent_t &rhs)
{
  return lhs << rhs.err << ","
	     << rhs.emap;
}

ostream &operator<<(ostream &lhs, const ECCommonL::read_request_t &rhs)
{
  return lhs << "read_request_t(to_read=[" << rhs.to_read << "]"
	     << ", need=" << rhs.need
	     << ", want_attrs=" << rhs.want_attrs
	     << ")";
}

ostream &operator<<(ostream &lhs, const ECCommonL::read_result_t &rhs)
{
  lhs << "read_result_t(r=" << rhs.r
      << ", errors=" << rhs.errors;
  if (rhs.attrs) {
    lhs << ", attrs=" << *(rhs.attrs);
  } else {
    lhs << ", noattrs";
  }
  return lhs << ", returned=" << rhs.returned << ")";
}

ostream &operator<<(ostream &lhs, const ECCommonL::ReadOp &rhs)
{
  lhs << "ReadOp(tid=" << rhs.tid;
#ifndef WITH_CRIMSON
  if (rhs.op && rhs.op->get_req()) {
    lhs << ", op=";
    rhs.op->get_req()->print(lhs);
  }
#endif
  return lhs << ", to_read=" << rhs.to_read
	     << ", complete=" << rhs.complete
	     << ", priority=" << rhs.priority
	     << ", obj_to_source=" << rhs.obj_to_source
	     << ", source_to_obj=" << rhs.source_to_obj
	     << ", want_to_read" << rhs.want_to_read
	     << ", in_progress=" << rhs.in_progress << ")";
}

void ECCommonL::ReadOp::dump(Formatter *f) const
{
  f->dump_unsigned("tid", tid);
#ifndef WITH_CRIMSON
  if (op && op->get_req()) {
    f->dump_stream("op") << *(op->get_req());
  }
#endif
  f->dump_stream("to_read") << to_read;
  f->dump_stream("complete") << complete;
  f->dump_int("priority", priority);
  f->dump_stream("obj_to_source") << obj_to_source;
  f->dump_stream("source_to_obj") << source_to_obj;
  f->dump_stream("want_to_read") << want_to_read;
  f->dump_stream("in_progress") << in_progress;
}

ostream &operator<<(ostream &lhs, const ECCommonL::RMWPipeline::Op &rhs)
{
  lhs << "Op(" << rhs.hoid
      << " v=" << rhs.version
      << " tt=" << rhs.trim_to
      << " tid=" << rhs.tid
      << " reqid=" << rhs.reqid;
#ifndef WITH_CRIMSON
  if (rhs.client_op && rhs.client_op->get_req()) {
    lhs << " client_op=";
    rhs.client_op->get_req()->print(lhs);
  }
#endif
  lhs << " pg_committed_to=" << rhs.pg_committed_to
      << " temp_added=" << rhs.temp_added
      << " temp_cleared=" << rhs.temp_cleared
      << " pending_read=" << rhs.pending_read
      << " remote_read=" << rhs.remote_read
      << " remote_read_result=" << rhs.remote_read_result
      << " pending_apply=" << rhs.pending_apply
      << " pending_commit=" << rhs.pending_commit
      << " plan.to_read=" << rhs.plan.to_read
      << " plan.will_write=" << rhs.plan.will_write
      << ")";
  return lhs;
}

// 将同一读批次中仍有效的对象交给对应完成器，再撤销请求登记。
void ECCommonL::ReadPipeline::complete_read_op(ReadOp &rop)
{
  dout(20) << __func__ << " completing " << rop << dendl;
  // 请求与结果按相同对象键排序，取消对象时必须同步删除两侧记录。
  map<hobject_t, read_request_t>::iterator req_iter =
    rop.to_read.begin();
  map<hobject_t, read_result_t>::iterator resiter =
    rop.complete.begin();
  ceph_assert(rop.to_read.size() == rop.complete.size());
  // 逐对象传递原始范围与目标分片，供客户端裁剪或恢复端重建。
  for (; req_iter != rop.to_read.end(); ++req_iter, ++resiter) {
    ceph_assert(rop.want_to_read.contains(req_iter->first));
    // 客户端按目标还原逻辑数据，恢复完成器则检查取消与错误后只重建缺片。
    rop.on_complete->finish_single_request(
      req_iter->first,
      resiter->second,
      req_iter->second.to_read,
      rop.want_to_read[req_iter->first]);
  }
  ceph_assert(rop.on_complete);
  // 所有对象处理完才允许恢复完成器统一发出后续消息。
  std::move(*rop.on_complete).finish(rop.priority);
  // 释放本批次独占的完成器。
  rop.on_complete = nullptr;
  // if the read op is over. clean all the data of this tid.
  // 冗余读可能提前满足解码条件，剩余来源不再需要等待。
  for (set<pg_shard_t>::iterator iter = rop.in_progress.begin();
    iter != rop.in_progress.end();
    iter++) {
    // 从每个未回来源的反向索引撤下本请求。
    shard_to_read_map[*iter].erase(rop.tid);
  }
  // 清空本批剩余等待，尚未返回的子读无需逐个取消。
  rop.in_progress.clear();
  // 移除拥有读状态的记录，迟到回复按未知请求丢弃。
  tid_to_read_map.erase(rop.tid);
}

// 区间变更时取消旧读及排队回调，不把取消当作成功完成。
void ECCommonL::ReadPipeline::on_change()
{
  for (map<ceph_tid_t, ReadOp>::iterator i = tid_to_read_map.begin();
       i != tid_to_read_map.end();
       ++i) {
    dout(10) << __func__ << ": cancelling " << i->second << dendl;
  }
  // 先销毁持有完成器的读操作，再清除来源索引和客户端状态。
  tid_to_read_map.clear();
  shard_to_read_map.clear();
  in_progress_client_reads.clear();
}

// 为插件收集可选分片号，同时保留每个编号对应的实际来源。
void ECCommonL::ReadPipeline::get_all_avail_shards(
  const hobject_t &hoid,
  const set<pg_shard_t> &error_shards,
  set<int> &have,
  map<shard_id_t, pg_shard_t> &shards,
  bool for_recovery)
{
  // 优先从当前服务集合寻找该对象的有效副本。
  for (set<pg_shard_t>::const_iterator i =
	 get_parent()->get_acting_shards().begin();
       i != get_parent()->get_acting_shards().end();
       ++i) {
    dout(10) << __func__ << ": checking acting " << *i << dendl;
    // 缺失记录按来源和对象判断，不能只看节点是否在线。
    const pg_missing_t &missing = get_parent()->get_shard_missing(*i);
    // 仅排除本对象已经报错的节点与分片组合。
    if (error_shards.contains(*i)) {
      continue;
    }
    if (cct->_conf->bluestore_debug_inject_read_err &&
        ECInject::test_read_error1(ghobject_t(hoid, ghobject_t::NO_GEN, i->shard))) {
      dout(0) << __func__ << " Error inject - Missing shard " << i->shard << dendl;
      continue;
    }
    // 对象未列入该来源的缺失表时才登记对应编号。
    if (!missing.is_missing(hoid)) {
      ceph_assert(!have.count(static_cast<int>(i->shard)));
      have.insert(static_cast<int>(i->shard));
      ceph_assert(!shards.count(i->shard));
      // 同时记录路由，供插件选出编号后构造消息。
      shards.insert(make_pair(i->shard, *i));
    }
  }

  // 只有恢复读可以扩大到回填节点和已知的额外副本。
  if (for_recovery) {
    // 逐个检查回填目标是否已覆盖该对象。
    for (set<pg_shard_t>::const_iterator i =
	   get_parent()->get_backfill_shards().begin();
	 i != get_parent()->get_backfill_shards().end();
	 ++i) {
      // 回填副本也要避开先前失败的来源。
      if (error_shards.find(*i) != error_shards.end())
	continue;
      // 同一编码位置只算一次，优先保留已有来源。
      if (have.count(static_cast<int>(i->shard))) {
	ceph_assert(shards.count(i->shard));
	continue;
      }
      dout(10) << __func__ << ": checking backfill " << *i << dendl;
      ceph_assert(!shards.count(i->shard));
      // 结合对端回填进度和缺失表判断数据是否有效。
      const pg_info_t &info = get_parent()->get_shard_info(*i);
      const pg_missing_t &missing = get_parent()->get_shard_missing(*i);
      // 对象必须严格位于回填边界之前且未标记缺失。
      if (hoid < info.last_backfill &&
	  !missing.is_missing(hoid)) {
	// 将符合进度条件的回填分片同时登记到候选集合与路由表。
	have.insert(static_cast<int>(i->shard));
	shards.insert(make_pair(i->shard, *i));
      }
    }

    // 再查恢复跟踪中已知持有该对象的其他位置。
    map<hobject_t, set<pg_shard_t>>::const_iterator miter =
      get_parent()->get_missing_loc_shards().find(hoid);
    // 只有该对象有位置记录时才遍历额外来源。
    if (miter != get_parent()->get_missing_loc_shards().end()) {
      for (set<pg_shard_t>::iterator i = miter->second.begin();
	   i != miter->second.end();
	   ++i) {
	dout(10) << __func__ << ": checking missing_loc " << *i << dendl;
	// 有对应缺失表时校验其与位置记录一致。
	auto m = get_parent()->maybe_get_shard_missing(*i);
	if (m) {
	  ceph_assert(!(*m).is_missing(hoid));
	}
	// 排除失败副本，其他节点的同编号副本仍可参与选源。
	if (error_shards.find(*i) != error_shards.end())
	  continue;
	have.insert(static_cast<int>(i->shard));
	// 插入同键不会覆盖前面已选定的路由。
	shards.insert(make_pair(i->shard, *i));
      }
    }
  }
}

// 先验证目标可解码，再按普通读或快速读策略生成分片请求。
int ECCommonL::ReadPipeline::get_min_avail_to_read_shards(
  const hobject_t &hoid,
  const set<int> &want,
  bool for_recovery,
  bool do_redundant_reads,
  map<pg_shard_t, vector<pair<int, int>>> *to_read)
{
  // Make sure we don't do redundant reads for recovery
  // 恢复读不使用向全部候选并发请求的快速模式。
  ceph_assert(!for_recovery || !do_redundant_reads);

  set<int> have;
  map<shard_id_t, pg_shard_t> shards;
  set<pg_shard_t> error_shards;

  // 首轮尚无失败来源，按是否恢复决定候选范围。
  get_all_avail_shards(hoid, error_shards, have, shards, for_recovery);

  map<int, vector<pair<int, int>>> need;
  // 插件根据目标和可用编号给出所需来源及子块区间。
  int r = ec_impl->minimum_to_decode(want, have, &need);
  // 不可解码时返回插件错误，恢复调用方可撤销此次拉取。
  if (r < 0)
    return r;

  // 快速读仍须先通过可解码检查，再扩大请求以减少等待。
  if (do_redundant_reads) {
      vector<pair<int, int>> subchunks_list;
      // 子块范围用起始编号和数量表示，零起点覆盖整块。
      subchunks_list.push_back(make_pair(0, ec_impl->get_sub_chunk_count()));
      // 将每个可用分片都加入本轮请求。
      for (auto &&i: have) {
        need[i] = subchunks_list;
      }
  }

  // 调用者只探测可读性时无需构造路由表。
  if (!to_read)
    return 0;

  // 逐项把插件编号换成带节点地址的分片标识。
  for (auto &&i:need) {
    ceph_assert(shards.count(shard_id_t(i.first)));
    to_read->insert(make_pair(shards[shard_id_t(i.first)], i.second));
  }
  return 0;
}

// a static for the sake of unittesting
// 将逻辑字节区间投影到条带内实际涉及的数据分片。
void ECCommonL::ReadPipeline::get_min_want_to_read_shards(
  const uint64_t offset,
  const uint64_t length,
  const ECUtilL::stripe_info_t& sinfo,
  set<int> *want_to_read)
{
  // 得到首个数据块及尾后块的全对象序号。
  const auto [left_chunk_index, right_chunk_index] =
    sinfo.offset_length_to_data_chunk_indices(offset, length);
  // 跨多个条带时至多遍历一轮数据位置。
  const auto distance =
    std::min(right_chunk_index - left_chunk_index, (uint64_t)sinfo.get_k());
  // 累加到调用方集合，允许多个范围共用同一目标集合。
  for(uint64_t i = 0; i < distance; i++) {
    // 对数据块数取模得到条带内原始位置。
    auto raw_shard = (left_chunk_index + i) % sinfo.get_k();
    // 按布局映射成插件识别的分片编号。
    want_to_read->insert(sinfo.get_shard(raw_shard));
  }
}

// 使用当前池布局补充本段需要的数据分片。
void ECCommonL::ReadPipeline::get_min_want_to_read_shards(
  const uint64_t offset,
  const uint64_t length,
  set<int> *want_to_read)
{
  // 保留此前范围已经选出的目标。
  get_min_want_to_read_shards(offset, length, sinfo, want_to_read);
  dout(20) << __func__ << ": offset " << offset << " length " << length
	   << " want_to_read " << *want_to_read << dendl;
}

// 重新计算可解码组合，只为调用方尚未计入的编号安排补读。
int ECCommonL::ReadPipeline::get_remaining_shards(
  const hobject_t &hoid,
  const set<int> &avail,
  const set<int> &want,
  const read_result_t &result,
  map<pg_shard_t, vector<pair<int, int>>> *to_read,
  bool for_recovery)
{
  ceph_assert(to_read);

  set<int> have;
  map<shard_id_t, pg_shard_t> shards;
  set<pg_shard_t> error_shards;
  // 按节点和分片组成的完整来源汇总对象错误。
  for (auto &p : result.errors) {
    error_shards.insert(p.first);
  }

  // 排除失败来源后重新搜集候选，恢复时仍可查额外位置。
  get_all_avail_shards(hoid, error_shards, have, shards, for_recovery);

  map<int, vector<pair<int, int>>> need;
  // 用剩余候选重新求解，原方案可能已不可用。
  int r = ec_impl->minimum_to_decode(want, have, &need);
  // 剩余来源不足时以输入输出错误结束选源。
  if (r < 0) {
    dout(0) << __func__ << " not enough shards left to try for " << hoid
	    << " read result was " << result << dendl;
    return -EIO;
  }

  set<int> shards_left;
  // 从新组合中扣除已计入的分片号。
  for (auto p : need) {
    // 这里比较编号，不能仅凭来源节点不同就判为新分片。
    if (avail.find(p.first) == avail.end()) {
      shards_left.insert(p.first);
    }
  }

  vector<pair<int, int>> subchunks;
  // 补读请求覆盖该分片的全部子块。
  subchunks.push_back(make_pair(0, ec_impl->get_sub_chunk_count()));
  // 将缺少的每个编号解析到本轮选中的具体节点。
  for (set<int>::iterator i = shards_left.begin();
       i != shards_left.end();
       ++i) {
    ceph_assert(shards.count(shard_id_t(*i)));
    ceph_assert(avail.find(*i) == avail.end());
    // 为每个未尝试编号登记目标及完整子块范围。
    to_read->insert(make_pair(shards[shard_id_t(*i)], subchunks));
  }
  return 0;
}

// 接管目标、请求和完成器，在发送前建立按事务号查找的读状态。
void ECCommonL::ReadPipeline::start_read_op(
  int priority,
  map<hobject_t, set<int>> &want_to_read,
  map<hobject_t, read_request_t> &to_read,
  OpRequestRef _op,
  bool do_redundant_reads,
  bool for_recovery,
  std::unique_ptr<ECCommonL::ReadCompleter> on_complete)
{
  // 同一批对象及后续补发共用这个事务号。
  ceph_tid_t tid = get_parent()->get_tid();
  ceph_assert(!tid_to_read_map.count(tid));
  // 先登记完整状态，回复处理才能按编号找到汇总位置。
  auto &op = tid_to_read_map.emplace(
    tid,
    ReadOp(
      priority,
      tid,
      do_redundant_reads,
      for_recovery,
      std::move(on_complete),
      _op,
      std::move(want_to_read),
      std::move(to_read))).first->second;
  dout(10) << __func__ << ": starting " << op << dendl;
  if (_op) {
#ifndef WITH_CRIMSON
    op.trace = _op->pg_trace;
#endif
    op.trace.event("start ec read");
  }
  // 按本轮需求分组发送子读。
  do_read_op(op);
}

// 将各对象的本轮读计划合并成每个来源一条子读消息。
void ECCommonL::ReadPipeline::do_read_op(ReadOp &op)
{
  int priority = op.priority;
  ceph_tid_t tid = op.tid;

  dout(10) << __func__ << ": starting read " << op << dendl;

  map<pg_shard_t, ECSubRead> messages;
  // 逐对象组织属性、子块及有序的数据范围。
  for (map<hobject_t, read_request_t>::iterator i = op.to_read.begin();
       i != op.to_read.end();
       ++i) {
    // 属性需求每轮重新取值，补发可能还需获取属性。
    bool need_attrs = i->second.want_attrs;

    // 只访问本轮选中的来源，已完成对象的需求可以为空。
    for (auto j = i->second.need.begin();
	 j != i->second.need.end();
	 ++j) {
      // 每个对象仅向首个选中来源索取属性。
      if (need_attrs) {
	messages[j->first].attrs_to_read.insert(i->first);
	need_attrs = false;
      }
      // 同一消息中各对象可要求不同的子块组合。
      messages[j->first].subchunks[i->first] = j->second;
      // 同时记录对象用过的来源和来源失效时受影响的对象。
      op.obj_to_source[i->first].insert(j->first);
      op.source_to_obj[j->first].insert(i->first);
    }
    // 按请求顺序填充各来源的范围，回复依靠相同顺序归并。
    for (const auto& read : i->second.to_read) {
      auto p = make_pair(read.offset, read.size);
      // 先扩到覆盖的整条带，再换算为单个分片内的字节偏移与长度。
      pair<uint64_t, uint64_t> chunk_off_len = sinfo.chunk_aligned_offset_len_to_chunk(p);
      // 每个选中来源都接收对应范围及原读标志。
      for (auto k = i->second.need.begin();
	   k != i->second.need.end();
	   ++k) {
	messages[k->first].to_read[i->first].push_back(
	  boost::make_tuple(
	    chunk_off_len.first,
	    chunk_off_len.second,
	    read.flags));
      }
      // 有数据范围且需要属性时必须已分配属性来源。
      ceph_assert(!need_attrs);
    }
  }

  std::vector<std::pair<int, Message*>> m;
  m.reserve(messages.size());
  // 用每块子块数与每个子块字节数估算消息代价。
  std::pair<int, int> subchunk_info =
    std::make_pair(ec_impl->get_sub_chunk_count(),
      sinfo.get_chunk_size() / ec_impl->get_sub_chunk_count());
  // 每个目标分片单独封装并登记一次等待。
  for (map<pg_shard_t, ECSubRead>::iterator i = messages.begin();
       i != messages.end();
       ++i) {
    // 发出前建立双向等待关系，供回包和节点下线处理。
    op.in_progress.insert(i->first);
    shard_to_read_map[i->first].insert(op.tid);
    i->second.tid = tid;
    MOSDECSubOpRead *msg = new MOSDECSubOpRead;
    // 沿用原读优先级，目标组标识带接收方分片号。
    msg->set_priority(priority);
    msg->pgid = spg_t(
      get_info().pgid.pgid,
      i->first.shard);
    // 同时携带当前映射版本和本轮区间的起始版本。
    msg->map_epoch = get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_interval_start_epoch();
    msg->op = i->second;
    // 写明回复目的分片和用于匹配批次的事务号。
    msg->op.from = get_parent()->whoami_shard();
    msg->op.tid = tid;
    if (op.trace) {
      // initialize a child span for this shard
      msg->trace.init("ec sub read", nullptr, &op.trace);
      msg->trace.keyval("shard", i->first.shard.id);
    }
    // 按实际子块请求计算调度代价。
    msg->compute_cost(cct, subchunk_info);
    // 按目标节点收集待发送消息。
    m.push_back(std::make_pair(i->first.osd, msg));
  }
  // 仅在有新目标时移交集群发送路径，完成由回包驱动。
  if (!m.empty()) {
    // 包括本地目标在内的子读都交给消息路径，避免另设主端读取分支。
    get_parent()->send_message_osd_cluster(m, get_osdmap_epoch());
  }

  dout(10) << __func__ << ": started " << op << dendl;
}

// 不启用局部读时以全部数据位置为解码目标。
void ECCommonL::ReadPipeline::get_want_to_read_shards(
  std::set<int> *want_to_read) const
{
  // 遍历数据块并应用布局映射，校验块仍可能作为解码输入。
  for (int i = 0; i < (int)sinfo.get_k(); ++i) {
    want_to_read->insert(sinfo.get_shard(i));
  }
}

void ECCommonL::ReadPipeline::get_want_to_read_all_shards(
  std::set<int> *want_to_read) const
{
  for (int i = 0; i < (int)sinfo.get_k_plus_m(); ++i) {
    want_to_read->insert(sinfo.get_shard(i));
  }
}

/**
 * Create a buffer containing both the ordered data and parity shards
 *
 * @param to_decode Map of shard indexes and their corresponding data buffers
 * @param wanted_to_read Set of shard indexes to be read
 * @param outbl Pointer to output buffer
 */
void ECCommonL::ReadPipeline::create_parity_read_buffer(
  std::map<int, bufferlist> to_decode,
  std::set<int> wanted_to_read,
  uint64_t read_size,
  bufferlist *outbl)
{
  bufferlist data, parity;
  std::map<int, bufferlist> parities;

  for (unsigned int i = 0; i < sinfo.get_k_plus_m(); ++i) {
    unsigned int raw_shard = sinfo.get_raw_shard(i);
    if (raw_shard >= sinfo.get_k()) {
      parities[raw_shard] = to_decode[i];
      wanted_to_read.erase(i);
      to_decode.erase(i);
    }
  }

  for (auto const& p : parities) {
    parity.append(p.second);
  }

  dout(20) << __func__ << " going to decode: "
           << " wanted_to_read=" << wanted_to_read
           << " to_decode=" << to_decode
           << dendl;
  int r = ECUtilL::decode(
    sinfo,
    ec_impl,
    wanted_to_read,
    to_decode,
    &data);

  ceph_assert(r == 0);

  outbl->append(data);
  outbl->append(parity);
}

// 客户端完成器把分片结果还原成对象逻辑区间并汇入有序回调队列。
struct ClientReadCompleter : ECCommonL::ReadCompleter {
  // 借用队列节点直到本批最后一个对象登记完成。
  ClientReadCompleter(ECCommonL::ReadPipeline &read_pipeline,
                      ECCommonL::ClientAsyncReadStatus *status)
    : read_pipeline(read_pipeline),
      status(status) {}

  // 对单个对象逐段解码，任一错误都走统一的对象完成路径。
  void finish_single_request(
    const hobject_t &hoid,
    ECCommonL::read_result_t &res,
    list<ec_align_t> to_read,
    set<int> wanted_to_read) override
  {
    auto* cct = read_pipeline.cct;
    dout(20) << __func__ << " completing hoid=" << hoid
             << " res=" << res << " to_read="  << to_read << dendl;
    extent_map result;
    // 对象已有错误时不再解码，直接将错误交给整批结果。
    if (res.r != 0)
      goto out;
    // 成功结果须逐段对应原请求，分片错误应已由回包路径处理。
    ceph_assert(res.returned.size() == to_read.size());
    ceph_assert(res.errors.empty());
    // 每轮消费返回列表头部的一个范围。
    for (auto &&read: to_read) {
      const auto bounds = make_pair(read.offset, read.size);
      // 按块边界核对返回槽位所描述的逻辑区间。
      const auto aligned =
	read_pipeline.sinfo.offset_len_to_chunk_bounds(bounds);
      ceph_assert(res.returned.front().get<0>() == aligned.first);
      ceph_assert(res.returned.front().get<1>() == aligned.second);
      map<int, bufferlist> to_decode;
      bufferlist bl;
      // 将按节点区分的返回数据转成插件按分片编号索引的输入。
      for (map<pg_shard_t, bufferlist>::iterator j =
	     res.returned.front().get<2>().begin();
	   j != res.returned.front().get<2>().end();
	   ++j) {
	// 移交缓冲后不再依赖原回复中的数据。
	to_decode[static_cast<int>(j->first.shard)] = std::move(j->second);
      }

      if (cct->_conf->bluestore_debug_inject_read_err &&
          ECInject::test_parity_read(hoid)) {
        bufferlist outbl;
        read_pipeline.create_parity_read_buffer(to_decode,
                                                wanted_to_read,
                                                read.size,
                                                &outbl);

        result.insert(
          read.offset, outbl.length(), std::move(outbl));
        res.returned.pop_front();
        goto out;
      }

      dout(20) << __func__ << " going to decode: "
               << " wanted_to_read=" << wanted_to_read
               << " to_decode=" << to_decode
               << dendl;
      // 按条带调用解码拼接逻辑数据，实际输入可含替代的校验分片。
      int r = ECUtilL::decode(
	read_pipeline.sinfo,
	read_pipeline.ec_impl,
	wanted_to_read,
	to_decode,
	&bl);
      // 此处防御负返回值，当前拼接实现对插件失败直接断言。
      if (r < 0) {
        dout(10) << __func__ << " error on ECUtilL::decode r=" << r << dendl;
        res.r = r;
        goto out;
      }
      bufferlist trimmed;
      // If partial stripe reads are disabled aligned_offset_in_stripe will
      // be 0 which will mean trim_offset is 0. When partial reads are enabled
      // the shards read (wanted_to_read) is a union of the requirements for
      // each stripe, each range being read may need to trim unneeded shards
      // 求对齐起点在首条带内的字节位置。
      uint64_t aligned_offset_in_stripe = aligned.first -
	read_pipeline.sinfo.logical_to_prev_stripe_offset(aligned.first);
      uint64_t chunk_size = read_pipeline.sinfo.get_chunk_size();
      uint64_t trim_offset = 0;
      // 多个读取范围共用目标集合，需扣掉本段之前附带的整块。
      for (auto shard : wanted_to_read) {
	// 先映射回原始数据位置，再判断该块是否位于起点之前。
	if (read_pipeline.sinfo.get_raw_shard(shard) * chunk_size <
	    aligned_offset_in_stripe) {
	  // 每个多出的前导块都会使截取位置后移一个块长。
	  trim_offset += chunk_size;
	} else {
	  // 遇到首个不在前面的块即停止累计。
	  break;
	}
      }
      // 将逻辑起点相对对齐边界的差值换成解码缓冲内偏移。
      auto off = read.offset + trim_offset - aligned.first;
      dout(20) << __func__ << " bl.length()=" << bl.length()
	       << " off=" << off
	       << " read.offset=" << read.offset
	       << " read.size=" << read.size
	       << " trim_offset="<< trim_offset << dendl;
      ceph_assert(read.size <= bl.length() - off);
      // 只取调用方要求的字节，去掉块边界扩展的数据。
      trimmed.substr_of(bl, off, read.size);
      // 用对象逻辑偏移登记结果，供上层按范围取回。
      result.insert(
	read.offset, trimmed.length(), std::move(trimmed));
      // 该段已消费，下一轮从下一个槽位取数。
      res.returned.pop_front();
    }
out:
    dout(20) << __func__ << " calling complete_object with result="
             << result << dendl;
    // 错误也要消减待完成对象数，已生成的区间随错误码一并交出。
    status->complete_object(hoid, res.r, std::move(result));
    // 立即尝试按序回调，此后队列节点可能已销毁。
    read_pipeline.kick_reads();
  }

  // 客户端在逐对象登记时已驱动完成，无需批末再发消息。
  void finish(int priority) && override
  {
    // NOP
  }

  // 借用流水线的布局、插件和完成队列。
  ECCommonL::ReadPipeline &read_pipeline;
  // 指向本批在客户端队列中的稳定节点。
  ECCommonL::ClientAsyncReadStatus *status;
};
static ostream& _prefix(std::ostream *_dout, ClientReadCompleter *read_completer) {
  return _prefix(_dout, &read_completer->read_pipeline) << "ECCommonL";
}

// 为一批逻辑读建立有序回调，并为每个对象分别选择实际来源。
void ECCommonL::ReadPipeline::objects_read_and_reconstruct(
  const map<hobject_t, std::list<ec_align_t>> &reads,
  bool fast_read,
  GenContextURef<ECCommonL::ec_extents_t &&> &&func)
{
  // 先占据回调顺序位置，防止后发批次先向调用方交付。
  in_progress_client_reads.emplace_back(
    reads.size(), std::move(func));
  // 空批次没有分片回包，主动尝试推进队首。
  if (!reads.size()) {
    kick_reads();
    return;
  }

  map<hobject_t, set<int>> obj_want_to_read;

  map<hobject_t, read_request_t> for_read_op;
  // 不同对象的缺失情况可能不同，分别计算目标和可读来源。
  for (auto &&to_read: reads) {
    set<int> want_to_read;
    if (cct->_conf->bluestore_debug_inject_read_err &&
        ECInject::test_parity_read(to_read.first)) {
      get_want_to_read_all_shards(&want_to_read);
    } else if (cct->_conf->osd_ec_partial_reads) {
      // 开启局部读时合并各段目标，快速读的输入在后端已扩至整条带。
      for (const auto& single_region : to_read.second) {
        // 按当前范围的字节起点和长度补充目标。
        get_min_want_to_read_shards(single_region.offset,
				    single_region.size,
				    &want_to_read);
      }
    } else {
      // 常规整条带模式要求还原全部数据分片。
      get_want_to_read_shards(&want_to_read);
    }
    map<pg_shard_t, vector<pair<int, int>>> shards;
    // 客户端只从服务集合选源，快速模式可额外请求冗余分片。
    int r = get_min_avail_to_read_shards(
      to_read.first,
      want_to_read,
      false,
      fast_read,
      &shards);
    // 此入口要求初次选源成功，失败会触发断言。
    ceph_assert(r == 0);

    int subchunk_size =
      sinfo.get_chunk_size() / ec_impl->get_sub_chunk_count();
    dout(20) << __func__
             << " subchunk_size=" << subchunk_size
             << " chunk_size=" << sinfo.get_chunk_size() << dendl;

    // 客户端请求只读数据，保留原范围供回包后裁剪。
    for_read_op.insert(
      make_pair(
	to_read.first,
	read_request_t(
	  to_read.second,
	  shards,
	  false)));
    // 保存期望输出，不能用实际读取的替代来源代替解码目标。
    obj_want_to_read.insert(make_pair(to_read.first, want_to_read));
  }

  // 以默认优先级启动普通读，完成器引用刚入队的批次。
  start_read_op(
    CEPH_MSG_PRIO_DEFAULT,
    obj_want_to_read,
    for_read_op,
    OpRequestRef(),
    fast_read,
    false,
    // 完成器借用刚入队的节点，最后一个对象完成后该节点可能被移除。
    std::make_unique<ClientReadCompleter>(*this, &(in_progress_client_reads.back())));
}


// 更新单个对象的补读计划，实际发送由回包处理统一触发。
int ECCommonL::ReadPipeline::send_all_remaining_reads(
  const hobject_t &hoid,
  ReadOp &rop)
{
  set<int> already_read;
  // 从对象关联来源中收集已经尝试过的编号。
  const set<pg_shard_t>& ots = rop.obj_to_source[hoid];
  // 按分片号去重，这里本身不区分成功和失败回复。
  for (set<pg_shard_t>::iterator i = ots.begin(); i != ots.end(); ++i)
    already_read.insert(static_cast<int>(i->shard));
  dout(10) << __func__ << " have/error shards=" << already_read << dendl;
  map<pg_shard_t, vector<pair<int, int>>> shards;
  // 结合已尝试编号与失败来源求出新增需求。
  int r = get_remaining_shards(hoid, already_read, rop.want_to_read[hoid],
			       rop.complete[hoid], &shards, rop.for_recovery);
  // 无法补读时保留原计划，由回包路径决定最终错误。
  if (r)
    return r;

  // 补发沿用原逻辑范围和读标志。
  list<ec_align_t> to_read = rop.to_read.find(hoid)->second.to_read;

  // (Note cuixf) If we need to read attrs and we read failed, try to read again.
  // 仅原先要求属性且尚无有效属性时再次索取。
  bool want_attrs =
    rop.to_read.find(hoid)->second.want_attrs &&
    (!rop.complete[hoid].attrs || rop.complete[hoid].attrs->empty());
  if (want_attrs) {
    dout(10) << __func__ << " want attrs again" << dendl;
  }

  // 请求范围为只读成员，替换整条请求以切换到新来源。
  rop.to_read.erase(hoid);
  rop.to_read.insert(make_pair(
      hoid,
      read_request_t(
	to_read,
	shards,
	want_attrs)));
  // 零表示计划已替换，此处未额外检查新来源表是否为空。
  return 0;
}

// 仅交付连续完成的队首批次，后到先完成的结果继续等待。
void ECCommonL::ReadPipeline::kick_reads()
{
  // 首个未完成批次会阻止后续回调越序。
  while (in_progress_client_reads.size() &&
         in_progress_client_reads.front().is_complete()) {
    // 将整批结果移交调用方后再移除队列节点。
    in_progress_client_reads.front().run();
    // 回调返回后才移除已交付批次。
    in_progress_client_reads.pop_front();
  }
}


// 让事务表持有写操作，阶段队列仅链接同一个对象。
void ECCommonL::RMWPipeline::start_rmw(OpRef op)
{
  ceph_assert(op);
  dout(10) << __func__ << ": " << *op << dendl;

  ceph_assert(!tid_to_op_map.count(op->tid));
  // 新写先排队等待缓存状态允许进入读阶段。
  waiting_state.push_back(*op);
  tid_to_op_map[op->tid] = std::move(op);
  // 入队即可尝试推进，不要求一定发生异步读取。
  check_ops();
}

// 只检查等待队首，按写顺序预留区间并启动缺失部分的读。
bool ECCommonL::RMWPipeline::try_state_to_reads()
{
  // 没有待准入写时让调度循环尝试后续阶段。
  if (waiting_state.empty())
    return false;

  Op *op = &(waiting_state.front());
  // 旧缓存已失效时需要旧值的写必须等待前序操作排空。
  if (op->requires_rmw() && pipeline_state.cache_invalid()) {
    ceph_assert(get_parent()->get_pool().allows_ecoverwrites());
    dout(20) << __func__ << ": blocking " << *op
	     << " because it requires an rmw and the cache is invalid "
	     << pipeline_state
	     << dendl;
    return false;
  }

  // 不依赖旧值的写可在失效期间继续，但不能再发布缓存数据。
  if (!pipeline_state.caching_enabled()) {
    op->using_cache = false;
  // 首次触发失效的操作仍沿用本次缓存资格，只限制后继写。
  } else if (op->invalidates_cache()) {
    dout(20) << __func__ << ": invalidating cache after this op"
	     << dendl;
    // 在后继写检查状态前关闭缓存准入。
    pipeline_state.invalidate();
  }

  // 先转入读队列，即使不发读也需遵守相同的生成顺序。
  waiting_state.pop_front();
  waiting_reads.push_back(*op);

  // 使用缓存时先为整笔写打开一个跨对象的持有句柄。
  if (op->using_cache) {
    cache.open_write_pin(op->pin);

    extent_set empty;
    // 按计划的全部写范围预留，完整覆盖也会成为后继写的数据源。
    for (auto &&hpair: op->plan.will_write) {
      auto to_read_plan_iter = op->plan.to_read.find(hpair.first);
      // 只写不读的对象以空集合表示旧值需求。
      const extent_set &to_read_plan =
	to_read_plan_iter == op->plan.to_read.end() ?
	empty :
	to_read_plan_iter->second;

      // 接手重叠区间，返回没有前序写供应且需要读取的部分。
      extent_set remote_read = cache.reserve_extents_for_rmw(
	hpair.first,
	op->pin,
	hpair.second,
	to_read_plan);

      // 从全部旧值需求中扣除另行发读的部分，剩下的等缓存供应。
      extent_set pending_read = to_read_plan;
      pending_read.subtract(remote_read);

      // 只登记非空远读，避免无请求却等待回调。
      if (!remote_read.empty()) {
	op->remote_read[hpair.first] = std::move(remote_read);
      }
      // 缓存命中可能仍是占位，延迟到读队首再取数据。
      if (!pending_read.empty()) {
	op->pending_read[hpair.first] = std::move(pending_read);
      }
    }
  } else {
    // 不使用缓存时没有前序预留可供抵扣。
    op->remote_read = op->plan.to_read;
  }

  dout(10) << __func__ << ": " << *op << dendl;

  // 仅出现实际缺口才启动异步重建。
  if (!op->remote_read.empty()) {
    ceph_assert(get_parent()->get_pool().allows_ecoverwrites());
    // 绕过写缓存读取缺失的旧数据，整批完成后再推进。
    objects_read_async_no_cache(
      op->remote_read,
      // 回调借用事务表中的操作，区间重置时后端还会撤销读队列中的回调。
      [op, this](ec_extents_t &&results) {
	// 此处只收集每个对象的区间映射，未单独检查其错误字段。
	for (auto &&i: results) {
	  op->remote_read_result.emplace(make_pair(i.first, i.second.emap));
	}
	// 回调重入调度时所有对象的结果都已登记。
	check_ops();
      });
  }

  return true;
}

// 按读队列顺序合并旧值、生成事务并分派分片写。
bool ECCommonL::RMWPipeline::try_reads_to_commit()
{
  // 读队列为空时本轮没有可提交的写。
  if (waiting_reads.empty())
    return false;
  Op *op = &(waiting_reads.front());
  // 队首还在等整批远读时，后继写不能抢先发布新值。
  if (op->read_in_progress())
    return false;
  // 先登记提交阶段，再发出可能引发回包的子写。
  waiting_reads.pop_front();
  waiting_commit.push_back(*op);

  dout(10) << __func__ << ": starting commit on " << *op << dendl;
  dout(20) << __func__ << ": " << cache << dendl;

  // 在生成分片消息前应用统计增量，使消息携带更新后的统计。
  get_parent()->apply_stats(
    op->hoid,
    op->delta_stats);

  // 只有预留过区间的写才能从缓存补齐旧值。
  if (op->using_cache) {
    // 逐对象取出前序写已经发布的部分。
    for (auto &&hpair: op->pending_read) {
      // 把缓存区间补入同一对象的远读结果，供事务生成统一使用。
      op->remote_read_result[hpair.first].insert(
	// 此时前序写已依次发布，才能从曾经仅有占位的区间取值。
	cache.get_remaining_extents_for_rmw(
	  hpair.first,
	  op->pin,
	  hpair.second));
    }
    // 已取出的范围无需继续作为依赖保留。
    op->pending_read.clear();
  } else {
    // 绕过缓存的写不能留下待取缓存范围。
    ceph_assert(op->pending_read.empty());
  }

  // Construct each shard's transaction with the peer feature set so that
  // Transaction::write() can route page-aligned data into the aligned
  // bufferlist and ECSubWrite ships it first in the data segment; a
  // default-constructed transaction never takes the aligned format.
  map<shard_id_t, ObjectStore::Transaction> trans;
  // 为服务、恢复和回填目标涉及的每个分片号准备存储事务。
  for (set<pg_shard_t>::const_iterator i =
	 get_parent()->get_acting_recovery_backfill_shards().begin();
       i != get_parent()->get_acting_recovery_backfill_shards().end();
       ++i) {
    // 同编号复用事务槽，并按对端共同支持的特性构造。
    trans.try_emplace(i->shard, get_parent()->min_peer_features());
  }

  op->trace.event("start ec write");

  // 分别接收逻辑写结果和按分片划分的存储操作。
  map<hobject_t,extent_map> written;
  // 具体写操作根据计划和合并后的旧值编码，空操作则不生成数据。
  op->generate_transactions(
    ec_impl,
    get_parent()->get_info().pgid.pgid,
    sinfo,
    &written,
    &trans,
    get_parent()->get_dpp(),
    get_osdmap()->require_osd_release);

  dout(20) << __func__ << ": " << cache << dendl;
  dout(20) << __func__ << ": written: " << written << dendl;
  dout(20) << __func__ << ": op: " << *op << dendl;

  // 未开启覆盖写的池需检查日志没有依赖新版覆盖语义。
  if (!get_parent()->get_pool().allows_ecoverwrites()) {
    // 逐条检查事务生成后实际将传播的日志。
    for (auto &&i: op->log_entries) {
      // 出现要求该版本的日志属于内部约束冲突，直接终止。
      if (i.requires_kraken()) {
	derr << __func__ << ": log entry " << i << " requires kraken"
	     << " but overwrites are not enabled!" << dendl;
	// 不兼容的日志不能继续发往分片，直接中止。
	ceph_abort();
      }
    }
  }

  map<hobject_t,extent_set> written_set;
  // 从实际生成的数据提取每个对象的逻辑覆盖范围。
  for (auto &&i: written) {
    written_set[i.first] = i.second.get_interval_set();
  }
  dout(20) << __func__ << ": written_set: " << written_set << dendl;
  // 生成结果必须与预留计划完全一致，避免后继写取到空洞。
  ceph_assert(written_set == op->plan.will_write);

  // 只有参与预留的写才把新值发布到流水线缓存。
  if (op->using_cache) {
    // 每个对象按现有区间边界回填。
    for (auto &&hpair: written) {
      dout(20) << __func__ << ": " << hpair << dendl;
      // 此时后继写已能取值，各分片仍未确认提交。
      cache.present_rmw_update(hpair.first, op->pin, hpair.second);
    }
  }
  // 事务已消费旧值，释放远读计划和缓冲引用。
  op->remote_read.clear();
  op->remote_read_result.clear();

  // 无需发送对象数据的目标仍可携带空事务和日志。
  ObjectStore::Transaction empty;
  bool should_write_local = false;
  ECSubWrite local_write_op;
  std::vector<std::pair<int, Message*>> messages;
  messages.reserve(get_parent()->get_acting_recovery_backfill_shards().size());
  set<pg_shard_t> backfill_shards = get_parent()->get_backfill_shards();
  // 由具体操作决定本次删除是否需要随子写传播迁移水位。
  std::optional<hobject_t> migration_watermark =
    op->consider_updating_migration_watermark(get_parent());
  // 每个实际节点分片都独立接收消息并承担确认责任。
  for (set<pg_shard_t>::const_iterator i =
	 get_parent()->get_acting_recovery_backfill_shards().begin();
       i != get_parent()->get_acting_recovery_backfill_shards().end();
       ++i) {
    // 应用与提交分别计数，包括仅需接收日志的目标。
    op->pending_apply.insert(*i);
    op->pending_commit.insert(*i);
    // 用目标分片号查找编码阶段生成的事务。
    map<shard_id_t, ObjectStore::Transaction>::iterator iter =
      trans.find(i->shard);
    ceph_assert(iter != trans.end());
    // 由上层根据目标和对象判断是否附带数据事务。
    bool should_send = get_parent()->should_send_op(*i, op->hoid);
    // 跳过数据的回填目标沿用自身统计，其余使用主端统计。
    const pg_stat_t &stats =
      (should_send || !backfill_shards.count(*i)) ?
      get_info().stats :
      get_parent()->get_shard_info().find(*i)->second.stats;

    // 把版本、日志、临时对象变动和可选的数据事务封装在一起。
    ECSubWrite sop(
      get_parent()->whoami_shard(),
      op->tid,
      op->reqid,
      op->hoid,
      stats,
      // 回填或异步恢复目标可能只接收元数据，此时用空事务代替数据更新。
      should_send ? iter->second : empty,
      op->version,
      op->trim_to,
      op->pg_committed_to,
      op->log_entries,
      op->updated_hit_set_history,
      op->temp_added,
      op->temp_cleared,
      migration_watermark,
      // 将跳过数据的决定传给接收端，供其处理临时对象与日志。
      !should_send);

    ZTracer::Trace trace;
    if (op->trace) {
      // initialize a child span for this shard
      trace.init("ec sub write", nullptr, &op->trace);
      trace.keyval("shard", i->shard.id);
    }

    // 本地分片先接管子写，待远端消息发出后直接调用后端。
    if (*i == get_parent()->whoami_shard()) {
      should_write_local = true;
      local_write_op.claim(sop);
    } else if (cct->_conf->bluestore_debug_inject_read_err &&
	       ECInject::test_write_error1(ghobject_t(op->hoid,
		 ghobject_t::NO_GEN, i->shard))) {
      dout(0) << " Error inject - Dropping write message to shard " <<
	i->shard << dendl;
    } else {
      // 远端子写以目标分片组成组标识并附带映射区间。
      MOSDECSubOpWrite *r = new MOSDECSubOpWrite(sop);
      r->pgid = spg_t(get_parent()->primary_spg_t().pgid, i->shard);
      r->map_epoch = get_osdmap_epoch();
      r->min_epoch = get_parent()->get_interval_start_epoch();
      r->trace = trace;
      // 按目标节点收集消息，循环结束后统一发送。
      messages.push_back(std::make_pair(i->osd, r));
    }
  }

  // 有远端目标才移交集群发送队列。
  if (!messages.empty()) {
    get_parent()->send_message_osd_cluster(messages, get_osdmap_epoch());
  }

  // 本端属于目标集合时走本地子写处理路径。
  if (should_write_local) {
    // 沿用客户端请求上下文，实际应用和提交由后端异步报告。
    handle_sub_write(
      get_parent()->whoami_shard(),
      op->client_op,
      local_write_op,
      op->trace);
  }

  // 逐个执行并移除等待写分派的回调，此时无需等分片提交。
  for (auto i = op->on_write.begin();
       i != op->on_write.end();
       op->on_write.erase(i++)) {
    // 回调可依赖此前写已经分派，不能据此判定所有目标已持久化。
    (*i)();
  }

  return true;
}

// 没有后续数据写可携带提交进度时，用空操作传播水位。
struct ECDummyOp : ECCommonL::RMWPipeline::Op {
  // 空操作保留预建的空事务，不产生逻辑写区间。
  void generate_transactions(
      ceph::ErasureCodeInterfaceRef &ecimpl,
      pg_t pgid,
      const ECUtilL::stripe_info_t &sinfo,
      std::map<hobject_t,extent_map> *written,
      std::map<shard_id_t, ObjectStore::Transaction> *transactions,
      DoutPrefixProvider *dpp,
      const ceph_release_t require_osd_release) final
  {
    // NOP, as -- in constrast to ECClassicalOp -- there is no
    // transaction involved
  }

  // 没有对象删除，因而不附带迁移水位。
  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) final {
    return {};
  }
};

// 仅按提交队列顺序回收两类确认均齐备的写。
bool ECCommonL::RMWPipeline::try_finish_rmw()
{
  // 没有已分派写时无法推进完成水位。
  if (waiting_commit.empty())
    return false;
  Op *op = &(waiting_commit.front());
  // 任一目标仍欠应用或提交确认都要保留队首。
  if (op->write_in_progress())
    return false;
  // 此处只负责按序回收，全部确认的回调由后端回复路径取走并执行。
  waiting_commit.pop_front();

  dout(10) << __func__ << ": " << *op << dendl;
  dout(20) << __func__ << ": " << cache << dendl;

  // 记录已由本次完成操作携带出去的最大提交水位。
  if (op->pg_committed_to > completed_to)
    completed_to = op->pg_committed_to;
  // 本地已提交版本按实际完成的写单调推进。
  if (op->version > committed_to)
    committed_to = op->version;

  // 达到相应集群版本后才使用空操作推进回滚边界。
  if (get_osdmap()->require_osd_release >= ceph_release_t::kraken) {
    // 本次版本越过可回滚水位且读与提交队列均空时补发进度。
    if (op->version > get_parent()->get_log().get_can_rollback_to() &&
	waiting_reads.empty() &&
	waiting_commit.empty()) {
      // submit a dummy, transaction-empty op to kick the rollforward
      // 空操作使用新事务号以独立收集确认。
      auto tid = get_parent()->get_tid();
      auto nop = std::make_unique<ECDummyOp>();
      nop->hoid = op->hoid;
      nop->trim_to = op->trim_to;
      // 用刚完成的版本作为传播水位，避免再写一份对象数据。
      nop->pg_committed_to = op->version;
      nop->tid = tid;
      nop->reqid = op->reqid;
      // 无需读旧值，直接加入读队列等待按序分派。
      waiting_reads.push_back(*nop);
      tid_to_op_map[tid] = std::move(nop);
    }
  }

  // 仅使用缓存的操作需要关闭持有句柄。
  if (op->using_cache) {
    // 已转给后继写的区间不会随本次完成释放。
    cache.release_write_pin(op->pin);
  }
  // 阶段链接和缓存引用均已解除，删除拥有操作的表项。
  tid_to_op_map.erase(op->tid);

  // 补发的空操作也算在途，两个阶段都排空才能恢复缓存资格。
  if (waiting_reads.empty() &&
      waiting_commit.empty()) {
    // 让仍在准入队列等待旧值的写重新尝试。
    pipeline_state.clear();
    dout(20) << __func__ << ": clearing pipeline_state "
	     << pipeline_state
	     << dendl;
  }
  return true;
}

// 反复从准入开始检查，直到三个阶段都无法推进。
void ECCommonL::RMWPipeline::check_ops()
{
  // 短路求值使任一阶段成功后都回到首阶段重新判断。
  while (try_state_to_reads() ||
	 try_reads_to_commit() ||
	 try_finish_rmw());
}

// 区间重置时撤销旧写及其缓存持有关系，不走成功回调。
void ECCommonL::RMWPipeline::on_change()
{
  dout(10) << __func__ << dendl;

  // 丢弃旧区间的完成进度并重新允许缓存预留。
  completed_to = eversion_t();
  committed_to = eversion_t();
  pipeline_state.clear();
  // 先解除所有侵入式阶段链接，事务表仍保有操作。
  waiting_reads.clear();
  waiting_state.clear();
  waiting_commit.clear();
  // 逐笔关闭句柄，覆盖尚未正常完成的写。
  for (auto &&op: tid_to_op_map) {
    cache.release_write_pin(op.second->pin);
  }
  // 最后销毁操作及尚未移交的完成回调。
  tid_to_op_map.clear();
}

// 将回调排在此前所有写都已分派的位置。
void ECCommonL::RMWPipeline::call_write_ordered(std::function<void(void)> &&cb) {
  // 准入队尾是尚未开始读的最后一笔写。
  if (!waiting_state.empty()) {
    waiting_state.back().on_write.emplace_back(std::move(cb));
  // 若都已准入，则等待读队尾完成分派。
  } else if (!waiting_reads.empty()) {
    waiting_reads.back().on_write.emplace_back(std::move(cb));
  } else {
    // Nothing earlier in the pipeline, just call it
    // 只剩等待确认的写也可立即调用。
    cb();
  }
}

// 若同一对象仍有活跃哈希状态则共享它，否则登记传入值。
ECUtilL::HashInfoRef ECCommonL::UnstableHashInfoRegistry::maybe_put_hash_info(
  const hobject_t &hoid,
  ECUtilL::HashInfo &&hinfo)
{
  // 注册表在内部锁下复查同键弱引用，避免同时发布两份状态。
  return registry.lookup_or_create(hoid, hinfo);
}

// 优先复用在途哈希状态，未命中时核对属性与分片实际长度。
ECUtilL::HashInfoRef ECCommonL::UnstableHashInfoRegistry::get_hash_info(
  const hobject_t &hoid,
  bool create,
  const map<string, bufferlist, less<>>& attrs,
  uint64_t size)
{
  dout(10) << __func__ << ": Getting attr on " << hoid << dendl;
  // 注册表遇到正在销毁的同键条目会释放锁等待，醒来后重新查找。
  ECUtilL::HashInfoRef ref = registry.lookup(hoid);
  // 仅首次装入时需要从对象属性恢复哈希信息。
  if (!ref) {
    dout(10) << __func__ << ": not in cache " << hoid << dendl;
    // 按编码插件的总分片数初始化哈希槽位。
    ECUtilL::HashInfo hinfo(ec_impl->get_chunk_count());
    bufferlist bl;
    // 从属性集合中定位兼容格式的哈希记录。
    map<string, bufferlist>::const_iterator k = attrs.find(ECUtilL::get_hinfo_key());
    // 缺少属性时保留空缓冲，交给后续创建策略判断。
    if (k == attrs.end()) {
      dout(5) << __func__ << " " << hoid << " missing hinfo attr" << dendl;
    } else {
      bl = k->second;
    }
    // 只有非空属性才尝试反序列化。
    if (bl.length() > 0) {
      auto bp = bl.cbegin();
      try {
        // 用属性中的累计长度和哈希值恢复状态。
        decode(hinfo, bp);
      // 损坏属性直接返回空引用，即使要求创建也不以空值覆盖。
      } catch(...) {
        dout(0) << __func__ << ": Can't decode hinfo for " << hoid << dendl;
        // 返回空引用后，分片读可报告输入输出错误，兼容写计划则会中止。
        return ECUtilL::HashInfoRef();
      }
      // 累计分片字节数必须与调用方提供的大小一致。
      if (hinfo.get_total_chunk_size() != size) {
        dout(0) << __func__ << ": Mismatch of total_chunk_size "
      		       << hinfo.get_total_chunk_size() << dendl;
        // 大小不符时拒绝登记，避免沿用与实际分片不一致的累计哈希。
        return ECUtilL::HashInfoRef();
      } else {
        // 校验通过的已有属性即使在只查模式下也可登记。
        create = true;
      }
    // 空对象没有历史数据，可在缺少属性时初始化。
    } else if (size == 0) { // If empty object and no hinfo, create it
      create = true;
    }
    // 非空对象缺属性时仅显式允许创建才会走到登记。
    if (create) {
      // 若已有共享记录则返回它，避免同对象出现两份可变状态。
      ref = registry.lookup_or_create(hoid, hinfo);
    }
  }
  // 若不允许为缺属性的非空对象创建记录，返回值仍为空。
  return ref;
}
}

END_IGNORE_DEPRECATED
