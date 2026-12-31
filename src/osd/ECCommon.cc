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

#include "ECCommon.h"
#include "osd_perf_counters.h"

#include <iostream>
#include <sstream>
#include <ranges>
#include <expected>
#include <fmt/ostream.h>

#include "ECInject.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpRead.h"
#include "common/debug.h"
#include "crush/CrushWrapper.h"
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

// 按本端和目标的实际分片号查区域，跨区统计需保留这里的物理位置。
bool ECCommon::is_cross_zone(ECListener *parent,
                             const ECUtil::stripe_info_t &sinfo,
                             pg_shard_t peer)
{
  return sinfo.get_shard_zone(parent->whoami_shard().shard) !=
         sinfo.get_shard_zone(peer.shard);
}


static ostream &_prefix(std::ostream *_dout,
                        ECCommon::RMWPipeline const *rmw_pipeline) {
  return rmw_pipeline->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream &_prefix(std::ostream *_dout,
                        ECCommon::ReadPipeline const *read_pipeline) {
  return read_pipeline->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream &_prefix(std::ostream *_dout,
                        ECCommon::RecoveryBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream &_prefix(std::ostream *_dout,
                        struct ClientReadCompleter const *read_completer
  );

void ECCommon::ReadOp::dump(Formatter *f) const {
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
  f->dump_stream("in_progress") << in_progress;
}

void ECCommon::RecoveryBackend::RecoveryOp::dump(Formatter *f) const {
  f->dump_stream("hoid") << hoid;
  f->dump_stream("v") << v;
  f->dump_stream("missing_on") << missing_on;
  f->dump_stream("missing_on_shards") << missing_on_shards;
  f->dump_stream("recovery_info") << recovery_info;
  f->dump_stream("recovery_progress") << recovery_progress;
  f->dump_stream("state") << tostr(state);
  f->dump_stream("waiting_on_pushes") << waiting_on_pushes;
}


// rop 仍引用在途表中的操作，逐对象交付并完成整批收尾后才删表。
void ECCommon::ReadPipeline::complete_read_op(ReadOp &&rop) {
  dout(20) << __func__ << " completing " << rop << dendl;
  // 两张有序表须保留同一组对象键，取消对象时也要成对删除。
  auto req_iter = rop.to_read.begin();
  auto resiter = rop.complete.begin();
  ceph_assert(rop.to_read.size() == rop.complete.size());
  // 按相同键序同时前进，让完成器用原始需求解释该对象的分片结果。
  for (; req_iter != rop.to_read.end(); ++req_iter, ++resiter) {
    auto &hoid = req_iter->first;
    read_result_t &res = resiter->second;
    read_request_t &req = req_iter->second;
    // 完成器可移走结果中的缓冲区，恢复读还会按真实对象大小修正请求。
    rop.on_complete->finish_single_request(
      hoid, std::move(res), req);
  }
  ceph_assert(rop.on_complete);
  // 全部对象处理完才收尾，恢复路径在此按原优先级派发下一批消息。
  std::move(*rop.on_complete).finish(rop.priority);
  // 释放本批独占的完成器，客户端结果队列另有自己的生命周期。
  rop.on_complete = nullptr;

  // if the read op is over. clean all the data of this tid.
  // 冗余读可能提前满足解码条件，剩余来源不再需要参与掉线检查。
  for (auto &pg_shard: rop.in_progress) {
    shard_to_read_map[pg_shard].erase(rop.tid);
  }
  rop.in_progress.clear();
  // 此处销毁表内的读操作，后到的回复按事务号查不到它。
  tid_to_read_map.erase(rop.tid);
}

// PG 区间切换时直接撤销未交付的读，不调用正常完成回调。
void ECCommon::ReadPipeline::on_change() {
  for (auto &rop: std::views::keys(tid_to_read_map)) {
    dout(10) << __func__ << ": cancelling " << rop << dendl;
  }
  // 先撤销持有完成器的事务，再清理来源索引和完成器曾引用的队列节点。
  tid_to_read_map.clear();
  shard_to_read_map.clear();
  in_progress_client_reads.clear();
}

// 为写计划分别提供可读和可写的相对分片集合。
std::pair<const shard_id_set, const shard_id_set>
ECCommon::ReadPipeline::get_readable_writable_shard_id_sets() {
  shard_id_set readable;
  shard_id_set writable;

  // 读端只取 acting 成员，同一编码位置的跨区副本折叠为一个编号。
  for (auto &&pg_shard: get_parent()->get_acting_shards()) {
    readable.insert(sinfo.get_rel_shard(pg_shard.shard));
  }

  // 写端还要覆盖恢复和回填目标，这些位置未必已有完整旧数据。
  for (auto shard: get_parent()->get_acting_recovery_backfill_shard_id_set()) {
    writable.insert(sinfo.get_rel_shard(shard));
  }
  return std::make_pair(std::move(readable), std::move(writable));
}

// 为每个可用的编码位置选一个实际来源，同区内依次考察 acting、回填和缺失位置表。
void ECCommon::ReadPipeline::get_all_avail_shards(
    const hobject_t &hoid,
    shard_id_set &have,
    shard_id_map<pg_shard_t> &shards,
    const bool for_recovery,
    int local_zone,
    bool allow_remote_zone,
    const std::optional<set<pg_shard_t>> &error_shards) {
  // get_parent()->get_acting_shards() (and the backfill/missing_loc
  // containers below) are ordered purely by OSD id, with no zone
  // weighting. To make sure a locally-available copy of a relative shard
  // is never displaced by a remote copy, the acting, backfill and
  // missing_loc candidates are considered in two passes: every local-zone
  // candidate first, and only then - and only when allow_remote_zone is
  // set - remote-zone candidates, to fill relative shards still missing.
  // 先遍历本区的所有来源，允许跨区时才用远端填补空缺。
  for (bool remote_pass : {false, true}) {
    if (remote_pass && !allow_remote_zone) {
      break;
    }
    for (auto &&pg_shard: get_parent()->get_acting_shards()) {
      // 保留实际位置用于收发，用相对编号判断对解码是否有新增贡献。
      const auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(pg_shard.shard);
      const bool is_local = zone == local_zone;
      // 本地轮跳过远端，远端轮跳过已查过的本地成员。
      if (remote_pass == is_local) {
        // First sub-pass only considers local-zone shards; second
        // sub-pass (remote_pass) only considers remote-zone ones.
        continue;
      }
      dout(10) << __func__ << ": checking acting " << pg_shard
               << " (rel_shard=" << rel_shard << ")" << dendl;
      // 读资格取决于该成员对当前对象的缺失记录。
      const pg_missing_t &missing = get_parent()->get_shard_missing(pg_shard);
      // 按具体来源排除失败读，其他区域的同号分片仍可尝试。
      if (error_shards && error_shards->contains(pg_shard)) {
        dout(10) << __func__ << ": skipping acting " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - in error_shards" << dendl;
        continue;
      }
#ifndef WITH_CRIMSON
      if (cct->_conf->bluestore_debug_inject_read_err &&
        ECInject::test_read_error1(ghobject_t(hoid, ghobject_t::NO_GEN, rel_shard))) {
        dout(0) << __func__ << " Error inject - Missing shard " << rel_shard << dendl;
        continue;
      }
#endif
      // 只有该对象未被标为缺失时才能使用这个 acting 成员。
      if (!missing.is_missing(hoid)) {
        // 已选过同一位置就保留先找到的副本，避免重复计入解码输入。
        if (have.contains(rel_shard)) {
          ceph_assert(allow_remote_zone);
          // With zones, multiple pg_shards can map to the same relative
          // shard. Skip if we already have this relative shard.
          dout(10) << __func__ << ": skipping acting " << pg_shard
                   << " (rel_shard=" << rel_shard << ") - already have this shard" << dendl;
          continue;
        }
        dout(10) << __func__ << ": adding acting " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - object not missing" << dendl;
        // 同步登记插件可见的编号和发消息所需的目标。
        have.insert(rel_shard);
        ceph_assert(!shards.contains(rel_shard));
        shards.insert(rel_shard, pg_shard);
      } else {
        dout(10) << __func__ << ": skipping acting " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - object is missing" << dendl;
      }
    }

    // 普通读到此结束本轮，只有恢复读能向 acting 之外取数。
    if (!for_recovery) {
      continue;
    }

    // 恢复时还可利用回填成员已完成的那部分对象。
    for (auto &&pg_shard: get_parent()->get_backfill_shards()) {
      // 重选来源时也要避开失败过的回填目标。
      if (error_shards && error_shards->contains(pg_shard)) {
        dout(10) << __func__ << ": skipping backfill " << pg_shard
                 << " - in error_shards" << dendl;
        continue;
      }
      const auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(pg_shard.shard);
      const bool is_local = zone == local_zone;
      // 只检查本轮所在的区域。
      if (remote_pass == is_local) {
        continue;
      }
      // 已有来源的编码位置无需再读回填副本。
      if (have.contains(rel_shard)) {
        ceph_assert(shards.contains(rel_shard));
        dout(10) << __func__ << ": skipping backfill " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - already have this shard" << dendl;
        continue;
      }
      dout(10) << __func__ << ": checking backfill " << pg_shard
               << " (rel_shard=" << rel_shard << ")" << dendl;
      ceph_assert(!shards.count(rel_shard));
      // 回填进度按实际目标查询，不能借用同号分片在其他区域的游标。
      const pg_info_t &info = get_parent()->get_shard_info(pg_shard);
      // 对象必须严格排在回填游标之前，且没有单独记为缺失。
      if (hoid < info.last_backfill &&
        !get_parent()->get_shard_missing(pg_shard).is_missing(hoid)) {
        dout(10) << __func__ << ": adding backfill " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - hoid < last_backfill and not missing" << dendl;
        // 将合格的回填副本加入本轮解码候选。
        have.insert(rel_shard);
        shards.insert(rel_shard, pg_shard);
      } else {
        dout(10) << __func__ << ": skipping backfill " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - hoid=" << hoid
                 << " last_backfill=" << info.last_backfill
                 << " is_missing=" << get_parent()->get_shard_missing(pg_shard).is_missing(hoid) << dendl;
      }
    }

    // 最后查找 PG 为这个缺失对象记录的其他存放位置。
    auto miter = get_parent()->get_missing_loc_shards().find(hoid);
    // 没有额外位置时转到下一轮区域选择。
    if (miter == get_parent()->get_missing_loc_shards().end()) {
      continue;
    }
    for (auto &&pg_shard: miter->second) {

      dout(10) << __func__ << ": checking missing_loc " << pg_shard << dendl;
      // 若同时掌握该来源的缺失表，两处记录应当一致。
      if (const auto m = get_parent()->maybe_get_shard_missing(pg_shard)) {
        ceph_assert(!m->is_missing(hoid));
      }
      // 位置表也可能列出本次已读失败的实际来源。
      if (error_shards && error_shards->contains(pg_shard)) {
        dout(10) << __func__ << ": skipping missing_loc " << pg_shard
                 << " - in error_shards" << dendl;
        continue;
      }
      const auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(pg_shard.shard);
      const bool is_local = zone == local_zone;
      // 按本轮区域筛选位置表中的来源，本区候选优先。
      if (remote_pass == is_local) {
        continue;
      }
      // 同号来源已经可用时保留此前选择。
      if (have.contains(rel_shard)) {
        dout(10) << __func__ << ": skipping missing_loc " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - already have this shard" << dendl;
        continue;
      }
      dout(10) << __func__ << ": adding missing_loc " << pg_shard
               << " (rel_shard=" << rel_shard << ")" << dendl;
      // 补入尚未覆盖的分片及其所在的 OSD。
      have.insert(rel_shard);
      shards.insert(rel_shard, pg_shard);
    }
  }
}

// 在给定区域范围内询问编码插件，返回候选、实际地址和所需输入。
std::expected<std::tuple<shard_id_set, shard_id_map<pg_shard_t>, shard_id_set>, int>
ECCommon::ReadPipeline::select_shards_for_read(
    const hobject_t &hoid,
    const shard_id_set &want,
    bool for_recovery,
    bool allow_remote_zone,
    const std::optional<set<pg_shard_t>> &error_shards)
{
  shard_id_set have;
  shard_id_map<pg_shard_t> shards(sinfo.get_k_plus_m());
  // 以本 PG 分片所在区域作为优先搜索范围。
  auto zone = sinfo.get_shard_zone(get_parent()->whoami_shard().shard);
  // 按对象缺失状态和此前的错误缩小可选集合。
  get_all_avail_shards(hoid, have, shards, for_recovery, zone, allow_remote_zone, error_shards);

  shard_id_set need_set;

  int r = 0;
  // 从零计数查找第 k+1 个目标，判断是否需要限制交给插件的目标数。
  auto kth_iter = want.find_nth(sinfo.get_k());
  if (kth_iter != want.end()) {
    // If we support partial reads, we are making the assumption that only
    // K shards need to be read to recover data.  We opt here for minimising
    // the number of reads over minimising the amount of parity calculations
    // that are needed.
    // 只裁剪询问插件的副本，完整目标仍用于随后计算重建区间。
    shard_id_set want_for_plugin = want;
    shard_id_t kth = *kth_iter;
    // 从该编号起删去后缀，即使分片号不连续也只保留前 k 项。
    want_for_plugin.erase_range(kth, sinfo.get_k_plus_m() - (int)kth);
    // 以较少的读取换取后续计算其余目标的开销。
    r = ec_impl->minimum_to_decode(want_for_plugin, have, need_set);
  } else {
    // 目标不超过 k 个时让插件直接判断能否从现有来源读出。
    r = ec_impl->minimum_to_decode(want, have, need_set);
  }

  // 保留插件的负错误码，调用方可据此扩大搜索范围。
  if (r < 0) {
    dout(20) << "minimum_to_decode_failed r: " << r << " want: " << want
      << " have: " << have << " need: " << need_set << dendl;
    return std::unexpected(r);
  }

  // 后续冗余读还需要全部可用位置，不能只返回最小集合。
  return std::make_tuple(std::move(have), std::move(shards), std::move(need_set));
}

// 把目标区间展开成实际读和可补零区间，供后续组装分片消息。
int ECCommon::ReadPipeline::  get_min_avail_to_read_shards(
    const hobject_t &hoid,
    bool for_recovery,
    bool do_redundant_reads,
    read_request_t &read_request,
    const std::optional<set<pg_shard_t>> &error_shards) {
  // Make sure we don't do redundant reads for recovery
  // 恢复允许额外来源，但不走抢先完成的冗余读模式。
  ceph_assert(!for_recovery || !do_redundant_reads);

  // 已知对象为空时无数据可取，元数据需求由其他步骤安排。
  if (read_request.object_size == 0) {
    dout(10) << __func__ << " empty read" << dendl;
    return 0;
  }
  shard_id_set want;
  // 从目标字节区间提取插件需要的相对分片号。
  read_request.shard_want_to_read.populate_shard_id_set(want);

  // Try to get shards from local zone first, fall back to remote zone if
  // needed: also with one zone, as a pool that had more keeps their strays
  // 先尝试仅靠本区解码，成功时快速读也只在这批候选内扩展。
  auto result = select_shards_for_read(hoid, want, for_recovery, false, error_shards);
  if (!result) {
    // 本区不足才重新枚举含远端的候选，仍排除已失败来源。
    result = select_shards_for_read(hoid, want, for_recovery, true, error_shards);
  }
  if (!result) {
    // 两轮都无法解码时将选源错误交还调用者。
    return result.error();
  }

  // Extract the values from the expected result
  auto& [have, shards, need_set] = result.value();

  // 快速读把本轮所有可用位置都加入请求，以便部分回复先满足需求。
  if (do_redundant_reads) {
    need_set.insert(have);
  }

  extent_set extra_extents;
  ECUtil::shard_extent_set_t read_mask(sinfo.get_k_plus_m());
  ECUtil::shard_extent_set_t zero_mask(sinfo.get_k_plus_m());

  // 由逻辑字节数确定各片实际可读范围，尾条带各片长度可能不同。
  sinfo.ro_size_to_read_mask(read_request.object_size, read_mask);
  // 另算布局允许当作零的区间，避免把普通缺片也当成零。
  sinfo.ro_size_to_zero_mask(read_request.object_size, zero_mask);

  /* First deal with missing shards */
  // 汇总需要其他输入片共同提供的片内字节范围。
  for (auto &&[shard, extent_set]: read_request.shard_want_to_read) {
    /* Work out what extra extents we need to read on each shard. If do
     * redundant reads is set, then we want to have the same reads on
     * every extent. Otherwise, we need to read every shard only if the
     * necessary shard is missing.
     * In some (recovery) scenarios, we can "want" a shard, but not "need" to
     * read it.  This typically happens when we do not have a data shard and the
     * recovery for this will read enough shards to also generate all the parity.
     *
     * Since parity shards are often larger than data shards, we must make sure
     * to read the extra bit!
     */
    // 缺片、冗余读和未选作输入的目标都需要在其他片上取对应区间。
    if (!have.contains(shard) || do_redundant_reads ||
        (want.contains(shard) && !need_set.contains(shard))) {
      // 取并集以覆盖不同目标的尾部，尤其是较长的校验片。
      extra_extents.union_of(extent_set);
    }
  }

  // 重选来源后上轮补零方案不再适用。
  read_request.zeros_for_decode.clear();
  // 逐个输入位置生成读计划，跳过没有实际来源的位置。
  for (auto &shard: need_set) {
    if (!have.contains(shard)) {
      continue;
    }
    shard_id_t shard_id(shard);
    // 每片从公共重建区间起步，再并入它本身要直接返回的数据。
    extent_set extents = extra_extents;
    shard_read_t shard_read;
    // 用相对编号取回实际收件人，保留具体区域信息。
    shard_read.pg_shard = shards[shard_id];

    // 直接命中的目标区间也必须保留。
    if (read_request.shard_want_to_read.contains(shard)) {
      extents.union_of(read_request.shard_want_to_read.at(shard));
    }

    // 先按字节对齐再裁剪，避免对齐扩展越过分片有效范围。
    extents.align(EC_ALIGN_SIZE);
    if (read_mask.contains(shard)) {
      // 交集才是发往存储端的片内范围。
      shard_read.extents.intersection_of(extents, read_mask.at(shard));
    }

    if (zero_mask.contains(shard)) {
      // 同一份对齐需求与零掩码相交，得到解码时可在本地补出的部分。
      extents.intersection_of(zero_mask.at(shard));

      /* Any remaining extents can be assumed ot be zeros... so record these. */
      // 只登记有实际补零需求的位置。
      if (!extents.empty()) {
        read_request.zeros_for_decode.emplace(shard, std::move(extents));
      }
    }

    // 纯补零无需数据子读，后续仍可为元数据增补来源。
    if (!shard_read.extents.empty()) {
      read_request.shard_reads[shard_id] = std::move(shard_read);
    }
  }

  dout(20) << __func__ << " for_recovery: " << for_recovery
    << " do_redundant_reads: " << do_redundant_reads
    << " read_request: " << read_request
    << " error_shards: " << error_shards
    << dendl;
  return 0;
}


// 将单个对象逻辑字节区间投影到其覆盖的数据片。
void ECCommon::ReadPipeline::get_min_want_to_read_shards(
    const ec_align_t &to_read,
    ECUtil::shard_extent_set_t &want_shard_reads) {
  sinfo.ro_range_to_shard_extent_set(to_read.offset, to_read.size,
                                     want_shard_reads);
  dout(20) << __func__ << ": to_read " << to_read
	   << " read_request " << want_shard_reads << dendl;
}

// 保留已读成功的区间，重算本轮仍可派发的请求。
int ECCommon::ReadPipeline::get_remaining_shards(
    const hobject_t &hoid,
    read_result_t &read_result,
    read_request_t &read_request,
    const bool for_recovery,
    bool want_attrs,
    bool want_omap_header,
    bool want_omap_keys) {
  // 请求任一类 OMAP 内容都要求池支持该能力。
  if (want_omap_header || want_omap_keys) {
    ceph_assert(get_parent()->get_pool().supports_omap());
  }
  
  set<pg_shard_t> error_shards;
  // 从累计错误中提取具体失败来源，避免再次向它们请求。
  for (auto &shard: std::views::keys(read_result.errors)) {
    error_shards.insert(shard);
  }

  /* fast-reads should already have scheduled reads to everything, so
   * this function is irrelevant. */
  // 补读只选最小输入，仍按原请求的恢复标志限制来源。
  const int r = get_min_avail_to_read_shards(
    hoid,
    for_recovery,
    false,
    read_request,
    error_shards);

  // 剩余来源不足以解码时统一报读失败。
  if (r) {
    dout(0) << __func__ << " not enough shards left to try for " << hoid
	    << " read result was " << read_result << dendl;
    return -EIO;
  }

  // 更新本轮仍缺的元数据种类，避免重复拉取已到手的内容。
  bool need_attr_request = want_attrs || want_omap_header || want_omap_keys;
  read_request.want_attrs = want_attrs;
  read_request.want_omap_header = want_omap_header;
  read_request.want_omap_keys = want_omap_keys;

  // Rather than repeating whole read, we can remove everything we already have.
  // 从新选出的各片区间中扣除先前回复已经覆盖的部分。
  for (auto iter = read_request.shard_reads.begin();
       iter != read_request.shard_reads.end();) {
    auto &&[shard_id, shard_read] = *iter;
    bool do_erase = false;

    // Ignore where shard has not been read at all.
    // 按已处理的请求范围扣减，短读时它可能大于实际返回的字节范围。
    if (read_result.processed_read_requests.contains(shard_id)) {
      shard_read.extents.subtract(
        read_result.processed_read_requests.at(shard_id));
      do_erase = shard_read.extents.empty();
    }

    // 重算后无剩余数据的条目先移除，必要时再补元数据来源。
    if (do_erase) {
      iter = read_request.shard_reads.erase(iter);
    } else {
      // 保留的请求中只要有可担任主分片的位置，就已有元数据候选。
      if (need_attr_request && !sinfo.is_nonprimary_shard(shard_id)) {
        // We have a suitable candidate for attr requests.
        need_attr_request = false;
      }
      ++iter;
    }
  }

  // 尚无候选时尝试补一个 OMAP 来源，单独请求属性时该函数会直接返回。
  if (need_attr_request) {
    int r = ensure_primary_shard_for_omap(hoid, read_request, for_recovery, error_shards);
    if (r != 0) {
      // 找不到合格的 OMAP 来源时无法靠数据解码弥补。
      return r;
    }
  }

  // 没有任何新请求可发就返回错误，避免空转等待回复。
  if (read_request.shard_reads.empty()) {
    dout(0) << __func__ << " no shards to read for " << hoid 
            << " after filtering already-read extents" << dendl;
    return -EIO;
  }

  return 0;
}

// 为 OMAP 选择具备主分片资格的来源，必要时单独增加空数据请求。
int ECCommon::ReadPipeline::ensure_primary_shard_for_omap(
    const hobject_t &hoid,
    read_request_t &read_request,
    const bool for_recovery,
    const std::optional<std::set<pg_shard_t>> &error_shards) {
  
  // 不支持 OMAP 的池无需增补来源。
  if (!get_parent()->get_pool().supports_omap()) {
    return 0;
  }
  // 仅需对象属性不会触发这里的补选。
  if (!read_request.want_omap_header && !read_request.want_omap_keys) {
    return 0;
  }

  // Check if there is already a suitable primary-capable shard in shard_reads
  // 优先复用数据请求中的合格分片，避免多发消息。
  for (auto &[shard_id, shard_read] : read_request.shard_reads) {
    if (!sinfo.is_nonprimary_shard(shard_id)) {
      // Found a primary-capable shard, verify it has clean omap
      // 恢复时还需检查该对象在候选端的 OMAP 是否过期。
      if (for_recovery) {
        const pg_missing_t &missing = get_parent()->get_shard_missing(shard_read.pg_shard);
        auto miter = missing.get_items().find(hoid);
        // 缺失记录标出 OMAP 脏时继续寻找其他来源。
        if (miter != missing.get_items().end() && miter->second.clean_regions.omap_is_dirty()) {
          // This shard has dirty omap, keep looking
          continue;
        }
      }
      dout(20) << __func__ << ": existing shard " << shard_id
               << " can handle omap read for " << hoid << dendl;
      // 已有合格条目，实际请求标记留给组包阶段设置。
      return 0;
    }
  }

  // No suitable shard exists in shard_reads, need to add one. Mirror the
  // local-zone-first, remote-zone-fallback pattern used by
  // select_shards_for_read()/get_min_avail_to_read_shards(): try the
  // primary's own zone first, and only if that has no primary-capable
  // shard with clean omap, retry allowing remote zones.
  // 以发起者所在区域为起点，先查本区再放宽到跨区。
  const int local_zone = sinfo.get_shard_zone(get_parent()->whoami_shard().shard);
  for (bool allow_remote_zone : {false, true}) {
    shard_id_set have;
    shard_id_map<pg_shard_t> pg_shards(sinfo.get_k_plus_m());
    // 复用数据选源的缺失、回填边界和错误过滤规则。
    get_all_avail_shards(hoid, have, pg_shards, for_recovery, local_zone,
                          allow_remote_zone, error_shards);
    for (auto shard : have) {
      // 只有具备主分片资格的位置可以承担 OMAP 读取。
      if (!sinfo.is_nonprimary_shard(shard)) {
        // Check if this shard has clean omap
        if (for_recovery) {
          // 新候选也要核对该对象的缺失记录。
          const pg_missing_t &missing = get_parent()->get_shard_missing(pg_shards[shard]);
          auto miter = missing.get_items().find(hoid);
          // 跳过尚需恢复 OMAP 的副本。
          if (miter != missing.get_items().end() && miter->second.clean_regions.omap_is_dirty()) {
            dout(20) << __func__ << ": skipping shard " << shard
                     << " for " << hoid << " due to dirty omap" << dendl;
            continue;
          }
        }

        // Found a suitable shard, add it to shard_reads
        // 保持数据区间为空，组包时只附加所需的元数据。
        shard_read_t shard_read;
        shard_read.pg_shard = pg_shards[shard];
        read_request.shard_reads.insert(shard, shard_read);
        dout(20) << __func__ << ": added shard " << shard
                 << " for omap read of " << hoid << dendl;
        return 0;
      }
    }
  }

  // No suitable shard found
  dout(0) << __func__ << " no primary-capable shard with clean omap available for "
          << hoid << dendl;
  // 不能从纠删数据片推导 OMAP，耗尽候选后报告读失败。
  return -EIO;
}

// 分配事务号并接管整批请求和完成器，首次发送与重试共用组包路径。
void ECCommon::ReadPipeline::start_read_op(
    const int priority,
    map<hobject_t, read_request_t> &to_read,
    const bool do_redundant_reads,
    const bool for_recovery,
    std::unique_ptr<ReadCompleter> on_complete) {
  // 事务号必须在当前在途表中唯一，回复只携带该号来定位读操作。
  ceph_tid_t tid = get_parent()->get_tid();
  ceph_assert(!tid_to_read_map.contains(tid));
  // 先将操作放入表中，再允许本地或远端返回结果。
  auto &op = tid_to_read_map.emplace(
    tid,
    ReadOp(
      priority,
      tid,
      do_redundant_reads,
      for_recovery,
      // 完成器和请求表随事务存活，发起者不再持有它们。
      std::move(on_complete),
      std::move(to_read))).first->second;
  dout(10) << __func__ << ": starting " << op << dendl;
  if (op.op) {
#ifndef WITH_CRIMSON
    op.trace = op.op->pg_trace;
#endif
    op.trace.event("start ec read");
  }
  // 首轮发送也直接使用表内状态，后续补读沿用同一事务号。
  do_read_op(op);
}

// 按实际收件人合并多个对象的区间和元数据请求。
void ECCommon::ReadPipeline::do_read_op(ReadOp &rop) {
  const int priority = rop.priority;
  const ceph_tid_t tid = rop.tid;
  bool reads_sent = false;

  dout(10) << __func__ << ": starting read " << rop << dendl;
  // 至少要有一个对象，完全空的客户端读在上层就地完成。
  ceph_assert(!rop.to_read.empty());

  map<pg_shard_t, ECSubRead> messages;
  // 每个对象分别分配一次属性和 OMAP 读取任务。
  for (auto &&[hoid, read_request]: rop.to_read) {
    bool need_attrs = read_request.want_attrs;
    bool need_omap_header = read_request.want_omap_header;
    bool need_omap_keys = read_request.want_omap_keys;
    bool need_omap = need_omap_header || need_omap_keys;
    if (need_omap) {
      // 发送 OMAP 子请求前确认池支持这类元数据。
      ceph_assert(get_parent()->get_pool().supports_omap());
    }

    for (auto &&[shard, shard_read]: read_request.shard_reads) {
      // 同一对象可能读多个片，元数据只交给首个具备主分片资格的来源。
      if (need_attrs && !sinfo.is_nonprimary_shard(shard)) {
        // 把对象加入该收件人的属性集合，后面的片无需再读属性。
        messages[shard_read.pg_shard].attrs_to_read.insert(hoid);
        reads_sent = true;
        need_attrs = false;
      }
      // 头和键可独立请求，但本轮选用同一个来源。
      if (need_omap && !sinfo.is_nonprimary_shard(shard)) {
        if (need_omap_header) {
          // 首批恢复可能只需补取一次 OMAP 头。
          messages[shard_read.pg_shard].omap_headers_to_read.insert(hoid);
          reads_sent = true;
        }
        // 需要键值时即使字节预算为零也会携带续读请求。
        if (need_omap_keys) {
          // 键读取携带续读位置和本轮字节预算。
          messages[shard_read.pg_shard].omap_read_from.insert(
            {hoid, {read_request.omap_read_from, read_request.omap_max_bytes}});
          reads_sent = true;
        }
        // 记住承担 OMAP 的来源，回包时要单独核对它是否失败。
        shard_read.omap_source = true;
        need_omap = false;
        need_omap_header = false;
        need_omap_keys = false;
      }
      // Sub-chunks are not supported, but replicas running older code
      // require a whole-chunk sub-chunk entry for every object read.
      static const std::vector default_sub_chunk = {make_pair(0, 1)};
      messages[shard_read.pg_shard].subchunks[hoid] = default_sub_chunk;
      // 同时维护两个方向的关联，便于来源掉线时找出受影响的对象。
      rop.obj_to_source[hoid].insert(shard_read.pg_shard);
      rop.source_to_obj[shard_read.pg_shard].insert(hoid);
    }
    for (auto &[_, shard_read]: read_request.shard_reads) {
      rop.debug_log.emplace_back(ECUtil::READ_REQUEST, shard_read.pg_shard,
                                   shard_read.extents);
      // 把每段片内起点、字节数和读标志写入对应对象的子请求。
      for (auto &[start, len]: shard_read.extents) {
        messages[shard_read.pg_shard].to_read[hoid].emplace_back(
          boost::make_tuple(start, len, read_request.flags));
        reads_sent = true;
      }
    }
    // 到这里所有必需的元数据都应已分配给实际来源。
    ceph_assert(!need_attrs);
    ceph_assert(!need_omap);
    ceph_assert(!need_omap_header);
    ceph_assert(!need_omap_keys);
  }
  // 至少要发出一项数据或元数据请求，才有回复能推进事务。
  ceph_assert(reads_sent);

  // Crimson 可暂存本地直读，等远端消息发出后再直接处理并回包。
  std::optional<ECSubRead> local_read_op;
  std::vector<std::pair<int, Message*>> m;
  m.reserve(messages.size());
  // Matches default_sub_chunk above: every read is of whole chunks.
  std::pair<int, int> subchunk_info(1, sinfo.get_chunk_size());
  // 每个目标只等一份合并回复，与它承载的对象数无关。
  for (auto &&[pg_shard, read]: messages) {
    // 发送前同时登记本事务等待的来源和该来源关联的事务号。
    rop.in_progress.insert(pg_shard);
    shard_to_read_map[pg_shard].insert(rop.tid);
    read.tid = tid;
#ifdef WITH_CRIMSON // crimson only
    if (pg_shard == get_parent()->whoami_shard()) {
      local_read_op = std::move(read);
      continue;
    }
#endif
    // 经典后端连本地读也封装成消息，Crimson 已把本地读单独留到最后处理。
    auto *msg = new MOSDECSubOpRead;
    msg->set_priority(priority);
    msg->pgid = spg_t(get_info().pgid.pgid, pg_shard.shard);
    // 同时携带当前映射版本和本区间起点，供对端判别消息所属区间。
    msg->map_epoch = get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_interval_start_epoch();
    msg->op = read;
    // 标明回复目的地及其对应的在途事务。
    msg->op.from = get_parent()->whoami_shard();
    msg->op.tid = tid;
    if (rop.trace) {
      // initialize a child span for this shard
      msg->trace.init("ec sub read", nullptr, &rop.trace);
      msg->trace.keyval("shard", pg_shard.shard.id);
    }
    // 用整块布局计算消息调度成本。
    msg->compute_cost(cct, subchunk_info);
    if (is_cross_zone(get_parent(), sinfo, pg_shard)) {
      uint64_t requested = 0;
      for (const auto &[hoid, extents] : read.to_read) {
        for (const auto &extent : extents) {
          requested += extent.get<1>();
        }
      }
      get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_read_ops);
      get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_read_sent_bytes,
                                      requested);
      rop.cross_zone_read_dispatch_time[pg_shard] = ceph_clock_now();
    }
    m.push_back(std::make_pair(pg_shard.osd, msg));
    dout(10) << __func__ << ": will send msg " << *msg
             << " to osd." << pg_shard.osd << dendl;
  }
  // 将各目标的消息交给集群网络，完成条件仍由回包路径判断。
  if (!m.empty()) {
    get_parent()->send_message_osd_cluster(m, get_osdmap_epoch());
  }

  dout(10) << __func__ << ": started " << rop << dendl;

#if WITH_CRIMSON
  if (local_read_op) {
    dout(10) << __func__ << ": doing local read for " << rop << dendl;
    handle_sub_read_n_reply(
      get_parent()->whoami_shard(),
      *local_read_op,
      rop.trace);
  }
#endif
}

// 根据布局是否支持局部读确定逻辑请求要覆盖的数据片。
void ECCommon::ReadPipeline::get_want_to_read_shards(
    const list<ec_align_t> &to_read,
    ECUtil::shard_extent_set_t &want_shard_reads) {
  // 可局部读时只累加各段实际跨过的数据片。
  if (sinfo.supports_partial_reads()) {
    // Optimised.
    for (const auto &single_region: to_read) {
      // 多段请求共用同一张目标表。
      get_min_want_to_read_shards(single_region, want_shard_reads);
    }
    return;
  }

  // Non-optimised version.
  // 其余布局对每个数据片取相应的块对齐范围。
  for (const shard_id_t shard: sinfo.get_data_shards()) {
    for (auto &&read: to_read) {
      // 将对象坐标换算为片内字节坐标。
      auto &&[offset, len] = sinfo.chunk_aligned_ro_range_to_shard_ro_range(
        read.offset, read.size);
      // 合并对齐后重叠的区间，避免重复取数。
      want_shard_reads[shard].union_insert(offset, len);
    }
  }
}

void ECCommon::ReadPipeline::get_want_to_read_all_shards(
    const list<ec_align_t> &to_read,
    ECUtil::shard_extent_set_t &want_shard_reads)
{
  for (const auto &single_region: to_read) {
    sinfo.ro_range_to_shard_extent_set_with_parity(single_region.offset,
                                                   single_region.size,
                                                   want_shard_reads);
  }
  dout(20) << __func__ << ": to_read " << to_read
  << " read_request " << want_shard_reads << dendl;
}

/**
 * Create a buffer containing both the ordered data and parity shards
 *
 * @param buffers_read shard_extent_map_t of shard indexes and their corresponding extent maps
 * @param read ec_align_t Read size and offset for rados object
 * @param outbl Pointer to output buffer
 */
void ECCommon::ReadPipeline::create_parity_read_buffer(
  ECUtil::shard_extent_map_t buffers_read,
  ec_align_t read,
  bufferlist *outbl)
{
  bufferlist data, parity;
  data = buffers_read.get_ro_buffer(read.offset, read.size);

  for (raw_shard_id_t raw_shard(sinfo.get_k());
       raw_shard < sinfo.get_k_plus_m(); ++raw_shard) {
    shard_id_t shard = sinfo.get_shard(raw_shard);
    buffers_read.get_shard_first_buffer(shard, parity);
  }

  outbl->append(data);
  outbl->append(parity);
}

// 客户端读和写前读共用完成器，分别消费逻辑区间和分片缓冲区。
struct ClientReadCompleter final : ECCommon::ReadCompleter {
  // 借用队列中的状态节点，最后一个对象完成后该节点可能立即出队。
  ClientReadCompleter(ECCommon::ReadPipeline &read_pipeline,
                      ECCommon::ClientAsyncReadStatus *status
    )
    : read_pipeline(read_pipeline),
      status(status) {}

  // 按对象解码，连同失败状态一起计入整批完成数。
  void finish_single_request(
      const hobject_t &hoid,
      ECCommon::read_result_t &&res,
      ECCommon::read_request_t &req) override {
#ifndef WITH_CRIMSON
    auto *cct = read_pipeline.cct;
#endif
    dout(20) << __func__ << " completing hoid=" << hoid
             << " res=" << res << " req=" << req << dendl;
    extent_map result;
    // 只有回包阶段判定成功的对象才进入解码。
    if (res.r == 0) {
      // 已能解码时，回包方按 osd_read_ec_check_for_errors 将来源错误转为对象错误或清空。
      ceph_assert(res.errors.empty());
      dout(30) << __func__ << ": before decode: "
               << res.buffers_read.debug_string(2048, 0)
               << dendl;
      /* Decode any missing buffers */
      // 先填入布局确认的零区间，冗余读中未回包的片已被剔除。
      res.buffers_read.add_zero_padding_for_decode(req.zeros_for_decode);
      // 按原始目标重建缺段，输入片集合可以与目标不同。
      int r = res.buffers_read.decode(read_pipeline.ec_impl,
                                  req.shard_want_to_read,
                                  req.object_size,
                                  read_pipeline.get_parent()->get_dpp());
      // 这里把可解码视为前置条件，解码失败会触发断言。
      ceph_assert( r == 0 );
      dout(30) << __func__ << ": after decode: "
               << res.buffers_read.debug_string(2048, 0)
               << dendl;

      // 普通读逐段抽取逻辑数据，只有分片需求的写前读可跳过此循环。
      for (auto &&read: req.to_read) {
        // Return a buffer containing both data and parity
        // if the parity read inject is set
#ifndef WITH_CRIMSON
        if (cct->_conf->bluestore_debug_inject_read_err &&
            ECInject::test_parity_read(hoid)) {
          bufferlist data_and_parity;
          read_pipeline.create_parity_read_buffer(res.buffers_read, read, &data_and_parity);
          result.insert(read.offset, data_and_parity.length(), data_and_parity);
        } else
#endif
        {
          // 按对象偏移存放准确长度的数据，去掉对齐多读的部分。
          result.insert(read.offset, read.size,
                        res.buffers_read.get_ro_buffer(read.offset, read.size));
        }
      }
    }
    dout(20) << __func__ << " calling complete_object with result="
             << result << dendl;
    // 失败也要登记对象结果，写前读可从分片映射取回旧数据。
    status->complete_object(hoid, res.r, std::move(result),
                            std::move(res.buffers_read));
    // 尝试释放已完成的队首，调用后不能再依赖原状态指针。
    read_pipeline.kick_reads();
  }

  // 逐对象回调已经推进队列，整批结束无需再派发工作。
  void finish(int priority) && override {
    // NOP
  }

  // 借用读流水线的布局、插件和完成队列。
  ECCommon::ReadPipeline &read_pipeline;
  // 指向本批提交时入队的节点，由队列持有。
  ECCommon::ClientAsyncReadStatus *status;
};

static ostream &_prefix(std::ostream *_dout,
                        ClientReadCompleter const *read_completer) {
  return _prefix(_dout, &read_completer->read_pipeline);
}

// 将对象读裁剪到有效字节范围，再按对象选源并统一派发。
void ECCommon::ReadPipeline::objects_read_and_reconstruct(
    const map<hobject_t, std::list<ec_align_t>> &reads,
    const bool fast_read,
    const uint64_t object_size,
    GenContextURef<ec_extents_t&&> &&func) {
  // 先占据提交顺序中的位置，空请求也遵循这个顺序。
  in_progress_client_reads.emplace_back(reads.size(), std::move(func));
  // 空批次已满足计数条件，直接尝试交付。
  if (!reads.size()) {
    kick_reads();
    return;
  }

  map<hobject_t, read_request_t> for_read_op;
  // 逐对象收集有效区间，只有需要实际读取的对象才进入事务。
  for (auto &&[hoid, to_read_asked]: reads) {
    // Clip at the end of the object, as a store read: the shard reads and
    // zero padding (read_mask, zero_mask) stop there.
    std::list<ec_align_t> to_read;
    for (const auto &read: to_read_asked) {
      // 先验证起点再用减法限制长度，跳过零长和文件末尾之外的区间。
      if (read.offset < object_size && read.size > 0) {
        to_read.emplace_back(ec_align_t{
          read.offset, std::min(read.size, object_size - read.offset),
          read.flags});
      }
    }
    // 全部区间落空时以空数据成功完成这个对象。
    if (to_read.empty()) {
      dout(20) << __func__ << ": nothing to read for " << hoid
               << " below object_size " << object_size << dendl;
      in_progress_client_reads.back().complete_object(
        hoid, 0, extent_map(), ECUtil::shard_extent_map_t(&sinfo));
      continue;
    }
    // 构造相对分片目标表，常规路径只请求逻辑数据。
    ECUtil::shard_extent_set_t want_shard_reads(sinfo.get_k_plus_m());
#ifndef WITH_CRIMSON
    if (cct->_conf->bluestore_debug_inject_read_err &&
        ECInject::test_parity_read(hoid)) {
      get_want_to_read_all_shards(to_read, want_shard_reads);
    } else
#endif
    {
      // 根据布局展开有效区间，此时还未决定从哪些副本读。
      get_want_to_read_shards(to_read, want_shard_reads);
    }

    // 普通数据读不附带属性、OMAP 头或键。
    read_request_t read_request(
      to_read, want_shard_reads, WantAttrs::No, WantOmapHeader::No,
      WantOmapKeys::No, "", 0, object_size
    );
    // 限定 acting 来源，由快速读开关决定是否扩展到冗余输入。
    const int r = get_min_avail_to_read_shards(
      hoid,
      false,
      fast_read,
      read_request);
    // 首次选源要求可读，失败不会从这里回调普通读错误。
    ceph_assert(r == 0);

    for_read_op.insert(make_pair(hoid, read_request));
  }
  // 所有对象均已就地完成时没有后续回包来唤醒队列。
  if (for_read_op.empty()) {
    kick_reads();
    return;
  }

  // 使用默认优先级发送，完成器绑定刚刚入队的批次。
  start_read_op(
    CEPH_MSG_PRIO_DEFAULT,
    for_read_op,
    fast_read,
    false,
    std::make_unique<ClientReadCompleter>(
      *this, &(in_progress_client_reads.back())));
}

// 写前读已经给出分片需求，沿用客户端回调顺序并跳过逻辑区间展开。
void ECCommon::ReadPipeline::objects_read_and_reconstruct_for_rmw(
    map<hobject_t, read_request_t> &&to_read,
    GenContextURef<ec_extents_t&&> &&func) {
  // 计数按对象而非分片，空批次也需按序交付。
  in_progress_client_reads.emplace_back(to_read.size(), std::move(func));
  if (!to_read.size()) {
    kick_reads();
    return;
  }

  map<hobject_t, read_request_t> for_read_op;
  // 对每个对象从 acting 中选取足够输入，不开启快速读。
  for (auto &&[hoid, read_request]: to_read) {
    const int r =
        get_min_avail_to_read_shards(hoid, false, false, read_request);
    // 写计划依赖旧数据可读，首轮选源失败触发断言。
    ceph_assert(r == 0);

    for_read_op.insert(make_pair(hoid, read_request));
  }

  // 将分片结果交回写前读的回调，后续由缓存唤醒等待的写。
  start_read_op(
    CEPH_MSG_PRIO_DEFAULT,
    for_read_op, false, false,
    std::make_unique<ClientReadCompleter>(
      *this, &(in_progress_client_reads.back())));
}


// 本轮回复收齐仍不满足需求时重算计划，只有非冗余读才会在规划成功后重发。
int ECCommon::ReadPipeline::send_all_remaining_reads(
    const hobject_t &hoid,
    ReadOp &rop) {
  // (Note cuixf) If we need to read attrs and we read failed, try to read again.
  // 需要属性且尚未收到非空属性表时再次请求。
  const bool want_attrs =
      rop.to_read.at(hoid).want_attrs &&
      (!rop.complete.at(hoid).attrs || rop.complete.at(hoid).attrs->empty());
  if (want_attrs) {
    dout(10) << __func__ << " want attrs again" << dendl;
  }

  // Check if we need to read omap_header again
  // 头只检查是否收到，已返回的零字节头也算存在。
  const bool want_omap_header =
      rop.to_read.at(hoid).want_omap_header &&
      !rop.complete.at(hoid).omap_header;
  if (want_omap_header) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    dout(10) << __func__ << " want omap_header again" << dendl;
  }

  // Check if we need to read omap_keys again
  // 键集合未到或为空时保留原有的读键需求。
  const bool want_omap_keys =
      rop.to_read.at(hoid).want_omap_keys &&
      (!rop.complete.at(hoid).omap_entries || rop.complete.at(hoid).omap_entries->empty());
  if (want_omap_keys) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    dout(10) << __func__ << " want omap_keys again" << dendl;
  }

  read_request_t &read_request = rop.to_read.at(hoid);
  // reset the old shard reads, we are going to read them again.
  // 清掉旧派发目标，保留结果表中的成功区间和失败来源。
  read_request.shard_reads.clear();
  // 返回值只表示能否补读，无法重发时回包方保留原先的解码或元数据错误。
  return get_remaining_shards(hoid, rop.complete.at(hoid), read_request,
                              rop.for_recovery, want_attrs, want_omap_header,
                              want_omap_keys);
}

// 只交付从队首开始连续完成的批次，先就绪的后续批次仍须等待。
void ECCommon::ReadPipeline::kick_reads() {
  while (in_progress_client_reads.size() &&
         in_progress_client_reads.front().is_complete()) {
         // 先调用队首持有的回调，再释放其状态并检查下一批。
         in_progress_client_reads.front().run();
         in_progress_client_reads.pop_front();
  }
}

// 同一逻辑范围若读标志不同，也不视为同一请求。
bool ec_align_t::operator==(const ec_align_t &other) const {
  return offset == other.offset && size == other.size && flags == other.flags;
}

// 分片请求相等还要求实际来源和 OMAP 分工一致。
bool ECCommon::shard_read_t::operator==(const shard_read_t &other) const {
  return extents == other.extents &&
      pg_shard == other.pg_shard &&
      omap_source == other.omap_source;
}

// 此比较覆盖读范围和元数据需求，未比较对象大小与补零方案。
bool ECCommon::read_request_t::operator==(const read_request_t &other) const {
  return to_read == other.to_read &&
         flags == other.flags &&
         shard_want_to_read == other.shard_want_to_read &&
         shard_reads == other.shard_reads &&
         want_attrs == other.want_attrs &&
         want_omap_header == other.want_omap_header &&
         want_omap_keys == other.want_omap_keys &&
         omap_read_from == other.omap_read_from &&
         omap_max_bytes == other.omap_max_bytes;
}

// 先把写操作纳入提交顺序，再启动各对象的旧数据准备。
void ECCommon::RMWPipeline::start_rmw(OpRef op) {
  dout(20) << __func__ << " op=" << *op << dendl;

  // 同一事务号只能对应一个写操作，分片提交回复据此查找计数器。
  ceph_assert(!tid_to_op_map.contains(op->tid));
  tid_to_op_map[op->tid] = op;

  // 每个对象计划对应一次缓存就绪通知，即使无需后端读也要计入。
  op->pending_cache_ops = op->plan.plans.size();
  // 在可能同步触发的缓存回调之前固定提交顺序。
  waiting_commit.push_back(op);

  // 逐对象声明读写区间、变更前后字节数和是否失效缓存。
  for (auto &plan: op->plan.plans) {
    // 先准备依赖，等整笔事务的所有对象都登记后再执行。
    ECExtentCache::OpRef cache_op = extent_cache.prepare(plan.hoid,
      plan.to_read,
      plan.will_write,
      plan.orig_size,
      plan.projected_size,
      plan.invalidates_cache,
      // 回调持有写操作引用，旧数据到齐前事务状态必须存活。
      [op](ECExtentCache::OpRef const &cop)
      {
        // 将该对象的旧分片交给写操作，由最后一次通知触发编码。
        op->cache_ready(cop->get_hoid(), cop->get_result());
      });
    // 保留缓存操作句柄，生成新数据后还要逐个回填。
    op->cache_ops.emplace_back(std::move(cache_op));
  }
  // 统一启动缓存查找和缺失区间读取。
  extent_cache.execute(op->cache_ops);
}

// 所有对象的旧数据已就绪，生成分片事务并安排本地和远端写入。
void ECCommon::RMWPipeline::cache_ready(Op &op) {
  // 组装子写携带的 PG 统计之前，先合入本次变更。
  get_parent()->apply_stats(
    op.hoid,
    op.delta_stats);

  // Construct each shard's transaction with the peer feature set so that
  // Transaction::write() can route page-aligned data into the aligned
  // bufferlist and ECSubWrite ships it first in the data segment; a
  // default-constructed transaction never takes the aligned format.
  // 按编码位置准备事务，跨区的同号副本共用一份生成结果。
  shard_id_map<ObjectStore::Transaction> trans(sinfo.get_k_plus_m());
  // 折叠所有写目标的区域编号，避免对同一份数据重复编码。
  for (auto &&shard : sinfo.zones_or(get_parent()->
           get_acting_recovery_backfill_shard_id_set())) {
    // 用对端共同支持的特性初始化事务，以便选择可用的数据布局。
    trans.emplace(shard, get_parent()->min_peer_features());
  }

  op.trace.event("start ec write");

  // 分开保存供缓存复用的新数据和供各分片执行的存储事务。
  map<hobject_t, ECUtil::shard_extent_map_t> written;
  // 由具体后端结合旧数据和写计划编码，同时处理区间首写及 OMAP 日志。
  op.generate_transactions(
    ec_impl,
    get_parent()->get_info().pgid.pgid,
    sinfo,
    &written,
    &trans,
    get_parent()->get_dpp(),
    get_osdmap(),
    first_write_in_interval,
    ec_backend.ec_omap_journal);

  dout(20) << __func__ << ": written: " << written << ", op: " << op << dendl;

  // 需要同步日志但不能发送对象变更时，子写仍可携带空事务。
  ObjectStore::Transaction empty;
  // 本地写先暂存，直到所有目标的提交计数都已登记。
  bool should_write_local = false;
  ECSubWrite local_write_op;
  std::vector<std::pair<int, Message*>> messages;
  messages.reserve(get_parent()->get_acting_recovery_backfill_shards().size());
  // 记下回填成员，后续为未接收数据的目标选取其自身统计。
  set<pg_shard_t> backfill_shards = get_parent()->get_backfill_shards();
  // 在遍历目标之前统一决定是否随写入更新迁移水位。
  std::optional<hobject_t> migration_watermark =
    op.consider_updating_migration_watermark(get_parent());

  // 按实际目标派发，同一相对分片可能对应多个提交回复。
  for (auto &&pg_shard: get_parent()->get_acting_recovery_backfill_shards()) {
    // Use shard % (k+m) to get the relative shard for zone duplication
    // 实际编号用于对端落盘，相对编号用于查找刚生成的事务。
    shard_id_t abs_shard = pg_shard.shard;
    shard_id_t rel_shard = sinfo.get_rel_shard(abs_shard);

    // ECSubWrite's constructor always copies its Transaction argument (once),
    // deep-copying the transaction's std::map index structures -- that one
    // copy is unavoidable. For the common single-zone case (abs == rel) we
    // use a reference here so that is the only copy made. For multi-zone
    // pools abs != rel, so we first need our own copy to call remap_shard()
    // on; below, we avoid paying for that copy a second time by swapping it
    // into sop.t instead of also passing it through ECSubWrite's copying
    // constructor.
    std::optional<ObjectStore::Transaction> transaction_copy;
    ObjectStore::Transaction *transaction_ptr;
    // 编号不同时只改私有副本，后续区域仍要使用原事务。
    if (abs_shard != rel_shard) {
      transaction_copy.emplace(trans.at(rel_shard));
      // 将事务内的分片引用改成接收端的实际编号。
      transaction_copy->remap_shard(abs_shard);
      transaction_ptr = &*transaction_copy;
    } else {
      // 编号一致时直接借用原事务，不能提前移走其内容。
      transaction_ptr = &trans.at(rel_shard);
    }
    ObjectStore::Transaction &transaction = *transaction_ptr;
    if (transaction.empty()) {
      dout(20) << __func__ << " Transaction for osd." << pg_shard.osd << " shard " << pg_shard.shard << " is empty" << dendl;
    } else {
      // NOTE: All code between dout and dendl is executed conditionally on
      //       debug level.
      dout(20) << __func__ << " Transaction for osd." << pg_shard.osd << " shard " << pg_shard.shard << " contents ";
      Formatter *f = Formatter::create("json");
      f->open_object_section("t");
      transaction.dump(f);
      f->close_section();
      f->flush(*_dout);
      delete f;
      *_dout << dendl;
    }
    // 由 PG 按对象恢复进度判断这个目标能否接收数据变更。
    bool should_send = get_parent()->should_send_op(pg_shard, op.hoid);
    /* should_send being false indicates that a recovery is going on to this
     * object this makes it critical that the log on the non-primary shards is
     * complete:- We may need to update "missing" with the latest version.
     * As such we must never skip a transaction completely.  Note that if
     * should_send is false, then an empty transaction is sent.
     */
    // 只有未强制全发且目标能接收数据时才可省略空事务，否则仍要同步日志。
    if (!next_write_all_shards && should_send && op.skip_transaction(pending_roll_forward, pg_shard.shard, transaction)) {
      // Must be an empty transaction
      // 跳过的目标不得含实际写入，也不进入提交计数。
      ceph_assert(transaction.empty());
      dout(20) << __func__ << " Skipping transaction for shard " << pg_shard.shard << dendl;
      continue;
    }
    if (!should_send || transaction.empty()) {
      dout(20) << __func__ << " Sending empty transaction for shard " << pg_shard.shard << dendl;
    }
    // 即使只同步日志，也要等该目标确认提交。
    op.pending_commits++;
    // 回填目标若不接收对象变更，沿用它自己的统计以免提前计入数据。
    const pg_stat_t &stats =
        (should_send || !backfill_shards.contains(pg_shard))
          ? get_info().stats
          : get_parent()->get_shard_info().find(pg_shard)->second.stats;

    // transaction_copy, when present, is a private, single-use local (it is
    // never read again after this point in this iteration) and trans.at()
    // for the abs_shard == rel_shard case is a live reference that may still
    // be read by other zones' iterations later in this same loop, so only
    // the former is safe to move from. Feed ECSubWrite's constructor the
    // cheap "empty" transaction in that case and swap the real content in
    // immediately after, instead of paying for a second copy of it.
    // 把版本、日志裁剪点、临时对象变更和迁移水位随子写一并发送。
    ECSubWrite sop(
      get_parent()->whoami_shard(),
      op.tid,
      op.reqid,
      op.hoid,
      stats,
      // 共享事务保留给其他目标，私有副本则先以空事务占位。
      (should_send && !transaction_copy) ? transaction : empty,
      op.version,
      op.trim_to,
      op.pg_committed_to,
      op.log_entries,
      op.updated_hit_set_history,
      op.temp_added,
      op.temp_cleared,
      migration_watermark,
      // 标出本次因恢复而未发送数据，便于对端维护缺失版本。
      !should_send);
    // 只有允许写入的私有副本才能直接交换给子请求。
    if (should_send && transaction_copy) {
      // Swap (not copy) the real content into sop.t now: transaction_copy
      // is never used again after this point.
      sop.t.swap(*transaction_copy);
    }
    // MOSDECSubOpWrite claims sop below
    const uint64_t sub_write_bytes = sop.t.get_num_bytes();

    ZTracer::Trace trace;
    if (op.trace) {
      // initialize a child span for this shard
      trace.init("ec sub write", nullptr, &op.trace);
      trace.keyval("shard", pg_shard.shard.id);
    }

    // 本机分片接管子写内容，稍后直接调用本地处理入口。
    if (pg_shard == get_parent()->whoami_shard()) {
      should_write_local = true;
      local_write_op.claim(sop);
#ifndef WITH_CRIMSON
    } else if (cct->_conf->bluestore_debug_inject_read_err &&
      ECInject::test_write_error1(ghobject_t(op.hoid,
                                             ghobject_t::NO_GEN,
                                             pg_shard.shard))) {
      dout(0) << " Error inject - Dropping write message to shard " <<
          pg_shard.shard << dendl;
#endif
    } else {
      // 远端按实际分片号和当前 PG 区间接收子写。
      auto *r = new MOSDECSubOpWrite(sop);
      r->pgid = spg_t(get_parent()->primary_spg_t().pgid, pg_shard.shard);
      r->map_epoch = get_osdmap_epoch();
      r->min_epoch = get_parent()->get_interval_start_epoch();
      r->trace = trace;
      if (should_send && is_cross_zone(get_parent(), sinfo, pg_shard)) {
        get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_write_ops);
        get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_write_bytes,
                                        sub_write_bytes);
        op.cross_zone_write_dispatch_time[pg_shard] = ceph_clock_now();
      }
      // 同一轮的远端消息先汇集，再交给集群网络。
      messages.push_back(std::make_pair(pg_shard.osd, r));
    }
  }

  // 强制覆盖所有分片的要求只作用于这一轮派发。
  next_write_all_shards = false;

  // 有远端目标才批量发送，网络接管消息后仍须等待提交回复。
  if (!messages.empty()) {
    get_parent()->send_message_osd_cluster(messages, get_osdmap_epoch());
  }

  // 本地也走子写处理路径，提交计数与远端统一。
  if (should_write_local) {
    handle_sub_write(
      get_parent()->whoami_shard(),
      op.client_op,
      local_write_op,
      op.trace);
  }


  // 写入派发后即可向缓存公布新数据，此时各片可能仍未提交。
  for (auto &cop: op.cache_ops) {
    const hobject_t &oid = cop->get_hoid();
    // 按对象匹配编码输出，不能把其他对象的结果交给当前等待者。
    if (written.contains(oid)) {
      // 移交本次写出的分片区间，让依赖这些数据的后续操作继续。
      extent_cache.write_done(cop, std::move(written.at(oid)));
    } else {
      // 没有数据输出的计划也要结束缓存操作，解除后继依赖。
      extent_cache.write_done(cop, ECUtil::shard_extent_map_t(&sinfo));
    }
  }
}

// 用不修改对象数据的子写把最后的提交进度传给需要前滚的分片。
struct ECDummyOp final : ECCommon::RMWPipeline::Op {
  // 复用正常写流水线的排队和回包机制。
  ECDummyOp(ECCommon::RMWPipeline &rmw_pipeline)
    : Op(rmw_pipeline) {
  }

  // 前滚只传播提交边界，保留预先创建的空事务。
  void generate_transactions(
      ceph::ErasureCodeInterfaceRef &ec_impl,
      pg_t pgid,
      const ECUtil::stripe_info_t &sinfo,
      map<hobject_t, ECUtil::shard_extent_map_t> *written,
      shard_id_map<ObjectStore::Transaction> *transactions,
      DoutPrefixProvider *dpp,
      const OSDMapRef &osdmap,
      bool &first_write_in_interval,
      ECOmapJournal &ec_omap_journal
    ) override {
    // NOP, as -- in contrast to ECClassicalOp -- there is no
    // transaction involved
  }

  // 消耗该分片的待前滚标记，未命中时允许省去这次空写。
  bool skip_transaction(
      std::set<shard_id_t> &pending_roll_forward,
      const shard_id_t shard,
      ceph::os::Transaction &transaction
    ) override {
    return !pending_roll_forward.erase(shard);
  }

  // 空写不涉及对象删除，无需更新迁移水位。
  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) override {
    return {};
  }
};

// 从队首连续完成已就绪的写，防止乱序回复改变通知次序。
void ECCommon::RMWPipeline::try_finish_rmw() {
  while (waiting_commit.size() > 0) {
    // 取一份强引用，出队及回调期间仍可访问操作。
    OpRef op = waiting_commit.front();

    // 缓存准备未完时提交计数也可能为零，必须同时检查两者。
    if (op->pending_commits != 0 || op->pending_cache_ops != 0) {
      return;
    }

    // 先出队再调用完成逻辑，回调重入时不会再次处理同一队首。
    waiting_commit.pop_front();
    finish_rmw(op);
  }
}

// 通知整笔写已提交，更新版本进度并在必要时补发前滚操作。
void ECCommon::RMWPipeline::finish_rmw(OpRef const &op) {
  dout(20) << __func__ << " op=" << *op << dendl;

  // 内部空写可以没有客户端回调。
  if (op->on_all_commit) {
    dout(10) << __func__ << " Calling on_all_commit on " << *op << dendl;
    // 交付成功后清空指针，避免析构时再次释放已消费的回调。
    op->on_all_commit->complete(0);
    op->on_all_commit = nullptr;
    op->trace.event("ec write all committed");
  }

  // 已传递给分片的提交边界与本次写版本分别单调推进。
  if (op->pg_committed_to > completed_to)
    completed_to = op->pg_committed_to;
  // 本次写的版本用于记录流水线自身已经提交到哪里。
  if (op->version > committed_to)
    committed_to = op->version;

  // 释放对象缓存操作引用后再判断是否仍有后继写。
  op->cache_ops.clear();

  // 缓存空闲时不能指望后续数据写顺带传递提交位置。
  if (extent_cache.idle()) {
    // 若日志可回滚边界仍落后于本次写，则单独派发前滚通知。
    if (op->version > get_parent()->get_log().get_can_rollback_to()) {
      dout(20) << __func__ << " cache idle " << op->version << dendl;
      // submit a dummy, transaction-empty op to kick the rollforward
      // 为内部写分配独立事务号，避免与正在收尾的写混用回复。
      const auto tid = get_parent()->get_tid();
      const auto nop = std::make_shared<ECDummyOp>(*this);
      nop->hoid = op->hoid;
      nop->trim_to = op->trim_to;
      // 用刚提交的版本作为要通知分片的边界。
      nop->pg_committed_to = op->version;
      nop->tid = tid;
      nop->reqid = op->reqid;
      // 模拟一个待就绪对象，让下面的单次通知恰好触发派发。
      nop->pending_cache_ops = 1;
      nop->pipeline = this;

      // 内部写也要先登记查找表和提交顺序。
      tid_to_op_map[tid] = nop;
      waiting_commit.push_back(nop);

      /* The cache is idle (we checked above) and this IO never blocks for reads
       * so we can skip the extent cache and immediately call the completion.
       */
      // 不需要旧数据，直接用空结果触发正常子写流程。
      nop->cache_ready(nop->hoid, ECUtil::shard_extent_map_t(&sinfo));
    }
  }

  // 完成回调和可能的后续排队后，撤销原事务号。
  tid_to_op_map.erase(op->tid);
}

// 区间切换时先解除旧缓存依赖并撤销在途写。
void ECCommon::RMWPipeline::on_change() {
  dout(10) << __func__ << dendl;

  // 新区间不能沿用原有完成和提交位置。
  completed_to = eversion_t();
  committed_to = eversion_t();
  // 先取消缓存等待者，解除其回调持有的写操作引用。
  extent_cache.on_change();
  // 同时释放按事务号查找和按提交顺序持有的引用。
  tid_to_op_map.clear();
  waiting_commit.clear();
  // 清除上一区间遗留的单次全发要求。
  next_write_all_shards = false;
  // 区间首写标记另传给事务生成器，避免沿用上一区间的局部写状态。
  first_write_in_interval = true;
}

// 读写操作均已撤销后丢弃缓存，并核对没有残留的对象或在途读写。
void ECCommon::RMWPipeline::on_change2() {
  extent_cache.on_change2();
}

// 在已有写之后安排回调，缓存无等待项时可以同步执行。
void ECCommon::RMWPipeline::call_write_ordered(std::function<void(void)> &&cb) {
  // 下一次派发不得按空事务优化跳过分片。
  next_write_all_shards = true;
  // 有等待项时挂到队尾操作的 write_done，触发时分片可能仍未提交。
  extent_cache.add_on_write(std::move(cb));
}

// 恢复后端借用同一 PG 的布局和读流水线，并持有编码插件引用。
ECCommon::RecoveryBackend::RecoveryBackend(
  CephContext *cct,
  const coll_t &coll,
  ceph::ErasureCodeInterfaceRef ec_impl,
  const ECUtil::stripe_info_t &sinfo,
  ReadPipeline &read_pipeline,
  ECListener *parent)
  : cct(cct),
    coll(coll),
    ec_impl(std::move(ec_impl)),
    sinfo(sinfo),
    read_pipeline(read_pipeline),
    parent(parent) {}

// 恢复读失败时撤销当前对象的恢复状态，把失败来源交回 PG。
void ECCommon::RecoveryBackend::_failed_push(const hobject_t &hoid,
                                             ECCommon::read_result_t &res) {
  dout(10) << __func__ << ": Read error " << hoid << " r="
	   << res.r << " errors=" << res.errors << dendl;
  dout(10) << __func__ << ": canceling recovery op for obj " << hoid
	   << dendl;
  // 在删除状态前保存本次尝试的目标版本。
  ceph_assert(recovery_ops.count(hoid));
  eversion_t v = recovery_ops[hoid].v;
  recovery_ops.erase(hoid);

  set<pg_shard_t> fl;
  // 收集报错的实际来源，保留跨区同号副本之间的区别。
  for (auto &&i: res.errors) {
    fl.insert(i.first);
  }
  // 通知 PG 本次拉取失败，由上层处理后续恢复安排。
  get_parent()->on_failed_pull(fl, hoid, v);
}

// 接收恢复推送，把本批数据、元数据和应答加入待提交的工作。
void ECCommon::RecoveryBackend::handle_recovery_push(
  const PushOp &op,
  RecoveryMessages *m,
  bool is_repair) {
  // 触发空间保护时直接终止进程，此路径不会返回普通写错误。
  if (get_parent()->check_failsafe_full()) {
    dout(10) << __func__ << " Out of space (failsafe) processing push request."
             << dendl;
    ceph_abort();
  }

  // 首次推送同时完成数据和 OMAP 才能一次写入正式对象。
  bool oneshot = op.before_progress.first
    && op.after_progress.data_complete && op.after_progress.omap_complete;
  ghobject_t tobj;
  // 单批完成时使用本机分片上的正式对象名。
  if (oneshot) {
    tobj = ghobject_t(op.soid, ghobject_t::NO_GEN,
                      get_parent()->whoami_shard().shard);
  } else {
    // 多批恢复按对象和版本选择临时名，后续批次继续写同一对象。
    tobj = ghobject_t(get_parent()->get_temp_recovery_object(op.soid,
                                                             op.version),
                      ghobject_t::NO_GEN,
                      get_parent()->whoami_shard().shard);
    // 仅首批登记临时对象，以便中断时由 PG 追踪清理。
    if (op.before_progress.first) {
      dout(10) << __func__ << ": Adding oid "
	       << tobj.hobj << " in the temp collection" << dendl;
      add_temp_obj(tobj.hobj);
    }
  }

  // 首批清除旧内容并创建空对象，后续批次必须保留已写区间。
  if (op.before_progress.first) {
    m->t.remove(coll, tobj);
    m->t.touch(coll, tobj);
  }

  // 稀疏区间的总字节数必须等于消息中紧凑排列的数据长度。
  ceph_assert(op.data.length() == op.data_included.size());
  uint64_t tobj_size = 0;

  // 游标按消息内连续字节推进，目标写偏移则可跨过空洞。
  uint64_t cursor = 0;
  // 按片内偏移顺序还原各个非空区间。
  for (auto [off, len] : op.data_included) {
    bufferlist bl;
    // 有多段数据时从当前游标截取这一段。
    if (len != op.data.length()) {
      bl.substr_of(op.data, cursor, len);
    } else {
      // 单段覆盖整个载荷时直接复用缓冲区。
      bl = op.data;
    }
    // 将片内写入加入批次事务，尚未提交到存储端。
    m->t.write(coll, tobj, off, len, bl);
    // 记录本批最后一段的末端，稍后与分片应有长度比较。
    tobj_size = off + len;
    cursor += len;
  }

  // 首批必须携带对象信息，后续批次无需重写属性。
  if (op.before_progress.first) {
    ceph_assert(op.attrset.contains(OI_ATTR));
    // 将发送方按分片角色筛选过的属性写入目标。
    m->t.setattrs(
      coll,
      tobj,
      op.attrset);
    // 只有池支持且本片能担任主分片时才初始化 OMAP。
    if (get_parent()->get_pool().supports_omap() &&
        !sinfo.is_nonprimary_shard(get_parent()->whoami_shard().shard)) {
      dout(20) << __func__ << ": recovery_omap_clear tobj=" << tobj << dendl;
      // 先清除原有键值，避免混入旧版本的数据。
      m->t.omap_clear(
        coll,
        tobj);
      dout(20) << __func__ << ": recovery_omap_setheader tobj=" << tobj
              << " header_size=" << op.omap_header.length() << dendl;
      // 设置本次恢复的头，键可以分多批抵达。
      m->t.omap_setheader(
        coll,
        tobj,
        op.omap_header);
    }
  }

  // 有键值时才追加写键操作。
  if (!op.omap_entries.empty()) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    // 不具备主分片资格的目标不保存这批 OMAP 键。
    if (!sinfo.is_nonprimary_shard(get_parent()->whoami_shard().shard)) {
      m->t.omap_setkeys(
      coll,
      tobj,
      op.omap_entries);
    }
  }

  // 数据和键都结束后才确定最终片长，末批可能只有键。
  if (op.after_progress.data_complete && op.after_progress.omap_complete) {
    // 按本片在布局中的位置把对象逻辑字节数换算为存储长度。
    uint64_t shard_size = sinfo.object_size_to_shard_size(op.recovery_info.size,
      get_parent()->whoami_shard().shard);
    // 写入区间不能超出目标分片的有效长度。
    ceph_assert(shard_size >= tobj_size);
    if (shard_size != tobj_size) {
      // 将文件长度设到应有末尾，覆盖尾部空洞和无数据批次。
      m->t.truncate( coll, tobj, shard_size);
    }
  }

  // 分批恢复到最后一批才能将临时对象替换为正式对象。
  if (op.after_progress.data_complete
    && op.after_progress.omap_complete && !oneshot) {
    dout(10) << __func__ << ": Removing oid "
	     << tobj.hobj << " from the temp collection" << dendl;
    // 撤销临时跟踪，并把移除旧对象和改名放入同一事务。
    clear_temp_obj(tobj.hobj);
    m->t.remove(coll, ghobject_t(
                  op.soid, ghobject_t::NO_GEN,
                  get_parent()->whoami_shard().shard));
    // 在本地集合内将已重建的分片移到正式对象名下。
    m->t.collection_move_rename(
      coll, tobj,
      coll, ghobject_t(
        op.soid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  }
  // 最后一批把本地恢复状态更新也纳入这笔事务。
  if (op.after_progress.data_complete && op.after_progress.omap_complete) {
    // 主端同时是目标时，使用本地恢复表持有的对象上下文。
    if ((get_parent()->pgb_is_primary())) {
      ceph_assert(recovery_ops.count(op.soid));
      ceph_assert(recovery_ops[op.soid].obc);
      // 主端可从 PG 当前状态或推送标志识别修复。
      if (get_parent()->pg_is_repair() || is_repair)
        get_parent()->inc_osd_stat_repaired();
      // 通知 PG 将本地恢复的后续变更附到同一事务。
      get_parent()->on_local_recover(
        op.soid,
        op.recovery_info,
        recovery_ops[op.soid].obc,
        false,
        &m->t);
    } else {
      // If primary told us this is a repair, bump osd_stat_t::num_objects_repaired
      // 副本依据推送携带的修复标志计数。
      if (is_repair)
        get_parent()->inc_osd_stat_repaired();
      // 副本无需持有主端恢复操作的对象上下文。
      get_parent()->on_local_recover(
        op.soid,
        op.recovery_info,
        ObjectContextRef(),
        false,
        &m->t);
    }
  }
  // 每批都要应答，先按主分片归集，事务完成后才发送。
  m->push_replies[get_parent()->primary_shard()].push_back(PushReplyOp());
  m->push_replies[get_parent()->primary_shard()].back().soid = op.soid;
}

// 用回包来源消减当前批次的等待集合，再尝试推进对象恢复。
void ECCommon::RecoveryBackend::handle_recovery_push_reply(
    const PushReplyOp &op,
    pg_shard_t from,
    RecoveryMessages *m) {
  // 这里只按对象查表，已无对应恢复操作时直接丢弃回复。
  if (!recovery_ops.count(op.soid))
    return;
  RecoveryOp &rop = recovery_ops[op.soid];
  // 同一批内已核销的来源再次应答会触发断言，回复本身不携带批次号。
  ceph_assert(rop.waiting_on_pushes.contains(from));
  rop.waiting_on_pushes.erase(from);

  if (rop.cross_zone_recovery_push_dispatch_time.contains(from)) {
    utime_t lat = ceph_clock_now() - rop.cross_zone_recovery_push_dispatch_time.at(from);
    get_parent()->get_perf_logger().tinc(l_osd_stretch_cross_zone_recovery_push_lat,
                                     lat);
    get_parent()->get_perf_logger().hinc(l_osd_stretch_cross_zone_recovery_push_lat_hist,
                                     lat.to_nsec(), 0);
  }

  // 只有最后一个目标确认后才可能开启下一批或报告全局完成。
  continue_recovery_op(rop, m);
}

// 首读获知真实大小后，修正按默认恢复块大小估算的区间。
void ECCommon::RecoveryBackend::update_object_size_after_read(
    uint64_t size,
    read_result_t &res,
    read_request_t &req) {
  // We didn't know the size before, meaning the zero for decode calculations
  // will be off. Recalculate them!
  ECUtil::shard_extent_set_t zero_mask(sinfo.get_k_plus_m());
  // 根据真实逻辑长度分别计算可补零和实际存储的字节范围。
  sinfo.ro_size_to_zero_mask(size, zero_mask);
  ECUtil::shard_extent_set_t read_mask(sinfo.get_k_plus_m());
  sinfo.ro_size_to_read_mask(size, read_mask);
  // 汇集已返回数据覆盖的片内区间，限定本次解码的补零范围。
  extent_set superset = res.buffers_read.get_extent_superset();

  // 逐片将布局中的零区间裁剪到本次输入所覆盖的范围。
  for (auto &&[shard, eset] : zero_mask) {
    eset.intersection_of(superset);
    // 必须有该片的回复证据，零长回复也可作为依据。
    if (!eset.empty() &&
        (res.zero_length_reads.contains(shard) ||
          res.buffers_read.contains(shard))) {
      // 将新确认的零区间并入原请求的解码准备信息。
      req.zeros_for_decode[shard].insert(eset);
    }
  }

  /* Correct the shard_want_to_read, to make sure everything is within scope
   * of the newly found object size.
   */
  // 逐个修正待重建目标，避免首次估算把对象末尾以外的数据也算进去。
  for (auto iter = req.shard_want_to_read.begin(); iter != req.shard_want_to_read.end();) {
    auto &&[shard, eset] = *iter;
    bool erase = false;

    // 有可读范围时只保留目标与它的交集。
    if (read_mask.contains(shard)) {
      eset.intersection_of(read_mask.get(shard));
      erase = eset.empty();
    } else {
      // 该片没有实际数据，整个目标都应移除。
      erase = true;
    }

    /* Some shards may be empty */
    // 删除空目标并接着检查返回的下一项。
    if (erase) {
      iter = req.shard_want_to_read.erase(iter);
    } else {
      ++iter;
    }
  }

  dout(20) << "Update want and zeros from read:size=" << size
           << " res=" << res
           << " req=" << req
           << dendl;
}

// 合并本轮恢复读的属性和键值，重建缺片后回到推送阶段。
void ECCommon::RecoveryBackend::handle_recovery_read_complete(
    const hobject_t &hoid,
    read_result_t &&res,
    read_request_t &req,
    RecoveryMessages *m) {
  dout(10) << __func__ << ": returned " << hoid << " " << res << dendl;
  // 完成器已过滤取消对象，此处必须仍能找到恢复状态。
  ceph_assert(recovery_ops.contains(hoid));
  RecoveryBackend::RecoveryOp &op = recovery_ops[hoid];

  // 收到新属性时接管它们，后续批次继续使用同一份对象信息。
  if (res.attrs) {
    op.xattrs.swap(*(res.attrs));
    // 先记下此前是否掌握当前版本，决定是否需要修正首轮读范围。
    const auto empty_obc = !op.obc_current;
    // 让具体后端按需从属性装入对象上下文及恢复信息。
    maybe_load_obc(op.xattrs, op);
    op.obc_current = true;
#ifdef WITH_CRIMSON
    ceph_assert(hoid == op.hoid);
#endif
    // 首次取得可信大小后，按真实尾条带重新裁剪需求。
    if (empty_obc) {
      update_object_size_after_read(op.recovery_info.size, res, req);
      
      // Check if object has omap flag - if not, mark omap_complete
      // 只有支持 OMAP 的池才需要根据新取得的对象标志修正进度。
      if (get_parent()->get_pool().supports_omap()) {
        // 对象没有 OMAP 标志时不必再安排读键轮次。
        if (op.obc && !op.obc->obs.oi.is_omap()) {
          op.recovery_progress.omap_complete = true;
          dout(10) << __func__ << ": object " << hoid
                   << " has no omap flag, marking omap_complete" << dendl;
        }
      } else {
        // 不支持 OMAP 的池在创建恢复操作时就应标为完成。
        ceph_assert(op.recovery_progress.omap_complete);
      }
    }
  }
  // 即使本批没有读属性，进入推送前也必须已有属性和上下文。
  ceph_assert(op.xattrs.size());
  ceph_assert(op.obc);

  // 单独保存可选的 OMAP 头，首批推送时再按目标角色分发。
  if (res.omap_header) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    op.omap_header = std::move(res.omap_header);
  }
  // 收到键集合时接管本批内容，空集合也可以是有效回复。
  if (res.omap_entries) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    // 仅非空批次才有新的末键，下轮从严格大于它的位置开始。
    if (!res.omap_entries->empty()) {
      op.recovery_progress.omap_recovered_to = res.omap_entries->rbegin()->first;
    }
    // 按实际返回的键数累计恢复统计。
    op.recovery_info.num_omap_keys += res.omap_entries->size();
    op.omap_entries = std::move(res.omap_entries);
  }
  // 以来源报告的结束标志判定完成，不能由本批条数直接推断。
  if (res.omap_complete) {
    op.recovery_progress.omap_complete = true;
  }

  // 将分片缓冲区移到跨阶段保存的恢复操作中。
  op.returned_data.emplace(std::move(res.buffers_read));
  // 用对齐后的逻辑字节数作为解码及尾部裁剪边界。
  uint64_t aligned_size = ECUtil::align_next(op.obc->obs.oi.size);

  dout(30) << __func__ << " before decode: oid=" << op.hoid << " EC_DEBUG_BUFFERS: "
         << op.returned_data->debug_string(2048, 0)
         << dendl;

  // 补出布局允许省略的零区间后再按缺片需求解码。
  op.returned_data->add_zero_padding_for_decode(req.zeros_for_decode);
  // 恢复读开启零数据去重，后续按稀疏区间提取推送载荷。
  int r = op.returned_data->decode(ec_impl, req.shard_want_to_read, aligned_size, get_parent()->get_dpp(), true);
  // 已通过回包阶段的可解码检查，此处要求实际重建成功。
  ceph_assert(r == 0);

  // Finally, we don't want to write any padding, so truncate the buffer
  // to remove it.
  // 清除对齐边界以外的内容，避免将多读数据推给目标。
  op.returned_data->erase_after_ro_offset(aligned_size);

  dout(20) << __func__ << ": oid=" << op.hoid << dendl;
  dout(30) << __func__ << " after decode: oid=" << op.hoid << " EC_DEBUG_BUFFERS: "
           << op.returned_data->debug_string(2048, 0)
           << dendl;

  // 继续处理读就绪状态，生成的推送暂存在本批消息中。
  continue_recovery_op(op, m);
}


// 将同一批恢复读产生的后续工作汇集到一次派发中。
struct RecoveryReadCompleter : ECCommon::ReadCompleter {
  // 借用维护对象恢复表的后端，逐个对象推进。
  RecoveryReadCompleter(ECCommon::RecoveryBackend &backend)
    : backend(backend) {}

  // 先核对对象仍在恢复，再决定撤销还是重建。
  void finish_single_request(
      const hobject_t &hoid,
      ECCommon::read_result_t &&res,
      ECCommon::read_request_t &req) override {
    // The op may have been cancelled (e.g. by pool-migration cleanup) while its
    // recovery read was in flight; both paths below assume the op still exists.
    // 等待读取期间对象可能已取消，迟到结果不能重新建立恢复状态。
    if (!backend.recovery_ops.contains(hoid)) {
      return;
    }
    // 对象错误码和未清除的来源错误任一存在都要终止本次拉取。
    if (!(res.r == 0 && res.errors.empty())) {
      // 失败只清理当前对象，同批其他对象仍可继续。
      backend._failed_push(hoid, res);
      return;
    }
    // 恢复请求只描述分片目标，不需要组装客户端逻辑区间。
    ceph_assert(req.to_read.size() == 0);
    // 把成功结果交给状态机，收集后续推送但暂不发送。
    backend.handle_recovery_read_complete(
      hoid,
      std::move(res),
      req,
      &rm);
  }

  // 所有对象都已处理后，沿用原读优先级派发。
  void finish(int priority) && override {
    backend.dispatch_recovery_messages(rm, priority);
  }

  // 后端持有跨批次的对象状态。
  ECCommon::RecoveryBackend &backend;
  // 当前完成器只持有本轮新产生的消息和事务。
  RecoveryMessages rm;
};

// 分别派发重建数据、随事务完成发送的回复以及下一轮恢复读。
void ECCommon::RecoveryBackend::dispatch_recovery_messages(
  RecoveryMessages &m, int priority) {
  // 按目标分片合并多个对象的推送，移交后逐项移出待发集合。
  for (map<pg_shard_t, vector<PushOp>>::iterator i = m.pushes.begin();
       i != m.pushes.end();
       m.pushes.erase(i++)) {
    // 每个收件人收到一条带恢复优先级的消息。
    MOSDPGPush *msg = new MOSDPGPush();
    msg->set_priority(priority);
    // 用当前映射和最近一次重新建立 PG 对等关系的版本限定消息有效期。
    msg->map_epoch = get_parent()->pgb_get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    // 记录发送端，并用目标实际编号定位接收分片。
    msg->from = get_parent()->whoami_shard();
    msg->pgid = spg_t(get_parent()->get_info().pgid.pgid, i->first.shard);
    // 交换整批载荷后才可按实际内容计算调度成本。
    msg->pushes.swap(i->second);
    msg->compute_cost(cct);
    // 把主端的修复标志带给副本，用于接收端修复计数。
    msg->is_repair = get_parent()->pg_is_repair();
    // 发出推送后仍由各对象的等待集合跟踪回复。
    get_parent()->send_message_osd_cluster(i->first.osd, msg, msg->map_epoch);
  }
  // 回复先按目的 OSD 暂存，不能早于本地恢复事务完成。
  std::map<int, MOSDPGPushReply*> replies;
  // 将同一接收分片的一批对象确认打包。
  for (map<pg_shard_t, vector<PushReplyOp>>::iterator i =
         m.push_replies.begin();
       i != m.push_replies.end();
       m.push_replies.erase(i++)) {
    MOSDPGPushReply *msg = new MOSDPGPushReply();
    msg->set_priority(priority);
    // 回复也携带映射和重置边界，来源用于主端核销等待项。
    msg->map_epoch = get_parent()->pgb_get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    msg->from = get_parent()->whoami_shard();
    msg->pgid = spg_t(get_parent()->get_info().pgid.pgid, i->first.shard);
    // 交出对象确认列表后计算回复成本。
    msg->replies.swap(i->second);
    msg->compute_cost(cct);
    // 保存目的 OSD 与消息的对应关系，交由后端安排发送。
    replies.insert(std::pair(i->first.osd, msg));
  }

  // 只有接收了推送并生成回复时才走本地事务提交路径。
  if (!replies.empty()) {
    dout(20) << __func__ << " recovery_transactions=";
    Formatter *f = Formatter::create("json");
    f->open_object_section("t");
    m.t.dump(f);
    f->close_section();
    f->flush(*_dout);
    delete f;
    *_dout << dendl;
    // 经典后端把回复挂到事务完成回调，Crimson 在协程中等事务完成后再处理回复。
    commit_txn_send_replies(std::move(m.t), std::move(replies));
  }

  // 本轮没有新的拉取计划时无需创建读事务。
  if (m.recovery_reads.empty())
    return;
  // 禁用冗余读并允许恢复来源，整批结果交给恢复完成器。
  read_pipeline.start_read_op(
    priority,
    m.recovery_reads,
    false,
    true,
    std::make_unique<RecoveryReadCompleter>(*this));
}

// 推进单个对象，直到需要等待分片读、推送确认或已完成清理。
void ECCommon::RecoveryBackend::continue_recovery_op(
  RecoveryBackend::RecoveryOp &op,
  RecoveryMessages *m) {
  dout(10) << __func__ << ": continuing " << op << dendl;
  using RecoveryOp = RecoveryBackend::RecoveryOp;
  // 同一次调用可跨过无需异步等待的阶段。
  while (1) {
    switch (op.state) {
    case RecoveryOp::IDLE: {
      // 空闲状态只用于仍有数据或 OMAP 未恢复的对象。
      ceph_assert(!op.recovery_progress.data_complete
                  || !op.recovery_progress.omap_complete);
      ECUtil::shard_extent_set_t want(sinfo.get_k_plus_m());

      // 先进入等待读取的状态，无需实际读取时也沿用读完成路径。
      op.state = RecoveryOp::READING;

      /* When beginning recovery, the OI may not be known. As such the object
       * size is not known. For the first read, attempt to read the default
       * size.  If this is larger than the object sizes, then the OSD will
       * return truncated reads.  If the object size is known, then attempt
       * correctly sized reads.
       */
      // 本轮预算按完整条带向上取整，数据先用，余量分给键值。
      uint64_t available = get_recovery_chunk_size();
      uint64_t read_size = available;
      // 已有当前对象信息时才可按真实大小收紧默认读长度。
      if (op.obc_current) {
        uint64_t aligned_size = ECUtil::align_next(op.obc->obs.oi.size);
        uint64_t read_to_end = 0;

        // 游标可能已越过末尾，先比较再做无符号减法。
        if (aligned_size > op.recovery_progress.data_recovered_to) {
          read_to_end = aligned_size - op.recovery_progress.data_recovered_to;
        }

        // 剩余数据不足一批时缩短读取，纯 OMAP 轮次可为零。
        if (read_to_end < read_size) {
          read_size = read_to_end;
        }
      }
      // 从逻辑游标投影到数据片和校验片的片内区间。
      sinfo.ro_range_to_shard_extent_set_with_parity(
        op.recovery_progress.data_recovered_to, read_size, want);

      // 此处推进的是计划读取的逻辑字节数，目标尚未确认写入。
      op.recovery_progress.data_recovered_to += read_size;
      // 余下字节预算随 OMAP 续读请求传递。
      available -= read_size;

      // 将跨区缺失副本折叠到需要重建的相对分片位置。
      shard_id_set missing_for_read = sinfo.zones_or(op.missing_on_shards);

      // We only need to recover shards that are missing.
      // 去掉无需恢复的输出片，实际输入片稍后由解码插件选择。
      for (auto shard : shard_id_set::difference(sinfo.get_all_shards(), missing_for_read)) {
        want.erase(shard);
      }

      // 首批已有可信上下文时复用其属性缓存。
      if (op.recovery_progress.first && op.obc_current) {
        op.xattrs = op.obc->attr_cache;
      }

      // 经典后端在上下文非当前时取属性，另一分支检查缓存是否缺少对象信息。
      const auto want_attrs = (
#ifdef WITH_CRIMSON
        op.recovery_progress.first && op.xattrs.count(OI_ATTR) == 0
#else
        op.recovery_progress.first && !op.obc_current
#endif
      ) ? WantAttrs::Yes : WantAttrs::No;
      // 只在首批且 OMAP 未完成时索取头。
      const auto want_omap_header = (op.recovery_progress.first && !op.recovery_progress.omap_complete)
                                      ? WantOmapHeader::Yes
                                      : WantOmapHeader::No;
      // 取头前核对池能力与恢复进度一致。
      if (want_omap_header == WantOmapHeader::Yes) {
        ceph_assert(get_parent()->get_pool().supports_omap());
      }
      // 只要键尚未读完就继续请求，数据读完也可能需要多轮。
      const auto want_omap_keys = !op.recovery_progress.omap_complete
                                    ? WantOmapKeys::Yes
                                    : WantOmapKeys::No;
      // 续读键同样要求池具备 OMAP 能力。
      if (want_omap_keys == WantOmapKeys::Yes) {
        ceph_assert(get_parent()->get_pool().supports_omap());
      }
      // 选源掩码需要对象总长度，未知时暂用一批的大小估算。
      const auto chunk_size = op.obc_current ? op.obc->obs.oi.size : get_recovery_chunk_size();
      // 按分片创建请求，携带上批末键和本轮剩余预算。
      read_request_t read_request(
        std::move(want),
        want_attrs,
        want_omap_header,
        want_omap_keys,
        op.recovery_progress.omap_recovered_to,
        available,
        chunk_size
      );

      // 恢复允许使用非 acting 来源，但不额外发冗余请求。
      int r = read_pipeline.get_min_avail_to_read_shards(
        op.hoid, true, false, read_request);

      // 选源失败只允许出现在后续批次，首批失败会触发断言。
      if (r != 0) {
        // we must have lost a recovery source
        ceph_assert(!op.recovery_progress.first);
        dout(10) << __func__ << ": canceling recovery op for obj " << op.hoid
                 << dendl;
        // in crimson
        // 先通知 PG 取消拉取，再删除当前状态并停止使用其引用。
        get_parent()->cancel_pull(op.hoid);
        recovery_ops.erase(op.hoid);
        return;
      }
      // 即使数据输入已经足够，也要单独确保有可用的 OMAP 来源。
      int r2 = read_pipeline.ensure_primary_shard_for_omap(
        op.hoid, read_request, true, {});
      // 找不到元数据来源时取消本次恢复，不能仅推送数据冒充完成。
      if (r2 != 0) {
        get_parent()->cancel_pull(op.hoid);
        recovery_ops.erase(op.hoid);
        return;
      }
      // 无子读可发时必须已有上下文，不能等待不会到来的回复。
      if (read_request.shard_reads.empty()) {
        ceph_assert(op.obc);
        /* This can happen for several reasons
         * - A zero-sized object.
         * - The missing shards have no data.
         * - The previous recovery did not need the last data shard. In this
         *   case, data_recovered_to may indicate that the last shard still
         *   needs recovery, when it does not.
         * We can just skip the read and fall through below.
         */
        dout(10) << __func__ << " No reads required " << op << dendl;
        // Create an empty read result and fall through.
        // 用空分片映射表示本批无数据，直接进入构造推送的阶段。
        op.returned_data.emplace(&sinfo);
      } else {
        // 登记本对象的恢复读，待整批派发并回包后再从读取状态继续。
        m->recovery_read(
          op.hoid,
          read_request);
        dout(10) << __func__ << ": IDLE return " << op << dendl;
        // 本次调用在这里暂停，统一派发后由恢复读完成器接续。
        return;
      }
    }
      [[fallthrough]];
    // 读结果已备齐，按实际缺失位置分别组装本轮推送。
    case RecoveryOp::READING: {
      // read completed, start write
      // 首批要发送属性，空数据对象也必须有有效的结果容器。
      ceph_assert(op.xattrs.size());
      ceph_assert(op.returned_data);
      dout(20) << __func__ << ": returned_data=" << op.returned_data << dendl;
      // 切换为等待推送确认，先复制进度以保留本批是否首次的信息。
      op.state = RecoveryOp::WRITING;
      ObjectRecoveryProgress after_progress = op.recovery_progress;
      after_progress.first = false;
      // 计划游标达到或越过真实对象末尾时标记数据完成。
      if (after_progress.data_recovered_to >= op.obc->obs.oi.size) {
        after_progress.data_complete = true;
      }

      // 即使各区需要相同的编码内容，每个实际目标仍要单独确认。
      for (auto &&pg_shard: op.missing_on) {
        // 按目标追加一条对象推送，稍后与其他对象合并发送。
        m->pushes[pg_shard].push_back(PushOp());
        PushOp &pop = m->pushes[pg_shard].back();
        pop.soid = op.hoid;
        // For multi-zone EC, convert absolute shard to relative shard (shard % (k+m))
        // 由相对分片号查版本，局部写可能使不同片的版本不同。
        shard_id_t rel_shard = sinfo.get_rel_shard(pg_shard.shard);
        pop.version = op.recovery_info.oi.get_version_for_shard(rel_shard);

        // 提取紧凑数据及对应片内区间，接收端按区间还原稀疏布局。
        op.returned_data->get_sparse_buffer(rel_shard, pop.data, pop.data_included);
        // 推送数据字节数必须与区间总长度一致。
        ceph_assert(pop.data.length() == pop.data_included.size());
        if (is_cross_zone(get_parent(), sinfo, pg_shard)) {
          get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_recovery_push_ops);
          get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_recovery_push_bytes,
                                          pop.data.length());
          op.cross_zone_recovery_push_dispatch_time[pg_shard] = ceph_clock_now();
        }
        dout(10) << __func__ << ": pop shard=" << pg_shard
                 << ", oid=" << pop.soid
                 << ", before_progress=" << op.recovery_progress
		 << ", after_progress=" << after_progress
		 << ", pop.data.length()=" << pop.data.length()
                 << ", pop.data_included=" << pop.data_included
		 << ", size=" << op.obc->obs.oi.size << dendl;

        // 只在首批构造目标的对象属性和可选头。
        if (op.recovery_progress.first) {
          // 不具备主分片资格的目标仅需对象信息属性。
          if (sinfo.is_nonprimary_shard(pg_shard.shard)) {
            // 分片版本与对象版本一致时直接复用编码好的属性。
            if (pop.version == op.recovery_info.oi.version) {
              dout(10) << __func__ << ": copy OI attr only" << dendl;
              pop.attrset[OI_ATTR] = op.xattrs[OI_ATTR];
            } else {
              // We are recovering a partial write - make sure we push the correct
              // version in the OI or a scrub error will occur.
              // 局部写留下较早的分片版本时，复制对象信息再改写版本。
              object_info_t oi(op.recovery_info.oi);
              oi.version = pop.version;
              // 只保留早于该片版本的例外记录。
              std::erase_if(oi.shard_versions,
                [&oi](const auto& kv) { return kv.second >= oi.version; });
              dout(10) << __func__ << ": partial write OI attr: oi=" << oi << dendl;
              bufferlist bl;
              // 按 OSD 特性重新编码，避免向该片发送较新的对象版本。
              oi.encode(bl, get_osdmap()->get_features(
                CEPH_ENTITY_TYPE_OSD, nullptr));
              pop.attrset[OI_ATTR] = bl;
            }
          } else {
            dout(10) << __func__ << ": push all attrs (not nonprimary)" << dendl;
            // 具备主分片资格的目标接收完整属性和可选的 OMAP 头。
            pop.attrset = op.xattrs;
            // 已取得头时才随首批推送，空头也可有效。
            if (op.omap_header) {
              ceph_assert(get_parent()->get_pool().supports_omap());
              pop.omap_header = *(op.omap_header);
            }
          }

          // Following an upgrade, or turning of overwrites, we can take this
          // opportunity to clean up hinfo.
          // 从恢复属性中移除旧布局的哈希信息，避免继续传播。
          if (pop.attrset.contains(ECUtil::get_hinfo_key())) {
            pop.attrset.erase(ECUtil::get_hinfo_key());
          }
        }
        // 键值可以跨批次，仅发往保存 OMAP 的目标。
        if (!sinfo.is_nonprimary_shard(pg_shard.shard) && op.omap_entries) {
          ceph_assert(get_parent()->get_pool().supports_omap());
          pop.omap_entries = *(op.omap_entries);
        }
        // 携带恢复信息和前后进度，让接收方区分首次、续写和末批。
        pop.recovery_info = op.recovery_info;
        pop.before_progress = op.recovery_progress;
        pop.after_progress = after_progress;
        // 本机主分片走本地恢复通知，其余目标交给对端恢复跟踪。
        if (pg_shard != get_parent()->primary_shard()) {
          // already in crimson -- junction point with PeeringState
          // 向 PG 登记即将恢复该对象的对端。
          get_parent()->begin_peer_recover(
            pg_shard,
            op.hoid);
        }
      }
      // 各推送已取得自身载荷，释放本轮解码结果。
      op.returned_data.reset();
      // 保存本批所有待确认的实际目标，下一次推进由回复触发。
      op.waiting_on_pushes = op.missing_on;
      // 先记录本批结束位置，等全部确认后才可据此开始下一批。
      op.recovery_progress = after_progress;
      dout(10) << __func__ << ": READING return " << op << dendl;
      return;
    }
    // 每次收到一个目标的确认都会重新检查这一阶段。
    case RecoveryOp::WRITING: {
      // 等待集合清空才允许推进，避免不同批次的确认混在一起。
      if (op.waiting_on_pushes.empty()) {
        // 数据和 OMAP 必须同时结束，单独完成一项还需续传。
        if (op.recovery_progress.data_complete &&
            op.recovery_progress.omap_complete) {
          // 在通知上层前标为完成，防止再次进入正常读写阶段。
          op.state = RecoveryOp::COMPLETE;
          // 逐个结束对端的对象恢复跟踪。
          for (set<pg_shard_t>::iterator i = op.missing_on.begin();
               i != op.missing_on.end();
               ++i) {
            // 主分片的本地恢复已经由接收推送路径处理。
            if (*i != get_parent()->primary_shard()) {
              dout(10) << __func__ << ": on_peer_recover on " << *i
		       << ", obj " << op.hoid << dendl;
              // 将对象版本和恢复信息交回 PG 更新该对端状态。
              get_parent()->on_peer_recover(
                *i,
                op.hoid,
                op.recovery_info);
            }
          }
          // 按对象汇总逻辑字节数和键数，不按推送目标倍增。
          object_stat_sum_t stat;
          stat.num_bytes_recovered = op.recovery_info.size;
          stat.num_keys_recovered = op.recovery_info.num_omap_keys;
          stat.num_objects_recovered = 1;
          // TODO: not in crimson yet
          // 修复模式还需把这个对象计入已修复数量。
          if (get_parent()->pg_is_repair())
            stat.num_objects_repaired = 1;
          // pg_recovery.cc in crimson has it
          // 全部目标确认末批后才通知 PG 整个对象已恢复。
          get_parent()->on_global_recover(op.hoid, stat, false);
          dout(10) << __func__ << ": WRITING return " << op << dendl;
          // 通知结束后删除当前对象的恢复状态，不能再使用 op 引用。
          recovery_ops.erase(op.hoid);
          return;
        } else {
          // 还有数据或键未完成，沿用当前游标立即规划下一批。
          op.state = RecoveryOp::IDLE;
          dout(10) << __func__ << ": WRITING continue " << op << dendl;
          continue;
        }
      }
      // 仍有目标未确认，保留写入状态等待下一次回复。
      return;
    }
    // should never be called once complete
    // 终态对象应已从表中删除，再次驱动属于非法状态。
    case RecoveryOp::COMPLETE:
    default: {
      ceph_abort();
    };
    }
  }
}

// 构造待启动的对象恢复操作，由调用方登记后再驱动状态机。
ECCommon::RecoveryBackend::RecoveryOp
ECCommon::RecoveryBackend::recover_object(
  const hobject_t &hoid,
  eversion_t v,
  ObjectContextRef head,
  ObjectContextRef obc) {
  RecoveryOp op;
  // 保存本次恢复的对象和目标版本，失败通知也要使用该版本。
  op.v = v;
  op.hoid = hoid;
  op.obc = obc;
  // crimson passes the primary's obc even when the primary is missing the
  // object. See: https://tracker.ceph.com/issues/84620
  // 持有上下文仍可能本地缺失，只有对象不缺时才信任其内容。
  op.obc_current = obc && !get_parent()->is_missing_object(hoid);
  op.recovery_info.soid = hoid;
  op.recovery_info.version = v;
  // 已知当前版本时提前填入逻辑大小和各片版本信息。
  if (op.obc_current) {
    op.recovery_info.size = obc->obs.oi.size;
    op.recovery_info.oi = obc->obs.oi;
  }
  // 快照对象还需要快照集合来解释克隆关系。
  if (hoid.is_snap()) {
    // 优先从其自身上下文取得快照集合。
    if (obc) {
      ceph_assert(obc->ssc);
      op.recovery_info.ss = obc->ssc->snapset;
    } else if (head) {
      // 克隆上下文缺失时改从头对象取得。
      ceph_assert(head->ssc);
      op.recovery_info.ss = head->ssc->snapset;
    } else {
      // 两处都没有上下文就无法为快照构造恢复信息。
      ceph_abort_msg("neither obc nor head set for a snap object");
    }
  }
  // 分别记录是否存在脏 OMAP，以及是否有承载 OMAP 的目标缺失。
  bool omap_dirty_in_missing = false;
  bool omap_shard_missing = false;
  // 遍历所有可能接收恢复写的成员，逐个查询该对象。
  for (set<pg_shard_t>::const_iterator i =
         get_parent()->get_acting_recovery_backfill_shards().begin();
       i != get_parent()->get_acting_recovery_backfill_shards().end();
       ++i) {
    dout(10) << "checking " << *i << dendl;
    // 缺失状态按实际成员区分，同一相对编号的副本可有不同状态。
    const auto& missing = get_parent()->get_shard_missing(*i);
    if (auto it = missing.get_items().find(hoid);
          it != missing.get_items().end()) {
      // 同时保留消息目标和实际分片号集合，后者供跨区折叠使用。
      op.missing_on.insert(*i);
      op.missing_on_shards.insert(i->shard);
      // 只有支持 OMAP 的池才需从缺失记录推断键值恢复需求。
      if (get_parent()->get_pool().supports_omap()) {
        // 任一目标标记 OMAP 脏都会要求检查键值。
        if (it->second.clean_regions.omap_is_dirty()) {
          omap_dirty_in_missing = true;
        }
        // 能担任主分片的目标缺失也会触发 OMAP 恢复。
        if (!sinfo.is_nonprimary_shard(i->shard)) {
          omap_shard_missing = true;
        }
      }
    }
  }
  // 不支持 OMAP 时直接满足这一项完成条件。
  if (!get_parent()->get_pool().supports_omap()) {
    op.recovery_progress.omap_complete = true;
  } else {
    // 当前对象信息未知时先保留读取需求，首批属性可修正它。
    if (!op.obc_current) {
      op.recovery_progress.omap_complete = false;
    } else {
      // 仅当对象无标志、无脏记录且无承载分片缺失时跳过 OMAP。
      op.recovery_progress.omap_complete = !(
        op.recovery_info.oi.is_omap()
        || omap_dirty_in_missing
        || omap_shard_missing
      );
    }
    // 校验未完成的 OMAP 工作确实能由该池执行。
    if (!op.recovery_progress.omap_complete) {
      ceph_assert(get_parent()->get_pool().supports_omap());
    }
  }
  dout(10) << __func__ << ": built op " << op << dendl;
  return op;
}

// 从上下文缓存的编码属性取出对象信息，供写计划查询旧状态。
std::optional<object_info_t> ECCommon::get_object_info_from_obc(
    ObjectContextRef &obc) {
  std::optional<object_info_t> ret;

  auto attr_cache = obc->attr_cache;
  // 未缓存对象信息时返回空值，交由调用方决定旧大小。
  if (!attr_cache.contains(OI_ATTR))
    return ret;

  // 直接解码缓存中的对象信息属性，无需额外访问存储。
  ret.emplace(attr_cache.at(OI_ATTR));
  return ret;
}

// 按事务的对象依赖顺序生成各对象的读写和缓存计划。
ECTransaction::WritePlan ECCommon::get_write_plan(
  const ECUtil::stripe_info_t &sinfo,
  PGTransaction &t,
  ECCommon::ReadPipeline &read_pipeline,
  ECCommon::RMWPipeline &rmw_pipeline,
  DoutPrefixProvider *dpp) {
  // 逐对象累加计划，下面只在发现旧数据需求时将读标志设为真。
  ECTransaction::WritePlan plans;
  // 保存对象上下文引用，遍历中还要查找源对象。
  auto obc_map = t.obc_map;
  // 使用事务提供的创建顺序遍历，按对象追加计划。
  t.safe_create_traverse(
    [&](std::pair<const hobject_t, PGTransaction::ObjectOperation> &i) {
      const auto &[oid, inner_op] = i;
      // 取出目标上下文中的对象信息，旧大小另从缓存状态确定。
      auto &obc = obc_map.at(oid);
      object_info_t oi = obc->obs.oi;
      std::optional<object_info_t> soi;

      hobject_t source;
      // 有源对象的操作才考虑附带源对象信息。
      if (inner_op.has_source(&source)) {
        // 重命名跳过源属性解码，其余带源操作读取缓存中的对象信息。
        if (!inner_op.is_rename()) {
          soi = get_object_info_from_obc(obc_map.at(source));
        }
      }

      // 缺少旧对象信息或先删除再创建时，未命中区间缓存的旧长度从零算起。
      uint64_t old_object_size = 0;
      bool object_in_cache = false;
      // 命中区间缓存时，前序写可能已改变后续读应看到的对象长度。
      if (rmw_pipeline.extent_cache.contains_object(oid)) {
        /* We have a valid extent cache for this object. If we need to read, we
         * need to behave as if the object is already the size projected by the
         * extent cache, or we may not read enough data.
         */
        // 采用前序写预计产生的字节数，避免按较短的旧长度漏读。
        old_object_size = rmw_pipeline.extent_cache.get_projected_size(oid);
        object_in_cache = true;
      } else {
        // 未命中区间缓存时回查编码属性里的旧版本。
        std::optional<object_info_t> old_oi = get_object_info_from_obc(obc);
        // 先删除会切断对原有数据的依赖，即使有旧属性也不沿用其长度。
        if (old_oi && !inner_op.delete_first) {
          old_object_size = old_oi->size;
        }
      }

      // 分别取得可供读取旧数据和可接收写入的相对分片集合。
      auto [readable_shards, writable_shards] =
        read_pipeline.get_readable_writable_shard_id_sets();
      // 结合布局、旧大小、源和目标信息以及写模式计算单对象计划。
      ECTransaction::WritePlanObj plan(oid, inner_op, sinfo, readable_shards,
                                       writable_shards,
                                       object_in_cache, old_object_size,
                                       oi, soi,
                                       rmw_pipeline.ec_pdw_write_mode);

      // 任一对象需要读取旧区间时置位整笔事务的读需求。
      if (plan.to_read) plans.want_read = true;
      // 保持遍历顺序，后续缓存准备按同一顺序接管各计划。
      plans.plans.emplace_back(std::move(plan));
  });
  ldpp_dout(dpp, 20) << __func__ << " plans=" << plans << dendl;
  return plans;
}


END_IGNORE_DEPRECATED
