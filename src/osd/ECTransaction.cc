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
#include <map>
#include <sstream>
#include <vector>

#include "ECTransaction.h"
#include "ECUtil.h"
#include "os/ObjectStore.h"
#include "common/inline_variant.h"
#include "PGLog.h"

#ifndef WITH_CRIMSON
#include "osd/osd_internal_types.h"
#else
#include "crimson/osd/object_context.h"
#endif

using std::less;
using std::make_pair;
using std::map;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::ErasureCodeInterfaceRef;

void debug(const hobject_t &oid, const std::string &str,
           const ECUtil::shard_extent_map_t &map, DoutPrefixProvider *dpp) {
  ldpp_dout(dpp, 20)
    << " generate_transactions: " << "oid: " << oid << " " << str << " " << map << dendl;
  ldpp_dout(dpp, 30)
    << "EC_DEBUG_BUFFERS: " << map.debug_string(2048, 0) << dendl;
}

// 按写计划生成校验内容，并把每个可发送分片的写操作排入事务。
void ECTransaction::Generate::encode_and_write() {
  ldpp_dout(dpp, 20)<< __func__ << dendl;

  // For PDW, we already have necessary parity buffers.
  // 常规编码需要预留校验输出，差量路径会使用读回的旧校验。
  if (!plan.do_parity_delta_write) {
    // 根据数据区间补出相应的校验缓冲区。
    to_write.insert_parity_buffers();
  }

  // If partial writes are not supported, pad out to_write to a full stripe.
  // 插件不支持局部写时，编码前必须补齐整条带输入。
  if (!sinfo.supports_partial_writes()) {
    // 遍历计划覆盖的分片，只给数据部分填零。
    for (auto &&[shard, eset]: plan.will_write) {
      // 先还原原始编号，编号达到数据片数的分片由编码器生成。
      if (sinfo.get_raw_shard(shard) >= sinfo.get_k()) {
        continue;
      }

      // 每段只补缺失字节，保留已读和新写的数据。
      for (auto [off, len]: eset) {
        to_write.zero_pad(shard, off, len);
      }
    }
  }

  int r = 0;
  // 差量路径需要同时保留修改前后的两个视图。
  if (plan.do_parity_delta_write) {
    /* For parity delta writes, we remove any unwanted writes before calculating
     * the parity.
     */
    // 先把旧视图缺失的计划区间按零处理。
    read_sem->zero_pad(plan.will_write);
    // 新视图未覆盖的位置沿用旧值，使未改动字节的差量为零。
    to_write.pad_with_other(plan.will_write, *read_sem);
    // 将新旧数据差异作用到原校验上。
    r = to_write.encode_parity_delta(ec_impl, *read_sem, dpp);
  } else {
    // 常规路径从已经拼好的数据直接计算校验。
    r = to_write.encode(ec_impl, dpp);
  }
  // 编码失败违反生成阶段的前提，不能继续排入部分结果。
  ceph_assert(r == 0);
  // Remove any unnecessary writes.
  //to_write = to_write.intersect(plan.will_write);

  debug(oid, "parity", to_write, dpp);
  ldpp_dout(dpp, 20) << __func__ << ": " << oid
	             << " plan " << plan
	             << dendl;

  // 最终写入范围由计划限定，编码工作区可能还含其他数据。
  for (auto &&[shard, to_write_eset]: plan.will_write) {
    /* Zero pad, even if we are not writing.  The extent cache requires that
     * all shards are fully populated with write data, even if the OSDs are
     * down. This is not a fundamental requirement of the cache, but dealing
     * with implied zeros due to incomplete writes is both difficult and
     * removes a level of protection against bugs.
     */
    // 即使没有目的事务也补齐各段，缓存仍需要完整的写入视图。
    for (auto &&[offset, len]: to_write_eset) {
      to_write.zero_pad(shard, offset, len);
    }

    // 只有存在分片事务时才生成实际存储操作。
    if (transactions.contains(shard)) {
      auto &t = transactions.at(shard);
      // 这里直接比较首段分片偏移与旧逻辑长度，满足时附加顺序追加提示。
      if (to_write_eset.begin().get_start() >= plan.orig_size) {
        // 不指定预期大小，只向存储层提示访问模式。
        t.set_alloc_hint(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(oid, ghobject_t::NO_GEN, shard),
          0, 0,
          CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_WRITE |
          CEPH_OSD_ALLOC_HINT_FLAG_APPEND_ONLY);
      }

      // 逐段按计划偏移取数据，避免把编码所需的额外旧数据写回。
      for (auto &&[offset, len]: to_write_eset) {
        buffer::list bl;
        // 提取指定分片的连续字节范围。
        to_write.get_buffer(shard, offset, len, bl);
        // 按实际缓冲区长度排入写操作，待后端统一分发。
        t.write(coll_t(spg_t(pgid, shard)),
                ghobject_t(oid, ghobject_t::NO_GEN, shard),
                offset, bl.length(), bl, fadvise_flags);
      }
    }
  }
}

// 从对象逻辑更新推导各分片的预读、写入及校验计算方式。
ECTransaction::WritePlanObj::WritePlanObj(
    const hobject_t &hoid,
    const PGTransaction::ObjectOperation &op,
    const ECUtil::stripe_info_t &sinfo,
    const shard_id_set readable_shards,
    const shard_id_set writable_shards,
    const bool object_in_cache,
    uint64_t orig_size,
    const std::optional<object_info_t> &oi,
    const std::optional<object_info_t> &soi,
    unsigned pdw_write_mode
  ) :
  hoid(hoid),
  // 计划索引覆盖全部数据片和校验片。
  will_write(sinfo.get_k_plus_m()),
  orig_size(orig_size), // On-disk object sizes are rounded up to the next page.
  // 克隆采用源对象大小，其余取目标信息，两者都没有时按零计算。
  projected_size(soi?soi->size:(oi?oi->size:0))
{
  // 先保留原始逻辑区间，才能区分整页覆盖和局部修改。
  extent_set unaligned_ro_writes;
  hobject_t source;
  /* Certain transactions mean that the cache is invalid:
   * 1. Clone operations invalidate the *target*
   * 2. ALL delete operations (do NOT use is_delete() here!!!)
   * 3. Truncates that reduce size.
   */
  // 克隆或改名目标、先删后写及缩短对象都会使原缓存失效。
  invalidates_cache = op.has_source(&source) || op.delete_first || (op.truncate && op.truncate->first < orig_size);

  // 将写入和置零统一提取为逻辑字节区间。
  op.buffer_updates.to_interval_set(unaligned_ro_writes);

  /* Calculate any non-aligned pages. These need to be read and written */
  // 对副本向外对齐，保留原范围用于求差。
  extent_set aligned_ro_writes(unaligned_ro_writes);
  // 将逻辑写范围向外扩到四千零九十六字节的页边界。
  aligned_ro_writes.align(EC_ALIGN_SIZE);
  extent_set partial_page_ro_writes(aligned_ro_writes);
  // 对齐后多出的字节没有新值，必须从旧页保留。
  partial_page_ro_writes.subtract(unaligned_ro_writes);
  // 将这些缺口扩回整页，形成局部写需要补读的页集合。
  partial_page_ro_writes.align(EC_ALIGN_SIZE);

  // 汇总各数据片触及的分片内偏移，供校验和常规预读复用。
  extent_set write_superset;
  // 同时求出每片实际覆盖范围和跨片区间并集。
  for (auto &&[off, len] : unaligned_ro_writes) {
    sinfo.ro_range_to_shard_extent_set_with_superset(
      off, len, will_write, write_superset);
  }
  // 校验覆盖范围也要按编码页对齐。
  write_superset.align(EC_ALIGN_SIZE);

  // 取布局中的校验片与当前可写分片的交集。
  shard_id_set writable_parity_shards = shard_id_set::intersection(sinfo.get_parity_shards(), writable_shards);
  // 没有数据修改时跳过编码读集规划，后面仍需单独检查截断。
  if (write_superset.size() > 0) {
    // 每个可写校验片都要覆盖任一数据片发生变化的位置。
    for (auto shard : writable_parity_shards) {
      will_write[shard].insert(write_superset);
    }

    // 常规读集和旧对象有效范围分开计算，最后求交。
    ECUtil::shard_extent_set_t reads(sinfo.get_k_plus_m());
    ECUtil::shard_extent_set_t read_mask(sinfo.get_k_plus_m());

    // 不能局部写的布局以整块为单位重建条带。
    if (!sinfo.supports_partial_writes()) {
      // 将相同的偏移并集扩到全部分片。
      for (shard_id_t shard; shard < sinfo.get_k_plus_m(); ++shard) {
        will_write[shard].insert(write_superset);
      }
      // 按分片块大小向外对齐，使同一条带的各片一起更新。
      will_write.align(sinfo.get_chunk_size());
      // 先按完整写范围准备旧数据，再排除旧对象之外的条带。
      reads = will_write;
      // 旧长度向上取到条带边界，包含原来补齐的尾部。
      sinfo.ro_size_to_read_mask(sinfo.ro_offset_to_next_stripe_ro_offset(orig_size), read_mask);
      // 仅保留旧布局可能提供的数据。
      reads.intersection_of(read_mask);
      // 整条带编码不走差量校验。
      do_parity_delta_write = false;
    } else {
      // 支持局部写时按页对齐，不强制扩到整个分片块。
      will_write.align(EC_ALIGN_SIZE);
      // 差量方案要读取被改写的数据及对应旧校验。
      ECUtil::shard_extent_set_t pdw_reads(will_write);

      // 用旧逻辑长度限定常规预读，越过旧尾部的空洞无需读取。
      sinfo.ro_size_to_read_mask(ECUtil::align_next(orig_size), read_mask);

      /* Next we need to add the reads required for a conventional write */
      // 常规重算需要同一校验位置上各数据片未被替换的内容。
      for (auto shard : sinfo.get_data_shards()) {
        reads[shard].insert(write_superset);
        // 已被新写覆盖的页先从常规读集中扣除。
        if (will_write.contains(shard)) {
          reads[shard].subtract(will_write.at(shard));
        }
        // 该片无需读时移除空节点，避免参与后续分片数比较。
        if (reads[shard].empty()) {
          reads.erase(shard);
        }
      }

      /* We now need to add in the partial page ro writes. This is not particularly
       * efficient as the are many divs in here, but non-4k aligned writes are
       * not very efficient anyway
       */
      // 局部覆盖的页仍含有效旧字节，必须补回常规读集。
      for (auto &&[off, len] : partial_page_ro_writes) {
        // 将对象页偏移重新映射到对应数据分片。
        sinfo.ro_range_to_shard_extent_set(
          off, len, reads);
      }

      // 只取与原对象有效页相交的部分。
      reads.intersection_of(read_mask);

      /* Here we decide if we want to do a conventional write or a parity delta write. */
      // 仅在支持差量、未命中缓存、等长、有常规预读且无截断时比较方案。
      if (sinfo.supports_parity_delta_writes() && !object_in_cache &&
          orig_size == projected_size && !reads.empty() && !op.truncate) {

        // 比较的是需要访问的分片数量，同片多个区间只计一次。
        shard_id_set read_shards = reads.get_shard_id_set();
        shard_id_set pdw_read_shards = pdw_reads.get_shard_id_set();

        // 非零配置直接指定策略，仍受外层资格条件限制。
        if (pdw_write_mode != 0) {
          // 仅模式二强制启用差量，其余非零模式走常规编码。
          do_parity_delta_write = (pdw_write_mode == 2);
        // 自动模式下，差量读片数达到数据片数就不再优先。
        } else if (pdw_read_shards.size() >= sinfo.get_k()) {
          // Even if recovery required for a convention RMW, PDW is not more
          // efficient.
          do_parity_delta_write = false;
        // 差量输入中有不可读分片时避免为旧校验再做重建。
        } else if (!shard_id_set::difference(pdw_read_shards, readable_shards).empty()) {
          // Some kind of reconstruct would be needed for PDW, so don't bother.
          do_parity_delta_write = false;
        // 只有常规方案需要重建时，改用可直接取得的差量输入。
        } else if (!shard_id_set::difference(read_shards, readable_shards).empty()) {
          // Some kind of reconstruct is needed for conventional, but NOT for PDW!
          do_parity_delta_write = true;
        } else {
          /* Everything we need for both is available, opt for whichever is fewer
           * reads. Choose PDW in a tie as it's slightly more performant at random I/O.
           */
          // 两者都可直接读取时取分片较少的一方，平局选差量。
          do_parity_delta_write = pdw_read_shards.size() <= read_shards.size();
        }

        // 选定差量后移交其读集，并防止后面被常规读集覆盖。
        if (do_parity_delta_write) {
          to_read = std::move(pdw_reads);
          reads.clear(); // So we don't stash it at the end.
        }
      }

      /* NOTE: We intentionally leave un-writable shards in the write plan.  As
       * it is actually less efficient to take them out:- PDWs still need to
       * compute the deltas and conventional writes still need to calculate the
       * parity. The transaction will be dropped by generate_transactions.
       */
    }

    /* If the read is not empty AND the object is not going tbe deleted as
     * part of the op, then record that we need to do the reads.  Potentially
     * some performance could be gained by not calculating reads at all if
     * delete_first is set, but this is not a performance-critical code path.
     */
    // 先删除旧对象时无需保留它的内容，其余按需登记常规预读。
    if (!reads.empty() && !op.delete_first) {
      to_read = std::move(reads);
    }
  }

  /* Plan for truncates. A truncate can reduce a stripe to a partial stripe.
   * This means we must update the parity buffers.  To do this, we must
   * read the existing data on the partial stripe.
   */
  // 多次截断以最低长度判断是否曾丢弃旧数据。
  if (op.truncate && op.truncate->first < orig_size) {
    // 已计划的读也要剔除将被截掉的部分。
    if (to_read) {
      ECUtil::shard_extent_set_t truncate_mask(sinfo.get_k_plus_m());
      // 将仍需保留的逻辑前缀映射到数据分片。
      sinfo.ro_range_to_shard_extent_set(0, op.truncate->first, truncate_mask);
      
      // 只保留前缀内的原预读区间。
      to_read->intersection_of(truncate_mask);
      // 交集为空就撤销预读标记，后面可能为尾条带重新设置。
      if (to_read->empty()) {
          to_read = std::nullopt;
      }
    }
    // 为缩短后的尾条带单独计算校验所需的旧数据。
    ECUtil::shard_extent_set_t truncate_read(sinfo.get_k_plus_m());
    // 从截断点所在条带的起点开始，读到向上对齐的页边界。
    uint64_t prev_stripe = sinfo.ro_offset_to_prev_stripe_ro_offset(op.truncate->first);
    uint64_t next_align = ECUtil::align_next(op.truncate->first);
    // 将尾条带保留部分拆到相应分片。
    sinfo.ro_range_to_shard_extent_set(
      prev_stripe, next_align - prev_stripe,
      truncate_read);

    /* Unless we are doing a full stripe write, we must always read the data
     * for the partial stripe and update the parity. For the purposes of
     * parity, the truncated shards are all zero.
     */
    // 整条带边界没有残段时无需为截断追加校验读写。
    if (!truncate_read.empty()) {
      extent_set truncate_write;

      // 非零边界下取零号分片的覆盖范围，向外对齐作为校验写范围。
      if (next_align != 0) {
        truncate_write = truncate_read.at(shard_id_t(0));
        truncate_write.align(EC_ALIGN_SIZE);
      }

      // 已有预读则并入尾条带，否则直接采用新读集。
      if (to_read) {
        to_read->insert(truncate_read);
      } else {
        to_read = std::move(truncate_read);
      }

      // We only need to update the parity buffer for the write
      // 截断本身会缩短数据片，此处只追加重算后的校验写范围。
      for (auto && shard : sinfo.get_parity_shards()) {
        will_write[shard].insert(truncate_write);
      }
    }
  }

  /* validate post conditions:
   * to_read should have an entry for `obj` if it isn't empty
   * and if we are reading from `obj`, we can't be renaming or
   * cloning it */
  // 带源对象信息的计划不能再依赖目标对象的旧内容。
  ceph_assert(!to_read || !soi);
}

// 把全部布局分片记为受影响，即使当前没有对应存储事务。
void ECTransaction::Generate::all_shards_written() {
  // 全集压缩成空集合后不能再往里追加分片。
  ceph_assert(!written_shards_final);
  // 无日志的临时操作无需登记回滚分片。
  if (entry) {
    entry->written_shards.insert_range(shard_id_t(0), sinfo.get_k_plus_m());
  }
}

// 记录单个分片的写入责任，供回滚及版本判断使用。
void ECTransaction::Generate::shard_written(const shard_id_t shard) {
  // 禁止破坏已定稿的全分片表示。
  ceph_assert(!written_shards_final);
  // 只有关联日志时才需要保存分片编号。
  if (entry) {
    entry->written_shards.insert(shard);
  }
}

// 将一组分片并入此前各阶段已经登记的写集合。
void ECTransaction::Generate::shards_written(const shard_id_set &shards) {
  // 在全集压缩前完成所有增补。
  ceph_assert(!written_shards_final);
  // 无日志项时跳过集合维护。
  if (entry) {
    entry->written_shards.insert(shards);
  }
}

// This function converts a truncate-to-zero operation into a delete+recreate,
// which clears the object's omap data. Therefore, this function should not be
// called for objects with omap data.
// 把最低长度为零的截断转换成先删再建，并恢复需要保留的属性。
void ECTransaction::Generate::zero_truncate_to_delete() {
  // 重建依赖对象上下文中的旧属性缓存。
  ceph_assert(obc);

  // 截零后又扩展时保留最终长度，避免再次按零截断。
  if (op.truncate->first != op.truncate->second) {
    op.truncate->first = op.truncate->second;
  } else {
    // 最终长度也为零时，重建本身已满足大小要求。
    op.truncate = std::nullopt;
  }

  // 旧对象先按删除路径保留，新对象从空内容开始。
  op.delete_first = true;
  op.init_type = PGTransaction::ObjectOperation::Init::Create();

  // 将旧属性补入重建计划，显式属性修改优先。
  if (obc) {
    /* We need to reapply all of the cached xattrs.
       * std::map insert fortunately only writes keys
       * which don't already exist, so this should do
       * the right thing. */
    // 插入不覆盖已存在的键，保留本次写入或删除意图。
    op.attr_updates.insert(
      obc->attr_cache.begin(),
      obc->attr_cache.end());
  }
}

// 先处理旧对象和属性，再让后续初始化占用当前对象名。
void ECTransaction::Generate::delete_first() {
  /* We also want to remove the std::nullopt entries since
   * the keys already won't exist */
  // 遍历待改属性，剔除新对象上无需执行的删除操作。
  for (auto j = op.attr_updates.begin();
       j != op.attr_updates.end();) {
    // 显式写入的值仍需在重建后设置。
    if (j->second) {
      ++j;
    } else {
      // 删除空值项并用返回的后继继续扫描。
      j = op.attr_updates.erase(j);
    }
  }
  /* Fill in all current entries for xattr rollback */
  // 有上下文时需在清缓存前保留全部旧属性。
  if (obc) {
    xattr_rollback.insert(
      obc->attr_cache.begin(),
      obc->attr_cache.end());
    // 旧属性已留作回滚，新对象不能继续继承旧缓存。
    obc->attr_cache.clear();
  }
  // 有日志可按版本寻回旧对象，因此用改名保留内容。
  if (entry) {
    // 将旧对象暂存代号写入回滚描述。
    entry->mod_desc.rmobject(entry->version.version);
    // 删除影响全部分片，不能只记录在线的目标。
    all_shards_written();
    // 每个目标在本分片集合内将当前对象移到版本名下。
    for (auto &&[shard, t]: transactions) {
      t.collection_move_rename(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard),
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, entry->version.version, shard));
    }
    // 支持 OMAP 时前滚旧修改也要定位到刚保存的历史代。
    if (osdmap->get_pg_pool(pgid.pool())->supports_omap()) {
      // 登记普通删除并清除旧对象的读覆盖，丢失标志为假。
      ec_omap_journal.append_delete(plan.hoid, entry->version.version, false);
    }
  } else {
    // 无日志的临时对象无需保留历史代，逐片直接排入删除。
    for (auto &&[shard, t]: transactions) {
      t.remove(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard));
    }
  }
}

// 在覆盖数据前为目标选择原地修改、创建、克隆或改名。
void ECTransaction::Generate::process_init() {
  // 按事务记录的初始化类型分派，原地修改无需额外操作。
  match(
    op.init_type,
    [&](const PGTransaction::ObjectOperation::Init::None &) {},
    // 新建对象需要在各目标分片建立当前代。
    [&](const PGTransaction::ObjectOperation::Init::Create &_) {
      // 即使暂时不可写也将该片纳入创建记录。
      all_shards_written();
      // 对已有目标事务逐片追加创建操作。
      for (auto &&[shard, t]: transactions) {
        t.create(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(oid, ghobject_t::NO_GEN, shard));
      }
    },
    // 整对象克隆先复制存储现状，再补源对象尚未前滚的修改。
    [&](const PGTransaction::ObjectOperation::Init::Clone &cop) {
      // 克隆在所有分片上建立目标对象。
      all_shards_written();
      // 源和目标使用相同分片编号，各自复制对应内容。
      for (auto &&[shard, t]: transactions) {
        t.clone(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(cop.source, ghobject_t::NO_GEN, shard),
          ghobject_t(oid, ghobject_t::NO_GEN, shard));
      }

      // Check ECOmapJournal first to see if there are pending omap updates
      // This avoids costly PG log traversal when not necessary
      // 仅池支持 OMAP 且源有待合并更新时才扫描 PG 日志。
      if (osdmap->get_pg_pool(pgid.pool())->supports_omap() &&
          ec_omap_journal.has_omap_updates(cop.source)) {
        // There are incomplete omap updates which need to be applied to the clone
        // 取不能再回滚的边界，排除已经前滚的修改。
        eversion_t can_rollback_to = pg_log.get_can_rollback_to();
        // 让同一访问器跨日志条目保留累积结果。
        OmapCloneVisitor omap_visitor(transactions, pgid, cop.source, oid, sinfo, ec_omap_journal, dpp);

        // 沿源日志原有次序访问，保留连续修改同一键的先后关系。
        for (auto &log_entry : get_incomplete_ec_omap_log_entries(cop.source, can_rollback_to)) {
          // Only apply updates after can_rollback_to version
          // 只访问严格晚于边界且有可回滚描述的记录。
          if (log_entry->version > can_rollback_to && log_entry->mod_desc.can_rollback()) {
            // 由修改描述回调访问器，提取其中的 OMAP 操作。
            log_entry->mod_desc.visit(&omap_visitor);
          }
        }
        
        // Apply accumulated omap updates to clone
        // 将差异排在克隆之后，覆盖刚复制过来的旧内容。
        omap_visitor.apply_to_clone();
      }

      // 目标有上下文时还要同步内存中的属性视图。
      if (obc) {
        // 克隆源必须已在本次 PG 事务的上下文表中。
        auto cobciter = t.obc_map.find(cop.source);
        ceph_assert(cobciter != t.obc_map.end());
        // 复制源属性供后续目标属性修改使用。
        obc->attr_cache = cobciter->second->attr_cache;
      }
    },
    // 改名路径把临时对象移到正式目标名下。
    [&](const PGTransaction::ObjectOperation::Init::Rename &rop) {
      // 非临时源不满足这条初始化路径的约束。
      ceph_assert(rop.source.is_temp());
      // 所有分片上的对象名都发生变化。
      all_shards_written();
      // 在每个分片集合内追加从临时名到目标名的移动。
      for (auto &&[shard, t]: transactions) {
        t.collection_move_rename(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(rop.source, ghobject_t::NO_GEN, shard),
          coll_t(spg_t(pgid, shard)),
          ghobject_t(oid, ghobject_t::NO_GEN, shard));
      }

      // 目标有上下文时不能沿用其原属性。
      if (obc) {
        auto cobciter = t.obc_map.find(rop.source);
        // 此路径要求临时源没有可复制的对象上下文。
        ceph_assert(cobciter == t.obc_map.end());
        // 清空目标缓存，随后由本次属性更新填入。
        obc->attr_cache.clear();
      }
    });
}

// 将调用方按逻辑对象给出的分配提示换算成分片尺度。
void alloc_hint(PGTransaction::ObjectOperation& op,
      shard_id_map<ObjectStore::Transaction> &transactions,
      pg_t &pgid,
      const hobject_t &oid,
      const ECUtil::stripe_info_t &sinfo) {
  /* ro_offset_to_next_chunk_offset() scales down both aligned and
   * unaligned offsets

   * we don't bother to roll this back at this time for two reasons:
   * 1) it's advisory
   * 2) we don't track the old value */
  // 预计对象字节数按条带布局折算到分片块边界。
  uint64_t object_size = sinfo.ro_offset_to_next_chunk_offset(
    op.alloc_hint->expected_object_size);
  // 单次预计写入量也使用相同的偏移换算。
  uint64_t write_size = sinfo.ro_offset_to_next_chunk_offset(
    op.alloc_hint->expected_write_size);

  // 将折算后的大小和原提示标志一并传给各目标事务。
  for (auto &&[shard, t]: transactions) {
    t.set_alloc_hint(
      coll_t(spg_t(pgid, shard)),
      ghobject_t(oid, ghobject_t::NO_GEN, shard),
      object_size,
      write_size,
      op.alloc_hint->flags);
  }
}

// 按原操作顺序折叠 OMAP 修改，让克隆和无日志写复用同一套规则。
void ECTransaction::accumulate_omap_updates(
  bool clear_omap,
  const std::optional<ceph::buffer::list>& header,
  const std::vector<std::pair<OmapUpdateType, ceph::buffer::list>>& updates,
  std::optional<ceph::buffer::list>& out_header,
  std::map<std::string, std::optional<ceph::buffer::list>>& key_updates,
  std::list<std::pair<std::string, std::optional<std::string>>>& removed_ranges)
{
  // Handle clear_omap flag
  // 全清使以前累积的键、范围和头全部失效。
  if (clear_omap) {
    key_updates.clear();
    removed_ranges.clear();
    // 用从最小键延伸到末尾的范围表示对旧键的遮蔽。
    removed_ranges.emplace_back("", std::nullopt);
    // 清掉先前的头，后面的显式新头仍然有效。
    out_header.reset();
  }
  
  // Handle omap header
  // 本条没有新头且未全清时保留先前结果。
  if (header) {
    out_header = header;
  }
  
  // Decode and accumulate updates
  // 逐项按类型解码，同一键以最后一项为准。
  for (auto &[type, bl] : updates) {
    // 每项都有独立编码，游标从该项开头开始。
    auto p = bl.cbegin();
    
    switch (type) {
      // 批量写入可使此前被删除的键重新出现。
      case OmapUpdateType::Insert: {
        std::map<std::string, ceph::buffer::list> kv_map;
        // 先还原键值映射，再覆盖累积表中的同名项。
        decode(kv_map, p);
        // 即使值长度为零也要保存为写入。
        for (auto &[key, value] : kv_map) {
          key_updates[key] = value;
        }
        break;
      }
      // 单键删除只有键名，输出时再批量生成删除操作。
      case OmapUpdateType::Remove: {
        std::set<std::string> keys_to_remove;
        // 还原待删除的键集合。
        decode(keys_to_remove, p);
        // 用缺省值覆盖此前的插入，区分删除与写入空值。
        for (auto &key : keys_to_remove) {
          key_updates[key] = std::nullopt;
        }
        break;
      }
      // 范围删除必须同时处理存储旧键和先前累积的新键。
      case OmapUpdateType::RemoveRange: {
        std::string range_start, range_end;
        // 依次读取包含的左端和排除的右端。
        decode(range_start, p);
        decode(range_end, p);
        // 留下完整区间，以便删除未出现在点更新中的存储键。
        removed_ranges.emplace_back(range_start, range_end);
        
        // Mark keys within range as removed
        // 从区间内第一个已知键开始覆盖先前更新。
        auto map_it = key_updates.lower_bound(range_start);
        while (map_it != key_updates.end()) {
          // 到达右端就停止，该键仍保留原操作。
          if (map_it->first >= range_end) break;
          // 区间内的旧点值转为删除标记，后续插入仍可覆盖它。
          map_it->second = std::nullopt;
          ++map_it;
        }
        break;
      }
    }
  }
}

// 将折叠后的 OMAP 修改按清空、删范围、写头和点操作的顺序排入事务。
void ECTransaction::apply_omap_to_transactions(
  shard_id_map<ceph::os::Transaction>& transactions,
  const pg_t& pgid,
  const hobject_t& target_oid,
  const ECUtil::stripe_info_t& sinfo,
  bool clear_omap,
  const std::optional<ceph::buffer::list>& header,
  const std::map<std::string, std::optional<ceph::buffer::list>>& key_updates,
  const std::list<std::pair<std::string, std::optional<std::string>>>& removed_ranges,
  const DoutPrefixProvider* dpp)
{
  // 每个目的分片独立决定是否保存 OMAP。
  for (auto &&[shard, t] : transactions) {
    // Only primary capable-shards store omap
    // 跳过不能担任主分片的目标，避免给它们写入键表。
    if (sinfo.is_nonprimary_shard(shard)) {
      continue;
    }
    
    // 定位本分片的集合和目标对象当前代。
    coll_t coll(spg_t(pgid, shard));
    ghobject_t goid(target_oid, ghobject_t::NO_GEN, shard);
    
    // Apply clear_omap if needed
    // 全清先于新头和新值，避免将本次新增内容一并擦掉。
    if (clear_omap) {
      t.omap_clear(coll, goid);
    }
    
    // Apply removed ranges
    // 先执行范围删除，使范围内后写的点值能在最后恢复。
    for (auto &[range_start, range_end] : removed_ranges) {
      // 有右端时原样传递左右边界。
      if (range_end) {
        t.omap_rmkeyrange(coll, goid, range_start, *range_end);
      } else {
        // 缺失右端在这里转换为空字符串参数。
        t.omap_rmkeyrange(coll, goid, range_start, "");
      }
    }
    
    // Apply header update if present
    // 可选头存在就排入写头，空缓冲区也算显式设置。
    if (header) {
      ldpp_dout(dpp, 20) << __func__ << ": omap_setheader oid="
                << target_oid << " header_size=" << header->length() << dendl;
      // 只改目标对象的头，不触碰克隆源。
      t.omap_setheader(coll, goid, *header);
    }
    
    // Apply key updates
    // 没有点操作时省去组装两批键的开销。
    if (!key_updates.empty()) {
      std::map<std::string, ceph::buffer::list> to_set;
      std::set<std::string> to_remove;
      
      // 每个键只按最终结果进入写入或删除集合之一。
      for (auto &[key, val] : key_updates) {
        // 有值的键保留其实际字节，包括零长度内容。
        if (val) {
          to_set[key] = *val;
        } else {
          // 缺省值仅需传递键名。
          to_remove.insert(key);
        }
      }
      
      // 有待写键时一次排入整批设置。
      if (!to_set.empty()) {
        t.omap_setkeys(coll, goid, to_set);
      }
      // 只有显式删除集合非空时才生成批量删除。
      if (!to_remove.empty()) {
        t.omap_rmkeys(coll, goid, to_remove);
      }
    }
  }
}


// 访问一条源日志中的 OMAP 描述，累积到本次克隆的工作状态。
void ECTransaction::OmapCloneVisitor::ec_omap(
  bool clear_omap,
  std::optional<ceph::buffer::list> header,
  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &updates) {
  
  ldpp_dout(dpp, 20) << __func__ << ": src=" << source_oid
          << " dest=" << dest_oid << " clear_omap=" << clear_omap
          << " header_size=" << (header ? header->length() : 0) << dendl;
  
  // 沿用先前日志产生的头和键表，让当前修改按序覆盖。
  accumulate_omap_updates(
    clear_omap,
    header,
    updates,
    omap_header,
    omap_updates,
    removed_ranges);
  
  // 只要发生过全清，最终应用时就需要清空克隆得到的旧表。
  if (clear_omap) {
    has_clear_omap = true;
  }
}

// 全部访问完成后一次性向目标事务补入源对象的未前滚修改。
void ECTransaction::OmapCloneVisitor::apply_to_clone() {
  // 使用目标对象标识，避免将补写错误地施加到源上。
  apply_omap_to_transactions(
    transactions,
    pgid,
    dest_oid,
    sinfo,
    has_clear_omap,
    omap_header,
    omap_updates,
    removed_ranges,
    dpp);
}

// 无 PG 日志项可供前滚时，直接为临时对象生成 OMAP 存储操作。
void ECTransaction::Generate::apply_omap_updates_without_journal() {
  // 为本对象单独建立折叠结果，避免与其他对象的操作混合。
  std::map<std::string, std::optional<ceph::buffer::list>> key_updates;
  std::list<std::pair<std::string, std::optional<std::string>>> removed_ranges;
  std::optional<ceph::buffer::list> header_out;
  
  // 先消解同键多次修改以及清空与重写的次序。
  accumulate_omap_updates(
    op.clear_omap,
    op.omap_header,
    op.omap_updates,
    header_out,
    key_updates,
    removed_ranges);
  
  // 将结果交给可保存 OMAP 的分片事务，无需登记读覆盖。
  apply_omap_to_transactions(
    transactions,
    pgid,
    oid,
    sinfo,
    op.clear_omap,
    header_out,
    key_updates,
    removed_ranges,
    dpp);
}


// 在一次构造中生成单对象的存储操作、回滚描述及缓存输出。
ECTransaction::Generate::Generate(PGTransaction &t,
    ErasureCodeInterfaceRef &ec_impl,
    pg_t &pgid,
    const ECUtil::stripe_info_t &sinfo,
    const std::map<hobject_t, ECUtil::shard_extent_map_t> &partial_extents,
    std::map<hobject_t, ECUtil::shard_extent_map_t> *written_map,
    shard_id_map<ceph::os::Transaction> &transactions,
    const OSDMapRef &osdmap,
    const hobject_t &oid,
    PGTransaction::ObjectOperation &op,
    WritePlanObj &plan,
    DoutPrefixProvider *dpp,
    pg_log_entry_t *entry,
    bool &first_write_in_interval,
    ECOmapJournal &ec_omap_journal,
    const PGLog &pg_log)
  : t(t),
    ec_impl(ec_impl),
    pgid(pgid),
    sinfo(sinfo),
    transactions(transactions),
    dpp(dpp),
    osdmap(osdmap),
    entry(entry),
    oid(oid),
    op(op),
    plan(plan),
    // 旧数据与待写数据使用同一条带布局，差量路径分别保存两者。
    read_sem(&sinfo),
    to_write(&sinfo),
    // 按全部分片数准备截断备份起点索引。
    truncate_clonerange_start(sinfo.get_k_plus_m()),
    ec_omap_journal(ec_omap_journal),
    pg_log(pg_log) {
  ldpp_dout(dpp, 20) << __func__ << ": " << oid
		     << " partial_extents=" << partial_extents
		     << " written_map=" << *written_map
                     << dendl;

  // 分片事务可能已包含其他对象，先记住本轮开始时的操作数。
  vector<unsigned> old_transaction_counts(sinfo.get_k_plus_m());

  // 每片单独取基准，末尾只核验本对象新增的操作。
  for (auto &&[shard, t] : transactions) {
    old_transaction_counts[int(shard)] = t.get_num_ops();
  }

  // 从原 PG 事务取得目标上下文，供属性和版本维护使用。
  auto obiter = t.obc_map.find(oid);
  // 临时对象可能没有可用的缓存上下文。
  if (obiter != t.obc_map.end()) {
    obc = obiter->second;
  }

  // 带日志的对象必须能从上下文取得回滚所需状态。
  if (entry) {
    ceph_assert(obc);
  } else {
    // 缺少日志项只允许出现在临时对象上。
    ceph_assert(oid.is_temp());
  }

  // 修改或替换对象且快照集合变动时，将新集合保存到日志。
  if (entry && (entry->is_modify() || entry->is_replace()) && op.updated_snaps) {
    // 按每个快照编号八字节加额外空间准备编码缓冲区。
    bufferlist bl(op.updated_snaps->second.size() * 8 + 8);
    // 第二项是更新后的集合，旧集合另存入回滚描述。
    encode(op.updated_snaps->second, bl);
    // 交换到日志项并将内存记账转入 PG 日志池。
    entry->snaps.swap(bl);
    entry->snaps.reassign_to_mempool(mempool::mempool_osd_pglog);
  }

  ldpp_dout(dpp, 20) << __func__ << ": " << oid << plan
                     << " fresh_object: " << op.is_fresh_object()
                     << dendl;
  if (op.truncate) {
    ldpp_dout(dpp, 20) << __func__ << ": truncate is " << *(op.truncate) << dendl;
  }

  // 有日志时还要保留快照变动前的状态。
  if (entry && op.updated_snaps) {
    // 第一项用于回滚，不能用刚编码的新集合替代。
    entry->mod_desc.update_snaps(op.updated_snaps->first);
  }

  // 记住是否改用重建，后续不再重复保存截断和扩展信息。
  bool did_zero_truncate_to_delete = false;
  // 仅原地修改且最低截断点到过零时考虑重建。
  if (op.is_none() && op.truncate && op.truncate->first == 0) {
    // Skip zero_truncate_to_delete if object has omap data to preserve it
    // 有上下文且标记含 OMAP 时保留原对象，转换函数自身还要求上下文存在。
    if (!obc || !obc->obs.oi.is_omap()) {
      // 改写操作后将由下面的删除和初始化阶段执行。
      zero_truncate_to_delete();
      did_zero_truncate_to_delete = true;
    }
  }

  // 同名重建前先保存旧代，防止创建操作覆盖回滚来源。
  if (op.delete_first) {
    delete_first();
  }

  // 创建、克隆或改名生成的新对象都要记录如何撤销创建。
  if (op.is_fresh_object() && entry) {
    // 回滚时可依此撤销新对象，再恢复可能存在的旧代。
    entry->mod_desc.create();
    // 支持 OMAP 时新对象不能继承旧对象的内存更新。
    if (osdmap->get_pg_pool(pgid.pool())->supports_omap()) {
      // 重置当前读视图，同时保留删除代记录。
      ec_omap_journal.append_create(plan.hoid);
    }
  }

  // 先准备目标对象，后续分配提示和数据操作才有作用对象。
  process_init();

  // 有分配提示时需要覆盖所有目标分片。
  if (op.alloc_hint) {
    all_shards_written();
    // 将逻辑大小折算为分片大小后追加提示。
    alloc_hint(op, transactions, pgid, oid, sinfo);
  }

  // 在多对象预读结果中仅取当前对象的区间。
  auto pextiter = partial_extents.find(oid);
  // 无预读结果时保留初始空工作区。
  if (pextiter != partial_extents.end()) {
    // 差量方案要把旧数据与待覆盖的新值分开。
    if (plan.do_parity_delta_write) {
      // 保存旧数据及校验，稍后计算差量。
      read_sem = pextiter->second;
    } else {
      // 常规编码直接在预读结果上覆盖新字节。
      to_write = pextiter->second;
    }
  }
  debug(oid, "to_write", to_write, dpp);
  ldpp_dout(dpp, 20) << " generate_transactions: plan: " << plan << dendl;

  // 旧对象确实缩短且未改成重建时才需备份和截尾。
  if (op.truncate &&
      op.truncate->first < plan.orig_size &&
      !did_zero_truncate_to_delete) {
    // Deal with object getting smaller
    // 先处理旧尾部，保证后续新写不被截掉。
    truncate();
  }

  // 把用户提供的数据和零区间铺到分片缓冲区。
  overlay_writes();
  // 在实际覆盖之前补齐分片大小并保存被覆盖的旧区间。
  appends_and_clone_ranges();

  // 纯元数据操作没有待编码内容，可以跳过校验生成。
  if (!to_write.empty()) {
    // 计算校验并排入各分片的写操作。
    encode_and_write();
  }

  // 将本对象的最终缓冲区移交给调用方更新缓存，此时尚未提交。
  written_map->emplace(oid, std::move(to_write));

  // 有日志的扩展写需要保存原长度，删除重建已有独立回滚路径。
  if (entry &&
      plan.orig_size < plan.projected_size &&
      !did_zero_truncate_to_delete) {
    // 回滚追加时截回向上对齐的旧长度。
    entry->mod_desc.append(ECUtil::align_next(plan.orig_size));
  }

  // On a size change or when clearing whiteout,
  // we want to update OI on all shards
  // 长度变化会影响各分片的对象信息，即使没有数据写到该片。
  bool size_change = plan.orig_size != plan.projected_size;
  bool clear_whiteout = false;
  bool create_whiteout = false;

  // 从本次事务携带的对象信息识别白化标记的变化。
  if (op.attr_updates.contains(OI_ATTR)) {
    bufferlist &bl = op.attr_updates.find(OI_ATTR)->second.value();
    auto p = bl.cbegin();
    object_info_t new_oi;
    // 解码本次待写状态，避免仅凭旧缓存判断。
    decode(new_oi, p);

    // 新状态带白化标记时需要清理 OMAP 读覆盖。
    if (new_oi.is_whiteout()) {
      create_whiteout = true;
    }

    // 只有已缓存旧对象信息时才能比较标志变化。
    if (obc && obc->attr_cache.contains(OI_ATTR)) {
      object_info_t oi_cache((obc->attr_cache[OI_ATTR]));
      // 旧状态带标记才可能发生解除白化。
      if (oi_cache.test_flag(object_info_t::FLAG_WHITEOUT))
      {
        object_info_t oi_updates(*(op.attr_updates[OI_ATTR]));
        // 新状态不再带标记时，各分片都要更新对象信息。
        clear_whiteout = !oi_updates.test_flag(object_info_t::FLAG_WHITEOUT);
      }
    }
  }

  // 待写对象为白化状态时，旧键值不能继续参与读取。
  if (create_whiteout) {
    ldpp_dout(dpp, 10) << __func__ << " detecting whiteout creation for " << oid << dendl;
    // 只有支持 OMAP 的池才维护该内存视图。
    if (osdmap->get_pg_pool(pgid.pool())->supports_omap()) {
      // 清除先前键和头，但不新增删除代。
      ec_omap_journal.append_whiteout(plan.hoid);
    }
  }

  // 大小变化、解除白化或区间首写都要求全分片同步。
  if (size_change || clear_whiteout || first_write_in_interval) {
    all_shards_written();
    // 本轮已覆盖全部分片，后续对象不再因首写条件扩大范围。
    first_write_in_interval = false;
  } else {
    // All primary shards must always be written, regardless of the write plan.
    // 其他写在已有集合上再纳入所有校验分片。
    shards_written(sinfo.get_parity_shards());
    // 原始零号数据片也必须更新，先按布局转换为实际编号。
    shard_written(sinfo.get_shard(raw_shard_id_t(0)));
  }

  // 在写属性之前确定回滚区间和分片版本，后续属性分发依赖此结果。
  written_shards();

  // 只有存在属性修改时才保存旧值并分发新值。
  if (!op.attr_updates.empty()) {
    attr_updates();
  }

  // 键、全清和头三者任一变化都要进入 OMAP 路径。
  if (!op.omap_updates.empty() || op.clear_omap || op.omap_header) {
    // 生成此类修改要求池已支持 OMAP。
    ceph_assert(osdmap->get_pg_pool(pgid.pool())->supports_omap());
    // 普通日志写延迟应用到存储，需要同时维护日志描述和内存可见性。
    if (entry) {
      // 先将本次操作和版本保存为独立的内存日志项。
      ECOmapJournalEntry new_entry(entry->version, op.clear_omap, op.omap_header, op.omap_updates);
      // 将可供后续前滚访问的操作写入 PG 日志修改描述。
      entry->mod_desc.ec_omap(
        op.clear_omap,
        op.omap_header,
        op.omap_updates);
      // 读请求从内存叠加尚未写入存储的键和头。
      ec_omap_journal.add_entry(plan.hoid, new_entry);
    } else {
      // 临时对象没有前滚入口，直接排入分片事务。
      apply_omap_updates_without_journal();
    }
  }

  // 无日志项时到此结束，跳过回滚描述与日志覆盖检查。
  if (!entry) {
    return;
  }

  // 只有保存过属性旧值时才追加属性回滚记录。
  if (!xattr_rollback.empty()) {
    entry->mod_desc.setattrs(xattr_rollback);
  }

  /* It is essential for rollback that every shard with a non-empty transaction
   * is recorded in written_shards. In fact written shards contains every
   * shard that would have a transaction if it were present. This is why we do
   * not simply construct written shards here.
   */
  // 分片事务与之前的操作数逐个对照，核验实际写入均已记账。
  for (auto &&[shard, t] : transactions) {
    // 任一新增操作未被分片集合覆盖，回滚就可能遗漏该片。
    if (std::cmp_greater(t.get_num_ops(), old_transaction_counts[int(shard)]) &&
        !entry->is_written_shard(shard)) {
      ldpp_dout(dpp, 20) << __func__ << " Transaction for shard " << shard << ": ";
      Formatter *f = Formatter::create("json");
      f->open_object_section("t");
      t.dump(f);
      f->close_section();
      f->flush(*_dout);
      delete f;
      *_dout << dendl;
      // 记录与事务不符时中止，不能继续分发不可完整回滚的写。
      ceph_abort_msg("Written shard not set, but messages present. ");
    }
  }
}

// 为缩小中的原对象保存旧尾部，截断后的无效字节不能参与校验。
void ECTransaction::Generate::truncate() {
  // 此路径依赖已有内容，新建对象不应在此备份。
  ceph_assert(!op.is_fresh_object());
  /* We always read aligned. If the new size is not aligned, there will be
   * some data in the read buffer that needs to be zeroed before the parity
   * is calculate.  By simply removing the buffer, the parity encode functions
   * will assume zeros.
   */
  // 移除预读中超过最低截断点的部分，使编码按零处理失效尾部。
  to_write.erase_after_ro_offset(op.truncate->first);
  // 截断改变分片长度与对象信息，标记全部分片。
  all_shards_written();

  debug(oid, "truncate_erase", to_write, dpp);

  // 只有带日志的既有对象在这里生成分片截断与回滚操作。
  if (entry && !op.is_fresh_object()) {
    // Truncate each shard to match the new *actual* size
    // 分别计算原对象有效页和新对象保留字节的位置。
    ECUtil::shard_extent_set_t truncate_eset(sinfo.get_k_plus_m());
    ECUtil::shard_extent_set_t new_size_eset(sinfo.get_k_plus_m());
    // 旧读掩码包含向上对齐的末页及对应校验范围。
    sinfo.ro_size_to_read_mask(plan.orig_size, truncate_eset);
    // 新范围取实际截断点，包含仍要保留的校验内容。
    sinfo.ro_range_to_shard_extent_set_with_parity(0, op.truncate->first,
                                         new_size_eset);
    // 做差得到各片会被截去的旧区间。
    truncate_eset.subtract(new_size_eset);

    // 用最大起点和零终点初始化跨分片边界的归并。
    uint64_t clone_start = std::numeric_limits<uint64_t>::max();
    uint64_t clone_end = 0;

    shard_id_set clone_shards;

    // 第一遍求共同备份区间及涉及的全部分片。
    for (auto &&[shard, eset]: truncate_eset) {
      // 记录逻辑上受影响的分片，不依赖当前是否能发送事务。
      clone_shards.insert(shard);
      uint64_t start = eset.range_start();
      // 备份从整页起点开始，保留截断点所在页的旧字节。
      uint64_t start_align_prev = ECUtil::align_prev(start);
      uint64_t end = eset.range_end();

      // 取所有分片中最靠前的对齐起点。
      if (clone_start > start_align_prev) {
        clone_start = start_align_prev;
      }
      // 最远的分片末端决定日志描述覆盖的上界。
      if (clone_end < end) {
        clone_end = end;
      }
    }

    // 第二遍按统一起点和各片自身的旧末端生成备份。
    for (auto &&[shard, eset]: truncate_eset) {
      // 无对应事务的分片只保留在回滚描述中。
      if (!transactions.contains(shard)) {
        continue;
      }

      auto &t = transactions.at(shard);
      // 该片首个被移除字节就是应截到的实际长度。
      uint64_t start = eset.range_start();
      // 另算对齐长度，随后需要把不足一页的部分补零。
      uint64_t start_align_next = ECUtil::align_next(start);
      uint64_t end = eset.range_end();
      // 在当前日志版本名下准备存放旧内容的对象。
      t.touch(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, entry->version.version, shard));
      // 截断之前按原偏移复制尾部，供回滚时原位恢复。
      t.clone_range(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard),
        ghobject_t(oid, entry->version.version, shard),
        clone_start,
        end - clone_start,
        clone_start);
      // 记住已备份起点，后续覆盖备份不得再从截短的对象复制此段。
      truncate_clonerange_start.emplace(shard, clone_start);

      // First truncate to exactly the right size.
      // 先截到精确边界，确保末页原有尾字节被丢弃。
      t.truncate(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard),
        start);

      /* We have truncated to the correct size, but we guarantee aligned
       * shard sizes. So here, we truncate back up to an aligned size if needed.
       */
      // 边界未对齐时再扩到页末，新增部分由零填充。
      if (start != start_align_next) {
        t.truncate(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(oid, ghobject_t::NO_GEN, shard),
          start_align_next);
      }
    }

    // Shards of objects written before EC optimizations are padded to the
    // stripe. Trim that padding too. It is zeros past the end, so it needs no
    // rollback.
    // 未损失有效数据的分片也可能留有旧布局的整条带填充。
    for (auto &&[shard, t] : transactions) {
      // 已按真实尾部处理过的分片不再缩放。
      if (truncate_eset.contains(shard)) {
        continue;
      }
      // 按新逻辑长度换算本片大小，裁掉多余零填充。
      t.truncate(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard),
        sinfo.object_size_to_shard_size(op.truncate->first, shard));
    }
    // 共同区间和适用分片按相同下标追加，供回滚成对读取。
    rollback_extents.emplace_back(make_pair(clone_start, clone_end - clone_start));
    rollback_shards.emplace_back(clone_shards);
  }
}

// 按逻辑偏移将本次新数据覆盖到用于编码的分片视图。
void ECTransaction::Generate::overlay_writes() {
  ldpp_dout(dpp, 20) << __func__ << " start " << dendl;

  // 遍历已整理的更新区间，每段先取得对应的实际字节。
  for (auto &&extent: op.buffer_updates) {
    using BufferUpdate = PGTransaction::ObjectOperation::BufferUpdate;
    bufferlist bl;
    // 区分普通写、显式置零和此路径不支持的范围克隆。
    match(
      extent.get_val(),
      [&](const BufferUpdate::Write &wop) {
        // 普通写沿用请求缓冲区，避免逐字节重建。
        bl = wop.buffer;
        // 将各段访问提示合并，稍后用于分片写入。
        fadvise_flags |= wop.fadvise_flags;
      },
      [&](const BufferUpdate::Zero &) {
        // 置零也生成等长输入，使校验计算包含这些变化。
        bl.append_zero(extent.get_len());
      },
      [&](const BufferUpdate::CloneRange &) {
        // 范围克隆应在上游以不支持拒绝，到达此处即中止。
        ceph_abort_msg(
          "CloneRange is not allowed, do_op should have returned ENOTSUPP");
      });

    // 这里的起点和长度仍按完整逻辑对象计量。
    uint64_t off = extent.get_off();
    uint64_t len = extent.get_len();

    // 依条带切分并覆盖对应数据片，保留未触及的预读内容。
    sinfo.ro_range_to_shard_extent_map(off, len, bl, to_write);
    debug(oid, "overlay_buffer", to_write, dpp);
  }
}

// 根据新旧长度补齐分片，并区分纯追加和需要保存旧值的覆盖。
void ECTransaction::Generate::appends_and_clone_ranges() {

  // 汇总各分片写区间，作为可能需要备份的候选范围。
  extent_set clone_ranges = plan.will_write.get_extent_superset();
  // 旧对象对齐后的末端限制可复制的字节。
  uint64_t clone_max = ECUtil::align_next(plan.orig_size);
  ldpp_dout(dpp, 20) << __func__ << dendl;

  // 先删除时旧代已单独处理，新对象没有可复制的旧前缀。
  if (op.delete_first) {
    clone_max = 0;
  // 发生缩短时仅保留最低截断点以内的对齐页。
  } else if (op.truncate && op.truncate->first < clone_max) {
    clone_max = ECUtil::align_next(op.truncate->first);
  }
  ECUtil::shard_extent_set_t cloneable_range(sinfo.get_k_plus_m());
  // 把可备份的逻辑前缀换算为各分片自己的上限。
  sinfo.ro_size_to_read_mask(clone_max, cloneable_range);

  // 删除重建、截断或扩展都可能使实际写入末端与预计长度不同。
  if (op.delete_first || op.truncate || plan.orig_size < plan.projected_size) {
    ECUtil::shard_extent_set_t projected_cloneable_range(sinfo.get_k_plus_m());
    // 将目标逻辑大小展开到数据片和校验片。
    sinfo.ro_size_to_read_mask(plan.projected_size,projected_cloneable_range);

    // 逐片判断写操作本身能否使该片达到目标长度。
    for (auto &&[shard, eset]: projected_cloneable_range) {
      uint64_t old_shard_size = 0;
      // 旧范围未覆盖的分片以零长度为起点。
      if (cloneable_range.contains(shard)) {
        old_shard_size = cloneable_range.at(shard).range_end();
      }
      uint64_t new_shard_size = eset.range_end();

      // 新旧长度相同时无需额外调长。
      if (new_shard_size == old_shard_size) {
        continue;
      }

      uint64_t write_end = 0;
      // 没有计划写入该片时，写入末端保持为零。
      if (plan.will_write.contains(shard)) {
        write_end = plan.will_write.at(shard).range_end();
      }

      // 最后一段写恰好到达目标长度时可省去单独的长度操作。
      if (write_end == new_shard_size) {
        continue;
      }

      /* If code is executing here, it means that the written part of the
       * shard does not reflect the size that EC believes the shard to be.
       * This is not a problem for reads (they will be truncated), but it
       * is a problem for writes, where future writes may attempt a clone
       * off the end of the object.
       * To solve this, we use an interesting quirk of "truncate" where we
       * can actually truncate to a size larger than the object!
       */
      // 只向已有的目标事务追加长度调整。
      if (transactions.contains(shard)) {
        auto &t = transactions.at(shard);
        // 显式设为预计长度，避免未来备份从实际末尾之外取数据。
        t.truncate(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(oid, ghobject_t::NO_GEN, shard),
          new_shard_size);
      }
      // Update written_shards because this must complete to consider
      // the write as complete
      // 即使没有数据写，单独改变长度也需纳入写分片记录。
      shard_written(shard);
    }
  }

  // 跨区间追踪本阶段已准备好回滚对象的分片。
  shard_id_set touched;

  // 每个候选区间单独计算最长备份长度和实际备份分片。
  for (auto &[start, len]: clone_ranges) {
    shard_id_set to_clone_shards;
    uint64_t clone_end = 0;

    // 逐片与计划求交，同一偏移范围未必在每片上都被覆盖。
    for (auto &&[shard, eset]: plan.will_write) {
      // 先登记写入责任，即使纯追加无需复制旧字节。
      shard_written(shard);

      // If no clonable range here, then ignore.
      // 没有旧内容的分片不生成覆盖备份。
      if (!cloneable_range.contains(shard)) continue;

      // Do not clone off the end of the old range, or over what truncate()
      // already cloned from the head before truncating it.
      // 备份不得超过本片保留的旧数据末端。
      uint64_t shard_clone_max = cloneable_range.at(shard).range_end();
      // 已经为截断保存的尾部不能再用截断后的内容覆盖。
      if (truncate_clonerange_start.contains(shard) &&
          shard_clone_max > truncate_clonerange_start.at(shard)) {
        shard_clone_max = truncate_clonerange_start.at(shard);
      }

      // 候选终点取区间末端与本片可复制上限的较小值。
      uint64_t shard_end = start + len;
      if (shard_end > shard_clone_max) shard_end = shard_clone_max;

      // clone_end needs to be the biggest shard_end.
      // 记录共同描述需要覆盖的最远终点。
      if (shard_end > clone_end) clone_end = shard_end;

      // Ignore pure appends on this shard.
      // 整段落在原有效数据之后时只需按追加回滚。
      if (shard_end <= start) continue;

      // Ignore clones that do not intersect with the write.
      // 并集可能来自其他分片，本片没有相交写就跳过。
      if (!eset.intersects(start, len)) continue;

      // We need a clone...
      // 实际备份只加入当前存在的目标事务。
      if (transactions.contains(shard)) {
        auto &t = transactions.at(shard);

        // Only touch once.
        // 同一分片的多个备份区间共用一个版本对象。
        if (!touched.contains(shard)) {
          // 第一次复制前先建立以日志版本命名的对象。
          t.touch(
            coll_t(spg_t(pgid, shard)),
            ghobject_t(oid, entry->version.version, shard));
          // 后续区间可直接向这个对象继续复制。
          touched.insert(shard_id_t(shard));
        }
        // 源与目的偏移一致，回滚时无需另存偏移换算关系。
        t.clone_range(
          coll_t(spg_t(pgid, shard)),
          ghobject_t(oid, ghobject_t::NO_GEN, shard),
          ghobject_t(oid, entry->version.version, shard),
          start,
          shard_end - start,
          start);

        // We have done a clone, so tell the rollback.
        // 仅将已排入复制操作的分片计入本段备份集合。
        to_clone_shards.insert(shard);
      }
    }

    // 先判断确有备份，再将全分片情形压缩为空集合。
    if (!to_clone_shards.empty()) {
      // It is more efficent to store an empty set to represent the common
      // all shards case.
      // 覆盖全部数据片和校验片时可省去逐个编号。
      if (to_clone_shards.size() == sinfo.get_k_plus_m()) {
        to_clone_shards.clear();
      }
      // 只有正长度区间才向两张对应表追加记录。
      if (clone_end > start) {
        rollback_extents.emplace_back(make_pair(start, clone_end - start));
        // 分片集合与刚写入的区间使用同一数组下标。
        rollback_shards.emplace_back(to_clone_shards);
      }
    }
  }
}

// 定稿回滚所需的区间和写分片，并更新对象信息中的版本例外。
void ECTransaction::Generate::written_shards() {
  // 无日志对象没有分片版本记录可更新。
  if (entry) {
    // 保存过旧字节时才需要范围回滚描述。
    if (!rollback_extents.empty()) {
      // 同时记录备份代号、区间、旧对齐长度和每段适用的分片。
      entry->mod_desc.rollback_extents(
        entry->version.version,
        rollback_extents,
        ECUtil::align_next(plan.orig_size),
        rollback_shards);
    }
    // 全分片写按约定编码为空集合，读取时表示全部命中。
    if (entry->written_shards.size() == sinfo.get_k_plus_m()) {
      // More efficient to encode an empty set for all shards
      entry->written_shards.clear();
      // 压缩后禁止追加单片，否则会把全写误解为部分写。
      written_shards_final = true;
    }

    // Update shard_versions in object_info to record which shards are being
    // written
    // 只有事务携带对象信息时才重写其中的分片版本。
    if (op.attr_updates.contains(OI_ATTR)) {
      // 从本次待写属性取对象状态，避免混入后续在途写的其他字段。
      object_info_t oi(*(op.attr_updates[OI_ATTR]));

      // The majority of the updates to OI are made before a transaction is
      // submitted to ECBackend, these are cached by OBC and are encoded into
      // the OI attr update for the transaction. By the time the transaction
      // gets here the OBC cached copy may have been advanced by further in
      // flight writes that will be committed after this one.
      //
      // The exception is oi.shard_versions which is updated here. We therefore
      // need to update the OI attr update with the latest version from the
      // cache here (to account for any modifications made by previous in flight
      // transactions), make any required modifications to shard_versions and
      // then update the OBC cached copy and the encoded OI attr.
      // 先检测规划后是否有更早的写刷新过分片版本表。
      bool update = oi.shard_versions != obc->obs.oi.shard_versions;
      // 只用缓存中最新的分片版本作为计算基准。
      oi.shard_versions = obc->obs.oi.shard_versions;

      // 全片都写入时所有分片可直接使用对象的新版本。
      if (entry->written_shards.empty()) {
        // 原表存在旧版本例外时清空并标记需要重新编码。
        if (!oi.shard_versions.empty()) {
          oi.shard_versions.clear();
          update = true;
        }
      } else {
        // 部分写逐片判断哪些分片仍停在较旧版本。
        for (shard_id_t shard; shard < sinfo.get_k_plus_m(); ++shard) {
          // 可担任主分片的目标总是更新，只需维护其他分片的例外。
          if (sinfo.is_nonprimary_shard(shard)) {
            // 本次已写或大小变化时，该片不再需要独立旧版本。
            if (entry->is_written_shard(shard) || plan.orig_size != plan.
                projected_size) {
              // Written - erase per shard version
              // 实际删除过例外记录才因此触发重编码。
              if (oi.shard_versions.erase(shard)) {
                update = true;
              }
            // 首次漏写时保存前一对象版本，连续漏写时保留更早记录。
            } else if (!oi.shard_versions.count(shard)) {
              // Unwritten shard, previously up to date
              // 记录该分片最后跟上的版本，避免把新对象版本误作其内容版本。
              oi.shard_versions[shard] = oi.prior_version;
              update = true;
            } else {
              // Unwritten shard, already out of date
            }
          } else {
            // Primary shards are always written and use oi.version
          }
        }
      }
      // 版本表未改变时可继续使用原编码。
      if (update) {
        bufferlist bl;
        // 按 OSD 特性重新编码本次对象信息。
        oi.encode(bl, osdmap->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
        // 替换待分发的属性，使分片事务使用更新后的版本表。
        op.attr_updates[OI_ATTR] = bl;
        // Update cached OI
        // 仅回写缓存中的分片版本，保留其他在途写已推进的字段。
        obc->obs.oi.shard_versions = oi.shard_versions;
      }
      ldpp_dout(dpp, 20) << __func__ << " shard_info: oid=" << oid
                         << " version=" << entry->version
                         << " written=" << entry->written_shards
                         << " shard_versions=" << oi.shard_versions << dendl;
    }
  }
}

// 保存修改前的属性并按分片角色决定写入哪些属性。
void ECTransaction::Generate::attr_updates() {
  // 汇总有值的属性供后面批量写入，删除另行排入事务。
  map<string, bufferlist, less<>> to_set;
  // 每个属性先确定存储操作，再更新对象缓存。
  for (auto &&[attr, update]: op.attr_updates) {
    // 有值即表示设置，空缓冲区也不能当作删除。
    if (update) {
      to_set[attr] = *(update);
    } else {
      // 属性删除按分片逐项执行。
      for (auto &&[shard, t]: transactions) {
        // 只有可担任主分片的目标保存完整属性集合。
        if (!sinfo.is_nonprimary_shard(shard)) {
          // 从当前代移除该名称对应的属性。
          t.rmattr(
            coll_t(spg_t(pgid, shard)),
            ghobject_t(oid, ghobject_t::NO_GEN, shard),
            attr);
        }
      }
    }
    // 有上下文时必须在覆盖缓存前取得旧值。
    if (obc) {
      auto citer = obc->attr_cache.find(attr);
      // 有日志的对象需要能撤销本次属性变化。
      if (entry) {
        // 原键存在时保存其字节内容。
        if (citer != obc->attr_cache.end()) {
          // won't overwrite anything we put in earlier
          // 使用插入保留删除重建阶段已保存的更早状态。
          xattr_rollback.insert(
            make_pair(
              attr,
              std::optional<bufferlist>(citer->second)));
        } else {
          // won't overwrite anything we put in earlier
          // 原键不存在时记下缺省值，回滚时应移除新增属性。
          xattr_rollback.insert(
            make_pair(
              attr,
              std::nullopt));
        }
      }
      // 记录原值后再使缓存反映当前更新。
      if (update) {
        obc->attr_cache[attr] = *(update);
      // 删除不存在的属性无需修改缓存。
      } else if (citer != obc->attr_cache.end()) {
        obc->attr_cache.erase(citer);
      }
    } else {
      // 缺少上下文就无法构造属性回滚，要求没有日志项。
      ceph_assert(!entry);
    }
  }
  // 批量分发设置操作时使用已定稿的写分片集合。
  for (auto &&[shard, t]: transactions) {
    // 可担任主分片的目标接收全部待设置属性。
    if (!sinfo.is_nonprimary_shard(shard)) {
      // Primary shard - Update all attributes
      t.setattrs(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard),
        to_set);
    // 其余分片只在本次被写入时同步对象信息，此处分支依赖日志项。
    } else if (entry->is_written_shard(shard)) {
      // Written shard - Only update object_info attribute
      // 单独设置对象信息，使该片记录的版本与实际写入相符。
      t.setattr(
        coll_t(spg_t(pgid, shard)),
        ghobject_t(oid, ghobject_t::NO_GEN, shard),
        OI_ATTR,
        to_set[OI_ATTR]);
    } // Else: Unwritten shard - Don't update any attributes
  }
  // 此路径结束时要求已有属性回滚记录。
  ceph_assert(!xattr_rollback.empty());
}

// 将整笔 PG 事务按计划顺序展开，分片收发由调用流水线继续执行。
void ECTransaction::generate_transactions(
    PGTransaction *_t,
    WritePlan &plans,
    ErasureCodeInterfaceRef &ec_impl,
    pg_t pgid,
    const ECUtil::stripe_info_t &sinfo,
    const map<hobject_t, ECUtil::shard_extent_map_t> &partial_extents,
    vector<pg_log_entry_t> &entries,
    map<hobject_t, ECUtil::shard_extent_map_t> *written_map,
    shard_id_map<ObjectStore::Transaction> *transactions,
    set<hobject_t> *temp_added,
    set<hobject_t> *temp_removed,
    DoutPrefixProvider *dpp,
    const OSDMapRef &osdmap,
    bool &first_write_in_interval,
    ECOmapJournal &ec_omap_journal,
    const PGLog &pg_log) {
  // 写缓存结果、分片事务、临时对象集合以及输入事务都必须存在。
  ceph_assert(written_map);
  ceph_assert(transactions);
  ceph_assert(temp_added);
  ceph_assert(temp_removed);
  ceph_assert(_t);
  auto &t = *_t;

  // 建立对象到原日志项的索引，后续修改直接反映到待分发的日志中。
  map<hobject_t, pg_log_entry_t*> obj_to_log;
  // 按对象登记日志指针，重复键保留首次插入的项。
  for (auto &&i: entries) {
    obj_to_log.insert(make_pair(i.soid, &i));
  }

  // 依创建依赖先处理目标再处理源，与写计划使用同一遍历顺序。
  t.safe_create_traverse(
    [&](pair<const hobject_t, PGTransaction::ObjectOperation> &opair) {
      auto oid = opair.first;
      // 直接引用本次操作，生成阶段可能改写截断方案和对象属性。
      PGTransaction::ObjectOperation& op = opair.second;
      auto iter = obj_to_log.find(oid);
      // 没有对应项时传空指针，生成器会核实对象是临时对象。
      pg_log_entry_t *entry = iter != obj_to_log.end() ? iter->second : nullptr;
      // 临时对象的生命周期变化另随子写消息分发。
      if (oid.is_temp()) {
        // 新建的临时对象加入跟踪集合。
        if (op.is_fresh_object()) {
          temp_added->insert(oid);
        // 纯删除使临时对象退出跟踪。
        } else if (op.is_delete()) {
          temp_removed->insert(oid);
        }
      }

      // Transactions must be submitted in the same order that they were planned in.
      // 每个对象必须有尚未消费的计划。
      ceph_assert(!plans.plans.empty());
      // 只取队首，避免把其他对象的预读结果或区间用于本次写。
      ECTransaction::WritePlanObj &plan = plans.plans.front();
      // 对象身份不符说明规划和生成顺序已经分离。
      ceph_assert(plan.hoid == oid);

      // 构造期间完成该对象全部分片操作，并更新共享日志和缓存输出。
      Generate generate(t, ec_impl, pgid, sinfo, partial_extents, written_map,
        *transactions, osdmap, oid, op, plan, dpp, entry,
        first_write_in_interval, ec_omap_journal, pg_log);

      // 当前计划使用完毕后再弹出，下一轮从后继对象开始。
      plans.plans.pop_front();
  });
}

// 从 PG 日志中筛选克隆源尚需补到目标的 OMAP 修改。
std::vector<const pg_log_entry_t*> ECTransaction::Generate::get_incomplete_ec_omap_log_entries(
  const hobject_t &hoid,
  eversion_t can_rollback_to) {
  
  // 只借用日志项地址，调用方在日志仍有效时同步访问。
  std::vector<const pg_log_entry_t*> result;
  
  // Helper visitor to check if a log entry has EC omap updates
  // 轻量访问器仅判定修改描述是否包含 OMAP 操作。
  struct OmapChecker : public ObjectModDesc::Visitor {
    // 每条候选日志单独初始化，避免继承上一条的命中状态。
    bool has_omap = false;
    
    // 即使只清空或改头也会触发此回调，无需展开具体键值。
    void ec_omap(
      bool clear_omap,
      std::optional<ceph::buffer::list> header,
      std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &updates) override {
      has_omap = true;
    }
  };
  
  // Iterate through the PG log to find incomplete entries for this object
  // 按原有日志次序扫描，后续同键更新应覆盖前面的结果。
  for (const auto &entry : pg_log.get_log().log) {
    // Filter by object, version, and rollback capability
    // 对象必须匹配，版本严格越过前滚边界且仍可回滚。
    if (entry.soid == hoid &&
        entry.version > can_rollback_to &&
        entry.mod_desc.can_rollback()) {
      
      // Check if this entry has EC omap updates
      // 每个候选项独立检查，过滤只有数据或属性变化的记录。
      OmapChecker checker;
      // 遍历修改描述，由 OMAP 回调设置命中标志。
      entry.mod_desc.visit(&checker);
      // 仅保留确实包含 OMAP 操作的日志项供克隆访问器重放。
      if (checker.has_omap) {
        result.push_back(&entry);
      }
    }
  }
  
  ldpp_dout(dpp, 20) << __func__ << ": found " << result.size()
                     << " incomplete log entries with EC omap updates for " << hoid
                     << " after version " << can_rollback_to << dendl;
  
  // 返回按原顺序排列的借用指针，不改变源日志。
  return result;
}
