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

#include "ECUtilL.h"
#include "ECExtentCacheL.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "os/Transaction.h"
#include "PGTransaction.h"

namespace ECLegacy {
namespace ECTransactionL {
  // 兼容后端把一次 PG 事务的读写范围和对象状态保留到读改写流水线生成分片事务时。
  struct WritePlan {
    // 克隆或改名会改变目标的数据来源，流水线据此使缓存失效，同一事务仍可能预读其他对象。
    bool invalidates_cache = false; // Yes, both are possible
    // 按对象列出需要保留旧字节的完整逻辑条带，缓存可满足其中一部分。
    std::map<hobject_t,extent_set> to_read;
    // 按对象记录将重新编码的逻辑字节区间，供缓存预留并与实际写集核对。
    std::map<hobject_t,extent_set> will_write; // superset of to_read

    // 持有目标和源对象的共享状态，使排队时的预计长度与生成事务时的分片长度可分别推进。
    std::map<hobject_t,ECUtilL::HashInfoRef> hash_infos;
  };

  // 在异步读取前算出哪些条带要补旧数据，并为后续排队的写更新预计长度。
  template <typename F>
  WritePlan get_write_plan(
    const ECUtilL::stripe_info_t &sinfo,
    PGTransaction& t,
    F &&get_hinfo,
    DoutPrefixProvider *dpp) {
    WritePlan plan;
    // 先访问克隆或改名的目标，再处理源对象自身的更新，让目标看到修改前的源长度。
    t.safe_create_traverse(
      [&](std::pair<const hobject_t, PGTransaction::ObjectOperation> &i) {
        const auto& [obj, op] = i;
	// 后端回调保证返回有效引用，无法取得状态时已在调用方终止。
	ECUtilL::HashInfoRef hinfo = get_hinfo(obj);
	// 保存引用供生成阶段更新同一份分片长度和校验信息。
	plan.hash_infos[obj] = hinfo;

	// 以此前已排队写入后的整条带逻辑字节数为起点，磁盘长度可能还未跟上。
	uint64_t projected_size =
	  hinfo->get_projected_total_logical_size(sinfo);

	// 先删除再创建也会丢弃目标原有内容，不能据旧长度安排预读。
	if (op.deletes_first()) {
	  ldpp_dout(dpp, 20) << __func__ << ": delete, setting projected size"
			     << " to 0" << dendl;
	  projected_size = 0;
	}

	hobject_t source;
	// 克隆和改名都以源内容初始化目标，旧目标的缓存不能继续代表新内容。
	if (op.has_source(&source)) {
	  // typically clone or mv
	  plan.invalidates_cache = true;

	  // 从源对象继承预计长度，并留住生成阶段复制校验信息所需的引用。
	  ECUtilL::HashInfoRef shinfo = get_hinfo(source);
	  projected_size = shinfo->get_projected_total_logical_size(sinfo);
	  plan.hash_infos[source] = shinfo;
	}

	// 即使只改属性也保留空写集，生成阶段会为该对象建立对应的空结果。
	auto &will_write = plan.will_write[obj];
	// 多次截断先看最低截断点，之后扩回去的部分不能恢复旧字节。
	if (op.truncate &&
	    op.truncate->first < projected_size) {
	  // 截断点落在条带内时要保留前缀，条带边界上的截断可直接丢弃后续分片块。
	  if (!(sinfo.logical_offset_is_stripe_aligned(
		  op.truncate->first))) {
	    // 预读包含截断点的整个旧条带，供生成阶段把后缀清零。
	    plan.to_read[obj].union_insert(
	      sinfo.logical_to_prev_stripe_offset(op.truncate->first),
	      sinfo.get_stripe_width());

	    ldpp_dout(dpp, 20) << __func__ << ": unaligned truncate" << dendl;

	    // 清零可能改变校验块，因此这条预读的条带也必须重新编码。
	    will_write.union_insert(
	      sinfo.logical_to_prev_stripe_offset(op.truncate->first),
	      sinfo.get_stripe_width());
	  }
	  // 保存向上对齐的保留长度，后面的写可覆盖最后一条保留条带。
	  projected_size = sinfo.logical_to_next_stripe_offset(
	    op.truncate->first);
	}

	// 先合并相邻更新，避免为合起来恰好覆盖整条带的写请求旧数据。
	extent_set raw_write_set;
	// 这里只统计逻辑字节范围，普通写和置零在规划时都覆盖原内容。
	for (auto &&extent: op.buffer_updates) {
	  using BufferUpdate = PGTransaction::ObjectOperation::BufferUpdate;
	  // 客户端范围克隆应已被上层拒绝，不能按普通写规划其源数据。
	  if (std::holds_alternative<BufferUpdate::CloneRange>(extent.get_val())) {
	    ceph_assert(
	      0 ==
	      "CloneRange is not allowed, do_op should have returned ENOTSUPP");
	  }
	  raw_write_set.insert(extent.get_off(), extent.get_len());
	}

	// 固定截短后的旧数据边界，后续写扩出的条带没有磁盘旧数据可读。
	auto orig_size = projected_size;
	// 按偏移递增扫描合并后的区间，让每轮扩展的末尾成为下一轮补洞的起点。
	for (auto extent = raw_write_set.begin();
	     extent != raw_write_set.end();
	     ++extent) {
	  // 向下和向上对齐写入起点，两者相等表示起点恰在条带边界。
	  uint64_t head_start =
	    sinfo.logical_to_prev_stripe_offset(extent.get_start());
	  uint64_t head_finish =
	    sinfo.logical_to_next_stripe_offset(extent.get_start());
	  // 写入跨过预计末尾时把空洞一并纳入写集，生成阶段将从末尾连续补零。
	  if (head_start > projected_size) {
	    head_start = projected_size;
	  }
	  // 仅部分覆盖已有首条带时才需要读取写入点之前的旧字节。
	  if (head_start != head_finish &&
	      head_start < orig_size) {
	    // 首条带必须完整落在旧数据范围内，且一次只补读一个条带。
	    ceph_assert(head_finish <= orig_size);
	    ceph_assert(head_finish - head_start == sinfo.get_stripe_width());
	    ldpp_dout(dpp, 20) << __func__ << ": reading partial head stripe "
			       << head_start << "~" << sinfo.get_stripe_width()
			       << dendl;
	    // 用并集去重，截断或其他写可能已经请求这条带。
	    plan.to_read[obj].union_insert(
	      head_start, sinfo.get_stripe_width());
	  }

	  // 用右开端点定位尾条带，恰好写到边界时无需读取下一条带。
	  uint64_t tail_start =
	    sinfo.logical_to_prev_stripe_offset(
	      extent.get_start() + extent.get_len());
	  uint64_t tail_finish =
	    sinfo.logical_to_next_stripe_offset(
	      extent.get_start() + extent.get_len());
	  // 尾部须有旧字节要保留，且不能重复请求已经作为非对齐首部读取的同一条带。
	  if (tail_start != tail_finish &&
	      (head_start == head_finish || tail_start != head_start) &&
	      tail_start < orig_size) {
	    // 检查尾部预读没有越过旧末尾，也没有跨越多个条带。
	    ceph_assert(tail_finish <= orig_size);
	    ceph_assert(tail_finish - tail_start == sinfo.get_stripe_width());
	    ldpp_dout(dpp, 20) << __func__ << ": reading partial tail stripe "
			       << tail_start << "~" << sinfo.get_stripe_width()
			       << dendl;
	    // 把保留后缀所需的旧条带并入该对象的预读范围。
	    plan.to_read[obj].union_insert(
	      tail_start, sinfo.get_stripe_width());
	  }

	  // 对齐后非空的范围才生成写入，完整覆盖的中间条带无需预读。
	  if (head_start != tail_finish) {
	    ceph_assert(
	      sinfo.logical_offset_is_stripe_aligned(
		tail_finish - head_start)
	      );
	    // 把首尾及中间条带并入写集，多个更新触及同一条带时只计一次。
	    will_write.union_insert(
	      head_start, tail_finish - head_start);
	    // 只有越过当前末尾才扩展预计长度，内部覆盖不能缩短对象。
	    if (tail_finish > projected_size)
	      projected_size = tail_finish;
	  } else {
	    // 空范围不能留下尚未纳入计划的扩展。
	    ceph_assert(tail_finish <= projected_size);
	  }
	}

	// 最后一次截断若仍要求扩长，显式写入没有覆盖的尾部也要编码为零。
	if (op.truncate && op.truncate->second > projected_size) {
	  uint64_t truncating_to =
	    sinfo.logical_to_next_stripe_offset(op.truncate->second);
	  ldpp_dout(dpp, 20) << __func__ << ": truncating out to "
			     <<  truncating_to
			     << dendl;
	  // 从当前预计末尾补到最终截断点所在条带的末端。
	  will_write.union_insert(projected_size,
				  truncating_to - projected_size);
	  projected_size = truncating_to;
	}

	ldpp_dout(dpp, 20) << __func__ << ": " << obj
			   << " projected size "
			   << projected_size
			   << dendl;
	// 将对齐后的逻辑长度换算成预计分片长度，供下一笔事务规划时读取。
	hinfo->set_projected_total_logical_size(
	  sinfo,
	  projected_size);

	/* validate post conditions:
	 * to_read should have an entry for `obj` if it isn't empty
	 * and if we are reading from `obj`, we can't be renaming or
	 * cloning it */
	// 有预读项就必须有实际范围，且目标不能依赖克隆或改名后才出现的内容。
	ceph_assert(plan.to_read.count(obj) == 0 ||
	       (!plan.to_read.at(obj).empty() &&
		!i.second.has_source()));
      });
    // 将读写集合和共享状态一起交给流水线，实际读取由调用方安排。
    return plan;
  }

  // 用已补齐的旧数据生成各分片的待提交事务，同时回填日志、逻辑写集和临时对象变更。
  void generate_transactions(
    PGTransaction* _t,
    WritePlan &plan,
    ceph::ErasureCodeInterfaceRef &ecimpl,
    pg_t pgid,
    const ECUtilL::stripe_info_t &sinfo,
    const std::map<hobject_t,extent_map> &partial_extents,
    std::vector<pg_log_entry_t> &entries,
    std::map<hobject_t,extent_map> *written,
    std::map<shard_id_t, ceph::os::Transaction> *transactions,
    std::set<hobject_t> *temp_added,
    std::set<hobject_t> *temp_removed,
    DoutPrefixProvider *dpp,
    const ceph_release_t require_osd_release = ceph_release_t::unknown);
}
}
