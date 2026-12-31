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
#include <vector>
#include <sstream>

#include "ECTransactionL.h"
#include "ECUtilL.h"
#include "os/ObjectStore.h"
#include "common/inline_variant.h"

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

namespace ECLegacy {
// 逐条带编码连续的逻辑数据，按调用方提供的分片编号向各自的存储事务追加写操作。
static void encode_and_write(
  pg_t pgid,
  const hobject_t &oid,
  const ECUtilL::stripe_info_t &sinfo,
  ErasureCodeInterfaceRef &ecimpl,
  const set<int> &want,
  uint64_t offset,
  bufferlist bl,
  uint32_t flags,
  ECUtilL::HashInfoRef hinfo,
  extent_map &written,
  map<shard_id_t, ObjectStore::Transaction> *transactions,
  DoutPrefixProvider *dpp)
{
  // 用当前分片长度还原逻辑末尾，排队阶段的预计长度可能已包含后续写入。
  const uint64_t before_size = hinfo->get_total_logical_size(sinfo);
  // 编码输入必须是非空的整条带序列，缺失的旧字节和空洞应已由上层补齐。
  ceph_assert(sinfo.logical_offset_is_stripe_aligned(offset));
  ceph_assert(sinfo.logical_offset_is_stripe_aligned(bl.length()));
  ceph_assert(bl.length());

  // 每个编号对应一串分片字节，同一分片在多个条带中的块按顺序拼接。
  map<int, bufferlist> buffers;
  // 由池选定的纠删码插件生成所需的数据块和校验块。
  int r = ECUtilL::encode(
    sinfo, ecimpl, bl, want, &buffers);
  // 编码失败在这里触发断言，不能继续使用部分输出，也没有分片重试分支。
  ceph_assert(r == 0);

  // 记录编码前的逻辑数据，供流水线核对计划并向后续读改写提供缓存内容。
  written.insert(offset, bl.length(), bl);

  ldpp_dout(dpp, 20) << __func__ << ": " << oid
                     << " new_size "
                     << offset + bl.length()
                     << dendl;

  // 从当前末尾起写时才能增量更新长度和已有的分片校验值。
  if (offset >= before_size) {
    // 追加不得跳过空洞，否则累计校验会漏掉中间的零字节。
    ceph_assert(offset == before_size);
    // 把逻辑起点换算成每片已有的字节数，按各片编码结果续算校验并推进长度。
    hinfo->append(
      sinfo.aligned_logical_offset_to_chunk_offset(offset),
      buffers);
  }

  // 只填充流水线为本轮目标建立的事务，编码结果可能还包含其他分片。
  for (auto &&i : *transactions) {
    // 每个目标分片都必须有对应输出，防止按不存在的键取到空缓冲区。
    ceph_assert(buffers.count(static_cast<int>(i.first)));
    bufferlist &enc_bl = buffers[static_cast<int>(i.first)];
    // 对连续追加给出顺序写和只追加提示，覆盖旧条带时不设置这组提示。
    if (offset >= before_size) {
      i.second.set_alloc_hint(
	coll_t(spg_t(pgid, i.first)),
	ghobject_t(oid, ghobject_t::NO_GEN, i.first),
	0, 0,
	CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_WRITE |
	CEPH_OSD_ALLOC_HINT_FLAG_APPEND_ONLY);
    }
    // 在该分片的 PG 集合中写当前代对象，偏移和长度均按分片字节计，沿用本对象合并的访问提示。
    i.second.write(
      coll_t(spg_t(pgid, i.first)),
      ghobject_t(oid, ghobject_t::NO_GEN, i.first),
      sinfo.logical_to_prev_chunk_offset(
	offset),
      enc_bl.length(),
      enc_bl,
      flags);
  }
}

// 把兼容后端的对象操作展开为分片事务和回滚记录，返回后由流水线发送子写并等待应答。
void ECTransactionL::generate_transactions(
  PGTransaction* _t,
  WritePlan &plan,
  ErasureCodeInterfaceRef &ecimpl,
  pg_t pgid,
  const ECUtilL::stripe_info_t &sinfo,
  const map<hobject_t,extent_map> &partial_extents,
  vector<pg_log_entry_t> &entries,
  map<hobject_t,extent_map> *written_map,
  map<shard_id_t, ObjectStore::Transaction> *transactions,
  set<hobject_t> *temp_added,
  set<hobject_t> *temp_removed,
  DoutPrefixProvider *dpp,
  const ceph_release_t require_osd_release)
{
  // 调用方持有原事务并提供所有输出容器，生成期间会改写操作、对象缓存及日志条目。
  ceph_assert(written_map);
  ceph_assert(transactions);
  ceph_assert(temp_added);
  ceph_assert(temp_removed);
  ceph_assert(_t);
  auto &t = *_t;

  // 复用规划时持有的状态，避免从磁盘重新取得落后于在途写入的长度。
  auto &hash_infos = plan.hash_infos;

  // 按对象索引原日志条目，后续直接在调用方将发送的日志中补充撤销信息。
  map<hobject_t, pg_log_entry_t*> obj_to_log;
  for (auto &&i: entries) {
    obj_to_log.insert(make_pair(i.soid, &i));
  }

  // 按与规划阶段相同的顺序先生成目标操作，避免先改掉克隆或改名所需的源。
  t.safe_create_traverse(
    [&](pair<const hobject_t, PGTransaction::ObjectOperation> &opair) {
      const hobject_t &oid = opair.first;
      auto &op = opair.second;
      // 从本次事务的上下文表查找属性缓存，克隆时还要访问源上下文。
      auto &obc_map = t.obc_map;
      // 为每个对象建立逻辑写集，即使仅操作元数据也要与计划的键一致。
      auto &written = (*written_map)[oid];

      // 临时对象可能没有 PG 日志，后续是否保留回滚数据取决于这里的查找结果。
      auto iter = obj_to_log.find(oid);
      pg_log_entry_t *entry = iter != obj_to_log.end() ? iter->second : nullptr;

      ObjectContextRef obc;
      // 仅在事务持有对象上下文时才能读取并同步其属性缓存。
      auto obiter = t.obc_map.find(oid);
      if (obiter != t.obc_map.end()) {
	obc = obiter->second;
      }
      // 有日志就要求上下文可用，缺少日志只允许出现在临时对象上。
      if (entry) {
	ceph_assert(obc);
      } else {
	ceph_assert(oid.is_temp());
      }

      ECUtilL::HashInfoRef hinfo;
      {
	// 每个被遍历的目标都应在规划时登记过，不能临时构造空的校验状态。
	auto iter = hash_infos.find(oid);
	ceph_assert(iter != hash_infos.end());
	hinfo = iter->second;
      }

      // 把临时对象的创建和纯删除分别带给子写接收方，以维护临时对象集合。
      if (oid.is_temp()) {
	// 新建或重建后对象仍存在，不能只根据先删除标志把它记为移除。
	if (op.is_fresh_object()) {
	  temp_added->insert(oid);
	// 只有删除后不再初始化才从临时对象集合中移除。
	} else if (op.is_delete()) {
	  temp_removed->insert(oid);
	}
      }

      // 修改或替换条目携带更新后的快照集合，供日志使用者识别新的快照归属。
      if (entry &&
          (entry->is_modify() || entry->is_replace()) &&
          op.updated_snaps) {
        // 按每个快照编号八字节另加余量预留空间，再序列化新集合。
        bufferlist bl(op.updated_snaps->second.size() * 8 + 8);
        encode(op.updated_snaps->second, bl);
        // 把编码结果移入日志并改由 PG 日志内存池记账。
        entry->snaps.swap(bl);
        entry->snaps.reassign_to_mempool(mempool::mempool_osd_pglog);
      }

      ldpp_dout(dpp, 20) << "generate_transactions: "
			 << opair.first
			 << ", current size is "
			 << hinfo->get_total_logical_size(sinfo)
			 << " buffers are "
			 << op.buffer_updates
			 << dendl;
      if (op.truncate) {
	ldpp_dout(dpp, 20) << "generate_transactions: "
			   << " truncate is "
			   << *(op.truncate)
			   << dendl;
      }

      // 撤销时需要更新前的快照集合，与正向日志保存的新集合分开记录。
      if (entry && op.updated_snaps) {
	entry->mod_desc.update_snaps(op.updated_snaps->first);
      }

      // 以属性名保存旧值，空可选值表示回滚时应删除原本不存在的键。
      map<string, std::optional<bufferlist> > xattr_rollback;
      ceph_assert(hinfo);
      bufferlist old_hinfo;
      // 在删除、克隆和编码改变状态前保存旧分片长度及校验值，预计长度不参与序列化。
      encode(*hinfo, old_hinfo);
      xattr_rollback[ECUtilL::get_hinfo_key()] = old_hinfo;

      // 原地更新曾把长度截到零时，可先移走旧对象再重建，无需逐段备份全部数据。
      if (op.is_none() && op.truncate && op.truncate->first == 0) {
	// 该改写依赖日志暂存旧对象，并依赖上下文补回截断应保留的属性。
	ceph_assert(entry);
	ceph_assert(obc);

	// 截零后又扩长时保留最终长度，让新对象按该长度补零。
	if (op.truncate->first != op.truncate->second) {
	  op.truncate->first = op.truncate->second;
	} else {
	  // 最终也为零时重建已满足截断要求，移除多余的截断操作。
	  op.truncate = std::nullopt;
	}

	// 将原操作改成先删后建，使后面的旧代暂存和新代创建按顺序执行。
	op.delete_first = true;
	op.init_type = PGTransaction::ObjectOperation::Init::Create();

	// 重建会丢掉旧属性，只补入本次没有显式设置或删除的缓存键。
	if (obc) {
	  /* We need to reapply all of the cached xattrs.
	     * std::map insert fortunately only writes keys
	     * which don't already exist, so this should do
	     * the right thing. */
	  op.attr_updates.insert(
	    obc->attr_cache.begin(),
	    obc->attr_cache.end());
	}
      }

      // 先删会清空目标的属性命名空间，新对象无需再删除原有键。
      if (op.delete_first) {
	/* We also want to remove the std::nullopt entries since
	   * the keys already won't exist */
	// 遍历待更新属性，保留有值的设置项并原地剔除删除标记。
	for (auto j = op.attr_updates.begin();
	     j != op.attr_updates.end();
	  ) {
	  if (j->second) {
	    ++j;
	  } else {
	    // 先推进迭代器再移除当前键，避免下一轮访问失效位置。
	    op.attr_updates.erase(j++);
	  }
	}
	/* Fill in all current entries for xattr rollback */
	// 清缓存前保存所有旧属性，插入时保留此前单独编码的校验信息。
	if (obc) {
	  xattr_rollback.insert(
	    obc->attr_cache.begin(),
	    obc->attr_cache.end());
	  // 后续创建或克隆要从新的属性状态开始。
	  obc->attr_cache.clear();
	}
	// 有日志时用本次版本号标记旧代，回滚可据此找回整个被移走的对象。
	if (entry) {
	  entry->mod_desc.rmobject(entry->version.version);
	  // 每片都在自己的集合内把当前代改为同一版本号的备份代，给新对象腾出名称。
	  for (auto &&st: *transactions) {
	    st.second.collection_move_rename(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, ghobject_t::NO_GEN, st.first),
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, entry->version.version, st.first));
	  }
	} else {
	  // 无日志的临时对象无需保留旧代，直接给每片排入删除操作。
	  for (auto &&st: *transactions) {
	    st.second.remove(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, ghobject_t::NO_GEN, st.first));
	  }
	}
	// 重置当前分片长度和已有校验槽，保留规划阶段独立维护的预计长度。
	hinfo->clear();
      }

      // 凡初始化出新对象且有日志，都要让回滚能撤销新建的这一代。
      if (op.is_fresh_object() && entry) {
	entry->mod_desc.create();
      }

      // 按初始化方式确定各片的起始内容，无初始化操作时沿用此前步骤留下的状态。
      match(
	op.init_type,
	[&](const PGTransaction::ObjectOperation::Init::None &) {},
	[&](const PGTransaction::ObjectOperation::Init::Create &op) {
	  // 创建空对象时每个目标分片都要有当前代，即使后面没有数据写入。
	  for (auto &&st: *transactions) {
	    // 集群要求的最低 OSD 版本达到 Octopus 才使用显式创建操作。
	    if (require_osd_release >= ceph_release_t::octopus) {
	      st.second.create(
		coll_t(spg_t(pgid, st.first)),
		ghobject_t(oid, ghobject_t::NO_GEN, st.first));
	    } else {
	      // 较老或未知版本沿用可识别的触碰操作来建立对象。
	      st.second.touch(
		coll_t(spg_t(pgid, st.first)),
		ghobject_t(oid, ghobject_t::NO_GEN, st.first));
	    }
	  }
	},
	// 整对象克隆在各片内部复制同编号源对象，无需解码再编码。
	[&](const PGTransaction::ObjectOperation::Init::Clone &op) {
	  for (auto &&st: *transactions) {
	    st.second.clone(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(op.source, ghobject_t::NO_GEN, st.first),
	      ghobject_t(oid, ghobject_t::NO_GEN, st.first));
	  }

	  // 源状态已由写计划保留，复制当前长度与校验值时保留目标自己的预计长度。
	  auto siter = hash_infos.find(op.source);
	  ceph_assert(siter != hash_infos.end());
	  hinfo->update_to(*(siter->second));

	  // 目标有上下文时还需复制源属性缓存，后续属性更新以克隆结果为基准。
	  if (obc) {
	    auto cobciter = obc_map.find(op.source);
	    ceph_assert(cobciter != obc_map.end());
	    obc->attr_cache = cobciter->second->attr_cache;
	  }
	},
	// 此处只接受临时源转为正式目标，在各片内移动当前代。
	[&](const PGTransaction::ObjectOperation::Init::Rename &op) {
	  ceph_assert(op.source.is_temp());
	  for (auto &&st: *transactions) {
	    st.second.collection_move_rename(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(op.source, ghobject_t::NO_GEN, st.first),
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, ghobject_t::NO_GEN, st.first));
	  }
	  // 移动后目标继承临时源的当前分片状态，后续编码据此判断追加位置。
	  auto siter = hash_infos.find(op.source);
	  ceph_assert(siter != hash_infos.end());
	  hinfo->update_to(*(siter->second));
	  // 临时源没有可复制的上下文，清掉目标缓存以免沿用被替换对象的属性。
	  if (obc) {
	    auto cobciter = obc_map.find(op.source);
	    ceph_assert(cobciter == obc_map.end());
	    obc->attr_cache.clear();
	  }
	});

      // omap not supported (except 0, handled above)
      // 兼容路径不生成清空、设置头部或更新键值的映射表操作，残留请求会触发断言。
      ceph_assert(!(op.clear_omap));
      ceph_assert(!(op.omap_header));
      ceph_assert(op.omap_updates.empty());

      // 属性值在各片相同，收集设置项批量写入，删除项按键单独排入事务。
      if (!op.attr_updates.empty()) {
	map<string, bufferlist, less<>> to_set;
	for (auto &&j: op.attr_updates) {
	  // 可选值存在就表示设置属性，长度为零的值也应保留。
	  if (j.second) {
	    to_set[j.first] = *(j.second);
	  } else {
	    // 缺值表示删除该键，每个目标分片都要移除同名属性。
	    for (auto &&st : *transactions) {
	      st.second.rmattr(
		coll_t(spg_t(pgid, st.first)),
		ghobject_t(oid, ghobject_t::NO_GEN, st.first),
		j.first);
	    }
	  }
	  // 先从缓存取得本次变更前的值，再把正向操作反映到缓存中。
	  if (obc) {
	    auto citer = obc->attr_cache.find(j.first);
	    // 有日志才为单键更新记录逆操作，先删时已保存的旧值不能被覆盖。
	    if (entry) {
	      // 原键存在时回滚应恢复其内容。
	      if (citer != obc->attr_cache.end()) {
		// won't overwrite anything we put in earlier
		xattr_rollback.insert(
		  make_pair(
		    j.first,
		    std::optional<bufferlist>(citer->second)));
	      } else {
		// won't overwrite anything we put in earlier
		// 原键不存在时记录删除标记，撤销本次新增。
		xattr_rollback.insert(
		  make_pair(
		    j.first,
		    std::nullopt));
	      }
	    }
	    // 缓存跟随新值更新，删除不存在的键时无需操作。
	    if (j.second) {
	      obc->attr_cache[j.first] = *(j.second);
	    } else if (citer != obc->attr_cache.end()) {
	      obc->attr_cache.erase(citer);
	    }
	  } else {
	    // 没有属性缓存就无法提供旧值，此时必须是无需日志的操作。
	    ceph_assert(!entry);
	  }
	}
	// 将汇总的设置项写入每片当前代对象，和前面的逐键删除同属一笔事务。
	for (auto &&st : *transactions) {
	  st.second.setattrs(
	    coll_t(spg_t(pgid, st.first)),
	    ghobject_t(oid, ghobject_t::NO_GEN, st.first),
	    to_set);
	}
	// 即使没有普通属性旧值，也已保存修改前的校验信息。
	ceph_assert(!xattr_rollback.empty());
      }
      // 将旧属性并入日志的撤销描述，纯数据写也可能改变校验属性。
      if (entry && !xattr_rollback.empty()) {
	entry->mod_desc.setattrs(xattr_rollback);
      }

      // 调用方提供分配提示时需把对象级预估换算为单片预估。
      if (op.alloc_hint) {
	/* logical_to_next_chunk_offset() scales down both aligned and
	   * unaligned offsets

	   * we don't bother to roll this back at this time for two reasons:
	   * 1) it's advisory
	   * 2) we don't track the old value */
	// 预计对象大小和单次写入量分别向上对齐到条带，再按每片字节数表示。
	uint64_t object_size = sinfo.logical_to_next_chunk_offset(
	  op.alloc_hint->expected_object_size);
	uint64_t write_size = sinfo.logical_to_next_chunk_offset(
	  op.alloc_hint->expected_write_size);

	// 每片使用相同的换算结果并保留原提示标志，提示本身不进入回滚记录。
	for (auto &&st : *transactions) {
	  st.second.set_alloc_hint(
	    coll_t(spg_t(pgid, st.first)),
	    ghobject_t(oid, ghobject_t::NO_GEN, st.first),
	    object_size,
	    write_size,
	    op.alloc_hint->flags);
	}
      }

      // 在逻辑地址空间拼出完整条带，后插入的更新覆盖同一范围内的旧数据。
      extent_map to_write;
      auto pextiter = partial_extents.find(oid);
      // 有预读结果时先铺入缓存或分片重建得到的旧字节，整条带写可从空集合开始。
      if (pextiter != partial_extents.end()) {
	to_write = pextiter->second;
      }

      // 回滚区间的二元组分别是单个分片内的字节偏移和长度。
      vector<pair<uint64_t, uint64_t> > rollback_extents;
      // 取初始化后的实际整条带逻辑长度，作为备份旧尾部的上界。
      const uint64_t orig_size = hinfo->get_total_logical_size(sinfo);

      // 新长度随写入增长，追加分界只在先截短时下移，用于区分需要备份的覆盖区。
      uint64_t new_size = orig_size;
      uint64_t append_after = new_size;
      ldpp_dout(dpp, 20) << "generate_transactions: new_size start "
        << new_size << dendl;
      // 最低截断点落在原范围内时先收缩，再按后续写入和最终截断长度扩展。
      if (op.truncate && op.truncate->first < new_size) {
	// 这里要求保留的是原对象内容，新初始化对象不能走这条截短路径。
	ceph_assert(!op.is_fresh_object());
	// 向上对齐以保留截断点之前仍有用的最后一个条带。
	new_size = sinfo.logical_to_next_stripe_offset(
	  op.truncate->first);
	ldpp_dout(dpp, 20) << "generate_transactions: new_size truncate down "
			   << new_size << dendl;
	// 截断点不对齐时用零覆盖预读条带的后缀，避免重新扩长时暴露旧内容。
	if (new_size != op.truncate->first) { // 0 the unaligned part
          bufferlist bl;
          bl.append_zero(new_size - op.truncate->first);
          to_write.insert(op.truncate->first, bl.length(), bl);
        }
        // 以对齐后的保留末尾划分追加区，丢弃其后已经无效的预读数据。
        append_after = new_size;
	to_write.erase(
	  new_size,
	  std::numeric_limits<uint64_t>::max() - new_size);

	// 有日志时必须先备份会被截短或部分清零的旧尾部，之后才能截各片。
	if (entry && !op.is_fresh_object()) {
	  // 从截断点所在条带的块首开始保存，连同将被改写的未对齐尾块一起恢复。
	  uint64_t restore_from = sinfo.logical_to_prev_chunk_offset(
	    op.truncate->first);
	  // 先按逻辑字节算到旧末尾的距离，再换成每片需要复制的字节数。
	  uint64_t restore_len = sinfo.aligned_logical_offset_to_chunk_offset(
	    orig_size -
	    sinfo.logical_to_prev_stripe_offset(op.truncate->first));
	  // 截短早于普通覆盖，当前对象尚未登记其他备份区间。
	  ceph_assert(rollback_extents.empty());

	  ldpp_dout(dpp, 20) << "generate_transactions: saving extent "
			     << make_pair(restore_from, restore_len)
			     << dendl;
	  ldpp_dout(dpp, 20) << "generate_transactions: truncating to "
			     << new_size
			     << dendl;
	  // 记下备份位置，稍后和普通覆盖的备份一起写入日志。
	  rollback_extents.emplace_back(
	    make_pair(restore_from, restore_len));
	  // 在每个分片的集合内建立以本次日志版本号命名的备份对象。
	  for (auto &&st : *transactions) {
	    st.second.touch(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, entry->version.version, st.first));
	    // 以相同的分片偏移复制旧尾部，回滚时可按记录的范围原位取回。
	    st.second.clone_range(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, ghobject_t::NO_GEN, st.first),
	      ghobject_t(oid, entry->version.version, st.first),
	      restore_from,
	      restore_len,
	      restore_from);

	  }
	} else {
	  ldpp_dout(dpp, 20) << "generate_transactions: not saving extents"
                                ", fresh object" << dendl;
	}
	// 备份操作排好后才截短当前代，存储层接收的是对齐后的单片长度。
	for (auto &&st : *transactions) {
	  st.second.truncate(
	    coll_t(spg_t(pgid, st.first)),
	    ghobject_t(oid, ghobject_t::NO_GEN, st.first),
	    sinfo.aligned_logical_offset_to_chunk_offset(new_size));
	}
      }

      // 汇总该对象所有普通写的访问提示，后面各段编码写共用同一组标志。
      uint32_t fadvise_flags = 0;
      // 按逻辑偏移处理已整理的更新，后一个区间可利用前面已补齐的末尾。
      for (auto &&extent: op.buffer_updates) {
	using BufferUpdate = PGTransaction::ObjectOperation::BufferUpdate;
	bufferlist bl;
	// 先把不同类型的更新转成可直接覆盖逻辑区间的字节串。
	match(
	  extent.get_val(),
	  // 普通写保留数据和访问提示，多次写的标志按位合并。
	  [&](const BufferUpdate::Write &op) {
	    bl = op.buffer;
	    fadvise_flags |= op.fadvise_flags;
	  },
	  // 显式置零也参与纠删编码，校验块必须反映这些零字节。
	  [&](const BufferUpdate::Zero &) {
	    bl.append_zero(extent.get_len());
	  },
	  // 上层应已拒绝用户范围克隆，内部为回滚生成的范围复制不经过这里。
	  [&](const BufferUpdate::CloneRange &) {
	    ceph_assert(
	      0 ==
	      "CloneRange is not allowed, do_op should have returned ENOTSUPP");
	  });

	// 先固定原区间的右开端点，向前填洞只改变起点和长度。
	uint64_t off = extent.get_off();
	uint64_t len = extent.get_len();
	uint64_t end = off + len;
	ldpp_dout(dpp, 20) << "generate_transactions: adding buffer_update "
			   << make_pair(off, len)
			   << dendl;
	// 空更新不应进入条带拼接，否则可能仅凭偏移扩展对象。
	ceph_assert(len > 0);
	// 写入起点超过当前对齐末尾时，将整个空洞补在本段数据前。
	if (off > new_size) {
	  ceph_assert(off > append_after);
	  // 补零从当前末尾开始，后续移低起点后仍覆盖到原右端点。
	  bl.prepend_zero(off - new_size);
	  len += off - new_size;
	  ldpp_dout(dpp, 20) << "generate_transactions: prepending zeroes to align "
			     << off << "->" << new_size
			     << dendl;
	  off = new_size;
	}
	// 只有越过追加分界的非对齐尾部才能补零，旧条带的未写后缀须保留预读内容。
	if (!sinfo.logical_offset_is_stripe_aligned(end) && (end > append_after)) {
	  // 算出到下一条带边界的缺口，后来的写仍可覆盖这些填充字节。
	  uint64_t aligned_end = sinfo.logical_to_next_stripe_offset(
	    end);
	  uint64_t tail = aligned_end - end;
	  bl.append_zero(tail);
	  ldpp_dout(dpp, 20) << "generate_transactions: appending zeroes to align end "
			     << end << "->" << end+tail
			     << ", len: " << len << "->" << len+tail
			     << dendl;
	  // 同步扩展右端点和缓冲区覆盖长度，使下一轮看到已补齐的末尾。
	  end += tail;
	  len += tail;
	}

	// 以本次更新替换重叠的预读或填充字节，其余部分继续参与编码。
	to_write.insert(off, len, bl);
	// 只在越过已拼好的末尾时增长长度，内部写不改变后续填洞起点。
	if (end > new_size)
	  new_size = end;
      }

      // 最终截断长度超过所有写入的覆盖范围时，还要显式编码扩出的零条带。
      if (op.truncate &&
	  op.truncate->second > new_size) {
	// 这段扩展必须位于追加区，无需保存被覆盖的旧内容。
	ceph_assert(op.truncate->second > append_after);
	// 向上对齐最终长度，扣除已经由前面写入补齐的部分。
	uint64_t truncate_to =
	  sinfo.logical_to_next_stripe_offset(
	    op.truncate->second);
	uint64_t zeroes = truncate_to - new_size;
	bufferlist bl;
	// 从当前末尾连续填零到新边界，并把该边界作为最终编码长度。
	bl.append_zero(zeroes);
	to_write.insert(
	  new_size,
	  zeroes,
	  bl);
	new_size = truncate_to;
	ldpp_dout(dpp, 20) << "generate_transactions: truncating out to "
			   << truncate_to
			   << dendl;
      }

      // 请求插件产生所有数据片和校验片，实际填充的事务由调用方的分片表决定。
      set<int> want;
      for (unsigned i = 0; i < ecimpl->get_chunk_count(); ++i) {
	want.insert(i);
      }
      // 在追加分界处切开跨界写入，只有分界之前的部分可能覆盖保留的旧数据。
      auto to_overwrite = to_write.intersect(0, append_after);
      ldpp_dout(dpp, 20) << "generate_transactions: to_overwrite: "
			 << to_overwrite
			 << dendl;
      // 每个覆盖区间都应已补齐为完整条带，并且不能进入追加区。
      for (auto &&extent: to_overwrite) {
	ceph_assert(extent.get_off() + extent.get_len() <= append_after);
	ceph_assert(sinfo.logical_offset_is_stripe_aligned(extent.get_off()));
	ceph_assert(sinfo.logical_offset_is_stripe_aligned(extent.get_len()));
	// 有日志时先将逻辑覆盖区间换算成各片需要保留的旧块范围。
	if (entry) {
	  uint64_t restore_from = sinfo.aligned_logical_offset_to_chunk_offset(
	    extent.get_off());
	  uint64_t restore_len = sinfo.aligned_logical_offset_to_chunk_offset(
	    extent.get_len());
	  ldpp_dout(dpp, 20) << "generate_transactions: overwriting "
			     << restore_from << "~" << restore_len
			     << dendl;
	  // 若先前截短或其他覆盖已建立备份代，后续区间可直接复用。
	  if (rollback_extents.empty()) {
	    // 首次备份时为每片创建同版本号的备份对象。
	    for (auto &&st : *transactions) {
	      st.second.touch(
		coll_t(spg_t(pgid, st.first)),
		ghobject_t(oid, entry->version.version, st.first));
	    }
	  }
	  // 将单片偏移和长度登记到本对象的回滚清单。
	  rollback_extents.emplace_back(make_pair(restore_from, restore_len));
	  // 在新数据覆盖当前代之前，先把各片对应的旧字节复制到备份代的相同位置。
	  for (auto &&st : *transactions) {
	    st.second.clone_range(
	      coll_t(spg_t(pgid, st.first)),
	      ghobject_t(oid, ghobject_t::NO_GEN, st.first),
	      ghobject_t(oid, entry->version.version, st.first),
	      restore_from,
	      restore_len,
	      restore_from);
	  }
	}
	// 用拼好的完整条带重新生成数据和校验块，覆盖写不能沿用追加式累计校验。
	encode_and_write(
	  pgid,
	  oid,
	  sinfo,
	  ecimpl,
	  want,
	  extent.get_off(),
	  extent.get_val(),
	  fadvise_flags,
	  hinfo,
	  written,
	  transactions,
	  dpp);
      }

      // 取分界及以后的全部新数据，回滚这部分只需截回分界。
      auto to_append = to_write.intersect(
	append_after,
	std::numeric_limits<uint64_t>::max() - append_after);
      ldpp_dout(dpp, 20) << "generate_transactions: to_append: "
			 << to_append
			 << dendl;
      // 按偏移依次编码已补齐的追加条带，空洞和末尾不足一条带的部分已补零。
      for (auto &&extent: to_append) {
	ceph_assert(sinfo.logical_offset_is_stripe_aligned(extent.get_off()));
	ceph_assert(sinfo.logical_offset_is_stripe_aligned(extent.get_len()));
	ldpp_dout(dpp, 20) << "generate_transactions: appending "
			   << extent.get_off() << "~" << extent.get_len()
			   << dendl;
	// 把追加段排入分片事务，是否能续算校验取决于它与当前校验状态所记末尾的关系。
	encode_and_write(
	  pgid,
	  oid,
	  sinfo,
	  ecimpl,
	  want,
	  extent.get_off(),
	  extent.get_val(),
	  fadvise_flags,
	  hinfo,
	  written,
	  transactions,
	  dpp);
      }

      ldpp_dout(dpp, 20) << "generate_transactions: " << oid
			 << " resetting hinfo to logical size "
			 << new_size
			 << dendl;
      // 截短或覆盖留下备份范围时，旧累计校验已不能代表最终内容。
      if (!rollback_extents.empty() && entry) {
	if (entry) {
	  ldpp_dout(dpp, 20) << "generate_transactions: " << oid
			     << " marking rollback extents "
			     << rollback_extents
			     << dendl;
	  // 将备份代和单片范围一起写入撤销描述，回滚时据此定位旧块。
	  entry->mod_desc.rollback_extents(
	    entry->version.version, rollback_extents);
	}
	// 以最终对齐长度重设每片大小，并清除无法靠追加增量维护的校验值。
	hinfo->set_total_chunk_size_clear_hash(
	  sinfo.aligned_logical_offset_to_chunk_offset(new_size));
      } else {
	// 没有区间备份时，初始化和连续追加应已把长度推进到最终值。
	ceph_assert(hinfo->get_total_logical_size(sinfo) == new_size);
      }

      // 只有真正生成追加数据且有日志时才需要记录撤销追加的边界。
      if (entry && !to_append.empty()) {
	ldpp_dout(dpp, 20) << "generate_transactions: marking append "
			   << append_after
			   << dendl;
	// 日志保存的是逻辑字节位置，回滚时由后端换算成当前分片的截断长度。
	entry->mod_desc.append(append_after);
      }

      // 纯删除不应再写属性，重建和普通更新则要保存最终分片状态。
      if (!op.is_delete()) {
	bufferlist hbuf;
	// 序列化当前分片长度及可用的累计校验值，不把后续事务的预计长度写入对象。
	encode(*hinfo, hbuf);
	// 每片当前代都保存同一份校验属性，和该片的数据操作一起交给后端提交。
	for (auto &&i : *transactions) {
	  i.second.setattr(
	    coll_t(spg_t(pgid, i.first)),
	    ghobject_t(oid, ghobject_t::NO_GEN, i.first),
	    ECUtilL::get_hinfo_key(),
	    hbuf);
	}
      }
    });
}
}
