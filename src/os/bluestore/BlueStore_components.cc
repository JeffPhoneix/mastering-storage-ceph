// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/dout.h"
#include "common/debug.h"

#include "BlueStore.h"
#include "BlueStore_objects.h"
#include "BlueStore_components.h"
#include "BlueStore_inlines.h"
#include "Compression.h"
#include "bluestore_common.h"
#include "os/kv.h"
#include "common/pretty_binary.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore

using std::min;
using std::numeric_limits;
using std::less;
using std::list;
using std::map;
using std::max;
using std::ostream;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;

// Garbage Collector
#undef dout_prefix
#define dout_prefix *_dout << "bluestore.GarbageCollector "
#undef dout_context
#define dout_context cct


// 在扩展窗口内模拟搬走压缩残片，按最小分配单元估算每个 Blob 的净收益。
void bluestore::GarbageCollector::process_protrusive_extents(
  const bluestore::ExtentMap& extent_map,
  uint64_t start_offset,
  uint64_t end_offset,
  uint64_t start_touch_offset,
  uint64_t end_touch_offset,
  uint64_t min_alloc_size)
{
  // 外层是旧压缩 Blob 扩出的逻辑范围，必须覆盖本次写的半开区间。
  ceph_assert(start_offset <= start_touch_offset && end_offset >= end_touch_offset);

  // 两端向外对齐到分配单元，才能看到可与残片共用空间的相邻映射。
  uint64_t lookup_start_offset = p2align(start_offset, min_alloc_size);
  uint64_t lookup_end_offset = round_up_to(end_offset, min_alloc_size);

  dout(30) << __func__ << " (hex): [" << std::hex
    << lookup_start_offset << ", " << lookup_end_offset
    << ")" << std::dec << dendl;

  // 从覆盖左边界或紧随其后的映射起，按对象逻辑偏移扫到右边界之前。
  for (auto it = extent_map.seek_lextent(lookup_start_offset);
    it != extent_map.extent_map.end() &&
    it->logical_offset < lookup_end_offset;
    ++it) {
    // 单元编号从零开始，末端减一避免把恰好对齐的下一单元算进来。
    uint64_t alloc_unit_start = it->logical_offset / min_alloc_size;
    uint64_t alloc_unit_end = (it->logical_end() - 1) / min_alloc_size;

    dout(30) << __func__ << " " << *it
      << "alloc_units: " << alloc_unit_start << ".." << alloc_unit_end
      << dendl;

    // 以映射指向的内存对象为键，跨多个不连续片段合并估算。
    Blob* b = it->blob.get();

    // 只有整段落在写区间内才走此分支，跨过任一边界的段仍参与外围扫描。
    if (it->logical_offset >= start_touch_offset &&
      it->logical_end() <= end_touch_offset) {
      // Process extents within the range affected by
      // the current write request.
      // Need to take into account if existing extents
      // can be merged with them (uncompressed case)
      // 区间内的压缩映射不列为搬迁候选，未压缩映射仍能抵扣相邻成本。
      if (!b->get_blob().is_compressed()) {
	// 上一压缩段的末单元已有未压缩数据可合并，撤回那一份新分配预算。
	if (blob_info_counted && used_alloc_unit == alloc_unit_start) {
	  --blob_info_counted->expected_allocations; // don't need to allocate
	  // new AU for compressed
	  // data since another
	  // collocated uncompressed
	  // blob already exists
	  dout(30) << __func__ << " --expected:"
	    << alloc_unit_start << dendl;
	}
	// 记住未压缩段占用的末单元，清掉可被后续映射再次抵扣的记录。
	used_alloc_unit = alloc_unit_end;
	blob_info_counted = nullptr;
      }
    // 写区间外或跨界的压缩段即使不在旧映射列表中也参与估算。
    } else if (b->get_blob().is_compressed()) {

      // additionally we take compressed blobs that were not impacted
      // by the write into account too
      // 首次遇到才用当前引用字节数建账，后续片段沿用扣减后的余额。
      BlobInfo& bi =
	affected_blobs.emplace(
	  b, BlobInfo(b->get_referenced_bytes())).first->second;

      // 同一单元接续时只计新增的单元，首次遇到编号零也要计入。
      int adjust =
	(used_alloc_unit && used_alloc_unit == alloc_unit_start) ? 0 : 1;
      // 首尾编号差加上首单元的份额，得到这段重写预计增加的单元数。
      bi.expected_allocations += alloc_unit_end - alloc_unit_start + adjust;
      dout(30) << __func__ << " expected_allocations="
	<< bi.expected_allocations << " end_au:"
	<< alloc_unit_end << dendl;

      // 保存末单元对应的账目，后续未压缩邻段仍可能修正它。
      blob_info_counted = &bi;
      used_alloc_unit = alloc_unit_end;

      // 映射长度不能超过尚未核销的引用字节，否则下面的无符号减法会回绕。
      ceph_assert(it->length <= bi.referenced_bytes);
      // 只在估算副本中扣掉整段，实际 Blob 的引用和设备分配保持不变。
      bi.referenced_bytes -= it->length;
      dout(30) << __func__ << " affected_blob:" << *b
	<< " unref 0x" << std::hex << it->length
	<< " referenced = 0x" << bi.referenced_bytes
	<< std::dec << dendl;
      // NOTE: we can't move specific blob to resulting GC list here
      // when reference counter == 0 since subsequent extents might
      // decrement its expected_allocation.
      // Hence need to enumerate all the extents first.
      // 首次找到外围映射才初始化起点，避免后来的片段覆盖它。
      if (!bi.collect_candidate) {
	bi.first_lextent = it;
	bi.collect_candidate = true;
      }
      // 终点本身也属于候选，回扫时还要跳过中间属于其他 Blob 的映射。
      bi.last_lextent = it;
    } else {
      // 外围未压缩段同样能承接前一压缩段落在其首单元的数据。
      if (blob_info_counted && used_alloc_unit == alloc_unit_start) {
	// don't need to allocate new AU for compressed data since another
	// collocated uncompressed blob already exists
	--blob_info_counted->expected_allocations;
	dout(30) << __func__ << " --expected_allocations:"
	  << alloc_unit_start << dendl;
      }
      // 留下末单元供下一段去重，未压缩段本身没有搬迁预算可扣。
      used_alloc_unit = alloc_unit_end;
      blob_info_counted = nullptr;
    }
  }

  // 邻接关系全部核算完后，再逐个判断是否值得重写。
  for (auto b_it = affected_blobs.begin();
    b_it != affected_blobs.end();
    ++b_it) {
    Blob* b = b_it->first;
    BlobInfo& bi = b_it->second;
    // 只有所有剩余引用都能由扫描到的片段解释，才预算释放整个压缩 Blob。
    if (bi.referenced_bytes == 0) {
      // 释放量按盘上容量向上取整，不能用解压后的逻辑长度代替。
      uint64_t len_on_disk = b_it->first->get_blob().get_ondisk_capacity();
      int64_t blob_expected_for_release =
	round_up_to(len_on_disk, min_alloc_size) / min_alloc_size;

      dout(30) << __func__ << " " << *(b_it->first)
	<< " expected4release=" << blob_expected_for_release
	<< " expected_allocations=" << bi.expected_allocations
	<< dendl;
      // 用可释放单元减去重写成本，保留负值以表示空间增耗。
      int64_t benefit = blob_expected_for_release - bi.expected_allocations;
      // 单个 Blob 先过收益门槛，调用者还会检查本次写的总收益。
      if (benefit >= g_conf()->bluestore_gc_enable_blob_threshold) {
	// 只有登记过外围片段的记录才有可解引用的首尾迭代器。
	if (bi.collect_candidate) {
	  auto it = bi.first_lextent;
	  bool bExit = false;
	  // 迭代区间包含末项，因此首尾相同也须处理一次。
	  do {
	    // 两个同源片段之间可能夹着其他 Blob，按指针筛回本次目标。
	    if (it->blob.get() == b) {
	      // 保存对象内的字节范围，供后续读回并重写，物理地址由写路径重新决定。
	      extents_to_collect.insert(it->logical_offset, it->length);
	    }
	    // 先检查是否已处理末项，再前进一步，避免漏掉最后一段。
	    bExit = it == bi.last_lextent;
	    ++it;
	  } while (!bExit);
	}
	// 只有达到单体门槛的账目才进入总收益。
	expected_for_release += blob_expected_for_release;
	expected_allocations += bi.expected_allocations;
      }
    }
  }
}

// 在旧映射被清理前，用本次覆盖涉及的压缩 Blob 确定额外扫描范围。
int64_t bluestore::GarbageCollector::estimate(
  uint64_t start_offset,
  uint64_t length,
  const bluestore::ExtentMap& extent_map,
  const bluestore::old_extent_map_t& old_extents,
  uint64_t min_alloc_size)
{

  // 清空逐段扫描状态，两个总量只在构造时置零，写路径为每次写新建估算器。
  affected_blobs.clear();
  extents_to_collect.clear();
  // 空值表示尚未见到任何单元，区别于已经访问过第零单元。
  used_alloc_unit = boost::optional<uint64_t >();
  blob_info_counted = nullptr;

  // 初始窗口等于请求范围，后面只向两侧扩展。
  uint64_t gc_start_offset = start_offset;
  uint64_t gc_end_offset = start_offset + length;

  // 单独保留原写入右界，供判断旧 Blob 是否越过请求范围。
  uint64_t end_offset = start_offset + length;

  // 遍历被替换的旧映射，它们仍持有定位原 Blob 所需的引用。
  for (auto it = old_extents.begin(); it != old_extents.end(); ++it) {
    Blob* b = it->e.blob.get();
    // 未压缩 Blob 不触发窗口扩展，扫描新映射时才考虑其可复用空间。
    if (b->get_blob().is_compressed()) {

      // update gc_start_offset/gc_end_offset if needed
      // 按完整 Blob 的逻辑起止扩展，单看被覆盖的片段会漏掉两侧残留。
      gc_start_offset = min(gc_start_offset, (uint64_t)it->e.blob_start());
      gc_end_offset = std::max(gc_end_offset, (uint64_t)it->e.blob_end());

      auto o = it->e.logical_offset;
      auto l = it->e.length;

      // 读取当前仍被引用的字节数，同一 Blob 可能对应多条旧映射。
      uint64_t ref_bytes = b->get_referenced_bytes();
      // micro optimization to bypass blobs that have no more references
      // 无剩余引用时无需安排搬迁，但上面扩出的扫描范围仍保留。
      if (ref_bytes != 0) {
	dout(30) << __func__ << " affected_blob:" << *b
	  << " unref 0x" << std::hex << o << "~" << l
	  << std::dec << dendl;
	// 按 Blob 去重，避免多条旧映射重复计入引用总量。
	affected_blobs.emplace(b, BlobInfo(ref_bytes));
      }
    }
  }
  dout(30) << __func__ << " gc range(hex): [" << std::hex
    << gc_start_offset << ", " << gc_end_offset
    << ")" << std::dec << dendl;

  // enumerate preceeding extents to check if they reference affected blobs
  // 只有旧压缩数据延伸到请求之外，才需要在更新后的映射中找残片。
  if (gc_start_offset < start_offset || gc_end_offset > end_offset) {
    // 同时传入扩展窗口和原请求，让扫描区分新写入与幸存片段。
    process_protrusive_extents(extent_map,
      gc_start_offset,
      gc_end_offset,
      start_offset,
      end_offset,
      min_alloc_size);
  }
  // 返回预计节省的单元数，是否合并候选范围由写路径决定。
  return expected_for_release - expected_allocations;
}

// LruOnodeCacheShard
namespace bluestore {
// 分片用侵入式链表维护可淘汰顺序，持有额外引用的条目也计入缓存总数。
struct LruOnodeCacheShard : public bluestore::OnodeCacheShard {
  // 链表借用 Onode 自带的挂钩，挂链本身不增加对象引用。
  typedef boost::intrusive::list<
    bluestore::Onode,
    boost::intrusive::member_hook<
      bluestore::Onode,
      boost::intrusive::list_member_hook<>,
      &bluestore::Onode::lru_item> > list_t;

  // 表头保留最近使用的对象，裁剪从表尾取候选。
  list_t lru;

  // 沿用分片基类的锁、计数和年龄桶。
  explicit LruOnodeCacheShard(CephContext *cct) : bluestore::OnodeCacheShard(cct) {}

  // 调用方持分片锁完成索引登记后，在这里同步缓存标志和淘汰顺序。
  void _add(bluestore::Onode* o, int level) override
  {
    // 即使暂时不能进入淘汰链表，也要让后续释放引用的路径认出缓存成员。
    o->set_cached();
    // 仅剩一份固定引用时才立即挂链，额外持有者释放后会再检查。
    if (o->pin_nref == 1) {
      // 正级别放到热端，零或负级别放到优先淘汰的冷端。
      (level > 0) ? lru.push_front(*o) : lru.push_back(*o);
      // 记录入链时的年龄桶，后续移除要扣回同一个桶。
      o->cache_age_bin = age_bins.front();
      *(o->cache_age_bin) += 1;
    }
    // 总数包含尚未挂链的对象，不能用链表长度替代。
    ++num; // we count both pinned and unpinned entries
    dout(20) << __func__ << " " << this << " " << o->oid << " added, num="
             << num << dendl;
  }
  // 从分片撤销缓存资格，索引项由调用方另行处理。
  void _rm(bluestore::Onode* o) override
  {
    // 清标志后，等待这把锁的释放路径不会把它挂回链表。
    o->clear_cached();
    // 被固定的对象可能从未挂链，因此只对在链条目扣桶并摘链。
    if (o->lru_item.is_linked()) {
      *(o->cache_age_bin) -= 1;
      lru.erase(lru.iterator_to(*o));
    }
    // 每次移除都必须对应一次登记，防止分片计数下溢。
    ceph_assert(num);
    --num;
    dout(20) << __func__ << " " << this << " " << " " << o->oid << " removed, num=" << num << dendl;
  }

  // 当固定引用计数降到一时，找到当前负责这个对象的分片再决定是否入链。
  void maybe_unpin(bluestore::Onode* o) override
  {
    LruOnodeCacheShard* ocs = this;
    // 与集合拆分和裁剪互斥，等待期间对象归属仍可能变化。
    ocs->lock.lock();
    // It is possible that during waiting split_cache moved us to different OnodeCacheShard.
    // 每次拿到锁都从对象当前集合复查，防止改动旧分片的链表。
    while (ocs != o->c->get_onode_cache()) {
      // 先放掉过期的分片锁，再转向新分片，避免同时占住两把锁。
      ocs->lock.unlock();
      // all onode cache shards of a store are of the same type
      ocs = static_cast<LruOnodeCacheShard*>(o->c->get_onode_cache());
      ocs->lock.lock();
    }
    // 在归属稳定时一次完成引用复核和链表更新。
    ocs->_maybe_unpin_do(o);
    // 释放实际负责该对象的分片锁，它可能与入口分片不同。
    ocs->lock.unlock();
  }

  // 持锁区分首次解除固定、已有条目刷新和无效占位清理。
  void _maybe_unpin_do(bluestore::Onode* o)
  {
    // 等锁期间可能已被移除或重新取得引用，两种情况都跳过。
    if (o->is_cached() && o->pin_nref == 1) {
      // 未入链的对象尚未计入任何年龄桶。
      if(!o->lru_item.is_linked()) {
        // 对象仍存在就作为近期使用项加入热端。
        if (o->exists) {
	  lru.push_front(*o);
	  // 将新入链条目计入当前年龄桶。
	  o->cache_age_bin = age_bins.front();
	  *(o->cache_age_bin) += 1;
	  dout(20) << __func__ << " " << this << " " << o->oid << " unpinned"
                   << dendl;
        } else {
	  // 未入链且已不存在的占位项直接撤销缓存计数和标志。
	  ceph_assert(num);
	  --num;
	  o->clear_cached();
	  dout(20) << __func__ << " " << this << " " << o->oid << " removed"
                   << dendl;
          // remove will also decrement nref
          // 擦除集合索引会释放它持有的引用，此后不再访问该指针。
          o->c->onode_space._remove(o->oid);
        }
      // 已在链上的存活对象只刷新位置，分片总数不变。
      } else if (o->exists) {
        // move onode within LRU
        lru.erase(lru.iterator_to(*o));
        lru.push_front(*o);
        // 跨过年龄桶边界才需要把计数从旧桶转入当前桶。
        if (o->cache_age_bin != age_bins.front()) {
          *(o->cache_age_bin) -= 1;
          o->cache_age_bin = age_bins.front();
          *(o->cache_age_bin) += 1;
        }
        dout(20) << __func__ << " " << this << " " << o->oid << " touched"
                 << dendl;
      }
    }
  }

  // 持分片锁从冷端裁剪，固定条目可能使最终总数仍高于目标。
  void _trim_to(uint64_t new_size) override
  {
    // 早退比较的是链表长度，即使分片总数更大也可能不裁剪。
    if (new_size >= lru.size()) {
      return; // don't even try
    } 
    // 尝试次数按总数与目标之差计算，遇到固定项也消耗一次。
    uint64_t n = num - new_size; // note: we might get empty LRU
                                 // before n == 0 due to pinned
                                 // entries. And hence being unable
                                 // to reach new_size target.
    // 候选耗尽或尝试次数用完即停，不能从空链表取尾项。
    while (n-- > 0 && lru.size() > 0) {
      // 先摘下最冷条目，再检查它在挂链后是否又取得了引用。
      bluestore::Onode *o = &lru.back();
      lru.pop_back();

      dout(20) << __func__ << "  rm " << o->oid << " "
               << o->nref << " " << o->cached << dendl;

      // 两个分支都已离开链表，先扣除原年龄桶的计数。
      *(o->cache_age_bin) -= 1;
      // 再次被固定时保留索引和总数，等引用下降再由释放路径挂回。
      if (o->pin_nref > 1) {
        dout(20) << __func__ << " " << this << " " << " " << " " << o->oid << dendl;
      } else {
	// 无额外固定引用才真正淘汰，撤销计数后再释放索引引用。
	ceph_assert(num);
        --num;
        o->clear_cached();
        // 从对象所属集合删除映射，可能释放最后一份引用。
        o->c->onode_space._remove(o->oid);
      }
    }
  }
  // 集合拆分持有两端分片锁和额外对象引用，在这里转移缓存记账。
  void _move_pinned(bluestore::OnodeCacheShard *to, bluestore::Onode *o) override
  {
    // 两个集合共用分片时仅索引归属变化，无需重复登记。
    if (to == this) {
      return;
    }
    // 先撤掉源分片的总数及可能存在的链表位置。
    _rm(o);
    // 迁移期间必须还有额外引用托住对象。
    ceph_assert(o->nref > 1);
    // 在目标分片重新登记，仍被固定时要等释放引用才入链。
    to->_add(o, 0);
  }
  // 在同一分片快照下累加总量和未在淘汰链上的数量。
  void add_stats(uint64_t *onodes, uint64_t *pinned_onodes) override
  {
    // 避免在摘链和更新总数之间取到不一致的差值。
    std::lock_guard l(lock);
    *onodes += num;
    *pinned_onodes += num - lru.size();
  }
#ifdef DEBUG_CACHE
  void _audit(const char *when) override
  {
  }
#endif
};
}

// OnodeCacheShard
// 创建对象元数据分片，当前实现不按传入的策略名称切换算法。
bluestore::OnodeCacheShard* bluestore::OnodeCacheShard::create(
  CephContext* cct,
  std::string type,
  PerfCounters* logger)
{
  bluestore::OnodeCacheShard* c = nullptr;
  // Currently we only implement an LRU cache for onodes
  c = new LruOnodeCacheShard(cct);
  // 复用调用方提供的性能计数器，返回新建分片交由上层管理。
  c->logger = logger;
  return c;
}

// TransContext
// 为写中缓存登记完成时要复查的对象范围，返回值决定调用方是否仍需等待。
bool bluestore::TransContext::add_writing(Onode* o, uint32_t off, uint32_t len)
{
  // 缓存路径持分片锁进入，此锁让登记与收尾取走整表互斥。
  std::lock_guard l(writings_lock);

  // Need to indicate non-initial observers that we're done.
  // 曾经登记过却已空表，说明收尾已取走列表，迟到的缓存项须立即转干净或丢弃。
  if (were_writings && writings.empty()) {
    return false;
  }
  // 记录对象和字节范围，缓存拆分后原缓冲指针可能已失效。
  writings.emplace_back(o, off, len);
  // 区分首次登记前的空表和完成后的空表。
  were_writings = true;
  return true;
}

// 事务进入最终收尾时逐段结束缓存写入，提交回调可能已经排队。
void bluestore::TransContext::finish_writing()
{
  write_list_t finished;
  {
    // 与并发登记共用同一把锁，交换后迟到的登记能识别收尾状态。
    std::lock_guard l(writings_lock);
    // 将所有待处理项交给局部列表，避免持登记锁再去获取缓存锁。
    finished.swap(writings);
  }
  // 逐段重新定位当前缓存，后续写覆盖的部分不能被旧事务清理。
  for (auto& e : finished) {
    // 由对象复核分片归属，再只清理仍属于本事务的写中缓冲。
    e.onode->finish_write(this, e.offset, e.length);
  }
}

// WriteContext

// 判断复用同一 Blob 时，候选区间是否和已计划写占用相同分配单元。
/// Checks for writes to the same pextent within a blob
bool bluestore::WriteContext::has_conflict(
  BlobRef b,
  uint64_t loffs,
  uint64_t loffs_end,
  uint64_t min_alloc_size)
{
  // 调用方传入已按最小分配单元对齐的逻辑起点和排他终点。
  ceph_assert((loffs % min_alloc_size) == 0);
  ceph_assert((loffs_end % min_alloc_size) == 0);
  // 只检查本次写计划中尚待分配的条目。
  for (auto w : writes) {
    // 即使逻辑单元相同，写入其他 Blob 也不构成这里检查的冲突。
    if (b == w.b) {
      // 将已有写的原始字节区间向两端取整，覆盖可能共用的整个单元。
      auto loffs2 = p2align(w.logical_offset, min_alloc_size);
      auto loffs2_end = p2roundup(w.logical_offset + w.length0, min_alloc_size);
      // 任一半开区间包含另一段起点即冲突，恰好首尾相接可以共存。
      if ((loffs <= loffs2 && loffs_end > loffs2) ||
	(loffs >= loffs2 && loffs < loffs2_end)) {
	return true;
      }
    }
  }
  // 没有同一 Blob 的重叠计划，调用方可继续判断能否复用。
  return false;
}

// DeferredBatch
#undef dout_prefix
#define dout_prefix *_dout << "bluestore.DeferredBatch(" << this << ") "
#undef dout_context
#define dout_context cct

// 在排序器的待提交批次中按物理偏移合并写入，较晚加入的数据覆盖较早的数据。
void bluestore::DeferredBatch::prepare_write(
  CephContext* cct,
  uint64_t seq, uint64_t offset, uint64_t length,
  bufferlist::const_iterator& blp)
{
  // 先裁掉旧映射的交集，保留新写两侧仍有效的字节。
  _discard(cct, offset, length);
  // 以设备字节偏移建立新段，相同起点的旧条目应已被清除。
  auto i = iomap.insert(std::make_pair(offset, deferred_io()));
  ceph_assert(i.second);  // this should be a new insertion
  // 保留来源事务序号，覆盖优先级由加入顺序决定。
  i.first->second.seq = seq;
  // 从操作数据的当前位置消耗本段长度，下一物理段接着读取。
  blp.copy(length, i.first->second.bl);
  // 将留下的缓冲计入延迟写内存池，实际设备提交由批次统一发起。
  i.first->second.bl.reassign_to_mempool(
    mempool::mempool_bluestore_writing_deferred);
  dout(20) << __func__ << " seq " << seq
    << " 0x" << std::hex << offset << "~" << length
    << " crc " << i.first->second.bl.crc32c(-1)
    << std::dec << dendl;
#ifdef DEBUG_DEFERRED
  seq_bytes[seq] += length;
  _audit(cct);
#endif
}

// 仅裁剪待提交批次的内存映射，不向设备发出空间释放请求。
void bluestore::DeferredBatch::_discard(
  CephContext* cct, uint64_t offset, uint64_t length)
{
  generic_dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
    << std::dec << dendl;
  [[maybe_unused]] uint64_t delta;
  // 先找起点不小于新写起点的段，它的前驱也可能跨入覆盖区。
  auto p = iomap.lower_bound(offset);
  // 只有存在前驱才可回退，互不重叠的旧段中至多一个从左侧跨入。
  if (p != iomap.begin()) {
    --p;
    auto end = p->first + p->second.bl.length();
    // 前驱恰在新起点结束时无交集，不必切分。
    if (end > offset) {
      bufferlist head;
      // 保留新写之前的前缀，仍沿用原物理起点。
      head.substr_of(p->second.bl, 0, offset - p->first);
      dout(20) << __func__ << "  keep head " << p->second.seq
	<< " 0x" << std::hex << p->first << "~" << p->second.bl.length()
	<< " -> 0x" << head.length() << std::dec << dendl;
      // 新范围完全落在旧段内部时，右侧还需独立保留一段。
      if (end > offset + length) {
	bufferlist tail;
	// 从旧缓冲内相对新写右界的位置截取未覆盖后缀。
	tail.substr_of(p->second.bl, offset + length - p->first,
	  end - (offset + length));
	dout(20) << __func__ << "  keep tail " << p->second.seq
	  << " 0x" << std::hex << p->first << "~" << p->second.bl.length()
	  << " -> 0x" << tail.length() << std::dec << dendl;
	// 后缀改用新写排他终点作键，并继承旧事务序号。
	auto& n = iomap[offset + length];
	n.bl.swap(tail);
	n.seq = p->second.seq;
	delta = length;
      }
      else {
	delta = end - offset;
      }
#if defined(DEBUG_DEFERRED)
      auto i = seq_bytes.find(p->second.seq);
      ceph_assert(i != seq_bytes.end());
      i->second -= delta;
      ceph_assert(i->second >= 0);
#endif
      // 旧键只保留左侧数据，右侧若存在已另立映射。
      p->second.bl.swap(head);
    }
    // 回到起点不早于新写的第一段，刚拆出的后缀也会接受边界检查。
    ++p;
  }
  // 按物理偏移依次删除覆盖区内的旧键。
  while (p != iomap.end()) {
    // 起点已达排他右界，后面的段都不会相交。
    if (p->first >= offset + length) {
      break;
    }
    auto end = p->first + p->second.bl.length();
    // 最后一个相交段可能只被覆盖前缀。
    if (end > offset + length) {
      // 按字节算出要跳过的前缀和仍需写出的后缀长度。
      unsigned drop_front = offset + length - p->first;
      unsigned keep_tail = end - (offset + length);
      dout(20) << __func__ << "  truncate front " << p->second.seq
	<< " 0x" << std::hex << p->first << "~" << p->second.bl.length()
	<< " drop_front 0x" << drop_front << " keep_tail 0x" << keep_tail
	<< " to 0x" << (offset + length) << "~" << keep_tail
	<< std::dec << dendl;
      // 先在新右界保存后缀及原序号，随后才能安全删除旧键。
      auto& s = iomap[offset + length];
      s.seq = p->second.seq;
      s.bl.substr_of(p->second.bl, drop_front, keep_tail);
      delta = drop_front;
    }
    else {
      dout(20) << __func__ << "  drop " << p->second.seq
	<< " 0x" << std::hex << p->first << "~" << p->second.bl.length()
	<< std::dec << dendl;
      delta = p->second.bl.length();
    }
#if defined(DEBUG_DEFERRED)
    auto i = seq_bytes.find(p->second.seq);
    ceph_assert(i != seq_bytes.end());
    i->second -= delta;
    ceph_assert(i->second >= 0);
#endif
    // 完全覆盖时整段丢弃，部分覆盖时只留下刚建立的新键，继续检查后继。
    p = iomap.erase(p);
  }
}

#if defined(DEBUG_DEFERRED)
void bluestore::DeferredBatch::_audit(CephContext* cct)
{
  map<uint64_t, int> sb;
  for (auto p : seq_bytes) {
    sb[p.first] = 0;  // make sure we have the same set of keys
  }
  uint64_t pos = 0;
  for (auto& p : iomap) {
    ceph_assert(p.first >= pos);
    sb[p.second.seq] += p.second.bl.length();
    pos = p.first + p.second.bl.length();
  }
  ceph_assert(sb == seq_bytes);
}
#endif

//BigDeferredWriteContext
// 试算当前可变 Blob 能承接多少大写数据，成功后还须复核物理段覆盖方式。
bool bluestore::BigDeferredWriteContext::can_defer(
  bluestore::extent_map_t::iterator ep,
  uint64_t prefer_deferred_size,
  uint64_t block_size,
  uint64_t offset,
  uint64_t l)
{
  bool res = false;
  auto& blob = ep->blob->get_blob();
  // 逻辑起点不能早于 Blob，且只有可修改的 Blob 才能原位覆盖。
  if (offset >= ep->blob_start() &&
    blob.is_mutable()) {
    // 保留对象偏移供补读使用，另换算出 Blob 内的相对字节偏移。
    off = offset;
    b_off = offset - ep->blob_start();
    // 用设备块和校验要求决定补齐粒度。
    uint64_t chunk_size = blob.get_chunk_size(block_size);
    uint64_t ondisk = blob.get_ondisk_capacity();
    // 本段最多吃掉从起点到盘上容量末尾的字节，剩余部分交给调用方另找映射。
    used = std::min(l, ondisk - b_off);

    // will read some data to fill out the chunk?
    // 计算首尾为凑足完整块需补读的旧字节，边界已对齐时对应长度为零。
    head_read = p2phase<uint64_t>(b_off, chunk_size);
    tail_read = p2nphase<uint64_t>(b_off + used, chunk_size);
    // 将物理映射的起点前移到首块边界，原请求起点仍保存在 off。
    b_off -= head_read;

    // 后续校验与覆盖要求起点和补齐后的总长度都按块对齐。
    ceph_assert(b_off % chunk_size == 0);
    ceph_assert(blob_aligned_len() % chunk_size == 0);

    // 补齐后必须严格小于延迟写阈值，且整个范围已有物理分配。
    res = blob_aligned_len() < prefer_deferred_size &&
      blob_aligned_len() <= ondisk &&
      blob.is_allocated(b_off, blob_aligned_len());
    // 通过预检才持有目标 Blob，供下一阶段映射和更新逻辑区间。
    if (res) {
      blob_ref = ep->blob;
      blob_start = ep->blob_start();
    }
  }
  // 预检失败时调用方回到常规写入选择，不能仅凭 used 判断可延迟。
  return res;
}
// 将补齐范围映射成设备写段，任一完整物理段被覆盖就放弃该方案。
bool bluestore::BigDeferredWriteContext::apply_defer()
{
  // 逐段比较原物理范围与本次映射出的交集。
  int r = blob_ref->get_blob().map(
    b_off, blob_aligned_len(),
    [&](const bluestore_pextent_t& pext,
      uint64_t offset,
      uint64_t length) {
	// apply deferred if overwrite breaks blob continuity only.
	// if it totally overlaps some pextent - fallback to regular write
	// 原段任一端仍有剩余时，原位覆盖可以避免把该段切碎。
	if (pext.offset < offset ||
	  pext.end() > offset + length) {
	  // 只收集实际覆盖的设备字节区间，暂不提交写入。
	  res_extents.emplace_back(bluestore_pextent_t(offset, length));
	  return 0;
	}
	// 整段都被覆盖时终止遍历，让上层改走常规写路径。
	return -1;
    });
  // 失败前可能已追加部分结果，调用方只在所有候选都成功后才使用它们。
  return r >= 0;
}



