// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "bluestore_types.h"
#include "common/Formatter.h"
#include "common/Checksummer.h"
#include "include/container_ios.h"
#include "osd/osd_types.h"
#include "include/stringify.h"

using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::string;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::Formatter;

namespace bluestore_decode {

// 正常读写默认遇到解码断言失败就终止，策略只影响当前线程。
thread_local bool throw_on_failure = false;

// 根据线程策略分派解码失败，保留出错表达式和源码位置。
void assert_fail(const char* assertion, const char* file,
                              int line, const char* func)
{
  // 仅显式启用容错的作用域把损坏输入交给上层捕获。
  if (throw_on_failure) {
    throw ceph::buffer::malformed_input(
      std::string("decode assert failure: ") + assertion +
      " at " + file + ":" + std::to_string(line));
  }
  // 默认路径连同函数名交给致命断言处理器，没有本地重试。
  ::ceph::__ceph_assert_fail(assertion, file, line, func);
}

} // namespace bluestore_decode

//bluestore_stats_t

std::ostream& operator<<(std::ostream& out, const bluestore_stats_t& s)
{
  out << "(" << s.num_objects << " objects, "
      << s.num_sharded_objects << " sharded objects, "
      << s.num_extents << " extents, "
      << s.num_blobs << " blobs, "
      << s.num_spanning_blobs << " spanning blobs, "
      << s.num_shared_blobs << " shared blobs, "
      << s.warnings_found << " warnings found, "
      << s.errors_found << " errors found"
      << ")";
  return out;
}

void bluestore_stats_t::dump(Formatter* f) const
{
  f->dump_unsigned("num_objects", num_objects);
  f->dump_unsigned("num_sharded_objects", num_sharded_objects);
  f->dump_unsigned("num_extents", num_extents);
  f->dump_unsigned("num_blobs", num_blobs);
  f->dump_unsigned("num_spanning_blobs", num_spanning_blobs);
  f->dump_unsigned("num_shared_blobs", num_shared_blobs);
  f->dump_unsigned("warnings_found", warnings_found);
  f->dump_unsigned("errors_found", errors_found);
}

// bluestore_bdev_label_t

// 生成设备标签的文本前缀和二进制主体，实际写盘由调用者负责。
void bluestore_bdev_label_t::encode(bufferlist& bl) const
{
  // be slightly friendly to someone who looks at the device
  // 固定标识行与带换行的 UUID 合计占六十字节，解码依赖这一宽度。
  bl.append("bluestore block device\n");
  bl.append(stringify(osd_uuid));
  bl.append("\n");
  // 主体按版本二写出，保留版本一读者可识别的公共字段。
  ENCODE_START(2, 1, bl);
  // 二进制 UUID 才是解码时取用的设备归属标识。
  encode(osd_uuid, bl);
  encode(size, bl);
  encode(btime, bl);
  encode(description, bl);
  // 将扩展键值表放在旧版字段之后。
  encode(meta, bl);
  // 回填主体长度，外层随后对包含文本前缀的标签计算校验码。
  ENCODE_FINISH(bl);
}

// 按标签格式推进迭代器，留给调用者继续读取尾随校验码。
void bluestore_bdev_label_t::decode(bufferlist::const_iterator& p)
{
  // 跳过两行展示文字，此处不解析或比对文本 UUID。
  p += 60u; // see above
  DECODE_START(2, p);
  // 依次恢复设备归属、容量、创建时间和用途。
  decode(osd_uuid, p);
  decode(size, p);
  decode(btime, p);
  decode(description, p);
  // 旧版主体没有扩展表，读取时保留目标对象原有的该字段。
  if (struct_v >= 2) {
    decode(meta, p);
  }
  // 越过本版本未消费的主体尾部，定位到标签主体之后。
  DECODE_FINISH(p);
}

void bluestore_bdev_label_t::dump(Formatter *f) const
{
  f->dump_stream("osd_uuid") << osd_uuid;
  f->dump_unsigned("size", size);
  f->dump_stream("btime") << btime;
  f->dump_string("description", description);
  for (auto& i : meta) {
    f->dump_string(i.first.c_str(), i.second);
  }
}

list<bluestore_bdev_label_t> bluestore_bdev_label_t::generate_test_instances()
{
  list<bluestore_bdev_label_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().size = 123;
  o.back().btime = utime_t(4, 5);
  o.back().description = "fakey";
  o.back().meta["foo"] = "bar";
  return o;
}

ostream& operator<<(ostream& out, const bluestore_bdev_label_t& l)
{
  return out << "bdev(osd_uuid " << l.osd_uuid
	     << ", size 0x" << std::hex << l.size << std::dec
	     << ", btime " << l.btime
	     << ", desc " << l.description
	     << ", " << l.meta.size() << " meta"
	     << ")";
}

// cnode_t

void bluestore_cnode_t::dump(Formatter *f) const
{
  f->dump_unsigned("bits", bits);
}

std::list<bluestore_cnode_t> bluestore_cnode_t::generate_test_instances()
{
  std::list<bluestore_cnode_t> o;
  o.push_back(bluestore_cnode_t());
  o.push_back(bluestore_cnode_t(0));
  o.push_back(bluestore_cnode_t(123));
  return o;
}

ostream& operator<<(ostream& out, const bluestore_cnode_t& l)
{
  return out << "cnode(bits " << l.bits << ")";
}

// bluestore_extent_ref_map_t

void bluestore_extent_ref_map_t::_check() const
{
  uint64_t pos = 0;
  unsigned refs = 0;
  for (const auto &p : ref_map) {
    if (p.first < pos)
      ceph_abort_msg("overlap");
    if (p.first == pos && p.second.refs == refs)
      ceph_abort_msg("unmerged");
    pos = p.first + p.second.length;
    refs = p.second.refs;
  }
}

// 仅把相接且引用次数一致的两段压成一条记录。
void bluestore_extent_ref_map_t::_maybe_merge_left(
  map<uint64_t,record_t>::iterator& p)
{
  // 第一段没有前驱，不能向左移动迭代器。
  if (p == ref_map.begin())
    return;
  auto q = p;
  --q;
  // 相同计数也不能跨越无引用的空隙合并。
  if (q->second.refs == p->second.refs &&
      q->first + q->second.length == p->first) {
    q->second.length += p->second.length;
    // 删除右段后，调用方必须从仍有效的左段继续遍历。
    ref_map.erase(p);
    p = q;
  }
}

// 为共享物理区间增加引用，按请求边界拆段并在更新后合并。
void bluestore_extent_ref_map_t::get(uint64_t offset, uint32_t length)
{
  // 找到首个起点不小于请求位置的段，再检查前驱是否覆盖起点。
  auto p = ref_map.lower_bound(offset);
  if (p != ref_map.begin()) {
    --p;
    // 前驱恰好在起点结束时没有交集，应从后一段开始。
    if (p->first + p->second.length <= offset) {
      ++p;
    }
  }
  // 每轮只消费尚未记账的前缀，偏移前移且剩余长度递减。
  while (length > 0) {
    // 后方已无记录，整个余量均为首次引用。
    if (p == ref_map.end()) {
      // nothing after offset; add the whole thing.
      p = ref_map.insert(
	map<uint64_t,record_t>::value_type(offset, record_t(length, 1))).first;
      break;
    }
    // 先填补到下一段之前的空隙，不能把已有引用覆盖掉。
    if (p->first > offset) {
      // gap
      uint64_t newlen = std::min<uint64_t>(p->first - offset, length);
      // 新段从一次引用开始，最多覆盖本次请求的剩余长度。
      p = ref_map.insert(
	map<uint64_t,record_t>::value_type(offset,
					   record_t(newlen, 1))).first;
      offset += newlen;
      length -= newlen;
      // 相邻的单引用区间可以合并，再转到原来的下一段。
      _maybe_merge_left(p);
      ++p;
      continue;
    }
    // 请求从旧段中间开始，左侧未覆盖部分保持原计数。
    if (p->first < offset) {
      // split off the portion before offset
      ceph_assert(p->first + p->second.length > offset);
      // 先算右侧长度，再缩短原记录，避免丢失旧终点。
      uint64_t left = p->first + p->second.length - offset;
      p->second.length = offset - p->first;
      // 右侧继承旧计数，接下来只在请求范围内递增。
      p = ref_map.insert(map<uint64_t,record_t>::value_type(
			   offset, record_t(left, p->second.refs))).first;
      // continue below
    }
    // 完成补洞和拆分后，当前记录必须从待更新位置开始。
    ceph_assert(p->first == offset);
    // 请求在段内结束，先把未触及的后缀按原计数另存。
    if (length < p->second.length) {
      ref_map.insert(make_pair(offset + length,
			       record_t(p->second.length - length,
					p->second.refs)));
      // 截短当前段后只为覆盖的前缀增加一次引用。
      p->second.length = length;
      ++p->second.refs;
      break;
    }
    // 完整覆盖时先用原段长度推进游标，再尝试向左合并。
    ++p->second.refs;
    offset += p->second.length;
    length -= p->second.length;
    _maybe_merge_left(p);
    ++p;
  }
  // 最后检查停止位置与左邻的边界，包括刚追加的新段。
  if (p != ref_map.end())
    _maybe_merge_left(p);
  //_check();
}

// 撤销一次共享引用，只向输出追加失去最后引用的物理范围。
void bluestore_extent_ref_map_t::put(
  uint64_t offset, uint32_t length,
  PExtentVector *release,
  bool *maybe_unshared)
{
  //NB: existing entries in 'release' container must be preserved!
  // 先假定可解除共享，遇到任一仍有多重引用的部分就排除。
  bool unshared = true;
  auto p = ref_map.lower_bound(offset);
  // 没有精确起点时必须由前驱覆盖，释放请求不能从空隙开始。
  if (p == ref_map.end() || p->first > offset) {
    // 连前驱都不存在，说明本次扣减没有对应记录。
    if (p == ref_map.begin()) {
      ceph_abort_msg("put on missing extent (nothing before)");
    }
    --p;
    // 前驱未覆盖起点也属于引用账目错误，直接终止。
    if (p->first + p->second.length <= offset) {
      ceph_abort_msg("put on missing extent (gap)");
    }
  }
  // 切出不受扣减影响的左段，并保留它的原始引用数。
  if (p->first < offset) {
    uint64_t left = p->first + p->second.length - offset;
    p->second.length = offset - p->first;
    // 左段仍有多重引用时，后续无需再为解除共享扫描全表。
    if (p->second.refs != 1) {
      unshared = false;
    }
    // 复制原计数到右段，使循环从精确起点开始。
    p = ref_map.insert(map<uint64_t,record_t>::value_type(
			 offset, record_t(left, p->second.refs))).first;
  }
  // 调用者必须保证整个范围已有引用，逐段扣减不能跨洞。
  while (length > 0) {
    ceph_assert(p->first == offset);
    // 请求只覆盖当前段前部，后缀继续按原计数持有。
    if (length < p->second.length) {
      // 未扣减的后缀若仍共享，整张表就不能解除共享。
      if (p->second.refs != 1) {
	unshared = false;
      }
      // 先登记后缀，以免缩短或删除当前段时丢失剩余范围。
      ref_map.insert(make_pair(offset + length,
			       record_t(p->second.length - length,
					p->second.refs)));
      // 前缀还有其他持有者，只缩短记录并减一次引用。
      if (p->second.refs > 1) {
	p->second.length = length;
	--p->second.refs;
	// 减完仍超过一次引用时保留共享状态。
	if (p->second.refs != 1) {
	  unshared = false;
	}
	// 扣减后前缀可能与左邻计数相同。
	_maybe_merge_left(p);
      } else {
	// 最后一个引用消失时只报告本次覆盖的前缀，允许省略输出。
	if (release)
	  release->push_back(bluestore_pextent_t(p->first, length));
	// 已另存后缀，可以移除原记录。
	ref_map.erase(p);
      }
      // 请求已在段内结束，直接进入可选的全表检查。
      goto out;
    }
    // 先消费本段长度，随后合并或删除都会改变当前记录。
    offset += p->second.length;
    length -= p->second.length;
    // 整段仍有持有者时只更新计数，不报告可回收空间。
    if (p->second.refs > 1) {
      --p->second.refs;
      // 只要有一段仍被多次引用，就可省去全表复查。
      if (p->second.refs != 1) {
	unshared = false;
      }
      // 先归并再前进，合并可能改写当前迭代器。
      _maybe_merge_left(p);
      ++p;
    } else {
      // 整段归零时追加设备区间，保留调用方先前收集的结果。
      if (release)
	release->push_back(bluestore_pextent_t(p->first, p->second.length));
      // 删除前先取得后继，以便继续处理余量。
      ref_map.erase(p++);
    }
  }
  // 边界正好落在两段之间时，右邻也可能与更新后的左段合并。
  if (p != ref_map.end())
    _maybe_merge_left(p);
  //_check();
out:
  // 仅在调用者需要解除共享提示时检查未触及的记录。
  if (maybe_unshared) {
    // 局部尚未排除解除共享，仍需确认请求之外没有多重引用。
    if (unshared) {
      // we haven't seen a ref != 1 yet; check the whole map.
      for (auto& p : ref_map) {
	// 找到一处反例即可结束检查。
	if (p.second.refs != 1) {
	  unshared = false;
	  break;
	}
      }
    }
    // 空表也会把解除共享提示置为真，实际归属仍须由调用方判断。
    *maybe_unshared = unshared;
  }
}

/// Inspects reference region at specified offset.
/// If reference region is located, returns its reference count and
/// distance from offset to the end of the region.
/// If reference region is not located, returns 0 reference count and
/// distance to the next region.
/// If offset is beyond last region, returns 0 for both
/// reference count and the distance.
bluestore_extent_ref_map_t::debug_len_cnt bluestore_extent_ref_map_t::debug_peek(uint64_t offset) const
{
  // locate offset
  auto p = ref_map.lower_bound(offset);
  if (p != ref_map.end() && p->first == offset) {
    // direct request for us
    return {p->second.length, p->second.refs};
  }
  if (p != ref_map.begin()) {
    --p;
    if (p->first + p->second.length <= offset) {
      // nah, it ends too soon, we landed in a hole
      ++p;
      if (p != ref_map.end()) {
	// there is a region after
	return {uint32_t(p->first - offset), 0};
      } else {
	// nothing after
	return {0, 0};
      }
    } else {
      // we're in the range
      return {uint32_t((p->first + p->second.length) - offset), p->second.refs};
    }
  } else {
    return {uint32_t(p->first - offset), 0};
  }
}

// 检查请求的每个字节是否都有引用，允许中途改变引用次数。
bool bluestore_extent_ref_map_t::contains(uint64_t offset, uint32_t length) const
{
  auto p = ref_map.lower_bound(offset);
  // 未命中精确起点时，只有前驱可能包含首字节。
  if (p == ref_map.end() || p->first > offset) {
    // 请求从第一条记录之前开始，首字节就没有覆盖。
    if (p == ref_map.begin()) {
      return false; // nothing before
    }
    --p;
    // 半开区间的终点不覆盖请求起点。
    if (p->first + p->second.length <= offset) {
      return false; // gap
    }
  }
  // 每轮消去一段已证实连续覆盖的前缀。
  while (length > 0) {
    // 范围尚未走完却已用尽记录，尾部缺少引用。
    if (p == ref_map.end())
      return false;
    // 下一段起点超过游标意味着中途有洞。
    if (p->first > offset)
      return false;
    // 当前段覆盖到请求末尾就可提前成功。
    if (p->first + p->second.length >= offset + length)
      return true;
    // 首段可能从中间开始，只扣除实际重叠的字节。
    uint64_t overlap = p->first + p->second.length - offset;
    offset += overlap;
    length -= overlap;
    ++p;
  }
  return true;
}

// 查找首个可能与请求相交的段，无需验证后续是否连续。
bool bluestore_extent_ref_map_t::intersects(
  uint64_t offset,
  uint32_t length) const
{
  auto p = ref_map.lower_bound(offset);
  // 优先检查覆盖请求起点的前驱。
  if (p != ref_map.begin()) {
    --p;
    // 前驱在请求前已结束时，恢复到首个右侧候选段。
    if (p->first + p->second.length <= offset) {
      ++p;
    }
  }
  // 越过最后一段且没有重叠前驱，查询落空。
  if (p == ref_map.end())
    return false;
  // 候选段从请求右端或更后开始，边界相接也不算相交。
  if (p->first >= offset + length)
    return false;
  return true;  // intersects p!
}

void bluestore_extent_ref_map_t::dump(Formatter *f) const
{
  f->open_array_section("ref_map");
  for (auto& p : ref_map) {
    f->open_object_section("ref");
    f->dump_unsigned("offset", p.first);
    f->dump_unsigned("length", p.second.length);
    f->dump_unsigned("refs", p.second.refs);
    f->close_section();
  }
  f->close_section();
}

list<bluestore_extent_ref_map_t> bluestore_extent_ref_map_t::generate_test_instances()
{
  list<bluestore_extent_ref_map_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().get(10, 10);
  o.back().get(18, 22);
  o.back().get(20, 20);
  o.back().get(10, 25);
  o.back().get(15, 20);
  return o;
}

ostream& operator<<(ostream& out, const bluestore_extent_ref_map_t& m)
{
  out << "ref_map(";
  for (auto p = m.ref_map.begin(); p != m.ref_map.end(); ++p) {
    if (p != m.ref_map.begin())
      out << ",";
    out << std::hex << "0x" << p->first << "~" << p->second.length << std::dec
	<< "=" << p->second.refs;
  }
  out << ")";
  return out;
}

// bluestore_blob_use_tracker_t
// 复制跟踪粒度及有效计数，避免两个 Blob 共用可变数组。
bluestore_blob_use_tracker_t::bluestore_blob_use_tracker_t(
  const bluestore_blob_use_tracker_t& tracker)
 : au_size{tracker.au_size},
   num_au(0),
   alloc_au(0),
   bytes_per_au{nullptr}
{
  // 多单元模式按有效槽数分配，省去源端裁尾后闲置的容量。
  if (tracker.num_au > 0) {
    allocate(tracker.num_au);
    // 复制每个单元的引用字节，保留局部回收所需的分布。
    std::copy(tracker.bytes_per_au, tracker.bytes_per_au + num_au, bytes_per_au);
  } else {
    // 单计数模式只需复制内嵌值。
    total_bytes = tracker.total_bytes;
  }
}

// 用源跟踪状态完整替换目标已有状态。
bluestore_blob_use_tracker_t&
bluestore_blob_use_tracker_t::operator=(const bluestore_blob_use_tracker_t& rhs)
{
  // 自赋值时不能清空随后还要读取的计数。
  if (this == &rhs) {
    return *this;
  }
  // 归还旧数组后再切换跟踪粒度。
  clear();
  au_size = rhs.au_size;
  // 数组模式重新分配并复制有效区间。
  if (rhs.num_au > 0) {
    allocate( rhs.num_au);
    std::copy(rhs.bytes_per_au, rhs.bytes_per_au + num_au, bytes_per_au);
  } else {
    // 内嵌模式沿用清空后为零的槽数和容量。
    total_bytes = rhs.total_bytes;
  }
  return *this;
}

// 为多单元跟踪建立独占数组并登记内存池用量。
void bluestore_blob_use_tracker_t::allocate(uint32_t au_count)
{
  // 数组必须非空，且旧的有效槽和分配容量都应已移交或释放。
  ceph_assert(au_count != 0);
  ceph_assert(num_au == 0);
  ceph_assert(alloc_au == 0);
  // 新数组的有效范围起初与分配容量一致。
  num_au = alloc_au = au_count;
  bytes_per_au = new uint32_t[alloc_au];
  // 原生数组单独按元素数和总字节数计入缓存内存池。
  mempool::get_pool(
    mempool::pool_index_t(mempool::mempool_bluestore_cache_other)).
      adjust_count(alloc_au, sizeof(uint32_t) * alloc_au);

  // 初始没有逻辑引用，避免把未初始化值计入空间占用。
  for (uint32_t i = 0; i < num_au; ++i) {
    bytes_per_au[i] = 0;
  }
}

// 按分配时的槽数归还数组，抵消对应的内存统计。
void bluestore_blob_use_tracker_t::release(uint32_t au_count, uint32_t* ptr) {
  // 零容量表示没有堆数组，联合体内可能存放的是总量。
  if (au_count) {
    delete[] ptr;
    // 释放后按原分配规模扣减元素数和字节数。
    mempool::get_pool(
      mempool::pool_index_t(mempool::mempool_bluestore_cache_other)).
        adjust_count(-(int32_t)au_count, -(int32_t)(sizeof(uint32_t) * au_count));
  }
}

// 用完整长度和可回收粒度选择内嵌计数或分单元计数。
void bluestore_blob_use_tracker_t::init(
  uint32_t full_length, uint32_t _au_size) {
  // 已初始化时必须先撤销全部引用，不能靠重新初始化丢弃活跃计数。
  ceph_assert(!au_size || is_empty()); 
  // 零粒度无法作除数，零长度也无法形成有效跟踪单元。
  ceph_assert_decode(_au_size > 0);
  ceph_assert_decode(full_length > 0);
  // 校验通过才释放旧布局。
  clear();  
  // 不足一个单元的尾部也占一个计数槽。
  uint32_t _num_au = round_up_to(full_length, _au_size) / _au_size;
  au_size = _au_size;
  // 只有多个单元才需要数组，单个单元沿用清零后的内嵌值。
  if ( _num_au > 1 ) {
    allocate(_num_au);
  }
}

// 把新增逻辑引用按 Blob 内偏移分摊到各回收单元。
void bluestore_blob_use_tracker_t::get(
  uint32_t offset, uint32_t length)
{
  // 调用方需先选定跟踪粒度。
  ceph_assert(au_size);
  // 整体回收时无需保留引用在块内的分布。
  if (!num_au) {
    total_bytes += length;
  } else {
    auto end = offset + length;
    // 终点到达或超过既有边界时由扩容逻辑判断是否需要新槽。
    if (end / au_size >= num_au) {
      add_tail(end, au_size);
    }
    // 逐单元累计相交字节，首尾可能只覆盖单元的一部分。
    while (offset < end) {
      auto phase = offset % au_size;
      // 本轮最多计到单元末尾或请求末尾，以先到者为准。
      bytes_per_au[offset / au_size] += 
	std::min(au_size - phase, end - offset);
      // 跳至下一单元起点，越过请求终点即结束。
      offset += (phase ? au_size - phase : au_size);
    }
  }
}

// 撤销引用并区分整块归零、部分单元归零和仍全部占用。
bool bluestore_blob_use_tracker_t::put(
  uint32_t offset, uint32_t length,
  PExtentVector *release_units)
{
  ceph_assert(au_size);
  // 输出只描述本次变化，先丢弃上次调用留下的区间。
  if (release_units) {
    release_units->clear();
  }
  bool maybe_empty = true;
  // 整块计量只扣总数，不能据此定位局部空闲区间。
  if (!num_au) {
    // 扣减超过现有引用量会导致无符号计数回绕。
    ceph_assert(total_bytes >= length);
    total_bytes -= length;
  } else {
    auto end = offset + length;
    // 记住上一段归零范围的右端，用于合并连续单元。
    uint64_t next_offs = 0;
    // 逐个扣减请求与当前单元相交的字节。
    while (offset < end) {
      auto phase = offset % au_size;
      size_t pos = offset / au_size;
      auto diff = std::min(au_size - phase, end - offset);
      // 单元内的引用量必须足以覆盖这次撤销。
      ceph_assert(diff <= bytes_per_au[pos]);
      bytes_per_au[pos] -= diff;
      offset += (phase ? au_size - phase : au_size);
      // 只有整个单元归零才能把它列为回收候选。
      if (bytes_per_au[pos] == 0) {
	// 未要求输出时仍更新引用量并判断整块是否为空。
	if (release_units) {
          // 与上一段不相接时按 Blob 相对偏移另开一段。
          if (release_units->empty() || next_offs != pos * au_size) {
  	    release_units->emplace_back(pos * au_size, au_size);
            next_offs = pos * au_size;
          } else {
            // 相邻空单元并入已有候选范围。
            release_units->back().length += au_size;
          }
          // 推进下一处可直接拼接的偏移。
          next_offs += au_size;
	}
      } else {
	// 已找到残留引用，结束后无需再扫未触及的单元。
	maybe_empty = false; // micro optimization detecting we aren't empty 
	                     // even in the affected extent
      }
    }
  }
  // 局部全空仍须核对其余单元，单计数模式也在这里确认结果。
  bool empty = maybe_empty ? !is_not_empty() : false;
  // 整块为空由返回值表示，调用者直接遍历全部物理段。
  if (empty && release_units) {
    release_units->clear();
  }
  return empty;
}


// 在没有中间单元额外引用的前提下求一段连续回收范围。
std::pair<uint32_t, uint32_t> bluestore_blob_use_tracker_t::put_simple(
  uint32_t offset, uint32_t length)
{
  // 整块模式只有全部释放或没有可释放区间两种结果。
  if (num_au == 0) {
    // single tracker for entire blob
    ceph_assert(total_bytes >= length);
    total_bytes -= length;
    // 最后一次引用消失后按完整跟踪粒度返回范围。
    if (total_bytes == 0) {
      return std::make_pair(0, au_size);
    } else {
      return std::make_pair(0, 0);
    }
  } else {
    // 以左右边界记录归零的连续单元，最终再换算成长度。
    uint32_t clear_start = 0;
    uint32_t clear_end = 0;
    uint32_t pos = offset / au_size;
    // 计算首单元中从请求起点到右边界的字节数。
    uint32_t remain = p2remain(offset, au_size);
    // 请求未跨单元时只需核对一个计数。
    if (length <= remain) {
      // all in same block
      ceph_assert(length <= bytes_per_au[pos]);
      bytes_per_au[pos] -= length;
      // 即使仅撤销部分字节，计数归零后也能释放整个单元。
      if (bytes_per_au[pos] == 0) {
        clear_start = pos * au_size;
        clear_end = clear_start + au_size;
      }
    } else {
      // length > remain
      // 跨单元时先扣除首单元的尾部。
      ceph_assert(remain <= bytes_per_au[pos]);
      bytes_per_au[pos] -= remain;
      // 首单元仍有引用就把回收起点推到下一单元。
      if (bytes_per_au[pos] == 0) {
        clear_start = pos * au_size;
      } else {
        clear_start = (pos + 1) * au_size;
      }
      ++pos;
      length -= remain;
      // 每轮完整消耗一个中间单元，要求其引用字节恰好等于粒度。
      while (length >= au_size) {
        ceph_assert(au_size == bytes_per_au[pos]);
        bytes_per_au[pos] = 0;
        ++pos;
        length -= au_size;
      }
      // 尾部不足一单元时只扣实际覆盖量。
      if (length > 0) {
        ceph_assert(length <= bytes_per_au[pos]);
        bytes_per_au[pos] -= length;
        // 末单元也归零时才把它纳入右开边界。
        if (bytes_per_au[pos] == 0) {
          ++pos;
        }
      }
      clear_end = pos * au_size;
    }
    // 长度为零表示本次没有可移除的映射。
    return std::make_pair(clear_start, clear_end - clear_start);
  }
}

// 单一总量无法还原切点两侧各自的引用量。
bool bluestore_blob_use_tracker_t::can_split() const
{
  return num_au > 0;
}

// 核对切点对齐与右侧容量，Blob 自身还有独立的拆分限制。
bool bluestore_blob_use_tracker_t::can_split_at(uint32_t blob_offset) const
{
  ceph_assert(au_size);
  return (blob_offset % au_size) == 0 &&
         blob_offset < num_au * au_size;
}

// 把切点后的引用转入空目标，并按左侧剩余单元数选择表示。
void bluestore_blob_use_tracker_t::split(
  uint32_t blob_offset,
  bluestore_blob_use_tracker_t* r)
{
  ceph_assert(au_size);
  // 拆分要求分槽计量、切点合法且目标无引用。
  ceph_assert(can_split());
  ceph_assert(can_split_at(blob_offset));
  ceph_assert(r->is_empty());
  
  uint32_t new_num_au = blob_offset / au_size;
  // 右侧从零重新编号，沿用原跟踪粒度。
  r->init( (num_au - new_num_au) * au_size, au_size);

  // 依次给右侧登记引用并清空左侧对应旧槽。
  for (auto i = new_num_au; i < num_au; i++) {
    r->get((i - new_num_au) * au_size, bytes_per_au[i]);
    bytes_per_au[i] = 0;
  }
  // 零偏移切分后左侧没有单元，释放整个旧数组。
  if (new_num_au == 0) {
    clear();
  // 只剩一个单元时先保存计数和粒度，再切回内嵌表示。
  } else if (new_num_au == 1) {
    uint32_t tmp = bytes_per_au[0];
    uint32_t _au_size = au_size;
    clear();
    au_size = _au_size;
    total_bytes = tmp;
  } else {
    // 多单元左侧只缩短有效范围，保留原分配容量。
    num_au = new_num_au;
  }
}

// 复制指定位置的单元计数，在目标中保留源下标。
void bluestore_blob_use_tracker_t::dup(const bluestore_blob_use_tracker_t& from,
				       uint32_t start, uint32_t len)
{
  uint32_t end = start + len;
  ceph_assert(from.total_bytes >= end);
  // 按区间右端建立目标，起点之前的槽保持为零。
  init(end, from.au_size);
  // 分别取可写和只读视图，统一访问内嵌计数和数组。
  uint32_t* array = dirty_au_array();
  const uint32_t* afrom = from.get_au_array();
  // 每步前进一个单元，直接复制整槽计数。
  for (uint32_t i = start / au_size, pos = start; pos < end; i++, pos += au_size) {
    array[i] = afrom[i];
  }
}

// 根据两侧能提供的计量精度比较引用状态。
bool bluestore_blob_use_tracker_t::equal(
  const bluestore_blob_use_tracker_t& other) const
{
  // 两边都是内嵌值时同时比较粒度和总量。
  if (!num_au && !other.num_au) {
    return total_bytes == other.total_bytes && au_size == other.au_size;
  // 两边都有数组时先核对布局，再逐单元比较。
  } else if (num_au && other.num_au) {
    if (num_au != other.num_au || au_size != other.au_size) {
      return false;
    }
    for (size_t i = 0; i < num_au; i++) {
      // 单元分布不同即使总量相同也判为不等。
      if (bytes_per_au[i] != other.bytes_per_au[i]) {
        return false;
      }
    }
    return true;
  }

  // 只有一侧有数组时，另一侧只能提供总引用量。
  uint32_t n = num_au ? num_au : other.num_au;
  uint32_t referenced = 
    num_au ? other.get_referenced_bytes() : get_referenced_bytes();
   auto bytes_per_au_tmp = num_au ? bytes_per_au : other.bytes_per_au;
  uint32_t my_referenced = 0;
  // 逐项累加数组，超过另一侧总量即可提前判异。
  for (size_t i = 0; i < n; i++) {
    my_referenced += bytes_per_au_tmp[i];
    if (my_referenced > referenced) {
      return false;
    }
  }
  // 混合表示只核对最终总量。
  return my_referenced == referenced;
}

void bluestore_blob_use_tracker_t::dump(Formatter *f) const
{
  f->dump_unsigned("num_au", num_au);
  f->dump_unsigned("au_size", au_size);
  if (!num_au) {
    f->dump_unsigned("total_bytes", total_bytes);
  } else {
    f->open_array_section("bytes_per_au");
    for (size_t i = 0; i < num_au; ++i) {
      f->dump_unsigned("", bytes_per_au[i]);
    }
    f->close_section();
  }
}

list<bluestore_blob_use_tracker_t> bluestore_blob_use_tracker_t::generate_test_instances()
{
  list<bluestore_blob_use_tracker_t> o;
  o.push_back(bluestore_blob_use_tracker_t());
  o.back().init(16, 16);
  o.back().get(10, 10);
  o.back().get(10, 5);
  o.push_back(bluestore_blob_use_tracker_t());
  o.back().init(60, 16);
  o.back().get(18, 22);
  o.back().get(20, 20);
  o.back().get(15, 20);
  return o;
}

ostream& operator<<(ostream& out, const bluestore_blob_use_tracker_t& m)
{
  out << "use_tracker(" << std::hex;
  if (!m.num_au) {
    out << "0x" << m.au_size 
        << " "
        << "0x" << m.total_bytes;
  } else {
    out << "0x" << m.num_au 
        << "*0x" << m.au_size 
	<< " 0x[";
    for (size_t i = 0; i < m.num_au; ++i) {
      if (i != 0)
	out << ",";
      out << m.bytes_per_au[i];
    }
    out << "]";
  }
  out << std::dec << ")";
  return out;
}

// bluestore_pextent_t

void bluestore_pextent_t::dump(Formatter *f) const
{
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("length", length);
}

ostream& operator<<(ostream& out, const bluestore_pextent_t& o) {
  if (o.is_valid())
    return out << "0x" << std::hex << o.offset << "~" << o.length << std::dec;
  else
    return out << "!~" << std::hex << o.length << std::dec;
}

list<bluestore_pextent_t> bluestore_pextent_t::generate_test_instances()
{
  list<bluestore_pextent_t> ls;
  ls.emplace_back();
  ls.push_back(bluestore_pextent_t(1, 2));
  return ls;
}

// bluestore_blob_t

string bluestore_blob_t::get_flags_string(unsigned flags)
{
  string s;
  if (flags & FLAG_COMPRESSED) {
    if (s.length())
      s += '+';
    s += "compressed";
  }
  if (flags & FLAG_CSUM) {
    if (s.length())
      s += '+';
    s += "csum";
  }
  if (flags & FLAG_HAS_UNUSED) {
    if (s.length())
      s += '+';
    s += "has_unused";
  }
  if (flags & FLAG_SHARED) {
    if (s.length())
      s += '+';
    s += "shared";
  }

  return s;
}

// 为目标块建立与源前缀一致的逻辑长度和校验布局，设备映射另行填入。
void bluestore_blob_t::adjust_to(const bluestore_blob_t& other, uint32_t target_length)
{
  // there is no way to expand compressed
  // 目标需要按区间扩展，源也必须能按原始偏移截取，双方都不能是压缩流。
  ceph_assert(!is_compressed());
  // never import data from other compressed
  ceph_assert(!other.is_compressed());
  // unused is wanky, as it is based on logical_length size
  // it could be cleared here, but it feels better to force caller
  // to be aware that unused is inacceptable
  // 按比例划分的未用位图不能直接沿用到不同长度的块。
  ceph_assert(!has_unused());
  // 只允许初始化空目标，且所取前缀不能越过源尾。
  ceph_assert(logical_length == 0); // not initialized yet
  ceph_assert(target_length <= other.logical_length);

  logical_length = target_length;
  ceph_assert(!has_csum());
  // 有校验信息时沿用源算法与粒度，按目标长度重建较短的数组。
  if (other.has_csum()) {
    init_csum(other.csum_type, other.csum_chunk_order, logical_length);
    // 核实源数组足够长再复制前缀，后续两侧可独立更新。
    ceph_assert(csum_data.length() <= other.csum_data.length());
    memcpy(csum_data.c_str(), other.csum_data.c_str(), csum_data.length());
  }
  // 目标没有压缩载荷，清除压缩长度。
  compressed_length = 0;
}

// 从校验算法取得每块结果的存储宽度，供分配和索引换算使用。
size_t bluestore_blob_t::get_csum_value_size() const 
{
  return Checksummer::get_csum_value_size(csum_type);
}

void bluestore_blob_t::dump(Formatter *f) const
{
  f->open_array_section("extents");
  for (auto& p : extents) {
    f->dump_object("extent", p);
  }
  f->close_section();
  f->dump_unsigned("logical_length", logical_length);
  f->dump_unsigned("compressed_length", compressed_length);
  f->dump_unsigned("flags", flags);
  f->dump_unsigned("csum_type", csum_type);
  f->dump_unsigned("csum_chunk_order", csum_chunk_order);
  f->open_array_section("csum_data");
  size_t n = get_csum_count();
  for (unsigned i = 0; i < n; ++i)
    f->dump_unsigned("csum", get_csum_item(i));
  f->close_section();
  f->dump_unsigned("unused", unused);
}

list<bluestore_blob_t> bluestore_blob_t::generate_test_instances()
{
  list<bluestore_blob_t> ls;
  ls.emplace_back();
  ls.push_back(bluestore_blob_t(0));
  ls.emplace_back();
  ls.back().allocated_test(bluestore_pextent_t(111, 222));
  ls.emplace_back();
  ls.back().init_csum(Checksummer::CSUM_XXHASH32, 16, 65536);
  ls.back().csum_data = ceph::buffer::claim_malloc(4, strdup("abcd"));
  ls.back().add_unused(0, 3);
  ls.back().add_unused(8, 8);
  ls.back().allocated_test(bluestore_pextent_t(0x40100000, 0x10000));
  ls.back().allocated_test(
    bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, 0x1000));
  ls.back().allocated_test(bluestore_pextent_t(0x40120000, 0x10000));
  return ls;
}

ostream& operator<<(ostream& out, const bluestore_blob_t& o)
{
  out << "blob(" << o.get_extents();
  if (o.is_compressed()) {
    out << " clen 0x" << std::hex
	<< o.get_logical_length()
	<< " -> 0x"
	<< o.get_compressed_payload_length()
	<< std::dec;
  } else {
    out << " llen=0x" << std::hex << o.get_logical_length() << std::dec;
  }
  if (o.flags) {
    out << " " << o.get_flags_string();
  }
  if (o.has_csum()) {
    out << " " << Checksummer::get_csum_type_string(o.csum_type)
	<< "/0x" << std::hex << (1ull << o.csum_chunk_order) << std::dec
	<< "/" << o.csum_data.length();
  }
  if (o.has_unused())
    out << " unused=0x" << std::hex << o.unused << std::dec;
  out << ")";
  return out;
}

// 按记录的算法和块粒度，把写入数据的校验值更新到相应槽位。
void bluestore_blob_t::calc_csum(uint64_t b_off, const bufferlist& bl)
{
  // 块内偏移决定首个校验槽，未列出的类型不会执行计算。
  switch (csum_type) {
  case Checksummer::CSUM_XXHASH32:
    // 使用三十二位散列结果连续填充校验项。
    Checksummer::calculate<Checksummer::xxhash32>(
      get_csum_chunk_size(), b_off, bl.length(), bl, &csum_data);
    break;
  case Checksummer::CSUM_XXHASH64:
    // 六十四位结果使用更宽的槽位，读取时必须选择同一算法。
    Checksummer::calculate<Checksummer::xxhash64>(
      get_csum_chunk_size(), b_off, bl.length(), bl, &csum_data);
    break;;
  case Checksummer::CSUM_CRC32C:
    // 保存完整的三十二位校验值。
    Checksummer::calculate<Checksummer::crc32c>(
      get_csum_chunk_size(), b_off, bl.length(), bl, &csum_data);
    break;
  case Checksummer::CSUM_CRC32C_16:
    // 按十六位截短格式计量和写入结果。
    Checksummer::calculate<Checksummer::crc32c_16>(
      get_csum_chunk_size(), b_off, bl.length(), bl, &csum_data);
    break;
  case Checksummer::CSUM_CRC32C_8:
    // 最窄格式每个校验块只写一个字节。
    Checksummer::calculate<Checksummer::crc32c_8>(
      get_csum_chunk_size(), b_off, bl.length(), bl, &csum_data);
    break;
  }
}

// 逐块复算读回的数据，区分未知算法和首块校验不符。
int bluestore_blob_t::verify_csum(uint64_t b_off, const bufferlist& bl,
				  int* b_bad_off, uint64_t *bad_csum) const
{
  int r = 0;

  // 负偏移表示尚未发现失配，零偏移也可能是坏块起点。
  *b_bad_off = -1;
  switch (csum_type) {
  // 禁用校验时保留初始成功状态。
  case Checksummer::CSUM_NONE:
    break;
  case Checksummer::CSUM_XXHASH32:
    // 从块内偏移指定的槽开始比较，失配时可经输出指针返回实算值。
    *b_bad_off = Checksummer::verify<Checksummer::xxhash32>(
      get_csum_chunk_size(), b_off, bl.length(), bl, csum_data, bad_csum);
    break;
  case Checksummer::CSUM_XXHASH64:
    // 按六十四位槽宽遍历保存的结果。
    *b_bad_off = Checksummer::verify<Checksummer::xxhash64>(
      get_csum_chunk_size(), b_off, bl.length(), bl, csum_data, bad_csum);
    break;
  case Checksummer::CSUM_CRC32C:
    // 使用完整的三十二位校验值进行比较。
    *b_bad_off = Checksummer::verify<Checksummer::crc32c>(
      get_csum_chunk_size(), b_off, bl.length(), bl, csum_data, bad_csum);
    break;
  case Checksummer::CSUM_CRC32C_16:
    // 按写入时的十六位截短规则复算。
    *b_bad_off = Checksummer::verify<Checksummer::crc32c_16>(
      get_csum_chunk_size(), b_off, bl.length(), bl, csum_data, bad_csum);
    break;
  case Checksummer::CSUM_CRC32C_8:
    // 只有采用相同的八位截短规则才能与单字节槽比较。
    *b_bad_off = Checksummer::verify<Checksummer::crc32c_8>(
      get_csum_chunk_size(), b_off, bl.length(), bl, csum_data, bad_csum);
    break;
  default:
    // 未识别算法无法验证数据，单独返回操作不支持。
    r = -EOPNOTSUPP;
    break;
  }

  // 算法错误优先返回，不能因坏块偏移仍为负而误判成功。
  if (r < 0)
    return r;
  // 校验器返回非负的块内字节位置时，将其转换为失配状态。
  else if (*b_bad_off >= 0)
    return -1; // bad checksum
  else
    return 0;
}

// 将分配器已给出的物理段装入新块或旧块空洞，保持其他偏移不变。
void bluestore_blob_t::allocated(uint32_t b_off, uint32_t length, const PExtentVector& allocs)
{
  // 空段表可直接按输入顺序构建，无须查找替换范围。
  if (extents.size() == 0) {
    // if blob is compressed then logical length to be already configured
    // otherwise - to be unset.
    // 压缩块的原始长度应已给出，普通新块则从布局推导长度。
    ceph_assert((is_compressed() && logical_length != 0) ||
      (!is_compressed() && logical_length == 0));

    // 非零起点需要额外一个槽保存前导空洞。
    extents.reserve(allocs.size() + (b_off ? 1 : 0));
    if (b_off) {
      // 用无效地址保留起点之前的逻辑跨度。
      extents.emplace_back(
        bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, b_off));

    }
    uint32_t new_len = b_off;
    // 逐段登记设备起点和长度，同时累计包含前导空洞的容量。
    for (auto& a : allocs) {
      extents.emplace_back(a.offset, a.length);
      new_len += a.length;
    }
    // 仅普通块用段长合计更新逻辑长度，避免覆盖压缩前原长。
    if (!is_compressed()) {
      logical_length = new_len;
    }
  } else {
    // 已有压缩流不能局部补配，普通块也必须从已有布局内开始。
    ceph_assert(!is_compressed()); // partial allocations are forbidden when 
                              // compressed
    ceph_assert(b_off < logical_length);
    uint32_t cur_offs = 0;
    auto start_it = extents.begin();
    size_t pos = 0;
    // 累计每段覆盖的块内跨度，同时保存首段下标供插入后重定位。
    while (true) {
      ceph_assert(start_it != extents.end());
      // 右开端点等于起点时应继续查找下一段。
      if (cur_offs + start_it->length > b_off) {
	break;
      }
      cur_offs += start_it->length;
      ++start_it;
      ++pos;
    }
    // 记录起点前仍需保留的空洞长度。
    uint32_t head = b_off - cur_offs;
    uint32_t end_off = b_off + length;
    auto end_it = start_it;

    // 从首段走到请求末端，逐段确认不会替换已有数据。
    while (true) {
      ceph_assert(end_it != extents.end());
      // 命中有效段意味着重复分配，不能直接覆盖原映射。
      ceph_assert(!end_it->is_valid());
      // 恰好到末段边界时也已覆盖完整请求。
      if (cur_offs + end_it->length >= end_off) {
	break;
      }
      cur_offs += end_it->length;
      ++end_it;
    }
    ceph_assert(cur_offs + end_it->length >= end_off);
    // 终点后的剩余跨度仍需作为尾洞保留。
    uint32_t tail = cur_offs + end_it->length - end_off;

    // 移除相交的旧空洞，取得新布局的插入位置。
    start_it = extents.erase(start_it, end_it + 1);
    // 新槽数包括所有分配段及两端可能残留的空洞。
    size_t count = allocs.size();
    count += head ? 1 : 0;
    count += tail ? 1 : 0;
    // 一次插入足够的无效槽，随后按顺序填写实际映射。
    extents.insert(start_it,
                   count,
                   bluestore_pextent_t(
                     bluestore_pextent_t::INVALID_OFFSET, 0));
   
    // Workaround to resolve lack of proper iterator return in vector::insert
    // Looks like some gcc/stl implementations still lack it despite c++11
    // support claim
    // 按原下标重新取得插入点，避免沿用扩容前的迭代器。
    start_it = extents.begin() + pos;

    // 首槽若保留为空洞，只需填入其长度。
    if (head) {
      start_it->length = head;
      ++start_it;
    }
    // 逐个覆盖中间槽，设备段顺序决定块内地址映射。
    for(auto& e : allocs) {
      *start_it = e;
      ++start_it;
    }
    // 末尾未被分配的部分继续使用无效地址。
    if (tail) {
      start_it->length = tail;
    } 
  }
}

// 重建物理映射时先累计连续空洞，遇到有效段再一次写出。
// cut it out of extents
struct vecbuilder {
  // 保存已定型的映射前缀。
  PExtentVector v;
  // 记录尚未写入结果的连续空洞字节数。
  uint64_t invalid = 0;

  // 新释放的范围可与前一处空洞直接拼接。
  void add_invalid(uint64_t length) {
    invalid += length;
  }
  // 在有效段出现或遍历结束时封闭待写空洞。
  void flush() {
    // 长度为零时不创建占位段。
    if (invalid) {
      v.emplace_back(bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET,
        invalid));

      // 清零待写长度，避免下次重复计入。
      invalid = 0;
    }
  }
  // 按原逻辑顺序追加一个需要保留的区间。
  void add(uint64_t offset, uint64_t length) {
    // 遇到旧空洞继续累计，便于与新释放范围合并。
    if (offset == bluestore_pextent_t::INVALID_OFFSET) {
      add_invalid(length);
    }
    else {
      // 先写空洞再写有效段，避免后续数据的块内偏移前移。
      flush();
      v.emplace_back(offset, length);
    }
  }
};

void bluestore_blob_t::allocated_test(const bluestore_pextent_t& alloc)
{
  extents.emplace_back(alloc);
  if (!is_compressed()) {
    logical_length += alloc.length;
  }
}

// 将引用跟踪器给出的整块或局部释放结果转换为设备区间。
bool bluestore_blob_t::release_extents(bool all,
				       const PExtentVector& logical,
				       PExtentVector* r)
{
  // common case: all of it?
  // 整块归零时跟踪器不提供局部列表，直接遍历原段表。
  if (all) {
    uint64_t pos = 0;
    // 逐段累计布局跨度，只有有效设备地址才交给回收方。
    for (auto& e : extents) {
      if (e.is_valid()) {
	r->push_back(e);
      }
      // 原有空洞仍计入新占位段长度。
      pos += e.length;
    }
    // 普通块布局跨度应等于逻辑长度，压缩块保留其设备跨度。
    ceph_assert(is_compressed() || get_logical_length() == pos);
    // 将整个布局折叠为一段空洞，并向调用者报告整块释放。
    extents.resize(1);
    extents[0].offset = bluestore_pextent_t::INVALID_OFFSET;
    extents[0].length = pos;
    return true;
  }
  // remove from pextents according to logical release list
  // 局部释放用新段表保存未移除的映射，原表在遍历中保持可读。
  vecbuilder vb;
  auto loffs_it = logical.begin();
  auto lend = logical.end();
  // 同时记录当前物理段的块内起点和已处理到的块内位置。
  uint32_t pext_loffs_start = 0; //starting loffset of the current pextent
  uint32_t pext_loffs = 0; //current loffset
  auto pext_it = extents.begin();
  auto pext_end = extents.end();
  // 按块内顺序归并扫描物理段和待释放范围。
  while (pext_it != pext_end) {
    // 没有后续释放项或本段在下一项之前结束时，保留本段剩余部分。
    if (loffs_it == lend ||
        pext_loffs_start + pext_it->length <= loffs_it->offset) {
      // 上一项可能只移除了本段前部，不能再次复制那部分。
      int delta0 = pext_loffs - pext_loffs_start;
      ceph_assert(delta0 >= 0);
      // 仍有未处理的后缀时把它接到新布局末尾。
      if ((uint32_t)delta0 < pext_it->length) {
	vb.add(pext_it->offset + delta0, pext_it->length - delta0);
      }
      // 完成本段后把两个游标都移到下一段起点。
      pext_loffs_start += pext_it->length;
      pext_loffs = pext_loffs_start;
      ++pext_it;
    }
    else {
      //ceph_assert(pext_loffs == pext_loffs_start);
      // 计算本段已消费的前缀，以便定位下一次设备切割点。
      int delta0 = pext_loffs - pext_loffs_start;
      ceph_assert(delta0 >= 0);

      // 下一项必须从当前游标或更后开始，输入应有序且互不重叠。
      int delta = loffs_it->offset - pext_loffs;
      ceph_assert(delta >= 0);
      // 先保留两次释放范围之间仍有引用的片段。
      if (delta > 0) {
	vb.add(pext_it->offset + delta0, delta);
	pext_loffs += delta;
      }

      // 允许与调用方已有输出的最后一个设备区间合并。
      PExtentVector::iterator last_r = r->end();
      if (r->begin() != last_r) {
	--last_r;
      }
      // 一项逻辑释放可能跨越几段不连续的设备地址。
      uint32_t to_release = loffs_it->length;
      do {
	// 每轮最多取当前段剩余部分和待释放余量中的较小者。
	uint32_t to_release_part =
	  std::min(pext_it->length - delta0 - delta, to_release);
	// 设备起点须跳过先前处理的前缀和本轮保留的间隙。
	auto o = pext_it->offset + delta0 + delta;
	// 仅设备地址连续才延长上一输出段。
	if (last_r != r->end() && last_r->offset + last_r->length == o) {
	  last_r->length += to_release_part;
	}
	else {
	  // 不相邻时追加独立设备段并保存新迭代器。
	  last_r = r->emplace(r->end(), o, to_release_part);
	}
	// 同步减少待释放量并推进块内游标。
	to_release -= to_release_part;
	pext_loffs += to_release_part;
	// 耗尽本段才切换映射，下一段从零偏移继续。
	if (pext_loffs == pext_loffs_start + pext_it->length) {
	  pext_loffs_start += pext_it->length;
	  pext_loffs = pext_loffs_start;
	  pext_it++;
	  delta0 = delta = 0;
	}
      } while (to_release > 0 && pext_it != pext_end);
      // 用实际移除的跨度补回空洞，使后续块内地址不变。
      vb.add_invalid(loffs_it->length - to_release);
      ++loffs_it;
    }
  }
  // 尾部可能只剩空洞，交换新旧表之前必须写出。
  vb.flush();
  extents.swap(vb.v);
  // 局部分支固定返回假，整块归零依赖上层传入的标志。
  return false;
}

// 连续范围路径原地修改段表，输出供上层核对共享引用和分配账目。
// Erases allocations from blob's extents and
// appends them to released_disk extents.
// For non-shared blobs it directly represents AUs to release.
// For shared blobs AUs need to be processed by SharesBlob's bluestore_extent_ref_map_t.
// (SharedBlob->persistent->ref_map)
// returns
//   disk space size to release
uint32_t bluestore_blob_t::release_extents(
  uint32_t offset,
  uint32_t length,
  PExtentVector* released_disk)
{
  uint32_t released_length = 0;
  constexpr auto EMPTY = bluestore_pextent_t::INVALID_OFFSET;
  // 覆盖整个逻辑块时可一次移交原段表，压缩块也走此路径。
  if (offset == 0 && length == get_logical_length()) {
    // There are 2 distinct cases for releasing whole blob:
    // a) releasing compressed blob b) speedup for releasing whole regular blob
    // 按实际布局跨度计量，压缩后的跨度可能小于传入的逻辑长度。
    released_length = get_ondisk_capacity();
    // 此路径原样追加段表，和逐项筛除空洞的整块重载有区别。
    released_disk->insert(released_disk->end(), extents.begin(), extents.end());
    // 留下等长空洞以保持块内地址空间。
    extents.resize(1);
    extents[0].offset = EMPTY;
    extents[0].length = released_length;
    return released_length;
  }
  // 修改容器前固定原始边界，后面用下标恢复插入位置。
  bluestore_pextent_t* begin = &*extents.begin();
  bluestore_pextent_t* p = &*extents.begin();
  bluestore_pextent_t* end = &*extents.end(); //beware - it is fixed in place

  // 记住紧邻释放起点左侧的空洞，必要时直接延长。
  bluestore_pextent_t* empty = nullptr;
  //skip offset
  // 跳过完整前缀，将偏移改为首个受影响段内的位置。
  while (p->length <= offset) {
    offset -= p->length;
    empty = p->is_valid() ? nullptr : p;
    ++p;
    // 非空释放必须能在现有段表中定位起点。
    ceph_assert(p != end); // we assume that length > 0
  }
  // 最多暂存一个保留前缀和一个合并后的空洞。
  bluestore_pextent_t hold[2]; // by default initialized to zeros
  uint32_t hold_size = 0;
  uint32_t rem = length;
  // 锚点标记原段表中第一处需要替换的位置。
  bluestore_pextent_t* anchor = p;
  // copy_to_release
  // 终点严格位于首段内部时，右侧必有需要保留的映射。
  if (/*offset >= 0 &&*/ offset + length < p->length) {
    //special case when in same extent
    // 先保存原地址和长度，插入新槽后原指针可能失效。
    uint64_t p_offset = p->offset;
    uint32_t p_length = p->length;
    auto anchor_it = extents.begin() + (anchor - begin);
    // 从段中间挖洞时保留左侧，并在其后插入空洞和右侧映射。
    if (offset > 0) {
      //anchor_it->offset = p_offset; //it is already there
      anchor_it->length = offset;
      ++anchor_it;
      // 只把被切出的中间设备区间交给调用方。
      released_disk->emplace_back(p->offset + offset, length);
      released_length += length;
      // 先占用两个槽，再把第二个槽改为右侧有效后缀。
      anchor_it = extents.insert(anchor_it, 2, bluestore_pextent_t(EMPTY, length));
      ++anchor_it;
      anchor_it->offset = p_offset + offset + length;
      anchor_it->length = p_length - offset - length;
    } else {
      // 从段首释放时只需保留右侧映射。
      released_disk->emplace_back(p->offset, length);
      released_length += length;
      // 左邻已有空洞时直接扩展，避免多插入一个槽。
      if (empty) {
        empty->length += length;
      } else {
        // 没有可复用的左洞时在原段之前新建空洞。
        anchor_it = extents.insert(anchor_it, 1, bluestore_pextent_t(EMPTY, length));
        ++anchor_it;
      }
      // 后缀的设备起点向前推进，长度减去已移出的前缀。
      anchor_it->offset = p_offset + length;
      anchor_it->length = p_length - length;
    }
  } else {
    // p->length > offset
    // offset + length >= p->length
    // 释放到达或跨过首段末尾，先暂存仍要保留的左侧前缀。
    if (offset > 0) {
      //activate hold, put pextent that we need; put new empty
      ceph_assert(p->is_valid());
      hold[0].offset = p->offset;
      hold[0].length = offset;
      // 在保留前缀之后建立待累加的空洞。
      hold[1].offset = EMPTY;
      hold[1].length = 0;
      empty = &hold[1];
      hold_size = 2;
    } else {
      // offset == 0
      // 从段首开始且左邻没有空洞时才需要暂存一个新洞。
      if (empty == nullptr) {
        //we need empty, activate hold
        hold[0].offset = EMPTY;
        hold[0].length = 0;
        empty = &hold[0];
        hold_size = 1;
      }
    }
    // starts copying remainder
    // 首段尾部同时计入输出、累计释放量和新空洞长度。
    if (p->length - offset) {
      released_disk->emplace_back(p->offset + offset, p->length - offset);
      released_length += p->length - offset;
      empty->length += p->length - offset;
      rem -= (p->length - offset);
    }
    ++p;
    // 后续整段能完全放入剩余请求时逐段移出，调用方须保证范围有效。
    while (rem > 0 && p->length <= rem) {
      // 简化释放路径要求跨过的完整段都有实际分配。
      ceph_assert(p->is_valid());
      released_disk->emplace_back(p->offset, p->length);
      released_length += p->length;
      empty->length += p->length;
      rem -= p->length;
      ++p;
    }
    // 剩余请求只占末段前缀时保留其有效后缀。
    if (rem > 0) {
      ceph_assert(p->is_valid());
      // this we release
      // 只追加前缀对应的设备字节，并延长空洞。
      released_disk->emplace_back(p->offset, rem);
      released_length += rem;
      empty->length += rem;
      // this much remains
      // 原地修正末段起点和长度，使它留在替换范围之外。
      p->offset = p->offset + rem;
      p->length = p->length - rem;
      //no ++p here; we need this modified p remain part of PExtentVector
    } else {
      //amazing, clean cut
      //if the extent here is empty, we try to meld it
      // 恰好切在边界时可顺带合并右邻旧洞，无须再报告设备释放。
      if (p != end && !p->is_valid()) {
        empty->length += p->length;
        ++p;
      }
    }
    // we erase <anchor, p)
    // and insert hold in this place
    // 暂存段数减去被替换段数，得到容器需要增减的槽数。
    int32_t insert_element_cnt = hold_size - (p - anchor);
    auto anchor_it = extents.begin() + (anchor - begin);
    // 槽位不足时先插入占位段，使用返回的有效迭代器继续。
    if (insert_element_cnt > 0) {
      anchor_it = extents.insert(anchor_it, insert_element_cnt, bluestore_pextent_t(0, 0));
    }
    // 多余槽位一次擦除，保留右侧未消费的映射。
    if (insert_element_cnt < 0) {
      anchor_it = extents.erase(anchor_it, anchor_it + (-insert_element_cnt));
    }
    // 按原顺序放回暂存的有效前缀和合并空洞。
    for (uint32_t i = 0; i < hold_size; i++) {
      anchor_it->offset = hold[i].offset;
      anchor_it->length = hold[i].length;
      ++anchor_it;
    }
  }
  // 返回本次移出的字节数，共享引用可能使实际回收量更小。
  return released_length;
}


// 在调用方确认可拆分后，把右侧布局及相应校验项移交给新 Blob。
void bluestore_blob_t::split(uint32_t blob_offset, bluestore_blob_t& rb)
{
  size_t left = blob_offset;
  uint32_t llen_lb = 0;
  uint32_t llen_rb = 0;
  unsigned i = 0;
  // 从左到右递减距切点的字节数，累计两侧各自的逻辑跨度。
  for (auto p = extents.begin(); p != extents.end(); ++p, ++i) {
    // 恰好到达切点的整段全部留在左侧。
    if (p->length <= left) {
      left -= p->length;
      llen_lb += p->length;
      continue;
    }
    // 切点落在段内时，先将这一段拆成前后两部分。
    if (left) {
      // 有效段的右半从原设备地址加左半长度开始。
      if (p->is_valid()) {
	rb.extents.emplace_back(bluestore_pextent_t(p->offset + left,
	  p->length - left));
      }
      else {
	// 空洞拆开后两侧仍是无效地址，不能对哨兵做地址加法。
	rb.extents.emplace_back(bluestore_pextent_t(
	  bluestore_pextent_t::INVALID_OFFSET,
	  p->length - left));
      }
      // 将跨界段的两部分分别计入两侧并截短原段。
      llen_rb += p->length - left;
      llen_lb += left;
      p->length = left;
      ++i;
      ++p;
    }
    // 余下完整段按原顺序移交给右侧。
    while (p != extents.end()) {
      llen_rb += p->length;
      rb.extents.push_back(*p++);
    }
    // 从左表移除已移交的段，并分别设置两侧长度。
    extents.resize(i);
    logical_length = llen_lb;
    rb.logical_length = llen_rb;
    break;
  }
  // 新块沿用原布局属性，调用者已排除不能拆分的类型。
  rb.flags = flags;

  // 启用校验时两侧保持相同算法与粒度。
  if (has_csum()) {
    rb.csum_type = csum_type;
    rb.csum_chunk_order = csum_chunk_order;
    size_t csum_order = get_csum_chunk_size();
    // 切点不能穿过校验块，否则已有校验值无法直接复用。
    ceph_assert(blob_offset % csum_order == 0);
    // 将数据字节切点换算成校验数组中的字节切点。
    size_t pos = (blob_offset / csum_order) * get_csum_value_size();
    // deep copy csum data
    bufferptr old;
    // 暂存旧缓冲区，分别深拷贝两侧以便日后独立修改。
    old.swap(csum_data);
    rb.csum_data = bufferptr(old.c_str() + pos, old.length() - pos);
    csum_data = bufferptr(old.c_str(), pos);
  }
}

// 复制 Blob 的映射和解释这些映射所需的元数据，不复制设备数据。
void bluestore_blob_t::dup(const bluestore_blob_t& from)
{
  // 两份段表仍指向相同物理位置，共享关系由外层维护。
  extents = from.extents;
  logical_length = from.logical_length;
  compressed_length = from.compressed_length;
  flags = from.flags;
  unused = from.unused;
  csum_type = from.csum_type;
  csum_chunk_order = from.csum_chunk_order;
  // 存在校验值时独立复制缓冲区，避免后续更新互相影响。
  if (from.csum_data.length()) {
    csum_data = ceph::buffer::ptr(from.csum_data.c_str(), from.csum_data.length());
    // 新副本需要单独登记缓存内存归属。
    csum_data.reassign_to_mempool(mempool::mempool_bluestore_cache_other);
  } else {
    // 源无校验数据时丢弃目标可能残留的旧缓冲区。
    csum_data = ceph::buffer::ptr();
  }
}

// bluestore_shared_blob_t
// 将共享物理引用记录的对象分配计入专属内存池。
MEMPOOL_DEFINE_OBJECT_FACTORY(bluestore_shared_blob_t, bluestore_shared_blob_t,
	          bluestore_shared_blob);

void bluestore_shared_blob_t::dump(Formatter *f) const
{
  f->dump_int("sbid", sbid);
  f->dump_object("ref_map", ref_map);
}

list<bluestore_shared_blob_t> bluestore_shared_blob_t::generate_test_instances()
{
  list<bluestore_shared_blob_t> ls;
  auto extent_ref_maps = bluestore_extent_ref_map_t::generate_test_instances();
  // use 0 for sbid, as this field is not persited, and is always set during
  // instance construction, so including a non-default value in dumps would
  // cause ceph-dencoder verification failures when comparing original and
  // re-encoded value.
  ls.push_back(bluestore_shared_blob_t{0, std::move(extent_ref_maps.front())});
  return ls;
}

ostream& operator<<(ostream& out, const bluestore_shared_blob_t& sb)
{
  out << "(sbid 0x" << std::hex << sb.sbid << std::dec;
  out << " " << sb.ref_map << ")";
  return out;
}

// bluestore_onode_t

void bluestore_onode_t::shard_info::dump(Formatter *f) const
{
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("bytes", bytes);
}

auto bluestore_onode_t::shard_info::generate_test_instances() -> list<shard_info>
{
  list<shard_info> o;
  o.emplace_back();
  o.emplace_back();
  o.back().offset = 123;
  o.back().bytes = 456;
  return o;
}

ostream& operator<<(ostream& out, const bluestore_onode_t::shard_info& si)
{
  return out << std::hex << "0x" << si.offset << "(0x" << si.bytes << " bytes"
	     << std::dec << ")";
}

void bluestore_onode_t::dump(Formatter *f) const
{
  f->dump_unsigned("nid", nid);
  f->dump_unsigned("size", size);
  f->open_object_section("attrs");
  for (auto p = attrs.begin(); p != attrs.end(); ++p) {
    f->open_object_section("attr");
    f->dump_string("name", p->first.c_str());  // it's not quite std::string
    f->dump_unsigned("len", p->second.length());
    f->close_section();
  }
  f->close_section();
  f->dump_string("flags", get_flags_string());
  f->open_array_section("extent_map_shards");
  for (auto si : extent_map_shards) {
    f->dump_object("shard", si);
  }
  f->close_section();
  f->dump_unsigned("expected_object_size", expected_object_size);
  f->dump_unsigned("expected_write_size", expected_write_size);
  f->dump_unsigned("alloc_hint_flags", alloc_hint_flags);
}

list<bluestore_onode_t> bluestore_onode_t::generate_test_instances()
{
  list<bluestore_onode_t> o;

  auto onode1 = bluestore_onode_t();
  onode1.nid = 0xDEADBEEF;
  onode1.size = 99999;
  onode1.expected_object_size = 123456;
  onode1.expected_write_size = 7890;
  onode1.set_flag(FLAG_OMAP | FLAG_PERPOOL_OMAP | FLAG_PERPG_OMAP);

  ceph::buffer::ptr buf1 = ceph::buffer::create(50);
  memset(buf1.c_str(), 0x42, 50);
  onode1.attrs["chaos_attr1"] = buf1;

  onode1.extent_map_shards.push_back({.offset = 555, .bytes = 777});

  o.push_back(std::move(onode1));

  auto onode2 = bluestore_onode_t();
  onode2.nid = 0xBAADF00D;
  onode2.size = 54321;
  onode2.expected_object_size = 654321;
  onode2.expected_write_size = 4321;
  onode2.set_flag(FLAG_OMAP | FLAG_PGMETA_OMAP);

  ceph::buffer::ptr buf2 = ceph::buffer::create(30);
  memset(buf2.c_str(), 0xAB, 30);
  onode2.attrs["glitch_attr"] = buf2;

  onode2.extent_map_shards.push_back({.offset = 333, .bytes = 444});

  o.push_back(std::move(onode2));

  auto onode3 = bluestore_onode_t();
  onode3.nid = 0xFEEDFACE;
  onode3.size = 0;
  onode3.expected_object_size = 1;
  onode3.expected_write_size = 1;
  onode3.set_flag(FLAG_OMAP | FLAG_PERPOOL_OMAP);

  ceph::buffer::ptr buf3 = ceph::buffer::create(100);
  memset(buf3.c_str(), 0xFF, 100);
  onode3.attrs["maxed_out"] = buf3;

  onode3.extent_map_shards.push_back({.offset = 999, .bytes = 2048});

  o.push_back(std::move(onode3));

  return o;
}

// bluestore_deferred_op_t

void bluestore_deferred_op_t::dump(Formatter *f) const
{
  f->dump_unsigned("op", (int)op);
  f->dump_unsigned("data_len", data.length());
  f->open_array_section("extents");
  for (auto& e : extents) {
    f->dump_object("extent", e);
  }
  f->close_section();
}

list<bluestore_deferred_op_t> bluestore_deferred_op_t::generate_test_instances()
{
  list<bluestore_deferred_op_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().op = OP_WRITE;
  o.back().extents.push_back(bluestore_pextent_t(1, 2));
  o.back().extents.push_back(bluestore_pextent_t(100, 5));
  o.back().data.append("my data");
  return o;
}

void bluestore_deferred_transaction_t::dump(Formatter *f) const
{
  f->dump_unsigned("seq", seq);
  f->open_array_section("ops");
  for (list<bluestore_deferred_op_t>::const_iterator p = ops.begin(); p != ops.end(); ++p) {
    f->dump_object("op", *p);
  }
  f->close_section();

  f->open_array_section("released extents");
  for (interval_set<uint64_t>::const_iterator p = released.begin(); p != released.end(); ++p) {
    f->open_object_section("extent");
    f->dump_unsigned("offset", p.get_start());
    f->dump_unsigned("length", p.get_len());
    f->close_section();
  }
  f->close_section();
}

list<bluestore_deferred_transaction_t> bluestore_deferred_transaction_t::generate_test_instances()
{
  list<bluestore_deferred_transaction_t> o;
  o.push_back(bluestore_deferred_transaction_t());
  o.push_back(bluestore_deferred_transaction_t());
  o.back().seq = 123;
  o.back().ops.push_back(bluestore_deferred_op_t());
  o.back().ops.push_back(bluestore_deferred_op_t());
  o.back().ops.back().op = bluestore_deferred_op_t::OP_WRITE;
  o.back().ops.back().extents.push_back(bluestore_pextent_t(1,7));
  o.back().ops.back().data.append("foodata");
  return o;
}

void bluestore_compression_header_t::dump(Formatter *f) const
{
  f->dump_unsigned("type", type);
  f->dump_unsigned("length", length);
  if (compressor_message) {
    f->dump_int("compressor_message", *compressor_message);
  }
}

list<bluestore_compression_header_t> bluestore_compression_header_t::generate_test_instances()
{
  list<bluestore_compression_header_t> o;
  o.emplace_back();
  o.push_back(bluestore_compression_header_t(1));
  o.back().length = 1234;
  return o;
}

// adds more salt to build a hash func input
shared_blob_2hash_tracker_t::hash_input_t
  shared_blob_2hash_tracker_t::build_hash_input(
    uint64_t sbid,
    uint64_t offset) const
{
  hash_input_t res = {
    sbid,
    offset >> au_void_bits,
    ((sbid & 0xffffffff) << 32) + ~(uint32_t((offset >> au_void_bits) & 0xffffffff))
  };
  return res;
}

void shared_blob_2hash_tracker_t::inc(
  uint64_t sbid,
  uint64_t offset,
  int n)
{
  auto hash_input = build_hash_input(sbid, offset);
  ref_counter_2hash_tracker_t::inc(
    (char*)hash_input.data(),
    get_hash_input_size(),
    n);
}

void shared_blob_2hash_tracker_t::inc_range(
  uint64_t sbid,
  uint64_t offset,
  uint32_t len,
  int n)
{
  uint32_t alloc_unit = 1 << au_void_bits;
  int64_t l = len;
  while (l > 0) {
    // don't care about ofset alignment as inc() trims it anyway
    inc(sbid, offset, n);
    offset += alloc_unit;
    l -= alloc_unit;
  }
}

bool shared_blob_2hash_tracker_t::test_hash_conflict(
  uint64_t sbid1,
  uint64_t offset1,
  uint64_t sbid2,
  uint64_t offset2) const
{
  auto hash_input1 = build_hash_input(sbid1, offset1);
  auto hash_input2 = build_hash_input(sbid2, offset2);
  return ref_counter_2hash_tracker_t::test_hash_conflict(
    (char*)hash_input1.data(),
    (char*)hash_input2.data(),
    get_hash_input_size());
}

bool shared_blob_2hash_tracker_t::test_all_zero(
  uint64_t sbid,
  uint64_t offset) const
{
  auto hash_input = build_hash_input(sbid, offset);
  return
    ref_counter_2hash_tracker_t::test_all_zero(
      (char*)hash_input.data(),
      get_hash_input_size());
}

bool shared_blob_2hash_tracker_t::test_all_zero_range(
  uint64_t sbid,
  uint64_t offset,
  uint32_t len) const
{
  uint32_t alloc_unit = 1 << au_void_bits;
  int64_t l = len;
  while (l > 0) {
    // don't care about ofset alignment as inc() trims it anyway
    if (!test_all_zero(sbid, offset)) {
      return false;
    }
    offset += alloc_unit;
    l -= alloc_unit;
  }
  return true;
}
