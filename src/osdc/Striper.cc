// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Inktank
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Striper.h"

#include "include/types.h"
#include "include/buffer.h"
#include "osd/OSDMap.h"

#include "common/config.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_striper
#undef dout_prefix
#define dout_prefix *_dout << "striper "

using std::make_pair;
using std::map;
using std::pair;

using ceph::bufferlist;

namespace {

// 把布局算出的数字对象号代入调用方提供的命名格式。
object_t format_oid(const char* object_format, uint64_t object_no) {
  // 在格式串长度之外为对象号展开和结尾空字符预留空间。
  char buf[strlen(object_format) + 32];
  // 按 unsigned long long 传入对象号，须与格式串中的转换说明匹配。
  snprintf(buf, sizeof(buf), object_format, (long long unsigned)object_no);
  // 构造拥有名称的对象标识，局部字符数组随后即可失效。
  return object_t(buf);
}

// 只按对象号比较，允许在有序区间列表中直接用数字查找。
struct OrderByObject {
  // 供 upper_bound 判断当前记录的对象号是否已大于查找值。
  constexpr bool operator()(uint64_t object_no,
                            const striper::LightweightObjectExtent& rhs) const {
    return object_no < rhs.object_no;
  }
  // 反向比较记录与数字时仍只看对象号，同一对象的不同区间视为等价。
  constexpr bool operator()(const striper::LightweightObjectExtent& lhs,
                            uint64_t object_no) const {
    return lhs.object_no < object_no;
  }
};

// 将稀疏源中的数据和空洞映射到一个目标片段，保留源游标供下一片段续用。
template <typename I>
void add_partial_sparse_result(
    CephContext *cct,
    std::map<uint64_t, std::pair<ceph::buffer::list, uint64_t> >* partial,
    uint64_t* total_intended_len, bufferlist& bl, I* it, const I& end_it,
    uint64_t* bl_off, uint64_t tofs, uint64_t tlen) {
  ldout(cct, 30) << " be " << tofs << "~" << tlen << dendl;

  // 引用调用方的迭代器，跨目标片段时可能仍停在同一源区间。
  auto& s = *it;
  // 每轮消耗目标剩余字节或跳过一个源区间，直到本片段填满。
  while (tlen > 0) {
    ldout(cct, 20) << "  t " << tofs << "~" << tlen
                   << " bl has " << bl.length()
                   << " off " << *bl_off << dendl;
    // 源区间耗尽后，目标剩余部分没有对应的实收数据。
    if (s == end_it) {
      ldout(cct, 20) << "  s at end" << dendl;
      // 只登记空段的逻辑长度，等组装时再决定尾部是否补零。
      auto& r = (*partial)[tofs];
      r.second = tlen;
      // 空洞同样占用目标空间，计入调用方要求的总长度。
      *total_intended_len += r.second;
      // 后续片段也会直接看到源末尾，无需再推进源偏移。
      break;
    }

    ldout(cct, 30) << "  s " << s->first << "~" << s->second << dendl;

    // skip zero-length extent
    // 零长源区间不占输入字节，也不能推动目标游标。
    if (s->second == 0) {
      ldout(cct, 30) << "  s len 0, skipping" << dendl;
      // 换到下一条源记录，保持当前目标位置不变。
      ++s;
      continue;
    }

    // 下一段数据尚未开始，源逻辑游标到段首之间是空洞。
    if (s->first > *bl_off) {
      // gap in sparse read result
      pair<bufferlist, uint64_t>& r = (*partial)[tofs];
      // 空洞可能跨越多个目标片段，本轮最多覆盖当前片段剩余长度。
      size_t gap = std::min<size_t>(s->first - *bl_off, tlen);
      ldout(cct, 20) << "  s gap " << gap << ", skipping" << dendl;
      // 用空数据和非零长度表示缺口，紧排的输入链表不含这些字节。
      r.second = gap;
      *total_intended_len += r.second;
      // 源逻辑偏移与目标偏移同步跨过空洞，源迭代器仍指向下一段数据。
      *bl_off += gap;
      tofs += gap;
      tlen -= gap;
      // 若空洞已填满当前片段，留待下一片段继续判断源段起点。
      if (tlen == 0) {
        continue;
      }
    }

    // 越过缺口后，源游标应已到达或进入当前数据区间。
    ceph_assert(s->first <= *bl_off);
    // 源段可能已被上一目标片段部分消耗，只计算游标之后的字节数。
    size_t left = (s->first + s->second) - *bl_off;
    // 以源段末尾和目标片段末尾中先到的边界为准。
    size_t actual = std::min<size_t>(left, tlen);

    // 恰好位于源段末尾时跳过取数，下面仍会推进迭代器。
    if (actual > 0) {
      ldout(cct, 20) << "  s has " << actual << ", copying" << dendl;
      // 以目标偏移登记数据，后续按此键恢复跨对象的文件顺序。
      pair<bufferlist, uint64_t>& r = (*partial)[tofs];
      // 从紧排的输入头部移走本次实收字节，下一次从新的链表头继续。
      bl.splice(0, actual, &r.first);
      // 这里已把空洞单独成段，数据段的逻辑长度等于实收长度。
      r.second = actual;
      *total_intended_len += r.second;
      // 两侧游标同时前移，目标剩余量只扣除本次消费的字节。
      *bl_off += actual;
      tofs += actual;
      tlen -= actual;
    }
    // 仅在源段用完时换段，否则下一个目标片段仍要取它的后半段。
    if (actual == left) {
      ldout(cct, 30) << "  s advancing" << dendl;
      ++s;
    }
  }
}

} // anonymous namespace

// 把轻量映射转换成缓存或对象读写接口所需的 ObjectExtent 向量。
void Striper::file_to_extents(CephContext *cct, const char *object_format,
			      const file_layout_t *layout,
			      uint64_t offset, uint64_t len,
			      uint64_t trunc_size,
			      std::vector<ObjectExtent>& extents,
			      uint64_t buffer_offset)
{
  striper::LightweightObjectExtents lightweight_object_extents;
  // 先在独立容器内合并本次请求的连续对象区间，再为各段生成名称。
  file_to_extents(cct, layout, offset, len, trunc_size, buffer_offset,
                  &lightweight_object_extents);

  // convert lightweight object extents to heavyweight version
  // 只按本次区间数预留容量，若向量已有记录，追加时仍可能扩容。
  extents.reserve(lightweight_object_extents.size());
  // 每个连续对象区间生成一条带完整定位信息的记录。
  for (auto& lightweight_object_extent : lightweight_object_extents) {
    // 追加时保留数字对象号、对象内范围和折算后的截断位置。
    auto& object_extent = extents.emplace_back(
      object_t(format_oid(object_format, lightweight_object_extent.object_no)),
      lightweight_object_extent.object_no,
      lightweight_object_extent.offset, lightweight_object_extent.length,
      lightweight_object_extent.truncate_size);

    // 从布局取池号和命名空间，具体由哪个 OSD 服务仍需后续定位。
    object_extent.oloc = OSDMap::file_to_object_locator(*layout);
    // 按此对象实际对应的缓冲区片段数预留空间。
    object_extent.buffer_extents.reserve(
      lightweight_object_extent.buffer_extents.size());
    // 保持对象内顺序，读时按这些位置分发数据，写时从这些位置拼出连续的对象数据。
    object_extent.buffer_extents.insert(
      object_extent.buffer_extents.end(),
      lightweight_object_extent.buffer_extents.begin(),
      lightweight_object_extent.buffer_extents.end());
  }
}

// 按对象名归集完整区间，允许多次映射向同一对象的列表追加记录。
void Striper::file_to_extents(
  CephContext *cct, const char *object_format,
  const file_layout_t *layout,
  uint64_t offset, uint64_t len,
  uint64_t trunc_size,
  map<object_t,std::vector<ObjectExtent> >& object_extents,
  uint64_t buffer_offset)
{
  striper::LightweightObjectExtents lightweight_object_extents;
  // 每次单独计算条带分布，已有分组不参与这次连续性判断。
  file_to_extents(cct, layout, offset, len, trunc_size, buffer_offset,
                  &lightweight_object_extents);

  // convert lightweight object extents to heavyweight version
  // 逐段生成对象名，同时用它查找分组和标识组内记录。
  for (auto& lightweight_object_extent : lightweight_object_extents) {
    auto oid = format_oid(object_format, lightweight_object_extent.object_no);
    // 首次遇到该名称时创建列表，后续区间追加到原列表末尾。
    auto& object_extent = object_extents[oid].emplace_back(
      oid, lightweight_object_extent.object_no,
      lightweight_object_extent.offset, lightweight_object_extent.length,
      lightweight_object_extent.truncate_size);

      // 对象名之外还需携带布局指定的池和命名空间。
      object_extent.oloc = OSDMap::file_to_object_locator(*layout);
      // 按当前区间的分片数量准备目标向量。
      object_extent.buffer_extents.reserve(
        lightweight_object_extent.buffer_extents.size());
      // 复制所有缓冲区映射，避免临时轻量记录销毁后丢失数据去向。
      object_extent.buffer_extents.insert(
        object_extent.buffer_extents.end(),
        lightweight_object_extent.buffer_extents.begin(),
        lightweight_object_extent.buffer_extents.end());
  }
}

// 沿文件偏移切分条带单元，合并对象内相邻的范围并保留各单元的缓冲区位置。
void Striper::file_to_extents(
    CephContext *cct, const file_layout_t *layout, uint64_t offset,
    uint64_t len, uint64_t trunc_size, uint64_t buffer_offset,
    striper::LightweightObjectExtents* object_extents) {
  ldout(cct, 10) << "file_to_extents " << offset << "~" << len << dendl;
  // 调用方须先过滤零长度请求，这里用断言拒绝空区间。
  ceph_assert(len > 0);

  /*
   * we want only one extent per object!  this means that each extent
   * we read may map into different bits of the final read
   * buffer.. hence buffer_extents
   */

  // 以下以字节计算，布局须有非零条带单元和对象数，且对象大小能被单元大小整除。
  __u32 object_size = layout->object_size;
  __u32 su = layout->stripe_unit;
  __u32 stripe_count = layout->stripe_count;
  // 一个对象至少要容纳一个条带单元，否则无法按行定位对象组。
  ceph_assert(object_size >= su);
  // 每组只有一个对象时，组内没有其他对象的数据穿插。
  if (stripe_count == 1) {
    ldout(cct, 20) << " sc is one, reset su to os" << dendl;
    // 直接按对象边界切分，省去拆开再合并同一对象内各单元的步骤。
    su = object_size;
  }
  // 一行给组内每个对象分配一个单元，因此每个对象的单元数也是每组的行数。
  uint64_t stripes_per_object = object_size / su;
  ldout(cct, 20) << " su " << su << " sc " << stripe_count << " os "
		 << object_size << " stripes_per_object " << stripes_per_object
		 << dendl;

  // cur 指向下一个文件字节，left 只跟踪本次请求尚未映射的长度。
  uint64_t cur = offset;
  uint64_t left = len;
  // 每轮最多处理到当前单元末尾，跨界后重新计算归属对象。
  while (left > 0) {
    // layout into objects
    // 文件偏移除以单元大小得到从文件起点连续编号的单元序号。
    uint64_t blockno = cur / su; // which block
    // which horizontal stripe (Y)
    // 组内所有对象各分到一个单元后，行号增加一。
    uint64_t stripeno = blockno / stripe_count;
    // which object in the object set (X)
    // 余数选出该行内承接当前单元的对象列。
    uint64_t stripepos = blockno % stripe_count;
    // which object set
    // 一组的所有行填满后，下一行从新的一组对象开始。
    uint64_t objectsetno = stripeno / stripes_per_object;
    // object id
    // 跳过前面各组的全部对象，再加当前列得到全局对象号。
    uint64_t objectno = objectsetno * stripe_count + stripepos;

    // map range into object
    // 对象只存本列的数据，用组内行号求出单元在对象中的起点。
    uint64_t block_start = (stripeno % stripes_per_object) * su;
    // 请求起点可能落在单元中间，单元内偏移在文件和对象中相同。
    uint64_t block_off = cur % su;
    // 越过本单元后可能切换对象，当前段只能取到边界为止。
    uint64_t max = su - block_off;

    // 把单元内偏移叠加到对象内的行起点，得到本次访问的首字节。
    uint64_t x_offset = block_start + block_off;
    uint64_t x_len;
    // 请求跨界时先取本单元余量，下一轮再映射其余字节。
    if (left > max)
      x_len = max;
    else
      // 最后一段只覆盖请求余量，避免扩展到单元末尾。
      x_len = left;

    ldout(cct, 20) << " off " << cur << " blockno " << blockno << " stripeno "
		   << stripeno << " stripepos " << stripepos << " objectsetno "
		   << objectsetno << " objectno " << objectno
		   << " block_start " << block_start << " block_off "
		   << block_off << " " << x_offset << "~" << x_len
		   << dendl;

    striper::LightweightObjectExtent* ex = nullptr;
    // 在按对象号排序的结果中找到首个更大对象号，插入点之前可能已有同一对象。
    auto it = std::upper_bound(object_extents->begin(), object_extents->end(),
                               objectno, OrderByObject());
    // 反向迭代器指向插入点的前一项，插入点在开头时得到反向末尾。
    striper::LightweightObjectExtents::reverse_iterator rev_it(it);
    // 没有前项、对象号不同或对象内不首尾相接时，都必须另建区间。
    if (rev_it == object_extents->rend() ||
        rev_it->object_no != objectno ||
        rev_it->offset + rev_it->length != x_offset) {
      // expect up to "stripe-width - 1" vector shifts in the worst-case
      // 在同号记录之后插入新段，并将文件截断点换算为该对象的保留长度。
      ex = &(*object_extents->emplace(
        it, objectno, x_offset, x_len,
        object_truncate_size(cct, layout, objectno, trunc_size)));
        ldout(cct, 20) << " added new " << *ex << dendl;
    } else {
      // 只扩展该对象最后一个连续区间，沿用建段时计算的截断位置。
      ex = &(*rev_it);
      // 合并要求对象内无重叠也无空洞，文件中的两个单元却可以相隔其他列。
      ceph_assert(ex->offset + ex->length == x_offset);

      ldout(cct, 20) << " adding in to " << *ex << dendl;
      // 扩大对象请求的连续长度，原起点保持不变。
      ex->length += x_len;
    }

    // 即便对象区间已合并，也要将本单元相对请求起点的位移加到缓冲区基址上单独记录。
    ex->buffer_extents.emplace_back(cur - offset + buffer_offset, x_len);

    ldout(cct, 15) << "file_to_extents  " << *ex << dendl;
    // ldout(cct, 0) << "map: ino " << ino << " oid " << ex.oid << " osd "
    //		  << ex.osd << " offset " << ex.offset << " len " << ex.len
    //		  << " ... left " << left << dendl;

    // 扣除已映射字节并推进文件游标，下一轮从未覆盖的首字节继续。
    left -= x_len;
    cur += x_len;
  }
}

// 把一个对象内的连续范围反算成文件区间，逐个单元追加到输出列表。
void Striper::extent_to_file(CephContext *cct, file_layout_t *layout,
			   uint64_t objectno, uint64_t off, uint64_t len,
			   std::vector<pair<uint64_t, uint64_t> >& extents)
{
  ldout(cct, 10) << "extent_to_file " << objectno << " " << off << "~"
		 << len << dendl;

  // 按原布局恢复每行的列数和每组的行数，单列时这里仍按原单元拆分。
  __u32 object_size = layout->object_size;
  __u32 su = layout->stripe_unit;
  __u32 stripe_count = layout->stripe_count;
  // 对象必须能容纳至少一个单元，才能由对象组推算起始行。
  ceph_assert(object_size >= su);
  uint64_t stripes_per_object = object_size / su;
  ldout(cct, 20) << " stripes_per_object " << stripes_per_object << dendl;

  // 首段可能从单元中部开始，后续段均从单元起点开始。
  uint64_t off_in_block = off % su;

  // 按整单元数量加一预估容量，首尾未对齐时向量仍可增长。
  extents.reserve(len / su + 1);

  // 对象号固定，每跨过一个对象内单元就跳到文件下一行的同一列。
  while (len > 0) {
    // 对象号除以每组对象数，余数是列号，商是组号。
    uint64_t stripepos = objectno % stripe_count;
    uint64_t objectsetno = objectno / stripe_count;
    // 把对象内行号加到本组首行，恢复文件中的全局行号。
    uint64_t stripeno = off / su + objectsetno * stripes_per_object;
    // 按行展开所有列，再加本列编号，得到文件单元序号。
    uint64_t blockno = stripeno * stripe_count + stripepos;
    // 单元内偏移不随坐标变换而改变。
    uint64_t extent_off = blockno * su + off_in_block;
    // 限制在本单元内，防止把其他对象占据的文件区间算入本段。
    uint64_t extent_len = std::min(len, su - off_in_block);
    // 结果中保存文件起点和字节数，调用方可据此逐段访问。
    extents.push_back(make_pair(extent_off, extent_len));

    ldout(cct, 20) << " object " << off << "~" << extent_len
		   << " -> file " << extent_off << "~" << extent_len
		   << dendl;

    // 若还有剩余字节，当前段必然已到单元末尾，下一段从零偏移开始。
    off_in_block = 0;
    // 在对象坐标中连续推进，文件坐标留到下一轮重新计算。
    off += extent_len;
    len -= extent_len;
  }
}

// 计算文件截断后指定对象保留的前缀长度，截断位置指向第一个不保留的字节。
uint64_t Striper::object_truncate_size(CephContext *cct,
				       const file_layout_t *layout,
				       uint64_t objectno, uint64_t trunc_size)
{
  uint64_t obj_trunc_size;
  // 截到零和传入无符号全一值时直接透传，避免对特殊值做条带换算。
  if (trunc_size == 0 || trunc_size == (uint64_t)-1) {
    obj_trunc_size = trunc_size;
  } else {
    // 普通截断点需要同时定位对象组、组内行和列。
    __u32 object_size = layout->object_size;
    __u32 su = layout->stripe_unit;
    __u32 stripe_count = layout->stripe_count;
    // 每个对象至少包含一个单元，后面用单元数对全局行号取余。
    ceph_assert(object_size >= su);
    uint64_t stripes_per_object = object_size / su;

    // 先确定目标对象所属的组，再按每组的总字节容量定位截断点。
    uint64_t objectsetno = objectno / stripe_count;
    uint64_t trunc_objectsetno = trunc_size / object_size / stripe_count;
    // 目标组在截断点之后，整组都没有保留字节。
    if (objectsetno > trunc_objectsetno)
      obj_trunc_size = 0;
    // 目标组已经完整落在截断点之前，每个对象均保留到对象末尾。
    else if (objectsetno < trunc_objectsetno)
      obj_trunc_size = object_size;
    else {
      // 只有同组对象才需要区分截断所在行中哪些列已完整保留。
      uint64_t trunc_blockno = trunc_size / su;
      // 用全局单元序号的商和余数定位截断行及其列。
      uint64_t trunc_stripeno = trunc_blockno / stripe_count;
      uint64_t trunc_stripepos = trunc_blockno % stripe_count;
      // 把截断列转换为全局对象号，便于与目标对象直接比较。
      uint64_t trunc_objectno = trunc_objectsetno * stripe_count
	+ trunc_stripepos;
      // 左侧各列已完整覆盖截断行，要比此前的完整行多保留一个单元。
      if (objectno < trunc_objectno)
	obj_trunc_size = ((trunc_stripeno % stripes_per_object) + 1) * su;
      // 右侧各列尚未进入截断行，只保留本组此前的完整行。
      else if (objectno > trunc_objectno)
	obj_trunc_size = (trunc_stripeno % stripes_per_object) * su;
      else
	// 本列只加上截断单元内的前缀，恰好对齐时这一项为零。
	obj_trunc_size = (trunc_stripeno % stripes_per_object) * su
	  + (trunc_size % su);
    }
  }
  ldout(cct, 20) << "object_truncate_size " << objectno << " "
		 << trunc_size << "->" << obj_trunc_size << dendl;
  return obj_trunc_size;
}

// 从文件长度推算会涉及多少个不同对象，末组可能只用到部分列。
uint64_t Striper::get_num_objects(const file_layout_t& layout,
				  uint64_t size)
{
  // 一行的字节数由单元大小和列数决定，一组则覆盖每列的整个对象。
  __u32 stripe_unit = layout.stripe_unit;
  __u32 stripe_count = layout.stripe_count;
  // 布局周期等于对象大小乘以每组对象数。
  uint64_t period = layout.get_period();
  // 先向上取整，把未满的末组也按整组计数。
  uint64_t num_periods = (size + period - 1) / period;
  // 余数为零表示没有残缺组，空文件也无需扣减。
  uint64_t remainder_bytes = size % period;
  uint64_t remainder_objs = 0;
  // 末组只要覆盖完整首行就已触及全部对象，仅首行未满时有空列。
  if ((remainder_bytes > 0) && (remainder_bytes < (uint64_t)stripe_count
				* stripe_unit))
    // 末尾不足一个单元也占用一列，用总列数减去已触及列数得到空列数。
    remainder_objs = stripe_count - ((remainder_bytes + stripe_unit - 1)
				     / stripe_unit);
  // 从按整组估计的对象总数中扣除末组未触及的列。
  return num_periods * stripe_count - remainder_objs;
}

// 反算单个对象字节的文件位置，供只需一个偏移的调用方使用。
uint64_t Striper::get_file_offset(CephContext *cct,
        const file_layout_t *layout, uint64_t objectno, uint64_t off) {
  ldout(cct, 10) << "get_file_offset " << objectno << " " << off  << dendl;

  // 按原始单元大小和列数还原文件中的交错排列。
  __u32 object_size = layout->object_size;
  __u32 su = layout->stripe_unit;
  __u32 stripe_count = layout->stripe_count;
  // 用对象能容纳的完整单元数确定一个对象组跨越多少行。
  ceph_assert(object_size >= su);
  uint64_t stripes_per_object = object_size / su;
  ldout(cct, 20) << " stripes_per_object " << stripes_per_object << dendl;

  // 保留对象字节在单元内的偏移，最后加回文件单元起点。
  uint64_t off_in_block = off % su;

  // 同组对象共享起始行，由对象号的余数区分所在列。
  uint64_t stripepos = objectno % stripe_count;
  uint64_t objectsetno = objectno / stripe_count;
  // 对象内行号加上之前各组的行数，得到全局行号。
  uint64_t stripeno = off / su + objectsetno * stripes_per_object;
  // 全局行号乘列数再加列号，恢复按文件顺序编号的单元。
  uint64_t blockno = stripeno * stripe_count + stripepos;
  // 将单元序号换回字节坐标，再定位到单元内的原位置。
  return blockno * su + off_in_block;
}

// StripedReadResult

// Objecter 等各段读完后，按 C_SGRead 接管的区间和结果向量逐项配对拆分。
void Striper::StripedReadResult::add_partial_result(
  CephContext *cct, bufferlist& bl,
  const std::vector<pair<uint64_t,uint64_t> >& buffer_extents)
{
  ldout(cct, 10) << "add_partial_result(" << this << ") " << bl.length()
		 << " to " << buffer_extents << dendl;
  // 按对象内字节顺序取数，目标偏移可能跳过其他对象负责的片段。
  for (auto p = buffer_extents.cbegin(); p != buffer_extents.cend(); ++p) {
    // 每段只登记一次，重复使用同一偏移会复用表项却再次累计预期长度。
    pair<bufferlist, uint64_t>& r = partial[p->first];
    // 短读时只取链表中剩下的字节，后续片段仍需登记。
    size_t actual = std::min<uint64_t>(bl.length(), p->second);
    // 移走链表前缀，使下一个映射从未消费的数据开始。
    bl.splice(0, actual, &r.first);
    // 保存请求长度而非实收长度，两者的差值用于组装时识别缺口。
    r.second = p->second;
    // 累计目标占用字节数，包括短读未返回的部分。
    total_intended_len += r.second;
  }
}

// 接收轻量区间的普通读结果，单片段时直接转移链表所有权。
void Striper::StripedReadResult::add_partial_result(
  CephContext *cct, bufferlist&& bl,
  const striper::LightweightBufferExtents& buffer_extents)
{
  ldout(cct, 10) << "add_partial_result(" << this << ") " << bl.length()
		 << " to " << buffer_extents << dendl;
  // 逐个目标片段登记实收数据，按目标偏移归位。
  for (auto& be : buffer_extents) {
    auto& r = partial[be.first];
    // 多片段拆分时，取数不能超过当前片段容量或剩余数据量。
    size_t actual = std::min<uint64_t>(bl.length(), be.second); //NOLINT(bugprone-use-after-move)
    // 只有一个目标时无需拆分，调用方应保证输入长度不超过该段容量。
    if (buffer_extents.size() == 1) {
      // 整条链表移入结果后循环即结束，不再读取已移走的输入。
      r.first = std::move(bl);
    } else {
      // 多段共用一个输入，逐次剪下前缀以保留后续片段的数据。
      bl.splice(0, actual, &r.first);
    }
    // 按映射长度累计逻辑空间，空输入也保留该段的位置。
    r.second = be.second;
    total_intended_len += r.second;
  }
}

// 把有序映射描述的稀疏读结果分配到普通缓冲区片段。
void Striper::StripedReadResult::add_partial_sparse_result(
  CephContext *cct, bufferlist& bl, const map<uint64_t, uint64_t>& bl_map,
  uint64_t bl_off, const std::vector<pair<uint64_t,uint64_t> >& buffer_extents)
{
  ldout(cct, 10) << "add_partial_sparse_result(" << this << ") " << bl.length()
		 << " covering " << bl_map << " (offset " << bl_off << ")"
		 << " to " << buffer_extents << dendl;

  // 没有源区间表时按普通读解释输入，空输入也能登记全部预期长度。
  if (bl_map.empty()) {
    // 复用普通读的短读规则后直接结束，避免再次累计同一批片段。
    add_partial_result(cct, bl, buffer_extents);
    return;
  }

  // 源迭代器和逻辑偏移在所有目标片段间共享，不能逐段重置。
  auto s = bl_map.cbegin();
  // 目标偏移可以不连续，源数据仍沿对象内顺序消费。
  for (auto& be : buffer_extents) {
    // 传入两个源游标的地址，让下一段从本次停止的位置继续。
    ::add_partial_sparse_result(cct, &partial, &total_intended_len, bl, &s,
                                bl_map.end(), &bl_off, be.first, be.second);
  }
}

// librbd 的对象读回调持有 AioCompletion 的锁登记各段，解锁后才报告该子请求完成。
void Striper::StripedReadResult::add_partial_sparse_result(
    CephContext *cct, ceph::buffer::list&& bl,
    const std::vector<std::pair<uint64_t, uint64_t>>& bl_map, uint64_t bl_off,
    const striper::LightweightBufferExtents& buffer_extents) {
  ldout(cct, 10) << "add_partial_sparse_result(" << this << ") " << bl.length()
		 << " covering " << bl_map << " (offset " << bl_off << ")"
		 << " to " << buffer_extents << dendl;

  // 源区间表为空时无需扫描空洞，可直接使用普通读的移动路径。
  if (bl_map.empty()) {
    // 移交输入后立即返回，所有目标片段已由普通读路径登记。
    add_partial_result(cct, std::move(bl), buffer_extents);
    return;
  }

  // 向量须按源偏移有序，扫描从首个数据段和调用方给出的逻辑起点开始。
  auto s = bl_map.cbegin();
  // 每轮切换目标位置，前一轮未用完的源区间留给当前片段。
  for (auto& be : buffer_extents) {
    // 共用稀疏拆分逻辑，只有取到实收数据时才从输入链表移走字节。
    ::add_partial_sparse_result(cct, &partial, &total_intended_len, bl, &s,
                                bl_map.cend(), &bl_off, be.first, be.second);
  }
}

// 按缓冲区偏移顺序追加结果，延迟补零以区分内部空洞和尾部短读。
void Striper::StripedReadResult::assemble_result(CephContext *cct,
						 bufferlist& bl,
						 bool zero_tail)
{
  ldout(cct, 10) << "assemble_result(" << this << ") zero_tail=" << zero_tail
		 << dendl;
  // Objecter 多段读的 C_SGRead 忽略汇总错误码，最终以组装后的链表长度通知调用方。
  // 累计尚未输出的缺口，连续空段可以合并为一次补零。
  size_t zeros = 0;  // zeros preceding current position
  // 键只决定顺序，逻辑缺口须由已登记片段的预期长度体现。
  for (auto& p : partial) {
    // 分别取实收和应占字节数，要求每段实收不超过其预期。
    size_t got = p.second.first.length();
    size_t expect = p.second.second;
    // 后面仍有数据时，先前积累的缺口才确定属于结果内部。
    if (got) {
      if (zeros) {
	// 在追加数据前补齐内部缺口，避免后续字节向前错位。
	bl.append_zero(zeros);
	// 缺口已写入输出，下一段不能重复补零。
	zeros = 0;
      }
      // 将当前片段的缓冲链转交输出，保留输出中原有的前缀。
      bl.claim_append(p.second.first);
    }
    // 本段短缺发生在实收数据之后，等看到下一段数据再补。
    zeros += expect - got;
  }
  // Objecter 多段读传 false，留下尾部短读供 Client 判断，librbd 普通链表读传 true 补齐。
  if (zero_tail && zeros) {
    // 要求固定逻辑长度时连最后的空洞也补齐。
    bl.append_zero(zeros);
  }
  // 释放本次分段记录，累计的预期长度未在此重置。
  partial.clear();
}

// 从缓冲区尾部向前填充连续的目标片段，所有缺口都写成零。
void Striper::StripedReadResult::assemble_result(CephContext *cct, char *buffer, size_t length)
{
  // 调用方提供的容量须恰好等于全部片段的逻辑长度。
  ceph_assert(length == total_intended_len);

  // 先取偏移最大的片段，用它的末端建立连续性检查基准。
  map<uint64_t,pair<bufferlist,uint64_t> >::reverse_iterator p = partial.rbegin();
  // 没有任何片段时无需访问输出指针。
  if (p == partial.rend())
    return;

  // 存在片段时必须提供有效的目标地址。
  ceph_assert(buffer);

  // curr 是输出中的相对边界，end 是映射中的逻辑边界，两者起点可以不同。
  uint64_t curr = length;
  uint64_t end = p->first + p->second.second;
  // 每轮向前安放一段，同时验证它与已安放部分首尾相接。
  while (p != partial.rend()) {
    // sanity check
    ldout(cct, 20) << "assemble_result(" << this << ") " << p->first << "~" << p->second.second
		   << " " << p->second.first.length() << " bytes"
		   << dendl;
    // 相邻映射不能重叠或留白，空洞也必须显式占据逻辑长度。
    ceph_assert(p->first == end - p->second.second);
    // 当前段起点就是下一次逆向检查所需的终点。
    end = p->first;

    size_t len = p->second.first.length();
    // 先确认剩余空间足够，再按预期长度回退到本段起点。
    ceph_assert(curr >= p->second.second);
    curr -= p->second.second;
    // 短读时将实收前缀和缺失后缀分开写入。
    if (len < p->second.second) {
      // 整段为空时跳过复制，直接对整段补零。
      if (len)
	p->second.first.begin().copy(len, buffer + curr);
      // FIPS zeroization audit 20191117: this memset is not security related.
      // 从实收数据末尾开始清零，覆盖本段剩余空间。
      memset(buffer + curr + len, 0, p->second.second - len);
    } else {
      // 完整片段可直接复制到预留位置，无需另行填充。
      p->second.first.begin().copy(len, buffer + curr);
    }
    // 继续处理偏移更小的片段。
    ++p;
  }
  // 复制完成后释放片段，并核对写入范围恰好回到缓冲区首字节。
  partial.clear();
  ceph_assert(curr == 0);
}

// 输出紧排的数据和对应的目标区间表，空洞仅体现在逻辑位置与总长度中。
uint64_t Striper::StripedReadResult::assemble_result(
    CephContext *cct, std::map<uint64_t, uint64_t> *extent_map,
    bufferlist *bl)
{
  ldout(cct, 10) << "assemble_result(" << this << ")" << dendl;
  // 按目标偏移递增遍历，使区间表顺序与追加的数据一致。
  for (auto& p : partial) {
    // 记录原目标偏移，长度只取实际拥有的数据字节数。
    uint64_t off = p.first;
    uint64_t len = p.second.first.length();
    // 跳过纯空洞，短读片段也只登记有数据的前缀。
    if (len > 0) {
      // 区间表使用未压缩的逻辑偏移，数据链表中则不为缺口留空间。
      (*extent_map)[off] = len;
      // 按区间顺序把数据转移给调用方，不插入零字节。
      bl->claim_append(p.second.first);
    }
  }
  // 丢弃已消费的片段，保留逻辑计数作为返回值。
  partial.clear();
  // 返回值包含空洞，可能大于实际追加到链表的字节数。
  return total_intended_len;
}
