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

#include "ECMsgTypes.h"
#include "common/Formatter.h"

#include "common/ceph_context.h"

using std::list;
using std::make_pair;
using std::map;
using std::pair;
using std::set;
using ceph::bufferlist;
using ceph::Formatter;

using namespace std::literals;

// 未指定特性时，事务与控制字段按默认版本连续存放。
void ECSubWrite::encode(bufferlist &bl) const
{
  encode(bl, bl);
}

// 让两个输出参数指向同一缓冲区，仍按协商特性选版本。
void ECSubWrite::encode(bufferlist &bl, uint64_t features) const
{
  encode(bl, bl, features);
}

// 按接收端能力决定事务数据的位置和可追加的控制字段。
void ECSubWrite::encode(bufferlist &p_bl, bufferlist &d_bl, uint64_t features) const
{
  // 优先选带迁移水位的第六版，其次选可分离数据的第五版。
  uint8_t ver = HAVE_FEATURE(features, SERVER_VAMPIRE) ? 6 :
                HAVE_FEATURE(features, SERVER_TENTACLE) ? 5 : 4;
  // 在控制段预留结构长度，最低兼容版本为一。
  ENCODE_START(ver, 1, p_bl);
  // 先写发送端与两种请求编号，随后给出目标对象和统计。
  encode(from, p_bl);
  encode(tid, p_bl);
  encode(reqid, p_bl);
  encode(soid, p_bl);
  encode(stats, p_bl);
  // 第五版起允许把事务负载交给独立数据段。
  if (ver >= 5) {
    t.encode(p_bl, d_bl, features);
  } else {
    // 旧接收端只从控制段取事务，必须让两部分连续写入。
    t.encode(p_bl, p_bl, features);
  }
  // 事务之后依次带上写版本、裁剪点及本次日志。
  encode(at_version, p_bl);
  encode(trim_to, p_bl);
  encode(log_entries, p_bl);
  // 临时对象变化与命中集历史随同这批日志传送。
  encode(temp_added, p_bl);
  encode(temp_removed, p_bl);
  encode(updated_hit_set_history, p_bl);
  // 单独传递已提交位置和是否按恢复路径处理。
  encode(pg_committed_to, p_bl);
  encode(backfill_or_async_recovery, p_bl);
  // 只有第六版接收端才按约定读取迁移水位。
  if (ver >= 6) {
    encode(migration_watermark, p_bl);
  }
  // 回填控制段结构长度，不计独立数据段的字节。
  ENCODE_FINISH(p_bl);
}

// 共用游标让事务解码推进后续字段的起读位置。
void ECSubWrite::decode(bufferlist::const_iterator &bl)
{
  decode(bl, bl);
}

// 以报文中的实际版本恢复事务并补齐旧格式缺少的状态。
void ECSubWrite::decode(bufferlist::const_iterator &p_bl,
			bufferlist::const_iterator &d_bl)
{
  // 先校验可读版本和结构边界，再顺序取出请求身份。
  DECODE_START(6, p_bl);
  decode(from, p_bl);
  decode(tid, p_bl);
  decode(reqid, p_bl);
  decode(soid, p_bl);
  decode(stats, p_bl);
  // 第五版起由事务解码器同时消费控制段和数据段。
  if (struct_v >= 5) {
    t.decode(p_bl, d_bl);
  } else {
    // 老版本内嵌负载，不能推进独立数据游标。
    t.decode(p_bl, p_bl);
  }
  // 从事务末尾继续读取版本、日志及临时对象集合。
  decode(at_version, p_bl);
  decode(trim_to, p_bl);
  decode(log_entries, p_bl);
  decode(temp_added, p_bl);
  decode(temp_removed, p_bl);
  // 第一版没有命中集历史字段。
  if (struct_v >= 2) {
    decode(updated_hit_set_history, p_bl);
  }
  // 第三版起已提交位置与裁剪位置分开传递。
  if (struct_v >= 3) {
    decode(pg_committed_to, p_bl);
  } else {
    // 旧格式只提供裁剪点，用它代替缺失的提交边界。
    pg_committed_to = trim_to;
  }
  // 第四版起显式标志优先，空事务也可能来自普通写。
  if (struct_v >= 4) {
    decode(backfill_or_async_recovery, p_bl);
  } else {
    // The old protocol used an empty transaction to indicate backfill or async_recovery
    // 只有更早的报文才以空事务推断恢复模式。
    backfill_or_async_recovery = t.empty();
  }
  // 第六版才附带可选迁移位置。
  if (struct_v >= 6) {
    decode(migration_watermark, p_bl);
  } else {
    // 清除复用对象中可能残留的上次水位。
    migration_watermark.reset();
  }
  // 按声明的结构边界跳过本端未解析的尾部字段。
  DECODE_FINISH(p_bl);
}

std::ostream &operator<<(
  std::ostream &lhs, const ECSubWrite &rhs)
{
  lhs << "ECSubWrite(tid=" << rhs.tid
      << ", reqid=" << rhs.reqid
      << ", at_version=" << rhs.at_version
      << ", trim_to=" << rhs.trim_to
      << ", pg_committed_to=" << rhs.pg_committed_to;
  if (rhs.updated_hit_set_history)
    lhs << ", has_updated_hit_set_history";
  if (rhs.migration_watermark)
    lhs << ", migration_watermark=" << rhs.migration_watermark;
  if (rhs.backfill_or_async_recovery)
    lhs << ", backfill_or_async_recovery";
  return lhs <<  ")";
}

void ECSubWrite::dump(Formatter *f) const
{
  f->dump_unsigned("tid", tid);
  f->dump_stream("reqid") << reqid;
  f->dump_stream("at_version") << at_version;
  f->dump_stream("trim_to") << trim_to;
  f->dump_stream("pg_committed_to") << pg_committed_to;
  f->dump_bool("has_updated_hit_set_history",
      static_cast<bool>(updated_hit_set_history));
  f->dump_stream("migration_watermark") << migration_watermark;
  f->dump_bool("backfill_or_async_recovery", backfill_or_async_recovery);
}

list<ECSubWrite> ECSubWrite::generate_test_instances()
{
  list<ECSubWrite> o;
  o.emplace_back();
  o.back().tid = 1;
  o.back().at_version = eversion_t(2, 100);
  o.back().trim_to = eversion_t(1, 40);
  o.emplace_back();
  o.back().tid = 4;
  o.back().reqid = osd_reqid_t(entity_name_t::CLIENT(123), 1, 45678);
  o.back().at_version = eversion_t(10, 300);
  o.back().trim_to = eversion_t(5, 42);
  o.emplace_back();
  o.back().tid = 9;
  o.back().reqid = osd_reqid_t(entity_name_t::CLIENT(123), 1, 45678);
  o.back().at_version = eversion_t(10, 300);
  o.back().trim_to = eversion_t(5, 42);
  o.back().pg_committed_to = eversion_t(8, 250);
  o.back().migration_watermark = hobject_t(sobject_t("asdf", 1));
  return o;
}

// 将回执与原写编号绑定，分别记录提交和应用状态。
void ECSubWriteReply::encode(bufferlist &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(from, bl);
  encode(tid, bl);
  // 完整版本供主端更新对端进度，两阶段标志按固定顺序跟随。
  encode(last_complete, bl);
  encode(committed, bl);
  encode(applied, bl);
  ENCODE_FINISH(bl);
}

// 还原回执供主端按编号查找在途写。
void ECSubWriteReply::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(from, bl);
  decode(tid, bl);
  // 两个布尔值独立读取，不能从已应用推断已提交。
  decode(last_complete, bl);
  decode(committed, bl);
  decode(applied, bl);
  DECODE_FINISH(bl);
}

std::ostream &operator<<(
  std::ostream &lhs, const ECSubWriteReply &rhs)
{
  return lhs
    << "ECSubWriteReply(tid=" << rhs.tid
    << ", last_complete=" << rhs.last_complete
    << ", committed=" << rhs.committed
    << ", applied=" << rhs.applied << ")";
}

void ECSubWriteReply::dump(Formatter *f) const
{
  f->dump_unsigned("tid", tid);
  f->dump_stream("last_complete") << last_complete;
  f->dump_bool("committed", committed);
  f->dump_bool("applied", applied);
}

list<ECSubWriteReply> ECSubWriteReply::generate_test_instances()
{
  list<ECSubWriteReply> o;
  o.push_back(ECSubWriteReply());
  o.back().tid = 20;
  o.back().last_complete = eversion_t(100, 2000);
  o.back().committed = true;
  o.push_back(ECSubWriteReply());
  o.back().tid = 80;
  o.back().last_complete = eversion_t(50, 200);
  o.back().applied = true;
  return o;
}

// 根据访问提示特性选择逐段携带的字段。
void ECSubRead::encode(bufferlist &bl, uint64_t features) const
{
  // 对端不支持访问提示时写出版本二的二元区间。
  if ((features & CEPH_FEATURE_OSD_FADVISE_FLAGS) == 0) {
    ENCODE_START(2, 1, bl);
    encode(from, bl);
    encode(tid, bl);
    // 临时按对象组装旧格式，保留原请求供其他分片使用。
    map<hobject_t, list<pair<uint64_t, uint64_t> >> tmp;
    // 每个对象各建一份列表，避免不同对象的偏移混在一起。
    for (auto m = to_read.cbegin(); m != to_read.cend(); ++m) {
      list<pair<uint64_t, uint64_t> > tlist;
      // 按原顺序仅取字节偏移和长度。
      for (auto l = m->second.cbegin(); l != m->second.cend(); ++l) {
	tlist.push_back(std::make_pair(l->get<0>(), l->get<1>()));
      }
      tmp[m->first] = tlist;
    }
    // 兼容路径仍写入属性请求与子块表。
    encode(tmp, bl);
    encode(attrs_to_read, bl);
    encode(subchunks, bl);
    ENCODE_FINISH(bl);
    // 到此结束旧格式，后面带 OMAP 的布局不会再写一次。
    return;
  }

  // 第四版直接编码带访问提示的三元组。
  ENCODE_START(4, 2, bl);
  encode(from, bl);
  encode(tid, bl);
  encode(to_read, bl);
  encode(attrs_to_read, bl);
  encode(subchunks, bl);
  // 续读位置和头部请求独立传递，允许只请求其中一项。
  encode(omap_read_from, bl);
  encode(omap_headers_to_read, bl);
  ENCODE_FINISH(bl);
}

// 将历史格式转换为分片读取使用的请求结构。
void ECSubRead::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(4, bl);
  decode(from, bl);
  decode(tid, bl);
  // 此处仅对版本一执行二元组转换。
  if (struct_v == 1) {
    map<hobject_t, list<pair<uint64_t, uint64_t> >>tmp;
    decode(tmp, bl);
    // 按对象重建列表，保持区间次序与回包预期一致。
    for (auto m = tmp.cbegin(); m != tmp.cend(); ++m) {
      list<boost::tuple<uint64_t, uint64_t, uint32_t> > tlist;
      // 旧区间没有访问提示，第三项补零。
      for (auto l = m->second.cbegin(); l != m->second.cend(); ++l) {
	tlist.push_back(boost::make_tuple(l->first, l->second, 0));
      }
      to_read[m->first] = tlist;
    }
  } else {
    // 版本二及以上在这里直接按当前容器类型解码。
    decode(to_read, bl);
  }
  decode(attrs_to_read, bl);
  // 同时检查结构版本和兼容版本，满足两项才消费子块表。
  if (struct_v > 2 && struct_v.v > struct_compat) {
    decode(subchunks, bl);
  } else {
    // 否则为每个对象补一个从编号零开始、数量为一的范围。
    for (auto &i : to_read) {
      subchunks[i.first].push_back(make_pair(0, 1));
    }
  }
  // 第四版才有恢复 OMAP 使用的分页参数。
  if (struct_v >= 4) {
    decode(omap_read_from, bl);
    decode(omap_headers_to_read, bl);
  } else {
    // 复用旧版请求时丢弃此前的 OMAP 读取意图。
    omap_read_from.clear();
    omap_headers_to_read.clear();
  }
  DECODE_FINISH(bl);
}

/**
 * Calculate the cost of the SubOp read operation for mClock scheduler.
 * Cost is calculated based on whether the complete chunk/shard
 * or a subchunk needs to be read:
 * Case 1. Read the complete chunk aligned length:
 *  - Cost is set to the length of the chunk aligned extent size.
 * Case 2. Fragmented reads:
 *  - Cost is set by considering the subchunk length and count.
 *
 * Note: To retain the legacy behavior, a cost of '0' is returned as
 *       before for WeightedPriorityQueue scheduler.
 */
// 估算调度权重，实际返回长度由分片读结果决定。
uint64_t ECSubRead::cost(CephContext *cct, std::pair<int, int>& subchunk_info)
{
  uint64_t total_cost = 0;
  /**
   * While the cost is calculated by the primary shard with mClock
   * scheduler being active, the replica shard could still be
   * running on the legacy WPQ scheduler. In such a case, the
   * replica shard's decoding logic would set the cost to 0, which
   * is consistent with what the legacy WPQ scheduler expects.
   *
   * In the converse case, the primary shard running with the
   * legacy WPQ scheduler sends a cost of 0. The replica shard
   * running with mClock scheduler will interpret this and set
   * the cost to 1 accordingly.
   */
  // 非 mClock 队列沿用零成本约定。
  if (cct->_conf->osd_op_queue != "mclock_scheduler") {
    return total_cost; // Legacy behavior for WPQ scheduler
  }

  // 子块大小以字节计，数量取参数的第一项。
  uint64_t subchunk_size = subchunk_info.second;

  // 各对象分别按自己的子块选择计费。
  for (auto &&[hoid, tl] : to_read) {
    auto it = subchunks.find(hoid);
    // 缺少布局的对象不贡献本轮估算值。
    if (it == subchunks.end()) continue;

    auto &sc = it->second;
    // 空选择没有可累加的子块。
    if (sc.empty()) continue;

    // Case 1: Optimized / Complete chunk aligned read
    // 单个范围覆盖全部子块时直接累加各段请求长度。
    if (sc.size() == 1 && sc.front().second == subchunk_info.first) {
      for ([[maybe_unused]] auto &&[offset, len, flags] : tl) {
        total_cost += len;
      }
      // 整块已经计费，跳过下面的分段公式。
      continue;
    }

    // Case 2: Fragmented / Subchunk Reads
    uint64_t fragmented_shard_bytes = 0;
    // 对每个范围用连续子块数乘以单块字节数。
    for (auto &&k : sc) {
      fragmented_shard_bytes += (uint64_t)k.second * subchunk_size;
    }
    // 同一子块选择应用于该对象列表中的每个区间。
    total_cost += fragmented_shard_bytes * tl.size();
  }

  // Safety Boundary: mClock requires non-zero costs for tracking active ops
  // 即使只有属性请求，mClock 也至少记一个成本单位。
  return std::max<uint64_t>(total_cost, 1ULL);
}

std::ostream &operator<<(
  std::ostream &lhs, const ECSubRead &rhs)
{
  return lhs
    << "ECSubRead(tid=" << rhs.tid
    << ", to_read=" << rhs.to_read
    << ", subchunks=" << rhs.subchunks
    << ", attrs_to_read=" << rhs.attrs_to_read
    << ", omap_headers_to_read=" << rhs.omap_headers_to_read
    << ", omap_read_from=" << rhs.omap_read_from
    << ")";
}

void ECSubRead::dump(Formatter *f) const
{
  using extent_t = boost::tuple<uint64_t, uint64_t, uint32_t>;

  f->dump_stream("from") << from;
  f->dump_unsigned("tid", tid);

  // 'to_read' (map<hobject_t, list<tuple<offset, length, flags>>>)
  f->with_obj_array_section(
      "object"sv, to_read,
      [](Formatter& f, const hobject_t& oid, const list<extent_t>& extents) {
	f.dump_stream("oid") << oid;
	f.with_obj_array_section(
	    "extent", extents, [](Formatter& f, const extent_t& extent) {
	      f.dump_unsigned("off", extent.get<0>());
	      f.dump_unsigned("len", extent.get<1>());
	      f.dump_unsigned("flags", extent.get<2>());
	    });
      });

  // 'object_attrs_requested': 'attrs_to_read' (set<hobject_t>)
  f->with_obj_array_section(
      "object_attrs_requested"sv, attrs_to_read,
      [](Formatter& f, const hobject_t& oid) { f.dump_stream("oid") << oid; });

  // 'object_omap_headers_requested': 'headers_to_read' (set<hobject_t>)
  f->with_obj_array_section(
      "object_omap_headers_requested"sv, omap_headers_to_read,
      [](Formatter& f, const hobject_t& oid) { f.dump_stream("oid") << oid; });

  // 'omap_read_from' (map<hobject_t, string>)
  f->with_obj_array_section(
      "object"sv, omap_read_from,
      [](Formatter& f, const hobject_t& oid, const std::pair<std::string, uint64_t>& read_from) {
	f.dump_stream("oid") << oid;
	f.dump_string("start_after", read_from.first);
        f.dump_unsigned("max_bytes", read_from.second);
      });
}

list<ECSubRead> ECSubRead::generate_test_instances()
{
  list<ECSubRead> o;
  hobject_t hoid1(sobject_t("asdf", 1));
  hobject_t hoid2(sobject_t("asdf2", CEPH_NOSNAP));
  o.push_back(ECSubRead());
  o.back().from = pg_shard_t(2, shard_id_t(-1));
  o.back().tid = 1;
  o.back().to_read[hoid1].push_back(boost::make_tuple(100, 200, 0));
  o.back().to_read[hoid1].push_back(boost::make_tuple(400, 600, 0));
  o.back().to_read[hoid2].push_back(boost::make_tuple(400, 600, 0));
  o.back().attrs_to_read.insert(hoid1);
  o.push_back(ECSubRead());
  o.back().from = pg_shard_t(2, shard_id_t(-1));
  o.back().tid = 300;
  o.back().to_read[hoid1].push_back(boost::make_tuple(300, 200, 0));
  o.back().to_read[hoid2].push_back(boost::make_tuple(400, 600, 0));
  o.back().to_read[hoid2].push_back(boost::make_tuple(2000, 600, 0));
  o.back().attrs_to_read.insert(hoid2);
  return o;
}

// 单缓冲区重载以默认特性内嵌读回的数据。
void ECSubReadReply::encode(bufferlist &bl) const
{
  encode(bl, bl);
}

// 分离区间描述与内容，使数据段无需穿插长度前缀。
void ECSubReadReply::encode(bufferlist &p_bl,
			    bufferlist &d_bl,
			    uint64_t features) const
{
  // 支持 Tentacle 时发送第三版，旧端接收第一版。
  uint8_t ver = HAVE_FEATURE(features, SERVER_TENTACLE) ? 3 : 1;
  // 分段格式至少需要能识别第二版布局的解码器。
  uint8_t compat_ver = HAVE_FEATURE(features, SERVER_TENTACLE) ? 2 : 1;
  ENCODE_START(ver, compat_ver, p_bl);
  encode(from, p_bl);
  encode(tid, p_bl);
  // 分段模式在控制段逐级记录对象数和区间数。
  if (ver >= 2) {
    // Manual encode of std::map<hobject_t, std::list<std::pair<uint64_t,
    //   ceph::buffer::list> >> buffers_read;
    // data is encoded into d_bl to keep it aligned
    __u32 nmap = (__u32)(buffers_read.size());
    encode(nmap, p_bl);
    // 每个对象的区间列表单独计数，数据段沿相同次序拼接。
    for (auto [oid, datalist] : buffers_read) {
      encode(oid, p_bl);
      __u32 nlist = (__u32)(datalist.size());
      encode(nlist, p_bl);
      // 第一项是分片内偏移，实际字节数取自返回缓冲区。
      for (auto [result,bl] : datalist) {
	encode(result, p_bl);
	encode(bl.length(), p_bl);
	// 长度已在控制段写入，数据段只追加原始内容。
	encode_nohead(bl, d_bl);
      }
    }
  } else {
    // 第一版将整个映射连同内容编码进控制段。
    encode(buffers_read, p_bl);
  }
  // 属性和逐对象错误始终留在控制段。
  encode(attrs_read, p_bl);
  encode(errors, p_bl);
  // 第三版额外报告 OMAP 头、当前批次和是否读完。
  if (ver >= 3) {
    encode(omap_headers_read, p_bl);
    encode(omap_entries_read, p_bl);
    encode(omaps_complete, p_bl);
  }
  ENCODE_FINISH(p_bl);
}

// 共用游标以匹配单缓冲区写入顺序。
void ECSubReadReply::decode(bufferlist::const_iterator &bl)
{
  decode(bl, bl);
}

// 按控制段给出的对象和区间次序恢复每段数据。
void ECSubReadReply::decode(bufferlist::const_iterator &p_bl,
			    bufferlist::const_iterator &d_bl)
{
  DECODE_START(3, p_bl);
  decode(from, p_bl);
  decode(tid, p_bl);
  // 第一版直接从内嵌映射取得所有区间。
  if (struct_v < 2) {
    decode(buffers_read, p_bl);
  } else {
    // Manual decode of std::map<hobject_t, std::list<std::pair<uint64_t,
    //   ceph::buffer::list> >> buffers_read;
    // data is decoded from d_bl to keep it aligned
    __u32 nmap;
    decode(nmap, p_bl);
    // 手工重建前移除上个回复遗留的对象。
    buffers_read.clear();
    // 按对象计数循环，不能以数据段是否耗尽判断结束。
    while (nmap--) {
      hobject_t oid;
      decode(oid, p_bl);
      std::list<std::pair<uint64_t,ceph::buffer::list>> datalist;
      __u32 nlist;
      decode(nlist, p_bl);
      // 每个区间先读偏移，再读控制段中的字节数。
      while (nlist--) {
	uint64_t result;
	decode(result, p_bl);
	ceph::buffer::list bl;
	__u32 length;
	decode(length, p_bl);
	// 从数据段恰好取出该长度，下一段紧随其后。
	decode_nohead(length, bl, d_bl);
	datalist.emplace_back(make_pair(result, bl));
      }
      // 完整列表按对象交给主端聚合。
      buffers_read[oid] = datalist;
    }
  }
  // 将元数据和错误与相应对象的数据对应起来。
  decode(attrs_read, p_bl);
  decode(errors, p_bl);
  // 只有第三版及以后能报告 OMAP 分批读取状态。
  if (struct_v >= 3) {
    decode(omap_headers_read, p_bl);
    decode(omap_entries_read, p_bl);
    decode(omaps_complete, p_bl);
  } else {
    // 旧报文未提供这些结果，不能沿用之前的完成标志。
    omap_headers_read.clear();
    omap_entries_read.clear();
    omaps_complete.clear();
  }

  DECODE_FINISH(p_bl);
}

std::ostream &operator<<(
  std::ostream &lhs, const ECSubReadReply &rhs)
{
  lhs << "ECSubReadReply(tid=" << rhs.tid
      << ", attrs_read=" << rhs.attrs_read.size()
      << ", omap_headers_read=" << rhs.omap_headers_read.size()
      << ", omap_entries_read=" << rhs.omap_entries_read.size()
      << ", omaps_complete=[";

  bool first = true;
  for (const auto & [hoid, complete] : rhs.omaps_complete) {
    if (complete) {
      if (!first) {
        lhs << ", ";
      }
      lhs << hoid;
      first = false;
    }
  }

  lhs << "])";
  return lhs;
}


void ECSubReadReply::dump(Formatter* f) const
{
  using offset_pair_t = pair<uint64_t, bufferlist>;
  using extents_list_t = list<offset_pair_t>;

  f->dump_stream("from") << from;
  f->dump_unsigned("tid", tid);

  // 'buffers_read' (map<hobject_t, list<pair<uint64_t, bufferlist>>>)
  f->with_obj_array_section(
      "object"sv, buffers_read,
      [](Formatter& f, const hobject_t& oid, const extents_list_t& l) {
	f.dump_stream("oid") << oid;
	f.with_obj_array_section(
	    "extent", l,
	    [](Formatter& f, const offset_pair_t& offset_n_bl) {
	      const auto& [off, bl] = offset_n_bl;
	      f.dump_unsigned("off", off);
	      f.dump_unsigned("buf_len", bl.length());
	    });
      });

  // "attrs_returned" (mapping hobject_t to a <string to bl> table)
  f->with_obj_array_section(
      "object_attrs"sv, attrs_read,
      [](Formatter& f, const hobject_t& oid,
	 const std::map<std::string, ceph::buffer::list, std::less<>>& m) {
	f.dump_stream("oid") << oid;
	f.with_obj_array_section(
	    "attr", m,
	    [](Formatter& f, const std::string& attr,
	       const ceph::buffer::list& bl) {
	      f.dump_string("attr", attr);
	      f.dump_unsigned("val_len", bl.length());
	    });
      });

  // "errors": map<hobject_t, int>
  f->with_obj_array_section(
      "error_pair"sv, errors,
      [](Formatter& f, const hobject_t& oid, int err) {
	f.dump_stream("oid") << oid;
        f.dump_int("error", err);
      });

  // "omap_headers_returned": map<hobject_t, bl>
  f->with_obj_array_section(
      "object_omap_headers"sv, omap_headers_read,
      [](Formatter& f, const hobject_t& oid, const ceph::buffer::list& bl) {
	f.dump_stream("oid") << oid;
        f.dump_unsigned("header_len", bl.length());
      });

  // "omap_entries_returned" (mapping hobject_t to a <string to bl> table)
  f->with_obj_array_section(
      "object_omap_entries"sv, omap_entries_read,
      [](Formatter& f, const hobject_t& oid,
	 const std::map<std::string, ceph::buffer::list>& m) {
	f.dump_stream("oid") << oid;
	f.with_obj_array_section(
	    "omap_entry", m,
	    [](Formatter& f, const std::string& key,
	       const ceph::buffer::list& bl) {
	      f.dump_string("omap_key", key);
	      f.dump_unsigned("val_len", bl.length());
	    });
      });

  // "omap_complete": map<hobject_t, bool>
  f->with_obj_array_section(
      "object_omaps_complete"sv, omaps_complete,
      [](Formatter& f, const hobject_t& oid, const bool complete) {
	f.dump_stream("oid") << oid;
        f.dump_unsigned("omap_complete", complete);
      });
}

list<ECSubReadReply> ECSubReadReply::generate_test_instances()
{
  list<ECSubReadReply> o;
  hobject_t hoid1(sobject_t("asdf", 1));
  hobject_t hoid2(sobject_t("asdf2", CEPH_NOSNAP));
  bufferlist bl;
  bl.append_zero(100);
  bufferlist bl2;
  bl2.append_zero(200);
  o.push_back(ECSubReadReply());
  o.back().from = pg_shard_t(2, shard_id_t(-1));
  o.back().tid = 1;
  o.back().buffers_read[hoid1].push_back(make_pair(20, bl));
  o.back().buffers_read[hoid1].push_back(make_pair(2000, bl2));
  o.back().buffers_read[hoid2].push_back(make_pair(0, bl));
  o.back().attrs_read[hoid1]["foo"] = bl;
  o.back().attrs_read[hoid1]["_"] = bl2;
  o.push_back(ECSubReadReply());
  o.back().from = pg_shard_t(2, shard_id_t(-1));
  o.back().tid = 300;
  o.back().buffers_read[hoid2].push_back(make_pair(0, bl2));
  o.back().attrs_read[hoid2]["foo"] = bl;
  o.back().attrs_read[hoid2]["_"] = bl2;
  o.back().errors[hoid1] = -2;
  return o;
}
