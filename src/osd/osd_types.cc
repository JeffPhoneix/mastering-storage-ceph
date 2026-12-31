// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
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

#include "osd_types.h"
#include "osd_perf_counters.h"
#include "BloomHitSet.h"

#include <algorithm>
#include <list>
#include <map>
#include <ostream>
#include <sstream>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "librados/ListObjectImpl.h"

#include <boost/assign/list_of.hpp>

#include "include/ceph_features.h"
#include "include/encoding.h"
#include "include/stringify.h"
#include "include/variant_print.h"
#include "common/strtol.h" // for ritoa()

#include "crush/CrushWrapper.h"
extern "C" {
#include "crush/crush.h" // for CRUSH_ITEM_NONE
#include "crush/hash.h"
}

#include "common/ceph_context.h"
#include "common/JSONFormatter.h"
#include "common/snap_types.h"
#include "common/StackStringStream.h"
#include "include/utime_fmt.h"
#include "OSDMap.h"
#include "osd_types_fmt.h"
#include "os/Transaction.h"

using std::list;
using std::make_pair;
using std::map;
using std::ostream;
using std::pair;
using std::set;
using std::shared_ptr;
using std::string;
using std::unique_ptr;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::decode_nohead;
using ceph::encode;
using ceph::encode_nohead;
using ceph::Formatter;
using ceph::make_timespan;
using ceph::JSONFormatter;

using namespace std::literals;

const char *ceph_osd_flag_name(unsigned flag)
{
  switch (flag) {
  case CEPH_OSD_FLAG_ACK: return "ack";
  case CEPH_OSD_FLAG_ONNVRAM: return "onnvram";
  case CEPH_OSD_FLAG_ONDISK: return "ondisk";
  case CEPH_OSD_FLAG_RETRY: return "retry";
  case CEPH_OSD_FLAG_READ: return "read";
  case CEPH_OSD_FLAG_WRITE: return "write";
  case CEPH_OSD_FLAG_ORDERSNAP: return "ordersnap";
  case CEPH_OSD_FLAG_PEERSTAT_OLD: return "peerstat_old";
  case CEPH_OSD_FLAG_BALANCE_READS: return "balance_reads";
  case CEPH_OSD_FLAG_PARALLELEXEC: return "parallelexec";
  case CEPH_OSD_FLAG_PGOP: return "pgop";
  case CEPH_OSD_FLAG_EXEC: return "exec";
  case CEPH_OSD_FLAG_EXEC_PUBLIC: return "exec_public";
  case CEPH_OSD_FLAG_LOCALIZE_READS: return "localize_reads";
  case CEPH_OSD_FLAG_RWORDERED: return "rwordered";
  case CEPH_OSD_FLAG_IGNORE_CACHE: return "ignore_cache";
  case CEPH_OSD_FLAG_SKIPRWLOCKS: return "skiprwlocks";
  case CEPH_OSD_FLAG_IGNORE_OVERLAY: return "ignore_overlay";
  case CEPH_OSD_FLAG_FLUSH: return "flush";
  case CEPH_OSD_FLAG_MAP_SNAP_CLONE: return "map_snap_clone";
  case CEPH_OSD_FLAG_ENFORCE_SNAPC: return "enforce_snapc";
  case CEPH_OSD_FLAG_REDIRECTED: return "redirected";
  case CEPH_OSD_FLAG_KNOWN_REDIR: return "known_if_redirected";
  case CEPH_OSD_FLAG_FULL_TRY: return "full_try";
  case CEPH_OSD_FLAG_FULL_FORCE: return "full_force";
  case CEPH_OSD_FLAG_IGNORE_REDIRECT: return "ignore_redirect";
  case CEPH_OSD_FLAG_RETURNVEC: return "returnvec";
  case CEPH_OSD_FLAG_SUPPORTSPOOLEIO: return "supports_pool_eio";
  case CEPH_OSD_FLAG_EC_DIRECT_READ: return "ec_direct_read";
  default: return "???";
  }
}

string ceph_osd_flag_string(unsigned flags)
{
  string s;
  for (unsigned i=0; i<32; ++i) {
    if (flags & (1u<<i)) {
      if (s.length())
	s += "+";
      s += ceph_osd_flag_name(1u << i);
    }
  }
  if (s.length())
    return s;
  return string("-");
}

const char * ceph_osd_op_flag_name(unsigned flag)
{
  const char *name;

  switch(flag) {
    case CEPH_OSD_OP_FLAG_EXCL:
      name = "excl";
      break;
    case CEPH_OSD_OP_FLAG_FAILOK:
      name = "failok";
      break;
    case CEPH_OSD_OP_FLAG_FADVISE_RANDOM:
      name = "fadvise_random";
      break;
    case CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL:
      name = "fadvise_sequential";
      break;
    case CEPH_OSD_OP_FLAG_FADVISE_WILLNEED:
      name = "fadvise_willneed";
      break;
    case CEPH_OSD_OP_FLAG_FADVISE_DONTNEED:
      name = "fadvise_dontneed";
      break;
    case CEPH_OSD_OP_FLAG_FADVISE_NOCACHE:
      name = "fadvise_nocache";
      break;
    case CEPH_OSD_OP_FLAG_WITH_REFERENCE:
      name = "with_reference";
      break;
    case CEPH_OSD_OP_FLAG_SCRUB:
      name = "scrub";
      break;
    default:
      name = "???";
  };

  return name;
}

string ceph_osd_op_flag_string(unsigned flags)
{
  string s;
  for (unsigned i=0; i<32; ++i) {
    if (flags & (1u<<i)) {
      if (s.length())
	s += "+";
      s += ceph_osd_op_flag_name(1u << i);
    }
  }
  if (s.length())
    return s;
  return string("-");
}

string ceph_osd_alloc_hint_flag_string(unsigned flags)
{
  string s;
  for (unsigned i=0; i<32; ++i) {
    if (flags & (1u<<i)) {
      if (s.length())
	s += "+";
      s += ceph_osd_alloc_hint_flag_name(1u << i);
    }
  }
  if (s.length())
    return s;
  return string("-");
}

// 用 OSD 编号和分片号共同标识参与 PG 的副本。
void pg_shard_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(osd, bl);
  encode(shard, bl);
  ENCODE_FINISH(bl);
}
// 先恢复宿主 OSD，再恢复该位置对应的分片号。
void pg_shard_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(osd, bl);
  decode(shard, bl);
  DECODE_FINISH(bl);
}

void pg_shard_t::dump(ceph::Formatter *f) const {
  f->dump_unsigned("osd", osd);
  if (shard != shard_id_t::NO_SHARD) {
    f->dump_unsigned("shard", static_cast<unsigned>(shard));
  }
}

ostream &operator<<(ostream &lhs, const pg_shard_t &rhs)
{
  if (rhs.is_undefined())
    return lhs << "?";
  if (rhs.shard == shard_id_t::NO_SHARD)
    return lhs << rhs.get_osd();
  return lhs << rhs.get_osd() << '(' << int(rhs.shard) << ')';
}

void dump(Formatter* f, const osd_alerts_t& alerts)
{
  for (auto& a : alerts) {
    string s0 = " osd: ";
    s0 += stringify(a.first);
    string s;
    for (auto& aa : a.second) {
      s = s0;
      s += " ";
      s += aa.first;
      s += ":";
      s += aa.second;
      f->dump_string("alert", s);
    }
  }
}

// -- osd_reqid_t --
void osd_reqid_t::dump(Formatter *f) const
{
  f->dump_stream("name") << name;
  f->dump_int("inc", inc);
  f->dump_unsigned("tid", tid);
}

list<osd_reqid_t> osd_reqid_t::generate_test_instances()
{
  list<osd_reqid_t> o;
  o.emplace_back();
  o.push_back(osd_reqid_t(entity_name_t::CLIENT(123), 1, 45678));
  return o;
}

std::ostream& operator<<(std::ostream& out, const osd_reqid_t& r) {
  return out << r.name << "." << r.inc << ":" << r.tid;
}

// -- object_locator_t --

// 把对象的路由依据写入定位器，接收端据此重建原始 PG。
void object_locator_t::encode(ceph::buffer::list& bl) const
{
  // verify that nobody's corrupted the locator
  // 显式哈希和非空定位键只能选一个，否则无法确定采用哪条路由。
  ceph_assert(hash == -1 || key.empty());
  __u8 encode_compat = 3;
  ENCODE_START(6, encode_compat, bl);
  encode(pool, bl);
  int32_t preferred = -1;  // tell old code there is no preferred osd (-1).
  encode(preferred, bl);
  encode(key, bl);
  encode(nspace, bl);
  encode(hash, bl);
  // 使用显式哈希时要求读端至少理解第六版，避免忽略哈希后改投别的 PG。
  if (hash != -1)
    encode_compat = std::max<std::uint8_t>(encode_compat, 6); // need to interpret the hash
  ENCODE_FINISH_NEW_COMPAT(bl, encode_compat);
}

// 根据定位器版本恢复池、定位键、命名空间及可选哈希。
void object_locator_t::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START_LEGACY_COMPAT_LEN(6, 3, 3, p);
  // 第一版使用较窄的池号和首选 OSD 字段，两者都要按旧宽度消费。
  if (struct_v < 2) {
    int32_t op;
    decode(op, p);
    pool = op;
    int16_t pref;
    decode(pref, p);
  } else {
    decode(pool, p);
    int32_t preferred;
    decode(preferred, p);
  }
  decode(key, p);
  // 第五版起命名空间参与区分同名对象。
  if (struct_v >= 5)
    decode(nspace, p);
  // 旧记录缺少显式哈希，用负一让路由端重新计算。
  if (struct_v >= 6)
    decode(hash, p);
  else
    hash = -1;
  DECODE_FINISH(p);
  // verify that nobody's corrupted the locator
  // 解码结束时再次检查两种定位依据互斥。
  ceph_assert(hash == -1 || key.empty());
}

void object_locator_t::dump(Formatter *f) const
{
  f->dump_int("pool", pool);
  f->dump_string("key", key);
  f->dump_string("namespace", nspace);
  f->dump_int("hash", hash);
}

list<object_locator_t> object_locator_t::generate_test_instances()
{
  list<object_locator_t> o;
  o.emplace_back();
  o.push_back(object_locator_t(123));
  o.push_back(object_locator_t(123, 876));
  o.push_back(object_locator_t(1, "n2"));
  o.push_back(object_locator_t(1234, "", "key"));
  o.push_back(object_locator_t(12, "n1", "key2"));
  return o;
}

std::ostream& operator<<(std::ostream& out, const object_locator_t& loc)
{
  out << "@" << loc.pool;
  if (!loc.nspace.empty())
    out << ";" << loc.nspace;
  if (!loc.key.empty())
    out << ":" << loc.key;
  return out;
}

// -- request_redirect_t --
// 重定向同时携带目标位置和对象名，允许重试时改变路由。
void request_redirect_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(2, 1, bl);
  encode(redirect_locator, bl);
  encode(redirect_object, bl);
  // legacy of the removed osd_instructions member
  // 保留旧指令的空长度，让新加的迁移水位紧随其后。
  encode((uint32_t)0, bl);
  encode(redirect_migration_watermark, bl);
  ENCODE_FINISH(bl);
}

// 按旧指令的实际字节数找到重定向记录的扩展部分。
void request_redirect_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(2, bl);
  uint32_t legacy_osd_instructions_len;
  decode(redirect_locator, bl);
  decode(redirect_object, bl);
  decode(legacy_osd_instructions_len, bl);
  // 有旧指令时只移动游标，不解释其内容。
  if (legacy_osd_instructions_len) {
    bl += legacy_osd_instructions_len;
  }
  // 第二版才携带迁移水位。
  if (struct_v >= 2) {
    decode(redirect_migration_watermark, bl);
  }
  DECODE_FINISH(bl);
}

void request_redirect_t::dump(Formatter *f) const
{
  f->dump_string("object", redirect_object);
  f->open_object_section("locator");
  redirect_locator.dump(f);
  f->close_section(); // locator
  if (redirect_migration_watermark) {
    f->dump_stream("migration_watermark") << *redirect_migration_watermark;
  }
}

list<request_redirect_t> request_redirect_t::generate_test_instances()
{
  list<request_redirect_t> o;
  object_locator_t loc(1, "redir_obj");
  o.push_back(request_redirect_t());
  o.push_back(request_redirect_t(loc, 0));
  o.push_back(request_redirect_t(loc, "redir_obj"));
  o.push_back(request_redirect_t(loc));
  o.push_back(request_redirect_t(loc, 0,
      hobject_t(object_t("objname"), "key", 123, 456, -1, "")));
  return o;
}

std::ostream& operator<<(std::ostream& out, const request_redirect_t& redir) {
  out << "object " << redir.redirect_object << ", locator{" << redir.redirect_locator << "}";
  return out;
}

// -- osd_core_hint_t --
// 将核编号与对应端口成对发送。
void osd_core_hint_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(core, bl);
  encode(port, bl);
  ENCODE_FINISH(bl);
}

// 从同一个提示记录还原核与端口的对应关系。
void osd_core_hint_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(core, bl);
  decode(port, bl);
  DECODE_FINISH(bl);
}

void osd_core_hint_t::dump(Formatter *f) const
{
  f->dump_unsigned("core", core);
  f->dump_unsigned("port", port);
}

list<osd_core_hint_t> osd_core_hint_t::generate_test_instances()
{
  list<osd_core_hint_t> o;
  o.push_back(osd_core_hint_t());
  o.push_back(osd_core_hint_t(3, 6810));
  return o;
}

void objectstore_perf_stat_t::dump(Formatter *f) const
{
  // *_ms values just for compatibility.
  f->dump_float("commit_latency_ms", os_commit_latency_ns / 1000000.0);
  f->dump_float("apply_latency_ms", os_apply_latency_ns / 1000000.0);
  f->dump_unsigned("commit_latency_ns", os_commit_latency_ns);
  f->dump_unsigned("apply_latency_ns", os_apply_latency_ns);
}

// 按对端能力选择提交和应用延迟的时间单位。
void objectstore_perf_stat_t::encode(ceph::buffer::list &bl, uint64_t features) const
{
  uint8_t target_v = 2;
  // 缺少纳秒特性时回退到旧的毫秒格式。
  if (!HAVE_FEATURE(features, OS_PERF_STAT_NS)) {
    target_v = 1;
  }
  ENCODE_START(target_v, target_v, bl);
  if (target_v >= 2) {
    encode(os_commit_latency_ns, bl);
    encode(os_apply_latency_ns, bl);
  } else {
    // 整除会舍去不足一毫秒的部分。
    constexpr auto NS_PER_MS = std::chrono::nanoseconds(1ms).count();
    uint32_t commit_latency_ms = os_commit_latency_ns / NS_PER_MS;
    uint32_t apply_latency_ms = os_apply_latency_ns / NS_PER_MS;
    encode(commit_latency_ms, bl); // for compatibility with older monitor.
    encode(apply_latency_ms, bl); // for compatibility with older monitor.
  }
  ENCODE_FINISH(bl);
}

// 将两代延迟记录统一换算成内存使用的纳秒值。
void objectstore_perf_stat_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(2, bl);
  if (struct_v >= 2) {
    decode(os_commit_latency_ns, bl);
    decode(os_apply_latency_ns, bl);
  } else {
    uint32_t commit_latency_ms;
    uint32_t apply_latency_ms;
    decode(commit_latency_ms, bl);
    decode(apply_latency_ms, bl);
    // 旧值乘回单位倍率也无法恢复先前舍去的精度。
    constexpr auto NS_PER_MS = std::chrono::nanoseconds(1ms).count();
    os_commit_latency_ns = commit_latency_ms * NS_PER_MS;
    os_apply_latency_ns = apply_latency_ms * NS_PER_MS;
  }
  DECODE_FINISH(bl);
}

std::list<objectstore_perf_stat_t> objectstore_perf_stat_t::generate_test_instances()
{
  std::list<objectstore_perf_stat_t> o;
  o.push_back(objectstore_perf_stat_t());
  o.push_back(objectstore_perf_stat_t());
  o.back().os_commit_latency_ns = 20000000;
  o.back().os_apply_latency_ns = 30000000;
  return o;
}

// -- osd_stat_t --
void osd_stat_t::dump(Formatter *f, bool with_net) const
{
  f->dump_unsigned("up_from", up_from);
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("num_pgs", num_pgs);
  f->dump_unsigned("num_osds", num_osds);
  f->dump_unsigned("num_per_pool_osds", num_per_pool_osds);
  f->dump_unsigned("num_per_pool_omap_osds", num_per_pool_omap_osds);

  /// dump legacy stats fields to ensure backward compatibility.
  f->dump_unsigned("kb", statfs.kb());
  f->dump_unsigned("kb_used", statfs.kb_used_raw());
  f->dump_unsigned("kb_used_data", statfs.kb_used_data());
  f->dump_unsigned("kb_used_omap", statfs.kb_used_omap());
  f->dump_unsigned("kb_used_meta", statfs.kb_used_internal_metadata());
  f->dump_unsigned("kb_avail", statfs.kb_avail());
  ////////////////////

  f->open_object_section("statfs");
  statfs.dump(f);
  f->close_section();
  f->open_array_section("hb_peers");
  for (auto p : hb_peers)
    f->dump_int("osd", p);
  f->close_section();
  f->dump_int("snap_trim_queue_len", snap_trim_queue_len);
  f->dump_int("num_snap_trimming", num_snap_trimming);
  f->dump_int("num_shards_repaired", num_shards_repaired);
  f->open_object_section("op_queue_age_hist");
  op_queue_age_hist.dump(f);
  f->close_section();
  f->open_object_section("perf_stat");
  os_perf_stat.dump(f);
  f->close_section();
  f->open_array_section("alerts");
  ::dump(f, os_alerts);
  f->close_section();
  if (with_net) {
    dump_ping_time(f);
  }
}

void osd_stat_t::dump_ping_time(Formatter *f) const
{
  f->open_array_section("network_ping_times");
  for (auto &i : hb_pingtime) {
    f->open_object_section("entry");
    f->dump_int("osd", i.first);
    const time_t lu(i.second.last_update);
    char buffer[26];
    string lustr(ctime_r(&lu, buffer));
    lustr.pop_back();   // Remove trailing \n
    f->dump_string("last update", lustr);
    f->open_array_section("interfaces");
    f->open_object_section("interface");
    f->dump_string("interface", "back");
    f->open_object_section("average");
    f->dump_float("1min", i.second.back_pingtime[0]/1000.0);
    f->dump_float("5min", i.second.back_pingtime[1]/1000.0);
    f->dump_float("15min", i.second.back_pingtime[2]/1000.0);
    f->close_section(); // average
    f->open_object_section("min");
    f->dump_float("1min", i.second.back_min[0]/1000.0);
    f->dump_float("5min", i.second.back_min[1]/1000.0);
    f->dump_float("15min", i.second.back_min[2]/1000.0);
    f->close_section(); // min
    f->open_object_section("max");
    f->dump_float("1min", i.second.back_max[0]/1000.0);
    f->dump_float("5min", i.second.back_max[1]/1000.0);
    f->dump_float("15min", i.second.back_max[2]/1000.0);
    f->close_section(); // max
    f->dump_float("last", i.second.back_last/1000.0);
    f->close_section(); // interface

    if (i.second.front_pingtime[0] != 0) {
      f->open_object_section("interface");
      f->dump_string("interface", "front");
      f->open_object_section("average");
      f->dump_float("1min", i.second.front_pingtime[0]/1000.0);
      f->dump_float("5min", i.second.front_pingtime[1]/1000.0);
      f->dump_float("15min", i.second.front_pingtime[2]/1000.0);
      f->close_section(); // average
      f->open_object_section("min");
      f->dump_float("1min", i.second.front_min[0]/1000.0);
      f->dump_float("5min", i.second.front_min[1]/1000.0);
      f->dump_float("15min", i.second.front_min[2]/1000.0);
      f->close_section(); // min
      f->open_object_section("max");
      f->dump_float("1min", i.second.front_max[0]/1000.0);
      f->dump_float("5min", i.second.front_max[1]/1000.0);
      f->dump_float("15min", i.second.front_max[2]/1000.0);
      f->close_section(); // max
      f->dump_float("last", i.second.front_last/1000.0);
      f->close_section(); // interface
    }
    f->close_section(); // interfaces
    f->close_section(); // entry
  }
  f->close_section(); // network_ping_time
}

// 在完整容量结构之前保留旧读端需要的容量摘要。
void osd_stat_t::encode(ceph::buffer::list &bl, uint64_t features) const
{
  ENCODE_START(14, 2, bl);

  //////// for compatibility ////////
  // 旧字段以 KiB 表示，已用量取原始占用。
  int64_t kb = statfs.kb();
  int64_t kb_used = statfs.kb_used_raw();
  int64_t kb_avail = statfs.kb_avail();
  encode(kb, bl);
  encode(kb_used, bl);
  encode(kb_avail, bl);
  ///////////////////////////////////

  encode(snap_trim_queue_len, bl);
  encode(num_snap_trimming, bl);
  encode(hb_peers, bl);
  encode((uint32_t)0, bl);
  encode(op_queue_age_hist, bl);
  // 存储延迟的编码精度由本次协商的特性决定。
  encode(os_perf_stat, bl, features);
  encode(up_from, bl);
  encode(seq, bl);
  encode(num_pgs, bl);

  //////// for compatibility ////////
  int64_t kb_used_data = statfs.kb_used_data();
  int64_t kb_used_omap = statfs.kb_used_omap();
  int64_t kb_used_meta = statfs.kb_used_internal_metadata();
  encode(kb_used_data, bl);
  encode(kb_used_omap, bl);
  encode(kb_used_meta, bl);
  // 新读端以完整统计为准，无需从截断的摘要反推字节数。
  encode(statfs, bl);
  ///////////////////////////////////
  encode(os_alerts, bl);
  encode(num_shards_repaired, bl);
  encode(num_osds, bl);
  encode(num_per_pool_osds, bl);
  encode(num_per_pool_omap_osds, bl);

  // hb_pingtime map
  // 先写对端数量，每个 OSD 按后端、前端顺序保存三个窗口的心跳统计。
  encode((int)hb_pingtime.size(), bl);
  for (auto i : hb_pingtime) {
    encode(i.first, bl); // osd
    encode(i.second.last_update, bl);
    encode(i.second.back_pingtime[0], bl);
    encode(i.second.back_pingtime[1], bl);
    encode(i.second.back_pingtime[2], bl);
    encode(i.second.back_min[0], bl);
    encode(i.second.back_min[1], bl);
    encode(i.second.back_min[2], bl);
    encode(i.second.back_max[0], bl);
    encode(i.second.back_max[1], bl);
    encode(i.second.back_max[2], bl);
    encode(i.second.back_last, bl);
    encode(i.second.front_pingtime[0], bl);
    encode(i.second.front_pingtime[1], bl);
    encode(i.second.front_pingtime[2], bl);
    encode(i.second.front_min[0], bl);
    encode(i.second.front_min[1], bl);
    encode(i.second.front_min[2], bl);
    encode(i.second.front_max[0], bl);
    encode(i.second.front_max[1], bl);
    encode(i.second.front_max[2], bl);
    encode(i.second.front_last, bl);
  }
  ENCODE_FINISH(bl);
}

// 从不同年代的 OSD 上报恢复统一的容量与运行统计。
void osd_stat_t::decode(ceph::buffer::list::const_iterator &bl)
{
  int64_t kb, kb_used,kb_avail;
  int64_t kb_used_data, kb_used_omap, kb_used_meta;
  DECODE_START_LEGACY_COMPAT_LEN(14, 2, 2, bl);
  decode(kb, bl);
  decode(kb_used, bl);
  decode(kb_avail, bl);
  decode(snap_trim_queue_len, bl);
  decode(num_snap_trimming, bl);
  decode(hb_peers, bl);
  // 消费已废弃的出向心跳列表以对齐后续字段。
  vector<int> num_hb_out;
  decode(num_hb_out, bl);
  if (struct_v >= 3)
    decode(op_queue_age_hist, bl);
  if (struct_v >= 4)
    decode(os_perf_stat, bl);
  // 第六版起可用启动时期和序号区分上报批次。
  if (struct_v >= 6) {
    decode(up_from, bl);
    decode(seq, bl);
  }
  if (struct_v >= 7) {
    decode(num_pgs, bl);
  }
  // 旧版没有分项时把全部已用空间归到数据项。
  if (struct_v >= 8) {
    decode(kb_used_data, bl);
    decode(kb_used_omap, bl);
    decode(kb_used_meta, bl);
  } else {
    kb_used_data = kb_used;
    kb_used_omap = 0;
    kb_used_meta = 0;
  }
  // 第九版之前只能从 KiB 摘要重建字节计数。
  if (struct_v >= 9) {
    decode(statfs, bl);
  } else {
    statfs.reset();
    statfs.total = kb << 10;
    statfs.available = kb_avail << 10;
    // actually it's totally unexpected to have ststfs.total < statfs.available
    // here but unfortunately legacy generate_test_instances produced such a
    // case hence inserting some handling rather than assert
    // 先求不可用空间并防止可用量大于总量时下溢。
    statfs.internally_reserved =
      statfs.total > statfs.available ? statfs.total - statfs.available : 0;
    kb_used <<= 10;
    // 扣除已用空间，负的预留估计按零计。
    if ((int64_t)statfs.internally_reserved > kb_used) {
      statfs.internally_reserved -= kb_used;
    } else {
      statfs.internally_reserved = 0;
    }
    statfs.allocated = kb_used_data << 10;
    statfs.omap_allocated = kb_used_omap << 10;
    statfs.internal_metadata = kb_used_meta << 10;
  }
  // 旧上报缺少告警和修复计数时清除先前样本。
  if (struct_v >= 10) {
    decode(os_alerts, bl);
  } else {
    os_alerts.clear();
  }
  if (struct_v >= 11) {
    decode(num_shards_repaired, bl);
  } else {
    num_shards_repaired = 0;
  }
  // 后续版本分别记录参与总量、分池和分池映射统计的 OSD 数。
  if (struct_v >= 12) {
    decode(num_osds, bl);
    decode(num_per_pool_osds, bl);
  } else {
    num_osds = 0;
    num_per_pool_osds = 0;
  }
  if (struct_v >= 13) {
    decode(num_per_pool_omap_osds, bl);
  } else {
    num_per_pool_omap_osds = 0;
  }
  // 心跳表按整份样本替换，旧版本不能沿用先前对端。
  hb_pingtime.clear();
  if (struct_v >= 14) {
    int count;
    decode(count, bl);
    // 每轮读完两张网络的统计后再按对端编号入表。
    for (int i = 0 ; i < count ; i++) {
      int osd;
      decode(osd, bl);
      struct Interfaces ifs;
      decode(ifs.last_update, bl);
      decode(ifs.back_pingtime[0],bl);
      decode(ifs.back_pingtime[1], bl);
      decode(ifs.back_pingtime[2], bl);
      decode(ifs.back_min[0],bl);
      decode(ifs.back_min[1], bl);
      decode(ifs.back_min[2], bl);
      decode(ifs.back_max[0],bl);
      decode(ifs.back_max[1], bl);
      decode(ifs.back_max[2], bl);
      decode(ifs.back_last, bl);
      decode(ifs.front_pingtime[0], bl);
      decode(ifs.front_pingtime[1], bl);
      decode(ifs.front_pingtime[2], bl);
      decode(ifs.front_min[0], bl);
      decode(ifs.front_min[1], bl);
      decode(ifs.front_min[2], bl);
      decode(ifs.front_max[0], bl);
      decode(ifs.front_max[1], bl);
      decode(ifs.front_max[2], bl);
      decode(ifs.front_last, bl);
      hb_pingtime[osd] = ifs;
    }
  }
  DECODE_FINISH(bl);
}

std::list<osd_stat_t> osd_stat_t::generate_test_instances()
{
  std::list<osd_stat_t> o;

  o.emplace_back();

  o.emplace_back();
  list<store_statfs_t> ll = store_statfs_t::generate_test_instances();
  o.back().statfs = ll.back();
  o.back().hb_peers.push_back(7);
  o.back().snap_trim_queue_len = 8;
  o.back().num_snap_trimming = 99;
  o.back().num_shards_repaired = 101;
  o.back().os_alerts[0].emplace(
    "some alert", "some alert details");
  o.back().os_alerts[1].emplace(
    "some alert2", "some alert2 details");
  struct Interfaces gen_interfaces = {
	123456789, { 1000, 900, 800 }, { 990, 890, 790 }, { 1010, 910, 810 }, 1001,
	 { 1100, 1000, 900 }, { 1090, 990, 890 }, { 1110, 1010, 910 }, 1101 };
  o.back().hb_pingtime[20] = gen_interfaces;
  gen_interfaces = {
	987654321, { 100, 200, 300 }, { 90, 190, 290 }, { 110, 210, 310 }, 101 };
  o.back().hb_pingtime[30] = gen_interfaces;

  return o;
}

std::ostream& operator<<(std::ostream& out, const osd_stat_t& s) {
  return out << "osd_stat(" << s.statfs << ", "
	     << "peers " << s.hb_peers
	     << " op hist " << s.op_queue_age_hist.h
	     << ")";
}

// -- pg_t --

// 用十进制池号和十六进制种子构造 PG 名称。
int pg_t::print(char *o, int maxlen) const
{
  return snprintf(o, maxlen, "%llu.%x", (unsigned long long)pool(), ps());
}

// 只要求读到池号和种子，尾部字符由外层名称解析器判定。
bool pg_t::parse(const char *s)
{
  uint64_t ppool;
  uint32_t pseed;
  int r = sscanf(s, "%llu.%x", (long long unsigned *)&ppool, &pseed);
  // 两个分量都读到后才覆盖原 PG。
  if (r < 2)
    return false;
  m_pool = ppool;
  m_seed = pseed;
  return true;
}

// 先识别 PG 前缀，再尝试解析可选的分片标记。
bool spg_t::parse(const char *s)
{
  // 无分片后缀时沿用复制池的哨兵值。
  shard = shard_id_t::NO_SHARD;
  uint64_t ppool;
  uint32_t pseed;
  uint32_t pshard;
  int r = sscanf(s, "%llu.%x", (long long unsigned *)&ppool, &pseed);
  if (r < 2)
    return false;
  pgid.set_pool(ppool);
  pgid.set_ps(pseed);

  const char *p = strchr(s, 's');
  // 出现标记却读不到十进制编号时解析失败，此时 PG 前缀已经写入。
  if (p) {
    r = sscanf(p, "s%u", &pshard);
    if (r == 1) {
      shard = shard_id_t(pshard);
    } else {
      return false;
    }
  }
  return true;
}

// 从缓冲区尾部回填名称，返回第一个有效字符的位置。
char *spg_t::calc_name(char *buf, const char *suffix_backwords) const
{
  // 后缀倒序传入，向低地址写回后恢复原顺序。
  while (*suffix_backwords)
    *--buf = *suffix_backwords++;

  // 只有具体分片才在 PG 名后加分片编号。
  if (!is_no_shard()) {
    buf = ritoa<uint8_t, 10>((uint8_t)shard.id, buf);
    *--buf = 's';
  }

  return pgid.calc_name(buf, "");
}

// 在栈上预留终止符，再从回填起点复制完整名称。
std::string spg_t::calc_name_sring() const
{
  char buf[spg_t::calc_name_buf_size];
  buf[spg_t::calc_name_buf_size - 1] = '\0';
  return string{calc_name(buf + spg_t::calc_name_buf_size - 1, "")};
}

// 将逻辑 PG 和分片位置一起编码以区分同一 PG 的不同分片。
void spg_t::encode(ceph::buffer::list &bl) const {
  ENCODE_START(1, 1, bl);
  encode(pgid, bl);
  encode(shard, bl);
  ENCODE_FINISH(bl);
}

// 从同一记录还原逻辑 PG 及其分片位置。
void spg_t::decode(ceph::buffer::list::const_iterator& bl) {
  DECODE_START(1, bl);
  decode(pgid, bl);
  decode(shard, bl);
  DECODE_FINISH(bl);
}

void spg_t::dump(ceph::Formatter *f) const {
  f->dump_stream("pgid") << pgid;
  f->dump_unsigned("shard", static_cast<unsigned>(shard));
}

ostream& operator<<(ostream& out, const spg_t &pg)
{
  char buf[spg_t::calc_name_buf_size];
  buf[spg_t::calc_name_buf_size - 1] = '\0';
  out << pg.calc_name(buf + spg_t::calc_name_buf_size - 1, "");
  return out;
}

// 用扩容前的稳定取模规则找出当前种子原来所属的 PG。
pg_t pg_t::get_ancestor(unsigned old_pg_num) const
{
  int old_bits = cbits(old_pg_num);
  int old_mask = (1 << old_bits) - 1;
  pg_t ret = *this;
  ret.m_seed = ceph_stable_mod(m_seed, old_pg_num, old_mask);
  return ret;
}

// 判断当前 PG 会分出哪些新种子，可省略子集输出。
bool pg_t::is_split(unsigned old_pg_num, unsigned new_pg_num, set<pg_t> *children) const
{
  //ceph_assert(m_seed < old_pg_num);
  // 旧范围之外的种子不能充当本轮分裂的父 PG。
  if (m_seed >= old_pg_num) {
    // degenerate case
    return false;
  }
  // 数量未增加时没有新子 PG。
  if (new_pg_num <= old_pg_num)
    return false;

  bool split = false;
  if (true) {
    unsigned old_bits = cbits(old_pg_num);
    unsigned old_mask = (1 << old_bits) - 1;
    // 枚举保留原种子低位、向高位扩展的候选编号。
    for (unsigned n = 1; ; n++) {
      unsigned next_bit = (n << (old_bits-1));
      unsigned s = next_bit | m_seed;

      // 排除已有 PG 和按位合并后仍指向自身的候选。
      if (s < old_pg_num || s == m_seed)
	continue;
      // 达到新数量上界后结束枚举。
      if (s >= new_pg_num)
	break;
      // 只有按旧规则映回本 PG 的新编号才属于它。
      if ((unsigned)ceph_stable_mod(s, old_pg_num, old_mask) == m_seed) {
	split = true;
	// 仅查询是否分裂时无需构建子 PG 集合。
	if (children)
	  children->insert(pg_t(s, m_pool));
      }
    }
  }
  if (false) {
    // brute force
    int old_bits = cbits(old_pg_num);
    int old_mask = (1 << old_bits) - 1;
    for (unsigned x = old_pg_num; x < new_pg_num; ++x) {
      unsigned o = ceph_stable_mod(x, old_pg_num, old_mask);
      if (o == m_seed) {
	split = true;
	children->insert(pg_t(x, m_pool));
      }
    }
  }
  return split;
}

// 计算该 PG 在对象哈希低位实际占用的位数。
unsigned pg_t::get_split_bits(unsigned pg_num) const {
  // 单个 PG 覆盖全空间，无需固定位。
  if (pg_num == 1)
    return 0;
  ceph_assert(pg_num > 1);

  // Find unique p such that pg_num \in [2^(p-1), 2^p)
  unsigned p = cbits(pg_num);
  ceph_assert(p); // silence coverity #751330 

  // 尚未均分时，已经分裂的低位前缀要多比较一位。
  if ((m_seed % (1<<(p-1))) < (pg_num % (1<<(p-1))))
    return p;
  else
    return p - 1;
}

// 判断缩容是否移除本 PG，并可返回最终承接对象的祖先。
bool pg_t::is_merge_source(
  unsigned old_pg_num,
  unsigned new_pg_num,
  pg_t *parent) const
{
  // 只有原来存在且落在新范围之外的种子需要迁出。
  if (m_seed < old_pg_num &&
      m_seed >= new_pg_num) {
    if (parent) {
      pg_t t = *this;
      // 一次跨越多级时持续清除最高有效位，直到祖先仍在新范围内。
      while (t.m_seed >= new_pg_num) {
	t = t.get_parent();
      }
      *parent = t;
    }
    return true;
  }
  return false;
}

// 从非零种子去掉最高有效位得到直接父 PG。
pg_t pg_t::get_parent() const
{
  unsigned bits = cbits(m_seed);
  ceph_assert(bits);
  pg_t retval = *this;
  retval.m_seed &= ~((~0)<<(bits - 1));
  return retval;
}

// 以空名称和当前种子构造 PG 对象范围的起点。
hobject_t pg_t::get_hobj_start() const
{
  return hobject_t(object_t(), string(), 0, m_seed, m_pool,
		   string());
}

// 在位反转后的对象排序空间中计算 PG 的上界。
hobject_t pg_t::get_hobj_end(unsigned pg_num) const
{
  // note: this assumes a bitwise sort; with the legacy nibblewise
  // sort a PG did not always cover a single contiguous range of the
  // (bit-reversed) hash range.
  unsigned bits = get_split_bits(pg_num);
  uint64_t rev_start = hobject_t::_reverse_bits(m_seed);
  // 将可变位全置一后加一，用宽整数保留越界进位。
  uint64_t rev_end = (rev_start | (0xffffffff >> bits)) + 1;
  // 最后一个区间用全局最大对象收尾，避免截断后绕回零。
  if (rev_end >= 0x100000000) {
    ceph_assert(rev_end == 0x100000000);
    return hobject_t::get_max();
  } else {
    // 普通边界需反转回对象保存的哈希位序。
    return hobject_t(object_t(), string(), CEPH_NOSNAP,
		   hobject_t::_reverse_bits(rev_end), m_pool,
		   string());
  }
}

// 按固定布局写入池号与种子，旧首选位置留作占位。
void pg_t::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  __u8 v = 1;
  encode(v, bl);
  encode(m_pool, bl);
  encode(m_seed, bl);
  encode((int32_t)-1, bl); // was preferred
}

// 消费完整的固定布局，跳过已废弃的首选位置。
void pg_t::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 v;
  decode(v, bl);
  decode(m_pool, bl);
  decode(m_seed, bl);
  bl += sizeof(int32_t); // was preferred
}

// 由外层识别旧格式后先读旧结构再转换为当前 PG。
void pg_t::decode_old(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  old_pg_t opg;
  decode(opg, bl);
  *this = opg;
}

void pg_t::dump(Formatter *f) const
{
  f->dump_unsigned("pool", m_pool);
  f->dump_unsigned("seed", m_seed);
}

list<pg_t> pg_t::generate_test_instances()
{
  list<pg_t> o;
  o.emplace_back();
  o.push_back(pg_t(1, 2));
  o.push_back(pg_t(13123, 3));
  o.push_back(pg_t(131223, 4));
  return o;
}

// 从后向前拼接后缀、十六进制种子和十进制池号。
char *pg_t::calc_name(char *buf, const char *suffix_backwords) const
{
  while (*suffix_backwords)
    *--buf = *suffix_backwords++;

  buf = ritoa<uint32_t, 16>(m_seed, buf);

  *--buf = '.';

  return  ritoa<uint64_t, 10>(m_pool, buf);
}

ostream& operator<<(ostream& out, const pg_t &pg)
{
  char buf[pg_t::calc_name_buf_size];
  buf[pg_t::calc_name_buf_size - 1] = '\0';
  out << pg.calc_name(buf + pg_t::calc_name_buf_size - 1, "");
  return out;
}


// -- coll_t --

// 按集合类型重建内部名称指针及其依赖的字符缓冲区。
void coll_t::calc_str()
{
  switch (type) {
  case TYPE_META:
    strcpy(_str_buff, "meta");
    _str = _str_buff;
    break;
  case TYPE_PG:
    _str_buff[spg_t::calc_name_buf_size - 1] = '\0';
    // 反向回填后得到以 _head 结尾的常规 PG 集合名。
    _str = pgid.calc_name(_str_buff + spg_t::calc_name_buf_size - 1, "daeh_");
    break;
  case TYPE_PG_TEMP:
    _str_buff[spg_t::calc_name_buf_size - 1] = '\0';
    // 临时集合使用独立的 _TEMP 后缀。
    _str = pgid.calc_name(_str_buff + spg_t::calc_name_buf_size - 1, "PMET_");
    break;
  default:
    ceph_abort_msg("unknown collection type");
  }
}

// 按规范名称识别元数据集合、常规集合和临时集合。
bool coll_t::parse(const std::string& s)
{
  // 全局元数据集合不绑定具体 PG。
  if (s == "meta") {
    type = TYPE_META;
    pgid = spg_t();
    removal_seq = 0;
    calc_str();
    ceph_assert(s == _str);
    return true;
  }
  // 常规集合既要匹配后缀，也要能解析前面的分片标识。
  if (s.find("_head") == s.length() - 5 &&
      pgid.parse(s.substr(0, s.length() - 5))) {
    type = TYPE_PG;
    removal_seq = 0;
    // 重建后校验全名，防止只解析出合法前缀。
    calc_str();
    ceph_assert(s == _str);
    return true;
  }
  // 临时集合保留相同的 PG 前缀但使用另一种类型。
  if (s.find("_TEMP") == s.length() - 5 &&
      pgid.parse(s.substr(0, s.length() - 5))) {
    type = TYPE_PG_TEMP;
    removal_seq = 0;
    calc_str();
    ceph_assert(s == _str);
    return true;
  }
  return false;
}

// 临时集合按字符串保存，其他集合沿用带类型的二进制布局。
void coll_t::encode(ceph::buffer::list& bl) const
{
  using ceph::encode;
  // when changing this, remember to update encoded_size() too.
  if (is_temp()) {
    // can't express this as v2...
    __u8 struct_v = 3;
    encode(struct_v, bl);
    encode(to_str(), bl);
  } else {
    __u8 struct_v = 2;
    encode(struct_v, bl);
    encode((__u8)type, bl);
    encode(pgid, bl);
    // 旧快照槽位固定写入头对象标记。
    snapid_t snap = CEPH_NOSNAP;
    encode(snap, bl);
  }
}

// 根据实际选择的编码布局计算集合标识占用的字节数。
size_t coll_t::encoded_size() const
{
  size_t r = sizeof(__u8);
  // 字符串布局只计长度前缀和内容，不计结尾空字符。
  if (is_temp()) {
    // v3
    r += sizeof(__u32);
    if (_str) {
      r += strlen(_str);
    }
  } else {
      // v2
      // 1. type
      r += sizeof(__u8);
      // 2. pgid
      //  - encoding header
      r += sizeof(ceph_le32) + 2 * sizeof(__u8);
      // - pg_t
      r += sizeof(__u8) + sizeof(uint64_t) + 2 * sizeof(uint32_t);
      // - shard_id_t
      r += sizeof(int8_t);
      // 3. snapid_t
      r += sizeof(uint64_t);
  }

  return r;
}

// 依据版本选择推断类型、读取显式类型或解析集合名。
void coll_t::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  __u8 struct_v;
  decode(struct_v, bl);
  switch (struct_v) {
  case 1:
    {
      snapid_t snap;
      decode(pgid, bl);
      decode(snap, bl);

      // infer the type
      // 第一版用默认分片标识和零快照的组合表示元数据集合。
      if (pgid == spg_t() && snap == 0) {
	type = TYPE_META;
      } else {
	type = TYPE_PG;
      }
      removal_seq = 0;
      // recalculate _str, which is not encoded by v1
      calc_str();
    }
    break;

  case 2:
    {
      __u8 _type;
      snapid_t snap;
      decode(_type, bl);
      decode(pgid, bl);
      decode(snap, bl);
      // 第二版直接采用类型字段，消费快照值后重建名称。
      type = (type_t)_type;
      removal_seq = 0;
      // recalculate _str, which is not encoded by v2
      calc_str();
    }
    break;

  case 3:
    {
      string str;
      decode(str, bl);
      // 第三版必须能解析成支持的集合，否则抛出域错误。
      bool ok = parse(str);
      if (!ok)
	throw std::domain_error(std::string("unable to parse pg ") + str);
    }
    break;

  // 未知布局无法确定字段边界，拒绝猜测版本。
  default:
    {
      CachedStackStringStream css;
      *css << "coll_t::decode(): don't know how to decode version "
	   << struct_v;
      throw std::domain_error(css->str());
    }
  }
}

void coll_t::dump(Formatter *f) const
{
  f->dump_unsigned("type_id", (unsigned)type);
  if (type != TYPE_META)
    f->dump_stream("pgid") << pgid;
  f->dump_string("name", to_str());
}

list<coll_t> coll_t::generate_test_instances()
{
  list<coll_t> o;
  o.push_back(coll_t());
  o.push_back(coll_t(spg_t(pg_t(1, 0), shard_id_t::NO_SHARD)));
  o.push_back(coll_t(o.back().get_temp()));
  o.push_back(coll_t(spg_t(pg_t(3, 2), shard_id_t(12))));
  o.push_back(coll_t(o.back().get_temp()));
  o.push_back(coll_t());
  return o;
}

std::ostream& operator<<(std::ostream& out, const coll_t& c) {
  out << c.to_str();
  return out;
}

std::ostream& operator<<(std::ostream& out, const ceph_object_layout &ol)
{
  out << pg_t(ol.ol_pgid);
  int su = ol.ol_stripe_unit;
  if (su)
    out << ".su=" << su;
  return out;
}

// ---

std::string pg_vector_string(const vector<int32_t> &a)
{
  CachedStackStringStream css;
  *css << "[";
  for (auto i = a.cbegin(); i != a.cend(); ++i) {
    if (i != a.begin())
      *css << ",";
    if (*i != CRUSH_ITEM_NONE)
      *css << *i;
    else
      *css << "NONE";
  }
  *css << "]";
  return css->str();
}

std::string pg_state_string(uint64_t state)
{
  CachedStackStringStream css;
  if (state & PG_STATE_STALE)
    *css << "stale+";
  if (state & PG_STATE_CREATING)
    *css << "creating+";
  if (state & PG_STATE_ACTIVE)
    *css << "active+";
  if (state & PG_STATE_ACTIVATING)
    *css << "activating+";
  if (state & PG_STATE_CLEAN)
    *css << "clean+";
  if (state & PG_STATE_RECOVERY_WAIT)
    *css << "recovery_wait+";
  if (state & PG_STATE_RECOVERY_TOOFULL)
    *css << "recovery_toofull+";
  if (state & PG_STATE_RECOVERING)
    *css << "recovering+";
  if (state & PG_STATE_FORCED_RECOVERY)
    *css << "forced_recovery+";
  if (state & PG_STATE_DOWN)
    *css << "down+";
  if (state & PG_STATE_RECOVERY_UNFOUND)
    *css << "recovery_unfound+";
  if (state & PG_STATE_BACKFILL_UNFOUND)
    *css << "backfill_unfound+";
  if (state & PG_STATE_UNDERSIZED)
    *css << "undersized+";
  if (state & PG_STATE_DEGRADED)
    *css << "degraded+";
  if (state & PG_STATE_REMAPPED)
    *css << "remapped+";
  if (state & PG_STATE_PREMERGE)
    *css << "premerge+";
  if (state & PG_STATE_SCRUBBING)
    *css << "scrubbing+";
  if (state & PG_STATE_DEEP_SCRUB)
    *css << "deep+";
  if (state & PG_STATE_INCONSISTENT)
    *css << "inconsistent+";
  if (state & PG_STATE_PEERING)
    *css << "peering+";
  if (state & PG_STATE_REPAIR)
    *css << "repair+";
  if (state & PG_STATE_BACKFILL_WAIT)
    *css << "backfill_wait+";
  if (state & PG_STATE_BACKFILLING)
    *css << "backfilling+";
  if (state & PG_STATE_FORCED_BACKFILL)
    *css << "forced_backfill+";
  if (state & PG_STATE_BACKFILL_TOOFULL)
    *css << "backfill_toofull+";
  if (state & PG_STATE_INCOMPLETE)
    *css << "incomplete+";
  if (state & PG_STATE_PEERED)
    *css << "peered+";
  if (state & PG_STATE_SNAPTRIM)
    *css << "snaptrim+";
  if (state & PG_STATE_SNAPTRIM_WAIT)
    *css << "snaptrim_wait+";
  if (state & PG_STATE_SNAPTRIM_ERROR)
    *css << "snaptrim_error+";
  if (state & PG_STATE_FAILED_REPAIR)
    *css << "failed_repair+";
  if (state & PG_STATE_LAGGY)
    *css << "laggy+";
  if (state & PG_STATE_WAIT)
    *css << "wait+";
  if (state & PG_STATE_MIGRATION_WAIT)
    *css << "migration_wait+";
  if (state & PG_STATE_MIGRATING)
    *css << "migrating+";
  if (state & PG_STATE_MIGRATION_TOOFULL)
    *css << "migration_toofull+";
  if (state & PG_STATE_MIGRATION_UNFOUND)
    *css << "migration_unfound+";
  if (state & PG_STATE_MIGRATION_ERROR)
    *css << "migration_error+";
  auto ret = css->str();
  if (ret.length() > 0)
    ret.resize(ret.length() - 1);
  else
    ret = "unknown";
  return ret;
}

std::optional<uint64_t> pg_string_state(const std::string& state)
{
  std::optional<uint64_t> type;
  if (state == "active")
    type = PG_STATE_ACTIVE;
  else if (state == "clean")
    type = PG_STATE_CLEAN;
  else if (state == "down")
    type = PG_STATE_DOWN;
  else if (state == "recovery_unfound")
    type = PG_STATE_RECOVERY_UNFOUND;
  else if (state == "backfill_unfound")
    type = PG_STATE_BACKFILL_UNFOUND;
  else if (state == "premerge")
    type = PG_STATE_PREMERGE;
  else if (state == "scrubbing")
    type = PG_STATE_SCRUBBING;
  else if (state == "degraded")
    type = PG_STATE_DEGRADED;
  else if (state == "inconsistent")
    type = PG_STATE_INCONSISTENT;
  else if (state == "peering")
    type = PG_STATE_PEERING;
  else if (state == "repair")
    type = PG_STATE_REPAIR;
  else if (state == "recovering")
    type = PG_STATE_RECOVERING;
  else if (state == "forced_recovery")
    type = PG_STATE_FORCED_RECOVERY;
  else if (state == "backfill_wait")
    type = PG_STATE_BACKFILL_WAIT;
  else if (state == "incomplete")
    type = PG_STATE_INCOMPLETE;
  else if (state == "stale")
    type = PG_STATE_STALE;
  else if (state == "remapped")
    type = PG_STATE_REMAPPED;
  else if (state == "deep")
    type = PG_STATE_DEEP_SCRUB;
  else if (state == "backfilling")
    type = PG_STATE_BACKFILLING;
  else if (state == "forced_backfill")
    type = PG_STATE_FORCED_BACKFILL;
  else if (state == "backfill_toofull")
    type = PG_STATE_BACKFILL_TOOFULL;
  else if (state == "recovery_wait")
    type = PG_STATE_RECOVERY_WAIT;
  else if (state == "recovery_toofull")
    type = PG_STATE_RECOVERY_TOOFULL;
  else if (state == "undersized")
    type = PG_STATE_UNDERSIZED;
  else if (state == "activating")
    type = PG_STATE_ACTIVATING;
  else if (state == "peered")
    type = PG_STATE_PEERED;
  else if (state == "snaptrim")
    type = PG_STATE_SNAPTRIM;
  else if (state == "snaptrim_wait")
    type = PG_STATE_SNAPTRIM_WAIT;
  else if (state == "snaptrim_error")
    type = PG_STATE_SNAPTRIM_ERROR;
  else if (state == "creating")
    type = PG_STATE_CREATING;
  else if (state == "failed_repair")
    type = PG_STATE_FAILED_REPAIR;
  else if (state == "laggy")
    type = PG_STATE_LAGGY;
  else if (state == "wait")
    type = PG_STATE_WAIT;
  else if (state == "migration_wait")
    type = PG_STATE_MIGRATION_WAIT;
  else if (state == "migrating")
    type = PG_STATE_MIGRATING;
  else if (state == "migration_toofull")
    type = PG_STATE_MIGRATION_TOOFULL;
  else if (state == "migration_unfound")
    type = PG_STATE_MIGRATION_UNFOUND;
  else if (state == "migration_error")
    type = PG_STATE_MIGRATION_ERROR;
  else if (state == "unknown")
    type = 0;
  else
    type = std::nullopt;
  return type;
}

// -- eversion_t --
// 为 PG 日志生成按时期和版本可排序的定长键。
string eversion_t::get_key_name() const
{
  std::string key(32, ' ');
  get_key_name(&key[0]);
  key.resize(31); // remove the null terminator
  return key;
}

// key must point to the beginning of a block of 32 chars
// 调用方提供至少三十二字节，前十位存时期，点后二十位存版本。
void eversion_t::get_key_name(char* key) const {
  // Below is equivalent of sprintf("%010u.%020llu");
  key[31] = 0;
  ritoa<uint64_t, 10, 20>(version, key + 31);
  key[10] = '.';
  ritoa<uint32_t, 10, 10>(epoch, key + 10);
}

// 二进制布局先放版本再放时期，小端机器只追加这两个字段的总长度。
void eversion_t::encode(ceph::buffer::list &bl) const {
#if defined(CEPH_LITTLE_ENDIAN)
  bl.append((char *)this, sizeof(version_t) + sizeof(epoch_t));
#else
  using ceph::encode;
  encode(version, bl);
  encode(epoch, bl);
#endif
}

// 按写入顺序恢复版本和时期，避开结构体尾部可能的填充。
void eversion_t::decode(ceph::buffer::list::const_iterator &bl) {
#if defined(CEPH_LITTLE_ENDIAN)
  bl.copy(sizeof(version_t) + sizeof(epoch_t), (char *)this);
#else
  using ceph::decode;
  decode(version, bl);
  decode(epoch, bl);
#endif
}

// 从缓冲区开头读取一个版本，外部无需维护游标。
void eversion_t::decode(ceph::buffer::list& bl) {
  auto p = std::cbegin(bl);
  decode(p);
}

void eversion_t::dump(ceph::Formatter *f) const {
  f->dump_unsigned("version", version);
  f->dump_unsigned("epoch", epoch);
}

std::ostream& operator<<(std::ostream& out, const eversion_t& e) {
  return out << e.epoch << "'" << e.version;
}

// -- pool_snap_info_t --
void pool_snap_info_t::dump(Formatter *f) const
{
  f->dump_unsigned("snapid", snapid);
  f->dump_stream("stamp") << stamp;
  f->dump_string("name", name);
}

// 按对端能否读取新池格式选择快照记录头。
void pool_snap_info_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 旧端只读单字节版本和快照三元组，写完即返回。
  if ((features & CEPH_FEATURE_PGPOOL3) == 0) {
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(snapid, bl);
    encode(stamp, bl);
    encode(name, bl);
    return;
  }
  ENCODE_START(2, 2, bl);
  encode(snapid, bl);
  encode(stamp, bl);
  encode(name, bl);
  ENCODE_FINISH(bl);
}

// 兼容两种记录头，按相同顺序读取编号、创建时间和名称。
void pool_snap_info_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  decode(snapid, bl);
  decode(stamp, bl);
  decode(name, bl);
  DECODE_FINISH(bl);
}

list<pool_snap_info_t> pool_snap_info_t::generate_test_instances()
{
  list<pool_snap_info_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().snapid = 1;
  o.back().stamp = utime_t(1, 2);
  o.back().name = "foo";
  return o;
}

std::ostream& operator<<(std::ostream& out, const pool_snap_info_t& si) {
  return out << si.snapid << '(' << si.name << ' ' << si.stamp << ')';
}

// -- pool_opts_t --

// The order of items in the list is important, therefore,
// you should always add to the end of the list when adding new options.

// 选项名映射到协议键和取值类型，编码时使用数字键。
typedef std::map<std::string, pool_opts_t::opt_desc_t> opt_mapping_t;
static opt_mapping_t opt_mapping = boost::assign::map_list_of
	   ("scrub_min_interval", pool_opts_t::opt_desc_t(
	     pool_opts_t::SCRUB_MIN_INTERVAL, pool_opts_t::DOUBLE))
	   ("scrub_max_interval", pool_opts_t::opt_desc_t(
	     pool_opts_t::SCRUB_MAX_INTERVAL, pool_opts_t::DOUBLE))
	   ("deep_scrub_interval", pool_opts_t::opt_desc_t(
	     pool_opts_t::DEEP_SCRUB_INTERVAL, pool_opts_t::DOUBLE))
           ("recovery_priority", pool_opts_t::opt_desc_t(
             pool_opts_t::RECOVERY_PRIORITY, pool_opts_t::INT))
           ("recovery_op_priority", pool_opts_t::opt_desc_t(
             pool_opts_t::RECOVERY_OP_PRIORITY, pool_opts_t::INT))
           ("scrub_priority", pool_opts_t::opt_desc_t(
             pool_opts_t::SCRUB_PRIORITY, pool_opts_t::INT))
           ("compression_mode", pool_opts_t::opt_desc_t(
	     pool_opts_t::COMPRESSION_MODE, pool_opts_t::STR))
           ("compression_algorithm", pool_opts_t::opt_desc_t(
	     pool_opts_t::COMPRESSION_ALGORITHM, pool_opts_t::STR))
           ("compression_required_ratio", pool_opts_t::opt_desc_t(
	     pool_opts_t::COMPRESSION_REQUIRED_RATIO, pool_opts_t::DOUBLE))
           ("compression_max_blob_size", pool_opts_t::opt_desc_t(
	     pool_opts_t::COMPRESSION_MAX_BLOB_SIZE, pool_opts_t::INT))
           ("compression_min_blob_size", pool_opts_t::opt_desc_t(
	     pool_opts_t::COMPRESSION_MIN_BLOB_SIZE, pool_opts_t::INT))
           ("csum_type", pool_opts_t::opt_desc_t(
	     pool_opts_t::CSUM_TYPE, pool_opts_t::INT))
           ("csum_max_block", pool_opts_t::opt_desc_t(
	     pool_opts_t::CSUM_MAX_BLOCK, pool_opts_t::INT))
           ("csum_min_block", pool_opts_t::opt_desc_t(
	     pool_opts_t::CSUM_MIN_BLOCK, pool_opts_t::INT))
           ("fingerprint_algorithm", pool_opts_t::opt_desc_t(
	     pool_opts_t::FINGERPRINT_ALGORITHM, pool_opts_t::STR))
           ("pg_num_min", pool_opts_t::opt_desc_t(
	     pool_opts_t::PG_NUM_MIN, pool_opts_t::INT))
           ("target_size_bytes", pool_opts_t::opt_desc_t(
	     pool_opts_t::TARGET_SIZE_BYTES, pool_opts_t::INT))
           ("target_size_ratio", pool_opts_t::opt_desc_t(
	     pool_opts_t::TARGET_SIZE_RATIO, pool_opts_t::DOUBLE))
           ("pg_autoscale_bias", pool_opts_t::opt_desc_t(
	     pool_opts_t::PG_AUTOSCALE_BIAS, pool_opts_t::DOUBLE))
           ("read_lease_interval", pool_opts_t::opt_desc_t(
	     pool_opts_t::READ_LEASE_INTERVAL, pool_opts_t::DOUBLE))
           ("dedup_tier", pool_opts_t::opt_desc_t(
	     pool_opts_t::DEDUP_TIER, pool_opts_t::INT))
           ("dedup_chunk_algorithm", pool_opts_t::opt_desc_t(
	     pool_opts_t::DEDUP_CHUNK_ALGORITHM, pool_opts_t::STR))
           ("dedup_cdc_chunk_size", pool_opts_t::opt_desc_t(
	     pool_opts_t::DEDUP_CDC_CHUNK_SIZE, pool_opts_t::INT))
	   ("pg_num_max", pool_opts_t::opt_desc_t(
             pool_opts_t::PG_NUM_MAX, pool_opts_t::INT))
	   ("read_ratio", pool_opts_t::opt_desc_t(
             pool_opts_t::READ_RATIO, pool_opts_t::INT))
	   ("pct_update_delay", pool_opts_t::opt_desc_t(
             pool_opts_t::PCT_UPDATE_DELAY, pool_opts_t::INT));

// 判断名称是否属于已登记的池选项。
bool pool_opts_t::is_opt_name(const std::string& name)
{
  return opt_mapping.count(name);
}

// 调用方须先确认名称存在，未知选项会触发断言。
pool_opts_t::opt_desc_t pool_opts_t::get_opt_desc(const std::string& name)
{
  auto i = opt_mapping.find(name);
  ceph_assert(i != opt_mapping.end());
  return i->second;
}

// 检查本池是否显式设置该键，零值也算已设置。
bool pool_opts_t::is_set(pool_opts_t::key_t key) const
{
  return opts.count(key);
}

// 返回已设置值的引用，缺失时不会自动补默认值。
const pool_opts_t::value_t& pool_opts_t::get(pool_opts_t::key_t key) const
{
  auto i = opts.find(key);
  ceph_assert(i != opts.end());
  return i->second;
}

// 返回是否实际删除了一项池级设置。
bool pool_opts_t::unset(pool_opts_t::key_t key) {
  return opts.erase(key) > 0;
}

class pool_opts_dumper_t {
public:
  pool_opts_dumper_t(const std::string& name_, Formatter* f_) :
    name(name_.c_str()), f(f_) {}

  void operator()(std::string s) const {
    f->dump_string(name, s);
  }
  void operator()(int64_t i) const {
    f->dump_int(name, i);
  }
  void operator()(double d) const {
    f->dump_float(name, d);
  }

private:
  const char* name;
  Formatter* f;
};

void pool_opts_t::dump(const std::string& name, Formatter* f) const
{
  const opt_desc_t& desc = get_opt_desc(name);
  auto i = opts.find(desc.key);
  if (i == opts.end()) {
      return;
  }
  std::visit(pool_opts_dumper_t(name, f), i->second);
}

void pool_opts_t::dump(Formatter* f) const
{
  for (auto i = opt_mapping.cbegin(); i != opt_mapping.cend(); ++i) {
    const std::string& name = i->first;
    const opt_desc_t& desc = i->second;
    auto j = opts.find(desc.key);
    if (j == opts.end()) {
      continue;
    }
    std::visit(pool_opts_dumper_t(name, f), j->second);
  }
}

// 按选项的实际值类型写入类型标签和载荷。
class pool_opts_encoder_t {
public:
  // 访问器借用本次输出缓冲区，并保留对端的格式能力。
  explicit pool_opts_encoder_t(ceph::buffer::list& bl_, uint64_t features)
    : bl(bl_),
      features(features) {}

  // 字符串先写类型标签，再按带长度的字符串布局写入。
  void operator()(const std::string &s) const {
    encode(static_cast<int32_t>(pool_opts_t::STR), bl);
    encode(s, bl);
  }
  // 只有支持新格式的对端才能接收完整的六十四位整数。
  void operator()(int64_t i) const {
    encode(static_cast<int32_t>(pool_opts_t::INT), bl);
    if (HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      encode(i, bl);
    } else {
      encode(static_cast<int32_t>(i), bl);
    }
  }
  // 浮点选项用双精度保存，不受整数兼容分支影响。
  void operator()(double d) const {
    encode(static_cast<int32_t>(pool_opts_t::DOUBLE), bl);
    encode(d, bl);
  }

private:
  // 输出引用随访问器使用，不接管缓冲区所有权。
  ceph::buffer::list& bl;
  // 保留协商特性以决定整数载荷宽度。
  uint64_t features;
};

// 将显式设置的选项逐项编码，版本与整数宽度保持一致。
void pool_opts_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  unsigned v = 2;
  if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
    v = 1;
  }
  ENCODE_START(v, 1, bl);
  uint32_t n = static_cast<uint32_t>(opts.size());
  encode(n, bl);
  // 每项先写数字键，再由访问器补上类型和值。
  for (auto i = opts.cbegin(); i != opts.cend(); ++i) {
    encode(static_cast<int32_t>(i->first), bl);
    std::visit(pool_opts_encoder_t(bl, features), i->second);
  }
  ENCODE_FINISH(bl);
}

// 从带类型标签的记录重建池选项表。
void pool_opts_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(2, bl);
  __u32 n;
  decode(n, bl);
  // 用新记录替换旧选项，未出现的键不再生效。
  opts.clear();
  while (n--) {
    int32_t k, t;
    decode(k, bl);
    decode(t, bl);
    if (t == STR) {
      std::string s;
      decode(s, bl);
      opts[static_cast<key_t>(k)] = s;
    } else if (t == INT) {
      int64_t i;
      // 第一版整数先按有符号窄值读取再扩展。
      if (struct_v >= 2) {
	decode(i, bl);
      } else {
	int ii;
	decode(ii, bl);
	i = ii;
      }
      opts[static_cast<key_t>(k)] = i;
    } else if (t == DOUBLE) {
      double d;
      decode(d, bl);
      opts[static_cast<key_t>(k)] = d;
    } else {
      // 无法推断未知类型的载荷长度，按内部格式错误中止。
      ceph_assert(!"invalid type");
    }
  }
  DECODE_FINISH(bl);
}

std::list<pool_opts_t> pool_opts_t::generate_test_instances()
{
  std::list<pool_opts_t> o;
  o.emplace_back();
  return o;
}

ostream& operator<<(ostream& out, const pool_opts_t& opts)
{
  for (auto i = opt_mapping.begin(); i != opt_mapping.end(); ++i) {
    const std::string& name = i->first;
    const pool_opts_t::opt_desc_t& desc = i->second;
    auto j = opts.opts.find(desc.key);
    if (j == opts.opts.end()) {
      continue;
    }
    out << " " << name << " " << j->second;
  }
  return out;
}

// -- pg_merge_meta_t --

// 同时保存合并源的历史时期和两端版本，区分合并前的进度。
void pg_merge_meta_t::encode(ceph::buffer::list& bl) const {
  ENCODE_START(1, 1, bl);
  encode(source_pgid, bl);
  encode(ready_epoch, bl);
  encode(last_epoch_started, bl);
  encode(last_epoch_clean, bl);
  encode(source_version, bl);
  encode(target_version, bl);
  ENCODE_FINISH(bl);
}

// 依次还原源 PG、就绪时期、历史记录及源和目标版本。
void pg_merge_meta_t::decode(ceph::buffer::list::const_iterator& p) {
  DECODE_START(1, p);
  decode(source_pgid, p);
  decode(ready_epoch, p);
  decode(last_epoch_started, p);
  decode(last_epoch_clean, p);
  decode(source_version, p);
  decode(target_version, p);
  DECODE_FINISH(p);
}

void pg_merge_meta_t::dump(ceph::Formatter *f) const {
  f->dump_stream("source_pgid") << source_pgid;
  f->dump_unsigned("ready_epoch", ready_epoch);
  f->dump_unsigned("last_epoch_started", last_epoch_started);
  f->dump_unsigned("last_epoch_clean", last_epoch_clean);
  f->dump_stream("source_version") << source_version;
  f->dump_stream("target_version") << target_version;
}

// -- pg_pool_t --

void pg_pool_t::dump(Formatter *f, const CrushWrapper *crush,
                     bool show_rule_names) const
{
  f->dump_stream("create_time") << get_create_time();
  f->dump_unsigned("flags", get_flags());
  f->dump_string("flags_names", get_flags_string());
  f->dump_int("type", get_type());
  f->dump_int("size", get_size());
  f->dump_int("min_size", get_min_size());
  f->dump_int("num_zones", get_num_zones());
  f->dump_int("replica", get_replica());
  const int rule_id = get_crush_rule();
  f->dump_int("crush_rule", rule_id);
  if (show_rule_names && crush && crush->rule_exists(rule_id)) {
    f->dump_string("crush_rule_name", crush->get_rule_name(rule_id));
  }
  f->dump_int("peering_crush_bucket_count", peering_crush_bucket_count);
  f->dump_int("peering_crush_bucket_target", peering_crush_bucket_target);
  f->dump_int("peering_crush_bucket_barrier", peering_crush_bucket_barrier);
  f->dump_int("peering_crush_bucket_mandatory_member", peering_crush_mandatory_member);
  f->dump_bool("is_stretch_pool", is_stretch_pool());
  f->dump_int("object_hash", get_object_hash());
  f->dump_string("pg_autoscale_mode",
		 get_pg_autoscale_mode_name(pg_autoscale_mode));
  f->dump_unsigned("pg_num", get_pg_num());
  f->dump_unsigned("pg_placement_num", get_pgp_num());
  f->dump_unsigned("pg_placement_num_target", get_pgp_num_target());
  f->dump_unsigned("pg_num_target", get_pg_num_target());
  f->dump_unsigned("pg_num_pending", get_pg_num_pending());
  f->dump_object("last_pg_merge_meta", last_pg_merge_meta);
  f->dump_stream("last_change") << get_last_change();
  f->dump_stream("last_force_op_resend") << get_last_force_op_resend();
  f->dump_stream("last_force_op_resend_prenautilus")
    << get_last_force_op_resend_prenautilus();
  f->dump_stream("last_force_op_resend_preluminous")
    << get_last_force_op_resend_preluminous();
  f->dump_unsigned("auid", get_auid());
  f->dump_string("snap_mode", is_pool_snaps_mode() ? "pool" : "selfmanaged");
  f->dump_unsigned("snap_seq", get_snap_seq());
  f->dump_unsigned("snap_epoch", get_snap_epoch());
  f->open_array_section("pool_snaps");
  for (auto p = snaps.cbegin(); p != snaps.cend(); ++p) {
    f->open_object_section("pool_snap_info");
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->dump_stream("removed_snaps") << removed_snaps;
  f->dump_unsigned("quota_max_bytes", quota_max_bytes);
  f->dump_unsigned("quota_max_objects", quota_max_objects);
  f->open_array_section("tiers");
  for (auto p = tiers.cbegin(); p != tiers.cend(); ++p)
    f->dump_unsigned("pool_id", *p);
  f->close_section();
  f->dump_int("tier_of", tier_of);
  f->dump_int("read_tier", read_tier);
  f->dump_int("write_tier", write_tier);
  f->dump_string("cache_mode", get_cache_mode_name());
  f->dump_unsigned("target_max_bytes", target_max_bytes);
  f->dump_unsigned("target_max_objects", target_max_objects);
  f->dump_unsigned("cache_target_dirty_ratio_micro",
		   cache_target_dirty_ratio_micro);
  f->dump_unsigned("cache_target_dirty_high_ratio_micro",
		   cache_target_dirty_high_ratio_micro);
  f->dump_unsigned("cache_target_full_ratio_micro",
		   cache_target_full_ratio_micro);
  f->dump_unsigned("cache_min_flush_age", cache_min_flush_age);
  f->dump_unsigned("cache_min_evict_age", cache_min_evict_age);
  f->dump_string("erasure_code_profile", erasure_code_profile);
  f->dump_unsigned("ec_data_shard_count", ec_data_shard_count.value_or(0));
  f->dump_unsigned("ec_coding_shard_count", ec_coding_shard_count.value_or(0));
  f->open_object_section("hit_set_params");
  hit_set_params.dump(f);
  f->close_section(); // hit_set_params
  f->dump_unsigned("hit_set_period", hit_set_period);
  f->dump_unsigned("hit_set_count", hit_set_count);
  f->dump_bool("use_gmt_hitset", use_gmt_hitset);
  f->dump_unsigned("min_read_recency_for_promote", min_read_recency_for_promote);
  f->dump_unsigned("min_write_recency_for_promote", min_write_recency_for_promote);
  f->dump_unsigned("hit_set_grade_decay_rate", hit_set_grade_decay_rate);
  f->dump_unsigned("hit_set_search_last_n", hit_set_search_last_n);
  f->open_array_section("grade_table");
  for (unsigned i = 0; i < hit_set_count; ++i)
    f->dump_unsigned("value", get_grade(i));
  f->close_section();
  f->dump_unsigned("stripe_width", get_stripe_width());
  f->dump_unsigned("expected_num_objects", expected_num_objects);
  f->dump_bool("fast_read", fast_read);
  f->dump_stream("nonprimary_shards") << nonprimary_shards;
  if (migration_src.has_value())
    f->dump_int("migration_src", *migration_src);
  if (migration_target.has_value())
    f->dump_int("migration_target", *migration_target);
  if (migration_root.has_value())
    f->dump_int("migration_root", *migration_root);
  f->open_array_section("migrating_pgs");
  for (const auto& pgid : migrating_pgs) {
    f->dump_stream("pgid") << pgid;
  }
  f->close_section(); // migrating_pgs
  f->dump_unsigned("lowest_migrated_pg", lowest_migrated_pg);
  f->open_object_section("options");
  opts.dump(f);
  f->close_section(); // options
  f->open_object_section("application_metadata");
  for (auto &app_pair : application_metadata) {
    f->open_object_section(app_pair.first.c_str());
    for (auto &kv_pair : app_pair.second) {
      f->dump_string(kv_pair.first.c_str(), kv_pair.second);
    }
    f->close_section(); // application
  }
  f->close_section(); // application_metadata
}

// 将按位置排列的 OSD 列表转换成参与 PG 的分片集合。
void pg_pool_t::convert_to_pg_shards(const vector<int> &from, set<pg_shard_t>* to) const {
  for (size_t i = 0; i < from.size(); ++i) {
    // 跳过空位但保留原下标，纠删码分片号取原始位置。
    if (from[i] != CRUSH_ITEM_NONE) {
      to->insert(
        pg_shard_t(
          from[i],
          is_erasure() ? shard_id_t(i) : shard_id_t::NO_SHARD));
    }
  }
}

// 分别为逻辑 PG 数和放置用 PG 数计算稳定取模掩码。
void pg_pool_t::calc_pg_masks()
{
  // Use 1ULL: pg_num==0 makes pg_num-1 wrap to UINT_MAX, cbits() returns 32;
  // (1 << 32) on int is UB, but (1ULL << 32) - 1 is well-defined and equals UINT_MAX.
  pg_num_mask = static_cast<unsigned>((1ULL << cbits(pg_num - 1)) - 1);
  pgp_num_mask = static_cast<unsigned>((1ULL << cbits(pgp_num - 1)) - 1);
}

// 返回该 PG 所占哈希空间份额的分母。
unsigned pg_pool_t::get_pg_num_divisor(pg_t pgid) const
{
  if (pg_num == pg_num_mask + 1)
    return pg_num;                    // power-of-2 split
  unsigned mask = pg_num_mask >> 1;
  // 非二次幂时已分裂的前缀只占未分裂前缀的一半空间。
  if ((pgid.ps() & mask) < (pg_num & mask))
    return pg_num_mask + 1;           // smaller bin size (already split)
  else
    return (pg_num_mask + 1) >> 1;    // bigger bin (not yet split)
}

// 检查待执行的缩容是否涉及本 PG，命中时可区分源与目标。
bool pg_pool_t::is_pending_merge(pg_t pgid, bool *target) const
{
  // 目标数量没有减少就不存在待合并的 PG。
  if (pg_num_pending >= pg_num) {
    return false;
  }
  // 即将超出范围的现有种子是合并源。
  if (pgid.ps() >= pg_num_pending && pgid.ps() < pg_num) {
    if (target) {
      *target = false;
    }
    return true;
  }
  // 枚举待移除种子，检查本 PG 是否为其中一个的直接父级。
  for (unsigned ps = pg_num_pending; ps < pg_num; ++ps) {
    if (pg_t(ps, pgid.pool()).get_parent() == pgid) {
      if (target) {
	*target = true;
      }
      return true;
    }
  }
  return false;
}

/*
 * we have two snap modes:
 *  - pool snaps
 *    - snap existence/non-existence defined by snaps[] and snap_seq
 *  - user managed snaps
 *    - existence tracked by librados user
 */
// 用模式标记判断快照目录是否由池维护。
bool pg_pool_t::is_pool_snaps_mode() const
{
  return has_flag(FLAG_POOL_SNAPS);
}

// 检查是否由调用方自行管理快照存续。
bool pg_pool_t::is_unmanaged_snaps_mode() const
{
  return has_flag(FLAG_SELFMANAGED_SNAPS);
}

// 两种模式分别依据存活目录和显式删除集合判定删除。
bool pg_pool_t::is_removed_snap(snapid_t s) const
{
  // 超过当前序号的快照尚未分配，不能仅因目录缺项就判为已删。
  if (is_pool_snaps_mode())
    return s <= get_snap_seq() && snaps.count(s) == 0;
  else
    return removed_snaps.contains(s);
}

// 在池快照目录按名称查找编号，零表示未命中。
snapid_t pg_pool_t::snap_exists(std::string_view s) const
{
  for (auto p = snaps.cbegin(); p != snaps.cend(); ++p)
    if (p->second.name == s)
      return p->second.snapid;
  return 0;
}

// 为池级快照分配新序号并登记名称与创建时间。
void pg_pool_t::add_snap(const char *n, utime_t stamp)
{
  // 已由用户管理快照的池不能混用池级目录。
  ceph_assert(!is_unmanaged_snaps_mode());
  flags |= FLAG_POOL_SNAPS;
  snapid_t s = get_snap_seq() + 1;
  snap_seq = s;
  snaps[s].snapid = s;
  snaps[s].name = n;
  snaps[s].stamp = stamp;
}

// 自管理模式只分配编号，存活列表由调用方维护。
uint64_t pg_pool_t::add_unmanaged_snap(bool preoctopus_compat)
{
  ceph_assert(!is_pool_snaps_mode());
  // 首次分配保留编号一，旧协议还需把它标为已删除。
  if (snap_seq == 0) {
    if (preoctopus_compat) {
      // kludge for pre-mimic tracking of pool vs selfmanaged snaps.  after
      // mimic this field is not decoded but our flag is set; pre-mimic, we
      // have a non-empty removed_snaps to signifiy a non-pool-snaps pool.
      removed_snaps.insert(snapid_t(1));
    }
    snap_seq = 1;
  }
  flags |= FLAG_SELFMANAGED_SNAPS;
  snap_seq = snap_seq + 1;
  return snap_seq;
}

// 移除已登记快照且保留分配序号，以便识别已删编号。
void pg_pool_t::remove_snap(snapid_t s)
{
  ceph_assert(snaps.count(s));
  snaps.erase(s);
}

// 仅为兼容旧端在池内保留自管理快照的删除记录。
void pg_pool_t::remove_unmanaged_snap(snapid_t s, bool preoctopus_compat)
{
  ceph_assert(is_unmanaged_snaps_mode());
  if (preoctopus_compat) {
    removed_snaps.insert(s);
  }
}

// 构造写请求使用的快照上下文，保留最新分配序号。
SnapContext pg_pool_t::get_snap_context() const
{
  vector<snapid_t> s(snaps.size());
  unsigned i = 0;
  // 按编号从新到旧收集仍存活的池快照。
  for (auto p = snaps.crbegin(); p != snaps.crend(); ++p)
    s[i++] = p->first;
  return SnapContext(get_snap_seq(), s);
}

// 以池指定的哈希算法计算定位键对应的原始种子。
uint32_t pg_pool_t::hash_key(const string& key, const string& ns) const
{
 // 默认命名空间直接散列键，保持原有对象布局。
 if (ns.empty()) 
    return ceph_str_hash(object_hash, key.data(), key.length());
  int nsl = ns.length();
  int len = key.length() + nsl + 1;
  char buf[len];
  memcpy(&buf[0], ns.data(), nsl);
  // 非空命名空间与键之间插入单字节分隔符，长度不含终止符。
  buf[nsl] = '\037';
  memcpy(&buf[nsl+1], key.data(), key.length());
  return ceph_str_hash(object_hash, &buf[0], len);
}

// 按当前逻辑 PG 数将完整哈希收敛为有效种子。
uint32_t pg_pool_t::raw_hash_to_pg(uint32_t v) const
{
  return ceph_stable_mod(v, pg_num, pg_num_mask);
}

/*
 * map a raw pg (with full precision ps) into an actual pg, for storage
 */
// 保留池号，只将原始种子折叠到当前存储 PG 范围。
pg_t pg_pool_t::raw_pg_to_pg(pg_t pg) const
{
  pg.set_ps(ceph_stable_mod(pg.ps(), pg_num, pg_num_mask));
  return pg;
}
  
/*
 * map raw pg (full precision ps) into a placement seed.  include
 * pool id in that value so that different pools don't use the same
 * seeds.
 */
// 按放置用 PG 数生成供 CRUSH 选取 OSD 的种子。
ps_t pg_pool_t::raw_pg_to_pps(pg_t pg) const
{
  // 开启池哈希时将折叠后的种子与池号共同散列。
  if (flags & FLAG_HASHPSPOOL) {
    // Hash the pool id so that pool PGs do not overlap.
    return
      crush_hash32_2(CRUSH_HASH_RJENKINS1,
		     ceph_stable_mod(pg.ps(), pgp_num, pgp_num_mask),
		     pg.pool());
  } else {
    // Legacy behavior; add ps and pool together.  This is not a great
    // idea because the PGs from each pool will essentially overlap on
    // top of each other: 0.5 == 1.4 == 2.3 == ...
    // 旧布局直接加池号，必须保持已有映射。
    return
      ceph_stable_mod(pg.ps(), pgp_num, pgp_num_mask) +
      pg.pool();
  }
}

// 在指定 PG 覆盖的哈希空间中按输入种子生成位置。
uint32_t pg_pool_t::get_random_pg_position(pg_t pg, uint32_t seed) const
{
  uint32_t r = crush_hash32_2(CRUSH_HASH_RJENKINS1, seed, 123);
  // 等宽划分时所有 PG 使用相同数量的固定低位。
  if (pg_num == pg_num_mask + 1) {
    r &= ~pg_num_mask;
  } else {
    unsigned smaller_mask = pg_num_mask >> 1;
    // 不等宽时仅为已分裂前缀多清除一位。
    if ((pg.ps() & smaller_mask) < (pg_num & smaller_mask)) {
      r &= ~pg_num_mask;
    } else {
      r &= ~smaller_mask;
    }
  }
  // 填回 PG 的低位，使位置按稳定取模映回本 PG。
  r |= pg.ps();
  return r;
}

// 按接收端能力选择池布局，旧分支写完各自支持的字段后直接返回。
void pg_pool_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 最早的布局将快照和删除区间数量提前写入固定部分。
  if (!HAVE_SIGNIFICANT_FEATURE(features, PGPOOL3)) {
    // this encoding matches the old struct ceph_pg_pool
    __u8 struct_v = 2;
    encode(struct_v, bl);
    encode(type, bl);
    encode(size, bl);
    encode(crush_rule, bl);
    encode(object_hash, bl);
    encode(pg_num, bl);
    encode(pgp_num, bl);
    // 两个已废弃的本地化数量均写零，维持旧端所需的字段位置。
    __u32 lpg_num = 0, lpgp_num = 0;  // tell old code that there are no localized pgs.
    encode(lpg_num, bl);
    encode(lpgp_num, bl);
    encode(last_change, bl);
    encode(snap_seq, bl);
    encode(snap_epoch, bl);

    __u32 n = snaps.size();
    encode(n, bl);
    n = removed_snaps.num_intervals();
    encode(n, bl);

    encode(auid, bl);

    // 数量已在前面给出，两段变长数据不能再各自带长度。
    encode_nohead(snaps, bl, features);
    encode_nohead(removed_snaps, bl);
    return;
  }

  // 支持新快照容器但缺少通用编码头时沿用第四版。
  if (!HAVE_SIGNIFICANT_FEATURE(features, OSDENC)) {
    __u8 struct_v = 4;
    encode(struct_v, bl);
    encode(type, bl);
    encode(size, bl);
    encode(crush_rule, bl);
    encode(object_hash, bl);
    encode(pg_num, bl);
    encode(pgp_num, bl);
    __u32 lpg_num = 0, lpgp_num = 0;  // tell old code that there are no localized pgs.
    encode(lpg_num, bl);
    encode(lpgp_num, bl);
    encode(last_change, bl);
    encode(snap_seq, bl);
    encode(snap_epoch, bl);
    encode(snaps, bl, features);
    encode(removed_snaps, bl);
    encode(auid, bl);
    encode(flags, bl);
    encode((uint32_t)0, bl); // crash_replay_interval
    return;
  }

  // 缺少池级重发特性时固定输出第十四版，保持各监视器编码一致。
  if (!HAVE_SIGNIFICANT_FEATURE(features, OSD_POOLRESEND)) {
    // we simply added last_force_op_resend here, which is a fully
    // backward compatible change.  however, encoding the same map
    // differently between monitors triggers scrub noise (even though
    // they are decodable without the feature), so let's be pendantic
    // about it.
    ENCODE_START(14, 5, bl);
    encode(type, bl);
    encode(size, bl);
    encode(crush_rule, bl);
    encode(object_hash, bl);
    encode(pg_num, bl);
    encode(pgp_num, bl);
    __u32 lpg_num = 0, lpgp_num = 0;  // tell old code that there are no localized pgs.
    encode(lpg_num, bl);
    encode(lpgp_num, bl);
    encode(last_change, bl);
    encode(snap_seq, bl);
    encode(snap_epoch, bl);
    encode(snaps, bl, features);
    encode(removed_snaps, bl);
    encode(auid, bl);
    encode(flags, bl);
    encode((uint32_t)0, bl); // crash_replay_interval
    encode(min_size, bl);
    encode(quota_max_bytes, bl);
    encode(quota_max_objects, bl);
    encode(tiers, bl);
    encode(tier_of, bl);
    __u8 c = cache_mode;
    encode(c, bl);
    encode(read_tier, bl);
    encode(write_tier, bl);
    encode(properties, bl);
    encode(hit_set_params, bl);
    encode(hit_set_period, bl);
    encode(hit_set_count, bl);
    encode(stripe_width, bl);
    encode(target_max_bytes, bl);
    encode(target_max_objects, bl);
    encode(cache_target_dirty_ratio_micro, bl);
    encode(cache_target_full_ratio_micro, bl);
    encode(cache_min_flush_age, bl);
    encode(cache_min_evict_age, bl);
    encode(erasure_code_profile, bl);
    ENCODE_FINISH(bl);
    return;
  }

  // 从包含区域数的最新布局开始，按协商结果逐级回退。
  uint8_t v = 35;
  // NOTE: any new encoding dependencies must be reflected by
  // SIGNIFICANT_FEATURES
  // OSD_STRETCH_ZONES (POOL_MIGRATION) promises the whole current format:
  // a peer that has it reads the migration fields and the zones whatever
  // release it is, as a kernel client of an earlier release does. Without
  // the bit the format steps down by release.
  // 旧端依次缺少区域、迁移或纠删码分片映射字段。
  if (!HAVE_SIGNIFICANT_FEATURE(features, OSD_STRETCH_ZONES)) {
    v = 34;
    if (!HAVE_SIGNIFICANT_FEATURE(features, SERVER_VAMPIRE)) {
      v = 33;
    }
    if (!HAVE_SIGNIFICANT_FEATURE(features, SERVER_UMBRELLA)) {
      v = 32;
    }
  }
  // 更早的布局还要按请求编码能力和服务端代际降级。
  if (v < 33 && !HAVE_SIGNIFICANT_FEATURE(features, SERVER_TENTACLE)) {
    if (!HAVE_SIGNIFICANT_FEATURE(features, NEW_OSDOP_ENCODING)) {
      // this was the first post-hammer thing we added; if it's missing, encode
      // like hammer.
      v = 21;
    } else if (!HAVE_SIGNIFICANT_FEATURE(features, SERVER_LUMINOUS)) {
      v = 24;
    } else if (!HAVE_SIGNIFICANT_FEATURE(features, SERVER_MIMIC)) {
      v = 26;
    } else if (!HAVE_SIGNIFICANT_FEATURE(features, SERVER_NAUTILUS)) {
      v = 27;
    // 同代旧端只有拉伸池需要第三十版的强制对等约束字段。
    } else if (!is_stretch_pool()) {
      v = 29;
    } else {
      v = 30;
    }
  }

  ENCODE_START(v, 5, bl);
  encode(type, bl);
  encode(size, bl);
  encode(crush_rule, bl);
  encode(object_hash, bl);
  encode(pg_num, bl);
  encode(pgp_num, bl);
  __u32 lpg_num = 0, lpgp_num = 0;  // tell old code that there are no localized pgs.
  encode(lpg_num, bl);
  encode(lpgp_num, bl);
  encode(last_change, bl);
  encode(snap_seq, bl);
  encode(snap_epoch, bl);
  // 快照记录也要按接收端能力选择其内部版本。
  encode(snaps, bl, features);
  encode(removed_snaps, bl);
  encode(auid, bl);
  // 第三十三版起保留全部标志，旧端只接收能识别的位。
  if (v >= 33) {
    encode(flags, bl);
  } else if (v >= 27) {
    // 在临时副本上屏蔽客户端拆分读标志，不改内存中的池配置。
    auto tmp = flags;
    tmp &= ~FLAG_CLIENT_SPLIT_READS;
    encode(tmp, bl);
  } else {
    // 更早版本还要剔除快照模式和创建中标志。
    auto tmp = flags;
    tmp &= ~(FLAG_SELFMANAGED_SNAPS | FLAG_POOL_SNAPS | FLAG_CREATING |
             FLAG_CLIENT_SPLIT_READS);
    encode(tmp, bl);
  }
  encode((uint32_t)0, bl); // crash_replay_interval
  // before v35, min_size counts every zone
  // 老格式没有区域维度，需把每区最低副本数折算成全池门槛。
  const __u8 encoded_min_size = v >= 35 ? min_size : min_size * num_zones;
  encode(encoded_min_size, bl);
  // 容量配额和对象数配额分别保存，不能由对象平均大小互推。
  encode(quota_max_bytes, bl);
  encode(quota_max_objects, bl);
  encode(tiers, bl);
  encode(tier_of, bl);
  __u8 c = cache_mode;
  encode(c, bl);
  // 读层和写层可分别指定，恢复路由时需保留两者。
  encode(read_tier, bl);
  encode(write_tier, bl);
  encode(properties, bl);
  encode(hit_set_params, bl);
  encode(hit_set_period, bl);
  encode(hit_set_count, bl);
  encode(stripe_width, bl);
  encode(target_max_bytes, bl);
  encode(target_max_objects, bl);
  // 缓存脏数据与满容量阈值均按百万分比编码。
  encode(cache_target_dirty_ratio_micro, bl);
  encode(cache_target_full_ratio_micro, bl);
  encode(cache_min_flush_age, bl);
  encode(cache_min_evict_age, bl);
  encode(erasure_code_profile, bl);
  // 保留旧客户端识别池变化后强制重发所需的时期。
  encode(last_force_op_resend_preluminous, bl);
  encode(min_read_recency_for_promote, bl);
  encode(expected_num_objects, bl);
  // 按引入顺序追加缓存阈值、提升条件和命中集时间选项。
  if (v >= 19) {
    encode(cache_target_dirty_high_ratio_micro, bl);
  }
  if (v >= 20) {
    encode(min_write_recency_for_promote, bl);
  }
  if (v >= 21) {
    encode(use_gmt_hitset, bl);
  }
  // 快速读取开关和命中集评分参数分别在后续两版出现。
  if (v >= 22) {
    encode(fast_read, bl);
  }
  if (v >= 23) {
    encode(hit_set_grade_decay_rate, bl);
    encode(hit_set_search_last_n, bl);
  }
  // 嵌套选项也要使用相同特性集选择整数宽度。
  if (v >= 24) {
    encode(opts, bl, features);
  }
  // 分代保留强制重发时期，使不同客户端能识别需要重投的请求。
  if (v >= 25) {
    encode(last_force_op_resend_prenautilus, bl);
  }
  if (v >= 26) {
    encode(application_metadata, bl);
  }
  if (v >= 27) {
    encode(create_time, bl);
  }
  // 将最终目标、待生效数量和当前数量分开记录，保留调整中的状态。
  if (v >= 28) {
    encode(pg_num_target, bl);
    encode(pgp_num_target, bl);
    encode(pg_num_pending, bl);
    encode((epoch_t)0, bl);  // pg_num_dec_last_epoch_started from 14.1.[01]
    encode((epoch_t)0, bl);  // pg_num_dec_last_epoch_clean from 14.1.[01]
    encode(last_force_op_resend, bl);
    encode(pg_autoscale_mode, bl);
  }
  // 完整合并记录取代前面保留的两个旧时期槽位。
  if (v >= 29) {
    encode(last_pg_merge_meta, bl);
  }
  // 第三十版固定写四个字段，不能套用后续的可选包装。
  if (v == 30) {
    encode(peering_crush_bucket_count, bl);
    encode(peering_crush_bucket_target, bl);
    encode(peering_crush_bucket_barrier, bl);
    encode(peering_crush_mandatory_member, bl);
  }
  // 从第三十一版起仅在有约束时携带完整的对等条件。
  if (v >= 31) {
    auto maybe_peering_crush_data1 = maybe_peering_crush_data();
    encode(maybe_peering_crush_data1, bl);
  }
  // 先记录不能担任主分片的位置，再按版本追加分片映射与数量。
  if (v >= 32) {
    encode(nonprimary_shards, bl);
  }
  if (v >= 33) {
    encode(shard_mapping, bl);
    encode(ec_data_shard_count, bl);
    encode(ec_coding_shard_count, bl);
  }
  // 迁移端点和进行中的 PG 集合共同描述迁移进度。
  if (v >= 34) {
    encode(migration_src, bl);
    encode(migration_target, bl);
    encode(migrating_pgs, bl);
    encode(lowest_migrated_pg, bl);
    encode(migration_root, bl);
  }
  // 支持分区布局的接收端可分别恢复副本数和区域数。
  if (v >= 35) {
    encode(replica, bl);
    encode(num_zones, bl);
  }
  ENCODE_FINISH(bl);
}

// 还原不同版本的池配置，最后重算路由与命中集所需的派生值。
void pg_pool_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(35, 5, 5, bl);
  decode(type, bl);
  decode(size, bl);
  decode(crush_rule, bl);
  decode(object_hash, bl);
  decode(pg_num, bl);
  decode(pgp_num, bl);
  {
    __u32 lpg_num, lpgp_num;
    decode(lpg_num, bl);
    decode(lpgp_num, bl);
  }
  decode(last_change, bl);
  decode(snap_seq, bl);
  decode(snap_epoch, bl);

  // 第三版起容器自带长度，早期格式需先读取两个独立计数。
  if (struct_v >= 3) {
    decode(snaps, bl);
    decode(removed_snaps, bl);
    decode(auid, bl);
  } else {
    __u32 n, m;
    decode(n, bl);
    decode(m, bl);
    decode(auid, bl);
    decode_nohead(n, snaps, bl);
    decode_nohead(m, removed_snaps, bl);
  }

  // 旧版没有标志位，后续还需从快照记录推断管理模式。
  if (struct_v >= 4) {
    decode(flags, bl);
    uint32_t crash_replay_interval;
    decode(crash_replay_interval, bl);
  } else {
    flags = 0;
  }
  // upgrade path for selfmanaged vs pool snaps
  // 已分配快照但没有模式标记时，依据删除集合区分自管理和池快照。
  if (snap_seq > 0 && (flags & (FLAG_SELFMANAGED_SNAPS|FLAG_POOL_SNAPS)) == 0) {
    if (!removed_snaps.empty()) {
      flags |= FLAG_SELFMANAGED_SNAPS;
    } else {
      flags |= FLAG_POOL_SNAPS;
    }
  }
  // 缺少最低副本数时取副本总数的一半向上取整。
  if (struct_v >= 7) {
    decode(min_size, bl);
  } else {
    min_size = size - size/2;
  }
  // 配额按字节数与对象数分别限制。
  if (struct_v >= 8) {
    decode(quota_max_bytes, bl);
    decode(quota_max_objects, bl);
  }
  // 分层配置出现后才有独立的读写层和缓存模式。
  if (struct_v >= 9) {
    decode(tiers, bl);
    decode(tier_of, bl);
    __u8 v;
    decode(v, bl);
    cache_mode = (cache_mode_t)v;
    decode(read_tier, bl);
    decode(write_tier, bl);
  }
  if (struct_v >= 10) {
    decode(properties, bl);
  }
  // 缺少命中集参数时采用新建池的周期和保留数量。
  if (struct_v >= 11) {
    decode(hit_set_params, bl);
    decode(hit_set_period, bl);
    decode(hit_set_count, bl);
  } else {
    pg_pool_t def;
    hit_set_period = def.hit_set_period;
    hit_set_count = def.hit_set_count;
  }
  // 条带宽度经设置接口恢复，旧记录按零传入。
  if (struct_v >= 12) {
    decode(stripe_width, bl);
  } else {
    set_stripe_width(0);
  }
  // 没有缓存目标时将容量、比例与最小年龄一并归零。
  if (struct_v >= 13) {
    decode(target_max_bytes, bl);
    decode(target_max_objects, bl);
    decode(cache_target_dirty_ratio_micro, bl);
    decode(cache_target_full_ratio_micro, bl);
    decode(cache_min_flush_age, bl);
    decode(cache_min_evict_age, bl);
  } else {
    target_max_bytes = 0;
    target_max_objects = 0;
    cache_target_dirty_ratio_micro = 0;
    cache_target_full_ratio_micro = 0;
    cache_min_flush_age = 0;
    cache_min_evict_age = 0;
  }
  if (struct_v >= 14) {
    decode(erasure_code_profile, bl);
  }
  // 缺少早期强制重发时期时从零开始。
  if (struct_v >= 15) {
    decode(last_force_op_resend_preluminous, bl);
  } else {
    last_force_op_resend_preluminous = 0;
  }
  // 老配置将提升所需的近期读次数设为一次。
  if (struct_v >= 16) {
    decode(min_read_recency_for_promote, bl);
  } else {
    min_read_recency_for_promote = 1;
  }
  if (struct_v >= 17) {
    decode(expected_num_objects, bl);
  } else {
    expected_num_objects = 0;
  }
  // 没有独立脏数据高水位时复用普通脏数据阈值。
  if (struct_v >= 19) {
    decode(cache_target_dirty_high_ratio_micro, bl);
  } else {
    cache_target_dirty_high_ratio_micro = cache_target_dirty_ratio_micro;
  }
  // 缺少写提升门槛时同样以一次为准。
  if (struct_v >= 20) {
    decode(min_write_recency_for_promote, bl);
  } else {
    min_write_recency_for_promote = 1;
  }
  // 旧记录未声明的时间模式和快速读取均按关闭处理。
  if (struct_v >= 21) {
    decode(use_gmt_hitset, bl);
  } else {
    use_gmt_hitset = false;
  }
  if (struct_v >= 22) {
    decode(fast_read, bl);
  } else {
    fast_read = false;
  }
  // 没有评分信息时不衰减且仅查最近一组。
  if (struct_v >= 23) {
    decode(hit_set_grade_decay_rate, bl);
    decode(hit_set_search_last_n, bl);
  } else {
    hit_set_grade_decay_rate = 0;
    hit_set_search_last_n = 1;
  }
  // 只在含选项表的版本调用嵌套解码器。
  if (struct_v >= 24) {
    decode(opts, bl);
  }
  // 缺失新一代重发时期时继承更早的重发边界。
  if (struct_v >= 25) {
    decode(last_force_op_resend_prenautilus, bl);
  } else {
    last_force_op_resend_prenautilus = last_force_op_resend_preluminous;
  }
  if (struct_v >= 26) {
    decode(application_metadata, bl);
  }
  if (struct_v >= 27) {
    decode(create_time, bl);
  }
  // 第二十八版起区分当前、目标和待生效 PG 数量。
  if (struct_v >= 28) {
    decode(pg_num_target, bl);
    decode(pgp_num_target, bl);
    decode(pg_num_pending, bl);
    epoch_t old_merge_last_epoch_clean, old_merge_last_epoch_started;
    decode(old_merge_last_epoch_started, bl);
    decode(old_merge_last_epoch_clean, bl);
    decode(last_force_op_resend, bl);
    decode(pg_autoscale_mode, bl);
    // 缺少完整合并元数据时只从旧槽位恢复两个历史时期。
    if (struct_v >= 29) {
      decode(last_pg_merge_meta, bl);
    } else {
      last_pg_merge_meta.last_epoch_clean = old_merge_last_epoch_clean;
      last_pg_merge_meta.last_epoch_started = old_merge_last_epoch_started;
    }
  } else {
    // 更早版本默认没有待执行的调整，目标和待生效数量都取现值。
    pg_num_target = pg_num;
    pgp_num_target = pgp_num;
    pg_num_pending = pg_num;
    last_force_op_resend = last_force_op_resend_prenautilus;
    pg_autoscale_mode = pg_autoscale_mode_t::WARN;    // default to warn on upgrade
  }
  // 第三十版按固定顺序读取四项跨故障域约束。
  if (struct_v == 30) {
    decode(peering_crush_bucket_count, bl);
    decode(peering_crush_bucket_target, bl);
    decode(peering_crush_bucket_barrier, bl);
    decode(peering_crush_mandatory_member, bl);
  }
  if (struct_v >= 31) {
    std::optional<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>> peering_crush_data;
    decode(peering_crush_data, bl);
    // 可选元组存在才覆盖对等所需的桶数、层级和必选成员。
    if (peering_crush_data) {
        std::tie(peering_crush_bucket_count,
                 peering_crush_bucket_target,
                 peering_crush_bucket_barrier,
                 peering_crush_mandatory_member) = *peering_crush_data;
    }
  }
  // 旧池没有禁止担任主分片的位置。
  if (struct_v >= 32) {
    decode(nonprimary_shards, bl);
  } else {
    nonprimary_shards.clear();
  }
  // 缺少映射时清除分片重排和显式数据、校验分片数。
  if (struct_v >= 33) {
    decode(shard_mapping, bl);
    decode(ec_data_shard_count, bl);
    decode(ec_coding_shard_count, bl);
  } else {
    shard_mapping.clear();
    ec_data_shard_count.reset();
    ec_coding_shard_count.reset();
  }
  // 旧记录没有迁移上下文，不能沿用上次解码的迁移进度。
  if (struct_v >= 34) {
    decode(migration_src, bl);
    decode(migration_target, bl);
    decode(migrating_pgs, bl);
    decode(lowest_migrated_pg, bl);
    decode(migration_root, bl);
  } else {
    migration_src.reset();
    migration_target.reset();
    migrating_pgs.clear();
    lowest_migrated_pg = 0;
    migration_root.reset();
  }
  // 缺少区域字段时把全部副本视作同一区域。
  if (struct_v >= 35) {
    decode(replica, bl);
    decode(num_zones, bl);
  } else {
    // an earlier release's pool, or one before the upgrade commit: one
    // zone and a min_size over all its copies
    num_zones = 1;
    replica = size;
  }
  DECODE_FINISH(bl);
  // 根据最终数量重建两套掩码，后续稳定取模才与池配置一致。
  calc_pg_masks();
  // 用恢复出的命中集参数重建评分表。
  calc_grade_table();
}

// 检验候选集合能否满足拉伸池的跨故障域对等要求。
bool pg_pool_t::stretch_set_can_peer(const set<int>& want, const OSDMap& osdmap,
				     std::ostream * out) const
{
  // 普通池无需额外检查故障域分布。
  if (!is_stretch_pool()) return true;
  const uint32_t barrier_id = peering_crush_bucket_barrier;
  const uint32_t barrier_count = peering_crush_bucket_count;
  set<int> ancestors;
  const shared_ptr<CrushWrapper>& crush = osdmap.crush;
  // Earlier releases count a hole in an EC acting set, and the shadow
  // bucket of each device class, as buckets. Both releases peer the same
  // PGs until the upgrade is committed, so they must count alike.
  const bool stretch_zones = osdmap.stretch_zones();
  // 逐个沿池规则查找指定层级祖先，用集合去重同一故障域。
  for (int osdid : want) {
    // 分区模式中的空位置不代表真实的 OSD。
    if (stretch_zones && osdid == CRUSH_ITEM_NONE) {
      continue;
    }
    int ancestor = crush->get_parent_of_type(osdid, barrier_id,
					     crush_rule);
    // 分区模式将影子桶归回实际桶，避免同一位置重复计数。
    ancestors.insert(stretch_zones ? crush->get_non_shadow_id(ancestor)
                                   : ancestor);
  }
  // 独立故障域数量不足时即使副本数够也不能通过。
  if (ancestors.size() < barrier_count) {
    if (out) {
      *out << __func__ << ": not enough crush buckets with OSDs in want set "
	   << want;
    }
    return false;
  // 配置了必选桶时还要确认候选集合覆盖该桶。
  } else if (peering_crush_mandatory_member != CRUSH_ITEM_NONE &&
	     !ancestors.count(peering_crush_mandatory_member)) {
    if (out) {
      *out << __func__ << ": missing mandatory crush bucket member "
	   << peering_crush_mandatory_member;
    }
    return false;
  }
  return true;
}

list<pg_pool_t> pg_pool_t::generate_test_instances()
{
  list<pg_pool_t> o;

  pg_pool_t a;
  o.push_back(pg_pool_t(a));

  a.create_time = utime_t(4,5);
  a.type = TYPE_REPLICATED;
  a.size = 2;
  a.crush_rule = 3;
  a.object_hash = 4;
  a.pg_num = 6;
  a.pgp_num = 4;
  a.pgp_num_target = 4;
  a.pg_num_target = 5;
  a.pg_num_pending = 5;
  a.last_pg_merge_meta.last_epoch_started = 2;
  a.last_pg_merge_meta.last_epoch_clean = 2;
  a.last_change = 9;
  a.last_force_op_resend = 123823;
  a.last_force_op_resend_preluminous = 123824;
  a.snap_seq = 10;
  a.snap_epoch = 11;
  a.flags = FLAG_POOL_SNAPS;
  a.auid = 12;
  a.quota_max_bytes = 473;
  a.quota_max_objects = 474;
  o.push_back(pg_pool_t(a));

  a.snaps[3].name = "asdf";
  a.snaps[3].snapid = 3;
  a.snaps[3].stamp = utime_t(123, 4);
  a.snaps[6].name = "qwer";
  a.snaps[6].snapid = 6;
  a.snaps[6].stamp = utime_t(23423, 4);
  o.push_back(pg_pool_t(a));

  a.flags = FLAG_SELFMANAGED_SNAPS;
  a.snaps.clear();
  a.removed_snaps.insert(2);
  a.quota_max_bytes = 2473;
  a.quota_max_objects = 4374;
  a.tiers.insert(0);
  a.tiers.insert(1);
  a.tier_of = 2;
  a.cache_mode = CACHEMODE_WRITEBACK;
  a.read_tier = 1;
  a.write_tier = 1;
  a.hit_set_params = HitSet::Params(new BloomHitSet::Params);
  a.hit_set_period = 3600;
  a.hit_set_count = 8;
  a.min_read_recency_for_promote = 1;
  a.min_write_recency_for_promote = 1;
  a.hit_set_grade_decay_rate = 50;
  a.hit_set_search_last_n = 1;
  a.calc_grade_table();
  a.set_stripe_width(12345);
  a.target_max_bytes = 1238132132;
  a.target_max_objects = 1232132;
  a.cache_target_dirty_ratio_micro = 187232;
  a.cache_target_dirty_high_ratio_micro = 309856;
  a.cache_target_full_ratio_micro = 987222;
  a.cache_min_flush_age = 231;
  a.cache_min_evict_age = 2321;
  a.erasure_code_profile = "profile in osdmap";
  a.expected_num_objects = 123456;
  a.fast_read = false;
  a.nonprimary_shards.clear();
  a.migration_src = 4;
  a.migration_target = 5;
  a.migration_root = 4;
  a.migrating_pgs = { pg_t(1,2), pg_t(3,4) };
  a.lowest_migrated_pg = 5;

  a.application_metadata = {{"rbd", {{"key", "value"}}}};
  o.push_back(pg_pool_t(a));

  // test stretch CRUSH buckets
  a.peering_crush_bucket_count = 10;
  a.peering_crush_bucket_barrier = 11;
  a.peering_crush_mandatory_member = 12;
  a.peering_crush_bucket_target = 13;
  o.push_back(pg_pool_t(a));

  return o;
}

void pg_pool_t::print(ostream& out, const CrushWrapper *crush) const
{
  const pg_pool_t& p = *this;
  out << p.get_type_name();
  if (p.get_type_name() == "erasure") {
    out << " profile " << p.erasure_code_profile;
    out << " ec_data_shard_count "
        << static_cast<unsigned int>(p.ec_data_shard_count.value_or(0));
    out << " ec_coding_shard_count "
        << static_cast<unsigned int>(p.ec_coding_shard_count.value_or(0));
  }
  const int rule_id = p.get_crush_rule();
  out << " size " << p.get_size();
  if (p.get_num_zones() > 1) {
    out << " num_zones " << p.get_num_zones();
    if (p.is_replicated()) {
      out << " replica " << p.get_replica();
    }
  }
  out << " min_size " << p.get_min_size()
      << " crush_rule ";
  if (crush && crush->rule_exists(rule_id)) {
    out << crush->get_rule_name(rule_id);
  } else {
    out << rule_id;
  }
  out << " object_hash " << p.get_object_hash_name()
      << " pg_num " << p.get_pg_num()
      << " pgp_num " << p.get_pgp_num();
  if (p.get_pg_num_target() != p.get_pg_num()) {
    out << " pg_num_target " << p.get_pg_num_target();
  }
  if (p.get_pgp_num_target() != p.get_pgp_num()) {
    out << " pgp_num_target " << p.get_pgp_num_target();
  }
  if (p.get_pg_num_pending() != p.get_pg_num()) {
    out << " pg_num_pending " << p.get_pg_num_pending();
  }
  if (p.pg_autoscale_mode != pg_pool_t::pg_autoscale_mode_t::UNKNOWN) {
    out << " autoscale_mode " << p.get_pg_autoscale_mode_name(p.pg_autoscale_mode);
  }
  out << " last_change " << p.get_last_change();
  if (p.get_last_force_op_resend() ||
      p.get_last_force_op_resend_prenautilus() ||
      p.get_last_force_op_resend_preluminous())
    out << " lfor " << p.get_last_force_op_resend() << "/"
	<< p.get_last_force_op_resend_prenautilus() << "/"
	<< p.get_last_force_op_resend_preluminous();
  if (p.get_auid())
    out << " owner " << p.get_auid();
  if (p.flags)
    out << " flags " << p.get_flags_string();
  if (p.quota_max_bytes)
    out << " max_bytes " << p.quota_max_bytes;
  if (p.quota_max_objects)
    out << " max_objects " << p.quota_max_objects;
  if (!p.tiers.empty())
    out << " tiers " << p.tiers;
  if (p.is_tier())
    out << " tier_of " << p.tier_of;
  if (p.has_read_tier())
    out << " read_tier " << p.read_tier;
  if (p.has_write_tier())
    out << " write_tier " << p.write_tier;
  if (p.cache_mode)
    out << " cache_mode " << p.get_cache_mode_name();
  if (p.target_max_bytes)
    out << " target_bytes " << p.target_max_bytes;
  if (p.target_max_objects)
    out << " target_objects " << p.target_max_objects;
  if (p.hit_set_params.get_type() != HitSet::TYPE_NONE) {
    out << " hit_set " << p.hit_set_params
	<< " " << p.hit_set_period << "s"
	<< " x" << p.hit_set_count << " decay_rate "
	<< p.hit_set_grade_decay_rate
	<< " search_last_n " << p.hit_set_search_last_n;
  }
  if (p.min_read_recency_for_promote)
    out << " min_read_recency_for_promote " << p.min_read_recency_for_promote;
  if (p.min_write_recency_for_promote)
    out << " min_write_recency_for_promote " << p.min_write_recency_for_promote;
  out << " stripe_width " << p.get_stripe_width();
  if (p.expected_num_objects)
    out << " expected_num_objects " << p.expected_num_objects;
  if (p.fast_read)
    out << " fast_read " << p.fast_read;
  out << p.opts;
  if (!p.application_metadata.empty()) {
    out << " application ";
    for (auto it = p.application_metadata.begin();
         it != p.application_metadata.end(); ++it) {
      if (it != p.application_metadata.begin())
        out << ",";
      out << it->first;
    }
  }
}

ostream& operator<<(ostream& out, const pg_pool_t& p)
{
  p.print(out);
  return out;
}


// -- object_stat_sum_t --

void object_stat_sum_t::dump(Formatter *f) const
{
  f->dump_int("num_bytes", num_bytes);
  f->dump_int("num_objects", num_objects);
  f->dump_int("num_object_clones", num_object_clones);
  f->dump_int("num_object_copies", num_object_copies);
  f->dump_int("num_objects_missing_on_primary", num_objects_missing_on_primary);
  f->dump_int("num_objects_missing", num_objects_missing);
  f->dump_int("num_objects_degraded", num_objects_degraded);
  f->dump_int("num_objects_misplaced", num_objects_misplaced);
  f->dump_int("num_objects_unfound", num_objects_unfound);
  f->dump_int("num_objects_dirty", num_objects_dirty);
  f->dump_int("num_whiteouts", num_whiteouts);
  f->dump_int("num_read", num_rd);
  f->dump_int("num_read_kb", num_rd_kb);
  f->dump_int("num_write", num_wr);
  f->dump_int("num_write_kb", num_wr_kb);
  f->dump_int("num_scrub_errors", num_scrub_errors);
  f->dump_int("num_shallow_scrub_errors", num_shallow_scrub_errors);
  f->dump_int("num_deep_scrub_errors", num_deep_scrub_errors);
  f->dump_int("num_objects_recovered", num_objects_recovered);
  f->dump_int("num_bytes_recovered", num_bytes_recovered);
  f->dump_int("num_keys_recovered", num_keys_recovered);
  f->dump_int("num_objects_omap", num_objects_omap);
  f->dump_int("num_objects_hit_set_archive", num_objects_hit_set_archive);
  f->dump_int("num_bytes_hit_set_archive", num_bytes_hit_set_archive);
  f->dump_int("num_flush", num_flush);
  f->dump_int("num_flush_kb", num_flush_kb);
  f->dump_int("num_evict", num_evict);
  f->dump_int("num_evict_kb", num_evict_kb);
  f->dump_int("num_promote", num_promote);
  f->dump_int("num_flush_mode_high", num_flush_mode_high);
  f->dump_int("num_flush_mode_low", num_flush_mode_low);
  f->dump_int("num_evict_mode_some", num_evict_mode_some);
  f->dump_int("num_evict_mode_full", num_evict_mode_full);
  f->dump_int("num_objects_pinned", num_objects_pinned);
  f->dump_int("num_legacy_snapsets", num_legacy_snapsets);
  f->dump_int("num_large_omap_objects", num_large_omap_objects);
  f->dump_int("num_objects_manifest", num_objects_manifest);
  f->dump_int("num_omap_bytes", num_omap_bytes);
  f->dump_int("num_omap_keys", num_omap_keys);
  f->dump_int("num_objects_repaired", num_objects_repaired);
  f->dump_int("num_objects_migrated", num_objects_migrated);
  f->dump_int("num_bytes_migrated", num_bytes_migrated);
}

// 按第二十一版布局保存对象统计，小端快路径依赖字段排列与协议一致。
void object_stat_sum_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(21, 14, bl);
#if defined(CEPH_LITTLE_ENDIAN)
  bl.append((char *)(&num_bytes), sizeof(object_stat_sum_t));
#else
  encode(num_bytes, bl);
  encode(num_objects, bl);
  encode(num_object_clones, bl);
  encode(num_object_copies, bl);
  encode(num_objects_missing_on_primary, bl);
  encode(num_objects_degraded, bl);
  encode(num_objects_unfound, bl);
  encode(num_rd, bl);
  encode(num_rd_kb, bl);
  encode(num_wr, bl);
  encode(num_wr_kb, bl);
  encode(num_scrub_errors, bl);
  encode(num_objects_recovered, bl);
  encode(num_bytes_recovered, bl);
  encode(num_keys_recovered, bl);
  encode(num_shallow_scrub_errors, bl);
  encode(num_deep_scrub_errors, bl);
  encode(num_objects_dirty, bl);
  encode(num_whiteouts, bl);
  encode(num_objects_omap, bl);
  encode(num_objects_hit_set_archive, bl);
  encode(num_objects_misplaced, bl);
  encode(num_bytes_hit_set_archive, bl);
  encode(num_flush, bl);
  encode(num_flush_kb, bl);
  encode(num_evict, bl);
  encode(num_evict_kb, bl);
  encode(num_promote, bl);
  encode(num_flush_mode_high, bl);
  encode(num_flush_mode_low, bl);
  encode(num_evict_mode_some, bl);
  encode(num_evict_mode_full, bl);
  encode(num_objects_pinned, bl);
  encode(num_objects_missing, bl);
  encode(num_legacy_snapsets, bl);
  encode(num_large_omap_objects, bl);
  encode(num_objects_manifest, bl);
  encode(num_omap_bytes, bl);
  encode(num_omap_keys, bl);
  encode(num_objects_repaired, bl);
  encode(num_objects_migrated, bl);
  encode(num_bytes_migrated, bl);
#endif
  ENCODE_FINISH(bl);
}

// 仅小端且版本完全匹配时整块读取统计，其他情况逐字段解码。
void object_stat_sum_t::decode(ceph::buffer::list::const_iterator& bl)
{
  bool decode_finish = false;
  static const int STAT_SUM_DECODE_VERSION = 21;
  DECODE_START(STAT_SUM_DECODE_VERSION, bl);
#if defined(CEPH_LITTLE_ENDIAN)
  if (struct_v == STAT_SUM_DECODE_VERSION) {
    bl.copy(sizeof(object_stat_sum_t), (char*)(&num_bytes));
    decode_finish = true;
  }
#endif
  // 按记录实际版本消费字段，防止旧结构读入下一段数据。
  if (!decode_finish) {
    decode(num_bytes, bl);
    decode(num_objects, bl);
    decode(num_object_clones, bl);
    decode(num_object_copies, bl);
    decode(num_objects_missing_on_primary, bl);
    decode(num_objects_degraded, bl);
    decode(num_objects_unfound, bl);
    // 次数和以 KiB 为单位的流量各占独立槽位。
    decode(num_rd, bl);
    decode(num_rd_kb, bl);
    decode(num_wr, bl);
    decode(num_wr_kb, bl);
    decode(num_scrub_errors, bl);
    // 恢复对象数、字节数和键数用于衡量不同维度的恢复工作量。
    decode(num_objects_recovered, bl);
    decode(num_bytes_recovered, bl);
    decode(num_keys_recovered, bl);
    decode(num_shallow_scrub_errors, bl);
    decode(num_deep_scrub_errors, bl);
    decode(num_objects_dirty, bl);
    decode(num_whiteouts, bl);
    decode(num_objects_omap, bl);
    decode(num_objects_hit_set_archive, bl);
    decode(num_objects_misplaced, bl);
    decode(num_bytes_hit_set_archive, bl);
    decode(num_flush, bl);
    decode(num_flush_kb, bl);
    decode(num_evict, bl);
    decode(num_evict_kb, bl);
    decode(num_promote, bl);
    decode(num_flush_mode_high, bl);
    decode(num_flush_mode_low, bl);
    decode(num_evict_mode_some, bl);
    decode(num_evict_mode_full, bl);
    decode(num_objects_pinned, bl);
    // 所有副本的缺失统计与前面仅主副本缺失的计数分别读取。
    decode(num_objects_missing, bl);
    // 缺少旧快照集计数时用克隆数作为上界。
    if (struct_v >= 16) {
      decode(num_legacy_snapsets, bl);
    } else {
      num_legacy_snapsets = num_object_clones;  // upper bound
    }
    // 大映射对象数和清单对象数分别由后续版本引入。
    if (struct_v >= 17) {
      decode(num_large_omap_objects, bl);
    }
    if (struct_v >= 18) {
      decode(num_objects_manifest, bl);
    }
    // 映射占用按字节和键数独立统计。
    if (struct_v >= 19) {
      decode(num_omap_bytes, bl);
      decode(num_omap_keys, bl);
    }
    if (struct_v >= 20) {
      decode(num_objects_repaired, bl);
    }
    // 第二十一版开始单独累计迁移对象数和迁移字节数。
    if (struct_v >= 21) {
      decode(num_objects_migrated, bl);
      decode(num_bytes_migrated, bl);
    }
  }
  DECODE_FINISH(bl);
}

list<object_stat_sum_t> object_stat_sum_t::generate_test_instances()
{
  list<object_stat_sum_t> o;

  object_stat_sum_t a;

  a.num_bytes = 1;
  a.num_objects = 3;
  a.num_object_clones = 4;
  a.num_object_copies = 5;
  a.num_objects_missing_on_primary = 6;
  a.num_objects_missing = 123;
  a.num_objects_degraded = 7;
  a.num_objects_unfound = 8;
  a.num_rd = 9; a.num_rd_kb = 10;
  a.num_wr = 11; a.num_wr_kb = 12;
  a.num_objects_recovered = 14;
  a.num_bytes_recovered = 15;
  a.num_keys_recovered = 16;
  a.num_deep_scrub_errors = 17;
  a.num_shallow_scrub_errors = 18;
  a.num_scrub_errors = a.num_deep_scrub_errors + a.num_shallow_scrub_errors;
  a.num_objects_dirty = 21;
  a.num_whiteouts = 22;
  a.num_objects_misplaced = 1232;
  a.num_objects_hit_set_archive = 2;
  a.num_bytes_hit_set_archive = 27;
  a.num_flush = 5;
  a.num_flush_kb = 6;
  a.num_evict = 7;
  a.num_evict_kb = 8;
  a.num_promote = 9;
  a.num_flush_mode_high = 0;
  a.num_flush_mode_low = 1;
  a.num_evict_mode_some = 1;
  a.num_evict_mode_full = 0;
  a.num_objects_pinned = 20;
  a.num_large_omap_objects = 5;
  a.num_objects_manifest = 2;
  a.num_omap_bytes = 20000;
  a.num_omap_keys = 200;
  a.num_objects_repaired = 300;
  a.num_objects_migrated = 64;
  a.num_bytes_migrated = 128;
  o.push_back(object_stat_sum_t(a));

  return o;
}

// 合并一份统计增量，分别累计逻辑对象、实际副本及异常状态。
void object_stat_sum_t::add(const object_stat_sum_t& o)
{
  num_bytes += o.num_bytes;
  num_objects += o.num_objects;
  num_object_clones += o.num_object_clones;
  num_object_copies += o.num_object_copies;
  num_objects_missing_on_primary += o.num_objects_missing_on_primary;
  num_objects_missing += o.num_objects_missing;
  num_objects_degraded += o.num_objects_degraded;
  num_objects_misplaced += o.num_objects_misplaced;
  // 读写操作次数和以 KiB 计的流量分别累计。
  num_rd += o.num_rd;
  num_rd_kb += o.num_rd_kb;
  num_wr += o.num_wr;
  num_wr_kb += o.num_wr_kb;
  num_objects_unfound += o.num_objects_unfound;
  num_scrub_errors += o.num_scrub_errors;
  num_shallow_scrub_errors += o.num_shallow_scrub_errors;
  num_deep_scrub_errors += o.num_deep_scrub_errors;
  // 恢复工作量分别按对象、字节和键计数。
  num_objects_recovered += o.num_objects_recovered;
  num_bytes_recovered += o.num_bytes_recovered;
  num_keys_recovered += o.num_keys_recovered;
  num_objects_dirty += o.num_objects_dirty;
  num_whiteouts += o.num_whiteouts;
  num_objects_omap += o.num_objects_omap;
  num_objects_hit_set_archive += o.num_objects_hit_set_archive;
  num_bytes_hit_set_archive += o.num_bytes_hit_set_archive;
  num_flush += o.num_flush;
  num_flush_kb += o.num_flush_kb;
  num_evict += o.num_evict;
  num_evict_kb += o.num_evict_kb;
  num_promote += o.num_promote;
  num_flush_mode_high += o.num_flush_mode_high;
  num_flush_mode_low += o.num_flush_mode_low;
  num_evict_mode_some += o.num_evict_mode_some;
  num_evict_mode_full += o.num_evict_mode_full;
  num_objects_pinned += o.num_objects_pinned;
  num_legacy_snapsets += o.num_legacy_snapsets;
  num_large_omap_objects += o.num_large_omap_objects;
  num_objects_manifest += o.num_objects_manifest;
  num_omap_bytes += o.num_omap_bytes;
  num_omap_keys += o.num_omap_keys;
  num_objects_repaired += o.num_objects_repaired;
  num_objects_migrated += o.num_objects_migrated;
  num_bytes_migrated += o.num_bytes_migrated;
}

// 从汇总值逐项扣回旧贡献，保留其他来源的统计。
void object_stat_sum_t::sub(const object_stat_sum_t& o)
{
  num_bytes -= o.num_bytes;
  num_objects -= o.num_objects;
  num_object_clones -= o.num_object_clones;
  num_object_copies -= o.num_object_copies;
  num_objects_missing_on_primary -= o.num_objects_missing_on_primary;
  num_objects_missing -= o.num_objects_missing;
  num_objects_degraded -= o.num_objects_degraded;
  num_objects_misplaced -= o.num_objects_misplaced;
  num_rd -= o.num_rd;
  num_rd_kb -= o.num_rd_kb;
  num_wr -= o.num_wr;
  num_wr_kb -= o.num_wr_kb;
  num_objects_unfound -= o.num_objects_unfound;
  num_scrub_errors -= o.num_scrub_errors;
  num_shallow_scrub_errors -= o.num_shallow_scrub_errors;
  num_deep_scrub_errors -= o.num_deep_scrub_errors;
  num_objects_recovered -= o.num_objects_recovered;
  num_bytes_recovered -= o.num_bytes_recovered;
  num_keys_recovered -= o.num_keys_recovered;
  num_objects_dirty -= o.num_objects_dirty;
  num_whiteouts -= o.num_whiteouts;
  num_objects_omap -= o.num_objects_omap;
  num_objects_hit_set_archive -= o.num_objects_hit_set_archive;
  num_bytes_hit_set_archive -= o.num_bytes_hit_set_archive;
  num_flush -= o.num_flush;
  num_flush_kb -= o.num_flush_kb;
  num_evict -= o.num_evict;
  num_evict_kb -= o.num_evict_kb;
  num_promote -= o.num_promote;
  num_flush_mode_high -= o.num_flush_mode_high;
  num_flush_mode_low -= o.num_flush_mode_low;
  num_evict_mode_some -= o.num_evict_mode_some;
  num_evict_mode_full -= o.num_evict_mode_full;
  num_objects_pinned -= o.num_objects_pinned;
  num_legacy_snapsets -= o.num_legacy_snapsets;
  num_large_omap_objects -= o.num_large_omap_objects;
  num_objects_manifest -= o.num_objects_manifest;
  num_omap_bytes -= o.num_omap_bytes;
  num_omap_keys -= o.num_omap_keys;
  num_objects_repaired -= o.num_objects_repaired;
  num_objects_migrated -= o.num_objects_migrated;
  num_bytes_migrated -= o.num_bytes_migrated;
}

// 比较各项统计值，容量相同的两份统计仍可能有不同的读写或恢复进度。
bool operator==(const object_stat_sum_t& l, const object_stat_sum_t& r)
{
  return
    l.num_bytes == r.num_bytes &&
    l.num_objects == r.num_objects &&
    l.num_object_clones == r.num_object_clones &&
    l.num_object_copies == r.num_object_copies &&
    l.num_objects_missing_on_primary == r.num_objects_missing_on_primary &&
    l.num_objects_missing == r.num_objects_missing &&
    l.num_objects_degraded == r.num_objects_degraded &&
    l.num_objects_misplaced == r.num_objects_misplaced &&
    l.num_objects_unfound == r.num_objects_unfound &&
    l.num_rd == r.num_rd &&
    l.num_rd_kb == r.num_rd_kb &&
    l.num_wr == r.num_wr &&
    l.num_wr_kb == r.num_wr_kb &&
    l.num_scrub_errors == r.num_scrub_errors &&
    l.num_shallow_scrub_errors == r.num_shallow_scrub_errors &&
    l.num_deep_scrub_errors == r.num_deep_scrub_errors &&
    l.num_objects_recovered == r.num_objects_recovered &&
    l.num_bytes_recovered == r.num_bytes_recovered &&
    l.num_keys_recovered == r.num_keys_recovered &&
    l.num_objects_dirty == r.num_objects_dirty &&
    l.num_whiteouts == r.num_whiteouts &&
    l.num_objects_omap == r.num_objects_omap &&
    l.num_objects_hit_set_archive == r.num_objects_hit_set_archive &&
    l.num_bytes_hit_set_archive == r.num_bytes_hit_set_archive &&
    l.num_flush == r.num_flush &&
    l.num_flush_kb == r.num_flush_kb &&
    l.num_evict == r.num_evict &&
    l.num_evict_kb == r.num_evict_kb &&
    l.num_promote == r.num_promote &&
    l.num_flush_mode_high == r.num_flush_mode_high &&
    l.num_flush_mode_low == r.num_flush_mode_low &&
    l.num_evict_mode_some == r.num_evict_mode_some &&
    l.num_evict_mode_full == r.num_evict_mode_full &&
    l.num_objects_pinned == r.num_objects_pinned &&
    l.num_legacy_snapsets == r.num_legacy_snapsets &&
    l.num_large_omap_objects == r.num_large_omap_objects &&
    l.num_objects_manifest == r.num_objects_manifest &&
    l.num_omap_bytes == r.num_omap_bytes &&
    l.num_omap_keys == r.num_omap_keys &&
    l.num_objects_repaired == r.num_objects_repaired &&
    l.num_objects_migrated == r.num_objects_migrated &&
    l.num_bytes_migrated == r.num_bytes_migrated;
}

// -- object_stat_collection_t --

void object_stat_collection_t::dump(Formatter *f) const
{
  f->open_object_section("stat_sum");
  sum.dump(f);
  f->close_section();
}

// 保留汇总统计并用空容器占据历史分类统计的位置。
void object_stat_collection_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(2, 2, bl);
  encode(sum, bl);
  encode((__u32)0, bl);
  ENCODE_FINISH(bl);
}

// 旧分类表仍须完整消费，当前结果仅保留总计。
void object_stat_collection_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  decode(sum, bl);
  {
    map<string,object_stat_sum_t> cat_sum;
    decode(cat_sum, bl);
  }
  DECODE_FINISH(bl);
}

list<object_stat_collection_t> object_stat_collection_t::generate_test_instances()
{
  list<object_stat_collection_t> o;

  object_stat_collection_t a;
  o.push_back(object_stat_collection_t(a));
  for (auto& p : object_stat_sum_t::generate_test_instances()) {
    a.add(p);
    o.push_back(object_stat_collection_t(a));
  }

  return o;
}


// -- pg_stat_t --

// primary 为真时只匹配当前主 OSD，即使其他成员在 acting 中也返回假。
bool pg_stat_t::is_acting_osd(int32_t osd, bool primary) const
{
  if (primary && osd == acting_primary) {
    return true;
  } else if (!primary) {
    // 未限定主 OSD 时遍历整个 acting 列表，主 OSD 也可命中。
    for(auto it = acting.cbegin(); it != acting.cend(); ++it)
    {
      if (*it == osd)
        return true;
    }
  }
  return false;
}

void pg_stat_t::dump(Formatter *f) const
{
  f->dump_stream("version") << version;
  f->dump_unsigned("reported_seq", reported_seq);
  f->dump_unsigned("reported_epoch", reported_epoch);
  f->dump_string("state", pg_state_string(state));
  f->dump_stream("last_fresh") << last_fresh;
  f->dump_stream("last_change") << last_change;
  f->dump_stream("last_active") << last_active;
  f->dump_stream("last_peered") << last_peered;
  f->dump_stream("last_clean") << last_clean;
  f->dump_stream("last_degraded") << last_degraded;
  f->dump_stream("last_became_active") << last_became_active;
  f->dump_stream("last_became_peered") << last_became_peered;
  f->dump_stream("last_unstale") << last_unstale;
  f->dump_stream("last_undegraded") << last_undegraded;
  f->dump_stream("last_fullsized") << last_fullsized;
  f->dump_unsigned("mapping_epoch", mapping_epoch);
  f->dump_stream("log_start") << log_start;
  f->dump_stream("ondisk_log_start") << ondisk_log_start;
  f->dump_unsigned("created", created);
  f->dump_unsigned("last_epoch_clean", last_epoch_clean);
  f->dump_stream("parent") << parent;
  f->dump_unsigned("parent_split_bits", parent_split_bits);
  f->dump_stream("last_scrub") << last_scrub;
  f->dump_stream("last_scrub_stamp") << last_scrub_stamp;
  f->dump_stream("last_deep_scrub") << last_deep_scrub;
  f->dump_stream("last_deep_scrub_stamp") << last_deep_scrub_stamp;
  f->dump_stream("last_clean_scrub_stamp") << last_clean_scrub_stamp;
  f->dump_int("objects_scrubbed", objects_scrubbed);
  f->dump_int("log_size", log_size);
  f->dump_int("log_dups_size", log_dups_size);
  f->dump_int("ondisk_log_size", ondisk_log_size);
  f->dump_bool("stats_invalid", stats_invalid);
  f->dump_bool("dirty_stats_invalid", dirty_stats_invalid);
  f->dump_bool("omap_stats_invalid", omap_stats_invalid);
  f->dump_bool("hitset_stats_invalid", hitset_stats_invalid);
  f->dump_bool("hitset_bytes_stats_invalid", hitset_bytes_stats_invalid);
  f->dump_bool("pin_stats_invalid", pin_stats_invalid);
  f->dump_bool("manifest_stats_invalid", manifest_stats_invalid);
  f->dump_unsigned("snaptrimq_len", snaptrimq_len);
  f->dump_int("last_scrub_duration", last_scrub_duration);
  f->dump_string("scrub_schedule", dump_scrub_schedule());
  f->dump_float("scrub_duration", scrub_duration);
  f->dump_int("objects_trimmed", objects_trimmed);
  f->dump_float("snaptrim_duration", snaptrim_duration);
  stats.dump(f);
  f->open_array_section("up");
  for (auto p = up.cbegin(); p != up.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->open_array_section("acting");
  for (auto p = acting.cbegin(); p != acting.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->open_array_section("avail_no_missing");
  for (auto p = avail_no_missing.cbegin(); p != avail_no_missing.cend(); ++p)
    f->dump_stream("shard") << *p;
  f->close_section();
  f->open_array_section("object_location_counts");
  for (auto p = object_location_counts.cbegin(); p != object_location_counts.cend(); ++p) {
    f->open_object_section("entry");
    f->dump_stream("shards") << p->first;
    f->dump_int("objects", p->second);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("blocked_by");
  for (auto p = blocked_by.cbegin(); p != blocked_by.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->dump_int("up_primary", up_primary);
  f->dump_int("acting_primary", acting_primary);
  f->open_array_section("purged_snaps");
  for (auto i = purged_snaps.begin(); i != purged_snaps.end(); ++i) {
    f->open_object_section("interval");
    f->dump_stream("start") << i.get_start();
    f->dump_stream("length") << i.get_len();
    f->close_section();
  }
  f->close_section();
}

void pg_stat_t::dump_brief(Formatter *f) const
{
  f->dump_string("state", pg_state_string(state));
  f->open_array_section("up");
  for (auto p = up.cbegin(); p != up.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->open_array_section("acting");
  for (auto p = acting.cbegin(); p != acting.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->dump_int("up_primary", up_primary);
  f->dump_int("acting_primary", acting_primary);
}

std::string pg_stat_t::dump_scrub_schedule() const
{
  if (scrub_sched_status.m_is_active) {
    // are we blocked (in fact, stuck) on some locked object?
    if (scrub_sched_status.m_sched_status == pg_scrub_sched_status_t::blocked) {
      return fmt::format(
	"Blocked! locked objects (for {}s)",
	scrub_sched_status.m_duration_seconds);
    } else if (scrub_sched_status.m_num_to_reserve != 0) {
      // we are waiting for some replicas to respond
      return fmt::format(
        "Reserving. Waiting {}s for OSD.{} ({}/{})",
        scrub_sched_status.m_duration_seconds,
        scrub_sched_status.m_osd_to_respond,
        scrub_sched_status.m_ordinal_of_requested_replica,
        scrub_sched_status.m_num_to_reserve);
    } else {
      return fmt::format(
	"{}scrubbing for {}s",
	((scrub_sched_status.m_is_deep == scrub_level_t::deep) ? "deep " : ""),
	scrub_sched_status.m_duration_seconds);
    }
  }
  switch (scrub_sched_status.m_sched_status) {
    case pg_scrub_sched_status_t::unknown:
      // no reported scrub schedule yet
      return "--"s;
    case pg_scrub_sched_status_t::not_queued:
      return "no scrub is scheduled"s;
    case pg_scrub_sched_status_t::scheduled:
      return fmt::format(
        "{} {}scrub scheduled @ {}",
        (scrub_sched_status.m_is_periodic ? "periodic" : "user requested"),
        ((scrub_sched_status.m_is_deep == scrub_level_t::deep) ? "deep " : ""),
        scrub_sched_status.m_scheduled_at);
    case pg_scrub_sched_status_t::queued:
      return fmt::format(
        "queued for {}scrub",
        (scrub_sched_status.m_is_deep == scrub_level_t::deep) ? "deep " : "");
    default:
      // a bug!
      return "SCRUB STATE MISMATCH!"s;
  }
}

// 巡检调度比较还包括正在等待的副本及预留进度。
bool operator==(const pg_scrubbing_status_t& l, const pg_scrubbing_status_t& r)
{
  return
    l.m_sched_status == r.m_sched_status &&
    l.m_scheduled_at == r.m_scheduled_at &&
    l.m_duration_seconds == r.m_duration_seconds &&
    l.m_is_active == r.m_is_active &&
    l.m_is_deep == r.m_is_deep &&
    l.m_is_periodic == r.m_is_periodic &&
    l.m_osd_to_respond == r.m_osd_to_respond &&
    l.m_ordinal_of_requested_replica == r.m_ordinal_of_requested_replica &&
    l.m_num_to_reserve == r.m_num_to_reserve;
}

// 按兼容布局保存 PG 上报版本、状态、成员和统计有效性。
void pg_stat_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(31, 22, bl);
  // PG 内容版本和统计上报序号分别推进，需同时保留上报时期。
  encode(version, bl);
  encode(reported_seq, bl);
  encode(reported_epoch, bl);
  // 旧位置只放低三十二位，扩展状态另存以保持后续字段对齐。
  encode((__u32)state, bl);   // for older peers
  // 内存日志和磁盘日志的起始版本分别保存。
  encode(log_start, bl);
  encode(ondisk_log_start, bl);
  encode(created, bl);
  encode(last_epoch_clean, bl);
  encode(parent, bl);
  encode(parent_split_bits, bl);
  encode(last_scrub, bl);
  encode(last_scrub_stamp, bl);
  encode(stats, bl);
  encode(log_size, bl);
  encode(ondisk_log_size, bl);
  // 映射选出的成员与实际提供服务的成员在迁移期间可能不同。
  encode(up, bl);
  encode(acting, bl);
  encode(last_fresh, bl);
  encode(last_change, bl);
  encode(last_active, bl);
  encode(last_clean, bl);
  encode(last_unstale, bl);
  encode(mapping_epoch, bl);
  encode(last_deep_scrub, bl);
  encode(last_deep_scrub_stamp, bl);
  encode(stats_invalid, bl);
  encode(last_clean_scrub_stamp, bl);
  encode(last_became_active, bl);
  encode(dirty_stats_invalid, bl);
  // 两套成员的主副本也要分开记录，不能依靠列表首项推断。
  encode(up_primary, bl);
  encode(acting_primary, bl);
  encode(omap_stats_invalid, bl);
  encode(hitset_stats_invalid, bl);
  encode(blocked_by, bl);
  encode(last_undegraded, bl);
  encode(last_fullsized, bl);
  encode(hitset_bytes_stats_invalid, bl);
  encode(last_peered, bl);
  encode(last_became_peered, bl);
  encode(pin_stats_invalid, bl);
  encode(snaptrimq_len, bl);
  // 将高位单独写出，供支持扩展状态的读端合并。
  __u32 top_state = (state >> 32);
  encode(top_state, bl);
  encode(purged_snaps, bl);
  encode(manifest_stats_invalid, bl);
  encode(avail_no_missing, bl);
  encode(object_location_counts, bl);
  encode(last_scrub_duration, bl);
  encode(scrub_sched_status.m_scheduled_at, bl);
  encode(scrub_sched_status.m_duration_seconds, bl);
  encode((__u16)scrub_sched_status.m_sched_status, bl);
  encode(scrub_sched_status.m_is_active, bl);
  encode((scrub_sched_status.m_is_deep==scrub_level_t::deep), bl);
  encode(scrub_sched_status.m_is_periodic, bl);
  encode(objects_scrubbed, bl);
  encode(scrub_duration, bl);
  encode(objects_trimmed, bl);
  encode(snaptrim_duration, bl);
  encode(log_dups_size, bl);
  encode(scrub_sched_status.m_osd_to_respond, bl);
  encode(scrub_sched_status.m_ordinal_of_requested_replica, bl);
  encode(scrub_sched_status.m_num_to_reserve, bl);
  encode(last_degraded, bl);

  ENCODE_FINISH(bl);
}

// 分版本还原 PG 状态及各项统计能否使用的标志。
void pg_stat_t::decode(ceph::buffer::list::const_iterator &bl)
{
  bool tmp;
  uint32_t old_state;
  DECODE_START(31, bl);
  decode(version, bl);
  decode(reported_seq, bl);
  decode(reported_epoch, bl);
  decode(old_state, bl);
  decode(log_start, bl);
  decode(ondisk_log_start, bl);
  decode(created, bl);
  decode(last_epoch_clean, bl);
  decode(parent, bl);
  decode(parent_split_bits, bl);
  decode(last_scrub, bl);
  decode(last_scrub_stamp, bl);
  decode(stats, bl);
  decode(log_size, bl);
  decode(ondisk_log_size, bl);
  decode(up, bl);
  decode(acting, bl);
  decode(last_fresh, bl);
  decode(last_change, bl);
  decode(last_active, bl);
  decode(last_clean, bl);
  decode(last_unstale, bl);
  decode(mapping_epoch, bl);
  decode(last_deep_scrub, bl);
  decode(last_deep_scrub_stamp, bl);
  decode(tmp, bl);
  stats_invalid = tmp;
  decode(last_clean_scrub_stamp, bl);
  decode(last_became_active, bl);
  decode(tmp, bl);
  dirty_stats_invalid = tmp;
  decode(up_primary, bl);
  decode(acting_primary, bl);
  decode(tmp, bl);
  omap_stats_invalid = tmp;
  decode(tmp, bl);
  hitset_stats_invalid = tmp;
  decode(blocked_by, bl);
  decode(last_undegraded, bl);
  decode(last_fullsized, bl);
  decode(tmp, bl);
  hitset_bytes_stats_invalid = tmp;
  decode(last_peered, bl);
  decode(last_became_peered, bl);
  decode(tmp, bl);
  pin_stats_invalid = tmp;
  // 快照清理队列长度从第二十三版开始提供。
  if (struct_v >= 23) {
    decode(snaptrimq_len, bl);
    // 扩展状态需先将高半部提升到六十四位再拼接。
    if (struct_v >= 24) {
      __u32 top_state;
      decode(top_state, bl);
      state = (uint64_t)old_state | ((uint64_t)top_state << 32);
      decode(purged_snaps, bl);
    } else {
      state = old_state;
    }
    // 缺失清单统计有效性标记时保守地判为无效。
    if (struct_v >= 25) {
      decode(tmp, bl);
      manifest_stats_invalid = tmp;
    } else {
      manifest_stats_invalid = true;
    }
    // 可用性和对象位置计数随第二十六版加入。
    if (struct_v >= 26) {
      decode(avail_no_missing, bl);
      decode(object_location_counts, bl);
    }
    // 调度状态按固定宽度读入，深浅巡检由布尔值转换为枚举。
    if (struct_v >= 27) {
      decode(last_scrub_duration, bl);
      decode(scrub_sched_status.m_scheduled_at, bl);
      decode(scrub_sched_status.m_duration_seconds, bl);
      __u16 scrub_sched_as_u16;
      decode(scrub_sched_as_u16, bl);
      scrub_sched_status.m_sched_status = (pg_scrub_sched_status_t)(scrub_sched_as_u16);
      decode(tmp, bl);
      scrub_sched_status.m_is_active = tmp;
      decode(tmp, bl);
      scrub_sched_status.m_is_deep = tmp ? scrub_level_t::deep : scrub_level_t::shallow;
      decode(tmp, bl);
      scrub_sched_status.m_is_periodic = tmp;
      decode(objects_scrubbed, bl);
    }
    if (struct_v >= 28) {
      decode(scrub_duration, bl);
      decode(objects_trimmed, bl);
      decode(snaptrim_duration, bl);
    }
    // 去重记录数量单独统计，不能从普通日志长度推断。
    if (struct_v >= 29) {
      decode(log_dups_size, bl);
    }
    // 旧版本没有副本预留进度，待预留数量置零。
    if (struct_v >= 30) {
      uint16_t osd_to_respond;
      decode(osd_to_respond, bl);
      scrub_sched_status.m_osd_to_respond = osd_to_respond;
      uint8_t tmp8;
      decode(tmp8, bl);
      scrub_sched_status.m_ordinal_of_requested_replica = tmp8;
      decode(tmp8, bl);
      scrub_sched_status.m_num_to_reserve = tmp8;
    } else {
      scrub_sched_status.m_num_to_reserve = 0;
    }
    // 缺少最近降级时间时用最近干净时间代替。
    if (struct_v >= 31) {
      decode(last_degraded, bl);
    } else {
      last_degraded = last_clean;
    }
  }
  DECODE_FINISH(bl);
}

list<pg_stat_t> pg_stat_t::generate_test_instances()
{
  list<pg_stat_t> o;

  pg_stat_t a;
  o.push_back(pg_stat_t(a));

  a.version = eversion_t(1, 3);
  a.reported_epoch = 1;
  a.reported_seq = 2;
  a.state = 123;
  a.mapping_epoch = 998;
  a.last_fresh = utime_t(1002, 1);
  a.last_change = utime_t(1002, 2);
  a.last_active = utime_t(1002, 3);
  a.last_clean = utime_t(1002, 4);
  a.last_unstale = utime_t(1002, 5);
  a.last_undegraded = utime_t(1002, 7);
  a.last_fullsized = utime_t(1002, 8);
  a.last_degraded = utime_t(1002, 9);
  a.log_start = eversion_t(1, 4);
  a.ondisk_log_start = eversion_t(1, 5);
  a.created = 6;
  a.last_epoch_clean = 7;
  a.parent = pg_t(1, 2);
  a.parent_split_bits = 12;
  a.last_scrub = eversion_t(9, 10);
  a.last_scrub_stamp = utime_t(11, 12);
  a.last_deep_scrub = eversion_t(13, 14);
  a.last_deep_scrub_stamp = utime_t(15, 16);
  a.last_clean_scrub_stamp = utime_t(17, 18);
  a.last_scrub_duration = 3617;
  a.scrub_duration = 0.003;
  a.snaptrimq_len = 1048576;
  a.objects_scrubbed = 0;
  a.objects_trimmed = 0;
  a.snaptrim_duration = 0.123;
  list<object_stat_collection_t> l = object_stat_collection_t::generate_test_instances();
  a.stats = l.back();
  a.log_size = 99;
  a.ondisk_log_size = 88;
  a.up.push_back(123);
  a.up_primary = 123;
  a.acting.push_back(456);
  a.avail_no_missing.push_back(pg_shard_t(456, shard_id_t::NO_SHARD));
  set<pg_shard_t> sset = { pg_shard_t(0), pg_shard_t(1) };
  a.object_location_counts.insert(make_pair(sset, 10));
  sset.insert(pg_shard_t(2));
  a.object_location_counts.insert(make_pair(sset, 5));
  a.acting_primary = 456;
  o.push_back(pg_stat_t(a));

  a.up.push_back(124);
  a.up_primary = 124;
  a.acting.push_back(124);
  a.acting_primary = 124;
  a.blocked_by.push_back(155);
  a.blocked_by.push_back(156);
  a.last_degraded = utime_t(1005, 1);
  o.push_back(pg_stat_t(a));

  return o;
}

// 比较 PG 上报快照时同时考虑版本、状态变迁与统计内容。
bool operator==(const pg_stat_t& l, const pg_stat_t& r)
{
  return
    l.version == r.version &&
    l.reported_seq == r.reported_seq &&
    l.reported_epoch == r.reported_epoch &&
    l.state == r.state &&
    l.last_fresh == r.last_fresh &&
    l.last_change == r.last_change &&
    l.last_active == r.last_active &&
    l.last_peered == r.last_peered &&
    l.last_clean == r.last_clean &&
    l.last_unstale == r.last_unstale &&
    l.last_undegraded == r.last_undegraded &&
    l.last_fullsized == r.last_fullsized &&
    l.log_start == r.log_start &&
    l.ondisk_log_start == r.ondisk_log_start &&
    l.created == r.created &&
    l.last_epoch_clean == r.last_epoch_clean &&
    l.parent == r.parent &&
    l.parent_split_bits == r.parent_split_bits &&
    l.last_scrub == r.last_scrub &&
    l.last_deep_scrub == r.last_deep_scrub &&
    l.last_scrub_stamp == r.last_scrub_stamp &&
    l.last_deep_scrub_stamp == r.last_deep_scrub_stamp &&
    l.last_clean_scrub_stamp == r.last_clean_scrub_stamp &&
    l.stats == r.stats &&
    l.stats_invalid == r.stats_invalid &&
    l.log_size == r.log_size &&
    l.log_dups_size == r.log_dups_size &&
    l.ondisk_log_size == r.ondisk_log_size &&
    l.up == r.up &&
    l.acting == r.acting &&
    l.avail_no_missing == r.avail_no_missing &&
    l.object_location_counts == r.object_location_counts &&
    l.mapping_epoch == r.mapping_epoch &&
    l.blocked_by == r.blocked_by &&
    l.last_became_active == r.last_became_active &&
    l.last_became_peered == r.last_became_peered &&
    l.dirty_stats_invalid == r.dirty_stats_invalid &&
    l.omap_stats_invalid == r.omap_stats_invalid &&
    l.hitset_stats_invalid == r.hitset_stats_invalid &&
    l.hitset_bytes_stats_invalid == r.hitset_bytes_stats_invalid &&
    l.up_primary == r.up_primary &&
    l.acting_primary == r.acting_primary &&
    l.pin_stats_invalid == r.pin_stats_invalid &&
    l.manifest_stats_invalid == r.manifest_stats_invalid &&
    l.purged_snaps == r.purged_snaps &&
    l.snaptrimq_len == r.snaptrimq_len &&
    l.last_scrub_duration == r.last_scrub_duration &&
    l.scrub_sched_status == r.scrub_sched_status &&
    l.objects_scrubbed == r.objects_scrubbed &&
    l.scrub_duration == r.scrub_duration &&
    l.objects_trimmed == r.objects_trimmed &&
    l.snaptrim_duration == r.snaptrim_duration &&
    l.last_degraded == r.last_degraded;
}

// -- store_statfs_t --

// 比较存储用量时区分逻辑数据、压缩后分配和内部元数据。
bool store_statfs_t::operator==(const store_statfs_t& other) const
{
  return total == other.total
    && available == other.available
    && allocated == other.allocated
    && internally_reserved == other.internally_reserved
    && data_stored == other.data_stored
    && data_compressed == other.data_compressed
    && data_compressed_allocated == other.data_compressed_allocated
    && data_compressed_original == other.data_compressed_original
    && omap_allocated == other.omap_allocated
    && internal_metadata == other.internal_metadata;
}

void store_statfs_t::dump(Formatter *f) const
{
  f->dump_int("total", total);
  f->dump_int("available", available);
  f->dump_int("internally_reserved", internally_reserved);
  f->dump_int("allocated", allocated);
  f->dump_int("data_stored", data_stored);
  f->dump_int("data_compressed", data_compressed);
  f->dump_int("data_compressed_allocated", data_compressed_allocated);
  f->dump_int("data_compressed_original", data_compressed_original);
  f->dump_int("omap_allocated", omap_allocated);
  f->dump_int("internal_metadata", internal_metadata);
}

ostream& operator<<(ostream& out, const store_statfs_t &s)
{
  out << std::hex
      << "store_statfs(0x" << s.available
      << "/0x"  << s.internally_reserved
      << "/0x"  << s.total
      << ", data 0x" << s.data_stored
      << "/0x"  << s.allocated
      << ", compress 0x" << s.data_compressed
      << "/0x"  << s.data_compressed_allocated
      << "/0x"  << s.data_compressed_original
      << ", omap 0x" << s.omap_allocated
      << ", meta 0x" << s.internal_metadata
      << std::dec
      << ")";
  return out;
}

list<store_statfs_t> store_statfs_t::generate_test_instances()
{
  list<store_statfs_t> o;
  store_statfs_t a;
  o.push_back(store_statfs_t(a));
  a.total = 234;
  a.available = 123;
  a.internally_reserved = 33;
  a.allocated = 32;
  a.data_stored = 44;
  a.data_compressed = 21;
  a.data_compressed_allocated = 12;
  a.data_compressed_original = 13;
  a.omap_allocated = 14;
  a.internal_metadata = 15;
  o.push_back(store_statfs_t(a));
  return o;
}

// -- pool_stat_t --

void pool_stat_t::dump(Formatter *f) const
{
  stats.dump(f);
  f->open_object_section("store_stats");
  store_stats.dump(f);
  f->close_section();
  f->dump_int("log_size", log_size);
  f->dump_int("ondisk_log_size", ondisk_log_size);
  f->dump_int("up", up);
  f->dump_int("acting", acting);
  f->dump_int("num_store_stats", num_store_stats);
}

// 依据 OSD 编码能力选择池汇总统计的外层格式。
void pool_stat_t::encode(ceph::buffer::list &bl, uint64_t features) const
{
  using ceph::encode;
  // 旧端只接收对象统计和日志长度。
  if ((features & CEPH_FEATURE_OSDENC) == 0) {
    __u8 v = 4;
    encode(v, bl);
    encode(stats, bl);
    encode(log_size, bl);
    encode(ondisk_log_size, bl);
    return;
  }

  ENCODE_START(7, 5, bl);
  encode(stats, bl);
  encode(log_size, bl);
  encode(ondisk_log_size, bl);
  encode(up, bl);
  encode(acting, bl);
  encode(store_stats, bl);
  encode(num_store_stats, bl);
  ENCODE_FINISH(bl);
}

// 把早期平铺计数和后续聚合结构还原到同一份池统计。
void pool_stat_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(7, 5, 5, bl);
  if (struct_v >= 4) {
    decode(stats, bl);
    decode(log_size, bl);
    decode(ondisk_log_size, bl);
    // 缺少成员数量的旧样本将映射和服务计数都置零。
    if (struct_v >= 6) {
      decode(up, bl);
      decode(acting, bl);
    } else {
      up = 0;
      acting = 0;
    }
    // 没有存储统计时同时清空汇总量和来源数。
    if (struct_v >= 7) {
      decode(store_stats, bl);
      decode(num_store_stats, bl);
    } else {
      store_stats.reset();
      num_store_stats = 0;
    }

  } else {
    // 早期格式直接读字节数并消费多余的 KiB 槽位。
    decode(stats.sum.num_bytes, bl);
    uint64_t num_kb;
    decode(num_kb, bl);
    decode(stats.sum.num_objects, bl);
    decode(stats.sum.num_object_clones, bl);
    decode(stats.sum.num_object_copies, bl);
    decode(stats.sum.num_objects_missing_on_primary, bl);
    decode(stats.sum.num_objects_degraded, bl);
    decode(log_size, bl);
    decode(ondisk_log_size, bl);
    // 第二版才有读写次数与流量，第三版才记录未找到的对象。
    if (struct_v >= 2) {
      decode(stats.sum.num_rd, bl);
      decode(stats.sum.num_rd_kb, bl);
      decode(stats.sum.num_wr, bl);
      decode(stats.sum.num_wr_kb, bl);
    }
    if (struct_v >= 3) {
      decode(stats.sum.num_objects_unfound, bl);
    }
  }
  DECODE_FINISH(bl);
}

list<pool_stat_t> pool_stat_t::generate_test_instances()
{
  list<pool_stat_t> o;

  pool_stat_t a;
  o.push_back(pool_stat_t(a));

  list<object_stat_collection_t> l = object_stat_collection_t::generate_test_instances();
  list<store_statfs_t> ll = store_statfs_t::generate_test_instances();
  a.stats = l.back();
  a.store_stats = ll.back();
  a.log_size = 123;
  a.ondisk_log_size = 456;
  a.acting = 3;
  a.up = 4;
  a.num_store_stats = 1;
  o.push_back(pool_stat_t(a));
  return o;
}


// -- pg_history_t --

// 保存决定对等回溯范围的历史时期及重建时间信息。
void pg_history_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(11, 4, bl);
  encode(epoch_created, bl);
  encode(last_epoch_started, bl);
  encode(last_epoch_clean, bl);
  encode(last_epoch_split, bl);
  // 区间、映射成员和主副本各自的稳定起点可能不同。
  encode(same_interval_since, bl);
  encode(same_up_since, bl);
  encode(same_primary_since, bl);
  encode(last_scrub, bl);
  encode(last_scrub_stamp, bl);
  encode(last_deep_scrub, bl);
  encode(last_deep_scrub_stamp, bl);
  encode(last_clean_scrub_stamp, bl);
  encode(last_epoch_marked_full, bl);
  // 区间起点与区间内发生启动或恢复干净的具体时期分开保存。
  encode(last_interval_started, bl);
  encode(last_interval_clean, bl);
  encode(epoch_pool_created, bl);
  // 持久化先前可读时间上界，为后续对等判断旧租约提供依据。
  encode(prior_readable_until_ub, bl);
  encode(last_degraded, bl);
  encode(last_clean, bl);
  encode(vuln_window_reported, bl);
  encode(last_rebuild_active_start, bl);
  encode(rebuild_span_reported, bl);
  encode(rebuild_active_accum, bl);
  ENCODE_FINISH(bl);
}

// 还原 PG 的历史边界，旧版缺失的时期只能由已有记录估计。
void pg_history_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(11, 4, 4, bl);
  decode(epoch_created, bl);
  decode(last_epoch_started, bl);
  // 早期格式借用最近启动时期，不能据此证明当时已干净。
  if (struct_v >= 3)
    decode(last_epoch_clean, bl);
  else
    last_epoch_clean = last_epoch_started;  // careful, it's a lie!
  decode(last_epoch_split, bl);
  decode(same_interval_since, bl);
  decode(same_up_since, bl);
  decode(same_primary_since, bl);
  if (struct_v >= 2) {
    decode(last_scrub, bl);
    decode(last_scrub_stamp, bl);
  }
  if (struct_v >= 5) {
    decode(last_deep_scrub, bl);
    decode(last_deep_scrub_stamp, bl);
  }
  if (struct_v >= 6) {
    decode(last_clean_scrub_stamp, bl);
  }
  if (struct_v >= 7) {
    decode(last_epoch_marked_full, bl);
  }
  // 缺少区间起点时分别估算最近启动和干净事件所属的区间。
  if (struct_v >= 8) {
    decode(last_interval_started, bl);
    decode(last_interval_clean, bl);
  } else {
    // 事件位于当前区间时可确定起点，否则仅保留事件本身的时期。
    if (last_epoch_started >= same_interval_since) {
      last_interval_started = same_interval_since;
    } else {
      last_interval_started = last_epoch_started; // best guess
    }
    if (last_epoch_clean >= same_interval_since) {
      last_interval_clean = same_interval_since;
    } else {
      last_interval_clean = last_epoch_clean; // best guess
    }
  }
  // 旧记录以 PG 创建时期代替池创建时期。
  if (struct_v >= 9) {
    decode(epoch_pool_created, bl);
  } else {
    epoch_pool_created = epoch_created;
  }
  // 第十版开始显式记录先前可读时间上界。
  if (struct_v >= 10) {
    decode(prior_readable_until_ub, bl);
  }
  // 旧记录缺少重建计时基线时将对应时间和累计量一并清零。
  if (struct_v >= 11) {
    decode(last_degraded, bl);
    decode(last_clean, bl);
    decode(vuln_window_reported, bl);
    decode(last_rebuild_active_start, bl);
    decode(rebuild_span_reported, bl);
    decode(rebuild_active_accum, bl);
  } else {
    // Pre-v11 wire format: default to "no window open, nothing pending"
    // rather than an old peer's or a rolling upgrade's stale/uninitialized
    // values, so decoding an old-format instance never retroactively
    // discovers/records a pre-upgrade window.
    last_clean = utime_t();
    last_degraded = last_clean;
    vuln_window_reported = last_degraded;
    rebuild_span_reported = utime_t();
    last_rebuild_active_start = rebuild_span_reported;
    rebuild_active_accum = utime_t();
  }
  DECODE_FINISH(bl);
}

void pg_history_t::dump(Formatter *f) const
{
  f->dump_int("epoch_created", epoch_created);
  f->dump_int("epoch_pool_created", epoch_pool_created);
  f->dump_int("last_epoch_started", last_epoch_started);
  f->dump_int("last_interval_started", last_interval_started);
  f->dump_int("last_epoch_clean", last_epoch_clean);
  f->dump_int("last_interval_clean", last_interval_clean);
  f->dump_int("last_epoch_split", last_epoch_split);
  f->dump_int("last_epoch_marked_full", last_epoch_marked_full);
  f->dump_int("same_up_since", same_up_since);
  f->dump_int("same_interval_since", same_interval_since);
  f->dump_int("same_primary_since", same_primary_since);
  f->dump_stream("last_scrub") << last_scrub;
  f->dump_stream("last_scrub_stamp") << last_scrub_stamp;
  f->dump_stream("last_deep_scrub") << last_deep_scrub;
  f->dump_stream("last_deep_scrub_stamp") << last_deep_scrub_stamp;
  f->dump_stream("last_clean_scrub_stamp") << last_clean_scrub_stamp;
  f->dump_float(
    "prior_readable_until_ub",
    std::chrono::duration<double>(prior_readable_until_ub).count());
  f->dump_stream("last_degraded") << last_degraded;
  f->dump_stream("last_clean") << last_clean;
  f->dump_stream("vuln_window_reported") << vuln_window_reported;
  f->dump_stream("last_rebuild_active_start") << last_rebuild_active_start;
  f->dump_stream("rebuild_span_reported") << rebuild_span_reported;
  f->dump_stream("rebuild_active_accum") << rebuild_active_accum;
}

list<pg_history_t> pg_history_t::generate_test_instances()
{
  list<pg_history_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().epoch_created = 1;
  o.back().epoch_pool_created = 1;
  o.back().last_epoch_started = 2;
  o.back().last_interval_started = 2;
  o.back().last_epoch_clean = 3;
  o.back().last_interval_clean = 2;
  o.back().last_epoch_split = 4;
  o.back().prior_readable_until_ub = make_timespan(3.1415);
  o.back().same_up_since = 5;
  o.back().same_interval_since = 6;
  o.back().same_primary_since = 7;
  o.back().last_scrub = eversion_t(8, 9);
  o.back().last_scrub_stamp = utime_t(10, 11);
  o.back().last_deep_scrub = eversion_t(12, 13);
  o.back().last_deep_scrub_stamp = utime_t(14, 15);
  o.back().last_clean_scrub_stamp = utime_t(16, 17);
  o.back().last_epoch_marked_full = 18;
  o.back().last_degraded = utime_t(19, 20);
  o.back().last_clean = utime_t(21, 22);
  o.back().vuln_window_reported = utime_t(21, 22);
  o.back().last_rebuild_active_start = utime_t(23, 24);
  o.back().rebuild_span_reported = utime_t(25, 26);
  o.back().rebuild_active_accum = utime_t(0, 27);
  return o;
}

std::ostream& operator<<(std::ostream& out, const pg_history_t& h) {
  out << "ec=" << h.epoch_created << "/" << h.epoch_pool_created
      << " lis/c=" << h.last_interval_started
      << "/" << h.last_interval_clean
      << " les/c/f=" << h.last_epoch_started << "/" << h.last_epoch_clean
      << "/" << h.last_epoch_marked_full
      << " sis=" << h.same_interval_since;
  if (h.prior_readable_until_ub != ceph::timespan::zero()) {
    out << " pruub=" << h.prior_readable_until_ub;
  }
  return out;
}

// -- pg_info_t --

// 将 PG 的日志范围、恢复进度和用户可见版本写入完整信息。
void pg_info_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(34, 26, bl);
  encode(pgid.pgid, bl);
  // 最新更新与已经完整恢复的版本可能不同，日志尾界另存。
  encode(last_update, bl);
  encode(last_complete, bl);
  encode(log_tail, bl);
  encode(hobject_t(), bl);  // old (nibblewise) last_backfill
  encode(stats, bl);
  history.encode(bl);
  encode(purged_snaps, bl);
  encode(last_epoch_started, bl);
  // 保留用户版本，不能用内部日志版本直接替代。
  encode(last_user_version, bl);
  encode(hit_set, bl);
  encode(pgid.shard, bl);
  // 真实回填边界位于分片号之后，前面仅保留旧排序的占位。
  encode(last_backfill, bl);
  encode(true, bl); // was last_backfill_bitwise
  encode(last_interval_started, bl);
  encode(partial_writes_last_complete, bl);
  encode(partial_writes_last_complete_epoch, bl);
  ENCODE_FINISH(bl);
}

// 按完整信息布局还原 PG 标识、日志边界和回填位置。
void pg_info_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(34, bl);
  decode(pgid.pgid, bl);
  decode(last_update, bl);
  decode(last_complete, bl);
  decode(log_tail, bl);
  {
    // 消费旧排序的占位对象，实际回填游标稍后读取。
    hobject_t old_last_backfill;
    decode(old_last_backfill, bl);
  }
  decode(stats, bl);
  history.decode(bl);
  decode(purged_snaps, bl);
  decode(last_epoch_started, bl);
  decode(last_user_version, bl);
  decode(hit_set, bl);
  // PG 的分片号与前面读取的逻辑 PG 合成完整身份。
  decode(pgid.shard, bl);
  decode(last_backfill, bl);
  {
    bool last_backfill_bitwise;
    // 旧排序标志仅用于消费历史布局，不改变已读回填位置。
    decode(last_backfill_bitwise, bl);
    // note: we may see a false value here since the default value for
    // the member was false, so it often didn't get set to true until
    // peering progressed.
  }
  // 缺少区间起始记录时用最近启动时期近似。
  if (struct_v >= 32) {
    decode(last_interval_started, bl);
  } else {
    last_interval_started = last_epoch_started;
  }
  // 部分写完成位置及其对应时期分两版加入。
  if (struct_v >= 33) {
    decode(partial_writes_last_complete, bl);
  }
  if (struct_v >= 34) {
    decode(partial_writes_last_complete_epoch, bl);
  }
  DECODE_FINISH(bl);
}

std::ostream& operator<<(std::ostream& out, const pg_info_t& pgi) 
{
  out << pgi.pgid << "(";
  if (pgi.dne())
    out << " DNE";
  if (pgi.is_empty())
    out << " empty";
  else {
    out << " v " << pgi.last_update;
    if (pgi.last_complete != pgi.last_update)
      out << " lc " << pgi.last_complete;
    out << " (" << pgi.log_tail << "," << pgi.last_update << "]";
  }
  if (pgi.is_incomplete())
    out << " lb " << pgi.last_backfill;
  //out << " c " << pgi.epoch_created;
  out << " local-lis/les=" << pgi.last_interval_started
      << "/" << pgi.last_epoch_started;
  out << " n=" << pgi.stats.stats.sum.num_objects;
  out << " " << pgi.history
      << ")";
  return out;
}

// -- pg_info_t --

void pg_info_t::dump(Formatter *f) const
{
  f->dump_stream("pgid") << pgid;
  f->dump_stream("shard") << pgid.shard;
  f->dump_stream("last_update") << last_update;
  f->dump_stream("last_complete") << last_complete;
  f->dump_stream("log_tail") << log_tail;
  f->dump_int("last_user_version", last_user_version);
  f->dump_stream("last_backfill") << last_backfill;
  f->open_array_section("partial_writes_last_complete");
  for (const auto & [shard, versionrange] : partial_writes_last_complete) {
    auto & [from, to] = versionrange;
    f->open_object_section("shard");
    f->dump_int("id", int(shard));
    f->dump_stream("from") << from;
    f->dump_stream("to") << to;
    f->close_section();
  }
  f->close_section();
  f->dump_stream("partial_writes_last_complete_epoch") << partial_writes_last_complete_epoch;
  f->open_array_section("purged_snaps");
  for (interval_set<snapid_t>::const_iterator i=purged_snaps.begin();
       i != purged_snaps.end();
       ++i) {
    f->open_object_section("purged_snap_interval");
    f->dump_stream("start") << i.get_start();
    f->dump_stream("length") << i.get_len();
    f->close_section();
  }
  f->close_section();
  f->open_object_section("history");
  history.dump(f);
  f->close_section();
  f->open_object_section("stats");
  stats.dump(f);
  f->close_section();

  f->dump_int("empty", is_empty());
  f->dump_int("dne", dne());
  f->dump_int("incomplete", is_incomplete());
  f->dump_int("last_epoch_started", last_epoch_started);

  f->open_object_section("hit_set_history");
  hit_set.dump(f);
  f->close_section();
}

list<pg_info_t> pg_info_t::generate_test_instances()
{
  list<pg_info_t> o;
  o.emplace_back();
  o.emplace_back();
  list<pg_history_t> h = pg_history_t::generate_test_instances();
  o.back().history = h.back();
  o.back().pgid = spg_t(pg_t(1, 2), shard_id_t::NO_SHARD);
  o.back().last_update = eversion_t(3, 4);
  o.back().last_complete = eversion_t(5, 6);
  o.back().last_user_version = 2;
  o.back().log_tail = eversion_t(7, 8);
  o.back().last_backfill = hobject_t(object_t("objname"), "key", 123, 456, -1, "");
  {
    list<pg_stat_t> s = pg_stat_t::generate_test_instances();
    o.back().stats = s.back();
  }
  {
    list<pg_hit_set_history_t> s = pg_hit_set_history_t::generate_test_instances();
    o.back().hit_set = s.back();
  }
  return o;
}

// -- pg_notify_t --
// 对等通知携带查询与发送时期，便于接收端关联请求及分片。
void pg_notify_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(4, 2, bl);
  encode(query_epoch, bl);
  encode(epoch_sent, bl);
  encode(info, bl);
  encode(to, bl);
  encode(from, bl);
  encode(past_intervals, bl);
  encode(pg_features, bl);
  ENCODE_FINISH(bl);
}

// 恢复通知的收发分片和本次对等使用的 PG 信息。
void pg_notify_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(4, bl);
  decode(query_epoch, bl);
  decode(epoch_sent, bl);
  decode(info, bl);
  decode(to, bl);
  decode(from, bl);
  // 第三版补充历史区间，第四版再附带 PG 特性。
  if (struct_v >= 3) {
    decode(past_intervals, bl);
  }
  if (struct_v >= 4) {
    decode(pg_features, bl);
  }
  DECODE_FINISH(bl);
}

void pg_notify_t::dump(Formatter *f) const
{
  f->dump_int("from", static_cast<int>(from));
  f->dump_int("to", static_cast<int>(to));
  f->dump_unsigned("query_epoch", query_epoch);
  f->dump_unsigned("epoch_sent", epoch_sent);
  {
    f->open_object_section("info");
    info.dump(f);
    f->close_section();
  }
  f->dump_object("past_intervals", past_intervals);
}

list<pg_notify_t> pg_notify_t::generate_test_instances()
{
  list<pg_notify_t> o;

  o.emplace_back();
  o.push_back(pg_notify_t(shard_id_t(3), shard_id_t::NO_SHARD, 1, 1,
	    pg_info_t(spg_t(pg_t(0,10), shard_id_t(-1))), PastIntervals(),
            PG_FEATURE_CLASSIC_ALL));
  o.push_back(pg_notify_t(shard_id_t(0), shard_id_t(2), 3, 10,
	    pg_info_t(spg_t(pg_t(10,10), shard_id_t(2))), PastIntervals(),
            PG_FEATURE_CLASSIC_ALL));

  return o;
}

ostream &operator<<(ostream &lhs, const pg_notify_t &notify)
{
  lhs << "(query:" << notify.query_epoch
      << " sent:" << notify.epoch_sent
      << " " << notify.info;
  if (notify.from != shard_id_t::NO_SHARD ||
      notify.to != shard_id_t::NO_SHARD)
    lhs << " " << int(notify.from)
	<< "->" << int(notify.to);
  lhs << " " << notify.past_intervals;
  return lhs << ")";
}

// -- pg_fast_info_t --

// 快速记录只保存频繁变化的版本和统计字段，需配合完整信息使用。
void pg_fast_info_t::encode(ceph::buffer::list& bl) const {
  ENCODE_START(3, 1, bl);
  // 分别记录更新、完整恢复和用户版本，保留三种进度的差异。
  encode(last_update, bl);
  encode(last_complete, bl);
  encode(last_user_version, bl);
  encode(stats.version, bl);
  encode(stats.reported_seq, bl);
  encode(stats.last_fresh, bl);
  encode(stats.last_active, bl);
  encode(stats.last_peered, bl);
  encode(stats.last_clean, bl);
  encode(stats.last_unstale, bl);
  encode(stats.last_undegraded, bl);
  encode(stats.last_fullsized, bl);
  encode(stats.log_size, bl);
  encode(stats.stats.sum.num_bytes, bl);
  encode(stats.stats.sum.num_objects, bl);
  encode(stats.stats.sum.num_object_copies, bl);
  // 读写次数和流量随快速记录一起更新。
  encode(stats.stats.sum.num_rd, bl);
  encode(stats.stats.sum.num_rd_kb, bl);
  encode(stats.stats.sum.num_wr, bl);
  encode(stats.stats.sum.num_wr_kb, bl);
  encode(stats.stats.sum.num_objects_dirty, bl);
  encode(partial_writes_last_complete, bl);
  encode(partial_writes_last_complete_epoch, bl);
  ENCODE_FINISH(bl);
}

// 按快速记录布局读取增量覆盖所需的字段。
void pg_fast_info_t::decode(ceph::buffer::list::const_iterator& p) {
  DECODE_START(3, p);
  decode(last_update, p);
  decode(last_complete, p);
  decode(last_user_version, p);
  decode(stats.version, p);
  decode(stats.reported_seq, p);
  decode(stats.last_fresh, p);
  decode(stats.last_active, p);
  decode(stats.last_peered, p);
  decode(stats.last_clean, p);
  decode(stats.last_unstale, p);
  decode(stats.last_undegraded, p);
  decode(stats.last_fullsized, p);
  decode(stats.log_size, p);
  decode(stats.stats.sum.num_bytes, p);
  decode(stats.stats.sum.num_objects, p);
  decode(stats.stats.sum.num_object_copies, p);
  decode(stats.stats.sum.num_rd, p);
  decode(stats.stats.sum.num_rd_kb, p);
  decode(stats.stats.sum.num_wr, p);
  decode(stats.stats.sum.num_wr_kb, p);
  decode(stats.stats.sum.num_objects_dirty, p);
  // 第二版增加部分写完成位置，第三版再提供该位置所属时期。
  if (struct_v >= 2)
    decode(partial_writes_last_complete, p);
  if (struct_v >= 3)
    decode(partial_writes_last_complete_epoch, p);
  DECODE_FINISH(p);
}

void pg_fast_info_t::dump(ceph::Formatter *f) const {
  f->dump_stream("last_update") << last_update;
  f->dump_stream("last_complete") << last_complete;
  f->dump_stream("last_user_version") << last_user_version;
  f->open_array_section("partial_writes_last_complete");
  for (const auto & [shard, versionrange] : partial_writes_last_complete) {
    auto & [from, to]  = versionrange;
    f->open_object_section("shard");
    f->dump_int("id", int(shard));
    f->dump_stream("from") << from;
    f->dump_stream("to") << to;
    f->close_section();
  }
  f->close_section();
  f->dump_stream("partial_writes_last_complete_epoch") << partial_writes_last_complete_epoch;
  f->open_object_section("stats");
  f->dump_stream("version") << stats.version;
  f->dump_unsigned("reported_seq", stats.reported_seq);
  f->dump_stream("last_fresh") << stats.last_fresh;
  f->dump_stream("last_active") << stats.last_active;
  f->dump_stream("last_peered") << stats.last_peered;
  f->dump_stream("last_clean") << stats.last_clean;
  f->dump_stream("last_unstale") << stats.last_unstale;
  f->dump_stream("last_undegraded") << stats.last_undegraded;
  f->dump_stream("last_fullsized") << stats.last_fullsized;
  f->dump_unsigned("log_size", stats.log_size);
  f->dump_unsigned("ondisk_log_size", stats.log_size);
  f->dump_unsigned("num_bytes", stats.stats.sum.num_bytes);
  f->dump_unsigned("num_objects", stats.stats.sum.num_objects);
  f->dump_unsigned("num_object_copies", stats.stats.sum.num_object_copies);
  f->dump_unsigned("num_rd", stats.stats.sum.num_rd);
  f->dump_unsigned("num_rd_kb", stats.stats.sum.num_rd_kb);
  f->dump_unsigned("num_wr", stats.stats.sum.num_wr);
  f->dump_unsigned("num_wr_kb", stats.stats.sum.num_wr_kb);
  f->dump_unsigned("num_objects_dirty", stats.stats.sum.num_objects_dirty);
  f->close_section();
}

// -- pg_interval_t --

// 保存闭区间内的映射、实际服务成员和可能接受写入的判断。
void PastIntervals::pg_interval_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(4, 2, bl);
  encode(first, bl);
  encode(last, bl);
  encode(up, bl);
  encode(acting, bl);
  encode(maybe_went_rw, bl);
  encode(primary, bl);
  encode(up_primary, bl);
  ENCODE_FINISH(bl);
}

// 读取历史区间并兼容没有独立主副本字段的布局。
void PastIntervals::pg_interval_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(4, 2, 2, bl);
  decode(first, bl);
  decode(last, bl);
  decode(up, bl);
  decode(acting, bl);
  decode(maybe_went_rw, bl);
  // 旧记录只能从非空实际服务列表的首项推断主副本。
  if (struct_v >= 3) {
    decode(primary, bl);
  } else {
    if (acting.size())
      primary = acting[0];
  }
  // 映射主副本也需独立恢复，不能直接沿用实际主副本。
  if (struct_v >= 4) {
    decode(up_primary, bl);
  } else {
    if (up.size())
      up_primary = up[0];
  }
  DECODE_FINISH(bl);
}

void PastIntervals::pg_interval_t::dump(Formatter *f) const
{
  f->dump_unsigned("first", first);
  f->dump_unsigned("last", last);
  f->dump_int("maybe_went_rw", maybe_went_rw ? 1 : 0);
  f->open_array_section("up");
  for (auto p = up.cbegin(); p != up.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->open_array_section("acting");
  for (auto p = acting.cbegin(); p != acting.cend(); ++p)
    f->dump_int("osd", *p);
  f->close_section();
  f->dump_int("primary", primary);
  f->dump_int("up_primary", up_primary);
}

ostream& operator<<(ostream& out, const PastIntervals::pg_interval_t& i)
{
  return out << i.fmt_print();
}

std::string PastIntervals::pg_interval_t::fmt_print() const
{
  return fmt::format(
      "interval({}-{} up {}({}) acting {}({}){})", first, last, up, up_primary,
      acting, primary, maybe_went_rw ? " maybe_went_rw" : "");
}

auto PastIntervals::pg_interval_t::generate_test_instances() -> list<pg_interval_t>
{
  list<pg_interval_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().up.push_back(1);
  o.back().acting.push_back(2);
  o.back().acting.push_back(3);
  o.back().first = 4;
  o.back().last = 5;
  o.back().maybe_went_rw = true;
  return o;
}

/**
 * pi_compact_rep
 *
 * PastIntervals only needs to be able to answer two questions:
 * 1) Where should the primary look for unfound objects?
 * 2) List a set of subsets of the OSDs such that contacting at least
 *    one from each subset guarantees we speak to at least one witness
 *    of any completed write.
 *
 * Crucially, 2) does not require keeping *all* past intervals.  Certainly,
 * we don't need to keep any where maybe_went_rw would be false.  We also
 * needn't keep two intervals where the actingset in one is a subset
 * of the other (only need to keep the smaller of the two sets).  In order
 * to accurately trim the set of intervals as last_epoch_started changes
 * without rebuilding the set from scratch, we'll retain the larger set
 * if it in an older interval.
 */
// 压缩区间只保留追查历史写入所需的时期范围和分片集合。
struct compact_interval_t {
  // 首个适用的映射时期。
  epoch_t first;
  // 最后一个仍适用的时期，包含端点。
  epoch_t last;
  // 对等时需要核实的历史服务分片。
  set<pg_shard_t> acting;
  // 当前集合是旧集合的子集时，联系到当前成员也就覆盖了旧集合。
  bool supersedes(const compact_interval_t &other) {
    for (auto &&i: acting) {
      // 只要有一个当前成员不属于旧集合，就不能替代旧约束。
      if (!other.acting.count(i))
	return false;
    }
    return true;
  }
  void dump(Formatter *f) const {
    f->open_object_section("compact_interval_t");
    f->dump_stream("first") << first;
    f->dump_stream("last") << last;
    f->dump_stream("acting") << acting;
    f->close_section();
  }
  // 按闭区间边界和分片集合保存精简记录。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(first, bl);
    encode(last, bl);
    encode(acting, bl);
    ENCODE_FINISH(bl);
  }
  // 从同一条精简记录还原候选分片及适用时期。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(first, bl);
    decode(last, bl);
    decode(acting, bl);
    DECODE_FINISH(bl);
  }
  std::string fmt_print() const {
    return fmt::format("([{},{}] acting={})", first, last, acting);
  }
  static list<compact_interval_t> generate_test_instances() {
    /* Not going to be used, we'll generate pi_compact_rep directly */
    return {};
  }
};
ostream &operator<<(ostream &o, const compact_interval_t &rhs)
{
  return o << rhs.fmt_print();
}
WRITE_CLASS_ENCODER(compact_interval_t)

// 将查找丢失对象所需的全部参与者与追查写入所需的区间分开保存。
class pi_compact_rep : public PastIntervals::interval_rep {
  // 总体起点允许早于首个可能写入的保留区间。
  epoch_t first = 0;
  epoch_t last = 0; // inclusive
  // 即使某个区间不可能写入，其成员仍可成为对象查找来源。
  set<pg_shard_t> all_participants;
  // 仅保留尚未被后续更小集合覆盖的可能读写区间。
  list<compact_interval_t> intervals;
  pi_compact_rep(
    bool ec_pool,
    std::list<PastIntervals::pg_interval_t> &&intervals) {
    for (auto &&i: intervals)
      pi_compact_rep::add_interval(ec_pool, i);
  }
public:
  pi_compact_rep() = default;
  pi_compact_rep(const pi_compact_rep &) = default;
  pi_compact_rep(pi_compact_rep &&) = default;
  pi_compact_rep &operator=(const pi_compact_rep &) = default;
  pi_compact_rep &operator=(pi_compact_rep &&) = default;

  // 这里统计保留下来的约束条数，不能据此判断是否存在历史。
  size_t size() const override { return intervals.size(); }
  // 用总体时期范围判断空历史，零起止值代表尚未添加。
  bool empty() const override {
    return first > last || (first == 0 && last == 0);
  }
  // 同时清空时期边界、全部参与者和精简区间。
  void clear() override {
    *this = pi_compact_rep();
  }
  // 对外把含尾端的记录转换成左闭右开的范围。
  pair<epoch_t, epoch_t> get_bounds() const override {
    return make_pair(first, last + 1);
  }
  // 将总体起点回溯到最近干净时期，不虚构新的参与者。
  void adjust_start_backwards(epoch_t last_epoch_clean) override {
    first = last_epoch_clean;
  }

  // 返回历次实际服务成员的并集，分片号已在添加时确定。
  set<pg_shard_t> get_all_participants(
    bool ec_pool) const override {
    return all_participants;
  }
  // 按时间递增追加历史，同时消除不再需要单独检查的旧集合。
  void add_interval(
    bool ec_pool, const PastIntervals::pg_interval_t &interval) override {
    if (first == 0)
      first = interval.first;
    // 区间尾端必须前进，逆序追加会破坏从新到旧的回溯。
    ceph_assert(interval.last > last);
    last = interval.last;
    set<pg_shard_t> acting;
    // 逐位置过滤空槽，纠删码池仍以原下标标识分片。
    for (unsigned i = 0; i < interval.acting.size(); ++i) {
      if (interval.acting[i] == CRUSH_ITEM_NONE)
	continue;
      acting.insert(
	pg_shard_t(
	  interval.acting[i],
	  ec_pool ? shard_id_t(i) : shard_id_t::NO_SHARD));
    }
    // 先记录全部参与者，再排除不可能接受写入的区间。
    all_participants.insert(acting.begin(), acting.end());
    if (!interval.maybe_went_rw)
      return;
    intervals.push_back(
      compact_interval_t{interval.first, interval.last, acting});
    auto plast = intervals.end();
    --plast;
    // 只拿新增区间和更早记录比较，删除被新集合覆盖的约束。
    for (auto cur = intervals.begin(); cur != plast; ) {
      if (plast->supersedes(*cur)) {
	intervals.erase(cur++);
      } else {
	++cur;
      }
    }
  }
  // 深拷贝历史容器，使后续追加不会改动原记录。
  unique_ptr<PastIntervals::interval_rep> clone() const override {
    return unique_ptr<PastIntervals::interval_rep>(new pi_compact_rep(*this));
  }
  ostream &print(ostream &out) const override {
    return out << "([" << first << "," << last
	       << "] all_participants=" << all_participants
	       << " intervals=" << intervals << ")";
  }
  std::string print() const override {
    return fmt::format("([{},{}] all_participants={} intervals={})",
                       first, last, all_participants, intervals);
  }
  // 全体参与者无法从精简列表反推，必须单独写出。
  void encode(ceph::buffer::list &bl) const override {
    ENCODE_START(1, 1, bl);
    encode(first, bl);
    encode(last, bl);
    encode(all_participants, bl);
    encode(intervals, bl);
    ENCODE_FINISH(bl);
  }
  // 分别恢复总体边界、全部参与者和保留的写入约束。
  void decode(ceph::buffer::list::const_iterator &bl) override {
    DECODE_START(1, bl);
    decode(first, bl);
    decode(last, bl);
    decode(all_participants, bl);
    decode(intervals, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const override {
    f->open_object_section("PastIntervals::compact_rep");
    f->dump_stream("first") << first;
    f->dump_stream("last") << last;
    f->open_array_section("all_participants");
    for (auto& i : all_participants) {
      f->dump_object("pg_shard", i);
    }
    f->close_section();
    f->open_array_section("intervals");
    for (auto &&i: intervals) {
      i.dump(f);
    }
    f->close_section();
    f->close_section();
  }
  static list<pi_compact_rep> generate_test_instances() {
    list<pi_compact_rep> o;
    using ival = PastIntervals::pg_interval_t;
    using ivallst = std::list<ival>;
    o.push_back(
      pi_compact_rep(
	true, ivallst
	{ ival{{0, 1, 2}, {0, 1, 2}, 10, 20,  true, 0, 0}
	, ival{{   1, 2}, {   1, 2}, 21, 30,  true, 1, 1}
	, ival{{      2}, {      2}, 31, 35, false, 2, 2}
	, ival{{0,    2}, {0,    2}, 36, 50,  true, 0, 0}
	}));
    o.push_back(
      pi_compact_rep(
	false, ivallst
	{ ival{{0, 1, 2}, {0, 1, 2}, 10, 20,  true, 0, 0}
	, ival{{   1, 2}, {   1, 2}, 21, 30,  true, 1, 1}
	, ival{{      2}, {      2}, 31, 35, false, 2, 2}
	, ival{{0,    2}, {0,    2}, 36, 50,  true, 0, 0}
	}));
    o.push_back(
      pi_compact_rep(
	true, ivallst
	{ ival{{2, 1, 0}, {2, 1, 0}, 10, 20,  true, 1, 1}
	, ival{{   0, 2}, {   0, 2}, 21, 30,  true, 0, 0}
	, ival{{   0, 2}, {2,    0}, 31, 35,  true, 2, 2}
	, ival{{   0, 2}, {   0, 2}, 36, 50,  true, 0, 0}
	}));
    return o;
  }
  // 从最近区间向前枚举可能发生读写的服务集合。
  void iterate_mayberw_back_to(
    epoch_t les,
    std::function<void(epoch_t, const set<pg_shard_t> &)> &&f) const override {
    for (auto i = intervals.rbegin(); i != intervals.rend(); ++i) {
      // 尾端早于最近启动时期后，更早记录也无需检查。
      if (i->last < les)
	break;
      // 回调接收区间起点和当时实际服务的分片集合。
      f(i->first, i->acting);
    }
  }
  virtual ~pi_compact_rep() override {}
};
WRITE_CLASS_ENCODER(pi_compact_rep)

// 默认创建可直接追加的压缩历史。
PastIntervals::PastIntervals()
{
  past_intervals.reset(new pi_compact_rep);
}

// 复制时克隆底层表示，同时保留空指针状态。
PastIntervals::PastIntervals(const PastIntervals &rhs)
  : past_intervals(rhs.past_intervals ?
		   rhs.past_intervals->clone() :
		   nullptr) {}

// 先完成副本构造再交换，由临时对象回收原表示。
PastIntervals &PastIntervals::operator=(const PastIntervals &rhs)
{
  PastIntervals other(rhs);
  swap(other);
  return *this;
}

ostream& operator<<(ostream& out, const PastIntervals &i)
{
  return out << i.fmt_print();
}

std::string PastIntervals::fmt_print() const {
  return past_intervals ? past_intervals->print() : "(empty)";
}


std::string PastIntervals::PriorSet::fmt_print() const
{
  return fmt::format(
      "PriorSet("
      "ec_pool: {}, "
      "probe: {}, "
      "down: {}, "
      "blocked_by: {}, "
      "pg_down: {})",
      ec_pool, probe, down, blocked_by, pg_down);
}

ostream& operator<<(ostream& out, const PastIntervals::PriorSet &pset)
{
  return out << pset.fmt_print();
}

// 用类型标记区分未持有表示和已创建的压缩历史。
void PastIntervals::encode(ceph::buffer::list &bl) const {
  ENCODE_START(1, 1, bl);
  if (past_intervals) {
    __u8 type = 2;
    encode(type, bl);
    past_intervals->encode(bl);
  } else {
    encode((__u8)0, bl);
  }
  ENCODE_FINISH(bl);
}

// 依据历史表示标记选择对应的读取方式。
void PastIntervals::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  __u8 type = 0;
  decode(type, bl);
  switch (type) {
  // 零标记不消费载荷，也不会重置已有表示。
  case 0:
    break;
  // 已移除的简单格式无法继续读取，直接中止。
  case 1:
    ceph_abort_msg("pi_simple_rep support removed post-luminous");
    break;
  // 压缩格式在新容器中还原边界和参与者。
  case 2:
    past_intervals.reset(new pi_compact_rep);
    past_intervals->decode(bl);
    break;
  }
  DECODE_FINISH(bl);
}

list<PastIntervals> PastIntervals::generate_test_instances()
{
  list<PastIntervals> o;
  {
    for (auto &&i: pi_compact_rep::generate_test_instances()) {
      // takes ownership of contents
      o.push_back(PastIntervals(i.clone().release()));
    }
  }
  return o;
}

// 判断两次映射之间是否有足以改变 PG 对等条件的变化。
bool PastIntervals::is_new_interval(
  int old_acting_primary,
  int new_acting_primary,
  const vector<int> &old_acting,
  const vector<int> &new_acting,
  int old_up_primary,
  int new_up_primary,
  const vector<int> &old_up,
  const vector<int> &new_up,
  int old_size,
  int new_size,
  int old_min_size,
  int new_min_size,
  unsigned old_pg_num,
  unsigned new_pg_num,
  unsigned old_pg_num_pending,
  unsigned new_pg_num_pending,
  bool old_sort_bitwise,
  bool new_sort_bitwise,
  bool old_recovery_deletes,
  bool new_recovery_deletes,
  uint32_t old_crush_count,
  uint32_t new_crush_count,
  uint32_t old_crush_target,
  uint32_t new_crush_target,
  uint32_t old_crush_barrier,
  uint32_t new_crush_barrier,
  int32_t old_crush_member,
  int32_t new_crush_member,
  bool old_allow_ec_optimizations,
  bool new_allow_ec_optimizations,
  const std::set<pg_t>& old_migrating_pgs,
  const std::set<pg_t>& new_migrating_pgs,
  pg_t pgid) {
  // 主副本、成员顺序或副本门槛的变化都划出新区间。
  return old_acting_primary != new_acting_primary ||
    new_acting != old_acting ||
    old_up_primary != new_up_primary ||
    new_up != old_up ||
    old_min_size != new_min_size ||
    old_size != new_size ||
    // 分裂以及合并的准备、撤销和生效都要检查本 PG 是否受影响。
    pgid.is_split(old_pg_num, new_pg_num, 0) ||
    // (is or was) pre-merge source
    pgid.is_merge_source(old_pg_num_pending, new_pg_num_pending, 0) ||
    pgid.is_merge_source(new_pg_num_pending, old_pg_num_pending, 0) ||
    // merge source
    pgid.is_merge_source(old_pg_num, new_pg_num, 0) ||
    // (is or was) pre-merge target
    pgid.is_merge_target(old_pg_num_pending, new_pg_num_pending) ||
    pgid.is_merge_target(new_pg_num_pending, old_pg_num_pending) ||
    // merge target
    pgid.is_merge_target(old_pg_num, new_pg_num) ||
    // 对象排序、删除恢复方式和故障域约束也会改变对等前提。
    old_sort_bitwise != new_sort_bitwise ||
    old_recovery_deletes != new_recovery_deletes ||
    old_crush_count != new_crush_count ||
    old_crush_target != new_crush_target ||
    old_crush_barrier != new_crush_barrier ||
    old_crush_member != new_crush_member ||
    old_allow_ec_optimizations != new_allow_ec_optimizations ||
    // PG started/finished or pool started/finished migration
    // 除自身迁移状态外，池内迁移集合从空到非空或相反也触发切换。
    old_migrating_pgs.contains(pgid) != new_migrating_pgs.contains(pgid) ||
    old_migrating_pgs.empty() != new_migrating_pgs.empty();
}

// 从相邻映射中提取池级约束，处理池消失和区域配置变化。
bool PastIntervals::is_new_interval(
  int old_acting_primary,
  int new_acting_primary,
  const vector<int> &old_acting,
  const vector<int> &new_acting,
  int old_up_primary,
  int new_up_primary,
  const vector<int> &old_up,
  const vector<int> &new_up,
  const OSDMap *osdmap,
  const OSDMap *lastmap,
  pg_t pgid)
{
  const pg_pool_t *plast = lastmap->get_pg_pool(pgid.pool());
  // 前一张映射已无此池，就没有旧区间需要结束。
  if (!plast) {
    return false; // after pool is deleted there are no more interval changes
  }
  const pg_pool_t *pi = osdmap->get_pg_pool(pgid.pool());
  // 本次刚删除池时仍需结束最后一个区间。
  if (!pi) {
    return true;  // pool was deleted this epoch -> (final!) interval change
  }
  // the rules that judge a stretch pool change at the upgrade commit, and
  // what min_size counts changes with num_zones
  // 区域数量变化或拉伸池的分区模式切换会改变可写条件。
  if (plast->num_zones != pi->num_zones ||
      ((plast->is_stretch_pool() || pi->is_stretch_pool()) &&
       lastmap->stretch_zones() != osdmap->stretch_zones())) {
    return true;
  }
  // 按新旧映射成对传入成员、数量和恢复策略进行比较。
  return
    is_new_interval(old_acting_primary,
		    new_acting_primary,
		    old_acting,
		    new_acting,
		    old_up_primary,
		    new_up_primary,
		    old_up,
		    new_up,
		    plast->size,
		    pi->size,
		    plast->min_size,
		    pi->min_size,
		    plast->get_pg_num(),
		    pi->get_pg_num(),
		    plast->get_pg_num_pending(),
		    pi->get_pg_num_pending(),
		    lastmap->test_flag(CEPH_OSDMAP_SORTBITWISE),
		    osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE),
		    lastmap->test_flag(CEPH_OSDMAP_RECOVERY_DELETES),
		    osdmap->test_flag(CEPH_OSDMAP_RECOVERY_DELETES),
		    plast->peering_crush_bucket_count, pi->peering_crush_bucket_count,
		    plast->peering_crush_bucket_target, pi->peering_crush_bucket_target,
		    plast->peering_crush_bucket_barrier, pi->peering_crush_bucket_barrier,
		    plast->peering_crush_mandatory_member, pi->peering_crush_mandatory_member,
		    plast->allows_ecoptimizations(), pi->allows_ecoptimizations(),
		    plast->migrating_pgs, pi->migrating_pgs,
		    pgid);
}

// 映射改变对等前提时封存旧区间，估计其中是否可能发生写入。
bool PastIntervals::check_new_interval(
  int old_acting_primary,
  int new_acting_primary,
  const vector<int> &old_acting,
  const vector<int> &new_acting,
  int old_up_primary,
  int new_up_primary,
  const vector<int> &old_up,
  const vector<int> &new_up,
  epoch_t same_interval_since,
  epoch_t last_epoch_clean,
  const OSDMap *osdmap,
  const OSDMap *lastmap,
  pg_t pgid,
  const IsPGRecoverablePredicate &could_have_gone_active,
  PastIntervals *past_intervals,
  std::ostream *out)
{
  /*
   * We have to be careful to gracefully deal with situations like
   * so. Say we have a power outage or something that takes out both
   * OSDs, but the monitor doesn't mark them down in the same epoch.
   * The history may look like
   *
   *  1: A B
   *  2:   B
   *  3:       let's say B dies for good, too (say, from the power spike) 
   *  4: A
   *
   * which makes it look like B may have applied updates to the PG
   * that we need in order to proceed.  This sucks...
   *
   * To minimize the risk of this happening, we CANNOT go active if
   * _any_ OSDs in the prior set are down until we send an MOSDAlive
   * to the monitor such that the OSDMap sets osd_up_thru to an epoch.
   * Then, we have something like
   *
   *  1: A B
   *  2:   B   up_thru[B]=0
   *  3:
   *  4: A
   *
   * -> we can ignore B, bc it couldn't have gone active (up_thru still 0).
   *
   * or,
   *
   *  1: A B
   *  2:   B   up_thru[B]=0
   *  3:   B   up_thru[B]=2
   *  4:
   *  5: A    
   *
   * -> we must wait for B, bc it was alive through 2, and could have
   *    written to the pg.
   *
   * If B is really dead, then an administrator will need to manually
   * intervene by marking the OSD as "lost."
   */

  // remember past interval
  //  NOTE: a change in the up set primary triggers an interval
  //  change, even though the interval members in the pg_interval_t
  //  do not change.
  ceph_assert(past_intervals);
  ceph_assert(past_intervals->past_intervals);
  // 只有形成新区间才追加历史，否则保持原边界。
  if (is_new_interval(
	old_acting_primary,
	new_acting_primary,
	old_acting,
	new_acting,
	old_up_primary,
	new_up_primary,
	old_up,
	new_up,
	osdmap,
	lastmap,
	pgid)) {
    pg_interval_t i;
    // 新映射生效前一个时期是旧区间的最后一个时期。
    i.first = same_interval_since;
    i.last = osdmap->get_epoch() - 1;
    ceph_assert(i.first <= i.last);
    i.acting = old_acting;
    i.up = old_up;
    i.primary = old_acting_primary;
    i.up_primary = old_up_primary;

    unsigned num_acting = 0;
    // 空槽不能算作参与写入的实际成员。
    for (auto p = i.acting.cbegin(); p != i.acting.cend(); ++p)
      if (*p != CRUSH_ITEM_NONE)
	++num_acting;

    ceph_assert(lastmap->get_pools().count(pgid.pool()));
    const pg_pool_t& old_pg_pool = lastmap->get_pools().find(pgid.pool())->second;
    set<pg_shard_t> old_acting_shards;
    // 使用旧池的编码类型还原当时的分片身份。
    old_pg_pool.convert_to_pg_shards(old_acting, &old_acting_shards);

    // 旧集合须有主副本、满足写入门槛且能恢复数据，才可能进入读写状态。
    if (num_acting &&
	i.primary != -1 &&
	lastmap->acting_set_writeable(old_pg_pool, old_acting, out) &&
        could_have_gone_active(old_acting_shards)) {
      if (out)
	*out << __func__ << " " << i
	     << " up_thru " << lastmap->get_up_thru(i.primary)
	     << " up_from " << lastmap->get_up_from(i.primary)
	     << " last_epoch_clean " << last_epoch_clean;
      // 主副本的在线记录覆盖区间起点时，保留该区间作为潜在写入来源。
      if (lastmap->get_up_thru(i.primary) >= i.first &&
	  lastmap->get_up_from(i.primary) <= i.first) {
	i.maybe_went_rw = true;
	if (out)
	  *out << " " << i
	       << " : primary up " << lastmap->get_up_from(i.primary)
	       << "-" << lastmap->get_up_thru(i.primary)
	       << " includes interval"
               << std::endl;
      // 在线记录不足时，区间内的干净时期也可作为曾经活跃的依据。
      } else if (last_epoch_clean >= i.first &&
		 last_epoch_clean <= i.last) {
	// If the last_epoch_clean is included in this interval, then
	// the pg must have been rw (for recovery to have completed).
	// This is important because we won't know the _real_
	// first_epoch because we stop at last_epoch_clean, and we
	// don't want the oldest interval to randomly have
	// maybe_went_rw false depending on the relative up_thru vs
	// last_epoch_clean timing.
	i.maybe_went_rw = true;
	if (out)
	  *out << " " << i
	       << " : includes last_epoch_clean " << last_epoch_clean
	       << " and presumed to have been rw"
	       << std::endl;
      } else {
	i.maybe_went_rw = false;
	if (out)
	  *out << " " << i
	       << " : primary up " << lastmap->get_up_from(i.primary)
	       << "-" << lastmap->get_up_thru(i.primary)
	       << " does not include interval"
               << std::endl;
      }
    } else {
      // 连基本可写条件都不满足时无需保留写入约束。
      i.maybe_went_rw = false;
      if (out)
	*out << __func__ << " " << i << " : acting set is too small" << std::endl;
    }
    // 即使不能写入也要纳入历史范围与对象查找候选。
    past_intervals->past_intervals->add_interval(old_pg_pool.is_erasure(), i);
    return true;
  } else {
    return false;
  }
}

// true if the given map affects the prior set
// 判断映射变化是否使先前选定的对等探查和等待条件失效。
bool PastIntervals::PriorSet::affected_by_map(
  const OSDMap &osdmap,
  const DoutPrefixProvider *dpp) const
{
  // 检查要探查的分片所在 OSD 是否新近下线。
  for (auto p = probe.begin(); p != probe.end(); ++p) {
    int o = p->osd;

    // did someone in the prior set go down?
    if (osdmap.is_down(o) && down.count(o) == 0) {
      ldpp_dout(dpp, 10) << "affected_by_map osd." << o << " now down" << dendl;
      return true;
    }

    // did a down osd in cur get (re)marked as lost?
    auto r = blocked_by.find(o);
    // 对阻塞对等的成员还要核对它是否被删除或重新标为丢失。
    if (r != blocked_by.end()) {
      if (!osdmap.exists(o)) {
	ldpp_dout(dpp, 10) << "affected_by_map osd." << o << " no longer exists" << dendl;
	return true;
      }
      if (osdmap.get_info(o).lost_at != r->second) {
	ldpp_dout(dpp, 10) << "affected_by_map osd." << o << " (re)marked as lost" << dendl;
	return true;
      }
    }
  }

  // did someone in the prior down set go up?
  // 遍历原先离线的成员，恢复上线和彻底移除都需要重新评估。
  for (auto p = down.cbegin(); p != down.cend(); ++p) {
    int o = *p;

    if (osdmap.is_up(o)) {
      ldpp_dout(dpp, 10) << "affected_by_map osd." << o << " now up" << dendl;
      return true;
    }

    // did someone in the prior set get lost or destroyed?
    if (!osdmap.exists(o)) {
      ldpp_dout(dpp, 10) << "affected_by_map osd." << o << " no longer exists" << dendl;
      return true;
    }
    // did a down osd in down get (re)marked as lost?
    auto r = blocked_by.find(o);
    // 仍然离线时也要比较阻塞成员的丢失标记时期。
    if (r != blocked_by.end()) {
      if (osdmap.get_info(o).lost_at != r->second) {
        ldpp_dout(dpp, 10) << "affected_by_map osd." << o << " (re)marked as lost" << dendl;
        return true;
      }
    }
  }

  return false;
}

// -- pg_query_t --

// 查询携带日志起始版本及历史，让对端按请求类型选取返回范围。
void pg_query_t::encode(ceph::buffer::list &bl, uint64_t features) const {
  ENCODE_START(3, 3, bl);
  encode(type, bl);
  encode(since, bl);
  history.encode(bl);
  encode(epoch_sent, bl);
  encode(to, bl);
  encode(from, bl);
  ENCODE_FINISH(bl);
}

// 还原查询边界、发送时期和收发分片以供对等流程使用。
void pg_query_t::decode(ceph::buffer::list::const_iterator &bl) {
  DECODE_START(3, bl);
  decode(type, bl);
  decode(since, bl);
  history.decode(bl);
  decode(epoch_sent, bl);
  decode(to, bl);
  decode(from, bl);
  DECODE_FINISH(bl);
}

void pg_query_t::dump(Formatter *f) const
{
  f->dump_int("from", static_cast<int>(from));
  f->dump_int("to", static_cast<int>(to));
  f->dump_string("type", get_type_name());
  f->dump_stream("since") << since;
  f->dump_stream("epoch_sent") << epoch_sent;
  f->open_object_section("history");
  history.dump(f);
  f->close_section();
}
list<pg_query_t> pg_query_t::generate_test_instances()
{
  list<pg_query_t> o;
  o.push_back(pg_query_t());
  list<pg_history_t> h = pg_history_t::generate_test_instances();
  o.push_back(pg_query_t(pg_query_t::INFO, shard_id_t(1), shard_id_t(2), h.back(), 4));
  o.push_back(pg_query_t(pg_query_t::MISSING, shard_id_t(2), shard_id_t(3), h.back(), 4));
  o.push_back(pg_query_t(pg_query_t::LOG, shard_id_t(0), shard_id_t(0),
			 eversion_t(4, 5), h.back(), 4));
  o.push_back(pg_query_t(pg_query_t::FULLLOG,
			 shard_id_t::NO_SHARD, shard_id_t::NO_SHARD,
			 h.back(), 5));
  return o;
}

std::ostream& operator<<(std::ostream& out, const pg_query_t& q) {
  out << "query(" << q.get_type_name() << " " << q.since;
  if (q.type == pg_query_t::LOG)
    out << " " << q.history;
  out << " epoch_sent " << q.epoch_sent;
  out << ")";
  return out;
}

// -- pg_lease_t --

// 读租约分别传递可读截止点、截止上界和租约间隔。
void pg_lease_t::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(readable_until, bl);
  encode(readable_until_ub, bl);
  encode(interval, bl);
  ENCODE_FINISH(bl);
}

// 恢复读租约的两个时间边界和间隔，是否可读由接收方判断。
void pg_lease_t::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(readable_until, p);
  decode(readable_until_ub, p);
  decode(interval, p);
  DECODE_FINISH(p);
}

void pg_lease_t::dump(Formatter *f) const
{
  f->dump_stream("readable_until") << readable_until;
  f->dump_stream("readable_until_ub") << readable_until_ub;
  f->dump_stream("interval") << interval;
}

std::list<pg_lease_t> pg_lease_t::generate_test_instances()
{
  std::list<pg_lease_t> o;
  o.push_back(pg_lease_t());
  o.push_back(pg_lease_t());
  o.back().readable_until = make_timespan(1.5);
  o.back().readable_until_ub = make_timespan(3.4);
  o.back().interval = make_timespan(1.0);
  return o;
}

std::ostream& operator<<(std::ostream& out, const pg_lease_t& l) {
  return out << "pg_lease(ru " << l.readable_until
	     << " ub " << l.readable_until_ub
	     << " int " << l.interval << ")";
}

// -- pg_lease_ack_t --

// 租约确认只回传可读截止上界。
void pg_lease_ack_t::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(readable_until_ub, bl);
  ENCODE_FINISH(bl);
}

// 读回对端确认的上界供主副本跟踪租约。
void pg_lease_ack_t::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(readable_until_ub, p);
  DECODE_FINISH(p);
}

void pg_lease_ack_t::dump(Formatter *f) const
{
  f->dump_stream("readable_until_ub") << readable_until_ub;
}

std::list<pg_lease_ack_t> pg_lease_ack_t::generate_test_instances()
{
  std::list<pg_lease_ack_t> o;
  o.push_back(pg_lease_ack_t());
  o.push_back(pg_lease_ack_t());
  o.back().readable_until_ub = make_timespan(3.4);
  return o;
}

std::ostream& operator<<(std::ostream& out, const pg_lease_ack_t& l) {
  return out << "pg_lease_ack(ruub " << l.readable_until_ub << ")";
}

// 将续列游标和本页对象条目一起返回。
void pg_ls_response_t::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  __u8 v = 1;
  encode(v, bl);
  encode(handle, bl);
  encode(entries, bl);
}

// 校验唯一支持的版本后读取下一页游标及当前页条目。
void pg_ls_response_t::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 v;
  decode(v, bl);
  ceph_assert(v == 1);
  decode(handle, bl);
  decode(entries, bl);
}

void pg_ls_response_t::dump(ceph::Formatter *f) const {
  f->dump_stream("handle") << handle;
  f->open_array_section("entries");
  for (std::list<std::pair<object_t, std::string> >::const_iterator p = entries.begin(); p != entries.end(); ++p) {
    f->open_object_section("object");
    f->dump_stream("object") << p->first;
    f->dump_string("key", p->second);
    f->close_section();
  }
  f->close_section();
}

std::list<pg_ls_response_t> pg_ls_response_t::generate_test_instances() {
  std::list<pg_ls_response_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().handle = hobject_t(object_t("hi"), "key", 1, 2, -1, "");
  o.back().entries.push_back(std::make_pair(object_t("one"), std::string()));
  o.back().entries.push_back(std::make_pair(object_t("two"), std::string("twokey")));
  return o;
}

// -- ObjectModDesc --
// 依次解析修改描述中的独立记录，将每项回滚信息交给访问器。
void ObjectModDesc::visit(Visitor *visitor) const
{
  auto bp = bl.cbegin();
  try {
    // 一个对象可累计多项修改，必须按各自记录边界推进游标。
    while (!bp.end()) {
      DECODE_START_UNCHECKED(max_required_version, bp);
      uint8_t code;
      decode(code, bp);
      switch (code) {
      // 追加操作只需提供写入前的字节长度，供回滚时截短。
      case APPEND: {
	uint64_t size;
	decode(size, bp);
	visitor->append(size);
	break;
      }
      // 属性旧值为空选项表示此前没有该属性，区别于值为空串。
      case SETATTRS: {
	map<string, std::optional<ceph::buffer::list> > attrs;
	decode(attrs, bp);
	visitor->setattrs(attrs);
	break;
      }
      // 删除记录用版本定位保留的旧对象。
      case DELETE: {
	version_t old_version;
	decode(old_version, bp);
	visitor->rmobject(old_version);
	break;
      }
      // 创建记录没有旧数据，访问器据此识别原先不存在的对象。
      case CREATE: {
	visitor->create();
	break;
      }
      // 交给访问器的是修改前的快照成员集合。
      case UPDATE_SNAPS: {
	set<snapid_t> snaps;
	decode(snaps, bp);
	visitor->update_snaps(snaps);
	break;
      }
      // 条件删除单独分派，允许访问器区别于确定发生的删除。
      case TRY_DELETE: {
	version_t old_version;
	decode(old_version, bp);
	visitor->try_rmobject(old_version);
	break;
      }
      // 范围回滚需要旧数据所在的代次和待恢复的字节区间。
      case ROLLBACK_EXTENTS: {
	vector<pair<uint64_t, uint64_t>> extents;
	version_t gen;
	uint64_t object_size;
	vector<shard_id_set> shards;
	decode(gen, bp);
	decode(extents, bp);
	// 旧纠删码布局已按条带补齐，用最大值让回滚时的分片克隆免于截短。
	if (struct_v < 3) {
	  // Object size is used by optimized EC pools that do not pad objects to a
	  // multiple of the strip size. Rollback clone operations for each shard
	  // need to be truncated to not exceed the object size. Legacy EC pools
	  // do not store the object_size, but because objects are padded do not
	  // need to truncate the clones. Setting object_size to max avoids
	  // truncation.
	  object_size = std::numeric_limits<uint64_t>::max();
	} else {
	  decode(object_size, bp);
	  decode(shards, bp);
	}
	// 将代次、区间、对象长度和分片范围作为一组交给回滚实现。
	visitor->rollback_extents(gen, extents, object_size, shards);
	break;
      }
      // 纠删码映射更新还需传递清空标志、可选表头及有序修改。
      case EC_OMAP: {
        bool clear_omap;
        std::optional<ceph::buffer::list> omap_header;
        std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates;
        decode(clear_omap, bp);
        decode(omap_header, bp);
        decode(omap_updates, bp);
        visitor->ec_omap(clear_omap, omap_header, omap_updates);
        break;
      }
      // 未知操作无法安全解释后续载荷，直接中止。
      default:
	ceph_abort_msg("Invalid rollback code");
      }
      DECODE_FINISH(bp);
    }
  // 遍历中抛出的异常统一按无效编码中止，不能跳过一项继续回滚。
  } catch (...) {
    ceph_abort_msg("Invalid encoding");
  }
}

struct DumpVisitor : public ObjectModDesc::Visitor {
  Formatter *f;
  explicit DumpVisitor(Formatter *f) : f(f) {}
  void append(uint64_t old_size) override {
    f->open_object_section("op");
    f->dump_string("code", "APPEND");
    f->dump_unsigned("old_size", old_size);
    f->close_section();
  }
  void setattrs(map<string, std::optional<ceph::buffer::list> > &attrs) override {
    f->open_object_section("op");
    f->dump_string("code", "SETATTRS");
    f->open_array_section("attrs");
    for (auto i = attrs.begin(); i != attrs.end(); ++i) {
      f->dump_string("attr_name", i->first);
    }
    f->close_section();
    f->close_section();
  }
  void rmobject(version_t old_version) override {
    f->open_object_section("op");
    f->dump_string("code", "RMOBJECT");
    f->dump_unsigned("old_version", old_version);
    f->close_section();
  }
  void try_rmobject(version_t old_version) override {
    f->open_object_section("op");
    f->dump_string("code", "TRY_RMOBJECT");
    f->dump_unsigned("old_version", old_version);
    f->close_section();
  }
  void create() override {
    f->open_object_section("op");
    f->dump_string("code", "CREATE");
    f->close_section();
  }
  void update_snaps(const set<snapid_t> &snaps) override {
    f->open_object_section("op");
    f->dump_string("code", "UPDATE_SNAPS");
    f->dump_stream("snaps") << snaps;
    f->close_section();
  }
  void rollback_extents(
    const version_t gen,
    const vector<pair<uint64_t, uint64_t>> &extents,
    const uint64_t object_size,
    const vector<shard_id_set> &shards) override {
    f->open_object_section("op");
    f->dump_string("code", "ROLLBACK_EXTENTS");
    f->dump_unsigned("gen", gen);
    f->dump_unsigned("object_size", object_size);
    f->dump_stream("extents") << extents;
    f->dump_stream("shards") << shards;
    f->close_section();
  }
};

// 每条修改记录以单字节操作码选择后续载荷布局。
void ObjectModDesc::append_id(ModID id) {
  using ceph::encode;
  uint8_t _id(id);
  encode(_id, bl);
}

// 在追加数据之前记录原长度，供本地回滚使用。
void ObjectModDesc::append(uint64_t old_size) {
  // 已失去本地回滚能力或信息已收齐时不再追加旧长度。
  if (!can_local_rollback || rollback_info_completed) {
    return;
  }
  ENCODE_START(1, 1, bl);
  append_id(APPEND);
  encode(old_size, bl);
  ENCODE_FINISH(bl);
}

// 保存被覆盖属性原本的存在状态和内容。
void ObjectModDesc::setattrs(std::map<std::string, std::optional<ceph::buffer::list>> &old_attrs) {
  // 仅在仍需补充回滚信息时保留旧属性。
  if (!can_local_rollback || rollback_info_completed) {
    return;
  }
  ENCODE_START(1, 1, bl);
  append_id(SETATTRS);
  encode(old_attrs, bl);
  ENCODE_FINISH(bl);
}

// 记录可恢复的删除版本，返回本次是否写入删除描述。
bool ObjectModDesc::rmobject(version_t deletion_version) {
  // 无法回滚或已有完整描述时返回假，调用方无需再为此记录保留旧对象。
  if (!can_local_rollback || rollback_info_completed) {
    return false;
  }
  ENCODE_START(1, 1, bl);
  append_id(DELETE);
  encode(deletion_version, bl);
  ENCODE_FINISH(bl);
  // 删除已界定原对象的恢复来源，后续普通修改不能继续追加描述。
  rollback_info_completed = true;
  return true;
}

// 保存纠删码对象的映射修改序列及可选表头。
void ObjectModDesc::ec_omap(bool clear_omap, std::optional<ceph::buffer::list> omap_header,
                            std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &omap_updates) {
  // 这里只检查能否本地回滚，普通描述已收齐也可追加映射信息。
  if(!can_local_rollback) {
    return;
  }
  ENCODE_START(1, 1, bl);
  append_id(EC_OMAP);
  encode(clear_omap, bl);
  encode(omap_header, bl);
  encode(omap_updates, bl);
  ENCODE_FINISH(bl);
}

// 用独立操作码记录可能发生的删除，保留相应版本。
bool ObjectModDesc::try_rmobject(version_t deletion_version) {
  // 不能再接收回滚信息时不生成条件删除记录。
  if (!can_local_rollback || rollback_info_completed) {
    return false;
  }
  ENCODE_START(1, 1, bl);
  append_id(TRY_DELETE);
  encode(deletion_version, bl);
  ENCODE_FINISH(bl);
  // 成功写入条件删除后同样封闭普通修改描述。
  rollback_info_completed = true;
  return true;
}

// 标出修改前没有对象，回滚无需还原旧内容。
void ObjectModDesc::create() {
  // 已有完整记录时不能用创建标记覆盖先前的恢复依据。
  if (!can_local_rollback || rollback_info_completed) {
    return;
  }
  rollback_info_completed = true;
  ENCODE_START(1, 1, bl);
  append_id(CREATE);
  ENCODE_FINISH(bl);
}

// 保存更新前对象所属的快照集合。
void ObjectModDesc::update_snaps(const std::set<snapid_t> &old_snaps) {
  // 只为尚未收齐信息的可回滚操作保留旧集合。
  if (!can_local_rollback || rollback_info_completed) {
    return;
  }
  ENCODE_START(1, 1, bl);
  append_id(UPDATE_SNAPS);
  encode(old_snaps, bl);
  ENCODE_FINISH(bl);
}

// 记录精确对象长度和分片范围，供未按条带填充的对象回滚。
void ObjectModDesc::rollback_extents(const version_t gen,
				     const std::vector<std::pair<uint64_t, uint64_t>> &extents,
				     const uint64_t object_size,
				     const std::vector<shard_id_set> &shards) {
  // 范围回滚要求仍可追加描述，违反前提时直接触发断言。
  ceph_assert(can_local_rollback);
  ceph_assert(!rollback_info_completed);
  // 范围操作要求外层至少为第二版，内部第三版另带长度和分片。
  if (max_required_version < 2) {
    max_required_version = 2;
  }
  ENCODE_START(3, 2, bl);
  append_id(ROLLBACK_EXTENTS);
  encode(gen, bl);
  encode(extents, bl);
  encode(object_size, bl);
  encode(shards, bl);
  ENCODE_FINISH(bl);
}

// 旧式范围记录只包含保存旧数据的代次及区间。
void ObjectModDesc::rollback_extents(
   const version_t gen,
   const std::vector<std::pair<uint64_t, uint64_t>> &extents) {
  // 调用方必须事先保证允许本地回滚且描述尚未封闭。
  ceph_assert(can_local_rollback);
  ceph_assert(!rollback_info_completed);
  // 提高最低读取版本，防止只理解基础操作的读端误读范围记录。
  if (max_required_version < 2) {
    max_required_version = 2;
  }
  ENCODE_START(2, 2, bl);
  append_id(ROLLBACK_EXTENTS);
  encode(gen, bl);
  encode(extents, bl);
  ENCODE_FINISH(bl);
}

void ObjectModDesc::dump(Formatter *f) const
{
  f->open_object_section("object_mod_desc");
  f->dump_bool("can_local_rollback", can_local_rollback);
  f->dump_bool("rollback_info_completed", rollback_info_completed);
  {
    f->open_array_section("ops");
    DumpVisitor vis(f);
    visit(&vis);
    f->close_section();
  }
  f->close_section();
}

list<ObjectModDesc> ObjectModDesc::generate_test_instances()
{
  list<ObjectModDesc> o;
  map<string, std::optional<ceph::buffer::list> > attrs;
  attrs[OI_ATTR];
  attrs[SS_ATTR];
  attrs["asdf"];
  o.push_back(ObjectModDesc());
  o.back().append(100);
  o.back().setattrs(attrs);
  o.push_back(ObjectModDesc());
  o.back().rmobject(1001);
  o.push_back(ObjectModDesc());
  o.back().create();
  o.back().setattrs(attrs);
  o.push_back(ObjectModDesc());
  o.back().create();
  o.back().setattrs(attrs);
  o.back().mark_unrollbackable();
  o.back().append(1000);
  return o;
}

// 按内部操作要求的最低版本封装回滚能力、完成标志和记录流。
void ObjectModDesc::encode(ceph::buffer::list &_bl) const
{
  ENCODE_START(max_required_version, max_required_version, _bl);
  encode(can_local_rollback, _bl);
  encode(rollback_info_completed, _bl);
  encode(bl, _bl);
  ENCODE_FINISH(_bl);
}
// 恢复回滚状态并保留内部记录流，具体操作留到访问时解析。
void ObjectModDesc::decode(ceph::buffer::list::const_iterator &_bl)
{
  DECODE_START(2, _bl);
  max_required_version = struct_v;
  decode(can_local_rollback, _bl);
  decode(rollback_info_completed, _bl);
  decode(bl, _bl);
  // ensure bl does not pin a larger ceph::buffer in memory
  // 重整缓冲区并将长期保留的描述计入 PG 日志内存池。
  bl.rebuild();
  bl.reassign_to_mempool(mempool::mempool_osd_pglog);
  DECODE_FINISH(_bl);
}

// 设置干净区间数量上限，已有区间在后续裁剪时才受影响。
void ObjectCleanRegions::set_max_num_intervals(uint32_t num)
{
  max_num_intervals = num;
}

// 超过上限时舍弃最短的干净区间，宁可多恢复数据也不漏掉修改。
void ObjectCleanRegions::trim()
{
  // 每次删除后重新检查数量，直到剩余区间满足限制。
  while(clean_offsets.num_intervals() > max_num_intervals) {
    typename interval_set<uint64_t>::iterator shortest_interval = clean_offsets.begin();
    if (shortest_interval == clean_offsets.end())
      break;
    // 遍历当前区间找出最短者，等长时保留先选中的候选。
    for (typename interval_set<uint64_t>::iterator it = clean_offsets.begin();
        it != clean_offsets.end();
        ++it) {
      if (it.get_len() < shortest_interval.get_len())
        shortest_interval = it;
    }
    clean_offsets.erase(shortest_interval);
  }
}

// 只合并数据区间和 OMAP 的干净状态，保留当前记录的对象新建标志。
void ObjectCleanRegions::merge(const ObjectCleanRegions &other)
{
  clean_offsets.intersection_of(other.clean_offsets);
  // 两份记录都未改动映射时才允许复用原映射。
  clean_omap = clean_omap && other.clean_omap;
  // 求交可能把长区间切碎，需要重新限制区间数。
  trim();
}

// 从可复用范围中排除从指定字节偏移开始的修改长度。
void ObjectCleanRegions::mark_data_region_dirty(uint64_t offset, uint64_t len)
{
  interval_set<uint64_t> clean_region;
  // 先构造本次写入范围的补集，再与旧集合求交以保留既有脏区。
  clean_region.insert(0, (uint64_t)-1);
  clean_region.erase(offset, len);
  clean_offsets.intersection_of(clean_region);
  // 写入可能将一个连续范围分成两段，需再次裁剪。
  trim();
}

// 只有整个请求范围都包含在干净集合中才可跳过恢复。
bool ObjectCleanRegions::is_clean_region(uint64_t offset, uint64_t len) const
{
  return clean_offsets.contains(offset, len);
}

// 单独使映射失效，不改变数据区间。
void ObjectCleanRegions::mark_omap_dirty()
{
  clean_omap = false;
}

// 标记对象为新建，恢复时不能假设目标已有旧对象。
void ObjectCleanRegions::mark_object_new()
{
  new_object = true;
}

// 缺少可靠的增量依据时同时放弃数据、映射和旧对象存在性假设。
void ObjectCleanRegions::mark_fully_dirty()
{
  mark_data_region_dirty(0, (uint64_t)-1);
  mark_omap_dirty();
  mark_object_new();
}

// 在表示的整个偏移空间内取补集，结果尚未按实际对象大小裁切。
interval_set<uint64_t> ObjectCleanRegions::get_dirty_regions() const
{
   interval_set<uint64_t> dirty_region;
   dirty_region.insert(0, (uint64_t)-1);
   dirty_region.subtract(clean_offsets);
   return dirty_region;
}

// 将内部可复用标志反转为是否需要恢复映射。
bool ObjectCleanRegions::omap_is_dirty() const
{
  return !clean_omap;
}

// 依据新建标志判断能否假定旧对象存在，这里不查询存储。
bool ObjectCleanRegions::object_is_exist() const
{
  return !new_object;
}

// 将可复用的字节范围、映射状态和对象新建标志一起保存。
void ObjectCleanRegions::encode(bufferlist &bl) const
{
  ENCODE_START(1, 1, bl);
  using ceph::encode;
  encode(clean_offsets, bl);
  encode(clean_omap, bl);
  encode(new_object, bl);
  ENCODE_FINISH(bl);
}

// 直接还原记录中的干净范围及两个独立标志。
void ObjectCleanRegions::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(1, bl);
  using ceph::decode;
  decode(clean_offsets, bl);
  decode(clean_omap, bl);
  decode(new_object, bl);
  DECODE_FINISH(bl);
}

void ObjectCleanRegions::dump(Formatter *f) const
{
  f->open_object_section("object_clean_regions");
  f->dump_stream("clean_offsets") << clean_offsets;
  f->dump_bool("clean_omap", clean_omap);
  f->dump_bool("new_object", new_object);
  f->close_section();
}

list<ObjectCleanRegions> ObjectCleanRegions::generate_test_instances()
{
  list<ObjectCleanRegions> o;
  o.push_back(ObjectCleanRegions());
  o.push_back(ObjectCleanRegions());
  o.back().mark_data_region_dirty(4096, 40960);
  o.back().mark_omap_dirty();
  o.back().mark_object_new();
  return o;
}

std::string ObjectCleanRegions::fmt_print() const
{
  return fmt::format("clean_offsets: {}, clean_omap: {}, new_object: {}",
                     clean_offsets, clean_omap, new_object);
}

ostream& operator<<(ostream& out, const ObjectCleanRegions& ocr)
{
  return out << ocr.fmt_print();
}

// -- pg_log_op_return_item_t --

// 为重复请求保存单个子操作的返回值和输出字节。
void pg_log_op_return_item_t::encode(ceph::buffer::list& p) const {
  using ceph::encode;
  encode(rval, p);
  encode(bl, p);
}

// 恢复一个子操作结果，外层向量维持原请求顺序。
void pg_log_op_return_item_t::decode(ceph::buffer::list::const_iterator& p) {
  using ceph::decode;
  decode(rval, p);
  decode(bl, p);
}

void pg_log_op_return_item_t::dump(ceph::Formatter *f) const {
  f->dump_int("rval", rval);
  f->dump_unsigned("bl_length", bl.length());
}

std::ostream& operator<<(std::ostream& out, const pg_log_op_return_item_t& i) {
  return out << "r=" << i.rval << "+" << i.bl.length() << "b";
}

// -- pg_log_entry_t --

// 普通日志键取内部 PG 版本，按请求号查重另由日志索引完成。
string pg_log_entry_t::get_key_name() const
{
  return version.get_key_name();
}

// 为单条持久化日志封装原始载荷及其校验值。
void pg_log_entry_t::encode_with_checksum(ceph::buffer::list& bl) const
{
  using ceph::encode;
  ceph::buffer::list ebl(sizeof(*this)*2);
  // 先完整编码到独立缓冲区，防止把目标缓冲区已有内容算入校验。
  this->encode(ebl);
  // 校验只覆盖条目本身，不包括外层长度和随后写入的校验值。
  __u32 crc = ebl.crc32c(0);
  encode(ebl, bl);
  encode(crc, bl);
}

// 读取带校验的日志记录，验证通过后才解析对象和版本字段。
void pg_log_entry_t::decode_with_checksum(ceph::buffer::list::const_iterator& p)
{
  using ceph::decode;
  ceph::buffer::list bl;
  decode(bl, p);
  __u32 crc;
  decode(crc, p);
  // 校验不符直接抛出损坏输入异常，不能把该条目用作去重依据。
  if (crc != bl.crc32c(0))
    throw ceph::buffer::malformed_input("bad checksum on pg_log_entry_t");
  auto q = bl.cbegin();
  // 在已验证的载荷内单独推进解码游标。
  this->decode(q);
}

// 用一条日志关联对象变更、内部版本、原请求及可重放的回复。
void pg_log_entry_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(15, 4, bl);
  // 操作类型决定后续版本和返回码槽位，对象标识确定变更作用的对象。
  encode(op, bl);
  encode(soid, bl);
  // 这个版本用于排序和等待提交，能查到记录本身不能证明写入已提交。
  encode(version, bl);

  /**
   * Added with reverting_to:
   * Previous code used prior_version to encode
   * what we now call reverting_to.  This will
   * allow older code to decode reverting_to
   * into prior_version as expected.
   */
  // 丢失回退操作把目标版本放在旧读端预期的前版槽位。
  if (op == LOST_REVERT)
    encode(reverting_to, bl);
  else
    encode(prior_version, bl);

  // 普通日志仅为 MODIFY、DELETE、ERROR 和 REPLACE 的非空请求号建立主请求索引。
  encode(reqid, bl);
  encode(mtime, bl);
  // 回退操作额外保存真正的前一版本，避免与回退目标混淆。
  if (op == LOST_REVERT)
    encode(prior_version, bl);
  encode(snaps, bl);
  // 用户可见版本独立于内部版本，重复回复需要保留原值。
  encode(user_version, bl);
  // 回滚描述记录如何撤销本次修改，能否本地回滚取决于描述中的标志。
  encode(mod_desc, bl);
  // 随对象复制来的请求各自保留用户版本，查重时共用本条日志的内部版本。
  encode(extra_reqids, bl);
  // ERROR 条目让重试能取回原错误，不进入恢复用的对象索引。
  if (op == ERROR)
    encode(return_code, bl);
  // 列表非空才写下标到错误码的映射，查重时本条日志的负返回码优先。
  if (!extra_reqids.empty())
    encode(extra_reqid_return_codes, bl);
  // 保留仍可复用的区域，供缺失对象增量恢复。
  encode(clean_regions, bl);
  // 普通操作的整体结果放在干净区间之后。
  if (op != ERROR)
    encode(return_code, bl);
  // 普通写只在允许 RETURNVEC 时填入子操作结果，空向量也要编码长度。
  encode(op_returns, bl);
  // 纠删码部分写可列出涉及的分片，空集合表示按全部分片写入处理。
  encode(written_shards, bl);
  // 第二个集合仅占位，读端仍需按集合格式消费。
  shard_id_set unused;
  encode(unused, bl);
  ENCODE_FINISH(bl);
}

// 按历史布局恢复日志，缺失恢复依据时采用保守策略。
void pg_log_entry_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(15, 4, 4, bl);
  decode(op, bl);
  // 最早的对象标识只提供名称和快照，无法直接用于哈希定位。
  if (struct_v < 2) {
    sobject_t old_soid;
    decode(old_soid, bl);
    soid.oid = old_soid.oid;
    soid.snap = old_soid.snap;
    invalid_hash = true;
  } else {
    decode(soid, bl);
  }
  // 第三版以前的哈希即使存在也不能作为可靠路由依据。
  if (struct_v < 3)
    invalid_hash = true;
  decode(version, bl);

  // 第六版起回退操作把首个历史版本解释为回退目标。
  if (struct_v >= 6 && op == LOST_REVERT)
    decode(reverting_to, bl);
  else
    decode(prior_version, bl);

  // 请求号对应原始操作，重试匹配时无需重新解释对象内容。
  decode(reqid, bl);

  decode(mtime, bl);
  // 第五版之前的池标识需要外层补全。
  if (struct_v < 5)
    invalid_pool = true;

  // 新版另读原先版本，旧版只能复用唯一保存的历史版本。
  if (op == LOST_REVERT) {
    if (struct_v >= 6) {
      decode(prior_version, bl);
    } else {
      reverting_to = prior_version;
    }
  }
  // 旧版只有克隆操作带快照载荷，其他操作不能多读这一段。
  if (struct_v >= 7 ||  // for v >= 7, this is for all ops.
      op == CLONE) {    // for v < 7, it's only present for CLONE.
    decode(snaps, bl);
    // ensure snaps does not pin a larger ceph::buffer in memory
    // 将长期持有的快照数据整理后计入 PG 日志内存池。
    snaps.rebuild();
    snaps.reassign_to_mempool(mempool::mempool_osd_pglog);
  }

  // 缺少独立用户版本时借用内部版本的序号部分。
  if (struct_v >= 8)
    decode(user_version, bl);
  else
    user_version = version.version;

  // 没有修改描述的历史记录无法据此执行本地回滚。
  if (struct_v >= 9)
    decode(mod_desc, bl);
  else
    mod_desc.mark_unrollbackable();
  // 第十版开始保留附带请求号及其用户版本。
  if (struct_v >= 10)
    decode(extra_reqids, bl);
  // 错误条目只从旧位置恢复返回码。
  if (struct_v >= 11 && op == ERROR)
    decode(return_code, bl);
  // 附带返回码同时依赖版本和非空请求列表，顺序须与编码端一致。
  if (struct_v >= 12 && !extra_reqids.empty())
    decode(extra_reqid_return_codes, bl);
  // 旧记录没有干净区域证明，恢复时按整个对象失效处理。
  if (struct_v >= 13)
    decode(clean_regions, bl);
  else
    clean_regions.mark_fully_dirty();
  // 第十四版起非 ERROR 条目也有整体返回码，所有类型都带可为空的结果向量。
  if (struct_v >= 14) {
    // 错误条目已经读过整体返回码，直接进入分项结果。
    if (op != ERROR) {
      decode(return_code, bl);
    }
    // 允许返回分项结果的请求可据此复原各子操作的返回值和数据。
    decode(op_returns, bl);
  }
  // 第十五版增加写入分片集合，后面的保留集合也要消费。
  if (struct_v >= 15) {
    decode(written_shards, bl);
    shard_id_set unused;
    decode(unused, bl);
  }
  DECODE_FINISH(bl);
}

void pg_log_entry_t::dump(Formatter *f) const
{
  f->dump_string("op", get_op_name());
  f->dump_stream("object") << soid;
  f->dump_stream("version") << version;
  f->dump_stream("prior_version") << prior_version;
  f->dump_stream("reqid") << reqid;
  f->open_array_section("extra_reqids");
  uint32_t idx = 0;
  for (auto p = extra_reqids.begin();
       p != extra_reqids.end();
       ++idx, ++p) {
    f->open_object_section("extra_reqid");
    f->dump_stream("reqid") << p->first;
    f->dump_stream("user_version") << p->second;
    auto it = extra_reqid_return_codes.find(idx);
    if (it != extra_reqid_return_codes.end()) {
      f->dump_int("return_code", it->second);
    }
    f->close_section();
  }
  f->close_section();
  f->dump_stream("mtime") << mtime;
  f->dump_int("return_code", return_code);
  if (!op_returns.empty()) {
    f->open_array_section("op_returns");
    for (auto& i : op_returns) {
      f->dump_object("op", i);
    }
    f->close_section();
  }
  if (snaps.length() > 0) {
    vector<snapid_t> v;
    ceph::buffer::list c = snaps;
    auto p = c.cbegin();
    try {
      using ceph::decode;
      decode(v, p);
    } catch (...) {
      v.clear();
    }
    f->open_object_section("snaps");
    for (auto p = v.begin(); p != v.end(); ++p)
      f->dump_unsigned("snap", *p);
    f->close_section();
  }
  f->dump_stream("written_shards") << written_shards;
  {
    f->open_object_section("mod_desc");
    mod_desc.dump(f);
    f->close_section();
  }
  {
    f->open_object_section("clean_regions");
    clean_regions.dump(f);
    f->close_section();
  }
}

list<pg_log_entry_t> pg_log_entry_t::generate_test_instances()
{
  list<pg_log_entry_t> o;
  o.push_back(pg_log_entry_t());
  hobject_t oid(object_t("objname"), "key", 123, 456, 0, "");
  o.push_back(pg_log_entry_t(MODIFY, oid, eversion_t(1,2), eversion_t(3,4),
			     1, osd_reqid_t(entity_name_t::CLIENT(777), 8, 999),
			     utime_t(8,9), 0));
  o.push_back(pg_log_entry_t(ERROR, oid, eversion_t(1,2), eversion_t(3,4),
			     1, osd_reqid_t(entity_name_t::CLIENT(777), 8, 999),
			     utime_t(8,9), -ENOENT));
  return o;
}

ostream& operator<<(ostream& out, const pg_log_entry_t& e)
{
  return out << e.fmt_print();
}

std::string pg_log_entry_t::fmt_print() const
{
  std::string pos_op_returns{};
  if (!op_returns.empty()) {
    pos_op_returns = fmt::format(" {}", op_returns);
  }

  std::string pos_snaps{};
  if (snaps.length()) {
    std::vector<snapid_t> decoded_snaps;
    ceph::buffer::list c = snaps;
    auto p = c.cbegin();
    try {
      ::decode(decoded_snaps, p);
    } catch (...) {
      decoded_snaps.clear();
    }
    pos_snaps = fmt::format(" snaps {}", decoded_snaps);
  }

  return fmt::format(
      "{} ({}) {:<8} {} by {} {} {}{}{} ObjectCleanRegions {}", version,
      prior_version, get_op_name(), soid, reqid, mtime, return_code,
      pos_op_returns, pos_snaps, clean_regions);
}

// -- pg_log_dup_t --

// 精简去重键在定长版本前加独立前缀，与普通日志键分开排序。
std::string pg_log_dup_t::get_key_name() const
{
  static const char prefix[] = "dup_";
  std::string key(36, ' ');
  memcpy(&key[0], prefix, 4);
  // 复用相同的时期和序号宽度，使前缀内仍按版本排列。
  version.get_key_name(&key[4]);
  key.resize(35); // remove the null terminator
  return key;
}

// 普通日志裁剪后用精简记录保留识别重试和重建回复所需的信息。
void pg_log_dup_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(2, 1, bl);
  // 请求号用于匹配，内部版本用于等待，用户版本用于原样应答。
  encode(reqid, bl);
  encode(version, bl);
  encode(user_version, bl);
  // PGLog 裁剪时为附带请求单建的记录只保留整体返回码，分项结果向量为空。
  encode(return_code, bl);
  encode(op_returns, bl);
  ENCODE_FINISH(bl);
}

// 还原去重索引所需的请求号和命中后应返回的历史结果。
void pg_log_dup_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(2, bl);
  decode(reqid, bl);
  // 内部版本供主 PG 判断提交进度，用户版本用于构造回复。
  decode(version, bl);
  decode(user_version, bl);
  decode(return_code, bl);
  // 第一版没有分项结果向量，只能读到整体返回码。
  if (struct_v >= 2) {
    decode(op_returns, bl);
  }
  DECODE_FINISH(bl);
}

void pg_log_dup_t::dump(Formatter *f) const
{
  f->dump_stream("reqid") << reqid;
  f->dump_stream("version") << version;
  f->dump_stream("user_version") << user_version;
  f->dump_stream("return_code") << return_code;
  if (!op_returns.empty()) {
    f->open_array_section("op_returns");
    for (auto& i : op_returns) {
      f->dump_object("op", i);
    }
    f->close_section();
  }
}

list<pg_log_dup_t> pg_log_dup_t::generate_test_instances()
{
  list<pg_log_dup_t> o;
  o.push_back(pg_log_dup_t());
  o.push_back(pg_log_dup_t(eversion_t(1,2),
			   1,
			   osd_reqid_t(entity_name_t::CLIENT(777), 8, 999),
			   0));
  o.push_back(pg_log_dup_t(eversion_t(1,2),
			   2,
			   osd_reqid_t(entity_name_t::CLIENT(777), 8, 999),
			   -ENOENT));
  return o;
}


std::ostream& operator<<(std::ostream& out, const pg_log_dup_t& e) {
  out << "log_dup(reqid=" << e.reqid <<
    " v=" << e.version << " uv=" << e.user_version <<
    " rc=" << e.return_code;
  if (!e.op_returns.empty()) {
    out << " " << e.op_returns;
  }
  return out << ")";
}


// -- pg_log_t --

// out: pg_log_t that only has entries that apply to import_pgid using curmap
// reject: Entries rejected from "in" are in the reject.log.  Other fields not set.
void pg_log_t::filter_log(spg_t import_pgid, const OSDMap &curmap,
  const string &hit_set_namespace, const pg_log_t &in,
  pg_log_t &out, pg_log_t &reject)
{
  out = in;
  out.log.clear();
  reject.log.clear();

  for (auto i = in.log.cbegin(); i != in.log.cend(); ++i) {

    // Reject pg log entries for temporary objects
    if (i->soid.is_temp()) {
      reject.log.push_back(*i);
      continue;
    }

    if (i->soid.nspace != hit_set_namespace) {
      object_t oid = i->soid.oid;
      object_locator_t loc(i->soid);
      pg_t raw_pgid = curmap.object_locator_to_pg(oid, loc);
      pg_t pgid = curmap.raw_pg_to_pg(raw_pgid);

      if (import_pgid.pgid == pgid) {
        out.log.push_back(*i);
      } else {
        reject.log.push_back(*i);
      }
    } else {
      out.log.push_back(*i);
    }
  }
}

// 将日志边界、普通记录、回滚水位和精简去重记录一起传输。
void pg_log_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(7, 3, bl);
  // 普通日志覆盖尾界之后到头版本为止的变更，精简记录可早于该范围。
  encode(head, bl);
  encode(tail, bl);
  encode(log, bl);
  // 可回滚到的位置与回滚信息已裁剪到的位置分别记录。
  encode(can_rollback_to, bl);
  encode(rollback_info_trimmed_to, bl);
  encode(dups, bl);
  ENCODE_FINISH(bl);
}
 
// 兼容旧 PG 日志的额外字段和缺失的池号。
void pg_log_t::decode(ceph::buffer::list::const_iterator &bl, int64_t pool)
{
  DECODE_START_LEGACY_COMPAT_LEN(7, 3, 3, bl);
  decode(head, bl);
  decode(tail, bl);
  // 早期积压日志标志已废弃，仍须读过才能定位条目列表。
  if (struct_v < 2) {
    bool backlog;
    decode(backlog, bl);
  }
  decode(log, bl);
  // 第五版才显式携带可回滚边界。
  if (struct_v >= 5)
    decode(can_rollback_to, bl);

  // 缺少回滚信息裁剪水位时以日志尾界为准。
  if (struct_v >= 6)
    decode(rollback_info_trimmed_to, bl);
  else
    rollback_info_trimmed_to = tail;

  // 第七版起单独传递被裁剪条目的去重结果。
  if (struct_v >= 7)
    decode(dups, bl);

  DECODE_FINISH(bl);

  // handle hobject_t format change
  // 老格式仅为缺池号的普通对象补入外层池号，保留最大对象哨兵。
  if (struct_v < 4) {
    for (auto i = log.begin(); i != log.end(); ++i) {
      if (!i->soid.is_max() && i->soid.pool == -1)
	i->soid.pool = pool;
    }
  }
}

void pg_log_t::dump(Formatter *f) const
{
  f->dump_stream("head") << head;
  f->dump_stream("tail") << tail;
  f->open_array_section("log");
  for (auto p = log.cbegin(); p != log.cend(); ++p) {
    f->open_object_section("entry");
    p->dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("dups");
  for (const auto& entry : dups) {
    f->open_object_section("entry");
    entry.dump(f);
    f->close_section();
  }
  f->close_section();
}

list<pg_log_t> pg_log_t::generate_test_instances()
{
  list<pg_log_t> o;
  o.emplace_back();

  // this is nonsensical:
  o.emplace_back();
  o.back().head = eversion_t(1,2);
  o.back().tail = eversion_t(3,4);
  for (auto& p : pg_log_entry_t::generate_test_instances()) {
    o.back().log.push_back(p);
  }
  return o;
}

// 复制日志后按目标头版本补齐保留窗口内的去重记录。
static void _handle_dups(CephContext* cct, pg_log_t &target, const pg_log_t &other, unsigned maxdups)
{
  // 窗口限制版本序号跨度，同一版本可保留多条记录，头序号不足窗口宽度时下界取零。
  auto earliest_dup_version =
	        target.head.version < maxdups ? 0u : target.head.version - maxdups + 1;
  lgeneric_subdout(cct, osd, 20) << __func__ << " earliest_dup_version "
				 << earliest_dup_version << dendl;

  // 先复制源日志中已经精简且仍落在窗口内的记录。
  for (auto d = other.dups.cbegin(); d != other.dups.cend(); ++d) {
    if (d->version.version >= earliest_dup_version) {
      lgeneric_subdout(cct, osd, 20)
	      << "copy_up_to/copy_after copy dup version "
	      << d->version << dendl;
      // 已有精简记录直接复制，保留原返回码及分项结果。
      target.dups.push_back(pg_log_dup_t(*d));
    }
  }

  // 再从旧到新检查未随普通日志复制的前缀。
  for (auto i = other.log.cbegin(); i != other.log.cend(); ++i) {
    ceph_assert(i->version > other.tail);
    // 超过目标尾界的条目已经作为普通日志保留，无需再转成去重记录。
    if (i->version > target.tail)
      break;
    // 仅为仍在窗口内的旧条目提取原请求及回复。
    if (i->version.version >= earliest_dup_version) {
      lgeneric_subdout(cct, osd, 20)
		<< "copy_up_to/copy_after copy dup from log version "
		<< i->version << dendl;
      // 每条普通日志只转出主请求，PGLog 裁剪时才会另为附带请求生成记录。
      target.dups.push_back(pg_log_dup_t(*i));
    }
  }
}


// 复制严格晚于指定版本的日志后缀，并保留有限的更早去重信息。
void pg_log_t::copy_after(CephContext* cct, const pg_log_t &other, eversion_t v)
{
  // 先沿用源回滚边界和日志范围，遇到截断点再收紧尾界。
  can_rollback_to = other.can_rollback_to;
  head = other.head;
  tail = other.tail;
  lgeneric_subdout(cct, osd, 20) << __func__ << " v " << v
				 << " dups.size()=" << dups.size()
				 << " other.dups.size()=" << other.dups.size() << dendl;
  // 从最新条目逆向扫描，头插使结果仍按版本递增。
  for (auto i = other.log.crbegin(); i != other.log.crend(); ++i) {
    ceph_assert(i->version > other.tail);
    // 首个不晚于请求边界的版本只作为尾界，不进入普通日志。
    if (i->version <= v) {
      // make tail accurate.
      tail = i->version;
      break;
    }
    lgeneric_subdout(cct, osd, 20) << __func__ << " copy log version " << i->version << dendl;
    log.push_front(*i);
  }
  // 按已确定的目标尾界补齐去重窗口，避免重试依赖完整旧日志。
  _handle_dups(cct, *this, other, cct->_conf->osd_pg_log_dups_tracked);
  lgeneric_subdout(cct, osd, 20) << __func__ << " END v " << v
				 << " dups.size()=" << dups.size()
				 << " other.dups.size()=" << other.dups.size() << dendl;
}

// 复制最近至多指定条数的普通日志，去重窗口另行计算。
void pg_log_t::copy_up_to(CephContext* cct, const pg_log_t &other, int max)
{
  can_rollback_to = other.can_rollback_to;
  int n = 0;
  head = other.head;
  tail = other.tail;
  lgeneric_subdout(cct, osd, 20) << __func__ << " max " << max
				<< " dups.size()=" << dups.size()
				<< " other.dups.size()=" << other.dups.size() << dendl;
  // 逆序选取最新记录，保留源日志的正向排列。
  for (auto i = other.log.crbegin(); i != other.log.crend(); ++i) {
    ceph_assert(i->version > other.tail);
    // 达到数量限制后把首个未选中的版本设为排他尾界。
    if (n++ >= max) {
      tail = i->version;
      break;
    }
    lgeneric_subdout(cct, osd, 20) << __func__ << " copy log version " << i->version << dendl;
    log.push_front(*i);
  }
  // 即使普通条数限制为零，仍按配置决定要带走的历史回复。
  _handle_dups(cct, *this, other, cct->_conf->osd_pg_log_dups_tracked);
  lgeneric_subdout(cct, osd, 20) << __func__ << " END max " << max
				 << " dups.size()=" << dups.size()
				 << " other.dups.size()=" << other.dups.size() << dendl;
}

ostream& pg_log_t::print(ostream& out) const
{
  out << *this << std::endl;
  for (auto p = log.cbegin(); p != log.cend(); ++p)
    out << *p << std::endl;
  for (const auto& entry : dups) {
    out << " dup entry: " << entry << std::endl;
  }
  return out;
}

std::ostream& operator<<(std::ostream& out, const pg_log_t& log)
{
  out << "log((" << log.tail << "," << log.head << "], crt="
      << log.get_can_rollback_to() << ")";
  return out;
}

// -- pg_missing_item -

// 按对端能力选择是否在缺失项中附带可复用区域。
void pg_missing_item::encode(ceph::buffer::list& bl, uint64_t features) const {
  using ceph::encode;
  if (HAVE_FEATURE(features, SERVER_OCTOPUS)) {
    // encoding a zeroed eversion_t to differentiate between OSD_RECOVERY_DELETES、
    // SERVER_OCTOPUS and legacy unversioned encoding - a need value of 0'0 is not
    // possible. This can be replaced with the legacy encoding
    // 新布局在空版本后再写全一哨兵，实际所需版本随其后。
    encode(eversion_t(), bl);
    encode(eversion_t(-1, -1), bl);
    // 所需版本标明恢复目标，已有版本描述本地可以利用的起点。
    encode(need, bl);
    encode(have, bl);   
    encode(static_cast<uint8_t>(flags), bl);
    encode(clean_regions, bl);
  } else {
    // 旧布局第二个版本直接表示恢复目标，不带干净区域。
    encode(eversion_t(), bl);
    encode(need, bl);
    encode(have, bl);
    encode(static_cast<uint8_t>(flags), bl);
  }
}

// 通过第二个版本槽位识别缺失记录布局。
void pg_missing_item::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  eversion_t e, l;
  decode(e, bl);
  decode(l, bl);
  // 遇到扩展标记后才读取所需版本、已有版本和可复用区域。
  if(l == eversion_t(-1, -1)) {
    // support all
    decode(need, bl);
    decode(have, bl);
    uint8_t f;
    decode(f, bl);
    flags = static_cast<missing_flags_t>(f);
    decode(clean_regions, bl);
  } else {
    // support OSD_RECOVERY_DELETES
    // 老布局已读到所需版本，接下来只需消费已有版本和标志。
    need = l;
    decode(have, bl);
    uint8_t f;
    decode(f, bl);
    flags = static_cast<missing_flags_t>(f); 
    // 没有区间信息就不能假设目标保留了任何干净数据。
    clean_regions.mark_fully_dirty();
  }
}

void pg_missing_item::dump(ceph::Formatter *f) const {
  f->dump_stream("need") << need;
  f->dump_stream("have") << have;
  f->dump_stream("flags") << flag_str();
  f->dump_stream("clean_regions") << clean_regions;
}

ostream& operator<<(ostream& out, const pg_missing_item& i)
{
  out << i.need;
  if (i.have != eversion_t())
    out << "(" << i.have << ")";
  out << " flags = " << i.flag_str()
      << " " << i.clean_regions;
  return out;
}

// -- pg_nls_response_template --

template<>
void pg_nls_response_template<librados::ListObjectImpl>::dump(ceph::Formatter *f) const {
  f->dump_stream("handle") << handle;
  f->open_array_section("entries");
  for (auto p = entries.begin(); p != entries.end(); ++p) {
    f->open_object_section("object");
    f->dump_string("namespace", p->nspace);
    f->dump_string("object", p->oid);
    f->dump_string("key", p->locator);
    f->close_section();
  }
  f->close_section();
}

template<>
std::list<pg_nls_response_template<librados::ListObjectImpl>> pg_nls_response_template<librados::ListObjectImpl>::generate_test_instances() {
  std::list<pg_nls_response_template<librados::ListObjectImpl>> o;
  o.emplace_back();
  o.emplace_back();
  o.back().handle = hobject_t(object_t("hi"), "key", 1, 2, -1, "");
  o.back().entries.push_back(librados::ListObjectImpl("", "one", ""));
  o.back().entries.push_back(librados::ListObjectImpl("", "two", "twokey"));
  o.back().entries.push_back(librados::ListObjectImpl("", "three", ""));
  o.emplace_back();
  o.back().handle = hobject_t(object_t("hi"), "key", 3, 4, -1, "");
  o.back().entries.push_back(librados::ListObjectImpl("n1", "n1one", ""));
  o.back().entries.push_back(librados::ListObjectImpl("n1", "n1two", "n1twokey"));
  o.back().entries.push_back(librados::ListObjectImpl("n1", "n1three", ""));
  o.emplace_back();
  o.back().handle = hobject_t(object_t("hi"), "key", 5, 6, -1, "");
  o.back().entries.push_back(librados::ListObjectImpl("", "one", ""));
  o.back().entries.push_back(librados::ListObjectImpl("", "two", "twokey"));
  o.back().entries.push_back(librados::ListObjectImpl("", "three", ""));
  o.back().entries.push_back(librados::ListObjectImpl("n1", "n1one", ""));
  o.back().entries.push_back(librados::ListObjectImpl("n1", "n1two", "n1twokey"));
  o.back().entries.push_back(librados::ListObjectImpl("n1", "n1three", ""));
  return o;
}

// -- pg_missing_set -

// 序列化按对象索引的缺失表，并标明其中是否可能包含删除。
template <bool TrackChanges>
void pg_missing_set<TrackChanges>::encode(ceph::buffer::list &bl, uint64_t features) const {
  ENCODE_START(5, 2, bl)
  encode(missing, bl, features);
  encode(may_include_deletes, bl);
  ENCODE_FINISH(bl);
}

// 替换缺失表时跟踪受影响对象，并按所需版本建立反向索引。
template <bool TrackChanges>
void pg_missing_set<TrackChanges>::decode(ceph::buffer::list::const_iterator &bl, int64_t pool) {
  // 先登记旧键，让本次消失的对象也能被变更跟踪器发现。
  for (auto const &i: missing)
    tracker.changed(i.first);
  DECODE_START_LEGACY_COMPAT_LEN(5, 2, 2, bl);
  decode(missing, bl);
  // 第四版起才明确标识删除也可能进入缺失集合。
  if (struct_v >= 4) {
    // 此标志允许缺失表表示尚未应用的删除，不能将所有缺项都解释为需要复制数据。
    decode(may_include_deletes, bl);
  }
  DECODE_FINISH(bl);

  // 旧键缺少池号时需重新插入，因为有序映射的键不能原地修改。
  if (struct_v < 3) {
    // Handle hobject_t upgrade
    std::map<hobject_t, item> tmp;
    for (std::map<hobject_t, item>::iterator i =
           missing.begin();
         i != missing.end();
      ) {
      // 只修复缺失池号的普通对象，跳过最大对象哨兵。
      if (!i->first.is_max() && i->first.pool == -1) {
        hobject_t to_insert(i->first);
        to_insert.pool = pool;
        tmp[to_insert] = i->second;
        // 先推进迭代器再删除旧键，避免遍历时访问失效位置。
        missing.erase(i++);
      } else {
        ++i;
      }
    }
    // 扫描结束后统一放回修正过的键。
    missing.insert(tmp.begin(), tmp.end());
  }

  // 使用最终对象标识建立从所需版本到缺失对象的反向查找。
  for (std::map<hobject_t,item>::iterator it =
         missing.begin();
       it != missing.end();
       ++it) {
    rmissing_insert(it->second.need, it->first);
  }
  // 再登记新表全部键，覆盖新增和内容变化的对象。
  for (auto const &i: missing)
    tracker.changed(i.first);
}

template <bool TrackChanges>
void pg_missing_set<TrackChanges>::dump(ceph::Formatter *f) const {
  f->open_array_section("missing");
  for (std::map<hobject_t,item>::const_iterator p =
         missing.begin(); p != missing.end(); ++p) {
    f->open_object_section("item");
    f->dump_stream("object") << p->first;
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->dump_bool("may_include_deletes", may_include_deletes);
}

template class pg_missing_set<false>;
template class pg_missing_set<true>;

// -- object_copy_cursor_t --

// 记录分段复制的属性完成标志、数据字节偏移和映射键位置。
void object_copy_cursor_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(attr_complete, bl);
  encode(data_offset, bl);
  encode(data_complete, bl);
  encode(omap_offset, bl);
  encode(omap_complete, bl);
  ENCODE_FINISH(bl);
}

// 恢复各部分的独立游标，不能仅由数据复制完成推断整个对象完成。
void object_copy_cursor_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(attr_complete, bl);
  decode(data_offset, bl);
  decode(data_complete, bl);
  decode(omap_offset, bl);
  decode(omap_complete, bl);
  DECODE_FINISH(bl);
}

void object_copy_cursor_t::dump(Formatter *f) const
{
  f->dump_unsigned("attr_complete", (int)attr_complete);
  f->dump_unsigned("data_offset", data_offset);
  f->dump_unsigned("data_complete", (int)data_complete);
  f->dump_string("omap_offset", omap_offset);
  f->dump_unsigned("omap_complete", (int)omap_complete);
}

list<object_copy_cursor_t> object_copy_cursor_t::generate_test_instances()
{
  list<object_copy_cursor_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().attr_complete = true;
  o.back().data_offset = 123;
  o.emplace_back();
  o.back().attr_complete = true;
  o.back().data_complete = true;
  o.back().omap_offset = "foo";
  o.emplace_back();
  o.back().attr_complete = true;
  o.back().data_complete = true;
  o.back().omap_complete = true;
  return o;
}

// -- object_copy_data_t --

// 将本轮复制载荷与续传位置及对象元数据一起编码。
void object_copy_data_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  ENCODE_START(9, 5, bl);
  encode(size, bl);
  encode(mtime, bl);
  encode(attrs, bl);
  encode(data, bl);
  encode(omap_data, bl);
  // 游标描述本批之后的复制进度，映射表头独立于键值载荷。
  encode(cursor, bl);
  encode(omap_header, bl);
  encode(snaps, bl);
  encode(snap_seq, bl);
  encode(flags, bl);
  encode(data_digest, bl);
  encode(omap_digest, bl);
  // 普通 COPY_GET 只在最后一批附上至多十个请求号及用户版本，缺对象的回复也会查历史。
  encode(reqids, bl);
  // 截断序号和字节边界随对象传到目标端，与请求历史是否为空无关。
  encode(truncate_seq, bl);
  encode(truncate_size, bl);
  // 按 reqids 下标传递已记录的错误码，复制载荷中没有逐个请求的子操作输出。
  encode(reqid_return_codes, bl);
  // 观察者地址也需遵循对端支持的编码特性。
  encode(watchers, bl, features);
  ENCODE_FINISH(bl);
}

// 统一读取旧式映射容器和新版已编码的复制载荷。
void object_copy_data_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(9, bl);
  // 第五版以前还需消费废弃分类并转换原始映射表。
  if (struct_v < 5) {
    // old
    decode(size, bl);
    decode(mtime, bl);
    {
      string category;
      decode(category, bl);  // no longer used
    }
    decode(attrs, bl);
    decode(data, bl);
    {
      map<string,ceph::buffer::list> omap;
      decode(omap, bl);
      // 先清空目标缓冲区，旧映射为空时不生成额外内容。
      omap_data.clear();
      if (!omap.empty()) {
	using ceph::encode;
	// 把旧键值表重新编码为当前复制流程接收的字节流。
	encode(omap, omap_data);
      }
    }
    decode(cursor, bl);
    // 映射表头和快照信息分别从第二版和第三版开始提供。
    if (struct_v >= 2)
      decode(omap_header, bl);
    if (struct_v >= 3) {
      decode(snaps, bl);
      decode(snap_seq, bl);
    } else {
      // 缺少快照信息时清空列表并归零序号。
      snaps.clear();
      snap_seq = 0;
    }
    // 第四版开始同时提供标志和两类摘要。
    if (struct_v >= 4) {
      decode(flags, bl);
      decode(data_digest, bl);
      decode(omap_digest, bl);
    }
  } else {
    // current
    decode(size, bl);
    decode(mtime, bl);
    decode(attrs, bl);
    decode(data, bl);
    // 新布局直接保留已编码的映射数据，无需逐键转换。
    decode(omap_data, bl);
    decode(cursor, bl);
    decode(omap_header, bl);
    decode(snaps, bl);
    decode(snap_seq, bl);
    if (struct_v >= 4) {
      decode(flags, bl);
      decode(data_digest, bl);
      decode(omap_digest, bl);
    }
    // 第六版增加可随对象复制的请求历史。
    if (struct_v >= 6) {
      decode(reqids, bl);
    }
    // 第七版增加截断序号及对应字节边界。
    if (struct_v >= 7) {
      decode(truncate_seq, bl);
      decode(truncate_size, bl);
    }
    // 第八版起可恢复有错误记录的请求在列表中的下标和对应返回码。
    if (struct_v >= 8) {
      decode(reqid_return_codes, bl);
    }
    // 第九版以前的这一分支清空观察者，避免沿用其他对象的订阅。
    if (struct_v >= 9) {
      decode(watchers,bl);
    } else {
      watchers.clear();
    }
  }
  DECODE_FINISH(bl);
}

list<object_copy_data_t> object_copy_data_t::generate_test_instances()
{
  list<object_copy_data_t> o;

  o.push_back(object_copy_data_t());

  list<object_copy_cursor_t> cursors = object_copy_cursor_t::generate_test_instances();
  auto ci = cursors.begin();
  o.back().cursor = *(ci++);

  o.push_back(object_copy_data_t());
  o.back().cursor = *(ci++);

  o.push_back(object_copy_data_t());
  o.back().size = 1234;
  o.back().mtime.set_from_double(1234);
  ceph::buffer::ptr bp("there", 5);
  ceph::buffer::list bl;
  bl.push_back(bp);
  o.back().attrs["hello"] = bl;
  ceph::buffer::ptr bp2("not", 3);
  ceph::buffer::list bl2;
  bl2.push_back(bp2);
  map<string,ceph::buffer::list> omap;
  omap["why"] = bl2;
  using ceph::encode;
  encode(omap, o.back().omap_data);
  ceph::buffer::ptr databp("iamsomedatatocontain", 20);
  o.back().data.push_back(databp);
  o.back().omap_header.append("this is an omap header");
  o.back().snaps.push_back(123);
  o.back().reqids.push_back(make_pair(osd_reqid_t(), version_t()));
  entity_addr_t ea;
  ea.set_type(entity_addr_t::TYPE_LEGACY);
  ea.set_nonce(5);
  ea.set_family(AF_INET);
  ea.set_in4_quad(0, 127);
  ea.set_in4_quad(1, 0);
  ea.set_in4_quad(2, 1);
  ea.set_in4_quad(3, 2);
  ea.set_port(2);
  o.back().watchers[make_pair(123, entity_name_t::CLIENT(777))] = watch_info_t(123, 99, ea);
  o.back().watchers[make_pair(456, entity_name_t::CLIENT(555))] = watch_info_t(456, 60, ea);
  return o;
}

void object_copy_data_t::dump(Formatter *f) const
{
  f->open_object_section("cursor");
  cursor.dump(f);
  f->close_section(); // cursor
  f->dump_int("size", size);
  f->dump_stream("mtime") << mtime;
  /* we should really print out the attrs here, but ceph::buffer::list
     const-correctness prevents that */
  f->dump_int("attrs_size", attrs.size());
  f->dump_int("flags", flags);
  f->dump_unsigned("data_digest", data_digest);
  f->dump_unsigned("omap_digest", omap_digest);
  f->dump_int("omap_data_length", omap_data.length());
  f->dump_int("omap_header_length", omap_header.length());
  f->dump_int("data_length", data.length());
  f->open_array_section("snaps");
  for (auto p = snaps.cbegin(); p != snaps.cend(); ++p)
    f->dump_unsigned("snap", *p);
  f->close_section();
  f->open_array_section("reqids");
  uint32_t idx = 0;
  for (auto p = reqids.begin();
       p != reqids.end();
       ++idx, ++p) {
    f->open_object_section("extra_reqid");
    f->dump_stream("reqid") << p->first;
    f->dump_stream("user_version") << p->second;
    auto it = reqid_return_codes.find(idx);
    if (it != reqid_return_codes.end()) {
      f->dump_int("return_code", it->second);
    }
    f->close_section();
  }
  f->close_section();
  f->open_object_section("watchers");
  for (auto p = watchers.cbegin(); p != watchers.cend(); ++p) {
    CachedStackStringStream css;
    *css << p->first.second;
    f->open_object_section(css->strv());
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

// -- pg_create_t --

// 把创建时期、父 PG 和分裂位数一起写入创建记录。
void pg_create_t::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(created, bl);
  encode(parent, bl);
  encode(split_bits, bl);
  ENCODE_FINISH(bl);
}

// 还原创建来源和分裂位数，供接收方辨识新 PG。
void pg_create_t::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(created, bl);
  decode(parent, bl);
  decode(split_bits, bl);
  DECODE_FINISH(bl);
}

void pg_create_t::dump(Formatter *f) const
{
  f->dump_unsigned("created", created);
  f->dump_stream("parent") << parent;
  f->dump_int("split_bits", split_bits);
}

list<pg_create_t> pg_create_t::generate_test_instances()
{
  list<pg_create_t> o;
  o.emplace_back();
  o.push_back(pg_create_t(1, pg_t(3, 4), 2));
  return o;
}

std::ostream& operator<<(std::ostream& out, const ObjectExtent &ex)
{
  return out << "extent(" 
             << ex.oid << " (" << ex.objectno << ") in " << ex.oloc
             << " " << ex.offset << "~" << ex.length
	     << " -> " << ex.buffer_extents
             << ")";
}

// -- pg_hit_set_info_t --

// 用起止时间和版本标识一段命中集归档，并记录时间命名方式。
void pg_hit_set_info_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(2, 1, bl);
  encode(begin, bl);
  encode(end, bl);
  encode(version, bl);
  encode(using_gmt, bl);
  ENCODE_FINISH(bl);
}

// 恢复归档时间范围及其对应的 PG 版本。
void pg_hit_set_info_t::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START(2, p);
  decode(begin, p);
  decode(end, p);
  decode(version, p);
  // 第一版没有格林尼治时间标记，按旧命名方式解释。
  if (struct_v >= 2) {
    decode(using_gmt, p);
  } else {
    using_gmt = false;
  }
  DECODE_FINISH(p);
}

void pg_hit_set_info_t::dump(Formatter *f) const
{
  f->dump_stream("begin") << begin;
  f->dump_stream("end") << end;
  f->dump_stream("version") << version;
  f->dump_stream("using_gmt") << using_gmt;
}

list<pg_hit_set_info_t> pg_hit_set_info_t::generate_test_instances()
{
  list<pg_hit_set_info_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().begin = utime_t(1, 2);
  ls.back().end = utime_t(3, 4);
  return ls;
}


// -- pg_hit_set_history_t --

// 保存当前命中集更新水位和归档列表。
void pg_hit_set_history_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(current_last_update, bl);
  {
    // 已废弃的时间和信息槽仍需写入空值，保持归档列表的位置。
    utime_t dummy_stamp;
    encode(dummy_stamp, bl);
  }
  {
    pg_hit_set_info_t dummy_info;
    encode(dummy_info, bl);
  }
  encode(history, bl);
  ENCODE_FINISH(bl);
}

// 读取当前更新版本，越过两项旧占位后再恢复归档历史。
void pg_hit_set_history_t::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START(1, p);
  decode(current_last_update, p);
  {
    utime_t dummy_stamp;
    decode(dummy_stamp, p);
  }
  {
    pg_hit_set_info_t dummy_info;
    decode(dummy_info, p);
  }
  decode(history, p);
  DECODE_FINISH(p);
}

void pg_hit_set_history_t::dump(Formatter *f) const
{
  f->dump_stream("current_last_update") << current_last_update;
  f->open_array_section("history");
  for (auto p = history.cbegin(); p != history.cend(); ++p) {
    f->open_object_section("info");
    p->dump(f);
    f->close_section();
  }
  f->close_section();
}

list<pg_hit_set_history_t> pg_hit_set_history_t::generate_test_instances()
{
  list<pg_hit_set_history_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().current_last_update = eversion_t(1, 2);
  ls.back().history.push_back(pg_hit_set_info_t());
  return ls;
}

// -- GuardedMap --
// 将超级块记录的本地映射时期区间作为一个整体编码。
void OSDSuperblock::GuardedMap::encode(ceph::buffer::list &bl) const
{
  // 与插入时期和删除最老映射共用互斥锁，防止遍历期间区间被拆并。
  std::lock_guard lock(map_lock);
  ::encode(maps, bl);
}

// 从超级块载荷恢复本地持有的映射区间。
void OSDSuperblock::GuardedMap::decode(ceph::buffer::list::const_iterator &bl)
{
  // 替换区间时阻止并发查询读到中间状态，退出作用域即释放锁。
  std::lock_guard lock(map_lock);
  ::decode(maps, bl);
}

// -- OSDSuperblock --

// 将 OSD 身份、挂载进度及保留的映射范围写入超级块。
void OSDSuperblock::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(11, 5, bl);
  encode(cluster_fsid, bl);
  encode(whoami, bl);
  encode(current_epoch, bl);
  // 新格式将旧首尾时期留空，实际范围由末尾区间集合表示。
  encode((epoch_t)0, bl); // oldest_map
  encode((epoch_t)0, bl); // newest_map
  encode(weight, bl);
  // 兼容特性用于识别读取该存储所需的能力。
  compat_features.encode(bl);
  encode(clean_thru, bl);
  encode(mounted, bl);
  encode(osd_fsid, bl);
  encode((epoch_t)0, bl);  // epoch_t last_epoch_marked_full
  encode((uint32_t)0, bl);  // map<int64_t,epoch_t> pool_last_epoch_marked_full
  // 保留快照清理进度和集群允许裁剪映射的下界。
  encode(purged_snaps_last, bl);
  encode(last_purged_snaps_scrub, bl);
  encode(cluster_osdmap_trim_lower_bound, bl);
  // 在区间集合自身的锁内编码，锁不覆盖前面其他超级块字段。
  mapc.encode(bl);
  ENCODE_FINISH(bl);
}

// 兼容历史超级块布局并恢复本地可用的映射时期。
void OSDSuperblock::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(11, 5, 5, bl);
  // 第三版以前先消费旧魔数字符串才能读到集群标识。
  if (struct_v < 3) {
    string magic;
    decode(magic, bl);
  }
  decode(cluster_fsid, bl);
  decode(whoami, bl);
  decode(current_epoch, bl);
  // 暂存旧首尾时期，缺少区间表时再用于重建范围。
  epoch_t oldest_map, newest_map;
  decode(oldest_map, bl);
  decode(newest_map, bl);
  decode(weight, bl);
  // 最早版本没有特性集合，补入基础不兼容特性。
  if (struct_v >= 2) {
    compat_features.decode(bl);
  } else { //upgrade it!
    compat_features.incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BASE);
  }
  decode(clean_thru, bl);
  decode(mounted, bl);
  // 第四版开始独立保存本地 OSD 的文件系统标识。
  if (struct_v >= 4)
    decode(osd_fsid, bl);
  // 两代已废弃的满状态记录仍要按各自引入版本读过。
  if (struct_v >= 6) {
    epoch_t last_map_marked_full;
    decode(last_map_marked_full, bl);
  }
  if (struct_v >= 7) {
    map<int64_t,epoch_t> pool_last_map_marked_full;
    decode(pool_last_map_marked_full, bl);
  }
  // 没有清理水位的旧超级块从零开始跟踪。
  if (struct_v >= 9) {
    decode(purged_snaps_last, bl);
    decode(last_purged_snaps_scrub, bl);
  } else {
    purged_snaps_last = 0;
  }
  // 缺少集群裁剪下界时不假定任何正时期已可裁剪。
  if (struct_v >= 10) {
    decode(cluster_osdmap_trim_lower_bound, bl);
  } else {
    cluster_osdmap_trim_lower_bound = 0;
  }
  // 第十一版可以表示不连续的映射，旧版只能按含两端的连续范围恢复。
  if (struct_v >= 11) {
    mapc.decode(bl);
  } else {
    insert_osdmap_epochs(oldest_map, newest_map);
  }
  DECODE_FINISH(bl);
}

void OSDSuperblock::dump(Formatter *f) const
{
  f->dump_stream("cluster_fsid") << cluster_fsid;
  f->dump_stream("osd_fsid") << osd_fsid;
  f->dump_int("whoami", whoami);
  f->dump_int("current_epoch", current_epoch);
  f->dump_float("weight", weight);
  f->open_object_section("compat");
  compat_features.dump(f);
  f->close_section();
  f->dump_int("clean_thru", clean_thru);
  f->dump_int("last_epoch_mounted", mounted);
  f->dump_unsigned("purged_snaps_last", purged_snaps_last);
  f->dump_stream("last_purged_snaps_scrub") << last_purged_snaps_scrub;
  f->dump_int("cluster_osdmap_trim_lower_bound",
              cluster_osdmap_trim_lower_bound);
  f->dump_stream("maps") << get_maps();
}

list<OSDSuperblock> OSDSuperblock::generate_test_instances()
{
  list<OSDSuperblock> o;
  OSDSuperblock z;
  o.push_back(OSDSuperblock(z));
  z.cluster_fsid.parse("01010101-0101-0101-0101-010101010101");
  z.osd_fsid.parse("02020202-0202-0202-0202-020202020202");
  z.whoami = 3;
  z.current_epoch = 4;
  z.insert_osdmap_epochs(5, 9);
  z.mounted = 8;
  z.clean_thru = 7;
  o.push_back(OSDSuperblock(z));
  o.push_back(OSDSuperblock(z));
  return o;
}

std::ostream& operator<<(std::ostream& out, const OSDSuperblock& sb)
{
  return out << "sb(" << sb.cluster_fsid
             << " osd." << sb.whoami
	     << " " << sb.osd_fsid
             << " e" << sb.current_epoch
             << " maps " << sb.get_maps()
	     << " lci=[" << sb.mounted << "," << sb.clean_thru << "]"
             << " tlb=" << sb.cluster_osdmap_trim_lower_bound
             << ")";
}

// -- SnapSet --

// 保存对象快照序号和各克隆的共享范围、大小及快照成员。
void SnapSet::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(3, 2, bl);
  encode(seq, bl);
  // 旧头对象标志与快照列表只写兼容占位，不代表当前头对象实际存在。
  encode(true, bl);  // head_exists
  std::vector<snapid_t> snaps;
  encode(snaps, bl);
  encode(clones, bl);
  encode(clone_overlap, bl);
  encode(clone_size, bl);
  encode(clone_snaps, bl);
  ENCODE_FINISH(bl);
}

// 从快照集合属性恢复克隆关系及共享字节区间。
void SnapSet::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(seq, bl);
  // 略过旧存在标记并消费历史列表，实际成员按克隆读取。
  bl += 1u;  // skip legacy head_exists (always true)
  std::vector<snapid_t> snaps;
  decode(snaps, bl);
  decode(clones, bl);
  decode(clone_overlap, bl);
  decode(clone_size, bl);
  // 第三版之前没有逐克隆快照表，需清除已有成员映射。
  if (struct_v >= 3) {
    decode(clone_snaps, bl);
  } else {
    clone_snaps.clear();
  }
  DECODE_FINISH(bl);
}

void SnapSet::dump(Formatter *f) const
{
  f->dump_unsigned("seq", seq);
  f->open_array_section("clones");
  for (auto p = clones.cbegin(); p != clones.cend(); ++p) {
    f->open_object_section("clone");
    f->dump_unsigned("snap", *p);
    auto cs = clone_size.find(*p);
    if (cs != clone_size.end())
      f->dump_unsigned("size", cs->second);
    else
      f->dump_string("size", "????");
    auto co = clone_overlap.find(*p);
    if (co != clone_overlap.end())
      f->dump_stream("overlap") << co->second;
    else
      f->dump_stream("overlap") << "????";
    auto q = clone_snaps.find(*p);
    if (q != clone_snaps.end()) {
      f->open_array_section("snaps");
      for (auto s : q->second) {
	f->dump_unsigned("snap", s);
      }
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
}

list<SnapSet> SnapSet::generate_test_instances()
{
  list<SnapSet> o;
  o.emplace_back();
  o.emplace_back();
  o.back().seq = 123;
  o.emplace_back();
  o.back().seq = 123;
  o.back().clones.push_back(12);
  o.back().clone_size[12] = 12345;
  o.back().clone_overlap[12];
  o.back().clone_snaps[12] = {12, 10, 8};
  return o;
}

ostream& operator<<(ostream& out, const SnapSet& cs)
{
  return out << cs.seq << "=" << cs.clone_snaps;
}

// 将客户端列出的快照关系转换为 OSD 使用的克隆索引。
void SnapSet::from_snap_set(const librados::snap_set_t& ss, bool legacy)
{
  // NOTE: our reconstruction of snaps (and the snapc) is not strictly
  // correct: it will not include snaps that still logically exist
  // but for which there was no clone that is defined.  For all
  // practical purposes this doesn't matter, since we only use that
  // information to clone on the OSD, and we have already moved
  // forward past that part of the object history.

  seq = ss.seq;
  set<snapid_t> _snaps;
  set<snapid_t> _clones;
  // 遍历返回的各个版本，头对象不加入历史克隆集合。
  for (auto p = ss.clones.cbegin(); p != ss.clones.cend(); ++p) {
    if (p->cloneid != librados::SNAP_HEAD) {
      _clones.insert(p->cloneid);
      _snaps.insert(p->snaps.begin(), p->snaps.end());
      clone_size[p->cloneid] = p->size;
      // 即使没有共享字节也要建立空区间项，后续计量要求此键存在。
      clone_overlap[p->cloneid];  // the entry must exist, even if it's empty.
      // 将每个共享段的字节偏移和长度并入对应克隆。
      for (auto q = p->overlap.cbegin(); q != p->overlap.cend(); ++q)
	clone_overlap[p->cloneid].insert(q->first, q->second);
      // 仅新格式保存逐克隆成员，倒序写入使较新快照排在前面。
      if (!legacy) {
	// p->snaps is ascending; clone_snaps is descending
	vector<snapid_t>& v = clone_snaps[p->cloneid];
	for (auto q = p->snaps.rbegin(); q != p->snaps.rend(); ++q) {
	  v.push_back(*q);
	}
      }
    }
  }

  // ascending
  // 从有序集合重建克隆编号列表，去重并维持递增顺序。
  clones.clear();
  clones.reserve(_clones.size());
  for (auto p = _clones.begin(); p != _clones.end(); ++p)
    clones.push_back(*p);
}

// 从克隆逻辑长度扣除共享范围，得到单独计入该克隆的字节数。
uint64_t SnapSet::get_clone_bytes(snapid_t clone) const
{
  // 长度和共享范围都必须按同一个克隆编号登记。
  ceph_assert(clone_size.count(clone));
  uint64_t size = clone_size.find(clone)->second;
  ceph_assert(clone_overlap.count(clone));
  const interval_set<uint64_t> &overlap = clone_overlap.find(clone)->second;
  // 共享总长度不能超过克隆长度，否则无符号减法会下溢。
  ceph_assert(size >= (uint64_t)overlap.size());
  return size - overlap.size();
}

// 按给定序号筛选克隆记录中的快照，无法补出未登记在克隆上的成员。
SnapContext SnapSet::get_ssc_as_of(snapid_t as_of) const {
  SnapContext out;
  out.seq = as_of;
  // 从最新克隆开始回溯，使结果保持由新到旧的顺序。
  for (auto p = clone_snaps.rbegin();
       p != clone_snaps.rend();
       ++p) {
    for (auto snap : p->second) {
      // 跳过指定时期之后才出现的快照，保留边界本身。
      if (snap <= as_of) {
	out.snaps.push_back(snap);
      }
    }
  }
  return out;
}

// 判断删除头对象时是否仍需留下白化标记以维持快照语义。
bool should_whiteout(
  const SnapSet &ss,
  const SnapContext &client_snapc) {
  // 已有克隆或客户端带来尚未反映到对象的更新快照时都需要留标记。
  return !ss.clones.empty() ||
    (!client_snapc.snaps.empty() && client_snapc.snaps[0] > ss.seq);
}

// -- watch_info_t --

// 保存观察者的注册标识、以秒计的超时和协商格式的地址。
void watch_info_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  ENCODE_START(4, 3, bl);
  encode(cookie, bl);
  encode(timeout_seconds, bl);
  encode(addr, bl, features);
  ENCODE_FINISH(bl);
}

// 恢复持久化的观察者信息，兼容未携带地址的记录。
void watch_info_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(4, 3, 3, bl);
  decode(cookie, bl);
  // 最早版本多出的版本号位于注册标识和超时之间。
  if (struct_v < 2) {
    uint64_t ver;
    decode(ver, bl);
  }
  decode(timeout_seconds, bl);
  // 第四版起才可以从注册记录直接还原地址。
  if (struct_v >= 4) {
    decode(addr, bl);
  }
  DECODE_FINISH(bl);
}

void watch_info_t::dump(Formatter *f) const
{
  f->dump_unsigned("cookie", cookie);
  f->dump_unsigned("timeout_seconds", timeout_seconds);
  f->open_object_section("addr");
  addr.dump(f);
  f->close_section();
}

std::string watch_info_t::fmt_print() const
{
  return fmt::format(
      "watch(cookie {} {}s {})", cookie, timeout_seconds, addr);
}


list<watch_info_t> watch_info_t::generate_test_instances()
{
  list<watch_info_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().cookie = 123;
  o.back().timeout_seconds = 99;
  entity_addr_t ea;
  ea.set_type(entity_addr_t::TYPE_LEGACY);
  ea.set_nonce(1);
  ea.set_family(AF_INET);
  ea.set_in4_quad(0, 127);
  ea.set_in4_quad(1, 0);
  ea.set_in4_quad(2, 1);
  ea.set_in4_quad(3, 2);
  ea.set_port(2);
  o.back().addr = ea;
  return o;
}

std::ostream& operator<<(std::ostream& out, const watch_info_t& w) {
  return out << w.fmt_print();
}

std::ostream& operator<<(std::ostream& out, const notify_info_t& n) {
  return out << "notify(cookie " << n.cookie
	     << " notify" << n.notify_id
	     << " " << n.timeout << "s)";
}

// 列举观察者时同时返回实体名和注册标识，区分同一实体的多次注册。
void watch_item_t::encode(ceph::buffer::list &bl, uint64_t features) const {
  ENCODE_START(2, 1, bl);
  encode(name, bl);
  encode(cookie, bl);
  encode(timeout_seconds, bl);
  encode(addr, bl, features);
  ENCODE_FINISH(bl);
}

// 按回复版本读取注册信息，第一版在秒级超时之后结束。
void watch_item_t::decode(ceph::buffer::list::const_iterator &bl) {
  DECODE_START(2, bl);
  decode(name, bl);
  decode(cookie, bl);
  decode(timeout_seconds, bl);
  if (struct_v >= 2) {
    decode(addr, bl);
  }
  DECODE_FINISH(bl);
}

void watch_item_t::dump(ceph::Formatter *f) const {
  f->dump_stream("watcher") << name;
  f->dump_int("cookie", cookie);
  f->dump_int("timeout", timeout_seconds);
  f->open_object_section("addr");
  addr.dump(f);
  f->close_section();
}

std::list<watch_item_t> watch_item_t::generate_test_instances() {
  std::list<watch_item_t> o;
  entity_addr_t ea;
  ea.set_type(entity_addr_t::TYPE_LEGACY);
  ea.set_nonce(1000);
  ea.set_family(AF_INET);
  ea.set_in4_quad(0, 127);
  ea.set_in4_quad(1, 0);
  ea.set_in4_quad(2, 0);
  ea.set_in4_quad(3, 1);
  ea.set_port(1024);
  o.push_back(watch_item_t(entity_name_t(entity_name_t::TYPE_CLIENT, 1), 10, 30, ea));
  ea.set_nonce(1001);
  ea.set_in4_quad(3, 2);
  ea.set_port(1025);
  o.push_back(watch_item_t(entity_name_t(entity_name_t::TYPE_CLIENT, 2), 20, 60, ea));
  return o;
}

// 把协商特性传入每条观察者记录以选择地址布局。
void obj_list_watch_response_t::encode(ceph::buffer::list& bl, uint64_t features) const {
  ENCODE_START(1, 1, bl);
  encode(entries, bl, features);
  ENCODE_FINISH(bl);
}

// 从列表回复恢复各观察者及其注册信息。
void obj_list_watch_response_t::decode(ceph::buffer::list::const_iterator& bl) {
  DECODE_START(1, bl);
  decode(entries, bl);
  DECODE_FINISH(bl);
}

void obj_list_watch_response_t::dump(ceph::Formatter *f) const {
  f->open_array_section("entries");
  for (std::list<watch_item_t>::const_iterator p = entries.begin(); p != entries.end(); ++p) {
    f->open_object_section("watch");
    p->dump(f);
    f->close_section();
  }
  f->close_section();
}

std::list<obj_list_watch_response_t> obj_list_watch_response_t::generate_test_instances() {
  std::list<obj_list_watch_response_t> o;
  entity_addr_t ea;
  o.emplace_back();
  o.emplace_back();
  std::list<watch_item_t> test_watchers = watch_item_t::generate_test_instances();
  for (auto &e : test_watchers) {
    o.back().entries.push_back(e);
  }
  return o;
}

// 用克隆编号关联快照成员、共享区间和逻辑字节数。
void clone_info::encode(ceph::buffer::list& bl) const {
  ENCODE_START(1, 1, bl);
  encode(cloneid, bl);
  encode(snaps, bl);
  encode(overlap, bl);
  encode(size, bl);
  ENCODE_FINISH(bl);
}

// 恢复单个克隆的成员及重叠范围，供客户端重建快照关系。
void clone_info::decode(ceph::buffer::list::const_iterator& bl) {
  DECODE_START(1, bl);
  decode(cloneid, bl);
  decode(snaps, bl);
  decode(overlap, bl);
  decode(size, bl);
  DECODE_FINISH(bl);
}

void clone_info::dump(ceph::Formatter *f) const {
  if (cloneid == CEPH_NOSNAP)
    f->dump_string("cloneid", "HEAD");
  else
    f->dump_unsigned("cloneid", cloneid.val);
  f->open_array_section("snapshots");
  for (std::vector<snapid_t>::const_iterator p = snaps.begin(); p != snaps.end(); ++p) {
    f->open_object_section("snap");
    f->dump_unsigned("id", p->val);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("overlaps");
  for (std::vector< std::pair<uint64_t,uint64_t> >::const_iterator q = overlap.begin();
        q != overlap.end(); ++q) {
    f->open_object_section("overlap");
    f->dump_unsigned("offset", q->first);
    f->dump_unsigned("length", q->second);
    f->close_section();
  }
  f->close_section();
  f->dump_unsigned("size", size);
}

std::list<clone_info> clone_info::generate_test_instances() {
  std::list<clone_info> o;
  o.emplace_back();
  o.emplace_back();
  o.back().cloneid = 1;
  o.back().snaps.push_back(1);
  o.back().overlap.push_back(std::pair<uint64_t,uint64_t>(0,4096));
  o.back().overlap.push_back(std::pair<uint64_t,uint64_t>(8192,4096));
  o.back().size = 16384;
  o.emplace_back();
  o.back().cloneid = CEPH_NOSNAP;
  o.back().size = 32768;
  return o;
}

// 在克隆列表之后附上整个快照集合的序号。
void obj_list_snap_response_t::encode(ceph::buffer::list& bl) const {
  ENCODE_START(2, 1, bl);
  encode(clones, bl);
  encode(seq, bl);
  ENCODE_FINISH(bl);
}

// 还原快照列表，旧版没有序号时返回无快照哨兵。
void obj_list_snap_response_t::decode(ceph::buffer::list::const_iterator& bl) {
  DECODE_START(2, bl);
  decode(clones, bl);
  if (struct_v >= 2)
    decode(seq, bl);
  else
    seq = CEPH_NOSNAP;
  DECODE_FINISH(bl);
}

void obj_list_snap_response_t::dump(ceph::Formatter *f) const {
  f->open_array_section("clones");
  for (std::vector<clone_info>::const_iterator p = clones.begin(); p != clones.end(); ++p) {
    f->open_object_section("clone");
    p->dump(f);
    f->close_section();
  }
  f->dump_unsigned("seq", seq);
  f->close_section();
}

std::list<obj_list_snap_response_t> obj_list_snap_response_t::generate_test_instances() {
  std::list<obj_list_snap_response_t> o;
  o.emplace_back();
  o.emplace_back();
  clone_info cl;
  cl.cloneid = 1;
  cl.snaps.push_back(1);
  cl.overlap.push_back(std::pair<uint64_t,uint64_t>(0,4096));
  cl.overlap.push_back(std::pair<uint64_t,uint64_t>(8192,4096));
  cl.size = 16384;
  o.back().clones.push_back(cl);
  cl.cloneid = CEPH_NOSNAP;
  cl.snaps.clear();
  cl.overlap.clear();
  cl.size = 32768;
  o.back().clones.push_back(cl);
  o.back().seq = 123;
  return o;
}

// -- chunk_info_t --

// 记录目标块内偏移、字节长度、对象标识及固定宽度的标志。
void chunk_info_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(offset, bl);
  encode(length, bl);
  encode(oid, bl);
  __u32 _flags = flags;
  encode(_flags, bl);
  ENCODE_FINISH(bl);
}

// 从目标范围和对象标识恢复块引用，并将整数标志转回枚举。
void chunk_info_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(offset, bl);
  decode(length, bl);
  decode(oid, bl);
  __u32 _flags;
  decode(_flags, bl);
  flags = (cflag_t)_flags;
  DECODE_FINISH(bl);
}

void chunk_info_t::dump(Formatter *f) const
{
  f->dump_unsigned("length", length);
  f->open_object_section("oid");
  oid.dump(f);
  f->close_section();
  f->dump_unsigned("flags", flags);
}

std::list<chunk_info_t> chunk_info_t::generate_test_instances()
{
  std::list<chunk_info_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().length = 123;
  o.back().oid = hobject_t(object_t("foo"), "", 123, 456, -1, "");
  o.back().flags = cflag_t::FLAG_DIRTY;
  return o;
}

// 块比较由左侧记录是否带指纹决定所需字段。
bool chunk_info_t::operator==(const chunk_info_t& cit) const
{
  // 带指纹时仅比较对象名，偏移和长度不参与这条路径。
  if (has_fingerprint()) {
    if (oid.oid.name == cit.oid.oid.name) {
      return true;
    }
  } else {
    // 普通块还必须在目标对象中覆盖相同的字节范围。
    if (offset == cit.offset && length == cit.length &&
	oid.oid.name == cit.oid.oid.name) {
      return true;
    }

  }
  return false;
}

// 清单条目还要求源对象中的逻辑偏移相同。
bool operator==(const std::pair<const long unsigned int, chunk_info_t> & l,
		const std::pair<const long unsigned int, chunk_info_t> & r) 
{
  return l.first == r.first &&
	 l.second == r.second;
}

ostream& operator<<(ostream& out, const chunk_info_t& ci)
{
  return out << "(len: " << ci.length << " oid: " << ci.oid
	     << " offset: " << ci.offset
	     << " flags: " << ci.get_flag_string(ci.flags) << ")";
}

// -- object_manifest_t --

std::ostream& operator<<(std::ostream& out, const object_ref_delta_t & ci)
{
  return out << ci.ref_delta << std::endl;
}

// 计算设置清单后相邻克隆共享引用的净变化，只累计差值。
void object_manifest_t::calc_refs_to_inc_on_set(
  const object_manifest_t* _g,
  const object_manifest_t* _l,
  object_ref_delta_t &refs) const
{
  /* avoid to increment the same reference on adjacent clones */
  auto iter = chunk_map.begin();
  // 用当前逻辑偏移向相邻清单查找同一块，缺少相邻清单视作未命中。
  auto find_chunk = [](decltype(iter) &i, const object_manifest_t* cur)
    -> bool {
    if (cur) {
      auto c = cur->chunk_map.find(i->first);
      if (c != cur->chunk_map.end() && c->second == i->second) {
	return true;

      }
    }
    return false;
  };

  /* If at least a same chunk exists on either _g or _l, do not increment 
   * the reference 
   *
   * head: [0, 2) ccc, [6, 2) bbb, [8, 2) ccc
   * 20:   [0, 2) aaa, <- set_chunk
   * 30:   [0, 2) abc, [6, 2) bbb, [8, 2) ccc
   * --> incremnt the reference
   *
   * head: [0, 2) ccc, [6, 2) bbb, [8, 2) ccc
   * 20:   [0, 2) ccc, <- set_chunk
   * 30:   [0, 2) abc, [6, 2) bbb, [8, 2) ccc
   * --> do not need to increment
   *
   * head: [0, 2) ccc, [6, 2) bbb, [8, 2) ccc
   * 20:   [0, 2) ccc, <- set_chunk
   * 30:   [0, 2) ccc, [6, 2) bbb, [8, 2) ccc
   * --> decrement the reference of ccc
   *
   */
  // 逐块核对两侧，只有一侧匹配时沿用已有引用。
  for (; iter != chunk_map.end(); ++iter) {
    auto found_g = find_chunk(iter, _g);
    auto found_l = find_chunk(iter, _l);
    // 两侧都不持有该块时新增一份独立引用。
    if (!found_g && !found_l) {
      refs.inc_ref(iter->second.oid);
    // 两侧都匹配时新块连接原本分开的两段共享关系，需减去一份。
    } else if (found_g && found_l) {
      refs.dec_ref(iter->second.oid);
    }
  }
}

// 对头对象被修改的块计算应释放的引用，保留旧克隆仍需的块。
void object_manifest_t::calc_refs_to_drop_on_modify(
  const object_manifest_t* _l,
  const ObjectCleanRegions& clean_regions,
  object_ref_delta_t &refs) const
{
  for (auto &p : chunk_map) {
    // 整块都干净才可跳过，局部覆盖也要检查旧引用。
    if (!clean_regions.is_clean_region(p.first, p.second.length)) {
      // has previous snapshot
      if (_l) {
	/* 
	* Let's assume that there is a manifest snapshotted object which has three chunks
	* head: [0, 2) aaa, [6, 2) bbb, [8, 2) ccc
	* 20:   [0, 2) aaa, [6, 2) bbb, [8, 2) ccc
	*
	* If we modify [6, 2) at head, we shouldn't decrement bbb's refcount because
	* 20 has the reference for bbb. Therefore, we only drop the reference if two chunks 
	* (head: [6, 2) and 20: [6, 2)) are different. 
	*
	*/
	// 在相邻克隆相同逻辑偏移处查找原块。
	auto c = _l->chunk_map.find(p.first);
	if (c != _l->chunk_map.end()) {
	  // 旧克隆仍引用同一块时不能因头对象改写而扣减。
	  if (p.second == c->second) {
	    continue;
	  }
	}
	// 相邻克隆缺少该位置或引用不同块时才释放原引用。
	refs.dec_ref(p.second.oid);
      } else {
	// decrement the reference of the updated chunks if the manifest object has no snapshot 
	// 没有相邻克隆时直接扣除被改写块的引用。
	refs.dec_ref(p.second.oid);
      }
    }
  }
}

// 计算移除中间版本后消失的独占引用以及两侧新合并的共享引用。
void object_manifest_t::calc_refs_to_drop_on_removal(
  const object_manifest_t* _g,
  const object_manifest_t* _l,
  object_ref_delta_t &refs) const
{
  /* At a high level, the rule is that consecutive clones with the same reference
   * at the same offset share a reference.  As such, removing *this may result
   * in removing references in two cases:
   * 1) *this has a reference which it shares with neither _g nor _l
   * 2) _g and _l have a reference which they share with each other but not
   *   *this.
   *
   * For a particular offset, both 1 and 2 can happen.
   *
   * Notably, this means that to evaluate the reference change from removing
   * the object with *this, we only need to look at the two adjacent clones.
   */

  // Paper over possibly missing _g or _l -- nullopt is semantically the same
  // as an empty chunk_map
  // 缺少任一邻居时用空清单参与同一次有序遍历。
  static const object_manifest_t empty;
  const object_manifest_t &g = _g ? *_g : empty;
  const object_manifest_t &l = _l ? *_l : empty;

  auto giter = g.chunk_map.begin();
  auto iter = chunk_map.begin();
  auto liter = l.chunk_map.begin();

  // Translate iter, map pair to the current offset, end() -> max
  // 到达末尾的游标用最大偏移参与比较，让未耗尽的清单继续前进。
  auto get_offset = [](decltype(iter) &i, const object_manifest_t &manifest)
    -> uint64_t {
    return i == manifest.chunk_map.end() ?
      std::numeric_limits<uint64_t>::max() : i->first;
  };

  /* If current matches the offset at iter, returns the chunk at *iter
   * and increments iter.  Otherwise, returns nullptr.
   *
   * current will always be derived from the min of *giter, *iter, and
   * *liter on each cycle, so the result will be that each loop iteration
   * will pick up all chunks at the offest being considered, each offset
   * will be considered once, and all offsets will be considered.
   */
  // 仅消费恰好位于本轮偏移的块，其他游标留待下一轮。
  auto get_chunk = [](
    uint64_t current, decltype(iter) &i, const object_manifest_t &manifest)
    -> const chunk_info_t * {
    if (i == manifest.chunk_map.end() || current != i->first) {
      return nullptr;
    } else {
      return &(i++)->second;
    }
  };

  // 三份清单任一仍有条目就继续，逐轮选取最小剩余偏移。
  while (giter != g.chunk_map.end() ||
	 iter != chunk_map.end() ||
	 liter != l.chunk_map.end()) {
    auto current = std::min(
      std::min(get_offset(giter, g), get_offset(iter, *this)),
      get_offset(liter, l));

    // 同时取出这一偏移的两侧块和当前块，缺项用空指针表示。
    auto gchunk = get_chunk(current, giter, g);
    auto chunk = get_chunk(current, iter, *this);
    auto lchunk = get_chunk(current, liter, l);

    // 两侧块相同而中间原本隔断共享时，移除后两份引用合为一份。
    if (gchunk && lchunk && *gchunk == *lchunk &&
	(!chunk || *gchunk != *chunk)) {
      // case 1 from above: l and g match, chunk does not
      refs.dec_ref(gchunk->oid);
    }

    // 再独立按对象标识检查当前块是否仅由被删版本持有，同一位置可能扣两次。
    if (chunk &&
	(!gchunk || chunk->oid != gchunk->oid) &&
	(!lchunk || chunk->oid != lchunk->oid)) {
      // case 2 from above: *this matches neither
      refs.dec_ref(chunk->oid);
    }
  }
}

// 根据清单类型选择无载荷、整对象重定向或按偏移分块的布局。
void object_manifest_t::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(type, bl);
  switch (type) {
    case TYPE_NONE: break;
    case TYPE_REDIRECT: 
      encode(redirect_target, bl);
      break;
    case TYPE_CHUNKED:
      encode(chunk_map, bl);
      break;
    // 未知类型没有对应的载荷格式，不能继续编码。
    default:
      ceph_abort();
  }
  ENCODE_FINISH(bl);
}

// 先读取清单类型，再按类型恢复目标对象或块映射。
void object_manifest_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(type, bl);
  switch (type) {
    case TYPE_NONE: break;
    case TYPE_REDIRECT: 
      decode(redirect_target, bl);
      break;
    case TYPE_CHUNKED:
      decode(chunk_map, bl);
      break;
    // 无法识别的类型直接中止，避免按错误布局解释引用。
    default:
      ceph_abort();
  }
  DECODE_FINISH(bl);
}

void object_manifest_t::dump(Formatter *f) const
{
  f->dump_unsigned("type", type);
  if (type == TYPE_REDIRECT) {
    f->open_object_section("redirect_target");
    redirect_target.dump(f);
    f->close_section();
  } else if (type == TYPE_CHUNKED) {
    f->open_array_section("chunk_map");
    for (auto& p : chunk_map) {
      f->open_object_section("chunk");
      f->dump_unsigned("offset", p.first);
      p.second.dump(f);
      f->close_section();
    }
    f->close_section();
  }
}

list<object_manifest_t> object_manifest_t::generate_test_instances()
{
  list<object_manifest_t> o;
  o.push_back(object_manifest_t());
  o.back().type = TYPE_REDIRECT;
  return o;
}

ostream& operator<<(ostream& out, const object_manifest_t& om)
{
  out << "manifest(" << om.get_type_name();
  if (om.is_redirect()) {
    out << " " << om.redirect_target;
  } else if (om.is_chunked()) {
    out << " " << om.chunk_map;
  }
  out << ")";
  return out;
}

// -- object_info_t --

// 复制用户数据相关的元信息，保留目标对象自身的标识和内部版本。
void object_info_t::copy_user_bits(const object_info_t& other)
{
  // these bits are copied from head->clone.
  size = other.size;
  mtime = other.mtime;
  local_mtime = other.local_mtime;
  // 最近请求号和截断边界随用户状态复制。
  last_reqid = other.last_reqid;
  truncate_seq = other.truncate_seq;
  truncate_size = other.truncate_size;
  flags = other.flags;
  // 用户版本和摘要必须对应同一份内容。
  user_version = other.user_version;
  data_digest = other.data_digest;
  omap_digest = other.omap_digest;
}

// 编码对象属性，保留历史布局所需的定位器和观察者副本。
void object_info_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  object_locator_t myoloc(soid);
  map<entity_name_t, watch_info_t> old_watchers;
  // 旧观察者表仅用实体名作键，同一实体多次注册只能保留首次插入项。
  for (auto i = watchers.cbegin(); i != watchers.cend(); ++i) {
    old_watchers.insert(make_pair(i->first.second, i->second));
  }
  ENCODE_START(18, 8, bl);
  encode(soid, bl);
  encode(myoloc, bl);	//Retained for compatibility
  encode((__u32)0, bl); // was category, no longer used
  // 内部版本及前版描述对象变更关系，最近请求号只记录最近一次操作。
  encode(version, bl);
  encode(prior_version, bl);
  encode(last_reqid, bl);
  encode(size, bl);
  encode(mtime, bl);
  // 头对象和克隆使用不同的废弃槽位，必须按快照类型选择写法。
  if (soid.snap == CEPH_NOSNAP)
    encode(osd_reqid_t(), bl);  // used to be wrlock_by
  else
    encode((uint32_t)0, bl);    // was legacy_snaps
  // 保存截断序号和字节边界，读请求带来更高序号时再按请求中的截断点检查读范围。
  encode(truncate_seq, bl);
  encode(truncate_size, bl);
  encode(is_lost(), bl);
  encode(old_watchers, bl, features);
  /* shenanigans to avoid breaking backwards compatibility in the disk format.
   * When we can, switch this out for simply putting the version_t on disk. */
  // 用户版本借用时期为零的版本结构保存，不能当作 PG 日志键。
  eversion_t user_eversion(0, user_version);
  encode(user_eversion, bl);
  encode(test_flag(FLAG_USES_TMAP), bl);
  // 新表用注册标识与实体名联合索引，保留同一实体的不同观察者。
  encode(watchers, bl, features);
  __u32 _flags = flags;
  encode(_flags, bl);
  encode(local_mtime, bl);
  // 两个摘要分别对应数据和映射，是否有效还需检查各自标志。
  encode(data_digest, bl);
  encode(omap_digest, bl);
  // 预期对象和写入大小属于分配提示，不能用来判断实际对象长度。
  encode(expected_object_size, bl);
  encode(expected_write_size, bl);
  encode(alloc_hint_flags, bl);
  // 仅在标志声明存在清单时写入变长载荷。
  if (has_manifest()) {
    encode(manifest, bl);
  }
  // 分片版本紧随可选清单，未设置清单时仍要写入。
  encode(shard_versions, bl);
  ENCODE_FINISH(bl);
}

// 从对象属性恢复内部版本链、用户版本及可选的观察和分片状态。
void object_info_t::decode(ceph::buffer::list::const_iterator& bl)
{
  object_locator_t myoloc;
  DECODE_START_LEGACY_COMPAT_LEN(18, 8, 8, bl);
  map<entity_name_t, watch_info_t> old_watchers;
  decode(soid, bl);
  decode(myoloc, bl);
  {
    string category;
    decode(category, bl);  // no longer used
  }
  // 前版和最近请求号随对象恢复，历史请求去重还需查询 PG 日志。
  decode(version, bl);
  decode(prior_version, bl);
  decode(last_reqid, bl);
  decode(size, bl);
  decode(mtime, bl);
  // 头对象读过废弃的写锁拥有者字段，不据此恢复运行时对象锁。
  if (soid.snap == CEPH_NOSNAP) {
    osd_reqid_t wrlock_by;
    decode(wrlock_by, bl);
  } else {
    // 克隆对应位置存放旧快照数组，需按容器布局消费。
    vector<snapid_t> legacy_snaps;
    decode(legacy_snaps, bl);
  }
  decode(truncate_seq, bl);
  decode(truncate_size, bl);

  // if this is struct_v >= 13, we will overwrite this
  // below since this field is just here for backwards
  // compatibility
  // 先从旧的单字节丢失状态初始化标志，后续版本可能提供完整位图。
  __u8 lo;
  decode(lo, bl);
  flags = (flag_t)lo;

  decode(old_watchers, bl);
  eversion_t user_eversion;
  decode(user_eversion, bl);
  // 只取序号作为用户可见版本，忽略兼容结构中的时期。
  user_version = user_eversion.version;

  // 没有独立旧映射标志的早期记录默认使用旧映射。
  if (struct_v >= 9) {
    bool uses_tmap = false;
    decode(uses_tmap, bl);
    if (uses_tmap)
      set_flag(FLAG_USES_TMAP);
  } else {
    set_flag(FLAG_USES_TMAP);
  }
  // 旧对象标识未保存有效池号时从兼容定位器取回。
  if (struct_v < 10)
    soid.pool = myoloc.pool;
  // 优先读取联合键表，旧版则从观察者值中取注册标识补成联合键。
  if (struct_v >= 11) {
    decode(watchers, bl);
  } else {
    for (auto i = old_watchers.begin(); i != old_watchers.end(); ++i) {
      watchers.insert(
	make_pair(
	  make_pair(i->second.cookie, i->first), i->second));
    }
  }
  // 第十三版起用完整标志位图替换前面推断的兼容状态。
  if (struct_v >= 13) {
    __u32 _flags;
    decode(_flags, bl);
    flags = (flag_t)_flags;
  }
  // 没有本地修改时间时置零，避免与用户修改时间混用。
  if (struct_v >= 14) {
    decode(local_mtime, bl);
  } else {
    local_mtime = utime_t();
  }
  // 缺少摘要时同时重置数值和有效位，不能把哨兵当成有效摘要。
  if (struct_v >= 15) {
    decode(data_digest, bl);
    decode(omap_digest, bl);
  } else {
    data_digest = omap_digest = -1;
    clear_flag(FLAG_DATA_DIGEST);
    clear_flag(FLAG_OMAP_DIGEST);
  }
  // 旧版没有分配提示，两个预期大小和提示位均清零。
  if (struct_v >= 16) {
    decode(expected_object_size, bl);
    decode(expected_write_size, bl);
    decode(alloc_hint_flags, bl);
  } else {
    expected_object_size = 0;
    expected_write_size = 0;
    alloc_hint_flags = 0;
  }
  // 版本支持且标志存在时才消费清单，否则游标直接指向下一字段。
  if (struct_v >= 17) {
    if (has_manifest()) {
      decode(manifest, bl);
    }
  }
  // 第十八版才包含各分片的版本记录。
  if (struct_v >= 18) {
    decode(shard_versions, bl);
  }
  DECODE_FINISH(bl);
}

void object_info_t::dump(Formatter *f) const
{
  f->open_object_section("oid");
  soid.dump(f);
  f->close_section();
  f->dump_stream("version") << version;
  f->dump_stream("prior_version") << prior_version;
  f->dump_stream("last_reqid") << last_reqid;
  f->dump_unsigned("user_version", user_version);
  f->dump_unsigned("size", size);
  f->dump_stream("mtime") << mtime;
  f->dump_stream("local_mtime") << local_mtime;
  f->dump_unsigned("lost", (int)is_lost());
  vector<string> sv = get_flag_vector(flags);
  f->open_array_section("flags");
  for (const auto& str: sv) {
    f->dump_string("flags", str);
  }
  f->close_section();
  f->dump_unsigned("truncate_seq", truncate_seq);
  f->dump_unsigned("truncate_size", truncate_size);
  f->dump_format("data_digest", "0x%08x", data_digest);
  f->dump_format("omap_digest", "0x%08x", omap_digest);
  f->dump_unsigned("expected_object_size", expected_object_size);
  f->dump_unsigned("expected_write_size", expected_write_size);
  f->dump_unsigned("alloc_hint_flags", alloc_hint_flags);
  f->dump_object("manifest", manifest);
  f->open_object_section("watchers");
  for (auto p = watchers.cbegin(); p != watchers.cend(); ++p) {
    CachedStackStringStream css;
    *css << p->first.second;
    f->open_object_section(css->strv());
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("shard_versions");
  for (auto p = shard_versions.cbegin(); p != shard_versions.cend(); ++p) {
    f->open_object_section("shard");
    f->dump_int("id", int(p->first));
    f->dump_stream("version") << p->second;
    f->close_section();
  }
  f->close_section();
}

list<object_info_t> object_info_t::generate_test_instances()
{
  list<object_info_t> o;
  o.push_back(object_info_t());
  
  // fixme
  return o;
}


ostream& operator<<(ostream& out, const object_info_t& oi)
{
  out << oi.soid << "(" << oi.version
      << " " << oi.last_reqid;
  if (oi.flags)
    out << " " << oi.get_flag_string();
  out << " s " << oi.size;
  out << " uv " << oi.user_version;
  if (oi.is_data_digest())
    out << " dd " << std::hex << oi.data_digest << std::dec;
  if (oi.is_omap_digest())
    out << " od " << std::hex << oi.omap_digest << std::dec;
  out << " alloc_hint [" << oi.expected_object_size
      << " " << oi.expected_write_size
      << " " << oi.alloc_hint_flags << "]";
  if (oi.has_manifest())
    out << " " << oi.manifest;
  if (!oi.shard_versions.empty())
    out << " shard_versions=" << oi.shard_versions;
  out << ")";
  return out;
}

// -- ObjectRecovery --
// 用首批标志以及数据和映射的独立进度描述恢复断点。
void ObjectRecoveryProgress::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(first, bl);
  encode(data_complete, bl);
  encode(data_recovered_to, bl);
  encode(omap_recovered_to, bl);
  encode(omap_complete, bl);
  ENCODE_FINISH(bl);
}

// 分别还原数据字节位置、映射键位置和各自完成状态。
void ObjectRecoveryProgress::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(first, bl);
  decode(data_complete, bl);
  decode(data_recovered_to, bl);
  decode(omap_recovered_to, bl);
  decode(omap_complete, bl);
  DECODE_FINISH(bl);
}

ostream &operator<<(ostream &out, const ObjectRecoveryProgress &prog)
{
  return out << prog.fmt_print();
}

list<ObjectRecoveryProgress> ObjectRecoveryProgress::generate_test_instances()
{
  list<ObjectRecoveryProgress> o;
  o.emplace_back();
  o.back().first = false;
  o.back().data_complete = true;
  o.back().omap_complete = true;
  o.back().data_recovered_to = 100;

  o.emplace_back();
  o.back().first = true;
  o.back().data_complete = false;
  o.back().omap_complete = false;
  o.back().data_recovered_to = 0;

  return o;
}

ostream &ObjectRecoveryProgress::print(ostream &out) const
{
  return out << fmt_print();
}

std::string ObjectRecoveryProgress::fmt_print() const {
  return fmt::format(
      "ObjectRecoveryProgress({}first, data_recovered_to: {}, "
      "data_complete: {}, omap_recovered_to: {}, omap_complete: "
      "{}, error: {})",
      (first ? "" : "!"), data_recovered_to, data_complete, omap_recovered_to,
      omap_complete, error);
}

void ObjectRecoveryProgress::dump(Formatter *f) const
{
  f->dump_int("first?", first);
  f->dump_int("data_complete?", data_complete);
  f->dump_unsigned("data_recovered_to", data_recovered_to);
  f->dump_int("omap_complete?", omap_complete);
  f->dump_string("omap_recovered_to", omap_recovered_to);
}

// 指定要恢复的对象版本、目标大小及各段数据来源。
void ObjectRecoveryInfo::encode(ceph::buffer::list &bl, uint64_t features) const
{
  ENCODE_START(4, 1, bl);
  encode(soid, bl);
  encode(version, bl);
  encode(size, bl);
  // 对象属性与快照集合共同描述该版本对应的内容和克隆关系。
  encode(oi, bl, features);
  encode(ss, bl);
  // 分开记录需要传输的区间和可从其他克隆取回的区间。
  encode(copy_subset, bl);
  encode(clone_subset, bl);
  encode(object_exist, bl);
  encode(num_omap_keys, bl);
  ENCODE_FINISH(bl);
}

// 恢复传输计划并修正旧格式中的对象和克隆池号。
void ObjectRecoveryInfo::decode(ceph::buffer::list::const_iterator &bl,
				int64_t pool)
{
  DECODE_START(4, bl);
  decode(soid, bl);
  decode(version, bl);
  decode(size, bl);
  decode(oi, bl);
  decode(ss, bl);
  decode(copy_subset, bl);
  decode(clone_subset, bl);
  // 缺少存在性字段时不能假定目标端已有对象。
  if (struct_v > 2) {
    decode(object_exist, bl);
  } else {
    object_exist = false;
  }
  // 旧版没有映射键数时填零，不能据此判断恢复是否完成。
  if (struct_v > 3) {
    decode(num_omap_keys, bl);
  } else {
    num_omap_keys = 0;
  }
  DECODE_FINISH(bl);
  // 第一版中普通对象可能没有池号，最大对象哨兵必须保留。
  if (struct_v < 2) {
    if (!soid.is_max() && soid.pool == -1)
      soid.pool = pool;
    map<hobject_t, interval_set<uint64_t>> tmp;
    // 先移出原映射，逐键修正池号后再转移对应区间。
    tmp.swap(clone_subset);
    for (auto i = tmp.begin(); i != tmp.end(); ++i) {
      hobject_t first(i->first);
      if (!first.is_max() && first.pool == -1)
	first.pool = pool;
      clone_subset[first].swap(i->second);
    }
  }
}

list<ObjectRecoveryInfo> ObjectRecoveryInfo::generate_test_instances()
{
  list<ObjectRecoveryInfo> o;
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("key", CEPH_NOSNAP));
  o.back().version = eversion_t(0,0);
  o.back().size = 100;
  o.back().object_exist = false;
  return o;
}


void ObjectRecoveryInfo::dump(Formatter *f) const
{
  f->dump_stream("object") << soid;
  f->dump_stream("at_version") << version;
  f->dump_stream("size") << size;
  {
    f->open_object_section("object_info");
    oi.dump(f);
    f->close_section();
  }
  {
    f->open_object_section("snapset");
    ss.dump(f);
    f->close_section();
  }
  f->dump_stream("copy_subset") << copy_subset;
  f->dump_stream("clone_subset") << clone_subset;
  f->dump_stream("object_exist") << object_exist;
  f->dump_unsigned("num_omap_keys", num_omap_keys);
}

ostream& operator<<(ostream& out, const ObjectRecoveryInfo &inf)
{
  return out << inf.fmt_print();
}

std::string ObjectRecoveryInfo::fmt_print() const
{
  return fmt::format(
      "ObjectRecoveryInfo({}@{}, size: {}, copy_subset: {}, "
      "clone_subset: {}, snapset: {}, object_exist: {}, num_omap_keys: {})",
      soid, version, size, copy_subset, clone_subset,
      ss, object_exist, num_omap_keys);
}

// -- PushReplyOp --
list<PushReplyOp> PushReplyOp::generate_test_instances()
{
  list<PushReplyOp> o;
  o.emplace_back();
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("asdf", 2));
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("asdf", CEPH_NOSNAP));
  return o;
}

// 推送应答仅携带对象标识，进度由发起方关联。
void PushReplyOp::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(soid, bl);
  ENCODE_FINISH(bl);
}

// 读出应答所指对象以便查找在途恢复操作。
void PushReplyOp::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(soid, bl);
  DECODE_FINISH(bl);
}

void PushReplyOp::dump(Formatter *f) const
{
  f->dump_stream("soid") << soid;
}

ostream &PushReplyOp::print(ostream &out) const
{
  return out
    << "PushReplyOp(" << soid
    << ")";
}

ostream& operator<<(ostream& out, const PushReplyOp &op)
{
  return op.print(out);
}

// 按队列策略估算处理恢复应答的调度成本。
uint64_t PushReplyOp::cost(CephContext *cct) const
{
  // 使用时钟调度时给应答最低成本，便于尽快推进下一批或解除对象阻塞。
  if (cct->_conf->osd_op_queue == "mclock_scheduler") {
    /* In general, we really never want to throttle PushReplyOp messages.
     * As long as the object is smaller than osd_recovery_max_chunk (8M at
     * time of writing this comment, so this is basically always true),
     * processing the PushReplyOp does not cost any further IO and simply
     * permits the object once more to be written to.
     *
     * In the unlikely event that the object is larger than
     * osd_recovery_max_chunk (again, 8M at the moment, so never for common
     * configurations of rbd and virtually never for cephfs and rgw),
     * we *still* want to push out the next portion immediately so that we can
     * release the object for IO.
     *
     * The throttling for this operation on the primary occurs at the point
     * where we queue the PGRecoveryContext which calls into recover_missing
     * and recover_backfill to initiate pushes.
     * See OSD::queue_recovery_context.
     */
    return 1;
  } else {
    /* We retain this legacy behavior for WeightedPriorityQueue. It seems to
     * require very large costs for several messages in order to do any
     * meaningful amount of throttling.  This branch should be removed after
     * Reef.
     */
    // 旧队列按单对象开销加最大恢复块计费。
    return cct->_conf->osd_push_per_object_cost +
      cct->_conf->osd_recovery_max_chunk;
  }
}

// -- PullOp --
list<PullOp> PullOp::generate_test_instances()
{
  list<PullOp> o;
  o.emplace_back();
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("asdf", 2));
  o.back().recovery_info.version = eversion_t(3, 10);
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("asdf", CEPH_NOSNAP));
  o.back().recovery_info.version = eversion_t(0, 0);
  return o;
}

// 拉取请求同时发送对象恢复计划和已经完成的位置。
void PullOp::encode(ceph::buffer::list &bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  encode(soid, bl);
  encode(recovery_info, bl, features);
  encode(recovery_progress, bl);
  ENCODE_FINISH(bl);
}

// 还原拉取目标与续传进度，使发送方能选出下一批范围。
void PullOp::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(soid, bl);
  decode(recovery_info, bl);
  decode(recovery_progress, bl);
  DECODE_FINISH(bl);
}

void PullOp::dump(Formatter *f) const
{
  f->dump_stream("soid") << soid;
  {
    f->open_object_section("recovery_info");
    recovery_info.dump(f);
    f->close_section();
  }
  {
    f->open_object_section("recovery_progress");
    recovery_progress.dump(f);
    f->close_section();
  }
}

ostream &PullOp::print(ostream &out) const
{
  return out
    << "PullOp(" << soid
    << ", recovery_info: " << recovery_info
    << ", recovery_progress: " << recovery_progress
    << ")";
}

ostream& operator<<(ostream& out, const PullOp &op)
{
  return op.print(out);
}

// 按调度器选择一次拉取的计费方式。
uint64_t PullOp::cost(CephContext *cct) const
{
  // 时钟调度按剩余数据量估算，下限为一，上限为单次恢复块大小。
  if (cct->_conf->osd_op_queue == "mclock_scheduler") {
    return std::clamp<uint64_t>(
      recovery_progress.estimate_remaining_data_to_recover(recovery_info),
      1,
      cct->_conf->osd_recovery_max_chunk);
  } else {
    /* We retain this legacy behavior for WeightedPriorityQueue. It seems to
     * require very large costs for several messages in order to do any
     * meaningful amount of throttling.  This branch should be removed after
     * Reef.
     */
    // 其他队列沿用固定的单对象加最大块成本。
    return cct->_conf->osd_push_per_object_cost +
      cct->_conf->osd_recovery_max_chunk;
  }
}

// -- PushOp --
list<PushOp> PushOp::generate_test_instances()
{
  list<PushOp> o;
  o.emplace_back();
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("asdf", 2));
  o.back().version = eversion_t(3, 10);
  o.emplace_back();
  o.back().soid = hobject_t(sobject_t("asdf", CEPH_NOSNAP));
  o.back().version = eversion_t(0, 0);
  return o;
}

// 推送一个版本的数据片段，并携带本批前后的两个恢复断点。
void PushOp::encode(ceph::buffer::list &bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  encode(soid, bl);
  encode(version, bl);
  // 数据缓冲区与对象内覆盖区间成对传输，支持不连续范围。
  encode(data, bl);
  encode(data_included, bl);
  encode(omap_header, bl);
  encode(omap_entries, bl);
  encode(attrset, bl);
  encode(recovery_info, bl, features);
  // 协议先写完成本批后的进度，再写开始本批前的进度。
  encode(after_progress, bl);
  encode(before_progress, bl);
  ENCODE_FINISH(bl);
}

// 还原本批推送的对象版本、数据区间和附属元数据。
void PushOp::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(soid, bl);
  decode(version, bl);
  decode(data, bl);
  decode(data_included, bl);
  decode(omap_header, bl);
  decode(omap_entries, bl);
  decode(attrset, bl);
  // 恢复计划描述整体范围，后续两个断点只描述本批推进量。
  decode(recovery_info, bl);
  decode(after_progress, bl);
  decode(before_progress, bl);
  DECODE_FINISH(bl);
}

void PushOp::dump(Formatter *f) const
{
  f->dump_stream("soid") << soid;
  f->dump_stream("version") << version;
  f->dump_int("data_len", data.length());
  f->dump_stream("data_included") << data_included;
  f->dump_int("omap_header_len", omap_header.length());
  f->dump_int("omap_entries_len", omap_entries.size());
  f->dump_int("attrset_len", attrset.size());
  {
    f->open_object_section("recovery_info");
    recovery_info.dump(f);
    f->close_section();
  }
  {
    f->open_object_section("after_progress");
    after_progress.dump(f);
    f->close_section();
  }
  {
    f->open_object_section("before_progress");
    before_progress.dump(f);
    f->close_section();
  }
}

ostream &PushOp::print(ostream &out) const
{
  return out
    << "PushOp(" << soid
    << ", version: " << version
    << ", data_included: " << data_included
    << ", data_size: " << data.length()
    << ", omap_header_size: " << omap_header.length()
    << ", omap_entries_size: " << omap_entries.size()
    << ", attrset_size: " << attrset.size()
    << ", recovery_info: " << recovery_info
    << ", after_progress: " << after_progress
    << ", before_progress: " << before_progress
    << ")";
}

ostream& operator<<(ostream& out, const PushOp &op)
{
  return op.print(out);
}

// 按本批数据区间总长度、映射值字节数和固定对象开销估算成本。
uint64_t PushOp::cost(CephContext *cct) const
{
  uint64_t cost = data_included.size();
  // 逐项累加值长度，这里不另计键名和属性长度。
  for (auto i = omap_entries.cbegin(); i != omap_entries.cend(); ++i) {
    cost += i->second.length();
  }
  cost += cct->_conf->osd_push_per_object_cost;
  return cost;
}

// -- ScrubMap --

// 将连续版本的增量巡检结果合并进现有对象表。
void ScrubMap::merge_incr(const ScrubMap &l)
{
  // 增量起点必须等于现有有效版本，不能跨过未覆盖的更新。
  ceph_assert(valid_through == l.incr_since);
  valid_through = l.valid_through;

  // 每个增量条目要么撤销旧对象，要么替换该对象的完整巡检结果。
  for (auto p = l.objects.cbegin(); p != l.objects.cend(); ++p){
    // 负条目只删除已有记录，目标不存在时不创建占位。
    if (p->second.negative) {
      auto q = objects.find(p->first);
      if (q != objects.end()) {
	objects.erase(q);
      }
    } else {
      objects[p->first] = p->second;
    }
  }
}          

// 序列化对象巡检表及其版本覆盖范围，保留旧属性和日志槽位。
void ScrubMap::encode(ceph::buffer::list& bl) const
{
  ENCODE_START(3, 2, bl);
  encode(objects, bl);
  encode((__u32)0, bl); // used to be attrs; now deprecated
  ceph::buffer::list old_logbl;  // not used
  encode(old_logbl, bl);
  encode(valid_through, bl);
  encode(incr_since, bl);
  ENCODE_FINISH(bl);
}

// 读取巡检结果和增量起点，兼容对象标识缺少池号的记录。
void ScrubMap::decode(ceph::buffer::list::const_iterator& bl, int64_t pool)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(objects, bl);
  {
    map<string,string> attrs;  // deprecated
    decode(attrs, bl);
  }
  ceph::buffer::list old_logbl;   // not used
  decode(old_logbl, bl);
  decode(valid_through, bl);
  decode(incr_since, bl);
  DECODE_FINISH(bl);

  // handle hobject_t upgrade
  // 旧格式需要以修正后的对象标识重建有序表。
  if (struct_v < 3) {
    map<hobject_t, object> tmp;
    tmp.swap(objects);
    for (auto i = tmp.begin(); i != tmp.end(); ++i) {
      hobject_t first(i->first);
      // 只为缺失池号的普通对象填入外层池号。
      if (!first.is_max() && first.pool == -1)
	first.pool = pool;
      objects[first] = i->second;
    }
  }
}

void ScrubMap::dump(Formatter *f) const
{
  f->dump_stream("valid_through") << valid_through;
  f->dump_stream("incremental_since") << incr_since;
  f->open_array_section("objects");
  for (auto p = objects.cbegin(); p != objects.cend(); ++p) {
    f->open_object_section("object");
    f->dump_string("name", p->first.oid.name);
    f->dump_unsigned("hash", p->first.get_hash());
    f->dump_string("key", p->first.get_key());
    f->dump_int("snapid", p->first.snap);
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

list<ScrubMap> ScrubMap::generate_test_instances()
{
  list<ScrubMap> o;
  o.emplace_back();
  o.emplace_back();
  o.back().valid_through = eversion_t(1, 2);
  o.back().incr_since = eversion_t(3, 4);
  list<object> obj = object::generate_test_instances();
  o.back().objects[hobject_t(object_t("foo"), "fookey", 123, 456, 0, "")] = obj.back();
  obj.pop_back();
  o.back().objects[hobject_t(object_t("bar"), string(), 123, 456, 0, "")] = obj.back();
  return o;
}

// -- ScrubMap::object --

// 保存单对象巡检结果，同时向旧端提供合并后的读错误标志。
void ScrubMap::object::encode(ceph::buffer::list& bl) const
{
  // 任一纠删码摘要或长度异常都应让旧端看到读错误。
  bool compat_read_error = read_error || ec_hash_mismatch || ec_size_mismatch;
  ENCODE_START(10, 7, bl);
  encode(size, bl);
  encode(negative, bl);
  encode(attrs, bl);
  // 数据和映射的摘要各有存在标志，不能用摘要数值判断是否计算过。
  encode(digest, bl);
  encode(digest_present, bl);
  encode((uint32_t)0, bl);  // obsolete nlinks
  encode((uint32_t)0, bl);  // snapcolls
  encode(omap_digest, bl);
  encode(omap_digest_present, bl);
  encode(compat_read_error, bl);
  encode(stat_error, bl);
  // 新布局单独保留读失败、分片摘要异常和长度异常。
  encode(read_error, bl);
  encode(ec_hash_mismatch, bl);
  encode(ec_size_mismatch, bl);
  encode(large_omap_object_found, bl);
  encode(large_omap_object_key_count, bl);
  encode(large_omap_object_value_size, bl);
  encode(object_omap_bytes, bl);
  encode(object_omap_keys, bl);
  ENCODE_FINISH(bl);
}

// 还原对象巡检状态并将历史合并错误映射到可用的细分字段。
void ScrubMap::object::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(10, bl);
  decode(size, bl);
  bool tmp, compat_read_error = false;
  decode(tmp, bl);
  negative = tmp;
  decode(attrs, bl);
  decode(digest, bl);
  decode(tmp, bl);
  digest_present = tmp;
  {
    // 消费旧链接计数和快照集合以对齐映射摘要。
    uint32_t nlinks;
    decode(nlinks, bl);
    set<snapid_t> snapcolls;
    decode(snapcolls, bl);
  }
  decode(omap_digest, bl);
  decode(tmp, bl);
  omap_digest_present = tmp;
  decode(compat_read_error, bl);
  decode(tmp, bl);
  stat_error = tmp;
  // 第八版起才能区分普通读取错误和纠删码校验异常。
  if (struct_v >= 8) {
    decode(tmp, bl);
    read_error = tmp;
    decode(tmp, bl);
    ec_hash_mismatch = tmp;
    decode(tmp, bl);
    ec_size_mismatch = tmp;
  }
  // If older encoder found a read_error, set read_error
  // 只有旧错误位存在且没有具体原因时才回退为一般读错误。
  if (compat_read_error && !read_error && !ec_hash_mismatch && !ec_size_mismatch)
    read_error = true;
  // 超大映射报告附带触发检测的键数和值大小。
  if (struct_v >= 9) {
    decode(tmp, bl);
    large_omap_object_found = tmp;
    decode(large_omap_object_key_count, bl);
    decode(large_omap_object_value_size, bl);
  }
  // 第十版另存本对象映射的总字节数和键数。
  if (struct_v >= 10) {
    decode(object_omap_bytes, bl);
    decode(object_omap_keys, bl);
  }
  DECODE_FINISH(bl);
}

void ScrubMap::object::dump(Formatter *f) const
{
  f->dump_int("size", size);
  f->dump_int("negative", negative);
  f->open_array_section("attrs");
  for (auto p = attrs.cbegin(); p != attrs.cend(); ++p) {
    f->open_object_section("attr");
    f->dump_string("name", p->first);
    f->dump_int("length", p->second.length());
    f->close_section();
  }
  f->close_section();
}

auto ScrubMap::object::generate_test_instances() -> list<object>
{
  list<object> o;

  o.emplace_back();
  o.emplace_back();
  o.back().negative = true;
  o.emplace_back();
  o.back().size = 123;
  {
    bufferlist foobl;
    foobl.push_back(ceph::buffer::copy("foo", 3));
    o.back().attrs["foo"] = std::move(foobl);
  }
  {
    bufferlist barbl;
    barbl.push_back(ceph::buffer::copy("barval", 6));
    o.back().attrs["bar"] = std::move(barbl);
  }
  return o;
}

// -- ScrubMapBuilder --

ostream& operator<<(ostream& out, const ScrubMapBuilder& bldr)
{
  return out << bldr.fmt_print();
}

std::string ScrubMapBuilder::fmt_print() const
{
  const string elem = pos < ls.size() ? fmt::format(" {}", ls[pos]) : "";
  const string byte_pos = data_pos < 0 ? fmt::format(" byte {}", data_pos) : "";
  const string key = !omap_pos.empty() ? fmt::format(" key {}", omap_pos) : "";
  const string ret_s = ret ? fmt::format(" ret {}", ret) : "";

  return fmt::format(
    "({}/{}{} metadata_done {}{}{}{}{})",
    pos, ls.size(), elem, static_cast<int>(metadata_done),
    byte_pos, key, (deep ? " deep" : ""), ret_s);
}

// -- pool_pg_num_history_t --

// 裁剪映射历史时为仍需查询的池保留边界之前最近一次数量变化。
void pool_pg_num_history_t::prune(epoch_t oldest_epoch) {
  auto i = deleted_pools.begin();
  // 删除记录按时期排列，遇到仍在保留范围内的首项就停止。
  while (i != deleted_pools.end()) {
    if (i->first >= oldest_epoch) {
      break;
    }
    // 先移除已过期池的全部数量历史，再移除对应删除记录。
    pg_nums.erase(i->second);
    i = deleted_pools.erase(i);
  }
  // 逐池寻找首个不早于保留边界的变化。
  for (auto& j : pg_nums) {
    auto k = j.second.lower_bound(oldest_epoch);
    // keep this and the entry before it (just to be paranoid)
    // 若存在前驱则保留它，才能推断边界时期之前已生效的 PG 数量。
    if (k != j.second.begin()) {
      --k;
      j.second.erase(j.second.begin(), k);
    }
  }
}

// 保存历史进度、各池数量变化和按时期排列的删除记录。
void pool_pg_num_history_t::encode(ceph::buffer::list& bl) const {
  ENCODE_START(1, 1, bl);
  encode(epoch, bl);
  encode(pg_nums, bl);
  encode(deleted_pools, bl);
  ENCODE_FINISH(bl);
}

// 还原数量历史及删除索引，供后续按映射时期裁剪。
void pool_pg_num_history_t::decode(ceph::buffer::list::const_iterator& p) {
  DECODE_START(1, p);
  decode(epoch, p);
  decode(pg_nums, p);
  decode(deleted_pools, p);
  DECODE_FINISH(p);
}

void pool_pg_num_history_t::dump(ceph::Formatter *f) const {
  f->dump_unsigned("epoch", epoch);
  f->open_object_section("pools");
  for (auto& i : pg_nums) {
    f->open_object_section("pool");
    f->dump_unsigned("pool_id", i.first);
    f->open_array_section("changes");
    for (auto& j : i.second) {
      f->open_object_section("change");
      f->dump_unsigned("epoch", j.first);
      f->dump_unsigned("pg_num", j.second);
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("deleted_pools");
  for (auto& i : deleted_pools) {
    f->open_object_section("deletion");
    f->dump_unsigned("pool_id", i.second);
    f->dump_unsigned("epoch", i.first);
    f->close_section();
  }
  f->close_section();
}

std::list<pool_pg_num_history_t> pool_pg_num_history_t::generate_test_instances() {
  std::list<pool_pg_num_history_t> ls;
  ls.emplace_back();
  return ls;
}

std::ostream& operator<<(std::ostream& out, const pool_pg_num_history_t& h) {
  return out << "pg_num_history(e" << h.epoch
	     << " pg_nums " << h.pg_nums
	     << " deleted_pools " << h.deleted_pools
	     << ")";
}

// -- OSDOp --

ostream& operator<<(ostream& out, const OSDOp& op)
{
  out << ceph_osd_op_name(op.op.op);
  if (ceph_osd_op_type_data(op.op.op)) {
    // data extent
    switch (op.op.op) {
    case CEPH_OSD_OP_ASSERT_VER:
      out << " v" << op.op.assert_ver.ver;
      break;
    case CEPH_OSD_OP_TRUNCATE:
      out << " " << op.op.extent.offset;
      break;
    case CEPH_OSD_OP_MASKTRUNC:
    case CEPH_OSD_OP_TRIMTRUNC:
      out << " " << op.op.extent.truncate_seq << "@"
	  << (int64_t)op.op.extent.truncate_size;
      break;
    case CEPH_OSD_OP_ROLLBACK:
      out << " " << snapid_t(op.op.snap.snapid);
      break;
    case CEPH_OSD_OP_WATCH:
      out << " " << ceph_osd_watch_op_name(op.op.watch.op)
	  << " cookie " << op.op.watch.cookie;
      if (op.op.watch.gen)
	out << " gen " << op.op.watch.gen;
      break;
    case CEPH_OSD_OP_NOTIFY:
      out << " cookie " << op.op.notify.cookie;
      break;
    case CEPH_OSD_OP_COPY_GET:
      out << " max " << op.op.copy_get.max;
      break;
    case CEPH_OSD_OP_COPY_FROM:
      out << " ver " << op.op.copy_from.src_version;
      break;
    case CEPH_OSD_OP_SETALLOCHINT:
      out << " object_size " << op.op.alloc_hint.expected_object_size
          << " write_size " << op.op.alloc_hint.expected_write_size;
      break;
    case CEPH_OSD_OP_READ:
    case CEPH_OSD_OP_SPARSE_READ:
    case CEPH_OSD_OP_SYNC_READ:
    case CEPH_OSD_OP_WRITE:
    case CEPH_OSD_OP_WRITEFULL:
    case CEPH_OSD_OP_ZERO:
    case CEPH_OSD_OP_APPEND:
    case CEPH_OSD_OP_MAPEXT:
    case CEPH_OSD_OP_CMPEXT:
      out << " " << op.op.extent.offset << "~" << op.op.extent.length;
      if (op.op.extent.truncate_seq)
	out << " [" << op.op.extent.truncate_seq << "@"
	    << (int64_t)op.op.extent.truncate_size << "]";
      if (op.op.flags)
	out << " [" << ceph_osd_op_flag_string(op.op.flags) << "]";
    default:
      // don't show any arg info
      break;
    }
  } else if (ceph_osd_op_type_attr(op.op.op)) {
    // xattr name
    if (op.op.xattr.name_len && op.indata.length()) {
      out << " ";
      op.indata.write(0, op.op.xattr.name_len, out);
    }
    if (op.op.xattr.value_len)
      out << " (" << op.op.xattr.value_len << ")";
    if (op.op.op == CEPH_OSD_OP_CMPXATTR)
      out << " op " << (int)op.op.xattr.cmp_op
	  << " mode " << (int)op.op.xattr.cmp_mode;
  } else if (ceph_osd_op_type_exec(op.op.op)) {
    // class.method
    if (op.op.cls.class_len && op.indata.length()) {
      out << " ";
      op.indata.write(0, op.op.cls.class_len, out);
      out << ".";
      op.indata.write(op.op.cls.class_len, op.op.cls.method_len, out);
    }
  } else if (ceph_osd_op_type_pg(op.op.op)) {
    switch (op.op.op) {
    case CEPH_OSD_OP_PGLS:
    case CEPH_OSD_OP_PGLS_FILTER:
    case CEPH_OSD_OP_PGNLS:
    case CEPH_OSD_OP_PGNLS_FILTER:
      out << " start_epoch " << op.op.pgls.start_epoch;
      break;
    case CEPH_OSD_OP_PG_HITSET_LS:
      break;
    case CEPH_OSD_OP_PG_HITSET_GET:
      out << " " << utime_t(op.op.hit_set_get.stamp);
      break;
    case CEPH_OSD_OP_SCRUBLS:
      break;
    case CEPH_OSD_OP_PG_POOL_MIGRATION_RESERVE:
      break;
    case CEPH_OSD_OP_PG_POOL_MIGRATION_RELEASE:
      break;
    }
  }
  if (op.indata.length()) {
    out << " in=" << op.indata.length() << "b";
  }
  if (op.outdata.length()) {
    out << " out=" << op.outdata.length() << "b";
  }
  return out;
}


// 按回复头中的子操作长度把连续数据拆回原操作顺序。
void OSDOp::split_osd_op_vector_out_data(vector<OSDOp>& ops, ceph::buffer::list& in)
{
  auto datap = in.begin();
  // 所有子操作共用同一游标，零长度项既不消费字节也不清空已有输出。
  for (unsigned i = 0; i < ops.size(); i++) {
    if (ops[i].op.payload_len) {
      // 按声明的字节数推进游标，载荷不足会由缓冲区读取报告错误。
      datap.copy(ops[i].op.payload_len, ops[i].outdata);
    }
  }
}

// 按请求顺序拼接子操作输出，同时回填回复头中的字节长度。
void OSDOp::merge_osd_op_vector_out_data(vector<OSDOp>& ops, ceph::buffer::list& out)
{
  for (unsigned i = 0; i < ops.size(); i++) {
    // 即使没有输出也要写零，防止沿用请求阶段的载荷长度。
    ops[i].op.payload_len = ops[i].outdata.length();
    // 追加数据后仍保留各项输出，MOSDOpReply 用 bdata_encode 防止再次编码时重复拼接。
    if (ops[i].outdata.length()) {
      out.append(ops[i].outdata);
    }
  }
}

// 为 PG 元数据事务准备待写键值和待删键，返回时尚未提交事务。
int prepare_info_keymap(
  CephContext* cct,
  map<string,bufferlist> *km,
  string *key_to_remove,
  epoch_t epoch,
  pg_info_t &info,
  pg_info_t &last_written_info,
  PastIntervals &past_intervals,
  bool dirty_big_info,
  bool dirty_epoch,
  bool try_fast_info,
  PerfCounters *logger,
  DoutPrefixProvider *dpp)
{
  // 映射时期单独写键，即使后面仅生成快速记录也要保留这次变化。
  if (dirty_epoch) {
    encode(epoch, (*km)[string(epoch_key)]);
  }

  if (logger)
    logger->inc(l_osd_pg_info);

  // try to do info efficiently?
  // 大字段未变、允许快速写且更新版本前进时才尝试缩小写入范围。
  if (!dirty_big_info && try_fast_info &&
      info.last_update > last_written_info.last_update) {
    pg_fast_info_t fast;
    // 从当前信息提取快速格式能表示的版本和高频统计。
    fast.populate_from(info);
    // 在上次写入的内存副本上试用快速记录，这一步会推进副本版本。
    bool did = fast.try_apply_to(&last_written_info);
    // 快速记录只接受严格更新的版本，上面的版本比较保证本次能够应用。
    ceph_assert(did);  // we verified last_update increased above
    // 试用后与当前信息相等才说明快速格式足以表达本轮变化。
    if (info == last_written_info) {
      // 仅写快速键即可重建当前信息，直接返回并保留原完整记录。
      encode(fast, (*km)[string(fastinfo_key)]);
      if (logger)
	logger->inc(l_osd_pg_fastinfo);
      return 0;
    }
    if (dpp) {
      ldpp_dout(dpp, 30) << __func__ << " fastinfo failed, info:\n";
      {
	JSONFormatter jf(true);
	jf.dump_object("info", info);
	jf.flush(*_dout);
      }
      {
	*_dout << "\nlast_written_info:\n";
	JSONFormatter jf(true);
	jf.dump_object("last_written_info", last_written_info);
	jf.flush(*_dout);
      }
      *_dout << dendl;
    }
  // 版本未前进时旧快速记录可能在重载后覆盖回退结果。
  } else if (info.last_update <= last_written_info.last_update) {
    // clean up any potentially stale fastinfo key resulting from last_update
    // not moving forwards (e.g., a backwards jump during peering)
    // 只交回待删键名，调用方会将删除和元数据更新放入同一事务。
    *key_to_remove = fastinfo_key;
  }

  // 快速写未命中时以当前完整状态替换内存基线。
  last_written_info = info;

  // info.  store purged_snaps separately.
  interval_set<snapid_t> purged_snaps;
  // 临时移出已清理快照集合，普通信息键无需重复保存大字段。
  purged_snaps.swap(info.purged_snaps);
  encode(info, (*km)[string(info_key)]);
  // 编码后立即换回集合，供后续大字段写入和内存查询。
  purged_snaps.swap(info.purged_snaps);

  // 仅大字段有变化时才重写历史区间和已清理快照。
  if (dirty_big_info) {
    // potentially big stuff
    bufferlist& bigbl = (*km)[string(biginfo_key)];
    // 两项共用一个键，读取时须按区间在前、快照在后的顺序解析。
    encode(past_intervals, bigbl);
    encode(info.purged_snaps, bigbl);
    //dout(20) << "write_info bigbl " << bigbl.length() << dendl;
    if (logger)
      logger->inc(l_osd_pg_biginfo);
  }

  // 返回成功表示键值准备完毕，写入和删除仍由调用方安排。
  return 0;
}

// 将 PG 分片集合的创建加入调用方事务。
void create_pg_collection(
  ceph::os::Transaction& t, spg_t pgid, int bits)
{
  coll_t coll(pgid);
  // 分裂位数决定集合覆盖的对象哈希范围，此处尚未执行创建。
  t.create_collection(coll, bits);
}

// 在同一事务中设置集合提示并初始化 PG 元数据对象。
void init_pg_ondisk(
  ceph::os::Transaction& t,
  spg_t pgid,
  const pg_pool_t *pool)
{
  coll_t coll(pgid);
  // 有池配置时才可按当前 PG 数摊分预期对象总数。
  if (pool) {
    // Give a hint to the PG collection
    bufferlist hint;
    uint32_t pg_num = pool->get_pg_num();
    // 整除得到每个 PG 的预期对象数，仅用于存储布局提示。
    uint64_t expected_num_objects_pg = pool->expected_num_objects / pg_num;
    encode(pg_num, hint);
    encode(expected_num_objects_pg, hint);
    uint32_t hint_type = ceph::os::Transaction::COLL_HINT_EXPECTED_NUM_OBJECTS;
    // 把总 PG 数与单 PG 估计值作为一份集合提示交给存储层。
    t.collection_hint(coll, hint_type, hint);
  }

  // 从分片标识派生元数据对象，先确保对象存在再设置键值。
  ghobject_t pgmeta_oid(pgid.make_pgmeta_oid());
  t.touch(coll, pgmeta_oid);
  // 仅为 Crimson 池的元数据对象附加日志用途提示。
  if (pool && pool->is_crimson()) {
    t.set_alloc_hint(coll, pgmeta_oid,
      0, 0, CEPH_OSD_ALLOC_HINT_FLAG_LOG);
  }
  map<string,bufferlist> values;
  __u8 struct_v = pg_latest_struct_v;
  // 写入当前磁盘结构版本，供以后加载 PG 时判断布局。
  encode(struct_v, values[string(infover_key)]);
  t.omap_setkeys(coll, pgmeta_oid, values);
}

// 过滤器构造时尚未绑定运行上下文。
PGLSFilter::PGLSFilter() : cct(nullptr)
{
}

// 基类析构不承担额外的过滤状态清理。
PGLSFilter::~PGLSFilter()
{
}

// 从列举参数读取要匹配的扩展属性名和期望值。
int PGLSPlainFilter::init(ceph::bufferlist::const_iterator &params)
{
  try {
    decode(xattr, params);
    decode(val, params);
  // 参数被截断或格式错误时向请求方返回无效参数。
  } catch (ceph::buffer::error &e) {
    return -EINVAL;
  }
  return 0;
}

// 按完整字节内容比较属性值，内嵌零字节也参与匹配。
bool PGLSPlainFilter::filter(const hobject_t& obj,
                             const ceph::bufferlist& xattr_data) const
{
  return xattr_data.contents_equal(val.c_str(), val.size());
}

// 将已选请求队列转换成配置名称，未知枚举返回占位名。
std::string_view get_op_queue_type_name(const op_queue_type_t &q)
{
  switch (q) {
    case op_queue_type_t::WeightedPriorityQueue:
      return "wpq";
    case op_queue_type_t::mClockScheduler:
      return "mclock_scheduler";
    case op_queue_type_t::PrioritizedQueue:
      return "PrioritizedQueue";
    default:
      return "unknown";
  }
}

// 按大小写精确识别队列名字，未知名称不给出默认策略。
std::optional<op_queue_type_t> get_op_queue_type_by_name(
  const std::string_view &s)
{
  if (s == "wpq") {
    return op_queue_type_t::WeightedPriorityQueue;
  } else if (s == "mclock_scheduler") {
    return op_queue_type_t::mClockScheduler;
  } else if (s == "PrioritizedQueue") {
    return op_queue_type_t::PrioritizedQueue;
  // 返回空选项，让调用方决定如何处理无法识别的配置。
  } else {
    return std::nullopt;
  }
}
