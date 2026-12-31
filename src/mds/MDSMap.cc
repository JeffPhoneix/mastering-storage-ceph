// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "MDSMap.h"
#include "mds/cephfs_features.h"

#include <ostream>

#include "common/debug.h"
#include "common/Formatter.h"
#include "common/StackStringStream.h"
#include "include/container_ios.h"
#include "mon/health_check.h"

using std::dec;
using std::hex;
using std::list;
using std::make_pair;
using std::map;
using std::multimap;
using std::ostream;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::Formatter;

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_

const std::map<int, std::string> MDSMap::flag_display = {
  {CEPH_MDSMAP_NOT_JOINABLE, "joinable"}, //inverse for user display
  {CEPH_MDSMAP_ALLOW_SNAPS, "allow_snaps"},
  {CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS, "allow_multimds_snaps"},
  {CEPH_MDSMAP_ALLOW_STANDBY_REPLAY, "allow_standby_replay"},
  {CEPH_MDSMAP_REFUSE_CLIENT_SESSION, "refuse_client_session"},
  {CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS, "refuse_standby_for_another_fs"},
  {CEPH_MDSMAP_BALANCE_AUTOMATE, "balance_automate"}
};

// 依靠成员初值构造尚未接收监视器版本的图。
MDSMap::MDSMap() noexcept = default;
// 容器随图释放，跨图使用的成员信息需提前复制。
MDSMap::~MDSMap() noexcept = default;

// 监视器可用空图通知进程当前已无所属角色。
MDSMap MDSMap::create_null_mdsmap() {
  MDSMap null_map;
  /* Use the largest epoch so it's always bigger than whatever the MDS has. */
  // 选最大版本以越过接收端的旧图过滤，区别于等待初始化的零版本。
  null_map.epoch = std::numeric_limits<decltype(epoch)>::max();
  return null_map;
}

// features
// 信标用这份全集通告能力，守护进程也用它检查能否写入所收图要求的格式。
CompatSet MDSMap::get_compat_set_all() {
  CompatSet::FeatureSet feature_compat;
  CompatSet::FeatureSet feature_ro_compat;
  // 本组能力都列入不兼容集合，缺少其中所需项的进程不能接管写入。
  CompatSet::FeatureSet feature_incompat;
  // 先纳入基础布局、客户端写区间和目录默认布局。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_BASE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_CLIENTRANGES);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_FILELAYOUT);
  // 目录 inode 的存放方式、版本编码和分片存储都要能识别。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_DIRINODE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_ENCODING);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_OMAPDIRFRAG);
  // 全集包含内联数据，即使当前文件系统未启用该策略。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_INLINE);
  // 同时支持去除锚点表后的元数据和新版文件布局。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_NOANCHOR);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_FILE_LAYOUT_V2);
  // 快照域格式、次级日志段和子卷静默各有独立能力位。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_SNAPREALM_V2);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_MINORLOGSEGMENTS);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_QUIESCE_SUBVOLUMES);

  // 将两类空集合与实际的不兼容要求按兼容集构造顺序组合。
  return CompatSet(feature_compat, feature_ro_compat, feature_incompat);
}

// FSMap 用这组默认要求初始化自身，后续仍可按文件系统调整。
CompatSet MDSMap::get_compat_set_default() {
  CompatSet::FeatureSet feature_compat;
  CompatSet::FeatureSet feature_ro_compat;
  CompatSet::FeatureSet feature_incompat;
  // 默认要求包含基础元数据、目录布局及分片编码能力。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_BASE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_CLIENTRANGES);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_FILELAYOUT);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_DIRINODE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_ENCODING);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_OMAPDIRFRAG);
  // 与全集相比跳过内联数据位，保留无锚点表和新版布局要求。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_NOANCHOR);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_FILE_LAYOUT_V2);
  // 默认集合也覆盖新版快照域、次级日志段和子卷静默。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_SNAPREALM_V2);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_MINORLOGSEGMENTS);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_QUIESCE_SUBVOLUMES);

  return CompatSet(feature_compat, feature_ro_compat, feature_incompat);
}

// base (pre v0.20)
// 解码未携带文件系统兼容集的旧图时只建立最小要求。
CompatSet MDSMap::get_compat_set_base() {
  CompatSet::FeatureSet feature_compat_base;
  CompatSet::FeatureSet feature_incompat_base;
  // 旧格式无法证明支持后续扩展，只补基础位。
  feature_incompat_base.insert(MDS_FEATURE_INCOMPAT_BASE);
  CompatSet::FeatureSet feature_ro_compat_base;

  return CompatSet(feature_compat_base, feature_ro_compat_base, feature_incompat_base);
}

// pre-v16.2.5 CompatSet in MDS beacon
// 旧进程记录没有自己的兼容集时按历史信标内容还原。
CompatSet MDSMap::get_compat_set_v16_2_4() {
  CompatSet::FeatureSet feature_compat;
  CompatSet::FeatureSet feature_ro_compat;
  CompatSet::FeatureSet feature_incompat;
  // 按旧信标列出基础布局到目录分片存储的能力。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_BASE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_CLIENTRANGES);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_FILELAYOUT);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_DIRINODE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_ENCODING);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_OMAPDIRFRAG);
  // 旧信标已经包含内联数据，不能直接沿用当前默认集。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_INLINE);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_NOANCHOR);
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_FILE_LAYOUT_V2);
  // 历史能力止于第二版快照域，不推断支持后加的日志段或静默能力。
  feature_incompat.insert(MDS_FEATURE_INCOMPAT_SNAPREALM_V2);
  return CompatSet(feature_compat, feature_ro_compat, feature_incompat);
}

void MDSMap::mds_info_t::dump(Formatter *f) const
{
  f->dump_unsigned("gid", global_id);
  f->dump_string("name", name);
  f->dump_int("rank", rank);
  f->dump_int("incarnation", inc);
  f->dump_stream("state") << ceph_mds_state_name(state);
  f->dump_int("state_seq", state_seq);
  f->dump_stream("addr") << addrs.get_legacy_str();
  f->dump_object("addrs", addrs);
  f->dump_int("join_fscid", join_fscid);
  if (laggy_since != utime_t())
    f->dump_stream("laggy_since") << laggy_since;
  
  f->open_array_section("export_targets");
  for (set<mds_rank_t>::iterator p = export_targets.begin();
       p != export_targets.end(); ++p) {
    f->dump_int("mds", *p);
  }
  f->close_section();
  f->dump_unsigned("features", mds_features);
  f->dump_unsigned("flags", flags);
  f->dump_object("compat", compat);
}

void MDSMap::mds_info_t::dump(std::ostream& o) const
{
  o << "[mds." << name << "{" <<  rank << ":" << global_id << "}"
       << " state " << ceph_mds_state_name(state)
       << " seq " << state_seq;
  if (laggy()) {
    o << " laggy since " << laggy_since;
  }
  if (!export_targets.empty()) {
    o << " export targets " << export_targets;
  }
  if (is_frozen()) {
    o << " frozen";
  }
  if (join_fscid != FS_CLUSTER_ID_NONE) {
    o << " join_fscid=" << join_fscid;
  }
  o << " addr " << addrs;
  o << " compat ";
  compat.printlite(o);
  o << "]";
}

auto MDSMap::mds_info_t::generate_test_instances() -> std::list<mds_info_t>
{
  std::list<mds_info_t> ls;
  mds_info_t sample;
  ls.push_back(std::move(sample));
  sample = mds_info_t();
  sample.global_id = 1;
  sample.name = "test_instance";
  sample.rank = 0;
  ls.push_back(std::move(sample));
  return ls;
}

void MDSMap::dump(Formatter *f) const
{
  f->dump_int("epoch", epoch);
  f->dump_unsigned("flags", flags);
  dump_flags_state(f);
  f->dump_unsigned("ever_allowed_features", ever_allowed_features);
  f->dump_unsigned("explicitly_allowed_features", explicitly_allowed_features);
  f->dump_stream("created") << created;
  f->dump_stream("modified") << modified;
  f->dump_int("tableserver", tableserver);
  f->dump_int("root", root);
  f->dump_int("session_timeout", session_timeout);
  f->dump_int("session_autoclose", session_autoclose);
  f->open_object_section("required_client_features");
  cephfs_dump_features(f, required_client_features);
  f->close_section();
  f->dump_int("max_file_size", max_file_size);
  f->dump_int("max_xattr_size", max_xattr_size);
  f->dump_int("last_failure", last_failure);
  f->dump_int("last_failure_osd_epoch", last_failure_osd_epoch);
  f->open_object_section("compat");
  compat.dump(f);
  f->close_section();
  f->dump_int("max_mds", max_mds);
  f->open_array_section("in");
  for (set<mds_rank_t>::const_iterator p = in.begin(); p != in.end(); ++p)
    f->dump_int("mds", *p);
  f->close_section();
  f->open_object_section("up");
  for (map<mds_rank_t,mds_gid_t>::const_iterator p = up.begin(); p != up.end(); ++p) {
    char s[14];
    sprintf(s, "mds_%d", int(p->first));
    f->dump_int(s, p->second);
  }
  f->close_section();
  f->open_array_section("failed");
  for (set<mds_rank_t>::const_iterator p = failed.begin(); p != failed.end(); ++p)
    f->dump_int("mds", *p);
  f->close_section();
  f->open_array_section("damaged");
  for (set<mds_rank_t>::const_iterator p = damaged.begin(); p != damaged.end(); ++p)
    f->dump_int("mds", *p);
  f->close_section();
  f->open_array_section("stopped");
  for (set<mds_rank_t>::const_iterator p = stopped.begin(); p != stopped.end(); ++p)
    f->dump_int("mds", *p);
  f->close_section();
  f->open_object_section("info");
  for (const auto& [gid, info] : mds_info) {
    char s[25]; // 'gid_' + len(str(ULLONG_MAX)) + '\0'
    sprintf(s, "gid_%llu", (long long unsigned)gid);
    f->open_object_section(s);
    info.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("data_pools");
  for (const auto& p: data_pools)
    f->dump_int("pool", p);
  f->close_section();
  f->dump_int("metadata_pool", metadata_pool);
  f->dump_bool("enabled", enabled);
  f->dump_string("fs_name", fs_name);
  f->dump_string("balancer", balancer);
  f->dump_string("bal_rank_mask", bal_rank_mask);
  f->dump_int("standby_count_wanted", std::max(0, standby_count_wanted));
  f->dump_bool("standby_enable_host_anti_affinity", standby_enable_host_anti_affinity);
  f->dump_unsigned("qdb_leader", qdb_cluster_leader);
  f->open_array_section("qdb_cluster");
  for (auto m: qdb_cluster_members) {
    f->dump_int("member", m);
  }
  f->close_section();
}

void MDSMap::dump_flags_state(Formatter *f) const
{
    f->open_object_section("flags_state");
    f->dump_bool(flag_display.at(CEPH_MDSMAP_NOT_JOINABLE), joinable());
    f->dump_bool(flag_display.at(CEPH_MDSMAP_ALLOW_SNAPS), allows_snaps());
    f->dump_bool(flag_display.at(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS), allows_multimds_snaps());
    f->dump_bool(flag_display.at(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY), allows_standby_replay());
    f->dump_bool(flag_display.at(CEPH_MDSMAP_REFUSE_CLIENT_SESSION), test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION));
    f->dump_bool(flag_display.at(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS), test_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS));
    f->dump_bool(flag_display.at(CEPH_MDSMAP_BALANCE_AUTOMATE), test_flag(CEPH_MDSMAP_BALANCE_AUTOMATE));
    f->close_section();
}

std::list<MDSMap> MDSMap::generate_test_instances()
{
  std::list<MDSMap> ls;
  MDSMap m;
  m.max_mds = 1;
  m.data_pools.push_back(0);
  m.metadata_pool = 1;
  m.cas_pool = 2;
  m.compat = get_compat_set_all();

  // these aren't the defaults, just in case anybody gets confused
  m.session_timeout = 61;
  m.session_autoclose = 301;
  m.max_file_size = 1<<24;
  ls.push_back(std::move(m));

  return ls;
}

void MDSMap::print(ostream& out) const
{
  out << "fs_name\t" << fs_name << "\n";
  out << "epoch\t" << epoch << "\n";
  out << "flags\t" << hex << flags << dec;
  print_flags(out);
  out << "\n";
  out << "created\t" << created << "\n";
  out << "modified\t" << modified << "\n";
  out << "tableserver\t" << tableserver << "\n";
  out << "root\t" << root << "\n";
  out << "session_timeout\t" << session_timeout << "\n"
      << "session_autoclose\t" << session_autoclose << "\n";
  out << "max_file_size\t" << max_file_size << "\n";
  out << "max_xattr_size\t" << max_xattr_size << "\n";
  out << "required_client_features\t" << cephfs_stringify_features(required_client_features) << "\n";
  out << "last_failure\t" << last_failure << "\n"
      << "last_failure_osd_epoch\t" << last_failure_osd_epoch << "\n";
  out << "compat\t" << compat << "\n";
  out << "max_mds\t" << max_mds << "\n";
  out << "in\t" << in << "\n"
      << "up\t" << up << "\n"
      << "failed\t" << failed << "\n"
      << "damaged\t" << damaged << "\n"
      << "stopped\t" << stopped << "\n";
  out << "data_pools\t" << data_pools << "\n";
  out << "metadata_pool\t" << metadata_pool << "\n";
  out << "inline_data\t" << (inline_data_enabled ? "enabled" : "disabled") << "\n";
  out << "balancer\t" << balancer << "\n";
  out << "bal_rank_mask\t" << bal_rank_mask << "\n";
  out << "standby_count_wanted\t" << std::max(0, standby_count_wanted) << "\n";
  out << "standby_enable_host_anti_affinity\t" << (standby_enable_host_anti_affinity ? "true" : "false") << "\n";
  out << "qdb_cluster\tleader: " << qdb_cluster_leader << " members: " << qdb_cluster_members << std::endl;

  multimap< pair<mds_rank_t, unsigned>, mds_gid_t > foo;
  for (const auto &p : mds_info) {
    foo.insert(std::make_pair(
          std::make_pair(p.second.rank, p.second.inc-1), p.first));
  }

  for (const auto &p : foo) {
    out << mds_info.at(p.second) << "\n";
  }
}

void MDSMap::print_summary(Formatter *f, ostream *out) const
{
  map<mds_rank_t,string> by_rank;
  map<string,int> by_state;

  if (f) {
    f->dump_unsigned("epoch", get_epoch());
    f->dump_unsigned("up", up.size());
    f->dump_unsigned("in", in.size());
    f->dump_unsigned("max", max_mds);
  } else {
    *out << "e" << get_epoch() << ": " << up.size() << "/" << in.size() << "/" << max_mds << " up";
  }

  if (f)
    f->open_array_section("by_rank");
  for (const auto &p : mds_info) {
    string s = ceph_mds_state_name(p.second.state);
    if (p.second.laggy())
      s += "(laggy or crashed)";

    if (p.second.rank >= 0 && p.second.state != MDSMap::STATE_STANDBY_REPLAY) {
      if (f) {
	f->open_object_section("mds");
	f->dump_unsigned("rank", p.second.rank);
	f->dump_string("name", p.second.name);
	f->dump_string("status", s);
	f->close_section();
      } else {
	by_rank[p.second.rank] = p.second.name + "=" + s;
      }
    } else {
      by_state[s]++;
    }
  }
  if (f) {
    f->close_section();
  } else {
    if (!by_rank.empty())
      *out << " " << by_rank;
  }

  for (map<string,int>::reverse_iterator p = by_state.rbegin(); p != by_state.rend(); ++p) {
    if (f) {
      f->dump_unsigned(p->first.c_str(), p->second);
    } else {
      *out << ", " << p->second << " " << p->first;
    }
  }

  if (!failed.empty()) {
    if (f) {
      f->dump_unsigned("failed", failed.size());
    } else {
      *out << ", " << failed.size() << " failed";
    }
  }

  if (!damaged.empty()) {
    if (f) {
      f->dump_unsigned("damaged", damaged.size());
    } else {
      *out << ", " << damaged.size() << " damaged";
    }
  }
  //if (stopped.size())
  //out << ", " << stopped.size() << " stopped";
}

void MDSMap::print_flags(std::ostream& out) const {
 if (joinable())
    out << " " << flag_display.at(CEPH_MDSMAP_NOT_JOINABLE);
  if (allows_snaps())
    out << " " << flag_display.at(CEPH_MDSMAP_ALLOW_SNAPS);
  if (allows_multimds_snaps())
    out << " " << flag_display.at(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS);
  if (allows_standby_replay())
    out << " " << flag_display.at(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY);
  if (test_flag(CEPH_MDSMAP_REFUSE_CLIENT_SESSION))
    out << " " << flag_display.at(CEPH_MDSMAP_REFUSE_CLIENT_SESSION);
  if (test_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS))
    out << " " << flag_display.at(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS);
  if (test_flag(CEPH_MDSMAP_BALANCE_AUTOMATE))
    out << " " << flag_display.at(CEPH_MDSMAP_BALANCE_AUTOMATE);
}

void MDSMap::get_health(list<pair<health_status_t,string> >& summary,
			list<pair<health_status_t,string> > *detail) const
{
  if (!failed.empty()) {
    CachedStackStringStream css;
    *css << "mds rank"
	<< ((failed.size() > 1) ? "s ":" ")
	<< failed
	<< ((failed.size() > 1) ? " have":" has")
	<< " failed";
    summary.push_back(make_pair(HEALTH_ERR, css->str()));
    if (detail) {
      for (const auto& r : failed) {
        CachedStackStringStream css;
	*css << "mds." << r << " has failed";
	detail->push_back(make_pair(HEALTH_ERR, css->str()));
      }
    }
  }

  if (!damaged.empty()) {
    CachedStackStringStream css;
    *css << "mds rank"
	 << ((damaged.size() > 1) ? "s ":" ")
	 << damaged
	 << ((damaged.size() > 1) ? " are":" is")
	 << " damaged";
    summary.push_back(make_pair(HEALTH_ERR, css->str()));
    if (detail) {
      for (const auto& r : damaged) {
        CachedStackStringStream css;
	*css << "mds." << r << " is damaged";
	detail->push_back(make_pair(HEALTH_ERR, css->str()));
      }
    }
  }

  if (is_degraded()) {
    summary.push_back(make_pair(HEALTH_WARN, "mds cluster is degraded"));
    if (detail) {
      detail->push_back(make_pair(HEALTH_WARN, "mds cluster is degraded"));
      for (mds_rank_t i = mds_rank_t(0); i< get_max_mds(); i++) {
	if (!is_up(i))
	  continue;
	mds_gid_t gid = up.find(i)->second;
	const auto& info = mds_info.at(gid);
        CachedStackStringStream css;
	if (is_resolve(i))
	  *css << "mds." << info.name << " at " << info.addrs
	     << " rank " << i << " is resolving";
	if (is_replay(i))
	  *css << "mds." << info.name << " at " << info.addrs
	     << " rank " << i << " is replaying journal";
	if (is_rejoin(i))
	  *css << "mds." << info.name << " at " << info.addrs
	     << " rank " << i << " is rejoining";
	if (is_reconnect(i))
	  *css << "mds." << info.name << " at " << info.addrs
	     << " rank " << i << " is reconnecting to clients";
	if (css->strv().length())
	  detail->push_back(make_pair(HEALTH_WARN, css->str()));
      }
    }
  }

  {
    CachedStackStringStream css;
    *css << fs_name << " max_mds " << max_mds;
    summary.push_back(make_pair(HEALTH_WARN, css->str()));
  }

  if ((mds_rank_t)up.size() < max_mds) {
    CachedStackStringStream css;
    *css << fs_name << " has " << up.size()
         << " active MDS(s), but has max_mds of " << max_mds;
    summary.push_back(make_pair(HEALTH_WARN, css->str()));
  }

  set<string> laggy;
  for (const auto &u : up) {
    const auto& info = mds_info.at(u.second);
    if (info.laggy()) {
      laggy.insert(info.name);
      if (detail) {
        CachedStackStringStream css;
	*css << "mds." << info.name << " at " << info.addrs
	    << " is laggy/unresponsive";
	detail->push_back(make_pair(HEALTH_WARN, css->str()));
      }
    }
  }

  if (!laggy.empty()) {
    CachedStackStringStream css;
    *css << "mds " << laggy
	 << ((laggy.size() > 1) ? " are":" is")
	 << " laggy";
    summary.push_back(make_pair(HEALTH_WARN, css->str()));
  }

  if (get_max_mds() > 1 &&
      was_snaps_ever_allowed() && !allows_multimds_snaps()) {
    CachedStackStringStream css;
    *css << "multi-active mds while there are snapshots possibly created by pre-mimic MDS";
    summary.push_back(make_pair(HEALTH_WARN, css->str()));
  }
}

void MDSMap::get_health_checks(health_check_map_t *checks) const
{
  // MDS_DAMAGE
  if (!damaged.empty()) {
    health_check_t& check = checks->get_or_add("MDS_DAMAGE", HEALTH_ERR,
					       "%num% mds daemon%plurals% damaged",
					       damaged.size());
    for (const auto& p : damaged) {
      CachedStackStringStream css;
      *css << "fs " << fs_name << " mds." << p << " is damaged";
      check.detail.push_back(css->str());
    }
  }

  // FS_DEGRADED
  if (is_degraded()) {
    health_check_t& fscheck = checks->get_or_add(
      "FS_DEGRADED", HEALTH_WARN,
      "%num% filesystem%plurals% %isorare% degraded", 1);
    CachedStackStringStream css;
    *css << "fs " << fs_name << " is degraded";
    fscheck.detail.push_back(css->str());

    list<string> detail;
    for (mds_rank_t i = mds_rank_t(0); i< get_max_mds(); i++) {
      if (!is_up(i))
	continue;
      mds_gid_t gid = up.find(i)->second;
      const auto& info = mds_info.at(gid);
      CachedStackStringStream css;
      *css << "fs " << fs_name << " mds." << info.name << " at "
	 << info.addrs << " rank " << i;
      if (is_resolve(i))
	*css << " is resolving";
      if (is_replay(i))
	*css << " is replaying journal";
      if (is_rejoin(i))
	*css << " is rejoining";
      if (is_reconnect(i))
	*css << " is reconnecting to clients";
      if (css->strv().length())
	detail.push_back(css->str());
    }
  }

  // MDS_UP_LESS_THAN_MAX
  if ((mds_rank_t)get_num_in_mds() < get_max_mds()) {
    health_check_t& check = checks->add(
      "MDS_UP_LESS_THAN_MAX", HEALTH_WARN,
      "%num% filesystem%plurals% %isorare% online with fewer MDS than max_mds", 1);
    CachedStackStringStream css;
    *css << "fs " << fs_name << " has " << get_num_in_mds()
         << " MDS online, but wants " << get_max_mds();
    check.detail.push_back(css->str());
  }

  // MDS_ALL_DOWN
  if ((mds_rank_t)get_num_up_mds() == 0 && get_max_mds() > 0) {
    health_check_t &check = checks->add(
      "MDS_ALL_DOWN", HEALTH_ERR,
      "%num% filesystem%plurals% %isorare% offline", 1);
    CachedStackStringStream css;
    *css << "fs " << fs_name << " is offline because no MDS is active for it.";
    check.detail.push_back(css->str());
  }

  if (get_max_mds() > 1 &&
      was_snaps_ever_allowed() && !allows_multimds_snaps()) {
    health_check_t &check = checks->add(
      "MULTIMDS_WITH_OLDSNAPS", HEALTH_ERR,
      "%num% filesystem%plurals% %isorare% multi-active mds with old snapshots", 1);
    CachedStackStringStream css;
    *css << "multi-active mds while there are snapshots possibly created by pre-mimic MDS";
    check.detail.push_back(css->str());
  }

  if (get_inline_data_enabled()) {
    health_check_t &check = checks->add(
      "FS_INLINE_DATA_DEPRECATED", HEALTH_WARN,
      "%num% filesystem%plurals% with deprecated feature inline_data", 1);
    CachedStackStringStream css;
    *css << "fs " << fs_name << " has deprecated feature inline_data enabled.";
    check.detail.push_back(css->str());
  }
}

// 对支持版本封装的接收方，按协商能力决定单条进程记录的版本。
void MDSMap::mds_info_t::encode_versioned(bufferlist& bl, uint64_t features) const
{
  __u8 v = 10;
  // 未协商 Nautilus 特性时退到只写单地址的第七版。
  if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
    v = 7;
  }
  // 封装最低兼容版本和长度，再写身份、秩及其实例代次。
  ENCODE_START(v, 4, bl);
  encode(global_id, bl);
  encode(name, bl);
  encode(rank, bl);
  encode(inc, bl);
  // 状态统一占有符号的四字节，随后写对应信标序号。
  encode((int32_t)state, bl);
  encode(state_seq, bl);
  // 第八版以前只能传一个旧协议地址。
  if (v < 8) {
    encode(addrs.legacy_addr(), bl, features);
  } else {
    // 新版地址向量仍按接收方的地址编码能力写入。
    encode(addrs, bl, features);
  }
  // 保存迟滞起点，旧版指定备用秩和名称的槽位用空值占位。
  encode(laggy_since, bl);
  encode(MDS_RANK_NONE, bl); /* standby_for_rank */
  encode(std::string(), bl); /* standby_for_name */
  // 一并通告导出目标和实例能力，供目标发现与公共特性计算使用。
  encode(export_targets, bl);
  encode(mds_features, bl);
  // 沿用旧文件系统编号槽位，后面的旧跟随开关固定写假。
  encode(join_fscid, bl); /* formerly: standby_for_fscid */
  encode(false, bl);
  // 从第九版起才传递进程冻结等标记。
  if (v >= 9) {
    encode(flags, bl);
  }
  // 第十版起可直接取得该进程的兼容集。
  if (v >= 10) {
    encode(compat, bl);
  }
  // 回填记录长度，解码方可据此越过未知尾部。
  ENCODE_FINISH(bl);
}

// 旧对端只接受第三版字段顺序，没有新封装的长度和最低兼容版本。
void MDSMap::mds_info_t::encode_unversioned(bufferlist& bl) const
{
  __u8 struct_v = 3;
  using ceph::encode;
  // 版本字节之后依次保存进程身份、代次和状态通告。
  encode(struct_v, bl);
  encode(global_id, bl);
  encode(name, bl);
  encode(rank, bl);
  encode(inc, bl);
  encode((int32_t)state, bl);
  encode(state_seq, bl);
  // 强制采用单一旧地址，避免旧读者误读后续时间戳。
  encode(addrs.legacy_addr(), bl, 0);
  encode(laggy_since, bl);
  // 保留旧备用配置的两个槽位，导出目标是此布局的末项。
  encode(MDS_RANK_NONE, bl);
  encode(std::string(), bl);
  encode(export_targets, bl);
}

// 同一入口兼读旧式记录和带长度的新式记录。
void MDSMap::mds_info_t::decode(bufferlist::const_iterator& bl)
{
  // 从第四版开始才有兼容版本和长度，之前按字段顺序推进。
  DECODE_START_LEGACY_COMPAT_LEN(10, 4, 4, bl);
  // 先还原进程与逻辑秩的关联，代次用于检测同秩重启。
  decode(global_id, bl);
  decode(name, bl);
  decode(rank, bl);
  decode(inc, bl);
  // 按线路上的固定宽度读出有正负值的状态码，再转成本地枚举。
  int32_t raw_state;
  decode(raw_state, bl);
  state = (MDSMap::DaemonState)raw_state;
  decode(state_seq, bl);
  // 地址向量解码器兼读旧式单地址，随后恢复迟滞时间。
  decode(addrs, bl);
  decode(laggy_since, bl);
  {
    // 消费已废弃的备用秩和名称，保持后续读取位置正确。
    mds_rank_t standby_for_rank;
    decode(standby_for_rank, bl);
  }
  {
    std::string standby_for_name;
    decode(standby_for_name, bl);
  }
  // 第一版没有导出目标集合。
  if (struct_v >= 2)
    decode(export_targets, bl);
  // 第五版起才能从该记录取得实例特性位。
  if (struct_v >= 5)
    decode(mds_features, bl);
  // 第六版起读取希望加入的文件系统编号。
  if (struct_v >= 6) {
    decode(join_fscid, bl);
  }
  // 消费旧跟随布尔值，当前跟随角色由状态字段判定。
  if (struct_v >= 7) {
    bool standby_replay;
    decode(standby_replay, bl);
  }
  // 旧记录没有第九版加入的进程标志。
  if (struct_v >= 9) {
    decode(flags, bl);
  }
  // 第十版起以进程自己通告的兼容集为准。
  if (struct_v >= 10) {
    decode(compat, bl);
  } else {
    // 更早记录按旧信标回填，不能假定它支持本实现的全部能力。
    compat = MDSMap::get_compat_set_v16_2_4();
  }
  // 按记录边界结束解码，使下一条记录从正确位置开始。
  DECODE_FINISH(bl);
}

std::string MDSMap::mds_info_t::human_name() const
{
  // Like "daemon mds.myhost restarted", "Activating daemon mds.myhost"
  CachedStackStringStream css;
  *css << "daemon mds." << name;
  return css->str();
}

// 发送图时按接收方能力选布局，外层图版本和扩展字段版本分别演进。
void MDSMap::encode(bufferlist& bl, uint64_t features) const
{
  std::map<mds_rank_t,int32_t> inc;  // Legacy field, fake it so that
                                     // old-mon peers have something sane
                                     // during upgrade
  // 为每个已定义秩合成旧代次表，真实实例代次仍在进程记录内。
  for (const auto rank : in) {
    inc.insert(std::make_pair(rank, epoch));
  }

  using ceph::encode;
  // 不支持宽池编号时优先选第二版，即使其他特性可用也走此分支。
  if ((features & CEPH_FEATURE_PGID64) == 0) {
    __u16 v = 2;
    // 固定前缀先传图版本、策略、故障记录和根秩。
    encode(v, bl);
    encode(epoch, bl);
    encode(flags, bl);
    encode(last_failure, bl);
    encode(root, bl);
    // 旧读者按固定位置取得会话秒数、文件字节上限和目标秩数。
    encode(session_timeout, bl);
    encode(session_autoclose, bl);
    encode(max_file_size, bl);
    encode(max_mds, bl);
    // 先给出进程条数，再逐条写全局标识和对应记录。
    __u32 n = mds_info.size();
    encode(n, bl);
    for (map<mds_gid_t, mds_info_t>::const_iterator i = mds_info.begin();
	i != mds_info.end(); ++i) {
      encode(i->first, bl);
      // 单条记录继续服从对端协商的编码能力。
      encode(i->second, bl, features);
    }
    // 数据池按原次序写出，首项仍是默认池。
    n = data_pools.size();
    encode(n, bl);
    for (const auto p: data_pools) {
      // 旧布局每个池编号只占三十二位，此处直接窄化。
      n = p;
      encode(n, bl);
    }

    // CAS 池使用有符号旧字段以保留负值哨兵。
    int32_t m = cas_pool;
    encode(m, bl);
    // 第二版发送路径到此结束，不追加后面的扩展段。
    return;
  // 支持宽池编号但不支持新版 MDS 封装时采用第三版。
  } else if ((features & CEPH_FEATURE_MDSENC) == 0) {
    __u16 v = 3;
    encode(v, bl);
    // 保留旧前缀中各项的位置和宽度。
    encode(epoch, bl);
    encode(flags, bl);
    encode(last_failure, bl);
    encode(root, bl);
    encode(session_timeout, bl);
    encode(session_autoclose, bl);
    encode(max_file_size, bl);
    encode(max_mds, bl);
    // 按条数逐个写入标识及旧式进程记录。
    __u32 n = mds_info.size();
    encode(n, bl);
    for (map<mds_gid_t, mds_info_t>::const_iterator i = mds_info.begin();
	i != mds_info.end(); ++i) {
      encode(i->first, bl);
      encode(i->second, bl, features);
    }
    // 此布局已能直接编码宽池编号列表及 CAS 池。
    encode(data_pools, bl);
    encode(cas_pool, bl);

    // 第三版图搭配第五版扩展段，包含兼容集和宽元数据池编号。
    __u16 ev = 5;
    encode(ev, bl);
    encode(compat, bl);
    encode(metadata_pool, bl);
    encode(created, bl);
    encode(modified, bl);
    // 表服务归属之后依次写逻辑成员、旧代次、主实例和缺席秩。
    encode(tableserver, bl);
    encode(in, bl);
    encode(inc, bl);
    encode(up, bl);
    encode(failed, bl);
    encode(stopped, bl);
    // 最后一项是故障隔离所需的 OSDMap 版本，旧对端不接收后续策略。
    encode(last_failure_osd_epoch, bl);
    return;
  }

  // 新布局以第五版封装整张图，兼容版本下限为四。
  ENCODE_START(5, 4, bl);
  // 先保留客户端读取的公共前缀，故障版本属于 MDS 图版本空间。
  encode(epoch, bl);
  encode(flags, bl);
  encode(last_failure, bl);
  encode(root, bl);
  encode(session_timeout, bl);
  encode(session_autoclose, bl);
  encode(max_file_size, bl);
  encode(max_mds, bl);
  // 将协商特性传给嵌套记录，允许其单独选择地址和兼容布局。
  encode(mds_info, bl, features);
  // 按原次序保存数据池，再写历史 CAS 池字段。
  encode(data_pools, bl);
  encode(cas_pool, bl);

  // 第二十版扩展段从文件系统兼容集和元数据池开始。
  __u16 ev = 20;
  encode(ev, bl);
  encode(compat, bl);
  encode(metadata_pool, bl);
  // 时间戳和快照表所在秩先于成员索引写入。
  encode(created, bl);
  encode(modified, bl);
  encode(tableserver, bl);
  // 同时传递逻辑成员和当前归属，旧代次表只为兼容而保留。
  encode(in, bl);
  encode(inc, bl);
  encode(up, bl);
  encode(failed, bl);
  encode(stopped, bl);
  // 把重放前需要追上的 OSDMap 版本与成员变动一起发送。
  encode(last_failure_osd_epoch, bl);
  // 两类历史位分开写，避免关闭当前开关时丢掉曾启用信息。
  encode(ever_allowed_features, bl);
  encode(explicitly_allowed_features, bl);
  // 保存内联策略、文件系统身份及需要修复的秩。
  encode(inline_data_enabled, bl);
  encode(enabled, bl);
  encode(fs_name, bl);
  encode(damaged, bl);
  // 均衡策略、期望备用数与重新上线目标分别保留。
  encode(balancer, bl);
  encode(standby_count_wanted, bl);
  encode(old_max_mds, bl);
  {
    // 旧最低客户端版本槽位写未知值，实际要求由后面的位集表达。
    ceph_release_t min_compat_client = ceph_release_t::unknown;
    encode(min_compat_client, bl);
  }
  // 写入客户端必需特性和均衡掩码原文，派生位图由使用方重建。
  encode(required_client_features, bl);
  encode(bal_rank_mask, bl);
  // 扩展属性预算按字节传递。
  encode(max_xattr_size, bl);
  // 同一版图同时携带静默领导者和成员的进程标识。
  encode(qdb_cluster_leader, bl);
  encode(qdb_cluster_members, bl);
  // 第二十版在尾部加入备用主机反亲和开关。
  encode(standby_enable_host_anti_affinity, bl);
  // 完成长度回填，读者可按图边界跳过未识别字段。
  ENCODE_FINISH(bl);
}

// 解码后借调用方的池查询核对历史数据池引用，只修改这张图的列表。
void MDSMap::sanitize(const std::function<bool(int64_t pool)>& pool_exists)
{
  /* Before we did stricter checking, it was possible to remove a data pool
   * without also deleting it from the MDSMap. Check for that here after
   * decoding the data pools.
   */

  // 按原顺序检查每个池，连续失效的条目也要逐个检查。
  for (auto it = data_pools.begin(); it != data_pools.end();) {
    // 外部查询确认池不存在才删除引用。
    if (!pool_exists(*it)) {
      dout(0) << "removed non-existant data pool " << *it << " from MDSMap" << dendl;
      // 删除返回的迭代器已指向后继，不能再递增一次。
      it = data_pools.erase(it);
    } else {
      // 保留有效池，迭代器才需手动前移。
      it++;
    }
  }
}

// 按外层版本解析公共前缀，再以扩展版本决定可读字段和兼容回退。
void MDSMap::decode(bufferlist::const_iterator& p)
{
  std::map<mds_rank_t,int32_t> inc;  // Legacy field, parse and drop

  // 兼读旧式十六位版本头，第四版起才解析兼容版本和长度。
  DECODE_START_LEGACY_COMPAT_LEN_16(5, 4, 4, p);
  // 先恢复图身份与策略，再取会话、文件大小和秩数限制。
  decode(epoch, p);
  decode(flags, p);
  decode(last_failure, p);
  decode(root, p);
  decode(session_timeout, p);
  decode(session_autoclose, p);
  decode(max_file_size, p);
  decode(max_mds, p);
  // 各进程记录自行处理其结构版本，稍后再用图级兼容集校正。
  decode(mds_info, p);
  // 第三版以前的数据池编号只有三十二位。
  if (struct_v < 3) {
    __u32 n;
    decode(n, p);
    // 按声明数量依次扩宽并追加，保留默认池的首项位置。
    while (n--) {
      __u32 m;
      decode(m, p);
      data_pools.push_back(m);
    }
    // 旧 CAS 池按有符号值读取，使负一扩宽后仍为负一。
    __s32 s;
    decode(s, p);
    cas_pool = s;
  } else {
    // 新布局直接恢复宽编号列表和 CAS 池。
    decode(data_pools, p);
    decode(cas_pool, p);
  }

  // kclient skips most of what's below
  // see fs/ceph/mdsmap.c for current decoding
  // 无显式扩展版本时从第一版规则开始。
  __u16 ev = 1;
  // 此解码入口对第二版及以后均尝试读取扩展版本。
  if (struct_v >= 2)
    decode(ev, p);
  // 扩展第三版才开始携带文件系统兼容集。
  if (ev >= 3)
    decode(compat, p);
  else
    // 更早的图先按基础能力解释，后面还会统一补内联位。
    compat = get_compat_set_base();
  // 扩展第五版以前先用窄字段读取元数据池。
  if (ev < 5) {
    __u32 n;
    decode(n, p);
    metadata_pool = n;
  } else {
    // 新字段直接读入六十四位池编号。
    decode(metadata_pool, p);
  }
  // 时间戳及表服务秩之后恢复逻辑成员。
  decode(created, p);
  decode(modified, p);
  decode(tableserver, p);
  decode(in, p);
  // 消费并丢弃旧代次表，实际代次来自进程记录。
  decode(inc, p);
  // 重建主实例索引，并区分故障与正常停止。
  decode(up, p);
  decode(failed, p);
  decode(stopped, p);
  // 扩展第四版起能提供重放所需的隔离版本。
  if (ev >= 4)
    decode(last_failure_osd_epoch, p);
  // 第六版起才有功能开启历史。
  if (ev >= 6) {
    // 第六至九版的两个布尔值分别只描述快照曾经和显式开启。
    if (ev < 10) {
      // previously this was a bool about snaps, not a flag map
      bool flag;
      decode(flag, p);
      // 将两个布尔值各自扩展成只可能含快照位的位图。
      ever_allowed_features = flag ? CEPH_MDSMAP_ALLOW_SNAPS : 0;
      decode(flag, p);
      explicitly_allowed_features = flag ? CEPH_MDSMAP_ALLOW_SNAPS : 0;
    } else {
      // 第十版起直接读取两份历史位图。
      decode(ever_allowed_features, p);
      decode(explicitly_allowed_features, p);
    }
  } else {
    // 缺少历史字段时两者清零，不从当前策略反推。
    ever_allowed_features = 0;
    explicitly_allowed_features = 0;
  }
  // 第七版起另读内联开关，兼容位本身不决定开关。
  if (ev >= 7)
    decode(inline_data_enabled, p);

  // 第八版起文件系统启用状态和名称有明确字段。
  if (ev >= 8) {
    // 这组扩展字段要求外层已采用第五版或更高格式。
    ceph_assert(struct_v >= 5);
    decode(enabled, p);
    decode(fs_name, p);
  } else {
    // 旧图用版本是否超过初始值推断是否曾启动过元数据服务。
    if (epoch > 1) {
      // If an MDS has ever been started, epoch will be greater than 1,
      // assume filesystem is enabled.
      enabled = true;
    } else {
      // Upgrading from a cluster that never used an MDS, switch off
      // filesystem until it's explicitly enabled.
      // 无启动迹象时保留禁用状态，等待显式启用。
      enabled = false;
    }
  }

  // 第九版起损坏秩独立保存，不能按普通故障自动接管。
  if (ev >= 9) {
    decode(damaged, p);
  }

  // 第十一版加入均衡策略对象名。
  if (ev >= 11) {
    decode(balancer, p);
  }

  // 第十二版加入期望备用数，负一仍有自动初始化语义。
  if (ev >= 12) {
    decode(standby_count_wanted, p);
  }

  // 第十三版保留下线前的目标秩数。
  if (ev >= 13) {
    decode(old_max_mds, p);
  }

  // 第十四版起先消费最低客户端版本槽位。
  if (ev >= 14) {
    ceph_release_t min_compat_client;
    // 只有第十四版按有符号单字节读取发行版号。
    if (ev == 14) {
      int8_t r;
      decode(r, p);
      // 负值归为未知，避免转换后成为很大的版本号。
      if (r < 0) {
	min_compat_client = ceph_release_t::unknown;
      } else {
	// 非负编号才按无符号值构造发行版枚举。
	min_compat_client = ceph_release_t{static_cast<uint8_t>(r)};
      }
    } else { // ev >= 15
      // 第十五版起使用发行版类型自身的解码规则。
      decode(min_compat_client, p);
    }
    // 第十六版起以显式特性位集为准，忽略前面的版本占位值。
    if (ev >= 16) {
      decode(required_client_features, p);
    } else {
      // 仅有最低版本的旧图需要转换成当前准入条件。
      set_min_compat_client(min_compat_client);
    }
  }

  // 第十七版起恢复掩码文本，此处不计算可选秩。
  if (ev >= 17) {
    decode(bal_rank_mask, p);
  }

  // 第十八版起恢复每个 inode 的扩展属性预算。
  if (ev >= 18) {
    decode(max_xattr_size, p);
  }

  // 第十九版起恢复静默领导者及成员，二者都以进程标识表示。
  if (ev >= 19) {
    decode(qdb_cluster_leader, p);
    decode(qdb_cluster_members, p);
  }

  // 第二十版起读取备用主机反亲和策略。
  if (ev >= 20) {
    decode(standby_enable_host_anti_affinity, p);
  }

  /* All MDS since at least v14.0.0 understand INLINE */
  /* TODO: remove after R is released */
  // 统一补上内联格式能力，不改文件系统的内联数据开关。
  compat.incompat.insert(MDS_FEATURE_INCOMPAT_INLINE);

  // 逐进程校正兼容集，此时图级兼容要求已经完整。
  for (auto& p: mds_info) {
    static const CompatSet empty;
    auto& info = p.second;
    // 只有与空集相等才继承图级要求，已有的历史信标能力仍保留。
    if (empty.compare(info.compat) == 0) {
      /* bootstrap old compat; mds_info_t::decode does not have access to MDSMap */
      info.compat = compat;
    }
    /* All MDS since at least v14.0.0 understand INLINE */
    /* TODO: remove after R is released */
    // 每个进程也补上内联位，使两级兼容检查使用一致的前提。
    info.compat.incompat.insert(MDS_FEATURE_INCOMPAT_INLINE);
  }

  // 按外层长度结束本图，给后续对象留下正确的读取位置。
  DECODE_FINISH(p);
}

// 挂载指定必须有可用 MDS 时，客户端据此决定继续、等待新图或报错。
MDSMap::availability_t MDSMap::is_cluster_available() const
{
  // 零版本说明尚未收到监视器的图，这是本函数唯一返回暂时不可用的路径。
  if (epoch == 0) {
    // If I'm a client, this means I'm looking at an MDSMap instance
    // that was never actually initialized from the mons.  Client should
    // wait.
    return TRANSIENT_UNAVAILABLE;
  }

  // If a rank is marked damage (unavailable until operator intervenes)
  // 任一损坏秩都需要修复，即使其他秩活跃也先判为受阻。
  if (damaged.size()) {
    return STUCK_UNAVAILABLE;
  }

  // If no ranks are created (filesystem not initialized)
  // 已收到图却没有定义任何秩，不能据此开始挂载。
  if (in.empty()) {
    return STUCK_UNAVAILABLE;
  }

  // 只检查逻辑成员中的主实例，跟随者迟滞不直接触发此判断。
  for (const auto rank : in) {
    // 先确认秩有主实例再取记录，任一主实例迟滞都优先于活跃数判断。
    if (up.count(rank) && mds_info.at(up.at(rank)).laggy()) {
      // This might only be transient, but because we can't see
      // standbys, we have no way of knowing whether there is a
      // standby available to replace the laggy guy.
      return STUCK_UNAVAILABLE;
    }
  }

  // 排除上述阻塞条件后，一个活跃秩就足以继续尝试，允许其他秩仍在恢复。
  if (get_num_mds(CEPH_MDS_STATE_ACTIVE) > 0) {
    // Nobody looks stuck, so indicate to client they should go ahead
    // and try mounting if anybody is active.  This may include e.g.
    // one MDS failing over and another active: the client should
    // proceed to start talking to the active one and let the
    // transiently-unavailable guy catch up later.
    return AVAILABLE;
  } else {
    // Nothing indicating we were stuck, but nobody active (yet)
    //return TRANSIENT_UNAVAILABLE;

    // Because we don't have standbys in the MDSMap any more, we can't
    // reliably indicate transient vs. stuck, so always say stuck so
    // that the client doesn't block.
    // 已有图但无人活跃时也让要求可用服务的挂载报错，避免无限等待。
    return STUCK_UNAVAILABLE;
  }
}

// 以进程标识查询可区分同秩的主实例和跟随者。
MDSMap::DaemonState MDSMap::get_state_gid(mds_gid_t gid) const noexcept {
  auto it = mds_info.find(gid);
  // 旧图中的进程可能已经退出，缺项返回空状态供调用方中止发送。
  if (it == mds_info.end())
    return STATE_NULL;
  return it->second.state;
}

// 先由逻辑秩找到本版图指定的主实例。
MDSMap::DaemonState MDSMap::get_state(mds_rank_t m) const noexcept {
  auto it = up.find(m);
  // 无主实例时不推断具体离线原因，需另查故障、停止或损坏集合。
  if (it == up.end())
    return STATE_NULL;
  // 复用进程查询取得所选实例的阶段。
  return get_state_gid(it->second);
}

// 调用方必须已确认秩在线，按键访问不提供缺项哨兵。
mds_gid_t MDSMap::get_gid(mds_rank_t r) const noexcept {
  return up.at(r);
}

// 经主实例索引取得记录引用，要求两级键都存在。
const MDSMap::mds_info_t& MDSMap::get_info(mds_rank_t m) const noexcept {
  return mds_info.at(up.at(m));
}

// 已知全局标识时直接取记录，无需该进程是主实例。
const MDSMap::mds_info_t& MDSMap::get_info_gid(mds_gid_t gid) const noexcept {
  return mds_info.at(gid);
}

// 检查状态能否直接转换，监视器还会另查发信者能否自行变更角色。
bool MDSMap::state_transition_valid(DaemonState prev, DaemonState next)
{
  // 重复通告当前状态无需推进阶段。
  if (next == prev)
    return true;
  // 损坏报告可打断常规顺序，此处允许转入待修复状态。
  if (next == MDSMap::STATE_DAMAGED)
    return true;

  // 初次通告后先进入备用池等待分配。
  if (prev == MDSMap::STATE_BOOT) {
    return next == MDSMap::STATE_STANDBY;
  // 备用可被指派跟随、接管故障、创建新秩或重启旧秩。
  } else if (prev == MDSMap::STATE_STANDBY) {
    return next == MDSMap::STATE_STANDBY_REPLAY ||
           next == MDSMap::STATE_REPLAY ||
           next == MDSMap::STATE_CREATING ||
           next == MDSMap::STATE_STARTING;
  // 新建和正常重启成功后可直接提供服务。
  } else if (prev == MDSMap::STATE_CREATING || prev == MDSMap::STATE_STARTING) {
    return next == MDSMap::STATE_ACTIVE;
  // 跟随者接管时仍须进入正式重放，不能直接变为活跃。
  } else if (prev == MDSMap::STATE_STANDBY_REPLAY) {
    return next == MDSMap::STATE_REPLAY;
  // 重放之后允许先裁决跨秩操作，也允许直接进入客户端重连。
  } else if (prev == MDSMap::STATE_REPLAY) {
    return next == MDSMap::STATE_RESOLVE ||
           next == MDSMap::STATE_RECONNECT;
  // 从裁决到活跃之前，通常依赖状态码连续递增。
  } else if (prev >= MDSMap::STATE_RESOLVE && prev < MDSMap::STATE_ACTIVE) {
    // Once I have entered replay, the only allowable transitions are to
    // the next next along in the sequence.
    // Except...
    // 缓存重建后无客户端请求可直接活跃，无子树还可直接停止。
    if (prev == MDSMap::STATE_REJOIN &&
        (next == MDSMap::STATE_ACTIVE ||    // No need to do client replay
         next == MDSMap::STATE_STOPPED)) {  // no subtrees
      return true;         
    }
    // 其他恢复转换只能前进一步，不能回退或越过中间阶段。
    return next == prev + 1;
  // 正常服务的秩退出前先进入停止中以交接子树。
  } else if (prev == MDSMap::STATE_ACTIVE) {
    return next == MDSMap::STATE_STOPPING;
  // 完成退出流程后才可从停止中转为已停止。
  } else if (prev == MDSMap::STATE_STOPPING) {
    return next == MDSMap::STATE_STOPPED;
  } else {
    derr << __func__ << ": Unknown prev state "
         << ceph_mds_state_name(prev) << "(" << prev << ")" << dendl;
    // 未定义的前态没有其他合法出边，返回失败交上层处理。
    return false;
  }
}

// 监视器检查备用配置时可写回默认值，返回值表示图是否被修改。
bool MDSMap::check_health(mds_rank_t standby_daemon_count)
{
  std::set<mds_rank_t> standbys;
  // 收集本图中有备用跟随者的秩。
  get_standby_replay_mds_set(standbys);
  std::set<mds_rank_t> actives;
  // 另取正常服务的秩，避免文件系统创建期间过早设置目标。
  get_active_mds_set(actives);
  // 将跟随者数量与外层传入的空闲备用数相加。
  mds_rank_t standbys_avail = (mds_rank_t)standbys.size()+standby_daemon_count;

  /* If there are standby daemons available/replaying and
   * standby_count_wanted is unset (default), then we set it to 1. This will
   * happen during health checks by the mons. Also, during initial creation
   * of the FS we will have no actives so we don't want to change the default
   * yet.
   */
  // 仅在目标未设置且活跃和备用均已出现时自动要求一个备用。
  if (standby_count_wanted == -1 && actives.size() > 0 && standbys_avail > 0) {
    set_standby_count_wanted(1);
    // 返回真让外层把这次配置变更纳入提议。
    return true;
  }
  // 显式目标包括零都保持原值。
  return false;
}

// 数据池按默认优先顺序保存，成员查询逐项比较编号。
bool MDSMap::is_data_pool(int64_t poolid) const noexcept {
  auto p = std::find(data_pools.begin(), data_pools.end(), poolid);
  // 未在列表中出现的池即使是元数据池也不会命中。
  if (p == data_pools.end())
    return false;
  return true;
}

// 按已知进程标识借用记录，调用者负责保证键存在。
const MDSMap::mds_info_t& MDSMap::get_mds_info_gid(mds_gid_t gid) const noexcept {
  return mds_info.at(gid);
}

// 从逻辑秩定位当前主实例，排除同秩跟随者。
const MDSMap::mds_info_t& MDSMap::get_mds_info(mds_rank_t m) const noexcept {
  // 先校验主实例映射及目标记录同时存在，再解引用。
  ceph_assert(up.count(m) && mds_info.count(up.at(m)));
  return mds_info.at(up.at(m));
}

// 在本图记录范围内按进程名精确查找。
mds_gid_t MDSMap::find_mds_gid_by_name(std::string_view s) const {
  for (const auto& [gid, info] : mds_info) {
    // 同名时返回按全局标识遍历遇到的首项。
    if (info.name == s) {
      return gid;
    }
  }
  // 查无此名时返回空标识，不能据此直接索引记录。
  return MDS_GID_NONE;
}

// 逐进程计数，因此可以单独统计跟随重放等状态。
unsigned MDSMap::get_num_mds(int state) const {
  unsigned n = 0;
  for (std::map<mds_gid_t,mds_info_t>::const_iterator p = mds_info.begin();
       p != mds_info.end();
       ++p)
    // 只计精确匹配项，不把相邻恢复阶段合并。
    if (p->second.state == state) ++n;
  return n;
}

// 只收集主实例映射的键，保留调用方之前加入的秩。
void MDSMap::get_up_mds_set(std::set<mds_rank_t>& s) const {
  for (std::map<mds_rank_t, mds_gid_t>::const_iterator p = up.begin();
       p != up.end();
       ++p)
    s.insert(p->first);
}

// 在末尾追加以保持已有默认池的位置，不在这里检查重复。
void MDSMap::add_data_pool(int64_t poolid) {
  data_pools.push_back(poolid);
}

// 删除指定池的首个匹配项，默认池保护需由调用方完成。
int MDSMap::remove_data_pool(int64_t poolid) {
  std::vector<int64_t>::iterator p = std::find(data_pools.begin(), data_pools.end(), poolid);
  // 未找到时返回负的 ENOENT，列表保持原样。
  if (p == data_pools.end())
    return -ENOENT;
  // 擦除后其余池保持相对顺序，成功返回零。
  data_pools.erase(p);
  return 0;
}

// 迁移器编码副本和客户端信息时只使用所有在位主实例共同支持的特性。
uint64_t MDSMap::get_up_features() const {
  // 无主实例时没有可据以协商的能力，保留零值。
  uint64_t features = 0;
  bool first = true;
  // 按主实例映射取记录，不让备用跟随者参与求交。
  for ([[maybe_unused]] auto& [rank, gid] : up) {
    auto it = mds_info.find(gid);
    // 每个在位实例都必须有对应能力记录。
    ceph_assert(it != mds_info.end());
    // 用首项初始化交集，避免从零开始按位与而丢失全部能力。
    if (first) {
      features = it->second.mds_features;
      first = false;
    } else {
      // 后续实例逐个剔除自己不支持的位。
      features &= it->second.mds_features;
    }
  }
  return features;
}

// 重建恢复协作名单，MDSRank 随后移除自身并将余下集合交给缓存。
void MDSMap::get_recovery_mds_set(std::set<mds_rank_t>& s) const {
  // 先覆盖旧名单，保留仍等待接管和修复的逻辑秩。
  s = failed;
  for (const auto& p : damaged)
    s.insert(p);
  // 从进程表补齐已经进入恢复或仍能参与协调的秩。
  for (const auto& p : mds_info)
    // 重放至停止中的闭区间包含活跃秩，排除备用跟随者和初次创建者。
    if (p.second.state >= STATE_REPLAY && p.second.state <= STATE_STOPPING)
      s.insert(p.second.rank);
}

// 按阶段下界追加秩，快照表恢复用它找出已到裁决及以后阶段的同伴。
void MDSMap::get_mds_set_lower_bound(std::set<mds_rank_t>& s, DaemonState first) const {
  for (std::map<mds_gid_t, mds_info_t>::const_iterator p = mds_info.begin();
       p != mds_info.end();
       ++p)
    // 同时限制上界，避免把数值更大的损坏状态也选入。
    if (p->second.state >= first && p->second.state <= STATE_STOPPING)
      s.insert(p->second.rank);
}

// 将指定阶段的逻辑秩并入现有集合，调用前不清空。
void MDSMap::get_mds_set(std::set<mds_rank_t>& s, DaemonState state) const {
  for (std::map<mds_gid_t, mds_info_t>::const_iterator p = mds_info.begin();
       p != mds_info.end();
       ++p)
    // 按实例状态匹配后插入秩，结果天然按秩去重。
    if (p->second.state == state)
      s.insert(p->second.rank);
}

// 跟随者不在主实例映射内，需遍历进程表查找。
mds_gid_t MDSMap::get_standby_replay(mds_rank_t r) const {
  for (auto& [gid,info] : mds_info) {
    // 同时匹配秩和跟随状态，避免返回被跟随的主实例。
    if (info.rank == r && info.state == STATE_STANDBY_REPLAY) {
      return gid;
    }
  }
  // 没有匹配的跟随者时使用空标识。
  return MDS_GID_NONE;
}

// 监视器检查全局可调整性及跟随许可后，再筛选单个秩。
bool MDSMap::is_followable(mds_rank_t r) const {
  // 没有主实例的秩缺少可跟随对象。
  if (auto it1 = up.find(r); it1 != up.end()) {
    // 主实例记录也必须存在才能判断恢复状态。
    if (auto it2 = mds_info.find(it1->second); it2 != mds_info.end()) {
      auto& info = it2->second;
      // 只给未降级且还没有跟随者的秩安排跟随，未单独要求活跃状态。
      if (!info.is_degraded() && !has_standby_replay(r)) {
        return true;
      }
    }
  }
  // 任一前提不满足都跳过该候选秩。
  return false;
}

// 查询给定进程是否已被标记为迟滞。
bool MDSMap::is_laggy_gid(mds_gid_t gid) const {
  auto it = mds_info.find(gid);
  // 未知进程也返回假，调用方不能用此结果证明进程存在。
  return it == mds_info.end() ? false : it->second.laggy();
}

// 全图降级会限制调整秩数，静默数据库领导者还会据此发起全部取消。
bool MDSMap::is_degraded() const {
  // 未接管和待修复的秩可能没有进程记录，需先检查两个集合。
  if (!failed.empty() || !damaged.empty())
    return true;
  // 再检查已有进程，任一处于重放至客户端重放阶段即可提前返回。
  for (const auto& p : mds_info) {
    if (p.second.is_degraded())
      return true;
  }
  // 没有上述恢复条件仍可能有创建或退出中的秩。
  return false;
}

// 仅以主实例绑定是否存在判断能否按秩查地址。
bool MDSMap::have_inst(mds_rank_t m) const {
  return up.count(m);
}

// 已知秩在线时复制主实例地址，换代后需要重新从新图读取。
entity_addrvec_t MDSMap::get_addrs(mds_rank_t m) const {
  return mds_info.at(up.at(m)).get_addrs();
}

// 从进程记录反查逻辑秩，主实例和跟随者可得到相同结果。
mds_rank_t MDSMap::get_rank_gid(mds_gid_t gid) const {
  // 存在记录时直接返回所持或所跟随的秩。
  if (mds_info.count(gid)) {
    return mds_info.at(gid).rank;
  } else {
    // 未知进程与未分配角色都可得到无秩标识。
    return MDS_RANK_NONE;
  }
}

// 按当前主实例取代次，供区分同一秩的不同任期。
mds_gid_t MDSMap::get_incarnation(mds_rank_t m) const {
  auto it = up.find(m);
  // 离线时返回值为零的无实例标识，区别于按进程查询缺项时的负一。
  if (it == up.end())
    return MDS_GID_NONE;
  // 返回类型虽是进程标识类型，实际数值取自代次字段。
  return (mds_gid_t)get_inc_gid(it->second);
}

// 按进程标识查提升时记录的代次。
int MDSMap::get_inc_gid(mds_gid_t gid) const {
  auto mds_info_entry = mds_info.find(gid);
  // 记录存在才读取代次，未知进程以负一表示。
  if (mds_info_entry != mds_info.end())
    return mds_info_entry->second.inc;
  return -1;
}

// 把旧图中的最低客户端发行版换成单个代表性特性位。
void MDSMap::set_min_compat_client(ceph_release_t version)
{
  vector<size_t> bits;

  // 从新到旧只取首个满足的门槛，更高版本也在此映射为 Octopus。
  if (version >= ceph_release_t::octopus)
    bits.push_back(CEPHFS_FEATURE_OCTOPUS);
  // 低于上一门槛时继续向较早版本查找，不累加历史发行版位。
  else if (version >= ceph_release_t::nautilus)
    bits.push_back(CEPHFS_FEATURE_NAUTILUS);
  else if (version >= ceph_release_t::mimic)
    bits.push_back(CEPHFS_FEATURE_MIMIC);
  else if (version >= ceph_release_t::luminous)
    bits.push_back(CEPHFS_FEATURE_LUMINOUS);
  else if (version >= ceph_release_t::kraken)
    bits.push_back(CEPHFS_FEATURE_KRAKEN);
  // 低于 Jewel 时没有对应位，结果为空集。
  else if (version >= ceph_release_t::jewel)
    bits.push_back(CEPHFS_FEATURE_JEWEL);

  // 当前互斥分支至多产生一项，不会进入多项排序路径。
  if (bits.size() >= 2) {  // Need at least 2 elements to sort
    auto first = bits.begin();
    auto last = bits.end();
    // 若有多项，仅在迭代器区间有效时升序排列。
    if (first < last) {  // Validate iterator range
      std::sort(first, last);
    }
  }

  // 整体替换原要求，空结果也会清除已有位。
  required_client_features = feature_bitset_t(bits);
}

// 返回均衡器上次重算的位图，读取时不重新解析文本。
const max_mds_bitset_t& MDSMap::get_bal_rank_mask_bitset() const {
  return bal_rank_mask_bitset;
}

// 仅保存配置文本，位图和置位数由后续刷新步骤一起重建。
void MDSMap::set_bal_rank_mask(std::string val)
{
  bal_rank_mask = val;
  dout(10) << "set bal_rank_mask to \"" << bal_rank_mask << "\""<< dendl;
}

// 按指定类别识别特殊写法，比较时不做大小写或数值归一化。
const bool MDSMap::check_special_bal_rank_mask(std::string val, bal_rank_mask_type_t type) const
{
  // 全选只认负一或小写的 all。
  if ((type == BAL_RANK_MASK_TYPE_ANY || type == BAL_RANK_MASK_TYPE_ALL) && (val == "-1" || val == "all")) {
    return true;
  }
  // 显式禁用只认这两个零值字符串，其他写法还会进入普通解析。
  if ((type == BAL_RANK_MASK_TYPE_ANY || type == BAL_RANK_MASK_TYPE_NONE) && (val == "0x0" || val == "0")) {
    return true;
  }
  return false;
}

// 根据掩码文本重建均衡可选秩及数量，供均衡器筛选目标。
void MDSMap::update_num_mdss_in_rank_mask_bitset()
{
  // 预置无效结果，让空串和特殊值也进入统一回退分支。
  int r = -EINVAL;

  // 仅对非空且非特殊的配置执行十六进制转换。
  if (bal_rank_mask.length() && !check_special_bal_rank_mask(bal_rank_mask, BAL_RANK_MASK_TYPE_ANY)) {
    std::string bin_string;
    CachedStackStringStream css;

    // 用编译期位图容量限制位宽，普通掩码不会按当前目标秩数裁剪。
    r = hex2bin(bal_rank_mask, bin_string, MAX_MDS, *css);
    // 转换成功才同时替换位图和计数。
    if (r == 0) {
      auto _mds_bal_mask_bitset = max_mds_bitset_t(bin_string);
      bal_rank_mask_bitset = _mds_bal_mask_bitset;
      // 统计所有置位，不检查对应秩是否已有主实例。
      num_mdss_in_rank_mask_bitset = _mds_bal_mask_bitset.count();
    } else {
      dout(10) << css->str() << dendl;
    }
  }

  // 空串、特殊值和解析返回的无效参数都先清除旧位图。
  if (r == -EINVAL) {
    bal_rank_mask_bitset.reset();
    // 只有显式禁用值保留全零位图并把数量置零。
    if (check_special_bal_rank_mask(bal_rank_mask, BAL_RANK_MASK_TYPE_NONE)) {
      dout(10) << "Balancer is disabled with bal_rank_mask " << bal_rank_mask << dendl;
      num_mdss_in_rank_mask_bitset = 0;
    } else {
      dout(10) << "Balancer distributes mds workloads to all ranks as bal_rank_mask is empty or invalid" << dendl;
      // 全选、空串和无效配置均选中从零到目标秩数减一的所有秩。
      for (mds_rank_t mds_rank = 0; mds_rank < get_max_mds(); mds_rank++) {
        bal_rank_mask_bitset.set(mds_rank);
      }
      // 从新位图计数，避免沿用上一配置的结果。
      num_mdss_in_rank_mask_bitset = bal_rank_mask_bitset.count();
    }
  }

  dout(10) << "update num_mdss_in_rank_mask_bitset to " << num_mdss_in_rank_mask_bitset << dendl;
}

// 将掩码从左至右分块转成定宽位串，返回错误时可能已追加部分结果。
int MDSMap::hex2bin(std::string hex_string, std::string &bin_string, unsigned int max_bits, std::ostream& ss) const
{
  // 按 unsigned long long 的位宽计算每块可容纳的十六进制字符数。
  static const unsigned int BITS_PER_QUARTET = CHAR_BIT / 2;
  static const unsigned int BITS_PER_ULLONG = sizeof(unsigned long long) * CHAR_BIT ;
  static const unsigned int QUARTETS_PER_ULLONG = BITS_PER_ULLONG/BITS_PER_QUARTET;
  unsigned int offset = 0;

  // 在输入副本上转小写，使大写前缀也能被识别。
  std::transform(hex_string.begin(), hex_string.end(), hex_string.begin(), ::tolower);

  // 可选前缀不计入首块数字。
  if (hex_string.substr(0, 2) == "0x") {
    offset = 2;
  }

  // 从高位一端依次切块，末块不足整块时仍按整块输出。
  for (unsigned int i = offset; i < hex_string.size(); i += QUARTETS_PER_ULLONG) {
    unsigned long long value;
    try {
      // 未请求解析结束位置，能读出数值前缀不代表整块字符都合法。
      value = stoull(hex_string.substr(i, QUARTETS_PER_ULLONG), nullptr, 16);
    // 块首无法形成数值时写出原因并返回无效参数。
    } catch (std::invalid_argument const& ex) {
      ss << "invalid hex value ";
      return -EINVAL;
    }
    // 每块单独在左侧补零后追加，末块较短时也占完整机器字宽。
    auto bit_str = std::bitset<BITS_PER_ULLONG>(value);
    bin_string += bit_str.to_string();
  }

  // 限制的是展开后的总位数，前导零也占用容量。
  if (bin_string.length() > max_bits) {
    ss << "a value exceeds max_mds " << max_bits;
    return -EINVAL;
  }

  // 普通掩码至少要选中一个秩，显式禁用由上层特殊值分支处理。
  if (bin_string.find('1') == std::string::npos) {
    ss << "at least one rank must be set";
    return -EINVAL;
  }

  // 在高位侧补齐目标宽度，使最右一位仍对应秩零。
  if (bin_string.length() < max_bits) {
    bin_string.insert(0, max_bits - bin_string.length(), '0');
  }

  // 位串长度和非零检查均通过，调用方可据此构造位图。
  return 0;
}
