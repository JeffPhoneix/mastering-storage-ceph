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

#include <ostream>
#include <algorithm>
#include <ranges>

#include "FSMap.h"
#include "common/ceph_time_fmt.h"
#include "common/debug.h"
#include "common/StackStringStream.h"
#include "common/strtol.h" // for strict_strtoll()

#ifdef WITH_CRIMSON
#include "crimson/common/config_proxy.h"
#else
#include "common/config_proxy.h"
#endif
#include "global/global_context.h"
#include "mon/health_check.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "FSMap "

using std::list;
using std::pair;
using std::ostream;
using std::string;
using std::string_view;

using ceph::bufferlist;
using ceph::Formatter;

// 按固定字段顺序写入镜像远端的访问参数。
void ClusterInfo::encode(ceph::buffer::list &bl) const {
  ENCODE_START(1, 1, bl);
  // 先写访问身份，再用集群和文件系统名限定目标。
  encode(client_name, bl);
  encode(cluster_name, bl);
  encode(fs_name, bl);
  ENCODE_FINISH(bl);
}

// 在当前记录的版本边界内恢复远端配置。
void ClusterInfo::decode(ceph::buffer::list::const_iterator &iter) {
  DECODE_START(1, iter);
  // 与写入端保持同序，三个名称均为字符串，不能互换。
  decode(client_name, iter);
  decode(cluster_name, iter);
  decode(fs_name, iter);
  DECODE_FINISH(iter);
}

void ClusterInfo::dump(ceph::Formatter *f) const {
  f->dump_string("client_name", client_name);
  f->dump_string("cluster_name", cluster_name);
  f->dump_string("fs_name", fs_name);
}

void ClusterInfo::print(std::ostream& out) const {
  out << "[client_name=" << client_name << ", cluster_name=" << cluster_name
      << ", fs_name=" << fs_name << "]" << std::endl;
}

// 将集合键与远端配置封装为一条对端记录。
void Peer::encode(ceph::buffer::list &bl) const {
  ENCODE_START(1, 1, bl);
  // 先保存用于集合比较的唯一标识。
  encode(uuid, bl);
  // 嵌套远端结构保留独立的编码版本。
  encode(remote, bl);
  ENCODE_FINISH(bl);
}

// 从同一条记录恢复对端身份和连接参数。
void Peer::decode(ceph::buffer::list::const_iterator &iter) {
  DECODE_START(1, iter);
  // 恢复标识后才能按原来的键重建对端集合。
  decode(uuid, iter);
  decode(remote, iter);
  DECODE_FINISH(iter);
}

void Peer::dump(ceph::Formatter *f) const {
  f->open_object_section(uuid);
  f->dump_object("remote", remote);
  f->close_section();
}

void Peer::print(std::ostream& out) const {
  out << "[uuid=" << uuid << ", remote=" << remote << "]" << std::endl;
}

// 将文件系统的镜像开关和目标集合一起编码。
void MirrorInfo::encode(ceph::buffer::list &bl) const {
  ENCODE_START(1, 1, bl);
  // 开关单独保存，允许已启用但尚未添加对端。
  encode(mirrored, bl);
  encode(peers, bl);
  ENCODE_FINISH(bl);
}

// 读回镜像服务用于比较配置变化的完整状态。
void MirrorInfo::decode(ceph::buffer::list::const_iterator &iter) {
  DECODE_START(1, iter);
  decode(mirrored, iter);
  // 对端按标识组成有序集合，供监听器计算差集。
  decode(peers, iter);
  DECODE_FINISH(iter);
}

void MirrorInfo::dump(ceph::Formatter *f) const {
  f->open_object_section("peers");
  for (auto &peer : peers) {
    peer.dump(f);
  }
  f->close_section(); // peers
}

std::list<MirrorInfo> MirrorInfo::generate_test_instances() {
  std::list<MirrorInfo> ls;
  ls.push_back(MirrorInfo());
  ls.push_back(MirrorInfo());
  ls.back().mirrored = true;
  ls.back().peers.insert(Peer());
  ls.back().peers.insert(Peer());
  return ls;
}

void MirrorInfo::print(std::ostream& out) const {
  out << "[peers=" << peers << "]" << std::endl;
}

void Filesystem::dump(Formatter *f) const
{
  f->open_object_section("mdsmap");
  mds_map.dump(f);
  f->close_section();
  f->dump_int("id", fscid);
  if (mirror_info.is_mirrored()) {
    f->open_object_section("mirror_info");
    mirror_info.dump(f);
    f->close_section(); // mirror_info
  }
}

void FSMap::dump(Formatter *f) const
{
  f->dump_int("epoch", epoch);
  f->dump_string("btime", fmt::format("{}", btime));
  // Use 'default' naming to match 'set-default' CLI
  f->dump_int("default_fscid", legacy_client_fscid);

  f->open_object_section("compat");
  default_compat.dump(f);
  f->close_section();

  f->open_object_section("feature_flags");
  f->dump_bool("enable_multiple", enable_multiple);
  f->dump_bool("ever_enabled_multiple", ever_enabled_multiple);
  f->close_section();

  f->open_array_section("standbys");
  for (const auto& [gid, info] : standby_daemons) {
    f->open_object_section("info");
    info.dump(f);
    f->dump_int("epoch", standby_epochs.at(gid));
    f->close_section();
  }
  f->close_section();

  f->open_array_section("filesystems");
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    f->open_object_section("filesystem");
    fs.dump(f);
    f->close_section();
  }
  f->close_section();
}

// 从另一张地图替换主要状态，历史开关和解码格式版本没有在此赋值。
FSMap &FSMap::operator=(const FSMap &rhs)
{
  // 拷贝业务版本、生成时间、编号分配进度和默认选择。
  epoch = rhs.epoch;
  btime = rhs.btime;
  next_filesystem_id = rhs.next_filesystem_id;
  legacy_client_fscid = rhs.legacy_client_fscid;
  default_compat = rhs.default_compat;
  enable_multiple = rhs.enable_multiple;
  // 角色索引要与备用信息及其独立版本一同复制。
  mds_roles = rhs.mds_roles;
  standby_daemons = rhs.standby_daemons;
  standby_epochs = rhs.standby_epochs;

  // 先清空目标再遍历源表，源和目标为同一对象时源表也会被清空。
  filesystems.clear();
  // 按原编号逐个复制文件系统，避免旧表中已删除的项残留。
  for (const auto& [fscid, fs] : rhs.filesystems) {
    filesystems.emplace(std::piecewise_construct, std::forward_as_tuple(fscid), std::forward_as_tuple(fs));
  }

  return *this;
}

std::list<FSMap> FSMap::generate_test_instances()
{
  std::list<FSMap> ls;

  FSMap fsmap;

  int k = 20;
  for (auto& mdsmap : MDSMap::generate_test_instances()) {
    auto fs = Filesystem();
    fs.fscid = k++;
    fs.mds_map = mdsmap;
    fsmap.filesystems[fs.fscid] = fs;
  }

  ls.push_back(std::move(fsmap));

  return ls;
}

void FSMap::print(ostream& out) const
{
  out << "e" << epoch << std::endl;
  out << "btime " << fmt::format("{}", btime) << std::endl;
  out << "enable_multiple, ever_enabled_multiple: " << enable_multiple << ","
      << ever_enabled_multiple << std::endl;
  out << "default compat: " << default_compat << std::endl;
  out << "legacy client fscid: " << legacy_client_fscid << std::endl;
  out << " " << std::endl;

  if (filesystems.empty()) {
    out << "No filesystems configured" << std::endl;
  }

  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    fs.print(out);
    out << " " << std::endl << " " << std::endl;  // Space out a bit
  }

  if (!standby_daemons.empty()) {
    out << "Standby daemons:" << std::endl << " " << std::endl;
  }

  for (const auto& p : standby_daemons) {
    out << p.second << std::endl;
  }
}

void FSMap::print_daemon_summary(ostream& out) const
{
  // this appears in the "services:" section of "ceph status"
  int num_up = 0, num_in = 0, num_failed = 0;
  int num_standby_replay = 0;
  for ([[maybe_unused]] auto& [fscid, fs] : filesystems) {
    num_up += fs.mds_map.get_num_up_mds();
    num_in += fs.mds_map.get_num_in_mds();
    num_failed += fs.mds_map.get_num_failed_mds();
    num_standby_replay += fs.mds_map.get_num_standby_replay_mds();
  }
  int num_standby = standby_daemons.size();
  out << num_up << "/" << num_in << " daemons up";
  if (num_failed) {
    out << " (" << num_failed << " failed)";
  }
  if (num_standby) {
    out << ", " << num_standby << " standby";
  }
  if (num_standby_replay) {
    out << ", " << num_standby_replay << " hot standby";
  }
}

void FSMap::print_fs_summary(ostream& out) const
{
  // this appears in the "data:" section of "ceph status"
  if (!filesystems.empty()) {
    int num_failed = 0, num_recovering = 0, num_stopped = 0, num_healthy = 0;
    int num_damaged = 0;
    for ([[maybe_unused]] auto& [fscid, fs] : filesystems) {
      if (fs.mds_map.is_any_damaged()) {
	++num_damaged;
      }
      if (fs.mds_map.is_any_failed()) {
	++num_failed;
      } else if (fs.mds_map.is_degraded()) {
	++num_recovering;
      } else if (fs.mds_map.get_max_mds() == 0) {
	++num_stopped;
      } else {
	++num_healthy;
      }
    }
    out << "    volumes: "
	<< num_healthy << "/" << filesystems.size() << " healthy";
    if (num_recovering) {
      out << ", " << num_recovering << " recovering";
    }
    if (num_failed) {
      out << ", " << num_failed << " failed";
    }
    if (num_stopped) {
      out << ", " << num_stopped << " stopped";
    }
    if (num_damaged) {
      out << "; " << num_damaged << " damaged";
    }
    out << "\n";
  }
}

void FSMap::print_summary(Formatter *f, ostream *out) const
{
  if (f) {
    f->dump_unsigned("epoch", get_epoch());
    f->dump_string("btime", fmt::format("{}", btime));
    for (const auto& [fscid, fs] : filesystems) {
      f->dump_unsigned("id", fscid);
      f->dump_unsigned("up", fs.mds_map.up.size());
      f->dump_unsigned("in", fs.mds_map.in.size());
      f->dump_unsigned("max", fs.mds_map.max_mds);
    }
  } else {
    auto count = filesystems.size();
    if (count <= 3) {
      bool first = true;
      for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
        if (!first) {
          *out << " ";
        }
        if (fs.mds_map.is_degraded()) {
          *out << fs.mds_map.fs_name << ":" << fs.mds_map.up.size() << "/" << fs.mds_map.in.size();
        } else {
          *out << fs.mds_map.fs_name << ":" << fs.mds_map.in.size();
        }
        first = false;
      }
    } else {
      *out << count << " fs";
      unsigned degraded = 0;
      CachedStackStringStream css;
      *css << " (degraded: ";
      for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
        if (fs.mds_map.is_degraded()) {
          degraded++;
          if (degraded <= 3) {
            *css << fs.mds_map.fs_name << ":" << fs.mds_map.up.size() << "/" << fs.mds_map.in.size();
          }
        }
      }
      if (degraded > 0) {
        if (degraded <= 3) {
          *css << ")";
          *out << css->strv();
        } else {
          *out << " (degraded: " << degraded << " fs)";
        }
      }
    }
  }

  if (f) {
    f->open_array_section("by_rank");
  }

  std::map<MDSMap::DaemonState,unsigned> by_state;
  std::map<mds_role_t, std::pair<MDSMap::DaemonState, std::string>> by_rank;
  by_state[MDSMap::DaemonState::STATE_STANDBY] = standby_daemons.size();
  for (const auto& [gid, fscid] : mds_roles) {
    if (fscid == FS_CLUSTER_ID_NONE)
      continue;

    const auto& info = filesystems.at(fscid).mds_map.get_info_gid(gid);
    auto s = std::string(ceph_mds_state_name(info.state));
    if (info.laggy()) {
      s += "(laggy or crashed)";
    }

    if (f) {
      f->open_object_section("mds");
      f->dump_unsigned("filesystem_id", fscid);
      f->dump_unsigned("rank", info.rank);
      f->dump_string("name", info.name);
      f->dump_string("status", s);
      f->dump_unsigned("gid", gid);
      f->close_section();
    } else if (info.state != MDSMap::DaemonState::STATE_STANDBY_REPLAY) {
      by_rank[mds_role_t(fscid, info.rank)] = std::make_pair(info.state, info.name + "=" + s);
    }
    by_state[info.state]++;
  }

  if (f) {
    f->close_section();
  } else {
    if (0 < by_rank.size() && by_rank.size() < 5) {
      if (filesystems.size() > 1) {
        // Disambiguate filesystems
        std::map<std::string, std::string> pretty;
        for (const auto& [role,status] : by_rank) {
          const auto &fs_name = filesystems.at(role.fscid).mds_map.fs_name;
          CachedStackStringStream css;
          *css << fs_name << ":" << role.rank;
          pretty.emplace(std::piecewise_construct, std::forward_as_tuple(css->strv()), std::forward_as_tuple(status.second));
          --by_state[status.first]; /* already printed! */
        }
        *out << " " << pretty;
      } else {
        // Omit FSCID in output when only one filesystem exists
        std::map<mds_rank_t, std::string> shortened;
        for (const auto& [role,status] : by_rank) {
          shortened[role.rank] = status.second;
          --by_state[status.first]; /* already printed! */
        }
        *out << " " << shortened;
      }
    }
    for (const auto& [state, count] : by_state) {
      if (count > 0) {
        auto s = std::string_view(ceph_mds_state_name(state));
        *out << " " << count << " " << s;
      }
    }
  }

  if (f) {
    const auto state = MDSMap::DaemonState::STATE_STANDBY;
    auto&& name = ceph_mds_state_name(state);
    auto count = standby_daemons.size();
    f->dump_unsigned(name, count);
  }

  size_t failed = 0;
  size_t damaged = 0;
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    failed += fs.mds_map.failed.size();
    damaged += fs.mds_map.damaged.size();
  }

  if (failed > 0) {
    if (f) {
      f->dump_unsigned("failed", failed);
    } else {
      *out << ", " << failed << " failed";
    }
  }

  if (damaged > 0) {
    if (f) {
      f->dump_unsigned("damaged", damaged);
    } else {
      *out << ", " << damaged << " damaged";
    }
  }
  //if (stopped.size())
  //out << ", " << stopped.size() << " stopped";
}

// 从同一文件系统中查找跟随指定进程所在 rank 的备用进程。
mds_gid_t Filesystem::get_standby_replay(mds_gid_t who) const
{
  // 跟随者未占用在线索引，需遍历完整进程表。
  for (const auto &i : mds_map.mds_info) {
    const auto &info = i.second;
    // 同时匹配回放备用状态和 rank，调用者应保证目标进程已登记。
    if (info.state == MDSMap::STATE_STANDBY_REPLAY
        && info.rank == mds_map.mds_info.at(who).rank) {
      return info.global_id;
    }
  }
  // 没有匹配的跟随者时返回空进程编号。
  return MDS_GID_NONE;
}

// 构造尚未插入全局表的文件系统，编号留给提交步骤分配。
Filesystem FSMap::create_filesystem(std::string_view name,
    int64_t metadata_pool, int64_t data_pool, uint64_t features,
    bool recover)
{
  auto fs = Filesystem();
  // 以当前全局版本初始化子图，名称由调用方预先校验。
  fs.mds_map.epoch = epoch;
  fs.mds_map.fs_name = name;
  // 首个数据池与元数据池分开登记。
  fs.mds_map.data_pools.push_back(data_pool);
  fs.mds_map.metadata_pool = metadata_pool;
  // 负值表示未指定旧式内容寻址存储池。
  fs.mds_map.cas_pool = -1;
  // 从全局默认值复制兼容基线，不共享后续修改。
  fs.mds_map.compat = default_compat;
  // 为新图记录创建和修改时间并设为启用。
  fs.mds_map.created = ceph_clock_now();
  fs.mds_map.modified = ceph_clock_now();
  fs.mds_map.enabled = true;

  // 恢复已有文件系统时必须避免把零号 rank 当成首次创建。
  if (recover) {
    // Populate rank 0 as existing (so don't go into CREATING)
    // but failed (so that next available MDS is assigned the rank)
    // 同时放入成员集和失败集，使后续接管进入日志回放。
    fs.mds_map.in.insert(mds_rank_t(0));
    fs.mds_map.failed.insert(mds_rank_t(0));

    // 恢复准备完成前禁止自动加入，失败标记本身不会立即触发提升。
    fs.mds_map.set_flag(CEPH_MDSMAP_NOT_JOINABLE);
  }

  // 返回独立对象，此时全局索引和默认选择均未改变。
  return fs;
}

// 将已准备的文件系统移入本版地图，持久化由监视器后续提案完成。
const Filesystem& FSMap::commit_filesystem(fs_cluster_id_t fscid, Filesystem fs)
{
  // 未指定编号时消费当前分配游标。
  if (fscid == FS_CLUSTER_ID_NONE) {
    fs.fscid = next_filesystem_id++;
  } else {
    // 显式编号按原值恢复，并把游标推进到两者较大值之后。
    fs.fscid = fscid;
    next_filesystem_id = std::max(fscid,  (fs_cluster_id_t)next_filesystem_id) + 1;
  }

  // File system's ID can be FS_CLUSTER_ID_ANONYMOUS if we're recovering
  // a legacy file system by passing FS_CLUSTER_ID_ANONYMOUS as the desired
  // file system ID
  // 只有显式恢复旧文件系统才允许占用匿名编号。
  if (fscid != FS_CLUSTER_ID_ANONYMOUS) {
    // ANONYMOUS is only for upgrades from legacy mdsmaps, we should
    // have initialized next_filesystem_id such that it's never used here.
    ceph_assert(fs.fscid != FS_CLUSTER_ID_ANONYMOUS);
  }

  // Created first filesystem?  Set it as the one
  // for legacy clients to use
  // 插入首项前设为旧客户端默认目标，后续新增不覆盖选择。
  if (filesystems.size() == 0) {
    legacy_client_fscid = fs.fscid;
  }

  // 在移动对象前保存键，避免依赖函数实参求值顺序。
  auto fs_fscid = fs.fscid; // Avoid use of fs after its moved
  // the use and move are unsequenced, i.e. there is no guarantee about the order in which they are evaluated
  // 就地构造映射项，把文件系统内容交给全局表持有。
  auto [it, inserted] = filesystems.emplace(
      std::piecewise_construct, std::forward_as_tuple(fs_fscid),
      std::forward_as_tuple(std::move(fs)));
  // 编号重复违反调用前提，禁止默默复用已有对象。
  ceph_assert(inserted);
  // 返回表中对象的引用，临时参数已移出。
  return it->second;
}

// 按名称查找表内对象，结果只在该项存续期间有效。
Filesystem const* FSMap::get_filesystem(std::string_view name) const
{
  // 索引按编号组织，逐个比较子图中保存的名称。
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    if (fs.mds_map.fs_name == name) {
      return &fs;
    }
  }
  // 名称缺失时返回空指针，不回退到默认文件系统。
  return nullptr;
}

// 重建成员状态，保留再次启动历史 rank 所需的信息。
void FSMap::reset_filesystem(fs_cluster_id_t fscid)
{
  // 先保留原配置副本，再从默认对象重建，未复制的字段沿用默认值。
  auto fs = get_filesystem(fscid);
  auto new_fs = Filesystem();

  // Populate rank 0 as existing (so don't go into CREATING)
  // but failed (so that next available MDS is assigned the rank)
  // 零号 rank 仍是成员且等待接管，恢复时走回放路径。
  new_fs.mds_map.in.insert(mds_rank_t(0));
  new_fs.mds_map.failed.insert(mds_rank_t(0));

  // Carry forward what makes sense
  // 沿用文件系统身份、内联数据开关、池布局和名称。
  new_fs.fscid = fs.fscid;
  new_fs.mds_map.inline_data_enabled = fs.mds_map.inline_data_enabled;
  new_fs.mds_map.data_pools = fs.mds_map.data_pools;
  new_fs.mds_map.metadata_pool = fs.mds_map.metadata_pool;
  new_fs.mds_map.cas_pool = fs.mds_map.cas_pool;
  new_fs.mds_map.fs_name = fs.mds_map.fs_name;
  // 兼容特性重新采用当前全局基线，并重记创建和修改时间。
  new_fs.mds_map.compat = default_compat;
  new_fs.mds_map.created = ceph_clock_now();
  new_fs.mds_map.modified = ceph_clock_now();
  // 保留原先的备用数量要求，重新启用此文件系统。
  new_fs.mds_map.standby_count_wanted = fs.mds_map.standby_count_wanted;
  new_fs.mds_map.enabled = true;

  // Remember mds ranks that have ever started. (They should load old inotable
  // instead of creating new one if they start again.)
  // 合并原成员和历史停机记录，使这些 rank 再分配时复用已有元数据。
  new_fs.mds_map.stopped.insert(fs.mds_map.in.begin(), fs.mds_map.in.end());
  new_fs.mds_map.stopped.insert(fs.mds_map.stopped.begin(), fs.mds_map.stopped.end());
  // 零号已经列入失败集合，不能让停机记录优先触发启动分支。
  new_fs.mds_map.stopped.erase(mds_rank_t(0));

  // Persist the new FSMap
  // 替换内存中的原表项，此处没有提交监视器事务。
  filesystems[new_fs.fscid] = new_fs;
}

// 汇总各子图的健康信息，再计算共享备用池的最大缺口。
void FSMap::get_health(list<pair<health_status_t,string> >& summary,
			list<pair<health_status_t,string> > *detail) const
{
  mds_rank_t standby_count_wanted = 0;
  // 每个文件系统都可使用同一批未分配的备用进程。
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    // TODO: move get_health up into here so that we can qualify
    // all the messages with what filesystem they're talking about
    // 子图把自身问题追加到摘要和可选明细中。
    fs.mds_map.get_health(summary, detail);

    // 各自扣除回放备用和共享备用后取最大缺口，避免重复累加需求。
    standby_count_wanted = std::max(standby_count_wanted, fs.mds_map.get_standby_count_wanted((mds_rank_t)standby_daemons.size()));
  }

  // 仅在仍缺备用时追加一条集群告警。
  if (standby_count_wanted) {
    CachedStackStringStream css;
    *css << "insufficient standby daemons available: have " << standby_daemons.size() << "; want " << standby_count_wanted << " more";
    summary.push_back(make_pair(HEALTH_WARN, css->str()));
  }
}

// 检查是否有子图需要初始化备用数量预期。
bool FSMap::check_health(void)
{
  bool changed = false;
  // 即使已有子图变化也继续逐项检查，不能用短路求值跳过后续更新。
  for ([[maybe_unused]] auto& [fscid, fs] : filesystems) {
    // 子图在有活跃成员和可用备用且预期未设置时将其设为一。
    changed |= fs.mds_map.check_health((mds_rank_t)standby_daemons.size());
  }
  return changed;
}

// 按文件系统汇集结构化健康检查，并识别暂时无人可接管的 rank。
void FSMap::get_health_checks(health_check_map_t *checks) const
{
  mds_rank_t standby_count_wanted = 0;
  // 每轮使用独立检查表，合并时保留各文件系统的明细。
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    health_check_map_t fschecks;

    // 先取得该子图自身能判断的问题。
    fs.mds_map.get_health_checks(&fschecks);

    // Some of the failed ranks might be transient (i.e. there are standbys
    // ready to replace them).  We will report only on "stuck" failed, i.e.
    // ranks which are failed and have no standby replacement available.
    std::set<mds_rank_t> stuck_failed;

    // 对每个失败 rank 独立试选接替者，此处不预留或提升候选。
    for (const auto &rank : fs.mds_map.failed) {
      auto rep_info = find_replacement_for({fs.fscid, rank});
      // 当前找不到候选才计入受阻集合。
      if (!rep_info) {
        stuck_failed.insert(rank);
      }
    }

    // FS_WITH_FAILED_MDS
    // 同一文件系统的多个受阻 rank 合成一条明细，计数按文件系统增加。
    if (!stuck_failed.empty()) {
      health_check_t& fscheck = checks->get_or_add(
        "FS_WITH_FAILED_MDS", HEALTH_WARN,
        "%num% filesystem%plurals% %hasorhave% a failed mds daemon", 1);
      CachedStackStringStream css;
      *css << "fs " << fs.mds_map.fs_name << " has " << stuck_failed.size()
         << " failed mds" << (stuck_failed.size() > 1 ? "s" : "");
      fscheck.detail.push_back(css->str()); }

    // 将子图检查结果并入调用方的全局检查表。
    checks->merge(fschecks);
    // 对共享备用取最大缺口，回放备用只抵扣所属文件系统的需求。
    standby_count_wanted = std::max(
      standby_count_wanted,
      fs.mds_map.get_standby_count_wanted((mds_rank_t)standby_daemons.size()));
  }

  // MDS_INSUFFICIENT_STANDBY
  // 最终缺口非零时生成一项全局备用不足告警。
  if (standby_count_wanted) {
    CachedStackStringStream css1, css2;
    *css1 << "insufficient standby MDS daemons available";
    auto& d = checks->get_or_add("MDS_INSUFFICIENT_STANDBY", HEALTH_WARN, css1->str(), 1);
    *css2 << "have " << standby_daemons.size() << "; want " << standby_count_wanted
	  << " more";
    d.detail.push_back(css2->str());
  }
}

// 写出一版完整地图，子结构按接收方特性编码。
void FSMap::encode(bufferlist& bl, uint64_t features) const
{
  // 结构头分别声明当前格式和兼容版本，业务版本另行写入。
  ENCODE_START(STRUCT_VERSION, 6, bl);
  encode(epoch, bl);
  // 连同编号游标保存旧客户端选择及新文件系统的兼容基线。
  encode(next_filesystem_id, bl);
  encode(legacy_client_fscid, bl);
  encode(default_compat, bl);
  encode(enable_multiple, bl);
  {
    // 文件系统列表以三十二位数量开头。
    __u32 len = filesystems.size();
    encode(len, bl, features);
    // 每项自带编号，只编码值即可在接收端重建索引。
    for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
      encode(fs, bl, features);
    }
  }
  // 角色索引、共享备用信息和备用版本按固定顺序成组保存。
  encode(mds_roles, bl);
  encode(standby_daemons, bl, features);
  encode(standby_epochs, bl);
  // 尾部保留多文件系统历史标记及本版生成时间。
  encode(ever_enabled_multiple, bl);
  encode(btime, bl);
  ENCODE_FINISH(bl);
}

// 校验输入格式后依次重建文件系统、角色和共享备用索引。
void FSMap::decode(bufferlist::const_iterator& p)
{
  // 先清除上次格式记录，避免头部解析失败仍显示旧版本。
  struct_version = 0;
  DECODE_START(STRUCT_VERSION, p);
  // 早于第七版的输入会抛出格式异常。
  DECODE_OLDEST(7);
  // 记录实际读到的结构版本，再读独立的地图业务版本。
  struct_version = struct_v.v;
  decode(epoch, p);
  // 恢复编号分配进度、默认选择和全局兼容策略。
  decode(next_filesystem_id, p);
  decode(legacy_client_fscid, p);
  decode(default_compat, p);
  decode(enable_multiple, p);
  {
    __u32 len;
    decode(len, p);
    // 收到完整地图时丢弃原有表项，避免已删除的文件系统重新出现。
    filesystems.clear();
    // 按声明的项数逐条解码，各条先构造独立的默认对象。
    for (__u32 i = 0; i < len; i++) {
      auto fs = Filesystem();
      // 必须先读出内嵌编号才能确定映射键。
      decode(fs, p); /* need fscid to insert into map */
      auto fs_fscid = fs.fscid; // Avoid use of fs after its moved
      // the use and move are unsequenced, i.e. there is no guarantee about the order in which they are evaluated
      // 保存键之后再移入对象，避免依赖移动后的内容。
      [[maybe_unused]] auto [it, inserted] = filesystems.emplace(
          std::piecewise_construct, std::forward_as_tuple(fs_fscid),
          std::forward_as_tuple(std::move(fs)));
      // 同一编号出现两次说明输入违反唯一性约束。
      ceph_assert(inserted);
    }
  }
  // 角色索引直接来自编码数据，随后恢复它指向的普通备用记录及版本。
  decode(mds_roles, p);
  decode(standby_daemons, p);
  decode(standby_epochs, p);
  // 第七版起包含曾启用多文件系统的历史标记。
  if (struct_v >= 7) {
    decode(ever_enabled_multiple, p);
  }
  // 第八版才携带生成时间，旧记录不会在此覆盖该字段。
  if (struct_v >= 8) {
    decode(btime, p);
  }
  DECODE_FINISH(p);
}

// 逐个清理历史地图中仍引用已删除数据池的条目。
void FSMap::sanitize(const std::function<bool(int64_t pool)>& pool_exists)
{
  for ([[maybe_unused]] auto& [fscid, fs] : filesystems) {
    // 子图利用调用方提供的存在性查询过滤自己的数据池列表。
    fs.mds_map.sanitize(pool_exists);
  }
}

// 将子图作为独立缓冲区嵌入带编号的文件系统记录。
void Filesystem::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(2, 1, bl);
  // 外层编号供全局解码器重建文件系统索引。
  encode(fscid, bl);
  bufferlist mdsmap_bl;
  // 由子图根据对端特性选择编码，再把结果作为整体写入。
  mds_map.encode(mdsmap_bl, features);
  encode(mdsmap_bl, bl);
  // 第二版起在子图之后附加镜像配置。
  encode(mirror_info, bl);
  ENCODE_FINISH(bl);
}

// 分离外层记录与内层地图各自的解码边界。
void Filesystem::decode(bufferlist::const_iterator& p)
{
  DECODE_START(2, p);
  // 先取全局表键，再读取内嵌子图缓冲区。
  decode(fscid, p);
  bufferlist mdsmap_bl;
  decode(mdsmap_bl, p);
  // 使用独立迭代器，子图解码不消耗后续镜像配置。
  auto mdsmap_bl_iter = mdsmap_bl.cbegin();
  mds_map.decode(mdsmap_bl_iter);
  // 第一版没有镜像字段，新构造对象保持默认关闭。
  if (struct_v >= 2) {
    decode(mirror_info, p);
  }
  DECODE_FINISH(p);
}

// 兼容十进制编号和名称，只有成功时才写出借用指针。
int FSMap::parse_filesystem(std::string_view ns_str, Filesystem const** result) const
{
  std::string ns_err;
  std::string s(ns_str);
  // 先尝试将完整输入作为十进制编号。
  fs_cluster_id_t fscid = strict_strtol(s.c_str(), 10, &ns_err);
  // 转换失败或编号不存在时，仍允许同名的纯数字文件系统匹配。
  if (!ns_err.empty() || filesystems.count(fscid) == 0) {
    // 按原始字符串逐项比对，不对名称作数字归一化。
    for ([[maybe_unused]] auto& [fscid, fs] : filesystems) {
      if (fs.mds_map.fs_name == s) {
        *result = &fs;
        return 0;
      }
    }
    // 两种查找均未命中，返回不存在错误。
    return -ENOENT;
  } else {
    // 已有编号优先于相同文本的名称。
    *result = &get_filesystem(fscid);
    return 0;
  }
}

void Filesystem::print(std::ostream &out) const
{
  out << "Filesystem '" << mds_map.fs_name
      << "' (" << fscid << ")" << std::endl;
  mds_map.print(out);
  if (mirror_info.is_mirrored()) {
    mirror_info.print(out);
  }
}

// 检查当前视图内是否存在降级的文件系统。
bool FSMap::is_any_degraded() const
{
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    // 任一子图降级即可提前返回，空表则返回假。
    if (fs.mds_map.is_degraded()) {
      return true;
    }
  }
  return false;
}

// 按全局进程编号合并两种存放位置，返回可独立遍历的副本。
std::map<mds_gid_t, MDSMap::mds_info_t> FSMap::get_mds_info() const
{
  std::map<mds_gid_t, mds_info_t> result;
  // 先收集尚未归属文件系统的普通备用进程。
  for (const auto &i : standby_daemons) {
    result[i.first] = i.second;
  }

  // 再逐个读取子图中的持有者和回放跟随者。
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    const auto &fs_info = fs.mds_map.get_mds_info();
    // 以进程编号为键，避免同一 rank 的跟随者与持有者相互覆盖。
    for (const auto &j : fs_info) {
      result[j.first] = j.second;
    }
  }

  return result;
}

/**
 * Select the best available standby daemon for a given file system.
 * @param fs The file system requiring a standby.
 * @param avoid_addrs Optional. If provided, the selection matrix will
 * deprioritize standbys sharing a host with these addresses. If boost::none,
 * anti-affinity checking is safely bypassed.
 */
// 在共享备用池中先排除不可用进程，再按主机位置和加入偏好选优。
const MDSMap::mds_info_t* FSMap::get_available_standby(
    const Filesystem& fs,
    boost::optional<const entity_addrvec_t&> avoid_addrs) const
{
  // 整轮选择共用当前文件系统是否允许扩充兼容特性的判断。
  const bool upgradeable = fs.is_upgradeable();
  // 保持空指针直到遇到第一个合格候选。
  const mds_info_t* best_match = nullptr;
  StandbyScore best_score = SCORE_NONE; // Higher score indicates a better candidate

  // 按全局编号遍历，回放跟随者不在这张表里。
  for (const auto& [gid, info] : standby_daemons) {
    // 普通备用尚未绑定 rank，状态也必须与所在表一致。
    ceph_assert(info.rank == MDS_RANK_NONE);
    ceph_assert(info.state == MDSMap::STATE_STANDBY);

    // 滞后或被冻结的进程不能作为本轮接管者。
    if (info.laggy() || info.is_frozen()) {
      continue;
    // 候选必须能够写入当前文件系统所要求的格式。
    } else if (!info.compat.writeable(fs.mds_map.compat)) {
      /* standby is not compatible with this fs */
      continue;
    // 反向不兼容意味着提升会扩充特性，此时只有允许升级才可继续。
    } else if (!upgradeable && !fs.mds_map.compat.writeable(info.compat)) {
      /* promotion would change fs.mds_map.compat and we're not upgradeable */
      continue;
    }

    // Evaluate host/IP anti-affinity across all active addresses
    // 没有执行地址比较时按未命中避让主机计分。
    bool same_host = false;
    bool enable_anti_affinity = fs.get_mds_map().get_standby_enable_host_anti_affinity();
    // 只有开启避让、给出地址且候选有地址时才能比较。
    if (enable_anti_affinity && avoid_addrs && !info.addrs.empty()) {
      // 遍历需要避开的所有地址，但候选侧只使用首个地址。
      for (const auto& active_addr : avoid_addrs->v) {
        // 任一地址同机就降低优先级，仍可作为后备选择。
        if (info.addrs.front().is_same_host(active_addr)) {
          same_host = true;
          break; // Match at least one active host; mark it and stop scanning
        }
      }
    }

    // Score the candidate based on affinity and location constraint
    /*
     * Score-Based Selection Matrix
     * ----------------------------
     * Score standbys based on their affinity to this FS and their host location.
     * Higher scores are better. Therefore, a standby on a different node
     * will always outrank a standby on the same node.
     *
     *                     | Same Host (Fallback)    | Diff Host (Pref)    |
     * --------------------|-------------------------|---------------------|
     * Exact Match (fscid) | SCORE_FALLBACK_MATCH    | SCORE_PREF_MATCH    |
     * Vanilla (NONE)      | SCORE_FALLBACK_VANILLA  | SCORE_PREF_VANILLA  |
     * Last Resort (Other) | SCORE_FALLBACK_OTHER_FS | SCORE_PREF_OTHER_FS |
     */
    StandbyScore score = SCORE_NONE;
    // 明确请求加入当前文件系统的进程在同一主机类别中优先。
    if (info.join_fscid == fs.fscid) {
      score = same_host ? SCORE_FALLBACK_MATCH : SCORE_PREF_MATCH;
    // 未指定加入目标的通用备用次之。
    } else if (info.join_fscid == FS_CLUSTER_ID_NONE) {
      score = same_host ? SCORE_FALLBACK_VANILLA : SCORE_PREF_VANILLA;
    // 目标文件系统未拒绝借用时才考虑偏好其他文件系统的进程。
    } else if (!fs.mds_map.test_flag(CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS)) {
      score = same_host ? SCORE_FALLBACK_OTHER_FS : SCORE_PREF_OTHER_FS;
    } else {
      // 禁止借用时即使没有其他候选也跳过。
      continue; // Last resort standby not permitted by flag
    }

    // Track the best candidate
    // 只用严格更高的分数替换，平分时保留先遍历到的较小编号。
    if (score > best_score) {
      best_match = &info;
      best_score = score;
      // 已达最高分，无需再扫描余下候选。
      if (best_score == SCORE_PREF_MATCH) {
        break; // Perfect match found (correct fscid & different host). Stop iterating.
      }
    }
  }
  // 返回表内借用指针，全部被排除时仍为空。
  return best_match;
}

// 从合并后的进程表按名称解析全局编号。
mds_gid_t FSMap::find_mds_gid_by_name(std::string_view s) const
{
  // 副本同时覆盖普通备用和已归属文件系统的进程。
  const auto info = get_mds_info();
  for (const auto &p : info) {
    // 同名时返回按全局编号遍历的首项。
    if (p.second.name == s) {
      return p.first;
    }
  }
  // 空编号表示所有进程均未命中。
  return MDS_GID_NONE;
}

// 直接在原表中按名称查找，返回值依赖对应表项的生命周期。
const MDSMap::mds_info_t* FSMap::find_by_name(std::string_view name) const
{
  std::map<mds_gid_t, mds_info_t> result;
  // 先查普通备用，命中时无需遍历子图。
  for (const auto &i : standby_daemons) {
    if (i.second.name == name) {
      return &(i.second);
    }
  }

  // 依次查各文件系统的完整进程表，包括回放备用。
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    const auto &fs_info = fs.mds_map.get_mds_info();
    for (const auto &j : fs_info) {
      // 名称相同时直接借用该条记录。
      if (j.second.name == name) {
        return &(j.second);
      }
    }
  }

  // 两处都找不到时返回空指针。
  return nullptr;
}

// 为指定文件系统和 rank 寻找接管者，本次查找不改变归属。
const MDSMap::mds_info_t* FSMap::find_replacement_for(mds_role_t role) const
{
  // rank 只在所属文件系统内唯一，先限定查找范围。
  auto& fs = get_filesystem(role.fscid);

  // First see if we have a STANDBY_REPLAY
  // 优先查找已在回放该 rank 日志的进程。
  for (const auto& [gid, info] : fs.mds_map.mds_info) {
    if (info.rank == role.rank && info.state == MDSMap::STATE_STANDBY_REPLAY) {
      // 找到被冻结的跟随者时直接停止，不再改选共享备用。
      if (info.is_frozen()) {
        /* the standby-replay is frozen, do nothing! */
        return nullptr;
      } else {
        // 已绑定的回放进程应能写入现有格式，违反时触发断言。
        ceph_assert(info.compat.writeable(fs.mds_map.compat));
        return &info;
      }
    }
 }

  // 默认没有需要避开的地址，适用于原持有者已经移除的情况。
  boost::optional<const entity_addrvec_t&> avoid_addrs;
  // Defensive Lookups: Verify the rank exists in the 'up' index map, then verify
  // that its backing GID exists within 'mds_info' to completely avoid out-of-bounds crashes.
  // 先由在线索引查原持有者，失败集合中的 rank 可能已不在线。
  auto up_it = fs.mds_map.up.find(role.rank);
  if (up_it != fs.mds_map.up.end()) {
    // 只有进程信息仍存在才可借用其地址列表。
    auto info_it = fs.mds_map.mds_info.find(up_it->second);
    if (info_it != fs.mds_map.mds_info.end()) {
      // Hot Takeover / Natural Failover / Upgrade Reboot: Fetch the address vector
      // to actively enforce host anti-affinity constraints.
      // 保留地址引用供本次同步选择使用，避免复制整个向量。
      avoid_addrs = info_it->second.get_addrs();
    }
  }
  // Cold Recovery / Manual Eviction (mds fail): Since the rank is immediately purged
  // from the up roster, up_it evaluates to the end iterator. avoid_addrs remains boost::none,
  // safely defaulting standby matchmaking back to normal cluster parameters.

  // 没有跟随者时才从共享备用池打分，缺少地址则跳过同机判断。
  return get_available_standby(fs, avoid_addrs);
}

// 交叉检查全局索引、子图成员及静默数据库成员的引用关系。
void FSMap::sanity(bool pending) const
{
  /* Only do some sanity checks on **new** FSMaps. Older versions may not be
   * compliant.
   */

  // 旧客户端默认选择可以为空，非空时必须指向现存项。
  if (legacy_client_fscid != FS_CLUSTER_ID_NONE) {
    ceph_assert(filesystems.count(legacy_client_fscid) == 1);
  }

  // 每个表键都要与记录内部编号相符。
  for ([[maybe_unused]] const auto& [fscid, fs] : filesystems) {
    ceph_assert(fscid  == fs.fscid);
    // 从子图反查归属，已分配进程不能同时占用普通备用及其版本表。
    for (const auto& [gid, info] : fs.mds_map.mds_info) {
      ceph_assert(info.rank != MDS_RANK_NONE);
      ceph_assert(mds_roles.at(gid) == fscid);
      ceph_assert(standby_daemons.count(gid) == 0);
      ceph_assert(standby_epochs.count(gid) == 0);
      // 除回放跟随者外，进程必须是该 rank 的在线持有者。
      if (info.state != MDSMap::STATE_STANDBY_REPLAY) {
        ceph_assert(fs.mds_map.up.at(info.rank) == gid);
        // 已有持有者的 rank 不应同时等待接管或标为损坏。
        ceph_assert(fs.mds_map.failed.count(info.rank) == 0);
        ceph_assert(fs.mds_map.damaged.count(info.rank) == 0);
      } else {
        // 仅待提交的新图强制要求跟随者所在文件系统允许回放备用。
        ceph_assert(!pending || fs.mds_map.allows_standby_replay());
      }
      // 每个已归属进程都必须支持当前子图的写入格式。
      ceph_assert(info.compat.writeable(fs.mds_map.compat));
    }

    // 监视器在编码前选出静默数据库成员，这里按进程编号检查引用。
    auto const& leader = fs.mds_map.get_quiesce_db_cluster_leader();
    auto const& members = fs.mds_map.get_quiesce_db_cluster_members();
    // 可以暂时没有领导者，选出后必须属于成员集合。
    ceph_assert(leader == MDS_GID_NONE || members.contains(leader));
    // 所有成员都必须仍能在本文件系统的进程表中找到。
    ceph_assert(std::ranges::all_of(members, [&infos = fs.mds_map.mds_info](auto m){return infos.contains(m);}));

    // 从在线索引反查成员资格和持有者记录。
    for (const auto &j : fs.mds_map.up) {
      mds_rank_t rank = j.first;
      ceph_assert(fs.mds_map.in.count(rank) == 1);
      mds_gid_t gid = j.second;
      ceph_assert(fs.mds_map.mds_info.count(gid) == 1);
    }
  }

  // 共享备用必须未绑定 rank，且编号、独立版本和空归属相符。
  for (const auto &i : standby_daemons) {
    ceph_assert(i.second.state == MDSMap::STATE_STANDBY);
    ceph_assert(i.second.rank == MDS_RANK_NONE);
    ceph_assert(i.second.global_id == i.first);
    ceph_assert(standby_epochs.count(i.first) == 1);
    ceph_assert(mds_roles.count(i.first) == 1);
    ceph_assert(mds_roles.at(i.first) == FS_CLUSTER_ID_NONE);
  }

  // 反查每条独立版本，防止备用移出后遗留孤立记录。
  for (const auto &i : standby_epochs) {
    ceph_assert(standby_daemons.count(i.first) == 1);
  }

  // 最后从角色索引反查实际进程信息所在的表。
  for (const auto &i : mds_roles) {
    // 空归属必须有对应的普通备用记录。
    if (i.second == FS_CLUSTER_ID_NONE) {
      ceph_assert(standby_daemons.count(i.first) == 1);
    } else {
      // 非空归属必须同时命中文件系统和其中的进程记录。
      ceph_assert(filesystems.count(i.second) == 1);
      ceph_assert(filesystems.at(i.second).mds_map.mds_info.count(i.first) == 1);
    }
  }
}

// 将选出的备用进程登记为持有者，根据 rank 的历史决定启动阶段。
void FSMap::promote(
    mds_gid_t standby_gid,
    fs_cluster_id_t fscid,
    mds_rank_t assigned_rank)
{
  // 调用方需先选出仍在地图中的候选。
  ceph_assert(gid_exists(standby_gid));
  // 已有文件系统归属的候选必须是回放跟随者，稍后校验跟随关系。
  bool is_standby_replay = mds_roles.at(standby_gid) != FS_CLUSTER_ID_NONE;
  // 未分配者必须仍在共享池并处于普通备用状态。
  if (!is_standby_replay) {
    ceph_assert(standby_daemons.count(standby_gid));
    ceph_assert(standby_daemons.at(standby_gid).state == MDSMap::STATE_STANDBY);
  }

  // 之后的成员、失败和在线索引都只修改目标文件系统。
  auto& fs = filesystems.at(fscid);
  MDSMap &mds_map = fs.mds_map;

  // Insert daemon state to Filesystem
  // 普通备用先复制到子图，待新归属建立后再移除旧记录。
  if (!is_standby_replay) {
    mds_map.mds_info[standby_gid] = standby_daemons.at(standby_gid);
  } else {
    // 跟随者直接复用子图记录，只能提升到它原先跟随的 rank。
    ceph_assert(mds_map.mds_info.count(standby_gid));
    ceph_assert(mds_map.mds_info.at(standby_gid).state == MDSMap::STATE_STANDBY_REPLAY);
    ceph_assert(mds_map.mds_info.at(standby_gid).rank == assigned_rank);
  }
  auto& info = mds_map.mds_info.at(standby_gid);

  // 如果新进程会提高格式要求，先确认当前成员布局允许升级。
  if (!fs.mds_map.compat.writeable(info.compat)) {
    ceph_assert(fs.is_upgradeable());
    // 合并新增兼容要求，后续候选也要满足更新后的格式。
    fs.mds_map.compat.merge(info.compat);
  }

  // 优先消费正常停机记录，重新启动时复用既有元数据。
  if (mds_map.stopped.erase(assigned_rank)) {
    // The cluster is being expanded with a stopped rank
    info.state = MDSMap::STATE_STARTING;
  // 既未停机又不在成员集中的 rank 才需要首次创建。
  } else if (!mds_map.is_in(assigned_rank)) {
    // The cluster is being expanded with a new rank
    info.state = MDSMap::STATE_CREATING;
  } else {
    // An existing rank is being assigned to a replacement
    // 接手已有成员从日志回放开始，此时尚未进入活跃服务阶段。
    info.state = MDSMap::STATE_REPLAY;
    // 分配接替者后即撤销待接管标记，无需等回放结束。
    mds_map.failed.erase(assigned_rank);
  }
  // 绑定目标 rank，以本版全局版本标识新实例。
  info.rank = assigned_rank;
  // 对端比较新旧实例号来识别同一 rank 的进程更替。
  info.inc = epoch;
  // 将进程反向索引指向实际存放其信息的文件系统。
  mds_roles.at(standby_gid) = fscid;

  // Update the rank state in Filesystem
  // 同时登记成员资格和唯一在线持有者。
  mds_map.in.insert(assigned_rank);
  mds_map.up[assigned_rank] = standby_gid;

  // Remove from the list of standbys
  // 只有来自共享池的进程才有独立备用信息和版本需要删除。
  if (!is_standby_replay) {
    standby_daemons.erase(standby_gid);
    standby_epochs.erase(standby_gid);
  }

  // Indicate that Filesystem has been modified
  // 子图跟进本次全局版本并记录修改时间。
  mds_map.epoch = epoch;
  mds_map.modified = ceph_clock_now();
}

// 把普通备用绑定到指定 rank 回放日志，不改动在线持有者。
void FSMap::assign_standby_replay(
    const mds_gid_t standby_gid,
    const fs_cluster_id_t leader_ns,
    const mds_rank_t leader_rank)
{
  // 要求候选已登记、没有归属且确实位于共享备用池。
  ceph_assert(mds_roles.at(standby_gid) == FS_CLUSTER_ID_NONE);
  ceph_assert(gid_exists(standby_gid));
  ceph_assert(!gid_has_rank(standby_gid));
  ceph_assert(standby_daemons.count(standby_gid));

  // Insert to the filesystem
  // 用被跟随者的文件系统编号确定目标子图。
  auto& fs = filesystems.at(leader_ns);
  fs.mds_map.mds_info[standby_gid] = standby_daemons.at(standby_gid);
  // 记录所跟随的 rank 和回放状态，不把跟随者写入在线索引。
  fs.mds_map.mds_info[standby_gid].rank = leader_rank;
  fs.mds_map.mds_info[standby_gid].state = MDSMap::STATE_STANDBY_REPLAY;
  // 切换归属后，进程信息从目标子图读取。
  mds_roles[standby_gid] = leader_ns;

  // Remove from the list of standbys
  // 移除共享池条目和独立版本，防止再次作为空闲候选。
  standby_daemons.erase(standby_gid);
  standby_epochs.erase(standby_gid);

  // Indicate that Filesystem has been modified
  // 此后依靠子图版本向跟随者传递变化。
  fs.mds_map.epoch = epoch;
  fs.mds_map.modified = ceph_clock_now();
}

// 按进程原状态撤销分配，为下一次选派保存正确的恢复入口。
void FSMap::erase(mds_gid_t who, epoch_t blocklist_epoch)
{
  // 普通备用没有所持 rank，只需清除共享记录及版本。
  if (mds_roles.at(who) == FS_CLUSTER_ID_NONE) {
    standby_daemons.erase(who);
    standby_epochs.erase(who);
  } else {
    // 已分配进程必须在擦除角色索引前定位所属子图。
    auto& fs = filesystems.at(mds_roles.at(who));
    const auto &info = fs.mds_map.mds_info.at(who);
    // 回放跟随者与持有者共用 rank，移除跟随者不能清掉持有者。
    if (info.state != MDSMap::STATE_STANDBY_REPLAY) {
      // 首次创建中断时撤销成员资格，下次仍从创建开始。
      if (info.state == MDSMap::STATE_CREATING) {
        // If this gid didn't make it past CREATING, then forget
        // the rank ever existed so that next time it's handed out
        // to a gid it'll go back into CREATING.
        fs.mds_map.in.erase(info.rank);
      // 从停机恢复时若启动中断，需把已消费的停机记录放回。
      } else if (info.state == MDSMap::STATE_STARTING) {
        // If this gid didn't make it past STARTING, then forget
        // the rank ever existed so that next time it's handed out
        // to a gid it'll go back into STARTING.
        fs.mds_map.in.erase(info.rank);
        // 再次提升时优先命中该记录，避免把历史 rank 当作新建。
        fs.mds_map.stopped.insert(info.rank);
      } else {
        // Put this rank into the failed list so that the next available
        // STANDBY will pick it up.
        // 其余持有者退出后保留成员资格，标为失败等待替补回放。
        fs.mds_map.failed.insert(info.rank);
      }
      // 删除在线映射前确认它仍指向本次移除的进程。
      ceph_assert(fs.mds_map.up.at(info.rank) == info.global_id);
      fs.mds_map.up.erase(info.rank);
    }
    // 删除进程记录后不再使用上面的信息引用。
    fs.mds_map.mds_info.erase(who);
    // 记录调用方传入的 OSDMap 隔离版本，传零时也会覆盖原值。
    fs.mds_map.last_failure_osd_epoch = blocklist_epoch;
    // 将本次移除反映到子图的版本和修改时间。
    fs.mds_map.epoch = epoch;
    fs.mds_map.modified = ceph_clock_now();
  }

  // 两种存放路径都在最后移除全局归属索引。
  mds_roles.erase(who);
}

// 撤下损坏 rank 的持有者并阻止按普通失败自动接管。
void FSMap::damaged(mds_gid_t who, epoch_t blocklist_epoch)
{
  // 损坏标记属于文件系统内的 rank，普通备用不能作为目标。
  ceph_assert(mds_roles.at(who) != FS_CLUSTER_ID_NONE);
  auto& fs = filesystems.at(mds_roles.at(who));
  // 先保存 rank，移除进程后将无法再按编号读取。
  mds_rank_t rank = fs.mds_map.mds_info.at(who).rank;

  // 复用退出路径撤销在线身份并记录隔离版本。
  erase(who, blocklist_epoch);
  // 清掉退出路径可能加入的失败标记，改由损坏集合跟踪。
  fs.mds_map.failed.erase(rank);
  fs.mds_map.damaged.insert(rank);

  // 移除路径已更新子图版本，无需再推进全局版本。
  ceph_assert(fs.mds_map.epoch == epoch);
}

/**
 * Update to indicate that the rank `rank` is to be removed
 * from the damaged list of the filesystem `fscid`
 */
// 解除损坏标记后将 rank 放回等待接管的失败集合。
bool FSMap::undamaged(const fs_cluster_id_t fscid, const mds_rank_t rank)
{
  auto& fs = filesystems.at(fscid);

  // 只有确实删除了损坏记录才改变状态。
  if (fs.mds_map.damaged.erase(rank)) {
    // 恢复候选资格，实际选择和提升由监视器另行执行。
    fs.mds_map.failed.insert(rank);
    // 通知订阅者此文件系统的待接管集合发生了变化。
    fs.mds_map.epoch = epoch;
    fs.mds_map.modified = ceph_clock_now();
    return true;
  } else {
    // 重复解除时返回假，保留原版本及修改时间。
    return false;
  }
}

// 注册启动后的普通备用，兼容旧版进程缺失的特性声明。
void FSMap::insert(const MDSMap::mds_info_t &new_info)
{
  static const CompatSet empty;

  // 只接收尚无 rank 的备用记录，分配由后续提升完成。
  ceph_assert(new_info.state == MDSMap::STATE_STANDBY);
  ceph_assert(new_info.rank == MDS_RANK_NONE);
  // 建立空归属索引，使按编号查询能够定位到共享池。
  mds_roles[new_info.global_id] = FS_CLUSTER_ID_NONE;
  auto& info = standby_daemons[new_info.global_id];
  // 复制上报内容后在本地记录上补齐兼容信息。
  info = new_info;
  // 空特性集合按旧版启动信标解释，采用对应版本的基线。
  if (empty.compare(info.compat) == 0) {
    // bootstrap old compat: boot beacon contains empty compat on old (v16.2.4
    // or older) MDS.
    info.compat = MDSMap::get_compat_set_v16_2_4();
  }
  /* TODO remove after R is released
   * Insert INLINE; see comment in MDSMap::decode.
   */
  // 补入内联数据特性，与旧地图解码时的兼容处理一致。
  info.compat.incompat.insert(MDS_FEATURE_INCOMPAT_INLINE);
  // 普通备用尚无子图，用当前全局版本记录此次注册。
  standby_epochs[new_info.global_id] = epoch;
}

// 正常停机时退出成员集合，并向调用方返回连带移除的跟随者。
std::vector<mds_gid_t> FSMap::stop(mds_gid_t who)
{
  // 必须由已分配的持有者完成停机。
  ceph_assert(mds_roles.at(who) != FS_CLUSTER_ID_NONE);
  auto& fs = filesystems.at(mds_roles.at(who));
  const auto &info = fs.mds_map.mds_info.at(who);
  // 同时移除在线映射和成员资格，留下可再次启动的历史记录。
  fs.mds_map.up.erase(info.rank);
  fs.mds_map.in.erase(info.rank);
  fs.mds_map.stopped.insert(info.rank);

  // Also drop any standby replays that were following this rank
  std::vector<mds_gid_t> standbys;
  // 先收集跟随者再修改进程表，避免遍历中删除当前项。
  for (const auto &i : fs.mds_map.mds_info) {
    const auto &other_gid = i.first;
    const auto &other_info = i.second;
    // 只收集同一 rank 的回放备用，不影响其他跟随关系。
    if (other_info.rank == info.rank
        && other_info.state == MDSMap::STATE_STANDBY_REPLAY) {
      standbys.push_back(other_gid);
    }
  }

  // 逐个撤销跟随者的归属，传零表示此处没有新的隔离版本。
  for (const auto &other_gid : standbys) {
    erase(other_gid, 0);
  }

  // 清理停机进程本身和全局反向索引，不把它列为失败。
  fs.mds_map.mds_info.erase(who);
  mds_roles.erase(who);

  // 即使没有跟随者也要更新子图版本和修改时间。
  fs.mds_map.epoch = epoch;
  fs.mds_map.modified = ceph_clock_now();

  // 监视器据此清除附带移除进程的信标和健康记录。
  return standbys;
}


/**
 * Given one of the following forms:
 *   <fs name>:<rank>
 *   <fs id>:<rank>
 *   <rank>
 *
 * Parse into a mds_role_t.  The rank-only form is only valid
 * if legacy_client_ns is set.
 */

// 先解析角色，再检查解析出的文件系统是否在可见名单内。
int FSMap::parse_role(
    std::string_view role_str,
    mds_role_t *role,
    std::ostream &ss,
    const std::vector<string> &filter) const
{
  // 复用无过滤版本，保留其错误原因。
  int r = parse_role(role_str, role, ss);
  // 基础解析失败时不能读取输出角色。
  if (r < 0) return r;

  // 使用解析后的真实名称，数字编号也受同一名单限制。
  string_view fs_name = get_filesystem(role->fscid).mds_map.get_fs_name();

  // 名单非空且没有匹配时对调用方表现为文件系统不存在。
  if (!filter.empty() &&
      std::find(filter.begin(), filter.end(), fs_name) == filter.end()) {
    if (r >= 0) {
      ss << "Invalid file system";
    }
    // 此处角色已经写出，调用者必须以最终返回码判断能否使用。
    return -ENOENT;
  }

  return r;
}

// 将可选文件系统前缀和十进制 rank 解析为本图中的成员角色。
int FSMap::parse_role(
    std::string_view role_str,
    mds_role_t *role,
    std::ostream &ss) const
{
  // 以首个冒号分隔文件系统标识和 rank。
  size_t colon_pos = role_str.find(":");
  size_t rank_pos;
  Filesystem const* fs;
  // 只提供 rank 时必须已设置旧客户端默认文件系统。
  if (colon_pos == std::string::npos) {
    if (legacy_client_fscid == FS_CLUSTER_ID_NONE) {
      ss << "No filesystem selected";
      // 无法确定所属文件系统时返回不存在错误。
      return -ENOENT;
    }
    // 采用默认目标，整个输入都留给 rank 解析。
    fs = &get_filesystem(legacy_client_fscid);
    rank_pos = 0;
  } else {
    // 有前缀时显式解析名称或编号，失败不回退到默认目标。
    if (parse_filesystem(role_str.substr(0, colon_pos), &fs) < 0) {
      ss << "Invalid filesystem";
      return -ENOENT;
    }
    // 跳过分隔符，从下一字符开始读取 rank。
    rank_pos = colon_pos+1;
  }

  mds_rank_t rank;
  std::string err;
  std::string rank_str(role_str.substr(rank_pos));
  // 严格按十进制解析剩余输入。
  long rank_i = strict_strtol(rank_str.c_str(), 10, &err);
  // 负值或转换错误属于参数非法，与合法但不存在的编号区分。
  if (rank_i < 0 || !err.empty()) {
    ss << "Invalid rank '" << rank_str << "'";
    return -EINVAL;
  } else {
    rank = rank_i;
  }

  // 以成员资格判断是否存在，失败但仍在成员集的 rank 也可解析。
  if (fs->mds_map.in.count(rank) == 0) {
    ss << "Rank '" << rank << "' not found";
    return -ENOENT;
  }

  // 所有基础检查通过后一次写出文件系统编号和 rank。
  *role = {fs->fscid, rank};

  return 0;
}

// 检查给定存储池是否仍被文件系统用作数据池或元数据池。
bool FSMap::pool_in_use(int64_t poolid) const
{
  // 逐个检查文件系统，任一用途命中即停止。
  for ([[maybe_unused]] auto const& [fscid, fs] : filesystems) {
    if (fs.mds_map.is_data_pool(poolid)
        || fs.mds_map.metadata_pool == poolid) {
      return true;
    }
  }
  // 所有子图均未引用才返回假。
  return false;
}

// 删除已撤下所属进程的文件系统，并清理残留的加入偏好。
void FSMap::erase_filesystem(fs_cluster_id_t fscid)
{
  // 调用方需预先处理原有角色和默认选择，此处直接移除表项。
  filesystems.erase(fscid);
  // 先检查没有文件系统归属的共享备用。
  for (auto& [gid, info] : standby_daemons) {
    // 只清除指向被删编号的偏好，其他目标继续保留。
    if (info.join_fscid == fscid) {
      // 通过进程变更接口同步更新该备用的独立版本。
      modify_daemon(gid, [](auto& info) {
        info.join_fscid = FS_CLUSTER_ID_NONE;
      });
    }
  }
  // 已分配到其他文件系统的进程仍可能偏好被删目标。
  for ([[maybe_unused]] auto& [remaining_fscid, fs] : filesystems) {
    // 遍历每个剩余子图中的持有者和回放跟随者。
    for (auto& [gid, info] : fs.mds_map.get_mds_info()) {
      if (info.join_fscid == fscid) {
        // 清除命中项的偏好，同时推进其所在子图的版本。
        modify_daemon(gid, [](auto& info) {
          info.join_fscid = FS_CLUSTER_ID_NONE;
        });
      }
    }
  }
}

// 交换两个现存编号下的文件系统内容，随后修正对象内部编号。
void FSMap::swap_fscids(fs_cluster_id_t fscid1, fs_cluster_id_t fscid2)
{
  // 临时移出第一项，避免第二项覆盖尚未保存的内容。
  auto fs1 = std::move(filesystems.at(fscid1));
  filesystems[fscid1] = std::move(filesystems.at(fscid2));
  filesystems[fscid2] = std::move(fs1);

  // 交换后第一项仍携带原编号，需要使其与新表键一致。
  auto set_fs1_fscid = [fscid1](auto&& fs) {
    fs.set_fscid(fscid1);
  };
  // 经变更接口写回第一项编号并更新其子图版本。
  modify_filesystem(fscid1, std::move(set_fs1_fscid));

  // 为另一项恢复相同的键值一致性。
  auto set_fs2_fscid = [fscid2](auto&& fs) {
    fs.set_fscid(fscid2);
  };
  // 分别刷新两张子图，此处不重写全局进程归属索引。
  modify_filesystem(fscid2, std::move(set_fs2_fscid));
}
