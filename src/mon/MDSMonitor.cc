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

#include "MDSMonitor.h"

#include <fmt/chrono.h>

#include <regex>
#include <sstream>
#include <queue>
#include <ranges>
#include <boost/range/adaptors.hpp>
#include <boost/utility.hpp>

#include "FSCommands.h"
#include "Monitor.h"
#include "MonitorDBStore.h"
#include "MonMap.h"
#include "OSDMonitor.h"
#include "Paxos.h"

#include "common/strtol.h"
#include "common/perf_counters.h"
#include "common/config.h"
#include "common/cmdparse.h"
#include "common/debug.h"
#include "common/errno.h"
#include "messages/MMDSMap.h"
#include "messages/MFSMap.h"
#include "messages/MFSMapUser.h"
#include "messages/MMDSLoadTargets.h"
#include "messages/MMonCommand.h"
#include "messages/MGenericMessage.h"

#include "include/ceph_assert.h"
#include "include/str_list.h"
#include "include/stringify.h"
#include "include/util.h" // for dump_services()
#include "mds/cephfs_features.h" // for CEPHFS_FEATURE_*
#include "mds/mdstypes.h"
#include "Session.h"

using namespace TOPNSPC::common;

using std::list;
using std::map;
using std::ostream;
using std::ostringstream;
using std::set;
using std::string;
using std::string_view;
using std::stringstream;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::make_message;
using ceph::mono_clock;
using ceph::mono_time;

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, get_fsmap())

static ostream& _prefix(ostream *_dout, Monitor &mon, const FSMap& fsmap) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").mds e" << fsmap.get_epoch() << " ";
}

// 所有实例的系统信息共用此命名空间下的 last_metadata 键。
static const string MDS_METADATA_PREFIX("mds_metadata");
// 健康记录按实例全局编号分键写入，允许独立删除。
static const string MDS_HEALTH_PREFIX("mds_health");


/*
 * Specialized implementation of cmd_getval to allow us to parse
 * out strongly-typedef'd types
 */
namespace TOPNSPC::common {
// 从命令的整数槽读取强类型实例编号。
template<> bool cmd_getval(const cmdmap_t& cmdmap,
			   string_view k, mds_gid_t &val)
{
  return cmd_getval(cmdmap, k, reinterpret_cast<int64_t&>(val));
}

// 将整数参数交给需要 rank 类型的命令分支。
template<> bool cmd_getval(const cmdmap_t& cmdmap,
			   string_view k, mds_rank_t &val)
{
  return cmd_getval(cmdmap, k, (int64_t&)val);
}

// 状态参数按整数读取，心跳路径另有状态迁移校验。
template<> bool cmd_getval(const cmdmap_t& cmdmap,
			   string_view k, MDSMap::DaemonState &val)
{
  return cmd_getval(cmdmap, k, (int64_t&)val);
}
}
// my methods

template <int dblV>
void MDSMonitor::print_map(const FSMap& m)
{
  dout(dblV) << "print_map\n";
  m.print(*_dout);
  *_dout << dendl;
}

// service methods
// 初次建图直接沿用服务框架已准备的空候选图。
void MDSMonitor::create_initial()
{
  dout(10) << "create_initial" << dendl;
}

// 让存储同步同时覆盖映射版本及两类独立保存的实例信息。
void MDSMonitor::get_store_prefixes(set<string>& s) const
{
  // 版本内容和提交边界都使用服务名作为前缀。
  s.insert(service_name);
  s.insert(MDS_METADATA_PREFIX);
  s.insert(MDS_HEALTH_PREFIX);
}

// 按最新提交号装入完整 FSMap，本服务不通过 need_bootstrap 请求重新引导。
void MDSMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 以本服务的提交号为准，不能用共享 Paxos 的轮次索引 FSMap。
  version_t version = get_last_committed();
  // 本地已装入该版时无需重新解码或重复检查订阅。
  if (version == get_fsmap().get_epoch())
    return;

  dout(10) << __func__ << " version " << version
	   << ", my e " << get_fsmap().get_epoch() << dendl;
  // 刷新只允许前进，落后多版时可直接读取最新快照。
  ceph_assert(version > get_fsmap().get_epoch());

  // 一并恢复实例元数据，读取失败不阻止本次映射刷新。
  load_metadata(pending_metadata);

  // read and decode
  bufferlist fsmap_bl;
  fsmap_bl.clear();
  // 提交号应指向可读且非空的版本，缺失会触发断言。
  int err = get_version(version, fsmap_bl);
  ceph_assert(err == 0);

  ceph_assert(fsmap_bl.length() > 0);
  dout(10) << __func__ << " got " << version << dendl;
  try {
    // 解码替换当前图，按时间窗保留历史并清空旧候选图。
    PaxosFSMap::decode(fsmap_bl);
  } catch (const ceph::buffer::malformed_input& e) {
    derr << "unable to decode FSMap: " << e.what() << dendl;
    // 格式损坏时向上传播异常，不能继续用这次结果通知订阅者。
    throw;
  }

  // new map
  dout(0) << "new map" << dendl;
  print_map<0>(get_fsmap());
  // 未配置跳过时，在分发前检查映射内部关系。
  if (!g_conf()->mon_mds_skip_sanity) {
    get_fsmap().sanity();
  }

  // 用已提交图复查订阅，此时其他服务可能还在同一轮刷新中。
  check_subs();
}

// 即使本地版本无需前进，初始化也会尝试载入实例信息。
void MDSMonitor::init()
{
  (void)load_metadata(pending_metadata);
}

// 在领导者上准备可修改的下一版文件系统映射。
void MDSMonitor::create_pending()
{
  // 复制已提交图并将全局 epoch 加一，子图版本按各自变更推进。
  auto &fsmap = PaxosFSMap::create_pending();

  // 只有 OSDMap 可读时才能据此判断数据池是否已删除。
  if (mon.osdmon()->is_readable()) {
    const auto &osdmap = mon.osdmon()->osdmap;
    // 逐个文件系统清除已不存在的数据池引用，只改候选图。
    fsmap.sanitize([&osdmap](int64_t pool){return osdmap.have_pg_pool(pool);});
  }

  dout(10) << "create_pending e" << fsmap.get_epoch() << dendl;
}

// 在编码前为发生变化的文件系统重算静默协调组。
void MDSMonitor::assign_quiesce_db_leader(FSMap &fsmap) {

  // the quiesce leader is the lowest rank with the highest state up to ACTIVE
  // 优先队列先按较小的 rank 排序，只有同一 rank 才比较状态。
  auto less_leader = [](MDSMap::mds_info_t const* l, MDSMap::mds_info_t const* r) {
    // 比较器只接受已分配 rank 且状态不超过 ACTIVE 的记录。
    ceph_assert(l->rank != MDS_RANK_NONE);
    ceph_assert(r->rank != MDS_RANK_NONE);
    ceph_assert(l->state <= MDSMap::STATE_ACTIVE);
    ceph_assert(r->state <= MDSMap::STATE_ACTIVE);
    if (l->rank == r->rank) {
      return l->state < r->state;
    } else {
      return l->rank > r->rank;
    }
  };

  // 每个文件系统独立选主，候选者不能跨文件系统混用。
  for (const auto& [fscid, fs] : std::as_const(fsmap)) {
    auto &&mdsmap = fs.get_mds_map();

    // 子图版本落后于候选全局版本，说明本轮未给该子图推进版本。
    if (mdsmap.get_epoch() < fsmap.get_epoch()) {
      // no changes in this fs, we can skip the calculation below
      // NB! be careful with this clause when updating the leader selection logic.
      // When the input from outside of this fsmap will affect the decision
      // this clause will have to be updated, too.
      continue;
    }

    // 队列借用图内记录来选主，成员集合另存可随图编码的全局编号。
    std::priority_queue<MDSMap::mds_info_t const*, std::vector<MDSMap::mds_info_t const*>, decltype(less_leader)> 
      member_info(less_leader);
    
    std::unordered_set<mds_gid_t> members;

    // 从当前子图枚举实例，排除无 rank 的备用进程和非活跃状态。
    for (auto&& [gid, info] : mdsmap.get_mds_info()) {
      // if it has a rank and state <= ACTIVE, it's good enough
      // if (info.rank != MDS_RANK_NONE && info.state <= MDSMap::STATE_ACTIVE) {
      // 实际条件严格要求 ACTIVE，回放中的实例即使有 rank 也不能入组。
      if (info.rank != MDS_RANK_NONE && info.state == MDSMap::STATE_ACTIVE) {
        member_info.push(&info);
        members.insert(info.global_id);
      }
    }

    // 无候选时用空编号清除领导者，否则取最小活跃 rank 对应的实例。
    auto leader = member_info.empty() ? MDS_GID_NONE : member_info.top()->global_id;

    // 通过文件系统修改接口一次更新领导者与成员集合。
    fsmap.modify_filesystem(fscid, [&leader, &members](auto &writable_fs) -> bool {
      // 领导者和成员均未变化时返回假，避免重复更新子图修改时间。
      return writable_fs.get_mds_map().update_quiesce_db_cluster(leader, std::move(members));
    });
  }
}

// 把下一版映射和关联记录加入共享事务，提交与分发由后续阶段完成。
void MDSMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  // 取得领导者本轮累积的修改，后续派生信息也写进同一份图。
  auto &pending = get_pending_fsmap_writeable();
  auto epoch = pending.get_epoch();

  // 等本轮角色调整结束后再选主，避免编码已退出的成员。
  assign_quiesce_db_leader(pending);

  dout(10) << "encode_pending e" << epoch << dendl;

  // print map iff 'debug mon = 30' or higher
  print_map<30>(pending);
  // 未跳过一致性检查时按候选图规则校验。
  if (!g_conf()->mon_mds_skip_sanity) {
    pending.sanity(true);
  }
  // 记录本版生成时间，供历史缓存按年龄筛选。
  pending.set_btime();

  // apply to paxos
  // 服务版本必须紧接上次提交，不能覆盖旧版或跳号。
  ceph_assert(get_last_committed() + 1 == pending.get_epoch());
  bufferlist pending_bl;
  // 按当前法定人数集合共同支持的连接特性编码完整图。
  pending.encode(pending_bl, mon.get_quorum_con_features());

  /* put everything in the transaction */
  // 用同一事务保存版本内容和最新提交号，读者据此定位快照。
  put_version(t, pending.get_epoch(), pending_bl);
  put_last_committed(t, pending.get_epoch());

  // Encode MDSHealth data
  // 将缓存中的每份健康报告编码到对应实例的独立键。
  for (map<uint64_t, MDSHealth>::iterator i = pending_daemon_health.begin();
      i != pending_daemon_health.end(); ++i) {
    bufferlist bl;
    i->second.encode(bl);
    t->put(MDS_HEALTH_PREFIX, stringify(i->first), bl);
  }

  // 删除操作排在写入之后，使已移除实例的键最终消失。
  for (set<uint64_t>::iterator i = pending_daemon_health_rm.begin();
      i != pending_daemon_health_rm.end(); ++i) {
    t->erase(MDS_HEALTH_PREFIX, stringify(*i));
  }
  // 删除请求已交给事务，清空集合不表示事务已提交。
  pending_daemon_health_rm.clear();
  // 根据最终成员列表清理系统信息，避免保留已退出实例。
  remove_from_metadata(pending, t);

  // health
  // 此处构造服务健康检查，外层 PaxosService 随后将其编码进事务。
  auto& new_checks = get_health_checks_pending_writeable();
  const auto &info_map = pending.get_mds_info();
  // 以候选图中的实例为汇总范围，不能直接遍历历史上报缓存。
  for (const auto &i : info_map) {
    const auto &gid = i.first;
    const auto &info = i.second;
    // 上方已清空删除集合，此处不会据此排除刚刚排队删除的编号。
    if (pending_daemon_health_rm.count(gid)) {
      continue;
    }
    MDSHealth health;
    auto p = pending_daemon_health.find(gid);
    // 优先采用内存中的新报告，存储中可能仍是上次提交值。
    if (p != pending_daemon_health.end()) {
      health = p->second;
    } else {
      bufferlist bl;
      // 没有缓存时按实例编号回读已持久化的报告。
      mon.store->get(MDS_HEALTH_PREFIX, stringify(gid), bl);
      // 缺少报告只跳过该实例，其余实例仍参与健康汇总。
      if (!bl.length()) {
	derr << "Missing health data for MDS " << gid << dendl;
	continue;
      }
      auto bl_i = bl.cbegin();
      // 恢复指标列表后与内存报告走同一汇总路径。
      health.decode(bl_i);
    }
    for (const auto &metric : health.metrics) {
      // 占位指标不产生面向集群的健康检查。
      if (metric.type == MDS_HEALTH_DUMMY) {
        continue;
      }
      const auto rank = info.rank;
      // 按指标名合并不同实例的同类问题，每次计入一条明细。
      health_check_t *check = &new_checks.get_or_add(
	mds_metric_name(metric.type),
	metric.sev,
	mds_metric_summary(metric.type),
	1);
      ostringstream ss;
      ss << "mds." << info.name << "(mds." << rank << "): " << metric.message;
      bool first = true;
      // 将指标附带的键值与实例名、rank 一起保留在明细中。
      for (auto &p : metric.metadata) {
	if (first) {
	  ss << " ";
	} else {
	  ss << ", ";
        }
	ss << p.first << ": " << p.second;
        first = false;
      }
      check->detail.push_back(ss.str());
    }
  }
  // 再补入从文件系统状态本身推导的检查项。
  pending.get_health_checks(&new_checks);
  // 汇总完成后按明细数填充数量和单复数占位符。
  for (auto& p : new_checks.checks) {
    // TODO: handle "client_count" metadata when summarizing
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%num%"),
      stringify(p.second.detail.size()));
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%plurals%"),
      p.second.detail.size() > 1 ? "s" : "");
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%isorare%"),
      p.second.detail.size() > 1 ? "are" : "is");
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%hasorhave%"),
      p.second.detail.size() > 1 ? "have" : "has");
  }
}

// 合并显式裁剪要求和历史版本跨度限制，返回较靠后的边界。
version_t MDSMonitor::get_trim_to() const
{
  version_t floor = 0;
  // 强制边界必须为正且不能越过最新提交号。
  if (g_conf()->mon_mds_force_trim_to > 0 &&
      g_conf()->mon_mds_force_trim_to <= (int)get_last_committed()) {
    floor = g_conf()->mon_mds_force_trim_to;
    dout(10) << __func__ << " explicit mon_mds_force_trim_to = "
             << floor << dendl;
  }

  unsigned max = g_conf()->mon_max_mdsmap_epochs;
  version_t last = get_last_committed();

  // 仅在跨度超限且自动边界更靠后时提高裁剪下限。
  if (last - get_first_committed() > max && floor < last - max) {
    floor = last-max;
  }

  dout(20) << __func__ << " = " << floor << dendl;
  return floor;
}

// 在服务可读时先处理无需提案的请求，返回假才继续写路径。
bool MDSMonitor::preprocess_query(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<PaxosServiceMessage>();
  dout(10) << "preprocess_query " << *m << " from " << m->get_orig_source()
	   << " " << m->get_orig_source_addrs() << dendl;

  switch (m->get_type()) {
    
  // 心跳可能仅需更新本地计时并立即应答。
  case MSG_MDS_BEACON:
    return preprocess_beacon(op);
    
  // 查询可直接读取已提交图，参数类型错误立即返回无效参数。
  case MSG_MON_COMMAND:
    try {
      return preprocess_command(op);
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }

  // 导出目标没有变化时无需转交领导者。
  case MSG_MDS_OFFLOAD_TARGETS:
    return preprocess_offload_targets(op);

  // 到达本服务的其他消息类型违反分派约定。
  default:
    ceph_abort();
    return true;
  }
}

// 记录实例的本地存活证据，不因此单独推进映射版本。
void MDSMonitor::_note_beacon(MMDSBeacon *m)
{
  mds_gid_t gid = mds_gid_t(m->get_global_id());
  version_t seq = m->get_seq();

  dout(5) << "_note_beacon " << *m << " noting time" << dendl;
  // 按全局编号更新接收时刻，避免依赖发送端时钟。
  auto &beacon = last_beacon[gid];
  beacon.stamp = mono_clock::now();
  beacon.seq = seq;
}

// 判断心跳可否直接确认，或需由领导者修改下一版映射。
bool MDSMonitor::preprocess_beacon(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMDSBeacon>();
  // 区分请求状态、进程全局编号和本次心跳序号。
  MDSMap::DaemonState state = m->get_state();
  mds_gid_t gid = m->get_global_id();
  version_t seq = m->get_seq();
  MDSMap::mds_info_t info;
  // 有效版本取决于实例归属，零表示尚未选出对应视图。
  epoch_t effective_epoch = 0;

  // 预检查以已提交状态为准，写入时还要复查候选图。
  const auto &fsmap = get_fsmap();

  // check privileges, ignore if fails
  MonSession *session = op->get_session();
  // 无会话或缺少 MDS 执行权限时静默丢弃，不刷新存活时间。
  if (!session)
    goto ignore;
  if (!session->is_capable("mds", MON_CAP_X)) {
    dout(0) << "preprocess_beacon got MMDSBeacon from entity with insufficient privileges "
	    << session->caps << dendl;
    goto ignore;
  }

  // 拒绝其他集群的心跳，避免误用相同的实例编号。
  if (m->get_fsid() != mon.monmap->fsid) {
    dout(0) << "preprocess_beacon on fsid " << m->get_fsid() << " != " << mon.monmap->fsid << dendl;
    goto ignore;
  }

  dout(5)  << "preprocess_beacon " << *m
	   << " from " << m->get_orig_source()
	   << " " << m->get_orig_source_addrs()
	   << " " << m->get_compat()
	   << dendl;

  // make sure the address has a port
  // 无端口的来源无法作为可联系的 MDS 地址登记。
  if (m->get_orig_source_addr().get_port() == 0) {
    dout(1) << " ignoring boot message without a port" << dendl;
    goto ignore;
  }

  // fw to leader?
  // 非领导者把后续判断留给领导者，避免分散维护心跳计时。
  if (!is_leader())
    return false;

  // booted, but not in map?
  // 已提交图中找不到实例时，只有启动请求可以建立记录。
  if (!fsmap.gid_exists(gid)) {
    if (state != MDSMap::STATE_BOOT) {
      dout(7) << "mds_beacon " << *m << " is not in fsmap (state "
              << ceph_mds_state_name(state) << ")" << dendl;

      /* We can't send an MDSMap this MDS was a part of because we no longer
       * know which FS it was part of. Nor does this matter. Sending an empty
       * MDSMap is sufficient for getting the MDS to respawn.
       */
      // 给已出图的非启动实例返回空图，让它重新启动。
      auto m = make_message<MMDSMap>(mon.monmap->fsid, MDSMap::create_null_mdsmap());
      mon.send_reply(op, m.detach());
      return true;
    } else {
      /* check if we've already recorded its entry in pending */
      const auto& pending = get_pending_fsmap();
      // 候选图已有同一启动记录时忽略重复请求，等待原提案完成。
      if (pending.gid_exists(gid)) {
        /* MDS is already booted. */
        goto ignore;
      } else {
        // 两份图均未登记，转入启动写路径。
        return false;  // not booted yet.
      }
    }
  }
  dout(10) << __func__ << ": GID exists in map: " << gid << dendl;
  info = fsmap.get_info_gid(gid);

  // 退出通知先交写路径处理，不受下方普通序号和版本检查限制。
  if (state == MDSMap::STATE_DNE) {
    return false;
  }

  // old seq?
  // 仅丢弃早于已记录状态序号的消息，相等仍可继续。
  if (info.state_seq > seq) {
    dout(7) << "mds_beacon " << *m << " has old seq, ignoring" << dendl;
    goto ignore;
  }

  // Work out the latest epoch that this daemon should have seen
  {
    fs_cluster_id_t fscid = fsmap.fscid_from_gid(gid);
    // 未分配文件系统的备用实例有独立的可见版本。
    if (fscid == FS_CLUSTER_ID_NONE) {
      effective_epoch = fsmap.get_standby_epochs().at(gid);
    } else {
      // 已分配实例只需跟上所属文件系统的 MDSMap。
      effective_epoch = fsmap.get_filesystem(fscid).get_mds_map().get_epoch();
    }
    // 版本不一致仍确认收到心跳，但不采纳其中的状态请求。
    if (effective_epoch != m->get_last_epoch_seen()) {
      dout(10) << "mds_beacon " << *m
               << " ignoring requested state, because mds hasn't seen latest map" << dendl;
      goto reply;
    }
  }

  // 恢复联系需要通过提案清除图内的迟滞标志。
  if (info.laggy()) {
    _note_beacon(m);
    return false;  // no longer laggy, need to update map.
  }
  // 已登记且未触发恢复流程的重复启动不再应答。
  if (state == MDSMap::STATE_BOOT) {
    // ignore, already booted.
    goto ignore;
  }

  // did the join_fscid change
  // 把请求的文件系统名换成编号，找不到时保留无偏好值。
  if (m->get_fs().size()) {
    fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;
    auto* fsp = fsmap.get_filesystem(m->get_fs());
    if (fsp) {
      fscid = fsp->get_fscid();
    }
    // 偏好变化会影响后续接管选择，先记心跳再转写路径。
    if (info.join_fscid != fscid) {
      dout(10) << __func__ << " standby mds_join_fs changed to " << fscid
               << " (" << m->get_fs() << ")" << dendl;
      _note_beacon(m);
      return false;
    }
  } else {
    // 未携带名称且原来有偏好时需要显式清除。
    if (info.join_fscid != FS_CLUSTER_ID_NONE) {
      dout(10) << __func__ << " standby mds_join_fs was cleared" << dendl;
      _note_beacon(m);
      return false;
    }
  }

  // is there a state change here?
  // 状态不同仅表示需要检查迁移，是否合法由写路径判断。
  if (info.state != state) {
    _note_beacon(m);
    return false;
  }

  // Comparing known daemon health with m->get_health()
  // and return false (i.e. require proposal) if they
  // do not match, to update our stored
  // 即使状态相同，健康报告变化也要通过提案持久化。
  if (!(pending_daemon_health[gid] == m->get_health())) {
    dout(10) << __func__ << " health metrics for gid " << gid << " were updated" << dendl;
    _note_beacon(m);
    return false;
  }

 reply:
  // note time and reply
  // 快速应答必须已有有效版本，同时刷新本地超时基准。
  ceph_assert(effective_epoch > 0);
  _note_beacon(m);
  {
    // 回显请求序号并告知应看到的版本，不能据此推断状态已变更。
    auto beacon = make_message<MMDSBeacon>(mon.monmap->fsid,
        m->get_global_id(), m->get_name(), effective_epoch,
        state, seq, CEPH_FEATURES_SUPPORTED_DEFAULT);
    mon.send_reply(op, beacon.detach());
  }
  return true;

 ignore:
  // I won't reply this beacon, drop it.
  // 标记请求无需回复，服务框架也不再转发。
  mon.no_reply(op);
  return true;
}

// 筛掉未授权和已生效的导出目标通知。
bool MDSMonitor::preprocess_offload_targets(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMDSLoadTargets>();
  dout(10) << "preprocess_offload_targets " << *m << " from " << m->get_orig_source() << dendl;

  const auto &fsmap = get_fsmap();
  
  // check privileges, ignore message if fails
  MonSession *session = op->get_session();
  // 会话缺失或无执行权限均按单向通知丢弃。
  if (!session)
    goto ignore;
  if (!session->is_capable("mds", MON_CAP_X)) {
    dout(0) << "preprocess_offload_targets got MMDSLoadTargets from entity with insufficient caps "
	    << session->caps << dendl;
    goto ignore;
  }

  // 只有已知实例且目标集合完全相同才可直接跳过写路径。
  if (fsmap.gid_exists(m->global_id) &&
      m->targets == fsmap.get_info_gid(m->global_id).export_targets)
    goto ignore;

  // 未知实例也交给领导者，候选图可能已给它分配角色。
  return false;

 ignore:
  mon.no_reply(op);
  return true;
}


// 在领导者可写时准备更新，合并可能同时产生的 OSDMap 修改。
bool MDSMonitor::prepare_update(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<PaxosServiceMessage>();
  dout(7) << "prepare_update " << *m << dendl;

  bool r = false;

  /* batch any changes to pending with any changes to osdmap */
  // 暂缓共享 Paxos 发起提案以合并两种映射的变更，plug 本身不加互斥锁。
  paxos.plug();

  switch (m->get_type()) {
    // 心跳可能同时改变实例归属、健康信息和隔离列表。
    case MSG_MDS_BEACON:
      r = prepare_beacon(op);
      break;
    // 命令参数类型错误立即回复，并阻止本次请求触发提案。
    case MSG_MON_COMMAND:
      try {
        r = prepare_command(op);
      } catch (const bad_cmd_get& e) {
        bufferlist bl;
        mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
        r = false;
      }
      break;
    // 导出目标是否需要提案取决于候选图中的角色。
    case MSG_MDS_OFFLOAD_TARGETS:
      r = prepare_offload_targets(op);
      break;
    default:
      ceph_abort();
      break;
  }

  // 即使请求只登记了重试，也要解除对共享提案的暂缓。
  paxos.unplug();

  // 返回真后由 PaxosService 决定立即提议还是等待合批。
  return r;
}

// 在候选图上处理启动、状态迁移、故障隔离和应答安排。
bool MDSMonitor::prepare_beacon(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMDSBeacon>();
  // -- this is an update --
  dout(12) << "prepare_beacon " << *m << " from " << m->get_orig_source()
	   << " " << m->get_orig_source_addrs() << dendl;
  // 使用原始发送端地址登记实例，转发者的地址不能用于隔离。
  entity_addrvec_t addrs = m->get_orig_source_addrs();
  mds_gid_t gid = m->get_global_id();
  MDSMap::DaemonState state = m->get_state();
  version_t seq = m->get_seq();

  // 同一批次先前的更新可能已改变实例归属，后续以候选图为准。
  auto &pending = get_pending_fsmap_writeable();

  dout(15) << __func__ << " got health from gid " << gid << " with " << m->get_health().metrics.size() << " metrics." << dendl;

  // Calculate deltas of health metrics created and removed
  // Do this by type rather than MDSHealthMetric equality, because messages can
  // change a lot when they include e.g. a number of items.
  // 覆盖缓存前先取出旧指标，首次上报按空列表比较。
  const auto &old_health = pending_daemon_health[gid].metrics;
  const auto &new_health = m->get_health().metrics;

  set<mds_metric_t> old_types;
  // 用旧类型集合识别新告警，忽略同类消息中数值的波动。
  for (const auto &i : old_health) {
    old_types.insert(i.type);
  }

  set<mds_metric_t> new_types;
  // 新集合排除占位类型，供下方判断哪些告警已经消失。
  for (const auto &i : new_health) {
    if (i.type == MDS_HEALTH_DUMMY) {
      continue;
    }
    new_types.insert(i.type);
  }

  // 只为此前没有出现过的有效类型记录新增事件。
  for (const auto &new_metric: new_health) {
    if (new_metric.type == MDS_HEALTH_DUMMY) {
      continue;
    }
    if (old_types.count(new_metric.type) == 0) {
      dout(10) << "MDS health message (" << m->get_orig_source()
	       << "): " << new_metric.sev << " " << new_metric.message << dendl;
    }
  }

  // Log the disappearance of health messages at INFO
  // 旧类型在本次报告中缺席就记录清除事件。
  for (const auto &old_metric : old_health) {
    if (new_types.count(old_metric.type) == 0) {
      mon.clog->info() << "MDS health message cleared ("
        << m->get_orig_source() << "): " << old_metric.message;
    }
  }

  // Store health
  // 状态校验和等待 OSD 可写之前已替换内存报告，此时尚未提交。
  pending_daemon_health[gid] = m->get_health();

  // 启动时记录兼容集，后续心跳必须保持一致。
  const auto& cs = m->get_compat();
  if (state == MDSMap::STATE_BOOT) {
    // zap previous instance of this name?
    // 启用名称唯一性时，先移除候选图内所有同名旧进程。
    if (g_conf()->mds_enforce_unique_name) {
      bool failed_mds = false;
      while (mds_gid_t existing = pending.find_mds_gid_by_name(m->get_name())) {
        // 旧进程可能仍持有 rank，必须能修改 OSDMap 才能执行隔离。
        if (!mon.osdmon()->is_writeable()) {
          // 回调持有原请求，成功或收到重试码时重新分派，取消时直接结束。
          mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
          return false;
        }
        const auto& existing_info = pending.get_info_gid(existing);
        mon.clog->info() << existing_info.human_name() << " restarted";
	// 每次从候选图移除一个旧编号，再按名字查找剩余实例。
	fail_mds_gid(pending, existing);
        failed_mds = true;
      }
      // 只要清理过同名实例，就请求 OSD 服务把候选变更加入提案。
      if (failed_mds) {
        ceph_assert(mon.osdmon()->is_writeable());
        request_proposal(mon.osdmon());
      }
    }

    // Add this daemon to the map
    // 新编号尚未登记时才构造记录，避免覆盖已有角色。
    if (!pending.gid_exists(gid)) {
      MDSMap::mds_info_t new_info;
      new_info.global_id = gid;
      new_info.name = m->get_name();
      new_info.addrs = addrs;
      // 保存进程支持的功能和兼容集，供后续选择接管者。
      new_info.mds_features = m->get_mds_features();
      // 新进程先作为备用加入，启动消息本身不授予 rank。
      new_info.state = MDSMap::STATE_STANDBY;
      // 以启动序号作为后续拒绝旧状态消息的基准。
      new_info.state_seq = seq;
      new_info.compat = cs;
      // 指定偏好名称时按候选图解析，未知名称对应无指定文件系统。
      if (m->get_fs().size()) {
	fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;
	auto* fsp = pending.get_filesystem(m->get_fs());
	if (fsp) {
	  fscid = fsp->get_fscid();
	}
        new_info.join_fscid = fscid;
      }
      // 插入备用表并记录该实例首次可见的版本。
      pending.insert(new_info);
    }

    // initialize the beacon timer
    // 从登记时开始计算心跳宽限期，避免首次巡检立即判超时。
    auto &beacon = last_beacon[gid];
    beacon.stamp = mono_clock::now();
    beacon.seq = seq;

    // 将启动携带的系统信息合入共享事务。
    update_metadata(m->get_global_id(), m->get_sys_info());
  } else {
    // state update

    // 已提交图仍有记录但本批次已移除时，等待提案结束再回空图。
    if (!pending.gid_exists(gid)) {
      /* gid has been removed from pending, send null map */
      dout(5) << "mds_beacon " << *m << " is not in fsmap (state "
              << ceph_mds_state_name(state) << ")" << dendl;

      /* We can't send an MDSMap this MDS was a part of because we no longer
       * know which FS it was part of. Nor does this matter. Sending an empty
       * MDSMap is sufficient for getting the MDS to respawn.
       */
      goto null;
    }

    const auto& info = pending.get_info_gid(gid);

    // did the reported compat change? That's illegal!
    // 运行中改变兼容集不能当作普通状态更新接受。
    if (cs.compare(info.compat) != 0) {
      if (!mon.osdmon()->is_writeable()) {
        // 隔离所需的 OSD 服务尚不可写，保留原请求等待重试。
        mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
        return false;
      }
      mon.clog->warn() << info.human_name() << " compat changed unexpectedly";
      // 使不兼容实例失效，并要求 OSD 服务参与本轮提案。
      fail_mds_gid(pending, gid);
      request_proposal(mon.osdmon());
      // 此分支直接请求提交，不注册下方常规心跳完成回调。
      return true;
    }

    // 主动退出先解除发送端的同步等待，再进入驱逐流程。
    if (state == MDSMap::STATE_DNE) {
      dout(1) << __func__ << ": DNE from " << info << dendl;

      /* send a beacon reply so MDSDaemon::suicide() finishes the
         Beacon::send_and_wait() call */
      // 这次确认使用当前已提交版本，不能作为驱逐已经提交的凭据。
      auto beacon = make_message<MMDSBeacon>(mon.monmap->fsid,
          m->get_global_id(), m->get_name(), get_fsmap().get_epoch(),
          m->get_state(), m->get_seq(), CEPH_FEATURES_SUPPORTED_DEFAULT);
      mon.send_reply(op, beacon.detach());

      goto evict;
    }

    // legal state change?
    // 普通备用不能自行晋升，回放备用可额外报告损坏。
    if ((info.state == MDSMap::STATE_STANDBY && state != info.state) ||
        (info.state == MDSMap::STATE_STANDBY_REPLAY && state != info.state && state != MDSMap::STATE_DAMAGED)) {
      // Standby daemons should never modify their own state.
      // Except that standby-replay can indicate the rank is damaged due to failure to replay.
      // Reject any attempts to do so.
      derr << "standby " << gid << " attempted to change state to "
           << ceph_mds_state_name(state) << ", rejecting" << dendl;
      goto evict;
    // 持有角色的实例变更状态还要通过迁移表校验，非法迁移转驱逐。
    } else if (info.state != MDSMap::STATE_STANDBY && state != info.state &&
               !MDSMap::state_transition_valid(info.state, state)) {
      // Validate state transitions for daemons that hold a rank
      derr << "daemon " << gid << " (rank " << info.rank << ") "
           << "reported invalid state transition "
           << ceph_mds_state_name(info.state) << " -> "
           << ceph_mds_state_name(state) << dendl;
      goto evict;
    }

    // 已恢复联系且通过校验时，在候选图中撤销迟滞标记。
    if (info.laggy()) {
      dout(1) << "prepare_beacon clearing laggy flag on " << addrs << dendl;
      // 按实例归属推进备用版本或所属子图版本。
      pending.modify_daemon(info.global_id, [](auto& info)
        {
          info.clear_laggy();
        }
      );
    }

    dout(5)  << "prepare_beacon mds." << info.rank
	     << " " << ceph_mds_state_name(info.state)
	     << " -> " << ceph_mds_state_name(state)
	     << dendl;

    // 缺省或无法解析的名称会清除原有加入偏好。
    fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;
    if (m->get_fs().size()) {
      auto* fsp = pending.get_filesystem(m->get_fs());
      if (fsp) {
        fscid = fsp->get_fscid();
      }
    }
    // 更新偏好与实际角色分配相互独立，接管选择留给调度路径。
    pending.modify_daemon(gid, [fscid](auto& info) {
      info.join_fscid = fscid;
    });

    // 收到停止完成通知后才真正缩减文件系统的 rank 集合。
    if (state == MDSMap::STATE_STOPPED) {
      const auto fscid = pending.fscid_from_gid(gid);
      const auto& fs = pending.get_filesystem(fscid);

      mon.clog->info() << info.human_name() << " finished "
                        << "stopping rank " << info.rank << " in filesystem "
                        << fs.get_mds_map().fs_name << " (now has "
                        << fs.get_mds_map().get_num_in_mds() - 1 << " ranks)";

      // 停止该角色并取得被一同移除的回放实例，再加入报告者自身。
      auto erased = pending.stop(gid);
      erased.push_back(gid);

      // 对每个退出实例停止超时跟踪，并清理已缓存的健康报告。
      for (const auto& erased_gid : erased) {
        last_beacon.erase(erased_gid);
        if (pending_daemon_health.count(erased_gid)) {
          pending_daemon_health.erase(erased_gid);
          // 留下待删键，编码时从持久化健康表移除。
          pending_daemon_health_rm.insert(erased_gid);
        }
      }
    // 损坏报告可能来自回放实例，隔离对象仍是该 rank 的持有者。
    } else if (state == MDSMap::STATE_DAMAGED) {
      if (!mon.osdmon()->is_writeable()) {
        dout(1) << __func__ << ": DAMAGED from rank " << info.rank
                << " waiting for osdmon writeable to blocklist it" << dendl;
        // OSDMap 暂不可写时等待重派，不先把 rank 标为损坏。
        mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
        return false;
      }

      auto rank = info.rank;

      // Record this MDS rank as damaged, so that other daemons
      // won't try to run it.
      dout(0) << __func__ << ": marking rank " << rank << " damaged" << dendl;

      // 在同一子图内分别查出当前持有者与日志回放者。
      auto& fs = pending.get_filesystem(gid);
      auto rankgid = fs.get_mds_map().get_gid(rank);
      auto rankinfo = pending.get_info_gid(rankgid);
      auto followergid = fs.get_mds_map().get_standby_replay(rank);

      // 仅这两个实例能够为该 rank 报告损坏。
      ceph_assert(gid == rankgid || gid == followergid);

      // 用实时时钟加配置秒数得到地址隔离的到期时刻。
      utime_t until = ceph_clock_now();
      until += g_conf().get_val<double>("mon_mds_blocklist_interval");
      // 保存待提交的 OSDMap 版本，供子图记录此次隔离边界。
      const auto blocklist_epoch = mon.osdmon()->blocklist(rankinfo.addrs, until);
      // 若有回放实例也一并移除，不能让它接管损坏的角色。
      if (followergid != MDS_GID_NONE) {
        fail_mds_gid(pending, followergid);
        last_beacon.erase(followergid);
      }
      // 先请求 OSDMap 提案，再要求本服务跳过常规合批延时。
      request_proposal(mon.osdmon());
      force_immediate_propose();
      // 把该 rank 从普通失败集合转入损坏集合，阻止自动接管。
      pending.damaged(rankgid, blocklist_epoch);
      // 已出图的持有者不再参与下一次心跳超时检查。
      last_beacon.erase(rankgid);

      /* MDS expects beacon reply back */
    } else {
      if (info.state != MDSMap::STATE_ACTIVE && state == MDSMap::STATE_ACTIVE) {
        const auto& fscid = pending.fscid_from_gid(gid);
        const auto& fs = pending.get_filesystem(fscid);
        mon.clog->info() << info.human_name() << " is now active in "
                          << "filesystem " << fs.get_mds_map().fs_name << " as rank "
                          << info.rank;
      }

      // Made it through special cases and validations, record the
      // daemon's reported state to the FSMap.
      // 普通更新同时记录状态和序号，供以后识别过期心跳。
      pending.modify_daemon(gid, [state, seq](auto& info) {
        info.state = state;
        info.state_seq = seq;
      });
    }
  }

  dout(5) << "prepare_beacon pending map now:" << dendl;
  print_map(pending);
  
  // 回调保留原请求，等提案结束且服务重新活动后再决定如何回复。
  wait_for_finished_proposal(op, new LambdaContext([op, this](int r){
    // 成功时按原心跳类型从已提交视图构造回复。
    if (r >= 0)
      _updated(op);   // success
    // 常规回调遇到取消只标记无需应答，其他负值重新分派。
    else if (r == -ECANCELED) {
      mon.no_reply(op);
    } else {
      // 重试从服务入口开始，避免沿用选举前的候选图引用。
      dispatch(op);        // try again
    }
  }));

  return true;

// 主动退出和非法状态迁移共用驱逐路径。
evict:
  // 不能写 OSDMap 时先挂起，重试会再次检查实例是否仍存在。
  if (!mon.osdmon()->is_writeable()) {
    dout(1) << __func__ << ": waiting for writeable OSDMap to evict" << dendl;
    mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
    return false;
  }

  // 删除旧角色并请求关联的 OSDMap 提案，再走空图应答。
  fail_mds_gid(pending, gid);
  request_proposal(mon.osdmon());
  dout(5) << __func__ << ": pending map now:" << dendl;
  print_map(pending);

  goto null;

null:
  // 空图回调与常规回调不同，所有负返回值都会重新分派。
  wait_for_finished_proposal(op, new LambdaContext([op, this](int r){
    if (r >= 0) {
      // 只有成功后才通知对端已不在图内，促使其重新启动。
      auto m = make_message<MMDSMap>(mon.monmap->fsid, MDSMap::create_null_mdsmap());
      mon.send_reply(op, m.detach());
    } else {
      dispatch(op);        // try again
    }
  }));

  return true;
}

// 按写入时的角色归属处理单向导出目标通知。
bool MDSMonitor::prepare_offload_targets(MonOpRequestRef op)
{
  auto &pending = get_pending_fsmap_writeable();
  bool propose = false;

  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMDSLoadTargets>();
  mds_gid_t gid = m->global_id;
  // 只有候选图仍给该实例分配了 rank 才能更新导出关系。
  if (pending.gid_has_rank(gid)) {
    dout(10) << "prepare_offload_targets " << gid << " " << m->targets << dendl;
    // 将新的导出目标写入相应子图并要求提案。
    pending.update_export_targets(gid, m->targets);
    propose = true;
  } else {
    dout(10) << "prepare_offload_targets " << gid << " not in map" << dendl;
  }
  // 无论是否修改映射都不发送业务应答。
  mon.no_reply(op);
  return propose;
}

// 由公共服务策略计算是否提议及等待秒数。
bool MDSMonitor::should_propose(double& delay)
{
  // delegate to PaxosService to assess whether we should propose
  return PaxosService::should_propose(delay);
}

// 常规心跳提案成功后，用当前图和原消息生成确认。
void MDSMonitor::_updated(MonOpRequestRef op)
{
  const auto &fsmap = get_fsmap();
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMDSBeacon>();
  dout(10) << "_updated " << m->get_orig_source() << " " << *m << dendl;
  mon.clog->debug() << m->get_orig_source() << " "
		     << m->get_orig_source_addrs() << " "
		     << ceph_mds_state_name(m->get_state());

  // 已停止实例不再属于原子图，直接发送空图完成通知。
  if (m->get_state() == MDSMap::STATE_STOPPED) {
    // send the map manually (they're out of the map, so they won't get it automatic)
    auto m = make_message<MMDSMap>(mon.monmap->fsid, MDSMap::create_null_mdsmap());
    mon.send_reply(op, m.detach());
  } else {
    // 其他请求回显原状态与序号，版本取当前全局 FSMap。
    auto beacon = make_message<MMDSBeacon>(mon.monmap->fsid,
        m->get_global_id(), m->get_name(), fsmap.get_epoch(),
        m->get_state(), m->get_seq(), CEPH_FEATURES_SUPPORTED_DEFAULT);
    mon.send_reply(op, beacon.detach());
  }
}

// 服务激活时立即执行巡检，写入资格由巡检内部判断。
void MDSMonitor::on_active()
{
  tick();

  if (is_leader()) {
    mon.clog->debug() << "fsmap " << get_fsmap();
  }
}

void MDSMonitor::dump_info(Formatter *f)
{
  f->open_object_section("fsmap");
  get_fsmap().dump(f);
  f->close_section();

  f->dump_unsigned("mdsmap_first_committed", get_first_committed());
  f->dump_unsigned("mdsmap_last_committed", get_last_committed());
}

// 在已提交图的会话可见范围内分派只读命令。
bool MDSMonitor::preprocess_command(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMonCommand>();
  int r = -1;
  bufferlist rdata;
  stringstream ss, ds;

  cmdmap_t cmdmap;
  // 命令格式错误直接带上当前提交号回复，不进入写路径。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    // ss has reason for failure
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  std::unique_ptr<Formatter> f(Formatter::create(format));

  MonSession *session = op->get_session();
  // 无会话无法确定允许访问的文件系统，拒绝请求。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return true;
  }

  // to use const qualifier filter fsmap beforehand
  // 先复制再按会话权限过滤，避免改变其他订阅者共享的图。
  FSMap _fsmap_copy = get_fsmap();
  _fsmap_copy.filter(session->get_allowed_fs_names());
  const auto& fsmap = _fsmap_copy;

  if (prefix == "mds stat") {
    if (f) {
      f->open_object_section("mds_stat");
      dump_info(f.get());
      f->close_section();
      f->flush(ds);
    } else {
      ds << fsmap;
    }
    r = 0;
  } else if (prefix == "mds last-seen") {
    std::string id;
    cmd_getval(cmdmap, "id", id);

    dout(10) << "last seen check for " << id << dendl;

    auto& history = get_fsmap_history();
    auto now = real_clock::now();
    bool found = false;
    /* Special case:
     * If the mons consider the MDS "in" the latest FSMap, then the mds
     * is always "last seen" **now** (for the purposes of this API).  We
     * don't look at past beacons because that is only managed by the
     * leader and the logic is fudged in places in the event of suspected
     * network partitions.
     */
    std::chrono::seconds since = std::chrono::seconds(0);

    for (auto& [epoch, fsmaph] : boost::adaptors::reverse(history)) {
      dout(25) << "looking at epoch " << epoch << dendl;
      auto* info = fsmaph.find_by_name(id);
      if (info) {
        dout(10) << "found: " << *info << dendl;
        found = true;
        if (f) {
          f->open_object_section("mds last-seen");
          f->dump_object("info", *info);
          f->dump_string("last-seen", fmt::format("{}", since));
          f->dump_int("epoch", epoch);
          f->close_section();
          f->flush(ds);
        } else {
          ds << fmt::format("{}", since);
        }
        break;
      }
      /* If the MDS appears in the next epoch, then it went away as of this epoch's btime.
       */
      since = std::chrono::duration_cast<std::chrono::seconds>(now - fsmaph.get_btime());
    }
    if (found) {
      r = 0;
    } else {
      ss << "mds " << id << " not found in recent FSMaps";
      r = -ENOENT;
    }
  } else if (prefix == "mds ok-to-stop") {
    vector<string> ids;
    if (!cmd_getval(cmdmap, "ids", ids)) {
      r = -EINVAL;
      ss << "must specify mds id";
      goto out;
    }
    if (fsmap.is_any_degraded()) {
      ss << "one or more filesystems is currently degraded";
      r = -EBUSY;
      goto out;
    }
    set<mds_gid_t> stopping;
    for (auto& id : ids) {
      ostringstream ess;
      mds_gid_t gid = gid_from_arg(fsmap, id, ess);
      if (gid == MDS_GID_NONE) {
	// the mds doesn't exist, but no file systems are unhappy, so losing it
	// can't have any effect.
	continue;
      }
      stopping.insert(gid);
    }
    set<mds_gid_t> active;
    set<mds_gid_t> standby;
    for (auto gid : stopping) {
      if (fsmap.gid_has_rank(gid)) {
	// ignore standby-replay daemons (at this level)
	if (!fsmap.is_standby_replay(gid)) {
	  auto standby = fsmap.get_standby_replay(gid);
	  if (standby == MDS_GID_NONE ||
	      stopping.count(standby)) {
	    // no standby-replay, or we're also stopping the standby-replay
	    // for this mds
	    active.insert(gid);
	  }
	}
      } else {
	// net loss of a standby
	standby.insert(gid);
      }
    }
    if (fsmap.get_num_standby() - standby.size() < active.size()) {
      r = -EBUSY;
      ss << "insufficent standby MDS daemons to stop active gids "
	 << stringify(active)
	 << " and/or standby gids " << stringify(standby);;
      goto out;
    }
    r = 0;
    ss << "should be safe to stop " << ids;
  } else if (prefix == "fs dump") {
    int64_t epocharg;
    epoch_t epoch;

    const FSMap *fsmapp = &fsmap;
    FSMap dummy;
    if (cmd_getval(cmdmap, "epoch", epocharg)) {
      epoch = epocharg;
      bufferlist b;
      int err = get_version(epoch, b);
      if (err == -ENOENT) {
	r = -ENOENT;
        goto out;
      } else {
	ceph_assert(err == 0);
	ceph_assert(b.length());
	dummy.decode(b);
        fsmapp = &dummy;
      }
    }

    stringstream ds;
    if (f != NULL) {
      f->open_object_section("fsmap");
      fsmapp->dump(f.get());
      f->close_section();
      f->flush(ds);
      r = 0;
    } else {
      fsmapp->print(ds);
      r = 0;
    }

    rdata.append(ds);
    ss << "dumped fsmap epoch " << fsmapp->get_epoch();
  } else if (prefix == "mds metadata") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));

    string who;
    bool all = !cmd_getval(cmdmap, "who", who);
    dout(1) << "all = " << all << dendl;
    if (all) {
      r = 0;
      // Dump all MDSs' metadata
      const auto all_info = fsmap.get_mds_info();

      f->open_array_section("mds_metadata");
      for(const auto &i : all_info) {
        const auto &info = i.second;

        f->open_object_section("mds");
        f->dump_string("name", info.name);
        ostringstream get_err;
        r = dump_metadata(fsmap, info.name, f.get(), get_err);
        if (r == -EINVAL || r == -ENOENT) {
          // Drop error, list what metadata we do have
          dout(1) << get_err.str() << dendl;
          r = 0;
        } else if (r != 0) {
          derr << "Unexpected error reading metadata: " << cpp_strerror(r)
               << dendl;
          ss << get_err.str();
          f->close_section();
          break;
        }
        f->close_section();
      }
      f->close_section();
    } else {
      // Dump a single daemon's metadata
      f->open_object_section("mds_metadata");
      r = dump_metadata(fsmap, who, f.get(), ss);
      f->close_section();
    }
    f->flush(ds);
  } else if (prefix == "mds versions") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    count_metadata("ceph_version", f.get());
    f->flush(ds);
    r = 0;
  } else if (prefix == "mds count-metadata") {
    if (!f)
      f.reset(Formatter::create("json-pretty"));
    string field;
    cmd_getval(cmdmap, "property", field);
    count_metadata(field, f.get());
    f->flush(ds);
    r = 0;
  } else if (prefix == "fs compat show") {
    string fs_name;
    cmd_getval(cmdmap, "fs_name", fs_name);
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "filesystem '" << fs_name << "' not found";
      r = -ENOENT;
      goto out;
    }

    if (f) {
      f->open_object_section("mds_compat");
      fsp->get_mds_map().compat.dump(f.get());
      f->close_section();
      f->flush(ds);
    } else {
      ds << fsp->get_mds_map().compat;
    }
    r = 0;
  } else if (prefix == "mds compat show") {
      if (f) {
	f->open_object_section("mds_compat");
	fsmap.get_default_compat().dump(f.get());
	f->close_section();
	f->flush(ds);
      } else {
	ds << fsmap.get_default_compat();
      }
      r = 0;
  } else if (prefix == "fs get") {
    string fs_name;
    cmd_getval(cmdmap, "fs_name", fs_name);
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (fsp == nullptr) {
      ss << "filesystem '" << fs_name << "' not found";
      r = -ENOENT;
    } else {
      if (f != nullptr) {
        f->open_object_section("filesystem");
        fsp->dump(f.get());
        f->close_section();
        f->flush(ds);
        r = 0;
      } else {
        fsp->print(ds);
        r = 0;
      }
    }
  } else if (prefix == "fs ls") {
    if (f) {
      f->open_array_section("filesystems");
      for (const auto& [fscid, fs] : fsmap) {
        f->open_object_section("filesystem");
        {
          const MDSMap &mds_map = fs.get_mds_map();
          f->dump_string("name", mds_map.fs_name);
          /* Output both the names and IDs of pools, for use by
           * humans and machines respectively */
          f->dump_string("metadata_pool", mon.osdmon()->osdmap.get_pool_name(
                mds_map.metadata_pool));
          f->dump_int("metadata_pool_id", mds_map.metadata_pool);
          f->open_array_section("data_pool_ids");
          for (const auto &id : mds_map.data_pools) {
            f->dump_int("data_pool_id", id);
          }
          f->close_section();

          f->open_array_section("data_pools");
          for (const auto &id : mds_map.data_pools) {
            const auto &name = mon.osdmon()->osdmap.get_pool_name(id);
            f->dump_string("data_pool", name);
          }
          f->close_section();
        }
        f->close_section();
      }
      f->close_section();
      f->flush(ds);
    } else {
      for (const auto& [fscid, fs] : fsmap) {
        const MDSMap &mds_map = fs.get_mds_map();
        const string &md_pool_name = mon.osdmon()->osdmap.get_pool_name(
            mds_map.metadata_pool);
        
        ds << "name: " << mds_map.fs_name << ", metadata pool: "
           << md_pool_name << ", data pools: [";
        for (const auto &id : mds_map.data_pools) {
          const string &pool_name = mon.osdmon()->osdmap.get_pool_name(id);
          ds << pool_name << " ";
        }
        ds << "]" << std::endl;
      }

      if (fsmap.filesystem_count() == 0) {
        ds << "No filesystems enabled" << std::endl;
      }
    }
    r = 0;
  } else if (prefix == "fs feature ls") {
    if (f) {
      f->open_array_section("cephfs_features");
      for (size_t i = 0; i <= CEPHFS_FEATURE_MAX; ++i) {
	f->open_object_section("feature");
	f->dump_int("index", i);
	f->dump_string("name", cephfs_feature_name(i));
	f->close_section();
      }
      f->close_section();
      f->flush(ds);
    } else {
      for (size_t i = 0; i <= CEPHFS_FEATURE_MAX; ++i) {
        ds << i << " " << cephfs_feature_name(i) << std::endl;
      }
    }
    r = 0;
  } else if (prefix == "fs lsflags") {
    string fs_name;
    cmd_getval(cmdmap, "fs_name", fs_name);
    auto* fsp = fsmap.get_filesystem(fs_name);
    if (!fsp) {
      ss << "filesystem '" << fs_name << "' not found";
      r = -ENOENT;
    } else {
      auto& mds_map = fsp->get_mds_map();
      if (f) {
        mds_map.dump_flags_state(f.get());
        f->flush(ds);
      }
      else {
        mds_map.print_flags(ds);
      }
      r = 0;
    }
  }

out:
  // 返回码仍为初始哨兵时才把命令交给写路径尝试。
  if (r != -1) {
    rdata.append(ds);
    string rs;
    getline(ss, rs);
    // 已处理的查询直接带上本服务当前提交号应答。
    mon.reply_command(op, r, rs, rdata, get_last_committed());
    return true;
  } else
    return false;
}

// 从候选图移除指定实例，必要时同时隔离它在 OSD 上的访问。
bool MDSMonitor::fail_mds_gid(FSMap &fsmap, mds_gid_t gid)
{
  const auto& info = fsmap.get_info_gid(gid);
  dout(1) << "fail_mds_gid " << gid << " mds." << info.name << " role " << info.rank << dendl;

  // 调用方必须在移除前确认 OSD 服务可写，即使最终无需隔离。
  ceph_assert(mon.osdmon()->is_writeable());

  // 零表示本次未添加隔离记录，不能用它判断实例是否被移除。
  epoch_t blocklist_epoch = 0;
  // 仅隔离持有 rank 的非回放实例，普通备用和回放备用都跳过。
  if (info.rank >= 0 && info.state != MDSMap::STATE_STANDBY_REPLAY) {
    utime_t until = ceph_clock_now();
    // 配置值以秒计，叠加到当前实时时间得到失效时刻。
    until += g_conf().get_val<double>("mon_mds_blocklist_interval");
    // 地址写入 OSDMap 的待提交增量，返回该增量的 epoch。
    blocklist_epoch = mon.osdmon()->blocklist(info.addrs, until);
    /* do not delay when we are evicting an MDS */
    // 要求本服务尽快提案，缩短旧实例仍可能访问存储的窗口。
    force_immediate_propose();
  }

  // 按原状态撤销角色，把隔离版本传给子图的故障记录。
  fsmap.erase(gid, blocklist_epoch);
  // 停止本地心跳计时，避免下轮巡检重复驱逐。
  last_beacon.erase(gid);
  // 仅在缓存中有健康报告时登记相应持久化键的删除。
  if (pending_daemon_health.count(gid)) {
    pending_daemon_health.erase(gid);
    pending_daemon_health_rm.insert(gid);
  }

  // 调用方据此累计是否需要 OSDMap 提案。
  return blocklist_epoch != 0;
}

// 候选图的访问资格随 Monitor 的领导者身份变化。
bool MDSMonitor::is_leader() const {
  return mon.is_leader();
}

// 将命令中的角色、编号或名字解析成当前图内的进程编号。
mds_gid_t MDSMonitor::gid_from_arg(const FSMap &fsmap, const string &arg, ostream &ss)
{
  // Try parsing as a role
  mds_role_t role;
  ostringstream ignore_err;  // Don't spam 'ss' with parse_role errors
  // 优先按角色解释，暂存解析错误以免污染其他形式的成功回复。
  int r = fsmap.parse_role(arg, &role, ignore_err);
  if (r == 0) {
    // See if a GID is assigned to this role
    auto& fs = fsmap.get_filesystem(role.fscid);
    //ceph_assert(fs != nullptr);  // parse_role ensures it exists FIXME ???
    // 角色可解析仍须有在线持有者，否则继续尝试编号解析。
    if (fs.get_mds_map().is_up(role.rank)) {
      dout(10) << __func__ << ": validated rank/GID " << role
               << " as a rank" << dendl;
      return fs.get_mds_map().get_mds_info(role.rank).global_id;
    }
  }

  // Try parsing as a gid
  string err;
  // 严格按十进制读取，只有数值解析失败才改按名称查找。
  unsigned long long maybe_gid = strict_strtoll(arg.c_str(), 10, &err);
  if (!err.empty()) {
    // Not a role or a GID, try as a daemon name
    const MDSMap::mds_info_t *mds_info = fsmap.find_by_name(arg);
    // 找不到名称时写入原因并返回无实例标记。
    if (!mds_info) {
      ss << "MDS named '" << arg
	 << "' does not exist, or is not up";
      return MDS_GID_NONE;
    }
    dout(10) << __func__ << ": resolved MDS name '" << arg
             << "' to GID " << mds_info->global_id << dendl;
    return mds_info->global_id;
  } else {
    // Not a role, but parses as a an integer, might be a GID
    dout(10) << __func__ << ": treating MDS reference '" << arg
	     << "' as an integer " << maybe_gid << dendl;

    // 数字即使能解析也须在图内存在，失败后不再当作名称尝试。
    if (fsmap.gid_exists(mds_gid_t(maybe_gid))) {
      return mds_gid_t(maybe_gid);
    }
  }

  dout(1) << __func__ << ": rank/GID " << arg
	  << " not a existent rank or GID" << dendl;
  return MDS_GID_NONE;
}

// 在命令路径幂等移除目标，并为调用方保留被移除实例的身份。
int MDSMonitor::fail_mds(FSMap &fsmap, ostream &ss,
    const string &arg, MDSMap::mds_info_t *failed_info)
{
  ceph_assert(failed_info != nullptr);

  // 重新按传入的候选图定位目标，已不存在时按成功收尾。
  mds_gid_t gid = gid_from_arg(fsmap, arg, ss);
  if (gid == MDS_GID_NONE) {
    return 0;
  }
  // 暂时无法安排地址隔离，由外层登记可写重试。
  if (!mon.osdmon()->is_writeable()) {
    return -EAGAIN;
  }

  // Take a copy of the info before removing the MDS from the map,
  // so that the caller knows which mds (if any) they ended up removing.
  // 删除会使图内引用失效，先复制记录供成功日志使用。
  *failed_info = fsmap.get_info_gid(gid);

  // 将角色撤销和必要的地址隔离分别写入两份候选映射。
  fail_mds_gid(fsmap, gid);
  ss << "failed mds gid " << gid;
  ceph_assert(mon.osdmon()->is_writeable());
  // 命令实际移除实例后显式请求 OSD 服务提议。
  request_proposal(mon.osdmon());
  return 0;
}

// 让首个匹配的处理器修改候选图，并按结果选择回复时机。
bool MDSMonitor::prepare_command(MonOpRequestRef op)
{
  op->mark_mdsmon_event(__func__);
  auto m = op->get_req<MMonCommand>();
  int r = -EINVAL;
  stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  // 在写路径重新解析请求，格式错误直接回复且不触发提案。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return false;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);

  /* Refuse access if message not associated with a valid session */
  MonSession *session = op->get_session();
  // 重试到达时仍需有效会话才能执行写操作。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return false;
  }

  // 多条命令可共用候选图，匹配时也要看到本批次的变更。
  auto &pending = get_pending_fsmap_writeable();

  // 按加载顺序询问处理器，返回一表示接管，零表示继续查找。
  for (const auto &h : handlers) {
    r = h->can_handle(prefix, op, pending, cmdmap, ss);
    if (r == 1) {
      ; // pass, since we got the right handler.
    } else if (r == 0) {
      continue;
    } else {
      // 匹配检查已报错时直接走统一应答，不能再尝试其他处理器。
      goto out;
    }

    // 将同一候选图传给接管命令的处理器。
    r = h->handle(&mon, pending, op, cmdmap, ss);

    // 处理器已经安排重试，当前分派既不回复也不请求提案。
    if (r == -EAGAIN) {
      // message has been enqueued for retry; return.
      dout(4) << __func__ << " enqueue for retry by prepare_command" << dendl;
      return false;
    } else {
      if (r == 0) {
	// On successful updates, print the updated map
	print_map(pending);
      }
      // Successful or not, we're done: respond.
      goto out;
    }
  }

  // 所有外部处理器均未接管时才尝试内建命令。
  r = filesystem_command(pending, op, prefix, cmdmap, ss);
  if (r >= 0) {
    goto out;
  // 内建命令已登记可写回调，待重派时再决定结果。
  } else if (r == -EAGAIN) {
    // Do not reply, the message has been enqueued for retry
    dout(4) << __func__ << " enqueue for retry by filesystem_command" << dendl;
    return false;
  } else if (r != -ENOSYS) {
    goto out;
  }

  // 仅在未识别命令且没有更具体说明时补充通用错误。
  if (r == -ENOSYS && ss.str().empty()) {
    ss << "unrecognized command";
  }

out:
  dout(4) << __func__ << " done, r=" << r << dendl;
  /* Compose response */
  string rs = ss.str();

  // 非负结果即使没有实际改动也走延迟应答路径。
  if (r >= 0) {
    // success.. delay reply
    // 把下一版本交给命令回调，所有服务刷新后才确认，遇重试码重新分派，取消则结束。
    wait_for_commit(op, new Monitor::C_Command(mon, op, r, rs,
					      get_last_committed() + 1));
    return true;
  } else {
    // reply immediately
    // 确定失败时立即回复当前提交号，不等待下一版。
    mon.reply_command(op, r, rs, rdata, get_last_committed());
    return false;
  }
}

// 在内存健康报告中按实例和指标类型查找命令关心的风险。
bool MDSMonitor::has_health_warnings(const vector<mds_metric_t>& warnings, const mds_gid_t& gid)
{
  for (auto& [_gid, health] : pending_daemon_health) {
    // 未指定编号时遍历全部报告，否则只检查目标实例。
    if (gid != MDS_GID_NONE) {
      if (gid != mds_gid_t(_gid)) {
	continue;
      }
    }

    for (auto& metric : health.metrics) {
      // metric.type here is the type of health warning. We are only
      // looking for types of health warnings passed to this func member
      // through variable "warnings".
      // 只匹配指标类型，命中任意一种即可提前结束。
      auto it = std::find(warnings.begin(), warnings.end(), metric.type);
      if (it != warnings.end()) {
	return true;
      }
    }
  }

  return false;
}

// 将同一组告警条件应用于多个实例，空列表不会命中。
bool MDSMonitor::has_health_warnings(const vector<mds_metric_t>& warnings,
				     const std::vector<mds_gid_t>& gids)
{
  for (auto& gid : gids) {
    // 任一实例命中即返回，无需其余实例同时出现告警。
    if (has_health_warnings(warnings, gid)) {
      return true;
    }
  }
  return false;
}

// 判断缓存中是否有任何指标，此处不排除占位类型。
bool MDSMonitor::has_any_health_warning()
{
  return std::any_of(
    pending_daemon_health.begin(), pending_daemon_health.end(),
    [](auto& it) { return !it.second.metrics.empty() ? true : false; });
}

// 在候选图上执行内建角色管理命令，返回码决定外层是否提案。
int MDSMonitor::filesystem_command(
    FSMap &fsmap,
    MonOpRequestRef op,
    string const &prefix,
    const cmdmap_t& cmdmap,
    stringstream &ss)
{
  dout(4) << __func__ << " prefix='" << prefix << "'" << dendl;
  op->mark_mdsmon_event(__func__);
  int r = 0;
  string whostr;
  cmd_getval(cmdmap, "role", whostr);

  // 直接设置状态的命令按全局编号定位实例。
  if (prefix == "mds set_state") {
    mds_gid_t gid;
    // 编号或状态提取失败均返回参数错误，不写入候选图。
    if (!cmd_getval(cmdmap, "gid", gid)) {
      ss << "error parsing 'gid' value '"
         << cmd_vartype_stringify(cmdmap.at("gid")) << "'";
      return -EINVAL;
    }
    MDSMap::DaemonState state;
    if (!cmd_getval(cmdmap, "state", state)) {
      ss << "error parsing 'state' string value '"
         << cmd_vartype_stringify(cmdmap.at("state")) << "'";
      return -EINVAL;
    }
    // 限定在会话可见范围内查找，未命中时沿用初始返回值。
    if (fsmap.gid_exists(gid, op->get_session()->get_allowed_fs_names())) {
      // 此处直接写状态，不经过心跳的迁移表检查。
      fsmap.modify_daemon(gid, [state](auto& info) {
        info.state = state;
      });
      ss << "set mds gid " << gid << " to state " << state << " "
         << ceph_mds_state_name(state);
      return 0;
    }
  // 手动宣告失败前分别核实目标、权限和健康风险。
  } else if (prefix == "mds fail") {
    string who;
    cmd_getval(cmdmap, "role_or_gid", who);
    bool confirm = false;
    cmd_getval(cmdmap, "yes_i_really_mean_it", confirm);

    MDSMap::mds_info_t failed_info;
    // 按角色、编号或名称解析，目标已经消失时幂等返回成功。
    mds_gid_t gid = gid_from_arg(fsmap, who, ss);
    if (gid == MDS_GID_NONE) {
      ss << "MDS named '" << who << "' does not exist, is not up or you "
	 << "lack the permission to see.";
      return 0;
    }
    // 编号存在却不在允许范围内时返回参数错误。
    if(!fsmap.gid_exists(gid, op->get_session()->get_allowed_fs_names())) {
      ss << "MDS named '" << who << "' does not exist, is not up or you "
	 << "lack the permission to see.";
      return -EINVAL;
    }
    string_view fs_name = fsmap.fs_name_from_gid(gid);
    // 可见性不等于可写权限，缺少目标文件系统写权限时拒绝。
    if (!op->get_session()->fs_name_capable(fs_name, MON_CAP_W)) {
      ss << "Permission denied.";
      return -EPERM;
    }

    // 日志裁剪或缓存超限告警存在时，必须显式确认才能继续。
    if (!confirm &&
        has_health_warnings({MDS_HEALTH_TRIM, MDS_HEALTH_CACHE_OVERSIZED}, gid)) {
      ss << errmsg_for_unhealthy_mds;
      return -EPERM;
    }

    // 保留移除前的实例信息，以区分真正驱逐和重复请求。
    r = fail_mds(fsmap, ss, who, &failed_info);
    if (r < 0 && r == -EAGAIN) {
      // 等 OSD 服务可写再重派命令，外层收到重试码后不应答。
      mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
      return -EAGAIN; // don't propose yet; wait for message to be retried
    } else if (r == 0) {
      // Only log if we really did something (not when was already gone)
      // 只有确实移除过实例才记录操作者。
      if (failed_info.global_id != MDS_GID_NONE) {
        mon.clog->info() << failed_info.human_name() << " marked failed by "
                          << op->get_session()->entity_name;
      }
    }
  // 按编号直接删除时不走故障隔离流程。
  } else if (prefix == "mds rm") {
    mds_gid_t gid;
    // 无法提取目标编号时在查图前返回参数错误。
    if (!cmd_getval(cmdmap, "gid", gid)) {
      ss << "error parsing 'gid' value '"
         << cmd_vartype_stringify(cmdmap.at("gid")) << "'";
      return -EINVAL;
    }
    // 对会话不可见或已不存在的实例按已删除处理。
    if (!fsmap.gid_exists(gid, op->get_session()->get_allowed_fs_names())) {
      ss << "mds gid " << gid << " does not exist";
      return 0;
    }
    string_view fs_name = fsmap.fs_name_from_gid(gid);
    // 找到目标后还需确认所属文件系统允许写入。
    if (!op->get_session()->fs_name_capable(fs_name, MON_CAP_W)) {
      ss << "Permission denied.";
      return -EPERM;
    }
    const auto &info = fsmap.get_info_gid(gid);
    MDSMap::DaemonState state = info.state;
    // 此处按状态数值是否为正拒绝删除，范围不限于 ACTIVE。
    if (state > 0) {
    ss << "cannot remove active mds." << info.name
	<< " rank " << info.rank;
    return -EBUSY;
    } else {
    // 允许直接移除的状态不附带新的 OSD 隔离版本。
    fsmap.erase(gid, {});
    ss << "removed mds gid " << gid;
    return 0;
    }
  } else if (prefix == "mds rmfailed") {
    bool confirm = false;
    cmd_getval(cmdmap, "yes_i_really_mean_it", confirm);
    // 清除失败记录会影响后续自动接管，缺少明确确认时拒绝。
    if (!confirm) {
         ss << "WARNING: this can make your filesystem inaccessible! "
               "Add --yes-i-really-mean-it if you are sure you wish to continue.";
         return -EPERM;
    }
    
    string role_str;
    cmd_getval(cmdmap, "role", role_str);
    mds_role_t role;
    const auto fs_names = op->get_session()->get_allowed_fs_names();
    // 按会话可见范围解析文件系统和 rank，失败统一报参数错误。
    int r = fsmap.parse_role(role_str, &role, ss, fs_names);
    if (r < 0) {
      ss << "invalid role '" << role_str << "'";
      return -EINVAL;
    }
    string_view fs_name = fsmap.get_filesystem(role.fscid).get_mds_map().get_fs_name();
    // 修改失败集合前再检查目标文件系统的写权限。
    if (!op->get_session()->fs_name_capable(fs_name, MON_CAP_W)) {
      ss << "Permission denied.";
      return -EPERM;
    }

    // 经子图修改接口推进版本，使订阅者能看到失败集合变化。
    fsmap.modify_filesystem(
        role.fscid,
        [role](auto&& fs)
    {
      // 只删除失败标记，不为该 rank 指派新实例。
      fs.get_mds_map().failed.erase(role.rank);
    });

    ss << "removed failed mds." << role;
    return 0;
    /* TODO: convert to fs commands to update defaults */
  } else if (prefix == "mds compat rm_compat") {
    int64_t f;
    // 兼容特性编号必须能从命令参数中提取。
    if (!cmd_getval(cmdmap, "feature", f)) {
      ss << "error parsing feature value '"
         << cmd_vartype_stringify(cmdmap.at("feature")) << "'";
      return -EINVAL;
    }
    // 操作全局默认兼容集，特性已不存在也按成功处理。
    auto& default_compat = fsmap.get_default_compat();
    if (default_compat.compat.contains(f)) {
      ss << "removing compat feature " << f;
      default_compat.compat.remove(f);
    } else {
      ss << "compat feature " << f << " not present in " << default_compat;
    }
    r = 0;
  } else if (prefix == "mds compat rm_incompat") {
    int64_t f;
    // 缺失不兼容特性编号时不能执行删除。
    if (!cmd_getval(cmdmap, "feature", f)) {
      ss << "error parsing feature value '"
         << cmd_vartype_stringify(cmdmap.at("feature")) << "'";
      return -EINVAL;
    }
    auto& default_compat = fsmap.get_default_compat();
    // 仅从默认集的不兼容项中移除指定编号，重复删除仍成功。
    if (default_compat.incompat.contains(f)) {
      ss << "removing incompat feature " << f;
      default_compat.incompat.remove(f);
    } else {
      ss << "incompat feature " << f << " not present in " << default_compat;
    }
    r = 0;
  } else if (prefix == "mds repaired") {
    string role_str;
    cmd_getval(cmdmap, "role", role_str);
    mds_role_t role;
    const auto fs_names = op->get_session()->get_allowed_fs_names();
    // 在允许范围内解析待恢复角色，保留解析器返回的错误码。
    r = fsmap.parse_role(role_str, &role, ss, fs_names);
    if (r < 0) {
      return r;
    }
    string_view fs_name = fsmap.get_filesystem(role.fscid).get_mds_map().get_fs_name();
    // 只有获得文件系统写权限才能解除损坏标记。
    if (!op->get_session()->fs_name_capable(fs_name, MON_CAP_W)) {
      ss << "Permission denied.";
      return -EPERM;
    }

    // 将已损坏的 rank 转回失败集合，等待备用接管，重复修复无改动。
    bool modified = fsmap.undamaged(role.fscid, role.rank);
    if (modified) {
      ss << "repaired: restoring rank " << role;
    } else {
      ss << "nothing to do: rank is not damaged";
    }

    r = 0;
  } else if (prefix == "mds freeze") {
    string who;
    cmd_getval(cmdmap, "role_or_gid", who);
    // 冻结需要定位到具体实例，找不到时返回参数错误。
    mds_gid_t gid = gid_from_arg(fsmap, who, ss);
    if (gid == MDS_GID_NONE) {
      return -EINVAL;
    }

    string_view fs_name = fsmap.fs_name_from_gid(gid);
    // 修改实例冻结标志需要所属文件系统的写权限。
    if (!op->get_session()->fs_name_capable(fs_name, MON_CAP_W)) {
      ss << "Permission denied.";
      return -EPERM;
    }

    bool freeze = false;
    {
      string str;
      cmd_getval(cmdmap, "val", str);
      // 解析失败时返回原错误，不能把无效输入当作解冻。
      if ((r = parse_bool(str, &freeze, ss)) != 0) {
        return r;
      }
    }

    // 根据布尔值设置或清除冻结标志，供自动替换路径检查。
    auto f = [freeze,gid,&ss](auto& info) {
      if (freeze) {
        ss << "freezing mds." << gid;
        info.freeze();
      } else {
        ss << "unfreezing mds." << gid;
        info.unfreeze();
      }
    };
    // 通过实例修改接口更新其所属视图的版本。
    fsmap.modify_daemon(gid, f);
    r = 0;
  } else {
    // 交给外层生成未识别命令的回复。
    return -ENOSYS;
  }

  return r;
}

// 新版装入后扫描全局订阅及当前各文件系统的定向订阅。
void MDSMonitor::check_subs()
{
  // Subscriptions may be to "mdsmap" (MDS and legacy clients),
  // "mdsmap.<namespace>", or to "fsmap" for the full state of all
  // filesystems.  Build a list of all the types we service
  // subscriptions for.

  // 固定主题分别对应完整图、客户端目录和未指定编号的子图请求。
  vector<string> types = {
    "fsmap",
    "fsmap.user",
    "mdsmap",
  };

  // 按已提交的文件系统编号补齐主题，不枚举已删除的文件系统。
  for (const auto& [fscid, fs] : get_fsmap()) {
    CachedStackStringStream cos;
    *cos << "mdsmap." << fscid;
    types.push_back(string(cos->strv()));
  }

  // 按主题查会话订阅表，没有订阅者时跳过整个主题。
  for (const auto &type : types) {
    // 普通消息分派持有 Monitor 主锁，此处直接访问会话表，不另取登记订阅时的 session_map_lock。
    auto& subs = mon.session_map.subs;
    auto subs_it = subs.find(type);
    if (subs_it == subs.end())
      continue;
    auto sub_it = subs_it->second->begin();
    // 每次只处理一个订阅，发送一次性结果时会同步摘除当前项。
    while (!sub_it.end()) {
      auto sub = *sub_it;
      // 调用前先移动迭代器，返回后不能再解引用刚处理的订阅。
      ++sub_it; // N.B. check_sub may remove sub!
      check_sub(sub);
    }
  }
}


// 新登记和版本刷新共用此入口，按权限和所请求的起始版本选择消息。
void MDSMonitor::check_sub(Subscription *sub)
{
  dout(20) << __func__ << ": " << sub->type << dendl;

  // to use const qualifier filter fsmap beforehand
  // 复制已提交图后按会话允许的文件系统名过滤，保留共享原图。
  FSMap _fsmap_copy = get_fsmap();
  // 登记时已检查 MDS 读权限，允许名称列表为空时 filter 不再限制文件系统。
  _fsmap_copy.filter(sub->session->get_allowed_fs_names());
  const auto& fsmap = _fsmap_copy;
  // next 是可接受的最小版本，全局版本还未达到时保留订阅等待。
  if (sub->next > fsmap.get_epoch()) {
    return;
  }

  // 完整图订阅直接发送经过权限过滤的当前快照。
  if (sub->type == "fsmap") {
    sub->session->con->send_message(new MFSMap(mon.monmap->fsid, fsmap));
    // 消息交给连接后即可移除一次性订阅，此处不等待对端确认。
    if (sub->onetime) {
      mon.session_map.remove_sub(sub);
    } else {
      // 持续订阅从已发送的全局版本加一开始，允许跳过中间版本。
      sub->next = fsmap.get_epoch() + 1;
    }
  // 客户端目录只携带全局版本、默认文件系统编号和名称索引。
  } else if (sub->type == "fsmap.user") {
    FSMapUser fsmap_u;
    fsmap_u.epoch = fsmap.get_epoch();
    fsmap_u.legacy_client_fscid = fsmap.get_legacy_client_fscid();
    // 只为过滤后仍可见的文件系统建立编号到名称的对应关系。
    for (const auto& [fscid, fs] : fsmap) {
      FSMapUser::fs_info_t& fs_info = fsmap_u.filesystems[fscid];
      fs_info.cid = fscid;
      fs_info.name = fs.get_mds_map().fs_name;
    }
    // 将精简图交给会话连接，客户端据此解析挂载目标。
    sub->session->con->send_message(new MFSMapUser(mon.monmap->fsid, fsmap_u));
    // 单次目录查询发送即移除，续订仍按全局版本推进。
    if (sub->onetime) {
      mon.session_map.remove_sub(sub);
    } else {
      sub->next = fsmap.get_epoch() + 1;
    }
  } else if (sub->type.compare(0, 6, "mdsmap") == 0) {
    // MDS 按会话地址确定归属，客户端按主题后缀或默认配置选图。
    const bool is_mds = sub->session->name.is_mds();
    mds_gid_t mds_gid = MDS_GID_NONE;
    fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;
    if (is_mds) {
      // What (if any) namespace are you assigned to?
      // 遍历可见实例记录，用完整地址向量匹配会话来源。
      auto mds_info = fsmap.get_mds_info();
      for (const auto &p : mds_info) {
        if (p.second.addrs == sub->session->addrs) {
          mds_gid = p.first;
          // 匹配到普通备用实例时仍可能没有所属文件系统。
          fscid = fsmap.fscid_from_gid(mds_gid);
        }
      }
    } else {
      // You're a client.  Did you request a particular
      // namespace?
      // 定向订阅的后缀是十进制文件系统编号，不能直接填写名称。
      if (sub->type.compare(0, 7, "mdsmap.") == 0) {
        auto namespace_id_str = sub->type.substr(string("mdsmap.").size());
        dout(10) << __func__ << ": namespace_id " << namespace_id_str << dendl;
        string err;
        fscid = strict_strtoll(namespace_id_str.c_str(), 10, &err);
        // 无法解析后缀时不发送，也不推进订阅游标。
        if (!err.empty()) {
          // Client asked for a non-existent namespace, send them nothing
          dout(1) << "Invalid client subscription '" << sub->type
                  << "'" << dendl;
          return;
        }
      } else {
        // Unqualified request for "mdsmap": give it the one marked
        // for use by legacy clients.
        // 旧客户端未指定编号时只查配置的默认文件系统。
        auto legacy_client_fscid = fsmap.get_legacy_client_fscid();
        if (legacy_client_fscid != FS_CLUSTER_ID_NONE) {
          fscid = legacy_client_fscid;
        } else {
          // 未配置默认目标时不随意选择其他文件系统。
          dout(1) << "Client subscribed for legacy filesystem but "
                     "none is configured" << dendl;
          return;
        }
      }
      // 请求的文件系统不存在或已被权限过滤时保持原订阅位置。
      if (!fsmap.filesystem_exists(fscid)) {
        // Client asked for a non-existent namespace, send them nothing
        // TODO: something more graceful for when a client has a filesystem
        // mounted, and the fileysstem is deleted.  Add a "shut down you fool"
        // flag to MMDSMap?
        dout(1) << "Client subscribed to non-existent namespace '" <<
                fscid << "'" << dendl;
        return;
      }
    }
    dout(10) << __func__ << ": is_mds=" << is_mds << ", fscid=" << fscid << dendl;

    // Work out the effective latest epoch
    const MDSMap *mds_map = nullptr;
    MDSMap null_map = MDSMap::create_null_mdsmap();
    // 没有归属的分支只允许 MDS 进入，客户端已在上方返回。
    if (fscid == FS_CLUSTER_ID_NONE) {
      // For a client, we should have already dropped out
      ceph_assert(is_mds);

      auto& standby_daemons = fsmap.get_standby_daemons();
      // 在备用表按全局编号查找，区分已登记备用与未知进程。
      auto it = standby_daemons.find(mds_gid);
      if (it != standby_daemons.end()) {
        // For an MDS, we need to feed it an MDSMap with its own state in
        // 为普通备用构造只含自身记录的图，沿用它独立的版本。
        null_map.mds_info[mds_gid] = it->second;
        null_map.epoch = fsmap.get_standby_epochs().at(mds_gid);
      } else {
        // 无匹配记录时空图使用全局版本，让进程获知自己已不在图内。
        null_map.epoch = fsmap.get_epoch();
      }
      mds_map = &null_map;
    } else {
      // Check the effective epoch 
      // 有归属时选择该文件系统的子图，版本可能落后于全局版本。
      mds_map = &fsmap.get_filesystem(fscid).get_mds_map();
    }

    ceph_assert(mds_map != nullptr);
    dout(10) << __func__ << " selected MDS map epoch " <<
      mds_map->epoch << " for namespace " << fscid << " for subscriber "
      << sub->session->name << " who wants epoch " << sub->next << dendl;

    // 再按实际要发送的图检查一次，其他文件系统的变化不足以触发推送。
    if (sub->next > mds_map->epoch) {
      return;
    }
    // 发送所选版本的完整 MDSMap，无需逐版回放。
    auto msg = make_message<MMDSMap>(mon.monmap->fsid, *mds_map);

    sub->session->con->send_message(msg.detach());
    // 一次性订阅发出即删除，后续不能再使用该指针。
    if (sub->onetime) {
      mon.session_map.remove_sub(sub);
    } else {
      // 持续订阅按所发子图版本推进，不能用更大的全局版本代替。
      sub->next = mds_map->get_epoch() + 1;
    }
  }
}


// 将启动心跳携带的实例系统信息并入下一次 Paxos 事务。
void MDSMonitor::update_metadata(mds_gid_t gid,
				 const map<string, string>& metadata)
{
  dout(20) << __func__ <<  ": mds." << gid << ": " << metadata << dendl;
  // 空上报不覆盖已有记录，也不触发快照重写。
  if (metadata.empty()) {
    dout(5) << __func__ << ": mds." << gid << ": no metadata!" << dendl;
    return;
  }
  // 仅替换该实例的字段集合，保留其他实例的缓存。
  pending_metadata[gid] = metadata;

  // 复用当前待提交事务，使元数据和登记该进程的图一起提交。
  MonitorDBStore::TransactionRef t = paxos.get_pending_transaction();
  bufferlist bl;
  // 所有实例合编码为一个值，后续清理也必须重写整表。
  encode(pending_metadata, bl);
  t->put(MDS_METADATA_PREFIX, "last_metadata", bl);
}

// 编码候选图时删除已不在其中的实例元数据。
void MDSMonitor::remove_from_metadata(const FSMap &fsmap, MonitorDBStore::TransactionRef t)
{
  bool update = false;
  // 遍历元数据表而非现存角色，才能发现已经退出的编号。
  for (auto it = pending_metadata.begin(); it != pending_metadata.end(); ) {
    if (!fsmap.gid_exists(it->first)) {
      // 使用删除返回的下一位置继续扫描，避免跳过相邻失效项。
      it = pending_metadata.erase(it);
      update = true;
    } else {
      ++it;
    }
  }
  // 无删除时保留之前的快照写入，不追加重复操作。
  if (!update)
    return;
  bufferlist bl;
  // 将清理后的整表写回同一键，覆盖本批次较早的快照。
  encode(pending_metadata, bl);
  t->put(MDS_METADATA_PREFIX, "last_metadata", bl);
}

// 从 Monitor 存储装入最近一次提交的实例系统信息。
int MDSMonitor::load_metadata(map<mds_gid_t, Metadata>& m)
{
  bufferlist bl;
  int r = mon.store->get(MDS_METADATA_PREFIX, "last_metadata", bl);
  // 读取失败原样返回错误，不对空缓冲区解码。
  if (r) {
    dout(5) << "Unable to load 'last_metadata'" << dendl;
    return r;
  }

  auto it = bl.cbegin();
  // 读到快照后一次恢复所有实例的字段表。
  ceph::decode(m, it);
  return 0;
}

void MDSMonitor::count_metadata(const string &field, map<string,int> *out)
{
  map<mds_gid_t,Metadata> meta;
  load_metadata(meta);
  for (auto& p : meta) {
    auto q = p.second.find(field);
    if (q == p.second.end()) {
      (*out)["unknown"]++;
    } else {
      (*out)[q->second]++;
    }
  }
}

void MDSMonitor::count_metadata(const string &field, Formatter *f)
{
  map<string,int> by_val;
  count_metadata(field, &by_val);
  f->open_object_section(field.c_str());
  for (auto& p : by_val) {
    f->dump_int(p.first.c_str(), p.second);
  }
  f->close_section();
}

void MDSMonitor::get_versions(map<string, list<string> > &versions)
{
  map<mds_gid_t,Metadata> meta;
  load_metadata(meta);
  const auto &fsmap = get_fsmap();
  map<mds_gid_t, mds_info_t> map = fsmap.get_mds_info();
  dout(10) << __func__ << " mds meta=" << meta << dendl;
  for (auto& p : meta) {
    auto q = p.second.find("ceph_version_short");
    if (q == p.second.end()) continue;
    versions[q->second].push_back(string("mds.") + map[p.first].name);
  }
}

int MDSMonitor::dump_metadata(const FSMap& fsmap, const string &who,
    Formatter *f, ostream& err)
{
  ceph_assert(f);

  mds_gid_t gid = gid_from_arg(fsmap, who, err);
  if (gid == MDS_GID_NONE) {
    return -EINVAL;
  }

  map<mds_gid_t, Metadata> metadata;
  if (int r = load_metadata(metadata)) {
    err << "Unable to load 'last_metadata'";
    return r;
  }

  if (!metadata.count(gid)) {
    return -ENOENT;
  }
  const Metadata& m = metadata[gid];
  for (Metadata::const_iterator p = m.begin(); p != m.end(); ++p) {
    f->dump_string(p->first.c_str(), p->second);
  }
  return 0;
}

int MDSMonitor::print_nodes(Formatter *f)
{
  ceph_assert(f);

  const auto &fsmap = get_fsmap();

  map<mds_gid_t, Metadata> metadata;
  if (int r = load_metadata(metadata)) {
    return r;
  }

  map<string, list<string> > mdses; // hostname => mds
  for (const auto &p : metadata) {
    const mds_gid_t& gid = p.first;
    const Metadata& m = p.second;
    Metadata::const_iterator hostname = m.find("hostname");
    if (hostname == m.end()) {
      // not likely though
      continue;
    }
    if (!fsmap.gid_exists(gid)) {
      dout(5) << __func__ << ": GID " << gid << " not existent" << dendl;
      continue;
    }
    const MDSMap::mds_info_t& mds_info = fsmap.get_info_gid(gid);
    mdses[hostname->second].push_back(mds_info.name);
  }

  dump_services(f, mdses, "mds");
  return 0;
}

/**
 * If a cluster is undersized (with respect to max_mds), then
 * attempt to find daemons to grow it. If the cluster is oversized
 * (with respect to max_mds) then shrink it by stopping its highest rank.
 */
// 每轮按目标规模尝试扩充或停止一个 rank。
bool MDSMonitor::maybe_resize_cluster(FSMap &fsmap, const Filesystem& fs)
{
  auto fscid = fs.get_fscid();
  auto& mds_map = fs.get_mds_map();

  // 将当前在编 rank 数与配置目标比较，不能用进程总数代替。
  int in = mds_map.get_num_in_mds();
  int max = mds_map.get_max_mds();

  dout(20) << __func__ << " in " << in << " max " << max << dendl;

  /* Check that both the current epoch mds_map is resizeable as well as the
   * current batch of changes in pending. This is important if an MDS is
   * becoming active in the next epoch.
   */
  // 已提交图必须已有该文件系统，且两版均无降级或进行中的扩缩容。
  if (!get_fsmap().filesystem_exists(fscid) ||
      !get_fsmap().get_filesystem(fscid).get_mds_map().is_resizeable() ||
      !mds_map.is_resizeable()) {
    dout(5) << __func__ << " mds_map is not currently resizeable" << dendl;
    return false;
  }

  // 只有低于目标且允许加入时才为新角色挑选进程。
  if (in < max && !mds_map.test_flag(CEPH_MDSMAP_NOT_JOINABLE)) {
    mds_rank_t mds = mds_rank_t(0);
    // 从零开始跳过已有角色，优先填补最小的空缺编号。
    while (mds_map.is_in(mds)) {
      mds++;
    }
    // 按文件系统及目标 rank 查找合适的备用，无人可用则下轮再试。
    auto info = fsmap.find_replacement_for({fscid, mds});
    if (!info) {
      return false;
    }

    dout(1) << "assigned standby " << info->addrs
            << " as mds." << mds << dendl;
    mon.clog->info() << info->human_name() << " assigned to "
                         "filesystem " << mds_map.fs_name << " as rank "
                      << mds << " (now has " << mds_map.get_num_in_mds() + 1
                      << " ranks)";
    // 把选中实例提升到目标角色，实际进入活跃状态还要等待心跳。
    fsmap.promote(info->global_id, fscid, mds);
    return true;
  } else if (in > max) {
    // 缩容从编号为当前数量减一的角色开始。
    mds_rank_t target = in - 1;
    const auto &info = mds_map.get_info(target);
    // 只有活跃实例才能开始正常停止，其他状态本轮不改。
    if (mds_map.is_active(target)) {
      dout(1) << "stopping " << target << dendl;
      mon.clog->info() << "stopping " << info.human_name();
      auto f = [](auto& info) {
        // 先发布停止中状态，收到 STOPPED 心跳后才从在编集合移除。
        info.state = MDSMap::STATE_STOPPING;
      };
      // 通过实例修改接口同步推进所属 MDSMap 的版本。
      fsmap.modify_daemon(info.global_id, f);
      return true;
    } else {
      dout(20) << "skipping stop of " << target << dendl;
      return false;
    }
  }

  // 规模已合适或扩容被禁止时不要求为此提案。
  return false;
}


// 尝试移除备用或替换角色持有者，返回值表示本次是否改变了图。
/**
 * Fail a daemon and replace it with a suitable standby.
 */
bool MDSMonitor::drop_mds(FSMap &fsmap, mds_gid_t gid, const mds_info_t* rep_info, bool *osd_propose)
{
  // 调用方提供跨多个实例累积的 OSDMap 提案标志。
  ceph_assert(osd_propose != nullptr);

  // 删除旧记录前保存归属、角色及状态，供接管操作使用。
  const auto fscid = fsmap.fscid_from_gid(gid);
  const auto& info = fsmap.get_info_gid(gid);
  const auto rank = info.rank;
  const auto state = info.state;

  // 冻结实例在此路径保留原位，即使已被标记为迟滞。
  if (info.is_frozen()) {
    return false;
  // 两种备用都可直接移除，无需先为它们找到替代者。
  } else if (state == MDSMap::STATE_STANDBY_REPLAY ||
             state == MDSMap::STATE_STANDBY) {
    dout(1)  << " failing and removing standby " << gid << " " << info.addrs
	     << " mds." << rank
	     << "." << info.inc << " " << ceph_mds_state_name(state)
	     << dendl;
    // 累计隔离需求，不能用本次返回值覆盖之前的请求。
    *osd_propose |= fail_mds_gid(fsmap, gid);
    return true;
  // 非备用必须有有效角色和可接管实例，否则只保留原状态。
  } else if (rank >= 0 && rep_info) {
    auto& fs = fsmap.get_filesystem(fscid);
    // 文件系统禁止加入时不执行角色交替。
    if (fs.get_mds_map().test_flag(CEPH_MDSMAP_NOT_JOINABLE)) {
      return false;
    }
    // are we in?
    // and is there a non-laggy standby that can take over for us?
    dout(1)  << " replacing " << gid << " " << info.addrs
	     << " mds." << rank << "." << info.inc
	     << " " << ceph_mds_state_name(state)
	     << " with " << rep_info->global_id << "/" << rep_info->name << " " << rep_info->addrs
	     << dendl;

    mon.clog->warn() << "Replacing " << info.human_name()
                      << " as rank " << rank
                      << " with standby " << rep_info->human_name();

    // Remove the old one
    // 先撤销旧实例并记录必要的隔离版本，释放原角色。
    *osd_propose |= fail_mds_gid(fsmap, gid);

    // Promote the replacement
    // 再把同一文件系统的原 rank 交给选中的替代者。
    fsmap.promote(rep_info->global_id, fscid, rank);

    return true;
  }
  return false;
}

// 按心跳时效和文件系统偏好决定哪些实例需要标记、移除或替换。
bool MDSMonitor::check_health(FSMap& fsmap, bool* propose_osdmap)
{
  bool do_propose = false;
  // 本轮用同一个单调时间点衡量所有实例的静默时长。
  const auto now = mono_clock::now();
  // 先确定能否修改隔离列表，这不影响单独标记迟滞。
  const bool osdmap_writeable = mon.osdmon()->is_writeable();
  // 宽限期与正常上报间隔均以秒计。
  const auto mds_beacon_grace = g_conf().get_val<double>("mds_beacon_grace");
  const auto mds_beacon_interval = g_conf().get_val<double>("mds_beacon_interval");

  // 首次检查没有上轮时间，用本轮时刻建立基准。
  if (mono_clock::is_zero(last_tick)) {
    last_tick = now;
  }

  {
    auto since_last = std::chrono::duration<double>(now-last_tick);

    // 巡检间隔超过宽限期减去一次心跳间隔时，先排除本地停顿的影响。
    if (since_last.count() > (mds_beacon_grace-mds_beacon_interval)) {
      // This case handles either local slowness (calls being delayed
      // for whatever reason) or cluster election slowness (a long gap
      // between calls while an election happened)
      dout(1) << __func__ << ": resetting beacon timeouts due to mon delay "
              "(slow election?) of " << since_last.count() << " seconds" << dendl;
      // 统一重置计时起点，保留各实例此前记录的序号。
      for (auto& p : last_beacon) {
        p.second.stamp = now;
      }
    }
  }

  // make sure last_beacon is fully populated
  // 为图内尚未跟踪的实例补上当前时间和零序号，已有记录不覆盖。
  for ([[maybe_unused]] const auto& [gid, fscid] : fsmap.get_mds_roles()) {
    last_beacon.emplace(std::piecewise_construct,
        std::forward_as_tuple(gid),
        std::forward_as_tuple(now, 0));
  }

  // We will only take decisive action (replacing/removing a daemon)
  // if we have some indication that some other daemon(s) are successfully
  // getting beacons through recently.
  mono_time latest_beacon = mono_clock::zero();
  // 从整张本地计时表取最近时间，刚补齐或重置的记录也参与计算。
  for (const auto& p : last_beacon) {
    latest_beacon = std::max(p.second.stamp, latest_beacon);
  }
  auto since = std::chrono::duration<double>(now-latest_beacon);
  // 最近记录距今须小于上报间隔与半个宽限期中的较大值才考虑移除。
  const bool may_replace = since.count() <
      std::max(g_conf()->mds_beacon_interval, g_conf()->mds_beacon_grace * 0.5);

  // check beacon timestamps
  // 先收集编号再执行移除，避免驱逐时改动正在遍历的心跳表。
  vector<mds_gid_t> to_remove;
  const bool mon_down = mon.is_mon_down();
  const auto mds_beacon_mon_down_grace =
      g_conf().get_val<std::chrono::seconds>("mds_beacon_mon_down_grace");
  // 用当前法定人数集合已维持的秒数判断是否处于额外宽限期。
  const auto quorum_age = std::chrono::seconds(mon.quorum_age());
  const bool new_quorum = quorum_age < mds_beacon_mon_down_grace;
  // 逐个比较实例静默时长，同时清除旧图遗留的计时记录。
  for (auto it = last_beacon.begin(); it != last_beacon.end(); ) {
    auto& [gid, beacon_info] = *it;
    auto since_last = std::chrono::duration<double>(now-beacon_info.stamp);

    // 候选图已无此编号时不再读取实例信息或尝试替换。
    if (!fsmap.gid_exists(gid)) {
      // gid no longer exists, remove from tracked beacons
      it = last_beacon.erase(it);
      continue;
    }

    // 达到普通宽限期才进入超时判断，恰好相等也算超时。
    if (since_last.count() >= g_conf()->mds_beacon_grace) {
      auto& info = fsmap.get_info_gid(gid);
      dout(1) << "no beacon from mds." << info.rank << "." << info.inc
              << " (gid: " << gid << " addr: " << info.addrs
              << " state: " << ceph_mds_state_name(info.state) << ")"
              << " since " << since_last.count() << dendl;
      // 有监视器掉线或刚形成新法定人数时，额外宽限期内连迟滞标记也推迟。
      if ((mon_down || new_quorum) && since_last < mds_beacon_mon_down_grace) {
        /* The MDS may be sending beacons to a monitor not yet in quorum or
         * temporarily partitioned. Hold off on removal for a little longer...
         */
        dout(10) << "deferring removal for mds_beacon_mon_down_grace during MON_DOWN" << dendl;
        ++it;
        continue;
      }
      // If the OSDMap is writeable, we can blocklist things, so we can
      // try failing any laggy MDS daemons.  Consider each one for failure.
      // 首次超时才写入迟滞起点，重复检查不覆盖原时间。
      if (!info.laggy()) {
        dout(1)  << " marking " << gid << " " << info.addrs
	         << " mds." << info.rank << "." << info.inc
	         << " " << ceph_mds_state_name(info.state)
	         << " laggy" << dendl;
        fsmap.modify_daemon(info.global_id, [](auto& info) {
            // 图内记录可跨节点解释的实时时间，本地超时计算仍用单调时钟。
            info.laggy_since = ceph_clock_now();
        });
        // 即使找不到接管者，也要提议新写入的迟滞标志。
        do_propose = true;
      }
      // 只有能写隔离列表且存在足够近期的计时记录时才排队尝试驱逐。
      if (osdmap_writeable && may_replace) {
        to_remove.push_back(gid); // drop_mds may invalidate iterator
      }
    }

    ++it;
  }

  // 完成整轮迟滞标记后再选接管者，逐次使用更新后的候选图。
  for (const auto& gid : to_remove) {
    // 复制旧记录供删除后的日志使用，不能继续引用已移除的图内对象。
    auto info = fsmap.get_info_gid(gid);
    const mds_info_t* rep_info = nullptr;
    // 有 rank 才按角色查替代者，普通备用可直接交给移除逻辑。
    if (info.rank >= 0) {
      auto fscid = fsmap.fscid_from_gid(gid);
      rep_info = fsmap.find_replacement_for({fscid, info.rank});
    }
    // 冻结、禁止加入或缺少必要替代者都可能使移除不生效。
    bool dropped = drop_mds(fsmap, gid, rep_info, propose_osdmap);
    // 实际发生移除或替换时才为该操作追加提案需求。
    if (dropped) {
      mon.clog->info() << "MDS " << info.human_name()
                        << " is removed because it is dead or otherwise unavailable.";
      do_propose = true;
    }
  }

  // 调整偏好也可能隔离旧持有者，因此要求 OSDMap 可写。
  if (osdmap_writeable) {
    for (auto& [fscid, fs] : std::as_const(fsmap)) {
      // 只在允许加入且状态稳定的文件系统中尝试偏好调整。
      if (!fs.get_mds_map().test_flag(CEPH_MDSMAP_NOT_JOINABLE) &&
          fs.get_mds_map().is_resizeable()) {
        // Check if a rank or standby-replay should be replaced with a stronger
        // affinity standby. This looks at ranks and standby-replay:
        // 同时检查活跃持有者和回放备用，每个文件系统最多尝试一次替换。
        for (const auto& [gid, info] : fs.get_mds_map().get_mds_info()) {
          const auto join_fscid = info.join_fscid;
          // 已明确偏好当前文件系统的实例无需让位。
          if (join_fscid == fscid)
            continue;
          const auto rank = info.rank;
          const auto state = info.state;
          const mds_info_t* rep_info = nullptr;
          // 替换回放备用时用持有者地址作为选取备用的避让条件。
          if (state == MDSMap::STATE_STANDBY_REPLAY) {
            auto avoid_addrs = get_rank_addrs(fs, rank);
            rep_info = fsmap.get_available_standby(fs, avoid_addrs);
          } else if (state == MDSMap::STATE_ACTIVE) {
            // 替换活跃实例时优先考虑已跟随该 rank 的回放备用。
            rep_info = fsmap.find_replacement_for({fscid, rank});
          } else {
            /* N.B. !is_degraded() */
            // 此处依赖可调整规模的子图只包含预期状态。
            ceph_abort_msg("invalid state in MDSMap");
          }
          // 当前角色找不到候选者就结束本文件系统的偏好扫描。
          if (!rep_info) {
            break;
          }
          bool better_affinity = false;
          // 原实例无偏好时，只有明确偏好当前文件系统才更优。
          if (join_fscid == FS_CLUSTER_ID_NONE) {
            better_affinity = (rep_info->join_fscid == fscid);
          } else {
            // 原实例偏好别处时，无偏好或偏好本文件系统都可胜出。
            better_affinity = (rep_info->join_fscid == fscid) ||
                              (rep_info->join_fscid == FS_CLUSTER_ID_NONE);
          }
          if (better_affinity) {
            // 回放备用只做移除，重新分配留给后续备用调度。
            if (state == MDSMap::STATE_STANDBY_REPLAY) {
              mon.clog->info() << "Dropping low affinity standby-replay "
                                << info.human_name()
                                << " in favor of higher affinity standby.";
              // 此处只累计 OSD 提案标志，没有直接置位本服务的提案标志。
              *propose_osdmap |= fail_mds_gid(fsmap, gid);
              /* Now let maybe_promote_standby do the promotion. */
            } else {
              mon.clog->info() << "Dropping low affinity active "
                                << info.human_name()
                                << " in favor of higher affinity standby.";
              // 活跃角色在同一次调用中尝试移除并接管，同时累计两类提案需求。
              do_propose |= drop_mds(fsmap, gid, rep_info, propose_osdmap);
            }
            // 找到更合适的实例后即停止扫描，即使冻结阻止了本次替换。
            break; /* don't replace more than one per tick per fs */
          }
        }
      }
    }
  }
  return do_propose;
}

// 先恢复失败角色，再用剩余备用实例跟随日志。
bool MDSMonitor::maybe_promote_standby(FSMap &fsmap, const Filesystem& fs)
{
  auto& mds_map = fs.get_mds_map();
  // 禁止加入时既不接管失败角色，也不分配回放备用。
  if (mds_map.test_flag(CEPH_MDSMAP_NOT_JOINABLE)) {
    return false;
  }

  bool do_propose = false;

  // have a standby take over?
  set<mds_rank_t> failed;
  // 复制失败集合再迭代，提升实例会修改原集合。
  mds_map.get_failed_mds_set(failed);
  for (const auto& rank : failed) {
    // 每轮按当前可用资源查找接管者，没有合适实例则保留失败标记。
    auto info = fsmap.find_replacement_for({fs.get_fscid(), rank});
    if (info) {
      dout(1) << " taking over failed mds." << rank << " with " << info->global_id
              << "/" << info->name << " " << info->addrs << dendl;
      mon.clog->info() << "Standby " << info->human_name()
                        << " assigned to filesystem " << mds_map.fs_name
                        << " as rank " << rank;

      // 提升会占用该实例并更新角色表，后续 rank 不能重复分配它。
      fsmap.promote(info->global_id, fs.get_fscid(), rank);
      do_propose = true;
    }
  }

  // 子图恢复稳定且允许备用回放时才能继续分配跟随者。
  if (mds_map.is_resizeable() && mds_map.allows_standby_replay()) {
    // There were no failures to replace, so try using any available standbys
    // as standby-replay daemons. Don't do this when the cluster is degraded
    // as a standby-replay daemon may try to read a journal being migrated.
    // 每轮最多建立一组跟随关系，再从更新后的子图重新扫描。
    while (true) {
      const mds_info_t* assigned_info = nullptr;

      // 在现有 rank 中寻找满足跟随条件且有可用备用的目标。
      for (const auto& rank : mds_map.in) {
        dout(20) << "examining " << rank << dendl;
        if (mds_map.is_followable(rank)) {
          // 将当前持有者的地址传给备用选择逻辑，供主机避让使用。
          auto avoid_addrs = get_rank_addrs(fs, rank);
          assigned_info = fsmap.get_available_standby(fs, avoid_addrs);
          if (assigned_info) {
            dout(1) << "  setting mds." << assigned_info->global_id
                    << " to follow mds rank " << rank << dendl;
            // 把备用绑定到该文件系统和 rank，后续不再作为普通备用选择。
            fsmap.assign_standby_replay(assigned_info->global_id, fs.get_fscid(), rank);
            do_propose = true;
            break; // Break the 'for' loop to re-evaluate standbys with the updated state
          }
        }
      }

      // If scanned every rank and found no standby to assign, then it's fully done.
      // 完整扫描后仍未分配才退出，避免无候选者时空转。
      if (!assigned_info) {
        break;
      }
    }
  }

  return do_propose;
}

// 先维护各监视器的本地历史，再由活动领导者汇总本轮映射修改。
void MDSMonitor::tick()
{
  {
    // 从配置读取以秒为单位的历史保留窗口。
    auto _history_prune_time = g_conf().get_val<std::chrono::seconds>("mon_fsmap_prune_threshold");
    set_fsmap_history_threshold(_history_prune_time);
    dout(20) << _history_prune_time << dendl;
    // 按版本生成时间裁剪内存历史，保留窗口边界附近的记录。
    prune_fsmap_history();
    auto& history = get_fsmap_history();
    auto now = real_clock::now();
    // 只有缓存已有起点时，才能从最老的缓存版本向前补读。
    if (auto it = history.begin(); it != history.end()) {
      auto start = it->second.get_epoch();
      dout(20) << "oldest epoch in history is " << start << dendl;
      for (;;) {
        // 每轮向更早的版本移动一步，当前起点无需重复装入。
        --start;
        bufferlist bl;
        FSMap fsmaph;
        int err = get_version(start, bl);
        // 找不到更早的持久化版本即停止，其他读取异常不按正常结束处理。
        if (err == -ENOENT) {
          break;
        }
	ceph_assert(err == 0);
	ceph_assert(bl.length());
	// 解码到局部历史图，不能替换服务正在发布的当前图。
	fsmaph.decode(bl);
        auto btime = fsmaph.get_btime();
        // 将实时时间差转换为毫秒，与配置的秒级窗口比较。
        auto since = std::chrono::duration_cast<std::chrono::milliseconds>(now - btime);
        dout(20) << "loaded epoch " << fsmaph.get_epoch() << " which is " << since << " old" << dendl;
        // 窗口内的旧图交给历史缓存再次判断，越界后停止回溯。
        if (since <= _history_prune_time) {
          put_fsmap_history(fsmaph);
        } else {
          break;
        }
      }
    }
  }

  // 非活动服务或非领导者只维护本地历史，不得修改候选图。
  if (!is_active() || !is_leader()) return;

  // 后续巡检、扩缩容和接管共享同一份候选图。
  auto &pending = get_pending_fsmap_writeable();

  /* batch any changes to pending with any changes to osdmap */
  // 暂缓共享 Paxos 发起提案，先收齐本轮可能关联的两类映射修改。
  paxos.plug();

  // 分开累计文件系统变化和地址隔离需求，不能用后一项覆盖前一项。
  bool do_propose = false;
  bool propose_osdmap = false;

  // 仅在尚未确认最老保留版本采用新格式时探测。
  if (check_fsmap_struct_version) {
    /* Allow time for trimming otherwise PaxosService::is_writeable will always
     * be false.
     */

    auto now = clock::now();
    auto elapsed = now - last_fsmap_struct_flush;
    // 距上次推动旧格式淘汰须超过三十秒，给历史裁剪留出时间。
    if (elapsed > std::chrono::seconds(30)) {
      FSMap fsmap;
      bufferlist bl;
      // 检查最早保留的提交版本，最新图可解码并不代表旧图已淘汰。
      auto v = get_first_committed();
      int err = get_version(v, bl);
      // 已知提交边界对应的版本读取失败属于致命错误。
      if (err) {
        derr << "could not get version " << v << dendl;
        ceph_abort();
      }
      try {
        fsmap.decode(bl);
      // 旧图格式损坏时继续走旧结构判断，与当前图解码失败的处理不同。
      } catch (const ceph::buffer::malformed_input& e) {
        dout(5) << "flushing old fsmap struct because unable to decode FSMap: " << e.what() << dendl;
      }
      /* N.B. FSMap::is_struct_old is also true for undecoded (failed to decode) FSMap */
      // 旧格式或未成功解码时请求推进新版本，让后续裁剪逐步淘汰旧图。
      if (fsmap.is_struct_old()) {
        dout(5) << "fsmap struct is too old; proposing to flush out old versions" << dendl;
        do_propose = true;
        // 记录本次请求时间，限制连续空提案的频率。
        last_fsmap_struct_flush = now;
      } else {
        dout(20) << "struct is recent" << dendl;
        // 最早版本也已足够新，本实例后续巡检不再重复探测。
        check_fsmap_struct_version = false;
      }
    }
  }

  // 有活跃实例且已有备用时，将未配置的期望备用数设为一，并累计提案需求。
  do_propose |= pending.check_health();

  /* Check health and affinity of ranks */
  // 再处理超时与偏好调整，可能同时产生 OSDMap 变更。
  do_propose |= check_health(pending, &propose_osdmap);

  /* Resize the cluster according to max_mds. */
  // 在调整后的候选图上逐个文件系统检查目标规模。
  for ([[maybe_unused]] const auto& [fscid, fs] : std::as_const(pending)) {
    do_propose |= maybe_resize_cluster(pending, fs);
  }

  /* Replace any failed ranks. */
  // 完成规模调整后，用剩余资源接管失败角色或分配回放备用。
  for ([[maybe_unused]] auto& [fscid, fs] : std::as_const(pending)) {
    do_propose |= maybe_promote_standby(pending, fs);
  }

  // 本轮产生隔离记录时先请求 OSD 服务将其变更加入共享事务。
  if (propose_osdmap) {
    request_proposal(mon.osdmon());
  }

  /* allow MDSMonitor::propose_pending() to push the proposal through */
  // 解除暂缓只恢复提案资格，是否发起本服务提案仍看下方标志。
  paxos.unplug();

  // 任一阶段要求推进 FSMap 时统一提案，订阅检查留待提交后刷新。
  if (do_propose) {
    propose_pending();
  }

  // 以本轮结束的单调时间为基准，下一轮据此识别巡检停顿。
  last_tick = mono_clock::now();
}

// 将文件系统服务接入 Monitor 共用的 Paxos 实例。
MDSMonitor::MDSMonitor(Monitor &mn, Paxos &p, string service_name)
  : PaxosService(mn, p, service_name)
{
  // 加载命令处理器，写请求到达时依次检查是否匹配。
  handlers = FileSystemCommandHandler::load(&p);
}

// 服务重启时重建本地超时基准，防止沿用上一任期的存活判断。
void MDSMonitor::on_restart()
{
  // Clear out the leader-specific state.
  // 重新开始计算巡检间隔，下次检查按当前图补齐心跳表。
  last_tick = mono_clock::now();
  last_beacon.clear();
}

// 为备用选择借用在线角色持有者的地址，引用有效期受所属图约束。
boost::optional<const entity_addrvec_t&>
MDSMonitor::get_rank_addrs(const Filesystem& fs, mds_rank_t rank) const
{
  // 只有在线角色才有可查询的持有者，否则不提供避让地址。
  if (fs.get_mds_map().is_up(rank)) {
    return fs.get_mds_map().get_info(rank).get_addrs();
  }
  return boost::none;
}
