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

#include "SnapServer.h"
#include "MDSRank.h"
#include "snap.h"
#include "osd/OSDMap.h"
#include "osdc/Objecter.h"

#include "include/types.h"
#include "messages/MMDSTableRequest.h"
#include "messages/MRemoveSnaps.h"

#include "msg/Messenger.h"

#include "common/config.h"
#include "common/debug.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << rank << ".snap "

using namespace std;

// 将在线服务绑定到快照表，后续通过传入的 Monitor 客户端请求移除编号。
SnapServer::SnapServer(MDSRank *m, MonClient *monc)
  : MDSTableServer(m, TABLE_SNAP), mon_client(monc) {}
// 离线实例只保留表类型，重置时跳过依赖 MDS 的查图步骤。
SnapServer::SnapServer() : MDSTableServer(NULL, TABLE_SNAP) {}

// 表内各容器随实例释放，借用的客户端无需在这里销毁。
SnapServer::~SnapServer() noexcept = default;

// 清空快照业务状态，同时避免新分配的序号落回数据池已使用的范围。
void SnapServer::reset_state()
{
  // 先为根快照域保留编号，后续创建使用前置递增。
  last_snap = 1;  /* snapid 1 reserved for initial root snaprealm */
  // 移除已提交视图和旧表留下的分池清理任务。
  snaps.clear();
  need_to_purge.clear();
  // 三类准备记录都属于旧表，不能留给重置后的事务使用。
  pending_update.clear();
  pending_destroy.clear();
  pending_noop.clear();

  // find any removed snapshot in data pools
  // 只有在线重置才能通过 Objecter 查询数据池。
  if (mds) {  // only if I'm running in a live MDS
    // 跨池取最大序号，所有池都缺失时保留根快照域起点。
    snapid_t first_free = 0;
    // Objecter 在共享锁内同步调用回调，遍历期间读到同一份池映射。
    mds->objecter->with_osdmap([&](const OSDMap& o) {
        // 只核对当前文件系统在 MDSMap 中登记的数据池。
	for (const auto p : mds->mdsmap->get_data_pools()) {
          // 池信息指针只在持锁回调中使用。
	  const pg_pool_t *pi = o.get_pg_pool(p);
          // 两份映射可能尚未同步，查不到的池不参与本轮取值。
	  if (!pi) {
	    // If pool isn't in OSDMap yet then can't have any snaps
	    // needing removal, skip.
	    continue;
	  }
          // 保留各池中最高的历史序号，防止后续分配复用已移除的编号。
	  if (pi->snap_seq > first_free) {
	    first_free = pi->snap_seq;
	  }
	}
      });
    // 仅在池序号超过保留值时抬高起点，下一次分配还会递增。
    if (first_free > last_snap)
      last_snap = first_free;
  }
  // 空表无法分别还原创建和删除历史，两条进度线都从该起点开始。
  last_created = last_snap;
  last_destroyed = last_snap;
  // 从下一次分配起使用新版快照域。
  snaprealm_v2_since = last_snap + 1;

  // 让基类同步清空事务与请求方的对应关系并推进表版本。
  MDSTableServer::reset_state();
}

// 写入快照表的业务部分，基类会在这段之后另写请求方信息。
void SnapServer::encode_server_state(bufferlist& bl) const {
  // 使用第 5 版布局，声明最低兼容解码版本为 3。
  ENCODE_START(5, 3, bl);
  // 分配进度可能领先于已提交记录，必须单独保存。
  encode(last_snap, bl);
  // 保存已提交快照和仍待各池确认的清理工作。
  encode(snaps, bl);
  encode(need_to_purge, bl);
  // 按事务类别保留准备结果，恢复时据此重发同意应答或执行回滚。
  encode(pending_update, bl);
  encode(pending_destroy, bl);
  encode(pending_noop, bl);
  // 分别保存创建和删除的提交进度，不能从当前存活快照推回删除历史。
  encode(last_created, bl);
  encode(last_destroyed, bl);
  // 保存格式分界，重启后仍能识别尚未删除的旧快照。
  encode(snaprealm_v2_since, bl);
  // 回填本段长度，供解码端定位下一段。
  ENCODE_FINISH(bl);
}

// 恢复快照表业务状态，按写入版本处理旧字段布局。
void SnapServer::decode_server_state(bufferlist::const_iterator& bl) {
  // 兼容第 3 版以前没有兼容版本和长度头的记录。
  DECODE_START_LEGACY_COMPAT_LEN(5, 3, 3, bl);
  // 先恢复分配进度、已提交视图和清理队列。
  decode(last_snap, bl);
  decode(snaps, bl);
  decode(need_to_purge, bl);
  // 恢复准备中的创建和更新，保留其原事务号。
  decode(pending_update, bl);
  // 从第 2 版起，删除记录同时保存目标编号和变更序号。
  if (struct_v >= 2)
    decode(pending_destroy, bl);
  else {
    // 旧布局只记录事务号到被删快照号的映射。
    std::map<version_t, snapid_t> t;
    decode(t, bl);
    // 逐项填入二元组的首项，新建条目的第二项沿用默认零值。
    for (auto& [ver, snapid] : t) {
      pending_destroy[ver].first = snapid;
    }
  }
  // 无快照内容变更的事务同样可能等待恢复应答。
  decode(pending_noop, bl);
  // 第 4 版开始分别记录两种已提交进度。
  if (struct_v >= 4) {
    decode(last_created, bl);
    decode(last_destroyed, bl);
  } else {
    // 早期表只有分配序号，用它初始化两条进度线。
    last_created = last_snap;
    last_destroyed = last_snap;
  }
  // 第 5 版才有明确的新版快照域起始编号。
  if (struct_v >= 5)
    decode(snaprealm_v2_since, bl);
  else
    // 将缺失的分界留给激活后的 upgrade_format 补齐。
    snaprealm_v2_since = CEPH_NOSNAP;

  // 有长度头时跳过本段未读取的尾部字段。
  DECODE_FINISH(bl);
}

// SERVER

// 准备日志回调和重放共用此入口，基类已按请求号和来源登记事务并推进表版本。
void SnapServer::_prepare(const bufferlist& bl, uint64_t reqid, mds_rank_t bymds, bufferlist& out)
{
  using ceph::decode;
  using ceph::encode;
  // 从 SnapClient 编码的变更首部读取操作码。
  auto p = bl.cbegin();
  __u32 op;
  decode(op, p);

  // 后续字段布局由操作码决定，所有暂存项都以当前表版本为事务号。
  switch (op) {
  case TABLE_OP_CREATE:
    {
      SnapInfo info;
      // 创建快照和只建立快照域的请求都先携带目录号。
      decode(info.ino, p);
      // 目录号之后还有名称和时间戳才表示真正创建快照。
      if (!p.end()) {
	decode(info.name, p);
	decode(info.stamp, p);
        // 准备时就占用新编号，使请求方能把它写入目录快照域日志。
	info.snapid = ++last_snap;
        // 先登记候选记录，提交前不改已提交快照表。
	pending_update[version] = info;
	dout(10) << "prepare v" << version << " create " << info << dendl;
      } else {
        // 只有目录号时不分配新编号，仍保留事务供后续收尾。
	pending_noop.insert(version);
	dout(10) << "prepare v" << version << " noop" << dendl;
      }

      // 实际创建返回新编号，仅建立快照域则返回当前序号。
      encode(last_snap, out);
    }
    break;

  case TABLE_OP_DESTROY:
    {
      inodeno_t ino;
      snapid_t snapid;
      // 消费协议中的目录号后，按全局快照号确定删除目标。
      decode(ino, p);    // not used, currently.
      decode(snapid, p);

      // bump last_snap... we use it as a version value on the snaprealm.
      // 删除也推进快照域序号，以便目录端表示这次变更。
      ++last_snap;

      // 将旧快照号与新序号一起保留，重发应答时仍可找回这次分配。
      pending_destroy[version] = {snapid, last_snap};
      dout(10) << "prepare v" << version << " destroy " << snapid << " seq " << last_snap << dendl;

      // 目录端用新序号更新快照域的 seq 和 last_destroyed。
      encode(last_snap, out);
    }
    break;

  case TABLE_OP_UPDATE:
    {
      SnapInfo info;
      // 按更新请求读取目录、已有快照号、新名称及时间戳。
      decode(info.ino, p);
      decode(info.snapid, p);
      decode(info.name, p);
      decode(info.stamp, p);

      // 更新沿用原编号，调用方无需从应答中取回新序号。
      pending_update[version] = info;
      dout(10) << "prepare v" << version << " update " << info << dendl;
    }
    break;

  default:
    // 未知操作无法生成可供提交或重放的准备记录，直接终止。
    ceph_abort();
  }
  //dump();
}

// 恢复时按原事务号重建同意应答的负载，不再执行一次准备。
void SnapServer::_get_reply_buffer(version_t tid, bufferlist *pbl) const
{
  using ceph::encode;
  // 创建和更新共用候选记录，需再查已提交表区分。
  auto p = pending_update.find(tid);
  if (p != pending_update.end()) {
    // 只有尚未出现在已提交表中的创建才向非空缓冲区写回编号。
    if (pbl && !snaps.count(p->second.snapid)) // create
      encode(p->second.snapid, *pbl);
    return;
  }
  // 删除应答须找回这笔事务准备时分配的序号。
  auto q = pending_destroy.find(tid);
  if (q != pending_destroy.end()) {
    // 有输出目标时取二元组第二项，第一项是旧快照号。
    if (pbl)
      encode(q->second.second, *pbl);
    return;
  }
  // 仅建立快照域的事务没有单独保存序号。
  auto r = pending_noop.find(tid);
  if (r != pending_noop.end()) {
    // 重发时读取当前分配进度，期间若有新事务，值可能已变化。
    if (pbl)
      encode(last_snap, *pbl);
    return;
  }
  // 基类登记的未决事务应能在三类准备记录中找到。
  assert (0 == "tid not found");
}

// 提交日志完成或重放时应用准备结果，重放可不带请求消息。
void SnapServer::_commit(version_t tid, cref_t<MMDSTableRequest> req)
{
  // 先匹配共用准备表的创建与更新事务。
  if (pending_update.count(tid)) {
    // 直接引用暂存记录，补齐字段后再复制到已提交表。
    SnapInfo &info = pending_update[tid];
    string opname;
    // 已有同号记录时按更新处理，例如快照改名。
    if (snaps.count(info.snapid)) {
      opname = "update";
      // 更新请求用零时间戳表示沿用原创建时间。
      if (info.stamp == utime_t())
	info.stamp = snaps[info.snapid].stamp;
    } else {
      opname = "create";
      // 创建可能按不同于准备的顺序提交，较小编号不能拉低进度。
      if (info.snapid > last_created)
	last_created = info.snapid;
    }
    dout(7) << "commit " << tid << " " << opname << " " << info << dendl;
    // 发布完整记录后才能删除上面引用的暂存项。
    snaps[info.snapid] = info;
    pending_update.erase(tid);
  }

  // 删除事务在提交时才改变可查询的快照集合。
  else if (pending_destroy.count(tid)) {
    // 分别取出要移除的快照号与本次删除的变更序号。
    snapid_t sn = pending_destroy[tid].first;
    snapid_t seq = pending_destroy[tid].second;
    dout(7) << "commit " << tid << " destroy " << sn << " seq " << seq << dendl;
    // 先从已提交视图撤下目标快照，数据池清理另行推进。
    snaps.erase(sn);
    // 以删除序号推进历史最大值，避免迟到提交使进度回退。
    if (seq > last_destroyed)
      last_destroyed = seq;

    // 为提交时文件系统中的每个数据池独立登记清理工作。
    for (const auto p : mds->mdsmap->get_data_pools()) {
      // 旧快照号和删除占用的新序号都交给 Monitor 标记移除。
      need_to_purge[p].insert(sn);
      need_to_purge[p].insert(seq);
    }

    // 清理责任已转入分池集合，可以结束准备事务。
    pending_destroy.erase(tid);
  }
  // 仅建立快照域的事务没有需要发布的快照记录。
  else if (pending_noop.count(tid)) {
    dout(7) << "commit " << tid << " noop" << dendl;
    pending_noop.erase(tid);
  }
  else
    // 找不到准备记录时无法应用提交，重复提交应由基类在此前拦截。
    ceph_abort();

  //dump();
}

// 回滚只丢弃准备结果，已分配的序号不会退回供其他事务复用。
void SnapServer::_rollback(version_t tid) 
{
  // 创建或更新尚未覆盖已提交记录，无需恢复旧值。
  if (pending_update.count(tid)) {
    SnapInfo &info = pending_update[tid];
    string opname;
    if (snaps.count(info.snapid))
      opname = "update";
    else
      opname = "create";
    dout(7) << "rollback " << tid << " " << opname << " " << info << dendl;
    // 清除候选记录，保留已提交表原状。
    pending_update.erase(tid);
  } 

  // 撤销待删除项时，原快照仍在表中，也无需登记分池清理。
  else if (pending_destroy.count(tid)) {
    dout(7) << "rollback " << tid << " destroy " << pending_destroy[tid] << dendl;
    pending_destroy.erase(tid);
  }
  
  // 空操作仅需解除对事务号的跟踪。
  else if (pending_noop.count(tid)) {
    dout(7) << "rollback " << tid << " noop" << dendl;
    pending_noop.erase(tid);
  }    

  else
    // 三类记录均不匹配说明待回滚事务缺少准备状态。
    ceph_abort();

  //dump();
}

// 服务端更新日志完成或重放时，按日志中的确认清单缩减待清理集合。
void SnapServer::_server_update(bufferlist& bl)
{
  using ceph::decode;
  auto p = bl.cbegin();
  // 两种确认路径都编码为数据池编号到快照编号列表的映射。
  map<int, vector<snapid_t> > purge;
  decode(purge, p);

  dout(7) << "_server_update purged " << purge << dendl;
  // 逐池应用已确认的部分，保留同池其他未确认编号。
  for (map<int, vector<snapid_t> >::iterator p = purge.begin();
       p != purge.end();
       ++p) {
    // 集合按编号删除，重复记录同一确认也不会多删其他项。
    for (vector<snapid_t>::iterator q = p->second.begin();
	 q != p->second.end();
	 ++q)
      need_to_purge[p->first].erase(*q);
    // 最后一个编号移除后撤下整个池条目，后续检查无需再访问它。
    if (need_to_purge[p->first].empty())
      need_to_purge.erase(p->first);
  }
}

// 准备完成或表服务恢复时，把当前快照视图广播给活跃的 MDS 表客户端。
bool SnapServer::_notify_prep(version_t tid)
{
  using ceph::encode;
  bufferlist bl;
  // 使用与全量查询应答相同的标记和字段顺序，供 SnapClient 统一解码。
  char type = 'F';
  encode(type, bl);
  // 同时发送已提交记录及可能改变快照集合的两类未决记录。
  encode(snaps, bl);
  encode(pending_update, bl);
  encode(pending_destroy, bl);
  // 附上两种提交进度，让接收方推进各自的缓存水位。
  encode(last_created, bl);
  encode(last_destroyed, bl);
  // 通知标识必须与所发送视图的当前版本一致，恢复时可覆盖多笔未决事务。
  ceph_assert(version == tid);

  // 每个活跃客户端各收一条消息，共用同一份编码结果。
  for (auto &p : active_clients) {
    // 主动通知没有查询请求号，接收方按表版本回送通知确认。
    auto m = make_message<MMDSTableRequest>(table, TABLESERVER_OP_NOTIFY_PREP, 0, version);
    m->bl = bl;
    // 发送后由 SnapClient 更新缓存，再通过原连接回复。
    mds->send_message_mds(m, p);
  }
  // 让基类等待通知确认收齐，再发送同意应答或继续表服务恢复。
  return true;
}

// 按查询方已有的表版本决定是否需要传回完整快照视图。
void SnapServer::handle_query(const cref_t<MMDSTableRequest> &req)
{
  using ceph::encode;
  using ceph::decode;
  char op;
  auto p = req->bl.cbegin();
  // 查询负载以单字节操作码起始。
  decode(op, p);

  // 回显请求号供客户端关联同步请求，同时携带本次应答的表版本。
  auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_QUERY_REPLY, req->reqid, version);

  switch (op) {
    case 'F': // full
      version_t have_version;
      // 全量查询也附带客户端已有的缓存版本。
      decode(have_version, p);
      // 请求方缓存不应领先于提供该表的服务端。
      ceph_assert(have_version <= version);
      // 版本相同只回一致标记，客户端保留现有缓存。
      if (have_version == version) {
	char type = 'U';
	encode(type, reply->bl);
      } else {
        // 只要落后就重发完整视图，接收方据此替换缓存。
	char type = 'F';
	encode(type, reply->bl);
        // 与准备通知保持相同顺序，先写已提交表，再写两类未决变更。
	encode(snaps, reply->bl);
	encode(pending_update, reply->bl);
	encode(pending_destroy, reply->bl);
        // 最后附上创建和删除的进度，包含已从存活集合消失的历史信息。
	encode(last_created, reply->bl);
	encode(last_destroyed, reply->bl);
      }
      // FIXME: implement incremental change
      break;
    default:
      // 查询协议只接受全量查询操作码。
      ceph_abort();
  };

  // 沿查询连接返回，供请求方按版本唤醒已满足条件的等待者。
  mds->send_message(reply, req->get_connection());
}

// 对照 OSDMap 将待清理编号分成可以销账和仍要请求移除的两组。
void SnapServer::check_osd_map(bool force)
{
  // 周期检查按表版本去重，收到新 OSDMap 时即使表未变化也重新核对。
  if (!force && version == last_checked_osdmap) {
    dout(10) << "check_osd_map - version unchanged" << dendl;
    return;
  }
  dout(10) << "check_osd_map need_to_purge=" << need_to_purge << dendl;

  // 按池收集仍需发往 Monitor 的编号。
  map<int32_t, vector<snapid_t> > all_purge;
  // 另存可写入服务端更新日志的编号，遍历时不直接修改待清理集合。
  map<int32_t, vector<snapid_t> > all_purged;

  // NOTE: this is only needed for support during upgrades from pre-octopus,
  // since starting with octopus we now get an explicit ack after we remove a
  // snap.
  // Objecter 在共享锁下同步提供映射，退出回调释放锁后才提交日志或发消息。
  mds->objecter->with_osdmap(
    [this, &all_purged, &all_purge](const OSDMap& osdmap) {
      // 逐池检查待清理集合，同一编号在不同池的移除进度可以不同。
      for (const auto& p : need_to_purge) {
	int id = p.first;
        // 用本轮持锁读取的映射查找池信息。
	const pg_pool_t *pi = osdmap.get_pg_pool(id);
        // 池已不存在时整组都可销账，无需再发送移除请求。
	if (pi == NULL) {
	  // The pool is gone.  So are the snapshots.
	  all_purged[id] = std::vector<snapid_t>(p.second.begin(),
						 p.second.end());
	  continue;
	}

        // 对仍存在的池逐个核对编号，允许一次只确认其中一部分。
	for (const auto& q : p.second) {
          // 池记录已标记移除即可销账，这里不等待各 OSD 完成对象回收。
	  if (pi->is_removed_snap(q)) {
	    dout(10) << " osdmap marks " << q << " as removed" << dendl;
	    all_purged[id].push_back(q);
	  } else {
            // 映射中尚未确认的编号加入本轮移除请求。
	    all_purge[id].push_back(q);
	  }
	}
      }
  });

  // 只有取得确认时才追加表更新日志。
  if (!all_purged.empty()) {
    // prepare to remove from need_to_purge list
    bufferlist bl;
    using ceph::encode;
    // 把确认清单固化为可重放的变更，日志回调再调用 _server_update。
    encode(all_purged, bl);
    do_server_update(bl);
  }

  // 剩余编号需要由 Monitor 推进移除状态。
  if (!all_purge.empty()) {
    dout(10) << "requesting removal of " << all_purge << dendl;
    // 将各池未确认的编号合并为一条移除消息。
    auto m = make_message<MRemoveSnaps>(all_purge);
    // 移交消息所有权，发送本身不会清空待确认集合。
    mon_client->send_mon_message(m.detach());
  }

  // 记下本次检查的表版本，异步更新应用后版本还会前进。
  last_checked_osdmap = version;
}

// 判断当前已提交快照中是否还存在使用旧格式快照域的记录。
bool SnapServer::can_allow_multimds_snaps() const {
  // 空表直接通过，否则只需比较最小快照号与新版起点，等于起点也通过。
  return snaps.empty() || snaps.begin()->first >= snaprealm_v2_since;
}

// 在 MDSDaemon 持有 mds_lock 的消息分发路径中核对 Monitor 的移除回执。
void SnapServer::handle_remove_snaps(const cref_t<MRemoveSnaps> &m)
{
  dout(10) << __func__ << " " << *m << dendl;

  // 只收集回执与当前待清理集合的交集，避免迟到回执重复登记已销账项。
  map<int32_t, vector<snapid_t> > all_purged;
  // 计数按池和编号组合累计，用于跳过没有命中的回执。
  int num = 0;

  // 以本地仍在等待的池为准，忽略回执中多出的池。
  for (const auto& [id, snaps] : need_to_purge) {
    auto i = m->snaps.find(id);
    // 本次没有回报该池时，保留其全部待清理编号。
    if (i == m->snaps.end()) {
      continue;
    }
    // 对照该池回报列表逐项核实，部分回执不能清空整池。
    for (const auto& q : snaps) {
      if (std::find(i->second.begin(), i->second.end(), q) != i->second.end()) {
	dout(10) << " mon reports " << q << " is removed" << dendl;
        // 只把双方都列出的编号写进本次确认清单。
	all_purged[id].push_back(q);
	++num;
      }
    }
  }

  dout(10) << __func__ << " " << num << " now removed" << dendl;
  // 有命中才记录服务端更新，等待日志完成后再从本地集合删除。
  if (num) {
    bufferlist bl;
    using ceph::encode;
    // 沿用查图确认的日志格式，使重放无需区分确认来源。
    encode(all_purged, bl);
    do_server_update(bl);
  }
}


void SnapServer::dump(Formatter *f) const
{
  f->open_object_section("snapserver");

  f->dump_int("last_snap", last_snap);
  f->dump_int("last_created", last_created);
  f->dump_int("last_destroyed", last_destroyed);

  f->open_array_section("pending_noop");
  for(set<version_t>::const_iterator i = pending_noop.begin(); i != pending_noop.end(); ++i) {
    f->dump_unsigned("version", *i);
  }
  f->close_section();

  f->open_array_section("snaps");
  for (map<snapid_t, SnapInfo>::const_iterator i = snaps.begin(); i != snaps.end(); ++i) {
    f->open_object_section("snap");
    i->second.dump(f);
    f->close_section();
  }
  f->close_section();

  f->open_object_section("need_to_purge");
  for (map<int, set<snapid_t> >::const_iterator i = need_to_purge.begin(); i != need_to_purge.end(); ++i) {
    CachedStackStringStream css;
    *css << i->first;
    f->open_array_section(css->strv());
    for (set<snapid_t>::const_iterator s = i->second.begin(); s != i->second.end(); ++s) {
      f->dump_unsigned("snapid", s->val);
    }
    f->close_section();
  }
  f->close_section();

  f->open_array_section("pending_update");
  for(map<version_t, SnapInfo>::const_iterator i = pending_update.begin(); i != pending_update.end(); ++i) {
    f->open_object_section("snap");
    f->dump_unsigned("version", i->first);
    f->open_object_section("snapinfo");
    i->second.dump(f);
    f->close_section();
    f->close_section();
  }
  f->close_section();

  f->open_array_section("pending_destroy");
  for(map<version_t, pair<snapid_t, snapid_t> >::const_iterator i = pending_destroy.begin(); i != pending_destroy.end(); ++i) {
    f->open_object_section("snap");
    f->dump_unsigned("version", i->first);
    f->dump_unsigned("removed_snap", i->second.first);
    f->dump_unsigned("seq", i->second.second);
    f->close_section();
  }
  f->close_section();

  f->close_section();
}

std::list<SnapServer> SnapServer::generate_test_instances()
{
  std::list<SnapServer> ls;
  list<SnapInfo> snapinfo_instances = SnapInfo::generate_test_instances();

  SnapInfo populated_snapinfo = snapinfo_instances.back();

  SnapServer blank;
  ls.push_back(std::move(blank));

  SnapServer populated;
  populated.last_snap = 123;
  populated.snaps[456] = populated_snapinfo;
  populated.need_to_purge[2].insert(012);
  populated.pending_update[234] = populated_snapinfo;
  populated.pending_destroy[345].first = 567;
  populated.pending_destroy[345].second = 768;
  populated.pending_noop.insert(890);

  ls.push_back(std::move(populated));

  return ls;
}

// 离线重建快照表时合并扫描得到的序号边界，并用扫描结果校正已提交记录。
bool SnapServer::force_update(snapid_t last, snapid_t v2_since,
			      map<snapid_t, SnapInfo>& _snaps)
{
  // 没有实质差异时保留原有未决事务和清理进度。
  bool modified = false;
  // 扫描结果只能抬高分配进度，避免重新使用已有编号。
  if (last > last_snap) {
    derr << " updating last_snap " << last_snap << " -> " << last << dendl;
    // 扫描只提供统一的历史上界，因此同时更新创建和删除进度。
    last_snap = last;
    last_created = last;
    last_destroyed = last;
    modified = true;
  }
  // 只接受更大的新版起点，避免把更早的快照误判为新版。
  if (v2_since > snaprealm_v2_since) {
    derr << " updating snaprealm_v2_since " << snaprealm_v2_since
	 << " -> " << v2_since << dendl;
    snaprealm_v2_since = v2_since;
    modified = true;
  }
  // 快照集合有差异时整体替换，扫描结果中缺失的旧记录也会移除。
  if (snaps != _snaps) {
    derr << " updating snaps {" << snaps << "} -> {" << _snaps << "}" << dendl;
    snaps = _snaps;
    modified = true;
  }

  // 任一校正生效后，旧清理任务与旧事务都不能继续套用到重建结果。
  if (modified) {
    // 清空分池清理任务和三类准备记录。
    need_to_purge.clear();
    pending_update.clear();
    pending_destroy.clear();
    pending_noop.clear();
    // 仅重置基类请求方记录并推进版本，保留刚校正的快照状态。
    MDSTableServer::reset_state();
  }
  // 由离线调用方根据改动标记决定是否保存表。
  return modified;
}
