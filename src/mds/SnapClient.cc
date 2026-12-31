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
#include "MDSContext.h"
#include "MDSRank.h"
#include "msg/Messenger.h"
#include "messages/MMDSTableRequest.h"
#include "SnapClient.h"

#include "common/config.h"
#include "common/debug.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".snapclient "

using namespace std;

// 表服务发来就绪消息后，用一次查询恢复尚未完成的等待。
void SnapClient::resend_queries()
{
  // 即使没有版本回调，等待事务结果或已启动的同步也需要查询。
  if (!waiting_for_version.empty() || !waiting_for_commit.empty() ||
      (!synced && sync_reqid > 0)) {
    version_t want;
    // 有版本目标时取最高门槛，缓存可能已被准备广播推进。
    if (!waiting_for_version.empty())
      want = std::max<version_t>(cached_version, waiting_for_version.rbegin()->first);
    else
      // 仅等事务或同步时，空缓存也至少从版本一开始等。
      want = std::max<version_t>(cached_version, 1);
    // 沿用原等待队列，避免重发时重复登记回调。
    refresh(want, NULL);
    // 尚未同步时把应答门槛移到刚发出的请求。
    if (!synced)
      sync_reqid = last_reqid;
  }
}

// 查询应答和准备广播共用表内容解码，只有查询应答能确认同步。
void SnapClient::handle_query_result(const cref_t<MMDSTableRequest> &m)
{
  // 消息分派持有本节点的 mds_lock，替换表内容期间不会插入另一条提交消息。
  dout(10) << __func__ << " " << *m << dendl;

  char type;
  using ceph::decode;
  auto p = m->bl.cbegin();
  // 首字节决定后面是否携带整张表。
  decode(type, p);

  switch (type) {
  case 'U': // uptodate
    // 服务端省略表内容的前提是双方表版本一致。
    ceph_assert(cached_version == m->get_tid());
    break;
  case 'F': // full
    {
      // 先保存旧准备项，否则覆盖后无法区分回滚与已提交但通知未到。
      const auto prepared = get_prepared_ops();

      // 按服务端顺序替换已提交记录及两类准备记录。
      decode(cached_snaps, p);
      decode(cached_pending_update, p);
      decode(cached_pending_destroy, p);

      snapid_t last_created, last_destroyed;
      // 两个序号描述服务端已提交的创建和删除进度。
      decode(last_created, p);
      decode(last_destroyed, p);

      // 本地可能先收到提交信号，不能用较旧的表进度覆盖它。
      if (last_created > cached_last_created)
	cached_last_created = last_created;
      // 删除序号独立推进，不能从现存快照号推算。
      if (last_destroyed > cached_last_destroyed)
	cached_last_destroyed = last_destroyed;

      // 此类消息的事务号字段承载生成副本时的表版本。
      cached_version = m->get_tid();

      // 对照覆盖前后的记录，保留仍缺域通知的事务。
      note_unnotified_commits(prepared);
    }
    break;
  default:
    // 未知编码无法安全解释，停止处理。
    ceph_abort();
  };

  // 将已知的本地提交叠加到服务端视图。
  if (!committing_tids.empty()) {
    // 按事务号递增核对，超过表版本的重放记录留待下次刷新。
    for (auto p = committing_tids.begin();
	 p != committing_tids.end() && *p <= cached_version; ) {
      // 表内还在准备时保留覆盖记录，让读取方提前看到本地提交。
      if (cached_pending_update.count(*p)) {
	// 较早的创建或沿用旧号的更新不能降低创建上界。
	if (cached_pending_update[*p].snapid > cached_last_created)
	  cached_last_created = cached_pending_update[*p].snapid;
	++p;
      } else if (cached_pending_destroy.count(*p)) {
	// 删除使用二元组的第二项推进序号，第一项仅标识删除对象。
	if (cached_pending_destroy[*p].second > cached_last_destroyed)
	  cached_last_destroyed = cached_pending_destroy[*p].second;
	++p;
      } else {
	// pending update/destroy have been committed.
	// 表版本已覆盖且不再待定，后续读取直接采用表内容。
	committing_tids.erase(p++);
      }
    }
  }

  // 先按事务状态唤醒等待者，这条路径不要求完成整轮同步。
  kick_commit_waiters();

  // 排除准备广播和早于本轮同步请求的查询应答。
  if (m->op == TABLESERVER_OP_QUERY_REPLY && m->reqid >= sync_reqid)
    synced = true;

  // 版本足够但尚未同步时仍保留全部版本回调。
  if (synced && !waiting_for_version.empty()) {
    MDSContext::vec finished;
    // 按目标版本从小到大摘取本次能完成的回调。
    while (!waiting_for_version.empty()) {
      auto it = waiting_for_version.begin();
      // 首个超出缓存版本的目标以及后面的目标都需继续等待。
      if (it->first > cached_version)
	break;
      auto& v = it->second;
      // 同一目标下的所有请求一起移出，避免重复唤醒。
      finished.insert(finished.end(), v.begin(), v.end());
      waiting_for_version.erase(it);
    }
    if (!finished.empty())
      // 移交给 MDS 稍后执行，避免在遍历等待表时重入。
      mds->queue_waiters(finished);
  }
}

// 先让本节点能识别准备中的事务，再确认收到广播。
void SnapClient::handle_notify_prep(const cref_t<MMDSTableRequest> &m)
{
  dout(10) << __func__ << " " << *m << dendl;
  // 复用全量刷新路径，保存先前未收到通知的提交。
  handle_query_result(m);
  // 回显广播的表事务号，供服务端归集各节点的确认。
  auto ack = make_message<MMDSTableRequest>(table, TABLESERVER_OP_NOTIFY_ACK, 0, m->get_tid());
  // 通过原连接确认准备，表服务收齐活跃节点的确认后才向请求方发送同意消息。
  mds->send_message(ack, m->get_connection());
}

// 登记本节点已知的提交，表服务的最终应答由基类另行处理。
void SnapClient::notify_commit(version_t tid)
{
  dout(10) << __func__ << " tid " << tid << dendl;

  // 已有表副本时应先收到覆盖该事务的准备信息。
  ceph_assert(cached_version == 0 || cached_version >= tid);
  // 日志重放可早于首次取表，先记事务号等待补齐内容。
  if (cached_version == 0) {
    committing_tids.insert(tid);
  } else if (cached_pending_update.count(tid)) {
    // 创建或更新仍在准备表中，读路径需优先采用该记录。
    committing_tids.insert(tid);
    // 仅用更大的快照号推进本地创建进度。
    if (cached_pending_update[tid].snapid > cached_last_created)
      cached_last_created = cached_pending_update[tid].snapid;
  } else if (cached_pending_destroy.count(tid)) {
    // 删除尚未反映到全量表，先让读路径排除目标快照。
    committing_tids.insert(tid);
    // 乱序到来的旧删除不应降低已知的删除序号。
    if (cached_pending_destroy[tid].second > cached_last_destroyed)
      cached_last_destroyed = cached_pending_destroy[tid].second;
  } else if (cached_version > tid) {
    // 更新的表已消化该事务，无须再次叠加。
    // no need to record the tid if it has already been committed.
  } else {
    // 同版本却没有对应准备项，不符合这里的提交前提。
    ceph_abort();
  }

  // 即便全量刷新先看到提交，本次通知也能解除该事务的等待。
  unnotified_commits.erase(tid);
  // 先清除未通知标记，再让等待者重新判断。
  kick_commit_waiters();
}

// 为命名快照申请表事务号和新快照号。
void SnapClient::prepare_create(inodeno_t dirino, std::string_view name, utime_t stamp,
				version_t *pstid, bufferlist *pbl, MDSContext *onfinish) {
  bufferlist bl;
  __u32 op = TABLE_OP_CREATE;
  // 创建请求由服务端在持有目录快照排他锁并检查名称后发起。
  encode(op, bl);
  encode(dirino, bl);
  // 名称和时间戳使服务端走分配新快照号的分支。
  encode(name, bl);
  encode(stamp, bl);
  // 基类保存输出地址，收到同意后回填并调用请求重试回调。
  _prepare(bl, pstid, pbl, onfinish);
}

// 用只有节点号的创建载荷向表服务请求当前快照序号。
void SnapClient::prepare_create_realm(inodeno_t ino, version_t *pstid, bufferlist *pbl, MDSContext *onfinish) {
  bufferlist bl;
  __u32 op = TABLE_OP_CREATE;
  encode(op, bl);
  // 服务端读完节点号即到末尾时登记空操作。
  encode(ino, bl);
  // 通过准备应答返回当前序号和本次表事务号。
  _prepare(bl, pstid, pbl, onfinish);
}

// 为删除已有快照申请独立的域变更序号。
void SnapClient::prepare_destroy(inodeno_t ino, snapid_t snapid, version_t *pstid, bufferlist *pbl, MDSContext *onfinish) {
  bufferlist bl;
  __u32 op = TABLE_OP_DESTROY;
  encode(op, bl);
  // 协议保留节点号，表服务按后面的快照号登记待删对象。
  encode(ino, bl);
  encode(snapid, bl);
  // 回调重入时从应答缓冲区取得新序号。
  _prepare(bl, pstid, pbl, onfinish);
}

// 更新已有快照描述，重命名和元数据变更共用这条路径。
void SnapClient::prepare_update(inodeno_t ino, snapid_t snapid, std::string_view name, utime_t stamp,
				version_t *pstid, MDSContext *onfinish) {
  bufferlist bl;
  __u32 op = TABLE_OP_UPDATE;
  encode(op, bl);
  // 沿用原快照号，使表服务能找到旧记录。
  encode(ino, bl);
  encode(snapid, bl);
  // 名称随请求传递，零时间戳让服务端提交更新时沿用旧时间。
  encode(name, bl);
  encode(stamp, bl);
  // 更新无需取回新序号，只让基类回填事务号。
  _prepare(bl, pstid, NULL, onfinish);
}

// 登记本地版本要求，并向当前表服务查询是否需要全量替换。
void SnapClient::refresh(version_t want, MDSContext *onfinish)
{
  dout(10) << __func__ << " want " << want << dendl;

  // 调用者给出的等待目标不得低于当前表版本。
  ceph_assert(want >= cached_version);
  // 在检查就绪状态前保存回调，便于恢复时重发。
  if (onfinish)
    waiting_for_version[want].push_back(onfinish);

  // 表服务未就绪时由后续就绪消息触发补查。
  if (!server_ready)
    return;

  // 每次发送都从当前 MDS 映射取得表服务所在节点。
  mds_rank_t ts = mds->mdsmap->get_tableserver();
  // 分配请求号以区分新旧同步轮次。
  auto req = make_message<MMDSTableRequest>(table, TABLESERVER_OP_QUERY, ++last_reqid, 0);
  using ceph::encode;
  char op = 'F';
  // 请求全量查询，线上只携带已有版本，目标版本留在本地。
  encode(op, req->bl);
  encode(cached_version, req->bl);
  // 将查询发往表服务，结果经表客户端分派回来。
  mds->send_message_mds(req, ts);
}

// 以查询请求号划定新一轮同步可接受的应答范围。
void SnapClient::sync(MDSContext *onfinish)
{
  dout(10) << __func__ << dendl;

  // 即使已有表内容，也要等本轮查询确认。
  refresh(std::max<version_t>(cached_version, 1), onfinish);
  // 阻止仅凭准备广播中的版本放行同步等待者。
  synced = false;
  // 已发出查询时直接记录其请求号。
  if (server_ready)
    sync_reqid = last_reqid;
  else
    // 尚未领到初始请求号时先用一占位，就绪重发后再校正。
    sync_reqid = (last_reqid == ~0ULL) ? 1 : last_reqid + 1;
}

// 用已提交表和本地提交信号合成全局快照号集合。
void SnapClient::get_snaps(set<snapid_t>& result) const
{
  // 表副本尚未建立时不能把空集合解释为没有快照。
  ceph_assert(cached_version > 0);
  // 先加入全量表中存在的快照。
  for (auto& p : cached_snaps)
    result.insert(p.first);

  // 逐个应用本地已知而表服务可能尚未反映的事务。
  for (auto tid : committing_tids) {
    auto q = cached_pending_update.find(tid);
    // 创建补入新号，更新沿用旧号并由集合去重。
    if (q != cached_pending_update.end())
      result.insert(q->second.snapid);

    auto r = cached_pending_destroy.find(tid);
    // 删除按目标号移除，不能移除删除操作的新序号。
    if (r != cached_pending_destroy.end())
      result.erase(r->second.first);
  }
}

// 判断重试请求是否还要等待本节点获知事务结果。
bool SnapClient::is_pending(version_t tid) const
{
  // 表已提交但域通知未到时，即使准备项消失也继续等。
  if (unnotified_commits.count(tid)) {
    return true;
  }
  // 本地已有提交信号时，旧表残留的准备项不再阻塞。
  if (committing_tids.count(tid)) {
    return false;
  }
  // 其余事务仅在两类准备表中仍有记录时等待。
  return cached_pending_update.count(tid) || cached_pending_destroy.count(tid);
}

// 在客户端关心的序号区间里选择最早未决操作。
version_t SnapClient::get_pending_tid(snapid_t first, snapid_t last) const
{
  // 零事务号表示还没有符合条件的候选。
  version_t tid = 0;
  snapid_t tid_seq = 0;

  /*
   * Do not filter by get_last_seq(): snapids are allocated at prepare, but
   * ops from different ranks can commit in any order, so a snap committed
   * here may have a larger seq than one that is still pending.
   */
  auto consider = [&](version_t t, snapid_t s) {
    // 两端都包含，已在本节点完成的操作不参与选择。
    if (s < first || s > last || !is_pending(t)) {
      return;
    }
    // 跨三种来源比较操作序号，返回与最小序号配对的事务号。
    if (!tid || s < tid_seq) {
      tid = t;
      tid_seq = s;
    }
  };
  // 从更新表中识别真正分配了新号的创建。
  for (const auto& [t, info] : cached_pending_update) {
    // a rename (TABLE_OP_UPDATE) carries an existing snapid
    // 表中已有同号快照的更新不会引入新的快照边界。
    if (cached_snaps.count(info.snapid)) {
      continue;
    }
    consider(t, info.snapid);
  }
  // 删除按新分配的操作序号参与区间判断。
  for (const auto& [t, p] : cached_pending_destroy) {
    consider(t, p.second);
  }
  // 刷新已消去准备项的提交仍可能阻塞能力消息。
  for (const auto& [t, s] : unnotified_commits) {
    consider(t, s);
  }
  return tid;
}

// 为同一事务合并等待，首个等待者额外查询是否已经回滚。
void SnapClient::wait_for_commit(version_t tid, MDSContext *c)
{
  // 调用者应先选出当前仍未决的事务。
  ceph_assert(is_pending(tid));
  auto& waiters = waiting_for_commit[tid];
  // 后续等待者共用首次查询，避免按消息重复刷新。
  if (waiters.empty()) {
    /*
     * The commit normally arrives with MMDSSnapUpdate. A prepare that was
     * rolled back is never committed and stays in the cache until the next
     * refresh, so ask for one. A refresh that shows the op committed does
     * not release the waiters (see note_unnotified_commits()).
     */
    dout(10) << __func__ << " tid " << tid << ", refreshing" << dendl;
    // 仅查询表状态，回调由事务等待队列管理。
    refresh(cached_version, nullptr);
  }
  // 当前消息仍持有 mds_lock，查询应答要等本次登记完成后才能进入分派。
  waiters.push_back(c);
}

// 收集已不再阻塞的事务，批量交回 MDS 调度。
void SnapClient::kick_commit_waiters()
{
  MDSContext::vec finished;
  // 一次刷新可能同时解除多个不同事务的等待。
  for (auto it = waiting_for_commit.begin(); it != waiting_for_commit.end(); ) {
    // 保留尚缺结果或通知的事务并继续检查下一项。
    if (is_pending(it->first)) {
      ++it;
      continue;
    }
    dout(10) << __func__ << " tid " << it->first << dendl;
    // 先收齐同一事务下的回调，再删除整组等待记录。
    finished.insert(finished.end(), it->second.begin(), it->second.end());
    it = waiting_for_commit.erase(it);
  }
  if (!finished.empty()) {
    // 先排队让当前消息继续更新域，随后 Locker 按原顺序重试同一节点积压的能力消息。
    mds->queue_waiters(finished);
  }
}

/*
 * creates/destroys in the cache that this rank has not been notified of
 * committing yet
 */
// 为即将被全量表覆盖的准备项保存最小比较信息。
std::vector<SnapClient::prepared_op_t> SnapClient::get_prepared_ops() const
{
  std::vector<prepared_op_t> ops;
  // 创建和更新共用准备表，仅保留未通知的新快照。
  for (const auto& [tid, info] : cached_pending_update) {
    // a rename (TABLE_OP_UPDATE) carries an existing snapid
    // 排除本地已提交的事务和沿用现有快照号的更新。
    if (!committing_tids.count(tid) && !cached_snaps.count(info.snapid)) {
      // 创建分配的快照号同时就是操作序号。
      ops.push_back({tid, info.snapid, info.snapid, false});
    }
  }
  // 删除需要分别保存目标快照号和删除序号。
  for (const auto& [tid, p] : cached_pending_destroy) {
    // 已有本地提交信号的删除无需再等域通知。
    if (!committing_tids.count(tid)) {
      ops.push_back({tid, p.first, p.second, true});
    }
  }
  return ops;
}

/*
 * A refresh drops an op from the pending maps as soon as the snapserver
 * commits it. This rank may not have handled the MMDSSnapUpdate for it
 * yet, so its snaprealms do not have the snap, but get_last_seq() already
 * covers it. Keep such ops in unnotified_commits until notify_commit().
 *
 * An op that left the pending maps without being committed was rolled back.
 * (A create that was committed and then destroyed looks the same, which is
 * fine: the snap is gone either way.)
 */
// 根据新表中快照是否存在，识别仍需等待本地通知的提交。
void SnapClient::note_unnotified_commits(const std::vector<prepared_op_t>& ops)
{
  // 只核对覆盖前尚缺提交信号的创建和删除。
  for (const auto& op : ops) {
    // 仍处在准备阶段时，单看快照是否存在无法判断结果。
    if (cached_pending_update.count(op.tid) ||
	cached_pending_destroy.count(op.tid)) {
      continue;
    }
    // 用目标号查询新表，删除的操作序号不能用于此查询。
    const bool have_snap = cached_snaps.count(op.snapid);
    // 创建后存在、删除后消失才符合各自的提交结果。
    const bool committed = op.destroy ? !have_snap : have_snap;
    dout(10) << __func__ << " tid " << op.tid
	     << (op.destroy ? " destroy " : " create ") << op.snapid
	     << " seq " << op.seq
	     << (committed ? " committed, not notified yet" : " rolled back")
	     << dendl;
    // 仅为符合提交结果的事务延长等待，其余按回滚处理。
    if (committed) {
      // 保存操作序号供后续区间查询，直到本地收到提交信号。
      unnotified_commits[op.tid] = op.seq;
    }
  }
}

// 从历史父域记录中筛出当前表视图仍保留的快照。
set<snapid_t> SnapClient::filter(const set<snapid_t>& snaps) const
{
  // 必须已有表版本才能判断历史快照是否已删除。
  ceph_assert(cached_version > 0);
  // 输入为空时没有任何候选需要叠加。
  if (snaps.empty())
    return snaps;

  set<snapid_t> result;

  // 先取输入与已提交表的交集。
  for (auto p : snaps) {
    if (cached_snaps.count(p))
      result.insert(p);
  }

  // 按本地已获提交信号的事务修正交集。
  for (auto tid : committing_tids) {
    auto q = cached_pending_update.find(tid);
    if (q != cached_pending_update.end()) {
      // 仅补入历史集合中已有的号，不能引入无关目录的新快照。
      if (snaps.count(q->second.snapid))
	result.insert(q->second.snapid);
    }

    auto r = cached_pending_destroy.find(tid);
    // 从结果排除已在本地提交删除的目标。
    if (r != cached_pending_destroy.end())
      result.erase(r->second.first);
  }

  dout(10) << __func__ << " " << snaps << " -> " << result <<  dendl;
  return result;
}

// 查询单个快照，返回的记录由表缓存持有。
const SnapInfo* SnapClient::get_snap_info(snapid_t snapid) const
{
  // 未建立副本时不能据此判断快照不存在。
  ceph_assert(cached_version > 0);

  const SnapInfo* result = NULL;
  // 先以全量表中的记录作为候选。
  auto it = cached_snaps.find(snapid);
  if (it != cached_snaps.end())
    result = &it->second;

  // 按事务号扫描，遇到首个匹配目标的本地提交即停止。
  for (auto tid : committing_tids) {
    auto q = cached_pending_update.find(tid);
    // 同号更新优先返回准备表中的新描述。
    if (q != cached_pending_update.end() && q->second.snapid == snapid) {
      result = &q->second;
      break;
    }

    auto r = cached_pending_destroy.find(tid);
    // 已知删除会遮蔽全量表中的旧记录。
    if (r != cached_pending_destroy.end() && r->second.first == snapid) {
      result = NULL;
      break;
    }
  }

  dout(10) << __func__ << " snapid " << snapid << " -> " << result <<  dendl;
  return result;
}

// 按指定快照号批量合成记录，再并入调用者已有的域信息。
void SnapClient::get_snap_infos(map<snapid_t, const SnapInfo*>& infomap,
			        const set<snapid_t>& snaps) const
{
  // 与单项查询相同，调用前须已取得表副本。
  ceph_assert(cached_version > 0);

  // 无候选时保持调用方的输出表不变。
  if (snaps.empty())
    return;

  map<snapid_t, const SnapInfo*> result;
  // 仅收集请求范围内在全量表中可找到的记录。
  for (auto p : snaps) {
    auto it = cached_snaps.find(p);
    if (it != cached_snaps.end())
      result[p] = &it->second;
  }

  // 在临时结果中逐项应用提交，避免删除调用方原有条目。
  for (auto tid : committing_tids) {
    auto q = cached_pending_update.find(tid);
    if (q != cached_pending_update.end()) {
      // 用准备记录补充或替换本次查询命中的快照。
      if (snaps.count(q->second.snapid))
	result[q->second.snapid] = &q->second;
    }

    auto r = cached_pending_destroy.find(tid);
    // 本地已删除的快照不再加入本次结果。
    if (r != cached_pending_destroy.end())
      result.erase(r->second.first);
  }

  // 插入时不覆盖调用者已经收集到的同号记录。
  infomap.insert(result.begin(), result.end());
}

int SnapClient::dump_cache(Formatter *f) const
{
  if (!is_synced()) {
    dout(5) << "dump_cache: not synced" << dendl;
    return -EINVAL;
  }

  map<snapid_t, const SnapInfo*> snaps;
  for (auto& p : cached_snaps)
    snaps[p.first] = &p.second;

  for (auto tid : committing_tids) {
    auto q = cached_pending_update.find(tid);
    if (q != cached_pending_update.end())
      snaps[q->second.snapid] = &q->second;

    auto r = cached_pending_destroy.find(tid);
    if (r != cached_pending_destroy.end())
      snaps.erase(r->second.first);
  }

  f->open_object_section("snapclient");

  f->dump_int("last_created", get_last_created());
  f->dump_int("last_destroyed", get_last_destroyed());

  f->open_array_section("snaps");
  for (auto p : snaps) {
    f->open_object_section("snap");
    p.second->dump(f);
    f->close_section();
  }
  f->close_section();

  f->close_section();

  return 0;
}
