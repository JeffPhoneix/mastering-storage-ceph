// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "ConnectionTracker.h"
#include "common/Formatter.h"
#include "common/dout.h"
#include "include/ceph_assert.h"
#include "include/cephfs/keys_and_values.h"
#include "include/container_ios.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, rank, epoch, version)

static std::ostream& _dgraph_prefix(std::ostream *_dout, CephContext *cct) {
  return *_dout << "DirectedGraph ";
}

static std::ostream& _prefix(std::ostream *_dout, int rank, epoch_t epoch, uint64_t version) {
  return *_dout << "rank: " << rank << " version: "<< version << " ConnectionTracker(" << epoch << ") ";
}

std::ostream& operator<<(std::ostream&o, const ConnectionReport& c) {
  o << "rank=" << c.rank << ",epoch=" << c.epoch << ",version=" << c.epoch_version
    << ", current links: " << c.current << ", history: " << c.history;
  return o;
}

std::ostream& operator<<(std::ostream& o, const ConnectionTracker& c) {
  o << "rank=" << c.rank << ", epoch=" << c.epoch << ", version=" << c.version
    << ", half_life=" << c.half_life << ", reports: " << c.peer_reports;
  return o;
}

// 为合并路径取得可写报告，返回的指针借用表内元素。
ConnectionReport *ConnectionTracker::reports(int p)
{
  // 按原始观察者查找，消息发送者可能只是转发者。
  auto i = peer_reports.find(p);
  // 首次见到该作者时需要一个零版本的比较基准。
  if (i == peer_reports.end()) {
    // 本机报告只能由本地发布路径建立。
    ceph_assert(p != rank);
    // 默认报告的轮次和序号都是零，尚未采纳对方内容。
    auto[j,k] = peer_reports.insert(std::pair<int,ConnectionReport>(p,ConnectionReport()));
    i = j;
  }
  return &i->second;
}

// 只读查找不会因查询陌生编号而扩大报告表。
const ConnectionReport *ConnectionTracker::reports(int p) const
{
  auto i = peer_reports.find(p);
  // 用空指针区分缺失报告和已有的零分报告。
  if (i == peer_reports.end()) {
    return NULL;
  }
  return &i->second;
}

// 逐作者合并一份可能包含多跳转发数据的跟踪器。
void ConnectionTracker::receive_peer_report(const ConnectionTracker& o)
{
  ldout(cct, 30) << __func__ << dendl;
  // 每个作者独立判断新旧，整条消息没有统一的新鲜度。
  for (auto& i : o.peer_reports) {
    const ConnectionReport& report = i.second;
    // 忽略回传的本机副本和身份无效的观察者。
    if (i.first == rank || i.first < 0) {
      continue;
    }
    // 首次合并也沿用同一套版本比较规则。
    ConnectionReport& existing = *reports(i.first);
    // 先比选举轮次，同轮只接收严格更新的序号，重复和乱序副本均跳过。
    if (report.epoch > existing.epoch ||
	(report.epoch == existing.epoch &&
	 report.epoch_version > existing.epoch_version)) {
      ldout(cct, 30) << " new peer_report is more updated" << dendl;
      ldout(cct, 30) << "existing: " << existing << dendl;
      ldout(cct, 30) << "new: " << report << dendl;
      // 整份替换以保持当前状态、历史分和版本来自同次发布。
      existing = report;
    }
  }
  // 即使本机序号未变，下一条消息也要重新编码合并后的作者表。
  encoding.clear();
}

// 为有效的本机报告开启新轮次，保留跨轮积累的链路分数。
bool ConnectionTracker::increase_epoch(epoch_t e)
{
  ldout(cct, 30) << __func__ << " to " << e << dendl;
  // 未取得编号或轮次未前进时返回假，原版本和缓存不动。
  if (e > epoch && rank >= 0) {
    // 同时重置工作副本和跟踪器序号，下一次采样从一开始。
    my_reports.epoch_version = version = 0;
    my_reports.epoch = epoch = e;
    // 把新轮次发布到编码实际读取的作者表。
    peer_reports[rank] = my_reports;
    // 旧缓存仍带上一轮版本，不能随新轮次写入。
    encoding.clear();
    return true;
  }
  ldout(cct, 10) << "Either got a report from a rank -1 or our epoch is >= to "
    << e << " not increasing our epoch!" << dendl;
  return false;
}

// 在本地样本或编号变化后发布新版本。
void ConnectionTracker::increase_version()
{
  ldout(cct, 30) << __func__ << " to " << version+1 << dendl;
  // 身份未定时跳过发布，也不会触发定期保存。
  if (rank >= 0) {
    // 先使旧编码失效，以便保存回调能读到这次变化。
    encoding.clear();
    ++version;
    // 先标记序号再复制，避免传播新分数时仍携带旧版本。
    my_reports.epoch_version = version;
    peer_reports[rank] = my_reports;
    // 间隔按本轮发布次数计算，换轮清零本身不会触发这里。
    if ((version % persist_interval) == 0 ) {
      ldout(cct, 30) << version << " % " << persist_interval << " == 0" << dendl;
      // 由 Elector 单独同步写入分数，不推进选举轮次。
      owner->persist_connectivity_scores();
    }
  } else {
      ldout(cct, 10) << "Got a report from a rank -1, not increasing our version!" << dendl;
  }
}

// 把本次新增的连通时长折入本机对目标的观察。
void ConnectionTracker::report_live_connection(int peer_rank, double units_alive)
{
  ldout(cct, 30) << __func__ << " peer_rank: " << peer_rank << " units_alive: " << units_alive << dendl;
  ldout(cct, 30) << "my_reports before: " << my_reports << dendl;
  // 启动期间编号可能碰撞，不能把自己当作探测目标。
  if (peer_rank == rank) {
    lderr(cct) << "Got a report from my own rank, hopefully this is startup weirdness, dropping" << dendl;
    return;
  }
  // 未映射到成员的目标不能进入按编号索引的历史表。
  if (peer_rank < 0) {
    ldout(cct, 10) << "Got a report from a rank -1, not adding that to our report!" << dendl;
    return;
  }  
  // we need to "auto-initialize" to 1, do shenanigans
  auto i = my_reports.history.find(peer_rank);
  // 首次连通以满分起算，已有目标则沿用断连前后的累计值。
  if (i == my_reports.history.end()) {
    ldout(cct, 30) << "couldn't find: " << peer_rank
      << " in my_reports.history" << "... inserting: "
      << "(" << peer_rank << ", 1" << dendl;
    auto[j,k] = my_reports.history.insert(std::pair<int,double>(peer_rank,1.0));
    i = j;
  }
  double& pscore = i->second;
  ldout(cct, 30) << "adding new pscore to my_reports" << dendl;
  // 以连通秒数占两倍半衰期的比例将旧分拉向一。
  pscore = pscore * (1 - units_alive / (2 * half_life)) +
    (units_alive / (2 * half_life));
  // 长样本可能越过上界，发布前封顶。
  pscore = std::min(pscore, 1.0);
  // 即使初始化时长为零也要标记当前可达。
  my_reports.current[peer_rank] = true;

  // 状态与分数都就绪后再递增发布序号。
  increase_version();
  ldout(cct, 30) << "my_reports after: " << my_reports << dendl;
}

// 对本次新增的失联时段扣分，保留历史供重连时继续更新。
void ConnectionTracker::report_dead_connection(int peer_rank, double units_dead)
{
  ldout(cct, 30) << __func__ << " peer_rank: " << peer_rank << " units_dead: " << units_dead << dendl;
  ldout(cct, 30) << "my_reports before: " << my_reports << dendl;
  // 跳过指向本机的超时，避免污染自己的观察表。
  if (peer_rank == rank) {
    lderr(cct) << "Got a report from my own rank, hopefully this is startup weirdness, dropping" << dendl;
    return;
  }
  // 负编号无法与后续有效成员对应。
  if (peer_rank < 0) {
    ldout(cct, 10) << "Got a report from a rank -1, not adding that to our report!" << dendl;
    return;
  }
  // we need to "auto-initialize" to 1, do shenanigans
  auto i = my_reports.history.find(peer_rank);
  // 首次观察即超时也从一开始扣除该段损失。
  if (i == my_reports.history.end()) {
    ldout(cct, 30) << "couldn't find: " << peer_rank
    << " in my_reports.history" << "... inserting: "
    << "(" << peer_rank << ", 1" << dendl;
    auto[j,k] = my_reports.history.insert(std::pair<int,double>(peer_rank,1.0));
    i = j;
  }
  double& pscore = i->second;
  ldout(cct, 30) << "adding new pscore to my_reports" << dendl;
  // 先按失联秒数衰减旧值，再减去同样的时间权重。
  pscore = pscore * (1 - units_dead / (2 * half_life)) -
    (units_dead / (2*half_life));
  // 扣到零以下时截断，防止对总分产生负贡献。
  pscore = std::max(pscore, 0.0);
  // 当前断开立即排除这条评分，即使历史仍为正。
  my_reports.current[peer_rank] = false;
  
  // 发布断连结果，让转发方可以覆盖较早的连通报告。
  increase_version();
  ldout(cct, 30) << "my_reports after: " << my_reports << dendl;
}

// 汇总指向候选者的可用链路，返回总和及条数。
void ConnectionTracker::get_total_connection_score(int peer_rank, double *rating,
						    int *live_count) const
{
  ldout(cct, 30) << __func__ << dendl;
  // 两个输出指针都必须有效，无贡献时结果为零。
  *rating = 0;
  *live_count = 0;
  double rate = 0;
  int live = 0;

  // 每个观察者至多贡献一份指向目标的评分。
  for (const auto& i : peer_reports) { // loop through all the scores
    // 排除候选者自己的报告，避免把自评计入支持度。
    if (i.first == peer_rank) { // ... except the ones it has for itself, of course!
      continue;
    }
    const auto& report = i.second;
    // 取同一目标的历史和当前状态，依赖写入端成对维护两个键。
    auto score_i = report.history.find(peer_rank);
    auto live_i = report.current.find(peer_rank);
    // 从未观察过该目标的作者不贡献分数或条数。
    if (score_i != report.history.end()) {
      // 只计当前可达的边，历史分为零时仍增加可达条数。
      if (live_i->second) {
	rate += score_i->second;
	++live;
      }
    }
  }
  // 分数不按条数平均，选举比较直接使用总和。
  *rating = rate;
  *live_count = live;
}

// 本机换号后重新发布，避免同一作者占用两个位置。
void ConnectionTracker::notify_rank_changed(int new_rank)
{
  ldout(cct, 20) << __func__ << " to " << new_rank << dendl;
  // 编号未变时保留已有版本和编码。
  if (new_rank == rank) return;
  ldout(cct, 20) << "peer_reports before: " << peer_reports << dendl;
  // 同时移除旧身份及新编号上可能残留的其他作者。
  peer_reports.erase(rank);
  peer_reports.erase(new_rank);
  // 对齐工作副本和跟踪器的发布键。
  my_reports.rank = new_rank;
  rank = new_rank;
  // 即便新编号无效、无法发布，也要废弃先前编码。
  encoding.clear();
  ldout(cct, 20) << "peer_reports after: " << peer_reports << dendl;

  // 用新身份重新插入本机报告并推进序号。
  increase_version();
}

// 删除成员时按升序填补编号空位，分别处理观察目标与报告作者。
void ConnectionTracker::notify_rank_removed(int rank_removed, int new_rank)
{
  ldout(cct, 20) << __func__ << " " << rank_removed
    << " new_rank: " << new_rank << dendl;
  ldout(cct, 20) << "my_reports before: " << my_reports << dendl;
  ldout(cct, 20) << "peer_reports before: " << peer_reports << dendl;
  ldout(cct, 20) << "my rank before: " << rank << dendl;

  // 编号变化会影响整个序列化结果。
  encoding.clear();
  size_t starting_size_current = my_reports.current.size();
  // Lets adjust everything in my report.
  // 同步删除本机对离开成员的当前判断和历史分。
  my_reports.current.erase(rank_removed);
  my_reports.history.erase(rank_removed);
  // 只移动严格大于被删编号的目标，较小编号保持原义。
  auto ci = my_reports.current.upper_bound(rank_removed);
  auto hi = my_reports.history.upper_bound(rank_removed);
  // 两张表的迭代器同步向前，每次把一对记录左移一位。
  while (ci != my_reports.current.end()) {
    // 同一目标的状态和分数必须落到相同的新键。
    ceph_assert(ci->first == hi->first);
    my_reports.current[ci->first - 1] = ci->second;
    my_reports.history[hi->first - 1] = hi->second;
    // 先取得后继再删除旧键，避免迭代器失效。
    my_reports.current.erase(ci++);
    my_reports.history.erase(hi++);
  }
  // 目标原本可能未被观察，表长只能不变或减少一项。
  ceph_assert((my_reports.current.size() == starting_size_current) ||
    (my_reports.current.size() + 1 == starting_size_current));

  size_t starting_size = peer_reports.size();
  // 保留被删作者之后的起点，删除该作者不会使后继失效。
  auto pi = peer_reports.upper_bound(rank_removed);
  // Remove the target rank and adjust everything that comes after.
  // Note that we don't adjust current and history for our peer_reports
  // because it is better to rely on our peers on that information.
  peer_reports.erase(rank_removed);
  // 这里只迁移外层作者键，远端报告内部的目标表留待作者刷新。
  while (pi != peer_reports.end()) {
    peer_reports[pi->first - 1] = pi->second; // copy content of next rank to ourself.
    peer_reports.erase(pi++); // destroy our next rank and move on.
  }

  // 检查压缩过程没有额外覆盖其他作者。
  ceph_assert((peer_reports.size() == starting_size) ||
	  (peer_reports.size() + 1 == starting_size));

  // Trust the caller's new_rank from the monmap rather than trying to compute it.
  // This handles cases where multiple ranks are removed simultaneously.
  // 多个成员一起移除时直接采用宿主查到的最终编号。
  rank = new_rank;
  my_reports.rank = new_rank;

  ldout(cct, 20) << "my rank after: " << rank << dendl;
  ldout(cct, 20) << "peer_reports after: " << peer_reports << dendl;
  ldout(cct, 20) << "my_reports after: " << my_reports << dendl;

  // 发布本机已经调整目标编号的工作副本。
  increase_version();
}

#undef dout_prefix
#define dout_prefix _dgraph_prefix(_dout, cct)

void DirectedGraph::add_outgoing_edge(unsigned from, unsigned to)
{
  if (outgoing_edges[from].find(to) == outgoing_edges[from].end()) {
    outgoing_edges[from].insert(to);
  } else {
    ldout(cct, 30) << "Outgoing edge from " << from << " to " << to
      << " already exists in the graph" << dendl;
  }
}

void DirectedGraph::add_incoming_edge(unsigned to, unsigned from)
{
  if (incoming_edges[to].find(from) == incoming_edges[to].end()) {
    incoming_edges[to].insert(from);
  } else {
    ldout(cct, 30) << "Incoming edge to " << to << " from " << to
      << " already exists in the graph" << dendl;
  }
}

bool DirectedGraph::has_outgoing_edge(unsigned from, unsigned to) const
{
  auto from_it = outgoing_edges.find(from);
  if (from_it == outgoing_edges.end()) {
    ldout(cct, 30) << "Node " << from
      << " has no outgoing edges" << dendl;
    return false;
  }
  return from_it->second.find(to) != from_it->second.end();
}

bool DirectedGraph::has_incoming_edge(unsigned to, unsigned from) const
{
  auto to_it = incoming_edges.find(to);
  if (to_it == incoming_edges.end()) {
    ldout(cct, 30) << "Node " << to
      << " has no incoming edges" << dendl;
    return false;
  }
  return to_it->second.find(from) != to_it->second.end();
}

#undef dout_prefix
#define dout_prefix _prefix(_dout, rank, epoch, version)

std::set<std::pair<unsigned, unsigned>> ConnectionTracker::get_netsplit(
  std::set<unsigned> &mons_down)
{
    ldout(cct, 30) << __func__ << dendl;
    /*
      * The netsplit detection algorithm is as follows:
      * 1. Build a directed connectivity graph from peer reports and my reports,
      *    excluding down monitors.
      * 2. Find missing connections (partitions).
      * 3. Return the set of pairs of monitors that are in a netsplit.
      * O(m^2) time complexity, where m is the number of monitors.
      * O(m^2) space complexity.
    */
    // Step 1: Build a directed connectivity graph
    // from peer reports and my reports. Exclude down monitors.
    // peer_reports:
    // 1: {current={0:true,2:true},history={0:0.93,2:0.99},epoch=1,epoch_version=1},
    // 2: {current={0:true,1:true},history={0:0.93,1:0.85},epoch=1,epoch_version=1}
    // O(m^2) time complexity, where m is the number of monitors
    auto mons_down_end = mons_down.end();
    peer_reports[rank] = my_reports;
    DirectedGraph bdg(cct);
    for (const auto& [reporter_rank, report] : peer_reports) {
      if (reporter_rank < 0) continue;
      if (mons_down.find(reporter_rank) != mons_down_end) {
        ldout(cct, 30) << "Skipping down monitor: " << reporter_rank << dendl;
        continue;
      }
      for (const auto& [peer_rank, is_connected] : report.current) {
        if (peer_rank < 0) continue;
        if (mons_down.find(peer_rank) != mons_down_end) {
          ldout(cct, 30) << "Skipping down monitor: " << peer_rank << dendl;
          continue;
        }
        if (is_connected) {
          bdg.add_outgoing_edge(reporter_rank, peer_rank);
          bdg.add_incoming_edge(peer_rank, reporter_rank);
        }
      }
    }
    // For debugging purposes:
    if (cct->_conf->subsys.should_gather(ceph_subsys_mon, 30)) {
      ldout(cct, 30) << "Directed graph: " << dendl;

      ldout(cct, 30) << "Outgoing edges: {";
      bool outer_first = true;
      for (const auto& [node, edges] : bdg.outgoing_edges) {
        if (!outer_first) *_dout << ", ";
        outer_first = false;
        *_dout << node << " -> {";
        bool inner_first = true;
        for (const auto& edge : edges) {
          if (!inner_first) *_dout << ", ";
          inner_first = false;
          *_dout << edge;
        }
        *_dout << "}";
      }
      *_dout << "}" << dendl;

      ldout(cct, 30) << "Incoming edges: {";
      bool outer_first = true;
      for (const auto& [node, edges] : bdg.incoming_edges) {
        if (!outer_first) *_dout << ", ";
        outer_first = false;
        *_dout << node << " <- {";
        bool inner_first = true;
        for (const auto& edge : edges) {
          if (!inner_first) *_dout << ", ";
          inner_first = false;
          *_dout << edge;
        }
        *_dout << "}";
      }
      *_dout << "}" << dendl;
    }
    // Step 2: Find missing connections (partitions)
    // Only consider it a partition if both node and peer doesn't
    // have edges to each other AND have > 0 incoming edges.
    // looping through incoming edges garantees that we are not
    // considering a node without incoming edges as a partition.
    // As for nodes that are not in quourm, they are already exlcuded
    // in the previous step.
    // O(m^2) time complexity, where m is the number of monitors
    std::set<std::pair<unsigned, unsigned>> nsp_pairs;
    for (const auto& [node, _] : bdg.incoming_edges) {
      for (const auto& [peer, _] : bdg.incoming_edges) {
        // Skip self-connections
        if (node == peer) continue;
        // Check for bidirectional communication failure
        if (!bdg.has_outgoing_edge(node, peer) &&
            !bdg.has_outgoing_edge(peer, node) &&
            !bdg.has_incoming_edge(node, peer) &&
            !bdg.has_incoming_edge(peer, node)) {
            // Normalize order to avoid duplicates
            unsigned first = std::min(node, peer);
            unsigned second = std::max(node, peer);
            nsp_pairs.insert(std::make_pair(first, second));
        }
      }
    }
    // For debugging purposes:
    if (cct->_conf->subsys.should_gather(ceph_subsys_mon, 30)) {
      ldout(cct, 30) << "Netsplit pairs: {";
      bool first = true;
      for (const auto& nsp_pair : nsp_pairs) {
        if (!first) *_dout << ", ";
        first = false;
        *_dout << "(" << nsp_pair.first << ", " << nsp_pair.second << ")";
      }
      *_dout << "}" << dendl;
    }
    return nsp_pairs;
}

// 启动时粗查存储中的身份和索引能否继续沿用。
bool ConnectionTracker::is_clean(int mon_rank, int monmap_size)
{
  ldout(cct, 30) << __func__ << dendl;
  // check consistency between our rank according
  // to monmap and our rank according to our report.
  // 两处本机身份任一与 monmap 不符都需要宿主清空报告。
  if (rank != mon_rank ||
    my_reports.rank != mon_rank) {
    return false;
  } else if (!peer_reports.empty()){
    // 非空时才可读取最大作者键。
    // if peer_report max rank is greater than monmap max rank
    // then there is a problem.
    // 只检查作者编号上界，不逐条验证每份报告的目标或覆盖率。
    if (peer_reports.rbegin()->first > monmap_size - 1) return false;
  }
  return true;
}

// 将本地保存和消息交换共用的状态写成同一种格式。
void ConnectionTracker::encode(bufferlist &bl) const
{
  ENCODE_START(1, 1, bl);
  // 先记录跟踪器身份及版本，再写权重参数和完整作者表。
  encode(rank, bl);
  encode(epoch, bl);
  encode(version, bl);
  encode(half_life, bl);
  // 本机内容依赖发布时写入的表项，无单独的工作副本字段。
  encode(peer_reports, bl);
  ENCODE_FINISH(bl);
}

// 从存储或消息恢复跟踪器，保留构造时绑定的宿主。
void ConnectionTracker::decode(bufferlist::const_iterator& bl) {
  // 解码前清掉旧报告，防止混入上一份拓扑。
  clear_peer_reports();
  encoding.clear();

  DECODE_START(1, bl);
  decode(rank, bl);
  decode(epoch, bl);
  decode(version, bl);
  // 编码内的衰减参数会覆盖构造时的初值。
  decode(half_life, bl);
  decode(peer_reports, bl);
  DECODE_FINISH(bl);
  // 仅有效身份恢复工作副本，缺少对应键时下标运算会建立默认报告。
  if (rank >=0)
    my_reports = peer_reports[rank];
}

// 为连续发送或保存复用同一份序列化结果。
const bufferlist& ConnectionTracker::get_encoded_bl()
{
  // 更新路径清空缓存后，首次读取才承担编码开销。
  if (!encoding.length()) {
    encode(encoding);
  }
  return encoding;
}

void ConnectionReport::dump(ceph::Formatter *f) const
{
  f->dump_int("rank", rank);
  f->dump_int("epoch", epoch);
  f->dump_int("version", epoch_version);
  f->open_array_section("peer_scores");
  for (auto i : history) {
    f->open_object_section("peer");
    f->dump_int("peer_rank", i.first);
    f->dump_float("peer_score", i.second);
    f->dump_bool("peer_alive", current.find(i.first)->second);
    f->close_section(); // peer
  }
  f->close_section(); // peer scores
}

std::list<ConnectionReport> ConnectionReport::generate_test_instances()
{
  std::list<ConnectionReport> o;
  o.emplace_back();
  o.emplace_back();
  o.back().rank = 1;
  o.back().epoch = 2;
  o.back().epoch_version = 3;
  o.back().current[0] = true;
  o.back().history[0] = .4;
  return o;
}

void ConnectionTracker::dump(ceph::Formatter *f) const
{
  f->dump_int("rank", rank);
  f->dump_int("epoch", epoch);
  f->dump_int("version", version);
  f->dump_float("half_life", half_life);
  f->dump_int("persist_interval", persist_interval);
  f->open_array_section("reports");
  for (const auto& i : peer_reports) {
    f->open_object_section("report");
    i.second.dump(f);
    f->close_section(); // report
  }
  f->close_section(); // reports
}

std::list<ConnectionTracker> ConnectionTracker::generate_test_instances()
{
  std::list<ConnectionTracker> o;
  o.emplace_back();
  o.emplace_back();
  ConnectionTracker& e = o.back();
  e.rank = 2;
  e.epoch = 3;
  e.version = 4;
  e.peer_reports[0];
  e.peer_reports[1];
  e.my_reports = e.peer_reports[2];
  return o;
}
