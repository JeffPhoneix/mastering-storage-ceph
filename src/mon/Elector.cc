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

#include "Elector.h"
#include "Monitor.h"

#include "common/debug.h"
#include "common/Timer.h"
#include "include/Context.h"
#include "MonitorDBStore.h"
#include "messages/MMonElection.h"
#include "messages/MMonPing.h"
#include "msg/Messenger.h"

#include "common/config.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, get_epoch())
using std::cerr;
using std::cout;
using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::setfill;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;
using std::unique_ptr;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;
static ostream& _prefix(std::ostream *_dout, Monitor *mon, epoch_t epoch) {
  return *_dout << "mon." << mon->name << "@" << mon->rank
		<< "(" << mon->get_state_name()
		<< ").elector(" << epoch << ") ";
}

// 用 Monitor 的配置绑定策略、实时跟踪器及探测周期，随后恢复本地报告。
Elector::Elector(Monitor *m, int strategy) : logic(this, static_cast<ElectionLogic::election_strategy>(strategy),
						   &peer_tracker,
						   m->cct->_conf.get_val<double>("mon_elector_ignore_propose_margin"),
						   m->cct),
					     peer_tracker(this, m->rank,
					    m->cct->_conf.get_val<uint64_t>("mon_con_tracker_score_halflife"),
					    m->cct->_conf.get_val<uint64_t>("mon_con_tracker_persist_interval"), m->cct),
			       ping_timeout(m->cct->_conf.get_val<double>("mon_elector_ping_timeout")),
			       PING_DIVISOR(m->cct->_conf.get_val<uint64_t>("mon_elector_ping_divisor")),
			       mon(m), elector(this) {
  bufferlist bl;
  // 这里读取评分，选举轮次另由逻辑层起选时恢复。
  mon->store->get(Monitor::MONITOR_NAME, "connectivity_scores", bl);
  // 没有保存内容时沿用构造出的空跟踪器。
  if (bl.length()) {
    bufferlist::const_iterator bi = bl.begin();
    // 在已有实例上解码，保留宿主回调及本地保存间隔。
    peer_tracker.decode(bi);
  }
}


// 把选举轮次及此刻的报告放入同一个本地事务。
void Elector::persist_epoch(epoch_t e)
{
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 轮次用于下次起选时辨认未完成的竞选。
  t->put(Monitor::MONITOR_NAME, "election_epoch", e);
  // 直接复用跟踪器当前编码，使评分与轮次一同保存。
  t->put(Monitor::MONITOR_NAME, "connectivity_scores", peer_tracker.get_encoded_bl());
  // 同步提交给本机数据库，底层写失败会中止进程，此处不收集远端确认。
  mon->store->apply_transaction(t);
}

// 达到发布间隔时单独保存评分，避免每次心跳都写选举轮次。
void Elector::persist_connectivity_scores()
{
  dout(20) << __func__ << dendl;
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 读取刚发布的报告编码，写入与轮次更新共用的键。
  t->put(Monitor::MONITOR_NAME, "connectivity_scores", peer_tracker.get_encoded_bl());
  // 此路径同样等待本地同步提交返回。
  mon->store->apply_transaction(t);
}

// 读取本机上次持久化的选举轮次。
epoch_t Elector::read_persisted_epoch() const
{
  return mon->store->get(Monitor::MONITOR_NAME, "election_epoch");
}

// 在首轮自荐前实际写入探测键以确认数据库可写。
void Elector::validate_store()
{
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 探测值与投票无关，不覆盖正式轮次。
  t->put(Monitor::MONITOR_NAME, "election_writeable_test", rand());
  // 同步等待写操作并要求结果非负。
  int r = mon->store->apply_transaction(t);
  ceph_assert(r >= 0);
}

// 按当前 quorum 判断来者是否属于圈外成员。
bool Elector::is_current_member(int rank) const
{
  return mon->quorum.count(rank);
}

// 让 Monitor 先等待在途写并重置状态，再回调本机起选。
void Elector::trigger_new_election()
{
  mon->start_election();
}

// 获取宿主当前编号，供策略比较和自票使用。
int Elector::get_my_rank() const
{
  return mon->rank;
}

// 未曾入群且未能胜选时回到引导流程重新发现集群。
void Elector::reset_election()
{
  mon->bootstrap();
}

// 按历史入群标志决定超时恢复方式，当前可能已不在 quorum。
bool Elector::ever_participated() const
{
  return mon->has_ever_joined;
}

// 计票分母取整张成员表，不能只统计已回复者。
unsigned Elector::paxos_size() const
{
  return mon->monmap->size();
}

// 关闭时撤销竞选期限，各探测回调另由 Monitor 的关闭状态拦截。
void Elector::shutdown()
{
  cancel_timer();
}

// 将轮次变化同步给 Monitor，让它退出上一轮角色。
void Elector::notify_bump_epoch()
{
  // 若 Paxos 正在写，宿主会暂放 Monitor 锁等待存储刷新，以便完成回调取锁。
  mon->join_election();
}

// 向每个其他成员发送同轮提议，同时传递实时报告和可选的固定快照。
void Elector::propose_to_peers(epoch_t e, bufferlist& logic_bl)
{
  // bcast to everyone else
  // 按 monmap 全部编号广播，覆盖尚未进入 quorum 的成员。
  for (unsigned i=0; i<mon->monmap->size(); ++i) {
    // 自票已在逻辑层登记，无需给自己发消息。
    if ((int)i == mon->rank) continue;
    // 每个收件人有独立消息，评分区用于合并各作者最新报告。
    MMonElection *m =
      new MMonElection(MMonElection::OP_PROPOSE, e,
		       peer_tracker.get_encoded_bl(),
		       logic.strategy, mon->monmap);
    // 连通策略把本轮固定视图放在共享区，其他策略可为空。
    m->sharing_bl = logic_bl;
    // 声明本机 Monitor 能力与发行版本供接收方检查。
    m->mon_features = ceph::features::mon::get_supported();
    m->mon_release = ceph_release();
    // 将消息交给 Monitor 发送，此时尚未获得对方选票。
    mon->send_mon_message(m, i);
  }  
}

// 在提议发出后初始化本轮能力汇总和等待期限。
void Elector::_start()
{
  // 清除上一轮支持者，避免把旧能力带入新 quorum。
  peer_info.clear();
  // 本机没有远端连接，以全特性位作为求交起点。
  peer_info[mon->rank].cluster_features = CEPH_FEATURES_ALL;
  peer_info[mon->rank].mon_release = ceph_release();
  peer_info[mon->rank].mon_features = ceph::features::mon::get_supported();
  // 自票也需要元数据，胜选时和远端确认一同汇总。
  mon->collect_metadata(&peer_info[mon->rank].metadata);
  // 启动正常计票期限，到期后允许按严格多数结束。
  reset_timer();
}

// 向选定候选者确认本轮支持并等待其宣告。
void Elector::_defer_to(int who)
{
  // 确认携带当前轮次和实时评分，供候选者更新观察。
  MMonElection *m = new MMonElection(MMonElection::OP_ACK, get_epoch(),
				     peer_tracker.get_encoded_bl(),
				     logic.strategy, mon->monmap);
  // 声明本机支持的能力和发行版本。
  m->mon_features = ceph::features::mon::get_supported();
  m->mon_release = ceph_release();
  // 附上本机元数据，胜者可据此准备后续事务。
  mon->collect_metadata(&m->metadata);

  // 确认只发给本轮选择的候选者。
  mon->send_mon_message(m, who);
  
  // set a timer
  // 等待胜选比正常计票多一秒，给对方留出宣告时间。
  reset_timer(1.0);  // give the leader some extra time to declare victory
}


// 用新的截止事件替换原事件，附加时长按秒计算。
void Elector::reset_timer(double plus)
{
  // set the timer
  // 先取消旧事件，避免上一次等待提前结束本轮。
  cancel_timer();
  /**
   * This class is used as the callback when the expire_event timer fires up.
   *
   * If the expire_event is fired, then it means that we had an election going,
   * either started by us or by some other participant, but it took too long,
   * thus expiring.
   *
   * When the election expires, we will check if we were the ones who won, and
   * if so we will declare victory. If that is not the case, then we assume
   * that the one we defered to didn't declare victory quickly enough (in fact,
   * as far as we know, we may even be dead); so, just propose ourselves as the
   * Leader.
   */
  // 定时器使用 Monitor 锁，与消息计票串行，关闭后上下文跳过回调。
  expire_event = mon->timer.add_event_after(
    g_conf()->mon_election_timeout + plus,
    new C_MonContext{mon, [this](int) {
	// 到期时读取当下的自荐和确认状态，再决定胜选或重试。
	logic.end_election_period();
      }});
}


// 取消记录中的选举事件并清空句柄。
void Elector::cancel_timer()
{
  // 没有保存事件时允许重复取消。
  if (expire_event) {
    // 通过定时器移除仍在排队的回调，不能直接释放上下文。
    mon->timer.cancel_event(expire_event);
    expire_event = 0;
  }
}

// 把消息中的评分区解成短期视图，按报告作者分别合并。
void Elector::assimilate_connection_reports(const bufferlist& tbl)
{
  dout(10) << __func__ << dendl;
  // 远端视图不绑定本机持久化回调。
  ConnectionTracker pct(tbl, mon->cct);
  // 只复制更新的报告，临时跟踪器离开作用域即可销毁。
  peer_tracker.receive_peer_report(pct);
}

// 用真实支持者确定共同能力，发送宣告后切换本机角色。
void Elector::message_victory(const std::set<int>& quorum)
{
  // 从本机支持范围开始求交，任何成员都可以缩小结果。
  uint64_t cluster_features = CEPH_FEATURES_ALL;
  mon_feature_t mon_features = ceph::features::mon::get_supported();
  map<int,Metadata> metadata;
  ceph_release_t min_mon_release{ceph_release_t::unknown};
  // 只遍历已确认本机的成员，未入选者的能力不影响本轮。
  for (auto id : quorum) {
    auto i = peer_info.find(id);
    // 自票与远端票都必须已有对应记录。
    ceph_assert(i != peer_info.end());
    auto& info = i->second;
    // 连接特性与 Monitor 协议特性分别求交。
    cluster_features &= info.cluster_features;
    mon_features &= info.mon_features;
    // 元数据按成员保留，不能像特性位一样合并。
    metadata[id] = info.metadata;
    // 用首个已知版本初始化，再取成员中较低的版本。
    if (min_mon_release == ceph_release_t::unknown ||
	info.mon_release < min_mon_release) {
      min_mon_release = info.mon_release;
    }
  }

  // 已决定胜选，取消等待确认的超时事件。
  cancel_timer();
  

  // tell everyone!
  // 只将结果发送给组成新 quorum 的支持者。
  for (set<int>::iterator p = quorum.begin();
       p != quorum.end();
       ++p) {
    // 本机通过后面的直接调用安装结果。
    if (*p == mon->rank) continue;
    // 宣告带上已推进的结束轮次和可继续传播的评分。
    MMonElection *m = new MMonElection(MMonElection::OP_VICTORY, get_epoch(),
				       peer_tracker.get_encoded_bl(),
				       logic.strategy, mon->monmap);
    // 各接收者获得相同的成员集合和协商结果。
    m->quorum = quorum;
    m->quorum_features = cluster_features;
    m->mon_features = mon_features;
    // 胜选消息的共享区改放按共同能力生成的命令集。
    m->sharing_bl = mon->get_local_commands_bl(mon_features);
    m->mon_release = min_mon_release;
    // 交给消息层后继续通知下一名成员，不等待对方切换完成。
    mon->send_mon_message(m, *p);
  }

  // tell monitor
  // 本机安装 quorum 并初始化 Paxos，后续更新仍需当前 quorum 全员接受。
  mon->win_election(get_epoch(), quorum,
                    cluster_features, mon_features, min_mon_release,
		    metadata);
}


// 先检查提议者兼容性，再把借用的评分快照传给选举逻辑。
void Elector::handle_propose(MonOpRequestRef op)
{
  op->mark_event("elector:handle_propose");
  auto m = op->get_req<MMonElection>();
  dout(5) << "handle_propose from " << m->get_source() << dendl;
  // 策略比较使用消息源编号。
  int from = m->get_source().num();

  // 提议只应出现在奇数竞选轮。
  ceph_assert(m->epoch % 2 == 1); // election
  // 分开取得连接层与 Monitor 协议层必须具备的特性。
  uint64_t required_features = mon->get_required_features();
  mon_feature_t required_mon_features = mon->get_required_mon_features();

  dout(10) << __func__ << " required features " << required_features
           << " " << required_mon_features
           << ", peer features " << m->get_connection()->get_features()
           << " " << m->mon_features
           << dendl;

  // 只检查本机要求却未协商出的位，额外支持的位不构成冲突。
  if ((required_features ^ m->get_connection()->get_features()) &
      required_features) {
    dout(5) << " ignoring propose from mon" << from
	    << " without required features" << dendl;
    // 连接能力不足时回绝并停止本次提议处理。
    nak_old_peer(op);
    return;
  } else if (mon->monmap->min_mon_release > m->mon_release) {
    // 对方发行版本也必须达到成员表规定的下限。
    dout(5) << " ignoring propose from mon" << from
	    << " release " << (int)m->mon_release
	    << " < min_mon_release " << (int)mon->monmap->min_mon_release
	    << dendl;
    // 版本过低同样回绝并立即返回。
    nak_old_peer(op);
    return;
  } else if (!m->mon_features.contains_all(required_mon_features)) {
    // 连接特性满足后还要检查 Monitor 专用特性。
    // all the features in 'required_mon_features' not in 'm->mon_features'
    mon_feature_t missing = required_mon_features.diff(m->mon_features);
    dout(5) << " ignoring propose from mon." << from
            << " without required mon_features " << missing
            << dendl;
    // 此分支发送拒绝后没有提前返回，下面仍会进入提议判断。
    nak_old_peer(op);
  }
  // 无共享数据时传空指针，连通策略留存候选者时依赖有效快照。
  ConnectionTracker *oct = NULL;
  if (m->sharing_bl.length()) {
    // 共享区保存对方本轮固定视图，与已合并的实时评分区分开。
    oct = new ConnectionTracker(m->sharing_bl, mon->cct);
  }
  // 逻辑层需要跨调用使用时会复制该视图。
  logic.receive_propose(from, m->epoch, oct);
  // 释放本次解码的临时对象，空指针也可删除。
  delete oct;
}

// 过滤不兼容的确认，在可能触发立即胜选之前保存成员资料。
void Elector::handle_ack(MonOpRequestRef op)
{
  op->mark_event("elector:handle_ack");
  auto m = op->get_req<MMonElection>();
  dout(5) << "handle_ack from " << m->get_source() << dendl;
  int from = m->get_source().num();

  // 这里要求轮次完全相等，较新确认也无法直接进入逻辑层的追赶分支。
  ceph_assert(m->epoch == get_epoch());
  uint64_t required_features = mon->get_required_features();
  // 缺少必要的连接特性时丢弃确认，不加入支持者。
  if ((required_features ^ m->get_connection()->get_features()) &
      required_features) {
    dout(5) << " ignoring ack from mon" << from
	    << " without required features" << dendl;
    return;
  }

  mon_feature_t required_mon_features = mon->get_required_mon_features();
  // 缺少 Monitor 特性也不计票，此处不发送拒绝消息。
  if (!m->mon_features.contains_all(required_mon_features)) {
    mon_feature_t missing = required_mon_features.diff(m->mon_features);
    dout(5) << " ignoring ack from mon." << from
            << " without required mon_features " << missing
            << dendl;
    return;
  }

  // 只有仍在自荐时才需要保留对方的能力与元数据。
  if (logic.electing_me) {
    // thanks
    // 连接特性取协商值，其他资料取确认消息中的声明。
    peer_info[from].cluster_features = m->get_connection()->get_features();
    peer_info[from].mon_features = m->mon_features;
    peer_info[from].mon_release = m->mon_release;
    peer_info[from].metadata = m->metadata;
    dout(5) << " so far i have {";
    for (auto q = logic.acked_me.begin();
         q != logic.acked_me.end();
         ++q) {
      auto p = peer_info.find(*q);
      ceph_assert(p != peer_info.end());
      if (q != logic.acked_me.begin())
        *_dout << ",";
      *_dout << " mon." << p->first << ":"
             << " features " << p->second.cluster_features
             << " " << p->second.mon_features;
    }
    *_dout << " }" << dendl;
  }

  // 最后一票可能同步触发胜选，所需资料必须已写入表中。
  logic.receive_ack(from, m->epoch);
}

// 通过胜选校验后切换跟随者角色并接管领导者命令集。
void Elector::handle_victory(MonOpRequestRef op)
{
  op->mark_event("elector:handle_victory");
  auto m = op->get_req<MMonElection>();
  dout(5) << "handle_victory from " << m->get_source()
          << " quorum_features " << m->quorum_features
          << " " << m->mon_features
          << dendl;
  int from = m->get_source().num();

  // 逻辑层会先核对排序和轮次，不接受时可自行重选。
  bool accept_victory = logic.receive_victory_claim(from, m->epoch);

  // 重选时保留新轮定时器，不再安装旧宣告内容。
  if (!accept_victory) {
    return;
  }

  // 让 Monitor 记录领导者及共同能力，进入 Paxos 跟随者恢复流程。
  mon->lose_election(get_epoch(), m->quorum, from,
                     m->quorum_features, m->mon_features, m->mon_release);

  // cancel my timer
  // 已接受胜选，不再等待原候选者的宣告。
  cancel_timer();

  // stash leader's commands
  // 胜选消息必须带有领导者提供的命令描述。
  ceph_assert(m->sharing_bl.length());
  vector<MonCommand> new_cmds;
  auto bi = m->sharing_bl.cbegin();
  // 从共享区还原命令向量，再替换本地保存的领导者命令。
  MonCommand::decode_vector(new_cmds, bi);
  mon->set_leader_commands(new_cmds);
}

// 把本机要求的特性和版本沿提议连接返回给不兼容的发送者。
void Elector::nak_old_peer(MonOpRequestRef op)
{
  op->mark_event("elector:nak_old_peer");
  auto m = op->get_req<MMonElection>();
  uint64_t supported_features = m->get_connection()->get_features();
  // 拒绝消息携带的是要求下限，供对方与自身能力比较。
  uint64_t required_features = mon->get_required_features();
  mon_feature_t required_mon_features = mon->get_required_mon_features();
  dout(10) << "sending nak to peer " << m->get_source()
	   << " supports " << supported_features << " " << m->mon_features
	   << ", required " << required_features << " " << required_mon_features
	   << ", release " << (int)m->mon_release
	   << " vs required " << (int)mon->monmap->min_mon_release
	   << dendl;
  // 沿用被拒提议的轮次构造回复。
  MMonElection *reply = new MMonElection(MMonElection::OP_NAK, m->epoch,
                                         peer_tracker.get_encoded_bl(),
					 logic.strategy, mon->monmap);
  // 分别填入连接能力、Monitor 能力和最低发行版本。
  reply->quorum_features = required_features;
  reply->mon_features = required_mon_features;
  reply->mon_release = mon->monmap->min_mon_release;
  // 另附本地兼容集，便于接收者计算不支持的项目。
  mon->features.encode(reply->sharing_bl);
  // 走原连接返回拒绝，避免重新按编号选路。
  m->get_connection()->send_message(reply);
}

// 收到拒绝后区分版本过低与特性缺失，随后退出。
void Elector::handle_nak(MonOpRequestRef op)
{
  op->mark_event("elector:handle_nak");
  auto m = op->get_req<MMonElection>();
  dout(1) << "handle_nak from " << m->get_source()
	  << " quorum_features " << m->quorum_features
          << " " << m->mon_features
	  << " min_mon_release " << (int)m->mon_release
          << dendl;

  // 发行版本已低于门槛时无需再解码兼容集。
  if (m->mon_release > ceph_release()) {
    derr << "Shutting down because I am release " << (int)ceph_release()
	 << " < min_mon_release " << (int)m->mon_release << dendl;
  } else {
    CompatSet other;
    auto bi = m->sharing_bl.cbegin();
    // 从拒绝消息的共享区恢复对方要求的兼容集。
    other.decode(bi);
    // 分别计算存储兼容集和 Monitor 特性的缺项。
    CompatSet diff = Monitor::get_supported_features().unsupported(other);

    mon_feature_t mon_supported = ceph::features::mon::get_supported();
    // all features in 'm->mon_features' not in 'mon_supported'
    mon_feature_t mon_diff = m->mon_features.diff(mon_supported);

    derr << "Shutting down because I lack required monitor features: { "
	 << diff << " } " << mon_diff << dendl;
  }
  // 两种不兼容路径都以状态码零退出，不在当前进程内重选。
  exit(0);
  // the end!
}

// 按成员编号启动探测，能力未确定时先记下目标。
void Elector::begin_peer_ping(int peer)
{
  dout(20) << __func__ << " with " << peer << dendl;
  // 负编号还不能映射到有效成员地址。
  if (peer < 0) {
    dout(20) << __func__ << " ignoring negative peer " << peer << dendl;
    return;
  }
  // 已在正常探测的目标不再新增周期回调。
  if (live_pinging.count(peer)) {
    // This peer is already being pinged
    // so we don't need to schedule another ping_check
    // against it, ping_check will call itself because it is self-sustaining.
    dout(20) << peer << " is already being pinged ... return " << dendl;
    return;
  }
  // Check if quorum feature is not set and we are in
  // STATE_INIT, STATE_PROBING, STATE_SYNCHRONIZING or STATE_ELECTING
  // 尚未确定 quorum 能力且未进入领导、跟随或关闭状态时推迟探测。
  if (mon->get_quorum_mon_features().empty() &&
    (!mon->is_leader() && !mon->is_peon() && !mon->is_shutdown())) {
      dout(10) << "quorum mon feature is not yet set, "
        << " we might need to wait until we form a quorum"
        << dendl;
      // 用集合合并重复请求，等角色切换完成后重试。
      pending_pings.insert(peer);
      return;
  } else if (!mon->get_quorum_mon_features().contains_all(
				      ceph::features::mon::FEATURE_PINGING)) {
    // 当前能力集不支持心跳协议时不发消息。
    dout(10) << "mon quorum does not support pinging .. return" << dendl;
    return;
  }

  // 通过能力检查后移出待处理集合。
  pending_pings.erase(peer);
  // 用零时长建立可达记录，不额外累加连通时间。
  peer_tracker.report_live_connection(peer, 0); // init this peer as existing
  // 切回正常探测并让旧的失联回调在检查集合时退出。
  live_pinging.insert(peer);
  dead_pinging.erase(peer);
  // 以本机当前时间作为第一次等待确认的起点。
  peer_acked_ping[peer] = ceph_clock_now();
  // 若成员已越界，发送路径会清理正常探测标记，此处不再排队。
  if (!send_peer_ping(peer)) {
    dout(20) << "send_peer_ping failed ..."
      << " no need to schedule ping_check" << dendl;
    return;
  }
  dout(30) << "schedule ping_check against peer: "
    << peer << " every " << ping_timeout / PING_DIVISOR << "s" << dendl;
  // 首次检查只等完整超时的一部分，回调按捕获的编号重新查状态。
  mon->timer.add_event_after(ping_timeout / PING_DIVISOR,
			     new C_MonContext{mon, [this, peer](int) {
				 ping_check(peer);
			       }});
}

// 向最新成员表中的目标发探测，并记录供回显比对的本机时间戳。
bool Elector::send_peer_ping(int peer, const utime_t *n)
{
  dout(10) << __func__ << " to peer " << peer << dendl;
  // 排队后可能发生缩容，取地址前重新检查编号范围。
  if (peer < 0 || peer >= ssize(mon->monmap->ranks)) {
    // Monitor no longer exists in the monmap,
    // therefore, we shouldn't ping this monitor
    // since we cannot lookup the address!
    dout(5) << "peer: " << peer << " >= ranks_size: "
      << ssize(mon->monmap->ranks) << " ... dropping to prevent "
      << "https://tracker.ceph.com/issues/50089" << dendl;
    // 撤销正常探测标记，让调用者停止续排。
    live_pinging.erase(peer);
    return false;
  }
  utime_t now;
  // 检查回调传入采样时刻时沿用它，保持扣分与发送时间一致。
  if (n != NULL) {
    now = *n;
  } else {
    // 首次发起没有传入时间时才重新读钟。
    now = ceph_clock_now();
  }
  // 携带当前报告编码，接收方可同时更新间接观察。
  MMonPing *ping = new MMonPing(MMonPing::PING, now, peer_tracker.get_encoded_bl());
  // 用当前编号解析地址并交给 Messenger。
  mon->messenger->send_to_mon(ping, mon->monmap->get_addrs(peer));
  // 记录已发出的最新戳，返回真不代表对端已回复。
  peer_sent_ping[peer] = now;
  dout(20) << " sent ping to peer: " << peer << " at " << now << dendl;
  return true;
}

// 形成 quorum 后重试此前因能力未定而推迟的探测。
void Elector::process_pending_pings()
{
  dout(10) << __func__ << " processing "
    << pending_pings.size() << " pending pings" << dendl;

  // Make a copy since begin_peer_ping will modify the set
  // 启动成功会删除原集合元素，因此遍历独立副本。
  std::set<int> peers_to_ping = pending_pings;
  for (int peer : peers_to_ping) {
    // 每个目标重新经过能力和重复启动检查。
    begin_peer_ping(peer);
  }
}

// 周期检查已确认的发送戳，在正常探测与失联重试之间切换。
void Elector::ping_check(int peer)
{
  dout(20) << __func__ << "ing peer " << peer << dendl;

  // 两个集合都不再包含该编号时，旧回调直接退出且不续排。
  if (!live_pinging.count(peer) &&
      !dead_pinging.count(peer)) {
    dout(20) << peer << " is no longer marked for pinging ... return" << dendl;
    return;
  }
  // 同一次检查使用同一时刻衡量超时并标记后续发送。
  utime_t now = ceph_clock_now();
  utime_t& acked_ping = peer_acked_ping[peer];
  utime_t& newest_ping = peer_sent_ping[peer];
  // 已有非零基准且距今严格超过阈值才判为失联。
  if (!acked_ping.is_zero() && acked_ping < now - ping_timeout) {
    dout(20) << "peer " << peer << " has not acked a ping in "
       << now - acked_ping << " seconds" << dendl;
    // 第一次扣除从确认基准到当前的整段秒数。
    peer_tracker.report_dead_connection(peer, now - acked_ping);
    // 将基准推进到当前，后续失联周期只扣新增时长。
    acked_ping = now;
    // 把后续调度交给失联路径，结束本次正常检查。
    begin_dead_ping(peer);
    return;
  }

  // 两戳相等表示最新探测已被确认，此时才在这里发送下一次。
  if (acked_ping == newest_ping) {
    dout(20) << "peer " << peer 
      << " has not acked the newest ping"
      << " .. sending another ping" << dendl;
    // 编号失效时停止本轮回调链。
    if (!send_peer_ping(peer, &now)) {
      dout(20) << "send_peer_ping failed ..."
       << " no need to schedule " << __func__ << dendl;
      return;
    }
  }

  dout(30) << "Scheduling next ping_check for peer "
    << peer << " in " << ping_timeout / PING_DIVISOR
    << "s (recursively call ping_check until connection state changes)" << dendl;
  // 尚未超时仍要续排检查，即使本次没有发送新探测。
  mon->timer.add_event_after(ping_timeout / PING_DIVISOR,
			     new C_MonContext{mon, [this, peer](int) {
				 ping_check(peer);
			       }});
}

// 将目标从正常检查转为按完整超时周期重试。
void Elector::begin_dead_ping(int peer)
{
  dout(20) << __func__ << " to peer " << peer << dendl;  
  // 已有失联回调负责续排，避免为同一编号重复扣分。
  if (dead_pinging.count(peer)) {
    dout(20) << peer << " already in dead_pinging ... return" << dendl;
    return;
  }
  
  // 先切换集合标志，再交给定时器。
  live_pinging.erase(peer);
  dead_pinging.insert(peer);
  dout(30) << "schedule dead_ping against peer: " << peer << dendl;
  // 等一个完整超时间隔再计算下一段损失。
  mon->timer.add_event_after(ping_timeout,
			     new C_MonContext{mon, [this, peer](int) {
				 dead_ping(peer);
			       }});
}

// 对持续失联的成员更新分数并主动尝试恢复联系。
void Elector::dead_ping(int peer)
{
  dout(20) << __func__ << " to peer " << peer << dendl;
  // 已恢复或被移除的编号不再扣分，也不再续排。
  if (!dead_pinging.count(peer)) {
    dout(20) << __func__ << peer << " is no longer marked for dead pinging" << dendl;
    return;
  }
  // 同一编号不能同时处在正常和失联两种探测状态。
  ceph_assert(!live_pinging.count(peer));

  utime_t now = ceph_clock_now();
  // 失联期间这里保存上一次结算时间。
  utime_t& acked_ping = peer_acked_ping[peer];

  // 只扣除尚未计入的失联秒数，随后推进基准。
  peer_tracker.report_dead_connection(peer, now - acked_ping);
  acked_ping = now;
  // A session reset can discard the last ping, so probe dead peers again.
  // 继续用相同时刻发送探测，编号失效时清除失联标记并终止。
  if (!send_peer_ping(peer, &now)) {
    // fail to send ping, peer is probably not in monmap or incorrect rank.
    dead_pinging.erase(peer);
    return;
  }
  dout(30) << "schedule " << __func__ << " against peer: " << peer << dendl;
  // 等待下一周期，届时重新检查目标是否仍在失联集合。
  mon->timer.add_event_after(ping_timeout,
			       new C_MonContext{mon, [this, peer](int) {
				   dead_ping(peer);
				 }});
}

// 从来源地址确认身份后合并报告，再处理探测请求或回复。
void Elector::handle_ping(MonOpRequestRef op)
{
  MMonPing *m = static_cast<MMonPing*>(op->get_req());
  // 使用当前成员表重新解析来源，不能沿用旧编号。
  int prank = mon->monmap->get_rank(m->get_source_addr());
  dout(20) << __func__ << " from: " << prank << dendl;
  // 地址已被移除时连同携带的报告一起丢弃。
  if (prank < 0) {
    dout(5) << __func__ << " from unknown addr " << m->get_source_addr()
           << " mapped to rank " << prank << " (likely removed monitor) - dropping message" << dendl;
    return;
  }
  // 收到任一方向的消息都会尝试恢复对该成员的主动探测。
  begin_peer_ping(prank);
  // 时间戳校验前已合并报告，丢弃回复不会回滚这一步。
  assimilate_connection_reports(m->tracker_bl);
  switch(m->op) {
  case MMonPing::PING:
    {
      dout(30) << "received PING from "
        << prank << ", sending PING_REPLY back!" << dendl;
      // 原样回显请求戳，使发起方无需比较两台机器的时钟。
      MMonPing *reply = new MMonPing(MMonPing::PING_REPLY, m->stamp, peer_tracker.get_encoded_bl());
      // 同一连接回复并附上更新后的本地报告。
      m->get_connection()->send_message(reply);
    }
    break;

  case MMonPing::PING_REPLY:
    dout(30) << "received PING_REPLY from " << prank << dendl;
    // 分别读取已结算的基准和最近发送的上界。
    const utime_t& previous_acked = peer_acked_ping[prank];
    const utime_t& newest = peer_sent_ping[prank];

    // 已有发送记录时，超过最新发送戳的回复不可能与之匹配。
    if (m->stamp > newest && !newest.is_zero()) {
      derr << "dropping PING_REPLY stamp " << m->stamp
	   << " as it is newer than newest sent " << newest << dendl;
      return;
    }

    // 只有严格推进基准的回复才能增加连通时长。
    if (m->stamp > previous_acked) {
      dout(30) << "received good PING_REPLY!" << dendl;
      // 累加两次确认所对应发送戳的差，单位为秒，不使用往返耗时。
      peer_tracker.report_live_connection(prank, m->stamp - previous_acked);
      // 更新基准以免重复或乱序回复重复计分。
      peer_acked_ping[prank] = m->stamp;
    } else {
      dout(30) << "received bad PING_REPLY! it's the same or older "
        << "than the most recent ack we got." << dendl;
    }
    utime_t now = ceph_clock_now();
    // 即使回复没有推进基准，过旧的回显也可触发立即补发。
    if (now - m->stamp > ping_timeout / PING_DIVISOR) {
      dout(30) << "peer " << prank << " has not acked a ping in "
        << now - m->stamp << " seconds, which is more than the "
        << ping_timeout / PING_DIVISOR << " seconds limit." 
        << " Sending another ping ..." << dendl;
      // 使用刚取到的当前时刻补发，目标已失效则结束。
      if (!send_peer_ping(prank, &now)) {
        dout(10) << "send_peer_ping failed ..." << dendl;
        return;
      }
    }
    break;
  }
}

// 将选举和探测消息分开准入，再按选举操作和轮次分派。
void Elector::dispatch(MonOpRequestRef op)
{
  op->mark_event("elector:dispatch");
  // 宿主应已把请求标为选举或心跳类型。
  ceph_assert(op->is_type_election_or_ping());

  switch (op->get_req()->get_type()) {
    
  case MSG_MON_ELECTION:
    {
      // 暂停参与只拦截选举消息，心跳走外层独立分支。
      if (!logic.participating) {
        return;
      }
      // 超出本地成员表范围的来源编号不能参与选举。
      if (op->get_req()->get_source().num() >= mon->monmap->size()) {
	dout(5) << " ignoring bogus election message with bad mon rank " 
		<< op->get_req()->get_source() << dendl;
	return;
      }

      auto em = op->get_req<MMonElection>();
      dout(20) << __func__ << " from: " << mon->monmap->get_rank(em->get_source_addr()) << dendl;
      // assume an old message encoding would have matched
      // 集群标识不同则不得采纳其成员表或投票。
      if (em->fsid != mon->monmap->fsid) {
	dout(0) << " ignoring election msg fsid " 
		<< em->fsid << " != " << mon->monmap->fsid << dendl;
	return;
      }

      // 即使编号合法，也要确认来源地址属于本地成员表。
      if (!mon->monmap->contains(em->get_source_addr())) {
	dout(1) << "discarding election message: " << em->get_source_addr()
		<< " not in my monmap " << *mon->monmap << dendl;
	return;
      }

      MonMap peermap;
      // 解码随消息附带的成员表，先比较地图版本再比较选举轮次。
      peermap.decode(em->monmap_bl);
      // 对端地图更新时优先切换成员视图，本条消息不再用于计票。
      if (peermap.epoch > mon->monmap->epoch) {
	dout(0) << em->get_source_inst() << " has newer monmap epoch " << peermap.epoch
		<< " > my epoch " << mon->monmap->epoch 
		<< ", taking it"
		<< dendl;
	// 用收到的编码替换本地成员表。
	mon->monmap->decode(em->monmap_bl);
        auto t(std::make_shared<MonitorDBStore::Transaction>());
        // 在同一事务写入该版本内容及最新已提交版本索引。
        t->put("monmap", mon->monmap->epoch, em->monmap_bl);
        t->put("monmap", "last_committed", mon->monmap->epoch);
        // 同步保存新地图后再启动基于它的重新引导。
        mon->store->apply_transaction(t);
	//mon->monmon()->paxos->stash_latest(mon->monmap->epoch, em->monmap_bl);
	// 取消旧成员视图下的计票期限。
	cancel_timer();
	// 同步策略和被删编号，禁止仅因禁任名单改变就在此处起选。
	mon->notify_new_monmap(false);
	// 重新探测集群，跳过当前消息后面的策略和轮次处理。
	mon->bootstrap();
	return;
      }
      // 对端地图较旧时仅记录差异，仍继续检查策略。
      if (peermap.epoch < mon->monmap->epoch) {
	dout(0) << em->get_source_inst() << " has older monmap epoch " << peermap.epoch
		<< " < my epoch " << mon->monmap->epoch 
		<< dendl;
      }

      // 策略不一致时丢弃消息，避免混用不同的候选者排序。
      if (em->strategy != logic.strategy) {
	dout(5) << __func__ << " somehow got an Election message with different strategy "
		<< em->strategy << " from local " << logic.strategy
		<< "; dropping for now to let race resolve" << dendl;
	return;
      }

      // 评分区可选，非空时先按作者合并，之后才过滤旧选举轮次。
      if (em->scoring_bl.length()) {
	assimilate_connection_reports(em->scoring_bl);
      }

      // 按当前地图中的来源地址启动或恢复双向探测。
      begin_peer_ping(mon->monmap->get_rank(em->get_source_addr()));
      switch (em->op) {
      case MMonElection::OP_PROPOSE:
	// 提议先于旧轮次过滤分派，使圈外旧提议仍有机会触发重选。
	handle_propose(op);
	return;
      }

      // 其余操作的过期消息不能影响当前计票或胜选结果。
      if (em->epoch < get_epoch()) {
	dout(5) << "old epoch, dropping" << dendl;
	break;
      }

      switch (em->op) {
      case MMonElection::OP_ACK:
	// 确认还须在处理器内核对轮次相等和能力兼容。
	handle_ack(op);
	return;
      case MMonElection::OP_VICTORY:
	// 由策略层判断宣告者和结束轮次是否可接受。
	handle_victory(op);
	return;
      case MMonElection::OP_NAK:
	// 有效的拒绝通知进入不兼容退出路径。
	handle_nak(op);
	return;
      default:
	// 未知选举操作不具备可继续执行的协议语义。
	ceph_abort();
      }
    }
    break;

  case MSG_MON_PING:
    // 心跳不走选举轮次过滤，由探测处理器另查来源地址。
    handle_ping(op);
    break;
    
  default: 
    // 非选举和心跳消息不应到达该分派器。
    ceph_abort();
  }
}

// 重新允许逻辑层起选和接收选举消息，尚未主动广播。
void Elector::start_participating()
{
  logic.participating = true;
}

// 用当前身份和成员表大小检查已恢复的报告索引。
bool Elector::peer_tracker_is_clean()
{
  return peer_tracker.is_clean(mon->rank, paxos_size());
}

std::set<std::pair<unsigned, unsigned>> Elector::get_netsplit_peer_tracker(std::set<unsigned> &mons_down)
{
  return peer_tracker.get_netsplit(mons_down);
}

// 将编号转换为成员名后与拉伸集群的仲裁者配置比较。
bool Elector::is_tiebreaker(int rank) const
{
  return mon->monmap->tiebreaker_mon == mon->monmap->get_name(rank);
}

// 按成员名称判断是否应由仲裁者忽略其提议。
bool Elector::is_stretch_marked_down_mons(int rank) const
{
  // 先解析当前编号，避免用可能重排的编号匹配名称集合。
  std::string mon_name = mon->monmap->get_name(rank);
  // 逐个核对标记离线的成员，命中即返回真。
  for (auto& i : mon->monmap->stretch_marked_down_mons) {
    if (i == mon_name) {
      return true;
    }
  }
  // 遍历完仍未命中则不因该标记排除提议。
  return false;
}

// 成员视图与已有记录不相容时丢弃所有旧报告。
void Elector::notify_clear_peer_state()
{
  dout(10) << __func__ << dendl;
  dout(20) << " peer_tracker before: " << peer_tracker << dendl;
  // 先清理作者和目标表，再采用宿主当前编号。
  peer_tracker.notify_reset();
  peer_tracker.set_rank(mon->rank);
  dout(20) << " peer_tracker after: " << peer_tracker << dendl;
}

// 本机换号时同步报告并停掉指向新身份的探测。
void Elector::notify_rank_changed(int new_rank)
{
  dout(10) << __func__ << " to " << new_rank << dendl; 
  // 跟踪器先撤销冲突的作者记录并发布新身份。
  peer_tracker.notify_rank_changed(new_rank);
  // 移除两类探测标志，让按该编号排队的回调检查时退出。
  live_pinging.erase(new_rank);
  dead_pinging.erase(new_rank);
}

// 成员离开后对齐报告和探测任务，尽量复用同一编号已有的回调。
void Elector::notify_rank_removed(unsigned rank_removed, unsigned new_rank)
{
  dout(10) << __func__ << ": " << rank_removed << dendl; 
  // 先按删除前的编号压缩报告，采用调用者提供的本机最终编号。
  peer_tracker.notify_rank_removed(rank_removed, new_rank);
  /* we have to clean up the pinging state, which is annoying
     because it's not indexed anywhere (and adding indexing
     would also be annoying).
     In the case where we are removing any rank that is not the
     higest, we start with the removed rank and examine the state
     of the surrounding ranks.
     Everybody who remains with larger rank gets a new rank one lower
     than before, and we have to figure out the remaining scheduled
     ping contexts. So, starting one past with the removed rank, we:
     * check if the current rank is alive or dead
     * examine our new rank (one less than before, initially the removed
     rank)
     * * erase it if it's in the wrong set
     * * start pinging it if we're not already
     * check if the next rank is in the same pinging set, and delete
     * ourselves if not.
     In the case where we are removing the highest rank,
     we erase the removed rank from all sets.
   */
  // 被删位置仍在新表范围内时，需要把后续成员逐一前移。
  if (std::cmp_less(rank_removed, paxos_size())) {
    // 新表大小恰是单次删除前的最大编号，循环包含这个上界。
    for (unsigned i = rank_removed + 1; i <= paxos_size() ; ++i) {
      // 原编号正常探测时，新位置不能继续按失联状态扣分。
      if (live_pinging.count(i)) {
        dead_pinging.erase(i-1);
        // 目标位置已有正常回调就复用，否则重新启动。
        if (!live_pinging.count(i-1)) {
	  begin_peer_ping(i-1);
        }
        // 只有下一成员也需要正常探测时，才保留当前位置的正常标记。
        if (!live_pinging.count(i+1)) {
	  live_pinging.erase(i);
        }
      }
      // 原编号已失联时，目标位置应停止正常检查。
      else if (dead_pinging.count(i)) {
        live_pinging.erase(i-1);
        // 缺少相应失联任务才为前移后的编号安排重试。
        if (!dead_pinging.count(i-1)) {
	  begin_dead_ping(i-1);
        }
        // 下一个编号无法接续失联状态时撤销当前标记。
        if (!dead_pinging.count(i+1)) {
	  dead_pinging.erase(i);
        }
      } else {
        // we aren't pinging rank i at all
        // 首个后继没有探测任务时，直接清掉被删位置的旧状态。
        if (i-1 == (unsigned)rank_removed) {
	  // so we special case to make sure we
	  // actually nuke the removed rank
	  dead_pinging.erase(rank_removed);
	  live_pinging.erase(rank_removed);
        }
      }
     }
   } else {
     // 删除尾部成员无需搬移，分别撤销该编号的两类标记。
     if (live_pinging.count(rank_removed)) {
       live_pinging.erase(rank_removed);
     }
     // 失联回调再次运行时会因标记消失而停止。
     if (dead_pinging.count(rank_removed)) {
       dead_pinging.erase(rank_removed);
     }
   }
}

// 接收成员表中的策略编号，转换成逻辑层共用的枚举。
void Elector::notify_strategy_maybe_changed(int strategy)
{
  logic.set_election_strategy(static_cast<ElectionLogic::election_strategy>(strategy));
}
