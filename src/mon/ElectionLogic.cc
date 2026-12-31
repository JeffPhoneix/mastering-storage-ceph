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

#include "ElectionLogic.h"
#include "ConnectionTracker.h"

#include "include/ceph_assert.h"
#include "include/container_ios.h"
#include "common/dout.h"

#include <iomanip>
#include <ostream>
#include <sstream>
#include <string>

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, epoch, elector)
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
using ceph::Formatter;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;
static ostream& _prefix(std::ostream *_dout, epoch_t epoch, ElectionOwner* elector) {
  return *_dout << "paxos." << elector->get_my_rank()
		<< ").electionLogic(" <<  epoch << ") ";
}

// 借用宿主和实时跟踪器，初始允许参选但尚未为自己计票。
ElectionLogic::ElectionLogic(ElectionOwner *e, election_strategy es, ConnectionTracker *t,
			     double ipm,
			     CephContext *c) : elector(e), peer_tracker(t), cct(c),
					       last_election_winner(-1), last_voted_for(-1),
					       ignore_propose_margin(ipm),
					       stable_peer_tracker(),
					       leader_peer_tracker(),
					       leader_acked(-1),
					       strategy(es),
					       participating(true),
					       electing_me(false) {}

// 由成员析构释放快照，宿主和实时跟踪器仍归外部所有。
ElectionLogic::~ElectionLogic() noexcept = default;

// 每次起选先从本地存储恢复轮次，区分首次启动与中断重入。
void ElectionLogic::init()
{
  // 以持久值为准，不能沿用上次调用留下的内存票数判断进度。
  epoch = elector->read_persisted_epoch();
  // 没有已保存轮次时直接从奇数一开始。
  if (!epoch) {
    ldout(cct, 1) << "init, first boot, initializing epoch at 1 " << dendl;
    epoch = 1;
  } else if (epoch % 2) {
    // 已保存奇数说明上轮竞选没有正常结束。
    ldout(cct, 1) << "init, last seen epoch " << epoch
	    << ", mid-election, bumping" << dendl;
    // 先写回下一偶数，避免重新使用中断轮次的确认。
    ++epoch;
    elector->persist_epoch(epoch);
  } else {
    ldout(cct, 1) << "init, last seen epoch " << epoch << dendl;
  }
}

// 推进本地选举状态并让 Monitor 清理原角色。
void ElectionLogic::bump_epoch(epoch_t e)
{
  ldout(cct, 10) << __func__ << " to "  << e << dendl;
  // 允许重复设置相同轮次，禁止倒退。
  ceph_assert(epoch <= e);
  epoch = e;
  // 跟踪器独立检查身份和轮次，未更新也不阻止保存选举轮次。
  peer_tracker->increase_epoch(e);
  // 本地事务同时保存轮次和当前评分，尚未取得任何远端确认。
  elector->persist_epoch(epoch);
  // clear up some state
  // 取消旧竞选资格并丢弃对自己的确认，旧投票对象由策略另行处理。
  electing_me = false;
  acked_me.clear();
  // 宿主等待在途 Paxos 写入并重置 Monitor，随后进入选举态。
  elector->notify_bump_epoch();
}

// 单节点无需向同伴征票，实际胜选交接由 Monitor 继续执行。
void ElectionLogic::declare_standalone_victory()
{
  // 只允许成员表中唯一的零号节点走捷径。
  ceph_assert(elector->paxos_size() == 1 && elector->get_my_rank() == 0);
  // 仍要恢复上次保存的轮次。
  init();
  // 在恢复值上推进一次，此处没有按奇偶额外调整。
  bump_epoch(epoch+1);
}

// 结束当前候选关系，但保留收到的确认供胜者取走。
void ElectionLogic::clear_live_election_state()
{
  // 清除让票目标和自荐标志。
  leader_acked = -1;
  electing_me = false;
  // 用最新本地视图替换旧基准，并释放此前候选者的快照。
  reset_stable_tracker();
  leader_peer_tracker.reset();
}

// 复制报告内容，让随后收到的心跳只改变实时视图。
void ElectionLogic::reset_stable_tracker()
{
  stable_peer_tracker.reset(new ConnectionTracker(*peer_tracker));
}

// 连通策略追赶更新的提议时，按新快照重新检查此前让票。
void ElectionLogic::connectivity_bump_epoch_in_election(epoch_t mepoch)
{
  ldout(cct, 30) << __func__ << " to " << mepoch << dendl;
  // 此路径只接收严格超前的提议轮次。
  ceph_assert(mepoch > epoch);
  // 先终止旧轮计票，再固定新轮的本地评分。
  bump_epoch(mepoch);
  reset_stable_tracker();
  double lscore, my_score;
  // 在同一份基准上比较本机和原投票对象。
  my_score = connectivity_election_score(elector->get_my_rank());
  lscore = connectivity_election_score(leader_acked);
  // 只有本机严格领先才撤回原选择，同分不会在这里重置。
  if (my_score > lscore) {
    leader_acked = -1;
    // 失去投票对象后也不能再沿用其评分视图。
    leader_peer_tracker.reset();
  }
}

// 从可恢复轮次发起自荐，为本轮准备自票和比较基准。
void ElectionLogic::start()
{
  // 暂停参选时不清票、不广播，也不新设超时。
  if (!participating) {
    ldout(cct, 0) << "not starting new election -- not participating" << dendl;
    return;
  }
  ldout(cct, 5) << "start -- can i be leader?" << dendl;

  // 丢弃旧确认后重新读取持久状态。
  acked_me.clear();
  init();
  
  // start by trying to elect me
  // 偶数表示需要进入下一奇数轮并保存。
  if (epoch % 2 == 0) {
    bump_epoch(epoch+1);  // odd == election cycle
  } else {
    // 首次启动已处于第一轮，先用独立写操作验证存储可用。
    elector->validate_store();
  }
  // 本机自票也计入多数，集合按编号去重。
  acked_me.insert(elector->get_my_rank());
  // 重置旧让票和快照，此操作保留刚写入的自票。
  clear_live_election_state();
  // 再次复制实时报告作为发给同伴的本轮基准。
  reset_stable_tracker();
  // 从此处起收到的有效确认可计入本机。
  electing_me = true;

  bufferlist bl;
  // 仅连通策略需要对方能复现本机的候选者排序。
  if (strategy == CONNECTIVITY) {
    stable_peer_tracker->encode(bl);
  }
  // 发出提议后由宿主建立本机能力记录和超时事件。
  elector->propose_to_peers(epoch, bl);
  elector->_start();
}

// 将本轮支持转给指定候选者并等待其宣告结果。
void ElectionLogic::defer(int who)
{
  // 经典策略只允许向编号更小的候选者让票。
  if (strategy == CLASSIC) {
      ldout(cct, 5) << "defer to " << who << dendl;
      ceph_assert(who < elector->get_my_rank());
  } else {
    ldout(cct, 5) << "defer to " << who << ", disallowed_leaders=" << elector->get_disallowed_leaders() << dendl;
    // 其他策略还要求目标不在禁任名单。
    ceph_assert(!elector->get_disallowed_leaders().count(who));
  }

  // 若此前正在自荐，先放弃收到的票，防止超时仍宣告自己获胜。
  if (electing_me) {
    // drop out
    acked_me.clear();
    electing_me = false;
  }

  // ack them
  // 先记录目标，再让宿主发确认并重设等待期限。
  leader_acked = who;
  elector->_defer_to(who);
}

// 截止时用全体成员为分母判断本机是否已有严格多数。
void ElectionLogic::end_election_period()
{
  ldout(cct, 5) << "election period ended" << dendl;
  
  // did i win?
  // 仅仍在自荐且超过半数才可用已有支持者组成 quorum。
  if (electing_me &&
      acked_me.size() > (elector->paxos_size() / 2)) {
    // i win
    // 未获全票的候选者到此时才按多数宣告获胜。
    declare_victory();
  } else {
    // whoever i deferred to didn't declare victory quickly enough.
    // 曾经入群的节点直接重试，包括让票后没等到胜选消息的节点。
    if (elector->ever_participated())
      start();
    else
      // 从未入群时重新探测集群状态，避免只在本地反复竞选。
      elector->reset_election();
  }
}


// 保存本轮结果并把支持者集合移交给胜选通知路径。
void ElectionLogic::declare_victory()
{
  ldout(cct, 5) << "I win! acked_me=" << acked_me << dendl;
  // 本机获胜时，胜者和本机所投对象相同。
  last_election_winner = elector->get_my_rank();
  last_voted_for = last_election_winner;
  // 清除活动关系时仍需保留本轮确认集合。
  clear_live_election_state();

  set<int> new_quorum;
  // 先取走支持者，随后推进轮次会清空原集合。
  new_quorum.swap(acked_me);
  
  // 从竞选奇数轮切到相邻偶数轮，先在本机保存结束状态。
  ceph_assert(epoch % 2 == 1);  // election
  bump_epoch(epoch+1);     // is over!

  // 由宿主通知支持者并初始化领导者的 Paxos 恢复流程。
  elector->message_victory(new_quorum);
}

// 经典和禁任策略共用轮次检查，返回真即不再处理该提议。
bool ElectionLogic::propose_classic_prefix(int from, epoch_t mepoch)
{
  // 追上对方轮次后仍需按策略比较双方资格。
  if (mepoch > epoch) {
    bump_epoch(mepoch);
  } else if (mepoch < epoch) {
    // 旧提议不参与当前轮计票。
    // got an "old" propose,
    // 稳定期收到圈外成员的旧提议时，给重新加入者一次新选举机会。
    if (epoch % 2 == 0 &&    // in a non-election cycle
	!elector->is_current_member(from)) {  // from someone outside the quorum
      // a mon just started up, call a new election so they can rejoin!
      ldout(cct, 5) << " got propose from old epoch, "
	      << from << " must have just started" << dendl;
      // we may be active; make sure we reset things in the monitor appropriately.
      // 通过 Monitor 完整重置原角色后发起新轮。
      elector->trigger_new_election();
    } else {
      ldout(cct, 5) << " ignoring old propose" << dendl;
    }
    // 无论是否触发重选，旧消息均到此结束。
    return true;
  }
  return false;
}

// 排除来自本机编号的提议，再按已协商策略选择处理路径。
void ElectionLogic::receive_propose(int from, epoch_t mepoch,
				    const ConnectionTracker *ct)
{
  ldout(cct, 20) << __func__ << " from " << from << dendl;
  // 启动时编号冲突也不能导致本机向自己让票。
  if (from == elector->get_my_rank()) {
    lderr(cct) << "I got a propose from my own rank, hopefully this is startup weirdness,dropping" << dendl;
    return;
  }
  switch (strategy) {
  case CLASSIC:
    // 经典路径只需提议者编号与轮次。
    propose_classic_handler(from, mepoch);
    break;
  case DISALLOW:
    // 禁任路径还查询本地禁任名单。
    propose_disallow_handler(from, mepoch);
    break;
  case CONNECTIVITY:
    // 连通路径会在接受提议时复制对方快照。
    propose_connectivity_handler(from, mepoch, ct);
    break;
  default:
    // 未知策略没有合法的排序规则。
    ceph_assert(0 == "how did election strategy become an invalid value?");
  }
}

// 在编号排序前排除不具备领导资格的节点。
void ElectionLogic::propose_disallow_handler(int from, epoch_t mepoch)
{
  // 已处理的旧提议不能继续触发让票。
  if (propose_classic_prefix(from, mepoch)) {
    return;
  }
  // 用同一份禁任名单判断本机和发送者。
  const set<int>& disallowed_leaders = elector->get_disallowed_leaders();
  int my_rank = elector->get_my_rank();
  bool me_disallowed = disallowed_leaders.count(my_rank);
  bool from_disallowed = disallowed_leaders.count(from);
  // 本机必须有资格，且编号更小或对方被禁任。
  bool my_win = !me_disallowed && // we are allowed to lead
    (my_rank < from || from_disallowed); // we are a better choice than them
  // 对方还须不劣于此前确认的候选者，允许对同一人重复确认。
  bool their_win = !from_disallowed && // they are allowed to lead
    (my_rank > from || me_disallowed) && // they are a better choice than us
    (leader_acked < 0 || leader_acked >= from); // they are a better choice than our previously-acked choice
    
  
  // 本机优于来者并不表示要撤销先前对更优者的支持。
  if (my_win) {
    // i would win over them.
    // 已投票时核对原选择仍优于来者，保留原票。
    if (leader_acked >= 0) {        // we already acked someone
      ceph_assert(leader_acked < from || from_disallowed);  // and they still win, of course
      ldout(cct, 5) << "no, we already acked " << leader_acked << dendl;
    } else {
      // wait, i should win!
      // 未让票也未自荐时才需要重新启动本机竞选。
      if (!electing_me) {
	elector->trigger_new_election();
      }
    }
  } else {
    // they would win over me
    // 双方都被禁任时此条件也不成立，不向来者发确认。
    if (their_win) {
      // 停止自荐并确认符合资格的来者。
      defer(from);
    } else {
      // ignore them!
      ldout(cct, 5) << "no, we already acked " << leader_acked << dendl;
    }
  }
}

// 经典策略沿用编号越小越优先的顺序。
void ElectionLogic::propose_classic_handler(int from, epoch_t mepoch)
{
  // 排除已消费的旧轮次，仅比较当前有效提议。
  if (propose_classic_prefix(from, mepoch)) {
    return;
  }
  // 本机编号更小时不会支持来者。
  if (elector->get_my_rank() < from) {
    // i would win over them.
    // 若已让票，原目标也必须排在来者之前。
    if (leader_acked >= 0) {        // we already acked someone
      ceph_assert(leader_acked < from);  // and they still win, of course
      ldout(cct, 5) << "no, we already acked " << leader_acked << dendl;
    } else {
      // wait, i should win!
      // 本机尚未竞选又未让票时才请求 Monitor 起选。
      if (!electing_me) {
	elector->trigger_new_election();
      }
    }
  } else {
    // they would win over me
    // 初次让票、改投更小编号或重发给同一目标都允许。
    if (leader_acked < 0 || // haven't acked anyone yet, or
	leader_acked > from ||   // they would win over who you did ack, or
	leader_acked == from) {  // this is the guy we're already deferring to
      // 确认来者并重新等待其胜选通知。
      defer(from);
    } else {
      // ignore them!
      ldout(cct, 5) << "no, we already acked " << leader_acked << dendl;
    }
  }
}

// 计算选举排序使用的总分，保留零分候选者的参选资格。
double ElectionLogic::connectivity_election_score(int rank)
{
  ldout(cct, 30) << __func__ << " of " << rank << dendl;
  // 禁任者用低于所有有效分数的负值表示。
  if (elector->get_disallowed_leaders().count(rank)) {
    return -1;
  }
  double score;
  int liveness;
  // 已冻结本轮视图时优先使用它，避免心跳改变同轮排序。
  if (stable_peer_tracker) {
    ldout(cct, 30) << "stable_peer_tracker exists so using that ..." << dendl;
    // 取所有仍可达的入向历史分之和，条数不作为额外权重。
    stable_peer_tracker->get_total_connection_score(rank, &score, &liveness);
  } else {
    ldout(cct, 30) << "stable_peer_tracker does not exists, using peer_tracker ..." << dendl;
    // 尚未建立快照时才读取实时观察。
    peer_tracker->get_total_connection_score(rank, &score, &liveness);
  }
  return score;
}

// 先判断是否值得重选，再按本轮视图和原候选者视图决定让票。
void ElectionLogic::propose_connectivity_handler(int from, epoch_t mepoch,
						 const ConnectionTracker *ct)
{
  ldout(cct, 10) << __func__ << " from " << from << " mepoch: "
    << mepoch << " epoch: " << epoch << dendl;
  ldout(cct, 30) << "last_election_winner: " << last_election_winner << dendl;
  // ignore proposal from marked down mons if we are the tiebreaker
  // 拉伸集群的仲裁节点拒绝已标为离线的成员发起的提议。
  if (elector->is_tiebreaker(elector->get_my_rank()) &&
      elector->is_stretch_marked_down_mons(from)) {
    ldout(cct, 10) << "Ignoring proposal from marked down mon " << from << dendl;
    return;
  }
  // 偶数轮且上次胜者不是自己时，先过滤来自当前 quorum 外的扰动。
  if ((epoch % 2 == 0) &&
      last_election_winner != elector->get_my_rank() &&
      !elector->is_current_member(from)) {
    // To prevent election flapping, peons ignore proposals from out-of-quorum
    // peers unless their vote would materially change from the last election
    ldout(cct, 30) << "Lets see if this out-of-quorum peer is worth it " << dendl;
    int best_scorer = 0;
    double best_score = 0;
    double last_voted_for_score = 0;
    ldout(cct, 30) << "elector->paxos_size(): " << elector->paxos_size() << dendl;
    // 扫描整张成员表，比较最佳选择与上次投票对象，而非仅看发送者。
    for (unsigned i = 0; i < elector->paxos_size(); ++i) {
      double score = connectivity_election_score(i);
      // 只记录严格超过当前最高值的分数，并列时保留先遇到的编号。
      if (score > best_score) {
	best_scorer = i;
	best_score = score;
      }
      // 同轮扫描顺便取出上次投票对象的分数，未命中则保持零。
      if (last_voted_for >= 0 && i == static_cast<unsigned>(last_voted_for)) {
	last_voted_for_score = score;
      }
    }
    ldout(cct, 30) << "best_scorer: " << best_scorer << " best_score: " << best_score
      << " last_voted_for: " << last_voted_for << " last_voted_for_score: " 
      << last_voted_for_score << dendl;
    // 原选择仍最佳或提升不足阈值时，在更新轮次前就忽略提议。
    if (best_scorer == last_voted_for ||
	(best_score - last_voted_for_score < ignore_propose_margin)) {
      // drop this message; it won't change our vote so we defer to leader
      ldout(cct, 30) << "drop this message; it won't change our vote so we defer to leader " << dendl;
      return;
    }
  }
  // 较新提议通过过滤后才刷新本轮快照和让票关系。
  if (mepoch > epoch) {
    ldout(cct, 20) << "mepoch > epoch" << dendl;
    connectivity_bump_epoch_in_election(mepoch);
  } else if (mepoch < epoch) {
    // 旧轮次即使值得重新评估也不能直接接受。
    // got an "old" propose,
    // 稳定期间的圈外旧提议可以触发一次新的竞选。
    if (epoch % 2 == 0 &&    // in a non-election cycle
	!elector->is_current_member(from)) {  // from someone outside the quorum
      // a mon just started up, call a new election so they can rejoin!
      ldout(cct, 5) << " got propose from old epoch, "
	      << from << " must have just started" << dendl;
      ldout(cct, 10) << "triggering new election" << dendl;
      // we may be active; make sure we reset things in the monitor appropriately.
      // 通过宿主开启新轮，当前旧提议不再参与排序。
      elector->trigger_new_election();
    } else {
      ldout(cct, 5) << " ignoring old propose" << dendl;
    }
    return;
  }

  // 用同一本地视图计算自己、来者和已支持候选者的分数。
  int my_rank = elector->get_my_rank();
  double my_score = connectivity_election_score(my_rank);
  double from_score = connectivity_election_score(from);
  double leader_score = -1;
  // 没有原候选者时以负一作为对照下限。
  if (leader_acked >= 0) {
    leader_score = connectivity_election_score(leader_acked);
  }

  ldout(cct, 20) << "propose from rank=" << from << ", tracker: "
		 << (stable_peer_tracker ? *stable_peer_tracker : *peer_tracker) << dendl;

  ldout(cct, 10) << "propose from rank=" << from << ",from_score=" << from_score
		 << "; my score=" << my_score
		 << "; currently acked " << leader_acked
		 << ",leader_score=" << leader_score
     << ",disallowed_leaders=" << elector->get_disallowed_leaders() << dendl;

  // 零分仍可当选，分数相同时编号小者占优。
  bool my_win = (my_score >= 0) && // My score is non-zero; I am allowed to lead
    ((my_rank < from && my_score >= from_score) || // We have same scores and I have lower rank, or
     (my_score > from_score)); // my score is higher
  
  // 来者既要胜过本机，又要至少与已支持者一样优先。
  bool their_win = (from_score >= 0) && // Their score is non-zero; they're allowed to lead, AND
    ((from < my_rank && from_score >= my_score) || // Either they have lower rank and same score, or
     (from_score > my_score)) && // their score is higher, AND
    ((from <= leader_acked && from_score >= leader_score) || // same conditions compared to leader, or IS leader
     (from_score > leader_score));

  // 本机优于来者时仍须尊重已作出的更优选择。
  if (my_win) {
    ldout(cct, 10) << " conditionally I win" << dendl;
    // i would win over them.
    // 原候选者已获确认时保留该票并检查其分数。
    if (leader_acked >= 0) {        // we already acked someone
      ceph_assert(leader_score >= from_score);  // and they still win, of course
      ldout(cct, 5) << "no, we already acked " << leader_acked << dendl;
    } else {
      // wait, i should win!
      // 仅在没有投票对象且尚未自荐时才触发重选。
      if (!electing_me) {
      ldout(cct, 10) << " wait, i should win! triggering new election ..." << dendl;
	elector->trigger_new_election();
      }
    }
  } else {
    ldout(cct, 10) << " conditionally they win" << dendl;
    // they would win over me
    // 来者符合改投条件或就是当前目标时才考虑发送确认。
    if (their_win || from == leader_acked) {
      // 变更目标前要用原候选者自己的快照复核其是否也会让票。
      if (leader_acked >= 0 && from != leader_acked) {
	// we have to make sure our acked leader will ALSO defer to them, or else
	// we can't, to maintain guarantees!
  ldout(cct, 10) << " make sure acked leader defer to: " << from << dendl;
	double leader_from_score;
	int leader_from_liveness;
	// 查询原候选者眼中来者的得分。
	leader_peer_tracker->
	  get_total_connection_score(from, &leader_from_score,
				     &leader_from_liveness);
	double leader_leader_score;
	int leader_leader_liveness;
	// 从同一快照取得原候选者给自己的分数。
	leader_peer_tracker->
	  get_total_connection_score(leader_acked, &leader_leader_score,
				     &leader_leader_liveness);
	// 原候选者也会按分数优先、同分小编号优先选出来者，才可本轮改投。
	if ((from < leader_acked && leader_from_score >= leader_leader_score) ||
	    (leader_from_score > leader_leader_score)) {
    ldout(cct, 10) << "defering to " << from << dendl;
	  // 发送新确认后用新目标的快照替换旧副本。
	  defer(from);
	  leader_peer_tracker.reset(new ConnectionTracker(*ct));
	} else { // we can't defer to them *this* round even though they should win...
	  double cur_leader_score, cur_from_score;
	  int cur_leader_live, cur_from_live;
	  // 原候选者不认同排序时，改用实时报告复查两者。
	  peer_tracker->get_total_connection_score(leader_acked, &cur_leader_score, &cur_leader_live);
	  peer_tracker->get_total_connection_score(from, &cur_from_score, &cur_from_live);
	  // 实时视图也支持来者才重选，否则维持原票等待结果。
	  if ((from < leader_acked && cur_from_score >= cur_leader_score) ||
	      (cur_from_score > cur_leader_score)) {
	    ldout(cct, 5) << "Bumping epoch and starting new election; acked "
			  << leader_acked << " should defer to " << from
			  << " but there is score disagreement!" << dendl;
	    // 先结束有分歧的轮次，再以刷新后的视图重新发起竞选。
	    bump_epoch(epoch+1);
	    start();
	  } else {
	    ldout(cct, 5) << "no, we already acked " << leader_acked
			  << " and it won't defer to " << from
			  << " despite better round scores" << dendl;
	  }
	}
      } else {
  ldout(cct, 10) << "defering to " << from << dendl;
	// 首次确认或再次确认同一人无需跨候选者复核。
	defer(from);
	// 保存提议者的独立副本，调用者稍后会释放输入对象。
	leader_peer_tracker.reset(new ConnectionTracker(*ct));
      }
    } else {
      // ignore them!
      ldout(cct, 5) << "no, we already acked " << leader_acked << " with score >=" << from_score << dendl;
    }
  }
}

// 收集对本机的确认，全员到齐可在超时前结束。
void ElectionLogic::receive_ack(int from, epoch_t from_epoch)
{
  // 确认应来自奇数轮，生产入口还会断言等于本机轮次。
  ceph_assert(from_epoch % 2 == 1); // sender in an election epoch
  // 若直接向逻辑层传入更新轮次，追上后重选且不计这张票。
  if (from_epoch > epoch) {
    ldout(cct, 5) << "woah, that's a newer epoch, i must have rebooted.  bumping and re-starting!" << dendl;
    bump_epoch(from_epoch);
    start();
    return;
  }
  // is that _everyone_?
  // 已让票时不再累积对本机的迟到确认。
  if (electing_me) {
    // 集合去重，重复确认不能增加票数。
    acked_me.insert(from);
    // 此处要求全体成员到齐，仅过半要等到超时。
    if (acked_me.size() == elector->paxos_size()) {
      // if yes, shortcut to election finish
      declare_victory();
    }
  } else {
    // ignore, i'm deferring already.
    // 未自荐时应已明确支持另一名候选者。
    ceph_assert(leader_acked >= 0);
  }
}

// 按当前策略检查胜者相对本机是否可接受。
bool ElectionLogic::victory_makes_sense(int from)
{
  bool makes_sense = false;
  switch (strategy) {
  case CLASSIC:
    // 经典策略只认可编号更小的胜者。
    makes_sense = (from < elector->get_my_rank());
    break;
  case DISALLOW:
    // 本机被禁任时也可接受编号更大的胜者。
    makes_sense = (from < elector->get_my_rank()) ||
      elector->get_disallowed_leaders().count(elector->get_my_rank());
    break;
  case CONNECTIVITY:
    double my_score, leader_score;
    // 用本轮评分基准比较自己和宣告者。
    my_score = connectivity_election_score(elector->get_my_rank());
    leader_score = connectivity_election_score(from);
    ldout(cct, 5) << "victory from " << from << " makes sense? lscore:"
		  << leader_score
		  << "; my score:" << my_score << dendl;

    // 胜选校验接受同分，不再按提议阶段的编号规则破平。
    makes_sense = (leader_score >= my_score);
    break;
  default:
    // 未知策略无法判断胜者是否合法。
    ceph_assert(0 == "how did you get a nonsense election strategy assigned?");
  }
  return makes_sense;
}

// 校验胜选宣告，返回假时宿主不得安装对方的 quorum。
bool ElectionLogic::receive_victory_claim(int from, epoch_t from_epoch)
{
  // 先用旧轮快照检查结果，清理状态会替换该快照。
  bool election_okay = victory_makes_sense(from);

  // 即使稍后重选，也先记录宣告者和此前实际支持的对象。
  last_election_winner = from;
  last_voted_for = leader_acked;
  // 清掉本轮让票关系和对方快照。
  clear_live_election_state();

  // 排序冲突的重选分支只允许连通策略进入。
  if (!election_okay) {
    ceph_assert(strategy == CONNECTIVITY);
    ldout(cct, 1) << "I should have been elected over this leader; bumping and restarting!" << dendl;
    // 追上宣告轮次后重新自荐，拒绝此次角色切换。
    bump_epoch(from_epoch);
    start();
    return false;
  }

  // i should have seen this election if i'm getting the victory.
  // 正常胜选应紧邻当前竞选轮次，跳轮或重复宣告均需重选。
  if (from_epoch != epoch + 1) { 
    ldout(cct, 5) << "woah, that's a funny epoch, i must have rebooted.  bumping and re-starting!" << dendl;
    // 保存对方轮次后另起一轮，避免直接沿用错过的选举结果。
    bump_epoch(from_epoch);
    start();
    return false;
  }

  // 接受相邻轮次并完成本地保存，随后宿主才切换为跟随者。
  bump_epoch(from_epoch);

  // they win
  return true;
}
