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


#ifndef CEPH_MON_ELECTOR_H
#define CEPH_MON_ELECTOR_H

#include <cstdint>
#include <map>
#include <set>
#include <string>

#include "common/Formatter.h"
#include "include/types.h"
#include "mon/MonOpRequest.h"
#include "mon/mon_types.h"
#include "mon/ElectionLogic.h"
#include "mon/ConnectionTracker.h"

class Context;
class Monitor;


/**
 * This class is responsible for handling messages and maintaining
 * an ElectionLogic which holds the local state when electing
 * a new Leader. We may win or we may lose. If we win, it means we became the
 * Leader; if we lose, it means we are a Peon.
 */
// 将选举状态机接到 Monitor 的存储、消息、定时器和角色切换入口。
class Elector : public ElectionOwner, RankProvider {
  friend class ElectorPingTest;
  /**
   * @defgroup Elector_h_class Elector
   * @{
   */

  private:
    // quorum 能力未定时暂存待探测编号，形成角色后再尝试。
    std::set<int> pending_pings;  // Monitors waiting for quorum features to be established

  // 持有本机的计票、让票状态和选举快照。
  ElectionLogic logic;
  // connectivity validation and scoring
  // 实时记录探测结果并合并其他节点转发的报告。
  ConnectionTracker peer_tracker;
  // 按编号保存已确认的发送时间戳，失联期间兼作上次扣分时间。
  std::map<int, utime_t> peer_acked_ping; // rank -> last ping stamp they acked
  // 最近交给消息层的探测时间戳，用于检查回复是否超前。
  std::map<int, utime_t> peer_sent_ping; // rank -> last ping stamp we sent
  // 正常检查周期覆盖的目标，重复启动时据此去重。
  std::set<int> live_pinging; // ranks which we are currently pinging
  // 已超时并按完整超时间隔持续扣分和重探的目标。
  std::set<int> dead_pinging; // ranks which didn't answer (degrading scores)
  // 以秒计的失联阈值，也是失联重探间隔。
  double ping_timeout; // the timeout after which we consider a ping to be dead
  // 正常检查间隔为超时秒数除以此非零配置值。
  int PING_DIVISOR = 2;  // we time out pings

   /**
   * @defgroup Elector_h_internal_types Internal Types
   * @{
   */
  /**
   * This struct will hold the features from a given peer.
   * Features may both be the cluster's (in the form of a uint64_t), or
   * mon-specific features. Instead of keeping maps to hold them both, or
   * a pair, which would be weird, a struct to keep them seems appropriate.
   */
  // 每名支持者的能力和元数据，胜选后只汇总进入 quorum 的成员。
  struct elector_info_t {
    // 本机取全部连接特性，其他成员取确认连接协商出的特性位。
    uint64_t cluster_features = 0;
    // 成员声明支持的 Monitor 特性，胜选时取交集。
    mon_feature_t mon_features;
    // 成员的软件发行版本，用于求 quorum 最低版本。
    ceph_release_t mon_release{0};
    // 按键保存该成员上报的元数据。
    std::map<std::string,std::string> metadata;
  };

  /**
   * @}
   */

  /**
   * The Monitor instance associated with this class.
   */
  // 借用所属 Monitor，其锁协调消息分派与定时回调。
  Monitor *mon;

  /**
   * Event callback responsible for dealing with an expired election once a
   * timer runs out and fires up.
   */
  // 当前选举截止事件的取消句柄，空表示未保存句柄。
  Context *expire_event = nullptr;

  /**
   * Resets the expire_event timer, by cancelling any existing one and
   * scheduling a new one.
   *
   * @remarks This function assumes as a default firing value the duration of
   *	      the monitor's lease interval, and adds to it the value specified
   *	      in @e plus
   *
   * @post expire_event is set
   *
   * @param plus The amount of time to be added to the default firing value.
   */
  // 替换旧截止事件，额外等待时间以秒为单位。
  void reset_timer(double plus=0.0);
  /**
   * Cancel the expire_event timer, if it is defined.
   *
   * @post expire_event is not set
   */
  // 撤销已记录的选举超时，不清理各成员的心跳事件。
  void cancel_timer();

  // electing me
  /**
   * @defgroup Elector_h_electing_me_vars We are being elected
   * @{
   */
  /**
   * Map containing info of all those that acked our proposal to become the Leader.
   * Note each peer's info.
   */
  // 按编号保存本轮自票和有效确认对应的能力记录。
  std::map<int, elector_info_t> peer_info;
  /**
   * @}
   */
 
  /**
   * Handle a message from some other node proposing itself to become it
   * the Leader.
   *
   * We validate that the sending Monitor is allowed to participate based on
   * its supported features, then pass the request to our ElectionLogic.
   *
   * @invariant The received message is an operation of type OP_PROPOSE
   *
   * @pre   Message epoch is from the current or a newer epoch
   * 
   * @param m A message sent by another participant in the quorum.
   */
  // 检查提议兼容性并将临时评分视图借给策略层。
  void handle_propose(MonOpRequestRef op);
  /**
   * Handle a message from some other participant Acking us as the Leader.
   *
   * We validate that the sending Monitor is allowed to participate based on
   * its supported features, add it to peer_info, and pass the ack to our
   * ElectionLogic.
   *
   * @pre   Message epoch is from the current or a newer epoch
   *
   * @param m A message with an operation type of OP_ACK
   */
  // 在计票前记录支持者的能力和元数据。
  void handle_ack(MonOpRequestRef op);
  /**
   * Handle a message from some other participant declaring Victory.
   *
   * We just got a message from someone declaring themselves Victorious, thus
   * the new Leader.
   *
   * We pass the Victory to our ElectionLogic, and if it confirms the
   * victory we lose the election and start following this Leader. Otherwise,
   * drop the message.
   *
   * @pre   Message epoch is from the current or a newer epoch
   * @post  Election is not on-going
   * @post  Updated @p epoch
   * @post  We have a new quorum if we lost the election
   *
   * @param m A message with an operation type of OP_VICTORY
   */
  // 仅接受通过策略和轮次校验的胜者并安装其命令集。
  void handle_victory(MonOpRequestRef op);
  /**
   * Send a nak to a peer who's out of date, containing information about why.
   *
   * If we get a message from a peer who can't support the required quorum
   * features, we have to ignore them. This function will at least send
   * them a message about *why* they're being ignored -- if they're new
   * enough to support such a message.
   *
   * @param m A message from a monitor not supporting required features. We
   * take ownership of the reference.
   */
  // 沿原连接告知提议者集群的最低能力要求。
  void nak_old_peer(MonOpRequestRef op);
  /**
   * Handle a message from some other participant declaring
   * we cannot join the quorum.
   *
   * Apparently the quorum requires some feature that we do not implement. Shut
   * down gracefully.
   *
   * @pre Election is on-going.
   * @post We've shut down.
   *
   * @param m A message with an operation type of OP_NAK
   */
  // 收到不兼容通知后报告缺失项并退出进程。
  void handle_nak(MonOpRequestRef op);
  /**
   * Send a ping to the specified peer.
   * @n optional time that we will use instead of calling ceph_clock_now()
   */
  // 可借用调用方的时间戳，返回假表示编号无效，真只表示已交给消息层。
  bool send_peer_ping(int peer, const utime_t *n=NULL);
  /**
   * Check the state of pinging the specified peer. This is our
   * "tick" for heartbeating; scheduled by itself and begin_peer_ping().
   */
  // 正常周期内检查确认进度，超时后移交失联探测。
  void ping_check(int peer);
  /**
   * Move the peer out of live_pinging into dead_pinging set
   * and schedule dead_ping()ing on it.
   */
  // 将目标转入失联集合并安排首次重试。
  void begin_dead_ping(int peer);
  /**
   * Checks that the peer is still marked for dead pinging,
   * and then marks it as dead for the appropriate interval.
   */
  // 为仍失联的目标按新增时长扣分并继续发送探测。
  void dead_ping(int peer);
  /**
   * Handle a ping from another monitor and assimilate the data it contains.
   */
  // 合并随心跳传播的报告并区分请求与回显。
  void handle_ping(MonOpRequestRef op);
  /**
   * Update our view of everybody else's connectivity based on the provided
   * tracker bufferlist
   */
  // 解码对端跟踪器并按各作者版本合入实时视图。
  void assimilate_connection_reports(const bufferlist& bl);
  
 public:
  /**
   * @defgroup Elector_h_ElectionOwner Functions from the ElectionOwner interface
   * @{
   */
  /* Commit the given epoch to our MonStore.
   * We also take the opportunity to persist our peer_tracker.
   */
  // 在同一本地事务中保存选举轮次和评分。
  void persist_epoch(epoch_t e);
  /* Read the epoch out of our MonStore */
  // 读取上次保存的选举轮次供逻辑层恢复。
  epoch_t read_persisted_epoch() const;
  /* Write a nonsense key "election_writeable_test" to our MonStore */
  // 首次竞选验证本地写路径。
  void validate_store();
  /* Reset my tracking. Currently, just call Monitor::join_election() */
  // 通知 Monitor 等待在途写并重置原角色。
  void notify_bump_epoch();
  /* Call a new election: Invoke Monitor::start_election() */
  // 经 Monitor 的起选入口重新初始化竞选。
  void trigger_new_election();
  /* Retrieve rank from the Monitor */
  // 从宿主读取当前编号，可能尚未确定。
  int get_my_rank() const;
  /* Send MMonElection OP_PROPOSE to every monitor in the map. */
  // 广播提议，附加区与实时评分区分别传送。
  void propose_to_peers(epoch_t e, bufferlist &bl);
  /* bootstrap() the Monitor */
  // 重回引导阶段重新发现成员。
  void reset_election();
  /* Retrieve the Monitor::has_ever_joined member */
  // 是否曾入群决定计票失败后的恢复方式。
  bool ever_participated() const;
  /* Retrieve monmap->size() */
  // 返回当前成员总数，包括未进入 quorum 的节点。
  unsigned paxos_size() const;
  /* Right now we don't disallow anybody */
  // 记录当前不得担任领导者的编号，不从计票分母排除。
  std::set<int> disallowed_leaders;
  // 策略层借用禁任集合做资格判断。
  const std::set<int>& get_disallowed_leaders() const { return disallowed_leaders; }
  /**
   * Check if the monitor is the tiebreaker in a stretch cluster.
   *
   * @returns true if the Monitor is the tiebreaker, false otherwise.
   */
  // 按 monmap 名称核对指定编号是否为仲裁节点。
  bool is_tiebreaker(int rank) const;
  /**
   * Check if the mon is marked dwon in stretch mode.
   *
   * @returns true if the monitor is marked down in stretch mode,
   * otherwise return false.
   */
  // 检查拉伸模式下该编号对应的名称是否被标为离线。
  bool is_stretch_marked_down_mons(int from) const;
  /**
   * Reset the expire_event timer so we can limit the amount of time we 
   * will be electing. Clean up our peer_info.
   *
   * @post  we reset the expire_event timer
   */
  // 建立自票的能力记录并开始等待确认。
  void _start();
  /**
   * Send an MMonElection message deferring to the identified monitor. We
   * also increase the election timeout so the monitor we defer to
   * has some time to gather deferrals and actually win. (FIXME: necessary to protocol?)
   *
   * @post  we sent an ack message to @p who
   * @post  we reset the expire_event timer
   *
   * @param who Some other monitor's numeric identifier. 
   */
  // 发出让票确认并延长胜选等待期限。
  void _defer_to(int who);
  /**
   * Our ElectionLogic told us we won an election! Identify the quorum
   * features, tell our new peons we've won, and invoke Monitor::win_election().
   */
  // 汇总支持者能力并向新 quorum 宣告胜选。
  void message_victory(const std::set<int>& quorum);
  /* Check if rank is in mon->quorum */
  // 查询指定编号是否属于 Monitor 当前保存的 quorum。
  bool is_current_member(int rank) const;
  /*
   * @}
   */
  /**
   * Persist our peer_tracker to disk.
   */
  // 按跟踪器的版本间隔单独保存连通分数。
  void persist_connectivity_scores();

  // 构造时指回当前实例，不拥有另一份选举器。
  Elector *elector;
  
  /**
   * Create an Elector class
   *
   * @param m A Monitor instance
   * @param strategy The election strategy to use, defined in MonMap/ElectionLogic
   */
  // 从 Monitor 配置建立跟踪器并恢复已保存的评分。
  explicit Elector(Monitor *m, int strategy);
  // 成员随对象销毁，定时事件由关闭路径另行处理。
  virtual ~Elector() {}

  /**
   * Inform this class it is supposed to shutdown.
   *
   * We will simply cancel the @p expire_event if any exists.
   *
   * @post @p expire_event is cancelled 
   */
  // 关闭时撤销当前选举截止事件。
  void shutdown();

  /**
   * Obtain our epoch from ElectionLogic.
   *
   * @returns Our current epoch number
   */
  // 提供逻辑层轮次给消息构造和接收校验。
  epoch_t get_epoch() { return logic.get_epoch(); }

  /**
   * If the Monitor knows there are no Paxos peers (so
   * we are rank 0 and there are no others) we can declare victory.
   */
  // 单成员走独立轮次推进路径，无需发送提议。
  void declare_standalone_victory() {
    logic.declare_standalone_victory();
  }
  /**
   * Tell the Elector to start pinging a given peer.
   * Do this when you discover a peer and it has a rank assigned.
   * We do it ourselves on receipt of pings and when receiving other messages.
   */
  // 能力允许时启动对一个成员的周期性探测。
  void begin_peer_ping(int peer);
  /**
   * Handle received messages.
   *
   * We will ignore all messages that are not of type @p MSG_MON_ELECTION
   * (i.e., messages whose interface is not of type @p MMonElection). All of
   * those that are will then be dispatched to their operation-specific
   * functions.
   *
   * @param m A received message
   */
  // 分派选举与心跳消息，两类消息的准入条件不同。
  void dispatch(MonOpRequestRef op);

  /**
   * Call an election.
   *
   * This function simply calls ElectionLogic::start.
   */
  // 由 Monitor 发起本机竞选，参与开关在逻辑层检查。
  void call_election() {
    logic.start();
  }

  /**
   * Stop participating in subsequent Elections.
   *
   * @post @p participating is false
   */
  // 暂停起选及选举消息处理，不撤销已经排队的定时事件。
  void stop_participating() { logic.participating = false; }
  /**
   * Start participating in Elections.
   *
   * If we are already participating (i.e., @p participating is true), then
   * calling this function is moot.
   *
   * However, if we are not participating (i.e., @p participating is false),
   * then we will start participating by setting @p participating to true and
   * we will call for an Election.
   *
   * @post  @p participating is true
   */
  // 恢复参与资格，此调用本身不发提议。
  void start_participating();
  /**
  * Check if our peer_tracker is self-consistent, not suffering from
  * https://tracker.ceph.com/issues/58049
  */
  // 检查跟踪器中的身份和最大作者编号是否符合当前成员表。
  bool peer_tracker_is_clean();

  std::set<std::pair<unsigned, unsigned>> get_netsplit_peer_tracker(std::set<unsigned> &mons_down);

  /**
   * Forget everything about our peers. :(
   */
  // 清空过期报告并对齐本机身份。
  void notify_clear_peer_state();
  /**
   * Notify that our local rank has changed
   * and we may need to update internal data structures.
   */
  // 本机换号时避免继续把自己的新编号当作探测目标。
  void notify_rank_changed(int new_rank);
  /**
   * A peer has been removed so we should clean up state related to it.
   * This is safe to call even if we haven't joined or are currently
   * in a quorum.
   */
  // 按删除前编号迁移探测集合，本机新编号取自当前成员表。
  void notify_rank_removed(unsigned rank_removed, unsigned new_rank);
  // 将 monmap 中的策略同步给选举逻辑。
  void notify_strategy_maybe_changed(int strategy);
  /**
   * Set the disallowed leaders.
   *
   * If you call this and the new disallowed set
   * contains your current leader, you are
   * responsible for calling an election!
   *
   * @returns false if the set is unchanged,
   *   true if the set changed
   */
  // 仅在禁任名单实际改变时返回真，供调用者判断是否需要后续动作。
  bool set_disallowed_leaders(const std::set<int>& dl) {
    // 集合相同则保留原记录并报告无变化。
    if (dl == disallowed_leaders) return false;
    disallowed_leaders = dl;
    return true;
  }
  /**
   * process all pending pings when quorum is established
   *
   */
  // quorum 能力明确后重新尝试此前推迟的目标。
  void process_pending_pings();
  void dump_connection_scores(Formatter *f) {
    f->open_object_section("connection scores");
    peer_tracker.dump(f);
    f->close_section();
  }
  /**
   * @}
   */
};

#endif
