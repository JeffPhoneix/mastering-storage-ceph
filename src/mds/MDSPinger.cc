// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mds/MDSPinger.h"
#include "mds/MDSRank.h"
#include "messages/MMDSPing.h"
#include "msg/msg_types.h" // for entity_addrvec_t
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds.pinger " << __func__

// 保存本地发送端，周期探测由 MetricAggregator 的线程驱动。
MDSPinger::MDSPinger(MDSRank *mds)
  : mds(mds) {
}

// 每轮为一个活跃 rank 登记新探测，无需等待上轮回复。
void MDSPinger::send_ping(mds_rank_t rank, const entity_addrvec_t &addr) {
  dout(10) << ": rank=" << rank << dendl;

  // 从查表到交给发送端一直持锁，重置和回报校验无法在分配序号与登记时间之间插入。
  std::scoped_lock locker(lock);
  // 仅新建条目时设置初始计时起点，持续发探测不会给无响应的 rank 续期。
  auto [it, inserted] = ping_state_by_rank.emplace(rank, PingState());
  if (inserted) {
    dout(20) << ": init ping pong state for rank=" << rank << dendl;
  }

  auto &ping_state = it->second;
  // 取出本次序号，同时为该 rank 的下一轮探测预留后继序号。
  auto last_seq = ping_state.last_seq++;

  // 在投递前记下本地时刻，后续指标消息只需带回序号即可定位计时起点。
  ping_state.seq_time_map.emplace(last_seq, clock::now());

  dout(10) << ": sending ping with sequence=" << last_seq << " to rank="
           << rank << dendl;
  // 此处仍持锁调用直接转交给 Messenger 的地址重载，未检查返回值，也未回滚发送记录。
  mds->send_message_mds(make_message<MMDSPing>(last_seq), addr);
}

// 用指标消息携带的 rank 和序号校验整批更新，失败时聚合器跳过该批指标。
bool MDSPinger::pong_received(mds_rank_t rank, version_t seq) {
  dout(10) << ": rank=" << rank << ", sequence=" << seq << dendl;

  // 持锁完成两级查找和确认，防止重置删除正在使用的发送记录。
  std::scoped_lock locker(lock);
  auto it1 = ping_state_by_rank.find(rank);
  // 首次探测前或重置后尚未重建状态时，迟到的上报不能自行建立探测状态。
  if (it1 == ping_state_by_rank.end()) {
    // this *might* just happen on mds failover when a non-rank-0 mds
    // acks backs a ping message from an earlier rank 0 mds to a newly
    // appointed rank 0 mds (possible?).
    // or when non rank 0 active MDSs begin sending metric updates before
    // rank 0 can start pinging it (although, that should resolve out soon).
    dout(10) << ": received pong from rank=" << rank << " to which ping was never"
             << " sent (ignoring...)." << dendl;
    return false;
  }

  auto &ping_state = it1->second;
  // find incoming seq timestamp for updation
  // 只在上报方自己的记录中查找，不同 rank 可以使用相同序号。
  auto it2 = ping_state.seq_time_map.find(seq);
  // 未登记的序号和已淘汰的旧序号都不能改变滞后判断的起点。
  if (it2 == ping_state.seq_time_map.end()) {
    // rank still bootstrapping
    dout(10) << ": pong received for unknown ping sequence " << seq
             << ", rank " << rank << " should catch up soon." << dendl;
    return false;
  }

  // 使用探测发送时刻，重复收到同一序号不会把计时起点推到本次收报时刻。
  ping_state.last_acked_time = it2->second;
  // 删除区间不含 it2，允许下一批指标沿用该序号，同时阻止更早的回报使时间倒退。
  ping_state.seq_time_map.erase(ping_state.seq_time_map.begin(), it2);

  // 序号校验通过，调用方可继续应用指标，是否滞后另行判断。
  return true;
}

// 聚合器根据 MDSMap 移除不再活跃的 rank 时，同步清除其探测状态。
void MDSPinger::reset_ping(mds_rank_t rank) {
  dout(10) << ": rank=" << rank << dendl;

  // 查找和删除共用临界区，避免与该 rank 的发送或确认交错。
  std::scoped_lock locker(lock);
  auto it = ping_state_by_rank.find(rank);
  // 若在第一轮探测前就退出活跃集合，则没有需要回收的记录。
  if (it == ping_state_by_rank.end()) {
    dout(10) << ": rank=" << rank << " was never sent ping request." << dendl;
    return;
  }

  // remove the rank from ping state, send_ping() will init it
  // later when invoked.
  // 连同序号计数和所有时间戳一起删除，再次加入后首次发送会重新计时。
  ping_state_by_rank.erase(it);
}

// 为指标报告判断该 rank 的探测确认进度是否已超过宽限期。
bool MDSPinger::is_rank_lagging(mds_rank_t rank) {
  dout(10) << ": rank=" << rank << dendl;

  // 持锁读取计时起点，避免取样期间被新回报改写或被重置移除。
  std::scoped_lock locker(lock);
  auto it = ping_state_by_rank.find(rank);
  // 新加入的活跃 rank 可能还没轮到首次探测，此时报告不标记滞后。
  if (it == ping_state_by_rank.end()) {
    derr << ": rank=" << rank << " was never sent ping request." << dendl;
    return false;
  }

  // 尚无有效回报时，计时起点仍为该 rank 的探测状态创建时刻。
  auto now = clock::now();
  // 将单调时间差换算为秒，保留不足一秒的部分。
  auto since = std::chrono::duration<double>(now - it->second.last_acked_time).count();
  // 严格超过配置的秒数才标记滞后，等于阈值时仍在宽限期内。
  if (since > g_conf().get_val<std::chrono::seconds>("mds_ping_grace").count()) {
    dout(5) << ": rank=" << rank << " is lagging a pong response (last ack time is "
            <<  it->second.last_acked_time << ")" << dendl;
    // 只向报告方返回滞后标记，保留记录供后续上报匹配。
    return true;
  }

  return false;
}
