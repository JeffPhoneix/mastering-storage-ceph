// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_PINGER_H
#define CEPH_MDS_PINGER_H

#include <map>

#include "common/ceph_mutex.h"
#include "common/ceph_time.h"
#include "include/cephfs/types.h" // for mds_rank_t
#include "include/types.h" // for version_t

// 聚合器从活跃 rank 表中取出目标地址列表，发送时按引用传入。
struct entity_addrvec_t;
// 本地 MDSRank 提供向目标地址发送消息的接口。
class MDSRank;

// rank 0 的指标聚合器用探测序号校验各 rank 的指标上报，并判断指标是否滞后。
class MDSPinger {
public:
  // 借用聚合器所属的 MDSRank，首次探测各目标时再建立状态。
  MDSPinger(MDSRank *mds);

  // send a ping message to an mds rank. initialize ping state if
  // required.
  // 按 rank 分配序号并向 addr 发出探测，返回时无需等到指标上报。
  void send_ping(mds_rank_t rank, const entity_addrvec_t &addr);

  // check if a pong response is valid. a pong reponse from an
  // mds is valid if at least one ping message was sent to the
  // mds and the sequence number in the pong is outstanding.
  // 仅当该 rank 仍保留 seq 的发送记录时才接受这批指标，允许重复回报最近确认的序号。
  bool pong_received(mds_rank_t rank, version_t seq);

  // reset the ping state for a given rank
  // rank 退出活跃集合时丢弃其全部记录，再次探测时从初始序号开始。
  void reset_ping(mds_rank_t rank);

  // check if a rank is lagging (based on pong response) responding
  // to a ping message.
  // 聚合器据此标记报告中指标滞后的 rank，尚无探测状态时返回假。
  bool is_rank_lagging(mds_rank_t rank);

private:
  // 用本机单调时钟计量宽限期，无需对端提供时间戳。
  using clock = ceph::coarse_mono_clock;
  // 发送记录和滞后判断的起点都取自同一个时钟。
  using time = ceph::coarse_mono_time;

  // Initial Sequence Number (ISN) of the first ping message sent
  // by rank 0 to other active ranks (incuding itself).
  // 从 1 起编，避开对端 MetricsHandler 重置后尚未收到探测时使用的 0。
  static constexpr uint64_t MDS_PINGER_ISN = 1;

  // 同一 rank 的多次探测可同时等待指标上报回传序号。
  struct PingState {
    // 保存下一次要发出的序号，发送时先取值再递增。
    version_t last_seq = MDS_PINGER_ISN;
    // 按序号保存本地发送时刻，确认时只淘汰比本次序号小的记录。
    std::map<version_t, time> seq_time_map;
    // 首次确认前从创建该条目时计时，之后从已确认探测的发送时刻计时。
    time last_acked_time = clock::now();
  };

  // 由所属 MDSRank 持有聚合器，这里只借用其发送接口。
  MDSRank *mds;
  // drop this lock when calling ->send_message_mds() else mds might
  // deadlock
  // 聚合器先持自身锁再进入各接口，此锁保护整张表及各 rank 的序号和时间记录。
  ceph::mutex lock = ceph::make_mutex("MDSPinger::lock");
  // 以逻辑 rank 为键，地址仅用于投递，不参与回报匹配。
  std::map<mds_rank_t, PingState> ping_state_by_rank;
};

#endif // CEPH_MDS_PINGER_H
