// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "PaxosServiceMessage.h"
#include "osd/osd_types.h"
#include "include/types.h"

// 把按图版本查到的清理记录交给预启动中的 OSD 补齐本地索引。
class MMonGetPurgedSnapsReply final : public PaxosServiceMessage {
public:
  // 起点须匹配在途请求和超级块进度，终点可能是越过请求上限的首个键。
  epoch_t start, last;
  // 外层按图版本、内层按池编号索引，叶子是该池已清理的快照编号区间集。
  std::map<epoch_t,mempool::osdmap::map<int64_t,snap_interval_set_t>> purged_snaps;

  // 监视器回显请求起点并填入扫描终点，随后换入查询结果。
  MMonGetPurgedSnapsReply(epoch_t s=0, epoch_t l=0)
    : PaxosServiceMessage{MSG_MON_GET_PURGED_SNAPS_REPLY, 0},
      start(s),
      last(l) {}
private:
  // OSD 用作用域守卫释放应答，过期或不匹配的回复也走同一收尾路径。
  ~MMonGetPurgedSnapsReply() final {}

public:
  // 标识返回清理历史的消息，区别于发起扫描的请求。
  std::string_view get_type_name() const override {
    return "mon_get_purged_snaps_reply";
  }
  // 只显示扫描边界，不能据此推断每个版本都有记录。
  void print(std::ostream& out) const override {
    out << "mon_get_purged_snaps_reply([" << start << "," << last << "])";
  }

  // 将覆盖范围与稀疏的清理记录一起发送，空结果也能携带进度。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务头和扫描边界，再写各池快照区间。
    paxos_encode();
    encode(start, payload);
    encode(last, payload);
    encode(purged_snaps, payload);
  }
  // 解出记录后仍须由 OSD 核对预启动状态和在途请求。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读出边界后，接收方取回复终点和请求上限的较小者作为覆盖终点。
    paxos_decode(p);
    decode(start, p);
    decode(last, p);
    // OSD 丢弃越界行，将有效记录和超级块进度放入同一事务排队。
    decode(purged_snaps, p);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
