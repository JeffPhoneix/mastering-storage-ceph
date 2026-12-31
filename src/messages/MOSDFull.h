// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MOSDFULL_H
#define CEPH_MOSDFULL_H

#include "messages/PaxosServiceMessage.h"
#include "osd/OSDMap.h"

// tell the mon to update the full/nearfull bits.  note that in the
// future this message could be generalized to other state bits, but
// for now name it for its sole application.

// OSD 向监视器报告自身期望的容量状态，监视器按消息来源确定要更新的 OSD。
class MOSDFull final : public PaxosServiceMessage {
public:
  // 记录上报时的 OSDMap 版本，构造时也把它传给 Paxos 服务头。
  epoch_t map_epoch = 0;
  // 近满、回填已满和已满三位的目标值，零表示请求清除这些容量位。
  uint32_t state = 0;

private:
  // 消息按引用计数释放，发送后由消息层管理寿命。
  ~MOSDFull() final {}

public:
  // 用同一版映射和本地容量判断构造报告，监视器负责计算需要翻转的位。
  MOSDFull(epoch_t e, unsigned s)
    : PaxosServiceMessage{MSG_OSD_FULL, e}, map_epoch(e), state(s) { }
  // 接收端以零版本占位，解码时分别恢复服务头和报告字段。
  MOSDFull()
    : PaxosServiceMessage{MSG_OSD_FULL, 0} {}

public:
  // 序列化容量快照，载荷中无需再写来源 OSD 编号。
  void encode_payload(uint64_t features) {
    using ceph::encode;
    // 先写服务头，监视器可按其中的版本回送映射。
    paxos_encode();
    // 随后写报告版本和期望状态掩码，状态值本身不是异或增量。
    encode(map_epoch, payload);
    encode(state, payload);
  }
  // 恢复报告后由监视器检查来源实例和权限。
  void decode_payload() {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先解析服务头以区分公共版本与载荷内的映射版本。
    paxos_decode(p);
    // 读回映射版本和状态，prepare_full 只采纳三种容量位。
    decode(map_epoch, p);
    decode(state, p);
  }

  std::string_view get_type_name() const { return "osd_full"; }
  void print(std::ostream &out) const {
    std::set<std::string> states;
    OSDMap::calc_state_set(state, states);
    out << "osd_full(e" << map_epoch << " " << states << " v" << version << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
