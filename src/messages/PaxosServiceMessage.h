// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#ifndef CEPH_PAXOSSERVICEMESSAGE_H
#define CEPH_PAXOSSERVICEMESSAGE_H

#include "msg/Message.h"
#include "mon/Session.h"
#include "include/encoding.h"
#include "include/types.h" // for epoch_t, version_t

#include <cstdint>
#include <string_view>

// 监视器服务消息共用版本前缀，具体业务消息负责接续自己的载荷。
class PaxosServiceMessage : public Message {
public:
  // 请求给出服务可读所需的最低版本，零仍须等待服务有已提交且可读的状态。
  version_t version;
  // 历史会话监视器编号仍占有符号十六位，默认负一。
  __s16 deprecated_session_mon;
  // 历史会话事务号保留原宽度，当前转发应答由 MRoute 单独关联。
  uint64_t deprecated_session_mon_tid;

  // track which epoch the leader received a forwarded request in, so we can
  // discard forwarded requests appropriately on election boundaries.
  // 领导者接收转发时本地记录选举轮次，非零且早于当前轮次的请求会被丢弃。
  epoch_t rx_election_epoch;

  // 默认入口以零初始化版本及选举标记，不附加具体服务的字段。
  PaxosServiceMessage()
    : Message{MSG_PAXOS},
      version(0), deprecated_session_mon(-1), deprecated_session_mon_tid(0),
      rx_election_epoch(0) { }
  // 派生类分别指定服务版本和消息头的编码、兼容版本，二者用途不同。
  PaxosServiceMessage(int type, version_t v, int enc_version=1, int compat_enc_version=0)
    : Message{type, enc_version, compat_enc_version},
      version(v), deprecated_session_mon(-1), deprecated_session_mon_tid(0),
      rx_election_epoch(0)  { }
 protected:
  // 通过基类释放消息时由派生类先清理自身持有的资源。
  ~PaxosServiceMessage() override {}

 public:
  // 派生消息在写业务字段前调用此函数，接收端记录的选举轮次不随包发送。
  void paxos_encode() {
    using ceph::encode;
    // 先写服务版本，供分发时判断是否需要挂起并在可读后重试。
    encode(version, payload);
    // 两个废弃字段仍按原顺序占位，以保持业务数据的起始位置。
    encode(deprecated_session_mon, payload);
    encode(deprecated_session_mon_tid, payload);
  }

  // 通过引用推进派生类的同一个游标，使后续解码从公共前缀之后开始。
  void paxos_decode(ceph::buffer::list::const_iterator& p ) {
    using ceph::decode;
    // 恢复服务版本，消息格式仍由外层消息头描述。
    decode(version, p);
    // 消费历史会话信息，不能将这些字节当成业务字段。
    decode(deprecated_session_mon, p);
    decode(deprecated_session_mon_tid, p);
  }

  // 具体消息必须覆盖编码入口，误用基类实现会直接终止进程。
  void encode_payload(uint64_t features) override {
    ceph_abort();
    paxos_encode();
  }

  // 解码同样要求派生类显式处理载荷，基类不会自动接受只有前缀的消息。
  void decode_payload() override {
    ceph_abort();
    auto p = payload.cbegin();
    paxos_decode(p);
  }

  std::string_view get_type_name() const override { return "PaxosServiceMessage"; }
};

#endif
