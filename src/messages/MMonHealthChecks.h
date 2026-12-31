// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MMON_HEALTH_CHECKS_H
#define CEPH_MMON_HEALTH_CHECKS_H

#include "messages/PaxosServiceMessage.h"
#include "mon/health_check.h"

// 非领导监视器发现本机健康检查变化时，将整份检查表发给领导者。
class MMonHealthChecks final : public PaxosServiceMessage {
public:
  // 首版正文包含公共服务头和一份检查表。
  static constexpr int HEAD_VERSION = 1;
  // 最低兼容版本与当前消息格式相同。
  static constexpr int COMPAT_VERSION = 1;

  // 以检查标识组织本机结果，空表也能替换该成员先前的告警。
  health_check_map_t health_checks;

  // 接收端先建立空表，随后由载荷填充。
  MMonHealthChecks()
    : PaxosServiceMessage{MSG_MON_HEALTH_CHECKS, HEAD_VERSION, COMPAT_VERSION} {
  }
  // 发送时复制本次检查快照，调用方原表仍可继续使用。
  MMonHealthChecks(health_check_map_t& m)
    : PaxosServiceMessage{MSG_MON_HEALTH_CHECKS, HEAD_VERSION, COMPAT_VERSION},
      health_checks(m)
  {}

private:
  // 领导者移走检查表后即可释放消息。
  ~MMonHealthChecks() final { }

public:
  // 用独立消息名称区分现用检查表与旧统计消息。
  std::string_view get_type_name() const override { return "mon_health_checks"; }
  // 只汇报检查条目数，不展开每条告警的详情。
  void print(std::ostream &o) const override {
    o << "mon_health_checks(" << health_checks.checks.size() << " checks)";
  }

  // 恢复成员上报的整份检查表。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 公共字段之后是检查结果，成员排名由消息来源确定。
    paxos_decode(p);
    // HealthMonitor 将结果移入该排名的待提交项，收到消息时尚未提交。
    decode(health_checks, p);
  }

  // 按快照发送，接收方无需逐项重放告警增删。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写 Paxos 服务头，再编码本机检查表。
    paxos_encode();
    encode(health_checks, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
