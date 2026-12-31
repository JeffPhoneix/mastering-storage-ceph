// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "messages/PaxosServiceMessage.h"

// OSD 看到自己已被标为 down 后可尽力补报死亡版本，监视器只对已下线的目标受理。
class MOSDMarkMeDead final : public PaxosServiceMessage {
private:
  // 第 1 版只需集群、目标编号和死亡版本。
  static constexpr int HEAD_VERSION = 1;
  // 收发双方以首版布局为兼容起点。
  static constexpr int COMPAT_VERSION = 1;

 public:
  // 监视器据此校验集群和请求来源。
  uuid_d fsid;
  // 监视器检查该编号仍存在且已下线，否则尝试回送更新的映射。
  int32_t target_osd;
  // 上报方看到的映射版本，监视器把它写入待提交的 dead_epoch。
  epoch_t epoch = 0;

  // 为解码预留空消息，初始服务版本为零。
  MOSDMarkMeDead()
    : PaxosServiceMessage{MSG_OSD_MARK_ME_DEAD, 0,
			  HEAD_VERSION, COMPAT_VERSION} { }
  // 从已观察到下线的映射生成补报，成功提交后监视器无需另发确认。
  MOSDMarkMeDead(const uuid_d &fs, int osd,
		 epoch_t e)
    : PaxosServiceMessage{MSG_OSD_MARK_ME_DEAD, e,
			  HEAD_VERSION, COMPAT_VERSION},
      fsid(fs), target_osd(osd),
      epoch(e) {}
 private:
  // 由消息引用计数控制销毁时机。
  ~MOSDMarkMeDead() final {}

public:
  // 提供死亡版本，也作为监视器补发后续映射的基准。
  epoch_t get_epoch() const { return epoch; }

  // 恢复监视器服务请求及死亡版本声明。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先越过服务头，再取集群标识以供来源检查。
    paxos_decode(p);
    decode(fsid, p);
    // 目标编号与其死亡版本成对读取，接收方另查当前上下线状态。
    decode(target_osd, p);
    decode(epoch, p);
  }

  // 按首版格式封装独立的死亡声明。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先序列化公共服务字段，再明确首版兼容边界。
    paxos_encode();
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 写出集群、目标和观察版本，消息中没有请求确认的开关。
    encode(fsid, payload);
    encode(target_osd, payload, features);
    encode(epoch, payload);
  }

  std::string_view get_type_name() const override { return "MOSDMarkMeDead"; }
  void print(std::ostream& out) const override {
    out << "MOSDMarkMeDead("
	<< "osd." << target_osd
	<< ", epoch " << epoch
	<< ", fsid=" << fsid
	<< ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
