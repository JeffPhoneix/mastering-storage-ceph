// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MESSAGES_MMDSPING_H
#define CEPH_MESSAGES_MMDSPING_H

#include "include/types.h"
#include "messages/MMDSOp.h"

// 零号 rank 向指标提供方发送探测，后者在指标消息中回传序号。
class MMDSPing final : public MMDSOp {
private:
  // 探测消息第一版只传一个序号。
  static constexpr int HEAD_VERSION = 1;
  // 对端需能理解第一版探测格式。
  static constexpr int COMPAT_VERSION = 1;
public:
  // MDSPinger 按 rank 分配序号并在本地记录发送时间，序号本身不表示时间。
  version_t seq;

protected:
  // 接收工厂创建空探测消息，序号须由解码提供。
  MMDSPing() : MMDSOp(MSG_MDS_PING, HEAD_VERSION, COMPAT_VERSION) {
  }
  // 发送时保存与本地计时记录对应的序号。
  MMDSPing(version_t seq)
    : MMDSOp(MSG_MDS_PING, HEAD_VERSION, COMPAT_VERSION), seq(seq) {
  }
  // 消息销毁不删除计时记录，该记录由 MDSPinger 管理。
  ~MMDSPing() final {}

public:
  std::string_view get_type_name() const override {
    return "mdsping";
  }

  void print(std::ostream &out) const override {
    out << "mdsping";
  }

  // 仅发送序号，计时所用时钟无需跨节点同步。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(seq, payload);
  }

  // 读出供下一批指标回显的序号。
  void decode_payload() override {
    using ceph::decode;
    auto iter = payload.cbegin();
    // MetricsHandler 在自身锁下更新序号，和零号 rank 切换时的重置互斥。
    decode(seq, iter);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif // CEPH_MESSAGES_MMDSPING_H
