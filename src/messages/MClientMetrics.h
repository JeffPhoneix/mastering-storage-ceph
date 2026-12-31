// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_CLIENT_METRICS_H
#define CEPH_MDS_CLIENT_METRICS_H

#include <vector>

#include "msg/Message.h"
#include "include/cephfs/metrics/Types.h"

// 客户端把一次采集的多种指标合并发送给 MDS。
class MClientMetrics final : public SafeMessage {
private:
  // 首版协议将整批更新编码为一个向量。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  // 消息优先级比高优先级常量低一级。
  static constexpr int PRIORITY = CEPH_MSG_PRIO_HIGH-1;

public:
  // 每项自带指标类型，允许同一批次携带不同统计值。
  // MetricsHandler 在恢复期间丢弃整批，正常时持锁查会话，找不到会话也不会逐项分派。
  std::vector<ClientMetricMessage> updates;

protected:
  // 接收端从空批次开始，沿用发送构造的优先级。
  MClientMetrics() : MClientMetrics(std::vector<ClientMetricMessage>{}) {
    set_priority(PRIORITY);
  }
  // 保存客户端本轮收集的指标，供消息队列稍后编码。
  MClientMetrics(std::vector<ClientMetricMessage> updates)
    : SafeMessage(CEPH_MSG_CLIENT_METRICS, HEAD_VERSION, COMPAT_VERSION), updates(updates) {
    // 入队前设置指标消息的调度优先级。
    set_priority(PRIORITY);
  }
  ~MClientMetrics() final {}

public:
  std::string_view get_type_name() const override {
    return "client_metrics";
  }

  void print(std::ostream &out) const override {
    out << "client_metrics ";
    for (auto &i : updates) {
      i.print(&out);
    }
  }

  // 一次写入条目数和各项带类型的内容。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(updates, payload);
  }

  // 从载荷起点恢复完整的指标批次。
  void decode_payload() override {
    using ceph::decode;
    auto iter = payload.cbegin();
    decode(updates, iter);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif // CEPH_MDS_CLIENT_METRICS_H
