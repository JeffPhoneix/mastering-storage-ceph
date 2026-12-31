// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_METRICS_H
#define CEPH_MDS_METRICS_H

#include "messages/MMDSOp.h"
#include "mds/MDSPerfMetricTypes.h"

// 各 rank 通过指标上报回显探测序号，零号 rank 校验后才合并更新。
class MMDSMetrics final : public MMDSOp {
private:
  // 当前指标消息的外层版本为一，内部指标另由其类型编码。
  static constexpr int HEAD_VERSION = 1;
  // 接收端至少要能识别第一版指标封装。
  static constexpr int COMPAT_VERSION = 1;
public:
  // metrics messsage (client -> metrics map, rank, etc..)
  // 同一批次携带来源 rank、探测序号、按客户端组织的更新和子卷指标。
  metrics_message_t metrics_message;

protected:
  // 为接收端建立指标消息，数据在负载解码时填入。
  MMDSMetrics() : MMDSOp(MSG_MDS_METRICS, HEAD_VERSION, COMPAT_VERSION) {
  }
  // 保存本次采集结果，使发送队列中的消息拥有自己的批次。
  MMDSMetrics(metrics_message_t metrics_message)
    : MMDSOp(MSG_MDS_METRICS, HEAD_VERSION, COMPAT_VERSION),
      metrics_message(metrics_message) {
  }
  // 消息引用耗尽时释放本批次持有的指标容器。
  ~MMDSMetrics() final {}

public:
  std::string_view get_type_name() const override {
    return "mds_metrics";
  }

  void print(std::ostream &out) const override {
    out << "mds_metrics from rank=" << metrics_message.rank << " carrying "
        << metrics_message.client_metrics_map.size() << "+"
	<< metrics_message.subvolume_metrics.size() << " metric updates";
  }

  // 将连接特性传给内部编码器，由其处理指标字段的兼容性。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(metrics_message, payload, features);
  }

  // 还原整批指标，解码本身不修改聚合结果。
  void decode_payload() override {
    using ceph::decode;
    auto iter = payload.cbegin();
    // 聚合器持锁检查停机状态，再由 pong_received 核对 rank 和序号，未命中则跳过整批。
    decode(metrics_message, iter);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif // CEPH_MDS_METRICS_H
