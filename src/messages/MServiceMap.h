// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"
#include "mgr/ServiceMap.h"

// 监视器在订阅起点不高于当前版本时下发服务图快照。
class MServiceMap final : public Message {
public:
  // 管理器按图版本推进订阅进度，再更新集群状态并通知服务端。
  ServiceMap service_map;

  // 接收端先建立空图供载荷解码填充。
  MServiceMap() : Message{MSG_SERVICE_MAP} { }
  // 复制订阅检查时的服务图，后续发送不依赖监视器原对象的存活期。
  explicit MServiceMap(const ServiceMap& sm)
    : Message{MSG_SERVICE_MAP},
      service_map(sm) {
  }
private:
  // 最后一个消息引用释放时一并释放快照。
  ~MServiceMap() final {}

public:
  std::string_view get_type_name() const override { return "service_map"; }
  void print(std::ostream& out) const override {
    out << "service_map(e" << service_map.epoch << " "
	<< service_map.services.size() << " svc)";
  }
  // 将连接协商的特性传给服务图，由嵌套记录选择兼容表示。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(service_map, payload, features);
  }
  // 从载荷整体恢复服务图和版本，订阅进度由管理器接收后更新。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(service_map, p);
  }
private:
  // 消息工厂支持从现有快照构造订阅更新。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
