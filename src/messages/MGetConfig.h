// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"

// 向配置监视器描述配置适用对象，监视器生成匹配的配置后沿请求连接返回 MConfig。
class MGetConfig : public Message {
public:
  // 第 1 版依次携带实体、主机和设备类别。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 实体名用于匹配进程类型和具体实例的配置。
  EntityName name;  ///< e.g., mon.a, client.foo
  // 监视器按主机名从 CRUSH 查询完整位置。
  std::string host;      ///< our hostname
  // 设备类别参与配置筛选，未另行指定时字符串为空。
  std::string device_class;

  // 接收端先按消息类型构造，再从载荷填入筛选条件。
  MGetConfig() : Message{MSG_GET_CONFIG, HEAD_VERSION, COMPAT_VERSION} { }
  // 用实体和主机创建请求，设备类别可由调用方另行设置。
  MGetConfig(const EntityName& n, const std::string& h)
    : Message{MSG_GET_CONFIG, HEAD_VERSION, COMPAT_VERSION},
      name(n),
      host(h) {}

  std::string_view get_type_name() const override {
    return "get_config";
  }
  void print(std::ostream& o) const override {
    o << "get_config(" << name << "@" << host;
    if (device_class.size()) {
      o << " device_class " << device_class;
    }
    o << ")";
  }

  // 恢复配置匹配条件，实际位置查询在 ConfigMonitor 中进行。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取目标实体，再取位置查询所需的主机和类别过滤条件。
    decode(name, p);
    decode(host, p);
    decode(device_class, p);
  }

  // 实体名、主机名和设备类别按固定次序发送，无特性分支。
  void encode_payload(uint64_t) override {
    using ceph::encode;
    encode(name, payload);
    encode(host, payload);
    // 即使设备类别为空也保留这一项，接收端会无条件读取。
    encode(device_class, payload);
  }
};
