// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"

// 服务进程退出时请求注销，DaemonServer 即使查不到实例也回送原消息唤醒等待方。
class MMgrClose : public Message {
private:

  // 首版注销消息仅传定位实例所需的两个名字。
  static constexpr int HEAD_VERSION = 1;
  // 请求和回执共用第 1 版布局。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 与打开会话时的实例名配对，供服务端移除对应的守护进程状态。
  std::string daemon_name;
  // 显式服务名决定所属服务，缺省时服务端按对端类型构造查询键。
  std::string service_name;  // optional; otherwise infer from entity type

  // 从请求或回执恢复同一对名称，协议没有另设注销结果码。
  void decode_payload() override
  {
    using ceph::decode;
    auto p = payload.cbegin();
    // 实例名在前，服务名在后，两端据此区分同名的不同服务实例。
    decode(daemon_name, p);
    decode(service_name, p);
  }

  // MgrClient 仅在服务会话支持 Mimic 时发送，等待回执超时后仍继续关闭。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 两个名称都写入消息，服务名为空时也保留其位置。
    encode(daemon_name, payload);
    encode(service_name, payload);
  }

  std::string_view get_type_name() const override { return "mgrclose"; }
  void print(std::ostream& out) const override {
    out << get_type_name() << "(";
    if (service_name.length()) {
      out << service_name;
    } else {
      out << ceph_entity_type_name(get_source().type());
    }
    out << "." << daemon_name;
    out << ")";
  }

  // 同一消息类型用于往返，回执只表明服务端走完本地注销路径。
  MMgrClose()
    : Message{MSG_MGR_CLOSE, HEAD_VERSION, COMPAT_VERSION}
  {}

private:
  // 工厂返回的引用允许服务端直接把收到的消息交回连接发送。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
