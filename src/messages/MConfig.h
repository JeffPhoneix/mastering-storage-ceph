// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"

// 监视器向会话发送已选出的配置，MonClient 区分启动时同步应用和运行时异步更新。
class MConfig : public Message {
public:
  // 当前格式只编码一张配置表，最低兼容版本同为 1。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // use transparent comparator so we can lookup in it by std::string_view keys
  // 键为配置项名，值保留字符串形式，接收端应用配置时再解释。
  std::map<std::string,std::string,std::less<>> config;

  // 接收端按配置消息类型构造空表，等待解码。
  MConfig() : Message{MSG_CONFIG, HEAD_VERSION, COMPAT_VERSION} { }
  // 复制会话中的配置快照，监视器仍保留原表用于下一轮变化比较。
  MConfig(const std::map<std::string,std::string,std::less<>>& c)
    : Message{MSG_CONFIG, HEAD_VERSION, COMPAT_VERSION},
      config{c} {}
  // 调用方交出临时配置表时直接接管其内容。
  MConfig(std::map<std::string,std::string,std::less<>>&& c)
    : Message{MSG_CONFIG, HEAD_VERSION, COMPAT_VERSION},
      config{std::move(c)} {}

  std::string_view get_type_name() const override {
    return "config";
  }
  void print(std::ostream& o) const override {
    o << "config(" << config.size() << " keys" << ")";
  }

  // 还原整张表，启动阶段由等待配置的线程取走，运行阶段交给异步回调。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(config, p);
  }

  // 发送会话当前配置的完整键值集合，载荷中没有逐项增删指令。
  void encode_payload(uint64_t) override {
    using ceph::encode;
    encode(config, payload);
  }

};
