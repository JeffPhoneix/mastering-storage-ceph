// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


#ifndef CEPH_MMGROPEN_H_
#define CEPH_MMGROPEN_H_

#include "msg/Message.h"

// 守护进程建立或重建 mgr 会话时发送，DaemonServer 先下发采集配置再查找实例。
class MMgrOpen : public Message {
private:
  // 第 3 版在注册信息后加入当前配置和编译期默认值。
  static constexpr int HEAD_VERSION = 3;
  // 第 1 版只提供实例名，接收端仍能按连接类型定位它。
  static constexpr int COMPAT_VERSION = 1;

public:

  // MgrClient 有服务名时使用登记的实例名，否则取本地配置中的实体编号。
  std::string daemon_name;
  // 服务名为空时，DaemonServer 从连接的对端类型推导服务类别。
  std::string service_name;  // optional; otherwise infer from entity type

  // 置真允许服务端新建服务实例，普通守护进程缺少记录时会被断连并触发元数据补取。
  bool service_daemon = false;
  // 服务注册携带的元数据用于更新守护进程索引，并在新增或更换实例时记入待发布服务表。
  std::map<std::string,std::string> daemon_metadata;
  // 服务端用它初始化服务状态，MgrClient 的打开路径未填此表，后续由报告刷新。
  std::map<std::string,std::string> daemon_status;

  // encode map<string,map<int32_t,string>> of current config
  // 非空时依次解出当前配置和被忽略的 MON 配置。
  ceph::buffer::list config_bl;

  // encode map<string,string> of compiled-in defaults
  // 服务端保留默认值编码并清空旧的已解码缓存。
  ceph::buffer::list config_defaults_bl;

  // 根据版本和服务标记确定可读字段，避免把配置误读成注册信息。
  void decode_payload() override
  {
    using ceph::decode;
    auto p = payload.cbegin();
    // 所有版本均从实例名开始。
    decode(daemon_name, p);
    // 第 2 版起才显式传递服务类别和注册标记。
    if (header.version >= 2) {
      decode(service_name, p);
      decode(service_daemon, p);
      // 只有注册服务才占用后面两张表的位置。
      if (service_daemon) {
	decode(daemon_metadata, p);
	decode(daemon_status, p);
      }
    }
    // 第 3 版的两段配置对普通守护进程也适用。
    if (header.version >= 3) {
      decode(config_bl, p);
      decode(config_defaults_bl, p);
    }
  }

  // 按当前版本封装新会话所需的身份和配置基线。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写查询键，再写决定注册信息是否存在的标记。
    encode(daemon_name, payload);
    encode(service_name, payload);
    encode(service_daemon, payload);
    // 普通守护进程省略两张表，接收端会直接读取配置。
    if (service_daemon) {
      encode(daemon_metadata, payload);
      encode(daemon_status, payload);
    }
    // 打开会话时从配置版本零取值，后续报告再沿用记下的版本。
    encode(config_bl, payload);
    encode(config_defaults_bl, payload);
  }

  std::string_view get_type_name() const override { return "mgropen"; }
  void print(std::ostream& out) const override {
    out << get_type_name() << "(";
    if (service_name.length()) {
      out << service_name;
    } else {
      out << ceph_entity_type_name(get_source().type());
    }
    out << "." << daemon_name;
    if (service_daemon) {
      out << " daemon";
    }
    out << ")";
  }

private:
  // 工厂为每次打开会话构造带当前版本和兼容下限的消息。
  MMgrOpen()
    : Message{MSG_MGR_OPEN, HEAD_VERSION, COMPAT_VERSION}
  {}
  // 由消息指针管理打开请求的引用。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 常规工厂可为 MgrClient 创建注册请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂可用相同字段构造打开消息。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif

