// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Prashant D <pdhange@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


#ifndef CEPH_MMGRUPDATE_H_
#define CEPH_MMGRUPDATE_H_

#include "msg/Message.h"

// MON 检测到自身短版本变化时可经 MgrClient 补报元数据，服务端只更新已有实例。
class MMgrUpdate : public Message {
private:
  // 第 2 版扩展了服务名、更新标记及可选的两张表。
  static constexpr int HEAD_VERSION = 2;
  // 第 1 版只有实例名，不会请求替换元数据。
  static constexpr int COMPAT_VERSION = 1;

public:

  // 与服务类型共同定位 DaemonState，查找失败时这条消息不会新建记录。
  std::string daemon_name;
  // MON 显式填入 mon，普通客户端未声明服务时会被断开连接。
  std::string service_name;  // optional; otherwise infer from entity type

  // DaemonServer 持锁查到实例且表非空时才通过索引更新元数据。
  std::map<std::string,std::string> daemon_metadata;
  // 协议为状态表留位，当前发送路径未填它，handle_update 也不据此刷新状态。
  std::map<std::string,std::string> daemon_status;

  // 此标记控制两张表是否在消息中出现，空表本身不能代替标记。
  bool need_metadata_update = false;

  // 第 1 版解码后更新标记仍为假，服务端保留已有元数据。
  void decode_payload() override
  {
    using ceph::decode;
    auto p = payload.cbegin();
    // 首字段始终是要更新的实例名。
    decode(daemon_name, p);
    // 只有第 2 版及以上才继续读取服务名与更新意图。
    if (header.version >= 2) {
      decode(service_name, p);
      decode(need_metadata_update, p);
      // 标记为真时必须依次读完元数据和状态，即使后者为空。
      if (need_metadata_update) {
	decode(daemon_metadata, p);
	decode(daemon_status, p);
      }
    }
  }

  // MgrClient 仅在存在连接时发送，调用方清除更新标记并不表示服务端已应用。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写定位实例的名称，再明确是否附带更新内容。
    encode(daemon_name, payload);
    encode(service_name, payload);
    encode(need_metadata_update, payload);
    // 标记为假时消息在此结束，不写两张空表占位。
    if (need_metadata_update) {
      encode(daemon_metadata, payload);
      encode(daemon_status, payload);
    }
  }

  std::string_view get_type_name() const override { return "mgrupdate"; }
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

private:
  // 通过工厂构造默认不携带元数据的更新请求。
  MMgrUpdate()
    : Message{MSG_MGR_UPDATE, HEAD_VERSION, COMPAT_VERSION}
  {}
  // 交由消息指针维护发送和接收期间的引用。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 允许常规消息工厂调用私有构造函数。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif

