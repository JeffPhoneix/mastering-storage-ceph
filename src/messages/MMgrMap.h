// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_MMGRMAP_H
#define CEPH_MMGRMAP_H

#include "msg/Message.h"
#include "mon/MgrMap.h"

// MON 发布主备选择结果，MgrStandby 据此切换角色，MgrClient 据此选择连接目标。
class MMgrMap final : public Message {
protected:
  // 这份快照同时包含地图版本、主实例号、可用状态、地址和模块信息。
  MgrMap map;

public:
  // 引用随消息存活，MgrClient 持锁复制后才检查现有会话的对端地址。
  const MgrMap & get_map() {return map;}

private:
  // 接收工厂先构造空地图，再从消息体恢复快照。
  MMgrMap() : 
    Message{MSG_MGR_MAP} {}
  // 发布时复制传入的地图，MON 也可传入空地图让误报可用的旧主重新判断角色。
  MMgrMap(const MgrMap &map_) :
    Message{MSG_MGR_MAP}, map(map_)
  {}
  // 最后一个消息引用释放时一并释放地图副本。
  ~MMgrMap() final {}

public:
  std::string_view get_type_name() const override { return "mgrmap"; }
  void print(std::ostream& out) const override {
    out << get_type_name() << "(e " << map.epoch << ")";
  }

  // 只还原地图，主实例号是否匹配由 MgrStandby 对照自己的全局编号判断。
  void decode_payload() override {
    auto p = payload.cbegin();
    decode(map, p);
  }
  // 将连接特性交给 MgrMap，缺少 Nautilus 能力时使用旧版单地址格式。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(map, payload, features);
  }
private:
  // 将引用操作留给消息管理机制，调用方通过工厂取得消息。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 常规消息工厂可调用私有构造函数创建地图消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂用自己的消息指针类型承接同一布局。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
