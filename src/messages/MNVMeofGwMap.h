// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MNVMEOFGWMAP_H
#define CEPH_MNVMEOFGWMAP_H

#include "msg/Message.h"
#include "mon/NVMeofGwMap.h"

// 监视器用同一消息下发订阅更新或回应信标，内容可只覆盖目标网关组。
class MNVMeofGwMap final : public Message {
private:
  // 载荷开头的格式号独立于网关图的更新版本。
  static constexpr int VERSION = 1;

protected:
  // 按池名和组名索引客户端可见的网关状态，应答也可能携带空表。
  std::map<NvmeGroupKey, NvmeGwMonClientStates> map;
  // 网关接收后记录此版本，并在下一次信标中回报。
  epoch_t                           gwmap_epoch;

public:
  // 网关按自身池、组和名称取出状态，若有乱序标志就在 beacon_lock 内续接监视器序号并清空差异基准。
  const std::map<NvmeGroupKey, NvmeGwMonClientStates>& get_map() {return map;}
  // 接收端先记录此版本再检查目标网关，不能据此推断表内状态已生效。
  const epoch_t& get_gwmap_epoch() {return gwmap_epoch;}

private:
  // 消息工厂为接收路径创建待解码的空壳。
  MNVMeofGwMap() :
    Message{MSG_MNVMEOF_GW_MAP} {}
  // 从同一份监视器视图取得版本和客户端状态。
  MNVMeofGwMap(const NVMeofGwMap &map_) :
    Message{MSG_MNVMEOF_GW_MAP}, gwmap_epoch(map_.epoch)
  {
    // 将监视器内部状态转换为网关可见的分组表示。
    map_.to_gmap(map);
  }
  // 消息引用耗尽时释放转换后的状态表。
  ~MNVMeofGwMap() final {}

public:
  std::string_view get_type_name() const override { return "nvmeofgwmap"; }

  // 读取载荷自带的格式号，确认可解析后再读取图内容。
  void decode_payload() override {
    auto p = payload.cbegin();
    int version;
    decode(version, p);
    // 遇到比本地更新的格式直接抛出解码异常，阻止按旧布局解释状态表。
    if (version > VERSION)
      throw ::ceph::buffer::malformed_input(DECODE_ERR_OLDVERSION(__PRETTY_FUNCTION__, VERSION, version));
    // 先恢复图版本，再恢复按组索引的网关状态。
    decode(gwmap_epoch, p);
    decode(map, p);
  }
  // 固定外层布局，嵌套状态的编码仍使用连接协商的特性。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先给出格式上限检查所需的版本号。
    encode(VERSION, payload);
    // 图版本随本次状态表一起发送，接收方据此更新信标进度。
    encode(gwmap_epoch, payload);
    // 将对端能力传入各组状态的序列化过程。
    encode(map, payload, features);
  }
private:
  // 隐藏手工增减引用的接口，由消息引用管理生命周期。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 经典消息工厂可调用私有构造函数创建发送或接收对象。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂也可通过私有构造入口创建消息。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
