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


#ifndef CEPH_MCLIENTRECLAIMREPLY_H
#define CEPH_MCLIENTRECLAIMREPLY_H

#include "msg/Message.h"

// 客户端核对连接所属会话后记录接管结果，并唤醒等待接管的调用者。
class MClientReclaimReply final : public SafeMessage {
public:
  // 第一版应答同时承载结果和旧实例的隔离信息。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 非负值让本会话进入接管成功状态，负值由客户端保存并上报。
  int32_t get_result() const { return result; }
  // 服务端可在参数校验失败后填入负错误码。
  void set_result(int r) { result = r; }
  // 客户端在各成功应答间保留最大的 OSDMap 版本。
  epoch_t get_epoch() const { return epoch; }
  // 记录本次应答要求客户端观察的地图版本。
  void set_epoch(epoch_t e) { epoch = e; }
  // 客户端仅在列表非空时更新目标地址。
  const entity_addrvec_t& get_addrs() const { return addrs; }
  // 复制旧客户端的地址，避免依赖旧会话的存活时间。
  void set_addrs(const entity_addrvec_t& _addrs)  { addrs = _addrs; }

  std::string_view get_type_name() const override { return "client_reclaim_reply"; }
  void print(std::ostream& o) const override {
    o << "client_reclaim_reply(" << result << " e " << epoch
      << " addrs " << addrs << ")";
  }

  // 将接管状态和对应的地址信息一同回送。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(result, payload);
    encode(epoch, payload);
    // 按连接协商的特性选择地址向量的编码格式。
    encode(addrs, payload, features);
  }

  // 依次取回结果、地图版本和地址列表。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(result, p);
    decode(epoch, p);
    decode(addrs, p);
  }

protected:
  // 解码前将结果与版本初始化为零。
  MClientReclaimReply() :
    MClientReclaimReply{0, 0}
  {}
  // 仅返回错误时可省略地图版本。
  MClientReclaimReply(int r, epoch_t e=0) :
    SafeMessage{CEPH_MSG_CLIENT_RECLAIM_REPLY, HEAD_VERSION, COMPAT_VERSION},
    result(r), epoch(e) {}

private:
  ~MClientReclaimReply() final {}

  // 本次接管在当前 MDS 上的返回码。
  int32_t result;
  // 零值不会推进客户端已记录的 OSDMap 版本。
  epoch_t epoch;
  // 旧实例的网络地址，允许为空。
  entity_addrvec_t addrs;

  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
