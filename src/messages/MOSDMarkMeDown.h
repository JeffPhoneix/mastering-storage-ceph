// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MOSDMARKMEDOWN_H
#define CEPH_MOSDMARKMEDOWN_H

#include "messages/PaxosServiceMessage.h"

// OSD 主动请求监视器把自己标为 down，关停路径可同时声明死亡并限时等待确认。
class MOSDMarkMeDown final : public PaxosServiceMessage {
private:
  // 第 4 版在确认开关后追加死亡声明。
  static constexpr int HEAD_VERSION = 4;
  // 第 3 版接收端仍能理解地址向量和确认请求。
  static constexpr int COMPAT_VERSION = 3;

 public:
  // 监视器用集群标识和来源权限筛选下线请求。
  uuid_d fsid;
  // 指明要修改上下线状态的 OSD 编号。
  int32_t target_osd;
  // 地址必须与当前映射一致，避免旧实例请求使新实例下线。
  entity_addrvec_t target_addrs;
  // 请求依据的映射版本，合并声明死亡时也用作 dead_epoch。
  epoch_t epoch = 0;
  // 预检查忽略请求时也可能回确认，关停方收到确认不能据此断定映射已改变。
  bool request_ack = false;          // ack requested
  // 置位时监视器在同一增量中记录死亡版本，缺省只申请下线。
  bool down_and_dead = false;        // mark down and dead

  // 接收对象默认不要求确认，也不推断旧发送端已声明死亡。
  MOSDMarkMeDown()
    : PaxosServiceMessage{MSG_OSD_MARK_ME_DOWN, 0,
			  HEAD_VERSION, COMPAT_VERSION} { }
  // 仅指定是否需要回执时保留普通下线语义。
  MOSDMarkMeDown(const uuid_d &fs, int osd, const entity_addrvec_t& av,
		 epoch_t e, bool request_ack)
    : PaxosServiceMessage{MSG_OSD_MARK_ME_DOWN, e,
			  HEAD_VERSION, COMPAT_VERSION},
      fsid(fs), target_osd(osd), target_addrs(av),
      epoch(e), request_ack(request_ack) {}
  // 关停方可同时打开两个开关，等待回执超时后仍会继续停止。
  MOSDMarkMeDown(const uuid_d &fs, int osd, const entity_addrvec_t& av,
		 epoch_t e, bool request_ack, bool down_and_dead)
    : PaxosServiceMessage{MSG_OSD_MARK_ME_DOWN, e,
			  HEAD_VERSION, COMPAT_VERSION},
      fsid(fs), target_osd(osd), target_addrs(av),
      epoch(e), request_ack(request_ack), down_and_dead(down_and_dead) {}
 private:
  // 下线请求可由提案完成回调持有，随最后一个引用释放。
  ~MOSDMarkMeDown() final {}

public: 
  // 监视器用请求版本确定死亡记录或补发映射的起点。
  epoch_t get_epoch() const { return epoch; }

  // 恢复下线请求，兼容尚未携带死亡声明的发送端。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先解析公共服务头，随后检查是否支持地址向量布局。
    paxos_decode(p);
    // 解码路径没有第 3 版以前的目标地址格式。
    assert(header.version >= 3);
    // 依次读取集群、编号和地址以便核验目标实例。
    decode(fsid, p);
    decode(target_osd, p);
    decode(target_addrs, p);
    // 取回请求所见版本和是否需要唤醒等待关停的发送端。
    decode(epoch, p);
    decode(request_ack, p);
    // 第 3 版到此结束，只有新版才覆盖默认关闭的死亡声明。
    if(header.version >= 4)
      decode(down_and_dead, p);
  }

  // 保留第 3 版前缀，在末尾附上是否同步标记死亡。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写公共服务头，要求对端支持 Nautilus 的地址格式。
    paxos_encode();
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 声明第 4 版布局并允许第 3 版读者读取共同部分。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 把集群和目标地址一起写入，地址编码遵循对端特性。
    encode(fsid, payload);
    encode(target_osd, payload, features);
    encode(target_addrs, payload, features);
    // 先写版本与回执开关，最后独立传递死亡声明。
    encode(epoch, payload);
    encode(request_ack, payload);
    encode(down_and_dead, payload);
  }

  std::string_view get_type_name() const override { return "MOSDMarkMeDown"; }
  void print(std::ostream& out) const override {
    out << "MOSDMarkMeDown("
	<< "request_ack=" << request_ack
	<< ", down_and_dead=" << down_and_dead
	<< ", osd." << target_osd
	<< ", " << target_addrs
	<< ", fsid=" << fsid
	<< ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
