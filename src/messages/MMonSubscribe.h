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

#ifndef CEPH_MMONSUBSCRIBE_H
#define CEPH_MMONSUBSCRIBE_H

#include "msg/Message.h"
#include "include/ceph_features.h"
#include "include/ceph_fs_encoder.h"
#include "include/container_ios.h"

/*
 * compatibility with old crap
 */
// 旧协议按紧凑内存布局传输每个主题的订阅状态。
struct ceph_mon_subscribe_item_old {
	// 保留旧字段的八字节位置，转换时忽略其值。
	ceph_le64 unused;
	// 小端整数记录最后已有版本，零还表示没有可用起点。
	ceph_le64 have;
	// 旧格式只单列一次性标志，无法承载其他标志位。
	__u8 onetime;
} __attribute__ ((packed));
// 按整个紧凑结构读写，字段之间不能插入对齐填充。
WRITE_RAW_ENCODER(ceph_mon_subscribe_item_old)


// MonClient 将多个主题合成一条请求，Monitor 按主题检查权限并登记到会话。
class MMonSubscribe final : public Message {
public:
  // 第三版在订阅表后附带主机名。
  static constexpr int HEAD_VERSION = 3;
  // 常规消息头声明最低兼容版本一，旧布局另由连接特性选择。
  static constexpr int COMPAT_VERSION = 1;

  // 客户端填入短主机名，非空时更新监视器会话的远端主机字段。
  std::string hostname;
  // 主题名映射到起始版本和标志，Monitor 跳过无权订阅的项，在 session_map_lock 下更新获准项。
  std::map<std::string, ceph_mon_subscribe_item> what;

  // 创建空批次，MonClient 在持有 monc_lock 时复制待发送订阅。
  MMonSubscribe() : Message{CEPH_MSG_MON_SUBSCRIBE, HEAD_VERSION, COMPAT_VERSION} { }
private:
  // 由消息引用计数归零触发析构，发送方移交引用后无需手动删除。
  ~MMonSubscribe() final {}

public:
  // 同一主题再次登记会覆盖本批次中原来的起点和标志。
  void sub_want(const char *w, version_t start, unsigned flags) {
    // 对 osdmap，零请求最新全图，正数表示从该版本开始补图。
    what[w].start = start;
    // 一次性订阅在满足发送条件后移除，持续订阅则推进下一版本。
    what[w].flags = flags;
  }

  // 标识批量订阅请求，续订确认另有消息类型。
  std::string_view get_type_name() const override { return "mon_subscribe"; }
  // 打印本批次的主题及请求参数，不表示这些主题已通过权限检查。
  void print(std::ostream& o) const override {
    o << "mon_subscribe(" << what << ")";
  }

  // 按消息头版本还原为统一的起始版本语义。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 第二版以前传的是已有版本，先读入旧结构再逐项转换。
    if (header.version < 2) {
      std::map<std::string, ceph_mon_subscribe_item_old> oldwhat;
      decode(oldwhat, p);
      // 清掉旧内容，避免本次未出现的主题残留。
      what.clear();
      // 各主题分别换算版本，不能共用一个进度。
      for (auto q = oldwhat.begin(); q != oldwhat.end(); q++) {
	// 已有非零版本时从其后一个版本开始请求。
	if (q->second.have)
	  what[q->first].start = q->second.have + 1;
	else
	  // 保留零的特殊语义，不能无条件加一。
	  what[q->first].start = 0;
	// 先按持续订阅初始化，仅在旧标志置位时恢复一次性位。
	what[q->first].flags = 0;
	if (q->second.onetime)
	  what[q->first].flags |= CEPH_SUBSCRIBE_ONETIME;
      }
      // 旧布局到此结束，不能再读新表或主机名。
      return;
    }
    // 第二版起直接传递起始版本和标志位。
    decode(what, p);
    // 第三版才有主机名，第二版的载荷在订阅表后结束。
    if (header.version >= 3) {
      decode(hostname, p);
    }
  }
  // 根据对端是否理解 SUBSCRIBE2 决定发送哪种版本语义。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 缺少新特性时将头版本降到零，使接收方选择旧表。
    if ((features & CEPH_FEATURE_SUBSCRIBE2) == 0) {
      header.version = 0;
      std::map<std::string, ceph_mon_subscribe_item_old> oldwhat;
      // 把每个主题的起点反推为旧端已持有的版本。
      for (auto q = what.begin(); q != what.end(); q++) {
	// 仅对非零起点做减法，起点一与零都会编码为零。
	if (q->second.start)
	  // warning: start=1 -> have=0, which was ambiguous
	  oldwhat[q->first].have = q->second.start - 1;
	else
	  // 无起点时写零，避免无符号减法下溢。
	  oldwhat[q->first].have = 0;
	// 旧表只保留一次性位，其余标志无法往返。
	oldwhat[q->first].onetime = q->second.flags & CEPH_SUBSCRIBE_ONETIME;
      }
      // 写完旧表立即结束，旧端不读取主机名。
      encode(oldwhat, payload);
      return;
    }
    // 新端使用当前头版本，按订阅表、短主机名的顺序发送。
    header.version = HEAD_VERSION;
    encode(what, payload);
    encode(hostname, payload);
  }
private:
  // 消息工厂以引用计数指针交付订阅请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
