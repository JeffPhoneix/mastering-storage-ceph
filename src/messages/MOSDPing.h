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


/**
 * This is used to send pings between daemons (so far, the OSDs) for
 * heartbeat purposes. We include a timestamp and distinguish between
 * outgoing pings and responses to those. If you set the
 * min_message in the constructor, the message will inflate itself
 * to the specified size -- this is good for dealing with network
 * issues with jumbo frames. See http://tracker.ceph.com/issues/20087
 *
 */

#ifndef CEPH_MOSDPING_H
#define CEPH_MOSDPING_H

#include "common/Clock.h"

#include "msg/Message.h"
#include "osd/osd_types.h"


// 心跳分派器将本消息直接交给 OSD，接收端在心跳锁内核对探测记录和故障报告状态。
class MOSDPing final : public Message {
private:
  // 第 5 版把上线版本和时钟信息插入填充长度与填充数据之间。
  static constexpr int HEAD_VERSION = 5;
  // 兼容第 4 版的心跳前缀和填充长度字段。
  static constexpr int COMPAT_VERSION = 4;

 public:
  // 经典 OSD 的心跳处理器按 PING、PING_REPLY 和 YOU_DIED 三种操作分支。
  enum {
    // 保留旧心跳及启动操作的编号，当前探测使用 PING。
    HEARTBEAT = 0,
    START_HEARTBEAT = 1,
    // 对端认为本机已下线，接收方请求更新映射以核实。
    YOU_DIED = 2,
    // 旧停止操作仍占用编号 3，当前接收路径没有对应的状态转换。
    STOP_HEARTBEAT = 3,
    // 发起探测，接收端自身心跳不健康时会抑制应答。
    PING = 4,
    // 回显原探测时间，发送方据此匹配尚未收齐的心跳。
    PING_REPLY = 5,
  };
  const char *get_op_name(int op) const {
    switch (op) {
    case HEARTBEAT: return "heartbeat";
    case START_HEARTBEAT: return "start_heartbeat";
    case STOP_HEARTBEAT: return "stop_heartbeat";
    case YOU_DIED: return "you_died";
    case PING: return "ping";
    case PING_REPLY: return "ping_reply";
    default: return "???";
    }
  }

  // 集群不匹配时接收方在取心跳锁之前就丢弃消息。
  uuid_d fsid;
  // 发送方所见映射版本，心跳回复处理可据此判断是否需要分享新图。
  epoch_t map_epoch = 0;
  // 同一消息格式复用请求和应答，接收方按此码选择处理分支。
  __u8 op = 0;
  // 原探测的墙钟时间作为心跳历史的键，前后网络的应答可归入同一次探测。
  utime_t ping_stamp;               ///< when the PING was sent
  // 原探测方的单调时钟读数，回复时原样带回。
  ceph::signedspan mono_ping_stamp; ///< relative to sender's clock
  // 本条消息发送方的单调时间，回包时换成答复方自己的读数。
  ceph::signedspan mono_send_stamp; ///< replier's send stamp
  // 向对端提供时钟差上界，尚无估计时可为空，不能把缺失当成零偏差。
  std::optional<ceph::signedspan> delta_ub;  ///< ping sender
  // 发送方本轮上线版本，接收探测时可据此忽略旧实例的时钟样本。
  epoch_t up_from = 0;

  // 以字节计的填充目标，只按公共前缀计算差额，实际载荷还含长度及扩展字段。
  uint32_t min_message_size = 0;

  // 探测和答复共用此构造，答复保留原探测时间并更新自身发送时间与上线版本。
  MOSDPing(const uuid_d& f, epoch_t e, __u8 o,
	   utime_t s,
	   ceph::signedspan ms,
	   ceph::signedspan mss,
	   epoch_t upf,
	   uint32_t min_message,
	   std::optional<ceph::signedspan> delta_ub = {})
    : Message{MSG_OSD_PING, HEAD_VERSION, COMPAT_VERSION},
      fsid(f), map_epoch(e), op(o),
      ping_stamp(s),
      mono_ping_stamp(ms),
      mono_send_stamp(mss),
      delta_ub(delta_ub),
      up_from(upf),
      min_message_size(min_message)
  { }
  // 接收端先建立空心跳，第 4 版未传的扩展字段沿用初始状态。
  MOSDPing()
    : Message{MSG_OSD_PING, HEAD_VERSION, COMPAT_VERSION}
  {}
private:
  // 心跳处理结束或提前丢弃时，接收方释放消息引用。
  ~MOSDPing() final {}

public:
  // 按历史布局先读长度，再穿过新版扩展区定位真正的填充字节。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 恢复集群和发送方映射，供接收端筛选与补图。
    decode(fsid, p);
    decode(map_epoch, p);
    // 操作码和原始探测时间一起决定如何匹配心跳历史。
    decode(op, p);
    decode(ping_stamp, p);

    // 记录长度字段之前的前缀字节数，与发送端计算填充的基准一致。
    int payload_mid_length = p.get_off();
    uint32_t size;
    // 这里只读尾部填充量，长度不包含第 5 版的时钟字段。
    decode(size, p);

    // 旧版长度之后直接是填充，新版需先消费实例和时钟信息。
    if (header.version >= 5) {
      // 先区分上线实例，再分别恢复原探测和本次发送的单调时刻。
      decode(up_from, p);
      decode(mono_ping_stamp, p);
      decode(mono_send_stamp, p);
      // 保留上界是否存在的信息，供对端更新时钟差估计。
      decode(delta_ub, p);
    }

    // 跳过尾部占位字节，无需复制填充内容。
    p += size;
    // 还原公共前缀加填充的大小，原目标小于前缀时只能得到前缀长度。
    min_message_size = size + payload_mid_length;
  }
  // 保留旧心跳前缀的计长方式，再写扩展字段和零填充。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写集群与映射版本，再写操作码和可回显的探测时间。
    encode(fsid, payload);
    encode(map_epoch, payload);
    encode(op, payload);
    encode(ping_stamp, payload);

    // 前缀已达到最小字节数时不补齐，先比较再相减可避免无符号下溢。
    size_t s = 0;
    if (min_message_size > payload.length()) {
      s = min_message_size - payload.length();
    }
    // 按协议用四字节记录填充量，长度字段自身不参与差额计算。
    encode((uint32_t)s, payload);

    // 填充前写入上线版本、两端时间信息及可选的时钟差上界。
    encode(up_from, payload);
    encode(mono_ping_stamp, payload);
    encode(mono_send_stamp, payload);
    encode(delta_ub, payload);

    // 仅在有差额时追加共享零缓冲区的引用。
    if (s) {
      // this should be big enough for normal min_message padding sizes. since
      // we are targeting jumbo ethernet frames around 9000 bytes, 16k should
      // be more than sufficient!  the compiler will statically zero this so
      // that at runtime we are only adding a bufferptr reference to it.
      // 静态存储让消息异步发送期间引用的零字节始终有效。
      static char zeros[16384] = {};
      // 每轮引用完整的 16 KiB 零块并扣减剩余量，直至一块足够。
      while (s > sizeof(zeros)) {
        payload.append(ceph::buffer::create_static(sizeof(zeros), zeros));
        s -= sizeof(zeros);
      }
      // 最后一段只引用余下字节，恰好整块时也在这里追加。
      if (s) {
        payload.append(ceph::buffer::create_static(s, zeros));
      }
    }
  }

  std::string_view get_type_name() const override { return "osd_ping"; }
  void print(std::ostream& out) const override {
    out << "osd_ping(" << get_op_name(op)
	<< " e" << map_epoch
	<< " up_from " << up_from
	<< " ping_stamp " << ping_stamp << "/" << mono_ping_stamp
	<< " send_stamp " << mono_send_stamp;
    if (delta_ub) {
      out << " delta_ub " << *delta_ub;
    }
    out << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
