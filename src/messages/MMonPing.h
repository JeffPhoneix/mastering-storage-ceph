// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/**
 * This is used to send pings between monitors for
 * heartbeat purposes. We include a timestamp and distinguish between
 * outgoing pings and responses to those. If you set the
 * min_message in the constructor, the message will inflate itself
 * to the specified size -- this is good for dealing with network
 * issues with jumbo frames. See http://tracker.ceph.com/issues/20087
 *
 */

#ifndef CEPH_MMONPING_H
#define CEPH_MMONPING_H

#include "common/Clock.h"

#include "msg/Message.h"
#include "mon/ConnectionTracker.h"

// 监视器互发探测和回声，Elector 据应答进度维护节点间的连通性。
class MMonPing final : public Message {
private:
  // 首版正文已包含连接报告和可变长度填充。
  static constexpr int HEAD_VERSION = 1;
  // 发送与接收都以第一版为兼容起点。
  static constexpr int COMPAT_VERSION = 1;

 public:
  // 用操作码区分发起探测与回送原时间戳。
  enum {
    // 收到探测后沿原连接应答。
    PING = 1,
    // 应答用于推进对应成员的最近确认时间。
    PING_REPLY = 2,
  };
  // 显示探测方向，遇到未知编号时返回占位文本。
  const char *get_op_name(int op) const {
    switch (op) {
    case PING: return "ping";
    case PING_REPLY: return "ping_reply";
    default: return "???";
    }
  }

  // 初始零值尚未指定方向，发送方必须选择请求或应答。
  __u8 op = 0;
  // 应答回显请求时间，重复或更旧的时间戳不会推进确认进度。
  utime_t stamp;
  // 双方各自携带本机连接跟踪报告，接收方先核实来源排名再合并。
  bufferlist tracker_bl;
  // 目标字节数按正文加填充计算，不含填充长度字段自身的四字节。
  uint32_t min_message_size = 0;

  // 指定目标大小时保留填充要求，实际差额要等连接报告编码后计算。
  MMonPing(__u8 o, utime_t s, const bufferlist& tbl,
	   uint32_t min_message)
    : Message{MSG_MON_PING, HEAD_VERSION, COMPAT_VERSION},
      op(o), stamp(s), tracker_bl(tbl), min_message_size(min_message)
  {}
  // 常规探测和回复使用此构造方式，默认不补齐到指定大小。
  MMonPing(__u8 o, utime_t s, const bufferlist& tbl)
    : Message{MSG_MON_PING, HEAD_VERSION, COMPAT_VERSION},
      op(o), stamp(s), tracker_bl(tbl) {}
  // 接收时从载荷恢复探测方向、时间与报告。
  MMonPing()
    : Message{MSG_MON_PING, HEAD_VERSION, COMPAT_VERSION}
  {}
private:
  // 释放消息时只需放下缓冲引用，静态填充区仍可复用。
  ~MMonPing() final {}

public:
  // 拆出探测数据并跳过填充，无需把零字节复制到连接报告中。
  void decode_payload() override {
    auto p = payload.cbegin();
    // 请求和应答都先读操作、原始探测时间和本端收到的报告。
    decode(op, p);
    decode(stamp, p);
    decode(tracker_bl, p);

    // 在读取长度之前记录有效正文的字节数。
    int payload_mid_length = p.get_off();
    uint32_t size;
    // 按线上声明的字节数越过填充区。
    decode(size, p);
    p += size;
    // 还原有效正文与填充之和，未填充时也可能大于发送端配置值。
    min_message_size = size + payload_mid_length;
  }
  // 先写有效正文，再根据实占字节数决定补多少零。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 连接报告长度可变，必须连同操作和时间戳一起计入正文。
    encode(op, payload);
    encode(stamp, payload);
    encode(tracker_bl, payload);

    size_t s = 0;
    // 仅在正文不足目标大小时计算差额，避免无符号减法下溢。
    if (min_message_size > payload.length()) {
      s = min_message_size - payload.length();
    }
    // 即便无需填充也写入四字节的零长度。
    encode((uint32_t)s, payload);
    // 有差额时才追加静态零缓冲的引用。
    if (s) {
      // this should be big enough for normal min_message padding sizes. since
      // we are targeting jumbo ethernet frames around 9000 bytes, 16k should
      // be more than sufficient!  the compiler will statically zero this so
      // that at runtime we are only adding a bufferptr reference to it.
      static char zeros[16384] = {};
      // 每轮引用一整块零字节并扣减余量，直到一块就能容纳剩余部分。
      while (s > sizeof(zeros)) {
        payload.append(buffer::create_static(sizeof(zeros), zeros));
        s -= sizeof(zeros);
      }
      // 最后一次只取剩余长度，恰好一整块时也由这里追加。
      if (s) {
        payload.append(buffer::create_static(s, zeros));
      }
    }
  }

  // 请求与回声共用监视器探测消息名称。
  std::string_view get_type_name() const override { return "mon_ping"; }
  // 显示方向和原探测时间，便于对应同一轮往返。
  void print(std::ostream& out) const override {
    out << "mon_ping(" << get_op_name(op)
	<< " stamp " << stamp
	<< ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
