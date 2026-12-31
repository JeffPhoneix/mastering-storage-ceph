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


#ifndef CEPH_MWATCHNOTIFY_H
#define CEPH_MWATCHNOTIFY_H

#include <ostream>

#include "include/errorcode32.h"
#include "msg/Message.h"


// OSD 通过同一消息向观察者投递通知、向发起者报告完成或告知观察关系断开。
class MWatchNotify final : public Message {
private:
  // 第三版在通知结果后追加发起客户端的全局编号。
  static constexpr int HEAD_VERSION = 3;
  // 第一版仍可解码，缺少的结果与发起者编号按零补齐。
  static constexpr int COMPAT_VERSION = 1;

 public:
  // Objecter 用此标识查找长驻操作，找不到时直接忽略迟到事件。
  uint64_t cookie;     ///< client unique id for this watch or notify
  // 保留旧版位置，当前 Objecter 不用它匹配通知。
  uint64_t ver;        ///< unused
  // 发起方若已记录通知号就忽略不匹配的完成事件，匹配后在观察锁内移走回调以防重连时重复完成。
  uint64_t notify_id;  ///< osd unique id for a notify notification
  // 断开事件优先记录连接错误，其余事件由长驻操作的观察者或发起者身份分流。
  uint8_t opcode;      ///< CEPH_WATCH_EVENT_*
  // 观察者收到的正文放在这里，完成应答的汇总结果另存于消息数据段。
  ceph::buffer::list bl;       ///< notify payload (osd->client)
  // 默认成功，OSD 等待观察者超时时将完成结果改为负的 ETIMEDOUT。
  errorcode32_t return_code; ///< notify result (osd->client)
  // 观察回调据此识别发起通知的客户端，旧格式缺省为零。
  uint64_t notifier_gid; ///< who sent the notify

  // 接收端按消息头版本填充字段，空构造本身不提供完整事件。
  MWatchNotify()
    : Message{CEPH_MSG_WATCH_NOTIFY, HEAD_VERSION, COMPAT_VERSION} { }
  // 发送时保存事件身份与正文，发起者编号可省略，结果初始为成功。
  MWatchNotify(uint64_t c, uint64_t v, uint64_t i, uint8_t o, ceph::buffer::list b, uint64_t n=0)
    : Message{CEPH_MSG_WATCH_NOTIFY, HEAD_VERSION, COMPAT_VERSION},
      cookie(c),
      ver(v),
      notify_id(i),
      opcode(o),
      bl(b),
      return_code(0),
      notifier_gid(n) { }
private:
  // 排队的观察回调持有消息引用，执行时若发现观察已取消就跳过正文并结束异步记账。
  ~MWatchNotify() final {}

public:
  // 载荷首字节和外层消息头分别控制正文与后加字段的兼容读取。
  void decode_payload() override {
    using ceph::decode;
    uint8_t msg_ver;
    auto p = payload.cbegin();
    // 先读内部格式号，再恢复事件种类和客户端关联标识。
    decode(msg_ver, p);
    decode(opcode, p);
    decode(cookie, p);
    // 保留旧版本字段后才能取到 OSD 分配的通知号。
    decode(ver, p);
    decode(notify_id, p);
    // 内部格式号至少为一才包含通知正文。
    if (msg_ver >= 1)
      decode(bl, p);
    // 外层第二版起才传递通知完成结果。
    if (header.version >= 2)
      decode(return_code, p);
    else
      // 旧消息没有结果字段，按成功处理。
      return_code = 0;
    // 外层第三版起才携带通知发起者编号。
    if (header.version >= 3)
      decode(notifier_gid, p);
    else
      // 缺失发起者信息时以零传给观察回调。
      notifier_gid = 0;
  }
  // 当前编码同时写入内部第一版正文布局和外层第三版扩展。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 内部版本只声明正文存在，不能用它判断末尾两个字段。
    uint8_t msg_ver = 1;
    encode(msg_ver, payload);
    // 事件类型和客户端标识使接收端能定位对应的长驻操作。
    encode(opcode, payload);
    encode(cookie, payload);
    // 旧版本占位与通知编号依次写出，保持正文起点不变。
    encode(ver, payload);
    encode(notify_id, payload);
    // 正文之后依次写完成结果和发起者编号，汇总应答数据不在此段。
    encode(bl, payload);
    encode(return_code, payload);
    encode(notifier_gid, payload);
  }

  std::string_view get_type_name() const override { return "watch-notify"; }
  void print(std::ostream& out) const override {
    out << "watch-notify("
	<< ceph_watch_event_name(opcode) << " (" << (int)opcode << ")"
	<< " cookie " << cookie
	<< " notify " << notify_id
	<< " ret " << return_code
	<< ")";
  }
private:
  // 工厂可按通知、完成或断开事件构造相同的消息类型。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
