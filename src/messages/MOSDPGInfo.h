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


#ifndef CEPH_MOSDPGINFO_H
#define CEPH_MOSDPGINFO_H

#include "msg/Message.h"
#include "osd/osd_types.h"

// 旧批量信息消息由 OSD 拆为 MInfoRec，只转交摘要和发送方身份等事件参数。
class MOSDPGInfo final : public Message {
private:
  // 批量摘要使用第 6 版格式，最低兼容版本相同。
  static constexpr int HEAD_VERSION = 6;
  static constexpr int COMPAT_VERSION = 6;

  // 记录整批的映射纪元，每个事件实际取对应条目的纪元。
  epoch_t epoch = 0;

public:
  // 复用通知记录来容纳不同 PG 的摘要及分片方向。
  using pg_list_t = std::vector<pg_notify_t>;
  // 每项独立路由，接收端不会把整批交给同一个 PG。
  pg_list_t pg_list;

  // 读取外层批次纪元而无需检查各条摘要。
  epoch_t get_epoch() const { return epoch; }

  // 消息工厂从零纪元、空向量开始解码。
  MOSDPGInfo()
    : MOSDPGInfo{0, {}}
  {}
  // 仅给出映射版本时留空列表供后续填充。
  MOSDPGInfo(epoch_t mv)
    : MOSDPGInfo(mv, {})
  {}
  // 移动接管已有的摘要集合，避免逐项复制历史。
  MOSDPGInfo(epoch_t mv, pg_list_t&& l)
    : Message{MSG_OSD_PG_INFO, HEAD_VERSION, COMPAT_VERSION},
      epoch{mv},
      pg_list{std::move(l)}
  {
    // 三种构造入口都在这里设置高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
private:
  // 分发方逐项构造事件后即可释放原批次。
  ~MOSDPGInfo() final {}

public:
  std::string_view get_type_name() const override { return "pg_info"; }
  void print(std::ostream& out) const override {
    out << "pg_info(";
    for (auto i = pg_list.begin();
         i != pg_list.end();
         ++i) {
      if (i != pg_list.begin())
	out << " ";
      out << *i;
    }
    out << " epoch " << epoch
	<< ")";
  }

  // 按当前批量协议写入外层纪元和摘要向量。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    header.version = HEAD_VERSION;
    encode(epoch, payload);
    // 编码前断言连接具备 Octopus 特性，不提供旧布局回退。
    assert(HAVE_FEATURE(features, SERVER_OCTOPUS));
    encode(pg_list, payload);
  }
  // 先读取批次纪元，再恢复各分片的独立记录。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(epoch, p);
    decode(pg_list, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
