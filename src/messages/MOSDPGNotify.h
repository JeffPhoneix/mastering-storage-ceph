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

#ifndef CEPH_MOSDPGPEERNOTIFY_H
#define CEPH_MOSDPGPEERNOTIFY_H

#include "msg/Message.h"

#include "osd/osd_types.h"

/*
 * PGNotify - notify primary of my PGs and versions.
 */

// 旧式批量通知在 OSD 入口拆成多个 MNotifyRec，每条均可携带创建所需的历史。
class MOSDPGNotify final : public Message {
private:
  // 该批量通知要求双方使用第 7 版布局。
  static constexpr int HEAD_VERSION = 7;
  static constexpr int COMPAT_VERSION = 7;

  // 外层纪元描述整个批次，过期检查采用各项自带的两个纪元。
  epoch_t epoch = 0;
  /// query_epoch is the epoch of the query being responded to, or
  /// the current epoch if this is not being sent in response to a
  /// query. This allows the recipient to disregard responses to old
  /// queries.
  // 每项分别保存请求纪元、发送纪元和对应的分片历史。
  using pg_list_t = std::vector<pg_notify_t>;
  // 按向量顺序拆分通知，各项的目标由基础 PG 和 to 组成。
  pg_list_t pg_list;

 public:
  // 提供批次纪元，单项事件另从通知取值。
  version_t get_epoch() const { return epoch; }
  // 借用只读列表供分发循环逐项构造事件，引用受消息寿命限制。
  const pg_list_t& get_pg_list() const {
    return pg_list;
  }

  // 解码前以零纪元和空通知列表初始化。
  MOSDPGNotify()
    : MOSDPGNotify(0, {})
  {}
  // 接管发送方已收集的通知，保留各项自己的查询上下文。
  MOSDPGNotify(epoch_t e, pg_list_t&& l)
    : Message{MSG_OSD_PG_NOTIFY, HEAD_VERSION, COMPAT_VERSION},
      epoch(e),
      pg_list(std::move(l)) {
    // 提高批量通知的发送优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
private:
  // 接收方完成逐项事件构造后释放消息引用。
  ~MOSDPGNotify() final {}

public:  
  std::string_view get_type_name() const override { return "PGnot"; }

  // 按第 7 版写入批次头和整个通知向量。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    header.version = HEAD_VERSION;
    encode(epoch, payload);
    // 断言对端支持 Octopus 特性，此处没有更旧的编码分支。
    assert(HAVE_FEATURE(features, SERVER_OCTOPUS));
    encode(pg_list, payload);
  }

  // 先恢复批次纪元，再读取每项的摘要和过去区间。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    decode(epoch, p);
    decode(pg_list, p);
  }
  void print(std::ostream& out) const override {
    out << "pg_notify(";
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
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
