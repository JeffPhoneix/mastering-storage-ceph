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


#ifndef CEPH_MOSDPGREMOVE_H
#define CEPH_MOSDPGREMOVE_H

#include "common/hobject.h"
#include "msg/Message.h"


// 主 OSD 清理多余副本时发送整组 PG 分片删除请求，接收端逐项排入 DeleteStart 事件。
class MOSDPGRemove final : public Message {
private:
  // 收发都要求第三版的分片列表格式。
  static constexpr int HEAD_VERSION = 3;
  static constexpr int COMPAT_VERSION = 3;

  // 清理决策所依据的地图版本，接收端用它标记每个删除事件。
  epoch_t epoch = 0;

 public:
  // 每项指向接收 OSD 上的一个 PG 分片，删除粒度覆盖整个分片。
  std::vector<spg_t> pg_list;

  // 为事件的发送和请求 epoch 提供同一个值，供过期检查使用。
  epoch_t get_epoch() const { return epoch; }

  // 接收时先建立空列表，等待填入远端的清理范围。
  MOSDPGRemove() :
    Message{MSG_OSD_PG_REMOVE, HEAD_VERSION, COMPAT_VERSION} {}
  // 发送时整批接管调用者已筛出的多余分片。
  MOSDPGRemove(epoch_t e, std::vector<spg_t>& l) :
    Message{MSG_OSD_PG_REMOVE, HEAD_VERSION, COMPAT_VERSION} {
    // 同一批分片采用同一张地图上的清理决定。
    this->epoch = e;
    // 与初始空向量交换，返回后调用者的列表为空。
    pg_list.swap(l);
  }
private:
  // 接收端排完事件即可释放消息，各事件已持有各自所需的参数。
  ~MOSDPGRemove() final {}

public:
  std::string_view get_type_name() const override { return "PGrm"; }

  // 将地图版本放在列表之前，所有分片共用它。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(epoch, payload);
    encode(pg_list, payload);
  }
  // 恢复清理批次，来源校验和事件入队留给 OSD。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取事件版本，再恢复每项的 PG 号和分片号。
    decode(epoch, p);
    decode(pg_list, p);
  }
  void print(std::ostream& out) const override {
    out << "osd pg remove(" << "epoch " << epoch << "; ";
    for (auto i = pg_list.begin(); i != pg_list.end(); ++i) {
      out << "pg" << *i << "; ";
    }
    out << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
