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


#ifndef CEPH_MFSMAP_H
#define CEPH_MFSMAP_H

#include "msg/Message.h"
#include "mds/FSMap.h"
#include "include/ceph_features.h"

// MDSMonitor 按会话允许访问的文件系统过滤映射，再向 fsmap 订阅者发送快照。
class MFSMap final : public Message {
public:
  // 外层单独携带映射的 epoch，便于直接查询版本。
  epoch_t epoch;

  // 返回消息外层版本，解码时不与内部映射版本做比较。
  version_t get_epoch() const { return epoch; }
  // 借用消息持有的映射，客户端在自身锁内复制后唤醒等待者。
  const FSMap& get_fsmap() const {return fsmap;}

  // 解码前以零占位，实际版本从载荷读取。
  MFSMap() : 
    Message{CEPH_MSG_FS_MAP}, epoch(0) {}
  // 版本与映射取自同一快照，参数 f 没有另行写入载荷。
  MFSMap(const uuid_d &f, const FSMap &fsmap_) :
    Message{CEPH_MSG_FS_MAP},
    epoch(fsmap_.get_epoch()),
    fsmap{fsmap_}
  {}
private:
  // 按值保存本次要发送的 FSMap，发送后无需保留调用方的临时映射。
  FSMap fsmap;

  ~MFSMap() final {}

public:
  std::string_view get_type_name() const override { return "fsmap"; }
  void print(std::ostream& out) const override {
    out << "fsmap(e " << epoch << ")";
  }

  // marshalling
  // 按外层版本、内部映射的顺序还原订阅更新。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取单独的版本值，再由 FSMap 解开自身结构。
    decode(epoch, p);
    decode(fsmap, p);
  }
  // 把快照编码成订阅者能够读取的格式。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 外层版本固定编码，映射内部的编码选择交给对端特性决定。
    encode(epoch, payload);
    encode(fsmap, payload, features);
  }
};

#endif
