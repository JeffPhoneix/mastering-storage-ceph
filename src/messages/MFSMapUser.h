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
 */


#ifndef CEPH_MFSMAPCOMPACT_H
#define CEPH_MFSMAPCOMPACT_H

#include "msg/Message.h"
#include "mds/FSMapUser.h"
#include "include/ceph_features.h"

// fsmap.user 订阅只需文件系统编号、名称和旧客户端默认选择，供客户端解析挂载目标。
class MFSMapUser final : public Message {
public:
  // 外层版本沿用生成这份精简视图的 FSMap 版本。
  epoch_t epoch;

  // 无需遍历文件系统列表即可取得外层版本。
  version_t get_epoch() const { return epoch; }
  // 客户端复制这份映射后用内部版本更新订阅进度。
  const FSMapUser& get_fsmap() const { return fsmap; }

  // 工厂先创建版本为零的接收对象。
  MFSMapUser() :
    Message{CEPH_MSG_FS_MAP_USER}, epoch(0) {}
  // 从精简映射同时取出版本和内容，参数 f 不参与编码。
  MFSMapUser(const uuid_d &f, const FSMapUser &fsmap_) :
    Message{CEPH_MSG_FS_MAP_USER},
    epoch(fsmap_.epoch),
    fsmap{fsmap_}
  {}
private:
  // 持有按会话权限筛选后生成的文件系统列表。
  FSMapUser fsmap;

  ~MFSMapUser() final {}

public:
  std::string_view get_type_name() const override { return "fsmap.user"; }
  void print(std::ostream& out) const override {
    out << "fsmap.user(e " << epoch << ")";
  }

  // marshalling
  // 恢复外层版本和供客户端查名的精简映射。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 两处版本分别解码，本方法不比较它们是否相同。
    decode(epoch, p);
    decode(fsmap, p);
  }
  // 发送精简映射时沿用 FSMapUser 自身的编码格式。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写版本，再把对端特性传给内部列表的编码器。
    encode(epoch, payload);
    encode(fsmap, payload, features);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
