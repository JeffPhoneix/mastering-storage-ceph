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

#ifndef CEPH_MMONMAP_H
#define CEPH_MMONMAP_H

#include "include/encoding.h"
#include "include/ceph_features.h"
#include "msg/Message.h"
#include "msg/MessageRef.h"
#include "mon/MonMap.h"

// 直接取图和满足订阅条件时都可通过此消息交付完整的监视器成员表。
class MMonMap final : public Message {
public:
  // 保存嵌套编码的 MonMap，成员表版本在这段内容内部。
  ceph::buffer::list monmapbl;

  // 接收端先建立空消息，等待正文提供成员表字节。
  MMonMap() : Message{CEPH_MSG_MON_MAP} { }
  // 发送端交出已按连接特性编码的成员表。
  explicit MMonMap(ceph::buffer::list &bl) : Message{CEPH_MSG_MON_MAP} {
    // 移动缓冲链后由消息持有内容，调用方不能再依赖原缓冲中的图。
    monmapbl = std::move(bl);
  }
private:
  // 最后一个引用释放时回收消息持有的缓冲链。
  ~MMonMap() final {}

public:
  // 将带图的回复与空正文取图请求区分开。
  std::string_view get_type_name() const override { return "mon_map"; }

  // 在封装外层消息前检查目标能否读取嵌套的成员表。
  void encode_payload(uint64_t features) override { 
    // 有图且缺少 MONENC 或 MSG_ADDR2 任一特性时，按目标能力重新编码。
    if (monmapbl.length() &&
	((features & CEPH_FEATURE_MONENC) == 0 ||
	 (features & CEPH_FEATURE_MSG_ADDR2) == 0)) {
      // reencode old-format monmap
      MonMap t;
      // 先完整解出旧图，清空原缓冲后再写入兼容格式。
      t.decode(monmapbl);
      monmapbl.clear();
      t.encode(monmapbl, features);
    }

    using ceph::encode;
    // 外层只封装一段带长度的成员表字节。
    encode(monmapbl, payload);
  }
  // 消息解码只拆出缓冲链，成员视图由消费者更新。
  void decode_payload() override { 
    using ceph::decode;
    auto p = payload.cbegin();
    // MonClient 随后解出 MonMap，若原连接地址无法对应成员则重开会话。
    decode(monmapbl, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
