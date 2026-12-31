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


#ifndef CEPH_MEXPORTCAPSACK_H
#define CEPH_MEXPORTCAPSACK_H

#include "messages/MMDSOp.h"

// 会话日志回调完成能力导入且结果非空时，权威端将实际导入的能力回告原持有者。
class MExportCapsAck final : public MMDSOp {
 // 第 1 版把两张按客户端索引的表封装在同一缓冲区内。
 static constexpr int HEAD_VERSION = 1;
 static constexpr int COMPAT_VERSION = 1;

public:  
  // 导出方据此重查缓存，inode 已淘汰时不再处理这份应答。
  inodeno_t ino;
  // 依次存放新能力的导入结果和原能力编号，旧编号不匹配时跳过该客户端。
  ceph::buffer::list cap_bl;

protected:
  // 解码器按能力应答类型创建接收对象。
  MExportCapsAck() :
    MMDSOp{MSG_MDS_EXPORTCAPSACK, HEAD_VERSION, COMPAT_VERSION} {}
  // 权威端先绑定已导入的 inode，再填入对应客户端的两张表。
  MExportCapsAck(inodeno_t i) :
    MMDSOp{MSG_MDS_EXPORTCAPSACK, HEAD_VERSION, COMPAT_VERSION}, ino(i) {}
  // 消息释放只回收结果缓冲区，原能力需在核对编号并通知客户端后才删除。
  ~MExportCapsAck() final {}

public:
  std::string_view get_type_name() const override { return "export_caps_ack"; }
  void print(std::ostream& o) const override {
    o << "export_caps_ack(" << ino << ")";
  }

  // 将 inode 与整段导入结果一起发送，内部两张表的顺序由迁移器约定。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
    encode(cap_bl, payload);
  }
  // 只拆出目标和缓冲区，保留能力编号供导出端检查是否已换发。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(ino, p);
    decode(cap_bl, p);
  }
private:
  // 两套工厂均可构造空应答或指定 inode 的应答。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
