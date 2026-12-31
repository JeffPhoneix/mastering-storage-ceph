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


#ifndef CEPH_MEXPORTCAPS_H
#define CEPH_MEXPORTCAPS_H

#include "mds/mdstypes.h" // for client_metadata_t
#include "messages/MMDSOp.h"
#include "include/fs_types.h" // for inodeno_t

// 非权威 MDS 把单个 inode 上的客户端能力交给已确定的权威端，独立于子树导出。
class MExportCaps final : public MMDSOp {
private:
  // 第 2 版在客户端实例表之后追加会话元数据。
  static constexpr int HEAD_VERSION = 2;
  // 前缀仍兼容第 1 版，旧消息没有末尾的元数据表。
  static constexpr int COMPAT_VERSION = 1;

public:  
  // 目标 inode 必须在接收端具有权威性，无法固定权威状态时本次导入直接返回。
  inodeno_t ino;
  // 按客户端编号编码 Capability::Export，单独导出时不附带其他 MDS 的能力需求。
  ceph::buffer::list cap_bl;
  // 记录相关客户端的实例信息，导入方据此准备打开会话。
  std::map<client_t,entity_inst_t> client_map;
  // 以同一客户端编号关联会话元数据，供会话日志和恢复会话使用。
  std::map<client_t,client_metadata_t> client_metadata_map;

protected:
  // 发送方创建空消息后，从同一 inode 收集能力和对应的客户端信息。
  MExportCaps() :
    MMDSOp{MSG_MDS_EXPORTCAPS, HEAD_VERSION, COMPAT_VERSION} {}
  // 接收端将会话信息与能力转交日志回调保存，消息本身按引用计数释放。
  ~MExportCaps() final {}

public:
  std::string_view get_type_name() const override { return "export_caps"; }
  void print(std::ostream& o) const override {
    o << "export_caps(" << ino << ")";
  }

  // 先写目标和已编码的能力，再写导入方重建会话所需的两张表。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
    encode(cap_bl, payload);
    // 客户端实例包含地址，编码时传入连接协商的特性集合。
    encode(client_map, payload, features);
    encode(client_metadata_map, payload);
  }
  // 先恢复各版本共有的能力缓冲区和客户端实例，内部能力稍后由迁移器解码。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(ino, p);
    decode(cap_bl, p);
    decode(client_map, p);
    // 第 1 版在实例表处结束，接收新对象中的元数据表保持为空。
    if (header.version >= 2)
      decode(client_metadata_map, p);
  }
private:
  // 由经典或 Crimson 消息工厂创建能力导出载体。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
