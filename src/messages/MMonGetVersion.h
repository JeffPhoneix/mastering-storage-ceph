// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MMONGETVERSION_H
#define CEPH_MMONGETVERSION_H

#include <ostream>
#include <string>

#include "msg/Message.h"

#include "include/types.h"

/*
 * This message is sent to the monitors to verify that the client's
 * version of the map(s) is the latest available. For example, this
 * can be used to determine whether a pool actually does not exist, or
 * if it may have been created but the map was not received yet.
 */
// 向监视器查询指定映射服务的已提交版本范围，不传输映射内容。
class MMonGetVersion final : public Message {
public:
  // 创建查询后由 MonClient 填入目标名称和本地分配的句柄。
  MMonGetVersion() : Message{CEPH_MSG_MON_GET_VERSION} {}

  // 用请求名称区分查询和异步返回的版本信息。
  std::string_view get_type_name() const override {
    return "mon_get_version";
  }

  // 同时显示映射名与句柄，以区分同一映射的并发查询。
  void print(std::ostream& o) const override {
    o << "mon_get_version(what=" << what << " handle=" << handle << ")";
  }

  // 请求只需携带应答关联信息和服务选择条件。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先传要原样返回的句柄，再传用于选择服务的映射名称。
    encode(handle, payload);
    encode(what, payload);
  }

  // 恢复查询条件，Monitor 在尚未加入仲裁组或服务不可读时登记重试。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 接收方保留句柄用于构造回复，不按到达顺序匹配查询。
    decode(handle, p);
    decode(what, p);
  }

  // MonClient 在 monc_lock 下递增编号并登记回调后才发送请求。
  ceph_tid_t handle = 0;
  // osdmap 和 monmap 各选对应服务，mdsmap 与 fsmap 都查询 MDS 服务。
  std::string what;

private:
  // 请求释放不影响回调，待完成项保存在客户端的句柄表中。
  ~MMonGetVersion() final {}
};

#endif
