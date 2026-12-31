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

#ifndef CEPH_MCLIENTSESSION_H
#define CEPH_MCLIENTSESSION_H

#include <limits.h> // for UINT64_MAX
#include <string.h> // for memset()

#include <cstdint>
#include <map>
#include <ostream>
#include <string>
#include <vector>

#include "include/ceph_fs.h" // for ceph_mds_session_head
#include "include/ceph_fs_encoder.h"
#include "include/container_ios.h"
#include "include/encoding.h"
#include "include/types.h" // for ceph_tid_t, version_t
#include "include/utime.h"
#include "mds/MDSAuthCaps.h" // for MDSCapAuth
#include "msg/Message.h"
#include "mds/mdstypes.h" // for feature_bitset_t, metric_spec_t

// 客户端与 MDS 共享会话控制消息，操作码决定打开、续约、召回或关闭等动作。
class MClientSession final : public SafeMessage {
private:
  // 第七版加入最早请求号，只有固定头时可退回第一版。
  static constexpr int HEAD_VERSION = 7;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 固定头按动作复用序号、时间和召回目标。
  ceph_mds_session_head head;
  // 标示客户端已被列入阻止名单。
  static constexpr unsigned SESSION_BLOCKLISTED = (1<<0);

  // 会话扩展控制位，旧格式默认为零。
  uint32_t flags = 0;
  // 打开时可携带客户端信息，拒绝时可携带错误原因。
  std::map<std::string, std::string> metadata;
  // 对端声明支持的 CephFS 特性，供会话协商。
  feature_bitset_t supported_features;
  // 协商客户端能够上报的指标种类。
  metric_spec_t metric_spec;
  // MDS 打开会话时返回适用的访问授权。
  std::vector<MDSCapAuth> cap_auths;
  // 请求完成表的裁剪下界，未传入时默认为无符号最大值。
  ceph_tid_t oldest_client_tid = UINT64_MAX;

  // Server 依动作决定当前恢复阶段是否可以处理消息。
  int get_op() const { return head.op; }
  // 续约时用于匹配轮次，关闭时用于核对会话推送进度。
  version_t get_seq() const { return head.seq; }
  // 将协议中的时间戳还原为内部时间类型。
  utime_t get_stamp() const { return utime_t(head.stamp); }
  // 召回时希望客户端保留的能力数量上限。
  int get_max_caps() const { return head.max_caps; }
  // 召回头为租约保留的数量上限。
  int get_max_leases() const { return head.max_leases; }

protected:
  // 接收时由正文填充具体会话动作。
  MClientSession() : SafeMessage{CEPH_MSG_CLIENT_SESSION, HEAD_VERSION, COMPAT_VERSION} { }
  // 用动作、序号和可选标志构造会话控制消息。
  MClientSession(int o, version_t s=0, unsigned msg_flags=0) :
    SafeMessage{CEPH_MSG_CLIENT_SESSION, HEAD_VERSION, COMPAT_VERSION},
    flags(msg_flags) {
    // 清零未用的时间与召回字段。
    memset(&head, 0, sizeof(head));
    head.op = o;
    head.seq = s;
  }
  // 构造以时间戳为参数的会话消息。
  MClientSession(int o, utime_t st) : 
    SafeMessage{CEPH_MSG_CLIENT_SESSION, HEAD_VERSION, COMPAT_VERSION} {
    memset(&head, 0, sizeof(head));
    head.op = o;
    // 此形式不指定轮次，仅写入固定格式时间。
    head.seq = 0;
    st.encode_timeval(&head.stamp);
  }
  ~MClientSession() final {}

public:
  std::string_view get_type_name() const override { return "client_session"; }
  void print(std::ostream& out) const override {
    out << "client_session(" << ceph_session_op_name(get_op());
    if (get_seq())
      out << " seq " << get_seq();
    if (get_op() == CEPH_SESSION_RECALL_STATE)
      out << " max_caps " << head.max_caps << " max_leases " << head.max_leases;
    if (!cap_auths.empty())
      out << " cap_auths " << cap_auths;
    out << ")";
  }

  // 先读取必备的会话头，再按外层版本逐段恢复扩展。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(head, p);
    // 第二版允许携带键值元数据。
    if (header.version >= 2)
      decode(metadata, p);
    // 第三版开始显式通告支持的文件系统特性。
    if (header.version >= 3)
      decode(supported_features, p);
    // 第四版添加指标协商信息。
    if (header.version >= 4) {
      decode(metric_spec, p);
    }
    // 第五版追加会话控制位。
    if (header.version >= 5) {
      decode(flags, p);
    }
    // 第六版可以下发授权列表。
    if (header.version >= 6) {
      decode(cap_auths, p);
    }
    // 第七版才会覆盖默认的请求裁剪下界。
    if (header.version >= 7) {
      decode(oldest_client_tid, p);
    }
  }
  // 按元数据和特性集是否为空选择固定头或完整格式。
  void encode_payload(uint64_t features) override { 
    using ceph::encode;
    // 所有版本均以会话动作头起始。
    encode(head, payload);
    // 两者均空就省略全部扩展，即使单独设置了最早事务号也不会发送。
    if (metadata.empty() && supported_features.empty()) {
      // If we're not trying to send any metadata (always the case if
      // we are a server) then send older-format message to avoid upsetting
      // old kernel clients.
      header.version = 1;
    } else {
      // 任一非空就按最新版完整写出各段，空集合也保留位置。
      header.version = HEAD_VERSION;
      encode(metadata, payload);
      encode(supported_features, payload);
      // 指标协商之后依次发送控制位、授权和请求裁剪下界。
      encode(metric_spec, payload);
      encode(flags, payload);
      encode(cap_auths, payload);
      encode(oldest_client_tid, payload);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
