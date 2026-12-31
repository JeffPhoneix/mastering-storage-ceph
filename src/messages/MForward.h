// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2010 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 * Client requests often need to get forwarded from some monitor
 * to the leader. This class encapsulates the original message
 * along with the client's caps so the leader can do proper permissions
 * checking.
 */

#ifndef CEPH_MFORWARD_H
#define CEPH_MFORWARD_H

#include "msg/Message.h"
#include "mon/MonCap.h"
#include "include/encoding.h"
#include "include/stringify.h"

// 接入客户端的监视器把请求和原会话上下文一起转交给主监视器，后者先检查转发方权限。
class MForward final : public Message {
public:
  // 转发方用此编号索引待路由请求，主监视器将它记作代理事务号。
  uint64_t tid;
  // 保留原客户端实体类型，供主监视器设置匿名连接的对端类型。
  uint8_t client_type;
  // 客户端声明的地址集合保留多种协议地址。
  entity_addrvec_t client_addrs;
  // 单独记录原连接实际看到的对端地址，供匿名连接报告套接字来源。
  entity_addr_t client_socket_addr;
  // 主监视器用原会话的权限检查内部请求。
  MonCap client_caps;
  // 原客户端连接协商的特性位，可能与监视器之间的连接不同。
  uint64_t con_features;
  // 转发方在构造后补入客户端身份，接收方据此恢复会话实体名。
  EntityName entity_name;
  // 持有内部请求的一份引用，直到被领取或随外层消息释放。
  PaxosServiceMessage *msg;   // incoming or outgoing message

  // 领取请求前缓存文字描述，避免之后再解引用已移交的对象。
  std::string msg_desc;  // for operator<< only

  // 第 4 版拆分客户端类型、地址集合与实际对端地址。
  static constexpr int HEAD_VERSION = 4;
  // 第 4 版布局要求对应解码能力，给旧对端发送时会同时降低两个版本号。
  static constexpr int COMPAT_VERSION = 4;

  // 接收对象尚未拥有内部请求，解码后才取得引用。
  MForward() : Message{MSG_FORWARD, HEAD_VERSION, COMPAT_VERSION},
               tid(0), con_features(0), msg(NULL) {}
  // 将路由编号和权限快照与原请求关联，原请求仍可由转发方持有。
  MForward(uint64_t t, PaxosServiceMessage *m, uint64_t feat,
           const MonCap& caps) :
    Message{MSG_FORWARD, HEAD_VERSION, COMPAT_VERSION},
    tid(t), client_caps(caps), msg(NULL) {
    // 从原请求读取实体类型和地址集合，避免误用监视器间连接的身份。
    client_type = m->get_source().type();
    // 保存原请求的地址集合，传统实现在有连接时另取套接字地址，Crimson 在此构造路径直接中止。
    client_addrs = m->get_source_addrs();
#ifdef WITH_CRIMSON
    ceph_abort("In crimson, conn is independently maintained outside Message");
#else
    if (auto &con = m->get_connection()) {
      client_socket_addr = con->get_peer_socket_addr();
    }
#endif
    // 另存原协商结果，后续选择内部请求的编码特性时使用。
    con_features = feat;
    // 增加引用以覆盖外层消息等待发送的时间。
    msg = (PaxosServiceMessage*)m->get();
  }
private:
  // 销毁外层对象时只归还尚未转交的引用。
  ~MForward() final {
    // 领取操作已清空指针时跳过释放，避免重复扣减引用计数。
    if (msg) {
      // message was unclaimed
      // 放弃外层消息持有的那一份请求引用。
      msg->put();
      msg = NULL;
    }
  }

public:
  // 根据目标监视器特性选择外层版本，再限制内部请求可用的特性。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 对端不支持 SERVER_NAUTILUS 时改用只能表示单地址的第 3 版。
    if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      // 同步下调兼容版本，否则旧接收方会在解析载荷之前拒收。
      header.version = 3;
      header.compat_version = 3;
      // 路由编号在两种格式中都位于首项。
      encode(tid, payload);
      entity_inst_t client;
      // 旧实例只需保留实体类型，编号用占位值，地址选用旧协议地址。
      client.name = entity_name_t(client_type, -1);
      client.addr = client_addrs.legacy_addr();
      // 旧格式先放合并的客户端实例，再放原会话权限。
      encode(client, payload, features);
      encode(client_caps, payload, features);
      // Encode client message with intersection of target and source
      // features.  This could matter if the semantics of the encoded
      // message are changed when reencoding with more features than the
      // client had originally.  That should never happen, but we may as
      // well be defensive here.
      // 两条连接的特性不同时，已有载荷可能采用了接收方不支持的编码。
      if (con_features != features) {
	// 清空缓存，让内部请求按本次允许的特性重新编码。
	msg->clear_payload();
      }
      // 内部请求只使用两端共同支持的特性。
      encode_message(msg, features & con_features, payload);
      // 另附原连接完整特性和身份，供主监视器恢复会话。
      encode(con_features, payload);
      encode(entity_name, payload);
      // 旧布局已写完，不能再追加第 4 版的地址字段。
      return;
    }
    // 本次面向新对端编码，恢复当前版本和最低兼容版本。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 路由编号之后依次写客户端类型、声明地址和实际地址。
    encode(tid, payload);
    encode(client_type, payload, features);
    encode(client_addrs, payload, features);
    encode(client_socket_addr, payload, features);
    // 权限跟随地址发送，供主监视器重新分派请求时使用。
    encode(client_caps, payload, features);
    // Encode client message with intersection of target and source
    // features.  This could matter if the semantics of the encoded
    // message are changed when reencoding with more features than the
    // client had originally.  That should never happen, but we may as
    // well be defensive here.
    // 新格式也要检查原请求的缓存是否适用于监视器间连接。
    if (con_features != features) {
      // 使下一步按交集重建载荷，避免沿用原编码。
      msg->clear_payload();
    }
    // 限制内部请求的编码能力，同时保留原连接完整能力供回复路径使用。
    encode_message(msg, features & con_features, payload);
    encode(con_features, payload);
    // 末尾写入独立于网络地址的会话实体名。
    encode(entity_name, payload);
  }

  // 按收到的外层版本恢复客户端信息并解出嵌套的服务请求。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取代理回送结果所需的路由编号。
    decode(tid, p);
    // 旧版只有一个实体实例，无法区分声明地址与实际对端地址。
    if (header.version < 4) {
      entity_inst_t client;
      // 从旧实例提取类型，并把唯一地址同时用于两种地址字段。
      decode(client, p);
      client_type = client.name.type();
      client_addrs = entity_addrvec_t(client.addr);
      client_socket_addr = client.addr;
    } else {
      // 新版分别还原类型、地址向量和原连接的对端地址。
      decode(client_type, p);
      decode(client_addrs, p);
      decode(client_socket_addr, p);
    }
    // 先取权限快照，接下来的字节才是完整的内部消息。
    decode(client_caps, p);
    // 交给公共解码器按内部消息头选型，匿名连接在 handle_forward 中另行绑定。
    msg = (PaxosServiceMessage *)decode_message(NULL, 0, p);
    // 恢复原连接协商特性和实体名，以便建立代理会话。
    decode(con_features, p);
    decode(entity_name, p);
  }

  // 把现有引用交给主监视器重新分派，调用方接管释放责任。
  PaxosServiceMessage *claim_message() {
    // let whoever is claiming the message deal with putting it.
    // 必须已持有请求，同一外层消息不能领取两次。
    ceph_assert(msg);
    // 趁引用仍有效保存描述，供移交后的输出使用。
    msg_desc = stringify(*msg);
    // 暂存原指针并清空成员，析构时便不会再次释放。
    PaxosServiceMessage *m = msg;
    msg = NULL;
    // 直接交出已有引用，不额外增加引用计数。
    return m;
  }

  std::string_view get_type_name() const override { return "forward"; }
  void print(std::ostream& o) const override {
    o << "forward(";
    if (msg) {
      o << *msg;
    } else {
      o << msg_desc;
    }
    o << " caps " << client_caps
      << " tid " << tid
      << " con_features " << con_features << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
  
#endif
