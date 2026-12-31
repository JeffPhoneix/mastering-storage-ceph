// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
* Ceph - scalable distributed file system
*
* Copyright (C) 2012 Inktank, Inc.
*
* This is free software; you can redistribute it and/or
* modify it under the terms of the GNU Lesser General Public
* License version 2.1, as published by the Free Software
* Foundation. See file COPYING.
*/
#ifndef CEPH_MMONSYNC_H
#define CEPH_MMONSYNC_H

#include "msg/Message.h"

// 监视器之间按会话分块同步数据库，既可全量扫描，也可只追赶 Paxos 日志。
class MMonSync : public Message {
private:
  // 当前同步消息使用第二版固定字段序列。
  static constexpr int HEAD_VERSION = 2;
  // 最低兼容版本同为二，收包端按完整布局读取。
  static constexpr int COMPAT_VERSION = 2;

public:
  /**
  * Operation types
  */
  // 先申请会话，再逐块拉取，末块与会话失效分别触发完成和重新引导。
  enum {
    // 全量同步以提供方当前 Paxos 版本为起点，同时建立数据库迭代器。
    OP_GET_COOKIE_FULL = 1,   // -> start a session (full scan)
    // 增量同步从请求方报告的已提交版本之后补日志。
    OP_GET_COOKIE_RECENT = 2, // -> start a session (only recent paxos events)
    // 请求方只接收预定提供方的首个有效会话响应。
    OP_COOKIE = 3,            // <- pass the iterator cookie, or
    // 后续请求凭会话号定位提供方保存的进度。
    OP_GET_CHUNK = 4,         // -> get some keys
    // 应用普通块后重置超时并继续请求。
    OP_CHUNK = 5,             // <- return some keys
    // 提供方发末块前清除会话，请求方应用末块后进入同步收尾。
    OP_LAST_CHUNK = 6,        // <- return the last set of keys
    // 会话不存在或日志已被裁剪时，请求方收到此响应后重新引导。
    OP_NO_COOKIE = 8,         // <- sorry, no cookie
  };

  /**
  * Obtain a string corresponding to the operation type @p op
  *
  * @param op Operation type
  * @returns A string
  */
  // 为各同步操作提供名称，未知值进入中止分支。
  static const char *get_opname(int op) {
    switch (op) {
    case OP_GET_COOKIE_FULL: return "get_cookie_full";
    case OP_GET_COOKIE_RECENT: return "get_cookie_recent";
    case OP_COOKIE: return "cookie";
    case OP_GET_CHUNK: return "get_chunk";
    case OP_CHUNK: return "chunk";
    case OP_LAST_CHUNK: return "last_chunk";
    case OP_NO_COOKIE: return "no_cookie";
    default: ceph_abort_msg("unknown op type"); return NULL;
    }
  }

  // 零只是解码前的占位值，实际操作决定本次消息的方向和阶段。
  uint32_t op = 0;
  // 零表示尚无会话，接收数据块时须同时匹配会话号和提供方地址。
  uint64_t cookie = 0;
  // 增量请求携带已有版本，数据块回复携带本块覆盖到的 Paxos 版本。
  version_t last_committed = 0;
  // 全量扫描的最后一对前缀和键名，实际续扫位置由提供方维护。
  std::pair<std::string,std::string> last_key;
  // 保存编码后的数据库事务，接收方还原并应用后才决定是否请求下一块。
  ceph::buffer::list chunk_bl;
  // 保留协议中的回复实例字段，当前分块应答直接走请求连接。
  entity_inst_t reply_to;

  // 收包时先建立没有操作和会话的消息对象。
  MMonSync()
    : Message{MSG_MON_SYNC, HEAD_VERSION, COMPAT_VERSION}
  { }

  // 申请会话时可省略会话号，拉取数据块时传入提供方分配的值。
  MMonSync(uint32_t op, uint64_t c = 0)
    : Message{MSG_MON_SYNC, HEAD_VERSION, COMPAT_VERSION},
      op(op),
      cookie(c),
      // 需要报告进度的发送路径在构造后另填已提交版本。
      last_committed(0)
  { }

  // 标识监视器之间的存储同步消息。
  std::string_view get_type_name() const override { return "mon_sync"; }

  // 只展示已填的会话、版本、块字节数及非空游标。
  void print(std::ostream& out) const override {
    out << "mon_sync(" << get_opname(op);
    if (cookie)
      out << " cookie " << cookie;
    if (last_committed > 0)
      out << " lc " << last_committed;
    if (chunk_bl.length())
      out << " bl " << chunk_bl.length() << " bytes";
    if (!last_key.first.empty() || !last_key.second.empty())
      out << " last_key " << last_key.first << "," << last_key.second;
    out << ")";
  }

  // 各操作共用完整布局，即使请求不含事务也写入空块。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 操作码和会话号共同标识此包对应的同步阶段。
    encode(op, payload);
    encode(cookie, payload);
    // 先写 Paxos 进度，再按前缀、键名写入数据库扫描进度。
    encode(last_committed, payload);
    encode(last_key.first, payload);
    encode(last_key.second, payload);
    // 事务已编码为字节串，只有后面的实例地址需要连接特性。
    encode(chunk_bl, payload);
    encode(reply_to, payload, features);
  }

  void decode_payload() override {
    // 先还原同步信封，事务内容留给校验过来源的接收路径处理。
    using ceph::decode;
    auto p = payload.cbegin();
    // 取回操作和会话号，供分派和过滤过期响应。
    decode(op, p);
    decode(cookie, p);
    // 分开恢复日志版本和全量扫描游标，两者可在同一块中推进。
    decode(last_committed, p);
    decode(last_key.first, p);
    decode(last_key.second, p);
    // 保留事务原始字节，再取出末尾的实例信息。
    decode(chunk_bl, p);
    decode(reply_to, p);
  }
private:
  // 消息工厂通过引用计数指针交付同步消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif /* CEPH_MMONSYNC_H */
