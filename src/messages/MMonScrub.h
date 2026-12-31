// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
* Ceph - scalable distributed file system
*
* Copyright (C) 2013 Inktank, Inc.
*
* This is free software; you can redistribute it and/or
* modify it under the terms of the GNU Lesser General Public
* License version 2.1, as published by the Free Software
* Foundation. See file COPYING.
*/
#ifndef CEPH_MMONSCRUB_H
#define CEPH_MMONSCRUB_H

#include "msg/Message.h"
#include "mon/mon_types.h"

// 主监视器让法定人数集合中的各成员在同一 Paxos 版本上分段校验数据库。
class MMonScrub : public Message {
private:
  // 第二版同时携带分段游标和键数。
  static constexpr int HEAD_VERSION = 2;
  // 最低兼容版本也为二，解码时无需猜测尾部字段是否存在。
  static constexpr int COMPAT_VERSION = 2;

public:
  // 请求指定扫描范围，结果沿请求连接返回主监视器。
  typedef enum {
    OP_SCRUB = 1,         // leader->peon: scrub (a range of) keys
    OP_RESULT = 2,        // peon->leader: result of a scrub
  } op_type_t;

  // 将请求与结果映射到固定名称，未知操作会触发中止。
  static const char *get_opname(op_type_t op) {
    switch (op) {
    case OP_SCRUB: return "scrub";
    case OP_RESULT: return "result";
    default: ceph_abort_msg("unknown op type"); return NULL;
    }
  }

  // 默认构造为请求，收包时由线上操作码覆盖。
  op_type_t op = OP_SCRUB;
  // 从监视器等待写入结束后核对本地 Paxos 版本，不相等便跳过且不回结果。
  version_t version = 0;
  // 按数据库前缀累计键数与值的 CRC，主监视器收齐各成员结果后比较。
  ScrubResult result;
  // 请求中正数限制本段键数，非正数不限量，回包中改为实际校验数。
  int32_t num_keys;
  // 前缀和键名组成游标，请求从上段末尾续扫，回包记录本段最后校验的键。
  std::pair<std::string,std::string> key;

  // 为消息工厂提供空请求，键数默认不设上限。
  MMonScrub()
    : Message{MSG_MON_SCRUB, HEAD_VERSION, COMPAT_VERSION},
      num_keys(-1)
  { }

  // 构造结果时先沿用请求的版本和数量，扫描结束后回填实际数量。
  MMonScrub(op_type_t op, version_t v, int32_t num_keys)
    : Message{MSG_MON_SCRUB, HEAD_VERSION, COMPAT_VERSION},
      op(op), version(v), num_keys(num_keys)
  { }

  // 标识监视器数据库校验消息，区别于 PG 校验。
  std::string_view get_type_name() const override { return "mon_scrub"; }

  // 仅结果消息展示校验摘要，两种操作都显示版本与扫描范围。
  void print(std::ostream& out) const override {
    out << "mon_scrub(" << get_opname((op_type_t)op);
    out << " v " << version;
    if (op == OP_RESULT)
      out << " " << result;
    out << " num_keys " << num_keys;
    out << " key (" << key << ")";
    out << ")";
  }

  // 两种操作共享固定布局，请求也要为结果对象编码。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 把枚举收窄为协议约定的单字节操作码。
    uint8_t o = op;
    encode(o, payload);
    // 将校验摘要与本轮比较所依据的版本一起传送。
    encode(version, payload);
    encode(result, payload);
    // 最后写入有符号键数和复合游标，保留负数哨兵。
    encode(num_keys, payload);
    encode(key, payload);
  }

  // 解码只恢复字段，角色、校验上下文与版本由 Monitor 再核对。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    uint8_t o;
    // 先按单字节读取，再转换为操作枚举。
    decode(o, p);
    op = (op_type_t)o;
    // 即使是请求也要读过结果对象，才能定位后面的分段参数。
    decode(version, p);
    decode(result, p);
    // 按原顺序还原数量与前缀、键名对。
    decode(num_keys, p);
    decode(key, p);
  }
private:
  // 允许消息工厂构造由侵入式引用计数管理的校验消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif /* CEPH_MMONSCRUB_H */
