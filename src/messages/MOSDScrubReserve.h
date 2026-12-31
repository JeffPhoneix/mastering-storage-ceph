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

#ifndef CEPH_MOSDSCRUBRESERVE_H
#define CEPH_MOSDSCRUBRESERVE_H

#include "MOSDFastDispatchOp.h"

// 主分片和副本通过普通 PG 请求队列协商巡检名额，映射达标后由巡检状态机处理。
class MOSDScrubReserve : public MOSDFastDispatchOp {
private:
  // 第 3 版增加是否允许排队等待资源的开关。
  static constexpr int HEAD_VERSION = 3;
  // 第 1 版保留目标、版本、动作和来源组成的共同前缀。
  static constexpr int COMPAT_VERSION = 1;
public:
  // 用 32 位序号关联本轮申请和答复，零值兼容不携带序号的旧端。
  using reservation_nonce_t = uint32_t;

  // 申请发往副本分片，授予或拒绝发回主分片。
  spg_t pgid;
  // 消息只携带一个映射版本，继承的最低版本也取此值。
  epoch_t map_epoch;
  // 双方用同一种消息表示申请、答复和释放。
  enum ReserveMsgOp {
    // 主分片请副本预留本地巡检资源。
    REQUEST = 0,
    // 副本已获得名额，主分片还要核对答复是否属于当前申请。
    GRANT = 1,
    // 通知副本取消待处理申请或归还已获名额。
    RELEASE = 2,
    // 副本无法立即满足申请时通知主分片本次预留失败。
    REJECT = 3,
  };
  // 线上以有符号整数保存动作，空接收对象用负一表示尚未解码。
  int32_t type;
  // 标明发送方 OSD 和分片，主分片可据此核对预期答复来源。
  pg_shard_t from;
  // 副本回显申请序号，主分片忽略与最近申请不匹配的非零序号。
  reservation_nonce_t reservation_nonce{0};
  /// 'false' if the (legacy) primary is expecting an immediate
  /// granted / denied response
  // 仅当发送方允许等待且副本配置未禁用排队时，才登记异步预留回调。
  bool wait_for_resources{true};

  // 同一版本既用于入队判旧，也用于 PG 的映射等待。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 把预留协议交给对应分片的巡检状态机。
  spg_t get_spg() const override {
    return pgid;
  }

  // 创建待解码对象，动作占位值不会被当作申请。
  MOSDScrubReserve()
    : MOSDFastDispatchOp{MSG_OSD_SCRUB_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      map_epoch(0), type(-1) {}
  // 发送时同时固定目标、来源和申请序号，答复可沿用原申请的版本及序号。
  MOSDScrubReserve(spg_t pgid,
		   epoch_t map_epoch,
		   ReserveMsgOp type_code,
		   pg_shard_t from,
		   reservation_nonce_t nonce)
    : MOSDFastDispatchOp{MSG_OSD_SCRUB_RESERVE, HEAD_VERSION, COMPAT_VERSION},
      pgid(pgid), map_epoch(map_epoch),
      type(static_cast<int32_t>(type_code)), from(from), reservation_nonce{nonce} {}

  std::string_view get_type_name() const {
    return "MOSDScrubReserve";
  }

  void print(std::ostream& out) const {
    out << "MOSDScrubReserve(" << pgid << ",";
    switch (type) {
    case REQUEST:
      out << (wait_for_resources ? "QREQUEST" : "REQUEST");
      break;
    case GRANT:
      out << "GRANT";
      break;
    case REJECT:
      out << "REJECT";
      break;
    case RELEASE:
      out << "RELEASE";
      break;
    }
    out << ",e:" << map_epoch << ",from:" << from
	<< ",reservation_nonce:" << reservation_nonce << ")";
    return;
  }

  // 按版本恢复预留协议，旧请求必须得到即时答复。
  void decode_payload() {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读取目标分片和唯一映射版本，供快速分派定位及等待。
    decode(pgid, p);
    decode(map_epoch, p);
    // 动作决定申请或应答方向，来源标明对端分片。
    decode(type, p);
    decode(from, p);
    // 第 2 版开始可用回显序号过滤过期答复。
    if (header.version >= 2) {
      decode(reservation_nonce, p);
      // 第 3 版额外说明主分片是否接受延迟答复。
      if (header.version >= 3) {
        decode(wait_for_resources, p);
      } else {
        // 第 2 版虽能核对序号，仍要求立即授予或拒绝。
        wait_for_resources = false;
      }
    } else {
      // a zero nonce (identifying legacy senders) is ignored when
      // checking the request for obsolescence
      // 首版没有序号，零值绕过序号比较，同时关闭排队等待。
      reservation_nonce = 0;
      wait_for_resources = false;
    }
  }

  // 新版在旧前缀之后依次追加申请序号和等待意愿。
  void encode_payload(uint64_t features) {
    using ceph::encode;
    // 写入目标和映射门槛，再写动作及发送分片。
    encode(pgid, payload);
    encode(map_epoch, payload);
    encode(type, payload);
    encode(from, payload);
    // 序号用于识别迟到答复，等待开关只决定申请能否异步处理。
    encode(reservation_nonce, payload);
    encode(wait_for_resources, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
