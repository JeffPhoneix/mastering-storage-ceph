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


#ifndef CEPH_MOSDREPOPREPLY_H
#define CEPH_MOSDREPOPREPLY_H

#include "MOSDFastDispatchOp.h"
#include "MOSDRepOp.h"

/*
 * OSD Client Subop reply
 *
 * oid - object id
 * op  - OSD_OP_DELETE, etc.
 *
 */

// 副本回报复制操作的确认阶段，经典主分片只用 ONDISK 确认移除提交等待项。
class MOSDRepOpReply final : public MOSDFastDispatchOp {
private:
  // 第二版扩展路由前缀，第一版回包仍可解码。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;
public:
  // 经典副本用回复时的地图版本和请求的最低地图版本构造回包。
  epoch_t map_epoch, min_epoch;

  // subop metadata
  // 回显原请求标识，供跟踪层在解码确认结果前使用。
  osd_reqid_t reqid;
  // 应答分片是主分片提交等待集合中的键。
  pg_shard_t from;
  // 使用原主分片地址将确认送回持有在途事务的 PG。
  spg_t pgid;

  // result
  // 确认阶段是位掩码，多个标志可以同时出现。
  __u8 ack_type;
  // 操作结果独立于确认阶段，经典提交回调填入零。
  int32_t result;

  // piggybacked osd state
  // 副本随确认附带的完整落盘进度，可能落后于本次写版本。
  eversion_t last_complete_ondisk;

  // 保留路由前缀后的读取位置，交给复制后端继续解码。
  ceph::buffer::list::const_iterator p;
  // Decoding flags. Decoding is only needed for messages caught by pipe reader.
  // 仅网络接收且尚未读完正文时需要第二阶段解码。
  bool final_decode_needed;

  // 提供发送回复时的地图版本，供接收方检查来源是否已失效。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 返回主分片发起复制时指定的地图下限。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 无需先读确认位即可定位接收回复的主分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 先还原地图信息和原请求标识，供快速分派使用。
  void decode_payload() override {
    using ceph::decode;
    // 从负载起点开始，并把读取进度保存在消息中。
    p = payload.cbegin();
    decode(map_epoch, p);
    // 第二版在发送版本之后增加地图下限与跟踪上下文。
    if (header.version >= 2) {
      decode(min_epoch, p);
      decode_trace(p);
    } else {
      // 第一版没有单独下限，只能等到回复对应的地图。
      min_epoch = map_epoch;
    }
    // 读完目标地址后暂停，下一项才是确认位。
    decode(reqid, p);
    decode(pgid, p);
  }

  // 主分片查找在途操作前补齐确认结果和副本身份。
  void finish_decode() {
    using ceph::decode;
    // 已填充的回包直接复用，避免从尾部重复读取。
    if (!final_decode_needed)
      return; // Message is already final decoded
    // 分别恢复确认阶段、操作结果和副本的完整落盘进度。
    decode(ack_type, p);
    decode(result, p);
    decode(last_complete_ondisk, p);

    // 读到实际应答者后才允许复用完整结果。
    decode(from, p);
    final_decode_needed = false;
  }
  // 按路由前缀和确认正文的顺序发送当前版本。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(map_epoch, payload);
    // 显式选择第二版，使接收方按扩展前缀读取。
    header.version = HEAD_VERSION;
    encode(min_epoch, payload);
    encode_trace(payload, features);
    // 原请求号和主分片地址结束第一阶段的读取范围。
    encode(reqid, payload);
    encode(pgid, payload);
    // 先给出确认类型和结果，再附上进度及其所属副本。
    encode(ack_type, payload);
    encode(result, payload);
    encode(last_complete_ondisk, payload);
    encode(from, payload);
  }

  // 返回接收确认的 PG 分片。
  spg_t get_pg() { return pgid; }

  // 保留全部确认位，调用方可分别检查各个阶段。
  int get_ack_type() { return ack_type; }
  // 只检查落盘位，其他确认位同时置位也算落盘确认。
  bool is_ondisk() { return ack_type & CEPH_OSD_FLAG_ONDISK; }
  // 单独判断非易失内存确认，不能用它清除 ONDISK 等待项。
  bool is_onnvram() { return ack_type & CEPH_OSD_FLAG_ONNVRAM; }

  // 读取副本返回的操作结果，确认阶段需另查位掩码。
  int get_result() { return result; }

  // 提交回调把本次复制保存的完整版本写入回包。
  void set_last_complete_ondisk(eversion_t v) { last_complete_ondisk = v; }
  // 主分片取此进度更新对应副本的 last_complete_ondisk。
  eversion_t get_last_complete_ondisk() const { return last_complete_ondisk; }

public:
  // 从复制请求取得原始身份和返回地址，由副本补充确认阶段及结果。
  MOSDRepOpReply(
    const MOSDRepOp *req, pg_shard_t from, int result_, epoch_t e, epoch_t mine,
    int at) :
    MOSDFastDispatchOp{MSG_OSD_REPOPREPLY, HEAD_VERSION, COMPAT_VERSION},
    map_epoch(e),
    min_epoch(mine),
    reqid(req->reqid),
    from(from),
    // 沿用基础 PG 号，把目标分片换回请求发起者的分片。
    pgid(req->pgid.pgid, req->from.shard),
    ack_type(at),
    result(result_),
    final_decode_needed(false) {
    // 复制消息头中的事务号，主分片按它查找 in_progress_ops。
    set_tid(req->get_tid());
  }
  // 接收端以待解码状态开始，初始零值尚不能用来判定成功。
  MOSDRepOpReply() 
    : MOSDFastDispatchOp{MSG_OSD_REPOPREPLY, HEAD_VERSION, COMPAT_VERSION},
      map_epoch(0),
      min_epoch(0),
      ack_type(0), result(0),
      final_decode_needed(true) {}
private:
  // 回包构造时已复制所需信息，销毁时无需释放原请求指针。
  ~MOSDRepOpReply() final {}

public:
  std::string_view get_type_name() const override { return "osd_repop_reply"; }

  void print(std::ostream& out) const override {
    out << "osd_repop_reply(" << reqid
        << " " << pgid << " e" << map_epoch << "/" << min_epoch;
    if (!final_decode_needed) {
      if (ack_type & CEPH_OSD_FLAG_ONDISK)
        out << " ondisk";
      if (ack_type & CEPH_OSD_FLAG_ONNVRAM)
        out << " onnvram";
      if (ack_type & CEPH_OSD_FLAG_ACK)
        out << " ack";
      out << ", result = " << result;
    }
    out << ")";
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
