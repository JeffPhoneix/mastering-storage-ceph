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


#ifndef CEPH_MOSDFAILURE_H
#define CEPH_MOSDFAILURE_H

#include "messages/PaxosServiceMessage.h"


// OSD 向监视器报告对端故障或撤回自己的报告，最终下线决定由 OSDMonitor 作出。
class MOSDFailure final : public PaxosServiceMessage {
private:
  // 当前格式把目标编号和地址向量分开传输。
  static constexpr int HEAD_VERSION = 4;
  // 发送方要求接收端至少理解第 4 版的目标标识。
  static constexpr int COMPAT_VERSION = 4;

 public:
  // 先判断是否报告故障，只有故障报告才区分超时和立即处理。
  enum {
    // 零值让监视器移除本报告者的记录，其他报告者的记录仍可保留。
    FLAG_ALIVE = 0,      // use this on its own to mark as "I'm still alive"
    // 普通心跳超时只置此位，等待监视器汇总报告并检查下线条件。
    FLAG_FAILED = 1,     // if set, failure; if not, recovery
    // 与故障位合用时，预检查通过后直接调用 force_failure。
    FLAG_IMMEDIATE = 2,  // known failure, not a timeout
  };
  
  // 监视器先按集群标识和来源权限过滤报告。
  uuid_d fsid;
  // 被怀疑故障的 OSD 编号，报告者编号另从消息原始来源取得。
  int32_t target_osd;
  // 监视器比对目标当前地址，防止旧报告影响同编号的新实例。
  entity_addrvec_t target_addrs;
  // 故障位为零走撤销路径，即使设置了立即处理位也不会新增故障。
  __u8 flags = 0;
  // 目标最近上线版本晚于报告版本时，监视器忽略这份过期报告。
  epoch_t epoch = 0;
  // 持续失联的整秒数，监视器从接收时刻减去它来估算故障起点。
  int32_t failed_for = 0;  // known to be failed since at least this long

  // 接收时先创建空报告，再从载荷取得目标及故障标志。
  MOSDFailure() : PaxosServiceMessage(MSG_OSD_FAILURE, 0, HEAD_VERSION) { }
  // 发送心跳超时报告时固定设置故障位，并把观察时长和映射版本一起保存。
  MOSDFailure(const uuid_d &fs, int osd, const entity_addrvec_t& av,
	      int duration, epoch_t e)
    : PaxosServiceMessage(MSG_OSD_FAILURE, e, HEAD_VERSION, COMPAT_VERSION),
      fsid(fs),
      target_osd(osd),
      target_addrs(av),
      flags(FLAG_FAILED),
      epoch(e), failed_for(duration) { }
  // 显式标志完整替代默认故障位，允许发送零值撤销或组合位立即报告。
  MOSDFailure(const uuid_d &fs, int osd, const entity_addrvec_t& av,
	      int duration,
              epoch_t e, __u8 extra_flags)
    : PaxosServiceMessage(MSG_OSD_FAILURE, e, HEAD_VERSION, COMPAT_VERSION),
      fsid(fs),
      target_osd(osd),
      target_addrs(av),
      flags(extra_flags),
      epoch(e), failed_for(duration) { }
private:
  // 由消息引用计数管理报告寿命，监视器可能继续持有原请求。
  ~MOSDFailure() final {}

public:
  // 供监视器按故障目标归组不同来源的报告。
  int get_target_osd() { return target_osd; }
  // 借用消息内的地址向量以核对目标实例。
  const entity_addrvec_t& get_target_addrs() { return target_addrs; }
  // 决定监视器添加还是撤回该来源的记录。
  bool if_osd_failed() const { 
    return flags & FLAG_FAILED; 
  }
  // 在已确认故障位的分支中判断是否跳过普通超时汇总。
  bool is_immediate() const { 
    return flags & FLAG_IMMEDIATE; 
  }
  // 过期报告需要补图时，监视器从此版本的下一版开始发送。
  epoch_t get_epoch() const { return epoch; }

  // 先还原 Paxos 服务头，再读取故障报告专有字段。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 消费公共头以便后续游标准确落在集群标识上。
    paxos_decode(p);
    decode(fsid, p);
    // 这里只接受编号和地址向量分开的格式，没有旧布局解码分支。
    assert(header.version >= 4);
    // 联合恢复目标编号和地址供实例校验。
    decode(target_osd, p);
    decode(target_addrs, p);
    // 依次取回报告依据的映射、处置标志和失联秒数。
    decode(epoch, p);
    decode(flags, p);
    decode(failed_for, p);
  }

  // 发送端仅生成支持地址向量的第 4 版报告。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写监视器服务通用字段，随后才是故障信息。
    paxos_encode();
    // 要求对端具备 Nautilus 特性，此处没有降级编码路径。
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 把当前版本和最低可读版本同时固定到第 4 版。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 携带集群和目标身份，地址按连接协商特性编码。
    encode(fsid, payload);
    encode(target_osd, payload, features);
    encode(target_addrs, payload, features);
    // 一并写出报告版本、故障或撤销标志以及相对时长。
    encode(epoch, payload);
    encode(flags, payload);
    encode(failed_for, payload);
  }

  std::string_view get_type_name() const override { return "osd_failure"; }
  void print(std::ostream& out) const override {
    out << "osd_failure("
	<< (if_osd_failed() ? "failed " : "recovered ")
	<< (is_immediate() ? "immediate " : "timeout ")
	<< "osd." << target_osd << " " << target_addrs
	<< " for " << failed_for << "sec e" << epoch
	<< " v" << version << ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
