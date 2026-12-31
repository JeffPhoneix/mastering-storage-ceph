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


#ifndef CEPH_MOSDPGLOG_H
#define CEPH_MOSDPGLOG_H

#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 同一消息既可回复日志查询，也可在激活时同步历史，是否采信由接收状态和来源决定。
class MOSDPGLog final : public MOSDPeeringOp {
private:
  // 当前只接受第 6 版及兼容布局，末尾有可选租约。
  static constexpr int HEAD_VERSION = 6;
  static constexpr int COMPAT_VERSION = 6;

  // 发送日志时的 OSDMap 纪元，可能晚于触发查询的纪元。
  epoch_t epoch = 0;
  // 最近一次 Peering 重置晚于请求或发送任一纪元时，PG 会丢弃整条事件。
  /// query_epoch is the epoch of the query being responded to, or
  /// the current epoch if this is not being sent in response to a
  /// query. This allows the recipient to disregard responses to old
  /// queries.
  epoch_t query_epoch = 0;

public:
  // 目标分片与摘要中的基础 PG 组成接收地址。
  shard_id_t to;
  // 来源分片与消息来源 OSD 一起标识日志提供者。
  shard_id_t from;
  // 提供日志所属 PG、更新边界及历史，供状态机合并时核对。
  pg_info_t info;
  // 按请求可只含起点之后的记录，GetLog 仅接纳所选日志来源的回复。
  pg_log_t log;
  // 查询回复携带发送方的缺失集合，本地缺失集合由 PGLog 合并日志时另行更新。
  pg_missing_t missing;
  // 可为尚无本地 PG 的接收方提供以往映射区间。
  PastIntervals past_intervals;
  // 激活时可随日志附上读租约，普通查询回复可以为空。
  std::optional<pg_lease_t> lease;

  // 读取应答发出时的纪元。
  epoch_t get_epoch() const { return epoch; }
  // 保留基础 PG 编号并换成接收端分片号。
  spg_t get_pgid() const { return spg_t(info.pgid.pgid, to); }
  // 单独暴露原查询纪元，便于区分旧一轮请求。
  epoch_t get_query_epoch() const { return query_epoch; }

  // 快速分发使用目标分片，不能直接返回发送方的 info.pgid。
  spg_t get_spg() const override {
    return spg_t(info.pgid.pgid, to);
  }
  // 报告日志发送时所用的映射。
  epoch_t get_map_epoch() const override {
    return epoch;
  }
  // 用请求纪元表达这份日志关联的最早映射。
  epoch_t get_min_epoch() const override {
    return query_epoch;
  }

  // 打包日志事件并交出创建资料，允许分发层随后释放原消息引用。
  PGPeeringEvent *get_event() override {
    return new PGPeeringEvent(
      // 保留两个纪元，排队期间若发生重置，执行事件时还能复查。
      epoch, query_epoch,
      // MLogRec 持有消息引用，状态机可在 GotLog 阶段再移走日志和缺失集合。
      MLogRec(pg_shard_t(get_source().num(), from),
	      this),
      // 处理日志需要 PG，事件接管下面的创建资料。
      true,
      new PGCreateInfo(
	get_spg(),
	// 以查询纪元作为创建依据，历史与过去区间来自这份日志消息。
	query_epoch,
	info.history,
	past_intervals,
	// 创建资料来自对端，未标记为监视器创建。
	false));
  }

  // 空消息在接收解码前就设置 Peering 所用的高优先级。
  MOSDPGLog() : MOSDPeeringOp{MSG_OSD_PG_LOG, HEAD_VERSION, COMPAT_VERSION} {
    set_priority(CEPH_MSG_PRIO_HIGH); 
  }
  // 先固定收发分片、摘要和两个纪元，再由发送路径选择要附的日志范围。
  MOSDPGLog(shard_id_t to, shard_id_t from,
	    version_t mv, const pg_info_t& i, epoch_t query_epoch)
    : MOSDPeeringOp{MSG_OSD_PG_LOG, HEAD_VERSION, COMPAT_VERSION},
      epoch(mv), query_epoch(query_epoch),
      to(to), from(from),
      info(i)  {
    // 让日志与其他高优先级 Peering 消息一起调度。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

private:
  // 事件仍持有消息时，分发层释放引用不会销毁日志。
  ~MOSDPGLog() final {}

public:
  std::string_view get_type_name() const override { return "PGlog"; }
  void inner_print(std::ostream& out) const override {
    // NOTE: log is not const, but operator<< doesn't touch fields
    // swapped out by OSD code.
    out << "log " << log
	<< " pi " << past_intervals;
    if (lease) {
      out << " " << *lease;
    }
  }

  // 按第 6 版顺序写入摘要、日志、缺失集合和事件上下文。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(epoch, payload);
    // 先写摘要，使接收方能为后面的对象标识提供池号。
    encode(info, payload);
    encode(log, payload);
    // 把协商特性传给缺失集合编码器。
    encode(missing, payload, features);
    // 后续布局要求对端具备 Nautilus 特性，这里只做断言。
    assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
    // 查询纪元和过去区间分别用于过滤迟到回复和构造创建资料。
    encode(query_epoch, payload);
    encode(past_intervals, payload);
    // 分片号按先目标后来源排列，最后保留租约的可选标记。
    encode(to, payload);
    encode(from, payload);
    encode(lease, payload);
  }
  // 解码依赖摘要中的池号，不能把日志移到摘要之前读取。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(epoch, p);
    decode(info, p);
    // 日志和缺失集合都以同一个 PG 的池号解析对象。
    log.decode(p, info.pgid.pool());
    missing.decode(p, info.pgid.pool());
    // 恢复请求边界和创建历史，再还原收发方向。
    decode(query_epoch, p);
    decode(past_intervals, p);
    decode(to, p);
    decode(from, p);
    // 读取可选租约前断言消息版本包含这一字段。
    assert(header.version >= 6);
    decode(lease, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
