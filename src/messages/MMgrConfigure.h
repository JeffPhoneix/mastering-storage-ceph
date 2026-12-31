// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


#ifndef CEPH_MMGRCONFIGURE_H_
#define CEPH_MMGRCONFIGURE_H_

#include "msg/Message.h"
#include "mgr/MetricTypes.h"
#include "mgr/OSDPerfMetricTypes.h"

/**
 * This message is sent from ceph-mgr to MgrClient, instructing it
 * it about what data to send back to ceph-mgr at what frequency.
 */
// DaemonServer 在打开会话或调整采集参数时下发配置，MgrClient 没有会话时丢弃它。
class MMgrConfigure : public Message {
private:
  // 第 4 版保留旧 OSD 查询表，并在末尾增加可选的分类指标配置。
  static constexpr int HEAD_VERSION = 4;
  // 第 1 版只需读懂上报周期。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 周期以秒计，从零变为非零会立即上报，改回零后已排定的回调仍可执行一次。
  uint32_t stats_period = 0;

  // Default 0 means if unspecified will include all stats
  // 只有调整后的优先级大于或等于此阈值的计数器才纳入报告。
  uint32_t stats_threshold = 0;

  // 给 OSD 下发查询及其限制，非空时 MgrClient 优先处理这张表。
  std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> osd_perf_metric_queries;

  // DaemonServer 为 MDS 填入查询，接收方按载荷类型分派。
  boost::optional<MetricConfigMessage> metric_config_message;

  // 按版本逐段读取采集要求，缺失的扩展项保持构造时的默认值。
  void decode_payload() override
  {
    using ceph::decode;
    auto p = payload.cbegin();
    // 最早的接收端也能取得以秒为单位的周期。
    decode(stats_period, p);
    // 第 2 版开始允许按优先级过滤计数器。
    if (header.version >= 2) {
      decode(stats_threshold, p);
    }
    // 第 3 版加入 OSD 专用的性能查询。
    if (header.version >= 3) {
      decode(osd_perf_metric_queries, p);
    }
    // 第 4 版还需读取可选配置的存在标记。
    if (header.version >= 4) {
      decode(metric_config_message, p);
    }
  }

  // 按当前布局写出固定字段，再依据连接能力决定是否附带指标配置。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 周期、阈值和旧查询表始终先写，保持早期读者可识别的顺序。
    encode(stats_period, payload);
    encode(stats_threshold, payload);
    encode(osd_perf_metric_queries, payload);
    // 只有配置存在且对端能识别时才发送，MDS 配置要求 Pacific 能力。
    if (metric_config_message && metric_config_message->should_encode(features)) {
      encode(metric_config_message, payload);
    } else {
      // 缺少配置或能力时仍写空值标记，让第 4 版读者正常结束解码。
      boost::optional<MetricConfigMessage> empty;
      encode(empty, payload);
    }
  }

  std::string_view get_type_name() const override { return "mgrconfigure"; }
  void print(std::ostream& out) const override {
    out << get_type_name() << "(period=" << stats_period
			   << ", threshold=" << stats_threshold << ")";
  }

private:
  // 由工厂创建带版本信息的采集指令，具体参数在发送前填入。
  MMgrConfigure()
    : Message{MSG_MGR_CONFIGURE, HEAD_VERSION, COMPAT_VERSION}
  {}
  // 将指令引用的增减交给消息指针。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 常规工厂为 DaemonServer 创建下发消息。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂也可构造此版本的配置消息。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif

