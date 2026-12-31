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


#ifndef CEPH_MMGRREPORT_H_
#define CEPH_MMGRREPORT_H_

#include <boost/optional.hpp>

#include "msg/Message.h"
#include "mgr/MetricTypes.h"
#include "mgr/OSDPerfMetricTypes.h"

#include "common/perf_counters.h"
#include "include/common_fwd.h"
#include "mgr/DaemonHealthMetric.h"

// 描述一条计数器路径的取值格式，供 mgr 在同一会话的后续报告中复用。
class PerfCounterType
{
public:
  // 路径既是类型表的键，也决定样本在有序数据流中的位置。
  std::string path;
  // 保存计数器定义提供的含义说明，发送端没有说明时留空。
  std::string description;
  // 可选短名供读取计数器定义时使用，样本匹配仍按完整路径进行。
  std::string nick;
  // 类型位决定样本宽度，长期平均值还要跟随两个计数。
  enum perfcounter_type_d type = PERFCOUNTER_NONE;

  // For older clients that did not send priority, pretend everything
  // is "useful" so that mgr plugins filtering on prio will get some
  // data (albeit probably more than they wanted)
  // 发送端填调整后的优先级，旧描述缺失此项时按常用级别处理。
  uint8_t priority = PerfCountersBuilder::PRIO_USEFUL;
  // 单位由计数器定义提供，缺省时不指定单位。
  enum unit_t unit = UNIT_NONE;

  // 独立封装单条类型描述，使其版本可与外层报告版本分别演进。
  void encode(ceph::buffer::list &bl) const
  {
    // TODO: decide whether to drop the per-type
    // encoding here, we could rely on the MgrReport
    // verisoning instead.
    // 描述采用第 3 版，保留第 1 版可读的路径、说明、短名和类型。
    ENCODE_START(3, 1, bl);
    encode(path, bl);
    encode(description, bl);
    encode(nick, bl);
    // 类型只占一个字节，编译时检查枚举宽度以免截断。
    static_assert(sizeof(type) == 1, "perfcounter_type_d must be one byte");
    encode((uint8_t)type, bl);
    // 在类型后依次追加优先级和单字节单位。
    encode(priority, bl);
    encode((uint8_t)unit, bl);
    // 回填单条描述的长度，接收方可据此定位下一项。
    ENCODE_FINISH(bl);
  }
  
  // 用描述自身的版本决定读取哪些属性。
  void decode(ceph::buffer::list::const_iterator &p)
  {
    // 先读取版本和边界，再恢复每版共有的三个字符串。
    DECODE_START(3, p);
    decode(path, p);
    decode(description, p);
    decode(nick, p);
    // 按单字节读取类型位，再转回本地枚举。
    uint8_t raw_type;
    decode(raw_type, p);
    type = (enum perfcounter_type_d)raw_type;
    // 第 1 版没有优先级，保留兼容默认值。
    if (struct_v >= 2) {
      decode(priority, p);
    }
    // 第 3 版才携带单位，早期描述沿用未指定单位。
    if (struct_v >= 3) {
      uint8_t raw_unit;
      decode(raw_unit, p);
      unit = (enum unit_t)raw_unit;
    }
    // 将游标推进到本条描述末尾，避免扩展字段干扰下一项。
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter *f) const
  {
    f->dump_string("path", path);
    f->dump_string("description", description);
    f->dump_string("nick", nick);
    f->dump_int("type", type);
    f->dump_int("priority", priority);
    f->dump_int("unit", unit);
  }
  static std::list<PerfCounterType> generate_test_instances()
  {
    std::list<PerfCounterType> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().path = "mycounter";
    ls.back().description = "mycounter description";
    ls.back().nick = "mycounter nick";
    ls.back().type = PERFCOUNTER_COUNTER;
    ls.back().priority = PerfCountersBuilder::PRIO_CRITICAL;
    ls.back().unit = UNIT_BYTES;
    return ls;
  }
};
// 让报告中的描述向量逐项使用上述独立编解码格式。
WRITE_CLASS_ENCODER(PerfCounterType)

// MgrClient 周期上报会话内的计数器变化和样本，DaemonServer 接收后更新守护进程状态。
class MMgrReport : public Message {
private:
  // 第 9 版在任务状态之后追加可选的分类指标报告。
  static constexpr int HEAD_VERSION = 9;
  // 第 1 版已有实例名、类型声明和打包样本。
  static constexpr int COMPAT_VERSION = 1;

public:
  /**
   * Client is responsible for remembering whether it has introduced
   * each perf counter to the server.  When first sending a particular
   * counter, it must inline the counter's schema here.
   */
  // 路径首次入选时随样本声明，重连后的新会话需要重新声明。
  std::vector<PerfCounterType> declare_types;
  // 已消失或低于采集阈值的路径从会话集合中撤销，不再占用本轮样本位置。
  std::vector<std::string> undeclare_types;

  // For all counters present, sorted by idx, output
  // as many bytes as are needed to represent them

  // Decode: iterate over the types we know about, sorted by idx,
  // and use the current type's type to decide how to decode
  // the next bytes from the ceph::buffer::list.
  // 按有效路径排序，每项写一个 64 位值，长期平均项再写两个 64 位计数。
  ceph::buffer::list packed;

  // 与服务类型共同定位接收样本的守护进程。
  std::string daemon_name;
  // 省略时按连接对端类型推导，普通客户端未声明服务就上报会被断连。
  std::string service_name;  // optional; otherwise infer from entity type

  // for service registration
  // 未携带时保留原服务状态，携带空表则可清空已登记服务的状态。
  boost::optional<std::map<std::string,std::string>> daemon_status;
  // 任务表有变化时由服务端更新待发布的服务地图并标记待写。
  boost::optional<std::map<std::string,std::string>> task_status;

  // DaemonServer 仅对来自 OSD 或 MON 的报告接收这组健康指标。
  std::vector<DaemonHealthMetric> daemon_health_metrics;

  // encode map<string,map<int32_t,string>> of current config
  // MgrClient 根据上次配置版本取值，空缓冲区表示本轮无需替换配置。
  ceph::buffer::list config_bl;

  // OSD 专用报告按查询索引，服务端交给 OSD 性能指标收集器。
  std::map<OSDPerfMetricQuery, OSDPerfMetricReport>  osd_perf_metric_reports;

  // 由性能报告回调提供，服务端按实际载荷类型选择处理函数。
  boost::optional<MetricReportMessage> metric_report_message;

  // 先拆出报告各段，样本内容留到会话声明集合更新后再解读。
  void decode_payload() override
  {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复实例名和新增类型，把样本整体保留为缓冲区。
    decode(daemon_name, p);
    decode(declare_types, p);
    decode(packed, p);
    // 第 2 版起撤销列表虽排在样本之后，服务端仍须先移除路径再解析样本。
    if (header.version >= 2)
      decode(undeclare_types, p);
    // 第 3 版增加服务名与可选服务状态。
    if (header.version >= 3) {
      decode(service_name, p);
      decode(daemon_status, p);
    }
    // 第 5 版起可随常规采样传递健康指标。
    if (header.version >= 5) {
      decode(daemon_health_metrics, p);
    }
    // 第 6 版起通过报告刷新打开会话时取得的配置。
    if (header.version >= 6) {
      decode(config_bl, p);
    }
    // 第 7 版开始携带按 OSD 查询组织的结果。
    if (header.version >= 7) {
      decode(osd_perf_metric_reports, p);
    }
    // 第 8 版把任务状态与服务自身的状态分开传递。
    if (header.version >= 8) {
      decode(task_status, p);
    }
    // 第 9 版才有尾部的可选指标载荷。
    if (header.version >= 9) {
      decode(metric_report_message, p);
    }
  }

  // 按版本引入字段的顺序写出报告，尾部载荷另受连接能力约束。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 固定前缀只携带新增声明，解读全部样本还依赖此连接保留的旧声明。
    encode(daemon_name, payload);
    encode(declare_types, payload);
    encode(packed, payload);
    // 撤销列表紧随样本，之后才是服务身份和状态。
    encode(undeclare_types, payload);
    encode(service_name, payload);
    encode(daemon_status, payload);
    // 将健康指标、配置缓冲区和 OSD 查询结果分别封装。
    encode(daemon_health_metrics, payload);
    encode(config_bl, payload);
    encode(osd_perf_metric_reports, payload);
    // 任务状态可独立于服务状态更新。
    encode(task_status, payload);
    // 载荷存在且对端支持时才写入，MDS 指标要求 Pacific 能力。
    if (metric_report_message && metric_report_message->should_encode(features)) {
      encode(metric_report_message, payload);
    } else {
      // 不可发送时保留空值标记，前面的样本和查询结果仍然有效。
      boost::optional<MetricReportMessage> empty;
      encode(empty, payload);
    }
  }

  std::string_view get_type_name() const override { return "mgrreport"; }
  void print(std::ostream& out) const override {
    out << get_type_name() << "(";
    if (service_name.length()) {
      out << service_name;
    } else {
      out << ceph_entity_type_name(get_source().type());
    }
    out << "." << daemon_name
	<< " +" << declare_types.size()
	<< "-" << undeclare_types.size()
        << " packed " << packed.length();
    if (daemon_status) {
      out << " status=" << daemon_status->size();
    }
    if (!daemon_health_metrics.empty()) {
      out << " daemon_metrics=" << daemon_health_metrics.size();
    }
    if (task_status) {
      out << " task_status=" << task_status->size();
    }
    out << ")";
  }

private:
  // 每轮采样创建新报告，跨轮声明集合由会话持有。
  MMgrReport()
    : Message{MSG_MGR_REPORT, HEAD_VERSION, COMPAT_VERSION}
  {}
  // 发送后由消息引用管理报告及其样本缓冲区。
  using RefCountedObject::put;
  using RefCountedObject::get;
  // 常规工厂供 MgrClient 创建本轮上报对象。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  // Crimson 工厂也能创建同一线路格式的报告。
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
