// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGR_TYPES_H
#define CEPH_MGR_TYPES_H

#include <vector>

// 每个采集器从零分配注册号，同一查询的多个订阅者各自领取结果。
typedef int MetricQueryID;

// 两项的含义由指标描述符决定，例如 OSD 操作数只编码第一项，延迟则编码两项。
typedef std::pair<uint64_t,uint64_t> PerformanceCounter;
// 同一分组键下按查询描述符的顺序排列，报告中的匹配项写入对应下标。
typedef std::vector<PerformanceCounter> PerformanceCounters;

// 由 DaemonServer 分别为 OSD 和 MDS 实现，接收采集器的查询配置更新通知。
struct MetricListener {
  // 允许通过监听接口析构派生对象，采集器本身只借用监听器引用。
  virtual ~MetricListener() {
  }

  // 查询集合或限制需重新下发时调用，服务端排队发送配置，返回时对端可能尚未收到。
  virtual void handle_query_updated() = 0;
};

// OSD 和 MDS 取数请求共用这个基类，派生类型各自携带分组结果。
struct PerfCollector {
  // 按注册号移出并清空该订阅的计数，找不到对应计数表时取数返回 -ENOENT。
  MetricQueryID query_id;
  // 沿用添加查询时返回的编号，构造取数请求不会再次注册查询。
  PerfCollector(MetricQueryID query_id)
    : query_id(query_id) {
  }
};

#endif // CEPH_MGR_TYPES_H
