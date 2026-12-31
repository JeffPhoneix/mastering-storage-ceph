#pragma once

#include "DaemonHealthMetric.h"

#include <memory>

#include "DaemonKey.h"
#include "mon/health_check.h"

// DaemonServer 每次生成报告时为各指标类型分别创建收集器。
class DaemonHealthMetricCollector {
public:
  // 返回本轮独占的收集器，未知类型返回空指针供调用方跳过。
  static std::unique_ptr<DaemonHealthMetricCollector> create(daemon_metric m);
  // 把一个来源的指标并入本轮累计值，来源键用于列出受影响的守护进程。
  void update(const DaemonKey& daemon, const DaemonHealthMetric& metric) {
    // 只有匹配的类型才能按本收集器的字段布局读取。
    if (_is_relevant(metric.get_type())) {
      // 按位或赋值保留先前的命中，同时确保后续每条记录都参与累计。
      reported |= _update(daemon, metric);
    }
  }
  // 遍历完各守护进程后，将本轮告警写入发往 MON 的健康检查表。
  void summarize(health_check_map_t& cm) {
    // 全部记录均未触发时不创建空告警，也不改写表中的同名项。
    if (reported) {
      // 先取得相应的检查项，再以累计结果填充摘要和可选详情。
      _summarize(_get_check(cm));
    }
  }
  // 工厂返回基类指针，销毁时还要释放派生类保存的来源列表。
  virtual ~DaemonHealthMetricCollector() {}
private:
  // 指定可以交给当前实现解释的指标类型。
  virtual bool _is_relevant(daemon_metric type) const = 0;
  // 按告警码取得或创建检查项，并设置本轮告警级别。
  virtual health_check_t& _get_check(health_check_map_t& cm) const = 0;
  // 累计一条记录并返回该来源是否应计入告警名单。
  virtual bool _update(const DaemonKey& daemon, const DaemonHealthMetric& metric) = 0;
  // 用本轮完整的累计值生成检查内容，不清空收集器。
  virtual void _summarize(health_check_t& check) const = 0;
protected:
  // 初始载荷全零，派生类按单值或双值规则更新。
  daemon_metric_t value;
  // 一旦有来源触发就保持为真，直到本轮收集器销毁。
  bool reported = false;
};
