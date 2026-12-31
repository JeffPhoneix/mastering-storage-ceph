// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <list>
#include <iosfwd>
#include <string>
#include "include/denc.h"

namespace ceph { class Formatter; }

// 报告以一个字节标识指标类型，接收端据此选择载荷解释和汇总方式。
enum class daemon_metric : uint8_t {
  // OSD 或 MON 上报慢操作数和最久阻塞秒数。
  SLOW_OPS = 0,
  // OSD 上报等待创建的主 PG 数，占用完整的单值字段。
  PENDING_CREATING_PGS = 1,
  // 默认构造时尚未指定指标，收集器工厂会跳过它。
  NONE = 2,
  // 上报调试级别超出阈值的子系统数及最高级别。
  HIGH_DEBUG_LEVEL = 3,
};

// 把报告类型转换为模块读取指标时使用的稳定名称。
static inline const char *daemon_metric_name(daemon_metric t) {
  switch (t) {
  case daemon_metric::SLOW_OPS: return "SLOW_OPS";
  case daemon_metric::PENDING_CREATING_PGS: return "PENDING_CREATING_PGS";
  case daemon_metric::NONE: return "NONE";
  case daemon_metric::HIGH_DEBUG_LEVEL: return "HIGH_DEBUG_LEVEL";
  // 无法识别的编号保留占位名称，不推断其载荷含义。
  default: return "???";
  }
}

// 同一块八字节存储按指标类型解释为一对数值或一个总数。
union daemon_metric_t {
  // 双值指标将数量与对应的极值放在同一条记录中。
  struct {
    // 慢操作数或调试级别偏高的子系统数。
    uint32_t n1;
    // 最长阻塞秒数或最高调试级别，跨守护进程取最大值。
    uint32_t n2;
  };
  // 单值指标使用全部位宽，编码时双值指标也经此成员传输。
  uint64_t n;
  // 按生产者传入的顺序保存数量与极值。
  daemon_metric_t(uint32_t x, uint32_t y)
    : n1(x), n2(y)
  {}
  // 未传初值时将整份载荷清零，收集器也以此开始累计。
  daemon_metric_t(uint64_t x = 0)
    : n(x)
  {}
};

// 封装单个守护进程的一项健康指标，随 MMgrReport 传给管理端。
class DaemonHealthMetric
{
public:
  // 默认对象可供解码填充，初始类型为 NONE。
  DaemonHealthMetric() = default;
  // 用单值构造待创建 PG 计数，保留完整的 64 位数值。
  DaemonHealthMetric(daemon_metric type_, uint64_t n)
    : type(type_), value(n)
  {}
  // 双值构造供慢操作和高调试级别报告使用。
  DaemonHealthMetric(daemon_metric type_, uint32_t n1, uint32_t n2)
    : type(type_), value(n1, n2) 
  {}

  // 收集器按类型筛选后再解释数值。
  daemon_metric get_type() const {
    return type;
  }
  // 读取整份载荷，单值收集器用它累加 PG 数。
  uint64_t get_n() const {
    return value.n;
  }
  // 取双值中的数量，模块的健康指标接口也用它填充 value。
  uint32_t get_n1() const {
    return value.n1;
  }
  // 取与数量配对的极值，单位取决于指标类型。
  uint32_t get_n2() const {
    return value.n2;
  }

  // 第一版格式依次编码类型和一个 64 位载荷，双值不会额外占用两个字段。
  DENC(DaemonHealthMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    denc(v.value.n, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<DaemonHealthMetric> generate_test_instances();
  // 返回模块输出中标识此项指标的名称。
  std::string get_type_name() const {
    return daemon_metric_name(get_type());
  }

  friend std::ostream& operator<<(std::ostream& out, const DaemonHealthMetric& m);
private:
  // 未解码或未显式构造时不归入任何告警类型。
  daemon_metric type = daemon_metric::NONE;
  // 类型决定读取整个计数还是分别读取两个分量。
  daemon_metric_t value;
};
// 为报告中成组传输的指标接入通用编解码接口。
WRITE_CLASS_DENC(DaemonHealthMetric)
