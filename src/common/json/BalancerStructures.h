#pragma once

#include <string>

class JSONObj;

namespace ceph {
class Formatter;
namespace messaging {
namespace balancer {
// 请求管理器关闭自动均衡，命令本身没有参数。
struct BalancerOffRequest {
  // 向调用方打开的对象写入关闭命令。
  void dump(Formatter* f) const;
  // 无参数可恢复，也不校验命令前缀。
  void decode_json(JSONObj* obj);
};

// 查询均衡器当前配置及优化结果。
struct BalancerStatusRequest {
  // 仅写入状态查询前缀，回包由独立类型接收。
  void dump(Formatter* f) const;
  // 读取请求时忽略输入对象的全部字段。
  void decode_json(JSONObj* obj);
};

// 只保留状态回包中的标量，管理器返回的计划列表不会随之保存。
struct BalancerStatusReply {
  // 表示自动均衡是否启用，不能据此判断某次优化是否完成。
  bool active;
  // 按本结构约定保存耗时文本，不换算为秒数。
  std::string last_optimization_duration;
  // 保存优化开始时间的原文，不解析时区。
  std::string last_optimization_started;
  // 记录管理器配置的均衡模式，关闭自动均衡时仍可有值。
  std::string mode;
  // 表示均衡器曾判定无需进一步优化，与启用开关分开记录。
  bool no_optimization_needed;
  // 保留优化结果描述，供调用方查看具体原因。
  std::string optimize_result;

  // 输出本结构持有的六项状态，不补回未保存的键。
  void dump(Formatter* f) const;
  // 按字段名读取状态，缺失的布尔量置假，缺失的字符串清空。
  void decode_json(JSONObj* obj);
};
}  // namespace balancer
}  // namespace messaging
}  // namespace ceph
