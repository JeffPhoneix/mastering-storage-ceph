#include "BalancerStructures.h"

#include "common/ceph_json.h"

using namespace ceph::messaging::balancer;

// 将关闭自动均衡的请求写入外层编码器提供的对象。
void BalancerOffRequest::dump(Formatter* f) const {
  // 管理器按此前缀进入关闭分支，实际开关由管理器修改。
  encode_json("prefix", "balancer off", f);
}

// 关闭请求没有负载，调用方须自行确定命令类型。
void BalancerOffRequest::decode_json(JSONObj* obj) {}

// 构造只读状态查询，结果从管理器的回包获取。
void BalancerStatusRequest::dump(Formatter* f) const {
  // 选择普通状态接口，无需请求详细的映射变更记录。
  encode_json("prefix", "balancer status", f);
}

// 状态查询不从请求中提取任何选项。
void BalancerStatusRequest::decode_json(JSONObj* obj) {}

// 将已保存的状态写回格式化器，时间键沿用本结构的拼写。
void BalancerStatusReply::dump(Formatter* f) const {
  // 单独输出自动均衡开关，避免从模式名称推断启用状态。
  encode_json("active", active, f);
  // 耗时和开始时间都作为字符串输出，空串也会写出。
  encode_json("last_optimization_duration", last_optimization_duration, f);
  encode_json("last_optimization_started", last_optimization_started, f);
  // 保留模式原文，不在编码时筛选支持的模式。
  encode_json("mode", mode, f);
  // 分别输出无需优化的判断和结果描述，保留两者各自的信息。
  encode_json("no_optimization_needed", no_optimization_needed, f);
  encode_json("optimize_result", optimize_result, f);
}

// 按键从解析树复制状态，后续字段出错时不会回滚先前的赋值。
void BalancerStatusReply::decode_json(JSONObj* obj) {
  // 缺少此键时解码器也会写入假值，单看结果无法确认管理器已关闭均衡。
  JSONDecoder::decode_json("active", active, obj);
  // 管理器实际返回 last_optimize_duration，此处查找的长拼写缺失时会清空耗时。
  JSONDecoder::decode_json("last_optimization_duration",
                           last_optimization_duration, obj);
  // 同样，管理器的 last_optimize_started 不会匹配这里的开始时间键。
  JSONDecoder::decode_json("last_optimization_started",
                           last_optimization_started, obj);
  // 直接保存管理器报告的模式，无需据此重算开关。
  JSONDecoder::decode_json("mode", mode, obj);
  // 独立读取无需优化标志，不把结果文本为空当成无需优化。
  JSONDecoder::decode_json("no_optimization_needed", no_optimization_needed,
                           obj);
  // 复制结果文本，解析树释放后仍可读取。
  JSONDecoder::decode_json("optimize_result", optimize_result, obj);
}