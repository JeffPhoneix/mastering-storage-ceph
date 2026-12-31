// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string_view>
#include "rgw_common.h"

namespace rgw {
namespace crypt_sanitize {

/*
 * Temporary container for suppressing printing if variable contains secret key.
 */
// 将请求环境中的一对名称和值借给日志流，输出完成前两段原文都须有效。
struct env {
  // 名称区分独立的密钥头和承载多个参数的查询串。
  std::string_view name;
  // 值保留原始字节，是否隐藏由写流时的配置决定。
  std::string_view value;

  // 仅复制视图，环境表仍归客户端请求所有。
  env(std::string_view name, std::string_view value)
  : name(name), value(value) {}
};

/*
 * Temporary container for suppressing printing if aws meta attributes contains secret key.
 */
// 包装已转换成 HTTP 头名形式的元数据条目。
struct x_meta_map {
  // 用带连字符的头名识别目标或复制源密钥。
  std::string_view name;
  // 借用映射里的值，隐藏日志不影响后续请求转发。
  std::string_view value;
  // 保留键值配对，避免单独打印值时丢失判定依据。
  x_meta_map(std::string_view name, std::string_view value)
  : name(name), value(value) {}
};

/*
 * Temporary container for suppressing printing if s3_policy calculation variable contains secret key.
 */
// 策略条件比较时分别包装两侧展开后的值。
struct s3_policy {
  // 保留展开前带美元符号的变量名供匹配。
  std::string_view name;
  // 实际参加条件比较的文本只供输出时读取。
  std::string_view value;
  // 让变量名与求值结果在同一次写流中可用。
  s3_policy(std::string_view name, std::string_view value)
  : name(name), value(value) {}
};

/*
 * Temporary container for suppressing printing if auth string contains secret key.
 */
// 记录签名材料时借用产生它的请求上下文。
struct auth {
  // 开启抑制时需要通过该请求访问仍然有效的环境表。
  const req_state* const s;
  // 待签名串可能包含多个头，命中后整体隐藏。
  std::string_view value;
  // 包装器不延长请求或待签名串的生命周期。
  auth(const req_state* const s, std::string_view value)
  : s(s), value(value) {}
};

/*
 * Temporary container for suppressing printing if log made from civetweb may contain secret key.
 */
// 缺少独立字段名时直接检查整段日志文本。
struct log_content {
  // 缓冲区由调用者持有，扫描范围由视图长度限定。
  const std::string_view buf;
  // 显式包装才会经过下面的敏感头名检查。
  explicit log_content(const std::string_view buf)
  : buf(buf) {}
};

// 环境项按变量名或查询串内容决定是否隐藏。
std::ostream& operator<<(std::ostream& out, const env& e);
// 元数据按完整头名筛选，输出仅包含值或占位符。
std::ostream& operator<<(std::ostream& out, const x_meta_map& x);
// 策略日志按变量名决定能否展示展开结果。
std::ostream& operator<<(std::ostream& out, const s3_policy& x);
// 签名日志依赖请求头是否存在来选择输出。
std::ostream& operator<<(std::ostream& out, const auth& x);
// 整段文本中出现密钥头名即可触发抑制。
std::ostream& operator<<(std::ostream& out, const log_content& x);
}
}
