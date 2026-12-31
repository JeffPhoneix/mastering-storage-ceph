// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <limits.h>

#include <map>
#include <list>
#include <string>

#include "include/utime.h"

#include "rgw_string.h"


// 保存单次表单上传供 POST 策略比对的字段。
class RGWPolicyEnv {
  // 字段名忽略大小写，字段值保留原文。
  std::map<std::string, std::string, ltstr_nocase> vars;

public:
  // 同名字段再次写入会覆盖旧值。
  void add_var(const std::string& name, const std::string& value);
  // 找不到字段时返回假并保留输出参数。
  bool get_var(const std::string& name, std::string& val);
  // 展开以美元符号开头的字段引用，同时记下策略涉及的字段名。
  bool get_value(const std::string& s, std::string& val, std::map<std::string, bool, ltstr_nocase>& checked_vars);
  // 反查表单中是否存在未获策略覆盖且不属豁免的字段。
  bool match_policy_vars(std::map<std::string, bool, ltstr_nocase>& policy_vars, std::string& err_msg);
};

// 字符串条件的具体比较方式留在实现文件中。
class RGWPolicyCondition;


// 表示一份解码后的 S3 POST 上传策略，供表单上传操作逐项检查。
class RGWPolicy {
  // 以 UTC 纪元秒记录截止时刻，等于当前秒即失效。
  uint64_t expires;
  // 保留原始时间文本供过期时定位输入。
  std::string expiration_str;
  // 拥有数组形式的字符串条件，析构时逐个释放。
  std::list<RGWPolicyCondition *> conditions;
  // 对象形式的条件按字段名与期望值成对保存。
  std::list<std::pair<std::string, std::string> > var_checks;
  // 以键是否存在记录已覆盖字段，包括调用方预先标记的签名字段。
  std::map<std::string, bool, ltstr_nocase> checked_vars;

public:
  // 文件内容最少字节数，上传结束后检查。
  off_t min_length;
  // 文件内容最多字节数，读取过程中按累计长度检查。
  off_t max_length;

  // 初始长度范围不额外收紧上传限制，未设到期时间时检查无法通过。
  RGWPolicy() : expires(0), min_length(0), max_length(LLONG_MAX) {}
  // 释放已经登记的条件，包括解析中途失败时留下的条目。
  ~RGWPolicy();

  // 将策略时间转换为秒，格式不合法时返回负错误码。
  int set_expires(const std::string& e);

  // 允许认证阶段已处理的字段通过最后的覆盖检查。
  void set_var_checked(const std::string& var) {
    checked_vars[var] = true;
  }

  // 登记字符串比较或收紧文件长度范围，失败时填写原因。
  int add_condition(const std::string& op, const std::string& first, const std::string& second, std::string& err_msg);
  // 保留每一项精确匹配要求，检查时逐项满足。
  void add_simple_check(const std::string& var, const std::string& value) {
    var_checks.emplace_back(var, value);
  }

  // 校验时间、字段值和覆盖范围，文件大小由上传流程另验。
  int check(RGWPolicyEnv *env, std::string& err_msg);
  // 输入须为已解码的策略正文，失败时不会撤销已加入的条件。
  int from_json(std::string_view bl, std::string& err_msg);
  // 按缓冲区实际字节数转交同一解析入口。
  int from_json(bufferlist& bl, std::string& err_msg);
};
