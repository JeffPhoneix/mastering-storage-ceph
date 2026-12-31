// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <map>
#include <string>
#include <include/types.h>
#include "include/encoding.h" // for WRITE_CLASS_ENCODER()
#include "include/str_list.h"

// 每种目标方法占一位，预检的 OPTIONS 本身不占位。
#define RGW_CORS_GET    0x1
#define RGW_CORS_PUT    0x2
#define RGW_CORS_HEAD   0x4
#define RGW_CORS_POST   0x8
#define RGW_CORS_DELETE 0x10
#define RGW_CORS_COPY   0x20
// 全部六位同时置位时，方法匹配会走全允许分支。
#define RGW_CORS_ALL    (RGW_CORS_GET    |  \
                         RGW_CORS_PUT    |  \
                         RGW_CORS_HEAD   |  \
                         RGW_CORS_POST   |  \
                         RGW_CORS_DELETE |  \
                         RGW_CORS_COPY)

// 用无符号最大值区分未设置缓存期与显式零秒。
#define CORS_MAX_AGE_INVALID ((uint32_t)-1)

namespace ceph { class Formatter; }

// 一条规则同时约束来源、目标方法及预检声明的请求头。
class RGWCORSRule
{
protected:
  // 浏览器可缓存预检结果的秒数，哨兵值表示未指定。
  uint32_t       max_age;
  // 保存可接受方法的位并集，零表示没有可匹配的方法。
  uint8_t        allowed_methods;
  // 配置中用于标识规则的字符串，不参与预检匹配。
  std::string         id;
  // 保留原始头名模式供编码和后续规范化使用。
  std::set<std::string> allowed_hdrs; /* If you change this, you need to discard lowercase_allowed_hdrs */
  // 首次检查请求头时派生小写集合，修改原集合后需使其失效。
  std::set<std::string> lowercase_allowed_hdrs; /* Not built until needed in RGWCORSRule::is_header_allowed */
  // 来源按原文去重，匹配时允许单个星号。
  std::set<std::string> allowed_origins;
  // 按配置顺序列出允许浏览器读取的响应头。
  std::list<std::string> exposable_hdrs;

public:
  // 默认规则尚无允许的方法和来源。
  RGWCORSRule() : max_age(CORS_MAX_AGE_INVALID),allowed_methods(0) {}
  // 复制各组模式和响应头，调用者可释放解析时的临时容器。
  RGWCORSRule(std::set<std::string>& o, std::set<std::string>& h,
              std::list<std::string>& e, uint8_t f, uint32_t a)
      :max_age(a),
       allowed_methods(f),
       allowed_hdrs(h),
       allowed_origins(o),
       exposable_hdrs(e) {}
  virtual ~RGWCORSRule() {}

  // 返回可修改的规则标识引用。
  std::string& get_id() { return id; }
  // 生成响应时由调用者识别缓存期哨兵值。
  uint32_t get_max_age() { return max_age; }
  // 返回完整位图供协议层逐项解释。
  uint8_t get_allowed_methods() { return allowed_methods; }
  // 只检查集合中的字面值，通配匹配另走 is_origin_present。
  bool has_origin(const std::string& s) const { return allowed_origins.contains(s); }

  // 按版本一的固定字段顺序写入桶配置，省略可重建的小写缓存。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max_age, bl);
    encode(allowed_methods, bl);
    encode(id, bl);
    // 来源紧跟原始请求头集合，最后保存有序的暴露头列表。
    encode(allowed_hdrs, bl);
    encode(allowed_origins, bl);
    encode(exposable_hdrs, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序还原规则，此处没有清空已有的小写缓存。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(max_age, bl);
    decode(allowed_methods, bl);
    decode(id, bl);
    // 恢复原始模式，后续头名比较依赖缓存与其一致。
    decode(allowed_hdrs, bl);
    decode(allowed_origins, bl);
    decode(exposable_hdrs, bl);
    DECODE_FINISH(bl);
  }
  static std::list<RGWCORSRule> generate_test_instances();
  // 从分隔列表创建规则，名称校验失败时不改写输出。
  static int create_rule(const char *allow_origins, const char *allow_headers,
                  const char *expose_headers, const char* allowed_methods, std::optional<RGWCORSRule>& rule, const char *max_age="");
  // 判断是否显式包含允许任意来源的单独星号。
  bool has_wildcard_origin();
  // 用原始来源字符串进行精确或通配匹配。
  bool is_origin_present(const char *o);
  // 覆盖输出字符串并生成逗号分隔的响应头名。
  void format_exp_headers(std::string& s);
  // 按字面值移除来源，通过非空输出指针报告是否删空。
  void erase_origin_if_present(std::string& origin, bool *rule_empty);
  void dump_origins();
  void dump(ceph::Formatter *f) const;
  // 按给定字节长度截取头名，比较时忽略大小写。
  bool is_header_allowed(const char *hdr, size_t len);
  // 对非空目标方法检查全允许标志或方法位交集。
  bool matches_method(const char *req_meth);
  // 预检列出的头名必须逐项通过，未声明头名时通过。
  bool matches_preflight_headers(const char *req_hdrs);
  // 三项条件必须由同一条规则满足。
  bool matches(const char *origin,
               const char *req_meth,
               const char *req_hdrs);
};
WRITE_CLASS_ENCODER(RGWCORSRule)

// 桶配置按列表顺序决定多条可用规则的优先级。
class RGWCORSConfiguration
{
  protected:
    // 命中时借出列表节点中的规则，删除节点会使该指针失效。
    std::list<RGWCORSRule> rules;
  public:
    // 新配置从空规则列表开始。
    RGWCORSConfiguration() {}
    // 配置销毁时由列表一并释放规则。
    ~RGWCORSConfiguration() {}

  // 将完整规则列表按优先顺序编码为桶属性。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rules, bl);
    ENCODE_FINISH(bl);
  }
  // 从桶属性恢复列表，保留首条命中的选择顺序。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(rules, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  // 调用者可直接修改配置中的规则及排列顺序。
  std::list<RGWCORSRule>& get_rules() {
    return rules;
  }
  // 判断是否还有规则可供查找。
  bool is_empty() {
    return rules.empty();
  }
  // 接口声明以来源为输入并接收调用者的输出列表。
  void get_origins_list(const char *origin, std::list<std::string>& origins);
  // 仅按来源返回首个候选，不检查方法和请求头。
  RGWCORSRule * host_name_rule(const char *origin);
  // 返回首条完整匹配的规则，未命中时返回空指针。
  RGWCORSRule * match_rule(const char *origin,
                           const char *req_meth,
                           const char *req_hdrs);
  // 逐条删除指定来源，遇到被删空的规则即移除该规则并停止。
  void erase_host_name_rule(std::string& origin);
  void dump();
  // 把新规则的副本放到表头，使其优先参与匹配。
  void stack_rule(RGWCORSRule& r) {
    rules.push_front(r);    
  }
};
WRITE_CLASS_ENCODER(RGWCORSConfiguration)

// 来源和允许头共用此模式校验，仅限制空串和星号数量。
static inline int validate_name_string(std::string_view o) {
  // 空串无法构成有效模式。
  if (o.length() == 0)
    return -1;
  // 没有星号时两次查找均未命中，多个星号才会使位置不同。
  if (o.find_first_of("*") != o.find_last_of("*"))
    return -1;
  return 0;
}

// 单个方法名按大写字面值映射，未知方法返回零。
static inline uint8_t get_cors_method_flags(const char *req_meth) {
  uint8_t flags = 0;

  // 各方法互斥，GET 和 HEAD 也分别占位。
  if (strcmp(req_meth, "GET") == 0) flags = RGW_CORS_GET;
  else if (strcmp(req_meth, "POST") == 0) flags = RGW_CORS_POST;
  else if (strcmp(req_meth, "PUT") == 0) flags = RGW_CORS_PUT;
  else if (strcmp(req_meth, "DELETE") == 0) flags = RGW_CORS_DELETE;
  else if (strcmp(req_meth, "HEAD") == 0) flags = RGW_CORS_HEAD;
  else if (strcmp(req_meth, "COPY") == 0) flags = RGW_CORS_COPY;

  return flags;
}

// 合并方法列表中的已知方法，未识别项不贡献任何位。
static inline uint8_t get_multi_cors_method_flags(const char *req_meth) {
  uint8_t flags = 0;
  const std::string allowed_methods(req_meth);
  // 按位或保留已解析的方法，重复项不会重复计数。
  auto apply_flag = [&flags] (std::string_view method) {
    if (method == "GET") flags |= RGW_CORS_GET;
    else if (method == "POST") flags |= RGW_CORS_POST;
    else if (method == "PUT") flags |= RGW_CORS_PUT;
    else if (method == "DELETE") flags |= RGW_CORS_DELETE;
    else if (method == "HEAD") flags |= RGW_CORS_HEAD;
    else if (method == "COPY") flags |= RGW_CORS_COPY;
  };
  // 按列出的分隔符切词，整串星号由创建规则的入口单独解释。
  ceph::for_each_substr(allowed_methods, ";,= \t", apply_flag);

  return flags;
}
