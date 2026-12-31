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

#include <string.h>

#include <iostream>
#include <map>
#include <vector>

#include <boost/algorithm/string.hpp>

#include "include/types.h"
#include "common/debug.h"
#include "include/str_list.h"
#include "common/ceph_json.h"
#include "common/Formatter.h"

#include "rgw_cors.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

void RGWCORSRule::dump_origins() {
  unsigned num_origins = allowed_origins.size();
  dout(10) << "Allowed origins : " << num_origins << dendl;
  for(auto& origin : allowed_origins) {
    dout(10) << origin << "," << dendl;
  }
}

void RGWCORSRule::dump(Formatter *f) const
{
  f->open_object_section("CORSRule");
  f->dump_string("ID", id);
  f->dump_unsigned("MaxAgeSeconds", max_age);
  f->dump_unsigned("AllowedMethod", allowed_methods);
  encode_json("AllowedOrigin", allowed_origins, f);
  encode_json("AllowedHeader", allowed_hdrs, f);
  encode_json("ExposeHeader", exposable_hdrs, f);
  f->close_section();//CORSRule
}

// 删除精确指定的来源，并向配置层报告本次删除是否清空规则。
void RGWCORSRule::erase_origin_if_present(string& origin, bool *rule_empty) {
  // 不展开星号，具体域名不会删掉覆盖它的通配模式。
  set<string>::iterator it = allowed_origins.find(origin);
  // 缺少结果指针时连删除也跳过。
  if (!rule_empty)
    return;
  // 未命中时不触发外层删除规则。
  *rule_empty = false;
  // 仅在集合中找到同名项时修改规则。
  if (it != allowed_origins.end()) {
    dout(10) << "Found origin " << origin << ", set size:" << 
        allowed_origins.size() << dendl;
    allowed_origins.erase(it);
    // 最后一个来源被移除后，外层才需要销毁该节点。
    *rule_empty = (allowed_origins.empty());
  }
}

list<RGWCORSRule> RGWCORSRule::generate_test_instances()
{
  list<RGWCORSRule> o;
  o.emplace_back();
  o.emplace_back();
  o.back().id = "test";
  o.back().max_age = 100;
  o.back().allowed_methods = RGW_CORS_GET | RGW_CORS_PUT;
  o.back().allowed_origins.insert("http://origin1");
  o.back().allowed_origins.insert("http://origin2");
  o.back().allowed_hdrs.insert("accept-encoding");
  o.back().allowed_hdrs.insert("accept-language");
  o.back().exposable_hdrs.push_back("x-rgw-something");
  return o;
}

// Swift 和全局配置可从文本列表构造一条跨域规则。
int RGWCORSRule::create_rule(const char *allow_origins, const char *allow_headers,
                  const char *expose_headers, const char* allowed_methods, std::optional<RGWCORSRule>& rule, const char *max_age)
{
  // 来源和允许头去重，暴露头保留输入顺序。
  std::set<std::string> o, h;
  std::list<std::string> e;
  // 未传缓存期指针时保留未设置标记。
  unsigned long a = CORS_MAX_AGE_INVALID;
  // 只有整串为星号才直接允许全部方法，未知方法也不会在此报错。
  const uint8_t flags = ("*"s == allowed_methods)? RGW_CORS_ALL:get_multi_cors_method_flags(allowed_methods);

  int nr_invalid_names = 0;
  // 每次接收一个来源片段，保留非法项计数以便整组拒绝。
  auto add_host = [&nr_invalid_names, &o] (auto host) {
    // 校验通过后复制片段，避免规则依赖输入缓冲区。
    if (validate_name_string(host) == 0) {
      o.emplace(std::string{host});
    } else {
      nr_invalid_names++;
    }
  };
  // 切分所有来源后统一判断，重复的合法来源只保留一次。
  for_each_substr(allow_origins, ";,= \t", add_host);
  // 来源不能为空，任一非法项都会使整条规则创建失败。
  if (o.empty() || nr_invalid_names > 0) {
    return -EINVAL;
  }

  // 允许头可以缺省，显式传入时必须解析出有效项。
  if (allow_headers) {
    int nr_invalid_headers = 0;
    // 逐个校验请求头模式，不能靠其余合法项掩盖错误。
    auto add_header = [&nr_invalid_headers, &h] (auto allow_header) {
      if (validate_name_string(allow_header) == 0) {
        h.emplace(std::string{allow_header});
      } else {
        nr_invalid_headers++;
      }
    };
    // 使用与来源相同的分隔符收集允许头。
    for_each_substr(allow_headers, ";,= \t", add_header);
    // 此处失败仍未给调用者的可选规则赋值。
    if (h.empty() || nr_invalid_headers > 0) {
      return -EINVAL;
    }
  }

  // 暴露头仅用于生成响应，按输入次序追加且不做上述模式检查。
  if (expose_headers) {
    for_each_substr(expose_headers, ";,= \t",
        [&e] (auto expose_header) {
          e.emplace_back(std::string(expose_header));
        });
  }
  // 非空指针均参与转换，默认实参空字符串会得到零秒。
  if (max_age) {
    char *end = NULL;
    // 按十进制读取前缀，未检查结束指针是否到达串尾。
    a = strtoul(max_age, &end, 10);
    // 最大无符号长整数统一映射为未指定缓存期。
    if (a == ULONG_MAX)
      a = CORS_MAX_AGE_INVALID;
  }

  // 校验结束后才替换输出，缓存秒数传入构造函数时收窄至三十二位。
  rule = RGWCORSRule(o, h, e, flags, a);
  return 0;
}

/*
 * make attrs look-like-this
 * does not convert underscores or dashes
 *
 * Per CORS specification, section 3:
 * ===
 * "Converting a string to ASCII lowercase" means replacing all characters in the
 * range U+0041 LATIN CAPITAL LETTER A to U+005A LATIN CAPITAL LETTER Z with
 * the corresponding characters in the range U+0061 LATIN SMALL LETTER A to
 * U+007A LATIN SMALL LETTER Z).
 * ===
 *
 * @todo When UTF-8 is allowed in HTTP headers, this function will need to change
 */
// 保留原头名，另建一份用于忽略大小写匹配的字符串。
std::string
lowercase_http_attr(const std::string& orig)
{
  std::string s;
  s.reserve(orig.size());
  std::ranges::transform(orig, std::back_inserter(s), [](char c) -> char {
    // 先转为无符号字节，避免将负的字符值传给字符转换函数。
    return tolower(static_cast<unsigned char>(c));
  });
  return s;
}


// 来源和请求头共享星号匹配，大小写处理由调用方决定。
static bool is_string_in_set(set<string>& s, string h) {
  // 全通配或精确命中时无需扫描其余模式。
  if ((s.find("*") != s.end()) || 
          (s.find(h) != s.end())) {
    return true;
  }
  /* The header can be Content-*-type, or Content-* */
  // 逐项尝试含星号的模式，某项失败后继续下一项。
  for(set<string>::iterator it = s.begin();
      it != s.end(); ++it) {
    size_t off;
    // 不含星号的精确项已在集合查找阶段排除。
    if ((off = (*it).find("*"))!=string::npos) {
      list<string> ssplit;
      unsigned flen = 0;
      
      // 将星号两侧非空片段依次用于前缀和后缀检查。
      get_str_list((*it), "* \t", ssplit);
      // 星号不在首位时必须先匹配固定前缀。
      if (off != 0) {
        // 缺少预期片段时放弃当前模式。
        if (ssplit.empty())
          continue;
        string sl = ssplit.front();
        flen = sl.length();
        dout(10) << "Finding " << sl << ", in " << h << ", at offset 0" << dendl;
        // 前缀只能从候选串的第一个字节开始。
        if (!boost::algorithm::starts_with(h,sl))
          continue;
        // 消费前缀后剩余片段才可能是后缀。
        ssplit.pop_front();
      }
      // 尾部星号不限制结尾，其他位置还需校验后缀。
      if (off != ((*it).length() - 1)) {
        // 没有可供比较的后缀时继续查找下一模式。
        if (ssplit.empty())
          continue;
        string sl = ssplit.front();
        dout(10) << "Finding " << sl << ", in " << h 
          << ", at offset not less than " << flen << dendl;
        // 只验证后缀长度与末尾内容，前后缀可重叠，例如 ab*bc 会匹配 abc。
        if (h.size() < sl.size() ||
	    h.compare((h.size() - sl.size()), sl.size(), sl) != 0)
          continue;
        ssplit.pop_front();
      }
      // 仍有多余片段时不接受该模式。
      if (!ssplit.empty())
        continue;
      // 当前模式所需的两端约束均已通过。
      return true;
    }
  }
  // 所有精确项和通配模式都未覆盖输入。
  return false;
}

// 普通响应只有在规则含独立星号且请求无授权头时才可回填星号。
bool RGWCORSRule::has_wildcard_origin() {
  if (allowed_origins.find("*") != allowed_origins.end())
    return true;

  return false;
}

// 来源保持原有大小写，不做主机名或路径归一化。
bool RGWCORSRule::is_origin_present(const char *o) {
  string origin = o;
  return is_string_in_set(allowed_origins, origin);
}

// 比较一个指定长度的请求头名，规则与输入都转成小写。
bool RGWCORSRule::is_header_allowed(const char *h, size_t len) {
  // 只复制当前头名的字节区间。
  string hdr(h, len);
  // 小写集合为空时按需构建，原集合为空时后续仍会走此分支。
  if(lowercase_allowed_hdrs.empty()) {
    set<string>::iterator iter;
    // 逐条转换原始模式并合并仅大小写不同的项。
    for (iter = allowed_hdrs.begin(); iter != allowed_hdrs.end(); ++iter) {
      lowercase_allowed_hdrs.insert(lowercase_http_attr(*iter));
    }
  }
  // 使用同一种转换处理输入后再匹配星号。
  return is_string_in_set(lowercase_allowed_hdrs, lowercase_http_attr(hdr));
}

// 将允许浏览器读取的响应头列表写入一个响应字段。
void RGWCORSRule::format_exp_headers(string& s) {
  // 先清除调用者留下的内容。
  s = "";
  for (const auto& header : exposable_hdrs) {
    // 仅在已有输出时添加分隔逗号。
    if (s.length() > 0)
      s.append(",");
    // these values are sent to clients in a 'Access-Control-Expose-Headers'
    // response header, so we escape '\n' to avoid header injection
    // 将换行替换为可见的转义文本后追加到结果。
    boost::replace_all_copy(std::back_inserter(s), header, "\n", "\\n");
  }
}

// 检查预检所声明的方法或普通请求的实际方法。
bool RGWCORSRule::matches_method(const char *req_meth)
{
  // 缺失或空方法即使遇到全允许规则也失败。
  if (!req_meth || !*req_meth) {
    dout(5) << "matches_method: req_meth is null or empty" << dendl;
    return false;
  }
  // 六位全开会直接接受任何非空方法，包括未识别的方法名。
  if (allowed_methods == RGW_CORS_ALL) {
    dout(10) << "matches_method: AllowedMethod * allows " << req_meth << dendl;
    return true;
  }
  // 其余规则先把输入解析成已知方法位的并集。
  const uint8_t flags = get_multi_cors_method_flags(req_meth);
  // 至少一位重合即可，传入多个方法时不要求全部被允许。
  return flags != 0 && (allowed_methods & flags);
}

// 验证预检列出的每个头名能否由本规则覆盖。
bool RGWCORSRule::matches_preflight_headers(const char *req_hdrs)
{
  // 未声明额外请求头时无需配置允许头。
  if (!req_hdrs || !*req_hdrs) {
    dout(20) << "matches_preflight_headers: no Access-Control-Request-Headers, "
             << "passing per CORS spec 6.2.4" << dendl;
    return true;
  }
  vector<string> hdrs;
  // 将请求字段拆成独立头名后逐个核对。
  get_str_vec(req_hdrs, hdrs);
  for (const auto& hdr : hdrs) {
    // 任一头名未获允许即淘汰整条规则。
    if (!is_header_allowed(hdr.c_str(), hdr.length())) {
      dout(5) << "Header " << hdr << " is not registered in this rule" << dendl;
      return false;
    }
  }
  // 所有声明的头名均通过才接受该列表。
  return true;
}

// 按来源、方法、请求头的顺序短路判断同一条规则。
bool RGWCORSRule::matches(const char *origin,
                          const char *req_meth,
                          const char *req_hdrs)
{
  // 在构造来源字符串前拒绝空指针和空值。
  if (!origin || !*origin) {
    return false;
  }
  // 先匹配来源，避免为不适用的规则构造小写头名缓存。
  return is_origin_present(origin)
      && matches_method(req_meth)
      && matches_preflight_headers(req_hdrs);
}

// 为普通响应和预检选择首条完整匹配的桶规则，命中不授予对象访问权限。
RGWCORSRule * RGWCORSConfiguration::match_rule(const char *origin,
                                               const char *req_meth,
                                               const char *req_hdrs)
{
  // 按配置次序查找，来源相同但方法不同的后续规则仍有机会命中。
  for (list<RGWCORSRule>::iterator it_r = rules.begin();
       it_r != rules.end(); ++it_r) {
    RGWCORSRule& r = (*it_r);
    // 返回配置内部的规则，供后续提取暴露头和缓存期。
    if (r.matches(origin, req_meth, req_hdrs)) {
      return &r;
    }
  }
  // 预检还可尝试全局规则，最终未命中时 S3 回包将未找到转为拒绝访问。
  return NULL;
}

// 只按来源挑选规则，不能据此判定预检通过。
RGWCORSRule * RGWCORSConfiguration::host_name_rule(const char *origin) {
  for(list<RGWCORSRule>::iterator it_r = rules.begin(); 
      it_r != rules.end(); ++it_r) {
    RGWCORSRule& r = (*it_r);
    // 首个来源命中即结束，不再筛选方法。
    if (r.is_origin_present(origin))
      return &r;
  }
  return NULL;
}

// 逐条清理指定来源，直到删掉一个空规则或扫描结束。
void RGWCORSConfiguration::erase_host_name_rule(string& origin) {
  bool rule_empty;
  unsigned loop = 0;
  /*Erase the host name from that rule*/
  dout(10) << "Num of rules : " << rules.size() << dendl;
  // 同一来源可能出现在多条仍有其他来源的规则中。
  for(list<RGWCORSRule>::iterator it_r = rules.begin(); 
      it_r != rules.end(); ++it_r, loop++) {
    RGWCORSRule& r = (*it_r);
    // 每轮由当前规则重新给出是否删空的结果。
    r.erase_origin_if_present(origin, &rule_empty);
    dout(10) << "Origin:" << origin << ", rule num:" 
      << loop << ", emptying now:" << rule_empty << dendl;
    // 擦除当前节点后立即退出，后续规则不会再被修改。
    if (rule_empty) {
      rules.erase(it_r);
      break;
    }
  }
}

void RGWCORSConfiguration::dump() {
  unsigned loop = 1;
  unsigned num_rules = rules.size();
  dout(10) << "Number of rules: " << num_rules << dendl;
  for(list<RGWCORSRule>::iterator it = rules.begin();
      it!= rules.end(); ++it, loop++) {
    dout(10) << " <<<<<<< Rule " << loop << " >>>>>>> " << dendl;
    (*it).dump_origins();
  }
}
