// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Yehuda Sadeh <yehuda@redhat.com>
 * Copyright (C) 2015 Robin H. Johnson <robin.johnson@dreamhost.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "common/debug.h"

#include "common/ceph_json.h"
#include "common/Formatter.h"

#include "acconfig.h"

#include <errno.h>
#include <string>
#include <list>
#include "include/types.h"
#include "rgw_website.h"
#include "rgw_common.h"
#include "rgw_xml.h"

using namespace std;

// 判断对象键是否以规则指定的字节序列开头。
bool RGWBWRoutingRuleCondition::check_key_condition(const string& key) {
  // 先排除较短的键，零长度前缀自然匹配所有键。
  return (key.size() >= key_prefix_equals.size() &&
          key.compare(0, key_prefix_equals.size(), key_prefix_equals) == 0);
}


// 用请求提供的缺省值和已选规则拼出跳转地址。
void RGWBWRoutingRule::apply_rule(const string& default_protocol, const string& default_hostname,
                                           const string& key, string *new_url, int *redirect_code)
{
  RGWRedirectInfo& redirect = redirect_info.redirect;

  // 协议和主机分别回退，允许规则只覆盖其中一项。
  string protocol = (!redirect.protocol.empty() ? redirect.protocol : default_protocol);
  string hostname = (!redirect.hostname.empty() ? redirect.hostname : default_hostname);

  // 从站点根路径开始构造输出，覆盖先前地址。
  *new_url = protocol + "://" + hostname + "/";

  // 非空前缀替换优先于整键替换。
  if (!redirect_info.replace_key_prefix_with.empty()) {
    *new_url += redirect_info.replace_key_prefix_with;
    // 仅在传入键长于匹配前缀时拼接余下部分。
    if (key.size() > condition.key_prefix_equals.size()) {
      *new_url += key.substr(condition.key_prefix_equals.size());
    }
  // 整键替换不保留原路径尾部。
  } else if (!redirect_info.replace_key_with.empty()) {
    *new_url += redirect_info.replace_key_with;
  } else {
    // 未指定改写时保留调用方传来的键。
    *new_url += key;
  }

  // 零值不覆盖调用方已有状态码。
  if(redirect.http_redirect_code > 0) 
	  *redirect_code = redirect.http_redirect_code;
}

// 正常重定向与错误处理共用这个双条件查找。
bool RGWBWRoutingRules::check_key_and_error_code_condition(const string &key, int error_code, RGWBWRoutingRule **rule)
{
  // 依配置顺序扫描，首个命中项终止查找。
  for (list<RGWBWRoutingRule>::iterator iter = rules.begin(); iter != rules.end(); ++iter) {
    // 同一条规则必须同时匹配前缀和状态，零也参与精确比较。
    if (iter->check_key_condition(key) && iter->check_error_code_condition(error_code)) {
      // 借出列表节点给调用者，列表仍持有规则。
      *rule = &(*iter);
      return true;
    }
  }
  // 没有匹配项时调用者不能读取输出指针。
  return false;
}

// 只考察对象键时按顺序查找首个前缀匹配项。
bool RGWBWRoutingRules::check_key_condition(const string& key, RGWBWRoutingRule **rule)
{
  for (list<RGWBWRoutingRule>::iterator iter = rules.begin(); iter != rules.end(); ++iter) {
    // 此入口不会排除带错误码条件的规则。
    if (iter->check_key_condition(key)) {
      *rule = &(*iter);
      return true;
    }
  }
  // 查找失败时保持原输出不变。
  return false;
}

// 按 HTTP 错误码单独检索规则。
bool RGWBWRoutingRules::check_error_code_condition(const int http_error_code, RGWBWRoutingRule **rule)
{
  for (list<RGWBWRoutingRule>::iterator iter = rules.begin(); iter != rules.end(); ++iter) {
    // 命中即返回该节点，不再检查键前缀。
    if (iter->check_error_code_condition(http_error_code)) {
      *rule = &(*iter);
      return true;
    }
  }
  // 全部状态都不匹配时不提供规则。
  return false;
}

// 在全桶跳转与条件跳转之间选择，并向调用方交付规则副本。
bool RGWBucketWebsiteConf::should_redirect(const string& key, const int http_error_code, RGWBWRoutingRule *redirect)
{
  RGWBWRoutingRule *rule;
  // 目标主机非空就跳过规则列表，包括错误处理路径。
  if(!redirect_all.hostname.empty()) {
	RGWBWRoutingRule redirect_all_rule;
	// 先复制当前目标，副本中的状态码取自赋值前的配置。
	redirect_all_rule.redirect_info.redirect = redirect_all;
	// 写入的是桶配置，随后返回的副本不会因此变成 301。
	redirect_all.http_redirect_code = 301;
	*redirect = redirect_all_rule;
	return true;
  // 普通请求以有效键和零匹配，错误路径以原键和映射后的状态匹配。
  } else if (!routing_rules.check_key_and_error_code_condition(key, http_error_code, &rule)) {
    return false;
  }

  // 复制命中节点，使结果脱离规则列表的寿命。
  *redirect = *rule;

  return true;
}

// 网站处理器在替换请求对象前先计算实际访问的键。
bool RGWBucketWebsiteConf::get_effective_key(const string& key, string *effective_key, bool is_file) const
{
  // 缺少后缀时不写输出，调用方会将失败转为参数错误。
  if (index_doc_suffix.empty()) {
    return false;
  }

  // 桶根直接指向索引对象。
  if (key.empty()) {
    *effective_key = index_doc_suffix;
  // 已带尾斜线时只补索引名。
  } else if (key[key.size() - 1] == '/') {
    *effective_key = key + index_doc_suffix;
  // 无尾斜线且未判作文件时补齐路径分隔符。
  } else if (! is_file) {
    *effective_key = key + "/" + index_doc_suffix; 
  } else {
    // 普通文件沿用请求键。
    *effective_key = key;
  }

  return true;
}

// 以整数形式输出目标状态码，和协议、主机同级。
void RGWRedirectInfo::dump(Formatter *f) const
{
  encode_json("protocol", protocol, f);
  encode_json("hostname", hostname, f);
  encode_json("http_redirect_code", (int)http_redirect_code, f);
}

// 读取地址字段后经整型中间值恢复跳转码。
void RGWRedirectInfo::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("protocol", protocol, obj);
  JSONDecoder::decode_json("hostname", hostname, obj);
  int code;
  JSONDecoder::decode_json("http_redirect_code", code, obj);
  // 此处直接赋给窄字段，不经过网站请求的 XML 范围检查。
  http_redirect_code = code;
}

// 保留嵌套目标以及两种改写文本。
void RGWBWRedirectInfo::dump(Formatter *f) const
{
  encode_json("redirect", redirect, f);
  encode_json("replace_key_prefix_with", replace_key_prefix_with, f);
  encode_json("replace_key_with", replace_key_with, f);
}

// 独立读取目标与替换字段，应用时由前缀替换优先。
void RGWBWRedirectInfo::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("redirect", redirect, obj);
  JSONDecoder::decode_json("replace_key_prefix_with", replace_key_prefix_with, obj);
  JSONDecoder::decode_json("replace_key_with", replace_key_with, obj);
}

// 将触发跳转的条件与实际返回的跳转码分开表示。
void RGWBWRoutingRuleCondition::dump(Formatter *f) const
{
  encode_json("key_prefix_equals", key_prefix_equals, f);
  encode_json("http_error_code_returned_equals", (int)http_error_code_returned_equals, f);
}

// 从配置恢复前缀和需要匹配的 HTTP 错误码。
void RGWBWRoutingRuleCondition::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("key_prefix_equals", key_prefix_equals, obj);
  int code;
  JSONDecoder::decode_json("http_error_code_returned_equals", code, obj);
  http_error_code_returned_equals = code;
}

// 导出一对条件和对应动作。
void RGWBWRoutingRule::dump(Formatter *f) const
{
  encode_json("condition", condition, f);
  encode_json("redirect_info", redirect_info, f);
}

// 按两个子对象恢复一条完整规则。
void RGWBWRoutingRule::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("condition", condition, obj);
  JSONDecoder::decode_json("redirect_info", redirect_info, obj);
}

// 输出列表顺序决定重新加载后的匹配顺序。
void RGWBWRoutingRules::dump(Formatter *f) const
{
  encode_json("rules", rules, f);
}

// 将规则数组解码到有序列表。
void RGWBWRoutingRules::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("rules", rules, obj);
}

// 按全桶主机是否存在选择配置的输出形式。
void RGWBucketWebsiteConf::dump(Formatter *f) const
{
  // 全桶模式只输出跳转目标。
  if (!redirect_all.hostname.empty()) {
    encode_json("redirect_all", redirect_all, f);
  } else {
    // 其余模式输出索引、错误对象和规则列表。
    encode_json("index_doc_suffix", index_doc_suffix, f);
    encode_json("error_doc", error_doc, f);
    encode_json("routing_rules", routing_rules, f);
  }
}

// 从独立字段恢复配置，运行时再决定全桶目标的优先级。
void RGWBucketWebsiteConf::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("redirect_all", redirect_all, obj);
  JSONDecoder::decode_json("index_doc_suffix", index_doc_suffix, obj);
  JSONDecoder::decode_json("error_doc", error_doc, obj);
  JSONDecoder::decode_json("routing_rules", routing_rules, obj);
}

// 网站响应省略未设置的跳转参数。
void RGWBWRedirectInfo::dump_xml(Formatter *f) const
{
  // 协议为空时无需写出请求默认协议。
  if (!redirect.protocol.empty()) {
    encode_xml("Protocol", redirect.protocol, f);
  }
  // 只有覆盖请求主机时才输出目标主机。
  if (!redirect.hostname.empty()) {
    encode_xml("HostName", redirect.hostname, f);
  }
  // 跳过表示未指定的零状态码。
  if (redirect.http_redirect_code > 0) {
    encode_xml("HttpRedirectCode", (int)redirect.http_redirect_code, f);
  }
  // 前缀与整键按各自是否非空输出。
  if (!replace_key_prefix_with.empty()) {
    encode_xml("ReplaceKeyPrefixWith", replace_key_prefix_with, f);
  }
  if (!replace_key_with.empty()) {
    encode_xml("ReplaceKeyWith", replace_key_with, f);
  }
}

#define WEBSITE_HTTP_REDIRECT_CODE_MIN      300
#define WEBSITE_HTTP_REDIRECT_CODE_MAX      400
// 在接收网站规则时检查动作参数。
void RGWBWRedirectInfo::decode_xml(XMLObj *obj) {
  RGWXMLDecoder::decode_xml("Protocol", redirect.protocol, obj);
  RGWXMLDecoder::decode_xml("HostName", redirect.hostname, obj);
  int code = 0;
  // 单独记住元素是否出现，区分省略与显式填零。
  bool has_http_redirect_code = RGWXMLDecoder::decode_xml("HttpRedirectCode", code, obj);
  // 显式跳转码只接受 301 到 399，越界抛出配置解码错误。
  if (has_http_redirect_code &&
      !(code > WEBSITE_HTTP_REDIRECT_CODE_MIN &&
        code < WEBSITE_HTTP_REDIRECT_CODE_MAX)) {
    throw RGWXMLDecoder::err("The provided HTTP redirect code is not valid. Valid codes are 3XX except 300.");
  }
  // 省略时保留零，让应用规则的调用者决定响应码。
  redirect.http_redirect_code = code;
  // 分别记录两种元素是否出现，即使内容为空也参与互斥检查。
  bool has_replace_key_prefix_with = RGWXMLDecoder::decode_xml("ReplaceKeyPrefixWith", replace_key_prefix_with, obj);
  bool has_replace_key_with = RGWXMLDecoder::decode_xml("ReplaceKeyWith", replace_key_with, obj);
  // 同时声明两种改写方式会拒绝本条配置。
  if (has_replace_key_prefix_with && has_replace_key_with) {
    throw RGWXMLDecoder::err("You can only define ReplaceKeyPrefix or ReplaceKey but not both.");
  }
}

// 仅将指定的匹配限制写入条件节点。
void RGWBWRoutingRuleCondition::dump_xml(Formatter *f) const
{
  // 空前缀无需在响应中显式表示。
  if (!key_prefix_equals.empty()) {
    encode_xml("KeyPrefixEquals", key_prefix_equals, f);
  }
  // 零表示正常匹配阶段，省去错误码元素。
  if (http_error_code_returned_equals > 0) {
    encode_xml("HttpErrorCodeReturnedEquals", (int)http_error_code_returned_equals, f);
  }
}

#define WEBSITE_HTTP_ERROR_CODE_RETURNED_EQUALS_MIN      400
#define WEBSITE_HTTP_ERROR_CODE_RETURNED_EQUALS_MAX      600
// 解码触发条件，错误码的取值范围与跳转动作不同。
void RGWBWRoutingRuleCondition::decode_xml(XMLObj *obj) {
  RGWXMLDecoder::decode_xml("KeyPrefixEquals", key_prefix_equals, obj);
  int code = 0;
  bool has_http_error_code_returned_equals = RGWXMLDecoder::decode_xml("HttpErrorCodeReturnedEquals", code, obj);
  // 指定时只允许 400 到 599，其他值中止解码。
  if (has_http_error_code_returned_equals &&
      !(code >= WEBSITE_HTTP_ERROR_CODE_RETURNED_EQUALS_MIN &&
        code < WEBSITE_HTTP_ERROR_CODE_RETURNED_EQUALS_MAX)) {
    throw RGWXMLDecoder::err("The provided HTTP redirect code is not valid. Valid codes are 4XX or 5XX.");
  }
  // 缺省零用于网站处理器首次匹配。
  http_error_code_returned_equals = code;
}

// 同一规则节点中先写条件再写跳转动作。
void RGWBWRoutingRule::dump_xml(Formatter *f) const
{
  encode_xml("Condition", condition, f);
  encode_xml("Redirect", redirect_info, f);
}

// 分别解码条件和动作，子节点校验错误向上传递。
void RGWBWRoutingRule::decode_xml(XMLObj *obj) {
  RGWXMLDecoder::decode_xml("Condition", condition, obj);
  RGWXMLDecoder::decode_xml("Redirect", redirect_info, obj);
}

// 用协议固定的集合名和子项名序列化列表。
static void encode_xml(const char *name, const std::list<RGWBWRoutingRule>& l, ceph::Formatter *f)
{
  do_encode_xml("RoutingRules", l, "RoutingRule", f);
}

// 按已配置的节点生成网站配置响应。
void RGWBucketWebsiteConf::dump_xml(Formatter *f) const
{
  // 全桶跳转至少包含目标主机。
  if (!redirect_all.hostname.empty()) {
    f->open_object_section("RedirectAllRequestsTo");
    encode_xml("HostName", redirect_all.hostname, f);
    // 可选协议缺省时由请求决定。
    if (!redirect_all.protocol.empty()) {
      encode_xml("Protocol", redirect_all.protocol, f);
    }
    f->close_section();
  }
  // 索引后缀非空才生成索引节点。
  if (!index_doc_suffix.empty()) {
    f->open_object_section("IndexDocument");
    encode_xml("Suffix", index_doc_suffix, f);
    f->close_section();
  }
  // 错误文档以对象键表示。
  if (!error_doc.empty()) {
    f->open_object_section("ErrorDocument");
    encode_xml("Key", error_doc, f);
    f->close_section();
  }
  // 空列表不生成规则容器。
  if (!routing_rules.rules.empty()) {
    encode_xml("RoutingRules", routing_rules.rules, f);
  }
}

// 从集合中按顺序解码每个规则子节点。
void decode_xml_obj(list<RGWBWRoutingRule>& l, XMLObj *obj)
{
  do_decode_xml_obj(l, "RoutingRule", obj);
}

// 解析网站配置时优先识别全桶跳转节点。
void RGWBucketWebsiteConf::decode_xml(XMLObj *obj) {
  XMLObj *o = obj->find_first("RedirectAllRequestsTo");
  // 进入全桶分支后不再读取索引、错误页或规则。
  if (o) {
    is_redirect_all = true;
    // 全桶模式必须提供主机，协议可以省略。
    RGWXMLDecoder::decode_xml("HostName", redirect_all.hostname, o, true);
    RGWXMLDecoder::decode_xml("Protocol", redirect_all.protocol, o);
  } else {
    o = obj->find_first("IndexDocument");
    // 索引节点存在性单独保留，供上层校验后缀。
    if (o) {
      is_set_index_doc = true;
      RGWXMLDecoder::decode_xml("Suffix", index_doc_suffix, o);
    }
    o = obj->find_first("ErrorDocument");
    // 错误文档可独立指定目标键。
    if (o) {
      RGWXMLDecoder::decode_xml("Key", error_doc, o);
    }
    // 将嵌套规则读入保持优先级的列表。
    RGWXMLDecoder::decode_xml("RoutingRules", routing_rules.rules, obj);
  }
}
