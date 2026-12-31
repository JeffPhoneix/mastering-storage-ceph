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

#pragma once

#include <list>
#include <string>

#include "common/ceph_json.h"

#include "rgw_xml.h"

// 全桶跳转和单条规则共用的目标地址参数。
struct RGWRedirectInfo
{
  // 留空时沿用请求协议。
  std::string protocol;
  // 单条规则可沿用请求主机，全桶模式用非空主机表明启用。
  std::string hostname;
  // 零表示应用规则时不覆盖调用方的响应码。
  uint16_t http_redirect_code = 0;

  // 以第一版布局保存协议、主机和跳转码。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(protocol, bl);
    encode(hostname, bl);
    encode(http_redirect_code, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序恢复地址与响应参数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(protocol, bl);
    decode(hostname, bl);
    decode(http_redirect_code, bl);
    DECODE_FINISH(bl);
  }

  // 输出供配置交换的三个目标字段。
  void dump(Formatter *f) const;
  // 从配置对象恢复目标信息。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWRedirectInfo)


// 在跳转目标之外描述如何改写对象键。
struct RGWBWRedirectInfo
{
  // 目标站点和可选响应码由这一层提供。
  RGWRedirectInfo redirect;
  // 只替换条件匹配的前缀，保留剩余路径。
  std::string replace_key_prefix_with;
  // 用指定值覆盖完整键，提交 XML 时与前缀替换互斥。
  std::string replace_key_with;

  // 持久化目标及两种替换文本。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(redirect, bl);
    encode(replace_key_prefix_with, bl);
    encode(replace_key_with, bl);
    ENCODE_FINISH(bl);
  }
  // 先还原站点，再还原路径改写参数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(redirect, bl);
    decode(replace_key_prefix_with, bl);
    decode(replace_key_with, bl);
    DECODE_FINISH(bl);
  }

  // 按嵌套结构输出跳转配置。
  void dump(Formatter *f) const;
  // 输出协议规定的非空跳转元素。
  void dump_xml(Formatter *f) const;
  // 从嵌套目标和两个独立字段读回配置。
  void decode_json(JSONObj *obj);
  // 校验显式跳转码与替换元素的互斥关系。
  void decode_xml(XMLObj *obj);
};
WRITE_CLASS_ENCODER(RGWBWRedirectInfo)

// 单条规则的匹配条件，输入为对象键和 HTTP 状态。
struct RGWBWRoutingRuleCondition
{
  // 空前缀可匹配任意长度的键。
  std::string key_prefix_equals;
  // 零与正常重定向检查传入的零匹配，不通配错误码。
  uint16_t http_error_code_returned_equals = 0;

  // 一起保存前缀和触发错误码。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key_prefix_equals, bl);
    encode(http_error_code_returned_equals, bl);
    ENCODE_FINISH(bl);
  }
  // 按第一版字段次序恢复两个判据。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key_prefix_equals, bl);
    decode(http_error_code_returned_equals, bl);
    DECODE_FINISH(bl);
  }

  // 将触发码按整数写入配置。
  void dump(Formatter *f) const;
  // 仅输出实际指定的条件。
  void dump_xml(Formatter *f) const;
  // 从配置读取键前缀与触发码。
  void decode_json(JSONObj *obj);
  // 验证显式错误码属于客户端或服务端错误范围。
  void decode_xml(XMLObj *obj);

  // 从键首按字节比较，不在路径中间查找。
  bool check_key_condition(const std::string& key);
  // 将传入值转为十六位后精确比较。
  bool check_error_code_condition(const int error_code) {
    return (uint16_t)error_code == http_error_code_returned_equals;
  }
};
WRITE_CLASS_ENCODER(RGWBWRoutingRuleCondition)

// 把匹配条件与命中后的跳转动作配对。
struct RGWBWRoutingRule
{
  // 决定本条规则能否被选中。
  RGWBWRoutingRuleCondition condition;
  // 选中后用于构造目标地址。
  RGWBWRedirectInfo redirect_info;

  // 固定按条件在前、动作在后的顺序存储。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(condition, bl);
    encode(redirect_info, bl);
    ENCODE_FINISH(bl);
  }
  // 在同一条记录中恢复条件和动作。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(condition, bl);
    decode(redirect_info, bl);
    DECODE_FINISH(bl);
  }

  // 输出成对的匹配与跳转配置。
  void dump(Formatter *f) const;
  // 对应网站规则的两个子元素。
  void dump_xml(Formatter *f) const;
  // 从嵌套配置恢复同一条规则。
  void decode_json(JSONObj *obj);
  // 将两个子元素交给各自的解码器。
  void decode_xml(XMLObj *obj);

  // 只检查前缀，尚未考虑错误状态。
  bool check_key_condition(const std::string& key) {
    return condition.check_key_condition(key);
  }
  // 只检查状态，组合匹配还需同一条规则通过前缀判断。
  bool check_error_code_condition(int error_code) {
    return condition.check_error_code_condition(error_code);
  }

  // 依据请求默认地址和传入键生成跳转地址，仅非零配置覆盖响应码。
  void apply_rule(const std::string& default_protocol,
                  const std::string& default_hostname,
                  const std::string& key,
                  std::string *redirect,
                  int *redirect_code);
};
WRITE_CLASS_ENCODER(RGWBWRoutingRule)

// 有序规则集合以首个命中项决定结果。
struct RGWBWRoutingRules
{
  // 保留配置顺序，较长前缀不会自动优先。
  std::list<RGWBWRoutingRule> rules;

  // 按列表顺序写出所有规则。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rules, bl);
    ENCODE_FINISH(bl);
  }
  // 按存储次序恢复匹配优先级。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(rules, bl);
    DECODE_FINISH(bl);
  }

  // 用规则列表字段封装配置。
  void dump(Formatter *f) const;
  // 声明规则集合的协议输出接口。
  void dump_xml(Formatter *f) const;
  // 读回有序规则列表。
  void decode_json(JSONObj *obj);

  // 只按键查找，成功时借出列表节点地址。
  bool check_key_condition(const std::string& key, RGWBWRoutingRule **rule);
  // 仅按触发码查找，未命中时不写输出。
  bool check_error_code_condition(int error_code, RGWBWRoutingRule **rule);
  // 网站分派要求两个条件在同一节点同时成立。
  bool check_key_and_error_code_condition(const std::string& key,
                                          const int error_code,
                                          RGWBWRoutingRule **rule);
};
WRITE_CLASS_ENCODER(RGWBWRoutingRules)

// 桶级网站配置同时保存索引、错误页和跳转策略。
struct RGWBucketWebsiteConf
{
  // 非空目标主机使全桶跳转优先于逐条匹配。
  RGWRedirectInfo redirect_all;
  // 目录键后追加的索引对象名。
  std::string index_doc_suffix;
  // 错误规则未命中时可读出的替代对象键。
  std::string error_doc;
  // 标识模拟子目录所用的标记类型。
  std::string subdir_marker;
  // 目录列表样式对象的配置值。
  std::string listing_css_doc;
  // 默认关闭目录列举。
  bool listing_enabled;
  // 记录输入中是否出现全桶跳转节点，不随二进制布局写入。
  bool is_redirect_all;
  // 区分未提供索引节点和节点存在但后缀为空。
  bool is_set_index_doc;
  // 全桶目标为空时按此顺序尝试条件规则。
  RGWBWRoutingRules routing_rules;

  // 新配置从未指定跳转和索引的状态开始。
  RGWBucketWebsiteConf()
    : listing_enabled(false) {
    is_redirect_all = false;
    is_set_index_doc = false;
  }

  // 第二版保留第一版字段顺序，并在尾部追加目录配置。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(index_doc_suffix, bl);
    encode(error_doc, bl);
    encode(routing_rules, bl);
    encode(redirect_all, bl);
    encode(subdir_marker, bl);
    encode(listing_css_doc, bl);
    encode(listing_enabled, bl);
    ENCODE_FINISH(bl);
  }
  // 先读取各版本共享的索引、错误页和跳转配置。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(index_doc_suffix, bl);
    decode(error_doc, bl);
    decode(routing_rules, bl);
    decode(redirect_all, bl);
    // 旧版数据没有这三个字段，不能继续从后面的记录取值。
    if (struct_v >= 2) {
      decode(subdir_marker, bl);
      decode(listing_css_doc, bl);
      decode(listing_enabled, bl);
    }
    DECODE_FINISH(bl);
  }

  // 按是否配置全桶目标选择输出内容。
  void dump(Formatter *f) const;
  // 解析网站配置的各个命名字段。
  void decode_json(JSONObj *obj);
  // 从网站请求正文提取全桶目标或索引及规则。
  void decode_xml(XMLObj *obj);
  // 将已设置的配置写入网站查询响应。
  void dump_xml(Formatter *f) const;

  // 命中时复制出规则，正常请求传零，错误处理传映射后的状态。
  bool should_redirect(const std::string& key,
                       const int http_error_code,
                       RGWBWRoutingRule *redirect);

  // 无索引后缀时返回假，否则按文件标志及尾斜线计算目标键。
  bool get_effective_key(const std::string& key,
                         std::string *effective_key, bool is_file) const;

  // 返回配置内的索引后缀引用。
  const std::string& get_index_doc() const {
    return index_doc_suffix;
  }

  // 此空值判断只覆盖索引、错误页和列表配置，不检查跳转规则。
  bool is_empty() const {
    return index_doc_suffix.empty() &&
           error_doc.empty() &&
           subdir_marker.empty() &&
           listing_css_doc.empty() &&
           ! listing_enabled;
  }
};
WRITE_CLASS_ENCODER(RGWBucketWebsiteConf)
