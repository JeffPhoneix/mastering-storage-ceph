// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <boost/container/flat_map.hpp>

#include "include/types.h"

class XMLObj;

// 同一个对象键可同时受前缀、后缀和完整正则约束。
struct rgw_s3_key_filter {
  // 三个规则字符串逐项相同才视为同一配置。
  bool operator==(const rgw_s3_key_filter& rhs) const = default;
  // 非空时要求对象名从该字节串开始。
  std::string prefix_rule;
  // 非空时要求对象名以该字节串结束。
  std::string suffix_rule;
  // 非空时按完整键名匹配正则表达式。
  std::string regex_rule;

  // 任一规则非空就需要输出键过滤配置。
  bool has_content() const;

  // 将非空规则写成名称和值组成的数组。
  void dump(Formatter *f) const;
  // 从重复的规则元素读取配置，拒绝未知类型及同类型重复。
  bool decode_xml(XMLObj *obj);
  // 按前缀、后缀、正则的顺序输出已配置项。
  void dump_xml(Formatter *f) const;

  // 第一版二进制格式按固定顺序保存三个字符串。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
      // 空规则也占用字段，解码依赖相同次序。
      encode(prefix_rule, bl);
      encode(suffix_rule, bl);
      encode(regex_rule, bl);
    ENCODE_FINISH(bl);
  }

  // 从当前迭代位置恢复一组键名条件。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
      // 与编码顺序一致，保留缺省规则的空串。
      decode(prefix_rule, bl);
      decode(suffix_rule, bl);
      decode(regex_rule, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_s3_key_filter)

// 规则和元数据按键唯一，支持有序包含判断。
using KeyValueMap = boost::container::flat_map<std::string, std::string>;
// 对象标签可在同一个键下提供多个候选值。
using KeyMultiValueMap = std::multimap<std::string, std::string>;

// 元数据和标签复用同一种必需键值对集合。
struct rgw_s3_key_value_filter {
  // 每个规则键只保留一个期望值。
  KeyValueMap kv;

  // 集合非空时才需要在 XML 中生成对应分组。
  bool has_content() const;

  // 将条件集合写成规则数组。
  void dump(Formatter *f) const;
  // 重新读取规则前清空旧集合，重复键保留首次插入值。
  bool decode_xml(XMLObj *obj);
  // 每个键值对各生成一个规则节点。
  void dump_xml(Formatter *f) const;

  // 将整张有序表保存为第一版规则数据。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
      encode(kv, bl);
    ENCODE_FINISH(bl);
  }
  // 按相同版本恢复键到期望值的映射。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
      decode(kv, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_s3_key_value_filter)

// 聚合三组过滤规则，由调用路径决定组间如何组合。
struct rgw_s3_filter {
  // 对对象名施加字符串和正则限制。
  rgw_s3_key_filter key_filter;
  // 指定必须存在且值相同的元数据项。
  rgw_s3_key_value_filter metadata_filter;
  // 指定需要在对象标签中查到的键值对。
  rgw_s3_key_value_filter tag_filter;

  // 任何一组有配置都需要保留过滤器。
  bool has_content() const;

  // 分别输出三组命名条件。
  void dump(Formatter *f) const;
  // 各分组独立可选，内部解析错误向调用者传播。
  bool decode_xml(XMLObj *obj);
  // 跳过没有实际条件的 XML 分组。
  void dump_xml(Formatter *f) const;

  // 第二版在原有键名和元数据之后增加标签，最低兼容第一版。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
      // 保持旧字段次序以便按版本读取。
      encode(key_filter, bl);
      encode(metadata_filter, bl);
      encode(tag_filter, bl);
    ENCODE_FINISH(bl);
  }

  // 先读取两版共有的条件，再按格式版本判断标签是否存在。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
      decode(key_filter, bl);
      decode(metadata_filter, bl);
      // 第一版没有标签字段，不能继续消费后续字节。
      if (struct_v >= 2) {
        decode(tag_filter, bl);
      }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_s3_filter)

// 所有非空键名规则必须同时成立。
bool match(const rgw_s3_key_filter& filter, const std::string& key);

// 单值表要求完整包含规则中的每个键值对。
bool match(const rgw_s3_key_value_filter& filter, const KeyValueMap& kv);

// 多值表允许同一键下任一值满足该键的规则。
bool match(const rgw_s3_key_value_filter& filter, const KeyMultiValueMap& kv);

// 对象重载按组短路，空对象指针直接失败。
bool match(const rgw_s3_filter& filter, const rgw::sal::Object* obj);
