// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_pubsub.h"
#include "rgw_xml.h"
#include "rgw_s3_filter.h"
#include "common/errno.h"
#include "rgw_sal.h"
#include <regex>
#include <algorithm>

// 将已配置的键名条件写入同一规则数组。
void rgw_s3_key_filter::dump(Formatter *f) const {
  // 无条件时连数组容器也省略。
  if (!has_content()) {
    return;
  }
  f->open_array_section("FilterRules");
  // 前缀非空才输出对应名称和值。
  if (!prefix_rule.empty()) {
    f->open_object_section("");
    ::encode_json("Name", "prefix", f);
    ::encode_json("Value", prefix_rule, f);
    f->close_section();
  }
  // 后缀作为独立规则保留，可与前缀共存。
  if (!suffix_rule.empty()) {
    f->open_object_section("");
    ::encode_json("Name", "suffix", f);
    ::encode_json("Value", suffix_rule, f);
    f->close_section();
  }
  // 正则按原始字符串输出，匹配时再编译。
  if (!regex_rule.empty()) {
    f->open_object_section("");
    ::encode_json("Name", "regex", f);
    ::encode_json("Value", regex_rule, f);
    f->close_section();
  }
  f->close_section();
}

// 读取键名规则并保证每种类型至多出现一次。
bool rgw_s3_key_filter::decode_xml(XMLObj* obj) {
  // 只遍历当前节点下同名的规则元素。
  XMLObjIter iter = obj->find("FilterRule");
  XMLObj *o;

  // 名称和值都必须存在，缺项由解码器抛错。
  const auto throw_if_missing = true;
  // 用独立标记记录是否出现过，空值也会占用一次机会。
  auto prefix_not_set = true;
  auto suffix_not_set = true;
  auto regex_not_set = true;
  std::string name;

  // 每轮处理一个规则，未知名称和重复类型都会中断解析。
  while ((o = iter.get_next())) {
    // 先读名称才能决定值应存入哪个字段。
    RGWXMLDecoder::decode_xml("Name", name, o, throw_if_missing);
    // 首个前缀规则占用前缀槽位。
    if (name == "prefix" && prefix_not_set) {
      prefix_not_set = false;
      // 读取必需的前缀值。
      RGWXMLDecoder::decode_xml("Value", prefix_rule, o, throw_if_missing);
    // 后缀可与前缀同时出现，但不可重复。
    } else if (name == "suffix" && suffix_not_set) {
      suffix_not_set = false;
      RGWXMLDecoder::decode_xml("Value", suffix_rule, o, throw_if_missing);
    // 正则规则同样只接收一次，此处未校验表达式语法。
    } else if (name == "regex" && regex_not_set) {
      regex_not_set = false;
      RGWXMLDecoder::decode_xml("Value", regex_rule, o, throw_if_missing);
    } else {
      // 将有问题的名称随解析异常交还调用者。
      throw RGWXMLDecoder::err("invalid/duplicate S3Key filter rule name: '" + name + "'");
    }
  }
  return true;
}

// 按协议逐个生成非空键名规则的 XML 节点。
void rgw_s3_key_filter::dump_xml(Formatter *f) const {
  // 前缀值为空时省略这一节点。
  if (!prefix_rule.empty()) {
    f->open_object_section("FilterRule");
    ::encode_xml("Name", "prefix", f);
    ::encode_xml("Value", prefix_rule, f);
    f->close_section();
  }
  // 后缀单独输出，不依赖前缀是否配置。
  if (!suffix_rule.empty()) {
    f->open_object_section("FilterRule");
    ::encode_xml("Name", "suffix", f);
    ::encode_xml("Value", suffix_rule, f);
    f->close_section();
  }
  // 正则作为第三种规则写出原文。
  if (!regex_rule.empty()) {
    f->open_object_section("FilterRule");
    ::encode_xml("Name", "regex", f);
    ::encode_xml("Value", regex_rule, f);
    f->close_section();
  }
}

// 三个字符串全空才表示没有键名约束。
bool rgw_s3_key_filter::has_content() const {
  return !(prefix_rule.empty() && suffix_rule.empty() && regex_rule.empty());
}

// 将元数据或标签条件序列化为规则数组。
void rgw_s3_key_value_filter::dump(Formatter *f) const {
  // 没有键值对时不生成空数组。
  if (!has_content()) {
    return;
  }
  f->open_array_section("FilterRules");
  // 按键顺序为每个期望值生成一项。
  for (const auto& key_value : kv) {
    f->open_object_section("");
    ::encode_json("Name", key_value.first, f);
    ::encode_json("Value", key_value.second, f);
    f->close_section();
  }
  f->close_section();
}

// 从 XML 重建单值规则集合。
bool rgw_s3_key_value_filter::decode_xml(XMLObj* obj) {
  // 丢弃上一次解析留下的规则。
  kv.clear();
  // 限定在当前分组下查找规则节点。
  XMLObjIter iter = obj->find("FilterRule");
  XMLObj *o;

  const auto throw_if_missing = true;

  std::string key;
  std::string value;

  // 每轮要求同时解出名称和值。
  while ((o = iter.get_next())) {
    RGWXMLDecoder::decode_xml("Name", key, o, throw_if_missing);
    RGWXMLDecoder::decode_xml("Value", value, o, throw_if_missing);
    // 插入遇到同名键不会覆盖第一次读到的值。
    kv.emplace(key, value);
  }
  return true;
}

// 将每个条件还原为含名称和值的 XML 元素。
void rgw_s3_key_value_filter::dump_xml(Formatter *f) const {
  // 同一张表中的键按有序映射次序输出。
  for (const auto& key_value : kv) {
    f->open_object_section("FilterRule");
    ::encode_xml("Name", key_value.first, f);
    ::encode_xml("Value", key_value.second, f);
    f->close_section();
  }
}

// 只要存在键值对就算有配置，允许期望值为空串。
bool rgw_s3_key_value_filter::has_content() const {
  return !kv.empty();
}

// 用不同的分组名区分对象键、元数据和标签条件。
void rgw_s3_filter::dump(Formatter *f) const {
  encode_json("S3Key", key_filter, f);
  encode_json("S3Metadata", metadata_filter, f);
  encode_json("S3Tags", tag_filter, f);
}

// 解码三个可选分组，子规则错误由解码器向上传递。
bool rgw_s3_filter::decode_xml(XMLObj* obj) {
  // 键名组限制规则种类，另两组按任意键值对解码。
  RGWXMLDecoder::decode_xml("S3Key", key_filter, obj);
  RGWXMLDecoder::decode_xml("S3Metadata", metadata_filter, obj);
  RGWXMLDecoder::decode_xml("S3Tags", tag_filter, obj);
  return true;
}

// 只为含有效条件的分组生成 XML。
void rgw_s3_filter::dump_xml(Formatter *f) const {
  // 未指定键名约束时不生成键名节点。
  if (key_filter.has_content()) {
    ::encode_xml("S3Key", key_filter, f);
  }
  // 元数据条件独立于键名组输出。
  if (metadata_filter.has_content()) {
    ::encode_xml("S3Metadata", metadata_filter, f);
  }
  // 有标签规则时才追加标签节点。
  if (tag_filter.has_content()) {
    ::encode_xml("S3Tags", tag_filter, f);
  }
}

// 判断是否需要保留外层过滤器，不在此判定对象是否匹配。
bool rgw_s3_filter::has_content() const {
  return key_filter.has_content()  ||
         metadata_filter.has_content() ||
         tag_filter.has_content();
}

// 逐项短路检查键名，未设置的条件不限制匹配。
bool match(const rgw_s3_key_filter& filter, const std::string& key) {
  // 字符串长度和后续位置计算都以字节为单位。
  const auto key_size = key.size();
  const auto prefix_size = filter.prefix_rule.size();
  // 空前缀无需比较。
  if (prefix_size != 0) {
    // prefix rule exists
    // 先排除过长前缀，保证后续比较有足够字节。
    if (prefix_size > key_size) {
      // if prefix is longer than key, we fail
      return false;
    }
    // 从键起点逐字节比较，任一差异即拒绝。
    if (!std::equal(filter.prefix_rule.begin(), filter.prefix_rule.end(), key.begin())) {
      return false;
    }
  }
  const auto suffix_size = filter.suffix_rule.size();
  // 仅有后缀约束时也需要单独检查长度。
  if (suffix_size != 0) {
    // suffix rule exists
    // 长度不足时不能从末尾回退指定距离。
    if (suffix_size > key_size) {
      // if suffix is longer than key, we fail
      return false;
    }
    // 从末尾倒推比较起点，前后缀可以重叠。
    if (!std::equal(filter.suffix_rule.begin(), filter.suffix_rule.end(), (key.end() - suffix_size))) {
      return false;
    }
  }
  // 先通过字符串约束才需要编译正则。
  if (!filter.regex_rule.empty()) {
    // TODO add regex caching in the filter
    // 每次匹配都构造正则，当前函数不捕获无效表达式异常。
    const std::regex base_regex(filter.regex_rule);
    // 要求整个对象名匹配，局部命中不算通过。
    if (!std::regex_match(key, base_regex)) {
      return false;
    }
  }
  // 所有规则为空时也会到达这里。
  return true;
}

// 在两个按键排序的单值集合中检查规则是否为对象属性的子集。
bool match(const rgw_s3_key_value_filter& filter, const KeyValueMap& kv) {
  // all filter pairs must exist with the same value in the object's metadata/tags
  // object metadata/tags may include items not in the filter
  // 比较完整键值对，允许对象带有额外属性。
  return std::includes(kv.begin(), kv.end(), filter.kv.begin(), filter.kv.end());
}

// 多值标签逐键查找，避免依赖同键值之间的排序。
bool match(const rgw_s3_key_value_filter& filter, const KeyMultiValueMap& kv) {
  // all filter pairs must exist with the same value in the object's metadata/tags
  // object metadata/tags may include items not in the filter
  // 每一条规则都必须在对象标签中找到匹配项。
  for (auto& filter : filter.kv) {
    // 仅在当前键对应的候选范围内查值。
    auto result = kv.equal_range(filter.first);
    // 命中任一值即可继续验证下一条规则。
    if (std::any_of(result.first, result.second, [&filter](const std::pair<std::string, std::string>& p) { return p.second == filter.second;}))
      continue;
    else
      // 键不存在或同键值均不符都会使整组失败。
      return false;
  }
  return true;
}

// 此对象重载按组取或，通知路径逐组检查时使用的是其他重载。
bool match(const rgw_s3_filter& s3_filter, const rgw::sal::Object* obj) {
  // 缺少对象时连空条件也不接受。
  if (obj == nullptr) {
    return false;
  }

  // 空键名规则也会命中并立即返回，后续属性组不会执行。
  if (match(s3_filter.key_filter, obj->get_name())) {
    return true;
  }

  // 键名未命中才访问对象已有的属性快照。
  const auto &attrs = obj->get_attrs();
  // 只为非空元数据条件构造待匹配表。
  if (!s3_filter.metadata_filter.kv.empty()) {
    KeyValueMap attrs_map;
    // 从全部属性中挑出用户元数据。
    for (auto& attr : attrs) {
      // 内部系统属性不参与这组比较。
      if (boost::algorithm::starts_with(attr.first, RGW_ATTR_META_PREFIX)) {
        std::string_view key(attr.first);
        // 仅移除网关内部前缀，保留元数据名称的协议部分。
        key.remove_prefix(sizeof(RGW_ATTR_PREFIX)-1);
        // we want to pass a null terminated version
        // of the bufferlist, hence "to_str().c_str()"
        // 按以零结尾的字符串取值后复制进单值表。
        attrs_map.emplace(key, attr.second.to_str().c_str());
      }
    }
    // 元数据整组命中即可返回，不再要求标签命中。
    if (match(s3_filter.metadata_filter, attrs_map)) {
      return true;
    }
  }

  // 前两组均未命中且有标签条件时才查标签。
  if (!s3_filter.tag_filter.kv.empty()) {
    // tag filter exists
    // try to fetch tags from the attributes
    KeyMultiValueMap tags;
    // 在现有属性中定位二进制标签集。
    const auto attr_iter = attrs.find(RGW_ATTR_TAGS);
    // 缺少属性时保留空候选集合。
    if (attr_iter != attrs.end()) {
      auto bliter = attr_iter->second.cbegin();
      RGWObjTags obj_tags;
      try {
        // 将存储格式恢复为可按键查找的标签。
        ::decode(obj_tags, bliter);
      // 标签损坏时此重载直接判为不匹配。
      } catch (buffer::error &) {
        // not able to decode tags
        return false;
      }
      // 将解码出的多值表交给标签匹配逻辑。
      tags = std::move(obj_tags.get_tags());
    }
    // 每个要求的标签都找到对应值时命中。
    if (match(s3_filter.tag_filter, tags)) {
      return true;
    }
  }

  // 所有候选组都未命中。
  return false;
}
