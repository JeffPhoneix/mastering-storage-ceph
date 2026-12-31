// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#include "include/str_map.h"
#include "include/str_list.h"

#include <boost/algorithm/string.hpp>

#include "json_spirit/json_spirit.h"

#include <sstream>

using namespace std;

// 优先把输入作为 JSON 对象合入参数表，仅解析位置错误可选择回退。
int get_json_str_map(
    const string &str,
    ostream &ss,
    str_map_t *str_map,
    bool fallback_to_plain)
{
  json_spirit::mValue json;
  try {
    // try json parsing first

    // 此入口使用 json_spirit，错误类型与公共 JSONDecoder 不同。
    json_spirit::read_or_throw(str, json);

    // 已读出合法值但根不是对象时直接返回参数错误，不再按纯文本解释。
    if (json.type() != json_spirit::obj_type) {
      ss << str << " must be a JSON object but is of type "
	 << json.type() << " instead";
      return -EINVAL;
    }

    // 取出对象后逐成员写入调用方现有映射。
    json_spirit::mObject o = json.get_obj();

    // 每轮提取一个字符串值，已写入的成员不会在后续失败时回滚。
    for (map<string, json_spirit::mValue>::iterator i = o.begin();
	 i != o.end();
	 ++i) {
      // 同名键被覆盖，非字符串值会抛出此处未捕获的运行时异常。
      (*str_map)[i->first] = i->second.get_str();
    }
  // 只捕获语法解析的位置异常，类型检查异常不走回退路径。
  } catch (json_spirit::Error_position &e) {
    // 调用方允许兼容格式时才重新扫描原文。
    if (fallback_to_plain) {
      // fallback to key=value format
      // 回退只按空格、制表和换行分项，逗号和分号仍是内容。
      get_str_map(str, str_map, "\t\n ");
    } else {
      // 禁止回退时将语法错误转换成负参数错误码。
      return -EINVAL;
    }
  }
  return 0;
}

// 去掉片段两端的指定空白，返回值仍借用原始存储。
static std::string_view trim(std::string_view str)
{
  static const char* whitespaces = "\t\n ";
  auto beg = str.find_first_not_of(whitespaces);
  // 全为空白时返回空视图，避免用无效下标计算长度。
  if (beg == str.npos) {
    return {};
  }
  // 最后一个非空白字节也要包含在切片中。
  auto end = str.find_last_not_of(whitespaces);
  return str.substr(beg, end - beg + 1);
}

// 把纯文本键值对插入现有映射，重键保留最先写入的值。
int get_str_map(
    const string &str,
    str_map_t* str_map,
    const char *delims)
{
  // 分项后仅用首个等号切分，值内其余等号保留。
  for_each_pair(str, delims, [str_map](std::string_view key,
				       std::string_view val) {
    // is the format 'K=V' or just 'K'?
    // 裸键和等号后无内容都走此分支，键名不再额外去空白。
    if (val.empty()) {
      str_map->emplace(std::string(key), "");
    } else {
      // 非空值分支才修剪键和值的两端，并复制到映射中。
      str_map->emplace(std::string(trim(key)), std::string(trim(val)));
    }
  });
  return 0;
}

// 构造新映射，调用方无需提供预先清空的输出参数。
str_map_t get_str_map(
  const string& str,
  const char* delim)
{
  str_map_t str_map;
  // 沿用原地插入规则，同名项只保留首项。
  get_str_map(str, &str_map, delim);
  return str_map;
}

// 按键读值，存在但值为空时用键名本身表示裸值。
string get_str_map_value(
    const str_map_t &str_map,
    const string &key,
    const string *def_val)
{
  auto p = str_map.find(key);

  // key exists in str_map
  // 只有缺键才会考虑默认值，空值也算命中。
  if (p != str_map.end()) {
    // but value is empty
    if (p->second.empty())
      return p->first;
    // and value is not empty
    return p->second;
  }

  // key DNE in str_map and def_val was specified
  // 默认值指针可以为空，此时缺键返回空串。
  if (def_val != nullptr)
    return *def_val;

  // key DNE in str_map, no def_val was specified
  return string();
}

// 先查主键，只有主键缺失才查询备用键。
string get_str_map_key(
    const str_map_t &str_map,
    const string &key,
    const string *fallback_key)
{
  auto p = str_map.find(key);
  // 主键显式配置为空串时也直接返回。
  if (p != str_map.end())
    return p->second;

  // 备用参数指向另一个键名，要在同一张表里再查一次。
  if (fallback_key != nullptr) {
    p = str_map.find(*fallback_key);
    if (p != str_map.end())
      return p->second;
  }
  // 两次均未命中时返回空串。
  return string();
}

// This function's only purpose is to check whether a given map has only
// ONE key with an empty value (which would mean that 'get_str_map()' read
// a map in the form of 'VALUE', without any KEY/VALUE pairs) and, in such
// event, to assign said 'VALUE' to a given 'def_key', such that we end up
// with a map of the form "m = { 'def_key' : 'VALUE' }" instead of the
// original "m = { 'VALUE' : '' }".
// 将单个裸配置规范化为默认键下的值。
int get_conf_str_map_helper(
    const string &str,
    ostringstream &oss,
    str_map_t* str_map,
    const string &default_key)
{
  // 在现有表上插入，后面的数量判断针对合并后的整张表。
  get_str_map(str, str_map);

  // 多项配置保留各自的键，只有单项才可能是简写。
  if (str_map->size() == 1) {
    auto p = str_map->begin();
    // 单项空值无法区分裸键和显式空赋值，两者都会改挂到默认键。
    if (p->second.empty()) {
      // 先复制键名，擦除后原迭代器即失效。
      string s = p->first;
      str_map->erase(s);
      (*str_map)[default_key] = s;
    }
  }
  return 0;
}

// 提取唯一配置项的内容，此重载不按传入的默认键筛选。
std::string get_value_via_strmap(
  const string& conf_string,
  std::string_view default_key)
{
  auto mp = get_str_map(conf_string);
  // 按去重后的映射计数，空表或多项都返回空串。
  if (mp.size() != 1) {
    return "";
  }

  // if the one-elem "map" is of the form { 'value' : '' }
  // replace it with { 'default_key' : 'value' }
  const auto& [k, v] = *(mp.begin());
  // 空值取键名，非空值直接返回内容。
  if (v.empty()) {
    return k;
  }
  return v;
}

// 从单项配置中按指定键和默认键选择结果。
std::string get_value_via_strmap(
  const string& conf_string,
  const string& key,
  std::string_view default_key)
{
  auto mp = get_str_map(conf_string);
  // 即使多个键中存在目标键，此入口也只接受单项映射。
  if (mp.size() != 1) {
    return std::string{};
  }

  // if the one-elem "map" is of the form { 'value' : '' }
  // replace it with { 'default_key' : 'value' }
  const auto& [k, v] = *(mp.begin());
  // 裸值直接适用于任意请求键。
  if (v.empty()) {
    return k;
  }
  // 精确命中返回键名本身，且优先于下面的默认键判断。
  if (k == key) {
    return k;
  }
  // 命中默认键时才取该项的非空值。
  if (k == default_key) {
    return v;
  }

  // 唯一键与两个候选都不匹配时返回空串。
  return string{};
}
