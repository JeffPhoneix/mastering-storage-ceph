// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 International Business Machines Corp.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#include "common/ceph_json.h"
#include "include/utime.h"

#include <include/types.h>

#include <boost/tokenizer.hpp>
#include <boost/lexical_cast.hpp>
#include <boost/algorithm/string.hpp>

#include <memory>
#include <string>
#include <fstream>
#include <exception>

using std::ifstream;
using std::ostream;

using std::begin;
using std::end;

using std::pair;
using std::vector;

using std::string;
using std::string_view;

using ceph::bufferlist;
using ceph::Formatter;

// 把时间字段换成纪元起算的纳秒数，空结果由各目标类型转成解码异常。
std::optional<ceph::timespan> ceph_json::detail::decode_time(JSONObj* obj)
{
  // 每秒十亿纳秒，放大时受无符号计数上限约束。
  constexpr uint64_t billion = 1'000'000'000;
  constexpr auto max = std::numeric_limits<ceph::rep>::max();

  // 引号标志来自节点类型，字符串沿用日期解析规则。
  if (obj->get_data_val().quoted) {
    uint64_t epoch;
    uint64_t nsec;
    // 先为秒内余数留空间，再检查整秒乘法，避免先乘后溢出。
    if (utime_t::parse_date(obj->get_data(), &epoch, &nsec) != 0 || nsec >= billion ||
        epoch > (max - nsec) / billion) {
      return std::nullopt;
    }

    // 整秒和纳秒余数都合法后才合并。
    return ceph::timespan{epoch * billion + nsec};
  }

  // 这里读取节点重新序列化的文本，数字写法可能已改变。
  const auto& text = obj->get_data();
  // 能完整读成无符号整秒时跳过小数和指数处理。
  if (const auto seconds = ceph::parse<uint64_t>(text); seconds) {
    // 秒数可表示仍不代表换算后的纳秒数可表示。
    if (*seconds > max / billion) {
      return std::nullopt;
    }

    return ceph::timespan{*seconds * billion};
  }

  // Convert the parsed number's decimal coefficient to nanoseconds:
  std::string_view number = text;
  // 暂时取下负号，稍后用系数区分负零和负时间。
  const bool negative = number.starts_with('-');
  if (negative) {
    number.remove_prefix(1);
  }

  // 复制指数前的部分，便于原地去掉小数点。
  const auto exponent_pos = number.find_first_of("eE");
  std::string coefficient{number.substr(0, exponent_pos)};
  // 从秒换成纳秒需要先把小数点右移九位。
  int64_t scale = 9;
  if (exponent_pos != std::string_view::npos) {
    auto exponent_text = number.substr(exponent_pos + 1);
    // 单独跳过显式正号，负号留给有符号解析器。
    if (exponent_text.starts_with('+')) {
      exponent_text.remove_prefix(1);
    }

    // 指数超出 int 范围或格式错误时放弃换算。
    const auto exponent = ceph::parse<int>(exponent_text);
    if (!exponent) {
      return std::nullopt;
    }

    // 负指数会抵消从秒到纳秒的放大倍数。
    scale += *exponent;
  }

  const auto point = coefficient.find('.');
  // 删除小数点会放大系数，按小数位数扣回相应的十次幂。
  if (point != std::string::npos) {
    scale -= static_cast<int64_t>(coefficient.size() - point - 1);
    coefficient.erase(point, 1);
  }

  // 即便后续要缩小数值，系数本身也要先装入 uint64_t。
  auto nsec = ceph::parse<uint64_t>(coefficient);
  // 拒绝非零负值，避免无符号回绕。
  if (!nsec || (negative && *nsec != 0)) {
    return std::nullopt;
  }
  // 零不受指数影响，直接返回也避免按大指数循环。
  if (*nsec == 0) {
    return ceph::timespan::zero();
  }

  // 每轮只补一位十进制零，直到计数单位变成纳秒。
  for (; scale > 0; --scale) {
    // 下一次乘十将越界时立即失败。
    if (*nsec > max / 10) {
      return std::nullopt;
    }

    *nsec *= 10;
  }
  // 没有待舍弃的小数位时直接构造时长。
  if (scale == 0) {
    return ceph::timespan{*nsec};
  }
  // 除数至少为十的二十次方时，最大系数也不足半纳秒。
  if (scale < -19) {
    return ceph::timespan::zero();
  }

  // Discard subnanosecond digits, rounding half a nanosecond upward:
  uint64_t divisor = 1;
  // 剩余位数最多十九位，除数能用无符号六十四位整数表示。
  for (; scale < 0; ++scale) {
    divisor *= 10;
  }

  // 用余数决定是否进一，避免先给系数加半个除数造成溢出。
  return ceph::timespan{*nsec / divisor + (*nsec % divisor >= divisor / 2)};
}

// does not work, FIXME
ostream& operator<<(ostream &out, const JSONObj &obj) {
   out << obj.name << ": " << obj.val;
   return out;
}

// Create a child for every member or element, including repeated member names:
// 递归建立兼容查询索引，此处没有清空已有子项。
void JSONObj::handle_value(const ceph_json::detail::tree_value& v)
{
  // 对象按成员名建索引，不同键在索引中按键序排列。
  if (auto *o = v.get_if<ceph_json::detail::tree_value::object_t>()) {
    // 按本层成员数预留槽位，减少连续插入时的扩容。
    children.reserve(o->size());

    // 每个同名成员单独建节点，调用方可以遍历整组检查重复。
    for (const auto& [k, v] : *o) {
      // 子节点复制对应子树，父指针只用于回溯。
      auto child = std::make_unique<JSONObj>(this, k, v);
      // 唯一所有权交给父节点，随父节点析构递归释放。
      children.emplace(std::pair { k, std::move(child) });
    }

    return;
  }

 // 数组元素共用空键，标量则无需建立子节点。
 if (auto *ap = v.get_if<ceph_json::detail::tree_value::array_t>()) {
      children.reserve(ap->size());

      // 每个元素递归展开，嵌套对象也有自己的成员索引。
      for (const auto& kv : *ap) {
        auto child = std::make_unique<JSONObj>(this, "", kv);
        // 先取名称再移交指针，移交后不能再解引用局部智能指针。
        children.emplace(std::pair { child->get_name(), std::move(child) });
      }
 }

 // unknown type is not-an-error (as per the original implementation)
}

// 将数组拆成独立 JSON 文本，供查询 PG 的调用方逐项重读。
vector<string> JSONObj::get_array_elements()
{
 // 直接访问原数组，避免误把对象成员当作元素。
 auto *elements = data.get_if<ceph_json::detail::tree_value::array_t>();

 // 非数组与空数组都返回空向量，区分两者需先检查类型。
 if(!elements)
  return {}; 

 vector<string> decoded_elements;
 // 每个元素对应一个结果，按元素数预留空间。
 decoded_elements.reserve(elements->size());

 // 按原数组顺序重新编码，字符串元素也保留 JSON 引号。
 std::ranges::transform(*elements, std::back_inserter(decoded_elements), [](const auto& e) {
    auto json_str = glz::write_json(e);

    // 写出失败抛解码异常，局部向量随栈展开销毁。
    if(not json_str) {
      throw JSONDecoder::err(glz::format_error(json_str));
    }

    // 把文本移给结果向量，返回后无需保留原树。
    return std::move(*json_str);
 });

 return decoded_elements;
}

// parse the complete internal json_buffer
// 读取整个内部缓冲，此重载只展开子节点。
bool JSONParser::parse()
{
  // 语法错误时不展开本次读出的数据。
  if (ceph_json::detail::read_json(json_buffer, data, options))
   return false;

  // 成功后才把根的各个子项加入兼容索引。
  handle_value(data);

  return true;
}

// parse the internal json_buffer up to len
// 按字节限定内部缓冲中参与解析的前缀。
bool JSONParser::parse(int len)
{
  // 先排除负数，再转为无符号长度检查上界。
  if (0 > len || static_cast<std::size_t>(len) > json_buffer.size()) {
    return false;
  }

  // 视图之外的字节不参加尾随内容校验。
  if (ceph_json::detail::read_json(std::string_view {json_buffer}.substr(0, len), data, options))
   return false;

  // 只有前缀解析成功才建立子节点。
  handle_value(data);

  return true;
}

// parse a supplied JSON fragment:
// 直接读取外部视图，对标量根还要填充兼容接口的文本。
bool JSONParser::parse(std::string_view json_string_view) 
{
  // The original implementation checked this, I'm not sure we have to but we're doing it for now:
  // 空输入直接失败，此时尚未重置根值。
  if (json_string_view.empty())
   return false;

  // 读取新文档会重置 data，但不会移除旧的 children。
  if (ceph_json::detail::read_json(json_string_view, data, options))
   return false; 

  // recursively evaluate the result:
  // 在本次调用中复制子树，无需调用方继续保存视图。
  handle_value(data);

  // 容器通过子节点遍历，此处不为容器根生成标量文本。
  if (data.is_object() or data.is_array()) 
   return true;

  // 字符串保存解转义后的内容，另记引号供日期解析和回写使用。
  if (data.is_string()) {
    val.set(data.get<std::string>(), true);
    return true;
  } 

  // For any other kind of value:
  std::string s;
  // 其他标量重新写成 JSON 字面量，写出失败会抛异常。
  if(auto ec = glz::write_json(data, s); ec) {
      throw JSONDecoder::err(glz::format_error(ec));
  }

  // 数字、布尔值和空值回写时无需加引号。
  val.set(s, false);
  return true;
}

// 文件入口直接用 Glaze 读取，沿用解析器的尾随内容策略。
bool JSONParser::parse_file(const std::filesystem::path file_name)
{
  const auto path = file_name.string();

  // Glaze reuses an existing object value, so start each document afresh:
  data = nullptr;

  // 严格模式要求首个完整值之后只剩空白。
  const auto ec = options.validate_trailing_whitespace
    ? glz::read_file_json<glz::opts_validate {}>(data, path, std::string {})
    : glz::read_file_json(data, path, std::string {});

  // 文件读取或解析出错时不再构造子节点。
  if (ec) {
    return false;
  }

  // 文件入口也只展开容器，不经过视图重载的根标量赋值。
  handle_value(data);

  return true;
}

/* JSONFormattable */

namespace {

// 缺失项共用此对象，修改返回的可写引用会影响其他查询，内部没有锁。
JSONFormattable default_formattable;

} // anonymous namespace

// Missing keys and indexes share one fallback across all translation units:
// 只查现有键，失败时不向对象插入新成员。
JSONFormattable& JSONFormattable::operator[](const std::string& name)
{
  if (const auto i = obj.find(name); i != obj.end()) {
    return i->second;
  }
  return default_formattable;
}

// 只读查找借用现有成员或共享占位对象。
const JSONFormattable& JSONFormattable::operator[](const std::string& name) const
{
  if (const auto i = obj.find(name); i != obj.end()) {
    return i->second;
  }
  return default_formattable;
}

// 下标越界不会扩容，追加需走路径写入接口。
JSONFormattable& JSONFormattable::operator[](size_t index)
{
  return index >= arr.size() ? default_formattable : arr[index];
}

// 只读越界访问也返回同一占位对象。
const JSONFormattable& JSONFormattable::operator[](size_t index) const
{
  return index >= arr.size() ? default_formattable : arr[index];
}

// 配置布尔值只认四种真值，数字 2 在这里也为假。
bool JSONFormattable::val_bool() const {
  return (boost::iequals(value.str, "true") ||
          boost::iequals(value.str, "1") ||
          boost::iequals(value.str, "on") ||
          boost::iequals(value.str, "yes"));
}

std::list<JSONFormattable> JSONFormattable::generate_test_instances() {
    std::list<JSONFormattable> o;
    o.emplace_back();
    o.emplace_back();
    o.back().set_type(FMT_VALUE);
    o.back().value.str = "foo";
    o.back().value.quoted = true;
    o.emplace_back();
    o.back().set_type(FMT_VALUE);
    o.back().value.str = "foo";
    o.back().value.quoted = false;
    o.emplace_back();
    o.back().set_type(FMT_ARRAY);
    o.back().arr.push_back(JSONFormattable());
    o.back().arr.back().set_type(FMT_VALUE);
    o.back().arr.back().value.str = "foo";
    o.back().arr.back().value.quoted = true;
    o.back().arr.push_back(JSONFormattable());
    o.back().arr.back().set_type(FMT_VALUE);
    o.back().arr.back().value.str = "bar";
    o.back().arr.back().value.quoted = true;
    o.emplace_back();
    o.back().set_type(FMT_OBJ);
    o.back().obj["foo"] = JSONFormattable();
    o.back().obj["foo"].set_type(FMT_VALUE);
    o.back().obj["foo"].value.str = "bar";
    o.back().obj["foo"].value.quoted = true;
    return o;
  }

void JSONFormattable::generate_test_instances(std::list<JSONFormattable*>& o) {
    o.push_back(new JSONFormattable);
    o.push_back(new JSONFormattable);
    o.back()->set_type(FMT_VALUE);
    o.back()->value.str = "foo";
    o.back()->value.quoted = true;
    o.push_back(new JSONFormattable);
    o.back()->set_type(FMT_VALUE);
    o.back()->value.str = "foo";
    o.back()->value.quoted = false;
    o.push_back(new JSONFormattable);
    o.back()->set_type(FMT_ARRAY);
    o.back()->arr.push_back(JSONFormattable());
    o.back()->arr.back().set_type(FMT_VALUE);
    o.back()->arr.back().value.str = "foo";
    o.back()->arr.back().value.quoted = true;
    o.back()->arr.push_back(JSONFormattable());
    o.back()->arr.back().set_type(FMT_VALUE);
    o.back()->arr.back().value.str = "bar";
    o.back()->arr.back().value.quoted = true;
    o.push_back(new JSONFormattable);
    o.back()->set_type(FMT_OBJ);
    o.back()->obj["foo"] = JSONFormattable();
    o.back()->obj["foo"].set_type(FMT_VALUE);
    o.back()->obj["foo"].value.str = "bar";
    o.back()->obj["foo"].value.quoted = true;
  }


// 一个点分段可以拆成字段名和多个连续下标。
struct field_entity {
  // 真值选择对象成员，假值选择数组位置。
  bool is_obj{false}; /* either obj field or array entity */
  // 持有键名副本，分词结束后仍可用于删除。
  string name; /* if obj */
  // 负下标从末尾算，空括号保留默认下标零。
  int index{0}; /* if array */
  // 只有写入路径才把空括号解释为追加。
  bool append{false};

  // 空括号先构造默认步骤，再单独标记追加。
  field_entity() = default;
  // 从括号前的视图复制字段名。
  explicit field_entity(std::string_view sv) : is_obj(true), name(sv) {}
  // 无括号时整个分段就是键名。
  explicit field_entity(const string& n) : is_obj(true), name(n) {}
  // 保留有符号位置，等访问数组时再换算。
  explicit field_entity(int i) : is_obj(false), index(i) {}
};

// 将当前分段拆成访问步骤，语法错误交给上层中止操作。
static int parse_entity(const string& s, vector<field_entity> *result)
{
  size_t ofs = 0;

  // 每轮从上个右括号之后继续查找下标。
  while (ofs < s.size()) {
    size_t next_arr = s.find('[', ofs);
    // 没有左括号时只接受尚未处理过下标的完整字段名。
    if (next_arr == string::npos) {
      if (ofs != 0) {
        return -EINVAL;
      }
      result->emplace_back(field_entity(s));
      return 0;
    }
    // 左括号前有文本就先记录对象访问步骤。
    if (next_arr > ofs) {
      auto field = string_view(s).substr(ofs, next_arr - ofs);
      result->emplace_back(field);
      ofs = next_arr;
    }
    size_t end_arr = s.find(']', next_arr + 1);
    // 缺少配对右括号时无法确定下标边界。
    if (end_arr == string::npos) {
      return -EINVAL;
    }

    auto index_str = string_view(s).substr(1 + next_arr, end_arr - next_arr - 1);

    // 跳过本组括号以继续解析下一维。
    ofs = end_arr + 1;

    // 非空下标按兼容整数规则解析，格式错误或越界都拒绝。
    if (!index_str.empty()) {
      auto index = ceph_json::detail::parse_legacy_integer<int>(index_str);
      if (!index) {
        return -EINVAL;
      }
      result->emplace_back(*index);
      continue;
    }
    field_entity f;
    // 空括号只记录追加意图，写入时才能确定数组长度。
    f.append = true;
    result->emplace_back(f);
  }
  return 0;
}

// 对未解析成 JSON 的原文再判断是否按数字输出。
static bool is_numeric(const string& val)
{
  try {
    // 转换只用于决定引号，实际保存的仍是原文。
    boost::lexical_cast<double>(val);
  } catch (const boost::bad_lexical_cast& e) {
    return false;
  }
  return true;
}

// 沿路径逐层写入，后续报错不会撤销已经创建的中间节点。
int JSONFormattable::set(const string& name, const string& val)
{
  // 引号和反斜杠可以保护键名中的点。
  boost::escaped_list_separator<char> els('\\', '.', '"');
  boost::tokenizer<boost::escaped_list_separator<char> > tok(name, els);

  JSONFormattable *f = this;

  JSONParser jp;

  // 先尝试解析整个值，以便保留容器和标量的类型。
  bool is_valid_json = jp.parse(val);

  // 前一分段选中的节点作为下一分段的起点。
  for (const auto& i : tok) {
    vector<field_entity> v;
    int ret = parse_entity(i, &v);
    // 当前段语法错误时停止，之前的修改仍在。
    if (ret < 0) {
      return ret;
    }
    // 依次消费各个键和下标，游标随访问步骤下移。
    for (const auto& vi : v) {
      // 未定型节点才按本步需要选择容器，已有标量不会自动扩成容器。
      if (f->type == FMT_NONE) {
        if (vi.is_obj) {
          f->type = FMT_OBJ;
        } else {
          f->type = FMT_ARRAY;
        }
      }

      if (f->type == FMT_OBJ) {
        // 对象不接受数组下标。
        if (!vi.is_obj) {
          return -EINVAL;
        }
        // 缺键时创建未定型成员，由下一步决定其类型。
        f = &f->obj[vi.name];
      } else if (f->type == FMT_ARRAY) {
        // 数组只能按位置寻址。
        if (vi.is_obj) {
          return -EINVAL;
        }
        int index = vi.index;
        // 追加位置恰好是尾后下标，随后会扩容一个元素。
        if (vi.append) {
          index = f->arr.size();
        // 负下标从当前末尾算，越过头部时拒绝写入。
        } else if (index < 0) {
          index = f->arr.size() + index;
          if (index < 0) {
            return -EINVAL; /* out of bounds */
          }
        }
        // 跳过尾部的空位由默认节点补齐。
        if ((size_t)index >= f->arr.size()) {
          f->arr.resize(index + 1);
        }
        // 扩容可能移动元素，因此最后才取地址。
        f = &f->arr[index];
      }
    }
  }

  // 合法 JSON 递归填入目标，空路径则直接写根。
  if (is_valid_json) {
    f->decode_json(&jp);
  } else {
    f->type = FMT_VALUE;
    // 回退时仅能转成数字的文本省去引号。
    f->value.set(val, !is_numeric(val));
  }

  return 0;
}

// 沿路径找到父容器再删除末步，目标不存在通常也算成功。
int JSONFormattable::erase(const string& name)
{
  // 删除与写入共用点分隔和转义规则。
  boost::escaped_list_separator<char> els('\\', '.', '"');
  boost::tokenizer<boost::escaped_list_separator<char> > tok(name, els);

  JSONFormattable *f = this;
  // 保留最后一次下降前的容器，实际删除发生在该容器中。
  JSONFormattable *parent = nullptr;
  field_entity last_entity;

  // 逐段定位，遇到缺失目标或语法错误提前结束。
  for (auto& i : tok) {
    vector<field_entity> v;
    // 无法解析下标时向上传递负错误码。
    int ret = parse_entity(i, &v);
    if (ret < 0) {
      return ret;
    }
    for (const auto& vi : v) {
      // 穿过空节点或标量时先改类型，即使随后查不到子项也会保留改变。
      if (f->type == FMT_NONE ||
          f->type == FMT_VALUE) {
        if (vi.is_obj) {
          f->type = FMT_OBJ;
        } else {
          f->type = FMT_ARRAY;
        }
      }

      // 下降前记录父节点，空路径会让父指针保持为空。
      parent = f;

      if (f->type == FMT_OBJ) {
        // 在对象上使用下标属于路径类型错误。
        if (!vi.is_obj) {
          return -EINVAL;
        }
        // 只查现有成员，缺键时无需插入再删除。
        auto iter = f->obj.find(vi.name);
        if (iter == f->obj.end()) {
          return 0; /* nothing to erase */
        }
        f = &iter->second;
      } else if (f->type == FMT_ARRAY) {
        // 数组拒绝按键访问。
        if (vi.is_obj) {
          return -EINVAL;
        }
        // 删除不检查追加标志，空括号沿用默认下标零。
        int index = vi.index;
        // 从末尾换算后仍在头部之前，视为无需删除。
        if (index < 0) {
          index = f->arr.size() + index;
          if (index < 0) { /* out of bounds, nothing to remove */
            return 0;
          }
        }
        // 超过尾部也直接成功，删除不会为目标扩容。
        if ((size_t)index >= f->arr.size()) {
          return 0; /* index beyond array boundaries */
        }
        f = &f->arr[index];
      }
      // 保存未经换算的最后一步供父容器使用。
      last_entity = vi;
    }
  }

  // 未执行任何访问步骤时重置整棵树。
  if (!parent) {
    *this = JSONFormattable(); /* erase everything */
  } else {
    // 对象按键擦除，数组要重新定位末步下标。
    if (last_entity.is_obj) {
      parent->obj.erase(last_entity.name);
    } else {
      // 按父数组长度把末步的负下标换成迭代器偏移。
      int index = (last_entity.index >= 0 ? last_entity.index : parent->arr.size() + last_entity.index);
      if (index < 0 || (size_t)index >= parent->arr.size()) {
        return 0;
      }
      // 擦除后后续元素前移，原位置及以后的引用不再可靠。
      parent->arr.erase(parent->arr.begin() + index);
    }
  }

  return 0;
}

// 从父配置补齐缺失的顶层键，已有子对象不会递归合并。
void JSONFormattable::derive_from(const JSONFormattable& parent)
{
  for (auto& o : parent.obj) {
    // 本地显式提供的键优先，即使对应值为空。
    if (obj.find(o.first) == obj.end()) {
      obj[o.first] = o.second;
    }
  }
}

// 在格式化器输出标量时同步记录文本和引号属性。
bool JSONFormattable::handle_value(std::string_view name, std::string_view s, bool quoted) {
  JSONFormattable *new_val;
  // 数组忽略字段名，每个值单独追加。
  if (cur_enc->is_array()) {
    cur_enc->arr.emplace_back(JSONFormattable());
    new_val = &cur_enc->arr.back();
  } else {
    // 非数组按对象写入，同名成员复用同一位置。
    cur_enc->set_type(JSONFormattable::FMT_OBJ);
    new_val  = &cur_enc->obj[string{name}];
  }
  // 设置标量标签并复制借入的文本。
  new_val->set_type(JSONFormattable::FMT_VALUE);
  new_val->value.set(s, quoted);

  // 返回假让基类继续生成文本输出。
  return false;
}

// 打开区段时移动树的写入位置，并记录关闭时的返回路径。
bool JSONFormattable::handle_open_section(std::string_view name,
                                          const char *ns,
                                          bool section_is_array) {
  // 嵌套区段在数组中占一个新元素。
  if (cur_enc->is_array()) {
    cur_enc->arr.emplace_back(JSONFormattable());
    cur_enc = &cur_enc->arr.back();
  // 栈底已经指向根，进入更深的对象层级才按名称选择子节点。
  } else if (enc_stack.size() > 1) {
      /* only open a new section if already nested,
       * otherwise root is the container
       */
    cur_enc = &cur_enc->obj[string{name}];
  }
  // 每次打开都压栈，首次打开根时会有两个根指针。
  enc_stack.emplace_back(cur_enc);

  // 区段类型决定后续按位置追加还是按名称写入。
  if (section_is_array) {
    cur_enc->set_type(JSONFormattable::FMT_ARRAY);
  } else {
    cur_enc->set_type(JSONFormattable::FMT_OBJ);
  }

  return false; /* continue processing */
}

// 关闭当前区段，让下次写入回到外层。
bool JSONFormattable::handle_close_section() {
  // 保留构造时压入的根指针。
  if (enc_stack.size() <= 1) {
    return false;
  }

  // 弹出的是借用指针，子节点仍由父容器持有。
  enc_stack.pop_back();
  cur_enc = enc_stack.back();
  return false; /* continue processing */
}

// 按版本二布局追加记录，最低兼容版本为一。
void JSONFormattable::encode(ceph::buffer::list& bl) const {
  ENCODE_START(2, 1, bl);
  // 类型占一个字节，随后依次写入文本、数组和对象。
  encode((uint8_t)type, bl);
  encode(value.str, bl);
  encode(arr, bl);
  encode(obj, bl);
  // 版本二在原字段末尾新增引号标志。
  encode(value.quoted, bl);
  // 回填记录长度，供解码端定位记录末尾。
  ENCODE_FINISH(bl);
}

// 从调用方迭代器恢复数据，编码游标和栈不随记录传输。
void JSONFormattable::decode(ceph::buffer::list::const_iterator& bl) {
  DECODE_START(2, bl);
  uint8_t t;
  // 先读单字节类型，再按固定次序恢复三种存储。
  decode(t, bl);
  type = (Type)t;
  decode(value.str, bl);
  decode(arr, bl);
  decode(obj, bl);
  // 只有版本二及以后才从记录读取引号标志。
  if (struct_v >= 2) {
    decode(value.quoted, bl);
  } else {
    // 旧记录缺少该标志，默认按字符串回写。
    value.quoted = true;
  }
  // 检查记录边界并越过本版本未消费的尾部。
  DECODE_FINISH(bl);
}
